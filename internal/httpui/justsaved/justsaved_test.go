package justsaved

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

type subscriber struct {
	err                error
	publish            time.Duration // When set, a change is published this long after subscribing.
	subscribed, closed bool
}

func (s *subscriber) Subscribe(ctx context.Context, _ string, handle func(context.Context, []byte)) (eventstore.MessageSubscription, error) {
	if s.err != nil {
		return nil, s.err
	}
	s.subscribed = true
	if s.publish > 0 {
		time.AfterFunc(s.publish, func() { handle(ctx, nil) })
	}
	return s, nil
}
func (s *subscriber) Close() error { s.closed = true; return nil }

// after reports true once the given time has passed.
func after(delay time.Duration) func(context.Context) (bool, error) {
	start := time.Now()
	return func(context.Context) (bool, error) { return time.Since(start) >= delay, nil }
}

func TestWaitReturnsWhenTheChangeIsPublished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, start := &subscriber{publish: 20 * time.Millisecond}, time.Now()
		if !Wait(t.Context(), s, "changed", after(20*time.Millisecond)) || time.Since(start) != 20*time.Millisecond || !s.closed {
			t.Fatalf("waited %v, closed %v", time.Since(start), s.closed)
		}
	})
}

func TestWaitRechecksWithoutANotification(t *testing.T) {
	for name, s := range map[string]*subscriber{"lost": {}, "not subscribed": {err: errors.New("offline")}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				if !Wait(t.Context(), s, "changed", after(20*time.Millisecond)) || time.Since(start) != recheck {
					t.Fatalf("waited %v", time.Since(start))
				}
			})
		})
	}
}

func TestWaitGivesUp(t *testing.T) {
	never := func(context.Context) (bool, error) { return false, nil }
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		if Wait(t.Context(), &subscriber{}, "changed", never) || time.Since(start) != Patience {
			t.Fatalf("gave up after %v", time.Since(start))
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start = time.Now()
		if Wait(ctx, &subscriber{}, "changed", never) || time.Since(start) != time.Second {
			t.Fatalf("outlived its request by %v", time.Since(start)-time.Second)
		}
		s := &subscriber{}
		if Wait(t.Context(), s, "changed", func(context.Context) (bool, error) { return false, errors.New("broken") }) || s.subscribed {
			t.Fatal("kept waiting on a failing read model")
		}
	})
}

func TestReadWaitsOnlyForAMissingRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		appears := after(200 * time.Millisecond)
		got, err := Read(t.Context(), &subscriber{}, "changed", func(ctx context.Context) (string, error) {
			if ok, _ := appears(ctx); !ok {
				return "", eventstore.ErrNotFound
			}
			return "record", nil
		})
		if got != "record" || err != nil {
			t.Fatalf("got %q, %v", got, err)
		}
		start := time.Now()
		if _, err := Read(t.Context(), &subscriber{}, "changed", func(context.Context) (string, error) { return "", eventstore.ErrNotFound }); !errors.Is(err, eventstore.ErrNotFound) || time.Since(start) != Patience {
			t.Fatalf("missing record: %v after %v", err, time.Since(start))
		}
		broken := errors.New("broken")
		start = time.Now()
		if _, err := Read(t.Context(), &subscriber{}, "changed", func(context.Context) (string, error) { return "", broken }); !errors.Is(err, broken) || time.Since(start) != 0 {
			t.Fatalf("failure: %v after %v", err, time.Since(start))
		}
	})
}
