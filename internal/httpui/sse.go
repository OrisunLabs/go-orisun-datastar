package httpui

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/a-h/templ"
	"github.com/starfederation/datastar-go/datastar"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/viewstore"
)

func writeSSE(w http.ResponseWriter, r *http.Request, fn func(*datastar.ServerSentEventGenerator) error) {
	_ = fn(newSSE(w, r))
}

func newSSE(w http.ResponseWriter, r *http.Request) *datastar.ServerSentEventGenerator {
	return datastar.NewSSE(w, r, datastar.WithCompression())
}

func emptySSE(w http.ResponseWriter, r *http.Request, err error) {
	if err != nil {
		writeSSE(w, r, func(sse *datastar.ServerSentEventGenerator) error {
			return flashError(sse, err.Error())
		})
		return
	}
	writeSSE(w, r, clearFlash)
}

func actionSSE(w http.ResponseWriter, r *http.Request, action func(*datastar.ServerSentEventGenerator) error) {
	writeSSE(w, r, func(sse *datastar.ServerSentEventGenerator) error {
		if err := clearFlash(sse); err != nil {
			return err
		}
		return action(sse)
	})
}

func notifyOnce(updates chan<- struct{}) {
	select {
	case updates <- struct{}{}:
	default:
	}
}

type closeableSubscription interface {
	Close() error
}

type viewStoreFatMorphConfig[T any] struct {
	Key       string
	Store     viewstore.Store
	Refresh   func(context.Context) error
	Subscribe func(context.Context, func()) (closeableSubscription, error)
	Patch     func(*datastar.ServerSentEventGenerator, T) error
}

const (
	firstRefreshRetry = 250 * time.Millisecond
	lastRefreshRetry  = 5 * time.Second
	// The page says it is out of date from this many failures in a row.
	refreshFailuresShown = 3
)

// refreshRetryDelay doubles with each failure in a row.
func refreshRetryDelay(failures int) time.Duration {
	delay := firstRefreshRetry
	for range failures - 1 {
		delay = min(2*delay, lastRefreshRetry)
	}
	return delay
}

// progressUnavailable reports that what a stream follows does not exist or
// cannot be read. Trying again cannot help. Any other failure may pass.
func progressUnavailable(err error) bool {
	return errors.Is(err, eventstore.ErrNotFound) || errors.Is(err, eventstore.ErrInvalidEvent)
}

// streamViewStoreFatMorph keeps one page current until the client leaves. A
// refresh that fails is tried again, because the browser does not reopen a
// stream that the server ended.
func streamViewStoreFatMorph[T any](ctx context.Context, sse *datastar.ServerSentEventGenerator, config viewStoreFatMorphConfig[T]) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	updates := make(chan struct{}, 1)
	failures := 0
	var retry <-chan time.Time
	refresh := func() error {
		retry = nil
		err := config.Refresh(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case err == nil:
			recovered := failures >= refreshFailuresShown
			failures = 0
			if recovered {
				return clearFlash(sse)
			}
			return nil
		case progressUnavailable(err):
			return err
		}
		failures++
		retry = time.After(refreshRetryDelay(failures))
		// The key holds the session ID, so log the kind of view instead.
		slog.WarnContext(ctx, "live view refresh failed; retrying", "view", fmt.Sprintf("%T", *new(T)), "failures", failures, "error", err)
		if failures == refreshFailuresShown {
			return flashError(sse, "Live updates are delayed. We're still trying.")
		}
		return nil
	}

	// Subscribe may depend on what the first refresh reads, so wait for it.
	if err := refresh(); err != nil {
		return err
	}
	for retry != nil {
		select {
		case <-ctx.Done():
		case <-retry:
		}
		if err := refresh(); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return nil
	}

	watcher, err := config.Store.Watch(ctx, config.Key, viewstore.WatchOptions{IgnoreDeletes: true})
	if err != nil {
		return err
	}
	defer func() { cancel(); _ = watcher.Stop() }()

	if config.Subscribe != nil {
		subscription, err := config.Subscribe(ctx, func() { notifyOnce(updates) })
		if err != nil {
			return err
		}
		defer func() { cancel(); _ = subscription.Close() }()
	}

	notifyOnce(updates)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-updates:
			if err := refresh(); err != nil {
				return err
			}
		case <-retry:
			if err := refresh(); err != nil {
				return err
			}
		case entry, ok := <-watcher.Updates():
			if !ok {
				return nil
			}
			var state T
			if err := entry.JSON(&state); err != nil {
				return err
			}
			if err := config.Patch(sse, state); err != nil {
				return err
			}
		}
	}
}

func watchViewState[T any](ctx context.Context, watcher viewstore.Watcher, onUpdate func(T) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case entry, ok := <-watcher.Updates():
			if !ok {
				return nil
			}
			var state T
			if err := entry.JSON(&state); err != nil {
				return err
			}
			if err := onUpdate(state); err != nil {
				return err
			}
		}
	}
}

func clearNewTodoTitle(sse *datastar.ServerSentEventGenerator) error {
	return sse.MarshalAndPatchSignals(map[string]string{"flashMessage": "", "newTodoTitle": ""})
}

func alert(sse *datastar.ServerSentEventGenerator, message string) error {
	return flashError(sse, message)
}

func flashError(sse *datastar.ServerSentEventGenerator, message string) error {
	return sse.MarshalAndPatchSignals(map[string]string{"flashMessage": message})
}

func clearFlash(sse *datastar.ServerSentEventGenerator) error {
	return sse.MarshalAndPatchSignals(map[string]string{"flashMessage": ""})
}

func patchTempl(w http.ResponseWriter, r *http.Request, component templ.Component, opts ...datastar.PatchElementOption) {
	writeSSE(w, r, func(sse *datastar.ServerSentEventGenerator) error {
		if err := clearFlash(sse); err != nil {
			return err
		}
		return sse.PatchElementTempl(component, opts...)
	})
}
