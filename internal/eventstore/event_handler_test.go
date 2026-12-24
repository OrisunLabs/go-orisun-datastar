package eventstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func batchEvents(count int) []ResolvedEvent {
	events := make([]ResolvedEvent, count)
	for i := range events {
		events[i] = ResolvedEvent{Position: Position{Commit: 8, Prepare: int64(i)}, Event: DomainEvent{EventType: "TestEvent"}}
	}
	return events
}
func batchHandler(t *testing.T, subscriber Subscriber, checkpoint Checkpointer, handle HandleResolvedEvents) *GlobalEventHandler {
	t.Helper()
	h, err := NewGlobalEventHandler(GlobalEventHandlerConfig{Subscriber: subscriber, Checkpointer: checkpoint, Name: "test_handler", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), MaxBatchRetries: 1, MaxBatchSize: 3, MaxBatchWait: 10 * time.Millisecond, QueueCapacity: 2, HandleEvents: handle})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestGlobalEventHandlerBatchesAndCheckpointsFinalPositions(t *testing.T) {
	events := batchEvents(7)
	cp := &recordingCheckpointer{}
	var batches [][]ResolvedEvent
	h := batchHandler(t, &sliceSubscriber{events: events}, cp, func(_ context.Context, events []ResolvedEvent) error {
		batches = append(batches, append([]ResolvedEvent(nil), events...))
		return nil
	})
	if err := h.processSubscription(t.Context(), NoEventPosition); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(batches, [][]ResolvedEvent{events[:3], events[3:6], events[6:]}) {
		t.Fatalf("batches: %v", batches)
	}
	if !reflect.DeepEqual(cp.positions, []Position{events[2].Position, events[5].Position, events[6].Position}) {
		t.Fatalf("checkpoints: %v", cp.positions)
	}
}

func TestGlobalEventHandlerFlushesWhileSubscriptionIsIdle(t *testing.T) {
	event := batchEvents(1)[0]
	processed := make(chan struct{})
	cp := &recordingCheckpointer{}
	h := batchHandler(t, &sliceSubscriber{events: []ResolvedEvent{event}, wait: true}, cp, func(_ context.Context, events []ResolvedEvent) error {
		if len(events) != 1 {
			t.Errorf("batch size=%d", len(events))
		}
		close(processed)
		return nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.processSubscription(ctx, NoEventPosition) }()
	select {
	case <-processed:
	case <-time.After(time.Second):
		t.Fatal("idle partial batch did not flush")
	}
	// Let checkpoint completion, rather than callback entry, establish success.
	select {
	case <-cp.updatedChannel():
	case <-time.After(time.Second):
		t.Fatal("checkpoint not updated")
	}
	cancel()
	<-done
}

func TestGlobalEventHandlerFailureDiscardsQueuedWorkAndReplaysFromCheckpoint(t *testing.T) {
	events := batchEvents(9)
	cp := &recordingCheckpointer{}
	failure := errors.New("batch failed")
	calls := 0
	source := &sliceSubscriber{events: events}
	h := batchHandler(t, source, cp, func(_ context.Context, batch []ResolvedEvent) error {
		calls++
		if calls == 2 {
			return failure
		}
		return nil
	})
	if err := h.processSubscription(t.Context(), NoEventPosition); !errors.Is(err, failure) {
		t.Fatalf("error=%v", err)
	}
	if !reflect.DeepEqual(cp.positions, []Position{events[2].Position}) {
		t.Fatalf("checkpoints=%v", cp.positions)
	}
	var replayed []ResolvedEvent
	h.handleEvents = func(_ context.Context, batch []ResolvedEvent) error {
		replayed = append(replayed, batch...)
		return nil
	}
	if err := h.processSubscription(t.Context(), cp.positions[0]); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(replayed, events[3:]) {
		t.Fatalf("replayed=%v", replayed)
	}
}

func TestGlobalEventHandlerRetriesWholeBatch(t *testing.T) {
	events := batchEvents(3)
	cp := &recordingCheckpointer{}
	attempts := 0
	h := batchHandler(t, &sliceSubscriber{events: events}, cp, func(_ context.Context, batch []ResolvedEvent) error {
		attempts++
		if !reflect.DeepEqual(batch, events) {
			t.Errorf("batch changed=%v", batch)
		}
		if attempts == 1 {
			return errors.New("transient")
		}
		return nil
	})
	h.maxBatchRetries = 2
	if err := h.processSubscription(t.Context(), NoEventPosition); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || len(cp.positions) != 1 {
		t.Fatalf("attempts=%d checkpoints=%v", attempts, cp.positions)
	}
}

func TestGlobalEventHandlerCheckpointRetryDoesNotReprocessBatch(t *testing.T) {
	cp := &recordingCheckpointer{failures: 1}
	attempts := 0
	h := batchHandler(t, &sliceSubscriber{events: batchEvents(3)}, cp, func(context.Context, []ResolvedEvent) error { attempts++; return nil })
	if err := h.processSubscription(t.Context(), NoEventPosition); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || cp.updateCalls != 2 {
		t.Fatalf("processing=%d checkpoint attempts=%d", attempts, cp.updateCalls)
	}
}

func TestGlobalEventHandlerRejectsUnorderedDelivery(t *testing.T) {
	for _, events := range [][]ResolvedEvent{{{Position: NoEventPosition}}, {batchEvents(1)[0], batchEvents(1)[0]}, {batchEvents(2)[1], batchEvents(2)[0]}} {
		cp := &recordingCheckpointer{}
		h := batchHandler(t, &sliceSubscriber{events: events}, cp, func(context.Context, []ResolvedEvent) error { return nil })
		if err := h.processSubscription(t.Context(), NoEventPosition); err == nil {
			t.Fatal("accepted invalid ordering")
		}
	}
}

func TestGlobalEventHandlerCancellationUnblocksFullQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	entered := make(chan struct{})
	cp := &recordingCheckpointer{}
	h := batchHandler(t, &sliceSubscriber{events: batchEvents(30)}, cp, func(ctx context.Context, _ []ResolvedEvent) error { close(entered); <-ctx.Done(); return ctx.Err() })
	done := make(chan error, 1)
	go func() { done <- h.processSubscription(ctx, NoEventPosition) }()
	<-entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("queue blocked shutdown")
	}
	if len(cp.positions) != 0 {
		t.Fatal("cancelled batch checkpointed")
	}
}

func TestNewGlobalEventHandlerRejectsInvalidConfiguration(t *testing.T) {
	for _, change := range []func(*GlobalEventHandlerConfig){func(c *GlobalEventHandlerConfig) { c.Name = " leading" }, func(c *GlobalEventHandlerConfig) { c.MaxBatchSize = -1 }, func(c *GlobalEventHandlerConfig) { c.MaxBatchWait = -1 }, func(c *GlobalEventHandlerConfig) { c.QueueCapacity = -1 }, func(c *GlobalEventHandlerConfig) { c.MaxBatchRetries = -2 }, func(c *GlobalEventHandlerConfig) { c.HandleEvents = nil }} {
		c := GlobalEventHandlerConfig{Subscriber: &sliceSubscriber{}, Checkpointer: &recordingCheckpointer{}, Name: "handler", HandleEvents: func(context.Context, []ResolvedEvent) error { return nil }}
		change(&c)
		if _, err := NewGlobalEventHandler(c); err == nil {
			t.Fatal("accepted invalid configuration")
		}
	}
}

type sliceSubscriber struct {
	events []ResolvedEvent
	wait   bool
}

func (s *sliceSubscriber) SubscribeToEvents(ctx context.Context, _ string, after Position, _ Query, deliver func(context.Context, ResolvedEvent) error) error {
	for _, event := range s.events {
		if event.Position.After(after) || event.Position == NoEventPosition {
			if err := deliver(ctx, event); err != nil {
				return err
			}
		}
	}
	if s.wait {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

type recordingCheckpointer struct {
	mu           sync.Mutex
	updateCalls  int
	positions    []Position
	failures     int
	notification chan struct{}
}

func (*recordingCheckpointer) Boundary() string { return "test" }

func (c *recordingCheckpointer) GetCheckpoint(context.Context, string) (Position, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.positions) == 0 {
		return NoEventPosition, false, nil
	}
	return c.positions[len(c.positions)-1], true, nil
}
func (c *recordingCheckpointer) UpdateCheckpoint(_ context.Context, _ string, p Position) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateCalls++
	if c.failures > 0 {
		c.failures--
		return errors.New("checkpoint unavailable")
	}
	c.positions = append(c.positions, p)
	if c.notification != nil {
		select {
		case c.notification <- struct{}{}:
		default:
		}
	}
	return nil
}
func (c *recordingCheckpointer) updatedChannel() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.notification == nil {
		c.notification = make(chan struct{}, 1)
	}
	if len(c.positions) > 0 {
		select {
		case c.notification <- struct{}{}:
		default:
		}
	}
	return c.notification
}

func TestGlobalEventHandlerBackpressureBoundsDeliveryAheadOfProcessing(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events := batchEvents(20)
	delivered := make(chan Position, 20)
	source := deliverySubscriber(func(ctx context.Context, _ string, _ Position, _ Query, deliver func(context.Context, ResolvedEvent) error) error {
		for _, event := range events {
			if err := deliver(ctx, event); err != nil {
				return err
			}
			delivered <- event.Position
		}
		return nil
	})
	entered := make(chan struct{})
	cp := &recordingCheckpointer{}
	h := batchHandler(t, source, cp, func(ctx context.Context, _ []ResolvedEvent) error { close(entered); <-ctx.Done(); return ctx.Err() })
	done := make(chan error, 1)
	go func() { done <- h.processSubscription(ctx, NoEventPosition) }()
	<-entered
	for i := 0; i < h.maxBatchSize+h.queueCapacity; i++ {
		select {
		case <-delivered:
		case <-time.After(time.Second):
			t.Fatal("queue did not accept its bounded capacity")
		}
	}
	select {
	case <-delivered:
		t.Fatal("delivery exceeded batch plus queue capacity")
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("blocked producer not joined")
	}
}

func TestGlobalEventHandlerDrainsDeliveryBeforeReturningSourceFailure(t *testing.T) {
	failure := errors.New("connection lost")
	events := batchEvents(5)
	source := deliverySubscriber(func(ctx context.Context, _ string, _ Position, _ Query, deliver func(context.Context, ResolvedEvent) error) error {
		for _, event := range events {
			if err := deliver(ctx, event); err != nil {
				return err
			}
		}
		return failure
	})
	cp := &recordingCheckpointer{}
	var processed []ResolvedEvent
	h := batchHandler(t, source, cp, func(_ context.Context, batch []ResolvedEvent) error {
		processed = append(processed, batch...)
		return nil
	})
	if err := h.processSubscription(t.Context(), NoEventPosition); !errors.Is(err, failure) {
		t.Fatalf("error=%v", err)
	}
	if !reflect.DeepEqual(processed, events) || cp.positions[len(cp.positions)-1] != events[4].Position {
		t.Fatalf("processed=%v checkpoint=%v", processed, cp.positions)
	}
}

type deliverySubscriber func(context.Context, string, Position, Query, func(context.Context, ResolvedEvent) error) error

func (s deliverySubscriber) SubscribeToEvents(ctx context.Context, name string, after Position, q Query, deliver func(context.Context, ResolvedEvent) error) error {
	return s(ctx, name, after, q, deliver)
}

// A handler waiting for another projection to catch up retries the batch as
// for any failure, but the expected wait is not logged as an error.
func TestGlobalEventHandlerLogsAnAwaitedDependencyAsAWaitNotAnError(t *testing.T) {
	events := batchEvents(3)
	cp := &recordingCheckpointer{}
	attempts := 0
	h := batchHandler(t, &sliceSubscriber{events: events}, cp, func(context.Context, []ResolvedEvent) error {
		attempts++
		if attempts == 1 {
			return fmt.Errorf("work list behind: %w", ErrAwaitingDependency)
		}
		return nil
	})
	var logs bytes.Buffer
	h.logger = slog.New(slog.NewTextHandler(&logs, nil))
	h.maxBatchRetries = 2
	if err := h.processSubscription(t.Context(), NoEventPosition); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || len(cp.positions) != 1 {
		t.Fatalf("attempts=%d checkpoints=%v", attempts, cp.positions)
	}
	if strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "waiting for a dependency") {
		t.Fatalf("logs:\n%s", logs.String())
	}
}

func TestHandleEachStopsAtFirstFailureInSourceOrder(t *testing.T) {
	events := batchEvents(3)
	failure := errors.New("reaction failed")
	var handled []Position
	err := HandleEach(func(_ context.Context, event ResolvedEvent) error {
		handled = append(handled, event.Position)
		if event.Position == events[1].Position {
			return failure
		}
		return nil
	})(t.Context(), events)
	if !errors.Is(err, failure) || !reflect.DeepEqual(handled, []Position{events[0].Position, events[1].Position}) {
		t.Fatalf("handled=%v error=%v", handled, err)
	}
}
