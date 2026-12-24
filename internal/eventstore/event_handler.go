package eventstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// HandleResolvedEvents processes a nonempty ordered batch. A failed batch may be
// delivered again in full, including occurrences applied before the failure.
// Consumers must preserve occurrence idempotency and must not mutate the batch.
type HandleResolvedEvents func(context.Context, []ResolvedEvent) error

// HandleEach adapts a per-occurrence reaction to batch delivery. Occurrences run
// in source order and the first failure stops the batch, so a retry revisits
// occurrences already handled: the reaction must be idempotent per occurrence.
func HandleEach(handle func(context.Context, ResolvedEvent) error) HandleResolvedEvents {
	return func(ctx context.Context, events []ResolvedEvent) error {
		for _, event := range events {
			if err := handle(ctx, event); err != nil {
				return err
			}
		}
		return nil
	}
}

type GlobalEventHandler struct {
	subscriber      Subscriber
	checkpointer    Checkpointer
	name            string
	query           Query
	logger          *slog.Logger
	handleEvents    HandleResolvedEvents
	maxBatchSize    int
	maxBatchWait    time.Duration
	queueCapacity   int
	maxBatchRetries int
	metrics         EventHandlerMetricsSink

	mu     sync.Mutex
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type GlobalEventHandlerConfig struct {
	Subscriber   Subscriber
	Checkpointer Checkpointer
	Name         string
	Query        Query
	Logger       *slog.Logger
	// MaxBatchRetries limits attempts per batch; zero defaults to unlimited (-1).
	MaxBatchRetries int
	HandleEvents    HandleResolvedEvents
	// MaxBatchSize defaults to 100 events.
	MaxBatchSize int
	// MaxBatchWait starts when the worker collects the first event; defaults to 25ms.
	MaxBatchWait time.Duration
	// QueueCapacity bounds delivery ahead of processing; defaults to MaxBatchSize.
	QueueCapacity int
	Metrics       EventHandlerMetricsSink
}

func NewGlobalEventHandler(config GlobalEventHandlerConfig) (*GlobalEventHandler, error) {
	if config.Subscriber == nil {
		return nil, errors.New("events subscriber is required")
	}
	if config.Checkpointer == nil {
		return nil, errors.New("event handler checkpointer is required")
	}
	if source, ok := config.Subscriber.(interface{ Boundary() string }); ok && source.Boundary() != config.Checkpointer.Boundary() {
		return nil, fmt.Errorf("handler %q reads boundary %q but checkpoints boundary %q", config.Name, source.Boundary(), config.Checkpointer.Boundary())
	}
	if config.Name == "" {
		return nil, errors.New("event handler name is required")
	}
	if strings.TrimSpace(config.Name) != config.Name {
		return nil, errors.New("event handler name must not contain surrounding whitespace")
	}
	if config.HandleEvents == nil {
		return nil, errors.New("event handler callback is required")
	}
	if config.MaxBatchRetries < -1 {
		return nil, errors.New("max batch retries must be -1 or a positive integer")
	}
	if config.MaxBatchSize < 0 || config.MaxBatchWait < 0 || config.QueueCapacity < 0 {
		return nil, errors.New("batch size, wait and queue capacity must not be negative")
	}
	if config.MaxBatchSize == 0 {
		config.MaxBatchSize = 100
	}
	if config.MaxBatchWait == 0 {
		config.MaxBatchWait = 25 * time.Millisecond
	}
	if config.QueueCapacity == 0 {
		config.QueueCapacity = config.MaxBatchSize
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	if config.MaxBatchRetries == 0 {
		config.MaxBatchRetries = -1
	}
	if config.Metrics == nil {
		config.Metrics = DefaultEventHandlerMetrics
	}
	if config.Metrics == nil {
		config.Metrics = noopEventHandlerMetrics{}
	}
	return &GlobalEventHandler{
		subscriber:      config.Subscriber,
		checkpointer:    config.Checkpointer,
		name:            config.Name,
		query:           config.Query,
		logger:          config.Logger,
		handleEvents:    config.HandleEvents,
		maxBatchSize:    config.MaxBatchSize,
		maxBatchWait:    config.MaxBatchWait,
		queueCapacity:   config.QueueCapacity,
		maxBatchRetries: config.MaxBatchRetries,
		metrics:         config.Metrics,
	}, nil
}

func (h *GlobalEventHandler) id() HandlerID {
	return HandlerID{Boundary: h.checkpointer.Boundary(), Name: h.name}
}

func (h *GlobalEventHandler) StartSubscribing(ctx context.Context) error {
	h.mu.Lock()
	if h.cancel != nil {
		h.mu.Unlock()
		h.logger.Info("event handler is already subscribing", "boundary", h.checkpointer.Boundary(), "handler", h.name)
		return nil
	}
	subscriptionCtx, cancel := context.WithCancel(ctx)
	h.cancel = cancel
	h.wg.Add(1)
	h.mu.Unlock()
	go func() {
		defer h.wg.Done()
		h.run(subscriptionCtx)
	}()
	return nil
}

func (h *GlobalEventHandler) StopSubscribing() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cancel != nil {
		h.logger.Info("stopping event handler subscription", "boundary", h.checkpointer.Boundary(), "handler", h.name)
		h.cancel()
		h.wg.Wait()
		h.cancel = nil
		h.metrics.HandlerStopped(h.id())
	}
}

func (h *GlobalEventHandler) run(ctx context.Context) {
	for attempt := 0; ; attempt++ {
		position, ok, err := h.checkpointer.GetCheckpoint(ctx, h.name)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			h.logger.Error("event handler checkpoint lookup failed", "boundary", h.checkpointer.Boundary(), "handler", h.name, "attempt", attempt+1, "err", err)
			if waitErr := sleepWithContext(ctx, retryDelay(5*time.Second, 60*time.Second, 2*time.Second, attempt)); waitErr != nil {
				return
			}
			continue
		}
		if !ok {
			position = NoEventPosition
		}

		h.logger.Info("starting event handler subscription", "boundary", h.checkpointer.Boundary(), "handler", h.name, "commit", position.Commit, "prepare", position.Prepare, "attempt", attempt+1)
		h.metrics.HandlerStarted(h.id(), position)
		err = h.processSubscription(ctx, position)

		if ctx.Err() != nil {
			return
		}

		if err != nil {
			h.logger.Error("event handler subscription ended", "boundary", h.checkpointer.Boundary(), "handler", h.name, "attempt", attempt+1, "err", err)
		} else {
			h.logger.Warn("event handler subscription ended without error", "boundary", h.checkpointer.Boundary(), "handler", h.name, "attempt", attempt+1)
		}
		if err := sleepWithContext(ctx, retryDelay(5*time.Second, 60*time.Second, 2*time.Second, attempt)); err != nil {
			return
		}
	}
}

// Each subscription attempt owns its queue. Before reconnecting, its producer is
// joined and queued work is either processed or discarded; attempts never overlap.
func (h *GlobalEventHandler) processSubscription(ctx context.Context, after Position) error {
	subscriptionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	queue := make(chan ResolvedEvent, h.queueCapacity)
	done := make(chan error, 1)
	go func() {
		previous := after
		err := h.subscriber.SubscribeToEvents(subscriptionCtx, h.name, after, h.query,
			func(deliveryCtx context.Context, event ResolvedEvent) error {
				if event.Position.Commit < 0 || event.Position.Prepare < 0 || !event.Position.After(previous) {
					return errors.New("subscription delivered invalid or non-increasing position")
				}
				select {
				case <-subscriptionCtx.Done():
					return subscriptionCtx.Err()
				case <-deliveryCtx.Done():
					return deliveryCtx.Err()
				case queue <- event:
					previous = event.Position
					return nil
				}
			})
		close(queue)
		done <- err
	}()
	err := h.processQueue(subscriptionCtx, queue)
	cancel()
	sourceErr := <-done
	if err != nil {
		return err
	}
	return sourceErr
}

func (h *GlobalEventHandler) processQueue(ctx context.Context, queue <-chan ResolvedEvent) error {
	for {
		var first ResolvedEvent
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-queue:
			if !ok {
				return nil
			}
			first = event
		}
		events := make([]ResolvedEvent, 0, h.maxBatchSize)
		events = append(events, first)
		timer := time.NewTimer(h.maxBatchWait)
		closed := false
	collect:
		for len(events) < h.maxBatchSize {
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
				break collect
			case event, ok := <-queue:
				if !ok {
					closed = true
					break collect
				}
				events = append(events, event)
			}
		}
		timer.Stop()
		if err := h.retryBatchProcessing(ctx, events); err != nil {
			return err
		}
		if err := h.retryCheckpointUpdate(ctx, events[len(events)-1].Position, 0); err != nil {
			return err
		}
		if closed {
			return nil
		}
	}
}

// ErrAwaitingDependency marks a batch a handler cannot process yet because
// another projection it reads has not caught up. The batch is retried as for
// any failure, but the wait is expected and is not logged as an error.
var ErrAwaitingDependency = errors.New("awaiting a dependency")

func (h *GlobalEventHandler) retryBatchProcessing(ctx context.Context, events []ResolvedEvent) error {
	for retryCount := 0; ; retryCount++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		started := time.Now()
		err := h.handleEvents(ctx, events)
		if err == nil {
			h.logger.Info("event handler processed batch", "boundary", h.checkpointer.Boundary(), "handler", h.name, "batchSize", len(events), "firstPosition", events[0].Position, "lastPosition", events[len(events)-1].Position, "retryCount", retryCount, "duration", time.Since(started))
			h.metrics.BatchProcessed(h.id(), events)
			return nil
		}
		if errors.Is(err, ErrAwaitingDependency) {
			h.logger.Info("event handler waiting for a dependency", "boundary", h.checkpointer.Boundary(), "handler", h.name, "batchSize", len(events), "retryCount", retryCount, "reason", err)
		} else {
			h.logger.Error("event handler failed processing batch", "boundary", h.checkpointer.Boundary(), "handler", h.name, "batchSize", len(events), "retryCount", retryCount, "err", err)
		}
		h.metrics.BatchFailed(h.id(), events, err)
		if h.maxBatchRetries != -1 && retryCount >= h.maxBatchRetries-1 {
			return err
		}
		if waitErr := sleepWithContext(ctx, retryDelay(time.Second, 30*time.Second, time.Second, retryCount)); waitErr != nil {
			return waitErr
		}
	}
}

func (h *GlobalEventHandler) retryCheckpointUpdate(ctx context.Context, position Position, retryCount int) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := h.checkpointer.UpdateCheckpoint(ctx, h.name, position)
		if err == nil {
			h.logger.Info("event handler checkpoint updated", "boundary", h.checkpointer.Boundary(), "handler", h.name, "commit", position.Commit, "prepare", position.Prepare, "retryCount", retryCount)
			h.metrics.CheckpointUpdated(h.id(), position)
			checkpointProgress.Add(1)
			return nil
		}

		h.logger.Error("event handler checkpoint update failed", "boundary", h.checkpointer.Boundary(), "handler", h.name, "commit", position.Commit, "prepare", position.Prepare, "retryCount", retryCount, "err", err)
		if waitErr := sleepWithContext(ctx, retryDelay(500*time.Millisecond, 10*time.Second, 500*time.Millisecond, retryCount)); waitErr != nil {
			return waitErr
		}
		retryCount++
	}
}

func retryDelay(base, max, jitter time.Duration, retryCount int) time.Duration {
	multiplier := math.Pow(2, float64(retryCount))
	delay := time.Duration(float64(base) * multiplier)
	if jitter > 0 {
		delay += time.Duration(rand.Int63n(int64(jitter)))
	}
	if delay > max {
		return max
	}
	return delay
}

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// checkpointProgress counts checkpoint updates by every handler in the
// process: a liveness signal for waits that need to tell slow catch-up from a
// stall without knowing which handlers they depend on.
var checkpointProgress atomic.Uint64

// CheckpointProgress reports how many checkpoint updates the process's event
// handlers have made so far; it only grows.
func CheckpointProgress() uint64 { return checkpointProgress.Load() }
