package eventstore

import (
	"cmp"
	"slices"
	"sync"
	"time"
)

// HandlerID names one running handler. The same handler may run in several
// boundaries, each with its own checkpoint.
type HandlerID struct {
	Boundary string
	Name     string
}

type EventHandlerMetric struct {
	Boundary              string    `json:"boundary"`
	Name                  string    `json:"name"`
	Running               bool      `json:"running"`
	LastEventType         string    `json:"lastEventType,omitempty"`
	LastCommitPosition    int64     `json:"lastCommitPosition"`
	LastPreparePosition   int64     `json:"lastPreparePosition"`
	LastCheckpointCommit  int64     `json:"lastCheckpointCommit"`
	LastCheckpointPrepare int64     `json:"lastCheckpointPrepare"`
	ProcessedBatchCount   int64     `json:"processedBatchCount"`
	FailedBatchCount      int64     `json:"failedBatchCount"`
	LastBatchSize         int       `json:"lastBatchSize"`
	ProcessedCount        int64     `json:"processedCount"`
	FailureCount          int64     `json:"failureCount"`
	LastError             string    `json:"lastError,omitempty"`
	UpdatedAt             time.Time `json:"updatedAt"`
}

type EventHandlerMetricsSnapshot struct {
	Handlers []EventHandlerMetric `json:"handlers"`
}

type EventHandlerMetricsSink interface {
	HandlerStarted(id HandlerID, position Position)
	HandlerStopped(id HandlerID)
	BatchProcessed(id HandlerID, events []ResolvedEvent)
	BatchFailed(id HandlerID, events []ResolvedEvent, err error)
	CheckpointUpdated(id HandlerID, position Position)
	Snapshot() EventHandlerMetricsSnapshot
}

type MemoryEventHandlerMetrics struct {
	mu       sync.Mutex
	handlers map[HandlerID]EventHandlerMetric
}

var DefaultEventHandlerMetrics EventHandlerMetricsSink = NewMemoryEventHandlerMetrics()

func NewMemoryEventHandlerMetrics() *MemoryEventHandlerMetrics {
	return &MemoryEventHandlerMetrics{handlers: map[HandlerID]EventHandlerMetric{}}
}

func (m *MemoryEventHandlerMetrics) HandlerStarted(id HandlerID, position Position) {
	m.update(id, func(metric *EventHandlerMetric) {
		metric.Running = true
		metric.LastCheckpointCommit = position.Commit
		metric.LastCheckpointPrepare = position.Prepare
	})
}

func (m *MemoryEventHandlerMetrics) HandlerStopped(id HandlerID) {
	m.update(id, func(metric *EventHandlerMetric) {
		metric.Running = false
	})
}

func (m *MemoryEventHandlerMetrics) BatchProcessed(id HandlerID, events []ResolvedEvent) {
	event := events[len(events)-1]
	m.update(id, func(metric *EventHandlerMetric) {
		metric.LastEventType = event.Event.EventType
		metric.LastCommitPosition = event.Position.Commit
		metric.LastPreparePosition = event.Position.Prepare
		metric.ProcessedCount += int64(len(events))
		metric.ProcessedBatchCount++
		metric.LastBatchSize = len(events)
		metric.LastError = ""
	})
}

func (m *MemoryEventHandlerMetrics) BatchFailed(id HandlerID, events []ResolvedEvent, err error) {
	event := events[len(events)-1]
	m.update(id, func(metric *EventHandlerMetric) {
		metric.LastEventType = event.Event.EventType
		metric.LastCommitPosition = event.Position.Commit
		metric.LastPreparePosition = event.Position.Prepare
		metric.FailureCount += int64(len(events))
		metric.FailedBatchCount++
		metric.LastBatchSize = len(events)
		metric.LastError = err.Error()
	})
}

func (m *MemoryEventHandlerMetrics) CheckpointUpdated(id HandlerID, position Position) {
	m.update(id, func(metric *EventHandlerMetric) {
		metric.LastCheckpointCommit = position.Commit
		metric.LastCheckpointPrepare = position.Prepare
	})
}

func (m *MemoryEventHandlerMetrics) Snapshot() EventHandlerMetricsSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	handlers := make([]EventHandlerMetric, 0, len(m.handlers))
	for _, metric := range m.handlers {
		handlers = append(handlers, metric)
	}
	slices.SortFunc(handlers, func(a, b EventHandlerMetric) int {
		return cmp.Or(cmp.Compare(a.Boundary, b.Boundary), cmp.Compare(a.Name, b.Name))
	})
	return EventHandlerMetricsSnapshot{Handlers: handlers}
}

func (m *MemoryEventHandlerMetrics) update(id HandlerID, apply func(*EventHandlerMetric)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	metric := m.handlers[id]
	metric.Boundary, metric.Name = id.Boundary, id.Name
	apply(&metric)
	metric.UpdatedAt = time.Now().UTC()
	m.handlers[id] = metric
}

type noopEventHandlerMetrics struct{}

func (noopEventHandlerMetrics) HandlerStarted(HandlerID, Position)            {}
func (noopEventHandlerMetrics) HandlerStopped(HandlerID)                      {}
func (noopEventHandlerMetrics) BatchProcessed(HandlerID, []ResolvedEvent)     {}
func (noopEventHandlerMetrics) BatchFailed(HandlerID, []ResolvedEvent, error) {}
func (noopEventHandlerMetrics) CheckpointUpdated(HandlerID, Position)         {}
func (noopEventHandlerMetrics) Snapshot() EventHandlerMetricsSnapshot {
	return EventHandlerMetricsSnapshot{}
}
