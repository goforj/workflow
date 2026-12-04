package workflow

import (
	"context"
	"time"
)

// Event describes a committed lifecycle transition or worker claim. Revision
// identifies the store write. Previous is empty when a run starts. A purge
// retains the run's status and sets Purged.
type Event struct {
	Run      Snapshot
	Previous Status
	Revision int64
	At       time.Time
	Purged   bool
}

// Observer receives lifecycle events from one engine. A callback can run
// concurrently with other callbacks and should return promptly.
type Observer func(context.Context, Event)

// SetObserver registers a process-local observer. Pass nil to remove it. The
// engine calls it synchronously after an acknowledged commit, outside store
// locks, and isolates callback panics. Use run inspection for durable status.
func (e *Engine) SetObserver(observer Observer) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.observer = observer
}

// emit reports only confirmed changes and protects the caller from observer panics.
func (e *Engine) emit(ctx context.Context, record Record, state runState, previous Status) {
	e.mu.RLock()
	observer := e.observer
	e.mu.RUnlock()
	if observer == nil {
		return
	}
	defer func() { _ = recover() }()
	observer(ctx, Event{
		Run: snapshot(record, state), Previous: previous, Revision: record.Revision + 1,
		At: e.now().UTC(), Purged: state.Purged,
	})
}

// StepEvent reports a callback attempt in this process. Its outcome describes
// the callback and can precede an unsuccessful checkpoint write.
type StepEvent struct {
	Step     StepInfo
	Duration time.Duration
	Failure  StepFailureCode
}

// SetStepObserver registers an optional process-local observer for callback
// durations and outcomes. Callbacks can run concurrently and must return promptly.
func (e *Engine) SetStepObserver(observe func(StepEvent)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.stepObserver = observe
}

// observeStep records a callback outcome without disclosing application errors.
func (e *Engine) observeStep(event StepEvent) {
	e.mu.RLock()
	observer := e.stepObserver
	e.mu.RUnlock()
	if observer == nil {
		return
	}
	defer func() { _ = recover() }()
	observer(event)
}
