package workflow

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// WorkerConfig sets concurrency and polling backoff. Observe is optional and
// must return promptly. Advance events can be delivered concurrently.
type WorkerConfig struct {
	Concurrency int
	PollMin     time.Duration
	PollMax     time.Duration
	Observe     func(WorkerEvent)
}

// WorkerEvent reports a database worker operation. Operation is "poll",
// "skip", or "advance". Lag measures the delay from due time to admission.
type WorkerEvent struct {
	Operation string
	RunID     string
	Err       error
	Due       int
	Lag       time.Duration
	Duration  time.Duration
}

// Worker advances workflows through the engine's shared store.
type Worker struct {
	engine  *Engine
	config  WorkerConfig
	running atomic.Bool
}

// NewWorker prepares a database-only worker. Defaults are four concurrent
// advances and a polling delay between 100 milliseconds and two seconds.
func NewWorker(engine *Engine, config WorkerConfig) (*Worker, error) {
	if engine == nil || config.Concurrency < 0 || config.Concurrency > 200 || config.PollMin < 0 || config.PollMax < 0 {
		return nil, ErrInvalid
	}
	if _, ok := engine.store.(DueScanner); !ok {
		return nil, ErrUnsupported
	}
	if config.Concurrency == 0 {
		config.Concurrency = 4
	}
	if config.PollMin == 0 {
		config.PollMin = 100 * time.Millisecond
	}
	if config.PollMax == 0 {
		config.PollMax = max(config.PollMin, 2*time.Second)
	}
	if config.PollMin > config.PollMax {
		return nil, ErrInvalid
	}
	return &Worker{engine: engine, config: config}, nil
}

// Run polls until ctx is canceled. Shutdown stops admission and lets active
// callbacks finish within their lease budgets. Use one Run call per worker.
func (w *Worker) Run(ctx context.Context) error {
	if !w.running.CompareAndSwap(false, true) {
		return ErrConflict
	}
	defer w.running.Store(false)
	options := DueOptions{PageSize: w.config.Concurrency, RegisteredOnly: true}
	delay := w.config.PollMin
	for ctx.Err() == nil {
		started := time.Now()
		page, err := w.engine.ListDue(ctx, options)
		w.report(WorkerEvent{Operation: "poll", Err: err, Due: len(page.Runs), Duration: time.Since(started)})
		if err == nil {
			options.After = page.Next
			if w.advance(ctx, page) && (len(page.Runs) != 0 || page.Next != (DueCursor{})) {
				delay = w.config.PollMin
				continue
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
			delay += min(delay, w.config.PollMax-delay)
		}
	}
	return nil
}

// advance runs one page within the worker's concurrency budget.
func (w *Worker) advance(ctx context.Context, page DuePage) bool {
	for _, issue := range page.Skipped {
		w.report(WorkerEvent{Operation: "skip", RunID: issue.ID, Err: issue.Err})
	}
	var group sync.WaitGroup
	var failed atomic.Bool
	for _, run := range page.Runs {
		group.Go(func() {
			if ctx.Err() != nil {
				return
			}
			started := time.Now()
			lag := w.engine.now().Sub(run.DueAt)
			advance, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.engine.lease)
			defer cancel()
			err := w.engine.Advance(advance, run.ID)
			if err != nil {
				failed.Store(true)
			}
			w.report(WorkerEvent{Operation: "advance", RunID: run.ID, Err: err, Lag: lag, Duration: time.Since(started)})
		})
	}
	group.Wait()
	return !failed.Load()
}

// report keeps an observer panic from interrupting worker recovery.
func (w *Worker) report(event WorkerEvent) {
	if w.config.Observe != nil {
		defer func() { _ = recover() }()
		w.config.Observe(event)
	}
}
