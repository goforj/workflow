package workflow

import (
	"context"
	"sync/atomic"
	"time"
)

// WorkerConfig sets concurrency and polling backoff. Observe is optional and
// must return promptly so the worker can admit more runs.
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
	active := make(map[string]struct{}, w.config.Concurrency)
	completed := make(chan WorkerEvent, w.config.Concurrency)
	defer func() {
		for range len(active) {
			w.report(<-completed)
		}
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()

	options := DueOptions{RegisteredOnly: true}
	idleDelay, retryDelay := w.config.PollMin, w.config.PollMin
	var idleUntil, retryUntil time.Time
	backOff := func() {
		now := time.Now()
		if !retryUntil.After(now) {
			retryUntil = now.Add(retryDelay)
			retryDelay = w.nextDelay(retryDelay)
		}
	}
	for ctx.Err() == nil {
		var poll <-chan time.Time
		options.PageSize = w.config.Concurrency - len(active)
		if options.PageSize > 0 {
			timer.Reset(max(0, time.Until(idleUntil), time.Until(retryUntil)))
			poll = timer.C
		}
		select {
		case <-ctx.Done():
			return nil
		case event := <-completed:
			timer.Stop()
			delete(active, event.RunID)
			w.report(event)
			if event.Err != nil {
				backOff()
			} else if !retryUntil.After(time.Now()) {
				retryDelay = w.config.PollMin
			}
			// A freed slot can poll again even if the last scan was idle.
			idleDelay = w.config.PollMin
			idleUntil = time.Time{}
		case <-poll:
			page, err := w.poll(ctx, options)
			if err != nil {
				backOff()
				continue
			}
			options.After = page.Next
			admitted := w.admit(ctx, page.Runs, active, completed)
			if page.Next == (DueCursor{}) {
				idleUntil = time.Now().Add(idleDelay)
				if !admitted {
					idleDelay = w.nextDelay(idleDelay)
				}
			}
		}
	}
	return nil
}

// nextDelay doubles a delay without overflowing or exceeding the configured cap.
func (w *Worker) nextDelay(delay time.Duration) time.Duration {
	return delay + min(delay, w.config.PollMax-delay)
}

// poll keeps skipped records visible while the admission loop follows the cursor.
func (w *Worker) poll(ctx context.Context, options DueOptions) (DuePage, error) {
	started := time.Now()
	page, err := w.engine.ListDue(ctx, options)
	w.report(WorkerEvent{Operation: "poll", Err: err, Due: len(page.Runs), Duration: time.Since(started)})
	for _, issue := range page.Skipped {
		w.report(WorkerEvent{Operation: "skip", RunID: issue.ID, Err: issue.Err})
	}
	return page, err
}

// admit avoids claiming a run twice locally, even if its lease becomes due again.
func (w *Worker) admit(ctx context.Context, runs []Snapshot, active map[string]struct{}, completed chan<- WorkerEvent) bool {
	admitted := false
	for _, run := range runs {
		if _, running := active[run.ID]; running {
			continue
		}
		active[run.ID] = struct{}{}
		admitted = true
		go func() { completed <- w.advance(ctx, run) }()
	}
	return admitted
}

// advance detaches admitted work from shutdown while keeping its lease budget.
func (w *Worker) advance(ctx context.Context, run Snapshot) WorkerEvent {
	if ctx.Err() != nil {
		return WorkerEvent{RunID: run.ID}
	}
	started := time.Now()
	lag := w.engine.now().Sub(run.DueAt)
	advance, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.engine.lease)
	defer cancel()
	err := w.engine.Advance(advance, run.ID)
	return WorkerEvent{Operation: "advance", RunID: run.ID, Err: err, Lag: lag, Duration: time.Since(started)}
}

// report keeps an observer panic from interrupting worker recovery.
func (w *Worker) report(event WorkerEvent) {
	if event.Operation != "" && w.config.Observe != nil {
		defer func() { _ = recover() }()
		w.config.Observe(event)
	}
}
