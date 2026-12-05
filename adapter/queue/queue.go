// Package queueadapter advances durable workflows on GoForj Queue workers.
package queueadapter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/workflow"
)

// DefaultRedeliveryDelay is the retry window for a due run after one scheduler
// reserves an attempt to publish its job.
const DefaultRedeliveryDelay = 30 * time.Second

// Adapter dispatches workflow advancements while the workflow store retains schedule ownership.
type Adapter struct {
	engine          *workflow.Engine
	queue           *queue.Queue
	jobType         string
	publish         func(context.Context, queue.Job) error
	redeliveryDelay time.Duration
	definitions     map[string]struct{}
	scanLimit       int

	scanMu sync.Mutex
	after  workflow.DueCursor
}

// New binds the caller-owned queue and engine to an application-specific job type.
func New(engine *workflow.Engine, q *queue.Queue, jobType string) (*Adapter, error) {
	if engine == nil || q == nil || jobType == "" {
		return nil, workflow.ErrInvalid
	}
	return &Adapter{
		engine: engine, queue: q, jobType: jobType, redeliveryDelay: DefaultRedeliveryDelay,
		publish: func(ctx context.Context, job queue.Job) error {
			_, err := q.WithContext(ctx).Dispatch(job)
			return err
		},
	}, nil
}

// WithPublisher returns a copy that uses the caller's queue routing and
// publication lifecycle while keeping the original worker registration.
func (a *Adapter) WithPublisher(publish func(context.Context, queue.Job) error) (*Adapter, error) {
	if publish == nil {
		return nil, workflow.ErrInvalid
	}
	scheduler := a.scheduler()
	scheduler.publish = publish
	return scheduler, nil
}

// WithRedeliveryDelay returns a copy that waits delay between publication
// attempts for an unchanged, still-due run. Use the same delay on each scheduler.
func (a *Adapter) WithRedeliveryDelay(delay time.Duration) (*Adapter, error) {
	if delay <= 0 {
		return nil, workflow.ErrInvalid
	}
	scheduler := a.scheduler()
	scheduler.redeliveryDelay = delay
	return scheduler, nil
}

// WithDefinitions returns a scheduler that reserves runs only for the named
// definitions. The destination workers must register those definitions. The
// scheduler's engine can be producer-only. DispatchDue requires a paged store
// when definitions are specified.
func (a *Adapter) WithDefinitions(names ...string) (*Adapter, error) {
	if len(names) == 0 {
		return nil, workflow.ErrInvalid
	}
	definitions := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name == "" || strings.TrimSpace(name) != name {
			return nil, workflow.ErrInvalid
		}
		definitions[name] = struct{}{}
	}
	scheduler := a.scheduler()
	scheduler.definitions = definitions
	return scheduler, nil
}

// WithScanLimit sets the number of due records a scheduler can examine in one
// DispatchDue call. Use a larger scan limit when a shared store has unrelated
// runs ahead of a route. The DispatchDue argument still caps publication.
func (a *Adapter) WithScanLimit(limit int) (*Adapter, error) {
	if limit < 1 {
		return nil, workflow.ErrInvalid
	}
	scheduler := a.scheduler()
	scheduler.scanLimit = limit
	return scheduler, nil
}

// scheduler copies immutable configuration and starts an independent scan.
func (a *Adapter) scheduler() *Adapter {
	return &Adapter{
		engine: a.engine, queue: a.queue, jobType: a.jobType,
		publish: a.publish, redeliveryDelay: a.redeliveryDelay,
		definitions: a.definitions, scanLimit: a.scanLimit,
	}
}

// Register binds the job handler on worker processes before they start consuming.
func (a *Adapter) Register() {
	a.queue.Register(a.jobType, func(ctx context.Context, message queue.Message) error {
		var payload advancePayload
		if err := message.Bind(&payload); err != nil {
			return err
		}
		if payload.RunID == "" {
			return workflow.ErrInvalid
		}
		return a.engine.Advance(ctx, payload.RunID)
	})
}

type advancePayload struct {
	RunID string `json:"run_id"`
}

// DispatchDue submits up to limit due runs. By default it examines up to limit
// records. WithScanLimit supplies a separate scan budget.
// With a paged store, the next call continues after the current batch.
// Call it periodically to recover from missed deliveries.
func (a *Adapter) DispatchDue(ctx context.Context, limit int) error {
	if limit < 1 {
		return workflow.ErrInvalid
	}
	ids, skipped, err := a.due(ctx, limit)
	if err != nil {
		return err
	}
	var dispatchErrors []error
	for _, issue := range skipped {
		dispatchErrors = append(dispatchErrors, fmt.Errorf("skip due workflow %q: %w", issue.ID, issue.Err))
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(dispatchErrors, err)...)
		}
		reserved, err := a.engine.ReserveDue(ctx, id, a.redeliveryDelay)
		if err != nil {
			dispatchErrors = append(dispatchErrors, fmt.Errorf("reserve workflow advance %q: %w", id, err))
			continue
		}
		if !reserved {
			continue
		}
		job := queue.NewJob(a.jobType).Payload(advancePayload{RunID: id})
		if err := a.publish(ctx, job); err != nil {
			dispatchErrors = append(dispatchErrors, fmt.Errorf("dispatch workflow advance %q: %w", id, err))
		}
	}
	return errors.Join(dispatchErrors...)
}

// due advances only the scan cursor under the lock because publishing can block
// or call application code.
func (a *Adapter) due(ctx context.Context, limit int) ([]string, []workflow.DueIssue, error) {
	a.scanMu.Lock()
	defer a.scanMu.Unlock()
	var ids []string
	var skipped []workflow.DueIssue
	after := a.after
	remaining := a.scanLimit
	if remaining == 0 {
		remaining = limit
	}
	for remaining > 0 && len(ids) < limit {
		page, err := a.engine.ListDue(ctx, workflow.DueOptions{After: after, PageSize: min(remaining, 200)})
		if errors.Is(err, workflow.ErrUnsupported) && a.definitions == nil {
			ids, err := a.engine.Due(ctx, min(remaining, limit))
			return ids, nil, err
		}
		if err != nil {
			return nil, nil, err
		}
		skipped = append(skipped, page.Skipped...)
		after = page.Next
		for i, run := range page.Runs {
			if _, routed := a.definitions[run.Definition]; a.definitions == nil || routed {
				ids = append(ids, run.ID)
			}
			if len(ids) == limit && i+1 < len(page.Runs) {
				// Resume within this page so later matches remain eligible.
				after = workflow.DueCursor{DueAt: run.DueAt, ID: run.ID}
				break
			}
		}
		if after.DueAt.IsZero() {
			break
		}
		remaining -= len(page.Runs) + len(page.Skipped)
	}
	a.after = after
	return ids, skipped, nil
}
