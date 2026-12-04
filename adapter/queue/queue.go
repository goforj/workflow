// Package queueadapter advances durable workflows on GoForj Queue workers.
package queueadapter

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/goforj/queue"
	"github.com/goforj/workflow"
)

// Adapter dispatches workflow advancements while the workflow store retains schedule ownership.
type Adapter struct {
	engine  *workflow.Engine
	queue   *queue.Queue
	jobType string
	publish func(context.Context, queue.Job) error

	scanMu sync.Mutex
	after  workflow.DueCursor
}

// New binds the caller-owned queue and engine to an application-specific job type.
func New(engine *workflow.Engine, q *queue.Queue, jobType string) (*Adapter, error) {
	if engine == nil || q == nil || jobType == "" {
		return nil, workflow.ErrInvalid
	}
	return &Adapter{
		engine: engine, queue: q, jobType: jobType,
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
	return &Adapter{engine: a.engine, queue: a.queue, jobType: a.jobType, publish: publish}, nil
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

// DispatchDue submits one batch of due runs. With a paged store, each call
// continues the deadline scan so an unreadable run does not block later work.
// Call it periodically to recover from missed or duplicate deliveries.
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
		job := queue.NewJob(a.jobType).Payload(advancePayload{RunID: id})
		if err := a.publish(ctx, job); err != nil {
			dispatchErrors = append(dispatchErrors, fmt.Errorf("dispatch workflow advance: %w", err))
		}
	}
	return errors.Join(dispatchErrors...)
}

// due advances only the scan cursor under the lock. Publishing can block or
// call application code, and an unsuccessful publish remains due next scan.
func (a *Adapter) due(ctx context.Context, limit int) ([]string, []workflow.DueIssue, error) {
	a.scanMu.Lock()
	defer a.scanMu.Unlock()
	var ids []string
	var skipped []workflow.DueIssue
	after := a.after
	for remaining := limit; remaining > 0; {
		page, err := a.engine.ListDue(ctx, workflow.DueOptions{After: after, PageSize: min(remaining, 200)})
		if errors.Is(err, workflow.ErrUnsupported) {
			ids, err := a.engine.Due(ctx, limit)
			return ids, nil, err
		}
		if err != nil {
			return nil, nil, err
		}
		for _, run := range page.Runs {
			ids = append(ids, run.ID)
		}
		skipped = append(skipped, page.Skipped...)
		after = page.Next
		if after.DueAt.IsZero() {
			break
		}
		remaining -= len(page.Runs) + len(page.Skipped)
	}
	a.after = after
	return ids, skipped, nil
}
