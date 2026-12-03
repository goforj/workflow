// Package queueadapter advances durable workflows on GoForj Queue workers.
package queueadapter

import (
	"context"
	"errors"
	"fmt"

	"github.com/goforj/queue"
	"github.com/goforj/workflow"
)

// Adapter dispatches workflow advancements while the workflow store retains schedule ownership.
type Adapter struct {
	engine  *workflow.Engine
	queue   *queue.Queue
	jobType string
	publish func(context.Context, queue.Job) error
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
	copy := *a
	copy.publish = publish
	return &copy, nil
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

// DispatchDue submits one batch of due runs. Call it periodically to recover
// pending runs even when a queue delivery is lost. A repeated job can safely
// reach another worker while the first one holds a claim.
func (a *Adapter) DispatchDue(ctx context.Context, limit int) error {
	ids, err := a.engine.Due(ctx, limit)
	if err != nil {
		return err
	}
	var dispatchErrors []error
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
