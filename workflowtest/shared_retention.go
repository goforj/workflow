package workflowtest

import (
	"context"
	"errors"
	"time"

	"github.com/goforj/workflow"
)

// retainedStore joins the operations needed to check retention across connections.
type retainedStore interface {
	workflow.Store
	workflow.RetentionStore
}

// CheckSharedRetention checks retention through two connections to one empty
// disposable store. It verifies that a stale purge candidate cannot erase a
// retried run and that removed payloads leave their run ID reserved.
func CheckSharedRetention(ctx context.Context, first, second workflow.Store) error {
	writer, canWrite := first.(retainedStore)
	reader, canRead := second.(retainedStore)
	if !canWrite || !canRead {
		return workflow.ErrUnsupported
	}
	at := time.Date(2026, 12, 3, 19, 22, 49, 11, time.UTC)
	return errors.Join(checkFinishIndex(ctx, writer, reader, at), checkRetryDuringPrune(ctx, writer, reader, at))
}

// checkFinishIndex verifies that record revisions fence every index update.
func checkFinishIndex(ctx context.Context, writer, reader retainedStore, at time.Time) error {
	const id = "retention-index"
	started := workflow.Record{ID: id, Revision: 1, DueAt: at, State: []byte("active")}
	terminal := workflow.Record{ID: id, Revision: 2, State: []byte("finished")}
	created, createErr := writer.Create(ctx, started)
	finished, finishErr := writer.UpdateFinished(ctx, terminal, at)
	listed, listErr := reader.Finished(ctx, at, 1)
	before, beforeErr := reader.Finished(ctx, at.Add(-time.Nanosecond), 1)
	stale, staleErr := reader.UpdateFinished(ctx, terminal, time.Time{})
	stillListed, stillErr := writer.Finished(ctx, at, 1)
	terminal.Revision++
	terminal.State = []byte("superseded")
	updated, updateErr := reader.Update(ctx, terminal)
	current, currentErr := writer.Load(ctx, id)
	remaining, remainingErr := writer.Finished(ctx, at, 1)
	want := []workflow.FinishedRun{{ID: id, Revision: 2}}
	return errors.Join(
		expectStore("create retention fixture", created, createErr, true, nil),
		expectStore("settle and index revision", finished, finishErr, true, nil),
		expectStore("read indexed revision", listed, listErr, want, nil),
		expectStore("exclude finish one nanosecond later", len(before), beforeErr, 0, nil),
		expectStore("reject stale retention clear", stale, staleErr, false, nil),
		expectStore("keep indexed revision after stale clear", stillListed, stillErr, want, nil),
		expectStore("supersede indexed revision", updated, updateErr, true, nil),
		expectStore("read superseding state", current, currentErr, terminal, nil),
		expectStore("hide superseded revision from retention", len(remaining), remainingErr, 0, nil),
	)
}

type selectionHook struct {
	retainedStore
	after func() error
}

// Finished lets another connection act after candidates have been read and released.
func (s selectionHook) Finished(ctx context.Context, through time.Time, limit int) ([]workflow.FinishedRun, error) {
	runs, err := s.retainedStore.Finished(ctx, through, limit)
	if err != nil {
		return nil, err
	}
	return runs, s.after()
}

// checkRetryDuringPrune refails a run after it was selected, before the prune can write.
func checkRetryDuringPrune(ctx context.Context, writer, reader retainedStore, at time.Time) error {
	const refailed, purged, definition = "retention-retry", "retention-prune", "retention.v1"
	clock := workflow.Config{Clock: func() time.Time { return at }}
	worker, newErr := workflow.New(writer, clock)
	// Retry from the writer connection after the reader has selected both old revisions.
	pruner, pruneErr := workflow.New(selectionHook{retainedStore: reader, after: func() error {
		at = at.Add(time.Nanosecond)
		return errors.Join(worker.RetryWithID(ctx, refailed, "operator-retry"), worker.Advance(ctx, refailed))
	}}, clock)
	if err := errors.Join(newErr, pruneErr); err != nil {
		return err
	}
	failure := errors.New("fixture failure")
	registerErr := workflow.Register(worker, definition, func(*workflow.Run, string) error { return failure })
	startErr := worker.Start(ctx, refailed, definition, "payload")
	advanceErr := worker.Advance(ctx, refailed)
	startPurgeErr := worker.Start(ctx, purged, definition, "payload")
	advancePurgeErr := worker.Advance(ctx, purged)
	removed, removeErr := pruner.Prune(ctx, at, 2)
	older, olderErr := reader.Finished(ctx, at.Add(-time.Nanosecond), 2)
	fresh, freshErr := reader.Finished(ctx, at, 2)
	refailedRecord, loadErr := reader.Load(ctx, refailed)
	visible, inspectErr := pruner.Inspect(ctx, purged)
	newStartErr := worker.Start(ctx, purged, definition, "payload")
	newRetryErr := worker.Retry(ctx, purged)
	return errors.Join(registerErr, startErr, advanceErr, startPurgeErr, advancePurgeErr, loadErr,
		expectStore("prune only unchanged candidate", removed, removeErr, 1, nil),
		expectStore("leave no candidates before new failure", len(older), olderErr, 0, nil),
		expectStore("index replacement failure", fresh, freshErr, []workflow.FinishedRun{{ID: refailed, Revision: refailedRecord.Revision}}, nil),
		expectStore("keep purged status visible", visible.Status, inspectErr, workflow.Failed, nil),
		expectStore("reserve purged run ID", false, newStartErr, false, workflow.ErrPurged),
		expectStore("reject retry after purge wins", false, newRetryErr, false, workflow.ErrPurged),
	)
}
