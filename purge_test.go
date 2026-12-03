package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
)

// TestPurgeRemovesTerminalPayloadsAndReservesID verifies compact terminal state
// and prevents an old start from running the business process again.
func TestPurgeRemovesTerminalPayloadsAndReservesID(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	engine, _ := testEngine(t, store)
	const approval = Signal[string]("approval")
	const secret = "private approval content"
	calls := 0
	check(t, RegisterResult(engine, "review.v1", func(run *Run, input string) (string, error) {
		if err := run.Do("private step", func(context.Context) error { calls++; return nil }); err != nil {
			return "", err
		}
		return approval.Await(run)
	}), nil)
	check(t, engine.Start(ctx, "review", "review.v1", secret), nil)
	check(t, engine.Purge(ctx, "review"), ErrClosed)
	check(t, engine.Advance(ctx, "review"), nil)
	check(t, engine.Purge(ctx, "review"), ErrClosed)
	check(t, approval.Send(ctx, engine, "review", secret), nil)
	check(t, engine.Advance(ctx, "review"), nil)
	before := assertStatus(t, engine, "review", Completed)
	check(t, engine.Purge(ctx, "review"), nil)
	record, err := store.Load(ctx, "review")
	check(t, err, nil)
	if bytes.Contains(record.State, []byte(secret)) || bytes.Contains(record.State, []byte("private step")) {
		t.Fatalf("purge left workflow data: %s", record.State)
	}
	check(t, engine.Purge(ctx, "review"), nil)
	again, err := store.Load(ctx, "review")
	check(t, err, nil)
	if record.Revision != again.Revision {
		t.Fatalf("repeated purge changed revision from %d to %d", record.Revision, again.Revision)
	}
	details, err := engine.InspectRun(ctx, "review")
	check(t, err, nil)
	if details.Run != before || len(details.Checkpoints) != 0 {
		t.Fatalf("purged run details = %+v", details)
	}
	var result string
	check(t, engine.Result(ctx, "review", &result), ErrPurged)
	check(t, engine.Start(ctx, "review", "review.v1", secret), ErrPurged)
	check(t, approval.Send(ctx, engine, "review", secret), ErrClosed)
	check(t, engine.Advance(ctx, "review"), nil)
	if calls != 1 {
		t.Fatalf("external work repeated %d times", calls)
	}
}

// TestPurgeFailedRunCannotBeRetried keeps the visible failure after dropping its data.
func TestPurgeFailedRunCannotBeRetried(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, NewMemoryStore())
	check(t, Register(engine, "report.v1", func(*Run, int) error { return errors.New("ledger unavailable") }), nil)
	check(t, engine.Start(ctx, "report", "report.v1", 0), nil)
	check(t, engine.Advance(ctx, "report"), nil)
	check(t, engine.Purge(ctx, "report"), nil)
	check(t, engine.Retry(ctx, "report"), ErrPurged)
	assertStatus(t, engine, "report", Failed)
}

// TestPurgeDoesNotDiscardConcurrentRetry checks that a reclaim wins over stale cleanup.
func TestPurgeDoesNotDiscardConcurrentRetry(t *testing.T) {
	ctx := t.Context()
	var engine *Engine
	store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
		var state runState
		check(t, json.Unmarshal(record.State, &state), nil)
		if state.Purged {
			check(t, engine.Retry(ctx, record.ID), nil)
		}
		return true, nil
	}}
	engine, _ = testEngine(t, store)
	check(t, Register(engine, "report.v1", func(*Run, int) error { return errors.New("ledger unavailable") }), nil)
	check(t, engine.Start(ctx, "report", "report.v1", 0), nil)
	check(t, engine.Advance(ctx, "report"), nil)
	check(t, engine.Purge(ctx, "report"), ErrClosed)
	assertStatus(t, engine, "report", Pending)
}
