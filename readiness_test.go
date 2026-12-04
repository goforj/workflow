package workflow

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// TestGuardedDefinition verifies typed starts, read-only replay, and drift fences.
func TestGuardedDefinition(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	producer, now := testEngine(t, store)
	config := Config{Clock: producer.now}
	const definition = Definition[int, int]("invoice.v1")
	const invalid = Definition[int, int]("")
	_, err := invalid.Start(ctx, producer, "invoice", 7)
	check(t, err, ErrInvalid)
	first, err := definition.Start(ctx, producer, "invoice", 7)
	check(t, err, nil)
	repeated, err := definition.Start(ctx, producer, "invoice", 7)
	check(t, err, nil)
	if first != StartedNew || repeated != StartedExisting {
		t.Fatalf("start outcomes: %s, %s", first, repeated)
	}
	_, err = definition.Start(ctx, producer, "invoice", 8)
	check(t, err, ErrConflict)
	_, err = definition.Result(ctx, producer, "missing")
	check(t, err, ErrNotFound)
	_, err = invalid.Result(ctx, producer, "invoice")
	check(t, err, ErrConflict)
	_, err = definition.Result(ctx, producer, "invoice")
	check(t, err, ErrClosed)
	check(t, producer.CheckReplay(ctx, "missing"), ErrNotFound)
	check(t, producer.CheckReplay(ctx, "invoice"), ErrDefinition)
	called := 0
	handler := func(name string) func(*Run, int) (int, error) {
		return func(r *Run, amount int) (int, error) {
			if err := r.Do(name, func(context.Context) error { called++; return nil }); err != nil {
				return 0, err
			}
			return amount, r.Sleep("review", time.Hour)
		}
	}
	original, err := New(store, config)
	check(t, err, nil)
	check(t, definition.Register(original, handler("notify")), nil)
	check(t, original.CheckReplay(ctx, "invoice"), nil)
	check(t, original.Advance(ctx, "invoice"), nil)
	before, err := original.InspectRevision(ctx, "invoice")
	check(t, err, nil)
	check(t, original.CheckReplay(ctx, "invoice"), nil)
	for _, candidate := range []func(*Run, int) (int, error){
		handler("renamed"),
		func(*Run, int) (int, error) { return 0, nil },
		func(r *Run, _ int) (int, error) { return 0, r.Sleep("notify", time.Second) },
	} {
		worker, err := New(store, config)
		check(t, err, nil)
		check(t, definition.Register(worker, candidate), nil)
		check(t, worker.CheckReplay(ctx, "invoice"), ErrReplay)
	}
	after, err := original.InspectRevision(ctx, "invoice")
	check(t, err, nil)
	if before.Revision != after.Revision || called != 1 || !after.Guarded {
		t.Fatalf("read-only replay changed the run: %+v, effects %d", after, called)
	}
	now.Add(int64(time.Hour))
	check(t, original.Advance(ctx, "invoice"), nil)
	value, err := definition.Result(ctx, original, "invoice")
	check(t, err, nil)
	if value != 7 || called != 1 {
		t.Fatalf("result = %d, effects = %d", value, called)
	}
	check(t, original.Purge(ctx, "invoice"), nil)
	check(t, original.CheckReplay(ctx, "invoice"), ErrPurged)
	check(t, original.Start(ctx, "second", string(definition), 7), nil)
	_, err = definition.Start(ctx, producer, "third", 7)
	check(t, err, nil)
	check(t, original.Advance(ctx, "third"), nil)
	replacement, err := New(store, config)
	check(t, err, nil)
	check(t, definition.Register(replacement, handler("renamed")), nil)
	now.Add(int64(time.Hour))
	check(t, replacement.Advance(ctx, "third"), nil)
	got := assertStatus(t, original, "third", Failed)
	if got.Failure != "workflow checkpoint replay mismatch" || called != 2 {
		t.Fatalf("guarded advance = %+v, effects = %d", got, called)
	}
}

// TestClientStartUsesTypedRegistration checks replay fences through the shared client.
func TestClientStartUsesTypedRegistration(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	original, _ := testEngine(t, store)
	const approval = Definition[int, int]("approval.v1")
	const reply = Signal[int]("decision")
	handler := func(run *Run, _ int) (int, error) { return reply.Await(run) }
	check(t, approval.Register(original, handler), nil)
	var client Client = original
	check(t, client.Start(ctx, "guarded", string(approval), 1), nil)
	check(t, client.Start(ctx, "guarded", string(approval), 1), nil)
	check(t, original.Advance(ctx, "guarded"), nil)
	assertStatus(t, original, "guarded", Waiting)

	legacy, err := New(store, Config{Clock: original.now})
	check(t, err, nil)
	check(t, RegisterResult(legacy, string(approval), handler), nil)
	check(t, legacy.Start(ctx, "legacy", string(approval), 1), nil)
	check(t, legacy.Advance(ctx, "legacy"), nil)
	check(t, client.Start(ctx, "legacy", string(approval), 1), ErrConflict)
	_, err = approval.Start(ctx, original, "legacy", 1)
	check(t, err, ErrConflict)
	view, err := original.InspectRevision(ctx, "legacy")
	check(t, err, nil)
	if view.Guarded || view.Run.Status != Waiting {
		t.Fatalf("legacy run changed: %+v", view)
	}

	replacement, err := New(store, Config{Clock: original.now})
	check(t, err, nil)
	check(t, approval.Register(replacement, func(run *Run, input int) (int, error) {
		if err := run.Do("inserted step", func(context.Context) error {
			t.Error("incompatible worker ran an external step")
			return nil
		}); err != nil {
			return 0, err
		}
		return handler(run, input)
	}), nil)
	check(t, reply.Send(ctx, client, "guarded", 42), nil)
	check(t, replacement.Advance(ctx, "guarded"), nil)
	if failed := assertStatus(t, original, "guarded", Failed); failed.Failure != "workflow checkpoint replay mismatch" {
		t.Fatalf("failure = %q", failed.Failure)
	}
	check(t, reply.Send(ctx, client, "legacy", 43), nil)
	check(t, original.Advance(ctx, "legacy"), nil)
	assertStatus(t, original, "legacy", Completed)
}

// TestLegacyReplayChecksUnvisitedOperations uses old unordered state without rewriting it.
func TestLegacyReplayChecksUnvisitedOperations(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	original, _ := testEngine(t, store)
	check(t, Register(original, "legacy", func(r *Run, _ int) error {
		return r.Sleep("hold", time.Hour)
	}), nil)
	check(t, original.Start(ctx, "run", "legacy", 0), nil)
	check(t, original.Advance(ctx, "run"), nil)
	check(t, original.CheckReplay(ctx, "run"), nil)
	replacement, _ := testEngine(t, store)
	check(t, Register(replacement, "legacy", func(r *Run, _ int) error {
		return r.Sleep("renamed", time.Hour)
	}), nil)
	check(t, replacement.CheckReplay(ctx, "run"), ErrReplay)
	broken, _ := testEngine(t, store)
	check(t, Register(broken, "legacy", func(*Run, int) error { return errors.New("failure") }), nil)
	check(t, original.Start(ctx, "pending", "legacy", 0), nil)
	check(t, broken.CheckReplay(ctx, "pending"), ErrReplay)
}

// TestRetryFailedFencesTheObservedFailure covers ambiguous writes on both sides of commit.
func TestRetryFailedFencesTheObservedFailure(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	worker, _ := testEngine(t, store)
	boom := errors.New("failed")
	check(t, Register(worker, "job", func(*Run, int) error { return boom }), nil)
	check(t, worker.Start(ctx, "run", "job", 0), nil)
	check(t, worker.Advance(ctx, "run"), nil)
	first, err := worker.InspectRevision(ctx, "run")
	check(t, err, nil)
	rejected, _ := testEngine(t, interceptedStore{Store: store, beforeUpdate: func(Record) (bool, error) {
		return false, boom
	}})
	check(t, rejected.RetryFailed(ctx, "run", first.Revision, "rejected"), ErrCommitUnknown)
	check(t, worker.RetryFailed(ctx, "run", 0, "invalid"), ErrInvalid)
	check(t, worker.RetryFailed(ctx, "run", first.Revision, "accepted"), nil)
	check(t, worker.Advance(ctx, "run"), nil)
	latest, err := worker.InspectRevision(ctx, "run")
	check(t, err, nil)
	check(t, worker.RetryFailed(ctx, "run", first.Revision, "rejected"), ErrConflict)
	check(t, worker.RetryFailed(ctx, "run", first.Revision, "accepted"), nil)
	check(t, worker.RetryFailed(ctx, "run", latest.Revision, "accepted"), ErrConflict)
	assertStatus(t, worker, "run", Failed)
}

// TestHandledFailuresReplayStableCategories verifies both single-attempt and permanent branches.
func TestHandledFailuresReplayStableCategories(t *testing.T) {
	for _, category := range []error{ErrStepFailed, ErrPermanent} {
		t.Run(category.Error(), func(t *testing.T) {
			ctx := t.Context()
			e, now := testEngine(t, NewMemoryStore())
			calls := 0
			var seen []error
			check(t, Register(e, "test", func(r *Run, _ int) error {
				err := r.Do("provider", func(context.Context) error {
					calls++
					cause := errors.New("private")
					if category == ErrPermanent {
						return Permanent(cause)
					}
					return cause
				})
				seen = append(seen, err)
				if errors.Is(err, category) {
					return r.Sleep("follow up", time.Hour)
				}
				return err
			}), nil)
			check(t, e.Start(ctx, "run", "test", 0), nil)
			check(t, e.Advance(ctx, "run"), nil)
			now.Add(int64(time.Hour))
			check(t, e.Advance(ctx, "run"), nil)
			assertStatus(t, e, "run", Completed)
			if calls != 1 || !slices.Equal(seen, []error{category, category}) {
				t.Fatalf("calls = %d, errors = %v", calls, seen)
			}
		})
	}
}

// TestGuardedRepeatedLeaseLossSettles verifies recovery attempts remain bounded.
func TestGuardedRepeatedLeaseLossSettles(t *testing.T) {
	ctx := t.Context()
	e, now := testEngine(t, NewMemoryStore())
	const definition = Definition[int, int]("test")
	calls := 0
	check(t, definition.Register(e, func(r *Run, _ int) (int, error) {
		return 1, r.Do("overrun", func(context.Context) error {
			calls++
			now.Add(int64(e.lease))
			return nil
		})
	}), nil)
	_, err := definition.Start(ctx, e, "run", 0)
	check(t, err, nil)
	for range maxClaimLosses {
		check(t, e.Advance(ctx, "run"), ErrLeaseLost)
	}
	check(t, e.Advance(ctx, "run"), nil)
	view, err := e.InspectRevision(ctx, "run")
	check(t, err, nil)
	if view.Run.Status != Failed || view.ClaimLosses != maxClaimLosses || calls != maxClaimLosses {
		t.Fatalf("lease losses: %+v, calls = %d", view, calls)
	}
}

// TestSearchRunsReportsBadRecords preserves a usable cursor when strict listing fails.
func TestSearchRunsReportsBadRecords(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	e, _ := testEngine(t, store)
	for _, record := range []Record{
		{ID: " malformed", Revision: 1, State: []byte(`{"version":1}`)},
		{ID: "b", Revision: 1, State: []byte(`{"version":99}`)},
		{ID: "c", Revision: 1, State: []byte(`{"version":1,"status":"pending","definition":"ready"}`)},
	} {
		_, err := store.Create(ctx, record)
		check(t, err, nil)
	}
	page, err := e.SearchRuns(ctx, ListOptions{PageSize: 2})
	check(t, err, nil)
	if len(page.Skipped) != 2 || page.NextAfterID != "b" {
		t.Fatalf("search page = %+v", page)
	}
	check(t, page.Skipped[0].Err, ErrState)
	check(t, page.Skipped[1].Err, ErrStateVersion)
	page, err = e.SearchRuns(ctx, ListOptions{AfterID: page.NextAfterID})
	check(t, err, nil)
	if len(page.Runs) != 1 || page.Runs[0].ID != "c" {
		t.Fatalf("healthy page = %+v", page)
	}
}

// TestTimedInboxReplaysDeadlineAndKeepsLateMessages checks both deadline outcomes.
func TestTimedInboxReplaysDeadlineAndKeepsLateMessages(t *testing.T) {
	for _, timely := range []bool{true, false} {
		name := "late"
		if timely {
			name = "timely"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			e, now := testEngine(t, NewMemoryStore())
			const inbox = Inbox[int]("reviews")
			const definition = Definition[int, int]("test.v1")
			handle := func(r *Run, _ int) (int, error) {
				first, received, err := inbox.NextWithin(r, "first", time.Minute)
				if err != nil {
					return 0, err
				}
				if received {
					return first, r.Sleep("finish", time.Minute)
				}
				return inbox.Next(r, "late")
			}
			check(t, definition.Register(e, handle), nil)
			_, err := definition.Start(ctx, e, "run", 0)
			check(t, err, nil)
			check(t, e.Advance(ctx, "run"), nil)
			check(t, e.CheckReplay(ctx, "run"), nil)
			alternate, err := New(e.store, Config{Clock: e.now})
			check(t, err, nil)
			check(t, definition.Register(alternate, func(r *Run, _ int) (int, error) {
				return inbox.Next(r, "first")
			}), nil)
			check(t, alternate.CheckReplay(ctx, "run"), ErrReplay)
			offset := time.Minute
			if timely {
				offset -= time.Nanosecond
			}
			now.Add(int64(offset))
			check(t, inbox.Send(ctx, e, "run", "review-1", 7), nil)
			now.Add(int64(time.Nanosecond))
			check(t, e.Advance(ctx, "run"), nil)
			if timely {
				assertStatus(t, e, "run", Waiting)
				now.Add(int64(time.Minute))
				check(t, e.Advance(ctx, "run"), nil)
			}
			result, err := definition.Result(ctx, e, "run")
			check(t, err, nil)
			if result != 7 {
				t.Fatalf("result = %d", result)
			}
			view, err := e.InspectRevision(ctx, "run")
			check(t, err, nil)
			want := CheckpointTimedOut
			if timely {
				want = CheckpointCompleted
			}
			if view.Checkpoints[0].Status != want {
				t.Fatalf("timed checkpoint = %+v, want %s", view.Checkpoints[0], want)
			}
			check(t, e.CheckReplay(ctx, "run"), nil)
		})
	}
	_, _, err := Inbox[int]("invalid").NextWithin(nil, "first", 0)
	check(t, err, ErrInvalid)
}

// TestTimedInboxWriteFailureLeavesTheSameReadPending verifies recovery from a lost acknowledgement.
func TestTimedInboxWriteFailureLeavesTheSameReadPending(t *testing.T) {
	ctx := t.Context()
	store := &lostAcknowledgementStore{MemoryStore: NewMemoryStore(), write: errors.New("response lost")}
	e, _ := testEngine(t, store)
	const inbox = Inbox[int]("reviews")
	const definition = Definition[int, int]("test.v1")
	worker, err := New(store.MemoryStore, Config{Clock: e.now})
	check(t, err, nil)
	check(t, definition.Register(e, func(r *Run, _ int) (int, error) {
		store.lost = true
		value, _, err := inbox.NextWithin(r, "first", time.Minute)
		return value, err
	}), nil)
	check(t, definition.Register(worker, func(r *Run, _ int) (int, error) {
		value, _, err := inbox.NextWithin(r, "first", time.Minute)
		return value, err
	}), nil)
	_, err = definition.Start(ctx, e, "run", 0)
	check(t, err, nil)
	check(t, inbox.Send(ctx, e, "run", "early", 42), nil)
	err = e.Advance(ctx, "run")
	check(t, err, ErrCommitUnknown)
	check(t, worker.CheckReplay(ctx, "run"), nil)
}

// TestRetryFailedReconcilesCommittedReceipt checks an accepted command after another failure.
func TestRetryFailedReconcilesCommittedReceipt(t *testing.T) {
	ctx := t.Context()
	store := &lostAcknowledgementStore{MemoryStore: NewMemoryStore(), write: errors.New("response lost")}
	e, _ := testEngine(t, store)
	const definition = Definition[int, int]("test.v1")
	check(t, definition.Register(e, func(r *Run, _ int) (int, error) {
		return 0, r.Do("effect", func(context.Context) error { return errors.New("provider unavailable") })
	}), nil)
	_, err := definition.Start(ctx, e, "run", 1)
	check(t, err, nil)
	check(t, e.Advance(ctx, "run"), nil)
	view, err := e.InspectRevision(ctx, "run")
	check(t, err, nil)
	store.lost = true
	check(t, e.RetryFailed(ctx, "run", view.Revision, "operator-1"), ErrCommitUnknown)
	check(t, e.Advance(ctx, "run"), nil)
	check(t, e.RetryFailed(ctx, "run", view.Revision, "operator-1"), nil)
	assertStatus(t, e, "run", Failed)
}

// TestCappedRetryBackoff preserves the original policy across worker deployments.
func TestCappedRetryBackoff(t *testing.T) {
	ctx := t.Context()
	e, now := testEngine(t, NewMemoryStore())
	const definition = Definition[int, int]("test.v1")
	handle := func(policy StepOption) func(*Run, int) (int, error) {
		return func(r *Run, _ int) (int, error) {
			return 0, r.Do("effect", func(context.Context) error { return errors.New("provider unavailable") }, policy)
		}
	}
	if WithRetryBackoff(2, time.Second, 0) != (StepOption{}) {
		t.Fatal("invalid backoff policy passed validation")
	}
	check(t, definition.Register(e, handle(WithRetryBackoff(5, time.Second, 3*time.Second))), nil)
	_, err := definition.Start(ctx, e, "run", 0)
	check(t, err, nil)
	check(t, e.Advance(ctx, "run"), nil)
	replacement, err := New(e.store, Config{Clock: e.now})
	check(t, err, nil)
	check(t, definition.Register(replacement, handle(WithRetryBackoff(2, time.Minute, time.Hour))), nil)
	for _, delay := range []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second} {
		view, err := e.InspectRevision(ctx, "run")
		check(t, err, nil)
		if view.Run.Status != Waiting || view.Run.DueAt.Sub(e.now()) != delay {
			t.Fatalf("view = %+v, want delay %v", view, delay)
		}
		now.Add(int64(delay))
		check(t, replacement.Advance(ctx, "run"), nil)
	}
	assertStatus(t, e, "run", Failed)
}

// TestStepBudgetAndObserver distinguishes callback timeouts from expired claims.
func TestStepBudgetAndObserver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		e, err := New(NewMemoryStore(), Config{Lease: time.Second})
		check(t, err, nil)
		var observed []StepEvent
		e.SetStepObserver(func(event StepEvent) {
			observed = append(observed, event)
			panic("observer unavailable")
		})
		const definition = Definition[int, int]("test.v1")
		check(t, definition.Register(e, func(r *Run, mode int) (int, error) {
			return 0, r.Do("effect", func(ctx context.Context) error {
				if mode == 1 {
					panic("provider panic")
				}
				<-ctx.Done()
				return ctx.Err()
			})
		}), nil)
		for i, id := range []string{"deadline", "panic"} {
			_, err := definition.Start(ctx, e, id, i)
			check(t, err, nil)
			check(t, e.Advance(ctx, id), nil)
		}
		view, err := e.InspectRevision(ctx, "deadline")
		check(t, err, nil)
		if view.Run.Status != Failed || view.ClaimLosses != 0 || view.StepFailures["effect"] != StepDeadline ||
			view.Checkpoints[0].FailedAttempts != 1 || len(observed) != 2 ||
			observed[0].Failure != StepDeadline || observed[0].Duration != 500*time.Millisecond || observed[1].Failure != StepPanicked {
			t.Fatalf("view = %+v, events = %+v", view, observed)
		}
	})
}

// TestGuardedStepReservationFailureBlocksAnExternalCall verifies the pre-effect write is required.
func TestGuardedStepReservationFailureBlocksAnExternalCall(t *testing.T) {
	ctx := t.Context()
	store := &lostAcknowledgementStore{MemoryStore: NewMemoryStore(), write: errors.New("response lost")}
	e, _ := testEngine(t, store)
	const definition = Definition[int, int]("test.v1")
	check(t, definition.Register(e, func(r *Run, _ int) (int, error) {
		store.lost = true
		return 0, r.Do("effect", func(context.Context) error {
			t.Error("callback ran after an uncertain reservation write")
			return nil
		})
	}), nil)
	_, err := definition.Start(ctx, e, "run", 0)
	check(t, err, nil)
	check(t, e.Advance(ctx, "run"), ErrCommitUnknown)

	bad, err := New(store.MemoryStore, Config{Clock: e.now})
	check(t, err, nil)
	check(t, definition.Register(bad, func(r *Run, _ int) (int, error) {
		_ = r.Do("renamed", func(context.Context) error {
			t.Error("renamed callback ran")
			return nil
		})
		return 0, r.Do("another", func(context.Context) error {
			t.Error("ignored replay mismatch allowed another effect")
			return nil
		})
	}), nil)
	check(t, bad.CheckReplay(ctx, "run"), ErrReplay)
}

// TestOversizedStepFailureReplaysTheRedactedLimit checks a saved encoding failure.
func TestOversizedStepFailureReplaysTheRedactedLimit(t *testing.T) {
	e, now := testEngine(t, NewMemoryStore())
	const definition = Definition[int, int]("test.v1")
	calls := 0
	check(t, definition.Register(e, func(r *Run, _ int) (int, error) {
		_, err := Step(r, "oversized", func(context.Context) (string, error) {
			calls++
			return strings.Repeat("x", maxValueSize), nil
		})
		check(t, err, ErrLimit)
		check(t, err, ErrPermanent)
		return 42, r.Sleep("follow up", time.Minute)
	}), nil)
	_, err := definition.Start(t.Context(), e, "run", 0)
	check(t, err, nil)
	check(t, e.Advance(t.Context(), "run"), nil)
	now.Add(int64(time.Minute))
	check(t, e.Advance(t.Context(), "run"), nil)
	assertStatus(t, e, "run", Completed)
	if calls != 1 {
		t.Fatalf("oversized callback called %d times", calls)
	}
}

// TestRetryFailedPreservesAnEarlierHandledFailure keeps the branch before the failed step stable.
func TestRetryFailedPreservesAnEarlierHandledFailure(t *testing.T) {
	ctx := t.Context()
	e, _ := testEngine(t, NewMemoryStore())
	const definition = Definition[int, int]("test.v1")
	var declined, exported int
	ready := false
	check(t, definition.Register(e, func(r *Run, _ int) (int, error) {
		err := r.Do("preferred provider", func(context.Context) error {
			declined++
			return errors.New("provider unavailable")
		})
		if !errors.Is(err, ErrStepFailed) {
			return 0, err
		}
		err = r.Do("export via fallback", func(context.Context) error {
			exported++
			if !ready {
				return errors.New("ledger unavailable")
			}
			return nil
		})
		if err != nil {
			return 0, fmt.Errorf("could not export: %w", err)
		}
		return 42, nil
	}), nil)
	_, err := definition.Start(ctx, e, "run", 0)
	check(t, err, nil)
	check(t, e.Advance(ctx, "run"), nil)
	before, err := e.InspectRevision(ctx, "run")
	check(t, err, nil)
	if before.FailedStep != "export via fallback" {
		t.Fatalf("terminal step = %q", before.FailedStep)
	}
	ready = true
	check(t, e.RetryFailed(ctx, "run", before.Revision, "ledger-restored"), nil)
	check(t, e.CheckReplay(ctx, "run"), nil)
	check(t, e.Advance(ctx, "run"), nil)
	got, err := definition.Result(ctx, e, "run")
	check(t, err, nil)
	if got != 42 || declined != 1 || exported != 2 {
		t.Fatalf("result = %d, provider attempts = %d, exports = %d", got, declined, exported)
	}
}
