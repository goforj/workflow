package workflow

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"
)

// TestReplayRejectsSignalWaitModeChange keeps an in-flight wait on its original policy.
func TestReplayRejectsSignalWaitModeChange(t *testing.T) {
	for _, originallyTimed := range []bool{false, true} {
		t.Run(fmt.Sprintf("timed=%t", originallyTimed), func(t *testing.T) {
			ctx := t.Context()
			store := NewMemoryStore()
			original, now := testEngine(t, store)
			candidate, err := New(store, Config{Clock: original.now})
			check(t, err, nil)
			const approval = Definition[int, bool]("approval.v1")
			const decision = Signal[bool]("decision")
			timed := func(run *Run, _ int) (bool, error) {
				value, _, err := decision.Wait(run, time.Minute)
				return value, err
			}
			indefinite := func(run *Run, _ int) (bool, error) { return decision.Await(run) }
			before, after := indefinite, timed
			if originallyTimed {
				before, after = timed, indefinite
			}
			check(t, approval.Register(original, before), nil)
			check(t, approval.Register(candidate, after), nil)
			_, err = approval.Start(ctx, original, "run", 0)
			check(t, err, nil)
			check(t, original.Advance(ctx, "run"), nil)
			assertStatus(t, original, "run", Waiting)
			check(t, candidate.CheckReplay(ctx, "run"), ErrReplay)
			if originallyTimed {
				now.Add(int64(time.Minute))
			} else {
				check(t, decision.Send(ctx, original, "run", true), nil)
			}
			check(t, candidate.Advance(ctx, "run"), nil)
			if view := assertStatus(t, candidate, "run", Failed); view.Failure != "workflow checkpoint replay mismatch" {
				t.Fatalf("wait mode failure = %q", view.Failure)
			}
			check(t, original.Retry(ctx, "run"), nil)
			check(t, original.Advance(ctx, "run"), nil)
			result, err := approval.Result(ctx, original, "run")
			check(t, err, nil)
			if result != !originallyTimed {
				t.Fatalf("original wait result = %t", result)
			}
		})
	}
}

// TestReplayKeepsSignalDeadlineAcrossDurationChanges preserves compatible wait changes.
func TestReplayKeepsSignalDeadlineAcrossDurationChanges(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	original, now := testEngine(t, store)
	candidate, err := New(store, Config{Clock: original.now})
	check(t, err, nil)
	const approval = Definition[int, bool]("approval.v1")
	const decision = Signal[bool]("decision")
	handler := func(timeout time.Duration) func(*Run, int) (bool, error) {
		return func(run *Run, _ int) (bool, error) {
			_, received, err := decision.Wait(run, timeout)
			return received, err
		}
	}
	check(t, approval.Register(original, handler(time.Minute)), nil)
	check(t, approval.Register(candidate, handler(time.Hour)), nil)
	_, err = approval.Start(ctx, original, "run", 0)
	check(t, err, nil)
	check(t, original.Advance(ctx, "run"), nil)
	check(t, candidate.CheckReplay(ctx, "run"), nil)
	now.Add(int64(time.Minute))
	check(t, candidate.Advance(ctx, "run"), nil)
	received, err := approval.Result(ctx, candidate, "run")
	check(t, err, nil)
	if received {
		t.Fatal("the original deadline did not time out")
	}
}

// TestReplayRejectsNullablePayloadTypeChanges prevents a saved null from becoming a business value.
func TestReplayRejectsNullablePayloadTypeChanges(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	original, _ := testEngine(t, store)
	candidate, _ := testEngine(t, store)
	const originalInput = Definition[*bool, string]("input.v1")
	const candidateInput = Definition[bool, string]("input.v1")
	const approval = Definition[string, bool]("approval.v1")
	const decision = Signal[bool]("ready")
	check(t, originalInput.Register(original, func(_ *Run, input *bool) (string, error) {
		if input == nil {
			return "unset", nil
		}
		return "decided", nil
	}), nil)
	check(t, candidateInput.Register(candidate, func(*Run, bool) (string, error) {
		t.Error("candidate workflow received an incompatible input")
		return "", nil
	}), nil)
	check(t, approval.Register(original, func(run *Run, _ string) (bool, error) {
		score, err := Step(run, "risk score", func(context.Context) (*int, error) { return nil, nil })
		if err != nil {
			return false, err
		}
		_, err = decision.Await(run)
		return score == nil, err
	}), nil)
	check(t, approval.Register(candidate, func(run *Run, _ string) (bool, error) {
		_, err := Step(run, "risk score", func(context.Context) (int, error) {
			t.Error("candidate repeated a saved step")
			return 0, nil
		})
		if err != nil {
			return false, err
		}
		return decision.Await(run)
	}), nil)

	_, err := originalInput.Start(ctx, original, "input", nil)
	check(t, err, nil)
	check(t, candidate.CheckReplay(ctx, "input"), ErrReplay)
	check(t, candidate.Advance(ctx, "input"), nil)
	assertStatus(t, candidate, "input", Failed)
	check(t, original.Retry(ctx, "input"), nil)
	check(t, original.Advance(ctx, "input"), nil)
	value, err := originalInput.Result(ctx, original, "input")
	check(t, err, nil)
	if value != "unset" {
		t.Fatalf("original input result = %q", value)
	}

	_, err = approval.Start(ctx, original, "checkpoint", "expense")
	check(t, err, nil)
	check(t, original.Advance(ctx, "checkpoint"), nil)
	check(t, decision.Send(ctx, original, "checkpoint", true), nil)
	check(t, candidate.CheckReplay(ctx, "checkpoint"), ErrReplay)
	check(t, candidate.Advance(ctx, "checkpoint"), nil)
	view, err := candidate.InspectRevision(ctx, "checkpoint")
	check(t, err, nil)
	if view.Run.Status != Failed || view.FailedStep != "risk score" {
		t.Fatalf("checkpoint failure = %+v", view)
	}
	check(t, original.RetryFailed(ctx, "checkpoint", view.Revision, "restore-reader"), nil)
	check(t, original.Advance(ctx, "checkpoint"), nil)
	needsReview, err := approval.Result(ctx, original, "checkpoint")
	check(t, err, nil)
	if !needsReview {
		t.Fatal("the original reader lost the nullable result")
	}
}

// TestCheckReplayBufferedSignal checks which delivery a live advance would select.
func TestCheckReplayBufferedSignal(t *testing.T) {
	for _, fixture := range []struct {
		name    string
		timeout time.Duration
		arrival time.Duration
		pending bool
		want    error
	}{
		{name: "pending early delivery", timeout: time.Hour, pending: true, want: ErrReplay},
		{name: "parked indefinitely", want: ErrReplay},
		{name: "valid before saved deadline", timeout: time.Hour, arrival: time.Hour - time.Nanosecond, want: ErrReplay},
		{name: "excluded at saved deadline", timeout: time.Hour, arrival: time.Hour},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			ctx := t.Context()
			store := NewMemoryStore()
			original, now := testEngine(t, store)
			candidate, err := New(store, Config{Clock: original.now})
			check(t, err, nil)
			const approval = Definition[string, int]("approval.v1")
			check(t, approval.Register(original, func(run *Run, _ string) (int, error) {
				_, _, err := waitForSignal[string](run, "decision", fixture.timeout)
				return 0, err
			}), nil)
			effects := 0
			check(t, approval.Register(candidate, func(run *Run, _ string) (int, error) {
				_, _, err := waitForSignal[int](run, "decision", fixture.timeout)
				if err != nil {
					return 0, err
				}
				return 0, run.Do("export", func(context.Context) error {
					effects++
					return nil
				})
			}), nil)
			_, err = approval.Start(ctx, original, "run", "expense")
			check(t, err, nil)
			if !fixture.pending {
				check(t, original.Advance(ctx, "run"), nil)
				assertStatus(t, original, "run", Waiting)
			}
			now.Add(int64(fixture.arrival))
			check(t, original.Signal(ctx, "run", "decision", "approved"), nil)
			before, err := store.Load(ctx, "run")
			check(t, err, nil)
			check(t, candidate.CheckReplay(ctx, "run"), fixture.want)
			after, err := store.Load(ctx, "run")
			check(t, err, nil)
			if effects != 0 || before.Revision != after.Revision || !bytes.Equal(before.State, after.State) {
				t.Fatal("preflight changed the run or performed an effect")
			}
		})
	}
}

// TestCheckReplayBufferedInbox verifies that preview reads use the stored position.
func TestCheckReplayBufferedInbox(t *testing.T) {
	for _, parkFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("saved_first_read=%t", parkFirst), func(t *testing.T) {
			ctx := t.Context()
			store := NewMemoryStore()
			original, _ := testEngine(t, store)
			candidate, err := New(store, Config{Clock: original.now})
			check(t, err, nil)
			const approval = Definition[string, int]("approval.v1")
			const reviews = Inbox[string]("reviews")
			check(t, approval.Register(original, func(run *Run, _ string) (int, error) {
				if _, err := reviews.Next(run, "first review"); err != nil {
					return 0, err
				}
				_, err := reviews.Next(run, "second review")
				return 0, err
			}), nil)
			var first string
			check(t, approval.Register(candidate, func(run *Run, _ string) (int, error) {
				value, err := reviews.Next(run, "first review")
				if err != nil {
					return 0, err
				}
				first = value
				const updated = Inbox[int]("reviews")
				return updated.Next(run, "second review")
			}), nil)
			_, err = approval.Start(ctx, original, "run", "expense")
			check(t, err, nil)
			check(t, reviews.Send(ctx, original, "run", "one", "first decision"), nil)
			if parkFirst {
				check(t, original.Advance(ctx, "run"), nil)
				assertStatus(t, original, "run", Waiting)
			}
			check(t, reviews.Send(ctx, original, "run", "two", "second decision"), nil)
			before, err := store.Load(ctx, "run")
			check(t, err, nil)
			check(t, candidate.CheckReplay(ctx, "run"), ErrReplay)
			after, err := store.Load(ctx, "run")
			check(t, err, nil)
			if first != "first decision" || before.Revision != after.Revision || !bytes.Equal(before.State, after.State) {
				t.Fatalf("unexpected preview, first = %q, revision = %d (was %d)", first, after.Revision, before.Revision)
			}
		})
	}
}

// TestCheckReplayKeepsLateInboxMessage verifies that a timeout leaves the next read available.
func TestCheckReplayKeepsLateInboxMessage(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	original, now := testEngine(t, store)
	candidate, err := New(store, Config{Clock: original.now})
	check(t, err, nil)
	const approval = Definition[string, string]("approval.v1")
	const reviews = Inbox[string]("reviews")
	check(t, approval.Register(original, func(run *Run, _ string) (string, error) {
		value, _, err := reviews.NextWithin(run, "early review", time.Hour)
		return value, err
	}), nil)
	var received string
	check(t, approval.Register(candidate, func(run *Run, _ string) (string, error) {
		const early = Inbox[int]("reviews")
		_, ready, err := early.NextWithin(run, "early review", time.Hour)
		if err != nil || ready {
			return "", err
		}
		received, err = reviews.Next(run, "late review")
		return received, err
	}), nil)
	_, err = approval.Start(ctx, original, "run", "expense")
	check(t, err, nil)
	check(t, original.Advance(ctx, "run"), nil)
	assertStatus(t, original, "run", Waiting)
	now.Add(int64(time.Hour - time.Nanosecond))
	check(t, candidate.CheckReplay(ctx, "run"), nil)
	if received != "" {
		t.Fatalf("preflight crossed a pending deadline: %q", received)
	}
	now.Add(1)
	check(t, reviews.Send(ctx, original, "run", "late", "decision"), nil)
	before, err := store.Load(ctx, "run")
	check(t, err, nil)
	check(t, candidate.CheckReplay(ctx, "run"), nil)
	after, err := store.Load(ctx, "run")
	check(t, err, nil)
	if received != "decision" || before.Revision != after.Revision || !bytes.Equal(before.State, after.State) {
		t.Fatalf("late delivery preview = %q, revision = %d (was %d)", received, after.Revision, before.Revision)
	}
}

type countingReplayStore struct {
	Store
	loads int
}

// Load counts full-state reads without counting writes or due scans.
func (s *countingReplayStore) Load(ctx context.Context, id string) (Record, error) {
	s.loads++
	return s.Store.Load(ctx, id)
}

// TestReplayUsesClaimSnapshot measures the reads for a checkpoint-heavy resume.
func TestReplayUsesClaimSnapshot(t *testing.T) {
	ctx := t.Context()
	store := &countingReplayStore{Store: NewMemoryStore()}
	engine, now := testEngine(t, store)
	calls := 0
	check(t, Register(engine, "export", func(run *Run, count int) error {
		for index := range count {
			if err := run.Do(fmt.Sprintf("write-%d", index), func(context.Context) error {
				calls++
				return nil
			}); err != nil {
				return err
			}
		}
		return run.Sleep("wait", time.Hour)
	}), nil)
	check(t, engine.Start(ctx, "run", "export", 64), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	store.loads = 0
	now.Add(int64(time.Hour))
	check(t, engine.Advance(ctx, "run"), nil)
	if store.loads != 4 || calls != 64 {
		t.Fatalf("replay used %d full reads and %d total calls, want 4 reads and 64 calls", store.loads, calls)
	}
	assertStatus(t, engine, "run", Completed)
}

// TestReplayRespectsLocalCancellationAndLease verifies replay still stops promptly.
func TestReplayRespectsLocalCancellationAndLease(t *testing.T) {
	for _, want := range []error{context.Canceled, ErrLeaseLost} {
		t.Run(want.Error(), func(t *testing.T) {
			ctx := t.Context()
			engine, now := testEngine(t, NewMemoryStore())
			advanceCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			resuming := false
			check(t, Register(engine, "export", func(run *Run, _ int) error {
				if resuming {
					if want == context.Canceled {
						cancel()
					} else {
						now.Add(int64(engine.lease))
					}
				}
				if err := run.Do("completed", func(context.Context) error { return nil }); err != nil {
					return err
				}
				return run.Sleep("wait", time.Hour)
			}), nil)
			check(t, engine.Start(ctx, "run", "export", 0), nil)
			check(t, engine.Advance(ctx, "run"), nil)
			resuming = true
			now.Add(int64(time.Hour))
			check(t, engine.Advance(advanceCtx, "run"), want)
			assertStatus(t, engine, "run", Running)
		})
	}
}

// TestReplayCannotUseRevokedClaim fences writes and new effects after snapshot replay.
func TestReplayCannotUseRevokedClaim(t *testing.T) {
	for _, nextEffect := range []bool{false, true} {
		t.Run(fmt.Sprintf("next effect %t", nextEffect), func(t *testing.T) {
			ctx := t.Context()
			engine, now := testEngine(t, NewMemoryStore())
			resuming := false
			newEffect := false
			check(t, Register(engine, "export", func(run *Run, _ int) error {
				if resuming {
					if err := engine.Cancel(ctx, run.ID()); err != nil {
						return err
					}
				}
				if err := run.Do("completed", func(context.Context) error { return nil }); err != nil {
					return err
				}
				if !resuming {
					return run.Sleep("wait", time.Hour)
				}
				if nextEffect {
					return run.Do("new effect", func(context.Context) error {
						newEffect = true
						return nil
					})
				}
				return nil
			}), nil)
			check(t, engine.Start(ctx, "run", "export", 0), nil)
			check(t, engine.Advance(ctx, "run"), nil)
			resuming = true
			now.Add(int64(time.Hour))
			check(t, engine.Advance(ctx, "run"), ErrLeaseLost)
			assertStatus(t, engine, "run", Canceled)
			if newEffect {
				t.Fatal("started an effect with a revoked claim")
			}
		})
	}
}
