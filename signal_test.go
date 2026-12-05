package workflow

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

// TestTypedSignalAwait exercises delivery before, during, and after the wait is saved.
func TestTypedSignalAwait(t *testing.T) {
	type decision struct{ Approved bool }
	const approval = Signal[decision]("approval")
	for _, timing := range []string{"early", "while parking", "after parking"} {
		t.Run(timing, func(t *testing.T) {
			ctx := t.Context()
			var engine *Engine
			intercept := timing == "while parking"
			store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
				var state runState
				check(t, json.Unmarshal(record.State, &state), nil)
				if intercept && state.Status == Waiting {
					intercept = false
					check(t, approval.Send(ctx, engine, "run", decision{true}), nil)
				}
				return true, nil
			}}
			engine, _ = testEngine(t, store)
			check(t, RegisterResult(engine, "review.v1", func(run *Run, _ int) (decision, error) {
				return approval.Await(run)
			}), nil)
			check(t, engine.Start(ctx, "run", "review.v1", 0), nil)
			if timing == "early" {
				check(t, approval.Send(ctx, engine, "run", decision{true}), nil)
			}
			check(t, engine.Advance(ctx, "run"), nil)
			if timing != "early" {
				waiting := assertStatus(t, engine, "run", Waiting)
				if waiting.WaitingFor != string(approval) {
					t.Fatalf("wait = %+v", waiting)
				}
				if timing == "after parking" {
					due, err := engine.Due(ctx, 1)
					check(t, err, nil)
					if len(due) != 0 || !waiting.DueAt.IsZero() {
						t.Fatalf("deadline-free run was scheduled: %+v, due %v", waiting, due)
					}
					check(t, approval.Send(ctx, engine, "run", decision{true}), nil)
				}
				// begin engine-due
				due, err := engine.Due(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(due, []string{"run"}) {
					t.Fatalf("signal stranded the run: %v", due)
				}
				// end engine-due
				check(t, engine.Advance(ctx, "run"), nil)
			}
			var got decision
			check(t, engine.Result(ctx, "run", &got), nil)
			if !got.Approved {
				t.Fatalf("decision = %+v", got)
			}
			check(t, approval.Send(ctx, engine, "run", decision{true}), nil)
			check(t, approval.Send(ctx, engine, "run", decision{false}), ErrConflict)
		})
	}
}

// TestLegacySignalRejectsWaitModeChange keeps incompatible checkpoints from resuming.
func TestLegacySignalRejectsWaitModeChange(t *testing.T) {
	const approval = Signal[bool]("approval")
	ctx := t.Context()
	store := NewMemoryStore()
	engine, now := testEngine(t, store)
	check(t, Register(engine, "review.v1", func(run *Run, _ int) error {
		_, _, err := approval.Wait(run, time.Hour)
		return err
	}), nil)
	check(t, engine.Start(ctx, "run", "review.v1", 0), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	assertStatus(t, engine, "run", Waiting)
	replacement, err := New(store, Config{Clock: engine.now})
	check(t, err, nil)
	check(t, Register(replacement, "review.v1", func(run *Run, _ int) error {
		_, err := approval.Await(run)
		check(t, err, ErrState)
		return err
	}), nil)
	now.Add(int64(time.Hour))
	check(t, replacement.Advance(ctx, "run"), nil)
	assertStatus(t, replacement, "run", Failed)
}

// TestAwaitRejectsMissingSavedValue prevents an unreadable indefinite wait from completing.
func TestAwaitRejectsMissingSavedValue(t *testing.T) {
	const approval = Signal[bool]("approval")
	run := &Run{
		ctx: t.Context(), checking: true, used: make(map[string]struct{}),
		initial: runState{History: map[string]historyEntry{
			string(approval): {Kind: "signal", Resolved: true},
		}},
	}
	_, err := approval.Await(run)
	check(t, err, ErrState)
}

// TestTimedSignalRejectsZeroTimeout keeps indefinite waits explicit.
func TestTimedSignalRejectsZeroTimeout(t *testing.T) {
	engine, _ := testEngine(t, NewMemoryStore())
	check(t, Register(engine, "review.v1", func(run *Run, _ int) error {
		_, _, err := Signal[bool]("approval").Wait(run, 0)
		check(t, err, ErrInvalid)
		return err
	}), nil)
	check(t, engine.Start(t.Context(), "run", "review.v1", 0), nil)
	check(t, engine.Advance(t.Context(), "run"), nil)
	assertStatus(t, engine, "run", Failed)
}
