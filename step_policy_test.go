package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"
)

// TestStepTimeoutPreservesPolicy verifies that a replacement respects the
// original per-attempt timeout and reuses the same external operation key.
func TestStepTimeoutPreservesPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		store := NewMemoryStore()
		engine, now := testEngine(t, store)
		var steps []StepInfo
		handle := func(timeout time.Duration) func(*Run, int) (string, error) {
			return func(run *Run, _ int) (string, error) {
				return Step(run, "quote", func(ctx context.Context) (string, error) {
					info, ok := CurrentStep(ctx)
					if !ok || info.RunID != "order" || info.Name != "quote" || info.Key == "" {
						t.Fatalf("step metadata = %+v, %v", info, ok)
					}
					steps = append(steps, info)
					deadline, ok := ctx.Deadline()
					if !ok || deadline.Sub(time.Now()) != time.Second {
						t.Fatalf("step budget = %v, %v", deadline.Sub(time.Now()), ok)
					}
					if info.Attempt == 1 {
						<-ctx.Done()
						return "late quote", nil
					}
					return "current quote", nil
				}, WithTimeout(timeout), WithRetry(2, time.Hour))
			}
		}
		if _, ok := CurrentStep(ctx); ok {
			t.Fatal("outer context contains step metadata")
		}
		check(t, RegisterResult(engine, "quote.v1", handle(time.Second)), nil)
		check(t, engine.Start(ctx, "order", "quote.v1", 1), nil)
		check(t, engine.Advance(ctx, "order"), nil)
		assertStatus(t, engine, "order", Waiting)

		now.Add(int64(time.Hour))
		replacement, err := New(store, Config{Clock: engine.now})
		check(t, err, nil)
		check(t, RegisterResult(replacement, "quote.v1", handle(2*time.Second)), nil)
		check(t, replacement.Advance(ctx, "order"), nil)
		var value string
		check(t, replacement.Result(ctx, "order", &value), nil)
		if value != "current quote" || len(steps) != 2 || steps[0].Key != steps[1].Key || steps[1].Attempt != 2 {
			t.Fatalf("result = %q, attempts = %+v", value, steps)
		}
	})
}

// TestInvalidStepTimeout rejects invalid or repeated deadlines before external work.
func TestInvalidStepTimeout(t *testing.T) {
	for _, options := range [][]StepOption{{WithTimeout(0)}, {WithTimeout(time.Second), WithTimeout(time.Minute)}} {
		e, _ := testEngine(t, NewMemoryStore())
		check(t, Register(e, "test", func(run *Run, _ int) error {
			err := run.Do("request", func(context.Context) error {
				t.Fatal("ran an invalid step")
				return nil
			}, options...)
			check(t, err, ErrInvalid)
			return err
		}), nil)
		check(t, e.Start(t.Context(), "run", "test", 0), nil)
		check(t, e.Advance(t.Context(), "run"), nil)
		assertStatus(t, e, "run", Failed)
	}
}

// TestPermanentStepFailure checks crash recovery and safe inspection of a rejected step.
func TestPermanentStepFailure(t *testing.T) {
	ctx := t.Context()
	cause := errors.New("private validation detail")
	writeErr := errors.New("worker stopped before final state")
	interrupted := true
	store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
		var state runState
		check(t, json.Unmarshal(record.State, &state), nil)
		if state.Status == Failed && interrupted {
			interrupted = false
			return false, writeErr
		}
		return true, nil
	}}
	e, now := testEngine(t, store)
	var calls []StepInfo
	check(t, Register(e, "request.v1", func(run *Run, _ int) error {
		err := run.Do("submit", func(ctx context.Context) error {
			info, _ := CurrentStep(ctx)
			calls = append(calls, info)
			if len(calls) == 1 {
				return Permanent(cause)
			}
			return Permanent(nil)
		}, WithRetry(5, time.Minute))
		if len(calls) == 1 {
			check(t, err, ErrPermanent)
		}
		return err
	}), nil)
	check(t, e.Start(ctx, "order", "request.v1", 0), nil)
	check(t, e.Advance(ctx, "order"), writeErr)
	now.Add(int64(time.Minute))
	check(t, e.Advance(ctx, "order"), nil)
	details, err := e.InspectRun(ctx, "order")
	check(t, err, nil)
	want := []CheckpointSummary{{Name: "submit", Kind: CheckpointAction, Status: CheckpointFailed, FailedAttempts: 1, MaxAttempts: 5}}
	if details.Run.Failure != "step failed permanently" || !reflect.DeepEqual(details.Checkpoints, want) || len(calls) != 1 {
		t.Fatalf("details = %+v, calls = %+v", details, calls)
	}
	check(t, e.Retry(ctx, "order"), nil)
	check(t, e.Advance(ctx, "order"), nil)
	assertStatus(t, e, "order", Completed)
	if len(calls) != 2 || calls[0] != calls[1] {
		t.Fatalf("operator retry changed external operation identity: %+v", calls)
	}
}

// TestUnencodableStepResult verifies that invalid output does not repeat a side effect.
func TestUnencodableStepResult(t *testing.T) {
	e, _ := testEngine(t, NewMemoryStore())
	check(t, Register(e, "test", func(run *Run, _ int) error {
		_, err := Step(run, "request", func(context.Context) (chan int, error) {
			return make(chan int), nil
		}, WithRetry(2, time.Minute))
		check(t, err, ErrInvalid)
		return err
	}), nil)
	check(t, e.Start(t.Context(), "order", "test", 0), nil)
	check(t, e.Advance(t.Context(), "order"), nil)
	assertStatus(t, e, "order", Failed)
}
