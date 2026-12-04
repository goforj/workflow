package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"
)

// TestStepTimeoutRejectsAnImpossibleLease prevents repeated claims that can
// never give the attempt its configured timeout.
func TestStepTimeoutRejectsAnImpossibleLease(t *testing.T) {
	for _, timeout := range []time.Duration{time.Second, 2 * time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			ctx := t.Context()
			e, err := New(NewMemoryStore(), Config{Lease: time.Second})
			check(t, err, nil)
			check(t, Register(e, "ledger.v1", func(run *Run, _ int) error {
				err := run.Do("post ledger", func(context.Context) error {
					t.Error("impossible timeout ran an external callback")
					return nil
				}, WithTimeout(timeout), WithRetry(2, time.Second))
				check(t, err, ErrInvalid)
				return err
			}), nil)
			check(t, e.Start(ctx, "report", "ledger.v1", 0), nil)
			check(t, e.Advance(ctx, "report"), nil)
			details, err := e.InspectRun(ctx, "report")
			check(t, err, nil)
			if details.Run.Status != Failed || details.Run.Failure != "step timeout must be shorter than the worker lease" || len(details.Checkpoints) != 0 {
				t.Fatalf("unsupported timeout produced %+v", details)
			}
		})
	}
}

// TestLeaseTimeoutPreservesRetryBudget separates the remaining claim from a
// step timeout, including the time taken to deliver the claim observer event.
func TestLeaseTimeoutPreservesRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		e, err := New(NewMemoryStore(), Config{Lease: 2 * time.Second})
		check(t, err, nil)
		const timeout = 1500 * time.Millisecond
		var attempts []int
		var budgets []time.Duration
		check(t, Register(e, "ledger.v1", func(run *Run, _ int) error {
			return run.Do("post ledger", func(ctx context.Context) error {
				info, ok := CurrentStep(ctx)
				deadline, hasDeadline := ctx.Deadline()
				if !ok || !hasDeadline {
					t.Fatalf("missing attempt info or deadline: %+v %s", info, deadline)
				}
				attempts = append(attempts, info.Attempt)
				budgets = append(budgets, time.Until(deadline))
				if len(attempts) == 3 {
					return nil
				}
				<-ctx.Done()
				return ctx.Err()
			}, WithTimeout(timeout), WithRetry(2, time.Second))
		}), nil)
		e.SetObserver(func(_ context.Context, event Event) {
			if event.Run.Status == Running {
				time.Sleep(time.Second)
			}
		})

		check(t, e.Start(ctx, "report", "ledger.v1", 0), nil)
		check(t, e.Advance(ctx, "report"), ErrLeaseLost)
		details, err := e.InspectRun(ctx, "report")
		check(t, err, nil)
		if details.Run.Status != Running || len(details.Checkpoints) != 0 || !details.Run.DueAt.Equal(time.Now()) {
			t.Fatalf("expired lease spent an attempt or moved its deadline: %+v", details)
		}

		e.SetObserver(nil)
		check(t, e.Advance(ctx, "report"), nil)
		details, err = e.InspectRun(ctx, "report")
		check(t, err, nil)
		if details.Run.Status != Waiting || len(details.Checkpoints) != 1 || details.Checkpoints[0].FailedAttempts != 1 {
			t.Fatalf("step timeout did not schedule a retry: %+v", details)
		}
		time.Sleep(time.Second)
		check(t, e.Advance(ctx, "report"), nil)
		assertStatus(t, e, "report", Completed)
		if !reflect.DeepEqual(attempts, []int{1, 1, 2}) || !reflect.DeepEqual(budgets, []time.Duration{time.Second, timeout, timeout}) {
			t.Fatalf("attempts = %v, budgets = %v", attempts, budgets)
		}
	})
}

// TestExpiredClaimSkipsHandler keeps a delayed worker from starting a definition.
func TestExpiredClaimSkipsHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		e, err := New(NewMemoryStore(), Config{Lease: time.Second})
		check(t, err, nil)
		var calls int
		check(t, Register(e, "ledger.v1", func(*Run, int) error { calls++; return nil }), nil)
		e.SetObserver(func(_ context.Context, event Event) {
			if event.Run.Status == Running {
				time.Sleep(time.Second)
			}
		})
		check(t, e.Start(ctx, "report", "ledger.v1", 0), nil)
		check(t, e.Advance(ctx, "report"), ErrLeaseLost)
		if calls != 0 {
			t.Fatalf("expired claim invoked %d handlers", calls)
		}
		e.SetObserver(nil)
		check(t, e.Advance(ctx, "report"), nil)
		assertStatus(t, e, "report", Completed)
	})
}

// TestCallerDeadlineDoesNotConsumeAnAttempt retains caller cancellation semantics.
func TestCallerDeadlineDoesNotConsumeAnAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, err := New(NewMemoryStore(), Config{Lease: 3 * time.Second})
		check(t, err, nil)
		check(t, Register(e, "ledger.v1", func(run *Run, _ int) error {
			return run.Do("post ledger", func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			}, WithTimeout(2*time.Second), WithRetry(2, time.Second))
		}), nil)
		check(t, e.Start(t.Context(), "report", "ledger.v1", 0), nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := e.Advance(ctx, "report"); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrLeaseLost) {
			t.Fatalf("caller deadline returned %v", err)
		}
		details, err := e.InspectRun(t.Context(), "report")
		check(t, err, nil)
		if details.Run.Status != Running || len(details.Checkpoints) != 0 {
			t.Fatalf("caller deadline spent an attempt: %+v", details)
		}
	})
}
