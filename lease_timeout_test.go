package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"
)

type reservedStepStore struct {
	*MemoryStore
	afterReserve func()
}

// Update lets an operator change the run after the step reservation commits.
func (s reservedStepStore) Update(ctx context.Context, record Record) (bool, error) {
	committed, err := s.MemoryStore.Update(ctx, record)
	if committed && record.Revision == 3 {
		s.afterReserve()
	}
	return committed, err
}

// TestCanceledReservationSkipsCallback exercises a cancellation during the reservation acknowledgement.
func TestCanceledReservationSkipsCallback(t *testing.T) {
	ctx := t.Context()
	memory := NewMemoryStore()
	operator, _ := testEngine(t, memory)
	worker, err := New(reservedStepStore{MemoryStore: memory, afterReserve: func() {
		check(t, operator.Cancel(ctx, "run"), nil)
		assertStatus(t, operator, "run", Canceled)
	}}, Config{Clock: operator.now})
	check(t, err, nil)
	const definition = Definition[int, int]("export.v1")
	check(t, definition.Register(worker, func(r *Run, _ int) (int, error) {
		_ = r.Do("send export", func(context.Context) error {
			t.Error("a canceled reservation started an external call")
			return nil
		})
		return 0, nil
	}), nil)
	_, err = definition.Start(ctx, worker, "run", 0)
	check(t, err, nil)
	check(t, worker.Advance(ctx, "run"), ErrLeaseLost)
	assertStatus(t, operator, "run", Canceled)
}

type delayedClaimReadStore struct {
	*MemoryStore
	afterRead func()
}

// Load models a successful storage read whose response arrives after the caller cancels.
func (s delayedClaimReadStore) Load(ctx context.Context, id string) (Record, error) {
	record, err := s.MemoryStore.Load(ctx, id)
	if err == nil && record.Revision == 2 {
		s.afterRead()
	}
	return record, err
}

// TestCanceledCallbackContextSkipsWork prevents invocation with an expired attempt context.
func TestCanceledCallbackContextSkipsWork(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	memory := NewMemoryStore()
	e, _ := testEngine(t, delayedClaimReadStore{MemoryStore: memory, afterRead: cancel})
	check(t, Register(e, "export.v1", func(r *Run, _ int) error {
		return r.Do("send export", func(context.Context) error {
			t.Error("callback started after the caller canceled")
			return nil
		})
	}), nil)
	check(t, e.Start(ctx, "run", "export.v1", 0), nil)
	check(t, e.Advance(ctx, "run"), context.Canceled)
	operator, _ := testEngine(t, memory)
	view, err := operator.InspectRevision(t.Context(), "run")
	check(t, err, nil)
	if view.Run.Status != Running || len(view.Checkpoints) != 0 {
		t.Fatalf("interrupted callback changed the claim: %+v", view)
	}
}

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
