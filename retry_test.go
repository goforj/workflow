package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
)

// TestDurableStepRetry preserves delays, successful checkpoints, and attempt counts.
func TestDurableStepRetry(t *testing.T) {
	e, now := testEngine(t, NewMemoryStore())
	ctx := t.Context()
	requests, attempts := 0, 0
	var report []int
	handle := func(run *Run, _ string) error {
		if err := run.Do("request", func(context.Context) error {
			requests++
			return nil
		}); err != nil {
			return err
		}
		count, err := Step(run, "calculate", func(context.Context) (int, error) {
			attempts++
			if attempts <= 2 {
				return 0, errors.New("pricing unavailable")
			}
			return 42, nil
		}, WithRetry(2, time.Hour))
		if err != nil {
			return err
		}
		report = append(report, count)
		return nil
	}

	check(t, Register(e, "report.v1", handle), nil)
	check(t, e.Start(ctx, "report", "report.v1", "daily"), nil)
	check(t, e.Advance(ctx, "report"), nil)
	state := assertStatus(t, e, "report", Waiting)
	if state.WaitingFor != "calculate" || !state.DueAt.Equal(e.now().Add(time.Hour)) {
		t.Fatalf("retry did not park step until its deadline: %+v", state)
	}
	details, err := e.InspectRun(ctx, "report")
	check(t, err, nil)
	if details.Run != state || !reflect.DeepEqual(details.Checkpoints, []CheckpointSummary{
		{Name: "calculate", Kind: CheckpointResult, Status: CheckpointRetrying, FailedAttempts: 1, MaxAttempts: 2, NextAttempt: state.DueAt},
		{Name: "request", Kind: CheckpointAction, Status: CheckpointCompleted},
	}) {
		t.Fatalf("retry details = %+v", details)
	}
	check(t, e.Advance(ctx, "report"), nil)
	if attempts != 1 {
		t.Fatalf("early delivery spent an attempt: %d", attempts)
	}

	now.Add(int64(time.Hour))
	check(t, e.Advance(ctx, "report"), nil)
	if state := assertStatus(t, e, "report", Failed); state.Failure != "step attempts exhausted" {
		t.Fatalf("retry failure = %q", state.Failure)
	}
	details, err = e.InspectRun(ctx, "report")
	check(t, err, nil)
	if want := (CheckpointSummary{Name: "calculate", Kind: CheckpointResult, Status: CheckpointExhausted, FailedAttempts: 2, MaxAttempts: 2}); details.Checkpoints[0] != want {
		t.Fatalf("exhausted checkpoint = %+v, want %+v", details.Checkpoints[0], want)
	}
	check(t, e.Retry(ctx, "report"), nil)
	check(t, e.Advance(ctx, "report"), nil)
	assertStatus(t, e, "report", Completed)
	details, err = e.InspectRun(ctx, "report")
	check(t, err, nil)
	if want := (CheckpointSummary{Name: "calculate", Kind: CheckpointResult, Status: CheckpointCompleted}); details.Checkpoints[0] != want {
		t.Fatalf("completed checkpoint = %+v, want %+v", details.Checkpoints[0], want)
	}
	if attempts != 3 || requests != 1 || !reflect.DeepEqual(report, []int{42}) {
		t.Fatalf("attempts=%d requests=%d report=%v", attempts, requests, report)
	}
}

// TestRetryRecoversAnInterruptedPark covers a worker exit after committing the
// failure and before making the run waiting or failed.
func TestRetryRecoversAnInterruptedPark(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backoff time.Duration
		initial int
		status  Status
	}{
		{name: "waiting", backoff: time.Hour, initial: 1, status: Waiting},
		{name: "exhausted", backoff: time.Second, initial: 2, status: Failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure := errors.New("worker storage interrupted")
			drop := true
			calls := 0
			store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
				var state runState
				check(t, json.Unmarshal(record.State, &state), nil)
				if drop && state.Status == tc.status {
					drop = false
					return false, failure
				}
				return true, nil
			}}
			e, now := testEngine(t, store)
			check(t, Register(e, "test", func(r *Run, _ int) error {
				return r.Do("retry", func(context.Context) error {
					calls++
					return errors.New("upstream failure")
				}, WithRetry(2, tc.backoff))
			}), nil)
			check(t, e.Start(t.Context(), "run", "test", 0), nil)
			first := e.Advance(t.Context(), "run")
			if tc.initial > 1 {
				check(t, first, nil)
				now.Add(int64(tc.backoff))
				first = e.Advance(t.Context(), "run")
			}
			check(t, first, failure)
			now.Add(int64(time.Minute))
			check(t, e.Advance(t.Context(), "run"), nil)
			assertStatus(t, e, "run", tc.status)
			if calls != tc.initial {
				t.Fatalf("recovery consumed another try: %d", calls)
			}
		})
	}
}

// TestStepRetryErrors checks invalid policy, a cancelled attempt, and store failure.
func TestStepRetryErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options []StepOption
	}{
		{name: "zero attempts", options: []StepOption{WithRetry(0, time.Minute)}},
		{name: "zero delay", options: []StepOption{WithRetry(2, 0)}},
		{name: "conflicting options", options: []StepOption{WithRetry(2, time.Minute), WithRetry(3, time.Minute)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _ := testEngine(t, NewMemoryStore())
			check(t, Register(e, "test", func(r *Run, _ int) error {
				return r.Do("invalid", func(context.Context) error {
					t.Fatal("ran an invalid step")
					return nil
				}, tc.options...)
			}), nil)
			check(t, e.Start(t.Context(), "run", "test", 0), nil)
			check(t, e.Advance(t.Context(), "run"), nil)
			assertStatus(t, e, "run", Failed)
		})
	}

	t.Run("cancelled attempt", func(t *testing.T) {
		e, _ := testEngine(t, NewMemoryStore())
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		check(t, Register(e, "test", func(r *Run, _ int) error {
			return r.Do("request", func(ctx context.Context) error {
				stop()
				return ctx.Err()
			}, WithRetry(3, time.Minute))
		}), nil)
		check(t, e.Start(ctx, "run", "test", 0), nil)
		check(t, e.Advance(ctx, "run"), context.Canceled)
		_, state, err := e.load(t.Context(), "run")
		check(t, err, nil)
		if len(state.History) != 0 {
			t.Fatalf("shutdown consumed an attempt: %+v", state.History)
		}
	})

	t.Run("retry checkpoint unavailable", func(t *testing.T) {
		failure := errors.New("write unavailable")
		e, _ := testEngine(t, interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
			if record.Revision == 3 {
				return false, failure
			}
			return true, nil
		}})
		check(t, Register(e, "test", func(r *Run, _ int) error {
			return r.Do("request", func(context.Context) error {
				return errors.New("provider unavailable")
			}, WithRetry(3, time.Minute))
		}), nil)
		check(t, e.Start(t.Context(), "run", "test", 0), nil)
		check(t, e.Advance(t.Context(), "run"), failure)
		assertStatus(t, e, "run", Running)
	})
}

// TestCancelFencesWorker verifies that cancellation wins over an in-flight worker write.
func TestCancelFencesWorker(t *testing.T) {
	e, _ := testEngine(t, NewMemoryStore())
	ctx := t.Context()
	processing, finish := make(chan struct{}), make(chan struct{})
	check(t, Register(e, "test", func(r *Run, _ int) error {
		return r.Do("external", func(context.Context) error {
			close(processing)
			<-finish
			return nil
		})
	}), nil)
	check(t, e.Start(ctx, "run", "test", 0), nil)
	done := make(chan error, 1)
	go func() { done <- e.Advance(ctx, "run") }()
	<-processing
	t.Cleanup(func() {
		select {
		case <-finish:
		default:
			close(finish)
		}
	})
	check(t, e.Cancel(ctx, "run"), nil)
	check(t, e.Cancel(ctx, "run"), nil)
	close(finish)
	check(t, <-done, ErrLeaseLost)
	if state := assertStatus(t, e, "run", Canceled); !state.DueAt.IsZero() || state.WaitingFor != "" {
		t.Fatalf("canceled run still scheduled: %+v", state)
	}
	check(t, e.Signal(ctx, "run", "late", true), ErrClosed)
	check(t, e.Retry(ctx, "run"), ErrClosed)
	check(t, e.Advance(ctx, "run"), nil)
	check(t, e.Cancel(ctx, "missing"), ErrNotFound)
}

// TestCancelRefusesCompletedRun verifies a terminal status cannot be rewritten.
func TestCancelRefusesCompletedRun(t *testing.T) {
	e, _ := testEngine(t, NewMemoryStore())
	check(t, Register(e, "complete", func(*Run, int) error { return nil }), nil)
	check(t, e.Start(t.Context(), "run", "complete", 0), nil)
	check(t, e.Advance(t.Context(), "run"), nil)
	check(t, e.Cancel(t.Context(), "run"), ErrClosed)
	assertStatus(t, e, "run", Completed)
}

// TestLegacyCheckpointSurvivesVersionUpgrade replays data from the first
// persisted format before recording a retry in the new format.
func TestLegacyCheckpointSurvivesVersionUpgrade(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	e, _ := testEngine(t, store)
	inserted, err := store.Create(ctx, Record{
		ID: "legacy", Revision: 1, DueAt: e.now(),
		State: []byte(`{"version":1,"definition":"legacy.v1","input":1,"status":"pending","history":{"notify":{"kind":"action"}}}`),
	})
	check(t, err, nil)
	if !inserted {
		t.Fatal("legacy fixture not inserted")
	}
	check(t, Register(e, "legacy.v1", func(r *Run, _ int) error {
		if err := r.Do("notify", func(context.Context) error {
			t.Fatal("recorded legacy action repeated")
			return nil
		}); err != nil {
			return err
		}
		return r.Do("export", func(context.Context) error {
			return errors.New("temporarily offline")
		}, WithRetry(3, time.Minute))
	}), nil)
	check(t, e.Advance(ctx, "legacy"), nil)
	_, state, err := e.load(ctx, "legacy")
	check(t, err, nil)
	if state.Version != retryStateVersion || state.Status != Waiting {
		t.Fatalf("legacy run was not upgraded: %+v", state)
	}
}

// TestCancelClearsParkedSignalWait verifies neither a later timer nor a late
// webhook can make a canceled run due again.
func TestCancelClearsParkedSignalWait(t *testing.T) {
	e, now := testEngine(t, NewMemoryStore())
	ctx := t.Context()
	check(t, Register(e, "test", func(r *Run, _ int) error {
		_, _, err := Wait[bool](r, "approval", time.Hour)
		return err
	}), nil)
	check(t, e.Start(ctx, "run", "test", 0), nil)
	check(t, e.Advance(ctx, "run"), nil)
	assertStatus(t, e, "run", Waiting)
	check(t, e.Cancel(ctx, "run"), nil)
	check(t, e.Signal(ctx, "run", "approval", true), ErrClosed)
	now.Add(int64(time.Hour))
	ids, err := e.Due(ctx, 10)
	check(t, err, nil)
	if len(ids) != 0 {
		t.Fatalf("canceled run became due: %v", ids)
	}
	state := assertStatus(t, e, "run", Canceled)
	if state.WaitingFor != "" || !state.DueAt.IsZero() {
		t.Fatalf("canceled run still has a wait: %+v", state)
	}
}
