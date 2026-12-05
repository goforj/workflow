package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// testEngine starts at a fixed time so sleeps and lease recovery need no wall-clock delay.
func testEngine(t *testing.T, store Store) (*Engine, *atomic.Int64) {
	t.Helper()
	now := &atomic.Int64{}
	now.Store(time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC).UnixNano())
	engine, err := New(store, Config{Lease: time.Minute, Clock: func() time.Time {
		return time.Unix(0, now.Load()).UTC()
	}})
	check(t, err, nil)
	return engine, now
}

// check asserts an exact error category without hiding the call site.
func check(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

// assertStatus checks the status returned to an operator inspecting the run.
func assertStatus(t *testing.T, engine *Engine, id string, want Status) Snapshot {
	t.Helper()
	snapshot, err := engine.Inspect(t.Context(), id)
	check(t, err, nil)
	if snapshot.Status != want {
		t.Fatalf("run %s = %+v, want %s", id, snapshot, want)
	}
	return snapshot
}

// TestWorkflowResumes verifies named checkpoints across timers and signals.
func TestWorkflowResumes(t *testing.T) {
	ctx := t.Context()
	engine, now := testEngine(t, NewMemoryStore())
	type expense struct{ Amount int }
	type outcome struct{ Approved bool }
	var notices, reads, completions int
	check(t, Register(engine, "expense.v1", func(r *Run, input expense) error {
		if r.ID() != "expense-24" || input.Amount != 8290 {
			t.Fatalf("wrong input or run ID: %v, %s", input, r.ID())
		}
		if err := r.Do("ask", func(context.Context) error { notices++; return nil }); err != nil {
			return err
		}
		if err := r.Sleep("cooldown", time.Hour); err != nil {
			return err
		}
		amount, err := Step(r, "read amount", func(context.Context) (int, error) {
			reads++
			return input.Amount, nil
		})
		if err != nil {
			return err
		}
		decision, received, err := Wait[outcome](r, "decision", 24*time.Hour)
		if err != nil {
			return err
		}
		if received && decision.Approved && amount == 8290 {
			completions++
		}
		return nil
	}), nil)
	check(t, engine.Start(ctx, "expense-24", "expense.v1", expense{8290}), nil)
	check(t, engine.Start(ctx, "expense-24", "expense.v1", expense{8290}), nil)
	check(t, engine.Start(ctx, "expense-24", "expense.v1", expense{100}), ErrConflict)
	assertStatus(t, engine, "expense-24", Pending)
	check(t, engine.Advance(ctx, "expense-24"), nil)
	first := assertStatus(t, engine, "expense-24", Waiting)
	if first.WaitingFor != "cooldown" {
		t.Fatalf("first wait = %+v", first)
	}
	ids, err := engine.Due(ctx, 10)
	check(t, err, nil)
	if len(ids) != 0 {
		t.Fatalf("sleeping run is due: %v", ids)
	}
	check(t, engine.Advance(ctx, "expense-24"), nil)
	now.Add(int64(time.Hour))
	check(t, engine.Advance(ctx, "expense-24"), nil)
	second := assertStatus(t, engine, "expense-24", Waiting)
	if second.WaitingFor != "decision" {
		t.Fatalf("second wait = %+v", second)
	}
	// begin engine-signal
	if err := engine.Signal(ctx, "expense-24", "decision", outcome{Approved: true}); err != nil {
		t.Fatal(err)
	}
	// end engine-signal
	check(t, engine.Signal(ctx, "expense-24", "decision", outcome{true}), nil)
	check(t, engine.Signal(ctx, "expense-24", "decision", outcome{false}), ErrConflict)
	check(t, engine.Advance(ctx, "expense-24"), nil)
	assertStatus(t, engine, "expense-24", Completed)
	check(t, engine.Advance(ctx, "expense-24"), nil)
	check(t, engine.Signal(ctx, "expense-24", "decision", outcome{true}), nil)
	check(t, engine.Signal(ctx, "expense-24", "other", nil), ErrClosed)
	check(t, engine.Retry(ctx, "expense-24"), ErrClosed)
	if notices != 1 || reads != 1 || completions != 1 {
		t.Fatalf("work ran %d, %d, %d times", notices, reads, completions)
	}
}

// TestWaitDecisionIsStable verifies both early arrivals and late signals on replay.
func TestWaitDecisionIsStable(t *testing.T) {
	for _, tc := range []struct {
		name string
		send func(*testing.T, *Engine, *atomic.Int64)
		want bool
	}{
		{"early", func(t *testing.T, e *Engine, _ *atomic.Int64) {
			check(t, e.Signal(t.Context(), "run", "review", "approved"), nil)
			check(t, e.Advance(t.Context(), "run"), nil)
		}, true},
		{"late", func(t *testing.T, e *Engine, now *atomic.Int64) {
			check(t, e.Advance(t.Context(), "run"), nil)
			now.Add(int64(time.Hour))
			check(t, e.Signal(t.Context(), "run", "review", "approved"), nil)
			check(t, e.Advance(t.Context(), "run"), nil)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, now := testEngine(t, NewMemoryStore())
			var outcomes []bool
			fail := true
			check(t, Register(e, "test", func(r *Run, _ int) error {
				value, received, err := Wait[string](r, "review", time.Hour)
				if err != nil {
					return err
				}
				if received && value != "approved" {
					t.Fatalf("wrong signal: %q", value)
				}
				outcomes = append(outcomes, received)
				if fail {
					return errors.New("private failure details")
				}
				return nil
			}), nil)
			check(t, e.Start(t.Context(), "run", "test", 1), nil)
			tc.send(t, e, now)
			if got := assertStatus(t, e, "run", Failed).Failure; got != "workflow returned an error" {
				t.Fatalf("wrong failure: %q", got)
			}
			fail = false
			check(t, e.Retry(t.Context(), "run"), nil)
			check(t, e.Advance(t.Context(), "run"), nil)
			assertStatus(t, e, "run", Completed)
			if !reflect.DeepEqual(outcomes, []bool{tc.want, tc.want}) {
				t.Fatalf("outcomes = %v", outcomes)
			}
		})
	}
}

// TestExpiredClaimCannotOverwrite proves a stale worker cannot commit after another claim.
func TestExpiredClaimCannotOverwrite(t *testing.T) {
	e, now := testEngine(t, NewMemoryStore())
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	check(t, Register(e, "test", func(r *Run, _ int) error {
		return r.Do("work", func(context.Context) error {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return nil
		})
	}), nil)
	check(t, e.Start(t.Context(), "run", "test", 0), nil)
	result := make(chan error, 1)
	go func() { result <- e.Advance(t.Context(), "run") }()
	<-entered
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	check(t, e.Advance(t.Context(), "run"), nil)
	assertStatus(t, e, "run", Running)
	now.Add(int64(time.Minute))
	ids, err := e.Due(t.Context(), 1)
	check(t, err, nil)
	if !reflect.DeepEqual(ids, []string{"run"}) {
		t.Fatalf("expired claim missing: %v", ids)
	}
	check(t, e.Advance(t.Context(), "run"), nil)
	close(release)
	check(t, <-result, ErrLeaseLost)
	assertStatus(t, e, "run", Completed)
}

// TestWorkflowErrors verifies invalid inputs, incompatible history, and failed attempts.
func TestWorkflowErrors(t *testing.T) {
	_, err := New(nil, Config{})
	check(t, err, ErrInvalid)
	_, err = New(NewMemoryStore(), Config{Lease: -time.Second})
	check(t, err, ErrInvalid)
	_, err = New(NewMemoryStore(), Config{})
	check(t, err, nil)
	engine, now := testEngine(t, NewMemoryStore())
	ctx := t.Context()
	check(t, Register[int](engine, "missing", nil), ErrInvalid)
	check(t, Register(engine, " invalid", func(*Run, int) error { return nil }), ErrInvalid)
	check(t, engine.Start(ctx, "", "missing", nil), ErrInvalid)
	check(t, engine.Start(ctx, "unknown", "missing", nil), ErrDefinition)
	_, err = engine.Inspect(ctx, "absent")
	check(t, err, ErrNotFound)
	check(t, engine.Advance(ctx, "absent"), ErrNotFound)
	_, err = engine.Due(ctx, 0)
	check(t, err, ErrInvalid)
	check(t, engine.Signal(ctx, "run", "", nil), ErrInvalid)
	check(t, engine.Signal(ctx, "run", "decision", make(chan int)), ErrInvalid)

	for _, tc := range []struct {
		name string
		work func(*Run) error
		want string
	}{
		{"panic", func(*Run) error { panic("private panic") }, "workflow panicked"},
		{"duplicate", func(r *Run) error {
			if err := r.Do("part", func(context.Context) error { return nil }); err != nil {
				return err
			}
			return r.Do("part", func(context.Context) error { return nil })
		}, "workflow returned an error"},
		{"invalid timer", func(r *Run) error { return r.Sleep("timeout", 0) }, "workflow returned an error"},
		{"invalid step", func(r *Run) error {
			return r.Do("", func(context.Context) error { return nil })
		}, "workflow returned an error"},
		{"invalid signal schema", func(r *Run) error {
			_, _, err := Wait[int](r, "decision", time.Hour)
			return err
		}, "workflow returned an error"},
		{"bad result", func(r *Run) error {
			_, err := Step(r, "result", func(context.Context) (int, error) { return 0, errors.New("unavailable") })
			return err
		}, "workflow returned an error"},
		{"park guards later steps", func(r *Run) error {
			_ = r.Sleep("timer", time.Hour)
			return r.Do("after", func(context.Context) error {
				t.Fatal("work after a pending timer")
				return nil
			})
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handle := func(r *Run, _ any) error { return tc.work(r) }
			check(t, Register(engine, tc.name, handle), nil)
			check(t, Register(engine, tc.name, handle), ErrConflict)
			check(t, engine.Start(ctx, tc.name, tc.name, nil), nil)
			check(t, engine.Signal(ctx, tc.name, "decision", "wrong type"), nil)
			check(t, engine.Advance(ctx, tc.name), nil)
			status := Failed
			if tc.want == "" {
				status = Waiting
			}
			if got := assertStatus(t, engine, tc.name, status).Failure; got != tc.want {
				t.Fatalf("failure = %q, want %q", got, tc.want)
			}
		})
	}

	check(t, Register(engine, "typed", func(*Run, int) error { return nil }), nil)
	check(t, engine.Start(ctx, "typed", "typed", make(chan int)), ErrInvalid)
	check(t, engine.Start(ctx, "typed", "typed", strings.Repeat("a", maxValueSize)), ErrLimit)
	check(t, engine.Start(ctx, "typed", "typed", "wrong type"), nil)
	check(t, engine.Advance(ctx, "typed"), nil)
	assertStatus(t, engine, "typed", Failed)

	store := engine.store
	other, _ := testEngine(t, store)
	_, err = store.Create(ctx, Record{ID: "invalid record", Revision: 1, State: []byte("{}")})
	check(t, err, nil)
	_, err = engine.Inspect(ctx, "invalid record")
	check(t, err, ErrState)
	now.Add(int64(time.Hour))
	other.now = engine.now
	check(t, other.Advance(ctx, "park guards later steps"), ErrDefinition)
}

// TestOperationLimits exercises guards before user work or state can grow past the cap.
func TestOperationLimits(t *testing.T) {
	e, _ := testEngine(t, NewMemoryStore())
	ctx := t.Context()
	check(t, Register(e, "many", func(r *Run, _ int) error {
		for i := 0; i < maxEntries; i++ {
			if err := r.Do("step-"+strconv.Itoa(i), func(context.Context) error { return nil }); err != nil {
				return err
			}
		}
		return r.Do("too many", func(context.Context) error {
			t.Fatal("ran a step over the limit")
			return nil
		})
	}), nil)
	check(t, e.Start(ctx, "run", "many", 0), nil)
	for i := 0; i < maxEntries; i++ {
		check(t, e.Signal(ctx, "run", "signal-"+strconv.Itoa(i), i), nil)
	}
	check(t, e.Signal(ctx, "run", "extra", 0), ErrLimit)
	check(t, e.Advance(ctx, "run"), nil)
	assertStatus(t, e, "run", Failed)
}

// TestHistoryCompatibility verifies changing a step's kind or result type fails visibly.
func TestHistoryCompatibility(t *testing.T) {
	for _, name := range []string{"kind", "type"} {
		t.Run(name, func(t *testing.T) {
			e, _ := testEngine(t, NewMemoryStore())
			check(t, Register(e, "definition", func(r *Run, _ int) error {
				if _, err := Step(r, "checkpoint", func(context.Context) (int, error) { return 1, nil }); err != nil {
					return err
				}
				return errors.New("retry later")
			}), nil)
			check(t, e.Start(t.Context(), "run", "definition", 0), nil)
			check(t, e.Advance(t.Context(), "run"), nil)
			next, _ := testEngine(t, e.store)
			check(t, Register(next, "definition", func(r *Run, _ int) error {
				if name == "kind" {
					return r.Do("checkpoint", func(context.Context) error { t.Fatal("repeated step"); return nil })
				}
				_, err := Step(r, "checkpoint", func(context.Context) (string, error) { t.Fatal("repeated step"); return "", nil })
				return err
			}), nil)
			check(t, next.Retry(t.Context(), "run"), nil)
			check(t, next.Advance(t.Context(), "run"), nil)
			assertStatus(t, next, "run", Failed)
		})
	}
}

type interceptedStore struct {
	Store
	beforeUpdate func(Record) (bool, error)
}

// Update allows tests to interrupt a durable boundary before committing.
func (s interceptedStore) Update(ctx context.Context, record Record) (bool, error) {
	proceed, err := s.beforeUpdate(record)
	if err != nil || !proceed {
		return false, err
	}
	return s.Store.Update(ctx, record)
}

// TestStoreFailureLeavesRunDue verifies an infrastructure error retains saved work.
func TestStoreFailureLeavesRunDue(t *testing.T) {
	failed := false
	failure := errors.New("store unavailable")
	store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
		var state runState
		check(t, json.Unmarshal(record.State, &state), nil)
		if state.Status == Waiting && !failed {
			failed = true
			return false, failure
		}
		return true, nil
	}}
	e, now := testEngine(t, store)
	count := 0
	check(t, Register(e, "test", func(r *Run, _ int) error {
		if err := r.Do("notice", func(context.Context) error { count++; return nil }); err != nil {
			return err
		}
		return r.Sleep("deadline", time.Hour)
	}), nil)
	ctx := t.Context()
	check(t, e.Start(ctx, "run", "test", 0), nil)
	check(t, e.Advance(ctx, "run"), failure)
	assertStatus(t, e, "run", Running)
	now.Add(int64(time.Hour))
	check(t, e.Advance(ctx, "run"), nil)
	assertStatus(t, e, "run", Completed)
	if count != 1 {
		t.Fatalf("replayed %d times", count)
	}
}

// TestSignalBetweenCheckpointAndPark recreates the handoff between recording a
// wait and committing its due time.
func TestSignalBetweenCheckpointAndPark(t *testing.T) {
	ctx := t.Context()
	var engine *Engine
	sent := false
	store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
		var state runState
		check(t, json.Unmarshal(record.State, &state), nil)
		if state.Status == Waiting && !sent {
			sent = true
			check(t, engine.Signal(ctx, record.ID, "decision", true), nil)
		}
		return true, nil
	}}
	engine, _ = testEngine(t, store)
	check(t, Register(engine, "approval", func(r *Run, _ int) error {
		_, _, err := Wait[bool](r, "decision", time.Hour)
		return err
	}), nil)
	check(t, engine.Start(ctx, "run", "approval", 0), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	ids, err := engine.Due(ctx, 1)
	check(t, err, nil)
	if !reflect.DeepEqual(ids, []string{"run"}) {
		t.Fatalf("signal left the workflow parked: %v", ids)
	}
	check(t, engine.Advance(ctx, "run"), nil)
	assertStatus(t, engine, "run", Completed)
}

// TestClaimRaceRetriesAfterSignal covers a signal changing the record before claim.
func TestClaimRaceRetriesAfterSignal(t *testing.T) {
	ctx := t.Context()
	var e *Engine
	signaled := false
	store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
		if !signaled {
			signaled = true
			check(t, e.Signal(ctx, record.ID, "early", true), nil)
		}
		return true, nil
	}}
	e, _ = testEngine(t, store)
	check(t, Register(e, "run", func(r *Run, _ int) error {
		_, _, err := Wait[bool](r, "early", time.Hour)
		return err
	}), nil)
	check(t, e.Start(ctx, "run", "run", 0), nil)
	check(t, e.Advance(ctx, "run"), nil)
	assertStatus(t, e, "run", Completed)
}

// TestClaimRaceAcceptsWinningWorker checks a stale delivery leaves the winning lease alone.
func TestClaimRaceAcceptsWinningWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	memory := NewMemoryStore()
	winner, _ := testEngine(t, memory)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	check(t, Register(winner, "run", func(*Run, int) error {
		close(entered)
		<-release
		return nil
	}), nil)
	done := make(chan error, 1)
	stale, _ := testEngine(t, interceptedStore{Store: memory, beforeUpdate: func(Record) (bool, error) {
		go func() { done <- winner.Advance(ctx, "run") }()
		select {
		case <-entered:
		case err := <-done:
			t.Fatalf("winning worker returned before it entered the run: %v", err)
		case <-ctx.Done():
			t.Fatal("winning worker did not enter the run")
		}
		return true, nil
	}})
	check(t, Register(stale, "run", func(*Run, int) error {
		t.Error("the stale delivery entered a claimed run")
		return nil
	}), nil)
	check(t, winner.Start(ctx, "run", "run", 0), nil)
	check(t, stale.Advance(ctx, "run"), nil)
	assertStatus(t, winner, "run", Running)
	unblock()
	check(t, <-done, nil)
	assertStatus(t, winner, "run", Completed)
}

// TestClaimRetryRespectsAdmissionBudget keeps perpetual revision conflicts from blocking a worker.
func TestClaimRetryRespectsAdmissionBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		for _, limit := range []time.Duration{time.Second, 2 * time.Minute} {
			store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(Record) (bool, error) {
				time.Sleep(time.Second)
				return false, nil
			}}
			e, _ := testEngine(t, store)
			check(t, Register(e, "run", func(*Run, int) error {
				t.Error("an unconfirmed claim entered the run")
				return nil
			}), nil)
			check(t, e.Start(ctx, "run", "run", 0), nil)
			claim, cancel := context.WithTimeout(ctx, limit)
			started := time.Now()
			err := e.Advance(claim, "run")
			cancel()
			check(t, err, context.DeadlineExceeded)
			budget := min(limit, e.lease)
			if elapsed := time.Since(started); elapsed < budget || elapsed > budget+time.Second {
				t.Fatalf("admission took %s, expected %s plus at most one store call", elapsed, budget)
			}
			assertStatus(t, e, "run", Pending)
		}
	})
}

// TestClaimDoesNotRetryUnknownCommit preserves error reconciliation when the store loses an acknowledgement.
func TestClaimDoesNotRetryUnknownCommit(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	lost := errors.New("lost claim acknowledgement")
	attempts := 0
	e, _ := testEngine(t, interceptedStore{Store: store, beforeUpdate: func(record Record) (bool, error) {
		attempts++
		committed, err := store.Update(ctx, record)
		check(t, err, nil)
		if !committed {
			t.Fatal("could not stage a committed claim")
		}
		return false, lost
	}})
	check(t, Register(e, "run", func(*Run, int) error {
		t.Error("a claim with a lost acknowledgement entered the run")
		return nil
	}), nil)
	check(t, e.Start(ctx, "run", "run", 0), nil)
	err := e.Advance(ctx, "run")
	check(t, err, ErrCommitUnknown)
	check(t, err, lost)
	assertStatus(t, e, "run", Running)
	if attempts != 1 {
		t.Fatalf("claim attempted %d times, want 1", attempts)
	}
}

// TestAdvanceWithCanceledContextSkipsClaimRead prevents shutdown from starting store work.
func TestAdvanceWithCanceledContextSkipsClaimRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	store := readFailureStore{Store: NewMemoryStore(), err: errors.New("claim read was reached")}
	e, _ := testEngine(t, store)
	check(t, e.Advance(ctx, "run"), context.Canceled)
}

// TestCancelledAdvanceLeavesAClaimForRecovery verifies shutdown preserves work.
func TestCancelledAdvanceLeavesAClaimForRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e, now := testEngine(t, NewMemoryStore())
	check(t, Register(e, "test", func(*Run, int) error { cancel(); return nil }), nil)
	check(t, e.Start(ctx, "run", "test", 0), nil)
	check(t, e.Advance(ctx, "run"), context.Canceled)
	check(t, e.Retry(ctx, "run"), context.Canceled)
	check(t, e.Retry(t.Context(), "missing"), ErrNotFound)
	assertStatus(t, e, "run", Running)
	now.Add(int64(time.Minute))
	check(t, e.Advance(t.Context(), "run"), nil)
	assertStatus(t, e, "run", Completed)
}

// TestPersistenceErrorBlocksFurtherSteps protects workflows that accidentally ignore errors.
func TestPersistenceErrorBlocksFurtherSteps(t *testing.T) {
	ctx := t.Context()
	storeErr := errors.New("delayed write failed")
	for _, operation := range []string{"step", "wait"} {
		t.Run(operation, func(t *testing.T) {
			store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
				if record.Revision == 3 {
					return false, storeErr
				}
				return true, nil
			}}
			e, _ := testEngine(t, store)
			check(t, Register(e, "test", func(r *Run, _ int) error {
				if operation == "step" {
					check(t, r.Do("checkpoint", func(context.Context) error { return nil }), storeErr)
				} else {
					check(t, r.Sleep("park", time.Hour), storeErr)
				}
				return r.Sleep("guard", time.Hour)
			}), nil)
			check(t, e.Start(ctx, "run", "test", 0), nil)
			check(t, e.Advance(ctx, "run"), storeErr)
			assertStatus(t, e, "run", Running)
		})
	}
}

type readFailureStore struct {
	Store
	err error
}

// Load simulates a transient DB problem while reconciling a duplicate identity.
func (s readFailureStore) Load(context.Context, string) (Record, error) {
	return Record{}, s.err
}

// TestStartReconciliationFailure keeps an unavailable read distinct from conflict.
func TestStartReconciliationFailure(t *testing.T) {
	storeErr := errors.New("read unavailable")
	e, _ := testEngine(t, readFailureStore{Store: NewMemoryStore(), err: storeErr})
	check(t, Register(e, "test", func(*Run, int) error { return nil }), nil)
	check(t, e.Start(t.Context(), "run", "test", 0), nil)
	check(t, e.Start(t.Context(), "run", "test", 0), storeErr)
}

// TestUnencodableDeadlineRetainsClaim verifies a time beyond JSON's date range is surfaced.
func TestUnencodableDeadlineRetainsClaim(t *testing.T) {
	e, err := New(NewMemoryStore(), Config{Clock: func() time.Time {
		return time.Date(9999, 12, 31, 23, 59, 0, 0, time.UTC)
	}})
	check(t, err, nil)
	check(t, Register(e, "test", func(r *Run, _ int) error {
		return r.Sleep("deadline", time.Hour)
	}), nil)
	check(t, e.Start(t.Context(), "run", "test", 0), nil)
	if err := e.Advance(t.Context(), "run"); err == nil {
		t.Fatal("invalid JSON deadline was silently accepted")
	}
	assertStatus(t, e, "run", Running)
}

type claimReadFailureStore struct {
	Store
	err error
}

// Load interrupts the worker when it reads the claim before running its first step.
func (s claimReadFailureStore) Load(ctx context.Context, id string) (Record, error) {
	record, err := s.Store.Load(ctx, id)
	if err == nil && record.Revision == 2 {
		return Record{}, s.err
	}
	return record, err
}

// TestCheckpointReadFailure proves no side effects occur without a verified claim.
func TestCheckpointReadFailure(t *testing.T) {
	storeErr := errors.New("claim read failed")
	e, _ := testEngine(t, claimReadFailureStore{Store: NewMemoryStore(), err: storeErr})
	check(t, Register(e, "test", func(r *Run, _ int) error {
		return r.Do("effect", func(context.Context) error {
			t.Fatal("side effect without a confirmed claim")
			return nil
		})
	}), nil)
	check(t, e.Start(t.Context(), "run", "test", 0), nil)
	check(t, e.Advance(t.Context(), "run"), storeErr)
}

// TestUnavailableDefinitionLeavesRunEligible protects mixed-version workers.
func TestUnavailableDefinitionLeavesRunEligible(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	producer, _ := testEngine(t, store)
	check(t, Register(producer, "unknown", func(*Run, int) error { return nil }), nil)
	check(t, Register(producer, "available", func(*Run, int) error { return nil }), nil)
	check(t, producer.Start(ctx, "a", "unknown", 0), nil)
	check(t, producer.Start(ctx, "b", "available", 0), nil)
	worker, _ := testEngine(t, store)
	check(t, Register(worker, "available", func(*Run, int) error { return nil }), nil)
	check(t, worker.Advance(ctx, "a"), ErrDefinition)
	state := assertStatus(t, producer, "a", Pending)
	if !state.DueAt.Equal(producer.now()) {
		t.Fatalf("incompatible worker moved the deadline to %s", state.DueAt)
	}
	page, err := worker.ListDue(ctx, DueOptions{RegisteredOnly: true, PageSize: 1})
	check(t, err, nil)
	if len(page.Runs) != 0 || len(page.Skipped) != 1 || page.Skipped[0].ID != "a" || page.Next.ID != "a" {
		t.Fatalf("incompatible definition page = %+v", page)
	}
	check(t, page.Skipped[0].Err, ErrDefinition)
	page, err = worker.ListDue(ctx, DueOptions{RegisteredOnly: true, PageSize: 1, After: page.Next})
	check(t, err, nil)
	if len(page.Runs) != 1 || page.Runs[0].ID != "b" || page.Next != (DueCursor{}) {
		t.Fatalf("available run is blocked: %+v", page)
	}

	check(t, worker.Advance(ctx, "b"), nil)
	check(t, producer.Advance(ctx, "a"), nil)
	assertStatus(t, producer, "a", Completed)
	assertStatus(t, producer, "b", Completed)
}
