package workflow

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestResultSurvivesAnEngineRestart verifies that a result is committed with completion.
func TestResultSurvivesAnEngineRestart(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	engine, _ := testEngine(t, store)
	type outcome struct{ Approved bool }
	check(t, RegisterResult(engine, "approval", func(run *Run, _ string) (outcome, error) {
		approved, _, err := Wait[bool](run, "decision", time.Hour)
		return outcome{Approved: approved}, err
	}), nil)
	check(t, engine.Start(ctx, "expense-42", "approval", "EXP-42"), nil)
	var result outcome
	check(t, engine.Result(ctx, "expense-42", &result), ErrClosed)
	check(t, engine.Advance(ctx, "expense-42"), nil)
	check(t, engine.Result(ctx, "expense-42", &result), ErrClosed)
	check(t, engine.Signal(ctx, "expense-42", "decision", true), nil)
	check(t, engine.Advance(ctx, "expense-42"), nil)
	assertStatus(t, engine, "expense-42", Completed)

	reader, _ := testEngine(t, store)
	check(t, reader.Result(ctx, "expense-42", &result), nil)
	if !result.Approved {
		t.Fatalf("result = %+v", result)
	}
	check(t, reader.Result(ctx, "expense-42", nil), ErrInvalid)
	check(t, reader.Result(ctx, "expense-42", (*outcome)(nil)), ErrInvalid)
	check(t, reader.Result(ctx, "expense-42", result), ErrInvalid)
	check(t, reader.Result(ctx, "expense-42", new(int)), ErrInvalid)
	check(t, reader.Result(ctx, "unknown", &result), ErrNotFound)
}

// TestResultSeparatesAbsentAndNull keeps older completions readable and explicit nulls intact.
func TestResultSeparatesAbsentAndNull(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, NewMemoryStore())
	check(t, RegisterResult[int, any](engine, "invalid", nil), ErrInvalid)
	check(t, Register(engine, "old", func(*Run, int) error { return nil }), nil)
	check(t, RegisterResult(engine, "null", func(*Run, int) (any, error) { return nil, nil }), nil)
	for _, name := range []string{"old", "null"} {
		check(t, engine.Start(ctx, name, name, 1), nil)
		check(t, engine.Advance(ctx, name), nil)
	}
	var value any = "previous value"
	check(t, engine.Result(ctx, "old", &value), ErrNoResult)
	check(t, engine.Result(ctx, "null", &value), nil)
	if value != nil {
		t.Fatalf("decoded JSON null = %v", value)
	}
	previous := true
	check(t, engine.Result(ctx, "null", &previous), ErrInvalid)
	if !previous {
		t.Fatal("an incompatible result changed the caller's value")
	}
}

// TestResultCommitsOnlyWithSuccess checks invalid results, failed workflows, and suspended runs.
func TestResultCommitsOnlyWithSuccess(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, NewMemoryStore())
	for _, tc := range []struct {
		name    string
		handle  func(*Run, int) (any, error)
		status  Status
		failure string
	}{
		{"type", func(*Run, int) (any, error) { return make(chan int), nil }, Failed, "workflow result could not be stored"},
		{"size", func(*Run, int) (any, error) { return strings.Repeat("x", maxValueSize), nil }, Failed, "workflow result could not be stored"},
		{"error", func(*Run, int) (any, error) { return "partial", errors.New("private failure") }, Failed, "workflow returned an error"},
		{"parked", func(run *Run, _ int) (any, error) {
			_, _, _ = Wait[bool](run, "decision", time.Hour)
			return make(chan int), nil
		}, Waiting, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check(t, RegisterResult(engine, tc.name, tc.handle), nil)
			check(t, engine.Start(ctx, tc.name, tc.name, 1), nil)
			check(t, engine.Advance(ctx, tc.name), nil)
			snapshot := assertStatus(t, engine, tc.name, tc.status)
			if snapshot.Failure != tc.failure {
				t.Fatalf("failure = %q, want %q", snapshot.Failure, tc.failure)
			}
			check(t, engine.Result(ctx, tc.name, new(string)), ErrClosed)
		})
	}
}

// TestCanceledRunCannotCommitResult checks that the store rejects a stale result write.
func TestCanceledRunCannotCommitResult(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, NewMemoryStore())
	check(t, RegisterResult(engine, "approval", func(run *Run, _ int) (string, error) {
		check(t, engine.Cancel(ctx, run.ID()), nil)
		return "approved", nil
	}), nil)
	check(t, engine.Start(ctx, "expense-42", "approval", 42), nil)
	check(t, engine.Advance(ctx, "expense-42"), ErrLeaseLost)
	assertStatus(t, engine, "expense-42", Canceled)
	check(t, engine.Result(ctx, "expense-42", new(string)), ErrClosed)
}
