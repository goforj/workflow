package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// TestSQLiteResumesPreviousStateVersions opens a database created before the finish index existed.
func TestSQLiteResumesPreviousStateVersions(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "legacy.db")
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	previous, err := sql.Open("sqlite", path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, previous.Close(), nil) })
	// This is the initial runs layout from before SQLite tracked finish times.
	_, err = previous.ExecContext(ctx, `CREATE TABLE workflow_runs (
		id TEXT PRIMARY KEY NOT NULL, revision INTEGER NOT NULL, due_ns INTEGER, state BLOB NOT NULL
	); CREATE INDEX workflow_runs_due ON workflow_runs (due_ns, id) WHERE due_ns IS NOT NULL`)
	require(t, err, nil)
	for _, row := range []struct {
		id    string
		due   any
		state string
	}{
		{"v1", now.UnixNano(), `{"version":1,"definition":"checkpoint","input":null,"status":"waiting","history":{"prepared":{"kind":"result","value":"prepared"}}}`},
		{"v2", now.UnixNano(), `{"version":2,"definition":"retry","input":null,"status":"waiting","wait":{"name":"send","deadline":"2026-12-03T20:00:00Z"},"history":{"send":{"kind":"action","retry":{"attempts":3,"failures":1,"backoff":1000000000,"next":"2026-12-03T20:00:00Z"}}}}`},
		{"v3", nil, `{"version":3,"definition":"signal","input":null,"status":"waiting","wait":{"name":"approval","signal":true},"history":{"approval":{"kind":"signal"}}}`},
		{"v4", nil, `{"version":4,"definition":"inbox","input":null,"status":"waiting","wait":{"name":"second review","inbox":"reviews"},"history":{"first review":{"kind":"inbox","resolved":true,"inbox":"reviews","position":1},"second review":{"kind":"inbox","inbox":"reviews"}},"inboxes":{"reviews":{"messages":[{"id":"first","value":"Priya"}],"read":1}}}`},
		{"legacy-complete", nil, `{"version":1,"definition":"checkpoint","input":null,"status":"completed","result":"previous result"}`},
	} {
		_, err := previous.ExecContext(ctx, `INSERT INTO workflow_runs (id, revision, due_ns, state) VALUES (?, 7, ?, ?)`, row.id, row.due, []byte(row.state))
		require(t, err, nil)
	}
	require(t, previous.Close(), nil)

	store, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	engine, err := workflow.New(store, workflow.Config{Clock: func() time.Time { return now }})
	require(t, err, nil)
	require(t, workflow.RegisterResult(engine, "checkpoint", func(run *workflow.Run, _ any) (string, error) {
		return workflow.Step(run, "prepared", func(context.Context) (string, error) {
			return "", errors.New("legacy checkpoint was executed again")
		})
	}), nil)
	require(t, workflow.RegisterResult(engine, "retry", func(run *workflow.Run, _ any) (string, error) {
		err := run.Do("send", func(ctx context.Context) error {
			if step, ok := workflow.CurrentStep(ctx); !ok || step.Attempt != 2 {
				return errors.New("saved attempt was lost")
			}
			return nil
		})
		return "sent", err
	}), nil)
	const approval = workflow.Signal[string]("approval")
	require(t, workflow.RegisterResult(engine, "signal", func(run *workflow.Run, _ any) (string, error) {
		return approval.Await(run)
	}), nil)
	const reviews = workflow.Inbox[string]("reviews")
	require(t, workflow.RegisterResult(engine, "inbox", func(run *workflow.Run, _ any) (string, error) {
		first, err := reviews.Next(run, "first review")
		if err != nil {
			return "", err
		}
		second, err := reviews.Next(run, "second review")
		return first + " and " + second, err
	}), nil)
	require(t, approval.Send(ctx, engine, "v3", "approved"), nil)
	require(t, reviews.Send(ctx, engine, "v4", "second", "Alex"), nil)
	for _, run := range []struct{ id, result string }{
		{"v1", "prepared"}, {"v2", "sent"}, {"v3", "approved"}, {"v4", "Priya and Alex"},
	} {
		require(t, engine.Advance(ctx, run.id), nil)
		var result string
		require(t, engine.Result(ctx, run.id, &result), nil)
		if result != run.result {
			t.Fatalf("%s returned %q, want %q", run.id, result, run.result)
		}
	}
	removed, err := engine.Prune(ctx, now, 10)
	require(t, err, nil)
	if removed != 4 {
		t.Fatalf("pruned %d newly finished runs, want 4", removed)
	}
	require(t, engine.Start(ctx, "v1", "checkpoint", nil), workflow.ErrPurged)
	var result string
	require(t, engine.Result(ctx, "legacy-complete", &result), nil)
	if result != "previous result" {
		t.Fatalf("legacy result changed to %q", result)
	}
	require(t, engine.Purge(ctx, "legacy-complete"), nil)
	require(t, engine.Result(ctx, "legacy-complete", &result), workflow.ErrPurged)
}
