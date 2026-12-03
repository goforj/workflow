package sqlite

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/goforj/workflow"
)

// TestSQLiteListsAndWakesParkedRun checks deadline-free signals and discovery across connections.
func TestSQLiteListsAndWakesParkedRun(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	const approval = workflow.Signal[bool]("approval")
	register := func(engine *workflow.Engine) {
		require(t, workflow.RegisterResult(engine, "review.v1", func(run *workflow.Run, _ int) (bool, error) {
			return approval.Await(run)
		}), nil)
	}
	store, err := Open(ctx, path)
	require(t, err, nil)
	engine, err := workflow.New(store, workflow.Config{})
	require(t, err, nil)
	register(engine)
	require(t, engine.Start(ctx, "review-1", "review.v1", 1), nil)
	require(t, engine.Advance(ctx, "review-1"), nil)
	require(t, engine.Start(ctx, "review-2", "review.v1", 2), nil)
	require(t, store.Close(), nil)

	store, err = Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	engine, err = workflow.New(store, workflow.Config{})
	require(t, err, nil)
	register(engine)
	page, err := engine.ListRuns(ctx, workflow.ListOptions{Definition: "review.v1", Status: workflow.Waiting, PageSize: 1})
	require(t, err, nil)
	want := workflow.Snapshot{ID: "review-1", Definition: "review.v1", Status: workflow.Waiting, WaitingFor: "approval"}
	if !reflect.DeepEqual(page.Runs, []workflow.Snapshot{want}) || page.NextAfterID != "review-1" {
		t.Fatalf("parked runs = %+v", page)
	}
	page, err = engine.ListRuns(ctx, workflow.ListOptions{Status: workflow.Pending, AfterID: page.NextAfterID, PageSize: 1})
	require(t, err, nil)
	if len(page.Runs) != 1 || page.Runs[0].ID != "review-2" || page.Runs[0].DueAt.IsZero() || page.NextAfterID != "" {
		t.Fatalf("pending runs = %+v", page)
	}
	require(t, approval.Send(ctx, engine, "review-1", true), nil)
	require(t, engine.Advance(ctx, "review-1"), nil)
	var approved bool
	require(t, engine.Result(ctx, "review-1", &approved), nil)
	if !approved {
		t.Fatal("replacement worker did not deliver the approval")
	}
	require(t, engine.Purge(ctx, "review-1"), nil)
	inspectorStore, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, inspectorStore.Close(), nil) })
	inspector, err := workflow.New(inspectorStore, workflow.Config{})
	require(t, err, nil)
	register(inspector)
	state, err := inspector.InspectRun(ctx, "review-1")
	require(t, err, nil)
	if state.Run.Status != workflow.Completed || len(state.Checkpoints) != 0 {
		t.Fatalf("purged run = %+v", state)
	}
	require(t, inspector.Result(ctx, "review-1", &approved), workflow.ErrPurged)
	require(t, inspector.Start(ctx, "review-1", "review.v1", 1), workflow.ErrPurged)
}

// TestSQLiteScanErrors checks visitor errors, malformed rows, and releases on error.
func TestSQLiteScanErrors(t *testing.T) {
	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "scan.db"))
	require(t, err, nil)
	stop := errors.New("visitor stopped")
	visit := func(workflow.Record) error { return stop }
	require(t, store.Scan(ctx, "", 0, visit), workflow.ErrInvalid)
	_, err = store.Create(ctx, workflow.Record{ID: "a", Revision: 1, State: []byte("record")})
	require(t, err, nil)
	require(t, store.Scan(ctx, "", 1, visit), stop)
	_, err = store.db.ExecContext(ctx, `INSERT INTO workflow_runs (id, revision, due_ns, state) VALUES ('b', 1, 'invalid', 'record')`)
	require(t, err, nil)
	if err := store.Scan(ctx, "a", 1, visit); err == nil || errors.Is(err, stop) {
		t.Fatalf("expected an error scanning the malformed due date, got %v", err)
	}
	require(t, store.Close(), nil)
	if err := store.Scan(ctx, "", 1, visit); err == nil {
		t.Fatal("scanned a closed database")
	}
}
