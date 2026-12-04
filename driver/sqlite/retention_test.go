package sqlite

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/workflowtest"
)

// TestPortableStoreContract applies the shared contract to the actual database.
func TestPortableStoreContract(t *testing.T) {
	store, err := Open(t.Context(), filepath.Join(t.TempDir(), "contract.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	require(t, workflowtest.CheckStore(t.Context(), store), nil)
}

// TestSQLiteSharedRetentionContract checks retry and pruning from independent connections.
func TestSQLiteSharedRetentionContract(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "retention-contract.db")
	first, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, first.Close(), nil) })
	second, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, second.Close(), nil) })
	require(t, workflowtest.CheckSharedRetention(ctx, first, second), nil)
}

// TestSQLitePruneAfterReopen verifies retention metadata and ID reservations survive reopening.
func TestSQLitePruneAfterReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "retention.db")
	store, err := Open(ctx, path)
	require(t, err, nil)
	// An older database has the runs table without the finish index.
	_, err = store.db.ExecContext(ctx, `DROP TABLE workflow_finished`)
	require(t, err, nil)
	_, err = store.Create(ctx, workflow.Record{
		ID: "legacy", Revision: 1,
		State: []byte(`{"version":3,"definition":"report.v1","input":"legacy","status":"completed","result":"legacy"}`),
	})
	require(t, err, nil)
	require(t, store.Close(), nil)
	store, err = Open(ctx, path)
	require(t, err, nil)
	now := time.Unix(100, 0).UTC()
	clock := workflow.Config{Clock: func() time.Time { return now }}
	recordRun := func(store *Store) *workflow.Engine {
		engine, err := workflow.New(store, clock)
		require(t, err, nil)
		require(t, workflow.RegisterResult(engine, "report.v1", func(_ *workflow.Run, id string) (string, error) { return id, nil }), nil)
		return engine
	}
	engine := recordRun(store)
	for _, id := range []string{"old-b", "old-a", "recent", "pending"} {
		require(t, engine.Start(ctx, id, "report.v1", id), nil)
	}
	require(t, engine.Advance(ctx, "old-b"), nil)
	require(t, engine.Advance(ctx, "old-a"), nil)
	through := now
	now = now.Add(time.Hour)
	require(t, engine.Advance(ctx, "recent"), nil)
	require(t, store.Close(), nil)
	store, err = Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	engine = recordRun(store)
	count, err := engine.Prune(ctx, through, 1)
	require(t, err, nil)
	if count != 1 {
		t.Fatalf("prune count = %d", count)
	}
	var result string
	require(t, engine.Result(ctx, "old-a", &result), workflow.ErrPurged)
	require(t, engine.Result(ctx, "old-b", &result), nil)
	require(t, engine.Start(ctx, "old-a", "report.v1", "old-a"), workflow.ErrPurged)
	count, err = engine.Prune(ctx, through, 10)
	require(t, err, nil)
	if count != 1 {
		t.Fatalf("remaining prune count = %d", count)
	}
	require(t, engine.Result(ctx, "old-b", &result), workflow.ErrPurged)
	require(t, engine.Result(ctx, "recent", &result), nil)
	require(t, engine.Result(ctx, "pending", &result), workflow.ErrClosed)
	require(t, engine.Result(ctx, "legacy", &result), nil)
	require(t, engine.Purge(ctx, "legacy"), nil)
	require(t, engine.Result(ctx, "legacy", &result), workflow.ErrPurged)
}

// TestSQLiteRetentionIndexErrors verifies rollback and protects older store writes.
func TestSQLiteRetentionIndexErrors(t *testing.T) {
	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "retention.db"))
	require(t, err, nil)
	now := time.Unix(100, 0).UTC()
	invalidTime := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
	_, err = store.UpdateFinished(ctx, workflow.Record{DueAt: invalidTime}, now)
	require(t, err, workflow.ErrInvalid)
	_, err = store.UpdateFinished(ctx, workflow.Record{}, invalidTime)
	require(t, err, workflow.ErrInvalid)
	_, err = store.Finished(ctx, now, 0)
	require(t, err, workflow.ErrInvalid)
	_, err = store.Finished(ctx, invalidTime, 1)
	require(t, err, workflow.ErrInvalid)
	_, err = store.FinishedAfter(ctx, now, workflow.FinishedCursor{FinishedAt: invalidTime}, 1)
	require(t, err, workflow.ErrInvalid)

	record := workflow.Record{ID: "run", Revision: 1, State: []byte("original")}
	_, err = store.Create(ctx, record)
	require(t, err, nil)
	next := workflow.Record{ID: "run", Revision: 2, State: []byte("finished")}
	updated, err := store.UpdateFinished(ctx, next, now)
	require(t, err, nil)
	if !updated {
		t.Fatal("valid settlement failed")
	}
	updated, err = store.UpdateFinished(ctx, next, time.Time{})
	require(t, err, nil)
	finished, err := store.Finished(ctx, now, 5)
	require(t, err, nil)
	if updated || !reflect.DeepEqual(finished, []workflow.FinishedRun{{ID: "run", Revision: 2}}) {
		t.Fatalf("stale revision changed the index: %v, %v", updated, finished)
	}
	page, err := store.FinishedAfter(ctx, now, workflow.FinishedCursor{FinishedAt: now, ID: "run"}, 5)
	require(t, err, nil)
	if len(page) != 0 {
		t.Fatalf("finished page repeated the cursor: %+v", page)
	}
	next.Revision++
	_, err = store.Update(ctx, next)
	require(t, err, nil)
	finished, err = store.Finished(ctx, now, 5)
	require(t, err, nil)
	if len(finished) != 0 {
		t.Fatalf("index returned a superseded run: %v", finished)
	}
	_, err = store.db.ExecContext(ctx, `INSERT INTO workflow_runs (id, revision, state) VALUES ('broken', 'invalid', 'opaque');
		INSERT INTO workflow_finished (id, revision, finished_ns) VALUES ('broken', 'invalid', 1)`)
	require(t, err, nil)
	if _, err := store.Finished(ctx, now, 5); err == nil {
		t.Fatal("malformed indexed revision did not fail")
	}
	_, err = store.db.ExecContext(ctx, `DROP TABLE workflow_finished`)
	require(t, err, nil)
	next.Revision++
	if _, err := store.UpdateFinished(ctx, next, now); err == nil {
		t.Fatal("missing index accepted a settlement")
	}
	loaded, err := store.Load(ctx, record.ID)
	require(t, err, nil)
	if loaded.Revision != next.Revision-1 {
		t.Fatalf("failed index write committed record %+v", loaded)
	}
	if _, err := store.Finished(ctx, now, 5); err == nil {
		t.Fatal("missing index accepted a query")
	}
	require(t, store.Close(), nil)
	if _, err := store.UpdateFinished(ctx, next, now); err == nil {
		t.Fatal("closed database accepted a settlement")
	}
}
