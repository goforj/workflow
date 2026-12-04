package sqlite

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/workflowtest"
)

// TestSQLiteSharedStoreContract runs the same contract used by networked stores.
func TestSQLiteSharedStoreContract(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "store.db")
	producer, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, producer.Close(), nil) })
	worker, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, worker.Close(), nil) })
	require(t, workflowtest.CheckSharedStore(ctx, producer, worker), nil)
}

// TestSQLiteDueScanAcrossConnections checks equal deadlines and unavailable work
// with independent worker and producer connections.
func TestSQLiteDueScanAcrossConnections(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "due.db")
	producerStore, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, producerStore.Close(), nil) })
	workerStore, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, workerStore.Close(), nil) })
	now := time.Unix(100, 3).UTC()
	config := workflow.Config{Clock: func() time.Time { return now }}
	producer, err := workflow.New(producerStore, config)
	require(t, err, nil)
	worker, err := workflow.New(workerStore, config)
	require(t, err, nil)
	ready := func(*workflow.Run, int) error { return nil }
	require(t, workflow.Register(producer, "review.v1", ready), nil)
	require(t, workflow.Register(producer, "review.v2", ready), nil)
	require(t, workflow.Register(worker, "review.v1", ready), nil)
	_, err = producerStore.Create(ctx, workflow.Record{ID: "new-schema", Revision: 1, DueAt: now.Add(-time.Nanosecond), State: []byte(`{"version":99}`)})
	require(t, err, nil)
	require(t, producer.Start(ctx, "a", "review.v2", 0), nil)
	require(t, producer.Start(ctx, "b", "review.v1", 0), nil)
	require(t, worker.Advance(ctx, "a"), workflow.ErrDefinition)

	page, err := worker.ListDue(ctx, workflow.DueOptions{PageSize: 1, RegisteredOnly: true})
	require(t, err, nil)
	if len(page.Skipped) != 1 || page.Skipped[0].ID != "new-schema" || page.Next.DueAt != now.Add(-time.Nanosecond) {
		t.Fatalf("first due page = %+v", page)
	}
	require(t, page.Skipped[0].Err, workflow.ErrStateVersion)
	page, err = worker.ListDue(ctx, workflow.DueOptions{PageSize: 1, After: page.Next, RegisteredOnly: true})
	require(t, err, nil)
	if len(page.Skipped) != 1 || page.Skipped[0].ID != "a" || page.Next.DueAt != now {
		t.Fatalf("second due page = %+v", page)
	}
	require(t, page.Skipped[0].Err, workflow.ErrDefinition)
	page, err = worker.ListDue(ctx, workflow.DueOptions{PageSize: 1, After: page.Next, RegisteredOnly: true})
	require(t, err, nil)
	if len(page.Runs) != 1 || page.Runs[0].ID != "b" || page.Next != (workflow.DueCursor{}) {
		t.Fatalf("final due page = %+v", page)
	}
	require(t, worker.Advance(ctx, "b"), nil)
	require(t, producer.Advance(ctx, "a"), nil)
	for _, id := range []string{"a", "b"} {
		state, err := producer.Inspect(ctx, id)
		require(t, err, nil)
		if state.Status != workflow.Completed {
			t.Fatalf("expected completed run, got %+v", state)
		}
	}
}

// TestSQLiteScanDueRejectsInvalidDates exercises query validation before visiting records.
func TestSQLiteScanDueRejectsInvalidDates(t *testing.T) {
	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "due.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	visit := func(workflow.Record) error {
		t.Error("invalid scan returned a row")
		return nil
	}
	invalid := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
	require(t, store.ScanDue(ctx, time.Now(), workflow.DueCursor{}, 0, visit), workflow.ErrInvalid)
	require(t, store.ScanDue(ctx, invalid, workflow.DueCursor{}, 1, visit), workflow.ErrInvalid)
	require(t, store.ScanDue(ctx, time.Now(), workflow.DueCursor{DueAt: invalid, ID: "a"}, 1, visit), workflow.ErrInvalid)
}
