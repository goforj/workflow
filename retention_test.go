package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// TestPruneOldRuns keeps recent, active, and previously purged runs out of a batch.
func TestPruneOldRuns(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	engine, now := testEngine(t, store)
	check(t, Register(engine, "test", func(*Run, int) error { return nil }), nil)
	start := engine.now()
	for _, id := range []string{"old", "same-z", "same-a", "recent", "active"} {
		check(t, engine.Start(ctx, id, "test", 1), nil)
	}
	check(t, engine.Cancel(ctx, "old"), nil)
	now.Add(int64(time.Hour))
	check(t, engine.Advance(ctx, "same-z"), nil)
	check(t, engine.Advance(ctx, "same-a"), nil)
	now.Add(int64(time.Hour))
	check(t, engine.Advance(ctx, "recent"), nil)
	through := start.Add(time.Hour)
	var ids []string
	engine.SetObserver(func(_ context.Context, event Event) {
		if event.Purged {
			ids = append(ids, event.Run.ID)
		}
	})
	count, err := engine.Prune(ctx, through, 2)
	check(t, err, nil)
	if count != 2 || !reflect.DeepEqual(ids, []string{"old", "same-a"}) {
		t.Fatalf("first prune = %d, %v", count, ids)
	}
	count, err = engine.Prune(ctx, through, 10)
	check(t, err, nil)
	if count != 1 || ids[2] != "same-z" {
		t.Fatalf("second prune = %d, %v", count, ids)
	}
	count, err = engine.Prune(ctx, through, 10)
	check(t, err, nil)
	if count != 0 {
		t.Fatalf("repeated purge removed %d runs", count)
	}
	check(t, engine.Start(ctx, "old", "test", 1), ErrPurged)
	check(t, engine.Start(ctx, "recent", "test", 1), nil)
	assertStatus(t, engine, "active", Pending)
	_, err = store.Finished(ctx, through, 0)
	check(t, err, ErrInvalid)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = engine.Prune(canceled, through, 10)
	check(t, err, context.Canceled)
}

type retentionStore struct {
	*MemoryStore
	selectRuns func([]FinishedRun) []FinishedRun
}

// Finished inserts a competing mutation after the store selects a retention page.
func (s retentionStore) Finished(ctx context.Context, through time.Time, limit int) ([]FinishedRun, error) {
	runs, err := s.MemoryStore.Finished(ctx, through, limit)
	return s.selectRuns(runs), err
}

// TestPruneSkipsRetriedRevision protects a run that settles again after selection.
func TestPruneSkipsRetriedRevision(t *testing.T) {
	ctx := t.Context()
	var engine *Engine
	store := retentionStore{MemoryStore: NewMemoryStore(), selectRuns: func(runs []FinishedRun) []FinishedRun {
		check(t, engine.Retry(ctx, "run"), nil)
		check(t, engine.Advance(ctx, "run"), nil)
		return runs
	}}
	engine, _ = testEngine(t, store)
	check(t, Register(engine, "test", func(*Run, int) error { return errors.New("failed") }), nil)
	check(t, engine.Start(ctx, "run", "test", 0), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	count, err := engine.Prune(ctx, engine.now(), 1)
	check(t, err, nil)
	if count != 0 {
		t.Fatalf("stale candidate purged a different revision: %d", count)
	}
	check(t, engine.Retry(ctx, "run"), nil)
}

// TestPruneErrors reports unsupported stores, invalid bounds, and partial progress.
func TestPruneErrors(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, interceptedStore{Store: NewMemoryStore()})
	_, err := engine.Prune(ctx, time.Time{}, 1)
	check(t, err, ErrInvalid)
	_, err = engine.Prune(ctx, engine.now(), 0)
	check(t, err, ErrInvalid)
	_, err = engine.Prune(ctx, engine.now(), 201)
	check(t, err, ErrInvalid)
	_, err = engine.Prune(ctx, engine.now(), 1)
	check(t, err, ErrUnsupported)

	store := retentionStore{MemoryStore: NewMemoryStore(), selectRuns: func(runs []FinishedRun) []FinishedRun {
		return append(runs, FinishedRun{ID: "absent", Revision: 1})
	}}
	engine, _ = testEngine(t, store)
	check(t, Register(engine, "test", func(*Run, int) error { return nil }), nil)
	check(t, engine.Start(ctx, "run", "test", 0), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	_, err = engine.Prune(ctx, engine.now(), 1)
	check(t, err, ErrState)
	count, err := engine.Prune(ctx, engine.now(), 2)
	check(t, err, ErrNotFound)
	if count != 1 {
		t.Fatalf("partial prune count = %d", count)
	}
}
