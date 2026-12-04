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

// TestPrunePagePassesUnreadableRuns keeps unreadable revisions while advancing the finish cursor.
func TestPrunePagePassesUnreadableRuns(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	engine, clock := testEngine(t, store)
	at := engine.now()
	for _, fixture := range []struct {
		id, state string
	}{{"b-future", `{"version":99}`}, {"a-broken", "invalid"}, {" invalid", "invalid"}} {
		record := Record{ID: fixture.id, Revision: 1, State: []byte(fixture.state)}
		created, err := store.Create(ctx, record)
		check(t, err, nil)
		record.Revision++
		settled, err := store.UpdateFinished(ctx, record, at)
		check(t, err, nil)
		if !created || !settled {
			t.Fatalf("could not seed %q", fixture.id)
		}
	}
	check(t, Register(engine, "test", func(*Run, int) error { return nil }), nil)
	check(t, engine.Start(ctx, "c-finished", "test", 0), nil)
	check(t, engine.Advance(ctx, "c-finished"), nil)
	clock.Add(int64(time.Hour))
	check(t, engine.Start(ctx, "recent", "test", 0), nil)
	check(t, engine.Advance(ctx, "recent"), nil)
	count, err := engine.Prune(ctx, at, 1)
	check(t, err, ErrState)
	if count != 0 {
		t.Fatalf("strict prune removed %d runs", count)
	}

	var cursor FinishedCursor
	for _, want := range []RunIssue{{ID: " invalid", Err: ErrState}, {ID: "a-broken", Err: ErrState}, {ID: "b-future", Err: ErrStateVersion}} {
		page, err := engine.PrunePage(ctx, at, cursor, 1)
		check(t, err, nil)
		if page.Purged != 0 || len(page.Skipped) != 1 || page.Skipped[0].ID != want.ID ||
			page.Next.ID != want.ID || !page.Next.FinishedAt.Equal(at) {
			t.Fatalf("page for %q = %+v", want.ID, page)
		}
		check(t, page.Skipped[0].Err, want.Err)
		preserved, err := store.Load(ctx, want.ID)
		check(t, err, nil)
		if preserved.Revision != 2 {
			t.Fatalf("unreadable record was changed: %+v", preserved)
		}
		cursor = page.Next
	}
	page, err := engine.PrunePage(ctx, at, cursor, 1)
	check(t, err, nil)
	if page.Purged != 1 || len(page.Skipped) != 0 || page.Next != (FinishedCursor{}) {
		t.Fatalf("last page = %+v", page)
	}
	check(t, engine.Start(ctx, "c-finished", "test", 0), ErrPurged)
	check(t, engine.Start(ctx, "recent", "test", 0), nil)
}

type finishedPageStore struct {
	*MemoryStore
	entries []FinishedEntry
	scanErr error
	failID  string
}

// FinishedAfter supplies pages with the invalid positions a custom store could return.
func (s *finishedPageStore) FinishedAfter(context.Context, time.Time, FinishedCursor, int) ([]FinishedEntry, error) {
	return s.entries, s.scanErr
}

// UpdateFinished can lose the acknowledgement for one selected purge.
func (s *finishedPageStore) UpdateFinished(ctx context.Context, record Record, at time.Time) (bool, error) {
	committed, err := s.MemoryStore.UpdateFinished(ctx, record, at)
	if committed && at.IsZero() && record.ID == s.failID {
		return false, ErrState
	}
	return committed, err
}

// TestPrunePageErrors covers invalid cursors, malformed pages, and uncertain writes.
func TestPrunePageErrors(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, interceptedStore{Store: NewMemoryStore()})
	at := engine.now()
	_, err := engine.PrunePage(ctx, time.Time{}, FinishedCursor{}, 1)
	check(t, err, ErrInvalid)
	_, err = engine.PrunePage(ctx, at, FinishedCursor{}, 0)
	check(t, err, ErrInvalid)
	_, err = engine.PrunePage(ctx, at, FinishedCursor{}, 201)
	check(t, err, ErrInvalid)
	_, err = engine.PrunePage(ctx, at, FinishedCursor{ID: "a"}, 1)
	check(t, err, ErrInvalid)
	_, err = engine.PrunePage(ctx, at, FinishedCursor{}, 1)
	check(t, err, ErrUnsupported)

	store := &finishedPageStore{MemoryStore: NewMemoryStore()}
	engine, _ = testEngine(t, store)
	store.scanErr = context.Canceled
	_, err = engine.PrunePage(ctx, at, FinishedCursor{}, 1)
	check(t, err, context.Canceled)
	store.scanErr = nil
	absent := FinishedEntry{FinishedRun: FinishedRun{ID: "absent", Revision: 1}, FinishedAt: at}
	for _, entries := range [][]FinishedEntry{
		{absent, absent, absent},
		{{FinishedRun: absent.FinishedRun}},
		{{FinishedRun: absent.FinishedRun, FinishedAt: at.Add(time.Hour)}},
		{absent, absent},
	} {
		store.entries = entries
		_, err = engine.PrunePage(ctx, at, FinishedCursor{}, 1)
		check(t, err, ErrState)
	}
	store.entries = []FinishedEntry{absent}
	page, err := engine.PrunePage(ctx, at, FinishedCursor{}, 1)
	check(t, err, nil)
	if page.Purged != 0 || len(page.Skipped) != 1 || page.Skipped[0].ID != absent.ID || page.Next != (FinishedCursor{}) {
		t.Fatalf("missing record page = %+v", page)
	}
	check(t, page.Skipped[0].Err, ErrNotFound)

	check(t, Register(engine, "test", func(*Run, int) error { return nil }), nil)
	store.entries = nil
	for _, id := range []string{"a", "b", "c"} {
		check(t, engine.Start(ctx, id, "test", 0), nil)
		check(t, engine.Advance(ctx, id), nil)
		record, err := store.Load(ctx, id)
		check(t, err, nil)
		store.entries = append(store.entries, FinishedEntry{
			FinishedRun: FinishedRun{ID: id, Revision: record.Revision}, FinishedAt: at,
		})
	}
	store.failID = "b"
	page, err = engine.PrunePage(ctx, at, FinishedCursor{}, 2)
	check(t, err, ErrCommitUnknown)
	check(t, err, ErrState)
	if page.Purged != 1 || len(page.Skipped) != 0 || page.Next != (FinishedCursor{}) {
		t.Fatalf("uncertain write page = %+v", page)
	}
	check(t, engine.Start(ctx, "a", "test", 0), ErrPurged)
	check(t, engine.Start(ctx, "b", "test", 0), ErrPurged)
	check(t, engine.Start(ctx, "c", "test", 0), nil)
}
