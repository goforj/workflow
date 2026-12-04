package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// TestListDueSkipsUnreadableRows keeps bad state available without stalling other runs.
func TestListDueSkipsUnreadableRows(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	worker, _ := testEngine(t, store)
	now := worker.now()
	for _, record := range []Record{
		{ID: "new-schema", Revision: 1, DueAt: now.Add(-2 * time.Nanosecond), State: []byte(`{"version":99,"status":{"phase":"pending"}}`)},
		{ID: "corrupt", Revision: 1, DueAt: now.Add(-time.Nanosecond), State: []byte(`broken`)},
		{ID: "no definition", Revision: 1, DueAt: now, State: []byte(`{"version":1,"status":"pending"}`)},
		{ID: "zz future", Revision: 1, DueAt: now.Add(time.Nanosecond), State: []byte(`broken`)},
	} {
		_, err := store.Create(ctx, record)
		check(t, err, nil)
	}
	check(t, Register(worker, "review.v1", func(*Run, int) error { return nil }), nil)
	check(t, worker.Start(ctx, "valid", "review.v1", 0), nil)
	page, err := worker.ListDue(ctx, DueOptions{PageSize: 1})
	check(t, err, nil)
	if len(page.Runs) != 0 || len(page.Skipped) != 1 || page.Skipped[0].ID != "new-schema" || page.Next.ID != "new-schema" {
		t.Fatalf("first page = %+v", page)
	}
	check(t, page.Skipped[0].Err, ErrStateVersion)
	check(t, page.Skipped[0].Err, ErrState)
	check(t, worker.Advance(ctx, "new-schema"), ErrStateVersion)
	page, err = worker.ListDue(ctx, DueOptions{After: page.Next})
	check(t, err, nil)
	if len(page.Runs) != 1 || page.Runs[0].ID != "valid" || len(page.Skipped) != 2 || page.Next != (DueCursor{}) {
		t.Fatalf("remaining page = %+v", page)
	}
	for i, id := range []string{"corrupt", "no definition"} {
		if page.Skipped[i].ID != id || page.Skipped[i].Err != ErrState {
			t.Fatalf("wrong corrupt record classification: %+v", page.Skipped[i])
		}
	}
	check(t, worker.Advance(ctx, "valid"), nil)
	assertStatus(t, worker, "valid", Completed)
	record, err := store.Load(ctx, "new-schema")
	check(t, err, nil)
	if record.Revision != 1 || record.DueAt != now.Add(-2*time.Nanosecond) {
		t.Fatalf("listing or advancing mutated unsupported state: %+v", record)
	}
}

type dueScanStore struct {
	Store
	records []Record
}

// ScanDue injects malformed ordering or bounds to check the engine boundary.
func (s dueScanStore) ScanDue(_ context.Context, _ time.Time, _ DueCursor, _ int, visit func(Record) error) error {
	for _, record := range s.records {
		if err := visit(record); err != nil {
			return err
		}
	}
	return nil
}

// TestListDueValidatesInputs rejects invalid options and pages without hiding store errors.
func TestListDueValidatesInputs(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, interceptedStore{Store: NewMemoryStore()})
	for _, options := range []DueOptions{{PageSize: -1}, {PageSize: 201}, {After: DueCursor{ID: "missing date"}}} {
		_, err := engine.ListDue(ctx, options)
		check(t, err, ErrInvalid)
	}
	_, err := engine.ListDue(ctx, DueOptions{})
	check(t, err, ErrUnsupported)

	valid := Record{ID: "b", DueAt: engine.now(), State: []byte(`{"version":1,"definition":"review.v1","status":"waiting"}`)}
	for _, records := range [][]Record{
		{{ID: "zero"}},
		{{ID: "future", DueAt: engine.now().Add(time.Nanosecond)}},
		{valid, {ID: "a", DueAt: engine.now()}},
		{valid, {ID: "c", DueAt: engine.now()}, {ID: "d", DueAt: engine.now()}},
	} {
		reader, _ := testEngine(t, dueScanStore{Store: NewMemoryStore(), records: records})
		page, err := reader.ListDue(ctx, DueOptions{PageSize: 1})
		check(t, err, ErrState)
		if !reflect.DeepEqual(page, DuePage{}) {
			t.Fatalf("invalid scanner returned a partial page: %+v", page)
		}
	}
}

// TestReserveDue separates the publication window from the worker claim.
func TestReserveDue(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	engine, now := testEngine(t, store)
	check(t, Register(engine, "review", func(run *Run, _ int) error {
		return run.Sleep("review window", time.Second)
	}), nil)
	const delay = time.Minute
	_, err := engine.ReserveDue(ctx, "", delay)
	check(t, err, ErrInvalid)
	_, err = engine.ReserveDue(ctx, "run", 0)
	check(t, err, ErrInvalid)
	_, err = engine.ReserveDue(ctx, "missing", delay)
	check(t, err, ErrNotFound)
	check(t, engine.Start(ctx, "run", "review", 0), nil)
	dueAt := engine.now()
	reserve := func(want bool) {
		t.Helper()
		reserved, err := engine.ReserveDue(ctx, "run", delay)
		check(t, err, nil)
		if reserved != want {
			t.Fatalf("reserved = %t at %s, want %t", reserved, engine.now(), want)
		}
	}
	reserve(true)
	check(t, engine.Signal(ctx, "run", "unrelated", 42), nil)
	stored, state, err := engine.load(ctx, "run")
	check(t, err, nil)
	if !stored.DueAt.Equal(dueAt) || state.Version != stateVersion || state.Claim != 0 {
		t.Fatalf("reservation changed eligibility, format, or claim: %+v, %+v", stored, state)
	}
	now.Add(int64(delay - time.Nanosecond))
	reserve(false)
	now.Add(1)
	reserve(true)
	check(t, engine.Advance(ctx, "run"), nil)
	assertStatus(t, engine, "run", Waiting)
	reserve(false)
	now.Add(int64(time.Second))
	reserve(true)
	check(t, engine.Cancel(ctx, "run"), nil)
	reserve(false)
	_, state, err = engine.load(ctx, "run")
	check(t, err, nil)
	if state.DispatchUntil != nil {
		t.Fatal("canceled run kept its publication window")
	}
}

// TestMemoryScanDueHonorsCancellation checks visitor errors and record ownership.
func TestMemoryScanDueHonorsCancellation(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	e, _ := testEngine(t, store)
	for _, id := range []string{"b", "a"} {
		_, err := store.Create(ctx, Record{ID: id, DueAt: e.now(), State: []byte("original")})
		check(t, err, nil)
	}
	stop := errors.New("visitor stopped")
	visit := func(record Record) error {
		record.State[0] = 'X'
		return stop
	}
	check(t, store.ScanDue(ctx, e.now(), DueCursor{}, 0, visit), ErrInvalid)
	check(t, store.ScanDue(ctx, e.now(), DueCursor{}, 1, visit), stop)
	loaded, err := store.Load(ctx, "a")
	check(t, err, nil)
	if string(loaded.State) != "original" {
		t.Fatalf("visitor changed stored state: %q", loaded.State)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	check(t, store.ScanDue(canceled, e.now(), DueCursor{}, 2, func(Record) error {
		cancel()
		return nil
	}), context.Canceled)
}
