package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

// TestListRuns checks exact filters and stable run ID cursors across sparse pages.
func TestListRuns(t *testing.T) {
	engine, _ := testEngine(t, NewMemoryStore())
	ctx := t.Context()
	check(t, Register(engine, "review.v1", func(*Run, int) error { return errors.New("private failure") }), nil)
	check(t, Register(engine, "report.v1", func(*Run, int) error { return errors.New("private report failure") }), nil)
	check(t, engine.Start(ctx, "review-c", "review.v1", 9), nil)
	check(t, engine.Start(ctx, "review-b", "review.v1", 9), nil)
	check(t, engine.Start(ctx, "report-a", "report.v1", 9), nil)
	check(t, engine.Advance(ctx, "report-a"), nil)
	check(t, engine.Advance(ctx, "review-c"), nil)

	all, err := engine.ListRuns(ctx, ListOptions{})
	check(t, err, nil)
	if len(all.Runs) != 3 || all.Runs[0].ID != "report-a" || all.Runs[1].ID != "review-b" || all.NextAfterID != "" {
		t.Fatalf("unfiltered runs = %+v", all)
	}
	options := ListOptions{Definition: "review.v1", Status: Failed, PageSize: 2}
	first, err := engine.ListRuns(ctx, options)
	check(t, err, nil)
	if len(first.Runs) != 0 || first.NextAfterID != "review-b" {
		t.Fatalf("first page = %+v", first)
	}
	options.AfterID = first.NextAfterID
	last, err := engine.ListRuns(ctx, options)
	check(t, err, nil)
	want := []Snapshot{{ID: "review-c", Definition: "review.v1", Status: Failed, Failure: "workflow returned an error"}}
	if !reflect.DeepEqual(last.Runs, want) || last.NextAfterID != "" {
		t.Fatalf("last page = %+v", last)
	}
}

// TestListRunsRejectsInvalidFiltersAndStores keeps the original Store interface optional.
func TestListRunsRejectsInvalidFiltersAndStores(t *testing.T) {
	engine, _ := testEngine(t, NewMemoryStore())
	for _, options := range []ListOptions{
		{PageSize: -1}, {PageSize: 201}, {AfterID: " invalid"}, {Definition: "invalid "}, {Status: "unknown"},
	} {
		_, err := engine.ListRuns(t.Context(), options)
		check(t, err, ErrInvalid)
	}
	engine, _ = testEngine(t, interceptedStore{Store: NewMemoryStore()})
	_, err := engine.ListRuns(t.Context(), ListOptions{})
	check(t, err, ErrUnsupported)
}

type scanStore struct {
	Store
	records []Record
}

// Scan injects malformed store responses to exercise the engine's boundary.
func (s scanStore) Scan(_ context.Context, _ string, _ int, visit func(Record) error) error {
	for _, record := range s.records {
		if err := visit(record); err != nil {
			return err
		}
	}
	return nil
}

// TestListRunsRejectsCorruptRows does not return a partial page from a bad store.
func TestListRunsRejectsCorruptRows(t *testing.T) {
	good := func(id string) Record {
		return Record{ID: id, State: []byte(`{"version":1,"definition":"review.v1","status":"waiting"}`)}
	}
	for _, records := range [][]Record{
		{good(" invalid")}, {good("b"), good("a")}, {good("a"), good("b"), good("c")}, {{ID: "a", State: []byte(`{"version":99}`)}},
	} {
		engine, _ := testEngine(t, scanStore{Store: NewMemoryStore(), records: records})
		page, err := engine.ListRuns(t.Context(), ListOptions{PageSize: 1})
		check(t, err, ErrState)
		if page.Runs != nil || page.NextAfterID != "" {
			t.Fatalf("error returned a partial page: %+v", page)
		}
	}
}

// TestMemoryScanStopsAndOwnsRecords verifies cancellation, errors, and copy ownership.
func TestMemoryScanStopsAndOwnsRecords(t *testing.T) {
	store := NewMemoryStore()
	ctx := t.Context()
	for _, id := range []string{"a", "b"} {
		_, err := store.Create(ctx, Record{ID: id, State: []byte("original")})
		check(t, err, nil)
	}
	stop := errors.New("visitor stopped")
	visit := func(record Record) error {
		record.State[0] = 'X'
		return stop
	}
	check(t, store.Scan(ctx, "", 0, visit), ErrInvalid)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	check(t, store.Scan(canceled, "", 1, visit), context.Canceled)
	check(t, store.Scan(ctx, "", 1, visit), stop)
	got, err := store.Load(ctx, "a")
	check(t, err, nil)
	if string(got.State) != "original" {
		t.Fatalf("visitor mutated the stored record: %+v", got)
	}
	cancelScan, finish := context.WithCancel(ctx)
	defer finish()
	check(t, store.Scan(cancelScan, "", 2, func(Record) error {
		finish()
		return nil
	}), context.Canceled)
}
