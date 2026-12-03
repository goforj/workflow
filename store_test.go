package workflow

import (
	"context"
	"reflect"
	"testing"
	"time"
)

// TestMemoryStoreContract covers owned snapshots and ordered due records.
func TestMemoryStoreContract(t *testing.T) {
	store := NewMemoryStore()
	ctx := t.Context()
	now := time.Unix(10, 0)
	for _, record := range []Record{
		{ID: "z", Revision: 1, DueAt: now},
		{ID: "a", Revision: 1, DueAt: now},
		{ID: "first", Revision: 1, DueAt: now.Add(-time.Second)},
		{ID: "later", Revision: 1, DueAt: now.Add(time.Second)},
		{ID: "done", Revision: 1},
	} {
		record.State = []byte("state")
		ok, err := store.Create(ctx, record)
		check(t, err, nil)
		if !ok {
			t.Fatal("create did not insert")
		}
		record.State[0] = 'X'
		loaded, err := store.Load(ctx, record.ID)
		check(t, err, nil)
		if string(loaded.State) != "state" {
			t.Fatal("store aliased input")
		}
		loaded.State[0] = 'X'
		again, err := store.Load(ctx, record.ID)
		check(t, err, nil)
		if string(again.State) != "state" {
			t.Fatal("store aliased output")
		}
	}
	ids, err := store.Due(ctx, now, 2)
	check(t, err, nil)
	if !reflect.DeepEqual(ids, []string{"first", "a"}) {
		t.Fatalf("due = %v", ids)
	}
	ok, err := store.Update(ctx, Record{ID: "absent", Revision: 2})
	check(t, err, nil)
	if ok {
		t.Fatal("updated missing row")
	}
	ok, err = store.Update(ctx, Record{ID: "first", Revision: 1})
	check(t, err, nil)
	if ok {
		t.Fatal("updated with a stale revision")
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = store.Create(cancelled, Record{})
	check(t, err, context.Canceled)
	_, err = store.Load(cancelled, "")
	check(t, err, context.Canceled)
	_, err = store.Update(cancelled, Record{})
	check(t, err, context.Canceled)
	_, err = store.Due(cancelled, now, 1)
	check(t, err, context.Canceled)
	_, err = store.Due(ctx, now, -1)
	check(t, err, ErrInvalid)
}
