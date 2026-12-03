package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/goforj/workflow"
)

// CheckStore exercises the portable Store contract against an empty disposable
// store. It writes test records and checks revision fencing, state ownership,
// and deadline ordering. Discard the store after the check.
func CheckStore(ctx context.Context, store workflow.Store) error {
	now := time.Unix(0, 10).UTC()
	state := []byte("opaque")
	first := workflow.Record{ID: "first", Revision: 1, DueAt: now.Add(-time.Nanosecond), State: state}
	second := workflow.Record{ID: "second", Revision: 1, DueAt: now, State: []byte("second")}
	third := workflow.Record{ID: "third", Revision: 1, DueAt: now, State: []byte("third")}
	for _, record := range []workflow.Record{third, second, first} {
		ok, err := store.Create(ctx, record)
		if err := expectStore("create "+record.ID, ok, err, true, nil); err != nil {
			return err
		}
	}
	state[0] = 'X'
	loaded, loadErr := store.Load(ctx, first.ID)
	loaded.DueAt = loaded.DueAt.UTC()
	first.State = []byte("opaque")
	if err := expectStore("load independent state", loaded, loadErr, first, nil); err != nil {
		return err
	}
	loaded.State[0] = 'Y'
	duplicate, duplicateErr := store.Create(ctx, first)
	current, currentErr := store.Load(ctx, first.ID)
	due, dueErr := store.Due(ctx, now, 2)
	first.Revision++
	first.DueAt = time.Time{}
	updated, updateErr := store.Update(ctx, first)
	stale, staleErr := store.Update(ctx, first)
	first.State[0] = 'Z'
	settled, settledErr := store.Load(ctx, first.ID)
	first.State = []byte("opaque")
	settled.DueAt = settled.DueAt.UTC()
	remaining, remainingErr := store.Due(ctx, now, 5)
	_, missingErr := store.Load(ctx, "missing")
	return errors.Join(
		expectStore("reject duplicate create", duplicate, duplicateErr, false, nil),
		expectStore("keep deadline order", due, dueErr, []string{"first", "second"}, nil),
		expectStore("keep caller-owned load", current.State, currentErr, first.State, nil),
		expectStore("commit next revision", updated, updateErr, true, nil),
		expectStore("reject stale revision", stale, staleErr, false, nil),
		expectStore("load settled revision", settled, settledErr, first, nil),
		expectStore("remove settled deadline", remaining, remainingErr, []string{"second", "third"}, nil),
		expectStore("report missing run", false, missingErr, false, workflow.ErrNotFound),
	)
}

// expectStore reports the operation and mismatch without hiding a store error.
func expectStore[T any](operation string, got T, err error, want T, wantErr error) error {
	if !errors.Is(err, wantErr) || !reflect.DeepEqual(got, want) {
		return fmt.Errorf("workflow store %s: got %v (error %v), want %v (error %v)", operation, got, err, want, wantErr)
	}
	return nil
}
