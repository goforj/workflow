package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/goforj/workflow"
)

// CheckSharedStore checks visibility, scan ordering, and competing revisions
// through two connections to one empty disposable store. The reader must
// implement workflow.DueScanner. If it also implements workflow.RunScanner,
// the check exercises operator scans. Discard the store after this check.
func CheckSharedStore(ctx context.Context, first, second workflow.Store) error {
	scanner, ok := second.(workflow.DueScanner)
	if !ok {
		return workflow.ErrUnsupported
	}
	boundary := time.Date(2026, 12, 3, 19, 22, 49, 11, time.UTC)
	err := errors.Join(
		checkDeadlineVisibility(ctx, first, second, scanner, boundary),
		checkCompetingUpdates(ctx, first, second, boundary),
		checkCanceledCalls(ctx, first, second, scanner, boundary),
	)
	if scanner, ok := second.(workflow.RunScanner); ok {
		return errors.Join(err, checkRunScan(ctx, scanner))
	}
	return err
}

// checkRunScan resumes an operator scan through a binary primary key.
func checkRunScan(ctx context.Context, scanner workflow.RunScanner) error {
	var first, later []string
	firstErr := scanner.Scan(ctx, "", 2, func(record workflow.Record) error {
		first = append(first, record.ID)
		return nil
	})
	laterErr := scanner.Scan(ctx, "a\x00b", 10, func(record workflow.Record) error {
		later = append(later, record.ID)
		return nil
	})
	return errors.Join(
		expectStore("scan first runs by ID", first, firstErr, []string{"a", "a\x00b"}, nil),
		expectStore("scan runs past a binary cursor", later, laterErr, []string{"future", "parked", "z", "é"}, nil),
	)
}

// checkDeadlineVisibility checks high precision and binary ordering across a connection boundary.
func checkDeadlineVisibility(ctx context.Context, first, second workflow.Store, scanner workflow.DueScanner, at time.Time) error {
	const binaryID = "a\x00b"
	payload := []byte{0, 1, 0x80, 0xff}
	var problems []error
	for _, record := range []workflow.Record{
		{ID: "parked", Revision: 1, State: payload},
		{ID: "future", Revision: 1, DueAt: at.Add(time.Nanosecond), State: payload},
		{ID: "é", Revision: 1, DueAt: at, State: payload},
		{ID: binaryID, Revision: 1, DueAt: at, State: payload},
		{ID: "a", Revision: 1, DueAt: at, State: payload},
		{ID: "z", Revision: 1, DueAt: at.Add(-time.Nanosecond), State: payload},
	} {
		created, err := first.Create(ctx, record)
		problems = append(problems, expectStore(fmt.Sprintf("create %q", record.ID), created, err, true, nil))
	}
	loaded, loadErr := second.Load(ctx, binaryID)
	loaded.DueAt = loaded.DueAt.UTC()
	before, beforeErr := second.Due(ctx, at.Add(-time.Nanosecond), 10)
	due, dueErr := second.Due(ctx, at, 10)
	after, afterErr := second.Due(ctx, at.Add(time.Nanosecond), 10)
	front, frontErr := dueIDs(ctx, scanner, at, workflow.DueCursor{}, 2)
	next, nextErr := dueIDs(ctx, scanner, at, workflow.DueCursor{DueAt: at, ID: "a"}, 2)
	last, lastErr := dueIDs(ctx, scanner, at, workflow.DueCursor{DueAt: at, ID: binaryID}, 2)
	return errors.Join(append(problems,
		expectStore("read binary key and opaque state", loaded, loadErr, workflow.Record{ID: binaryID, Revision: 1, DueAt: at, State: payload}, nil),
		expectStore("due before boundary", before, beforeErr, []string{"z"}, nil),
		expectStore("due at boundary", due, dueErr, []string{"z", "a", binaryID, "é"}, nil),
		expectStore("due after boundary", after, afterErr, []string{"z", "a", binaryID, "é", "future"}, nil),
		expectStore("scan first page", front, frontErr, []string{"z", "a"}, nil),
		expectStore("scan after equal deadline", next, nextErr, []string{binaryID, "é"}, nil),
		expectStore("scan after binary cursor", last, lastErr, []string{"é"}, nil),
	)...)
}

// dueIDs collects the scan order without issuing reads from inside the visitor.
func dueIDs(ctx context.Context, scanner workflow.DueScanner, through time.Time, cursor workflow.DueCursor, limit int) ([]string, error) {
	var ids []string
	err := scanner.ScanDue(ctx, through, cursor, limit, func(record workflow.Record) error {
		ids = append(ids, record.ID)
		return nil
	})
	return ids, err
}

// checkCompetingUpdates checks that only one worker can move the due time to its lease deadline.
func checkCompetingUpdates(ctx context.Context, first, second workflow.Store, at time.Time) error {
	type updateResult struct {
		record workflow.Record
		won    bool
		err    error
	}
	start := make(chan struct{})
	finished := make(chan updateResult, 2)
	for index, store := range []workflow.Store{first, second} {
		go func() {
			lease := time.Duration(index+1) * time.Minute
			record := workflow.Record{ID: "a", Revision: 2, DueAt: at.Add(lease), State: []byte{byte(index)}}
			<-start
			won, err := store.Update(ctx, record)
			finished <- updateResult{record: record, won: won, err: err}
		}()
	}
	close(start)
	var winner workflow.Record
	var writeErrors []error
	wins := 0
	for range 2 {
		result := <-finished
		writeErrors = append(writeErrors, result.err)
		if result.won {
			wins++
			winner = result.record
		}
	}
	left, leftErr := first.Load(ctx, "a")
	right, rightErr := second.Load(ctx, "a")
	left.DueAt, right.DueAt = left.DueAt.UTC(), right.DueAt.UTC()
	due, dueErr := second.Due(ctx, at, 10)
	stale, staleErr := second.Update(ctx, workflow.Record{ID: "a", Revision: 2, DueAt: at, State: []byte("stale")})
	return errors.Join(
		expectStore("commit exactly one competing revision", wins, errors.Join(writeErrors...), 1, nil),
		expectStore("read winner from first connection", left, leftErr, winner, nil),
		expectStore("read winner from second connection", right, rightErr, winner, nil),
		expectStore("hide claimed run until its new deadline", due, dueErr, []string{"z", "a\x00b", "é"}, nil),
		expectStore("reject stale retry", stale, staleErr, false, nil),
	)
}

// checkCanceledCalls ensures a canceled caller cannot commit a new revision.
func checkCanceledCalls(ctx context.Context, first, second workflow.Store, scanner workflow.DueScanner, at time.Time) error {
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	created, createErr := first.Create(canceled, workflow.Record{ID: "canceled", Revision: 1, State: []byte("test")})
	updated, updateErr := second.Update(canceled, workflow.Record{ID: "a", Revision: 3, State: []byte("test")})
	_, loadErr := first.Load(canceled, "a")
	_, dueErr := second.Due(canceled, at, 1)
	visited, scanErr := dueIDs(canceled, scanner, at, workflow.DueCursor{}, 1)
	_, missingErr := second.Load(ctx, "canceled")
	record, currentErr := first.Load(ctx, "a")
	return errors.Join(
		expectStore("cancel create", created, createErr, false, context.Canceled),
		expectStore("cancel update", updated, updateErr, false, context.Canceled),
		expectStore("cancel load", false, loadErr, false, context.Canceled),
		expectStore("cancel due", false, dueErr, false, context.Canceled),
		expectStore("cancel due scan", visited, scanErr, nil, context.Canceled),
		expectStore("reject canceled create", false, missingErr, false, workflow.ErrNotFound),
		expectStore("reject canceled revision", record.Revision, currentErr, 2, nil),
	)
}
