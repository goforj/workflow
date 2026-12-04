package workflow

import (
	"context"
	"time"
)

// DueCursor identifies a position in deadline and run ID order. A zero cursor
// starts a new scan.
type DueCursor struct {
	DueAt time.Time
	ID    string
}

// DueScanner lets a store enumerate due records without interpreting their
// state. ScanDue visits up to limit due records, strictly after the cursor,
// ordered by deadline and then byte-wise ID. Each record is caller-owned.
// A visitor must avoid calling back into the store while it holds read resources.
type DueScanner interface {
	// ScanDue visits a page and stops on the first store or visitor error.
	ScanDue(ctx context.Context, through time.Time, after DueCursor, limit int, visit func(Record) error) error
}

// DueOptions controls one scan page. PageSize bounds the number of records
// examined. Use RegisteredOnly for workers that advance their own runs.
type DueOptions struct {
	After          DueCursor
	PageSize       int
	RegisteredOnly bool
}

// DueIssue identifies a due record skipped with ErrState, ErrStateVersion, or
// ErrDefinition. The scan leaves the stored record available for inspection.
type DueIssue struct {
	ID  string
	Err error
}

// DuePage describes candidates and skipped records from one batch. Read
// through Next even when Runs is empty. A zero Next ends the current scan.
type DuePage struct {
	Runs    []Snapshot
	Skipped []DueIssue
	Next    DueCursor
}

// ListDue scans the store's deadline index without claiming runs. Each page
// sees current deadlines. Once the scan ends, begin again to pick up newly due
// work. A zero PageSize examines 50 records and the maximum is 200.
func (e *Engine) ListDue(ctx context.Context, options DueOptions) (DuePage, error) {
	if options.PageSize < 0 || options.PageSize > 200 || (options.After.DueAt.IsZero() && options.After.ID != "") {
		return DuePage{}, ErrInvalid
	}
	scanner, ok := e.store.(DueScanner)
	if !ok {
		return DuePage{}, ErrUnsupported
	}
	limit := options.PageSize
	if limit == 0 {
		limit = 50
	}
	now := e.now().UTC()
	last, examined := options.After, 0
	var page DuePage
	err := scanner.ScanDue(ctx, now, options.After, limit+1, func(record Record) error {
		position := DueCursor{DueAt: record.DueAt, ID: record.ID}
		if examined > limit || position.DueAt.IsZero() || position.DueAt.After(now) || !position.after(last) {
			return ErrState
		}
		if examined == limit {
			page.Next = last
		} else if state, err := e.dueState(record, options.RegisteredOnly); err != nil {
			page.Skipped = append(page.Skipped, DueIssue{ID: record.ID, Err: err})
		} else {
			page.Runs = append(page.Runs, snapshot(record, state))
		}
		last = position
		examined++
		return nil
	})
	if err != nil {
		return DuePage{}, err
	}
	return page, nil
}

// ReserveDue reserves a publication attempt for an eligible run. Other
// schedulers can retry after the reservation expires, or after the run is
// claimed or rescheduled. The reservation does not delay Advance.
func (e *Engine) ReserveDue(ctx context.Context, id string, delay time.Duration) (bool, error) {
	if !validName(id) || delay <= 0 {
		return false, ErrInvalid
	}
	record, state, err := e.load(ctx, id)
	if err != nil {
		return false, err
	}
	now := e.now().UTC()
	if record.DueAt.IsZero() || record.DueAt.After(now) || (state.DispatchUntil != nil && now.Before(*state.DispatchUntil)) {
		return false, nil
	}
	until := now.Add(delay)
	state.DispatchUntil = &until
	return e.persist(ctx, record, state, nil)
}

// dueState keeps rows that cannot advance out of worker and scheduler batches.
func (e *Engine) dueState(record Record, registeredOnly bool) (runState, error) {
	state, err := decodeState(record)
	if err != nil {
		return runState{}, err
	}
	if !validName(record.ID) || !validName(state.Definition) || !validStatus(state.Status) || terminal(state.Status) {
		return runState{}, ErrState
	}
	if registeredOnly && e.definition(state.Definition).handle == nil {
		return runState{}, ErrDefinition
	}
	return state, nil
}

// after compares schedule positions with a zero cursor before every run.
func (p DueCursor) after(other DueCursor) bool {
	return other.DueAt.IsZero() || p.DueAt.After(other.DueAt) || (p.DueAt.Equal(other.DueAt) && p.ID > other.ID)
}
