package workflow

import (
	"context"
	"errors"
)

// ErrUnsupported indicates that the configured store lacks an optional operation.
var ErrUnsupported = errors.New("workflow: operation unsupported by this store")

// RunScanner lets a store support run discovery without interpreting engine
// state. Scan visits up to limit records by ascending ID, strictly after afterID.
// An empty afterID starts at the beginning. Stop and return the first error,
// including an error from visit. Each record passed to visit is caller-owned.
// The visitor must avoid accessing the store while Scan holds read resources.
type RunScanner interface {
	// Scan visits a bounded page of run records.
	Scan(ctx context.Context, afterID string, limit int, visit func(Record) error) error
}

// ListOptions filters snapshots by exact definition and status. AfterID is the
// previous page's NextAfterID. PageSize bounds the number of records examined.
type ListOptions struct {
	Definition string
	Status     Status
	AfterID    string
	PageSize   int
}

// RunPage contains the snapshots matching the query. Continue while NextAfterID
// is set, including when the current page has no matches.
type RunPage struct {
	Runs        []Snapshot
	NextAfterID string
}

// ListRuns lists lightweight run snapshots from a store that implements
// RunScanner. Zero PageSize examines 50 records. The maximum is 200. Each page
// reads the current store, so inserts and status changes can appear between calls.
func (e *Engine) ListRuns(ctx context.Context, options ListOptions) (RunPage, error) {
	page, err := e.listRuns(ctx, options, false)
	return page.RunPage, err
}

// RunIssue identifies an unreadable run encountered during operator discovery.
type RunIssue struct {
	ID  string
	Err error
}

// RunSearchPage contains matches and unreadable records from one bounded scan.
type RunSearchPage struct {
	RunPage
	Skipped []RunIssue
}

// SearchRuns lists runs and reports unreadable records without blocking later pages.
func (e *Engine) SearchRuns(ctx context.Context, options ListOptions) (RunSearchPage, error) {
	return e.listRuns(ctx, options, true)
}

// listRuns shares filtering and cursor behavior between strict and tolerant scans.
func (e *Engine) listRuns(ctx context.Context, options ListOptions, skipUnreadable bool) (RunSearchPage, error) {
	if options.PageSize < 0 || options.PageSize > 200 ||
		(!skipUnreadable && options.AfterID != "" && !validName(options.AfterID)) ||
		(options.Definition != "" && !validName(options.Definition)) ||
		(options.Status != "" && !validStatus(options.Status)) {
		return RunSearchPage{}, ErrInvalid
	}
	scanner, ok := e.store.(RunScanner)
	if !ok {
		return RunSearchPage{}, ErrUnsupported
	}
	limit := options.PageSize
	if limit == 0 {
		limit = 50
	}
	page := RunSearchPage{RunPage: RunPage{Runs: make([]Snapshot, 0, limit)}}
	last, examined := options.AfterID, 0
	err := scanner.Scan(ctx, options.AfterID, limit+1, func(record Record) error {
		if examined > limit || record.ID <= last || (!skipUnreadable && !validName(record.ID)) {
			return ErrState
		}
		if examined == limit {
			page.NextAfterID = last
		} else {
			state, err := decodeState(record)
			if !validName(record.ID) || (skipUnreadable && err == nil && (!validName(state.Definition) || !validStatus(state.Status))) {
				err = ErrState
			}
			if err != nil {
				if !skipUnreadable {
					return err
				}
				page.Skipped = append(page.Skipped, RunIssue{ID: record.ID, Err: err})
			} else if (options.Definition == "" || options.Definition == state.Definition) &&
				(options.Status == "" || options.Status == state.Status) {
				page.Runs = append(page.Runs, snapshot(record, state))
			}
		}
		examined++
		last = record.ID
		return nil
	})
	if err != nil {
		return RunSearchPage{}, err
	}
	return page, nil
}

// validStatus accepts the public statuses understood by workflow operators.
func validStatus(status Status) bool {
	switch status {
	case Pending, Running, Waiting, Paused, Completed, Failed, Canceled:
		return true
	default:
		return false
	}
}
