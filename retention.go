package workflow

import (
	"context"
	"errors"
	"time"
)

// FinishedRun identifies the exact revision that finished at the store.
type FinishedRun struct {
	ID       string
	Revision int64
}

// RetentionStore supports an index of finished runs without interpreting
// workflow payloads. Implement it alongside Store to enable Engine.Prune.
type RetentionStore interface {
	// UpdateFinished commits the record and index together under Store.Update's
	// revision check. A zero finishedAt clears the index entry.
	UpdateFinished(ctx context.Context, record Record, finishedAt time.Time) (bool, error)
	// Finished returns at most limit current revisions at or before through,
	// ordered by finish time and ID. Skip index entries superseded by Update.
	Finished(ctx context.Context, through time.Time, limit int) ([]FinishedRun, error)
}

// FinishedCursor identifies a position in finish time and byte-wise run ID order.
// A zero cursor starts at the oldest finished run.
type FinishedCursor struct {
	FinishedAt time.Time
	ID         string
}

// FinishedEntry adds the indexed finish time to a finished revision.
type FinishedEntry struct {
	FinishedRun
	FinishedAt time.Time
}

// FinishedScanner extends retention stores with bounded, resumable scans.
type FinishedScanner interface {
	RetentionStore
	// FinishedAfter returns at most limit current finished revisions at or
	// before through, ordered by finish time and ID, strictly after the cursor.
	FinishedAfter(ctx context.Context, through time.Time, after FinishedCursor, limit int) ([]FinishedEntry, error)
}

// PruneResult reports confirmed purges and rows preserved for operator review.
type PruneResult struct {
	Purged  int
	Skipped []RunIssue
	Next    FinishedCursor
}

// Prune purges up to limit runs finished at or before through, oldest first.
// It keeps run IDs reserved. It skips runs changed since selection and returns
// the confirmed purge count if an error interrupts the batch. Limit must be
// between 1 and 200. A store must implement RetentionStore to support pruning.
func (e *Engine) Prune(ctx context.Context, through time.Time, limit int) (int, error) {
	if through.IsZero() || limit < 1 || limit > 200 {
		return 0, ErrInvalid
	}
	store, ok := e.store.(RetentionStore)
	if !ok {
		return 0, ErrUnsupported
	}
	runs, err := store.Finished(ctx, through.UTC(), limit)
	if err != nil {
		return 0, err
	}
	if len(runs) > limit {
		return 0, ErrState
	}
	count := 0
	for _, run := range runs {
		removed, err := e.pruneFinished(ctx, run)
		if err != nil {
			return count, err
		}
		if removed {
			count++
		}
	}
	return count, nil
}

// PrunePage examines up to limit runs finished at or before through, oldest
// first. It keeps run IDs reserved and leaves unreadable records in Skipped.
// Limit must be between 1 and 200. The store must implement FinishedScanner.
// Follow Next with the same cutoff even when Purged is zero. A zero Next ends
// the scan. On a store error, the result contains confirmed progress and a
// zero Next. Retry from the input cursor to continue that sweep.
func (e *Engine) PrunePage(ctx context.Context, through time.Time, after FinishedCursor, limit int) (PruneResult, error) {
	if through.IsZero() || limit < 1 || limit > 200 || (after.FinishedAt.IsZero() && after.ID != "") {
		return PruneResult{}, ErrInvalid
	}
	store, ok := e.store.(FinishedScanner)
	if !ok {
		return PruneResult{}, ErrUnsupported
	}
	entries, err := store.FinishedAfter(ctx, through.UTC(), after, limit+1)
	if err != nil {
		return PruneResult{}, err
	}
	if len(entries) > limit+1 {
		return PruneResult{}, ErrState
	}
	last := after
	for _, entry := range entries {
		position := entry.cursor()
		if position.FinishedAt.IsZero() || position.FinishedAt.After(through) || !position.after(last) {
			return PruneResult{}, ErrState
		}
		last = position
	}
	var result PruneResult
	for _, entry := range entries[:min(len(entries), limit)] {
		if !validName(entry.ID) {
			result.Skipped = append(result.Skipped, RunIssue{ID: entry.ID, Err: ErrState})
			continue
		}
		removed, err := e.pruneFinished(ctx, entry.FinishedRun)
		switch {
		case err == nil:
			if removed {
				result.Purged++
			}
		case !errors.Is(err, ErrCommitUnknown) && (errors.Is(err, ErrState) || errors.Is(err, ErrNotFound)):
			result.Skipped = append(result.Skipped, RunIssue{ID: entry.ID, Err: err})
		default:
			return result, err
		}
	}
	if len(entries) > limit {
		result.Next = entries[limit-1].cursor()
	}
	return result, nil
}

// pruneFinished rechecks the selected revision before clearing its saved values.
func (e *Engine) pruneFinished(ctx context.Context, run FinishedRun) (bool, error) {
	removed := false
	err := e.change(ctx, run.ID, func(record *Record, state *runState) (bool, error) {
		removed = record.Revision == run.Revision && terminal(state.Status) && !state.Purged
		if removed {
			purgeState(state)
		}
		return removed, nil
	})
	return removed, err
}

// cursor returns the position of the selected revision in the finish index.
func (entry FinishedEntry) cursor() FinishedCursor {
	return FinishedCursor{FinishedAt: entry.FinishedAt, ID: entry.ID}
}

// after compares finish positions with a zero cursor before every run.
func (position FinishedCursor) after(other FinishedCursor) bool {
	return other.FinishedAt.IsZero() || position.FinishedAt.After(other.FinishedAt) ||
		(position.FinishedAt.Equal(other.FinishedAt) && position.ID > other.ID)
}

// terminal reports whether a worker can no longer advance the run.
func terminal(status Status) bool {
	return status == Completed || status == Failed || status == Canceled
}
