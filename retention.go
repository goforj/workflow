package workflow

import (
	"context"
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
		removed := false
		if err := e.change(ctx, run.ID, func(record *Record, state *runState) (bool, error) {
			removed = record.Revision == run.Revision && terminal(state.Status) && !state.Purged
			if removed {
				purgeState(state)
			}
			return removed, nil
		}); err != nil {
			return count, err
		}
		if removed {
			count++
		}
	}
	return count, nil
}

// terminal reports whether a worker can no longer advance the run.
func terminal(status Status) bool {
	return status == Completed || status == Failed || status == Canceled
}
