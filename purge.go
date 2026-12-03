package workflow

import (
	"context"
	"errors"
)

// ErrPurged indicates that a run's ID is reserved but its payloads are gone.
var ErrPurged = errors.New("workflow: run data purged")

// Purge removes the input, result, signals, and checkpoints of a finished run.
// It keeps the run's ID and status visible. Purging a failed run ends its
// eligibility for Retry. Repeating Purge is safe. Active runs return ErrClosed.
func (e *Engine) Purge(ctx context.Context, id string) error {
	return e.change(ctx, id, func(_ *Record, state *runState) (bool, error) {
		if state.Purged {
			return false, nil
		}
		if !terminal(state.Status) {
			return false, ErrClosed
		}
		purgeState(state)
		return true, nil
	})
}

// purgeState retains terminal metadata and drops values and inboxes.
func purgeState(state *runState) {
	*state = runState{
		Version:    max(state.Version, extendedStateVersion),
		Definition: state.Definition,
		Status:     state.Status,
		Failure:    state.Failure,
		Purged:     true,
	}
}
