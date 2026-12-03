package workflow

import (
	"context"
	"slices"
	"strings"
	"time"
)

// CheckpointKind identifies the operation that recorded a checkpoint.
type CheckpointKind string

const (
	// CheckpointAction records a side effect from Run.Do.
	CheckpointAction CheckpointKind = "action"
	// CheckpointResult records the value from Step.
	CheckpointResult CheckpointKind = "result"
	// CheckpointTimer records a wait from Run.Sleep.
	CheckpointTimer CheckpointKind = "timer"
	// CheckpointSignal records a wait from Wait.
	CheckpointSignal CheckpointKind = "signal"
	// CheckpointInbox records a receive from Inbox.Next.
	CheckpointInbox CheckpointKind = "inbox"
)

// CheckpointStatus describes the state of a saved operation.
type CheckpointStatus string

const (
	// CheckpointCompleted identifies a saved success or resolved wait.
	CheckpointCompleted CheckpointStatus = "completed"
	// CheckpointPending identifies a wait that is still unresolved in the record.
	CheckpointPending CheckpointStatus = "pending"
	// CheckpointTimedOut identifies a signal wait that resolved at its deadline.
	CheckpointTimedOut CheckpointStatus = "timed_out"
	// CheckpointRetrying identifies a failed attempt with a saved retry time.
	CheckpointRetrying CheckpointStatus = "retrying"
	// CheckpointExhausted identifies a step that spent all of its attempts.
	CheckpointExhausted CheckpointStatus = "exhausted"
	// CheckpointFailed identifies a step that stopped on a permanent error.
	CheckpointFailed CheckpointStatus = "failed"
)

// CheckpointSummary describes a saved operation without revealing its values.
// Retry counts and NextAttempt come from a saved failure. They are cleared
// when the step completes or an operator retries the run. Deadline is set on waits.
type CheckpointSummary struct {
	Name           string
	Kind           CheckpointKind
	Status         CheckpointStatus
	Deadline       time.Time
	FailedAttempts int
	MaxAttempts    int
	NextAttempt    time.Time
}

// RunDetails combines run status with the saved checkpoints from one store revision.
type RunDetails struct {
	Run         Snapshot
	Checkpoints []CheckpointSummary
}

// InspectRun describes the last committed run and its checkpoints in name
// order. It omits inputs, results, signal values, and application error text.
func (e *Engine) InspectRun(ctx context.Context, id string) (RunDetails, error) {
	record, state, err := e.load(ctx, id)
	if err != nil {
		return RunDetails{}, err
	}
	details := RunDetails{
		Run:         snapshot(record, state),
		Checkpoints: make([]CheckpointSummary, 0, len(state.History)),
	}
	for name, entry := range state.History {
		checkpoint, err := summarizeCheckpoint(name, entry)
		if err != nil {
			return RunDetails{}, err
		}
		details.Checkpoints = append(details.Checkpoints, checkpoint)
	}
	slices.SortFunc(details.Checkpoints, func(a, b CheckpointSummary) int {
		return strings.Compare(a.Name, b.Name)
	})
	return details, nil
}

// summarizeCheckpoint exposes only the operation status recorded by the engine.
func summarizeCheckpoint(name string, entry historyEntry) (CheckpointSummary, error) {
	summary := CheckpointSummary{Name: name, Kind: CheckpointKind(entry.Kind), Status: CheckpointCompleted}
	switch summary.Kind {
	case CheckpointAction, CheckpointResult:
		if retry := entry.Retry; retry != nil {
			summary.FailedAttempts = retry.Failures
			summary.MaxAttempts = retry.Attempts
			summary.NextAttempt = retry.Next
			summary.Status = CheckpointRetrying
			if retry.Permanent {
				summary.Status = CheckpointFailed
			} else if retry.Next.IsZero() {
				summary.Status = CheckpointExhausted
			}
		}
	case CheckpointTimer, CheckpointSignal, CheckpointInbox:
		summary.Deadline = entry.Deadline
		switch {
		case !entry.Resolved:
			summary.Status = CheckpointPending
		case summary.Kind == CheckpointSignal && len(entry.Value) == 0:
			summary.Status = CheckpointTimedOut
		}
	default:
		return CheckpointSummary{}, ErrState
	}
	return summary, nil
}
