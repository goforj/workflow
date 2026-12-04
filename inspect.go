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
	view, err := e.InspectRevision(ctx, id)
	return view.RunDetails, err
}

// RunRevision contains a consistent operator view and the revision used by RetryFailed.
// FailedStep identifies a recorded step that caused the failure. BadMessage
// identifies an incompatible delivery when a guarded workflow could not replay it.
type RunRevision struct {
	RunDetails
	Revision     int64
	ClaimLosses  int
	Guarded      bool
	Overdue      time.Duration
	StepFailures map[string]StepFailureCode
	FailedStep   string
	BadMessage   *MessageFailure
}

// InspectRevision reads the operator view and revision in one store read.
func (e *Engine) InspectRevision(ctx context.Context, id string) (RunRevision, error) {
	record, state, err := e.load(ctx, id)
	if err != nil {
		return RunRevision{}, err
	}
	details := RunDetails{
		Run:         snapshot(record, state),
		Checkpoints: make([]CheckpointSummary, 0, len(state.History)),
	}
	var failures map[string]StepFailureCode
	for name, entry := range state.History {
		checkpoint, err := summarizeCheckpoint(name, entry)
		if err != nil {
			return RunRevision{}, err
		}
		details.Checkpoints = append(details.Checkpoints, checkpoint)
		if retry := entry.Retry; retry != nil {
			if failures == nil {
				failures = make(map[string]StepFailureCode)
			}
			code := StepError
			if retry.Permanent {
				code = StepPermanent
			} else if retry.Deadline {
				code = StepDeadline
			}
			failures[name] = code
		}
	}
	slices.SortFunc(details.Checkpoints, func(a, b CheckpointSummary) int {
		return strings.Compare(a.Name, b.Name)
	})
	var overdue time.Duration
	if !record.DueAt.IsZero() {
		overdue = max(0, e.now().Sub(record.DueAt))
	}
	var failedStep string
	if state.FailureStep != nil {
		failedStep = *state.FailureStep
	}
	return RunRevision{RunDetails: details, Revision: record.Revision, ClaimLosses: state.ClaimLosses,
		Guarded: state.Guarded, Overdue: overdue, StepFailures: failures, FailedStep: failedStep, BadMessage: state.MessageFailure}, nil
}

// summarizeCheckpoint exposes only the operation status recorded by the engine.
func summarizeCheckpoint(name string, entry historyEntry) (CheckpointSummary, error) {
	summary := CheckpointSummary{Name: name, Kind: CheckpointKind(entry.Kind), Status: CheckpointCompleted}
	switch summary.Kind {
	case CheckpointAction, CheckpointResult:
		if entry.Active {
			summary.Status = CheckpointPending
		}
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
		case summary.Kind == CheckpointInbox && !entry.Deadline.IsZero() && entry.Position == 0:
			summary.Status = CheckpointTimedOut
		}
	default:
		return CheckpointSummary{}, ErrState
	}
	return summary, nil
}
