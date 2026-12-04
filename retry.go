package workflow

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrAttemptsExhausted indicates that a step spent its configured attempts.
var ErrAttemptsExhausted = errors.New("workflow: step attempts exhausted")

// ErrStepFailed indicates that a step with one attempt failed.
var ErrStepFailed = errors.New("workflow: step failed")

// ErrPermanent identifies a step failure that stopped automatic retries.
// Both live execution and replay return this category without provider text.
var ErrPermanent = errors.New("workflow: permanent step failure")

var errStepTimeout = fmt.Errorf("%w: step timeout must be shorter than the worker lease", ErrInvalid)
var errStepEncoding = errors.New("workflow: invalid step output")
var errAttemptDeadline = errors.New("workflow: step attempt deadline exceeded")

// StepFailureCode identifies a redacted callback failure for operators.
type StepFailureCode string

const (
	// StepError identifies an ordinary callback failure.
	StepError StepFailureCode = "error"
	// StepDeadline identifies a callback that exceeded its configured attempt budget.
	StepDeadline StepFailureCode = "deadline"
	// StepPermanent identifies a callback failure that stopped automatic retries.
	StepPermanent StepFailureCode = "permanent"
	// StepInterrupted identifies an interrupted claim observed by this process.
	StepInterrupted StepFailureCode = "interrupted"
	// StepPanicked identifies a callback that did not return normally.
	StepPanicked StepFailureCode = "panic"
)

// Permanent wraps a step error to stop automatic retries. An operator can
// still retry the failed run after correcting the cause. Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return errors.Join(ErrPermanent, err)
}

// StepOption configures a checkpoint's execution policy.
type StepOption struct {
	attempts   int
	backoff    time.Duration
	maxBackoff time.Duration
	timeout    time.Duration
	deadline   bool
}

// WithRetry sets a step's total attempts and delay between failures. Use a
// positive delay and account for the initial call in the attempt count. The run
// parks during backoff and the saved policy applies until the step settles.
func WithRetry(attempts int, backoff time.Duration) StepOption {
	return StepOption{attempts: attempts, backoff: backoff}
}

// WithRetryBackoff doubles the delay after each failure up to maximum.
// Both delays must be positive, and attempts includes the initial call.
func WithRetryBackoff(attempts int, initial, maximum time.Duration) StepOption {
	if maximum <= 0 {
		return StepOption{}
	}
	return StepOption{attempts: attempts, backoff: initial, maxBackoff: maximum}
}

// WithTimeout limits each attempt through its context. Use a positive timeout
// shorter than the worker lease. Callbacks must honor cancellation because a
// worker shutdown or the remaining lease can end an attempt earlier.
func WithTimeout(timeout time.Duration) StepOption {
	return StepOption{timeout: timeout, deadline: true}
}

type stepRetry struct {
	Attempts   int           `json:"attempts"`
	Failures   int           `json:"failures"`
	Backoff    time.Duration `json:"backoff"`
	MaxBackoff time.Duration `json:"max_backoff,omitempty"`
	Next       time.Time     `json:"next"`
	Timeout    time.Duration `json:"timeout,omitempty"`
	Permanent  bool          `json:"permanent,omitempty"`
	Output     string        `json:"output_error,omitempty"`
	Deadline   bool          `json:"attempt_deadline,omitempty"`
}

type checkpointFailure struct {
	name string
	err  error
}

// Error preserves the public failure category's message.
func (failure *checkpointFailure) Error() string { return failure.err.Error() }

// Unwrap exposes the stored failure category to errors.Is.
func (failure *checkpointFailure) Unwrap() error { return failure.err }

// stepFailure preserves sentinel identity for legacy registrations.
func (r *Run) stepFailure(name string, err error) error {
	if !r.initial.Guarded {
		return err
	}
	return &checkpointFailure{name: name, err: err}
}

// resetFailedStep retains handled outcomes when terminal failure provenance is known.
func resetFailedStep(state *runState) {
	if state.FailureStep != nil {
		name := *state.FailureStep
		if entry := state.History[name]; entry.Retry != nil {
			state.History[name] = historyEntry{Kind: entry.Kind, Active: true}
		}
		return
	}

	// Older records can identify some run-level failures from their persisted category alone.
	switch state.Failure {
	case "workflow result could not be stored", "workflow checkpoint replay mismatch",
		"workflow panicked", "worker lease repeatedly expired", "step timeout must be shorter than the worker lease":
		return
	}
	if state.Guarded {
		if len(state.Order) != 0 {
			name := state.Order[len(state.Order)-1]
			if entry := state.History[name]; entry.Retry != nil {
				state.History[name] = historyEntry{Kind: entry.Kind, Active: true}
			}
		}
		return
	}
	for name, entry := range state.History {
		if entry.Retry != nil {
			delete(state.History, name)
		}
	}
}

// stepRetry keeps the retry policy stable once a failed attempt has committed.
func (r *Run) stepRetry(name string, entry historyEntry, options []StepOption) (stepRetry, error) {
	if entry.Retry != nil {
		retry := *entry.Retry
		if retry.Permanent {
			return stepRetry{}, r.stepFailure(name, retry.permanentError())
		}
		if retry.Failures >= retry.Attempts {
			return stepRetry{}, r.stepFailure(name, retry.exhausted())
		}
		if retry.Next.After(r.engine.now()) {
			r.park = suspension{Name: name, Deadline: retry.Next}
			return stepRetry{}, errSuspended
		}
		return retry, nil
	}
	retry := stepRetry{Attempts: 1}
	for _, option := range options {
		if option.deadline {
			if option.timeout <= 0 || retry.Timeout != 0 {
				return stepRetry{}, ErrInvalid
			}
			retry.Timeout = option.timeout
			continue
		}
		if option.attempts < 1 || option.backoff <= 0 || retry.Backoff != 0 || (option.maxBackoff > 0 && option.maxBackoff < option.backoff) {
			return stepRetry{}, ErrInvalid
		}
		retry.Attempts = option.attempts
		retry.Backoff = option.backoff
		retry.MaxBackoff = option.maxBackoff
	}
	if r.initial.Guarded && retry.Timeout == 0 {
		retry.Timeout = r.engine.lease / 2
	}
	return retry, nil
}

// exhausted returns the same redacted error for a failed attempt and its replay.
func (retry stepRetry) exhausted() error {
	if retry.Attempts == 1 {
		return ErrStepFailed
	}
	return ErrAttemptsExhausted
}

// permanentError preserves safe workflow validation categories across replay.
func (retry stepRetry) permanentError() error {
	switch retry.Output {
	case "limit":
		return errors.Join(ErrPermanent, ErrLimit)
	case "invalid":
		return errors.Join(ErrPermanent, ErrInvalid)
	default:
		return ErrPermanent
	}
}

// classifyStepFailure describes a callback outcome without exposing its error details.
func classifyStepFailure(err error) StepFailureCode {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errAttemptDeadline):
		return StepDeadline
	case errors.Is(err, ErrPermanent):
		return StepPermanent
	default:
		return StepError
	}
}

// stepContext gives external calls the step's identity and per-attempt budget.
func (r *Run) stepContext(name string, retry stepRetry) (context.Context, context.CancelFunc) {
	ctx := context.WithValue(r.ctx, stepInfoKey{}, newStepInfo(r.id, name, retry.Failures+1))
	if retry.Timeout > 0 {
		return context.WithTimeout(ctx, retry.Timeout)
	}
	return ctx, func() {}
}

// retryStep checkpoints the failure before requesting a wake-up, so another
// worker can resume even if this one exits before committing its parked status.
func (r *Run) retryStep(name, kind string, retry stepRetry, cause error) error {
	if r.ctx.Err() != nil {
		return cause
	}
	retry.Permanent = errors.Is(cause, ErrPermanent)
	retry.Deadline = errors.Is(cause, errAttemptDeadline)
	if errors.Is(cause, errStepEncoding) {
		retry.Output = "invalid"
		if errors.Is(cause, ErrLimit) {
			retry.Output = "limit"
		}
	}
	retry.Failures++
	retry.Next = time.Time{}
	if !retry.Permanent && retry.Failures < retry.Attempts {
		retry.Next = r.engine.now().UTC().Add(retry.Backoff)
		if retry.MaxBackoff > 0 {
			retry.Backoff += min(retry.Backoff, retry.MaxBackoff-retry.Backoff)
		}
	}
	if err := r.checkpoint(name, historyEntry{Kind: kind, Retry: &retry}); err != nil {
		return err
	}
	if retry.Permanent {
		return r.stepFailure(name, retry.permanentError())
	}
	if retry.Next.IsZero() {
		return r.stepFailure(name, retry.exhausted())
	}
	r.park = suspension{Name: name, Deadline: retry.Next}
	return errSuspended
}
