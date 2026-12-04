package workflow

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrAttemptsExhausted indicates that a step spent its configured attempts.
var ErrAttemptsExhausted = errors.New("workflow: step attempts exhausted")

// ErrPermanent identifies a step failure that stopped automatic retries.
// Its original cause is available only on the advance that ran the callback.
var ErrPermanent = errors.New("workflow: permanent step failure")

var errStepTimeout = fmt.Errorf("%w: step timeout must be shorter than the worker lease", ErrInvalid)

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
	attempts int
	backoff  time.Duration
	timeout  time.Duration
	deadline bool
}

// WithRetry sets a step's total attempts and delay between failures. Use a
// positive delay and account for the initial call in the attempt count. The run
// parks during backoff and the saved policy applies until the step settles.
func WithRetry(attempts int, backoff time.Duration) StepOption {
	return StepOption{attempts: attempts, backoff: backoff}
}

// WithTimeout limits each attempt through its context. Use a positive timeout
// shorter than the worker lease. Callbacks must honor cancellation because a
// worker shutdown or the remaining lease can end an attempt earlier.
func WithTimeout(timeout time.Duration) StepOption {
	return StepOption{timeout: timeout, deadline: true}
}

type stepRetry struct {
	Attempts  int           `json:"attempts"`
	Failures  int           `json:"failures"`
	Backoff   time.Duration `json:"backoff"`
	Next      time.Time     `json:"next"`
	Timeout   time.Duration `json:"timeout,omitempty"`
	Permanent bool          `json:"permanent,omitempty"`
}

// stepRetry keeps the retry policy stable once a failed attempt has committed.
func (r *Run) stepRetry(name string, entry historyEntry, options []StepOption) (stepRetry, error) {
	if entry.Retry != nil {
		retry := *entry.Retry
		if retry.Permanent {
			return stepRetry{}, ErrPermanent
		}
		if retry.Failures >= retry.Attempts {
			return stepRetry{}, ErrAttemptsExhausted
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
		if option.attempts < 1 || option.backoff <= 0 || retry.Backoff != 0 {
			return stepRetry{}, ErrInvalid
		}
		retry.Attempts = option.attempts
		retry.Backoff = option.backoff
	}
	return retry, nil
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
	if retry.Attempts == 1 && !retry.Permanent {
		return cause
	}
	retry.Failures++
	retry.Next = time.Time{}
	if !retry.Permanent && retry.Failures < retry.Attempts {
		retry.Next = r.engine.now().UTC().Add(retry.Backoff)
	}
	if err := r.checkpoint(name, historyEntry{Kind: kind, Retry: &retry}); err != nil {
		return err
	}
	if retry.Permanent {
		return cause
	}
	if retry.Next.IsZero() {
		return errors.Join(ErrAttemptsExhausted, cause)
	}
	r.park = suspension{Name: name, Deadline: retry.Next}
	return errSuspended
}
