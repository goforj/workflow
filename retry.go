package workflow

import (
	"errors"
	"time"
)

// ErrAttemptsExhausted indicates that a step spent its configured attempts.
var ErrAttemptsExhausted = errors.New("workflow: step attempts exhausted")

// StepOption configures a checkpoint's execution policy.
type StepOption struct {
	attempts int
	backoff  time.Duration
}

// WithRetry sets a step's total attempts and delay between failures. Use a
// positive delay and account for the initial call in the attempt count. The run
// parks during backoff and the saved policy applies until the step settles.
func WithRetry(attempts int, backoff time.Duration) StepOption {
	return StepOption{attempts: attempts, backoff: backoff}
}

type stepRetry struct {
	Attempts int           `json:"attempts"`
	Failures int           `json:"failures"`
	Backoff  time.Duration `json:"backoff"`
	Next     time.Time     `json:"next"`
}

// stepRetry keeps the retry policy stable once a failed attempt has committed.
func (r *Run) stepRetry(name string, entry historyEntry, options []StepOption) (stepRetry, error) {
	if entry.Retry != nil {
		retry := *entry.Retry
		if retry.Failures >= retry.Attempts {
			return stepRetry{}, ErrAttemptsExhausted
		}
		if retry.Next.After(r.engine.now()) {
			r.park = suspension{Name: name, Deadline: retry.Next}
			return stepRetry{}, errSuspended
		}
		return retry, nil
	}
	if len(options) == 0 {
		return stepRetry{Attempts: 1}, nil
	}
	if len(options) > 1 || options[0].attempts < 1 || options[0].backoff <= 0 {
		return stepRetry{}, ErrInvalid
	}
	return stepRetry{Attempts: options[0].attempts, Backoff: options[0].backoff}, nil
}

// retryStep checkpoints the failure before requesting a wake-up, so another
// worker can resume even if this one exits before committing its parked status.
func (r *Run) retryStep(name, kind string, retry stepRetry, cause error) error {
	if retry.Attempts == 1 || r.ctx.Err() != nil {
		return cause
	}
	retry.Failures++
	retry.Next = time.Time{}
	if retry.Failures < retry.Attempts {
		retry.Next = r.engine.now().UTC().Add(retry.Backoff)
	}
	if err := r.checkpoint(name, historyEntry{Kind: kind, Retry: &retry}); err != nil {
		return err
	}
	if retry.Next.IsZero() {
		return errors.Join(ErrAttemptsExhausted, cause)
	}
	r.park = suspension{Name: name, Deadline: retry.Next}
	return errSuspended
}
