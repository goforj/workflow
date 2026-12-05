package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Run represents one worker's attempt to advance a workflow. Call workflow
// operations in order from the registered function's goroutine.
type Run struct {
	engine     *Engine
	ctx        context.Context
	id         string
	claim      int64
	deadline   time.Time
	initial    runState
	used       map[string]struct{}
	park       suspension
	storeErr   error
	checking   bool
	checkAt    time.Time
	replayed   int
	replayErr  error
	badMessage *MessageFailure

	unreadableStep string
}

// ID returns the durable run identifier across advances and retries.
func (r *Run) ID() string { return r.id }

// Do runs a side effect inside a named checkpoint. Use CurrentStep on the
// callback's context to get an idempotency key for repeatable external effects.
func (r *Run) Do(name string, work func(context.Context) error, options ...StepOption) error {
	return r.step(name, "action", func(ctx context.Context) (json.RawMessage, error) {
		return nil, work(ctx)
	}, nil, options)
}

// Step saves a typed result so later advances can reuse it. The result must
// survive a JSON round trip. A crash before checkpointing may repeat the work.
func Step[T any](r *Run, name string, work func(context.Context) (T, error), options ...StepOption) (T, error) {
	var value T
	err := r.step(name, "result", func(ctx context.Context) (json.RawMessage, error) {
		result, err := work(ctx)
		if err != nil {
			return nil, err
		}
		raw, err := encodeValue(result)
		if err != nil {
			return nil, errors.Join(ErrPermanent, errStepEncoding, err)
		}
		return raw, nil
	}, func(raw json.RawMessage) error {
		if err := decodeValue(raw, &value); err != nil {
			return ErrState
		}
		return nil
	}, options)
	return value, err
}

// Sleep waits until a named timer expires. Return its error to the engine so the
// worker can release the run while the timer is pending.
func (r *Run) Sleep(name string, duration time.Duration) error {
	if duration <= 0 {
		return ErrInvalid
	}
	_, err := r.wait(name, duration, "timer")
	return err
}

// Wait accepts a named signal or a timeout, whichever arrives first. Return
// its error to the engine to park the run. A timeout returns received false.
func Wait[T any](r *Run, name string, timeout time.Duration) (value T, received bool, err error) {
	if timeout <= 0 {
		return value, false, ErrInvalid
	}
	return waitForSignal[T](r, name, timeout)
}

// waitForSignal handles both bounded waits and waits with no deadline.
func waitForSignal[T any](r *Run, name string, timeout time.Duration) (value T, received bool, err error) {
	raw, err := r.wait(name, timeout, "signal")
	if err != nil || raw == nil {
		return value, false, err
	}
	if err := decodeValue(raw, &value); err != nil {
		return value, false, r.messageMismatch(MessageFailure{Kind: CheckpointSignal, Name: name, Checkpoint: name})
	}
	return value, true, nil
}

// step shares checkpoint and scheduled retry handling between actions and results.
func (r *Run) step(name, kind string, work func(context.Context) (json.RawMessage, error), decode func(json.RawMessage) error, options []StepOption) error {
	state, err := r.operation(name, kind)
	if err != nil {
		return err
	}
	entry, exists := state.History[name]
	if !exists || entry.Active || entry.Retry != nil {
		retry, err := r.stepRetry(name, entry, options)
		if err != nil {
			return err
		}
		if retry.Timeout >= r.engine.lease {
			return errStepTimeout
		}
		if r.checking {
			r.park = suspension{Name: name}
			return errSuspended
		}
		if r.initial.Guarded && !exists {
			// Pin the effect's name before it can reach an external service.
			if err := r.checkpoint(name, historyEntry{Kind: kind, Active: true}); err != nil {
				return err
			}
			// Cancellation can commit while the reservation's acknowledgement is in flight.
			if _, err := r.loadClaim(); err != nil {
				r.storeErr = err
				return err
			}
		}
		raw, err := r.runStep(name, retry, work)
		if err != nil {
			return r.retryStep(name, kind, retry, err)
		}
		entry = historyEntry{Kind: kind, Value: raw}
		if err := r.checkpoint(name, entry); err != nil {
			return err
		}
	}
	if decode != nil {
		if err := decode(entry.Value); err != nil {
			r.unreadableStep = name
			return r.replayMismatch(name, err)
		}
	}
	return nil
}

// runStep checks the attempt context around the callback.
func (r *Run) runStep(name string, retry stepRetry, work func(context.Context) (json.RawMessage, error)) (raw json.RawMessage, err error) {
	ctx, cancel := r.stepContext(name, retry)
	defer cancel()
	if err := r.stepContextError(ctx); err != nil {
		return nil, err
	}
	started := time.Now()
	returned := false
	defer func() {
		failure := classifyStepFailure(err)
		if !returned {
			failure = StepPanicked
		} else if r.ctx.Err() != nil {
			failure = StepInterrupted
		}
		info, _ := CurrentStep(ctx)
		r.engine.observeStep(StepEvent{Step: info, Duration: time.Since(started), Failure: failure})
	}()
	raw, err = work(ctx)
	returned = true
	if err := r.stepContextError(ctx); err != nil {
		return nil, err
	}
	return raw, err
}

// stepContextError distinguishes a spent attempt from interruption of the whole advance.
func (r *Run) stepContextError(ctx context.Context) error {
	err := ctx.Err()
	if err != nil && r.ctx.Err() == nil {
		return errAttemptDeadline
	}
	return err
}

// wait records the original deadline so a replay cannot extend the wait.
func (r *Run) wait(name string, duration time.Duration, kind string) (json.RawMessage, error) {
	state, err := r.operation(name, kind)
	if err != nil {
		return nil, err
	}
	entry := state.History[name]
	if kind == "signal" && entry.Kind != "" && (duration == 0) != entry.Deadline.IsZero() {
		return nil, r.replayMismatch(name, fmt.Errorf("%w: signal wait mode changed", ErrState))
	}
	if entry.Resolved {
		return entry.Value, nil
	}
	park := suspension{Name: name, Signal: kind == "signal"}
	if r.checking {
		park.Deadline = checkpointDeadline(entry, duration, r.checkAt)
		if value, resolved := waitValue(state, park, r.checkAt); resolved {
			return value, nil
		}
		r.park = park
		return nil, errSuspended
	}
	var result historyEntry
	err = r.save(func(_ *Record, current *runState) {
		result = current.History[name]
		now := r.engine.now().UTC()
		park.Deadline = checkpointDeadline(result, duration, now)
		if result.Kind == "" {
			result.Kind = kind
			result.Deadline = park.Deadline
			if duration == 0 {
				current.Version = max(current.Version, extendedStateVersion)
			}
		}
		result.Value, result.Resolved = waitValue(*current, park, now)
		saveOperation(current, name, result)
	})
	if err != nil {
		r.storeErr = err
		return nil, err
	}
	if result.Resolved {
		return result.Value, nil
	}
	r.park = park
	return nil, errSuspended
}

// checkpointDeadline keeps the saved boundary when revisiting a wait.
func checkpointDeadline(entry historyEntry, duration time.Duration, now time.Time) time.Time {
	if entry.Kind == "" && duration > 0 {
		return now.Add(duration)
	}
	return entry.Deadline
}

// deadlineElapsed treats a zero deadline as an indefinite wait.
func deadlineElapsed(deadline, now time.Time) bool {
	return !deadline.IsZero() && !deadline.After(now)
}

// waitValue uses the same message and timeout rules in preflight and live work.
func waitValue(state runState, park suspension, now time.Time) (json.RawMessage, bool) {
	if value, ready := signalValue(state, park); ready {
		return value, true
	}
	return nil, deadlineElapsed(park.Deadline, now)
}

// operation reserves a name for this advance and verifies the replay accepts
// the durable operation previously recorded under that name.
func (r *Run) operation(name, kind string) (runState, error) {
	if r.replayErr != nil {
		return runState{}, r.replayErr
	}
	if r.storeErr != nil {
		return runState{}, r.storeErr
	}
	if r.park.Name != "" {
		return runState{}, errSuspended
	}
	if !validName(name) {
		return runState{}, ErrInvalid
	}
	if _, exists := r.used[name]; exists {
		return runState{}, ErrInvalid
	}
	r.used[name] = struct{}{}
	if err := r.checkOperation(name); err != nil {
		return runState{}, err
	}
	state, err := r.operationState(name)
	if err != nil {
		r.storeErr = err
		return runState{}, err
	}
	if entry, exists := state.History[name]; exists {
		if entry.Kind != kind {
			return runState{}, r.replayMismatch(name, ErrInvalid)
		}
	} else if len(state.History) >= maxEntries {
		return runState{}, ErrLimit
	}
	return state, nil
}

// operationState replays settled checkpoints from the state read for the claim.
// New effects and writes still verify the latest claim in the store.
func (r *Run) operationState(name string) (runState, error) {
	if r.checking {
		return r.initial, r.ctx.Err()
	}
	entry := r.initial.History[name]
	if entry.Resolved || (!entry.Active && entry.Retry == nil && (entry.Kind == "action" || entry.Kind == "result")) {
		if err := r.ctx.Err(); err != nil {
			return runState{}, err
		}
		if !r.deadline.After(r.engine.now()) {
			return runState{}, ErrLeaseLost
		}
		return r.initial, nil
	}
	return r.loadClaim()
}

// loadClaim reads the current claim so new work uses the latest committed ownership.
func (r *Run) loadClaim() (runState, error) {
	record, state, err := r.engine.load(r.ctx, r.id)
	if err != nil {
		return runState{}, err
	}
	return state, r.checkClaim(record, state)
}

// checkpoint records an operation immediately so a later crash can reuse it.
func (r *Run) checkpoint(name string, entry historyEntry) error {
	err := r.save(func(_ *Record, state *runState) {
		saveOperation(state, name, entry)
		if entry.Retry != nil {
			state.Version = max(state.Version, retryStateVersion)
			if entry.Retry.Permanent || entry.Retry.Timeout > 0 {
				state.Version = max(state.Version, extendedStateVersion)
			}
			if entry.Retry.MaxBackoff > 0 {
				state.Version = max(state.Version, guardedStateVersion)
			}
		}
	})
	if err != nil {
		r.storeErr = err
	}
	return err
}

// save fences worker-originated updates so expired claims cannot rewrite progress.
func (r *Run) save(mutate func(*Record, *runState)) error {
	return r.engine.change(r.ctx, r.id, func(record *Record, state *runState) (bool, error) {
		if err := r.checkClaim(*record, *state); err != nil {
			return false, err
		}
		mutate(record, state)
		return true, nil
	})
}

// checkClaim rejects writes after another worker can claim the run.
func (r *Run) checkClaim(record Record, state runState) error {
	if state.Claim != r.claim || !record.DueAt.After(r.engine.now()) {
		return ErrLeaseLost
	}
	return nil
}

// signalValue honors the original deadline even if a worker wakes late.
func signalValue(state runState, park suspension) (json.RawMessage, bool) {
	value, ok := state.Signals[park.Name]
	return value.Value, park.Signal && ok && (park.Deadline.IsZero() || value.At.Before(park.Deadline))
}
