package workflow

import (
	"context"
	"encoding/json"
	"time"
)

// Run represents one worker's attempt to advance a workflow. Call workflow
// operations in order from the registered function's goroutine.
type Run struct {
	engine   *Engine
	ctx      context.Context
	id       string
	claim    int64
	used     map[string]struct{}
	park     suspension
	storeErr error
}

// ID returns the durable run identifier across advances and retries.
func (r *Run) ID() string { return r.id }

// Do runs a side effect inside a named checkpoint. Use the run ID and step name
// as the external idempotency key if the effect can outlive a failed checkpoint.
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
		return encodeValue(result)
	}, func(raw json.RawMessage) error {
		if err := json.Unmarshal(raw, &value); err != nil {
			return ErrState
		}
		return nil
	}, options)
	return value, err
}

// Sleep waits until a named timer expires. Return its error to the engine so the
// worker can release the run while the timer is pending.
func (r *Run) Sleep(name string, duration time.Duration) error {
	_, err := r.wait(name, duration, "timer")
	return err
}

// Wait accepts a named signal or a timeout, whichever arrives first. Return
// its error to the engine to park the run. A timeout returns received false.
func Wait[T any](r *Run, name string, timeout time.Duration) (value T, received bool, err error) {
	raw, err := r.wait(name, timeout, "signal")
	if err != nil || raw == nil {
		return value, false, err
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		return value, false, ErrState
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
	if !exists || entry.Retry != nil {
		retry, err := r.stepRetry(name, entry, options)
		if err != nil {
			return err
		}
		raw, err := work(r.ctx)
		if err != nil {
			return r.retryStep(name, kind, retry, err)
		}
		entry = historyEntry{Kind: kind, Value: raw}
		if err := r.checkpoint(name, entry); err != nil {
			return err
		}
	}
	if decode != nil {
		return decode(entry.Value)
	}
	return nil
}

// wait records a deadline on first entry so a replay cannot extend the wait.
func (r *Run) wait(name string, duration time.Duration, kind string) (json.RawMessage, error) {
	if duration <= 0 {
		return nil, ErrInvalid
	}
	state, err := r.operation(name, kind)
	if err != nil {
		return nil, err
	}
	entry := state.History[name]
	if entry.Resolved {
		return entry.Value, nil
	}
	var park suspension
	var result historyEntry
	err = r.save(func(_ *Record, current *runState) {
		result = current.History[name]
		now := r.engine.now().UTC()
		if result.Kind == "" {
			result = historyEntry{Kind: kind, Deadline: now.Add(duration)}
		}
		park = suspension{Name: name, Deadline: result.Deadline, Signal: kind == "signal"}
		value, ready := signalValue(*current, park)
		if ready || !result.Deadline.After(now) {
			result.Resolved = true
			if ready {
				result.Value = value
			}
		}
		if current.History == nil {
			current.History = make(map[string]historyEntry)
		}
		current.History[name] = result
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

// operation reserves a name for this advance and verifies the replay accepts
// the durable operation previously recorded under that name.
func (r *Run) operation(name, kind string) (runState, error) {
	if r.storeErr != nil {
		return runState{}, r.storeErr
	}
	if !r.park.Deadline.IsZero() {
		return runState{}, errSuspended
	}
	if !validName(name) {
		return runState{}, ErrInvalid
	}
	if _, exists := r.used[name]; exists {
		return runState{}, ErrInvalid
	}
	r.used[name] = struct{}{}
	record, state, err := r.engine.load(r.ctx, r.id)
	if err == nil {
		err = r.checkClaim(record, state)
	}
	if err != nil {
		r.storeErr = err
		return runState{}, err
	}
	if entry, exists := state.History[name]; exists {
		if entry.Kind != kind {
			return runState{}, ErrInvalid
		}
	} else if len(state.History) >= maxEntries {
		return runState{}, ErrLimit
	}
	return state, nil
}

// checkpoint records an operation immediately so a later crash can reuse it.
func (r *Run) checkpoint(name string, entry historyEntry) error {
	err := r.save(func(_ *Record, state *runState) {
		if state.History == nil {
			state.History = make(map[string]historyEntry)
		}
		state.History[name] = entry
		if entry.Retry != nil {
			state.Version = retryStateVersion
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
	return value.Value, park.Signal && ok && value.At.Before(park.Deadline)
}
