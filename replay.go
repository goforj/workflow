package workflow

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

const maxClaimLosses = 3

// ErrReplay identifies a definition incompatible with saved workflow operations.
var ErrReplay = errors.New("workflow: checkpoint replay mismatch")

// CheckReplay checks saved operations and ready messages from a single snapshot.
// It stops when the workflow needs an unresolved step, a future deadline, or a
// message that has not arrived. It never calls a step callback or writes to the
// store. Workflow code outside steps must be deterministic.
func (e *Engine) CheckReplay(ctx context.Context, id string) error {
	_, state, err := e.load(ctx, id)
	if err != nil {
		return err
	}
	if state.Purged {
		return ErrPurged
	}
	handle := e.definition(state.Definition).handle
	if handle == nil {
		return ErrDefinition
	}
	run := &Run{engine: e, ctx: ctx, id: id, initial: state, checking: true,
		checkAt: e.now().UTC(), used: make(map[string]struct{})}
	_, failure, _ := invoke(handle, run, state.Input)
	if err := run.checkReplayEnd(); err != nil {
		return err
	}
	if failure != "" && failure != state.Failure && run.park.Name == "" {
		return fmt.Errorf("%w: candidate fails at saved state", ErrReplay)
	}
	return ctx.Err()
}

// checkOperation checks the saved order before a new effect is allowed to run.
func (r *Run) checkOperation(name string) error {
	if r.initial.Guarded && r.replayed < len(r.initial.Order) {
		want := r.initial.Order[r.replayed]
		if want != name {
			return r.replayMismatch(name, fmt.Errorf("expected %q", want))
		}
		r.replayed++
	} else if r.checking && !r.initial.Guarded {
		if _, exists := r.initial.History[name]; exists {
			r.replayed++
		} else if r.replayed < len(r.initial.History) {
			return r.replayMismatch(name, errors.New("unvisited saved checkpoints"))
		}
	}
	return nil
}

// checkReplayEnd prevents a candidate returning before it visits its saved operations.
func (r *Run) checkReplayEnd() error {
	if r.replayErr != nil {
		return r.replayErr
	}
	// An operator can retry an earlier checkpoint while later results remain saved.
	if r.initial.Guarded && r.park.Name != "" && r.replayed > 0 && r.initial.Order[r.replayed-1] == r.park.Name {
		return nil
	}
	if (r.initial.Guarded && r.replayed != len(r.initial.Order)) ||
		(r.checking && !r.initial.Guarded && r.replayed != len(r.initial.History)) {
		return r.replayMismatch("end of workflow", errors.New("unvisited saved checkpoints"))
	}
	return nil
}

// replayMismatch keeps a guarded replay failure sticky even if workflow code handles the error.
func (r *Run) replayMismatch(name string, err error) error {
	if r.initial.Guarded || r.checking {
		r.replayErr = fmt.Errorf("%w at %q: %v", ErrReplay, name, err)
		return r.replayErr
	}
	return err
}

// saveOperation keeps a guarded operation's position stable across retry and replay.
func saveOperation(state *runState, name string, entry historyEntry) {
	if state.History == nil {
		state.History = make(map[string]historyEntry)
	}
	if state.Guarded && !slices.Contains(state.Order, name) {
		state.Order = append(state.Order, name)
	}
	state.History[name] = entry
	state.ClaimLosses = 0
}
