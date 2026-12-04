package workflow

import "context"

// Definition pairs a durable, versioned name with its input and result types.
// Give incompatible changes a new name and keep the old worker registered
// until its runs settle. Starts through Definition enable ordered replay checks.
type Definition[I, O any] string

// StartOutcome distinguishes a new run from an accepted repeat of the request.
type StartOutcome string

const (
	// StartedNew indicates that the store created the run.
	StartedNew StartOutcome = "new"
	// StartedExisting indicates that the same definition and input already use the ID.
	StartedExisting StartOutcome = "existing"
)

// Register binds the typed handler and enables ordered replay for new runs started by name.
func (d Definition[I, O]) Register(engine *Engine, handle func(*Run, I) (O, error)) error {
	return registerResult(engine, string(d), true, handle)
}

// Start submits typed input from a producer without registering a local handler.
// An existing unordered run returns ErrConflict even when its input matches.
func (d Definition[I, O]) Start(ctx context.Context, engine *Engine, id string, input I) (StartOutcome, error) {
	if !validName(string(d)) {
		return "", ErrInvalid
	}
	return engine.start(ctx, id, string(d), input, true)
}

// Result reads a completed result for this definition. It returns ErrClosed while the run is active.
func (d Definition[I, O]) Result(ctx context.Context, engine *Engine, id string) (O, error) {
	var result O
	_, state, err := engine.load(ctx, id)
	if err != nil {
		return result, err
	}
	if state.Definition != string(d) {
		return result, ErrConflict
	}
	err = decodeResult(state, &result)
	return result, err
}
