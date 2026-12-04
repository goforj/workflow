package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
)

// ErrNoResult indicates that a completed run has no recorded result.
var ErrNoResult = errors.New("workflow: completed run has no result")

// RegisterResult binds a workflow that returns a JSON-encodable result. The
// result is saved with the completed status and must fit the run's value limit.
func RegisterResult[T, R any](engine *Engine, name string, handle func(*Run, T) (R, error)) error {
	return registerResult(engine, name, false, handle)
}

// registerResult applies the same output encoding to both registration paths.
func registerResult[T, R any](engine *Engine, name string, guarded bool, handle func(*Run, T) (R, error)) error {
	if handle == nil {
		return ErrInvalid
	}
	return register(engine, name, guarded, func(run *Run, input T) (json.RawMessage, error) {
		value, err := handle(run, input)
		if err != nil || run.park.Name != "" {
			return nil, err
		}
		result, err := encodeValue(value)
		if err != nil {
			return nil, errResultEncoding
		}
		return result, nil
	})
}

// Result decodes a completed run's result into a non-nil pointer. Use Inspect
// for the current status. Result returns ErrClosed for unfinished, failed, or
// canceled runs, ErrNoResult for completed runs without a result, and ErrPurged
// if an operator removed the run's data.
func (e *Engine) Result(ctx context.Context, id string, destination any) error {
	pointer := reflect.ValueOf(destination)
	if pointer.Kind() != reflect.Pointer || pointer.IsNil() {
		return ErrInvalid
	}
	_, state, err := e.load(ctx, id)
	if err != nil {
		return err
	}
	return decodeResult(state, destination)
}

// decodeResult applies the same settlement rules to typed and untyped reads.
func decodeResult(state runState, destination any) error {
	if state.Purged {
		return ErrPurged
	}
	if state.Status != Completed {
		return ErrClosed
	}
	if len(state.Result) == 0 {
		return ErrNoResult
	}
	if err := json.Unmarshal(state.Result, destination); err != nil {
		return ErrInvalid
	}
	return nil
}
