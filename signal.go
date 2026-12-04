package workflow

import (
	"context"
	"reflect"
	"time"
)

// Signal names a message and gives its sender and receiver the same Go type.
// Keep the name and its payload encoding stable while runs use it.
type Signal[T any] string

// Schema returns this signal's payload contract for Engine.RegisterMessages.
func (s Signal[T]) Schema() MessageSchema {
	return MessageSchema{key: messageKey{kind: CheckpointSignal, name: string(s)}, payload: reflect.TypeFor[T]()}
}

// Send delivers a value through the caller's workflow client. The client's
// backend defines signal deduplication and buffering.
func (s Signal[T]) Send(ctx context.Context, client Client, id string, value T) error {
	return client.Signal(ctx, id, string(s), value)
}

// Wait parks the embedded run until the value arrives or the timeout expires.
// Return its error from the workflow. A timeout returns received false.
func (s Signal[T]) Wait(run *Run, timeout time.Duration) (value T, received bool, err error) {
	return Wait[T](run, string(s), timeout)
}

// Await parks the embedded run until the signal arrives, without a deadline.
// Return its error from the workflow so the worker can release the run.
func (s Signal[T]) Await(run *Run) (T, error) {
	value, received, err := waitForSignal[T](run, string(s), 0)
	if err == nil && !received {
		// A timed checkpoint under the same name may have already resolved
		// without a value before the definition switched to Await.
		return value, ErrState
	}
	return value, err
}
