package workflowtest

import (
	"context"
	"fmt"
	"sync"

	"github.com/goforj/workflow"
)

// StepOutcome provides one scripted call's value or error.
type StepOutcome[T any] struct {
	Value T
	Err   error
}

// StubStep returns a test dependency for a named step. The outcomes are
// consumed once per callback invocation, including retries. Replay of a saved
// checkpoint makes no call. Cleanup asserts that every outcome was used.
func StubStep[T any](h *Harness, name string, outcomes ...StepOutcome[T]) func(context.Context) (T, error) {
	script := append([]StepOutcome[T](nil), outcomes...)
	var mu sync.Mutex
	var called int
	h.t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		if called != len(script) {
			h.t.Errorf("step %q used %d of %d scripted calls", name, called, len(script))
		}
	})
	return func(ctx context.Context) (T, error) {
		mu.Lock()
		defer mu.Unlock()
		info, ok := workflow.CurrentStep(ctx)
		if !ok || info.Name != name || called == len(script) {
			err := fmt.Errorf("unexpected call to step stub %q at step %q", name, info.Name)
			h.t.Error(err)
			var zero T
			return zero, err
		}
		outcome := script[called]
		called++
		return outcome.Value, outcome.Err
	}
}
