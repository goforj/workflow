package workflowtest

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"

	"github.com/goforj/workflow"
)

// StartCall records one request submitted by application code.
type StartCall struct {
	ID         string
	Definition string
	Input      json.RawMessage
}

// StartRecorder records workflow start requests without creating runs. Its zero
// value is ready to inject as a workflow.Client. Use a Harness to test execution.
type StartRecorder struct {
	mu    sync.Mutex
	calls []StartCall
}

var _ workflow.Client = (*StartRecorder)(nil)

// Start captures a JSON snapshot of input. Repeated calls are recorded separately.
func (r *StartRecorder) Start(ctx context.Context, id, definition string, input any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, StartCall{ID: id, Definition: definition, Input: payload})
	return nil
}

// Starts returns a caller-owned copy of the observed requests in recording order.
func (r *StartRecorder) Starts() []StartCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := make([]StartCall, len(r.calls))
	for index, call := range r.calls {
		call.Input = bytes.Clone(call.Input)
		calls[index] = call
	}
	return calls
}

// Inspect returns ErrNotFound because the recorder creates no runs.
func (r *StartRecorder) Inspect(context.Context, string) (workflow.Snapshot, error) {
	return workflow.Snapshot{}, workflow.ErrNotFound
}

// Signal returns ErrNotFound because the recorder creates no runs.
func (r *StartRecorder) Signal(context.Context, string, string, any) error {
	return workflow.ErrNotFound
}

// Cancel returns ErrNotFound because the recorder creates no runs.
func (r *StartRecorder) Cancel(context.Context, string) error {
	return workflow.ErrNotFound
}
