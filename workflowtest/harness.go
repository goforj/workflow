// Package workflowtest drives the embedded workflow engine with an isolated store and clock.
package workflowtest

import (
	"sync"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// Harness gives one test an in-memory engine and control over its workflow clock.
type Harness struct {
	t      testing.TB
	engine *workflow.Engine
	mu     sync.Mutex
	now    time.Time
}

// Run refers to a workflow started through a Harness.
type Run struct {
	harness *Harness
	id      string
}

// New creates a harness scoped to the test's context.
func New(t testing.TB) *Harness {
	t.Helper()
	h := &Harness{t: t, now: time.Unix(0, 0).UTC()}
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{Clock: h.clock})
	h.require(err, "create engine")
	h.engine = engine
	return h
}

// Engine supplies the real engine for registrations and application injection.
func (h *Harness) Engine() *workflow.Engine { return h.engine }

// Start saves the run and drives its first advance.
func (h *Harness) Start(id, definition string, input any) *Run {
	h.t.Helper()
	h.require(h.engine.Start(h.t.Context(), id, definition, input), "start run %q", id)
	run := &Run{harness: h, id: id}
	run.Advance()
	return run
}

// StartDefinition saves typed input and drives its first advance with replay checks enabled.
func StartDefinition[I, O any](h *Harness, definition workflow.Definition[I, O], id string, input I) *Run {
	h.t.Helper()
	_, err := definition.Start(h.t.Context(), h.engine, id, input)
	h.require(err, "start run %q", id)
	run := &Run{harness: h, id: id}
	run.Advance()
	return run
}

// Travel moves the workflow clock forward without executing any runs.
func (h *Harness) Travel(elapsed time.Duration) {
	h.t.Helper()
	if elapsed < 0 {
		h.t.Fatalf("workflow clock cannot move backward by %s", elapsed)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.now = h.now.Add(elapsed)
}

// clock supplies the test's current workflow time to the engine.
func (h *Harness) clock() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.now
}

// require reports operational errors at the call site in the test.
func (h *Harness) require(err error, action string, args ...any) {
	h.t.Helper()
	if err != nil {
		h.t.Fatalf(action+": %v", append(args, err)...)
	}
}

// Advance drives the run until it waits or finishes. Inspect or RequireStatus
// checks the workflow outcome.
func (r *Run) Advance() {
	h := r.harness
	h.t.Helper()
	h.require(h.engine.Advance(h.t.Context(), r.id), "advance run %q", r.id)
}

// Signal saves a named signal for the next advance.
func (r *Run) Signal(name string, value any) {
	h := r.harness
	h.t.Helper()
	h.require(h.engine.Signal(h.t.Context(), r.id, name, value), "signal run %q", r.id)
}

// Inspect reads the run's persisted status and wait information.
func (r *Run) Inspect() workflow.Snapshot {
	h := r.harness
	h.t.Helper()
	snapshot, err := h.engine.Inspect(h.t.Context(), r.id)
	h.require(err, "inspect run %q", r.id)
	return snapshot
}

// RequireStatus fails the test when the run has a different status.
func (r *Run) RequireStatus(want workflow.Status) {
	r.harness.t.Helper()
	if got := r.Inspect(); got.Status != want {
		r.harness.t.Fatalf("run %q status = %s, want %s (failure %q)", r.id, got.Status, want, got.Failure)
	}
}

// RequireWait checks the named wait. A zero due time means the run has no timer.
func (r *Run) RequireWait(name string, due time.Time) {
	r.harness.t.Helper()
	got := r.Inspect()
	if got.Status != workflow.Waiting || got.WaitingFor != name || !got.DueAt.Equal(due) {
		r.harness.t.Fatalf("run %q = %s, wait %q due %v, want waiting for %q due %v", r.id, got.Status, got.WaitingFor, got.DueAt, name, due)
	}
}

// RequireAttempts checks the failed and configured attempts on a saved failure.
func (r *Run) RequireAttempts(name string, failed, limit int) {
	h := r.harness
	h.t.Helper()
	view, err := h.engine.InspectRun(h.t.Context(), r.id)
	h.require(err, "inspect checkpoints for %q", r.id)
	for _, checkpoint := range view.Checkpoints {
		if checkpoint.Name == name {
			if checkpoint.FailedAttempts != failed || checkpoint.MaxAttempts != limit {
				h.t.Fatalf("checkpoint %q attempts = %d/%d, want %d/%d", name, checkpoint.FailedAttempts, checkpoint.MaxAttempts, failed, limit)
			}
			return
		}
	}
	h.t.Fatalf("run %q has no checkpoint %q", r.id, name)
}

// Result reads the completed run's saved result into a non-nil pointer.
func (r *Run) Result(destination any) {
	h := r.harness
	h.t.Helper()
	h.require(h.engine.Result(h.t.Context(), r.id, destination), "read result for run %q", r.id)
}
