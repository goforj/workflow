package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

type reportingTB struct {
	testing.TB
	diagnostics []string
}

// Error collects stub misuse without failing the enclosing test.
func (f *reportingTB) Error(args ...any) { f.diagnostics = append(f.diagnostics, fmt.Sprint(args...)) }

// Errorf collects incomplete scripts without failing the enclosing test.
func (f *reportingTB) Errorf(format string, args ...any) { f.Error(fmt.Sprintf(format, args...)) }

// TestStubStepDrivesRetryAndWait exercises named step substitution and checkpoint assertions.
func TestStubStepDrivesRetryAndWait(t *testing.T) {
	h := New(t)
	const definition = workflow.Definition[int, int]("approval.v1")
	quote := StubStep(h, "quote", StepOutcome[int]{Err: errors.New("provider unavailable")}, StepOutcome[int]{Value: 42})
	h.require(definition.Register(h.Engine(), func(run *workflow.Run, expense int) (int, error) {
		// begin checkpoint-result
		value, err := workflow.Step(run, "quote", quote, workflow.WithRetry(2, time.Second))
		if err != nil {
			return 0, err
		}
		// end checkpoint-result
		return expense + value, run.Sleep("confirm", time.Second)
	}), "register definition")
	run := StartDefinition(h, definition, "expense-42", 5)
	run.RequireAttempts("quote", 1, 2)
	run.RequireWait("quote", time.Unix(1, 0))
	h.Travel(time.Second)
	run.Advance()
	run.RequireWait("confirm", time.Unix(2, 0))
	h.Travel(time.Second)
	run.Advance()
	var total int
	run.Result(&total)
	if total != 47 {
		t.Fatalf("total = %d, want 47", total)
	}
	failed := &Run{harness: New(failingTB{t}), id: "missing"}
	func() {
		defer func() {
			if value := recover(); !strings.Contains(fmt.Sprint(value), "inspect checkpoints") {
				t.Errorf("unexpected inspection diagnostic: %v", value)
			}
		}()
		failed.RequireAttempts("quote", 1, 2)
	}()
}

// TestStubStepReportsUnexpectedAndUnusedCalls checks that erroneous scripts fail tests.
func TestStubStepReportsUnexpectedAndUnusedCalls(t *testing.T) {
	tb := &reportingTB{TB: t}
	t.Cleanup(func() {
		if len(tb.diagnostics) != 2 || !strings.Contains(tb.diagnostics[1], "used 0 of 1") {
			t.Errorf("diagnostics = %v", tb.diagnostics)
		}
	})
	stub := StubStep(New(tb), "quote", StepOutcome[int]{Value: 1})
	if _, err := stub(t.Context()); err == nil {
		t.Error("stub outside a step accepted")
	}
}

// TestRequireAttemptsReportsTheSavedCounts verifies an incorrect assertion identifies the checkpoint.
func TestRequireAttemptsReportsTheSavedCounts(t *testing.T) {
	h := New(failingTB{t})
	h.require(workflow.Register(h.Engine(), "failed", func(run *workflow.Run, _ int) error {
		return run.Do("effect", func(context.Context) error { return errors.New("provider unavailable") })
	}), "register definition")
	run := h.Start("failed", "failed", 0)
	defer func() {
		if value := recover(); !strings.Contains(fmt.Sprint(value), "attempts = 1/1, want 2/2") {
			t.Errorf("unexpected attempts diagnostic: %v", value)
		}
	}()
	run.RequireAttempts("effect", 2, 2)
}
