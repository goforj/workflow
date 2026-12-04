package workflowtest

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// TestHarnessDrivesSignalsAndDeadlines runs both outcomes through the real engine.
func TestHarnessDrivesSignalsAndDeadlines(t *testing.T) {
	h := New(t)
	err := workflow.RegisterResult(h.Engine(), "approval", func(run *workflow.Run, _ string) (string, error) {
		// begin wait-decision
		decision, received, err := workflow.Wait[string](run, "decision", time.Hour)
		if err != nil {
			return "", err
		}
		if !received {
			return "expired", nil
		}
		return decision, nil
		// end wait-decision
	})
	if err != nil {
		t.Fatal(err)
	}
	// begin workflow-test
	approved := h.Start("expense-42", "approval", "EXP-42")
	approved.RequireStatus(workflow.Waiting)
	// The producer sends the decision while the run is waiting for a worker.
	approved.Signal("decision", "approved")
	approved.Advance()
	approved.RequireStatus(workflow.Completed)
	var result string
	approved.Result(&result)
	if result != "approved" {
		t.Fatalf("result = %q", result)
	}
	// end workflow-test
	if state := approved.Inspect(); state.WaitingFor != "" {
		t.Fatalf("completed run is waiting for %q", state.WaitingFor)
	}

	// begin travel-clock
	expiring := h.Start("expense-43", "approval", "EXP-43")
	h.Travel(time.Hour)
	expiring.RequireStatus(workflow.Waiting)
	expiring.Advance()
	expiring.Result(&result)
	if result != "expired" {
		t.Fatalf("result = %q", result)
	}
	// end travel-clock
}

type failingTB struct{ testing.TB }

// Fatalf captures harness diagnostics without failing the enclosing test.
func (f failingTB) Fatalf(format string, args ...any) { panic(fmt.Sprintf(format, args...)) }

// TestHarnessReportsFailures checks misuse and status assertion diagnostics.
func TestHarnessReportsFailures(t *testing.T) {
	h := New(failingTB{t})
	err := workflow.Register(h.Engine(), "plain", func(*workflow.Run, int) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	run := h.Start("plain", "plain", 1)
	for _, tc := range []struct {
		want string
		call func()
	}{
		{"start run", func() { h.Start("unknown", "missing", 1) }},
		{"cannot move backward", func() { h.Travel(-time.Second) }},
		{"want waiting", func() { run.RequireStatus(workflow.Waiting) }},
		{"want waiting for", func() { run.RequireWait("later", time.Time{}) }},
		{"no checkpoint", func() { run.RequireAttempts("missing", 0, 0) }},
		{"completed run has no result", func() { run.Result(new(int)) }},
	} {
		func() {
			defer func() {
				if value := recover(); !strings.Contains(fmt.Sprint(value), tc.want) {
					t.Errorf("got %v, want %q", value, tc.want)
				}
			}()
			tc.call()
		}()
	}
}
