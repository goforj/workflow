package workflowtest_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/workflowtest"
)

// TestStartRecorder checks application injection, input ownership, and concurrent calls.
func TestStartRecorder(t *testing.T) {
	ctx := t.Context()
	// begin record-starts
	var recorder workflowtest.StartRecorder
	var client workflow.Client = &recorder
	input := map[string]int{"expense": 42}
	if err := client.Start(ctx, "EXP-42", "approval.v1", input); err != nil {
		t.Fatal(err)
	}
	input["expense"] = 99
	calls := recorder.Starts()
	if len(calls) != 1 || calls[0].ID != "EXP-42" || calls[0].Definition != "approval.v1" ||
		string(calls[0].Input) != `{"expense":42}` {
		t.Fatalf("recorded calls = %+v", calls)
	}
	// end record-starts
	calls[0].Input[0] = 'X'
	if string(recorder.Starts()[0].Input) != `{"expense":42}` {
		t.Fatal("editing a result modified the recorder")
	}
	var starts sync.WaitGroup
	for range 10 {
		starts.Go(func() {
			if err := client.Start(ctx, "EXP-42", "approval.v1", input); err != nil {
				t.Error(err)
			}
		})
	}
	starts.Wait()
	if len(recorder.Starts()) != 11 {
		t.Fatal("concurrent calls were lost")
	}
	_, inspectErr := client.Inspect(ctx, "EXP-42")
	for _, err := range []error{inspectErr, client.Signal(ctx, "EXP-42", "decision", true), client.Cancel(ctx, "EXP-42")} {
		if !errors.Is(err, workflow.ErrNotFound) {
			t.Fatalf("recorder created a run: %v", err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := client.Start(canceled, "EXP-43", "approval.v1", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled start = %v", err)
	}
	if err := client.Start(ctx, "EXP-43", "approval.v1", func() {}); err == nil || len(recorder.Starts()) != 11 {
		t.Fatalf("unencodable data was recorded: %v", err)
	}
}
