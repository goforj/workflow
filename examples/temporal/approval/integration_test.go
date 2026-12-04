//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/temporal"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	temporalerrors "go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

// TestTemporalApprovalSurvivesWorkerExit proves the replacement worker can use
// committed activity history and an approval delivered while no worker is running.
func TestTemporalApprovalSurvivesWorkerExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	sdk := dial(t, ctx)
	queue := "restart-approval-" + rand.Text()
	noticeFile := filepath.Join(t.TempDir(), "sent.log")
	stop := startApprovalWorker(t, queue, noticeFile)

	native, err := temporal.New(sdk, queue)
	requireError(t, err, nil)
	var runs workflow.Client = native
	expense := Expense{ID: "EXP-42", AmountCents: 8290, Reviewer: "Priya"}
	id := expense.ID + ":restart:" + rand.Text()
	_, err = runs.Inspect(ctx, id)
	requireError(t, err, workflow.ErrNotFound)
	requireError(t, runs.Start(ctx, id, approvalDefinition, expense), nil)
	requireError(t, runs.Start(ctx, id, approvalDefinition, expense), workflow.ErrConflict)

	info, err := sdk.DescribeWorkflowExecution(ctx, id, "")
	requireError(t, err, nil)
	executionID := info.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	if executionID == "" {
		t.Fatal("Temporal returned an empty execution ID")
	}
	requireError(t, awaitApproval(ctx, sdk, id, executionID), nil)
	state, err := runs.Inspect(ctx, id)
	requireError(t, err, nil)
	if state.Status != workflow.Running || state.Definition != approvalDefinition {
		t.Fatalf("parked execution = %+v", state)
	}

	stop()
	ref := temporal.ExecutionRef{WorkflowID: id, RunID: executionID}
	missing := temporal.ExecutionRef{WorkflowID: id, RunID: "00000000-0000-0000-0000-000000000001"}
	requireError(t, native.SignalExecution(ctx, missing, approvalSignal, Decision{Approved: false}), workflow.ErrNotFound)
	requireError(t, native.SignalExecution(ctx, ref, approvalSignal, Decision{Approved: true}), nil)
	startApprovalWorker(t, queue, noticeFile)

	var outcome Outcome
	requireError(t, native.WaitResult(ctx, ref, &outcome), nil)
	if outcome != (Outcome{ExpenseID: expense.ID, Status: "approved"}) {
		t.Fatalf("outcome = %+v", outcome)
	}
	state, err = runs.Inspect(ctx, id)
	requireError(t, err, nil)
	if state.Status != workflow.Completed {
		t.Fatalf("state after approval = %+v", state)
	}
	requireError(t, runs.Start(ctx, id, approvalDefinition, expense), workflow.ErrConflict)
	notices, err := os.ReadFile(noticeFile)
	requireError(t, err, nil)
	if string(notices) != "EXP-42\n" {
		t.Fatalf("approval activity repeated after restart: %q", notices)
	}
}

// TestTemporalCancellationObservesTerminalState verifies a native workflow
// processes a cooperative cancel request while parked on its approval timer.
func TestTemporalCancellationObservesTerminalState(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	sdk := dial(t, ctx)
	queue := "cancel-approval-" + rand.Text()
	host := worker.New(sdk, queue, worker.Options{})
	registerApproval(host, func(context.Context, Expense) error { return nil })
	requireError(t, host.Start(), nil)
	defer host.Stop()

	native, err := temporal.New(sdk, queue)
	requireError(t, err, nil)
	id := "EXP-43:cancel:" + rand.Text()
	requireError(t, native.Start(ctx, id, approvalDefinition, Expense{ID: "EXP-43"}), nil)
	info, err := sdk.DescribeWorkflowExecution(ctx, id, "")
	requireError(t, err, nil)
	ref := temporal.ExecutionRef{WorkflowID: id, RunID: info.GetWorkflowExecutionInfo().GetExecution().GetRunId()}
	requireError(t, awaitApproval(ctx, sdk, id, ref.RunID), nil)
	missing := temporal.ExecutionRef{WorkflowID: id, RunID: "00000000-0000-0000-0000-000000000001"}
	requireError(t, native.CancelExecution(ctx, missing), workflow.ErrNotFound)
	requireError(t, native.CancelExecution(ctx, ref), nil)
	if err := native.Result(ctx, id, nil); !temporalerrors.IsCanceledError(err) {
		t.Fatalf("result error = %v, want Temporal cancellation", err)
	}
	state, err := native.Inspect(ctx, id)
	requireError(t, err, nil)
	if state.Status != workflow.Canceled {
		t.Fatalf("state after cancel = %+v", state)
	}
}

// TestApprovalWorkerProcess runs the same example definition in an OS process
// that can be killed without retaining a workflow sticky cache.
func TestApprovalWorkerProcess(t *testing.T) {
	noticeFile := os.Getenv("WORKFLOW_TEMPORAL_NOTICE_FILE")
	if noticeFile == "" {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	sdk := dial(t, ctx)
	host := worker.New(sdk, os.Getenv("WORKFLOW_TEMPORAL_TASK_QUEUE"), worker.Options{})
	registerApproval(host, func(_ context.Context, expense Expense) error {
		file, err := os.OpenFile(noticeFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(file, expense.ID)
		return errors.Join(err, file.Close())
	})
	requireError(t, host.Start(), nil)
	defer host.Stop()
	<-ctx.Done()
}

// startApprovalWorker owns only the child process created for this test.
func startApprovalWorker(t *testing.T, queue, noticeFile string) func() {
	t.Helper()
	outputPath := filepath.Join(t.TempDir(), "worker.log")
	output, err := os.Create(outputPath)
	requireError(t, err, nil)
	cmd := exec.Command(os.Args[0], "-test.run=^TestApprovalWorkerProcess$")
	cmd.Env = append(os.Environ(),
		"WORKFLOW_TEMPORAL_NOTICE_FILE="+noticeFile,
		"WORKFLOW_TEMPORAL_TASK_QUEUE="+queue,
	)
	cmd.Stdout = output
	cmd.Stderr = output
	err = cmd.Start()
	output.Close()
	requireError(t, err, nil)

	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("stop worker: %v", err)
		}
		_ = cmd.Wait()
	}
	t.Cleanup(func() {
		stop()
		if t.Failed() {
			if data, err := os.ReadFile(outputPath); err == nil {
				t.Logf("worker log:\n%s", data)
			}
		}
	})
	return stop
}

// awaitApproval waits for a committed timer after the request activity.
func awaitApproval(ctx context.Context, sdk client.Client, id, executionID string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		history := sdk.GetWorkflowHistory(ctx, id, executionID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for history.HasNext() {
			event, err := history.Next()
			if err != nil {
				return err
			}
			if event.GetEventType() == enums.EVENT_TYPE_TIMER_STARTED {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// dial connects only when the real-service test runner supplied an address.
func dial(t *testing.T, ctx context.Context) client.Client {
	t.Helper()
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		t.Fatal("TEMPORAL_ADDRESS is required for the integration suite")
	}
	sdk, err := client.DialContext(ctx, client.Options{
		HostPort: address,
		Logger:   log.NewStructuredLogger(slog.New(slog.DiscardHandler)),
	})
	requireError(t, err, nil)
	t.Cleanup(sdk.Close)
	return sdk
}

// requireError records the error category at its call site.
func requireError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}
