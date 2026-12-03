package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sync/atomic"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/temporal"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	temporalerrors "go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

// recoverApproval runs the same native definition before and after repairing the ledger.
func recoverApproval(ctx context.Context, out io.Writer, address string) error {
	sdk, err := dialExample(ctx, address)
	if err != nil {
		return err
	}
	defer sdk.Close()

	taskQueue := "expense-recovery-" + rand.Text()
	host := worker.New(sdk, taskQueue, worker.Options{})
	var notifications, exports atomic.Int32
	var ledgerAvailable atomic.Bool
	registerApproval(host, func(context.Context, Expense) error {
		notifications.Add(1)
		return nil
	})
	registerExpenseExport(host, func(context.Context, Expense) error {
		exports.Add(1)
		if !ledgerAvailable.Load() {
			return errors.New("expense ledger unavailable")
		}
		return nil
	})
	if err := host.Start(); err != nil {
		return err
	}
	defer host.Stop()
	runs, err := temporal.New(sdk, taskQueue)
	if err != nil {
		return err
	}
	expense := Expense{ID: "EXP-42", AmountCents: 8290, Reviewer: "Priya"}
	id := expense.ID + ":approval-and-export:" + rand.Text()
	if err := runs.Start(ctx, id, exportDefinition, expense); err != nil {
		return err
	}
	if err := runs.Signal(ctx, id, approvalSignal, Decision{Approved: true}); err != nil {
		return err
	}
	var failedActivity *temporalerrors.ActivityError
	if err := runs.Result(ctx, id, nil); !errors.As(err, &failedActivity) {
		return fmt.Errorf("expected an export failure, got %v", err)
	}
	failed, err := sdk.DescribeWorkflowExecution(ctx, id, "")
	if err != nil {
		return err
	}
	failedRef := temporal.ExecutionRef{WorkflowID: id, RunID: failed.GetWorkflowExecutionInfo().GetExecution().GetRunId()}
	details, err := runs.InspectExecution(ctx, failedRef)
	if err != nil {
		return err
	}
	export, err := failedExport(details)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "%s failed after %d attempts\n", export.Name, export.Attempt); err != nil {
		return err
	}
	ledgerAvailable.Store(true)

	// begin temporal-reset
	options := temporal.ResetOptions{
		Namespace:                 client.DefaultNamespace,
		WorkflowTaskFinishEventID: export.WorkflowTaskCompletedEventID,
		RequestID:                 rand.Text(),
		Reason:                    "Expense ledger is available again",
	}
	replacement, err := runs.ResetFailedExecution(ctx, failedRef, options)
	if err != nil {
		return err
	}
	// end temporal-reset
	if replacement.WorkflowID != failedRef.WorkflowID || replacement.RunID == failedRef.RunID {
		return fmt.Errorf("expected a new run for %s, got %+v", failedRef.WorkflowID, replacement)
	}
	var outcome Outcome
	run := sdk.GetWorkflow(ctx, replacement.WorkflowID, replacement.RunID)
	if err := run.GetWithOptions(ctx, &outcome, client.WorkflowRunGetOptions{DisableFollowingRuns: true}); err != nil {
		return err
	}
	if outcome != (Outcome{ExpenseID: expense.ID, Status: "approved"}) || notifications.Load() != 1 || exports.Load() != 4 {
		return fmt.Errorf("unexpected recovery outcome %+v, %d notifications and %d exports", outcome, notifications.Load(), exports.Load())
	}
	if _, err := runs.ResetFailedExecution(ctx, failedRef, options); !errors.Is(err, workflow.ErrConflict) {
		return fmt.Errorf("expected conflict for a superseded run, got %v", err)
	}
	original, err := runs.InspectExecution(ctx, failedRef)
	if err != nil {
		return err
	}
	if original.Execution.Status != enums.WORKFLOW_EXECUTION_STATUS_FAILED {
		return fmt.Errorf("original run status changed to %s", original.Execution.Status)
	}
	_, err = fmt.Fprintf(out, "Recovered %s in a new run after %d total export attempts\nSent %d approval notification\n",
		outcome.ExpenseID, exports.Load(), notifications.Load())
	return err
}

// failedExport chooses the workflow task that first scheduled the exhausted activity.
func failedExport(details temporal.ExecutionDetails) (temporal.ActivitySummary, error) {
	if details.Execution.Status == enums.WORKFLOW_EXECUTION_STATUS_FAILED && len(details.Activities) == 2 {
		notice, export := details.Activities[0], details.Activities[1]
		if notice.Name == requestActivity && notice.Outcome == temporal.ActivityCompleted &&
			export.Name == exportActivity && export.Outcome == temporal.ActivityFailed && export.Attempt == 3 &&
			notice.WorkflowTaskCompletedEventID > 0 && export.WorkflowTaskCompletedEventID > notice.WorkflowTaskCompletedEventID {
			return export, nil
		}
	}
	return temporal.ActivitySummary{}, fmt.Errorf("unexpected failed run details %+v", details)
}

// Output:
// expenses.export-approved.v1 failed after 3 attempts
// Recovered EXP-42 in a new run after 4 total export attempts
// Sent 1 approval notification
