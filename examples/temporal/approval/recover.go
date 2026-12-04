package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sync"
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
	// One process owns this fixture's workflow ID. Its start and reset share a lock.
	var writer sync.Mutex
	runs, err = runs.WithResetCoordinator(func(ctx context.Context, _, _ string, reset func(context.Context) (temporal.ExecutionRef, error)) (temporal.ExecutionRef, error) {
		writer.Lock()
		defer writer.Unlock()
		return reset(ctx)
	})
	if err != nil {
		return err
	}
	expense := Expense{ID: "EXP-42", AmountCents: 8290, Reviewer: "Priya"}
	id := expense.ID + ":approval-and-export:" + rand.Text()
	writer.Lock()
	err = runs.Start(ctx, id, exportDefinition, expense)
	writer.Unlock()
	if err != nil {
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
	if err := confirmReset(ctx, sdk, failedRef, replacement, options.WorkflowTaskFinishEventID); err != nil {
		return err
	}
	if err := runs.WaitResult(ctx, replacement, &outcome); err != nil {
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

// confirmReset verifies the history marker an operator can use after losing a reset response.
func confirmReset(ctx context.Context, sdk client.Client, original, replacement temporal.ExecutionRef, boundary int64) error {
	history := sdk.GetWorkflowHistory(ctx, replacement.WorkflowID, replacement.RunID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return err
		}
		if event.GetEventId() >= boundary {
			reset := event.GetWorkflowTaskFailedEventAttributes()
			if event.GetEventId() == boundary && reset.GetCause() == enums.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW &&
				reset.GetBaseRunId() == original.RunID && reset.GetNewRunId() == replacement.RunID {
				return nil
			}
			break
		}
	}
	return fmt.Errorf("reset marker for %s at event %d: %w", replacement.RunID, boundary, workflow.ErrState)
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
