package main

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const (
	approvalDefinition = "expense.approval.v1"
	approvalSignal     = "decision"
	requestActivity    = "expenses.request-approval.v1"
	exportDefinition   = "expense.approval-and-export.v1"
	exportActivity     = "expenses.export-approved.v1"
)

// Expense is the information the reviewer sees in the approval request.
type Expense struct {
	ID          string
	AmountCents int
	Reviewer    string
}

// Decision is the signal payload received from an approval endpoint.
type Decision struct {
	Approved bool
}

// Outcome gives the caller the final disposition of the expense.
type Outcome struct {
	ExpenseID string
	Status    string
}

// registerApproval gives a native or Queue-hosted worker the same definition names.
func registerApproval(registry worker.Registry, request func(context.Context, Expense) error) {
	registry.RegisterWorkflowWithOptions(approveExpense, workflow.RegisterOptions{Name: approvalDefinition})
	registry.RegisterActivityWithOptions(request, activity.RegisterOptions{Name: requestActivity})
}

// registerExpenseExport keeps the export in a separate definition so existing approvals replay unchanged.
func registerExpenseExport(registry worker.Registry, export func(context.Context, Expense) error) {
	registry.RegisterWorkflowWithOptions(approveAndExportExpense, workflow.RegisterOptions{Name: exportDefinition})
	registry.RegisterActivityWithOptions(export, activity.RegisterOptions{Name: exportActivity})
}

// approveExpense keeps the external notification in an activity so replay can
// reuse its recorded completion before it waits for the review decision.
func approveExpense(ctx workflow.Context, expense Expense) (Outcome, error) {
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})
	if err := workflow.ExecuteActivity(activityCtx, requestActivity, expense).Get(ctx, nil); err != nil {
		return Outcome{}, err
	}

	var decision Decision
	received, _ := workflow.GetSignalChannel(ctx, approvalSignal).
		ReceiveWithTimeout(ctx, 48*time.Hour, &decision)
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}
	result := Outcome{ExpenseID: expense.ID, Status: "expired"}
	if received {
		result.Status = "declined"
		if decision.Approved {
			result.Status = "approved"
		}
	}
	return result, nil
}

// approveAndExportExpense waits for approval before scheduling the ledger export.
func approveAndExportExpense(ctx workflow.Context, expense Expense) (Outcome, error) {
	outcome, err := approveExpense(ctx, expense)
	if err != nil || outcome.Status != "approved" {
		return outcome, err
	}
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})
	return outcome, workflow.ExecuteActivity(activityCtx, exportActivity, expense).Get(ctx, nil)
}
