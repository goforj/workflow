package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/goforj/workflow/driver/temporal"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	temporalerrors "go.temporal.io/sdk/temporal"
)

// diagnoseApproval starts a deliberately failing run and locates it by definition and status.
func diagnoseApproval(ctx context.Context, out io.Writer, sdk client.Client, taskQueue string) error {
	runs, err := temporal.New(sdk, taskQueue)
	if err != nil {
		return err
	}
	expense := Expense{ID: "EXP-42", AmountCents: 8290, Reviewer: "Priya"}
	id := expense.ID + ":approval:" + rand.Text()
	if err := runs.Start(ctx, id, approvalDefinition, expense); err != nil {
		return err
	}
	var failed *temporalerrors.ActivityError
	if err := runs.Result(ctx, id, nil); !errors.As(err, &failed) {
		return fmt.Errorf("expected an approval notification failure, got %v", err)
	}

	details, err := findFailedApproval(ctx, runs, taskQueue)
	if err != nil {
		return err
	}
	if len(details.Activities) != 1 {
		return fmt.Errorf("expected one activity, got %d", len(details.Activities))
	}
	activity := details.Activities[0]
	_, err = fmt.Fprintf(out, "%s: %s after %d attempts\n", activity.Name, activity.Outcome, activity.Attempt)
	return err
}

// findFailedApproval polls because Temporal updates its Visibility index asynchronously.
// begin temporal-operator
func findFailedApproval(ctx context.Context, runs *temporal.Client, taskQueue string) (temporal.ExecutionDetails, error) {
	filter := temporal.ListOptions{
		Definition: approvalDefinition,
		TaskQueue:  taskQueue,
		Status:     enums.WORKFLOW_EXECUTION_STATUS_FAILED,
		PageSize:   1,
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		page, err := runs.ListExecutions(ctx, filter)
		if err != nil {
			return temporal.ExecutionDetails{}, err
		}
		if len(page.Executions) > 0 {
			return runs.InspectExecution(ctx, page.Executions[0].Ref)
		}
		select {
		case <-ctx.Done():
			return temporal.ExecutionDetails{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// end temporal-operator

// Output:
// expenses.request-approval.v1: failed after 3 attempts
