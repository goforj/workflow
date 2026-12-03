//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/temporal"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	temporalerrors "go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

// TestTemporalOperatorFindsFailedRuns checks native filtering and pagination,
// pending retry information, and the recorded final attempts for an exact run.
func TestTemporalOperatorFindsFailedRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	sdk := dial(t, ctx)
	queueName := `reviewer's\queue-` + rand.Text()
	host := worker.New(sdk, queueName, worker.Options{})
	secondAttempt := make(chan struct{}, 1)
	resume := make(chan struct{})
	released := false
	const providerDetail = "internal notification provider diagnostic"
	registerApproval(host, func(ctx context.Context, expense Expense) error {
		if expense.ID == "EXP-42" && activity.GetInfo(ctx).Attempt == 2 {
			secondAttempt <- struct{}{}
			select {
			case <-resume:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return errors.New(providerDetail)
	})
	requireError(t, host.Start(), nil)
	defer func() {
		if !released {
			close(resume)
		}
		host.Stop()
	}()

	runs, err := temporal.New(sdk, queueName)
	requireError(t, err, nil)
	firstID := "operator-first-" + rand.Text()
	secondID := "operator-second-" + rand.Text()
	requireError(t, runs.Start(ctx, firstID, approvalDefinition, Expense{ID: "EXP-42"}), nil)
	requireError(t, runs.Start(ctx, secondID, approvalDefinition, Expense{ID: "EXP-43"}), nil)
	select {
	case <-secondAttempt:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	description, err := sdk.DescribeWorkflowExecution(ctx, firstID, "")
	requireError(t, err, nil)
	first := temporal.ExecutionRef{WorkflowID: firstID, RunID: description.GetWorkflowExecutionInfo().GetExecution().GetRunId()}
	pending, err := runs.InspectExecution(ctx, first)
	requireError(t, err, nil)
	if len(pending.Activities) != 1 || pending.Activities[0].Attempt != 2 ||
		pending.Activities[0].PendingState != enums.PENDING_ACTIVITY_STATE_STARTED ||
		pending.Activities[0].Failure != "previous attempt failed" {
		t.Fatalf("pending activities = %+v", pending.Activities)
	}
	released = true
	close(resume)

	for _, id := range []string{firstID, secondID} {
		var failed *temporalerrors.ActivityError
		if err := runs.Result(ctx, id, nil); !errors.As(err, &failed) {
			t.Fatalf("expected a failed activity, got %v", err)
		}
	}

	filter := temporal.ListOptions{
		Definition: approvalDefinition,
		TaskQueue:  queueName,
		Status:     enums.WORKFLOW_EXECUTION_STATUS_FAILED,
		PageSize:   1,
	}
	found := waitForFailedExecutions(t, ctx, runs, filter)
	if len(found) != 2 || found[firstID].Ref != first || found[secondID].Ref.RunID == "" {
		t.Fatalf("failed executions = %+v", found)
	}
	wrongStatus := filter
	wrongStatus.Status = enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
	page, err := runs.ListExecutions(ctx, wrongStatus)
	requireError(t, err, nil)
	if len(page.Executions) != 0 {
		t.Fatalf("failed executions escaped status filter: %+v", page.Executions)
	}
	details, err := runs.InspectExecution(ctx, found[firstID].Ref)
	requireError(t, err, nil)
	if details.Execution.Ref != first || details.Execution.Status != enums.WORKFLOW_EXECUTION_STATUS_FAILED || len(details.Activities) != 1 {
		t.Fatalf("unexpected execution details: %+v", details)
	}
	got := details.Activities[0]
	if got.Name != requestActivity || got.Outcome != temporal.ActivityFailed || got.Attempt != 3 ||
		got.RetryState != enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED || got.Failure != "activity failed" {
		t.Fatalf("failed activity = %+v", got)
	}
	output, err := json.Marshal(details)
	requireError(t, err, nil)
	if strings.Contains(string(output), providerDetail) {
		t.Fatal("operator details exposed native error text")
	}
	_, err = runs.InspectExecution(ctx, temporal.ExecutionRef{WorkflowID: firstID, RunID: found[secondID].Ref.RunID})
	requireError(t, err, workflow.ErrNotFound)
}

// waitForFailedExecutions accepts Visibility's indexing lag while exercising every page.
func waitForFailedExecutions(t *testing.T, ctx context.Context, runs *temporal.Client, filter temporal.ListOptions) map[string]temporal.Execution {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		found := make(map[string]temporal.Execution)
		filter.NextPageToken = nil
		for {
			page, err := runs.ListExecutions(ctx, filter)
			requireError(t, err, nil)
			for _, execution := range page.Executions {
				found[execution.Ref.WorkflowID] = execution
			}
			filter.NextPageToken = page.NextPageToken
			if len(filter.NextPageToken) == 0 {
				break
			}
		}
		if len(found) >= 2 {
			return found
		}
		select {
		case <-ctx.Done():
			t.Fatalf("failed runs never appeared in Visibility: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}
