package temporal

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestListExecutionsUsesTypedFilters checks literal quoting and page ownership.
func TestListExecutionsUsesTypedFilters(t *testing.T) {
	const failed = enums.WORKFLOW_EXECUTION_STATUS_FAILED
	inputToken := []byte("input-token")
	outputToken := []byte("output-token")
	info := executionInfo("expense-42", "run-1", failed)
	info.Type.Name = "expense's.v1"
	info.TaskQueue = `team\queue`
	info.CloseTime = timestamppb.New(info.StartTime.AsTime().Add(time.Hour))
	c := bindClient(t, sdkStub{list: func(_ context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
		want := `WorkflowType = 'expense''s.v1' AND ExecutionStatus = 'Failed'`
		if request.GetQuery() != want || request.GetPageSize() != 1 || !bytes.Equal(request.GetNextPageToken(), inputToken) {
			t.Fatalf("request = %+v, want %s", request, want)
		}
		request.NextPageToken[0] = 'X'
		return &workflowservice.ListWorkflowExecutionsResponse{
			Executions:    []*workflowpb.WorkflowExecutionInfo{info},
			NextPageToken: outputToken,
		}, nil
	}})
	page, err := c.ListExecutions(t.Context(), ListOptions{
		Definition: "expense's.v1", TaskQueue: `team\queue`, Status: failed, PageSize: 1, NextPageToken: inputToken,
	})
	requireError(t, err, nil)
	if len(page.Executions) != 1 || page.Executions[0] != (Execution{
		Ref: ExecutionRef{WorkflowID: "expense-42", RunID: "run-1"}, Definition: "expense's.v1",
		TaskQueue: `team\queue`, Status: failed, StartedAt: info.StartTime.AsTime(), ClosedAt: info.CloseTime.AsTime(),
	}) {
		t.Fatalf("executions = %+v", page.Executions)
	}
	if string(inputToken) != "input-token" {
		t.Fatalf("SDK modified the input token: %q", inputToken)
	}
	page.NextPageToken[0] = 'X'
	if string(outputToken) != "output-token" {
		t.Fatalf("result shares the SDK response: %q", outputToken)
	}
}

// TestListExecutionsDefaultPage allows an empty page with a continuation token.
func TestListExecutionsDefaultPage(t *testing.T) {
	c := bindClient(t, sdkStub{list: func(_ context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
		if request.GetPageSize() != defaultPageSize || request.GetQuery() != "" || len(request.GetNextPageToken()) != 0 {
			t.Fatalf("default request = %+v", request)
		}
		return &workflowservice.ListWorkflowExecutionsResponse{NextPageToken: []byte("next")}, nil
	}})
	page, err := c.ListExecutions(t.Context(), ListOptions{})
	requireError(t, err, nil)
	if len(page.Executions) != 0 || string(page.NextPageToken) != "next" {
		t.Fatalf("page = %+v", page)
	}
}

// TestListExecutionsKeepsCursorWhenFiltering verifies an empty local page can still continue.
func TestListExecutionsKeepsCursorWhenFiltering(t *testing.T) {
	running := enums.WORKFLOW_EXECUTION_STATUS_RUNNING
	info := executionInfo("different", "run-1", running)
	c := bindClient(t, sdkStub{list: func(_ context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
		if request.GetQuery() != `TaskQueue = 'approvals'` {
			t.Fatalf("filter = %q", request.GetQuery())
		}
		return &workflowservice.ListWorkflowExecutionsResponse{
			Executions:    []*workflowpb.WorkflowExecutionInfo{info},
			NextPageToken: []byte("next"),
		}, nil
	}})
	page, err := c.ListExecutions(t.Context(), ListOptions{Definition: `approval"special`, TaskQueue: "approvals"})
	requireError(t, err, nil)
	if len(page.Executions) != 0 || string(page.NextPageToken) != "next" {
		t.Fatalf("filtered page = %+v", page)
	}
}

// TestListExecutionsRejectsInvalidOptions keeps invalid filter and page values out of Visibility.
func TestListExecutionsRejectsInvalidOptions(t *testing.T) {
	c := bindClient(t, sdkStub{})
	for _, options := range []ListOptions{
		{PageSize: -1},
		{PageSize: maxPageSize + 1},
		{NextPageToken: make([]byte, maxPageToken+1)},
		{Definition: " invalid"},
		{TaskQueue: "queue\nname"},
		{TaskQueue: strings.Repeat("x", maxFilterLength+1)},
		{Status: enums.WorkflowExecutionStatus(200)},
	} {
		_, err := c.ListExecutions(t.Context(), options)
		requireError(t, err, workflow.ErrInvalid)
	}
}

// TestListExecutionsRefusesMalformedResults distinguishes invalid service evidence from an empty page.
func TestListExecutionsRefusesMalformedResults(t *testing.T) {
	running := enums.WORKFLOW_EXECUTION_STATUS_RUNNING
	missingStart := executionInfo("expense", "run", running)
	missingStart.StartTime = nil
	invalidClose := executionInfo("expense", "run", running)
	invalidClose.CloseTime = &timestamppb.Timestamp{Nanos: -1}
	invalidStatus := executionInfo("expense", "run", enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED)
	missingDefinition := executionInfo("expense", "run", running)
	missingDefinition.Type.Name = ""
	for i, response := range []*workflowservice.ListWorkflowExecutionsResponse{
		nil,
		{NextPageToken: make([]byte, maxPageToken+1)},
		{NextPageToken: []byte("token")},
		{Executions: []*workflowpb.WorkflowExecutionInfo{executionInfo("one", "run", running), executionInfo("two", "run", running)}},
		{Executions: []*workflowpb.WorkflowExecutionInfo{nil}},
		{Executions: []*workflowpb.WorkflowExecutionInfo{executionInfo("expense", "", running)}},
		{Executions: []*workflowpb.WorkflowExecutionInfo{missingDefinition}},
		{Executions: []*workflowpb.WorkflowExecutionInfo{missingStart}},
		{Executions: []*workflowpb.WorkflowExecutionInfo{invalidClose}},
		{Executions: []*workflowpb.WorkflowExecutionInfo{invalidStatus}},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			c := bindClient(t, sdkStub{list: func(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
				return response, nil
			}})
			_, err := c.ListExecutions(t.Context(), ListOptions{PageSize: 1, NextPageToken: []byte("token")})
			requireError(t, err, workflow.ErrState)
		})
	}

	c := bindClient(t, sdkStub{list: func(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
		return nil, serviceerror.NewInvalidArgument("invalid page token")
	}})
	_, err := c.ListExecutions(t.Context(), ListOptions{})
	requireError(t, err, workflow.ErrInvalid)
}

// executionInfo supplies the metadata used by operator request fixtures.
func executionInfo(id, runID string, state enums.WorkflowExecutionStatus) *workflowpb.WorkflowExecutionInfo {
	info := descriptor(id, runID, "approval.v1", state).WorkflowExecutionInfo
	info.TaskQueue = "approvals"
	info.StartTime = timestamppb.New(time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC))
	return info
}
