package temporal

import (
	"bytes"
	"context"
	"strings"
	"time"
	"unicode"

	"github.com/goforj/workflow"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
)

const (
	defaultPageSize = 50
	maxPageSize     = 200
	maxPageToken    = 16 << 10
	maxFilterLength = 1000
)

// ExecutionRef identifies one Temporal execution within the client's namespace.
type ExecutionRef struct {
	WorkflowID string
	RunID      string
}

// Execution summarizes native run metadata without exposing payloads or search attributes.
type Execution struct {
	Ref        ExecutionRef
	Definition string
	TaskQueue  string
	Status     enums.WorkflowExecutionStatus
	StartedAt  time.Time
	ClosedAt   time.Time
}

// ListOptions filters one page of the namespace's Visibility index. Reuse the
// filters and page size when passing the previous response's NextPageToken.
type ListOptions struct {
	Definition    string
	TaskQueue     string
	Status        enums.WorkflowExecutionStatus
	PageSize      int
	NextPageToken []byte
}

// ExecutionPage contains the runs and opaque continuation token returned by Visibility.
type ExecutionPage struct {
	Executions    []Execution
	NextPageToken []byte
}

// ListExecutions lists runs visible in Temporal's eventually consistent index.
// Empty filters select all runs in the namespace. A zero page size selects 50.
func (c *Client) ListExecutions(ctx context.Context, options ListOptions) (ExecutionPage, error) {
	if options.PageSize < 0 || options.PageSize > maxPageSize || len(options.NextPageToken) > maxPageToken {
		return ExecutionPage{}, workflow.ErrInvalid
	}
	query, err := executionFilter(options)
	if err != nil {
		return ExecutionPage{}, err
	}
	size := options.PageSize
	if size == 0 {
		size = defaultPageSize
	}
	response, err := c.sdk.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		PageSize:      int32(size),
		NextPageToken: bytes.Clone(options.NextPageToken),
		Query:         query,
	})
	if err != nil {
		return ExecutionPage{}, translate(err)
	}
	rows, next := response.GetExecutions(), response.GetNextPageToken()
	if response == nil || len(rows) > size || len(next) > maxPageToken ||
		(len(next) > 0 && bytes.Equal(next, options.NextPageToken)) {
		return ExecutionPage{}, workflow.ErrState
	}
	page := ExecutionPage{
		Executions:    make([]Execution, 0, len(rows)),
		NextPageToken: bytes.Clone(next),
	}
	for _, row := range rows {
		execution, err := decodeExecution(row)
		if err != nil {
			return ExecutionPage{}, err
		}
		if matchesExecution(execution, options) {
			page.Executions = append(page.Executions, execution)
		}
	}
	return page, nil
}

// describeExecution verifies the service attributes its response to the requested run.
func (c *Client) describeExecution(ctx context.Context, ref ExecutionRef) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	response, err := c.sdk.DescribeWorkflowExecution(ctx, ref.WorkflowID, ref.RunID)
	if err != nil {
		return nil, translate(err)
	}
	info := response.GetWorkflowExecutionInfo()
	execution := info.GetExecution()
	if execution.GetWorkflowId() != ref.WorkflowID || execution.GetRunId() == "" ||
		(ref.RunID != "" && execution.GetRunId() != ref.RunID) || info.GetType().GetName() == "" {
		return nil, workflow.ErrState
	}
	return response, nil
}

// decodeExecution projects only metadata that is safe for an operator listing.
func decodeExecution(info *workflowpb.WorkflowExecutionInfo) (Execution, error) {
	ref := ExecutionRef{
		WorkflowID: info.GetExecution().GetWorkflowId(),
		RunID:      info.GetExecution().GetRunId(),
	}
	state, _ := snapshotStatus(info.GetStatus())
	if !validName(ref.WorkflowID) || !validName(ref.RunID) || info.GetType().GetName() == "" || state == "" ||
		info.GetStartTime().CheckValid() != nil {
		return Execution{}, workflow.ErrState
	}
	execution := Execution{
		Ref:        ref,
		Definition: info.GetType().GetName(),
		TaskQueue:  info.GetTaskQueue(),
		Status:     info.GetStatus(),
		StartedAt:  info.GetStartTime().AsTime(),
	}
	if closed := info.GetCloseTime(); closed != nil {
		if err := closed.CheckValid(); err != nil {
			return Execution{}, workflow.ErrState
		}
		execution.ClosedAt = closed.AsTime()
	}
	return execution, nil
}

// executionFilter constructs equality clauses from typed fields rather than accepting query syntax.
func executionFilter(options ListOptions) (string, error) {
	fields := [][2]string{{"WorkflowType", options.Definition}, {"TaskQueue", options.TaskQueue}}
	var clauses []string
	for _, field := range fields {
		if field[1] == "" {
			continue
		}
		if !validName(field[1]) || len(field[1]) > maxFilterLength || strings.ContainsFunc(field[1], unicode.IsControl) {
			return "", workflow.ErrInvalid
		}
		// SQL Visibility backends can escape these characters differently.
		// Keep their equality checks local while retaining native pagination.
		if !strings.ContainsAny(field[1], "\\\"") {
			clauses = append(clauses, field[0]+" = "+visibilityLiteral(field[1]))
		}
	}
	if options.Status != enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED {
		state, _ := snapshotStatus(options.Status)
		if state == "" {
			return "", workflow.ErrInvalid
		}
		clauses = append(clauses, "ExecutionStatus = "+visibilityLiteral(options.Status.String()))
	}
	return strings.Join(clauses, " AND "), nil
}

// matchesExecution enforces exact filters on each returned row, including
// literals that the Visibility store cannot reliably compare itself.
func matchesExecution(execution Execution, options ListOptions) bool {
	return (options.Definition == "" || execution.Definition == options.Definition) &&
		(options.TaskQueue == "" || execution.TaskQueue == options.TaskQueue) &&
		(options.Status == enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED || execution.Status == options.Status)
}

// visibilityLiteral quotes an equality value for Temporal's SQL-like filter.
func visibilityLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
