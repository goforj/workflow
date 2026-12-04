// Package temporal controls native Temporal workflows through GoForj's run API.
// The application owns its Temporal client, workflow definitions, and workers.
package temporal

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/goforj/workflow"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrAcceptanceUnknown indicates that the Temporal client could not confirm a start.
var ErrAcceptanceUnknown = errors.New("workflow: Temporal start acceptance unknown")

// Client controls one Temporal namespace and selects a task queue for its starts.
type Client struct {
	sdk             client.Client
	taskQueue       string
	coordinateReset ResetCoordinator
}

var _ workflow.Client = (*Client)(nil)

// New borrows the SDK client. Keep it open for operations issued through this driver.
func New(sdk client.Client, taskQueue string) (*Client, error) {
	if sdk == nil || !validName(taskQueue) {
		return nil, workflow.ErrInvalid
	}
	return &Client{sdk: sdk, taskQueue: taskQueue}, nil
}

// Start submits a native definition with one input argument. Temporal rejects
// duplicate IDs within the namespace while it retains their history.
func (c *Client) Start(ctx context.Context, id, definition string, input any) error {
	if !validName(id) || !validName(definition) {
		return workflow.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	run, err := c.sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                                       id,
		TaskQueue:                                c.taskQueue,
		WorkflowIDReusePolicy:                    enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowIDConflictPolicy:                 enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}, definition, input)
	var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
	switch {
	case errors.As(err, &alreadyStarted):
		return workflow.ErrConflict
	case acceptanceUnknown(err):
		return errors.Join(ErrAcceptanceUnknown, err)
	case err == nil && (run == nil || run.GetID() != id || run.GetRunID() == ""):
		return errors.Join(ErrAcceptanceUnknown, workflow.ErrState)
	default:
		return translate(err)
	}
}

// Inspect reads the current Temporal execution by workflow ID. Temporal reports
// a workflow parked on an activity, signal, or timer as Running.
func (c *Client) Inspect(ctx context.Context, id string) (workflow.Snapshot, error) {
	if !validName(id) {
		return workflow.Snapshot{}, workflow.ErrInvalid
	}
	response, err := c.describeExecution(ctx, ExecutionRef{WorkflowID: id})
	if err != nil {
		return workflow.Snapshot{}, err
	}
	info := response.GetWorkflowExecutionInfo()
	state, failure := snapshotStatus(info.GetStatus())
	if state == "" {
		return workflow.Snapshot{}, workflow.ErrState
	}
	return workflow.Snapshot{ID: id, Definition: info.GetType().GetName(), Status: state, Failure: failure}, nil
}

// Signal sends a native Temporal signal to the current execution. The definition
// controls how many values it consumes and how it handles duplicates.
func (c *Client) Signal(ctx context.Context, id, name string, input any) error {
	if !validName(id) || !validName(name) {
		return workflow.ErrInvalid
	}
	return translate(c.sdk.SignalWorkflow(ctx, id, "", name, input))
}

// SignalExecution sends a signal to an exact run. If that run closes, the
// signal never falls through to a replacement under the same workflow ID.
func (c *Client) SignalExecution(ctx context.Context, ref ExecutionRef, name string, input any) error {
	if !validName(ref.WorkflowID) || !validName(ref.RunID) || !validName(name) {
		return workflow.ErrInvalid
	}
	return translate(c.sdk.SignalWorkflow(ctx, ref.WorkflowID, ref.RunID, name, input))
}

// Cancel submits a cooperative cancellation request to the current execution.
// Inspect can report Running while the workflow processes the request.
func (c *Client) Cancel(ctx context.Context, id string) error {
	if !validName(id) {
		return workflow.ErrInvalid
	}
	return translate(c.sdk.CancelWorkflow(ctx, id, ""))
}

// CancelExecution requests cooperative cancellation of an exact run. A newer
// execution under the same workflow ID is unaffected.
func (c *Client) CancelExecution(ctx context.Context, ref ExecutionRef) error {
	if !validName(ref.WorkflowID) || !validName(ref.RunID) {
		return workflow.ErrInvalid
	}
	return translate(c.sdk.CancelWorkflow(ctx, ref.WorkflowID, ref.RunID))
}

// Result waits for the current execution chain and follows linked runs.
// Pass nil to wait for completion without decoding a value.
func (c *Client) Result(ctx context.Context, id string, destination any) error {
	if !validName(id) || !resultDestination(destination) {
		return workflow.ErrInvalid
	}
	return translate(c.sdk.GetWorkflow(ctx, id, "").Get(ctx, destination))
}

// WaitResult waits for the exact execution's result without following a retry
// or Continue-As-New. Pass nil to wait without decoding a value.
func (c *Client) WaitResult(ctx context.Context, ref ExecutionRef, destination any) error {
	if !validName(ref.WorkflowID) || !validName(ref.RunID) || !resultDestination(destination) {
		return workflow.ErrInvalid
	}
	return translate(c.sdk.GetWorkflow(ctx, ref.WorkflowID, ref.RunID).GetWithOptions(ctx, destination,
		client.WorkflowRunGetOptions{DisableFollowingRuns: true}))
}

// resultDestination accepts a result pointer or a wait with no result value.
func resultDestination(destination any) bool {
	if destination == nil {
		return true
	}
	value := reflect.ValueOf(destination)
	return value.Kind() == reflect.Pointer && !value.IsNil()
}

// snapshotStatus preserves terminal outcomes without exposing native error details.
func snapshotStatus(value enums.WorkflowExecutionStatus) (workflow.Status, string) {
	switch value {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
		return workflow.Running, ""
	case enums.WORKFLOW_EXECUTION_STATUS_PAUSED:
		return workflow.Paused, ""
	case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return workflow.Completed, ""
	case enums.WORKFLOW_EXECUTION_STATUS_CANCELED:
		return workflow.Canceled, ""
	case enums.WORKFLOW_EXECUTION_STATUS_FAILED:
		return workflow.Failed, "workflow failed"
	case enums.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		return workflow.Failed, "workflow terminated"
	case enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return workflow.Failed, "workflow timed out"
	default:
		return "", ""
	}
}

// acceptanceUnknown recognizes errors that can interrupt a response after a mutation commits.
func acceptanceUnknown(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable:
		return true
	default:
		return false
	}
}

// translate keeps normal workflow errors portable and preserves native operational errors.
func translate(err error) error {
	var missing *serviceerror.NotFound
	var invalid *serviceerror.InvalidArgument
	switch {
	case errors.As(err, &missing):
		return workflow.ErrNotFound
	case errors.As(err, &invalid):
		return workflow.ErrInvalid
	default:
		return err
	}
}

// validName rejects absent or malformed identifiers before calling the SDK.
func validName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name && utf8.ValidString(name)
}
