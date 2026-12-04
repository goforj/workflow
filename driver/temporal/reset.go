package temporal

import (
	"context"
	"errors"

	"github.com/goforj/workflow"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
)

// ErrResetAcceptanceUnknown indicates the service may have started a replacement
// run. Inspect the current execution before attempting another reset.
var ErrResetAcceptanceUnknown = errors.New("workflow: Temporal reset acceptance unknown")

// ResetCoordinator runs reset synchronously under exclusive ownership of the
// namespace and workflow ID. All paths that can replace the current execution
// must use the same coordination mechanism. Invoke reset once and return its
// result or a verified replacement. Reconcile an uncertain reset before releasing
// ownership to another writer.
type ResetCoordinator func(ctx context.Context, namespace, workflowID string, reset func(context.Context) (ExecutionRef, error)) (ExecutionRef, error)

// WithResetCoordinator enables reset on a copy of this client. Ordinary client
// operations continue to borrow the same SDK client and task queue.
func (c *Client) WithResetCoordinator(coordinate ResetCoordinator) (*Client, error) {
	if coordinate == nil {
		return nil, workflow.ErrInvalid
	}
	configured := *c
	configured.coordinateReset = coordinate
	return &configured, nil
}

// ResetOptions supplies the Temporal namespace, replay boundary, and audit details.
type ResetOptions struct {
	// Namespace is the target of both the preflight read and the reset request.
	Namespace string
	// WorkflowTaskFinishEventID is the exclusive native replay boundary. Use
	// an activity summary's WorkflowTaskCompletedEventID to reschedule that activity.
	WorkflowTaskFinishEventID int64
	// RequestID is a stable identifier for this reset request across retries.
	RequestID string
	// Reason is the operator's explanation recorded in Temporal history.
	Reason string
}

// ResetFailedExecution creates a replacement run from an explicit boundary in
// the current failed run. Events before the boundary remain in the copied
// history. Later signals, updates, Nexus operations, and cancellation requests
// are excluded from reapplication.
//
// A client must have a ResetCoordinator or the call returns ErrUnsupported.
// Temporal can terminate the current execution at reset time, so the coordinator
// must cover both the preflight and the reset RPC.
func (c *Client) ResetFailedExecution(ctx context.Context, ref ExecutionRef, options ResetOptions) (ExecutionRef, error) {
	if !validName(ref.WorkflowID) || !validName(ref.RunID) || !validName(options.Namespace) ||
		!validName(options.RequestID) || !validName(options.Reason) || options.WorkflowTaskFinishEventID <= 1 {
		return ExecutionRef{}, workflow.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return ExecutionRef{}, err
	}
	if c.coordinateReset == nil {
		return ExecutionRef{}, workflow.ErrUnsupported
	}
	replacement, err := c.coordinateReset(ctx, options.Namespace, ref.WorkflowID, func(owned context.Context) (ExecutionRef, error) {
		if err := owned.Err(); err != nil {
			return ExecutionRef{}, err
		}
		return c.resetFailedExecution(owned, ref, options)
	})
	if err == nil && (replacement.WorkflowID != ref.WorkflowID || !validName(replacement.RunID) || replacement.RunID == ref.RunID) {
		return ExecutionRef{}, errors.Join(ErrResetAcceptanceUnknown, workflow.ErrState)
	}
	return replacement, err
}

// resetFailedExecution checks the current execution while the coordinator owns the workflow ID.
func (c *Client) resetFailedExecution(ctx context.Context, ref ExecutionRef, options ResetOptions) (ExecutionRef, error) {
	// Use the same explicit namespace for both calls. SDK Reset does not
	// populate Namespace from the borrowed client's configuration.
	current, err := c.sdk.WorkflowService().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: options.Namespace,
		Execution: &common.WorkflowExecution{WorkflowId: ref.WorkflowID},
	})
	if err != nil {
		return ExecutionRef{}, translate(err)
	}
	info := current.GetWorkflowExecutionInfo()
	execution := info.GetExecution()
	if execution.GetWorkflowId() != ref.WorkflowID || execution.GetRunId() == "" {
		return ExecutionRef{}, workflow.ErrState
	}
	if execution.GetRunId() != ref.RunID {
		return ExecutionRef{}, workflow.ErrConflict
	}
	if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_FAILED {
		return ExecutionRef{}, workflow.ErrClosed
	}
	if info.GetHistoryLength() < 1 {
		return ExecutionRef{}, workflow.ErrState
	}
	if options.WorkflowTaskFinishEventID >= info.GetHistoryLength() {
		return ExecutionRef{}, workflow.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return ExecutionRef{}, err
	}

	result, err := c.sdk.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 options.Namespace,
		WorkflowExecution:         &common.WorkflowExecution{WorkflowId: ref.WorkflowID, RunId: ref.RunID},
		WorkflowTaskFinishEventId: options.WorkflowTaskFinishEventID,
		RequestId:                 options.RequestID,
		Reason:                    options.Reason,
		ResetReapplyExcludeTypes: []enums.ResetReapplyExcludeType{
			enums.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL,
			enums.RESET_REAPPLY_EXCLUDE_TYPE_UPDATE,
			enums.RESET_REAPPLY_EXCLUDE_TYPE_NEXUS,
			enums.RESET_REAPPLY_EXCLUDE_TYPE_CANCEL_REQUEST,
		},
	})
	switch {
	case acceptanceUnknown(err):
		return ExecutionRef{}, errors.Join(ErrResetAcceptanceUnknown, err)
	case err != nil:
		return ExecutionRef{}, translate(err)
	case !validName(result.GetRunId()) || result.GetRunId() == ref.RunID:
		return ExecutionRef{}, errors.Join(ErrResetAcceptanceUnknown, workflow.ErrState)
	default:
		return ExecutionRef{WorkflowID: ref.WorkflowID, RunID: result.GetRunId()}, nil
	}
}
