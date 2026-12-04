package temporal

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/goforj/workflow"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type sdkStub struct {
	client.Client
	execute  func(context.Context, client.StartWorkflowOptions, any, ...any) (client.WorkflowRun, error)
	describe func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	list     func(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)
	history  func(context.Context, string, string, bool, enums.HistoryEventFilterType) client.HistoryEventIterator
	signal   func(context.Context, string, string, string, any) error
	cancel   func(context.Context, string, string) error
	get      func(context.Context, string, string) client.WorkflowRun
}

// ExecuteWorkflow preserves the arguments the real SDK receives.
func (s sdkStub) ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, definition any, args ...any) (client.WorkflowRun, error) {
	return s.execute(ctx, options, definition, args...)
}

// DescribeWorkflowExecution lets tests exercise native response validation.
func (s sdkStub) DescribeWorkflowExecution(ctx context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return s.describe(ctx, id, runID)
}

// ListWorkflow captures the actual Visibility request.
func (s sdkStub) ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return s.list(ctx, request)
}

// GetWorkflowHistory lets tests verify that history targets one exact run.
func (s sdkStub) GetWorkflowHistory(ctx context.Context, id, runID string, poll bool, filter enums.HistoryEventFilterType) client.HistoryEventIterator {
	return s.history(ctx, id, runID, poll, filter)
}

// SignalWorkflow exposes the signal routing sent to the SDK.
func (s sdkStub) SignalWorkflow(ctx context.Context, id, runID, name string, input any) error {
	return s.signal(ctx, id, runID, name, input)
}

// CancelWorkflow exposes the cancellation request sent to the SDK.
func (s sdkStub) CancelWorkflow(ctx context.Context, id, runID string) error {
	return s.cancel(ctx, id, runID)
}

// GetWorkflow returns a controllable native result decoder.
func (s sdkStub) GetWorkflow(ctx context.Context, id, runID string) client.WorkflowRun {
	return s.get(ctx, id, runID)
}

type runStub struct {
	client.WorkflowRun
	id    string
	runID string
	get   func(context.Context, any) error
}

// GetID returns the workflow ID attributed to the accepted start.
func (s runStub) GetID() string { return s.id }

// GetRunID returns the initial native execution ID from the service.
func (s runStub) GetRunID() string { return s.runID }

// Get records whether the caller requested a decoded result.
func (s runStub) Get(ctx context.Context, result any) error {
	return s.get(ctx, result)
}

// requireError reports error categories at the caller.
func requireError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

// bindClient keeps every test focused on the operation it supplies.
func bindClient(t *testing.T, sdk client.Client) *Client {
	t.Helper()
	c, err := New(sdk, "approvals")
	requireError(t, err, nil)
	return c
}

// TestStartPreservesIdentity rejects duplicate workflow IDs and ambiguous starts.
func TestStartPreservesIdentity(t *testing.T) {
	network := status.Error(codes.Unavailable, "service unavailable")
	invalid := serviceerror.NewInvalidArgument("unsupported definition")
	exists := serviceerror.NewWorkflowExecutionAlreadyStarted("already started", "request-1", "run-1")
	for _, tc := range []struct {
		name string
		sdk  error
		want error
	}{
		{"ok", nil, nil},
		{"duplicate", exists, workflow.ErrConflict},
		{"invalid", invalid, workflow.ErrInvalid},
		{"interrupted RPC", network, ErrAcceptanceUnknown},
		{"local deadline", context.DeadlineExceeded, ErrAcceptanceUnknown},
		{"canceled RPC", status.Error(codes.Canceled, "canceled"), ErrAcceptanceUnknown},
		{"RPC deadline", status.Error(codes.DeadlineExceeded, "deadline"), ErrAcceptanceUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c := bindClient(t, sdkStub{execute: func(gotCtx context.Context, options client.StartWorkflowOptions, definition any, args ...any) (client.WorkflowRun, error) {
				if gotCtx != ctx || options.ID != "expense-42" || options.TaskQueue != "approvals" ||
					!options.WorkflowExecutionErrorWhenAlreadyStarted ||
					options.WorkflowIDReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE ||
					options.WorkflowIDConflictPolicy != enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL ||
					definition != "approval.v1" || len(args) != 1 || args[0] != 42 {
					t.Fatalf("wrong native start: %+v %v %v", options, definition, args)
				}
				return runStub{id: "expense-42", runID: "run-1"}, tc.sdk
			}})
			err := c.Start(ctx, "expense-42", "approval.v1", 42)
			requireError(t, err, tc.want)
			if tc.want == ErrAcceptanceUnknown {
				requireError(t, err, tc.sdk)
			}
		})
	}
}

// TestStartRequiresAcceptanceEvidence distinguishes incomplete responses from successful starts.
func TestStartRequiresAcceptanceEvidence(t *testing.T) {
	for _, run := range []client.WorkflowRun{
		nil,
		runStub{id: "different-42", runID: "run-1"},
		runStub{id: "expense-42"},
	} {
		c := bindClient(t, sdkStub{execute: func(context.Context, client.StartWorkflowOptions, any, ...any) (client.WorkflowRun, error) {
			return run, nil
		}})
		err := c.Start(t.Context(), "expense-42", "approval.v1", nil)
		requireError(t, err, ErrAcceptanceUnknown)
		requireError(t, err, workflow.ErrState)
	}
}

// TestClientValidation verifies invalid requests stay outside the SDK.
func TestClientValidation(t *testing.T) {
	_, err := New(nil, "approvals")
	requireError(t, err, workflow.ErrInvalid)
	_, err = New(sdkStub{}, " ")
	requireError(t, err, workflow.ErrInvalid)
	c := bindClient(t, sdkStub{})
	ctx := t.Context()
	requireError(t, c.Start(ctx, "", "approval.v1", nil), workflow.ErrInvalid)
	requireError(t, c.Start(ctx, "expense", " approval.v1", nil), workflow.ErrInvalid)
	_, err = c.Inspect(ctx, string([]byte{0xff}))
	requireError(t, err, workflow.ErrInvalid)
	requireError(t, c.Signal(ctx, "", "decision", true), workflow.ErrInvalid)
	requireError(t, c.Signal(ctx, "expense", "", true), workflow.ErrInvalid)
	requireError(t, c.Cancel(ctx, ""), workflow.ErrInvalid)
	requireError(t, c.Result(ctx, "", nil), workflow.ErrInvalid)
	requireError(t, c.Result(ctx, "expense", 1), workflow.ErrInvalid)
	requireError(t, c.Result(ctx, "expense", (*int)(nil)), workflow.ErrInvalid)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	requireError(t, c.Start(canceled, "expense", "approval.v1", nil), context.Canceled)
}

// TestExactExecutionControl verifies that operator mutations always include the requested run ID.
func TestExactExecutionControl(t *testing.T) {
	ctx := t.Context()
	ref := ExecutionRef{WorkflowID: "expense-42", RunID: "review-run"}
	verify := func(gotCtx context.Context, id, runID string) {
		t.Helper()
		if gotCtx != ctx || id != ref.WorkflowID || runID != ref.RunID {
			t.Fatalf("operation targeted %q/%q", id, runID)
		}
	}
	c := bindClient(t, sdkStub{
		signal: func(gotCtx context.Context, id, runID, name string, input any) error {
			verify(gotCtx, id, runID)
			if name != "approval" || input != true {
				t.Fatalf("signal = %q, %v", name, input)
			}
			return serviceerror.NewNotFound("execution closed")
		},
		cancel: func(gotCtx context.Context, id, runID string) error {
			verify(gotCtx, id, runID)
			return nil
		},
	})
	requireError(t, c.SignalExecution(ctx, ref, "approval", true), workflow.ErrNotFound)
	requireError(t, c.CancelExecution(ctx, ref), nil)
	requireError(t, c.SignalExecution(ctx, ref, "", true), workflow.ErrInvalid)
	for _, invalid := range []ExecutionRef{{WorkflowID: ref.WorkflowID}, {RunID: ref.RunID}} {
		requireError(t, c.SignalExecution(ctx, invalid, "approval", true), workflow.ErrInvalid)
		requireError(t, c.CancelExecution(ctx, invalid), workflow.ErrInvalid)
	}
}

// TestInspectPreservesNativeStates validates run identity and status mapping.
func TestInspectPreservesNativeStates(t *testing.T) {
	for _, tc := range []struct {
		native  enums.WorkflowExecutionStatus
		status  workflow.Status
		failure string
	}{
		{enums.WORKFLOW_EXECUTION_STATUS_RUNNING, workflow.Running, ""},
		{enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, workflow.Running, ""},
		{enums.WORKFLOW_EXECUTION_STATUS_PAUSED, workflow.Paused, ""},
		{enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, workflow.Completed, ""},
		{enums.WORKFLOW_EXECUTION_STATUS_CANCELED, workflow.Canceled, ""},
		{enums.WORKFLOW_EXECUTION_STATUS_FAILED, workflow.Failed, "workflow failed"},
		{enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, workflow.Failed, "workflow terminated"},
		{enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, workflow.Failed, "workflow timed out"},
		{enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED, "", ""},
	} {
		t.Run(tc.native.String(), func(t *testing.T) {
			c := bindClient(t, sdkStub{describe: func(_ context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				if id != "expense-42" || runID != "" {
					t.Fatalf("inspect ID = %q, run = %q", id, runID)
				}
				return descriptor(id, "run-1", "approval.v1", tc.native), nil
			}})
			snapshot, err := c.Inspect(t.Context(), "expense-42")
			if tc.status == "" {
				requireError(t, err, workflow.ErrState)
				return
			}
			requireError(t, err, nil)
			want := workflow.Snapshot{ID: "expense-42", Definition: "approval.v1", Status: tc.status, Failure: tc.failure}
			if snapshot != want {
				t.Fatalf("snapshot = %+v, want %+v", snapshot, want)
			}
		})
	}

	const running = enums.WORKFLOW_EXECUTION_STATUS_RUNNING
	for i, response := range []*workflowservice.DescribeWorkflowExecutionResponse{
		nil,
		descriptor("expense-43", "run-1", "approval.v1", running),
		descriptor("expense-42", "", "approval.v1", running),
		descriptor("expense-42", "run-1", "", running),
	} {
		t.Run(fmt.Sprint("malformed ", i), func(t *testing.T) {
			c := bindClient(t, sdkStub{describe: func(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				return response, nil
			}})
			_, err := c.Inspect(t.Context(), "expense-42")
			requireError(t, err, workflow.ErrState)
		})
	}
}

// descriptor constructs the portion of the service response clients rely on.
func descriptor(id, runID, definition string, status enums.WorkflowExecutionStatus) *workflowservice.DescribeWorkflowExecutionResponse {
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution: &common.WorkflowExecution{WorkflowId: id, RunId: runID},
			Type:      &common.WorkflowType{Name: definition},
			Status:    status,
		},
	}
}

// TestControlAndResultUseCurrentExecution verifies signal and cancel requests
// can cross Continue-As-New without the caller retaining a Temporal Run ID.
func TestControlAndResultUseCurrentExecution(t *testing.T) {
	ctx := t.Context()
	verify := func(gotCtx context.Context, id, runID string) {
		t.Helper()
		if gotCtx != ctx || id != "expense-42" || runID != "" {
			t.Fatalf("operation targeted %q/%q", id, runID)
		}
	}
	sdkErr := serviceerror.NewNotFound("missing execution")
	nativeErr := errors.New("native result decode failed")
	c := bindClient(t, sdkStub{
		describe: func(gotCtx context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			verify(gotCtx, id, runID)
			return nil, sdkErr
		},
		signal: func(gotCtx context.Context, id, runID, name string, input any) error {
			verify(gotCtx, id, runID)
			if name != "decision" || input != true {
				t.Fatalf("signal = %q, value %v", name, input)
			}
			return nil
		},
		cancel: func(gotCtx context.Context, id, runID string) error {
			verify(gotCtx, id, runID)
			return sdkErr
		},
		get: func(gotCtx context.Context, id, runID string) client.WorkflowRun {
			verify(gotCtx, id, runID)
			return runStub{get: func(_ context.Context, out any) error {
				switch value := out.(type) {
				case *string:
					*value = "approved"
					return nil
				case nil:
					return nil
				default:
					return nativeErr
				}
			}}
		},
	})
	_, err := c.Inspect(ctx, "expense-42")
	requireError(t, err, workflow.ErrNotFound)
	requireError(t, c.Signal(ctx, "expense-42", "decision", true), nil)
	requireError(t, c.Cancel(ctx, "expense-42"), workflow.ErrNotFound)
	var outcome string
	requireError(t, c.Result(ctx, "expense-42", &outcome), nil)
	if outcome != "approved" {
		t.Fatalf("outcome = %q", outcome)
	}
	requireError(t, c.Result(ctx, "expense-42", nil), nil)
	requireError(t, c.Result(ctx, "expense-42", new(int)), nativeErr)
}

type exactResultRun struct {
	client.WorkflowRun
	t *testing.T
}

// GetWithOptions verifies that result retrieval stays on the selected native run.
func (s exactResultRun) GetWithOptions(_ context.Context, value any, options client.WorkflowRunGetOptions) error {
	s.t.Helper()
	if !options.DisableFollowingRuns {
		s.t.Fatal("result follows replacement runs")
	}
	*(value.(*int)) = 42
	return nil
}

// TestWaitResultTargetsAnExactExecution verifies run selection and destination validation.
func TestWaitResultTargetsAnExactExecution(t *testing.T) {
	ref := ExecutionRef{WorkflowID: "expense-42", RunID: "native-run"}
	c := bindClient(t, sdkStub{get: func(ctx context.Context, id, runID string) client.WorkflowRun {
		if ctx != t.Context() || id != ref.WorkflowID || runID != ref.RunID {
			t.Fatalf("unexpected result target %q/%q", id, runID)
		}
		return exactResultRun{t: t}
	}})
	requireError(t, c.WaitResult(t.Context(), ExecutionRef{WorkflowID: ref.WorkflowID}, nil), workflow.ErrInvalid)
	requireError(t, c.WaitResult(t.Context(), ref, (*int)(nil)), workflow.ErrInvalid)
	var result int
	requireError(t, c.WaitResult(t.Context(), ref, &result), nil)
	if result != 42 {
		t.Fatalf("exact result = %d", result)
	}
}
