package temporal

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/goforj/workflow"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type resetSDK struct {
	client.Client
	service workflowservice.WorkflowServiceClient
	reset   func(context.Context, *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error)
}

// WorkflowService lets tests verify the preflight reads from the reset namespace.
func (s resetSDK) WorkflowService() workflowservice.WorkflowServiceClient { return s.service }

// ResetWorkflowExecution captures the precise mutation submitted to Temporal.
func (s resetSDK) ResetWorkflowExecution(ctx context.Context, request *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error) {
	return s.reset(ctx, request)
}

type describeService struct {
	workflowservice.WorkflowServiceClient
	describe func(context.Context, *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error)
}

// DescribeWorkflowExecution returns the service's current run for the requested workflow.
func (s describeService) DescribeWorkflowExecution(ctx context.Context, request *workflowservice.DescribeWorkflowExecutionRequest, _ ...grpc.CallOption) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return s.describe(ctx, request)
}

// resetFixture selects a boundary and a stable request ID for repeatable reset tests.
func resetFixture() (ExecutionRef, ResetOptions) {
	return ExecutionRef{WorkflowID: "expense-42", RunID: "old-run"}, ResetOptions{
		Namespace: "accounting", WorkflowTaskFinishEventID: 9,
		RequestID: "retry-expense-42-1", Reason: "Expense ledger is available again",
	}
}

// bindResetClient uses a synchronous coordinator for tests that own the entire fixture.
func bindResetClient(t *testing.T, sdk client.Client) *Client {
	t.Helper()
	c, err := bindClient(t, sdk).WithResetCoordinator(func(ctx context.Context, _, _ string, reset func(context.Context) (ExecutionRef, error)) (ExecutionRef, error) {
		return reset(ctx)
	})
	requireError(t, err, nil)
	return c
}

// TestResetRequiresCoordination checks that an uncoordinated client cannot reach the service.
func TestResetRequiresCoordination(t *testing.T) {
	ref, options := resetFixture()
	c := bindClient(t, resetSDK{})
	_, err := c.WithResetCoordinator(nil)
	requireError(t, err, workflow.ErrInvalid)
	_, err = c.ResetFailedExecution(t.Context(), ref, options)
	requireError(t, err, workflow.ErrUnsupported)
	misconfigured, err := c.WithResetCoordinator(func(context.Context, string, string, func(context.Context) (ExecutionRef, error)) (ExecutionRef, error) {
		return ExecutionRef{}, nil
	})
	requireError(t, err, nil)
	_, err = misconfigured.ResetFailedExecution(t.Context(), ref, options)
	requireError(t, err, ErrResetAcceptanceUnknown)
	for _, failWhileAcquiring := range []bool{false, true} {
		coordinated, err := c.WithResetCoordinator(func(ctx context.Context, _, _ string, reset func(context.Context) (ExecutionRef, error)) (ExecutionRef, error) {
			if failWhileAcquiring {
				return ExecutionRef{}, workflow.ErrConflict
			}
			owned, cancel := context.WithCancel(ctx)
			cancel()
			return reset(owned)
		})
		requireError(t, err, nil)
		_, err = coordinated.ResetFailedExecution(t.Context(), ref, options)
		if failWhileAcquiring {
			requireError(t, err, workflow.ErrConflict)
		} else {
			requireError(t, err, context.Canceled)
		}
	}
}

// TestResetReadsCurrentRunAfterAcquiringOwnership covers a replacement while reset waits.
func TestResetReadsCurrentRunAfterAcquiringOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ref, options := resetFixture()
		current := ref
		ready := make(chan struct{})
		var reads int
		c := bindClient(t, resetSDK{service: describeService{describe: func(context.Context, *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			reads++
			return failedRun(current), nil
		}}})
		coordinated, err := c.WithResetCoordinator(func(ctx context.Context, namespace, id string, reset func(context.Context) (ExecutionRef, error)) (ExecutionRef, error) {
			if namespace != options.Namespace || id != ref.WorkflowID {
				t.Errorf("coordinator key = %s/%s", namespace, id)
			}
			<-ready
			return reset(ctx)
		})
		requireError(t, err, nil)
		done := make(chan error, 1)
		go func() {
			_, err := coordinated.ResetFailedExecution(t.Context(), ref, options)
			done <- err
		}()
		synctest.Wait()
		if reads != 0 {
			t.Errorf("read %d times before acquiring ownership", reads)
		}
		current.RunID = "successor"
		close(ready)
		requireError(t, <-done, workflow.ErrConflict)
	})
}

// TestResetKeepsOwnershipThroughMutation exercises a writer arriving after preflight.
func TestResetKeepsOwnershipThroughMutation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ref, options := resetFixture()
		owner := make(chan struct{}, 1)
		eligible := make(chan struct{})
		replaced := make(chan struct{})
		go func() {
			<-eligible
			owner <- struct{}{}
			defer func() { <-owner }()
			close(replaced)
		}()
		c := bindClient(t, resetSDK{
			service: describeService{describe: func(context.Context, *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				close(eligible)
				return failedRun(ref), nil
			}},
			reset: func(context.Context, *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error) {
				synctest.Wait()
				select {
				case <-replaced:
					t.Error("another writer replaced the current run between preflight and reset")
				default:
				}
				return &workflowservice.ResetWorkflowExecutionResponse{RunId: "reset-run"}, nil
			},
		})
		coordinated, err := c.WithResetCoordinator(func(ctx context.Context, _, _ string, reset func(context.Context) (ExecutionRef, error)) (ExecutionRef, error) {
			owner <- struct{}{}
			defer func() { <-owner }()
			return reset(ctx)
		})
		requireError(t, err, nil)
		_, err = coordinated.ResetFailedExecution(t.Context(), ref, options)
		requireError(t, err, nil)
		<-replaced
	})
}

// TestResetFailedExecutionTargetsSelectedBoundary verifies a new native run
// uses the selected boundary, namespace, deduplication ID, and audit reason.
func TestResetFailedExecutionTargetsSelectedBoundary(t *testing.T) {
	ref, options := resetFixture()
	ctx := t.Context()
	service := describeService{describe: func(gotCtx context.Context, request *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		want := &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: options.Namespace,
			Execution: &common.WorkflowExecution{WorkflowId: ref.WorkflowID},
		}
		if gotCtx != ctx || !proto.Equal(request, want) {
			t.Fatalf("preflight = %v, want %v", request, want)
		}
		return failedRun(ref), nil
	}}
	c := bindResetClient(t, resetSDK{service: service, reset: func(gotCtx context.Context, request *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error) {
		want := &workflowservice.ResetWorkflowExecutionRequest{
			Namespace:                 options.Namespace,
			WorkflowExecution:         &common.WorkflowExecution{WorkflowId: ref.WorkflowID, RunId: ref.RunID},
			RequestId:                 options.RequestID,
			Reason:                    options.Reason,
			WorkflowTaskFinishEventId: options.WorkflowTaskFinishEventID,
			ResetReapplyExcludeTypes: []enums.ResetReapplyExcludeType{
				enums.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL,
				enums.RESET_REAPPLY_EXCLUDE_TYPE_UPDATE,
				enums.RESET_REAPPLY_EXCLUDE_TYPE_NEXUS,
				enums.RESET_REAPPLY_EXCLUDE_TYPE_CANCEL_REQUEST,
			},
		}
		if gotCtx != ctx || !proto.Equal(request, want) {
			t.Fatalf("reset = %v, want %v", request, want)
		}
		return &workflowservice.ResetWorkflowExecutionResponse{RunId: "replacement"}, nil
	}})
	got, err := c.ResetFailedExecution(ctx, ref, options)
	requireError(t, err, nil)
	if got != (ExecutionRef{WorkflowID: ref.WorkflowID, RunID: "replacement"}) {
		t.Fatalf("replacement = %+v", got)
	}
}

// TestResetRejectsMissingIntent validates every explicit input before service calls.
func TestResetRejectsMissingIntent(t *testing.T) {
	for _, edit := range []func(*ExecutionRef, *ResetOptions){
		func(ref *ExecutionRef, _ *ResetOptions) { ref.WorkflowID = "" },
		func(ref *ExecutionRef, _ *ResetOptions) { ref.RunID = "" },
		func(_ *ExecutionRef, options *ResetOptions) { options.Namespace = "" },
		func(_ *ExecutionRef, options *ResetOptions) { options.RequestID = "" },
		func(_ *ExecutionRef, options *ResetOptions) { options.Reason = "" },
		func(_ *ExecutionRef, options *ResetOptions) { options.WorkflowTaskFinishEventID = 1 },
	} {
		ref, options := resetFixture()
		edit(&ref, &options)
		c := bindResetClient(t, resetSDK{})
		_, err := c.ResetFailedExecution(t.Context(), ref, options)
		requireError(t, err, workflow.ErrInvalid)
	}

	ref, options := resetFixture()
	c := bindResetClient(t, resetSDK{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := c.ResetFailedExecution(ctx, ref, options)
	requireError(t, err, context.Canceled)
}

// TestResetPreflightRejectsSupersededRuns protects known successor runs and
// distinguishes failed executions from malformed service evidence.
func TestResetPreflightRejectsSupersededRuns(t *testing.T) {
	ref, options := resetFixture()
	for _, tc := range []struct {
		name string
		edit func(*workflowservice.DescribeWorkflowExecutionResponse) *workflowservice.DescribeWorkflowExecutionResponse
		err  error
	}{
		{"wrong workflow", func(response *workflowservice.DescribeWorkflowExecutionResponse) *workflowservice.DescribeWorkflowExecutionResponse {
			response.WorkflowExecutionInfo.Execution.WorkflowId = "different-expense"
			return response
		}, workflow.ErrState},
		{"no run identity", func(response *workflowservice.DescribeWorkflowExecutionResponse) *workflowservice.DescribeWorkflowExecutionResponse {
			response.WorkflowExecutionInfo.Execution.RunId = ""
			return response
		}, workflow.ErrState},
		{"successor running", func(response *workflowservice.DescribeWorkflowExecutionResponse) *workflowservice.DescribeWorkflowExecutionResponse {
			response.WorkflowExecutionInfo.Execution.RunId = "different-run"
			return response
		}, workflow.ErrConflict},
		{"not failed", func(response *workflowservice.DescribeWorkflowExecutionResponse) *workflowservice.DescribeWorkflowExecutionResponse {
			response.WorkflowExecutionInfo.Status = enums.WORKFLOW_EXECUTION_STATUS_RUNNING
			return response
		}, workflow.ErrClosed},
		{"missing history", func(response *workflowservice.DescribeWorkflowExecutionResponse) *workflowservice.DescribeWorkflowExecutionResponse {
			response.WorkflowExecutionInfo.HistoryLength = 0
			return response
		}, workflow.ErrState},
		{"out of bounds", func(response *workflowservice.DescribeWorkflowExecutionResponse) *workflowservice.DescribeWorkflowExecutionResponse {
			response.WorkflowExecutionInfo.HistoryLength = options.WorkflowTaskFinishEventID
			return response
		}, workflow.ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := bindResetClient(t, resetSDK{service: describeService{describe: func(context.Context, *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				return tc.edit(failedRun(ref)), nil
			}}})
			_, err := c.ResetFailedExecution(t.Context(), ref, options)
			requireError(t, err, tc.err)
		})
	}

	c := bindResetClient(t, resetSDK{service: describeService{describe: func(context.Context, *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return nil, serviceerror.NewNotFound("missing run")
	}}})
	_, err := c.ResetFailedExecution(t.Context(), ref, options)
	requireError(t, err, workflow.ErrNotFound)
}

// TestResetCanceledPreflight does not submit a reset after its caller has canceled.
func TestResetCanceledPreflight(t *testing.T) {
	ref, options := resetFixture()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := bindResetClient(t, resetSDK{service: describeService{describe: func(context.Context, *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		cancel()
		return failedRun(ref), nil
	}}})
	_, err := c.ResetFailedExecution(ctx, ref, options)
	requireError(t, err, context.Canceled)
}

// TestResetPreservesUncertainAcceptance distinguishes transport failure from a
// rejection and refuses to present an incomplete response as a replacement.
func TestResetPreservesUncertainAcceptance(t *testing.T) {
	ref, options := resetFixture()
	unavailable := status.Error(codes.Unavailable, "service unavailable")
	for _, tc := range []struct {
		name    string
		result  *workflowservice.ResetWorkflowExecutionResponse
		service error
		want    error
		cause   error
	}{
		{"rejected boundary", nil, serviceerror.NewInvalidArgument("invalid event"), workflow.ErrInvalid, nil},
		{"lost acknowledgement", nil, unavailable, ErrResetAcceptanceUnknown, unavailable},
		{"empty response", nil, nil, ErrResetAcceptanceUnknown, workflow.ErrState},
		{"original run", &workflowservice.ResetWorkflowExecutionResponse{RunId: ref.RunID}, nil, ErrResetAcceptanceUnknown, workflow.ErrState},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := bindResetClient(t, resetSDK{
				service: describeService{describe: func(context.Context, *workflowservice.DescribeWorkflowExecutionRequest) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
					return failedRun(ref), nil
				}},
				reset: func(context.Context, *workflowservice.ResetWorkflowExecutionRequest) (*workflowservice.ResetWorkflowExecutionResponse, error) {
					return tc.result, tc.service
				},
			})
			_, err := c.ResetFailedExecution(t.Context(), ref, options)
			requireError(t, err, tc.want)
			if tc.cause != nil {
				requireError(t, err, tc.cause)
			}
		})
	}
}

// failedRun returns a closed run whose history extends past the selected boundary.
func failedRun(ref ExecutionRef) *workflowservice.DescribeWorkflowExecutionResponse {
	response := descriptor(ref.WorkflowID, ref.RunID, "expense.approval.v1", enums.WORKFLOW_EXECUTION_STATUS_FAILED)
	response.WorkflowExecutionInfo.HistoryLength = 14
	return response
}
