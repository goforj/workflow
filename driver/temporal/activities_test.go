package temporal

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/goforj/workflow"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

type historyStub struct {
	events []*historypb.HistoryEvent
	fail   error
	index  int
}

// HasNext reports whether the fixture has another event or a native page read error.
func (s *historyStub) HasNext() bool { return s.index < len(s.events) || s.fail != nil }

// Next lets tests distinguish an unreadable page from a truncated history.
func (s *historyStub) Next() (*historypb.HistoryEvent, error) {
	if s.index == len(s.events) {
		return nil, s.fail
	}
	defer func() { s.index++ }()
	return s.events[s.index], nil
}

// TestInspectExecutionCorrelatesActivities exercises chronological outcomes,
// ID reuse, pending details, and the stable Describe history cut.
func TestInspectExecutionCorrelatesActivities(t *testing.T) {
	ref := ExecutionRef{WorkflowID: "expense-42", RunID: "run-1"}
	events := []*historypb.HistoryEvent{
		{EventId: 1, EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
		scheduled(2, "notify", "request review"),
		started(3, 2, 3),
		settled(4, 2, ActivityFailed),
		scheduled(5, "notify", "request review"),
		started(6, 5, 2),
		settled(7, 5, ActivityCompleted),
		scheduled(8, "timeout", "check deadline"),
		settled(9, 8, ActivityTimedOut),
		scheduled(10, "cancel", "cancel request"),
		settled(11, 10, ActivityCanceled),
		scheduled(12, "pending", "create expense"),
		settled(13, 12, ActivityCompleted),
	}
	info := executionInfo(ref.WorkflowID, ref.RunID, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	info.HistoryLength = 12
	pending := &workflowpb.PendingActivityInfo{
		ActivityId: "pending", ActivityType: &common.ActivityType{Name: "create expense"},
		Attempt: 2, State: enums.PENDING_ACTIVITY_STATE_SCHEDULED,
		LastFailure: &failure.Failure{Message: "discard the provider message"},
	}
	iterator := &historyStub{events: events}
	c := setupInspection(t, ref, info, []*workflowpb.PendingActivityInfo{pending}, iterator)
	details, err := c.InspectExecution(t.Context(), ref)
	requireError(t, err, nil)
	expected := []ActivitySummary{
		{ID: "notify", Name: "request review", ScheduledEventID: 2, Attempt: 3, Outcome: ActivityFailed, RetryState: enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, Failure: "activity failed"},
		{ID: "notify", Name: "request review", ScheduledEventID: 5, Attempt: 2, Outcome: ActivityCompleted},
		{ID: "timeout", Name: "check deadline", ScheduledEventID: 8, Outcome: ActivityTimedOut, RetryState: enums.RETRY_STATE_TIMEOUT, Failure: "activity timed out"},
		{ID: "cancel", Name: "cancel request", ScheduledEventID: 10, Outcome: ActivityCanceled},
		{ID: "pending", Name: "create expense", ScheduledEventID: 12, Attempt: 2, Outcome: ActivityUnsettled, PendingState: enums.PENDING_ACTIVITY_STATE_SCHEDULED, Failure: "previous attempt failed"},
	}
	if details.Execution.Ref != ref || iterator.index != 12 || !reflect.DeepEqual(details.Activities, expected) {
		t.Fatalf("details = %+v, read %d events, want %+v", details, iterator.index, expected)
	}
}

// TestInspectExecutionValidatesExactRun verifies the driver never silently follows a newer run.
func TestInspectExecutionValidatesExactRun(t *testing.T) {
	c := bindClient(t, sdkStub{describe: func(_ context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return descriptor(id, "different-run", "approval.v1", enums.WORKFLOW_EXECUTION_STATUS_RUNNING), nil
	}})
	for _, invalid := range []ExecutionRef{{WorkflowID: "expense"}, {RunID: "run-1"}} {
		_, err := c.InspectExecution(t.Context(), invalid)
		requireError(t, err, workflow.ErrInvalid)
	}
	_, err := c.InspectExecution(t.Context(), ExecutionRef{WorkflowID: "expense", RunID: "run-1"})
	requireError(t, err, workflow.ErrState)
}

// TestInspectExecutionRejectsIncompleteHistory never returns a partial operator view.
func TestInspectExecutionRejectsIncompleteHistory(t *testing.T) {
	ref := ExecutionRef{WorkflowID: "expense", RunID: "run-1"}
	first := &historypb.HistoryEvent{EventId: 1, EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED}
	nativeErr := errors.New("page read failed")
	for _, tc := range []struct {
		name         string
		historyCount int64
		historyBytes int64
		events       []*historypb.HistoryEvent
		failure      error
		badStart     bool
		cancel       bool
		want         error
	}{
		{name: "invalid metadata", historyCount: 1, badStart: true, want: workflow.ErrState},
		{name: "no events recorded", want: workflow.ErrState},
		{name: "negative size", historyCount: 1, historyBytes: -1, want: workflow.ErrState},
		{name: "too many events", historyCount: maxHistoryEvents + 1, want: workflow.ErrLimit},
		{name: "oversized history", historyCount: 1, historyBytes: maxHistoryBytes + 1, want: workflow.ErrLimit},
		{name: "truncated", historyCount: 2, events: []*historypb.HistoryEvent{first}, want: workflow.ErrState},
		{name: "out of sequence", historyCount: 2, events: []*historypb.HistoryEvent{first, scheduled(3, "one", "notify")}, want: workflow.ErrState},
		{name: "unavailable page", historyCount: 2, events: []*historypb.HistoryEvent{first}, failure: nativeErr, want: nativeErr},
		{name: "canceled", historyCount: 1, cancel: true, want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := executionInfo(ref.WorkflowID, ref.RunID, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
			info.HistoryLength = tc.historyCount
			info.HistorySizeBytes = tc.historyBytes
			if tc.badStart {
				info.StartTime = nil
			}
			c := setupInspection(t, ref, info, nil, &historyStub{events: tc.events, fail: tc.failure})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			_, err := c.InspectExecution(ctx, ref)
			requireError(t, err, tc.want)
		})
	}
}

// TestInspectExecutionRejectsInvalidActivityEvidence verifies malformed references cannot fabricate attempts.
func TestInspectExecutionRejectsInvalidActivityEvidence(t *testing.T) {
	ref := ExecutionRef{WorkflowID: "expense", RunID: "run-1"}
	first := scheduled(1, "one", "notify")
	validPending := &workflowpb.PendingActivityInfo{
		ActivityId: "one", ActivityType: &common.ActivityType{Name: "notify"}, Attempt: 1,
	}
	for _, tc := range []struct {
		name    string
		events  []*historypb.HistoryEvent
		pending []*workflowpb.PendingActivityInfo
	}{
		{name: "empty activity identity", events: []*historypb.HistoryEvent{scheduled(1, "", "notify")}},
		{name: "empty activity name", events: []*historypb.HistoryEvent{scheduled(1, "one", "")}},
		{name: "duplicate unsettled identity", events: []*historypb.HistoryEvent{first, scheduled(2, "one", "notify")}},
		{name: "started lacks schedule", events: []*historypb.HistoryEvent{started(1, 2, 1)}},
		{name: "negative attempt", events: []*historypb.HistoryEvent{first, started(2, 1, -1)}},
		{name: "started after settlement", events: []*historypb.HistoryEvent{first, settled(2, 1, ActivityCompleted), started(3, 1, 1)}},
		{name: "settled lacks schedule", events: []*historypb.HistoryEvent{settled(1, 2, ActivityCompleted)}},
		{name: "settled twice", events: []*historypb.HistoryEvent{first, settled(2, 1, ActivityCompleted), settled(3, 1, ActivityFailed)}},
		{name: "pending lacks schedule", events: []*historypb.HistoryEvent{first}, pending: []*workflowpb.PendingActivityInfo{{ActivityId: "missing"}}},
		{name: "wrong pending definition", events: []*historypb.HistoryEvent{first}, pending: []*workflowpb.PendingActivityInfo{{ActivityId: "one", ActivityType: &common.ActivityType{Name: "different"}}}},
		{name: "negative pending attempt", events: []*historypb.HistoryEvent{first}, pending: []*workflowpb.PendingActivityInfo{{ActivityId: "one", ActivityType: &common.ActivityType{Name: "notify"}, Attempt: -1}}},
		{name: "duplicate pending activity", events: []*historypb.HistoryEvent{first}, pending: []*workflowpb.PendingActivityInfo{validPending, validPending}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := executionInfo(ref.WorkflowID, ref.RunID, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
			info.HistoryLength = int64(len(tc.events))
			c := setupInspection(t, ref, info, tc.pending, &historyStub{events: tc.events})
			_, err := c.InspectExecution(t.Context(), ref)
			requireError(t, err, workflow.ErrState)
		})
	}
}

// setupInspection verifies exact-run routing on both Temporal reads.
func setupInspection(t *testing.T, ref ExecutionRef, info *workflowpb.WorkflowExecutionInfo, pending []*workflowpb.PendingActivityInfo, history client.HistoryEventIterator) *Client {
	t.Helper()
	return bindClient(t, sdkStub{
		describe: func(_ context.Context, id, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
			if id != ref.WorkflowID || runID != ref.RunID {
				t.Fatalf("Describe targeted %q/%q", id, runID)
			}
			return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: info, PendingActivities: pending}, nil
		},
		history: func(_ context.Context, id, runID string, poll bool, filter enums.HistoryEventFilterType) client.HistoryEventIterator {
			if id != ref.WorkflowID || runID != ref.RunID || poll || filter != enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT {
				t.Fatalf("History targeted %q/%q with poll %t and filter %s", id, runID, poll, filter)
			}
			return history
		},
	})
}

// scheduled creates the activity identity recorded by Temporal.
func scheduled(eventID int64, id, name string) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId: id, ActivityType: &common.ActivityType{Name: name},
			},
		},
	}
}

// started links an attempt to its schedule rather than its activity string ID.
func started(eventID, scheduledID int64, attempt int32) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: eventID, EventType: enums.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
			ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{
				ScheduledEventId: scheduledID, Attempt: attempt,
			},
		},
	}
}

// settled constructs a terminal event with its native schedule reference.
func settled(eventID, scheduledID int64, outcome ActivityOutcome) *historypb.HistoryEvent {
	event := &historypb.HistoryEvent{EventId: eventID}
	switch outcome {
	case ActivityCompleted:
		event.EventType = enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
		event.Attributes = &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
			ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduledID},
		}
	case ActivityFailed:
		event.EventType = enums.EVENT_TYPE_ACTIVITY_TASK_FAILED
		event.Attributes = &historypb.HistoryEvent_ActivityTaskFailedEventAttributes{
			ActivityTaskFailedEventAttributes: &historypb.ActivityTaskFailedEventAttributes{
				ScheduledEventId: scheduledID,
				RetryState:       enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
				Failure:          &failure.Failure{Message: fmt.Sprintf("private diagnostic for %d", scheduledID)},
			},
		}
	case ActivityTimedOut:
		event.EventType = enums.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
		event.Attributes = &historypb.HistoryEvent_ActivityTaskTimedOutEventAttributes{
			ActivityTaskTimedOutEventAttributes: &historypb.ActivityTaskTimedOutEventAttributes{
				ScheduledEventId: scheduledID, RetryState: enums.RETRY_STATE_TIMEOUT,
			},
		}
	case ActivityCanceled:
		event.EventType = enums.EVENT_TYPE_ACTIVITY_TASK_CANCELED
		event.Attributes = &historypb.HistoryEvent_ActivityTaskCanceledEventAttributes{
			ActivityTaskCanceledEventAttributes: &historypb.ActivityTaskCanceledEventAttributes{ScheduledEventId: scheduledID},
		}
	}
	return event
}
