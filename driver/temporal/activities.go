package temporal

import (
	"context"

	"github.com/goforj/workflow"
	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
)

const (
	maxHistoryEvents = 50_000
	maxHistoryBytes  = 64 << 20
)

// ActivityOutcome describes the outcome recorded in the execution history.
type ActivityOutcome string

const (
	// ActivityUnsettled identifies an activity with no terminal event in this view.
	ActivityUnsettled ActivityOutcome = "unsettled"
	// ActivityCompleted identifies an activity that returned a result.
	ActivityCompleted ActivityOutcome = "completed"
	// ActivityFailed identifies an activity with a recorded terminal failure.
	ActivityFailed ActivityOutcome = "failed"
	// ActivityTimedOut identifies an activity that exceeded a configured timeout.
	ActivityTimedOut ActivityOutcome = "timed_out"
	// ActivityCanceled identifies an activity Temporal recorded as canceled.
	ActivityCanceled ActivityOutcome = "canceled"
)

// ActivitySummary describes a scheduled activity without its payloads or error text.
// Attempt is the latest recorded attempt number. Zero means Temporal provided
// no attempt number for this activity. PendingState comes from Describe.
// WorkflowTaskCompletedEventID identifies the task that scheduled the activity,
// or is zero when the scheduling event does not report a workflow task.
type ActivitySummary struct {
	ID                           string
	Name                         string
	ScheduledEventID             int64
	WorkflowTaskCompletedEventID int64
	Attempt                      int32
	Outcome                      ActivityOutcome
	PendingState                 enums.PendingActivityState
	RetryState                   enums.RetryState
	Failure                      string
}

// ExecutionDetails describes an exact run and its activities in scheduling order.
type ExecutionDetails struct {
	Execution  Execution
	Activities []ActivitySummary
}

// InspectExecution pairs Describe with activity history for an exact run.
// Read history through Describe's event count so subsequent activity events
// do not get mixed with the earlier pending activities. Oversized histories
// return workflow.ErrLimit instead of a partial summary.
func (c *Client) InspectExecution(ctx context.Context, ref ExecutionRef) (ExecutionDetails, error) {
	if !validName(ref.WorkflowID) || !validName(ref.RunID) {
		return ExecutionDetails{}, workflow.ErrInvalid
	}
	response, err := c.describeExecution(ctx, ref)
	if err != nil {
		return ExecutionDetails{}, err
	}
	info := response.GetWorkflowExecutionInfo()
	execution, err := decodeExecution(info)
	if err != nil {
		return ExecutionDetails{}, err
	}
	count := info.GetHistoryLength()
	if count < 1 || info.GetHistorySizeBytes() < 0 {
		return ExecutionDetails{}, workflow.ErrState
	}
	if count > maxHistoryEvents || info.GetHistorySizeBytes() > maxHistoryBytes {
		return ExecutionDetails{}, workflow.ErrLimit
	}

	projection := activityProjection{
		bySchedule: make(map[int64]int),
		unsettled:  make(map[string]int),
	}
	history := c.sdk.GetWorkflowHistory(ctx, ref.WorkflowID, ref.RunID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for id := int64(1); id <= count; id++ {
		if err := ctx.Err(); err != nil {
			return ExecutionDetails{}, err
		}
		if !history.HasNext() {
			return ExecutionDetails{}, workflow.ErrState
		}
		event, err := history.Next()
		if err != nil {
			return ExecutionDetails{}, translate(err)
		}
		if event.GetEventId() != id {
			return ExecutionDetails{}, workflow.ErrState
		}
		if err := projection.record(event); err != nil {
			return ExecutionDetails{}, err
		}
	}
	if err := projection.applyPending(response.GetPendingActivities()); err != nil {
		return ExecutionDetails{}, err
	}
	return ExecutionDetails{Execution: execution, Activities: projection.activities}, nil
}

type activityProjection struct {
	activities []ActivitySummary
	bySchedule map[int64]int
	unsettled  map[string]int
}

// record correlates activity events by scheduled event ID, which remains
// unique even when a later activity reuses an application activity ID.
func (p *activityProjection) record(event *historypb.HistoryEvent) error {
	switch event.GetEventType() {
	case enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
		attrs := event.GetActivityTaskScheduledEventAttributes()
		id, name := attrs.GetActivityId(), attrs.GetActivityType().GetName()
		if id == "" || name == "" {
			return workflow.ErrState
		}
		if _, exists := p.unsettled[id]; exists {
			return workflow.ErrState
		}
		p.bySchedule[event.GetEventId()] = len(p.activities)
		p.unsettled[id] = len(p.activities)
		p.activities = append(p.activities, ActivitySummary{
			ID:                           id,
			Name:                         name,
			ScheduledEventID:             event.GetEventId(),
			WorkflowTaskCompletedEventID: attrs.GetWorkflowTaskCompletedEventId(),
			Outcome:                      ActivityUnsettled,
		})
	case enums.EVENT_TYPE_ACTIVITY_TASK_STARTED:
		attrs := event.GetActivityTaskStartedEventAttributes()
		index, ok := p.bySchedule[attrs.GetScheduledEventId()]
		if !ok || p.activities[index].Outcome != ActivityUnsettled || attrs.GetAttempt() < 0 {
			return workflow.ErrState
		}
		p.activities[index].Attempt = attrs.GetAttempt()
	case enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
		return p.settle(event.GetActivityTaskCompletedEventAttributes().GetScheduledEventId(), ActivityCompleted, 0, "")
	case enums.EVENT_TYPE_ACTIVITY_TASK_FAILED:
		attrs := event.GetActivityTaskFailedEventAttributes()
		return p.settle(attrs.GetScheduledEventId(), ActivityFailed, attrs.GetRetryState(), "activity failed")
	case enums.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
		attrs := event.GetActivityTaskTimedOutEventAttributes()
		return p.settle(attrs.GetScheduledEventId(), ActivityTimedOut, attrs.GetRetryState(), "activity timed out")
	case enums.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
		return p.settle(event.GetActivityTaskCanceledEventAttributes().GetScheduledEventId(), ActivityCanceled, 0, "")
	}
	return nil
}

// settle updates the recorded outcome and frees the activity ID for possible reuse.
func (p *activityProjection) settle(scheduledID int64, outcome ActivityOutcome, retry enums.RetryState, failure string) error {
	index, ok := p.bySchedule[scheduledID]
	if !ok || p.activities[index].Outcome != ActivityUnsettled {
		return workflow.ErrState
	}
	summary := &p.activities[index]
	summary.Outcome = outcome
	summary.RetryState = retry
	summary.Failure = failure
	delete(p.unsettled, summary.ID)
	return nil
}

// applyPending fills in attempt information Temporal has yet to commit to history.
func (p *activityProjection) applyPending(pending []*workflowpb.PendingActivityInfo) error {
	for _, info := range pending {
		index, ok := p.unsettled[info.GetActivityId()]
		if !ok || p.activities[index].Name != info.GetActivityType().GetName() || info.GetAttempt() < 0 {
			return workflow.ErrState
		}
		summary := &p.activities[index]
		summary.Attempt = info.GetAttempt()
		summary.PendingState = info.GetState()
		if info.GetLastFailure() != nil {
			summary.Failure = "previous attempt failed"
		}
		delete(p.unsettled, summary.ID)
	}
	return nil
}
