package workflow

import (
	"strconv"
	"testing"
)

// TestRegisterMessages checks producer-only validation and atomic contract registration.
func TestRegisterMessages(t *testing.T) {
	ctx := t.Context()
	e, _ := testEngine(t, NewMemoryStore())
	const approval = Definition[string, string]("test.v1")
	const decision = Signal[int]("decision.v1")
	const oldDecision = Signal[string]("decision.v1")
	const reviews = Inbox[string]("reviews.v1")
	const oldReviews = Inbox[int]("reviews.v1")
	const unrelated = Signal[int]("unknown")
	_, err := approval.Start(ctx, e, "run", "expense")
	check(t, err, nil)
	check(t, e.RegisterMessages("", decision.Schema()), ErrInvalid)
	check(t, e.RegisterMessages(string(approval)), ErrInvalid)
	check(t, e.RegisterMessages(string(approval), MessageSchema{}), ErrInvalid)
	check(t, e.RegisterMessages(string(approval), Signal[int](" bad").Schema()), ErrInvalid)
	check(t, e.RegisterMessages(string(approval), decision.Schema(), reviews.Schema()), nil)
	check(t, e.RegisterMessages(string(approval), decision.Schema()), nil)
	check(t, e.RegisterMessages(string(approval), unrelated.Schema(), oldDecision.Schema()), ErrConflict)
	check(t, unrelated.Send(ctx, e, "run", 1), ErrInvalid)
	check(t, oldDecision.Send(ctx, e, "run", "1"), ErrInvalid)
	check(t, oldReviews.Send(ctx, e, "run", "manager", 1), ErrInvalid)
	check(t, decision.Send(ctx, e, "run", 1), nil)
	check(t, decision.Send(ctx, e, "run", 1), nil)
	check(t, oldDecision.Send(ctx, e, "run", "1"), ErrConflict)
	check(t, reviews.Send(ctx, e, "run", "manager", "approved"), nil)
	check(t, reviews.Send(ctx, e, "run", "manager", "approved"), nil)
	check(t, oldReviews.Send(ctx, e, "run", "manager", 1), ErrConflict)
}

// TestInspectIncompatibleMessages preserves the delivery and identifies it without exposing values.
func TestInspectIncompatibleMessages(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	e, _ := testEngine(t, store)
	const signal = Signal[int]("decision.v1")
	const inbox = Inbox[int]("reviews.v1")
	const signalDefinition = Definition[string, int]("signal.v1")
	const inboxDefinition = Definition[string, int]("inbox.v1")
	check(t, signalDefinition.Register(e, func(run *Run, _ string) (int, error) {
		return signal.Await(run)
	}), nil)
	check(t, inboxDefinition.Register(e, func(run *Run, _ string) (int, error) {
		return inbox.Next(run, "first review")
	}), nil)
	_, err := signalDefinition.Start(ctx, e, "signal", "expense")
	check(t, err, nil)
	_, err = inboxDefinition.Start(ctx, e, "inbox", "expense")
	check(t, err, nil)
	check(t, e.Signal(ctx, "signal", string(signal), "1"), nil)
	check(t, e.SendMessage(ctx, "inbox", string(inbox), "manager", "2"), nil)

	failed := make(map[string]int64)
	for id, want := range map[string]MessageFailure{
		"signal": {Kind: CheckpointSignal, Name: "decision.v1", Checkpoint: "decision.v1"},
		"inbox":  {Kind: CheckpointInbox, Name: "reviews.v1", Checkpoint: "first review", MessageID: "manager"},
	} {
		check(t, e.Advance(ctx, id), nil)
		view, err := e.InspectRevision(ctx, id)
		check(t, err, nil)
		if view.Run.Status != Failed || view.BadMessage == nil || *view.BadMessage != want {
			t.Fatalf("run %q diagnosis = %+v, message failure = %+v", id, view, view.BadMessage)
		}
		failed[id] = view.Revision
	}
	replacement, _ := testEngine(t, store)
	check(t, inboxDefinition.Register(replacement, func(run *Run, _ string) (int, error) {
		const compatible = Inbox[string]("reviews.v1")
		decision, err := compatible.Next(run, "first review")
		if err != nil {
			return 0, err
		}
		return strconv.Atoi(decision)
	}), nil)
	check(t, replacement.CheckReplay(ctx, "inbox"), nil)
	check(t, replacement.RetryFailed(ctx, "inbox", failed["inbox"], "repair"), nil)
	check(t, replacement.SendMessage(ctx, "inbox", string(inbox), "manager", 2), ErrConflict)
	check(t, replacement.Advance(ctx, "inbox"), nil)
	view, err := replacement.InspectRevision(ctx, "inbox")
	check(t, err, nil)
	result, err := inboxDefinition.Result(ctx, replacement, "inbox")
	check(t, err, nil)
	if view.Run.Status != Completed || view.BadMessage != nil || result != 2 {
		t.Fatalf("compatible replay = %+v, result = %d", view, result)
	}
}
