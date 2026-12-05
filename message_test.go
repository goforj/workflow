package workflow

import (
	"context"
	"encoding/json"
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

type nullableDecision struct{ null bool }

// UnmarshalJSON handles null explicitly for a type with application-specific semantics.
func (decision *nullableDecision) UnmarshalJSON(raw []byte) error {
	if string(raw) == "null" {
		decision.null = true
		return nil
	}
	var value bool
	return json.Unmarshal(raw, &value)
}

// TestRegisterMessagesNull verifies that a missing value cannot become a zero-valued decision.
func TestRegisterMessagesNull(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	engine, _ := testEngine(t, store)
	const approval = Definition[string, bool]("approval.v1")
	const decision = Signal[bool]("decision")
	const reviews = Inbox[bool]("reviews")
	const optional = Signal[*bool]("optional")
	const metadata = Inbox[map[string]string]("metadata")
	const custom = Signal[nullableDecision]("custom")
	_, err := approval.Start(ctx, engine, "run", "expense")
	check(t, err, nil)
	check(t, engine.RegisterMessages(string(approval), decision.Schema(), reviews.Schema(),
		optional.Schema(), metadata.Schema(), custom.Schema()), nil)

	before, err := store.Load(ctx, "run")
	check(t, err, nil)
	check(t, engine.Signal(ctx, "run", string(decision), nil), ErrInvalid)
	check(t, engine.SendMessage(ctx, "run", string(reviews), "review-1", nil), ErrInvalid)
	after, err := store.Load(ctx, "run")
	check(t, err, nil)
	if after.Revision != before.Revision {
		t.Fatalf("rejected messages changed revision %d to %d", before.Revision, after.Revision)
	}
	check(t, decision.Send(ctx, engine, "run", false), nil)
	check(t, reviews.Send(ctx, engine, "run", "review-1", false), nil)
	check(t, optional.Send(ctx, engine, "run", nil), nil)
	check(t, metadata.Send(ctx, engine, "run", "meta-1", nil), nil)
	check(t, engine.Signal(ctx, "run", string(custom), nil), nil)
	check(t, approval.Register(engine, func(run *Run, _ string) (bool, error) {
		vote, err := decision.Await(run)
		if err != nil {
			return false, err
		}
		return vote, run.Do("confirm decision", func(context.Context) error { return nil })
	}), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	approved, err := approval.Result(ctx, engine, "run")
	check(t, err, nil)
	if approved {
		t.Fatal("explicit false became true")
	}
}

// TestRegisterMessagesReconcilesPreviouslyAcceptedNull preserves retries for existing records.
func TestRegisterMessagesReconcilesPreviouslyAcceptedNull(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, NewMemoryStore())
	const approval = Definition[string, bool]("approval.v1")
	const decision = Signal[bool]("decision")
	const reviews = Inbox[bool]("reviews")
	_, err := approval.Start(ctx, engine, "run", "expense")
	check(t, err, nil)
	check(t, engine.Signal(ctx, "run", string(decision), nil), nil)
	check(t, engine.SendMessage(ctx, "run", string(reviews), "review-1", nil), nil)
	check(t, engine.RegisterMessages(string(approval), decision.Schema(), reviews.Schema()), nil)
	check(t, engine.Signal(ctx, "run", string(decision), nil), nil)
	check(t, engine.SendMessage(ctx, "run", string(reviews), "review-1", nil), nil)
	check(t, engine.SendMessage(ctx, "run", string(reviews), "review-2", nil), ErrInvalid)
}

// TestNullableMessageMigration protects saved decisions when a candidate changes the message type.
func TestNullableMessageMigration(t *testing.T) {
	for _, kind := range []CheckpointKind{CheckpointSignal, CheckpointInbox} {
		t.Run(string(kind), func(t *testing.T) {
			ctx := t.Context()
			store := NewMemoryStore()
			original, _ := testEngine(t, store)
			candidate, _ := testEngine(t, store)
			const approval = Definition[string, bool]("approval.v1")
			const optional = Signal[*bool]("decision")
			const optionalReplies = Inbox[*bool]("decisions")
			const decision = Signal[bool]("decision")
			const replies = Inbox[bool]("decisions")
			check(t, original.RegisterMessages(string(approval), optional.Schema(), optionalReplies.Schema()), nil)
			check(t, candidate.RegisterMessages(string(approval), decision.Schema(), replies.Schema()), nil)
			check(t, approval.Register(original, func(run *Run, _ string) (bool, error) {
				if kind == CheckpointSignal {
					value, err := optional.Await(run)
					return value == nil, err
				}
				value, err := optionalReplies.Next(run, "review")
				return value == nil, err
			}), nil)
			check(t, approval.Register(candidate, func(run *Run, _ string) (bool, error) {
				if kind == CheckpointSignal {
					return decision.Await(run)
				}
				return replies.Next(run, "review")
			}), nil)
			_, err := approval.Start(ctx, original, "run", "expense")
			check(t, err, nil)
			check(t, original.Advance(ctx, "run"), nil)
			assertStatus(t, original, "run", Waiting)

			want := MessageFailure{Kind: kind, Name: "decision", Checkpoint: "decision"}
			if kind == CheckpointSignal {
				check(t, optional.Send(ctx, original, "run", nil), nil)
			} else {
				check(t, optionalReplies.Send(ctx, original, "run", "review-1", nil), nil)
				want = MessageFailure{Kind: kind, Name: "decisions", Checkpoint: "review", MessageID: "review-1"}
			}
			check(t, original.CheckReplay(ctx, "run"), nil)
			check(t, candidate.CheckReplay(ctx, "run"), ErrReplay)
			assertStatus(t, original, "run", Waiting)
			check(t, candidate.Advance(ctx, "run"), nil)
			view, err := candidate.InspectRevision(ctx, "run")
			check(t, err, nil)
			if view.Run.Status != Failed || view.BadMessage == nil || *view.BadMessage != want {
				t.Fatalf("incompatible null produced %+v, want failure %+v", view, want)
			}
			check(t, original.RetryFailed(ctx, "run", view.Revision, "restore-reader"), nil)
			check(t, original.Advance(ctx, "run"), nil)
			needsClarification, err := approval.Result(ctx, original, "run")
			check(t, err, nil)
			if !needsClarification {
				t.Fatal("the original reader lost the nullable decision")
			}
		})
	}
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
