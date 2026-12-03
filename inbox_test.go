package workflow

import (
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"sync"
	"testing"
)

// TestInboxOrdersAndReplays checks early delivery, replay, and acknowledged message IDs.
func TestInboxOrdersAndReplays(t *testing.T) {
	ctx := t.Context()
	const votes = Inbox[string]("votes")
	const audit = Inbox[string]("audit")
	store := NewMemoryStore()
	engine, _ := testEngine(t, store)
	handle := func(run *Run, _ int) ([]string, error) {
		first, err := votes.Next(run, "first vote")
		if err != nil {
			return nil, err
		}
		second, err := votes.Next(run, "second vote")
		return []string{first, second}, err
	}
	check(t, RegisterResult(engine, "vote.v1", handle), nil)
	check(t, engine.Start(ctx, "review", "vote.v1", 0), nil)
	check(t, votes.Send(ctx, engine, "review", "z", "first"), nil)
	check(t, engine.Advance(ctx, "review"), nil)
	assertStatus(t, engine, "review", Waiting)
	details, err := engine.InspectRun(ctx, "review")
	check(t, err, nil)
	if len(details.Checkpoints) != 2 || details.Checkpoints[0].Kind != CheckpointInbox ||
		details.Checkpoints[0].Status != CheckpointCompleted || details.Checkpoints[1].Status != CheckpointPending {
		t.Fatalf("inbox checkpoints = %+v", details.Checkpoints)
	}
	check(t, audit.Send(ctx, engine, "review", "other", "log"), nil)
	check(t, votes.Send(ctx, engine, "review", "z", "first"), nil)
	check(t, votes.Send(ctx, engine, "review", "z", "different"), ErrConflict)
	due, err := engine.Due(ctx, 1)
	check(t, err, nil)
	if len(due) != 0 {
		t.Fatalf("unrelated and duplicate messages woke the run: %v", due)
	}
	check(t, votes.Send(ctx, engine, "review", "a", "second"), nil)
	check(t, votes.Send(ctx, engine, "review", "b", "third"), nil)
	replacement, _ := testEngine(t, store)
	check(t, RegisterResult(replacement, "vote.v1", handle), nil)
	check(t, replacement.Advance(ctx, "review"), nil)
	var result []string
	check(t, replacement.Result(ctx, "review", &result), nil)
	if !reflect.DeepEqual(result, []string{"first", "second"}) {
		t.Fatalf("vote order or replay changed: %v", result)
	}
	check(t, votes.Send(ctx, replacement, "review", "a", "second"), nil)
	check(t, votes.Send(ctx, replacement, "review", "c", "another"), ErrClosed)
	check(t, replacement.Purge(ctx, "review"), nil)
	check(t, votes.Send(ctx, replacement, "review", "a", "second"), ErrClosed)
}

// TestInboxDeliveryWhileParking injects a competing write in the suspension commit.
func TestInboxDeliveryWhileParking(t *testing.T) {
	ctx := t.Context()
	const vote = Inbox[bool]("vote")
	var engine *Engine
	deliver := true
	store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
		var state runState
		check(t, json.Unmarshal(record.State, &state), nil)
		if deliver && state.Status == Waiting {
			deliver = false
			check(t, vote.Send(ctx, engine, "review", "one", true), nil)
		}
		return true, nil
	}}
	engine, _ = testEngine(t, store)
	check(t, RegisterResult(engine, "vote.v1", func(run *Run, _ int) (bool, error) {
		return vote.Next(run, "first vote")
	}), nil)
	check(t, engine.Start(ctx, "review", "vote.v1", 0), nil)
	check(t, engine.Advance(ctx, "review"), nil)
	due, err := engine.Due(ctx, 1)
	check(t, err, nil)
	if !reflect.DeepEqual(due, []string{"review"}) {
		t.Fatalf("message was stranded while parking: %v", due)
	}
	check(t, engine.Advance(ctx, "review"), nil)
	assertStatus(t, engine, "review", Completed)
}

// TestInboxConcurrentSendsAndLimits verifies redelivery cannot spend the message budget.
func TestInboxConcurrentSendsAndLimits(t *testing.T) {
	engine, _ := testEngine(t, NewMemoryStore())
	ctx := t.Context()
	const messages = Inbox[int]("messages")
	check(t, Register(engine, "test", func(*Run, int) error { return nil }), nil)
	check(t, engine.Start(ctx, "run", "test", 0), nil)
	var workers sync.WaitGroup
	for n := range 8 {
		workers.Go(func() {
			for id := range maxEntries / 8 {
				value := n*(maxEntries/8) + id
				if err := messages.Send(ctx, engine, "run", strconv.Itoa(value), value); err != nil {
					t.Error(err)
				}
			}
		})
	}
	workers.Wait()
	check(t, messages.Send(ctx, engine, "run", "0", 0), nil)
	check(t, messages.Send(ctx, engine, "run", "overflow", 1), ErrLimit)
	check(t, engine.SendMessage(ctx, "run", "bad ", "message", 1), ErrInvalid)
	check(t, engine.SendMessage(ctx, "run", "messages", "", 1), ErrInvalid)
	check(t, engine.SendMessage(ctx, "run", "messages", "invalid payload", func() {}), ErrInvalid)
}

// TestInboxReadFailures exercises type validation, name stability, and store errors.
func TestInboxReadFailures(t *testing.T) {
	ctx := t.Context()
	const inbox = Inbox[bool]("inbox")
	engine, _ := testEngine(t, NewMemoryStore())
	check(t, Register(engine, "first", func(run *Run, _ int) error {
		_, err := inbox.Next(run, "")
		check(t, err, ErrInvalid)
		_, err = inbox.Next(run, "read")
		return err
	}), nil)
	check(t, engine.Start(ctx, "run", "first", 0), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	check(t, engine.SendMessage(ctx, "run", "inbox", "wrong type", "yes"), nil)
	replacement, _ := testEngine(t, engine.store)
	check(t, Register(replacement, "first", func(run *Run, _ int) error {
		_, err := Inbox[bool]("").Next(run, "invalid")
		check(t, err, ErrInvalid)
		_, err = Inbox[bool]("other").Next(run, "read")
		check(t, err, ErrInvalid)
		return err
	}), nil)
	check(t, replacement.Advance(ctx, "run"), nil)
	check(t, replacement.Retry(ctx, "run"), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	assertStatus(t, engine, "run", Failed)
	check(t, engine.change(ctx, "run", func(_ *Record, state *runState) (bool, error) {
		state.Inboxes = map[string]inboxState{"inbox": {Read: -1}}
		return true, nil
	}), nil)
	check(t, engine.Retry(ctx, "run"), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	assertStatus(t, engine, "run", Failed)
	check(t, engine.change(ctx, "run", func(_ *Record, state *runState) (bool, error) {
		state.Inboxes = nil
		return true, nil
	}), nil)
	check(t, engine.Retry(ctx, "run"), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	assertStatus(t, engine, "run", Failed)

	writeErr := errors.New("save inbox unavailable")
	failing, _ := testEngine(t, interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(record Record) (bool, error) {
		if record.Revision >= 3 {
			return false, writeErr
		}
		return true, nil
	}})
	check(t, Register(failing, "first", func(run *Run, _ int) error {
		_, err := inbox.Next(run, "read")
		return err
	}), nil)
	check(t, failing.Start(ctx, "run", "first", 0), nil)
	check(t, failing.Advance(ctx, "run"), writeErr)
}
