package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

// TestObserverSeesCommittedLifecycle checks revisions and reentrant inspection.
func TestObserverSeesCommittedLifecycle(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, NewMemoryStore())
	const signal = Signal[bool]("go")
	check(t, Register(engine, "test", func(run *Run, _ int) error {
		_, err := signal.Await(run)
		return err
	}), nil)
	var events []Event
	engine.SetObserver(func(ctx context.Context, event Event) {
		current, err := engine.Inspect(ctx, event.Run.ID)
		if err != nil || current != event.Run {
			t.Errorf("event does not describe a committed run: %+v, %+v, %v", event, current, err)
		}
		events = append(events, event)
	})
	check(t, engine.Start(ctx, "run", "test", 0), nil)
	check(t, engine.Start(ctx, "run", "test", 0), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	check(t, signal.Send(ctx, engine, "run", true), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	check(t, engine.Purge(ctx, "run"), nil)
	check(t, engine.Purge(ctx, "run"), nil)
	var statuses []Status
	for index, event := range events {
		statuses = append(statuses, event.Run.Status)
		if event.At.IsZero() || event.Revision < 1 ||
			(index > 0 && (event.Revision <= events[index-1].Revision || event.Previous != events[index-1].Run.Status)) {
			t.Fatalf("events out of order: %+v", events)
		}
	}
	if !reflect.DeepEqual(statuses, []Status{Pending, Running, Waiting, Running, Completed, Completed}) || !events[len(events)-1].Purged {
		t.Fatalf("events = %+v", events)
	}
}

// TestObserverPanicAndFailedWrite keeps instrumentation outside the durable operation's outcome.
func TestObserverPanicAndFailedWrite(t *testing.T) {
	ctx := t.Context()
	writeErr := errors.New("store interrupted")
	store := interceptedStore{Store: NewMemoryStore(), beforeUpdate: func(Record) (bool, error) { return false, writeErr }}
	engine, _ := testEngine(t, store)
	check(t, Register(engine, "test", func(*Run, int) error { return nil }), nil)
	calls := 0
	engine.SetObserver(func(context.Context, Event) {
		calls++
		panic("instrumentation error")
	})
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	check(t, engine.Start(canceled, "did-not-start", "test", 0), context.Canceled)
	check(t, engine.Start(ctx, "run", "test", 0), nil)
	check(t, engine.Advance(ctx, "run"), writeErr)
	if calls != 1 {
		t.Fatalf("observer received %d events for one confirmed write", calls)
	}
	engine.SetObserver(nil)
	check(t, engine.Start(ctx, "next", "test", 0), nil)
	if calls != 1 {
		t.Fatalf("removed observer received a new event")
	}
}
