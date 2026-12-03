package workflow

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestInspectRunWaits reports committed deadlines and resolved waits from an older state version.
func TestInspectRunWaits(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	engine, now := testEngine(t, store)
	check(t, RegisterResult(engine, "review", func(run *Run, _ string) (string, error) {
		if err := run.Sleep("hold", time.Minute); err != nil {
			return "", err
		}
		if _, _, err := Wait[*string](run, "decision", time.Minute); err != nil {
			return "", err
		}
		value, _, err := Wait[string](run, "follow up", time.Minute)
		return "private output: " + value, err
	}), nil)
	check(t, engine.Start(ctx, "expense-42", "review", "private expense"), nil)
	check(t, engine.Advance(ctx, "expense-42"), nil)
	details, err := engine.InspectRun(ctx, "expense-42")
	check(t, err, nil)
	if !reflect.DeepEqual(details.Checkpoints, []CheckpointSummary{
		{Name: "hold", Kind: CheckpointTimer, Status: CheckpointPending, Deadline: engine.now().Add(time.Minute)},
	}) {
		t.Fatalf("timer details = %+v", details.Checkpoints)
	}
	check(t, engine.Signal(ctx, "expense-42", "decision", (*string)(nil)), nil)
	now.Add(int64(time.Minute))
	check(t, engine.Advance(ctx, "expense-42"), nil)
	details, err = engine.InspectRun(ctx, "expense-42")
	check(t, err, nil)
	if got := details.Checkpoints[0]; got.Name != "decision" || got.Status != CheckpointCompleted {
		t.Fatalf("signal with null payload was not recorded as received: %+v", got)
	}
	if got := details.Checkpoints[1]; got.Name != "follow up" || got.Status != CheckpointPending {
		t.Fatalf("unresolved wait = %+v", got)
	}
	check(t, engine.Signal(ctx, "expense-42", "unrelated", "private signal"), nil)
	now.Add(int64(time.Minute))
	check(t, engine.Advance(ctx, "expense-42"), nil)
	record, state, err := engine.load(ctx, "expense-42")
	check(t, err, nil)
	if state.Version != stateVersion {
		t.Fatalf("read-only inspection changed the storage version: %d", state.Version)
	}
	reader, _ := testEngine(t, store)
	details, err = reader.InspectRun(ctx, record.ID)
	check(t, err, nil)
	if details.Run.Status != Completed || details.Checkpoints[1].Status != CheckpointTimedOut {
		t.Fatalf("completed run details = %+v", details)
	}
	raw, err := json.Marshal(details)
	check(t, err, nil)
	if strings.Contains(string(raw), "private") {
		t.Fatalf("inspection included private values: %s", raw)
	}
}

// TestInspectRunInvalidHistory checks that unknown checkpoint kinds and absent runs fail explicitly.
func TestInspectRunInvalidHistory(t *testing.T) {
	ctx := t.Context()
	e, _ := testEngine(t, NewMemoryStore())
	_, err := e.InspectRun(ctx, "missing")
	check(t, err, ErrNotFound)
	_, err = e.persist(ctx, Record{ID: "unsupported"}, runState{
		Version: stateVersion,
		History: map[string]historyEntry{"unknown": {Kind: "unrecognized operation"}},
	}, nil)
	check(t, err, nil)
	_, err = e.InspectRun(ctx, "unsupported")
	check(t, err, ErrState)
}
