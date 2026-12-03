package sqlite

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/goforj/workflow"
)

// TestSQLiteInboxSurvivesReopen checks that a new worker reads the saved first
// vote and accepts the next vote without replaying delivery.
func TestSQLiteInboxSurvivesReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "inbox.db")
	const votes = workflow.Inbox[string]("votes")
	openEngine := func() (*workflow.Engine, *Store) {
		store, err := Open(ctx, path)
		require(t, err, nil)
		engine, err := workflow.New(store, workflow.Config{})
		require(t, err, nil)
		require(t, workflow.RegisterResult(engine, "review.v1", func(run *workflow.Run, _ int) ([]string, error) {
			first, err := votes.Next(run, "first vote")
			if err != nil {
				return nil, err
			}
			second, err := votes.Next(run, "second vote")
			return []string{first, second}, err
		}), nil)
		return engine, store
	}
	engine, store := openEngine()
	require(t, engine.Start(ctx, "review", "review.v1", 0), nil)
	require(t, votes.Send(ctx, engine, "review", "vote-1", "accept"), nil)
	require(t, engine.Advance(ctx, "review"), nil)
	waiting, err := engine.Inspect(ctx, "review")
	require(t, err, nil)
	if waiting.Status != workflow.Waiting || waiting.WaitingFor != "second vote" {
		t.Fatalf("expected second inbox wait, got %+v", waiting)
	}
	require(t, store.Close(), nil)
	engine, store = openEngine()
	t.Cleanup(func() { require(t, store.Close(), nil) })
	require(t, votes.Send(ctx, engine, "review", "vote-1", "accept"), nil)
	require(t, votes.Send(ctx, engine, "review", "vote-2", "reject"), nil)
	require(t, engine.Advance(ctx, "review"), nil)
	var got []string
	require(t, engine.Result(ctx, "review", &got), nil)
	if !reflect.DeepEqual(got, []string{"accept", "reject"}) {
		t.Fatalf("reopened inbox returned %v", got)
	}
}
