package main

import (
	"bytes"
	"expvar"
	"io"
	"log"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// TestOperatorCommands checks the real command path against a persistent store.
func TestOperatorCommands(t *testing.T) {
	ctx := t.Context()
	t.Setenv("WORKFLOW_SQL_DRIVER", "sqlite")
	t.Setenv("WORKFLOW_SQL_DSN", filepath.Join(t.TempDir(), "workflows.db"))
	logger := log.New(io.Discard, "", 0)
	var output bytes.Buffer
	run := func(args ...string) string {
		t.Helper()
		output.Reset()
		require(t, execute(ctx, args, &output, logger), nil)
		return output.String()
	}
	run("start", "EXP-42")
	run("start", "EXP-43")
	run("check-replay", "EXP-42")
	if diagnostic := run("diagnose", "EXP-42"); !strings.Contains(diagnostic, "guarded=true") {
		t.Fatalf("diagnose output = %q", diagnostic)
	}
	page := run("list", "-status", "pending", "-limit", "1")
	if !strings.Contains(page, `"next_after_id":"EXP-42"`) || strings.Contains(page, "EXP-43") {
		t.Fatalf("first page = %q", page)
	}
	if next := run("list", "-status", "pending", "-after", "EXP-42"); !strings.Contains(next, "EXP-43") {
		t.Fatalf("second page = %q", next)
	}
	run("cancel", "EXP-42")
	if pruned := run("prune", time.Now().Add(time.Minute).UTC().Format(time.RFC3339), "1"); pruned != "Pruned 1 runs\n" {
		t.Fatalf("prune output = %q", pruned)
	}
	require(t, execute(ctx, []string{"start", "EXP-42"}, &output, logger), workflow.ErrPurged)
	require(t, execute(ctx, []string{"prune", time.Now().UTC().Format(time.RFC3339), "0"}, &output, logger), workflow.ErrInvalid)
	require(t, execute(ctx, []string{"list", "extra"}, &output, logger), workflow.ErrInvalid)

	store, closeStore, err := databaseFromEnv().open(ctx, false)
	require(t, err, nil)
	t.Cleanup(func() { require(t, closeStore(), nil) })
	for _, fixture := range []workflow.Record{
		{ID: "future", Revision: 2, State: []byte(`{"version":99}`)},
		{ID: "old", Revision: 2, State: []byte(`{"version":1,"definition":"test","status":"completed"}`)},
	} {
		seedFinishedRun(t, store, fixture, time.Unix(100, 123).UTC())
	}
	cutoff := time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
	first := run("prune", cutoff, "1")
	_, cursor, ok := strings.Cut(strings.TrimSpace(first), "Next cursor ")
	if !ok || !strings.Contains(first, `Skipped "future"`) || !strings.HasPrefix(first, "Pruned 0 runs\n") {
		t.Fatalf("first retention page = %q", first)
	}
	if last := run("prune", cutoff, "1", cursor); last != "Pruned 1 runs\n" {
		t.Fatalf("last retention page = %q", last)
	}
	require(t, execute(ctx, []string{"prune", cutoff, "1", "invalid"}, &output, logger), workflow.ErrInvalid)
}

// TestWorkerMetrics verifies that overdue runs and admission failures feed bounded counters.
func TestWorkerMetrics(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)
	metrics := new(expvar.Map).Init()
	recordWorkerEvent(metrics, logger, workflow.WorkerEvent{Operation: "poll", Due: 3})
	recordWorkerEvent(metrics, logger, workflow.WorkerEvent{Operation: "skip", RunID: "missing", Err: workflow.ErrDefinition})
	recordWorkerEvent(metrics, logger, workflow.WorkerEvent{Operation: "advance", RunID: "overdue", Err: workflow.ErrLeaseLost, Lag: 2 * time.Second})
	for name, value := range map[string]string{"due_candidates": "3", "skipped_runs": "1", "missing_definitions": "1", "lease_losses": "1", "admission_lag_ms": "2000", "admission_over_one_second": "1"} {
		if got := metrics.Get(name); got == nil || got.String() != value {
			t.Errorf("%s = %v, want %s", name, got, value)
		}
	}
	if !strings.Contains(output.String(), `run="overdue"`) || strings.Contains(metrics.String(), `"overdue"`) {
		t.Fatalf("log = %q, metrics = %s", output.String(), metrics)
	}
}
