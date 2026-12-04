package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

const pilotLease = 5 * time.Second
const pilotCrashID = "expense-crash"
const pilotWaitingID = "expense-waiting"
const pilotNewID = "expense-new"
const nextApproval = workflow.Definition[string, []string]("expense.reviews.v3")

// TestPostgresApprovalPilot rehearses a rolling deployment and a write-after-crash recovery on a promoted standby.
func TestPostgresApprovalPilot(t *testing.T) {
	primary, standby := os.Getenv("WORKFLOW_PILOT_PRIMARY"), os.Getenv("WORKFLOW_PILOT_STANDBY")
	if primary == "" || standby == "" {
		t.Skip("run make test-pilot for the disposable PostgreSQL cluster")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	primaryDSN, standbyDSN := os.Getenv("WORKFLOW_PILOT_PRIMARY_DSN"), os.Getenv("WORKFLOW_PILOT_STANDBY_DSN")
	ledger, address := openPilotLedger(t, ctx)
	producer, store := openPilotEngine(t, ctx, primaryDSN, true)
	seedPilotHistory(t, ctx, store)

	original, _ := openPilotEngine(t, ctx, primaryDSN, false)
	require(t, expenseApproval.Register(original, pilotActions(address, "").run), nil)
	exercisePilotLoad(t, ctx, producer, original)

	_, err := expenseApproval.Start(ctx, producer, pilotWaitingID, pilotWaitingID)
	require(t, err, nil)
	stopOriginal := startPilotWorker(t, ctx, original, nil)
	awaitRun(t, ctx, producer, pilotWaitingID, workflow.Waiting, "first review")
	stopOriginal()

	_, err = expenseApproval.Start(ctx, producer, pilotCrashID, pilotCrashID)
	require(t, err, nil)
	sendPilotReviews(t, ctx, producer, pilotCrashID)
	crashPilotWorker(t, ctx, primaryDSN, address)
	view, err := producer.InspectRun(ctx, pilotCrashID)
	require(t, err, nil)
	if view.Run.Status != workflow.Running || len(view.Checkpoints) != 1 ||
		view.Checkpoints[0].Name != "request reviews" || view.Checkpoints[0].Status != workflow.CheckpointPending {
		t.Fatalf("callback checkpoint committed before the worker was killed: %+v", view)
	}
	requirePilotEffect(t, ctx, ledger, pilotCrashID, "notify", 1)

	failover := time.Now()
	output, err := exec.CommandContext(ctx, "docker", "kill", primary).CombinedOutput()
	if err != nil {
		t.Fatalf("stop fixture primary: %v: %s", err, output)
	}
	dockerSQL(t, ctx, nil, standby, "pg_ctl", "-D", "/tmp/workflow-standby", "promote", "-w", "-t", "15")
	replacementProducer, _ := openPilotEngine(t, ctx, standbyDSN, false)
	awaitRun(t, ctx, replacementProducer, pilotWaitingID, workflow.Waiting, "first review")
	// Keep the prior definition registered while the new version admits new work.
	replacement, _ := openPilotEngine(t, ctx, standbyDSN, false)
	actions := pilotActions(address, "")
	require(t, expenseApproval.Register(replacement, actions.run), nil)
	require(t, nextApproval.Register(replacement, func(run *workflow.Run, id string) ([]string, error) {
		if err := run.Do("apply updated review policy", func(context.Context) error { return nil }); err != nil {
			return nil, err
		}
		return actions.run(run, id)
	}), nil)
	require(t, replacement.CheckReplay(ctx, pilotWaitingID), nil)
	_, err = nextApproval.Start(ctx, replacementProducer, pilotNewID, pilotNewID)
	require(t, err, nil)
	sendPilotReviews(t, ctx, replacementProducer, pilotNewID)
	sendPilotReviews(t, ctx, replacementProducer, pilotWaitingID)
	startPilotWorker(t, ctx, replacement, func(event workflow.WorkerEvent) {
		if event.Err != nil && !errors.Is(event.Err, context.Canceled) {
			t.Errorf("replacement %s %s: %v", event.Operation, event.RunID, event.Err)
		}
	})

	awaitRunWithin(t, ctx, replacementProducer, pilotCrashID, workflow.Completed, "", 3*pilotLease)
	t.Logf("interrupted approval recovered in %s after PostgreSQL failover", time.Since(failover).Round(time.Millisecond))
	for _, item := range []struct {
		id         string
		definition workflow.Definition[string, []string]
		notices    int
	}{{pilotCrashID, expenseApproval, 2}, {pilotWaitingID, expenseApproval, 1}, {pilotNewID, nextApproval, 1}} {
		awaitRun(t, ctx, replacementProducer, item.id, workflow.Completed, "")
		requirePilotResult(t, ctx, replacementProducer, item.definition, item.id)
		requirePilotEffect(t, ctx, ledger, item.id, "notify", item.notices)
		requirePilotEffect(t, ctx, ledger, item.id, "export", 1)
	}
	for i := range pilotRunCount {
		requirePilotResult(t, ctx, replacementProducer, expenseApproval, fmt.Sprintf("expense-load-%03d", i))
	}
}

// openPilotEngine gives each simulated application process its own database pool.
func openPilotEngine(t *testing.T, ctx context.Context, dsn string, migrate bool) (*workflow.Engine, workflow.Store) {
	t.Helper()
	store, closeStore, err := (database{"postgres", dsn}).open(ctx, migrate)
	require(t, err, nil)
	t.Cleanup(func() { require(t, closeStore(), nil) })
	engine, err := workflow.New(store, workflow.Config{Lease: pilotLease})
	require(t, err, nil)
	return engine, store
}

const pilotRetained = 1024
const pilotRunCount = 64

// seedPilotHistory represents a store retaining completed approvals before the new traffic arrives.
func seedPilotHistory(t *testing.T, ctx context.Context, store workflow.Store) {
	t.Helper()
	payload := strings.Repeat("x", 8*1024)
	for i := range pilotRetained {
		record := workflow.Record{
			ID: fmt.Sprintf("expense-history-%04d", i), Revision: 1,
			State: fmt.Appendf(nil, `{"version":6,"definition":%q,"status":"completed","input":%q,"result":["Priya","Alex"],"guarded":true}`, approvalDefinition, payload),
		}
		inserted, err := store.Create(ctx, record)
		require(t, err, nil)
		if !inserted {
			t.Fatalf("could not seed %s", record.ID)
		}
	}
}

// exercisePilotLoad measures admission with mixed HTTP latencies and retained history.
func exercisePilotLoad(t *testing.T, ctx context.Context, producer, worker *workflow.Engine) {
	t.Helper()
	completed := make(chan string, pilotRunCount)
	worker.SetObserver(func(_ context.Context, event workflow.Event) {
		if event.Run.Status == workflow.Completed {
			completed <- event.Run.ID
		}
	})
	var lags []time.Duration
	stop := startPilotWorker(t, ctx, worker, func(event workflow.WorkerEvent) {
		if event.Operation == "advance" {
			lags = append(lags, event.Lag)
		}
		if event.Err != nil && !errors.Is(event.Err, context.Canceled) {
			t.Errorf("load %s %s: %v", event.Operation, event.RunID, event.Err)
		}
	})
	started := time.Now()
	for i := range pilotRunCount {
		id := fmt.Sprintf("expense-load-%03d", i)
		_, err := expenseApproval.Start(ctx, producer, id, id)
		require(t, err, nil)
		sendPilotReviews(t, ctx, producer, id)
	}
	for range pilotRunCount {
		select {
		case id := <-completed:
			requirePilotResult(t, ctx, producer, expenseApproval, id)
		case <-ctx.Done():
			t.Fatal("load exceeded the pilot deadline")
		}
	}
	stop()
	worker.SetObserver(nil)
	if len(lags) < pilotRunCount {
		t.Fatalf("captured %d advances for %d runs", len(lags), pilotRunCount)
	}
	slices.Sort(lags)
	t.Logf("%d approvals with %d retained runs, eight slots and 20 to 180 ms HTTP calls completed in %s. P95 admission lag %s.",
		pilotRunCount, pilotRetained, time.Since(started).Round(time.Millisecond), lags[(len(lags)-1)*95/100].Round(time.Millisecond))
}

// startPilotWorker runs a normal worker and lets each phase drain before switching databases.
func startPilotWorker(t *testing.T, ctx context.Context, engine *workflow.Engine, observe func(workflow.WorkerEvent)) func() {
	t.Helper()
	worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{Concurrency: 8, PollMin: 10 * time.Millisecond, PollMax: 100 * time.Millisecond, Observe: observe})
	require(t, err, nil)
	work, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(work) }()
	stop := sync.OnceFunc(func() {
		cancel()
		require(t, <-done, nil)
	})
	t.Cleanup(stop)
	return stop
}

// crashPilotWorker kills the child after the external service acknowledges its write.
func crashPilotWorker(t *testing.T, ctx context.Context, dsn, address string) {
	t.Helper()
	marker := filepath.Join(t.TempDir(), "acknowledged")
	self, err := os.Executable()
	require(t, err, nil)
	process := exec.CommandContext(ctx, self, "-test.run=^TestPostgresPilotWorkerProcess$")
	process.Env = append(os.Environ(), "WORKFLOW_PILOT_CHILD_DSN="+dsn, "WORKFLOW_PILOT_LEDGER="+address, "WORKFLOW_PILOT_MARKER="+marker)
	var log strings.Builder
	process.Stdout, process.Stderr = &log, &log
	require(t, process.Start(), nil)
	exited := make(chan error, 1)
	go func() { exited <- process.Wait() }()
	wait := sync.OnceValue(func() error {
		_ = process.Process.Kill()
		return <-exited
	})
	defer wait()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case <-deadline.C:
			t.Fatalf("worker did not acknowledge the external write: %v: %s", wait(), log.String())
		case <-ticker.C:
		}
	}
	if err := wait(); err == nil || !strings.Contains(err.Error(), "killed") {
		t.Fatalf("worker exit = %v: %s", err, log.String())
	}
}

// TestPostgresPilotWorkerProcess runs the approval worker whose notification is interrupted.
func TestPostgresPilotWorkerProcess(t *testing.T) {
	dsn := os.Getenv("WORKFLOW_PILOT_CHILD_DSN")
	if dsn == "" {
		return
	}
	engine, _ := openPilotEngine(t, t.Context(), dsn, false)
	actions := pilotActions(os.Getenv("WORKFLOW_PILOT_LEDGER"), os.Getenv("WORKFLOW_PILOT_MARKER"))
	require(t, expenseApproval.Register(engine, actions.run), nil)
	worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{})
	require(t, err, nil)
	require(t, worker.Run(t.Context()), nil)
}

// pilotActions makes real HTTP calls and exposes a boundary after the remote acknowledgement.
func pilotActions(address, marker string) approval {
	call := func(ctx context.Context, expense, action string) error {
		step, _ := workflow.CurrentStep(ctx)
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, address+"/"+action+"?expense="+url.QueryEscape(expense), nil)
		if err != nil {
			return err
		}
		request.Header.Set("Idempotency-Key", step.Key)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			return fmt.Errorf("ledger returned %d", response.StatusCode)
		}
		if marker != "" && expense == pilotCrashID && action == "notify" {
			if err := os.WriteFile(marker, []byte("acknowledged"), 0o600); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	return approval{
		notify: func(ctx context.Context, id string) error { return call(ctx, id, "notify") },
		export: func(ctx context.Context, id string) error { return call(ctx, id, "export") },
	}
}

// openPilotLedger stores one durable effect per idempotency key outside the Workflow database.
func openPilotLedger(t *testing.T, ctx context.Context) (*sql.DB, string) {
	t.Helper()
	ledger, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "ledger.db"))
	require(t, err, nil)
	ledger.SetMaxOpenConns(1)
	t.Cleanup(func() { require(t, ledger.Close(), nil) })
	_, err = ledger.ExecContext(ctx, "CREATE TABLE effects (key TEXT PRIMARY KEY, expense TEXT, action TEXT, attempts INTEGER NOT NULL)")
	require(t, err, nil)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, expense := r.Header.Get("Idempotency-Key"), r.URL.Query().Get("expense")
		if key == "" || expense == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		latency := []time.Duration{20 * time.Millisecond, 70 * time.Millisecond, 180 * time.Millisecond}[int(expense[len(expense)-1])%3]
		select {
		case <-r.Context().Done():
			return
		case <-time.After(latency):
		}
		_, err := ledger.ExecContext(r.Context(), `INSERT INTO effects VALUES (?, ?, ?, 1)
			ON CONFLICT(key) DO UPDATE SET attempts = attempts + 1`, key, expense, r.URL.Path[1:])
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return ledger, server.URL
}

// sendPilotReviews uses stable message identities so the same submission can be reconciled.
func sendPilotReviews(t *testing.T, ctx context.Context, engine *workflow.Engine, id string) {
	t.Helper()
	require(t, reviews.Send(ctx, engine, id, "first", "Priya"), nil)
	require(t, reviews.Send(ctx, engine, id, "second", "Alex"), nil)
}

// requirePilotResult checks both durable review decisions in order.
func requirePilotResult(t *testing.T, ctx context.Context, engine *workflow.Engine, definition workflow.Definition[string, []string], id string) {
	t.Helper()
	result, err := definition.Result(ctx, engine, id)
	require(t, err, nil)
	if !slices.Equal(result, []string{"Priya", "Alex"}) {
		t.Fatalf("%s result = %v", id, result)
	}
}

// requirePilotEffect detects duplicate effects even if a replacement worker changes the key.
func requirePilotEffect(t *testing.T, ctx context.Context, ledger *sql.DB, expense, action string, wantAttempts int) {
	t.Helper()
	var effects, attempts int
	err := ledger.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(attempts), 0) FROM effects WHERE expense = ? AND action = ?", expense, action).Scan(&effects, &attempts)
	require(t, err, nil)
	if effects != 1 || attempts != wantAttempts {
		t.Fatalf("%s %s recorded %d effects and %d attempts, want one effect and %d attempts", expense, action, effects, attempts, wantAttempts)
	}
}
