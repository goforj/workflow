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
	"github.com/goforj/workflow/examples/intake"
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
	replica, _ := openPilotEngine(t, ctx, primaryDSN, false)
	for _, worker := range []*workflow.Engine{original, replica} {
		require(t, expenseApproval.Register(worker, pilotActions(address, "").run), nil)
	}
	exercisePilotLoad(t, ctx, producer, original, replica)

	_, err := expenseApproval.Start(ctx, producer, pilotWaitingID, pilotWaitingID)
	require(t, err, nil)
	stopOriginal := startPilotWorker(t, ctx, original, 4, nil)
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
	startPilotWorker(t, ctx, replacement, 4, func(event workflow.WorkerEvent) {
		if event.Err != nil && !errors.Is(event.Err, context.Canceled) {
			t.Errorf("replacement %s %s: %v", event.Operation, event.RunID, event.Err)
		}
	})

	recoveryLimit := pilotTarget(t, "WORKFLOW_PILOT_RECOVERY_LIMIT", 3*pilotLease)
	awaitRunWithin(t, ctx, replacementProducer, pilotCrashID, workflow.Completed, "", recoveryLimit)
	recovery := time.Since(failover)
	if recovery > recoveryLimit {
		t.Fatalf("recovery took %s after failover, target %s", recovery, recoveryLimit)
	}
	t.Logf("interrupted approval recovered in %s after PostgreSQL failover (target %s)", recovery.Round(time.Millisecond), recoveryLimit)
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

// exercisePilotLoad measures admission after authenticated intake with independent worker pools.
func exercisePilotLoad(t *testing.T, ctx context.Context, producer *workflow.Engine, replicas ...*workflow.Engine) {
	t.Helper()
	app, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "intake.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, app.Close(), nil) })
	_, err = app.ExecContext(ctx, intake.Schema)
	require(t, err, nil)
	const token = "workflow-pilot-intake"
	server := httptest.NewServer(intake.Handler(app, token))
	t.Cleanup(server.Close)
	postPilotExpense(t, ctx, server, "unauthorized", "", http.StatusUnauthorized)

	completed := make(chan string, pilotRunCount)
	var mu sync.Mutex
	submitted := make(map[string]time.Time, pilotRunCount)
	var lags []time.Duration
	onCommit := func(_ context.Context, event workflow.Event) {
		switch {
		case event.Run.Status == workflow.Running && event.Previous == workflow.Pending:
			mu.Lock()
			lags = append(lags, event.At.Sub(submitted[event.Run.ID]))
			mu.Unlock()
		case event.Run.Status == workflow.Completed:
			completed <- event.Run.ID
		}
	}
	onWorker := func(event workflow.WorkerEvent) {
		if event.Err != nil && !errors.Is(event.Err, context.Canceled) {
			t.Errorf("load %s %s: %v", event.Operation, event.RunID, event.Err)
		}
	}
	var stops []func()
	for _, worker := range replicas {
		worker.SetObserver(onCommit)
		stops = append(stops, startPilotWorker(t, ctx, worker, 4, onWorker))
	}
	started := time.Now()
	for i := range pilotRunCount {
		postPilotExpense(t, ctx, server, fmt.Sprintf("expense-load-%03d", i), token, http.StatusAccepted)
	}
	// Resubmitting the same request keeps its single durable outbox entry.
	postPilotExpense(t, ctx, server, "expense-load-000", token, http.StatusAccepted)
	start := func(ctx context.Context, expense intake.Expense) error {
		mu.Lock()
		submitted[expense.ID] = time.Now()
		mu.Unlock()
		if _, err := expenseApproval.Start(ctx, producer, expense.ID, expense.ID); err != nil {
			return err
		}
		if err := reviews.Send(ctx, producer, expense.ID, "first", "Priya"); err != nil {
			return err
		}
		return reviews.Send(ctx, producer, expense.ID, "second", "Alex")
	}
	for range pilotRunCount {
		delivered, err := intake.Relay(ctx, app, start)
		require(t, err, nil)
		if !delivered {
			t.Fatal("intake entry was not delivered")
		}
	}
	delivered, err := intake.Relay(ctx, app, start)
	require(t, err, nil)
	if delivered {
		t.Fatal("intake submitted an extra approval")
	}
	for range pilotRunCount {
		select {
		case id := <-completed:
			requirePilotResult(t, ctx, producer, expenseApproval, id)
		case <-ctx.Done():
			t.Fatal("load exceeded the pilot deadline")
		}
	}
	for i, stop := range stops {
		stop()
		replicas[i].SetObserver(nil)
	}
	if len(lags) != pilotRunCount {
		t.Fatalf("captured %d first admissions for %d runs", len(lags), pilotRunCount)
	}
	slices.Sort(lags)
	p95 := lags[(len(lags)-1)*95/100]
	limit := pilotTarget(t, "WORKFLOW_PILOT_ADMISSION_LIMIT", 5*time.Second)
	if p95 > limit {
		t.Fatalf("p95 admission lag %s exceeded target %s", p95, limit)
	}
	t.Logf("%d authenticated approvals with %d retained runs and %d worker pools completed in %s. P95 admission lag %s (target %s).",
		pilotRunCount, pilotRetained, len(replicas), time.Since(started).Round(time.Millisecond), p95.Round(time.Millisecond), limit)
}

// pilotTarget uses explicit acceptance limits for the disposable environment.
func pilotTarget(t *testing.T, name string, fallback time.Duration) time.Duration {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	limit, err := time.ParseDuration(value)
	if err != nil || limit <= 0 {
		t.Fatalf("%s must be a positive duration", name)
	}
	return limit
}

// postPilotExpense submits a fixture through the same authenticated endpoint used by the intake example.
func postPilotExpense(t *testing.T, ctx context.Context, server *httptest.Server, id, token string, want int) {
	t.Helper()
	body := strings.NewReader(fmt.Sprintf(`{"id":%q,"amount_cents":8290}`, id))
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, body)
	require(t, err, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := server.Client().Do(request)
	require(t, err, nil)
	require(t, response.Body.Close(), nil)
	if response.StatusCode != want {
		t.Fatalf("intake %s returned %d, want %d", id, response.StatusCode, want)
	}
}

// startPilotWorker runs a normal worker and lets each phase drain before switching databases.
func startPilotWorker(t *testing.T, ctx context.Context, engine *workflow.Engine, slots int, observe func(workflow.WorkerEvent)) func() {
	t.Helper()
	worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{Concurrency: slots, PollMin: 10 * time.Millisecond, PollMax: 100 * time.Millisecond, Observe: observe})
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
