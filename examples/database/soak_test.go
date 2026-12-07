package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/workflow"
)

const soakApproval = workflow.Definition[string, []string]("expense.soak.v1")
const soakRelease = workflow.Signal[bool]("release for review")
const soakTimer = "review grace period"
const soakRetry = "export expense"
const soakWorkers = 8

// TestWorkflowSoak compares sustained approvals through the database worker and Redis delivery.
func TestWorkflowSoak(t *testing.T) {
	value := os.Getenv("WORKFLOW_SOAK_DURATION")
	if value == "" {
		t.Skip("run make test-soak for the local sustained workload")
	}
	duration, err := time.ParseDuration(value)
	require(t, err, nil)
	if duration < 4*time.Second {
		t.Fatal("WORKFLOW_SOAK_DURATION must allow at least four seconds for the worker restart")
	}
	if os.Getenv("WORKFLOW_TEST_POSTGRES_DSN") == "" || os.Getenv("WORKFLOW_TEST_REDIS_CONTAINER") == "" {
		t.Fatal("run make test-soak to start the disposable PostgreSQL and Redis fixtures")
	}
	for _, mode := range []string{"database", "redis"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), duration+90*time.Second)
			defer cancel()
			addr := ""
			if mode == "redis" {
				addr = redisAddress(t, ctx, os.Getenv("WORKFLOW_TEST_REDIS_CONTAINER"))
			}
			runWorkflowSoak(t, ctx, testDatabase(t, "postgres"), addr, duration)
		})
	}
}

type soakWake struct {
	kind string
	at   time.Time
}

type soakEvents struct {
	mu       sync.Mutex
	release  chan string
	terminal chan struct{}
	due      map[string]soakWake
	lags     map[string][]time.Duration
	complete int
	failed   string
}

// observe pairs each parked deadline with its next committed claim in either transport.
func (s *soakEvents) observe(t *testing.T, event workflow.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := event.Run.ID
	switch event.Run.Status {
	case workflow.Waiting:
		switch event.Run.WaitingFor {
		case soakTimer, soakRetry:
			s.due[id] = soakWake{event.Run.WaitingFor, event.Run.DueAt}
		case string(soakRelease):
			select {
			case s.release <- id:
			default:
				t.Error("soak signal backlog exceeded its buffer")
			}
		}
	case workflow.Running:
		if wake, ok := s.due[id]; ok && event.Previous == workflow.Waiting {
			s.lags[wake.kind] = append(s.lags[wake.kind], event.At.Sub(wake.at))
			delete(s.due, id)
		}
	case workflow.Completed:
		s.complete++
	case workflow.Failed:
		s.failed = fmt.Sprintf("%s: %s", id, event.Run.Failure)
	}
	if event.Run.Status == workflow.Completed || event.Run.Status == workflow.Failed {
		select {
		case s.terminal <- struct{}{}:
		default:
		}
	}
}

// receivedSignal marks signal submission before a worker can claim its wake-up.
func (s *soakEvents) receivedSignal(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.due[id] = soakWake{string(soakRelease), time.Now()}
}

// progress lets the producer monitor outstanding and failed runs while workers are active.
func (s *soakEvents) progress() (int, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.complete, s.failed
}

// runWorkflowSoak keeps arrivals active through a worker replacement and reconciles durable results.
func runWorkflowSoak(t *testing.T, ctx context.Context, db database, redis string, duration time.Duration) {
	t.Helper()
	producer, store := openPilotEngine(t, ctx, db.dsn, true)
	require(t, producer.RegisterMessages(string(soakApproval), reviews.Schema(), soakRelease.Schema()), nil)
	seedPilotHistory(t, ctx, store)
	ledger, address := openPilotLedger(t, ctx)
	actions := pilotActions(address, "")
	export := actions.export
	actions.export = func(ctx context.Context, expense string) error {
		if err := export(ctx, expense); err != nil {
			return err
		}
		step, _ := workflow.CurrentStep(ctx)
		if strings.HasSuffix(expense, "0") && step.Attempt == 1 {
			return errors.New("simulate a lost export acknowledgement")
		}
		return nil
	}

	events := &soakEvents{
		release:  make(chan string, 1024),
		terminal: make(chan struct{}, 1),
		due:      make(map[string]soakWake),
		lags:     make(map[string][]time.Duration),
	}
	sizePool, err := sql.Open("pgx", db.dsn)
	require(t, err, nil)
	t.Cleanup(func() { require(t, sizePool.Close(), nil) })
	initialBytes := workflowSoakBytes(t, ctx, sizePool)
	stop := startSoakWorker(t, ctx, db, redis, actions, events)

	submissions := time.NewTicker(100 * time.Millisecond)
	defer submissions.Stop()
	arrivals := submissions.C
	var scheduler *time.Ticker
	var scans <-chan time.Time
	var dispatch func(context.Context, int) error
	if redis != "" {
		dispatch = redisScheduler(t, redis, producer).DispatchDue
		scheduler = time.NewTicker(25 * time.Millisecond)
		defer scheduler.Stop()
		scans = scheduler.C
	}
	report := time.NewTicker(time.Minute)
	defer report.Stop()
	started := time.Now()
	finish := time.NewTimer(duration)
	defer finish.Stop()
	restart := time.NewTimer(duration / 2)
	defer restart.Stop()
	var resume <-chan time.Time
	var drainStarted time.Time
	replaced := false
	sent, peak := 0, 0
	t.Logf("started %s of approvals at up to 10 runs/s with %d retained runs", duration, pilotRetained)
	for {
		completed, failed := events.progress()
		if failed != "" {
			t.Fatalf("workflow failed during soak: %s", failed)
		}
		peak = max(peak, sent-completed)
		if !drainStarted.IsZero() && completed == sent {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("completed %d of %d runs: %v", completed, sent, ctx.Err())
		case <-arrivals:
			id := fmt.Sprintf("expense-soak-%06d", sent)
			_, err := soakApproval.Start(ctx, producer, id, id)
			require(t, err, nil)
			sendPilotReviews(t, ctx, producer, id)
			sent++
		case id := <-events.release:
			events.receivedSignal(id)
			require(t, soakRelease.Send(ctx, producer, id, true), nil)
		case <-events.terminal:
		case <-scans:
			require(t, dispatch(ctx, 64), nil)
		case <-restart.C:
			stop()
			// Leave a short gap with producers still submitting after the worker drains.
			resume = time.After(time.Second)
		case <-resume:
			stop = startSoakWorker(t, ctx, db, redis, actions, events)
			resume = nil
			replaced = true
			t.Logf("replacement worker started at %s with %d outstanding runs", time.Since(started).Round(time.Millisecond), sent-completed)
		case <-finish.C:
			arrivals = nil
			drainStarted = time.Now()
		case <-report.C:
			t.Logf("elapsed=%s started=%d completed=%d outstanding=%d",
				time.Since(started).Round(time.Second), sent, completed, sent-completed)
		}
	}
	drain := time.Since(drainStarted)
	stop()
	if sent == 0 || !replaced {
		t.Fatal("soak did not submit work and complete its worker replacement")
	}
	verifySoakResults(t, ctx, producer, ledger, sent)
	growth := workflowSoakBytes(t, ctx, sizePool) - initialBytes
	t.Logf("load=%s runs=%d rate=%.2f/s peak_outstanding=%d drain=%s table_growth_bytes=%d missing=0 duplicate_effects=0",
		drainStarted.Sub(started).Round(time.Millisecond), sent, float64(sent)/drainStarted.Sub(started).Seconds(), peak, drain.Round(time.Millisecond), growth)
	for _, kind := range []string{soakTimer, string(soakRelease), soakRetry} {
		lags := events.lags[kind]
		want := sent
		if kind == soakRetry {
			want = (sent + 9) / 10
		}
		if len(lags) != want {
			t.Fatalf("%s observed %d resumptions, want %d", kind, len(lags), want)
		}
		slices.Sort(lags)
		t.Logf("wake=%q samples=%d p95=%s p99=%s", kind, len(lags), lags[(len(lags)*95+99)/100-1].Round(time.Millisecond), lags[(len(lags)*99+99)/100-1].Round(time.Millisecond))
	}
}

// startSoakWorker gives the replacement its own engine and database pool.
func startSoakWorker(t *testing.T, ctx context.Context, db database, redis string, actions approval, events *soakEvents) func() {
	t.Helper()
	engine, _ := openPilotEngine(t, ctx, db.dsn, false)
	require(t, soakApproval.Register(engine, func(run *workflow.Run, id string) ([]string, error) {
		if err := run.Sleep(soakTimer, 250*time.Millisecond); err != nil {
			return nil, err
		}
		if _, err := soakRelease.Await(run); err != nil {
			return nil, err
		}
		return actions.run(run, id)
	}), nil)
	engine.SetObserver(func(_ context.Context, event workflow.Event) { events.observe(t, event) })
	if redis == "" {
		return startPilotWorker(t, ctx, engine, soakWorkers, func(event workflow.WorkerEvent) {
			if event.Err != nil && !errors.Is(event.Err, context.Canceled) {
				t.Errorf("%s %s: %v", event.Operation, event.RunID, event.Err)
			}
		})
	}
	transport := startRedisWorker(t, ctx, redis, engine, queue.WithWorkers(soakWorkers))
	stop := sync.OnceFunc(func() { stopTransport(t, transport) })
	t.Cleanup(stop)
	return stop
}

// workflowSoakBytes measures the workflow table, TOAST data, and indexes in the fixture schema.
func workflowSoakBytes(t *testing.T, ctx context.Context, pool *sql.DB) int64 {
	t.Helper()
	var bytes int64
	require(t, pool.QueryRowContext(ctx, "SELECT pg_total_relation_size('workflow_runs')").Scan(&bytes), nil)
	return bytes
}

// verifySoakResults checks every approval and detects changed idempotency keys or missing attempts.
func verifySoakResults(t *testing.T, ctx context.Context, producer *workflow.Engine, ledger *sql.DB, sent int) {
	t.Helper()
	rows, err := ledger.QueryContext(ctx, "SELECT expense, action, attempts FROM effects")
	require(t, err, nil)
	defer rows.Close()
	effects := make(map[[2]string]int, sent*2)
	for rows.Next() {
		var key [2]string
		var attempts int
		require(t, rows.Scan(&key[0], &key[1], &attempts), nil)
		if _, duplicate := effects[key]; duplicate {
			t.Fatalf("duplicate effect for %s %s", key[0], key[1])
		}
		effects[key] = attempts
	}
	require(t, rows.Err(), nil)
	if len(effects) != sent*2 {
		t.Fatalf("found %d effects for %d approvals, want %d effects", len(effects), sent, sent*2)
	}
	for i := range sent {
		id := fmt.Sprintf("expense-soak-%06d", i)
		requirePilotResult(t, ctx, producer, soakApproval, id)
		exports := 1
		if i%10 == 0 {
			exports = 2
		}
		if effects[[2]string{id, "notify"}] != 1 || effects[[2]string{id, "export"}] != exports {
			t.Fatalf("%s has unexpected notification or export attempts", id)
		}
	}
}
