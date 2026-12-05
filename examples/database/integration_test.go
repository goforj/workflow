package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"io"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/goforj/queue"
	"github.com/goforj/workflow"
	"github.com/goforj/workflow/adapter/queue"
)

var databases = []string{"sqlite", "postgres", "mysql"}

// TestDatabaseWorkerReplacement starts and stops the real worker command against every backend.
func TestDatabaseWorkerReplacement(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			db := testDatabase(t, driver)
			t.Setenv("WORKFLOW_SQL_DRIVER", db.name)
			t.Setenv("WORKFLOW_SQL_DSN", db.dsn)
			const id = "EXP-42"
			var result bytes.Buffer
			logger := log.New(io.Discard, "", 0)
			command := func(args ...string) {
				t.Helper()
				require(t, execute(ctx, args, &result, logger), nil)
			}
			command("start", id)
			store, closeStore, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeStore(), nil) })
			reader, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)

			stop := startWorkerProcess(t, ctx)
			awaitRun(t, ctx, reader, id, workflow.Waiting, "first review")
			firstOutput := stop()
			command("review", id, "review-1", "Priya")
			command("review", id, "review-1", "Priya")

			stopReplacement := startWorkerProcess(t, ctx)
			awaitRun(t, ctx, reader, id, workflow.Waiting, "second review")
			command("review", id, "review-2", "Alex")
			awaitRun(t, ctx, reader, id, workflow.Completed, "")
			replacementOutput := stopReplacement()
			command("result", id)
			if firstOutput != "Requested reviews for EXP-42\n" || replacementOutput != "Exported EXP-42\n" || result.String() != "Approved by Priya, then Alex\n" {
				t.Fatalf("first worker: %q, replacement: %q, result: %q", firstOutput, replacementOutput, result.String())
			}
		})
	}
}

// TestDatabaseQueueRecovery runs the same definition through Queue with a lost job and an exhausted step.
func TestDatabaseQueueRecovery(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			base := time.Unix(100, 0).UTC()
			clock := workflow.Config{Clock: func() time.Time { return base }}
			notices, exports := 0, 0
			ledgerAvailable := false
			actions := approval{
				notify: func(context.Context, string) error { notices++; return nil },
				export: func(context.Context, string) error {
					exports++
					if !ledgerAvailable {
						return errors.New("ledger unavailable")
					}
					return nil
				},
			}
			producer := queueEngine(t, db, clock, actions, true)
			const id = "EXP-42"
			_, err := expenseApproval.Start(ctx, producer, id, id)
			require(t, err, nil)
			if !t.Run("original worker", func(t *testing.T) {
				_, adapter := queueWorker(t, queueEngine(t, db, clock, actions, false))
				require(t, adapter.DispatchDue(ctx, 1), nil)
				awaitRun(t, ctx, producer, id, workflow.Waiting, "first review")
			}) {
				return
			}
			require(t, reviews.Send(ctx, producer, id, "review-1", "Priya"), nil)
			require(t, reviews.Send(ctx, producer, id, "review-1", "Priya"), nil)

			transport, adapter := queueWorker(t, queueEngine(t, db, clock, actions, false))
			var withheld []queue.Job
			dropper, err := adapter.WithPublisher(func(_ context.Context, job queue.Job) error {
				withheld = append(withheld, job)
				return nil
			})
			require(t, err, nil)
			require(t, dropper.DispatchDue(ctx, 1), nil)
			if len(withheld) != 1 {
				t.Fatalf("withheld jobs = %d, want 1", len(withheld))
			}
			require(t, adapter.DispatchDue(ctx, 1), nil)
			pending, err := producer.Inspect(ctx, id)
			require(t, err, nil)
			if pending.WaitingFor != "first review" {
				t.Fatalf("replacement published before reservation expired: %+v", pending)
			}
			base = base.Add(queueadapter.DefaultRedeliveryDelay)
			require(t, adapter.DispatchDue(ctx, 1), nil)
			awaitRun(t, ctx, producer, id, workflow.Waiting, "second review")
			_, err = transport.WithContext(ctx).Dispatch(withheld[0])
			require(t, err, nil)
			require(t, reviews.Send(ctx, producer, id, "review-2", "Alex"), nil)
			require(t, adapter.DispatchDue(ctx, 1), nil)
			awaitRun(t, ctx, producer, id, workflow.Waiting, "export expense")
			base = base.Add(approvalRetryDelay)
			require(t, adapter.DispatchDue(ctx, 1), nil)
			failed, err := producer.InspectRevision(ctx, id)
			require(t, err, nil)
			exhausted := slices.ContainsFunc(failed.Checkpoints, func(step workflow.CheckpointSummary) bool {
				return step.Name == "export expense" && step.Status == workflow.CheckpointExhausted && step.FailedAttempts == 2
			})
			if failed.Run.Status != workflow.Failed || !exhausted {
				t.Fatalf("operator inspection did not show the exhausted step: %+v", failed)
			}
			var diagnostic bytes.Buffer
			require(t, diagnose(ctx, producer, id, &diagnostic), nil)
			if !strings.Contains(diagnostic.String(), "export expense exhausted attempts=2/2") {
				t.Fatalf("operator output = %q", diagnostic.String())
			}
			ledgerAvailable = true
			require(t, producer.RetryFailed(ctx, id, failed.Revision, "ledger-restored"), nil)
			require(t, adapter.DispatchDue(ctx, 1), nil)
			result, err := expenseApproval.Result(ctx, producer, id)
			require(t, err, nil)
			if !slices.Equal(result, []string{"Priya", "Alex"}) || notices != 1 || exports != 3 {
				t.Fatalf("result = %v, notifications = %d, attempts = %d", result, notices, exports)
			}
			removed, err := producer.Prune(ctx, base, 1)
			require(t, err, nil)
			if removed != 1 {
				t.Fatalf("pruned %d runs, want 1", removed)
			}
			_, err = expenseApproval.Result(ctx, producer, id)
			require(t, err, workflow.ErrPurged)
			_, err = expenseApproval.Start(ctx, producer, id, id)
			require(t, err, workflow.ErrPurged)
		})
	}
}

type claimRaceStore struct {
	workflow.Store
	beforeClaim func() error
}

// Update lets a producer commit a message after the worker loads the due revision.
func (s *claimRaceStore) Update(ctx context.Context, record workflow.Record) (bool, error) {
	if s.beforeClaim != nil {
		send := s.beforeClaim
		s.beforeClaim = nil
		if err := send(); err != nil {
			return false, err
		}
	}
	return s.Store.Update(ctx, record)
}

// TestDatabaseQueueClaimRace verifies a competing message needs no second dispatch.
func TestDatabaseQueueClaimRace(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			config := workflow.Config{}
			const id = "EXP-42"
			const approve = workflow.Definition[string, string]("approve.v1")
			const review = workflow.Inbox[string]("reviews.v1")

			producerStore, closeProducer, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeProducer(), nil) })
			producer, err := workflow.New(producerStore, config)
			require(t, err, nil)
			require(t, producer.RegisterMessages(string(approve), review.Schema()), nil)
			_, err = approve.Start(ctx, producer, id, id)
			require(t, err, nil)

			workerStore, closeWorker, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeWorker(), nil) })
			store := &claimRaceStore{Store: workerStore}
			worker, err := workflow.New(store, config)
			require(t, err, nil)
			calls := 0
			require(t, approve.Register(worker, func(run *workflow.Run, _ string) (string, error) {
				calls++
				return review.Next(run, "review")
			}), nil)

			transport, _ := queueWorker(t, worker)
			scheduler, err := queueadapter.New(producer, transport, "expense:advance")
			require(t, err, nil)
			var delivery queue.Job
			scheduler, err = scheduler.WithPublisher(func(ctx context.Context, job queue.Job) error {
				delivery = job
				store.beforeClaim = func() error { return review.Send(ctx, producer, id, "review-1", "approved") }
				_, err := transport.WithContext(ctx).Dispatch(job)
				return err
			})
			require(t, err, nil)
			require(t, scheduler.DispatchDue(ctx, 1), nil)
			result, err := approve.Result(ctx, producer, id)
			require(t, err, nil)
			_, err = transport.WithContext(ctx).Dispatch(delivery)
			require(t, err, nil)
			if result != "approved" || calls != 1 {
				t.Fatalf("result = %q, handler calls = %d", result, calls)
			}
		})
	}
}

// TestDatabaseQueueRoutesDefinitions verifies independent worker pools can share a store.
func TestDatabaseQueueRoutesDefinitions(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			config := workflow.Config{Clock: func() time.Time { return time.Unix(100, 0) }}
			openEngine := func(migrate bool) *workflow.Engine {
				t.Helper()
				store, closeStore, err := db.open(ctx, migrate)
				require(t, err, nil)
				t.Cleanup(func() { require(t, closeStore(), nil) })
				engine, err := workflow.New(store, config)
				require(t, err, nil)
				return engine
			}
			producer := openEngine(true)
			transport, err := queue.NewSync()
			require(t, err, nil)
			t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
			const shipping = workflow.Definition[string, string]("shipping.v1")
			const finance = workflow.Definition[string, string]("finance.v1")
			handler := func(_ *workflow.Run, input string) (string, error) { return input, nil }
			route := func(definition workflow.Definition[string, string], jobType string) *queueadapter.Adapter {
				t.Helper()
				worker := openEngine(false)
				require(t, definition.Register(worker, handler), nil)
				receiver, err := queueadapter.New(worker, transport, jobType)
				require(t, err, nil)
				receiver.Register()
				scheduler, err := queueadapter.New(producer, transport, jobType)
				require(t, err, nil)
				scheduler, err = scheduler.WithDefinitions(string(definition))
				require(t, err, nil)
				return scheduler
			}
			financeScheduler := route(finance, "finance:advance")
			shippingScheduler := route(shipping, "shipping:advance")
			shippingScheduler, err = shippingScheduler.WithScanLimit(10)
			require(t, err, nil)
			require(t, transport.StartWorkers(ctx), nil)
			_, err = shipping.Start(ctx, producer, "order-42", "shipped")
			require(t, err, nil)
			_, err = finance.Start(ctx, producer, "invoice-42", "paid")
			require(t, err, nil)
			for n := range 4 {
				_, err = finance.Start(ctx, producer, "invoice-50-"+strconv.Itoa(n), "paid")
				require(t, err, nil)
			}

			require(t, financeScheduler.DispatchDue(ctx, 1), nil)
			require(t, shippingScheduler.DispatchDue(ctx, 1), nil)
			delivery, err := shipping.Result(ctx, producer, "order-42")
			require(t, err, nil)
			payment, err := finance.Result(ctx, producer, "invoice-42")
			require(t, err, nil)
			if delivery != "shipped" || payment != "paid" {
				t.Fatalf("delivery = %q, payment = %q", delivery, payment)
			}
		})
	}
}

// TestPostgresWorkerPollDeadline proves a blocked SQL statement yields the worker's scan.
func TestPostgresWorkerPollDeadline(t *testing.T) {
	db := testDatabase(t, "postgres")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	store, closeStore, err := db.open(ctx, true)
	require(t, err, nil)
	t.Cleanup(func() { require(t, closeStore(), nil) })
	engine, err := workflow.New(store, workflow.Config{Lease: time.Second})
	require(t, err, nil)
	const approval = workflow.Definition[string, bool]("approval.v1")
	require(t, approval.Register(engine, func(*workflow.Run, string) (bool, error) { return true, nil }), nil)
	_, err = approval.Start(ctx, engine, "EXP-42", "EXP-42")
	require(t, err, nil)

	pool, err := sql.Open("pgx", db.dsn)
	require(t, err, nil)
	t.Cleanup(func() { require(t, pool.Close(), nil) })
	tx, err := pool.BeginTx(ctx, nil)
	require(t, err, nil)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "LOCK TABLE workflow_runs IN ACCESS EXCLUSIVE MODE")
	require(t, err, nil)

	timedOut := make(chan struct{}, 1)
	worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{Observe: func(event workflow.WorkerEvent) {
		if event.Operation == "poll" && errors.Is(event.Err, context.DeadlineExceeded) {
			select {
			case timedOut <- struct{}{}:
			default:
			}
		}
	}})
	require(t, err, nil)
	work, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(work) }()
	defer func() {
		stop()
		require(t, <-done, nil)
	}()
	select {
	case <-timedOut:
	case <-ctx.Done():
		t.Fatal("database scan failed to time out while the table was locked")
	}
	require(t, tx.Rollback(), nil)
	awaitRun(t, ctx, engine, "EXP-42", workflow.Completed, "")
}

// TestDatabaseCommandProcess enters execute in a replacement process from the tests above.
func TestDatabaseCommandProcess(t *testing.T) {
	if os.Getenv("WORKFLOW_DATABASE_WORKER_TEST") != "1" {
		return
	}
	argument := slices.Index(os.Args, "--")
	if argument < 0 {
		t.Fatal("worker command arguments are missing")
	}
	os.Args = append([]string{os.Args[0]}, os.Args[argument+1:]...)
	main()
	os.Exit(0)
}

// startWorkerProcess stops the real command with the same signal a local worker receives.
func startWorkerProcess(t *testing.T, ctx context.Context) func() string {
	t.Helper()
	self, err := os.Executable()
	require(t, err, nil)
	cmd := exec.CommandContext(ctx, self, "-test.run=^TestDatabaseCommandProcess$", "--", "work")
	cmd.Env = append(os.Environ(), "WORKFLOW_DATABASE_WORKER_TEST=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	require(t, cmd.Start(), nil)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	stopped := false
	stop := func() string {
		t.Helper()
		if !stopped {
			stopped = true
			signalErr := cmd.Process.Signal(os.Interrupt)
			if waitErr := <-done; waitErr != nil || signalErr != nil {
				t.Errorf("stop worker: %v, %v\n%s", signalErr, waitErr, stderr.String())
			}
		}
		return stdout.String()
	}
	t.Cleanup(func() { stop() })
	return stop
}

// awaitRun polls the persisted run rather than assuming a worker has made progress after a sleep.
func awaitRun(t *testing.T, ctx context.Context, engine *workflow.Engine, id string, status workflow.Status, checkpoint string) {
	t.Helper()
	awaitRunWithin(t, ctx, engine, id, status, checkpoint, 5*time.Second)
}

// awaitRunWithin lets a recovery test account for its worker lease before timing out.
func awaitRunWithin(t *testing.T, ctx context.Context, engine *workflow.Engine, id string, status workflow.Status, checkpoint string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	var last workflow.Snapshot
	for {
		run, err := engine.Inspect(ctx, id)
		if err == nil {
			last = run
			if run.Status == status && run.WaitingFor == checkpoint {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for run %q to reach %s at %q, last state %+v, error %v", id, status, checkpoint, last, err)
		case <-ticker.C:
		}
	}
}

// queueEngine constructs a separate producer or worker connection for the same database.
func queueEngine(t *testing.T, db database, clock workflow.Config, actions approval, migrate bool) *workflow.Engine {
	t.Helper()
	store, closeStore, err := db.open(t.Context(), migrate)
	require(t, err, nil)
	t.Cleanup(func() { require(t, closeStore(), nil) })
	engine, err := workflow.New(store, clock)
	require(t, err, nil)
	require(t, expenseApproval.Register(engine, actions.run), nil)
	return engine
}

// queueWorker delivers jobs through the adapter's registered Queue handler.
func queueWorker(t *testing.T, engine *workflow.Engine) (*queue.Queue, *queueadapter.Adapter) {
	t.Helper()
	transport, err := queue.NewSync()
	require(t, err, nil)
	adapter, err := queueadapter.New(engine, transport, "expense:advance")
	require(t, err, nil)
	adapter.Register()
	require(t, transport.StartWorkers(t.Context()), nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require(t, transport.Shutdown(ctx), nil)
	})
	return transport, adapter
}

// testDatabase gives every scenario its own file, schema, or database.
func testDatabase(t *testing.T, driver string) database {
	t.Helper()
	ctx := t.Context()
	if driver == "sqlite" {
		return database{driver, filepath.Join(t.TempDir(), "workflow.db")}
	}
	name := "workflow_example_" + strings.ToLower(rand.Text())
	if driver == "postgres" {
		dsn := os.Getenv("WORKFLOW_TEST_POSTGRES_DSN")
		if dsn == "" {
			t.Skip("run make test-sql for PostgreSQL")
		}
		u, err := url.Parse(dsn)
		require(t, err, nil)
		fixtureSchema(t, ctx, "pgx", dsn, "SCHEMA", name, " CASCADE")
		query := u.Query()
		query.Set("search_path", name)
		u.RawQuery = query.Encode()
		return database{driver, u.String()}
	}
	dsn := os.Getenv("WORKFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("run make test-sql for MySQL")
	}
	config, err := mysql.ParseDSN(dsn)
	require(t, err, nil)
	fixtureSchema(t, ctx, "mysql", dsn, "DATABASE", name, "")
	config.DBName = name
	return database{driver, config.FormatDSN()}
}

// fixtureSchema removes only the uniquely named schema created for this test.
func fixtureSchema(t *testing.T, ctx context.Context, driver, dsn, kind, name, suffix string) {
	t.Helper()
	pool, err := sql.Open(driver, dsn)
	require(t, err, nil)
	t.Cleanup(func() { require(t, pool.Close(), nil) })
	_, err = pool.ExecContext(ctx, "CREATE "+kind+" "+name)
	require(t, err, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := pool.ExecContext(ctx, "DROP "+kind+" "+name+suffix)
		require(t, err, nil)
	})
}

// require keeps errors tied to the workflow operation that produced them.
func require(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}
