package examples_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/workflow"
	"github.com/goforj/workflow/adapter/queue"
	"github.com/goforj/workflow/driver/sqlite"
)

// TestQueueRecoversSQLiteWorkflow exercises the adapter through the same database
// from separate producer and worker engines and across a worker replacement.
func TestQueueRecoversSQLiteWorkflow(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	now := time.Unix(100, 0).UTC()
	config := workflow.Config{Clock: func() time.Time { return now }}
	const runID = "expense-42"
	const definition = "expense.export.v1"
	const reviews = workflow.Inbox[string]("reviews")
	notices, exports := 0, 0
	ledgerAvailable := false
	handle := func(run *workflow.Run, _ int) ([]string, error) {
		if err := run.Do("request review", func(context.Context) error {
			notices++
			return nil
		}); err != nil {
			return nil, err
		}
		first, err := reviews.Next(run, "first review")
		if err != nil {
			return nil, err
		}
		second, err := reviews.Next(run, "second review")
		if err != nil {
			return nil, err
		}
		if err := run.Do("export expense", func(context.Context) error {
			exports++
			if !ledgerAvailable {
				return errors.New("ledger unavailable")
			}
			return nil
		}, workflow.WithRetry(2, time.Minute)); err != nil {
			return nil, err
		}
		return []string{first, second}, nil
	}

	producerStore, err := sqlite.Open(ctx, path)
	requireRecovery(t, err)
	t.Cleanup(func() { requireRecovery(t, producerStore.Close()) })
	producer, err := workflow.New(producerStore, config)
	requireRecovery(t, err)
	requireRecovery(t, workflow.RegisterResult(producer, definition, handle))

	// Close both the original queue and its database connection before replying.
	const jobType = "expenses:advance"
	if ok := t.Run("original worker", func(t *testing.T) {
		_, worker := startRecoveryWorker(t, path, jobType, config, definition, handle)
		requireRecovery(t, producer.Start(ctx, runID, definition, 42))
		requireRecovery(t, worker.DispatchDue(ctx, 1))
		state, err := producer.Inspect(ctx, runID)
		requireRecovery(t, err)
		if state.Status != workflow.Waiting || state.WaitingFor != "first review" || !state.DueAt.IsZero() {
			t.Fatalf("expected first review wait, got %+v", state)
		}
	}); !ok {
		return
	}

	requireRecovery(t, reviews.Send(ctx, producer, runID, "review-1", "Priya"))
	requireRecovery(t, reviews.Send(ctx, producer, runID, "review-1", "Priya"))
	requireRecovery(t, reviews.Send(ctx, producer, runID, "review-2", "Alex"))

	transport, worker := startRecoveryWorker(t, path, jobType, config, definition, handle)
	var missed queue.Job
	missedCount := 0
	dropping, err := worker.WithPublisher(func(_ context.Context, job queue.Job) error {
		missedCount++
		missed = job
		return nil
	})
	requireRecovery(t, err)
	requireRecovery(t, dropping.DispatchDue(ctx, 1))
	if missedCount != 1 {
		t.Fatalf("expected one missed publication, got %d", missedCount)
	}
	// The replacement must wait for the missed publication window to expire.
	requireRecovery(t, worker.DispatchDue(ctx, 1))
	if exports != 0 {
		t.Fatalf("republished a job before the redelivery delay: %d exports", exports)
	}
	now = now.Add(queueadapter.DefaultRedeliveryDelay)
	// Rediscover the due run, then deliver the late original job.
	requireRecovery(t, worker.DispatchDue(ctx, 1))
	_, err = transport.WithContext(ctx).Dispatch(missed)
	requireRecovery(t, err)
	waiting, err := producer.Inspect(ctx, runID)
	requireRecovery(t, err)
	if waiting.Status != workflow.Waiting || waiting.WaitingFor != "export expense" || exports != 1 {
		t.Fatalf("late delivery changed the retry wait: %+v, %d export attempts", waiting, exports)
	}

	now = now.Add(time.Minute)
	requireRecovery(t, worker.DispatchDue(ctx, 1))
	failed, err := producer.InspectRun(ctx, runID)
	requireRecovery(t, err)
	exhausted := slices.ContainsFunc(failed.Checkpoints, func(step workflow.CheckpointSummary) bool {
		return step.Name == "export expense" && step.Status == workflow.CheckpointExhausted && step.FailedAttempts == 2
	})
	if failed.Run.Status != workflow.Failed || !exhausted {
		t.Fatalf("operator could not see exhausted export: %+v", failed)
	}

	ledgerAvailable = true
	requireRecovery(t, producer.Retry(ctx, runID))
	requireRecovery(t, worker.DispatchDue(ctx, 1))
	var result []string
	requireRecovery(t, producer.Result(ctx, runID, &result))
	if !reflect.DeepEqual(result, []string{"Priya", "Alex"}) || notices != 1 || exports != 3 {
		t.Fatalf("result = %v, notifications = %d, export attempts = %d", result, notices, exports)
	}
}

// TestQueueReservationsAcrossSQLiteSchedulers recovers an ambiguous publish across connections.
func TestQueueReservationsAcrossSQLiteSchedulers(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	now := time.Unix(100, 0).UTC()
	config := workflow.Config{Clock: func() time.Time { return now }}
	producerStore, err := sqlite.Open(ctx, path)
	requireRecovery(t, err)
	t.Cleanup(func() { requireRecovery(t, producerStore.Close()) })
	producer, err := workflow.New(producerStore, config)
	requireRecovery(t, err)
	const definition = "review.v1"
	handle := func(*workflow.Run, int) ([]string, error) { return []string{"approved"}, nil }
	requireRecovery(t, workflow.RegisterResult(producer, definition, handle))
	requireRecovery(t, producer.Start(ctx, "run", definition, 0))
	const jobType = "reviews:advance"
	_, first := startRecoveryWorker(t, path, jobType, config, definition, handle)
	_, second := startRecoveryWorker(t, path, jobType, config, definition, handle)
	var published atomic.Int64
	uncertain := errors.New("Queue acknowledgement lost")
	publish := func(context.Context, queue.Job) error {
		published.Add(1)
		return uncertain
	}
	a, err := first.WithPublisher(publish)
	requireRecovery(t, err)
	b, err := second.WithPublisher(publish)
	requireRecovery(t, err)
	start := make(chan struct{})
	finished := make(chan error, 2)
	for _, scheduler := range []*queueadapter.Adapter{a, b} {
		go func() {
			<-start
			finished <- scheduler.DispatchDue(ctx, 1)
		}()
	}
	close(start)
	errorsSeen := []error{<-finished, <-finished}
	for _, err := range errorsSeen {
		if err != nil && !errors.Is(err, uncertain) {
			t.Fatal(err)
		}
	}
	if published.Load() != 1 || errors.Is(errorsSeen[0], uncertain) == errors.Is(errorsSeen[1], uncertain) {
		t.Fatalf("concurrent publication attempts = %d with errors %v", published.Load(), errorsSeen)
	}
	now = now.Add(queueadapter.DefaultRedeliveryDelay - time.Nanosecond)
	requireRecovery(t, second.DispatchDue(ctx, 1))
	state, err := producer.Inspect(ctx, "run")
	requireRecovery(t, err)
	if state.Status != workflow.Pending {
		t.Fatalf("replacement published inside reservation window: %+v", state)
	}
	now = now.Add(time.Nanosecond)
	requireRecovery(t, second.DispatchDue(ctx, 1))
	var result []string
	requireRecovery(t, producer.Result(ctx, "run", &result))
	if !slices.Equal(result, []string{"approved"}) {
		t.Fatalf("result from replacement = %v, want [approved]", result)
	}
}

// startRecoveryWorker gives each worker its own store and Queue registration.
func startRecoveryWorker(t *testing.T, path, jobType string, config workflow.Config, definition string, handle func(*workflow.Run, int) ([]string, error)) (*queue.Queue, *queueadapter.Adapter) {
	t.Helper()
	ctx := t.Context()
	store, err := sqlite.Open(ctx, path)
	requireRecovery(t, err)
	t.Cleanup(func() { requireRecovery(t, store.Close()) })
	engine, err := workflow.New(store, config)
	requireRecovery(t, err)
	requireRecovery(t, workflow.RegisterResult(engine, definition, handle))
	transport, err := queue.NewSync()
	requireRecovery(t, err)
	worker, err := queueadapter.New(engine, transport, jobType)
	requireRecovery(t, err)
	worker.Register()
	requireRecovery(t, transport.StartWorkers(ctx))
	t.Cleanup(func() { requireRecovery(t, transport.Shutdown(context.WithoutCancel(ctx))) })
	return transport, worker
}

// requireRecovery keeps failed operations tied to their integration test call sites.
func requireRecovery(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
