package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// TestDatabaseLoad measures a fixed workload with bounded concurrency and review deadlines.
func TestDatabaseLoad(t *testing.T) {
	if os.Getenv("WORKFLOW_TEST_LOAD") != "1" {
		t.Skip("run make test-sql for the instrumented store workload")
	}
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			db := testDatabase(t, driver)
			store, closeStore, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeStore(), nil) })
			engine, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)
			const sampleSize = 1024
			const definition = workflow.Definition[[]byte, int]("load.v1")
			const review = workflow.Inbox[bool]("review")
			require(t, definition.Register(engine, func(run *workflow.Run, payload []byte) (int, error) {
				result, err := workflow.Step(run, "validate", func(context.Context) (int, error) {
					return len(payload), nil
				})
				if err != nil {
					return 0, err
				}
				_, _, err = review.NextWithin(run, "review", 25*time.Millisecond)
				return result, err
			}), nil)
			payload := make([]byte, 6*1024)
			started := time.Now()
			for i := range sampleSize {
				_, err := definition.Start(ctx, engine, fmt.Sprintf("run-%04d", i), payload)
				require(t, err, nil)
			}
			var mu sync.Mutex
			var lags, durations []time.Duration
			worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{
				Concurrency: 8,
				Observe: func(event workflow.WorkerEvent) {
					mu.Lock()
					defer mu.Unlock()
					if event.Err != nil {
						t.Errorf("%s: %v", event.Operation, event.Err)
					}
					if event.Operation == "advance" {
						lags = append(lags, event.Lag)
						durations = append(durations, event.Duration)
					}
				},
			})
			require(t, err, nil)
			work, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- worker.Run(work) }()
			t.Cleanup(func() {
				stop()
				require(t, <-done, nil)
			})
			for {
				if count, _ := countCompleted(t, ctx, engine); count == sampleSize {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("%d of %d runs finished", countCompletedRuns(t, engine), sampleSize)
				case <-time.After(time.Second):
				}
			}
			_, listing := countCompleted(t, ctx, engine)
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(lags)
			slices.Sort(durations)
			if len(lags) < sampleSize {
				t.Fatalf("worker observed only %d advances", len(lags))
			}
			t.Logf("%d runs, 8 KiB encoded inputs, 8 concurrent advances, %d advances in %s. P95 lag %s, P95 advance %s, filtered listing %s",
				sampleSize, len(lags), time.Since(started), lags[len(lags)*95/100], durations[len(durations)*95/100], listing)
		})
	}
}

// countCompleted measures a filtered walk of all the workload records.
func countCompleted(t *testing.T, ctx context.Context, engine *workflow.Engine) (int, time.Duration) {
	t.Helper()
	started := time.Now()
	options := workflow.ListOptions{Definition: "load.v1", Status: workflow.Completed, PageSize: 200}
	count := 0
	for {
		page, err := engine.SearchRuns(ctx, options)
		require(t, err, nil)
		if len(page.Skipped) != 0 {
			t.Fatalf("unreadable workload records: %+v", page.Skipped)
		}
		count += len(page.Runs)
		if page.NextAfterID == "" {
			return count, time.Since(started)
		}
		options.AfterID = page.NextAfterID
	}
}

// countCompletedRuns uses a fresh context to report progress on a test deadline.
func countCompletedRuns(t *testing.T, engine *workflow.Engine) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	count, _ := countCompleted(t, ctx, engine)
	return count
}
