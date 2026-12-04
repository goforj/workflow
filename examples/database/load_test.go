package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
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
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			db := testDatabase(t, driver)
			store, closeStore, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeStore(), nil) })
			engine, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)
			const sampleSize = 1024
			var finished atomic.Int64
			completed := make(chan struct{})
			engine.SetObserver(func(_ context.Context, event workflow.Event) {
				if event.Run.Status == workflow.Completed && finished.Add(1) == sampleSize {
					close(completed)
				}
			})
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
					if event.Err != nil && !errors.Is(event.Err, context.Canceled) {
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
			done := make(chan struct{})
			go func() {
				defer close(done)
				if err := worker.Run(work); err != nil {
					t.Errorf("worker: %v", err)
				}
			}()
			t.Cleanup(func() {
				stop()
				<-done
			})
			select {
			case <-completed:
			case <-ctx.Done():
				t.Fatalf("%d of %d runs finished: %v", finished.Load(), sampleSize, ctx.Err())
			}
			stop()
			<-done
			elapsed := time.Since(started)
			count, listing := countCompleted(t, ctx, engine)
			if count != sampleSize {
				t.Fatalf("%d of %d completions persisted", count, sampleSize)
			}
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(lags)
			slices.Sort(durations)
			if len(lags) < sampleSize {
				t.Fatalf("worker observed only %d advances", len(lags))
			}
			t.Logf("%d runs, 8 KiB encoded inputs, 8 concurrent advances, %d advances in %s. P95 lag %s, P95 advance %s, filtered listing %s",
				sampleSize, len(lags), elapsed, lags[len(lags)*95/100], durations[len(durations)*95/100], listing)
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
