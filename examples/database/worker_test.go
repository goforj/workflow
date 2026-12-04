package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"testing"
	"testing/synctest"
	"time"

	"github.com/goforj/workflow"
)

// TestWorkerDrainsActivePage checks the concurrency limit and shutdown admission boundary.
func TestWorkerDrainsActivePage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
		require(t, err, nil)
		started := make(chan string, workerConcurrency+2)
		release := make(chan struct{})
		require(t, workflow.Register(engine, "test.v1", func(run *workflow.Run, _ int) error {
			return run.Do("work", func(ctx context.Context) error {
				started <- run.ID()
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}), nil)
		for i := range cap(started) {
			require(t, engine.Start(ctx, fmt.Sprintf("run-%d", i), "test.v1", 0), nil)
		}
		done := make(chan struct{})
		go func() {
			work(ctx, engine, log.New(io.Discard, "", 0))
			close(done)
		}()
		synctest.Wait()
		admitted := len(started)
		stop()
		close(release)
		<-done
		if admitted != workerConcurrency || len(started) != workerConcurrency {
			t.Fatalf("started before shutdown = %d, after drain = %d", admitted, len(started))
		}
		completed, pending := 0, 0
		for i := range cap(started) {
			run, err := engine.Inspect(t.Context(), fmt.Sprintf("run-%d", i))
			require(t, err, nil)
			switch run.Status {
			case workflow.Completed:
				completed++
			case workflow.Pending:
				pending++
			}
		}
		if completed != workerConcurrency || pending != 2 {
			t.Fatalf("completed = %d, pending = %d", completed, pending)
		}
	})
}

type unavailableClaims struct {
	*workflow.MemoryStore
	attempts chan time.Time
}

// Update fails admission so the due run remains visible between poll attempts.
func (s unavailableClaims) Update(context.Context, workflow.Record) (bool, error) {
	s.attempts <- time.Now()
	return false, errors.New("database unavailable")
}

// TestWorkerBacksOffAfterClaimFailure verifies backoff even when every scan returns due work.
func TestWorkerBacksOffAfterClaimFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		attempts := make(chan time.Time, 3)
		engine, err := workflow.New(unavailableClaims{MemoryStore: workflow.NewMemoryStore(), attempts: attempts}, workflow.Config{})
		require(t, err, nil)
		require(t, workflow.Register(engine, "test.v1", func(*workflow.Run, int) error { return nil }), nil)
		require(t, engine.Start(ctx, "work", "test.v1", 0), nil)
		done := make(chan struct{})
		go func() {
			work(ctx, engine, log.New(io.Discard, "", 0))
			close(done)
		}()
		first, second, third := <-attempts, <-attempts, <-attempts
		cancel()
		<-done
		if second.Sub(first) != 100*time.Millisecond || third.Sub(second) != 200*time.Millisecond {
			t.Fatalf("claim delays = %v and %v", second.Sub(first), third.Sub(second))
		}
	})
}
