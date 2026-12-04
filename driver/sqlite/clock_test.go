package sqlite

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// TestSQLiteClockBoundaries checks timer and lease eligibility through independent connections.
func TestSQLiteClockBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "clock.db")
	firstStore, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, firstStore.Close(), nil) })
	secondStore, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, secondStore.Close(), nil) })
	const lease = time.Minute
	var firstNow, secondNow atomic.Int64
	start := time.Date(2026, 12, 3, 20, 0, 0, 13, time.UTC)
	firstNow.Store(start.UnixNano())
	secondNow.Store(start.UnixNano())
	first, err := workflow.New(firstStore, workflow.Config{Lease: lease, Clock: func() time.Time {
		return time.Unix(0, firstNow.Load())
	}})
	require(t, err, nil)
	second, err := workflow.New(secondStore, workflow.Config{Lease: lease, Clock: func() time.Time {
		return time.Unix(0, secondNow.Load())
	}})
	require(t, err, nil)
	const wait = time.Hour
	timer := func(run *workflow.Run, _ int) error { return run.Sleep("timer", wait) }
	require(t, workflow.Register(first, "timer.v1", timer), nil)
	require(t, workflow.Register(second, "timer.v1", timer), nil)
	require(t, first.Start(ctx, "timer", "timer.v1", 0), nil)
	require(t, first.Advance(ctx, "timer"), nil)
	secondNow.Store(start.Add(wait - time.Nanosecond).UnixNano())
	require(t, second.Advance(ctx, "timer"), nil)
	waiting, err := second.Inspect(ctx, "timer")
	require(t, err, nil)
	if waiting.Status != workflow.Waiting {
		t.Fatalf("timer resumed before its deadline: %+v", waiting)
	}
	secondNow.Add(1)
	require(t, second.Advance(ctx, "timer"), nil)
	complete, err := second.Inspect(ctx, "timer")
	require(t, err, nil)
	if complete.Status != workflow.Completed {
		t.Fatalf("timer did not resume at its deadline: %+v", complete)
	}

	firstNow.Store(secondNow.Load())
	entered, release := make(chan struct{}), make(chan struct{})
	const definition = "export.v1"
	require(t, workflow.RegisterResult(first, definition, func(run *workflow.Run, _ int) (string, error) {
		return "first", run.Do("export", func(ctx context.Context) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}), nil)
	require(t, workflow.RegisterResult(second, definition, func(run *workflow.Run, _ int) (string, error) {
		return "replacement", run.Do("export", func(context.Context) error { return nil })
	}), nil)
	require(t, first.Start(ctx, "export", definition, 0), nil)
	workerErr := make(chan error, 1)
	go func() { workerErr <- first.Advance(ctx, "export") }()
	select {
	case err := <-workerErr:
		t.Fatalf("first worker ended before its lease could be tested: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-entered:
	}
	firstNow.Add(int64(lease - time.Nanosecond))
	secondNow.Store(firstNow.Load())
	require(t, second.Advance(ctx, "export"), nil)
	var result string
	require(t, second.Result(ctx, "export", &result), workflow.ErrClosed)
	// A faster clock reaches the lease boundary while the original worker reads one nanosecond before it.
	secondNow.Add(1)
	require(t, second.Advance(ctx, "export"), nil)
	close(release)
	require(t, <-workerErr, workflow.ErrLeaseLost)
	require(t, first.Result(ctx, "export", &result), nil)
	if result != "replacement" {
		t.Fatalf("stale worker changed the result to %q", result)
	}
}
