package main

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/queue/driver/redisqueue"
	"github.com/goforj/workflow"
	"github.com/goforj/workflow/adapter/queue"
)

// TestRedisPublicationAndRedelivery exercises both queued work and missed publication across broker restarts.
func TestRedisPublicationAndRedelivery(t *testing.T) {
	container, addr := os.Getenv("WORKFLOW_TEST_REDIS_CONTAINER"), os.Getenv("WORKFLOW_TEST_REDIS_ADDR")
	if container == "" || addr == "" {
		t.Skip("run make test-redis for the disposable Redis broker")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var notices, exports atomic.Int64
	actions := approval{
		notify: func(context.Context, string) error { notices.Add(1); return nil },
		export: func(context.Context, string) error { exports.Add(1); return nil },
	}
	db := testDatabase(t, "sqlite")
	producer := queueEngine(t, db, workflow.Config{}, actions, true)
	const id = "expense-42"
	_, err := expenseApproval.Start(ctx, producer, id, id)
	require(t, err, nil)

	adapter := redisScheduler(t, addr, producer)
	require(t, adapter.DispatchDue(ctx, 1), nil)
	stopRedis(t, ctx, container)
	addr = startRedis(t, ctx, container)

	worker := queueEngine(t, db, workflow.Config{}, actions, false)
	transport := startRedisWorker(t, ctx, addr, worker)
	// Require delivery of the message written before Redis stopped, without a rescan.
	awaitRun(t, ctx, producer, id, workflow.Waiting, "first review")
	stopTransport(t, transport)

	adapter = redisScheduler(t, addr, producer)
	stopRedis(t, ctx, container)
	require(t, reviews.Send(ctx, producer, id, "first", "Priya"), nil)
	require(t, reviews.Send(ctx, producer, id, "second", "Alex"), nil)
	offline, stop := context.WithTimeout(ctx, 2*time.Second)
	err = adapter.DispatchDue(offline, 1)
	stop()
	if err == nil {
		t.Fatal("Redis accepted a publication while stopped")
	}
	awaitRun(t, ctx, producer, id, workflow.Waiting, "first review")
	addr = startRedis(t, ctx, container)
	transport = startRedisWorker(t, ctx, addr, worker)
	defer stopTransport(t, transport)
	adapter = redisScheduler(t, addr, producer)
	for {
		require(t, adapter.DispatchDue(ctx, 1), nil)
		run, err := producer.Inspect(ctx, id)
		require(t, err, nil)
		if run.Status == workflow.Completed {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("workflow did not resume: %+v", run)
		case <-time.After(100 * time.Millisecond):
		}
	}
	if notices.Load() != 1 || exports.Load() != 1 {
		t.Fatalf("notifications = %d, exports = %d", notices.Load(), exports.Load())
	}
}

// redisScheduler routes an adapter's jobs explicitly to the broker queue the worker polls.
func redisScheduler(t *testing.T, addr string, producer *workflow.Engine) *queueadapter.Adapter {
	t.Helper()
	publisher, err := redisqueue.New(addr)
	require(t, err, nil)
	t.Cleanup(func() { stopTransport(t, publisher) })
	adapter, err := queueadapter.New(producer, publisher, "expense:advance")
	require(t, err, nil)
	adapter, err = adapter.WithRedeliveryDelay(time.Second)
	require(t, err, nil)
	adapter, err = adapter.WithPublisher(func(ctx context.Context, job queue.Job) error {
		_, err := publisher.WithContext(ctx).Dispatch(job.OnQueue("default"))
		return err
	})
	require(t, err, nil)
	return adapter
}

// startRedisWorker consumes messages through the released Redis driver and Workflow adapter.
func startRedisWorker(t *testing.T, ctx context.Context, addr string, engine *workflow.Engine) *queue.Queue {
	t.Helper()
	transport, err := redisqueue.New(addr, queue.WithWorkers(1))
	require(t, err, nil)
	consumer, err := queueadapter.New(engine, transport, "expense:advance")
	require(t, err, nil)
	consumer.Register()
	require(t, transport.StartWorkers(ctx), nil)
	return transport
}

// stopTransport drains a fixture transport before the broker is removed.
func stopTransport(t *testing.T, transport *queue.Queue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require(t, transport.Shutdown(ctx), nil)
}

// stopRedis takes the test broker offline without removing its persistent data.
func stopRedis(t *testing.T, ctx context.Context, container string) {
	t.Helper()
	output, err := exec.CommandContext(ctx, "docker", "stop", container).CombinedOutput()
	if err != nil {
		t.Fatalf("stop Redis: %v: %s", err, output)
	}
}

// startRedis waits for the broker to load its persisted messages and accept commands.
func startRedis(t *testing.T, ctx context.Context, container string) string {
	t.Helper()
	output, err := exec.CommandContext(ctx, "docker", "start", container).CombinedOutput()
	if err != nil {
		t.Fatalf("start Redis: %v: %s", err, output)
	}
	for {
		output, err := exec.CommandContext(ctx, "docker", "exec", container, "redis-cli", "ping").Output()
		if err == nil && strings.TrimSpace(string(output)) == "PONG" {
			output, err = exec.CommandContext(ctx, "docker", "port", container, "6379/tcp").Output()
			require(t, err, nil)
			return strings.TrimSpace(string(output))
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for Redis: %v: %s", err, output)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
