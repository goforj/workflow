//go:build integration

package temporalqueue_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/queue/driver/temporalqueue"
	"github.com/goforj/queue/queueconfig"
	"github.com/goforj/workflow"
	"github.com/goforj/workflow/adapter/queue"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
)

// TestQueueAdapterUsesTemporalTransport preserves the ordinary advancement-job
// path independently of native application workflow registration.
func TestQueueAdapterUsesTemporalTransport(t *testing.T) {
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		t.Fatal("TEMPORAL_ADDRESS is required for the integration suite")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	q, err := temporalqueue.NewWithConfig(temporalqueue.Config{
		DriverBaseConfig: queueconfig.DriverBaseConfig{DefaultQueue: "adapter-" + rand.Text()},
		ClientOptions: client.Options{
			HostPort: address,
			Logger:   log.NewStructuredLogger(slog.New(slog.DiscardHandler)),
		},
		DefaultActivityTimeout: 15 * time.Second,
		ShutdownTimeout:        15 * time.Second,
	}, queue.WithWorkers(2))
	must(t, err)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := q.Shutdown(ctx); err != nil {
			t.Errorf("shutdown Queue worker: %v", err)
		}
	}()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	must(t, err)
	must(t, workflow.RegisterResult(engine, "reports.audit.v1", auditReport))
	adapter, err := queueadapter.New(engine, q, "reports:advance-audit")
	must(t, err)
	adapter.Register()
	must(t, q.StartWorkers(ctx))

	id := "audit-" + rand.Text()
	must(t, engine.Start(ctx, id, "reports.audit.v1", report{ID: "R-42"}))
	must(t, adapter.DispatchDue(ctx, 10))
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var result string
		err := engine.Result(ctx, id, &result)
		if err == nil {
			if result != "R-42" {
				t.Fatalf("adapter result = %q, want R-42", result)
			}
			return
		}
		if !errors.Is(err, workflow.ErrClosed) {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

// auditReport records the result inside a Workflow checkpoint, not native history.
func auditReport(run *workflow.Run, input report) (string, error) {
	return workflow.Step(run, "audit report", func(context.Context) (string, error) {
		return input.ID, nil
	})
}
