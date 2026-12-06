//go:build integration

package temporalqueue_test

import (
	"context"
	"crypto/rand"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/queue/driver/temporalqueue"
	"github.com/goforj/queue/queueconfig"
	"github.com/goforj/workflow/driver/temporal"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type report struct {
	ID string
}

// TestQueueAndNativeWorkersShareClient proves ordinary Queue jobs and native
// workflows use separate workers while borrowing the same SDK client.
func TestQueueAndNativeWorkersShareClient(t *testing.T) {
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		t.Fatal("TEMPORAL_ADDRESS is required for the integration suite")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	q, err := temporalqueue.NewWithConfig(temporalqueue.Config{
		DriverBaseConfig: queueconfig.DriverBaseConfig{DefaultQueue: "workflows-" + rand.Text()},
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

	received := make(chan string, 1)
	q.Register("report:audit", func(ctx context.Context, message queue.Message) error {
		var payload report
		if err := message.Bind(&payload); err != nil {
			return err
		}
		select {
		case received <- payload.ID:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	must(t, q.StartWorkers(ctx))

	sdk, err := temporalqueue.Client(q)
	must(t, err)
	taskQueue := "native-reviews-" + rand.Text()
	host := worker.New(sdk, taskQueue, worker.Options{})
	host.RegisterWorkflowWithOptions(reviewReport, workflow.RegisterOptions{Name: "reports.review.v1"})
	must(t, host.Start())
	defer host.Stop()
	runs, err := temporal.New(sdk, taskQueue)
	must(t, err)

	input := report{ID: "R-42"}
	workflowID := input.ID + ":approval:" + rand.Text()
	must(t, runs.Start(ctx, workflowID, "reports.review.v1", input))
	_, err = q.Dispatch(ctx, queue.NewJob("report:audit").Payload(input))
	must(t, err)
	select {
	case id := <-received:
		if id != input.ID {
			t.Fatalf("job payload = %q, want %q", id, input.ID)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	must(t, runs.Signal(ctx, workflowID, "review", true))
	var result string
	must(t, runs.Result(ctx, workflowID, &result))
	if result != input.ID {
		t.Fatalf("workflow result = %q, want %q", result, input.ID)
	}
}

// reviewReport waits for approval before returning the reviewed report's ID.
func reviewReport(ctx workflow.Context, input report) (string, error) {
	var approved bool
	workflow.GetSignalChannel(ctx, "review").Receive(ctx, &approved)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if approved {
		return input.ID, nil
	}
	return "", nil
}

// must reports SDK or Queue errors at the call site.
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
