package main

import (
	"context"
	"errors"
	"expvar"
	"fmt"
	"log"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/workflow"
	"github.com/goforj/workflow/adapter/queue"
)

var dispatchErrors = expvar.NewInt("workflow_queue_dispatch_errors")

// Invoice carries the reference and recipient needed for a payment reminder.
type Invoice struct {
	Number    string
	Recipient string
}

// sendReminder waits for the invoice's grace period before sending the reminder.
func sendReminder(run *workflow.Run, invoice Invoice) error {
	// begin sleep-run
	if err := run.Sleep("grace period", 24*time.Hour); err != nil {
		return err
	}
	// end sleep-run
	return run.Do("remind customer", func(context.Context) error {
		_, err := fmt.Printf("Sent reminder for %s to %s\n", invoice.Number, invoice.Recipient)
		// Sent reminder for INV-1042 to billing@example.com
		return err
	})
}

// main runs the reminder through a real Queue worker and a controlled clock.
func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// example polls for work twice so the demo can exercise a one-day timer immediately.
func example(ctx context.Context) (err error) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		return err
	}
	// begin register-workflow
	if err := workflow.Register(engine, "invoice.reminder.v1", sendReminder); err != nil {
		return err
	}
	// end register-workflow

	q, err := queue.NewSync()
	if err != nil {
		return err
	}
	// begin queue-register
	adapter, err := queueadapter.New(engine, q, "invoices:advance-reminder")
	if err != nil {
		return err
	}
	adapter.Register()
	// end queue-register
	if err := q.StartWorkers(ctx); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, q.Shutdown(ctx)) }()

	invoice := Invoice{Number: "INV-1042", Recipient: "billing@example.com"}
	if err := engine.Start(ctx, invoice.Number+":reminder", "invoice.reminder.v1", invoice); err != nil {
		return err
	}
	if err := dispatchDue(ctx, adapter); err != nil {
		return err
	}

	now = now.Add(24 * time.Hour)
	return dispatchDue(ctx, adapter)
}

// dispatchDue reports scheduler failures without losing the store's next scan position.
func dispatchDue(ctx context.Context, adapter *queueadapter.Adapter) error {
	// begin queue-dispatch
	if err := adapter.DispatchDue(ctx, 10); err != nil {
		dispatchErrors.Add(1)
		return err
	}
	// end queue-dispatch
	return nil
}

// Output:
// Sent reminder for INV-1042 to billing@example.com
