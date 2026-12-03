package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/goforj/workflow"
)

// Invoice is the reference and total sent to the accounting service.
type Invoice struct {
	Number      string
	AmountCents int
}

// exportInvoice retries a temporary provider error while preserving the run ID.
func exportInvoice(send func(context.Context, Invoice) error) func(*workflow.Run, Invoice) error {
	// begin retry-step
	return func(run *workflow.Run, invoice Invoice) error {
		return run.Do("export invoice", func(ctx context.Context) error {
			return send(ctx, invoice)
		}, workflow.WithRetry(3, time.Minute))
	}
	// end retry-step
}

// main exports one invoice and cancels another before the worker starts it.
func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// example uses a controlled clock so it can exercise a minute of backoff immediately.
func example(ctx context.Context) error {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		return err
	}
	calls := 0
	handle := exportInvoice(func(_ context.Context, invoice Invoice) error {
		calls++
		if calls == 1 {
			return errors.New("accounting service unavailable")
		}
		_, err := fmt.Printf("Exported %s (%d cents)\n", invoice.Number, invoice.AmountCents)
		// Exported INV-1042 (8290 cents)
		return err
	})
	if err := workflow.Register(engine, "invoice.export.v1", handle); err != nil {
		return err
	}
	invoice := Invoice{Number: "INV-1042", AmountCents: 8290}
	if err := engine.Start(ctx, invoice.Number, "invoice.export.v1", invoice); err != nil {
		return err
	}
	if err := engine.Advance(ctx, invoice.Number); err != nil {
		return err
	}
	waiting, err := engine.Inspect(ctx, invoice.Number)
	if err != nil {
		return err
	}
	fmt.Printf("%s is %s for %s\n", waiting.ID, waiting.Status, waiting.WaitingFor)
	// INV-1042 is waiting for export invoice
	now = now.Add(time.Minute)
	if err := engine.Advance(ctx, invoice.Number); err != nil {
		return err
	}

	canceled := Invoice{Number: "INV-1043", AmountCents: 1030}
	if err := engine.Start(ctx, canceled.Number, "invoice.export.v1", canceled); err != nil {
		return err
	}
	// begin cancel-run
	if err := engine.Cancel(ctx, canceled.Number); err != nil {
		return err
	}
	stopped, err := engine.Inspect(ctx, canceled.Number)
	if err != nil {
		return err
	}
	fmt.Printf("%s is %s\n", stopped.ID, stopped.Status)
	// INV-1043 is canceled
	// end cancel-run
	return nil
}

// Output:
// INV-1042 is waiting for export invoice
// Exported INV-1042 (8290 cents)
// INV-1043 is canceled
