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

// exportInvoice checkpoints the request before retrying the ledger export.
func exportInvoice(send func(context.Context, Invoice, string) error) func(*workflow.Run, Invoice) error {
	return func(run *workflow.Run, invoice Invoice) error {
		if err := run.Do("record export request", func(context.Context) error {
			_, err := fmt.Printf("Recorded export request for %s\n", invoice.Number)
			// Recorded export request for INV-1042
			return err
		}); err != nil {
			return err
		}
		// begin retry-step
		return run.Do("export invoice", func(ctx context.Context) error {
			if invoice.AmountCents <= 0 {
				return workflow.Permanent(errors.New("invoice total must be positive"))
			}
			step, _ := workflow.CurrentStep(ctx)
			return send(ctx, invoice, step.Key)
		},
			workflow.WithRetryBackoff(3, time.Minute, 2*time.Minute),
			workflow.WithTimeout(10*time.Second),
		)
		// end retry-step
	}
}

// main recovers a failed invoice export and cancels another before it starts.
func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// example advances the clock through retry delays and repairs a simulated ledger outage.
func example(ctx context.Context) error {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		return err
	}
	// begin observe-runs
	engine.SetObserver(func(_ context.Context, event workflow.Event) {
		if event.Previous == workflow.Failed && event.Run.Status == workflow.Pending {
			fmt.Printf("Retry scheduled for %s\n", event.Run.ID)
			// Retry scheduled for INV-1042
		}
	})
	// end observe-runs
	ledgerAvailable := false
	handle := exportInvoice(func(_ context.Context, invoice Invoice, idempotencyKey string) error {
		if idempotencyKey == "" {
			return errors.New("missing ledger idempotency key")
		}
		if !ledgerAvailable {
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
	for _, delay := range []time.Duration{time.Minute, 2 * time.Minute} {
		now = now.Add(delay)
		if err := engine.Advance(ctx, invoice.Number); err != nil {
			return err
		}
	}

	// begin list-runs
	page, err := engine.ListRuns(ctx, workflow.ListOptions{
		Definition: "invoice.export.v1",
		Status:     workflow.Failed,
	})
	if err != nil {
		return err
	}
	// end list-runs
	if len(page.Runs) != 1 {
		return fmt.Errorf("expected one failed export, got %d", len(page.Runs))
	}

	// begin inspect-revision
	failed, err := engine.InspectRevision(ctx, page.Runs[0].ID)
	if err != nil {
		return err
	}
	for _, checkpoint := range failed.Checkpoints {
		if checkpoint.Status == workflow.CheckpointExhausted {
			fmt.Printf("%s exhausted %d attempts\n", checkpoint.Name, checkpoint.FailedAttempts)
			// export invoice exhausted 3 attempts
		}
	}
	// end inspect-revision
	if failed.Run.Status != workflow.Failed {
		return fmt.Errorf("expected failed export, got %s", failed.Run.Status)
	}
	ledgerAvailable = true
	// begin retry-run
	if err := engine.RetryFailed(ctx, failed.Run.ID, failed.Revision, "ledger-restored"); err != nil {
		return err
	}
	// end retry-run
	if err := engine.Advance(ctx, failed.Run.ID); err != nil {
		return err
	}
	// begin purge-run
	if err := engine.Purge(ctx, failed.Run.ID); err != nil {
		return err
	}
	fmt.Printf("Purged workflow data for %s\n", failed.Run.ID)
	// Purged workflow data for INV-1042
	// end purge-run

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
	// Simulate the next scheduled cleanup after the retention window.
	now = now.Add(48 * time.Hour)
	// begin prune-runs
	count, err := engine.Prune(ctx, now.Add(-24*time.Hour), 100)
	if err != nil {
		return err
	}
	fmt.Printf("Pruned workflow data from %d run\n", count)
	// Pruned workflow data from 1 run
	// end prune-runs
	return nil
}

// Output:
// Recorded export request for INV-1042
// INV-1042 is waiting for export invoice
// export invoice exhausted 3 attempts
// Retry scheduled for INV-1042
// Exported INV-1042 (8290 cents)
// Purged workflow data for INV-1042
// INV-1043 is canceled
// Pruned workflow data from 1 run
