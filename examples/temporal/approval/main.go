package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/temporal"
	"go.temporal.io/sdk/client"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
)

// main runs the native approval workflow against a Temporal development service.
func main() {
	diagnose := flag.Bool("diagnose", false, "find and inspect a failed approval")
	recoverRun := flag.Bool("recover", false, "repair a sample export and recover the failed run")
	flag.Parse()
	if *diagnose && *recoverRun {
		log.Fatal("choose one of -diagnose or -recover")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if *recoverRun {
		if err := recoverApproval(ctx, os.Stdout, endpoint()); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := example(ctx, os.Stdout, endpoint(), *diagnose); err != nil {
		log.Fatal(err)
	}
}

// endpoint reads the address used by both the runnable example and integration tests.
func endpoint() string {
	if address := os.Getenv("TEMPORAL_ADDRESS"); address != "" {
		return address
	}
	return client.DefaultHostPort
}

// dialExample keeps SDK logs out of the example's checked output.
func dialExample(ctx context.Context, address string) (client.Client, error) {
	return client.DialContext(ctx, client.Options{
		HostPort: address,
		Logger:   temporallog.NewStructuredLogger(slog.New(slog.DiscardHandler)),
	})
}

// example borrows the same SDK client for worker registration and run operations.
func example(ctx context.Context, out io.Writer, address string, diagnose bool) error {
	sdk, err := dialExample(ctx, address)
	if err != nil {
		return err
	}
	defer sdk.Close()

	taskQueue := "expense-approvals-" + rand.Text()
	host := worker.New(sdk, taskQueue, worker.Options{})
	registerApproval(host, func(_ context.Context, expense Expense) error {
		if diagnose {
			return errors.New("notification provider unavailable")
		}
		_, err := fmt.Fprintf(out, "Requested approval for %s from %s (%d cents)\n",
			expense.ID, expense.Reviewer, expense.AmountCents)
		return err
	})
	if err := host.Start(); err != nil {
		return err
	}
	defer host.Stop()
	if diagnose {
		return diagnoseApproval(ctx, out, sdk, taskQueue)
	}

	// begin temporal-client
	native, err := temporal.New(sdk, taskQueue)
	if err != nil {
		return err
	}
	var runs workflow.Client = native
	expense := Expense{ID: "EXP-42", AmountCents: 8290, Reviewer: "Priya"}
	id := expense.ID + ":approval:" + rand.Text()
	if err := runs.Start(ctx, id, approvalDefinition, expense); err != nil {
		return err
	}
	if err := runs.Signal(ctx, id, approvalSignal, Decision{Approved: true}); err != nil {
		return err
	}
	var outcome Outcome
	if err := native.Result(ctx, id, &outcome); err != nil {
		return err
	}
	// end temporal-client
	state, err := runs.Inspect(ctx, id)
	if err != nil {
		return err
	}
	if state.Status != workflow.Completed || outcome.Status != "approved" {
		return errors.New("expected an approved and completed workflow")
	}
	_, err = fmt.Fprintf(out, "Approved %s\n", outcome.ExpenseID)
	return err
}

// Output:
// Requested approval for EXP-42 from Priya (8290 cents)
// Approved EXP-42
