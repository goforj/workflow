package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/sqlite"
)

// Expense is the information the approval workflow needs across worker restarts.
type Expense struct {
	ID          string
	AmountCents int
	Reviewer    string
}

// Decision is the input an approval endpoint sends to the waiting run.
type Decision struct {
	Approved bool
}

// approveExpense keeps the request, deadline, and decision in one readable function.
// begin approval-definition
func approveExpense(run *workflow.Run, expense Expense) error {
	if err := run.Do("request approval", func(ctx context.Context) error {
		// In an app, use run.ID() and the step name as the request's idempotency key.
		_, err := fmt.Printf("Requested approval for %s from %s (%d cents)\n",
			expense.ID, expense.Reviewer, expense.AmountCents)
		// Requested approval for EXP-42 from Priya (8290 cents)
		return err
	}); err != nil {
		return err
	}

	decision, received, err := workflow.Wait[Decision](run, "decision", 48*time.Hour)
	if err != nil {
		return err
	}
	return run.Do("record decision", func(ctx context.Context) error {
		switch {
		case !received:
			fmt.Printf("Expired %s\n", expense.ID)
		case decision.Approved:
			fmt.Printf("Approved %s\n", expense.ID)
			// Approved EXP-42
		default:
			fmt.Printf("Declined %s\n", expense.ID)
		}
		return nil
	})
}

// end approval-definition

// main runs the entire workflow against a disposable database.
func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// example closes the first store and reopens it before delivering the decision.
func example(ctx context.Context) error {
	dir, err := os.MkdirTemp("", "workflow-approval-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "expenses.db")

	// begin start
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		return err
	}
	engine, err := workflow.New(store, workflow.Config{})
	if err != nil {
		return errors.Join(err, store.Close())
	}
	if err := workflow.Register(engine, "expense.approval.v1", approveExpense); err != nil {
		return errors.Join(err, store.Close())
	}
	expense := Expense{ID: "EXP-42", AmountCents: 8290, Reviewer: "Priya"}
	id := expense.ID + ":approval"
	if err := engine.Start(ctx, id, "expense.approval.v1", expense); err != nil {
		return errors.Join(err, store.Close())
	}
	// end start

	// begin advance
	if err := engine.Advance(ctx, id); err != nil {
		return errors.Join(err, store.Close())
	}
	state, err := engine.Inspect(ctx, id)
	if err != nil {
		return errors.Join(err, store.Close())
	}
	fmt.Printf("EXP-42 is %s for %s\n", state.Status, state.WaitingFor)
	// EXP-42 is waiting for decision
	// end advance
	if err := store.Close(); err != nil {
		return err
	}

	reopened, err := sqlite.Open(ctx, path)
	if err != nil {
		return err
	}
	defer reopened.Close()
	engine, err = workflow.New(reopened, workflow.Config{})
	if err != nil {
		return err
	}
	if err := workflow.Register(engine, "expense.approval.v1", approveExpense); err != nil {
		return err
	}

	// begin signal
	if err := engine.Signal(ctx, id, "decision", Decision{Approved: true}); err != nil {
		return err
	}
	due, err := engine.Due(ctx, 10)
	if err != nil {
		return err
	}
	for _, runID := range due {
		if err := engine.Advance(ctx, runID); err != nil {
			return err
		}
	}
	// end signal
	state, err = engine.Inspect(ctx, id)
	if err != nil {
		return err
	}
	if state.Status != workflow.Completed {
		return fmt.Errorf("expected completed, got %s", state.Status)
	}
	return nil
}

// Output:
// Requested approval for EXP-42 from Priya (8290 cents)
// EXP-42 is waiting for decision
// Approved EXP-42
