// begin quickstart

package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/goforj/workflow"
)

// Expense identifies the expense and who can approve it.
type Expense struct {
	ID       string
	Reviewer string
}

// main starts an expense approval, delivers the signal, and advances the run again.
func main() {
	ctx := context.Background()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	if err != nil {
		log.Fatal(err)
	}

	if err := workflow.Register(engine, "expense-approval", func(run *workflow.Run, expense Expense) error {
		if err := run.Do("request approval", func(context.Context) error {
			_, err := fmt.Printf("Requested approval for %s from %s\n", expense.ID, expense.Reviewer)
			// Requested approval for EXP-42 from Priya
			return err
		}); err != nil {
			return err
		}
		_, received, err := workflow.Wait[struct{}](run, "approval", 24*time.Hour)
		if err != nil {
			return err
		}
		if !received {
			return fmt.Errorf("approval timed out for %s", expense.ID)
		}
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	expense := Expense{ID: "EXP-42", Reviewer: "Priya"}
	if err := engine.Start(ctx, expense.ID, "expense-approval", expense); err != nil {
		log.Fatal(err)
	}
	if err := engine.Advance(ctx, expense.ID); err != nil {
		log.Fatal(err)
	}
	state, err := engine.Inspect(ctx, expense.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s is %s for %s\n", expense.ID, state.Status, state.WaitingFor)
	// EXP-42 is waiting for approval

	if err := engine.Signal(ctx, expense.ID, "approval", struct{}{}); err != nil {
		log.Fatal(err)
	}
	if err := engine.Advance(ctx, expense.ID); err != nil {
		log.Fatal(err)
	}
	state, err = engine.Inspect(ctx, expense.ID)
	if err != nil {
		log.Fatal(err)
	}
	if state.Status != workflow.Completed {
		log.Fatalf("expected completed, got %s", state.Status)
	}
	fmt.Printf("Approved %s\n", expense.ID)
	// Approved EXP-42
}

// end quickstart

// Output:
// Requested approval for EXP-42 from Priya
// EXP-42 is waiting for approval
// Approved EXP-42
