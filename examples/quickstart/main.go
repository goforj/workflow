// begin quickstart

package main

import (
	"context"
	"fmt"
	"log"

	"github.com/goforj/workflow"
)

// Expense identifies the expense and who can approve it.
type Expense struct {
	ID       string
	Reviewer string
}

// Decision is the approval endpoint's reply.
type Decision struct {
	Approved bool
}

const approval = workflow.Signal[Decision]("approval")

// main starts an expense approval, delivers the signal, and advances the run again.
func main() {
	ctx := context.Background()

	// Keep runs and checkpoints in memory for this single-process example.
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	if err != nil {
		log.Fatal(err)
	}

	// The definition name tells the engine which function to call on each advance.
	if err := workflow.Register(engine, "expense-approval", func(run *workflow.Run, expense Expense) error {
		// Do records a checkpoint after the notification succeeds.
		if err := run.Do("request approval", func(context.Context) error {
			_, err := fmt.Printf("Requested approval for %s from %s\n", expense.ID, expense.Reviewer)
			// Requested approval for EXP-42 from Priya
			return err
		}); err != nil {
			return err
		}

		// Return the error from Await so the engine can park the run and free the worker.
		decision, err := approval.Await(run)
		if err != nil {
			return err
		}
		if !decision.Approved {
			return fmt.Errorf("approval declined for %s", expense.ID)
		}
		return nil
	}); err != nil {
		log.Fatal(err)
	}

	expense := Expense{ID: "EXP-42", Reviewer: "Priya"}
	// Start saves the expense under a run ID the approval endpoint can use later.
	if err := engine.Start(ctx, expense.ID, "expense-approval", expense); err != nil {
		log.Fatal(err)
	}

	// This first worker pass sends the notification and reaches the approval wait.
	if err := engine.Advance(ctx, expense.ID); err != nil {
		log.Fatal(err)
	}
	state, err := engine.Inspect(ctx, expense.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s is %s for %s\n", expense.ID, state.Status, state.WaitingFor)
	// EXP-42 is waiting for approval

	// The approval endpoint sends the same typed signal the workflow is waiting for.
	if err := approval.Send(ctx, engine, expense.ID, Decision{Approved: true}); err != nil {
		log.Fatal(err)
	}

	// Advance calls the function from the top. Do skips the completed
	// notification, and Await reads the stored signal.
	if err := engine.Advance(ctx, expense.ID); err != nil {
		log.Fatal(err)
	}

	// Check the stored status because Advance can succeed even if the workflow fails.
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
