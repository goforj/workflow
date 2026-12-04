package main

import (
	"context"
	"fmt"
	"log"

	"github.com/goforj/workflow"
)

// begin approval-signal
const decision = workflow.Signal[string]("decision.v1")

// end approval-signal

// main runs an expense approval from start to finish.
func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// example advances the run once before and once after sending the decision.
func example(ctx context.Context) error {
	// begin memory-engine
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	if err != nil {
		return err
	}
	// end memory-engine

	// begin typed-start
	const approval = workflow.Definition[string, string]("expense-approval.v1")
	if err := approval.Register(engine, approveExpense); err != nil {
		return err
	}

	const runID = "approval-42"
	if _, err := approval.Start(ctx, engine, runID, "EXP-42"); err != nil {
		return err
	}
	// end typed-start

	// begin advance-run
	// Advance runs until the workflow waits for a decision.
	if err := engine.Advance(ctx, runID); err != nil {
		return err
	}
	// end advance-run

	// begin inspect-run
	state, err := engine.Inspect(ctx, runID)
	if err != nil {
		return err
	}
	fmt.Printf("Approval is %s (%s)\n", state.Status, state.WaitingFor)
	// Approval is waiting (decision.v1)
	// end inspect-run

	// begin signal-send
	if err := decision.Send(ctx, engine, runID, "approved"); err != nil {
		return err
	}
	// end signal-send
	// begin resume-run
	if err := engine.Advance(ctx, runID); err != nil {
		return err
	}
	// end resume-run
	// begin typed-result
	result, err := approval.Result(ctx, engine, runID)
	if err != nil {
		return err
	}
	fmt.Println(result)
	// EXP-42: approved
	// end typed-result
	return nil
}

// approveExpense requests a review and returns the decision for this expense.
// begin approval-handler
func approveExpense(run *workflow.Run, expenseID string) (string, error) {
	if err := run.Do("request review", func(context.Context) error {
		_, err := fmt.Printf("Requested a review for %s\n", expenseID)
		// Requested a review for EXP-42
		return err
	}); err != nil {
		return "", err
	}

	// Return Await's error so the engine can park the run and free the worker.
	status, err := decision.Await(run)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s: %s", expenseID, status), nil
}

// end approval-handler

// Output:
// Requested a review for EXP-42
// Approval is waiting (decision.v1)
// EXP-42: approved
