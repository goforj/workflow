package main

import (
	"context"
	"fmt"
	"log"

	"github.com/goforj/workflow"
)

// begin approval-signal
const decision = workflow.Signal[string]("decision")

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
	fmt.Printf("Approval is %s for a %s\n", state.Status, state.WaitingFor)
	// Approval is waiting for a decision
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

// approveExpense returns the decision the reviewer sent for this expense.
func approveExpense(run *workflow.Run, expenseID string) (string, error) {
	// begin signal-await
	// Return Await's error so the engine can park the run and free the worker.
	status, err := decision.Await(run)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s: %s", expenseID, status), nil
	// end signal-await
}

// Output:
// Approval is waiting for a decision
// EXP-42: approved
