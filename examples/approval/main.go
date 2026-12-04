package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/sqlite"
)

const approval = workflow.Definition[string, string]("expense-approval.v1")
const decision = workflow.Signal[string]("decision")

// main runs an approval against a disposable SQLite database.
func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// example opens a fresh engine for each half of the approval.
func example(ctx context.Context) error {
	dir, err := os.MkdirTemp("", "workflow-approval-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "expenses.db")
	const runID = "approval-42"

	if err := withApprovalEngine(ctx, path, func(engine *workflow.Engine) error {
		if _, err := approval.Start(ctx, engine, runID, "EXP-42"); err != nil {
			return err
		}
		return engine.Advance(ctx, runID)
	}); err != nil {
		return err
	}

	// The first engine's store is closed. Open the same file to resume the run.
	return withApprovalEngine(ctx, path, func(engine *workflow.Engine) error {
		fmt.Println("Reopened the SQLite database")
		// Reopened the SQLite database
		if err := decision.Send(ctx, engine, runID, "approved"); err != nil {
			return err
		}
		if err := engine.Advance(ctx, runID); err != nil {
			return err
		}
		result, err := approval.Result(ctx, engine, runID)
		if err != nil {
			return err
		}
		fmt.Println(result)
		// EXP-42: approved
		return nil
	})
}

// approveExpense requests a review before waiting for the decision.
func approveExpense(run *workflow.Run, expenseID string) (string, error) {
	// begin approval-request
	// Do saves the completed step so reopening the run skips the request.
	if err := run.Do("request review", func(context.Context) error {
		_, err := fmt.Printf("Requested a review for %s\n", expenseID)
		// Requested a review for EXP-42
		return err
	}); err != nil {
		return "", err
	}
	// end approval-request

	status, err := decision.Await(run)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s: %s", expenseID, status), nil
}

// withApprovalEngine closes the store before returning from each worker pass.
func withApprovalEngine(ctx context.Context, path string, work func(*workflow.Engine) error) (err error) {
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	engine, err := workflow.New(store, workflow.Config{})
	if err != nil {
		return err
	}
	if err := approval.Register(engine, approveExpense); err != nil {
		return err
	}
	return work(engine)
}

// Output:
// Requested a review for EXP-42
// Reopened the SQLite database
// EXP-42: approved
