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

const approval = workflow.Definition[string, string]("expense-approval.v1")
const decision = workflow.Signal[string]("decision.v1")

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
		return runUntil(ctx, engine, runID, workflow.Waiting)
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
		if err := runUntil(ctx, engine, runID, workflow.Completed); err != nil {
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

	// begin signal-await
	status, err := decision.Await(run)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s: %s", expenseID, status), nil
	// end signal-await
}

// runUntil stops the worker once the demo reaches the expected committed status.
func runUntil(ctx context.Context, engine *workflow.Engine, id string, status workflow.Status) error {
	work, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	engine.SetObserver(func(_ context.Context, event workflow.Event) {
		if event.Run.ID == id && (event.Run.Status == status || event.Run.Status == workflow.Failed) {
			stop()
		}
	})
	worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{})
	if err != nil {
		return err
	}
	if err := worker.Run(work); err != nil {
		return err
	}
	run, err := engine.Inspect(ctx, id)
	if err != nil {
		return err
	}
	if run.Status != status {
		return fmt.Errorf("approval reached %s, expected %s", run.Status, status)
	}
	return nil
}

// withApprovalEngine closes the store after each worker stops.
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
	// begin register-approval-messages
	if err := engine.RegisterMessages(string(approval), decision.Schema()); err != nil {
		return err
	}
	// end register-approval-messages
	return work(engine)
}

// Output:
// Requested a review for EXP-42
// Reopened the SQLite database
// EXP-42: approved
