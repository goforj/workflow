package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/goforj/workflow"
)

// main supports a local demo and commands for separate producers and workers.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger := log.New(os.Stderr, "", 0)
	if err := execute(ctx, os.Args[1:], os.Stdout, logger); err != nil {
		logger.Fatal(err)
	}
}

// execute selects the demo or an explicit command against a persistent database.
func execute(ctx context.Context, args []string, out io.Writer, logger *log.Logger) (err error) {
	if len(args) == 0 {
		return demo(ctx, out, logger)
	}
	command := args[0]
	counts := map[string]int{"start": 2, "work": 1, "review": 4, "inspect": 2, "result": 2}
	if len(args) != counts[command] {
		return errors.New("use start RUN_ID, work, review RUN_ID MESSAGE_ID REVIEWER, inspect RUN_ID, or result RUN_ID")
	}
	store, closeStore, err := databaseFromEnv().open(ctx, command == "start")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeStore()) }()
	engine, err := approvalEngine(store, out)
	if err != nil {
		return err
	}
	switch command {
	case "start":
		return engine.Start(ctx, args[1], approvalDefinition, args[1])
	case "work":
		work(ctx, engine, logger)
		return nil
	case "review":
		return reviews.Send(ctx, engine, args[1], args[2], args[3])
	case "inspect":
		run, err := engine.Inspect(ctx, args[1])
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, run.Status, run.WaitingFor)
		return err
	default:
		return printResult(ctx, engine, args[1], out)
	}
}

// approvalEngine gives producer and worker commands the same durable definition.
func approvalEngine(store workflow.Store, out io.Writer) (*workflow.Engine, error) {
	engine, err := workflow.New(store, workflow.Config{Lease: workerLease})
	if err != nil {
		return nil, err
	}
	actions := approval{
		notify: func(_ context.Context, id string) error {
			_, err := fmt.Fprintf(out, "Requested reviews for %s\n", id)
			return err
		},
		export: func(_ context.Context, id string) error {
			_, err := fmt.Fprintf(out, "Exported %s\n", id)
			return err
		},
	}
	return engine, workflow.RegisterResult(engine, approvalDefinition, actions.run)
}

// printResult reads the persisted reviewers in the order the workflow received them.
func printResult(ctx context.Context, engine *workflow.Engine, id string, out io.Writer) error {
	var result []string
	if err := engine.Result(ctx, id, &result); err != nil {
		return err
	}
	if len(result) != 2 {
		return fmt.Errorf("run %s has %d reviewers, want 2: %w", id, len(result), workflow.ErrState)
	}
	_, err := fmt.Fprintf(out, "Approved by %s, then %s\n", result[0], result[1])
	return err
}

// demo uses a temporary SQLite file and closes its first connection before the reviews arrive.
func demo(ctx context.Context, out io.Writer, logger *log.Logger) error {
	dir, err := os.MkdirTemp("", "workflow-database-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	db := database{name: "sqlite", dsn: filepath.Join(dir, "workflow.db")}
	const id = "EXP-42"
	if err := demoPhase(ctx, db, out, func(engine *workflow.Engine) error {
		if err := engine.Start(ctx, id, approvalDefinition, id); err != nil {
			return err
		}
		return demoAdvance(ctx, engine, logger)
	}); err != nil {
		return err
	}
	return demoPhase(ctx, db, out, func(engine *workflow.Engine) error {
		if err := reviews.Send(ctx, engine, id, "review-1", "Priya"); err != nil {
			return err
		}
		if err := reviews.Send(ctx, engine, id, "review-2", "Alex"); err != nil {
			return err
		}
		if err := demoAdvance(ctx, engine, logger); err != nil {
			return err
		}
		return printResult(ctx, engine, id, out)
	})
}

// demoPhase keeps each worker generation on its own database connection.
func demoPhase(ctx context.Context, db database, out io.Writer, run func(*workflow.Engine) error) (err error) {
	store, closeStore, err := db.open(ctx, false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeStore()) }()
	engine, err := approvalEngine(store, out)
	if err != nil {
		return err
	}
	return run(engine)
}

// demoAdvance uses the worker's admission path for a single demo page.
func demoAdvance(ctx context.Context, engine *workflow.Engine, logger *log.Logger) error {
	page, err := engine.ListDue(ctx, workflow.DueOptions{PageSize: workerConcurrency, RegisteredOnly: true})
	if err != nil {
		return err
	}
	return advancePage(ctx, engine, page, logger)
}

// Output:
// Requested reviews for EXP-42
// Exported EXP-42
// Approved by Priya, then Alex
