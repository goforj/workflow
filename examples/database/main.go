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
	"strconv"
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
	counts := map[string]int{"start": 2, "work": 1, "review": 4, "inspect": 2, "result": 2, "diagnose": 2,
		"retry": 4, "cancel": 2, "prune": 3, "check-replay": 2}
	if command != "list" && len(args) != counts[command] && !(command == "prune" && len(args) == 4) {
		return errors.New("use start RUN_ID, work, review RUN_ID MESSAGE_ID REVIEWER, inspect RUN_ID, result RUN_ID, diagnose RUN_ID, retry RUN_ID REVISION COMMAND_ID, cancel RUN_ID, prune CUTOFF LIMIT [CURSOR], check-replay RUN_ID, or list [-definition NAME] [-status STATUS] [-after ID] [-limit COUNT]")
	}
	store, closeStore, err := databaseFromEnv().open(ctx, command == "start")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeStore()) }()
	engine, err := workflow.New(store, workflow.Config{Lease: workerLease})
	if err != nil {
		return err
	}
	if err := engine.RegisterMessages(approvalDefinition, reviews.Schema()); err != nil {
		return err
	}
	switch command {
	case "start":
		_, err := expenseApproval.Start(ctx, engine, args[1], args[1])
		return err
	case "work":
		if err := registerApproval(engine, out); err != nil {
			return err
		}
		return work(ctx, engine, logger)
	case "review":
		return reviews.Send(ctx, engine, args[1], args[2], args[3])
	case "inspect":
		run, err := engine.Inspect(ctx, args[1])
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, run.Status, run.WaitingFor)
		return err
	case "diagnose":
		return diagnose(ctx, engine, args[1], out)
	case "retry":
		revision, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return err
		}
		return engine.RetryFailed(ctx, args[1], revision, args[3])
	case "cancel":
		return engine.Cancel(ctx, args[1])
	case "prune":
		return pruneRuns(ctx, engine, args[1:], out)
	case "check-replay":
		if err := registerApproval(engine, io.Discard); err != nil {
			return err
		}
		return engine.CheckReplay(ctx, args[1])
	case "list":
		return listRuns(ctx, engine, args[1:], out)
	default:
		return printResult(ctx, engine, args[1], out)
	}
}

// registerApproval connects worker callbacks to the versioned definition.
func registerApproval(engine *workflow.Engine, out io.Writer) error {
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
	return expenseApproval.Register(engine, actions.run)
}

// printResult reads the persisted reviewers in the order the workflow received them.
func printResult(ctx context.Context, engine *workflow.Engine, id string, out io.Writer) error {
	result, err := expenseApproval.Result(ctx, engine, id)
	if err != nil {
		return err
	}
	if len(result) == 0 {
		_, err := fmt.Fprintln(out, "Review deadline expired")
		return err
	}
	if len(result) != 2 {
		return fmt.Errorf("run %s has %d reviewers, want 2: %w", id, len(result), workflow.ErrState)
	}
	_, err = fmt.Fprintf(out, "Approved by %s, then %s\n", result[0], result[1])
	return err
}

// diagnose prints the revision and redacted facts needed to recover a run.
func diagnose(ctx context.Context, engine *workflow.Engine, id string, out io.Writer) error {
	view, err := engine.InspectRevision(ctx, id)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "%s %s revision=%d guarded=%t due=%v overdue=%s lease_losses=%d %s\n",
		view.Run.Definition, view.Run.Status, view.Revision, view.Guarded, view.Run.DueAt, view.Overdue, view.ClaimLosses, view.Run.Failure); err != nil {
		return err
	}
	for _, checkpoint := range view.Checkpoints {
		if _, err := fmt.Fprintf(out, "%s %s attempts=%d/%d deadline=%v failure=%s\n", checkpoint.Name, checkpoint.Status,
			checkpoint.FailedAttempts, checkpoint.MaxAttempts, checkpoint.Deadline, view.StepFailures[checkpoint.Name]); err != nil {
			return err
		}
	}
	if view.FailedStep != "" {
		if _, err := fmt.Fprintf(out, "failed_step=%q\n", view.FailedStep); err != nil {
			return err
		}
	}
	if issue := view.BadMessage; issue != nil {
		_, err := fmt.Fprintf(out, "incompatible %s=%q checkpoint=%q message_id=%q\n",
			issue.Kind, issue.Name, issue.Checkpoint, issue.MessageID)
		return err
	}
	return nil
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
		if _, err := expenseApproval.Start(ctx, engine, id, id); err != nil {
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
	engine, err := workflow.New(store, workflow.Config{Lease: workerLease})
	if err != nil {
		return err
	}
	if err := registerApproval(engine, out); err != nil {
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
	for _, issue := range page.Skipped {
		logger.Printf("skip %s: %v", issue.ID, issue.Err)
	}
	for _, run := range page.Runs {
		if err := engine.Advance(ctx, run.ID); err != nil {
			return err
		}
	}
	return nil
}

// Output:
// Requested reviews for EXP-42
// Exported EXP-42
// Approved by Priya, then Alex
