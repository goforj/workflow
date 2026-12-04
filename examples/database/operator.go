package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/goforj/workflow"
)

type skippedRun struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// listRuns prints a bounded JSON page including the cursor and any unreadable rows.
func listRuns(ctx context.Context, engine *workflow.Engine, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("list", flag.ContinueOnError)
	flags.SetOutput(out)
	definition := flags.String("definition", "", "workflow definition name")
	status := flags.String("status", "", "workflow status")
	after := flags.String("after", "", "cursor from the previous page")
	limit := flags.Int("limit", 50, "maximum rows to examine")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return workflow.ErrInvalid
	}
	page, err := engine.SearchRuns(ctx, workflow.ListOptions{
		Definition: *definition, Status: workflow.Status(*status), AfterID: *after, PageSize: *limit,
	})
	if err != nil {
		return err
	}
	skipped := make([]skippedRun, 0, len(page.Skipped))
	for _, issue := range page.Skipped {
		skipped = append(skipped, skippedRun{ID: issue.ID, Reason: issue.Err.Error()})
	}
	return json.NewEncoder(out).Encode(struct {
		Runs    []workflow.Snapshot `json:"runs"`
		Next    string              `json:"next_after_id,omitempty"`
		Skipped []skippedRun        `json:"skipped,omitempty"`
	}{Runs: page.Runs, Next: page.NextAfterID, Skipped: skipped})
}

// pruneRuns removes payloads from a bounded batch of runs finished by the cutoff.
func pruneRuns(ctx context.Context, engine *workflow.Engine, cutoff, limit string, out io.Writer) error {
	through, err := time.Parse(time.RFC3339, cutoff)
	if err != nil {
		return fmt.Errorf("parse prune cutoff: %w", err)
	}
	count, err := strconv.Atoi(limit)
	if err != nil || count < 1 {
		return fmt.Errorf("prune limit must be positive: %w", workflow.ErrInvalid)
	}
	purged, err := engine.Prune(ctx, through, count)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "Pruned %d runs\n", purged)
	return err
}
