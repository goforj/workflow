package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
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

// pruneRuns removes payloads in finish order and reports where to resume.
func pruneRuns(ctx context.Context, engine *workflow.Engine, args []string, out io.Writer) error {
	through, err := time.Parse(time.RFC3339Nano, args[0])
	if err != nil {
		return fmt.Errorf("parse prune cutoff: %w", err)
	}
	count, err := strconv.Atoi(args[1])
	if err != nil || count < 1 || count > 200 {
		return fmt.Errorf("prune limit must be from 1 to 200: %w", workflow.ErrInvalid)
	}
	var after workflow.FinishedCursor
	if len(args) == 3 {
		timestamp, encodedID, ok := strings.Cut(args[2], "/")
		at, timeErr := time.Parse(time.RFC3339Nano, timestamp)
		id, decodeErr := base64.RawURLEncoding.DecodeString(encodedID)
		if !ok || timeErr != nil || at.IsZero() || decodeErr != nil {
			return fmt.Errorf("invalid prune cursor: %w", workflow.ErrInvalid)
		}
		after = workflow.FinishedCursor{FinishedAt: at, ID: string(id)}
	}
	// begin prune-page
	page, pruneErr := engine.PrunePage(ctx, through, after, count)
	if _, err := fmt.Fprintf(out, "Pruned %d runs\n", page.Purged); err != nil {
		return errors.Join(pruneErr, err)
	}
	for _, issue := range page.Skipped {
		if _, err := fmt.Fprintf(out, "Skipped %q (%v)\n", issue.ID, issue.Err); err != nil {
			return errors.Join(pruneErr, err)
		}
	}
	// end prune-page
	if !page.Next.FinishedAt.IsZero() {
		encodedID := base64.RawURLEncoding.EncodeToString([]byte(page.Next.ID))
		_, err := fmt.Fprintf(out, "Next cursor %s/%s\n", page.Next.FinishedAt.Format(time.RFC3339Nano), encodedID)
		return err
	}
	return pruneErr
}
