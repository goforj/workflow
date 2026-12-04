package main

import (
	"context"
	"time"

	"github.com/goforj/workflow"
)

const approvalDefinition = "expense.reviews.v2"
const approvalRetryDelay = time.Second
const reviews = workflow.Inbox[string]("reviews")

const expenseApproval = workflow.Definition[string, []string](approvalDefinition)

type approval struct {
	notify func(context.Context, string) error
	export func(context.Context, string) error
}

// run saves the notification and the two review positions before exporting the expense.
func (a approval) run(run *workflow.Run, expense string) ([]string, error) {
	// begin database-request-reviews
	if err := run.Do("request reviews", func(ctx context.Context) error {
		// Pass the step's idempotency key to a real notification service.
		return a.notify(ctx, expense)
	}); err != nil {
		return nil, err
	}
	// end database-request-reviews

	// An expired review completes the run without exporting the expense.
	// begin database-first-review
	first, received, err := reviews.NextWithin(
		run, "first review", 48*time.Hour,
	)
	if err != nil || !received {
		return nil, err
	}
	// end database-first-review

	second, received, err := reviews.NextWithin(run, "second review", 48*time.Hour)
	if err != nil || !received {
		return nil, err
	}

	// begin database-export
	if err := run.Do(
		"export expense",
		func(ctx context.Context) error { return a.export(ctx, expense) },
		workflow.WithRetry(2, approvalRetryDelay),
	); err != nil {
		return nil, err
	}
	// end database-export

	return []string{first, second}, nil
}
