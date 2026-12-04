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
// begin database-definition
func (a approval) run(run *workflow.Run, expense string) ([]string, error) {
	if err := run.Do("request reviews", func(ctx context.Context) error {
		// Pass the step's idempotency key to the notification service in an application.
		return a.notify(ctx, expense)
	}); err != nil {
		return nil, err
	}
	// An expired review is a business result. It should replay without retrying.
	first, received, err := reviews.NextWithin(run, "first review", 48*time.Hour)
	if err != nil || !received {
		return nil, err
	}
	second, received, err := reviews.NextWithin(run, "second review", 48*time.Hour)
	if err != nil || !received {
		return nil, err
	}
	if err := run.Do("export expense", func(ctx context.Context) error {
		return a.export(ctx, expense)
	}, workflow.WithRetry(2, approvalRetryDelay)); err != nil {
		return nil, err
	}
	return []string{first, second}, nil
}

// end database-definition
