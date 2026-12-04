package main

import (
	"context"
	"fmt"
	"log"

	"github.com/goforj/workflow"
)

// Vote is one reviewer's decision on an expense.
type Vote struct {
	Reviewer string
	Decision string
}

const votes = workflow.Inbox[Vote]("expense votes")

// collectVotes waits for two votes and returns them in arrival order.
func collectVotes(run *workflow.Run, _ string) ([]Vote, error) {
	// begin inbox-read
	first, err := votes.Next(run, "first vote")
	if err != nil {
		return nil, err
	}
	second, err := votes.Next(run, "second vote")
	if err != nil {
		return nil, err
	}
	return []Vote{first, second}, nil
	// end inbox-read
}

// main demonstrates a webhook arriving before the first worker pass and another waking the run.
func main() {
	if err := review(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// review starts and resumes the same run through two different deliveries.
func review(ctx context.Context) error {
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	if err != nil {
		return err
	}
	const id = "EXP-42"
	// begin register-result
	const definition = "expense.review.v1"
	if err := workflow.RegisterResult(engine, definition, collectVotes); err != nil {
		return err
	}
	if err := engine.Start(ctx, id, definition, id); err != nil {
		return err
	}
	// end register-result
	if err := votes.Send(ctx, engine, id, "vote-731", Vote{Reviewer: "Priya", Decision: "approved"}); err != nil {
		return err
	}
	if err := engine.Advance(ctx, id); err != nil {
		return err
	}
	waiting, err := engine.Inspect(ctx, id)
	if err != nil {
		return err
	}
	fmt.Printf("%s is %s for %s\n", id, waiting.Status, waiting.WaitingFor)
	// EXP-42 is waiting for second vote

	// begin inbox-send
	// The webhook's event ID makes redelivery safe even after the worker reads the vote.
	if err := votes.Send(ctx, engine, id, "vote-732", Vote{Reviewer: "Alex", Decision: "approved"}); err != nil {
		return err
	}
	// end inbox-send
	if err := engine.Advance(ctx, id); err != nil {
		return err
	}
	// begin engine-result
	var result []Vote
	if err := engine.Result(ctx, id, &result); err != nil {
		return err
	}
	for _, vote := range result {
		fmt.Printf("%s %s %s\n", vote.Reviewer, vote.Decision, id)
	}
	// Priya approved EXP-42
	// Alex approved EXP-42
	// end engine-result
	return nil
}

// Output:
// EXP-42 is waiting for second vote
// Priya approved EXP-42
// Alex approved EXP-42
