package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/goforj/workflow"
)

const workerConcurrency = 4
const workerLease = time.Minute

// work polls one bounded page at a time. Shutdown stops admission and lets
// the active advances finish within their workflow leases.
func work(ctx context.Context, engine *workflow.Engine, logger *log.Logger) {
	const minDelay, maxDelay = 100 * time.Millisecond, 2 * time.Second
	delay := minDelay
	options := workflow.DueOptions{PageSize: workerConcurrency, RegisteredOnly: true}
	for ctx.Err() == nil {
		page, err := engine.ListDue(ctx, options)
		if err != nil {
			if ctx.Err() == nil {
				logger.Printf("scan due workflows: %v", err)
			}
		} else {
			err = advancePage(ctx, engine, page, logger)
			options.After = page.Next
			if err != nil {
				logger.Printf("advance due workflows: %v", err)
			} else if len(page.Runs) > 0 || !page.Next.DueAt.IsZero() {
				delay = minDelay
				continue
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			delay = min(delay*2, maxDelay)
		}
	}
}

// advancePage starts at most one goroutine for each candidate in the bounded page.
func advancePage(ctx context.Context, engine *workflow.Engine, page workflow.DuePage, logger *log.Logger) error {
	for _, issue := range page.Skipped {
		logger.Printf("skip %s: %v", issue.ID, issue.Err)
	}
	var active sync.WaitGroup
	failures := make([]error, len(page.Runs))
	for i, run := range page.Runs {
		active.Go(func() {
			if ctx.Err() == nil {
				advance, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerLease)
				defer cancel()
				if err := engine.Advance(advance, run.ID); err != nil {
					failures[i] = fmt.Errorf("%s: %w", run.ID, err)
				}
			}
		})
	}
	active.Wait()
	return errors.Join(failures...)
}
