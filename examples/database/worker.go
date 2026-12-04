package main

import (
	"context"
	"log"
	"time"

	"github.com/goforj/workflow"
)

const workerConcurrency = 4
const workerLease = time.Minute

// work delegates polling and draining to the same worker applications can use.
func work(ctx context.Context, engine *workflow.Engine, logger *log.Logger) error {
	// begin run-worker
	worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{
		Concurrency: workerConcurrency,
		Observe: func(event workflow.WorkerEvent) {
			if event.Err != nil {
				logger.Printf("%s %s: %v", event.Operation, event.RunID, event.Err)
			}
		},
	})
	if err != nil {
		return err
	}
	return worker.Run(ctx)
	// end run-worker
}
