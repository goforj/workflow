package main

import (
	"context"
	"errors"
	"expvar"
	"log"
	"time"

	"github.com/goforj/workflow"
)

const workerConcurrency = 4
const workerLease = time.Minute

var workerMetrics = expvar.NewMap("workflow_worker")

// work delegates polling and draining to the same worker applications can use.
func work(ctx context.Context, engine *workflow.Engine, logger *log.Logger) error {
	engine.SetObserver(func(_ context.Context, event workflow.Event) {
		if event.Run.Status == workflow.Failed && event.Previous != workflow.Failed {
			workerMetrics.Add("runs_failed", 1)
			logger.Printf("run=%q revision=%d failure=%q", event.Run.ID, event.Revision, event.Run.Failure)
		}
	})
	defer logger.Printf("workflow worker metrics: %s", workerMetrics)
	// begin run-worker
	worker, err := workflow.NewWorker(engine, workflow.WorkerConfig{
		Concurrency:  workerConcurrency,
		DrainTimeout: 15 * time.Second,
		Observe: func(event workflow.WorkerEvent) {
			recordWorkerEvent(workerMetrics, logger, event)
		},
	})
	if err != nil {
		return err
	}
	return worker.Run(ctx)
	// end run-worker
}

// recordWorkerEvent counts bounded categories and keeps run IDs in logs.
func recordWorkerEvent(metrics *expvar.Map, logger *log.Logger, event workflow.WorkerEvent) {
	switch event.Operation {
	case "poll":
		metrics.Add("polls", 1)
		metrics.Add("due_candidates", int64(event.Due))
	case "skip":
		metrics.Add("skipped_runs", 1)
	case "advance":
		metrics.Add("advances", 1)
		metrics.Add("admission_lag_ms", max(0, event.Lag.Milliseconds()))
		if event.Lag > time.Second {
			metrics.Add("admission_over_one_second", 1)
		}
	}
	if event.Err != nil {
		metrics.Add(event.Operation+"_errors", 1)
		if errors.Is(event.Err, workflow.ErrDefinition) {
			metrics.Add("missing_definitions", 1)
		}
		if errors.Is(event.Err, workflow.ErrLeaseLost) {
			metrics.Add("lease_losses", 1)
		}
		logger.Printf("operation=%s run=%q error=%v", event.Operation, event.RunID, event.Err)
	}
}
