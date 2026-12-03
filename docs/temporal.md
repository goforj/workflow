# Run workflows on Temporal

Use the Temporal driver with native Temporal workflow and activity definitions. Supply the SDK client and task queue to `temporal.New`. The SDK client owner controls namespace selection, TLS, authentication, payload conversion, and shutdown. Register definitions under stable names on workers that poll the task queue before starting runs.

The [approval example](../examples/temporal/approval/main.go) connects a native worker and a Workflow client to the same Temporal service. It registers the review workflow, sends a decision signal, and reads the typed result. Run `make test-temporal` from the repository root to start the disposable service and run the example.

## Run operations

- **Start.** Pass the registered definition name and one serializable input. The driver rejects a duplicate workflow ID with `workflow.ErrConflict` while Temporal retains its history. If the start returns `temporal.ErrAcceptanceUnknown`, keep the ID and inspect it before deciding whether to repeat the start.
- **Inspect.** The driver describes the current execution by workflow ID. A run waiting for a timer, activity, or signal appears as `workflow.Running`. Use a Temporal query to expose application-specific progress.
- **Signal.** The driver sends the named value to the current execution. The workflow defines its message schema and handles repeated messages as needed.
- **Cancel.** The driver requests cooperative cancellation. The workflow can perform cleanup before its final status becomes visible.
- **Result.** Read the native result into a pointer, or pass nil to wait for completion. Workflow failures and cancellation preserve the SDK error so callers can inspect their native details.

Durability belongs to the Temporal execution and its event history. Keep external I/O in registered activities and use Temporal's workflow APIs for timing and messaging. Keep activity side effects safe to repeat when retries are enabled.

## Share a Queue worker

With the [GoForj Queue Temporal driver](https://github.com/goforj/queue/blob/v0.3.2/docs/temporal.md), register the native workflow and activities in the queue's `Config.Register` callback. Obtain its client with `temporalqueue.Client(q)` and the workflow task queue with `temporalqueue.WorkerRouting(q)`. Pass the borrowed client and `routing.WorkflowTaskQueue` to `temporal.New`. Let the Queue resource shut down its SDK client and workers.

The real-service tests start a native approval, wait for Temporal to commit the approval timer, and kill the worker. A decision arrives while the worker is down. The replacement worker returns the approval result and preserves the completed notification activity. A separate compatibility test runs an ordinary Queue job and a native workflow through one released Queue worker.
