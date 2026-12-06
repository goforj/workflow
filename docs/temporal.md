# Run workflows on Temporal

Use the Temporal driver with native Temporal workflow and activity definitions. Supply the SDK client and task queue to `temporal.New`. The SDK client owner controls namespace selection, TLS, authentication, payload conversion, and shutdown. Register definitions under stable names on workers that poll the task queue before starting runs.

The [approval example](../examples/temporal/approval/main.go) connects a native worker and a Workflow client to the same Temporal service. It registers the review workflow, sends a decision signal, and reads the typed result. Run `make test-temporal` from the repository root to start the disposable service and run the example.

## Run operations

- **Start.** Pass the registered definition name and one serializable input. The driver rejects a duplicate workflow ID with `workflow.ErrConflict` while Temporal retains its history. If the start returns `temporal.ErrAcceptanceUnknown`, keep the ID and inspect it before deciding whether to repeat the start.
- **Inspect.** The driver describes the current execution by workflow ID. A run waiting for a timer, activity, or signal appears as `workflow.Running`. Use a Temporal query to expose application-specific progress.
- **Signal.** The driver sends the named value to the current execution. The workflow defines its message schema and handles repeated messages as needed.
- **Cancel.** The driver requests cooperative cancellation. The workflow can perform cleanup before its final status becomes visible.
- **Result.** Wait for the current native execution chain and decode its result into a pointer. Pass nil to wait without decoding. Use `WaitResult` with an exact execution reference to stop at the selected run even if it retries or continues as new. Workflow failures and cancellation preserve the SDK error so callers can inspect their native details.

When acting on an execution returned by `ListExecutions`, pass its `Ref` to `SignalExecution` or `CancelExecution`. Both require the workflow ID and native run ID and target that execution even when a newer execution shares the same workflow ID.

Durability belongs to the Temporal execution and its event history. Keep external I/O in registered activities and use Temporal's workflow APIs for timing and messaging. Keep activity side effects safe to repeat when retries are enabled.

For an application outbox, keep the namespace, workflow ID, definition, and original input with the submission. After an unconfirmed start, resolve the exact execution and check the definition and input in its start history with the application's payload converter. Mark the entry delivered only after verifying the intended submission. A duplicate-ID conflict alone identifies an occupied ID. Keep mismatches visible for operator review.

Use the same SDK client directly for queries, updates, start options such as execution timeouts and search attributes, schedules, or native administration. In the workflow definition, use the SDK for child workflows, worker versioning, and Continue-As-New. [Temporal Go SDK client API](https://github.com/temporalio/sdk-go/blob/v1.45.0/client/client.go) · [Temporal Go workflow guide](https://docs.temporal.io/develop/go/workflows)

## Inspect failed executions

Use `ListExecutions` to discover runs within the SDK client's namespace. Filter by exact definition, native Temporal status, or task queue. Pass the returned token with the same filters and page size to read the next page. The driver matches names containing double quotes or backslashes after retrieving each service page, because SQL Visibility stores can escape those characters differently. Follow the continuation token even when a page contains zero matches. Temporal updates its Visibility index asynchronously, so new status changes take time to appear there.

Use the workflow ID and run ID from the list to call `InspectExecution`. It reads the execution's metadata and summarizes activities in scheduling order. A pending activity's attempt number comes from Describe. For a settled activity, the attempt number comes from the recorded start event. A zero attempt means Temporal supplied no count. Activity failures show the outcome and retry state. The view omits input and result payloads, memo values, and provider error messages.

The inspection stops at the history length reported by Describe to keep later events out of the view. It returns `workflow.ErrLimit` for histories above 50,000 events or 64 MiB of recorded history. The SDK remains available for raw event history and for operator tooling that works with longer runs.

Run the [failed approval example](../examples/temporal/approval/diagnose.go) against a development Temporal service.

```sh
go -C examples/temporal run ./approval -diagnose
```

```text
expenses.request-approval.v1: failed after 3 attempts
```

## Recover a failed execution

After you fix the cause of an activity failure, configure the operator client with `WithResetCoordinator`. The coordinator reserves exclusive ownership of the namespace and workflow ID before the preflight read. Call `ResetFailedExecution` with the failed run's exact workflow ID and run ID, its namespace, an audit reason, and a request ID you can reuse after a lost response. A client without a coordinator returns `workflow.ErrUnsupported`.

Set `WorkflowTaskFinishEventID` to the activity summary's `WorkflowTaskCompletedEventID`. Temporal creates a new run under the same workflow ID and retains history before the selected event. Completed activities in that history reuse their recorded results. Activities scheduled by the selected workflow task or any later task can execute again. Signals, updates, Nexus operations, and cancellation requests after the boundary are excluded from reapplication.

The driver checks that the supplied run is still the current failed run. It returns `workflow.ErrConflict` when another run is current and `workflow.ErrClosed` when the current run has a different status. Temporal can terminate a newer run if it becomes current between the check and the reset. Every path that can replace the workflow ID, including native SDK and administrative commands, needs the same coordination policy. A single-process lock fits the example because it owns its generated workflow ID for the entire run. For shared operation, give the maintenance process exclusive ownership or use coordination shared by all writers.

If the reset callback returns `temporal.ErrResetAcceptanceUnknown`, keep ownership while you inspect the current execution. If it changed, read the replacement history and verify the reset marker, boundary, base run ID, and replacement run ID. If the original failed run remains current, reconcile the same request ID and boundary under that ownership. Use a new request ID for a new operator decision.

Run the recovery example against a development Temporal service. It fixes a simulated ledger outage, resets the failed expense export, and gets the result from the replacement run. The recorded approval and the completed notification activity carry over.

```sh
go -C examples/temporal run ./approval -recover
```

```text
expenses.export-approved.v1 failed after 3 attempts
Recovered EXP-42 in a new run after 4 total export attempts
Sent 1 approval notification
```

See the [runnable recovery example](../examples/temporal/approval/recover.go) for the boundary selection and replacement run checks.

<a id="share-a-queue-worker"></a>

## Run alongside Queue workers

The [GoForj Queue Temporal driver](https://github.com/goforj/queue/blob/v0.5.0/docs/temporal.md) transports ordinary Queue jobs. Create an application-owned SDK worker for native workflows and activities, and give it a task queue separate from Queue's job transport. Register native definitions on that worker before starting runs. Pass its SDK client and task queue to `temporal.New`.

You can borrow Queue's SDK client with `temporalqueue.Client(q)`. The [interoperability test](../integration/temporalqueue/interop_test.go) starts an application-owned worker on a separate task queue and runs both a Queue job and a native workflow through the same client. Stop the application-owned worker before shutting down Queue, because Queue owns that client. With an application-owned SDK client, stop every worker that borrows it before closing it.

When upgrading from Queue v0.4.1, move `Config.Register` registrations to the application-owned SDK worker for new executions. Keep compatible workers polling the old task queue until existing native executions finish. Changing a new execution's task queue does not move an existing execution. Follow the [Queue cutover guide](https://github.com/goforj/queue/blob/v0.5.0/docs/direct-delivery-migration.md#queue-v041-orchestration-cutover) for Queue's retired orchestration APIs.

The ordinary [Workflow Queue adapter](../adapter/queue/queue.go) still dispatches advancement jobs through Queue. Workflow's store owns checkpoints and scheduling on that path. The [adapter integration test](../integration/temporalqueue/adapter_test.go) runs it over Queue's Temporal job transport.

Run `make test-temporal` to exercise both paths against a disposable Temporal service. The native approval tests wait for Temporal to commit the approval timer and kill the application worker. A decision arrives while the worker is down. The replacement worker returns the approval result and preserves the completed notification activity. The suite also exercises pending and exhausted attempts and discovers failed approvals through filtered, paginated Visibility reads.
