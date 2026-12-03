# Choose a Workflow runtime

GoForj Workflow supports two application paths. Use registered Go functions and a local store for a small durable process, or register native Temporal workflows and activities when you already operate Temporal or need its execution model. A shared `workflow.Client` lets application code start, inspect, signal, and cancel named runs. The execution model and delivery guarantees still belong to the chosen backend.

## Authoring and durability

| Scenario | GoForj embedded | Temporal Go SDK through the native driver |
| --- | --- | --- |
| Define and start an approval | Register a typed function under a stable name. Pass application data and an explicit run ID. Repeating the same ID, definition, and JSON input is idempotent until purge. | Register a native function on an SDK worker. The GoForj starter supplies one input and rejects duplicate IDs during Temporal's retention window. Use the SDK for other start policies, arguments, metadata, and timeouts. |
| Send an email or charge a card | `Run.Do` and `Step` checkpoint effects or typed values. `CurrentStep` supplies a stable key for deduplicating external writes. A crash before checkpointing can repeat the call. | Activities execute outside deterministic workflow code. Use an activity's identity or a business key with an idempotent external service. |
| Handle a dependency failure | `WithRetry` parks the run for fixed backoff. `WithTimeout` applies to each callback context. `Permanent` saves a failure without scheduling another try. One advance runs within the configured worker lease. | Activities have schedule and execution timeouts, backoff policies, heartbeats, and non-retryable errors. [Activity timeouts and retry policies](https://docs.temporal.io/develop/go/activities/timeouts) |
| Wait for a webhook or approval | A typed `Signal[T]` can arrive early. `Await` parks with no deadline and `Wait` parks until the value or deadline. A name accepts one encoded value per run. | Signals support repeated asynchronous messages. Queries expose workflow state and Updates let clients receive an acknowledgement and result of a state change. [Workflow message passing](https://docs.temporal.io/develop/go/workflows/message-passing) |
| Run work concurrently or start child work | A definition executes one sequence of checkpoints per advance. Use the native driver for durable fan-out, child workflows, and long-running activities. | Native workflow coroutines, selectors, and child workflows coordinate durable work across workers. |
| Deploy with unfinished runs | Replay calls the current definition and matches checkpoint names. Keep stored JSON compatible and register a new definition name for incompatible changes. | Replay checks workflow commands against event history. Use patching and Worker Versioning for incompatible changes, and Continue-As-New for workflows that need fresh history. [Workflow definition compatibility](https://docs.temporal.io/workflow-definition) · [Continue-As-New](https://docs.temporal.io/develop/go/workflows/continue-as-new) |

## Operations and testing

| Scenario | GoForj embedded | Temporal Go SDK through the native driver |
| --- | --- | --- |
| Recover after a worker or queue outage | Run state and deadlines commit together. A periodic `Due` scan rediscovers work and compare-and-swap claims fence stale workers. SQLite survives process restarts on one host. | The service persists history and owns timers and task delivery. The native driver can share a worker with GoForj Queue. |
| Diagnose and repair a failed run | List by definition and status, inspect saved checkpoints, and retry under the same ID while keeping successful work. Cancel revokes the worker's right to save progress. | List through Visibility, inspect activities from Describe and history, and signal or cancel an exact execution. `ResetFailedExecution` creates a new run at a chosen event boundary. Use the SDK or Temporal tooling for raw history and broader administration. |
| Control retention | Explicit `Purge` removes payloads and checkpoints from a finished run while reserving its ID. Applications decide when to purge. Listing uses bounded ID scans. | Namespace retention governs closed histories. The SDK and service expose Visibility and native administration. |
| Observe application progress | Status and checkpoint summaries show the recorded state. Step contexts provide attempt information to application logs and tracing. | The SDK exposes metrics, logging, interceptors, queries, and search attributes. Temporal tooling provides history and task queue inspection. |
| Test both the happy path and recovery | The harness drives the real embedded engine with a controlled clock. SQLite tests reopen the store and exercise worker process failure. The Temporal suite starts a real disposable service and runs native workers. | Temporal has a mocked or time-skipping test environment and tools to replay recorded history. [Temporal testing suite](https://docs.temporal.io/develop/go/best-practices/testing-suite) |

## Library priorities

The embedded path is for checkpointed, sequential business flows. The next useful addition is a durable inbox for workflows that need repeated messages. It needs explicit ordering, message IDs for redelivery, and a bound on accumulated values. Keep typed one-shot signals for approvals and single replies.

Automatic age-based retention needs an index for finished runs, a batch budget, and a policy for how long purged IDs stay reserved. Before adding more stores, add a shared conformance suite so their claim, ownership, and wake-up semantics can be checked against the same contract.

Use the native SDK when an application needs Query or Update handlers, Schedules, child workflows, Continue-As-New, or Activity heartbeats. These features work alongside `temporal.New` on the same SDK client. Signed HTTP callbacks and framework transaction integration sit at the application boundary.

For deployment and recovery details, see the runtime guides. [Embedded runtime contract](runtime.md) · [Temporal operator guide](temporal.md)
