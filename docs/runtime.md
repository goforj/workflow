# Workflow runtime

## Checkpoints

Workflow invokes a registered function from the top on every advance. Put external reads and writes inside named `Run.Do` or `Step` calls. Branch on the run input or a recorded result. Keep a name unique within a run, including names produced in loops. Return errors from workflow operations to the engine so it can park the run or record the failure. Represent business decisions as typed results so replay takes the same branch.

Use durable step names in code changes. Renaming a step gives it a new checkpoint identity. Keep recorded result types compatible with previously stored JSON. Register a new definition name for incompatible changes and keep the previous definition available until its runs finish. Deploy retry-aware workers before using scheduled step retries or cancellation. Those operations can write version 2 state, which older workers cannot read.

If a worker exits after an external side effect but before saving the checkpoint, the next worker can call the step again. Use the run ID and step name as an idempotency key at the service performing the side effect. Record only the values the workflow needs to branch later.

## Scheduling and recovery

The store atomically commits the next deadline and run state. A parked timer keeps its original deadline. A signal can arrive before the run reaches the corresponding wait. Each signal name accepts one value per run, and an identical encoded value can be sent again. The worker persists the choice between a signal accepted before the deadline and a timeout.

The Queue adapter submits due run IDs. Schedule periodic scans even if another caller dispatches after sending a signal. Multiple scans can submit the same ID, so a worker claims the stored record before running it. A claimed run is due again after its lease expires. The store rejects stale worker writes after a new claim. If a worker cannot find a definition, the run becomes due again when that claim expires. Other runs can advance while the registration is fixed. Set the lease long enough for one advance, and pass the supplied context through to I/O.

Use `Adapter.WithPublisher` when the queue requires an explicit destination or when the scheduler publishes through a producer-only handle. The adapter keeps the worker registration on the original queue.

Use `WithRetry` on a step to record failures and park the run until its backoff expires. Attempts count the initial call. If a worker exits before committing the failed attempt, the failure cannot consume the saved attempt budget. A worker shutdown also leaves that budget available for recovery.

Use `Engine.InspectRun` to read the run status and saved checkpoints from one revision. Checkpoints appear in name order. Inspection includes wait deadlines and recorded retry counts. It omits inputs, results, and signal values. An operation that fails before saving a checkpoint is visible through the run's failure category. Application logs own the error details.

`Engine.Retry` makes a failed run due again under the same ID. It gives failed steps a new attempt budget and keeps completed checkpoints. The worker still advances the run through its normal scheduling path.

Use `Engine.Cancel` to clear a pending wake-up and revoke the worker's claim. Repeating cancellation is safe. An external call already in progress can still complete. The canceled worker cannot commit its result or begin another step.

## Storage

The SQLite store uses WAL mode and a local database file. Back up the database with a SQLite-aware backup procedure. Keep the database on a filesystem SQLite supports. Open the same file when restarting a worker. Use the memory store for isolated tests and process-local runs.

Workflow encodes inputs, results, and signal values as JSON. Each value can contain up to 16 KiB of encoded data. Each run can retain 128 named operations and 128 signals. Keep sensitive business data in the application database and pass its identifiers into the workflow. The application owns access control for result, signal, and retry endpoints.

## Run results

Use `RegisterResult` for definitions that return a value and an error. The worker saves the JSON value in the same store update as the completed status. Oversized or unencodable results fail the run. Keep registered result types compatible with saved JSON while applications still need to read those results.

`Engine.Result` reads the saved result into a non-nil pointer. It returns `ErrClosed` unless the run is complete. A run completed by `Register`, including existing records, returns `ErrNoResult`. An explicit JSON `null` is a recorded result. `Inspect` continues to report status without exposing result payloads.
