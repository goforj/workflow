# Workflow runtime

## Checkpoints

Workflow invokes a registered function from the top on every advance. Put external reads and writes inside named `Run.Do` or `Step` calls. Branch on the run input or a recorded result. Keep a name unique within a run, including names produced in loops. Return errors from workflow operations to the engine so it can park the run or record the failure. Represent business decisions as typed results so replay takes the same branch.

Use stable step names in code changes. Renaming a step gives it a new checkpoint identity. Keep result and message types compatible with previously stored JSON. Register a new definition name for incompatible changes and keep the previous definition available until its runs finish. Deploy the current library to all producers and workers sharing a store before using inboxes. Inboxes write version 4 state, which earlier binaries reject with `ErrState`.

If a worker exits after an external side effect but before saving the checkpoint, the next worker can call the step again. Call `CurrentStep(ctx)` inside `Run.Do` or `Step` and pass its `Key` to the external service. The key stays stable across automatic attempts, lease recovery, and `Engine.Retry`. Namespace the key if multiple workflow stores send writes to the same service. `Attempt` starts at one and can repeat when the previous worker exits before saving its failure.

## Scheduling and recovery

The store atomically commits the next deadline and run state. A parked timer keeps its original deadline. A signal can arrive before the run reaches the corresponding wait. Each signal name accepts one value per run, and an identical encoded value can be sent again. Declare a named `Signal[T]` to share the payload type between the sender and the workflow. Use `Signal.Await` to wait indefinitely or `Signal.Wait` to set a deadline. The worker persists the choice between a signal accepted before the deadline and a timeout. A run parked in `Await` has no scheduled wake-up until the matching value arrives.

Use an `Inbox[T]` for several messages sent to the same run. Each send has an application-owned message ID. Repeating an ID with the same encoded value succeeds until purge. A different value for an existing ID returns `ErrConflict`. `Inbox.Next` reads messages in commit order and parks when the inbox is empty. Give every read its own checkpoint name, including reads inside loops. The cursor and checkpoint commit together, so replay reuses the original message. Keep existing reads in order when deploying changes to a workflow with runs in flight. Each run holds up to 128 messages across its inboxes, including messages read earlier. Use native Temporal messaging and Continue-As-New for streams that need multiple run histories.

The Queue adapter reserves a publication attempt in the workflow store before submitting a due run ID. Schedulers using the same store share the reservation. If a publication is missed or its acknowledgement is lost, a subsequent scan can retry after 30 seconds by default. Use `WithRedeliveryDelay` on each scheduler to choose a window that fits your queue latency and recovery needs. Keep scans running while a queue has a backlog. If a queued job arrives after its window and a second job was published, the worker claims the stored record before running it so duplicate deliveries are safe.

A publication reservation leaves the workflow deadline available to direct workers. The reservation clears when a worker claims the run or a transition reschedules it. If a worker dies, the run is due again when its execution lease expires, and the store fences stale worker writes. A worker checks that it has the definition before claiming the run. Set the lease long enough for one advance, and pass the supplied context through to I/O. During a rolling upgrade, earlier engines can read these records. Earlier schedulers can publish outside the reservation window, and earlier writers can discard the reservation when they update a run.

Use `Engine.ListDue` for a bounded scan with the memory and SQL stores. Set `RegisteredOnly` for a worker that advances its own runs. Report `Skipped` entries and follow `Next` even if `Runs` is empty. A zero `Next` ends the scan. Start the next polling cycle with a fresh cursor so runs that become due during a scan are picked up. `ErrStateVersion` identifies a run written by a newer engine. The Queue adapter remembers the cursor between calls, reports unreadable rows, and continues through later batches. Custom stores can implement `DueScanner` to support this path. `Engine.Due` remains available for raw scheduled IDs.

Workflow uses the producer's or worker's clock for signal arrival, timers, and leases. The database compares the deadlines supplied by the engine. Synchronize the clocks of every process sharing a store. With stable offsets, a worker can see a deadline early or late by the difference between its clock and the clock that wrote it. Exact comparisons require agreement between those clocks. Account for your measured clock difference in timer tolerances and reserve enough lease time for the longest advance plus that difference. The store revision still fences writes if another worker takes over early. External steps should use idempotency keys because an effect can outlive the claim that started it.

Use `Adapter.WithPublisher` when the queue requires an explicit destination or when the scheduler publishes through a producer-only handle. The adapter keeps the worker registration on the original queue.

Use `WithRetry` on a step to record failures and park the run until its backoff expires. Attempts count the initial call. `WithTimeout` sets a deadline on each callback's context. The timeout must be shorter than the worker lease. An invalid timeout fails the run before calling the step. Budget the lease for one advance, including claim storage and observer delivery, and make callbacks honor the context.

A step deadline spends an attempt while the worker still owns the run. Lease expiry returns `ErrLeaseLost` from `Advance` and leaves the claim due for recovery. A caller deadline or shutdown interrupts the advance with its context error. If the worker exits or loses its claim before committing a failure, the saved attempt budget stays available. Use `Permanent(err)` when another automatic attempt would have the same outcome. Invalid step output encoding also stops automatic retries. Branch on `ErrPermanent` or `ErrAttemptsExhausted` for saved failures. To branch on business details during replay, save a typed step result that describes the decision.

Use `Engine.ListRuns` to find runs by definition and status with the memory and SQL stores. Pages use an ascending run ID cursor and bound the number of rows examined. Pass `NextAfterID` with the same filters even when no runs match on a page. A custom store implements `RunScanner` to support listing.

Use `Engine.InspectRun` to read the run status and saved checkpoints from one revision. Checkpoints appear in name order. Inspection includes wait deadlines and recorded retry counts. It omits inputs, results, and signal values. An operation that fails before saving a checkpoint is visible through the run's failure category. Application logs own the error details.

`Engine.Retry` makes a failed run due again under the same ID. It gives failed steps a new attempt budget and keeps completed checkpoints. The worker still advances the run through its normal scheduling path.

Use `Engine.Cancel` to clear a pending wake-up and revoke the worker's claim. Repeating cancellation is safe. An external call already in progress can still complete. The canceled worker cannot commit its result or begin another step.

Register `Engine.SetObserver` on each producer and worker whose lifecycle changes you want to observe. The callback receives a snapshot, previous status, timestamp, and revision after an acknowledged commit. A purge sets `Event.Purged`. Concurrent operations can invoke the observer concurrently, and their events can arrive in a different order from their revisions. Keep callbacks short and safe to call concurrently. Use store inspection to recover durable state after a process exits between committing a change and invoking the observer.

## Run a database worker

Run `go -C examples run ./database` for the approval demo in a temporary SQLite file. To run the producer and worker separately, use the same absolute database path in both terminals. For PostgreSQL or MySQL, set `WORKFLOW_SQL_DRIVER` to `postgres` or `mysql` and set `WORKFLOW_SQL_DSN` to the connection string for your database. The example's `start` command prepares the schema. [Database program](../examples/database/main.go)

```sh
export WORKFLOW_SQL_DRIVER=sqlite
export WORKFLOW_SQL_DSN="/tmp/workflow-approval.db"
go -C examples run ./database start EXP-42
go -C examples run ./database work
```

When the worker requests reviews, stop it with Ctrl-C. The worker stops claiming work and drains active advances within their configured deadlines. Send the first review twice with the same message ID, then start a replacement worker.

```sh
go -C examples run ./database review EXP-42 review-1 Priya
go -C examples run ./database review EXP-42 review-1 Priya
go -C examples run ./database work
```

In the other terminal, wait for `inspect` to show `waiting second review`. Send the second review, then read the result once `inspect` shows `completed`.

```sh
go -C examples run ./database inspect EXP-42
go -C examples run ./database review EXP-42 review-2 Alex
go -C examples run ./database result EXP-42
```

The saved result is `Approved by Priya, then Alex`. The worker polls up to four due runs per page and backs off when idle or after a transient error. It follows the cursor across skipped runs so a worker can still find compatible work in later pages.

## Recover a write after a lost acknowledgement

When the store returns an error from an attempted write, `errors.Is(err, workflow.ErrCommitUnknown)` identifies an unconfirmed commit. The error also wraps the store error. An input or state rejection detected before the write, such as an identity conflict or a retry on a running workflow, has its own error. If the process exited before reporting an outcome, use the same recovery procedure.

Repeat `Start` with the same run ID, definition, and encoded input. Repeat a signal with the same name and value. Repeat an inbox send with the same message ID and value. A replay that succeeds confirms the operation is stored. After purge, the run ID stays reserved and its earlier inputs and messages are unavailable for reconciliation.

Generate and retain an application-owned command ID before calling `Engine.RetryWithID`. After an unconfirmed write, call it again with the same run ID and command ID. Workflow stores the receipt with the retry. An accepted command returns success on replay even if a worker already advanced the run and it failed again. A command with no receipt applies to the current failure. Use a fresh command ID when an operator chooses to retry a new failure. A run retains up to 128 retry receipts until purge. `RetryWithID` writes version 5 state. Upgrade workers and producers sharing the store before using it.

After an unconfirmed `Engine.Retry` without a command ID, inspect the latest run and its checkpoints. A run may have failed again since the attempted retry. Issue another retry only when you intend to reopen the current failure.

## Storage

The SQLite store uses WAL mode and a local database file. Its Go driver embeds SQLite, which the suite verified at version 3.54.1. Back up the database with a SQLite-aware backup procedure. Keep the database on a filesystem SQLite supports. Open the same file when restarting a worker. Use the memory store for isolated tests and process-local runs.

The PostgreSQL and MySQL stores borrow a `*sql.DB`. Configure the pool with your database driver and close it after workers and producers stop. Call the selected Workflow driver's `Migrate(ctx, db)` during setup, or apply its `SchemaV1` through your migration tool. After setup, pass the pool to `postgres.New(db)` or `mysql.New(db)`. Use one PostgreSQL search path or MySQL database for each set of producers and workers sharing workflow IDs. The container suite runs PostgreSQL 16.16 and MySQL 8.4.13 with InnoDB. Both store IDs as byte strings and deadlines as integer nanoseconds, so ordering stays consistent across database collations and timezone settings.

Keep MySQL autocommit enabled so each revision write commits as a single statement. [MySQL autocommit](https://dev.mysql.com/doc/refman/8.4/en/innodb-autocommit-commit-rollback.html)

Take a consistent database backup that includes the Workflow tables. For bare-database recovery, stop Workflow producers and workers before restoring a backup, then restart them against the restored database. If Queue delivers work, keep the periodic due scan running so it can find backlog and missed jobs after recovery. Use Temporal's own persistence and recovery procedures for native Temporal workflows.

`Engine.Start` and message writes use the workflow store's pool. If an application write and a workflow start or message must be coordinated, write an outbox entry in the same transaction as the application data. Have the relay submit the workflow operation with a stable ID and mark the entry delivered after the operation succeeds. If the relay exits between those actions, the same ID lets it reconcile by repeating the operation. [Write recovery](#recover-a-write-after-a-lost-acknowledgement)

Workflow encodes inputs, results, and signal values as JSON. Each value can contain up to 16 KiB of encoded data. Each run can retain 128 named operations and 128 signals. Keep sensitive business data in the application database and pass its identifiers into the workflow. The application owns access control for result, signal, and retry endpoints.

Use `Engine.Purge` to remove a finished run's input, result, messages, and checkpoints. The run stays visible in listings with its original status, and `Start`, `Result`, and `Retry` return `ErrPurged` for its reserved ID. Purging a failed run gives up its checkpoints and retry eligibility. Apply your storage retention policy to database pages, WAL files, and backups as well.

Call `Engine.Prune` from an application scheduler with a cutoff and a batch limit from 1 to 200. It selects runs that finished at or before the cutoff, oldest first, and rechecks each revision before purging. A run that changed after selection stays eligible for future scans under its new finish time. The memory and SQL stores support the finish index. SQLite runs that finished before the index was introduced can still be purged by ID. Custom stores can implement `RetentionStore` to support age-based cleanup.

## Run results

Use `RegisterResult` for definitions that return a value and an error. The worker saves the JSON value in the same store update as the completed status. Oversized or unencodable results fail the run. Keep registered result types compatible with saved JSON while applications still need to read those results.

`Engine.Result` reads the saved result into a non-nil pointer. It returns `ErrClosed` unless the run is complete. A run completed by `Register`, including existing records, returns `ErrNoResult`. An explicit JSON `null` is a recorded result. `Inspect` continues to report status without exposing result payloads.
