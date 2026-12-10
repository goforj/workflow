# Workflow runtime

## Checkpoints

Workflow invokes a registered function from the top on every advance. Put external reads and writes inside named `Run.Do` or `Step` calls. Branch on the run input or a recorded result. Keep a name unique within a run, including names produced in loops. Return errors from workflow operations to the engine so it can park the run or record the failure. Represent business decisions as typed results so replay takes the same branch.

Start new workflows with a typed `Definition[Input, Result]`. Register the handler on workers and use the same definition value to start the run from a producer or read its saved result. The run saves its operation order and reserves a step name before calling an external service. An incompatible worker fails the replay before it can use a different name or operation kind for that checkpoint. The original input and compatible JSON schemas still govern replay. [Deploy workflow changes](#deploy-workflow-changes)

An explicit JSON `null` needs a nullable type or a custom JSON decoder that accepts it. The same rule applies to inputs, step results, workflow results, signals, and inbox messages. If an older run stored `null`, keep a compatible reader and convert the missing value to a deliberate business outcome. Call `InspectRevision` and read `FailedStep` to identify an unreadable step result.

`Engine.Start` also enables ordered replay when the local handler was registered through `Definition.Register`. Registrations through `Register` or `RegisterResult` keep the unordered start behavior. A guarded start that finds an existing unordered run returns `ErrConflict`. Check `InspectRevision.Guarded` and keep the original handler available to finish that run.

If a worker exits after an external side effect but before saving the checkpoint, the next worker can call the step again. Call `CurrentStep(ctx)` inside `Run.Do` or `Step` and pass its `Key` to the external service. The key stays stable across automatic attempts, lease recovery, and `Engine.Retry`. Namespace the key if multiple workflow stores send writes to the same service. `Attempt` starts at one and can repeat when the previous worker exits before saving its failure.

## Scheduling and recovery

The store atomically commits the next deadline and run state. A parked timer keeps its original deadline. A signal can arrive before the run reaches the corresponding wait. Each signal name accepts one value per run, and an identical encoded value can be sent again. Declare a named `Signal[T]` to share the payload type between the sender and the workflow. Use `Signal.Await` to wait indefinitely or `Signal.Wait` to set a deadline. The worker persists the choice between a signal accepted before the deadline and a timeout. A run parked in `Await` has no scheduled wake-up until the matching value arrives.

Use a new definition name to switch a signal from `Await` to `Wait`, or from `Wait` to `Await`. Replay checks reject a change to the saved wait mode. Changing the duration of a timed wait keeps the original deadline for runs that already reached it.

Use an `Inbox[T]` for several messages sent to the same run. Each send has an application-owned message ID. Repeating an ID with the same encoded value succeeds until purge. A different value for an existing ID returns `ErrConflict`. `Inbox.Next` reads messages in commit order and parks when the inbox is empty. Give every read its own checkpoint name, including reads inside loops. The cursor and checkpoint commit together, so replay reuses the original message. Use `NextWithin` to persist a deadline and the choice between a message and a timeout. A message received at or after that deadline stays available to a later read. The read deadline begins when the worker first reaches its checkpoint. The stored deadline applies on replay. Keep existing reads in order when deploying changes to a workflow with runs in flight. Each run holds up to 128 messages across its inboxes, including messages read earlier. Use native Temporal messaging and Continue-As-New for streams that need multiple run histories.

Call `RegisterMessages` with the definition name and every accepted signal or inbox `Schema()` on each embedded producer. Producers can register schemas without registering a handler. The engine rejects undeclared message names and incompatible JSON before storing a new delivery. Send `false` explicitly for a boolean decision. Earlier accepted deliveries can still be reconciled with the original payload and ID. For an incompatible payload change, use a versioned name and keep the older reader for runs already waiting. [SQLite setup](../examples/quickstart/approval/main.go)

With the GoForj Queue adapter, call `Register` before starting workers and schedule `DispatchDue` periodically. With Go 1.27 or newer, run `go -C examples run ./queue` from the repository root to try it. [Queue worker example](../examples/queue/main.go) · [Upgrade the Queue adapter](#upgrade-the-queue-adapter)

When Queue worker pools share a store and handle different definitions, use a job type for each pool. Call `WithDefinitions("finance.v1")` on the scheduler for the finance pool so it reserves only that definition. Include every definition workers on that route register. Apply the filter on every scheduler sharing the store. A scheduler can read definitions from the stored runs without registering their handlers. This path requires a store that implements `DueScanner`.

If other definitions fill the scan before a pool finds its runs, set a separate scan limit with `WithScanLimit`. For example, `WithScanLimit(500)` with `DispatchDue(ctx, 50)` examines up to 500 due records and publishes at most 50 jobs per call. Measure the scan time with your backlog and set a scheduler deadline. Use separate stores when the pools need independent database scan capacity.

The Queue adapter reserves a publication attempt in the workflow store before submitting a due run ID. Schedulers using the same store share the reservation. If a publication is missed or its acknowledgement is lost, a subsequent scan can retry after 30 seconds by default. Use `WithRedeliveryDelay` on each scheduler to choose a window that fits your queue latency and recovery needs. Keep scans running while a queue has a backlog. If a queued job arrives after its window and a second job was published, the worker claims the stored record before running it so duplicate deliveries are safe.

A publication reservation leaves the workflow deadline available to direct workers. The reservation clears when a worker claims the run or a transition reschedules it. If a worker dies, the run is due again when its execution lease expires, and the store fences stale worker writes. A worker checks that it has the definition before claiming the run. Set the lease long enough for one advance, and pass the supplied context through to I/O. During a rolling upgrade from a pre-reservation engine, earlier schedulers can publish outside the reservation window and earlier writers can discard a reservation when updating a run.

If a message changes the run between the worker's read and claim, the worker rereads the run and retries while it is still due. Claim acquisition is bounded by the caller's context and the configured lease duration. If another worker already has the lease, the duplicate delivery returns without running the handler.

Use `NewWorker` for polling, bounded concurrency, backoff, and graceful shutdown. Applications with a scheduler can use `Engine.ListDue` for a bounded scan with the memory and SQL stores. Set `RegisteredOnly` for a worker that advances its own runs. Report `Skipped` entries and follow `Next` even if `Runs` is empty. A zero `Next` ends the scan. Start the next polling cycle with a fresh cursor so runs that become due during a scan are picked up. `ErrStateVersion` identifies a run written by a newer engine. The Queue adapter remembers the cursor between calls, reports unreadable rows, and continues through later batches. Custom stores can implement `DueScanner` to support this path. `Engine.Due` remains available for raw scheduled IDs.

The database worker gives each scan the shorter of five seconds and the lease. A timed-out scan reports a poll error and retries after backoff. `PollMin` and `PollMax` control the delay between scans. Call Queue `DispatchDue` with a context deadline that fits your scheduler's run interval.

On shutdown, `Worker.Run` stops admitting runs and gives active advances `WorkerConfig.DrainTimeout` to finish. The default is one lease. If the deadline expires, the worker cancels the remaining advance contexts and returns `ErrDrainTimeout`. Go callbacks can outlive a canceled context. Treat a drain timeout as a process shutdown failure and let the supervisor replace the worker. Another worker can recover unfinished runs after their leases expire. Set the supervisor's grace period longer than the drain budget and use the supplied context for external calls.

Workflow uses the producer's or worker's clock for signal arrival, timers, and leases. The database compares the deadlines supplied by the engine. Synchronize the clocks of every process sharing a store. With stable offsets, a worker can see a deadline early or late by the difference between its clock and the clock that wrote it. Exact comparisons require agreement between those clocks. Account for your measured clock difference in timer tolerances and reserve enough lease time for the longest advance plus that difference. The store revision still fences writes if another worker takes over early. External steps should use idempotency keys because an effect can outlive the claim that started it.

Use `Adapter.WithPublisher` when the queue requires an explicit destination or when the scheduler publishes through a producer-only handle. The adapter keeps the worker registration on the original queue.

Use `WithRetry` on a step to record failures and park the run until its backoff expires. `WithRetryBackoff` doubles the delay up to a cap. Attempts count the initial call. `WithTimeout` sets a deadline on each callback's context. The timeout must be shorter than the worker lease. An invalid timeout fails the run before calling the step. For typed starts, the default callback budget is half the lease. Budget the lease for one advance, including claim storage and observer delivery, and make callbacks honor the context.

A step deadline spends an attempt while the worker still owns the run. Lease expiry returns `ErrLeaseLost` from `Advance` and leaves the claim due for recovery. A caller deadline or shutdown interrupts the advance with its context error. If the worker exits or loses its claim before committing a failure, the saved attempt budget stays available. Use `Permanent(err)` when another automatic attempt would have the same outcome. Invalid step output encoding also stops automatic retries. Guarded runs fail after three consecutive claim expirations without a saved checkpoint. Use `InspectRevision` to see the claim loss count and identify unfinished steps. A normal step failure returns `ErrStepFailed` for a single attempt, `ErrAttemptsExhausted` after configured retries, or `ErrPermanent` when retry is disabled for that failure. The original callback error belongs in the application log. To handle a decline or any other business decision, return it as a successful typed step result.

Use `Engine.SearchRuns` to find runs by definition and status with the memory and SQL stores. Each page reports unreadable IDs with a reason and can continue to later records. `ListRuns` provides the same query with strict decoding. Pages use an ascending run ID cursor and bound the number of rows examined. Filters decode the stored run state, so measure listing against your retained payload sizes before using it for frequent incident searches. For an investigation with a known ID, `InspectRevision` reads one row. Pass `NextAfterID` with the same filters even when no runs match on a page. A custom store implements `RunScanner` to support listing.

Use `Engine.InspectRevision` to read run status, overdue age, lease losses, redacted step failure categories, and checkpoints from one revision. Checkpoints appear in name order. `FailedStep` identifies the recorded cause of failure. `BadMessage` identifies an incompatible signal or inbox delivery. Inspection omits inputs, results, and message values. Application logs own the error details.

`Engine.RetryFailed` reopens the failed revision the operator reviewed. A guarded run gives the step that caused the failure a new attempt budget. Handled failures and completed checkpoints stay available. Use `errors.Is` to match a guarded step's failure category. Install the updated operator binary before retrying runs with recorded failure provenance. Older ambiguous failures retain their original retry behavior.

Use `Engine.Cancel` to clear a pending wake-up and revoke the worker's claim. Repeating cancellation is safe. The worker checks its claim after saving a step reservation and before calling the step. Cancellation can race with an external call after that final check. The revoked claim prevents the worker from saving further progress.

Register `Engine.SetObserver` on each producer and worker whose lifecycle changes you want to observe. The callback receives a snapshot, previous status, timestamp, and revision after an acknowledged commit. A purge sets `Event.Purged`. Concurrent operations can invoke the observer concurrently, and their events can arrive in a different order from their revisions. Keep callbacks short and safe to call concurrently. Use store inspection to recover durable state after a process exits between committing a change and invoking the observer. Use `SetStepObserver` for callback duration, attempt, and redacted outcome. Use `WorkerConfig.Observe` for poll durations, due candidates, advance lag, and storage failures. Export counts and latencies by operation. Keep run IDs in logs and traces to avoid unbounded metric labels.

## Upgrade the Queue adapter

The current adapter uses GoForj Queue v0.6.0 and requires Go 1.27 or newer. Upgrade the adapter, Queue, and any Queue drivers together. If your application dispatches jobs directly, change `q.WithContext(ctx).Dispatch(job)` to `q.Dispatch(ctx, job)`. To carry trace metadata, configure `queue.WithContextPropagator` on both producers and workers. [Queue v0.6.0 release](https://github.com/goforj/queue/releases/tag/v0.5.0)

Queue v0.4 sends jobs using their application job type by default. Workers using the v0.1.0 adapter with Queue v0.2.2 expect the legacy envelope and can reject direct deliveries. Upgrade Redis workers before enabling direct delivery on producers. If a producer has to upgrade first, pass `queue.WithLegacyDirectEnvelope()` to its Queue constructor. Remove the option once every worker on the queue has upgraded.

Before rolling back to old workers, restore legacy publishing and drain direct deliveries with the upgraded workers. SQL-backed Queue drivers have additional schema and worker cutover requirements. [Queue rollout and rollback guide](https://github.com/goforj/queue/blob/v0.6.0/docs/direct-delivery-migration.md#deployment-order)

## Run a database worker

With Go 1.27 or newer, run `go -C examples run ./database` for the approval demo in a temporary SQLite file. To run the producer and worker separately, use the same absolute database path in both terminals. For PostgreSQL or MySQL, set `WORKFLOW_SQL_DRIVER` to `postgres` or `mysql` and set `WORKFLOW_SQL_DSN` to the connection string for your database. The example's `start` command prepares the schema. [Database program](../examples/database/main.go)

```sh
export WORKFLOW_SQL_DRIVER=sqlite
export WORKFLOW_SQL_DSN="/tmp/workflow-approval.db"
go -C examples run ./database start EXP-42
go -C examples run ./database work
```

When the worker requests reviews, stop it with Ctrl-C. The example stops claiming work and gives active advances up to 15 seconds to finish. Send the first review twice with the same message ID, then start a replacement worker.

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

The saved result is `Approved by Priya, then Alex`. The worker runs up to four advances at once and polls for more work as slots free up. It backs off when idle or after a transient error and follows the cursor across skipped runs.

## Diagnose a waiting or failed run

Use the same database environment as the worker. If you know the ID of the stuck approval, start with `diagnose`. Use `list` when you need to find failed runs.

```sh
go -C examples run ./database list -status failed -limit 50
go -C examples run ./database diagnose EXP-42
```

Read the definition, revision, and checkpoint shown by `diagnose`. A waiting run can have a future deadline or be waiting for a message. An overdue run needs a worker. Check that the definition is registered on the destination worker and review poll or delivery errors for that run ID. A running record's due time is its lease expiry.

For a failed step, fix the underlying error before retrying. Substitute the reviewed revision and a new command ID in the `retry` command. If a different revision failed in the meantime, diagnose it before issuing another retry. For a replay mismatch, restore a compatible reader and run `check-replay` before retrying. For repeated lease expiry, check dependency timeouts, worker exits, and clock synchronization.

```sh
go -C examples run ./database retry EXP-42 REVISION COMMAND_ID
go -C examples run ./database inspect EXP-42
go -C examples run ./database result EXP-42
```

Read the result once `inspect` shows `completed`.

The database example has commands for one page of listing, cancellation, retention, and replay checks. Use the same database environment as the worker. Review the run ID before canceling it, and choose the cutoff and batch size that match your retention policy.

```sh
go -C examples run ./database cancel EXP-42
go -C examples run ./database prune 2026-12-01T00:00:00Z 100
go -C examples run ./database check-replay EXP-42
```

Pass `next_after_id` back as `-after` with the same filters until it is absent. If `prune` prints a `Next cursor` line, pass the value as the argument after the limit and keep the cutoff fixed. Continue either scan even if the page only contains skipped records. Run `check-replay` with the candidate worker's registrations for representative waiting runs before deployment.

The examples report worker and dispatch errors. Track the age of the oldest due run so you can detect stalled admission even while no run starts. Use a separate, deadline-bounded `ListDue` scan, read the first eligible deadline, and alert on scan errors as well as excess age. Record run IDs in logs and use definition names for metrics. [Worker telemetry](../examples/database/worker.go) · [Queue scheduler](../examples/queue/main.go)

## Deploy workflow changes

1. Deploy a library version that reads version 6 records to all producers, workers, and operator processes sharing the store. Typed starts, timed inbox reads, capped retry backoff once saved, and revision-aware retry receipts can create version 6 records. Older engines skip these records during due scans and direct reads return `ErrStateVersion`. Deploy a compatible binary for rollback once these records exist. The database schema remains the same.
2. For an incompatible workflow change, register the old and new versioned names on the new worker. Route new starts to the new name after eligible workers can advance it. Keep the old handler until its in-flight runs finish.
3. For a compatible change, call `CheckReplay` with the candidate engine against representative saved runs from each active definition. Include runs with messages already buffered. The check uses a single saved revision and reads ready messages using the saved deadlines and inbox positions. It stops at the first unresolved step or pending wait. The candidate's orchestration code still runs, so keep that code free of I/O. Legacy histories can detect missing or changed kinds at visited checkpoints. Only guarded histories retain the original order.
4. Keep effects idempotent across worker crashes and backup restores. A database snapshot can predate an external write. Retain the external idempotency record for at least the maximum recovery and restore window.

Review error branches before updating an existing definition. A step now returns the saved error category on both the first failure and replay. Move expected business decisions from provider errors to recorded results. Drain or isolate legacy definitions that still need their original error behavior before upgrading those workers.

## Recover a write after a lost acknowledgement

When the store returns an error from an attempted write, `errors.Is(err, workflow.ErrCommitUnknown)` identifies an unconfirmed commit. The error also wraps the store error. An input or state rejection detected before the write, such as an identity conflict or a retry on a running workflow, has its own error. If the process exited before reporting an outcome, use the same recovery procedure.

Repeat `Start` with the same run ID, definition, and encoded input. Repeat a signal with the same name and value. Repeat an inbox send with the same message ID and value. A replay that succeeds confirms the operation is stored. After purge, the run ID stays reserved and its earlier inputs and messages are unavailable for reconciliation.

Use `InspectRevision` to read the failed revision. Generate and retain an application-owned command ID before calling `Engine.RetryFailed`. After an unconfirmed write, call it again with the same run ID, revision, and command ID. Workflow stores the receipt with the retry. An accepted command returns success on replay even if a worker already advanced the run and it failed again. An unrecorded command for an older revision returns `ErrConflict`. Use a fresh command ID when an operator chooses to retry a new failure. A run retains up to 128 retry receipts until purge. `RetryFailed` writes version 6 state. Upgrade workers and producers sharing the store before using it. `RetryWithID` remains available for callers whose command applies to whichever failure is current.

After an unconfirmed `Engine.Retry` without a command ID, inspect the latest run and its checkpoints. A run may have failed again since the attempted retry. Issue another retry only when you intend to reopen the current failure.

## Storage

The SQLite store uses WAL mode and a local database file. Its Go driver embeds SQLite, which the suite verified at version 3.54.1. Back up the database with a SQLite-aware backup procedure. Keep the database on a filesystem SQLite supports. Open the same file when restarting a worker. Use the memory store for isolated tests and process-local runs.

The PostgreSQL and MySQL stores borrow a `*sql.DB`. Configure the pool with your database driver and close it after workers and producers stop. Call the selected Workflow driver's `Migrate(ctx, db)` during setup, or apply its `SchemaV1` through your migration tool. After setup, pass the pool to `postgres.New(db)` or `mysql.New(db)`. Use one PostgreSQL search path or MySQL database for each set of producers and workers sharing workflow IDs. The container suite runs PostgreSQL 16.16 and MySQL 8.4.13 with InnoDB. Both store IDs as byte strings and deadlines as integer nanoseconds, so ordering stays consistent across database collations and timezone settings.

Keep MySQL autocommit enabled so each revision write commits as a single statement. [MySQL autocommit](https://dev.mysql.com/doc/refman/8.4/en/innodb-autocommit-commit-rollback.html)

Take a consistent database backup that includes the Workflow tables. For bare-database recovery, stop Workflow producers and workers before restoring a backup, then restart them against the restored database. If Queue delivers work, keep the periodic due scan running so it can find backlog and missed jobs after recovery. Use Temporal's own persistence and recovery procedures for native Temporal workflows.

`Engine.Start` and message writes use the workflow store's pool. Write the workflow intent to an application outbox in the same transaction as the business data. The SQLite intake example reserves one due entry per relay call and submits it with a stable run ID. Schedule the relay and record submission errors. Unconfirmed or transient submissions get a new due time. A permanent rejection stays visible for an operator while later entries advance. A new reservation can retry a submission if the process exits before acknowledging it. [Intake handler and relay](../examples/intake/intake.go) · [Write recovery](#recover-a-write-after-a-lost-acknowledgement)

The intake example authenticates review delivery separately. If a review request loses its acknowledgement, send it again with the same run ID, message ID, and decision. The test opens independent producer and worker connections and checks that the approval completes and records one review request. [Producer and worker example](../examples/README.md#split-the-producer-and-worker)

Workflow encodes inputs, results, and signal values as JSON. Each value can contain up to 16 KiB of encoded data. Each run can retain 128 named operations and 128 signals. Each checkpoint writes the current run state, so large values increase write volume even after their steps finish. Pass identifiers for large or sensitive data and keep the data in the application database. The application authorizes each request and owns access control for result, signal, and retry endpoints.

Use `Engine.Purge` to remove a finished run's input, result, messages, and checkpoints. The run stays visible in listings with its original status, and `Start`, `Result`, and `Retry` return `ErrPurged` for its reserved ID. Purging a failed run gives up its checkpoints and retry eligibility. Keep failed checkpoints until your operational recovery window ends. Apply your payload retention policy to database pages, WAL files, and backups. Permanent ID reservations survive purge and are part of capacity planning.

Call `Engine.PrunePage` from a scheduler with a fixed cutoff and a page limit from 1 to 200. It rechecks each finished revision before purging and leaves unreadable runs in `Skipped` for review. Log those IDs and follow `Next` with the same cutoff, even when `Purged` is zero. A zero `Next` ends the sweep. Start each sweep with a zero cursor. If a store error interrupts a page, the result reports confirmed purges. Retry from that page's input cursor.

Memory, SQLite, PostgreSQL, and MySQL support paged cleanup. Custom stores can implement `FinishedScanner` for paging or `RetentionStore` for `Engine.Prune`, which stops at the first error. Runs that change after selection stay eligible for future sweeps. Use `Engine.Purge` by ID for runs that finished before SQLite had a finish index.

## Run results

Use `Definition.Result` to read a typed completed result, or `Engine.Result` to decode it into a caller-provided pointer. Use `RegisterResult` when registering without a typed definition handle. The worker saves the JSON value in the same store update as the completed status. Oversized or unencodable results fail the run. Keep registered result types compatible with saved JSON while applications still need to read those results.

`Engine.Result` reads the saved result into a non-nil pointer. It returns `ErrClosed` unless the run is complete. A run completed by `Register`, including existing records, returns `ErrNoResult`. An explicit JSON `null` is a recorded result. Reading it into a scalar without its own JSON decoder returns `ErrInvalid` and leaves the destination unchanged. `Inspect` continues to report status without exposing result payloads.
