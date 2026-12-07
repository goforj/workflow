# Develop and release Workflow

Run the full checks from the repository root with Go 1.27 or newer. The core, SQL and Temporal drivers, and quickstart examples also run on Go 1.26.

```sh
make modules-check check-format check-tidy check-generated
make test-race vet test-integration test-coverage
make test-sql
make test-pilot
make test-redis
make test-temporal
```

`test-coverage` measures unit statements across all six runtime modules and requires 100%. `test-integration` exercises SQLite subprocess recovery, inbox and retention recovery after reopening, and Queue delivery. `test-sql` starts pinned PostgreSQL 16 and MySQL 8.4 containers. It runs the driver contracts and the same database worker, Queue recovery, and operator scenarios across all three SQL stores. The server stores also exercise a terminated database connection during a write. All three stores restore a parked run from a native backup. `test-redis` restarts a pinned persistent Redis service and checks retained delivery, recovery from a failed publication, and trace propagation through legacy delivery. The Temporal target starts one pinned Docker service for the approval example, process recovery, and the separate native-worker and Queue adapter interoperability tests. The Queue adapter, shared examples, and interoperability tests require Go 1.27 because they use Queue v0.5.0. The example runner executes each program and compares its output with the program's `Output` comment.

Call `workflowtest.CheckStore(t.Context(), store)` with an empty disposable instance for the base contract. Use `workflowtest.CheckSharedStore` and `workflowtest.CheckSharedRetention` with independent connections to one disposable store for concurrency, key ordering, and stale retention candidates.

`test-pilot` stages authenticated expense requests through the SQLite application outbox. Two independent PostgreSQL worker pools process the approvals against a seeded store. The test kills a worker after the ledger acknowledges a write and promotes a synchronous standby. The producer reconnects through its existing pool and the same multi-host DSN. The replacement worker runs both definition versions. The test verifies the original decisions and a single ledger effect per idempotency key. The fixture defaults to five seconds for p95 admission lag and fifteen seconds for failover recovery. Override them with `WORKFLOW_PILOT_ADMISSION_LIMIT` and `WORKFLOW_PILOT_RECOVERY_LIMIT` as Go durations.

## Run a local Workflow soak

With Docker running and Go 1.27 or newer, run `make test-soak` for ten minutes of approvals per mode. Set `WORKFLOW_SOAK_DURATION` to a Go duration to change the run length. Both modes run concurrently in separate schemas on one disposable PostgreSQL instance. The second mode delivers advances through Redis and the Queue adapter.

Each mode seeds 1,024 retained runs, starts up to ten approvals per second, and replaces its worker while the producer continues submitting approvals. The fixture simulates a lost export acknowledgement for one in ten runs. The report includes p95 and p99 wake-up lag for timers, signals, and retries, along with peak outstanding runs, drain time, and PostgreSQL table growth. The test verifies every result and checks that each notification and export has exactly one durable ledger entry.

## Release modules

`scripts/module-manifest.txt` lists the root, SQLite, PostgreSQL, MySQL, Queue adapter, and Temporal driver as independently versioned modules. Documentation, examples, and interoperability tests are repository tooling.

Plan the tags for a reviewed release. Check that the driver and adapter require the proposed root version before tagging. Publish the root tag and verify it resolves before publishing the nested tags.

```sh
make release-plan VERSION=v0.1.0
```

After the tags resolve through the public module proxy, verify fresh consumers. The check starts with a fresh module cache and uses the Go checksum database.

```sh
GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
  make release-check VERSION=v0.1.0
```

For a private candidate, run the same check with `GOPRIVATE` set for `github.com/goforj/workflow` and Git credentials that can read the repository. The release check runs the core alone, each optional module independently, and all optional modules together. It verifies selected Workflow versions and rejects replacements. The clean consumers compile the Temporal approval program, and the real-service check runs it.

Run the same consumer check on a commit before publishing. The candidate target archives the committed module contents into a temporary Go module proxy and checks them in a fresh module cache. Workflow module checksums for the candidate come from that archive, and public dependencies still use the public proxy and checksum database.

```sh
make release-check-candidate VERSION=v0.1.0 REVISION=HEAD
```

Rehearse rollback before publishing. Pass the previous tag to `test-upgrade` with the candidate commit as `REVISION`. It builds both revisions from their Git archives and drives the same SQLite run across the upgrade and rollback. The test checks both reviews in the result and one execution of each completed effect.

```sh
make test-upgrade VERSION=v0.1.0-rc.1 REVISION=HEAD
```

The CI workflow checks the minimum and current Go lines. A push to the GoForj repository uses Codecov OIDC to upload the current unit profile. Verify the upload and GitHub checks for the release commit before publishing release notes.


## Compatibility and support

The core and SQL and Temporal drivers require Go 1.26 or newer. The Queue adapter requires Go 1.27 or newer. CI runs the Go 1.26 modules and quickstarts on the minimum toolchain and the full suite on stable Go. Each SQL driver runs the shared store and recovery contract. The pinned service lines are PostgreSQL 16, MySQL 8.4 with InnoDB, Redis 7 for Queue integration, and the Temporal service specified in the integration script. SQLite uses the embedded version pinned by its driver module. Run the same checks against the service versions and storage settings you plan to deploy. [SQL service checks](../scripts/test-sql.sh) · [Redis service check](../scripts/test-redis.sh) · [Temporal service check](../scripts/test-temporal.sh)

The engine reads persisted state versions 1 through 6. Roll out a compatible reader everywhere before using a write that raises the state version. A database backup alone cannot undo application effects issued after it. Test restores with the original run IDs and the external system's idempotency records. [Replay rollout and rollback](runtime.md#deploy-workflow-changes)

Before setting a production SLO, measure your payloads, retry and timer distribution, retained run count, Queue topology, and database failover configuration.
