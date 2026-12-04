# Complete Workflow's SQL stores

Deliver SQLite, PostgreSQL, and MySQL as first-class stores for the embedded Workflow engine. Run the same Go workflow definition and recovery scenario on all three. An application can run a worker against its database or use the Queue adapter for delivery. Applications with Temporal workers use the native Temporal driver. [Workflow library audit](audit.md)

## Track progress

Mark an item complete when its implementation and acceptance check both pass. Record the command, database versions, and commit for each verified milestone in the verification log. Keep the next unfinished task and any concrete blocker visible so work can resume from the checklist.

## 1. Fix recovery before adding shared stores

- [x] Ensure a worker missing a definition leaves the run eligible for a compatible worker. Verify a healthy run still progresses when an unreadable row sits first in the due order. Keep unreadable records available for diagnosis and distinguish corrupt data from a newer state version.
- [x] Tie worker and step deadlines to the acquired claim. Test that supported step timeouts spend their retry budget as configured, and that worker shutdown and lease loss preserve recovery. Reject impossible deadline settings or give them a bounded, inspectable outcome.
- [x] Bound repeated publication under backlog. Verify later due runs progress under slow consumption and a missed or ambiguous Queue publication remains recoverable.
- [x] Verify and document what a caller can establish after a write acknowledgement is lost. Cover a committed start, message, and operator retry. Preserve the distinction between a rejected write and an uncertain result.
- [x] Measure storage calls on a replay with a substantial checkpoint history. Bound repeated full-state reads where possible while retaining the claim check before side effects and writes.

## 2. Define and test the shared store contract

- [x] Extend the current store checks into a reusable suite for multiple independent connections. Cover byte-for-byte state, byte-wise IDs and cursor order, inclusive deadlines, one-nanosecond differences, competing updates, canceled calls, and revision-fenced claims.
- [x] Test atomic retention and stale candidates, including retry racing with prune. Keep run IDs reserved after payload removal and verify the same behavior on all three stores.
- [x] Define how workers sharing a store obtain time and what skew the documented deployment supports. Test deadline and lease boundaries across independent workers.
- [x] Cover existing SQLite data and state formats through version 4. Verify an older SQLite database still opens, resumes runs, and supports its existing purge behavior.

## 3. Implement PostgreSQL and MySQL

- [x] Implement PostgreSQL in its own optional module. Support caller-owned connections, repeatable schema setup and a caller-managed migration path, durable run state, due selection, listing, and retention. Run conformance and schema tests in a disposable PostgreSQL container.
- [x] Implement MySQL in its own optional module with the same workflow behavior. Test InnoDB transactions, binary keys, exact deadline ordering, schema setup, and concurrent startup in a disposable MySQL container.
- [x] Review the three implementations together. Preserve the root module's dependency footprint and Go requirement, and add store capabilities compatibly. Record the supported and tested database versions and any behavior that applications need to handle per driver.
- [x] Verify run discovery by status and definition, stable pagination, and bounded pruning on realistic data. Record the SQL query count for checkpoint replay and check the due and retention query plans. Add indexes or tighten the contract where the measured paths need it.

## 4. Prove application use and recovery

- [x] Provide a runnable database worker with bounded concurrency, polling backoff, and graceful shutdown. Run the same workflow with SQLite, PostgreSQL, and MySQL. Start it, park it on two reviews, stop the worker, deliver a review twice, and finish with a replacement worker.
- [x] Exercise a missed Queue job, an exhausted step, operator inspection and retry, the final result, and payload pruning. Verify that the notification runs once and the reviews arrive in order. Include independent worker processes or connections, as appropriate for each test.
- [x] Document application transaction and outbox choices, schema ownership, backup and recovery, and the boundary between the SQL stores, Queue, and Temporal. Run the examples and regenerate the README from its sources.

## 5. Verify before closing the goal

- [x] Include both database modules and the shared suite in the module inventory, test commands, and CI. Run formatting, tidy checks, vet, race tests, generated docs checks, and the repository's unit coverage gate. Run SQLite integration, PostgreSQL and MySQL container integration, and the existing Queue and Docker Temporal tests.
- [x] Verify independent and combined clean consumers with `GOWORK=off` and without local replacements, using candidate versions where needed. Confirm the root still imports without a database driver or Temporal SDK.
- [x] Review the final changes for source and stored-state compatibility. Verify CI and security checks on the completed revision in the private repository. Record the commit and final results here before closing the goal.

## Verification log

- Baseline `b1567b4` has working SQLite recovery and green hosted CI. The audit ran SQL probes on PostgreSQL 16.16 and MySQL 8.4.13. Those probes established byte ordering, exact integer storage, and one-winner revision updates. Both driver implementations and their end-to-end checks are pending. [Audit evidence](audit.md#verification)
- Re-ran the unsupported-definition and unreadable-due-row probes with the race detector on `b1567b4`. Both reproduced the audit findings. This confirms the starting behavior for the first recovery fix.
- In `18dacbb`, workers check definition eligibility before a claim. Memory and SQLite support paged due scans that report unreadable rows. The Queue adapter follows the same scan across polls. The integration target covers independent SQLite connections and Queue delivery past an unreadable row.
- Go 1.26 passed `make modules-check check-format check-tidy check-generated vet test-race test-integration test-coverage` with 1,228 of 1,228 unit statements covered.
- In `7d0dfd9`, the worker context uses the remaining claim after claim storage and observer delivery. Four lease, step-timeout, and caller-deadline regressions passed 10 times under the race detector on Go 1.26. Integration tests passed with 1,236 of 1,236 unit statements covered.
- In `55b0f1e`, Queue schedulers reserve one attempt per run before publishing. SQLite recovery and ambiguous acknowledgement tests passed 20 times under the race detector across independent connections. The full Go 1.26 checks passed with 1,260 of 1,260 unit statements covered. `make test-temporal` passed on Go 1.27.4. The reservation is a compatible optional state field and requires no SQL schema migration.
- In `9b2a1d3`, lost-acknowledgement fault tests verified repeating a committed start, signal, ordered message, and operator retry. The receipt survived a new failure and a replacement SQLite connection. The focused recovery commands passed 10 times under the race detector. The full Go 1.26 checks passed with 1,279 of 1,279 unit statements covered, and Go 1.27.4 passed `make test-temporal`. Retry receipts are opt-in and write state version 5. [Write recovery](runtime.md#recover-a-write-after-a-lost-acknowledgement)
- In `5cd57d4`, replaying 64 settled checkpoints and one timer uses four full-state reads, down from 68. New effects and writes check the current durable claim. Replay count, cancellation, lease expiry, and revocation passed 20 times under the race detector. All Go 1.26 checks passed with 1,288 of 1,288 unit statements covered. The Docker Temporal and Queue interop checks passed on Go 1.27.4.
- In `a0e9383`, `workflowtest.CheckSharedStore` passed against independent SQLite connections. It checks opaque bytes, embedded zero bytes in IDs, cursor order, exact deadlines, one winning lease deadline, and canceled calls. The Go 1.26 full checks passed with 1,349 of 1,349 unit statements covered. Hosted CI and Security passed on that revision.
- The SQLite deadline, retry-versus-prune, and legacy-format tests passed 10 times with the race detector on Go 1.26. The legacy fixture opens the original SQLite schema, resumes versions 1 through 4, and verifies both indexed pruning and explicit purge of a run that completed before indexing.
- In `211bf02`, `make test-sql` passed against PostgreSQL 16.16 and MySQL 8.4.13. Each module passed the same visibility, ordering, revision, and retention suites as SQLite through independent pools. Tests verified competing schema setup, caller-managed DDL, and rejection of an incompatible table. The new schemas store finish time on the run row so the state and finish index commit together. The root `go list -m all` still contains only Workflow.
- Formatting, module inventory, tidy, generated docs, vet, race tests, and SQLite and Queue integration passed on Go 1.26. The coverage gate passed with 1,554 of 1,554 unit statements covered. The pinned Temporal container suite and released Queue interop passed on Go 1.27.4.
- In `655ca6e`, the query-plan tests use 10,000 rows in each database. SQLite 3.54.1, PostgreSQL 16.16, and MySQL 8.4.13 use the deadline index for both the first due page and the exact cursor range. Each also uses the finish-time index for a bounded retention lookup. The SQLite plan joins the finish index back to the run's primary key. `GOFLAGS=-v make test-sql` and the SQLite plan test print the plans. Hosted CI and Security passed on that revision.
- `GOFLAGS=-v make test-sql` verified the same two-review program on SQLite, PostgreSQL, and MySQL with SIGINT shutdown and separate replacement worker processes. The Queue scenario on each store covered a withheld and late job, two failed export attempts, operator inspection and retry, ordered reviewers, one notification, and payload pruning with the run ID reserved. Listing and pruning passed on 512 runs per store. Resuming 64 saved steps and a timer used four full-state SELECTs and three revision writes on each driver.
- The full Go 1.26 checks passed with 1,557 of 1,557 unit statements covered. The Docker Temporal suite passed on Go 1.27.4. `make generate check-generated` verified the README from source.
- `make release-check-candidate VERSION=v0.1.0 REVISION=ee1fed1` exited successfully on Go 1.26. It packaged the committed modules into a temporary proxy, used a fresh module cache with `GOWORK=off`, verified selected module versions and module checksums, and rejected replacements. The core consumer selected only Workflow. SQLite, PostgreSQL, MySQL, Queue, and Temporal each passed independently, and the combined consumer built and ran the database, approval, and Queue examples.
- The compatibility review confirmed that the existing exported signatures, `Store` interface, and Go 1.26 minimum are preserved. The SQLite upgrade fixture resumes versions 1 through 4 from the original on-disk schema. Retry receipts opt in to state version 5. Use `errors.Is` to match the underlying store error when a write returns `ErrCommitUnknown`.
- The completed implementation and verified candidate revision is `ee1fed10156fdaf1543469def7c1f423f81c3021` on private `main`. Both hosted CI matrix jobs and the Security workflow passed. The full local checks passed on Go 1.26.0 and Go 1.27.4, including the real SQL and Temporal suites. [Hosted CI](https://github.com/goforj/workflow/actions/runs/47249411706) · [Security](https://github.com/goforj/workflow/actions/runs/47249411792)
