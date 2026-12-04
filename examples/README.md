# Workflow examples

## Quick start

Run these commands from the repository root with Go 1.26 or newer.

### Start an approval

Run an expense approval in memory. It waits for a review decision, then resumes when you send a signal and returns the decision. [Go source](quickstart/main.go)

```sh
go -C examples run ./quickstart
```

### Resume an approval from SQLite

Run a worker until the approval waits for a decision. Reopen the database and let a replacement worker resume after the decision arrives. [Go source](approval/main.go)

```sh
go -C examples run ./approval
```

The in-memory quickstart calls `Advance` directly. The SQLite quickstart uses `NewWorker` to advance due runs automatically. [Database worker setup](../docs/runtime.md#run-a-database-worker)

## More examples

### Split the producer and worker

Send an authenticated expense request through an outbox. The producer registers the message schema and submits the run with a stable ID. A database worker on a separate connection registers the handler and records one review request using the step's idempotency key. The test retries a start and a review whose acknowledgements were lost. [Producer and worker wiring](intake/intake_test.go)

```sh
go -C examples test -run '^TestIntakeCommitsBeforeSubmission$' -v ./intake
```

[Database workers](database) · [Queue delivery](queue) · [Multiple replies](inbox) · [Operations](operations) · [Temporal](temporal/approval)
