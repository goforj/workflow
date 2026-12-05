# Workflow examples

## Quick start

Run these commands from the repository root with Go 1.26 or newer.

### Start an approval

Run an expense approval in memory. It waits for a review decision, then resumes when you send a signal and returns the decision. [Go source](quickstart/main.go)

```sh
go -C examples/quickstart run .
```

### Resume an approval from SQLite

Run a worker until the approval waits for a decision. Reopen the database and let a replacement worker resume after the decision arrives. [Go source](quickstart/approval/main.go)

```sh
go -C examples/quickstart run ./approval
```

The in-memory quickstart calls `Advance` directly. The SQLite quickstart uses `NewWorker` to advance due runs automatically. [Database worker setup](../docs/runtime.md#run-a-database-worker)

## Install in a Go app

While the repository is private, include `github.com/goforj/workflow` in `GOPRIVATE` and use Git credentials with read access to the repository. Run the install command from your app's Go module.

```sh
go get github.com/goforj/workflow github.com/goforj/workflow/driver/sqlite
```

Use the same typed definition in the producer and worker. Open the shared SQLite file in each process, register the message schemas on the producer, and register the handler on the worker before running `NewWorker`. Use the same setup with a shared PostgreSQL or MySQL store for workers on multiple hosts. [SQLite approval](quickstart/approval/main.go) · [Split producer and worker](#split-the-producer-and-worker) · [SQL setup](../docs/runtime.md#storage)

## More examples

Use Go 1.27 or newer for the programs and tests in the shared examples module.

### Split the producer and worker

Send an authenticated expense request through an outbox. The producer registers the message schema and submits the run with a stable ID. A database worker on a separate connection registers the handler and records one review request using the step's idempotency key. The test retries a start and a review whose acknowledgements were lost. [Producer and worker wiring](intake/intake_test.go)

```sh
go -C examples test -run '^TestIntakeCommitsBeforeSubmission$' -v ./intake
```

### Test the producer

Pass a start function to the outbox relay. In the app, that function calls the typed definition's `Start` with the expense ID and input. In a producer test, pass a function that records the expense and assert the recorded submission. [Injected start test](intake/intake_test.go)

```sh
go -C examples test -run '^TestRelayWithInjectedStart$' -v ./intake
```

[Database workers](database) · [Queue delivery](queue) · [Multiple replies](inbox) · [Operations](operations) · [Temporal](temporal/approval)
