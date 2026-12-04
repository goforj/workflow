# Workflow examples

## Quick start

Run these commands from the repository root with Go 1.26 or newer.

### Start an approval

Run an expense approval in memory. It waits for a review decision, then resumes when you send a signal and returns the decision. [Go source](quickstart/main.go)

```sh
go -C examples run ./quickstart
```

### Resume an approval from SQLite

Run a review request step, close the database, then reopen it and send the decision. The workflow resumes using the saved checkpoint for the request. [Go source](approval/main.go)

```sh
go -C examples run ./approval
```

Both programs call `Advance` directly to show when the run moves. In an application, a worker advances due runs. [Database worker setup](../docs/runtime.md#run-a-database-worker)

## More examples

[Intake](intake) · [Database workers](database) · [Queue delivery](queue) · [Multiple replies](inbox) · [Operations](operations) · [Temporal](temporal/approval)
