package intake

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/sqlite"
)

// TestIntakeCommitsBeforeSubmission runs an approval with separate producer and worker connections.
func TestIntakeCommitsBeforeSubmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "app.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, db.Close(), nil) })
	_, err = db.ExecContext(ctx, Schema+`
		CREATE TABLE review_requests (step_key TEXT PRIMARY KEY, expense_id TEXT NOT NULL);
		CREATE TRIGGER reject_outbox BEFORE INSERT ON outbox
		BEGIN SELECT RAISE(ABORT, 'simulated write failure'); END`)
	require(t, err, nil)
	runsFile := filepath.Join(t.TempDir(), "runs.db")
	producer := openIntakeEngine(t, ctx, runsFile)
	workerEngine := openIntakeEngine(t, ctx, runsFile)

	handler := Handler(db, "example-token")
	post := func(token string, body string, want int) {
		t.Helper()
		request := httptest.NewRequest(http.MethodPost, "/expenses", strings.NewReader(body)).WithContext(ctx)
		request.Header.Set("Authorization", "Bearer "+token)
		result := httptest.NewRecorder()
		handler.ServeHTTP(result, request)
		if result.Code != want {
			t.Fatalf("response = %d, want %d", result.Code, want)
		}
	}
	const request = `{"id":"EXP-42","amount_cents":8290}`
	post("invalid", request, http.StatusUnauthorized)
	post("example-token", request+`{}`, http.StatusBadRequest)
	post("example-token", request, http.StatusServiceUnavailable)
	var rows int
	require(t, db.QueryRowContext(ctx, "SELECT count(*) FROM expenses").Scan(&rows), nil)
	if rows != 0 {
		t.Fatalf("failed outbox write left %d expenses", rows)
	}
	_, err = db.ExecContext(ctx, "DROP TRIGGER reject_outbox")
	require(t, err, nil)
	post("example-token", request, http.StatusAccepted)
	post("example-token", request, http.StatusAccepted)
	post("example-token", `{"id":"EXP-42","amount_cents":1}`, http.StatusConflict)

	const approve = workflow.Definition[Expense, bool]("approve.v1")
	const decisions = workflow.Inbox[string]("reviews.v1")
	require(t, producer.RegisterMessages(string(approve), decisions.Schema()), nil)
	require(t, approve.Register(workerEngine, func(run *workflow.Run, expense Expense) (bool, error) {
		if err := run.Do("request review", func(ctx context.Context) error {
			info, ok := workflow.CurrentStep(ctx)
			if !ok {
				return errors.New("missing workflow step key")
			}
			// The application database deduplicates a replay of the external write.
			_, err := db.ExecContext(ctx, `
				INSERT INTO review_requests (step_key, expense_id) VALUES (?, ?)
				ON CONFLICT (step_key) DO NOTHING`, info.Key, expense.ID)
			return err
		}); err != nil {
			return false, err
		}
		decision, err := decisions.Next(run, "review")
		return decision == "approved", err
	}), nil)
	start := func(ctx context.Context, expense Expense) error {
		outcome, err := approve.Start(ctx, producer, expense.ID, expense)
		if err == nil && outcome == workflow.StartedNew {
			// Simulate the relay losing the response before it acknowledges the outbox entry.
			return workflow.ErrCommitUnknown
		}
		return err
	}
	_, err = producer.Inspect(ctx, "EXP-42")
	require(t, err, workflow.ErrNotFound)
	clock := time.Unix(10, 0)
	now := func() time.Time { return clock }
	_, err = relay(ctx, db, start, now)
	require(t, err, workflow.ErrCommitUnknown)
	delivered, err := relay(ctx, db, start, now)
	require(t, err, nil)
	if delivered {
		t.Fatal("submission retried before its backoff")
	}
	clock = clock.Add(time.Second)
	delivered, err = relay(ctx, db, start, now)
	require(t, err, nil)
	if !delivered {
		t.Fatal("outbox did not reconcile the original start")
	}
	delivered, err = Relay(ctx, db, start)
	require(t, err, nil)
	if delivered {
		t.Fatal("delivered entry was submitted again")
	}

	transitions := make(chan workflow.Status, 2)
	workerEngine.SetObserver(func(_ context.Context, event workflow.Event) {
		if event.Run.Status == workflow.Waiting || event.Run.Status == workflow.Completed {
			select {
			case transitions <- event.Run.Status:
			default:
				t.Error("unexpected extra workflow transition")
			}
		}
	})
	worker, err := workflow.NewWorker(workerEngine, workflow.WorkerConfig{PollMin: 10 * time.Millisecond, PollMax: 50 * time.Millisecond})
	require(t, err, nil)
	work, stop := context.WithCancel(ctx)
	drained := make(chan error, 1)
	go func() { drained <- worker.Run(work) }()
	defer func() {
		stop()
		require(t, <-drained, nil)
	}()
	await := func(want workflow.Status) {
		t.Helper()
		select {
		case got := <-transitions:
			if got != want {
				t.Fatalf("run reached %s, want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("run did not reach %s: %v", want, ctx.Err())
		}
	}
	await(workflow.Waiting)
	lost := true
	handler = ReviewHandler("review-token", func(ctx context.Context, review Review) error {
		err := decisions.Send(ctx, producer, review.RunID, review.MessageID, review.Decision)
		if err == nil && lost {
			lost = false
			return workflow.ErrCommitUnknown
		}
		return err
	})
	const decision = `{"run_id":"EXP-42","message_id":"review-1","decision":"approved"}`
	post("example-token", decision, http.StatusUnauthorized)
	post("review-token", `{"run_id":"EXP-42","message_id":"review-1","decision":true}`, http.StatusBadRequest)
	post("review-token", decision, http.StatusServiceUnavailable)
	await(workflow.Completed)
	post("review-token", decision, http.StatusAccepted)
	post("review-token", `{"run_id":"EXP-42","message_id":"review-1","decision":"declined"}`, http.StatusConflict)
	approved, err := approve.Result(ctx, producer, "EXP-42")
	require(t, err, nil)
	if !approved {
		t.Fatal("the original decision was lost")
	}
	require(t, db.QueryRowContext(ctx, "SELECT count(*) FROM review_requests WHERE expense_id = ?", "EXP-42").Scan(&rows), nil)
	if rows != 1 {
		t.Fatalf("review requests = %d, want 1", rows)
	}
}

// openIntakeEngine gives a producer or worker its own connection to the shared workflow store.
func openIntakeEngine(t *testing.T, ctx context.Context, file string) *workflow.Engine {
	t.Helper()
	store, err := sqlite.Open(ctx, file)
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	engine, err := workflow.New(store, workflow.Config{})
	require(t, err, nil)
	return engine
}

// TestRelayWithInjectedStart checks the producer's submission without starting a worker.
func TestRelayWithInjectedStart(t *testing.T) {
	ctx := t.Context()
	db := openOutbox(t)
	want := Expense{ID: "EXP-42", Amount: 8290}
	require(t, stage(ctx, db, want), nil)

	var submissions []Expense
	start := func(_ context.Context, expense Expense) error {
		submissions = append(submissions, expense)
		return nil
	}
	delivered, err := Relay(ctx, db, start)
	require(t, err, nil)
	if !delivered || len(submissions) != 1 || submissions[0] != want {
		t.Fatalf("delivered = %t, submissions = %v, want %v", delivered, submissions, want)
	}
}

// TestRelaySkipsRejectedAndBackedOffEntries checks that one bad entry cannot block later starts.
func TestRelaySkipsRejectedAndBackedOffEntries(t *testing.T) {
	ctx := t.Context()
	db := openOutbox(t)
	for _, id := range []string{"A", "B", "C"} {
		require(t, stage(ctx, db, Expense{ID: id, Amount: 100}), nil)
	}
	now := func() time.Time { return time.Unix(10, 0) }
	var selected []string
	start := func(_ context.Context, expense Expense) error {
		selected = append(selected, expense.ID)
		switch expense.ID {
		case "A":
			return workflow.ErrConflict
		case "B":
			return errors.New("backend offline")
		default:
			return nil
		}
	}
	_, err := relay(ctx, db, start, now)
	require(t, err, workflow.ErrConflict)
	if _, err := relay(ctx, db, start, now); err == nil {
		t.Fatal("transient failure was lost")
	}
	delivered, err := relay(ctx, db, start, now)
	require(t, err, nil)
	if !delivered || strings.Join(selected, "") != "ABC" {
		t.Fatalf("delivered = %t, selected %v", delivered, selected)
	}
	var state, failure string
	require(t, db.QueryRowContext(ctx, "SELECT state, failure FROM outbox WHERE id = 'A'").Scan(&state, &failure), nil)
	if state != "failed" || failure != "submission rejected" {
		t.Fatalf("rejected entry = %s %s", state, failure)
	}
}

// TestRelayFencesExpiredReservations checks recovery and prevents a stale writer from replacing it.
func TestRelayFencesExpiredReservations(t *testing.T) {
	ctx := t.Context()
	db := openOutbox(t)
	require(t, stage(ctx, db, Expense{ID: "A", Amount: 100}), nil)
	clock := time.Unix(10, 0)
	now := func() time.Time { return clock }
	start := func(context.Context, Expense) error {
		t.Fatal("claimed entry was submitted while its reservation was active")
		return nil
	}
	_, err := relay(ctx, db, func(context.Context, Expense) error {
		delivered, err := relay(ctx, db, start, now)
		require(t, err, nil)
		if delivered {
			t.Fatal("relay reported delivery without a submission")
		}
		clock = clock.Add(reservation)
		delivered, err = relay(ctx, db, func(context.Context, Expense) error { return nil }, now)
		require(t, err, nil)
		if !delivered {
			t.Fatal("expired reservation was not recovered")
		}
		return workflow.ErrInvalid
	}, now)
	require(t, err, workflow.ErrConflict)
	var state string
	require(t, db.QueryRowContext(ctx, "SELECT state FROM outbox WHERE id = 'A'").Scan(&state), nil)
	if state != "delivered" {
		t.Fatalf("stale reservation set state to %s", state)
	}
}

// openOutbox prepares a disposable SQLite database for relay tests.
func openOutbox(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "app.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, db.Close(), nil) })
	_, err = db.ExecContext(t.Context(), Schema)
	require(t, err, nil)
	return db
}

// require reports errors at the failing intake operation.
func require(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}
