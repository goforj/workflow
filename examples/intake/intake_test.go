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

// TestIntakeCommitsBeforeSubmission checks rollback and recovery from lost start and review responses.
func TestIntakeCommitsBeforeSubmission(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "app.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, db.Close(), nil) })
	_, err = db.ExecContext(ctx, Schema+`
		CREATE TRIGGER reject_outbox BEFORE INSERT ON outbox
		BEGIN SELECT RAISE(ABORT, 'simulated write failure'); END`)
	require(t, err, nil)
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "runs.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	engine, err := workflow.New(store, workflow.Config{})
	require(t, err, nil)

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
	require(t, engine.RegisterMessages(string(approve), decisions.Schema()), nil)
	require(t, approve.Register(engine, func(run *workflow.Run, _ Expense) (bool, error) {
		decision, err := decisions.Next(run, "review")
		return decision == "approved", err
	}), nil)
	start := func(ctx context.Context, expense Expense) error {
		outcome, err := approve.Start(ctx, engine, expense.ID, expense)
		if err == nil && outcome == workflow.StartedNew {
			// Simulate the relay losing the response before it acknowledges the outbox entry.
			return workflow.ErrCommitUnknown
		}
		return err
	}
	_, err = engine.Inspect(ctx, "EXP-42")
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

	require(t, engine.Advance(ctx, "EXP-42"), nil)
	lost := true
	handler = ReviewHandler("review-token", func(ctx context.Context, review Review) error {
		err := decisions.Send(ctx, engine, review.RunID, review.MessageID, review.Decision)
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
	require(t, engine.Advance(ctx, "EXP-42"), nil)
	post("review-token", decision, http.StatusAccepted)
	post("review-token", `{"run_id":"EXP-42","message_id":"review-1","decision":"declined"}`, http.StatusConflict)
	approved, err := approve.Result(ctx, engine, "EXP-42")
	require(t, err, nil)
	if !approved {
		t.Fatal("the original decision was lost")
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
