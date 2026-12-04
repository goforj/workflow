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

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/sqlite"
)

// TestIntakeCommitsBeforeSubmission checks authentication, rollback and replay after an ambiguous submit.
func TestIntakeCommitsBeforeSubmission(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "app.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, db.Close(), nil) })
	_, err = db.ExecContext(ctx, `CREATE TABLE expenses (id TEXT PRIMARY KEY, amount INTEGER NOT NULL);
		CREATE TABLE outbox (id TEXT PRIMARY KEY, delivered INTEGER NOT NULL DEFAULT 0);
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
	_, err = Relay(ctx, db, start)
	require(t, err, workflow.ErrCommitUnknown)
	delivered, err := Relay(ctx, db, start)
	require(t, err, nil)
	if !delivered {
		t.Fatal("outbox did not reconcile the original start")
	}
	delivered, err = Relay(ctx, db, start)
	require(t, err, nil)
	if delivered {
		t.Fatal("delivered entry was submitted again")
	}
}

// require reports errors at the failing intake operation.
func require(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}
