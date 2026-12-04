// Package intake shows how to commit an authenticated request with a workflow outbox.
package intake

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/goforj/workflow"
)

// Schema creates the application and outbox tables for the SQLite example.
const Schema = `CREATE TABLE IF NOT EXISTS expenses (id TEXT PRIMARY KEY, amount INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS outbox (
	id TEXT PRIMARY KEY REFERENCES expenses(id),
	state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'delivered', 'failed')),
	attempts INTEGER NOT NULL DEFAULT 0,
	due_ns INTEGER NOT NULL DEFAULT 0,
	failure TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS outbox_due ON outbox (due_ns, id) WHERE state = 'pending';`

const reservation = 30 * time.Second

// Expense is the validated form payload. Its ID is assigned by the application.
type Expense struct {
	ID     string `json:"id"`
	Amount int64  `json:"amount_cents"`
}

// Handler stages a request and its workflow start in an application transaction.
// The example uses a service token to authenticate the caller before reading the body.
func Handler(db *sql.DB, token string) http.Handler {
	want := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if token == "" || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		body := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
		body.DisallowUnknownFields()
		var expense Expense
		if err := body.Decode(&expense); err != nil || body.Decode(new(any)) != io.EOF ||
			expense.ID == "" || len(expense.ID) > 100 || strings.TrimSpace(expense.ID) != expense.ID || expense.Amount <= 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch err := stage(r.Context(), db, expense); {
		case errors.Is(err, workflow.ErrConflict):
			w.WriteHeader(http.StatusConflict)
		case err != nil:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusAccepted)
		}
	})
}

// stage couples the application write and relay intent to the same commit.
func stage(ctx context.Context, db *sql.DB, expense Expense) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "INSERT INTO expenses VALUES (?, ?) ON CONFLICT(id) DO NOTHING", expense.ID, expense.Amount)
	if err != nil {
		return err
	}
	var existing int64
	if err := tx.QueryRowContext(ctx, "SELECT amount FROM expenses WHERE id = ?", expense.ID).Scan(&existing); err != nil {
		return err
	}
	if existing != expense.Amount {
		return workflow.ErrConflict
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO outbox (id) VALUES (?) ON CONFLICT(id) DO NOTHING", expense.ID); err != nil {
		return err
	}
	return tx.Commit()
}

// Relay attempts one due submission. Run it periodically and record errors, including
// permanent rejections. The start callback reconciles ambiguous submissions by run ID.
func Relay(ctx context.Context, db *sql.DB, start func(context.Context, Expense) error) (bool, error) {
	return relay(ctx, db, start, time.Now)
}

// relay reserves work before submitting it so separate relay processes can make progress.
func relay(ctx context.Context, db *sql.DB, start func(context.Context, Expense) error, now func() time.Time) (bool, error) {
	var expense Expense
	var attempt int
	started := now()
	err := db.QueryRowContext(ctx, `UPDATE outbox SET attempts = attempts + 1, due_ns = ?
		WHERE id = (SELECT id FROM outbox WHERE state = 'pending' AND due_ns <= ? ORDER BY due_ns, id LIMIT 1)
		RETURNING id, (SELECT amount FROM expenses WHERE expenses.id = outbox.id), attempts`,
		started.Add(reservation).UnixNano(), started.UnixNano()).Scan(&expense.ID, &expense.Amount, &attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	submit, cancel := context.WithTimeout(ctx, reservation)
	defer cancel()
	startErr := start(submit, expense)
	state, failure, due := "delivered", "", int64(0)
	switch {
	case startErr == nil:
	case errors.Is(startErr, workflow.ErrCommitUnknown):
		state, failure = "pending", "submission unconfirmed"
	case errors.Is(startErr, workflow.ErrConflict), errors.Is(startErr, workflow.ErrPurged),
		errors.Is(startErr, workflow.ErrInvalid), errors.Is(startErr, workflow.ErrLimit):
		state, failure = "failed", "submission rejected"
	default:
		state, failure = "pending", "submission failed"
	}
	if state == "pending" {
		due = now().Add(time.Second << min(attempt-1, 6)).UnixNano()
	}
	result, err := db.ExecContext(ctx, `UPDATE outbox SET state = ?, failure = ?, due_ns = ?
		WHERE id = ? AND state = 'pending' AND attempts = ?`, state, failure, due, expense.ID, attempt)
	if err != nil {
		return false, errors.Join(startErr, err)
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return false, errors.Join(startErr, err)
	}
	if updated == 0 {
		return false, errors.Join(startErr, fmt.Errorf("outbox reservation superseded for %s: %w", expense.ID, workflow.ErrConflict))
	}
	if startErr != nil {
		return false, fmt.Errorf("submit workflow %s: %w", expense.ID, startErr)
	}
	return true, nil
}
