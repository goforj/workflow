// Package intake shows how to commit an authenticated request with a workflow outbox.
package intake

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/goforj/workflow"
)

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

// Relay submits the next open outbox entry with a stable run ID. The caller
// schedules it periodically. A crash between submission and acknowledgement
// leaves the same entry available on the next poll.
func Relay(ctx context.Context, db *sql.DB, start func(context.Context, Expense) error) (bool, error) {
	var expense Expense
	err := db.QueryRowContext(ctx, `SELECT e.id, e.amount FROM outbox o JOIN expenses e ON e.id = o.id
		WHERE o.delivered = 0 ORDER BY o.id LIMIT 1`).Scan(&expense.ID, &expense.Amount)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := start(ctx, expense); err != nil {
		return false, err
	}
	_, err = db.ExecContext(ctx, "UPDATE outbox SET delivered = 1 WHERE id = ?", expense.ID)
	return err == nil, err
}
