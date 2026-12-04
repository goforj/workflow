package mysql

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/goforj/workflow"
)

// TestMySQLMigrateSchema verifies schema errors and keeps pool ownership with the caller.
func TestMySQLMigrateSchema(t *testing.T) {
	ctx := t.Context()
	_, err := New(nil)
	requireMySQL(t, err, workflow.ErrInvalid)
	requireMySQL(t, Migrate(ctx, nil), workflow.ErrInvalid)
	db, mock, err := sqlmock.New()
	requireMySQL(t, err, nil)
	t.Cleanup(func() { _ = db.Close() })
	_, err = New(db)
	requireMySQL(t, err, nil)
	broken := errors.New("connection interrupted")
	mock.ExpectExec("CREATE TABLE").WillReturnError(broken)
	requireMySQL(t, Migrate(ctx, db), broken)
	mock.ExpectExec("CREATE TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("information_schema.columns").WillReturnError(broken)
	requireMySQL(t, Migrate(ctx, db), broken)
	mock.ExpectExec("CREATE TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("information_schema.columns").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(5))
	mock.ExpectQuery("information_schema.statistics").WillReturnError(broken)
	requireMySQL(t, Migrate(ctx, db), broken)
	for _, shape := range []struct {
		columns int
		primary int
		want    error
	}{{4, 1, workflow.ErrInvalid}, {5, 2, workflow.ErrInvalid}, {5, 1, nil}} {
		mock.ExpectExec("CREATE TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery("information_schema.columns").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(shape.columns))
		mock.ExpectQuery("information_schema.statistics").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(shape.primary))
		requireMySQL(t, Migrate(ctx, db), shape.want)
	}
	requireMySQL(t, mock.ExpectationsWereMet(), nil)
}

// TestDuplicateKey leaves unrelated server errors visible to the caller.
func TestDuplicateKey(t *testing.T) {
	duplicate := fmt.Errorf("write failed: %w", &mysql.MySQLError{Number: 1062})
	invalidData := &mysql.MySQLError{Number: 1406}
	if !duplicateKey(duplicate) || duplicateKey(invalidData) || duplicateKey(errors.New("transport failed")) {
		t.Fatal("only the duplicate-key error should be recognized")
	}
}

// TestFinishedAfter verifies that the MySQL driver exposes its paginated retention query.
func TestFinishedAfter(t *testing.T) {
	db, mock, err := sqlmock.New()
	requireMySQL(t, err, nil)
	t.Cleanup(func() { _ = db.Close() })
	store, err := New(db)
	requireMySQL(t, err, nil)
	mock.ExpectQuery("SELECT id, revision, finished_ns").WithArgs(int64(33), 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "revision", "finished_ns"}))
	_, err = store.FinishedAfter(t.Context(), time.Unix(0, 33), workflow.FinishedCursor{}, 1)
	requireMySQL(t, err, nil)
	requireMySQL(t, mock.ExpectationsWereMet(), nil)
}

// requireMySQL reports unexpected errors at the operation under test.
func requireMySQL(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}
