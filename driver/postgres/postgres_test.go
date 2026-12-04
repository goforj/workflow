package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/goforj/workflow"
)

// TestPostgresMigrateFailure rolls back each interrupted schema installation.
func TestPostgresMigrateFailure(t *testing.T) {
	ctx := t.Context()
	_, err := New(nil)
	requirePostgres(t, err, workflow.ErrInvalid)
	requirePostgres(t, Migrate(ctx, nil), workflow.ErrInvalid)
	db, mock, err := sqlmock.New()
	requirePostgres(t, err, nil)
	t.Cleanup(func() { _ = db.Close() })
	_, err = New(db)
	requirePostgres(t, err, nil)
	broken := errors.New("connection interrupted")
	mock.ExpectBegin().WillReturnError(broken)
	requirePostgres(t, Migrate(ctx, db), broken)
	mock.ExpectBegin()
	mock.ExpectExec("pg_advisory_xact_lock").WithArgs(migrationLock).WillReturnError(broken)
	mock.ExpectRollback()
	requirePostgres(t, Migrate(ctx, db), broken)
	mock.ExpectBegin()
	mock.ExpectExec("pg_advisory_xact_lock").WithArgs(migrationLock).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CREATE TABLE").WillReturnError(broken)
	mock.ExpectRollback()
	requirePostgres(t, Migrate(ctx, db), broken)
	requirePostgres(t, mock.ExpectationsWereMet(), nil)
}

// TestPostgresMigrateSchema checks the schema verification inside the migration transaction.
func TestPostgresMigrateSchema(t *testing.T) {
	ctx := t.Context()
	db, mock, err := sqlmock.New()
	requirePostgres(t, err, nil)
	t.Cleanup(func() { _ = db.Close() })
	broken := errors.New("catalog read failed")
	const wantColumns = "due_ns:bigint,finished_ns:bigint,id:bytea,revision:bigint,state:bytea"
	expectDDL := func() {
		mock.ExpectBegin()
		mock.ExpectExec("pg_advisory_xact_lock").WithArgs(migrationLock).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("CREATE TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("CREATE INDEX.*workflow_runs_due").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("CREATE INDEX.*workflow_runs_finished").WillReturnResult(sqlmock.NewResult(0, 0))
	}
	expectDDL()
	mock.ExpectQuery("SELECT COALESCE").WillReturnError(broken)
	mock.ExpectRollback()
	requirePostgres(t, Migrate(ctx, db), broken)
	expectDDL()
	mock.ExpectQuery("SELECT COALESCE").WillReturnRows(sqlmock.NewRows([]string{"columns"}).AddRow(wantColumns))
	mock.ExpectQuery("SELECT EXISTS").WillReturnError(broken)
	mock.ExpectRollback()
	requirePostgres(t, Migrate(ctx, db), broken)
	for _, shape := range []struct {
		columns string
		primary bool
		want    error
	}{
		{"revision:integer", true, workflow.ErrInvalid},
		{wantColumns, false, workflow.ErrInvalid},
		{wantColumns, true, nil},
	} {
		expectDDL()
		mock.ExpectQuery("SELECT COALESCE").WillReturnRows(sqlmock.NewRows([]string{"columns"}).AddRow(shape.columns))
		mock.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(shape.primary))
		if shape.want == nil {
			mock.ExpectCommit()
		} else {
			mock.ExpectRollback()
		}
		requirePostgres(t, Migrate(ctx, db), shape.want)
	}
	requirePostgres(t, mock.ExpectationsWereMet(), nil)
}

// TestFinishedAfter verifies that PostgreSQL exposes its paginated retention query.
func TestFinishedAfter(t *testing.T) {
	db, mock, err := sqlmock.New()
	requirePostgres(t, err, nil)
	t.Cleanup(func() { _ = db.Close() })
	store, err := New(db)
	requirePostgres(t, err, nil)
	mock.ExpectQuery("SELECT id, revision, finished_ns").WithArgs(int64(33), 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "revision", "finished_ns"}))
	_, err = store.FinishedAfter(t.Context(), time.Unix(0, 33), workflow.FinishedCursor{}, 1)
	requirePostgres(t, err, nil)
	requirePostgres(t, mock.ExpectationsWereMet(), nil)
}

// requirePostgres reports unexpected errors at the operation under test.
func requirePostgres(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}
