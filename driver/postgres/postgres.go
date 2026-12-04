// Package postgres persists workflow runs in PostgreSQL through a caller-owned SQL pool.
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/internal/sqlstore"
)

const (
	createRuns = `CREATE TABLE IF NOT EXISTS workflow_runs (
		id bytea PRIMARY KEY,
		revision bigint NOT NULL,
		due_ns bigint,
		state bytea NOT NULL,
		finished_ns bigint
	)`
	createDue = `CREATE INDEX IF NOT EXISTS workflow_runs_due
		ON workflow_runs (due_ns, id) WHERE due_ns IS NOT NULL`
	createFinished = `CREATE INDEX IF NOT EXISTS workflow_runs_finished
		ON workflow_runs (finished_ns, id) WHERE finished_ns IS NOT NULL`
	// SchemaV1 defines the initial PostgreSQL schema for caller-managed migrations.
	SchemaV1 = createRuns + ";\n" + createDue + ";\n" + createFinished + ";\n"
	// migrationLock serializes library migrations within one PostgreSQL database.
	migrationLock int64 = 0x474f46574f524b31
)

var statements = sqlstore.Statements{
	Create: `INSERT INTO workflow_runs (id, revision, due_ns, state) VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO NOTHING`,
	Load:   `SELECT id, revision, due_ns, state FROM workflow_runs WHERE id = $1`,
	Update: `UPDATE workflow_runs SET revision = $1, due_ns = $2, state = $3, finished_ns = $4 WHERE id = $5 AND revision = $6`,
	Due:    `SELECT id FROM workflow_runs WHERE due_ns <= $1 ORDER BY due_ns, id LIMIT $2`,
	Scan:   `SELECT id, revision, due_ns, state FROM workflow_runs WHERE id > $1 ORDER BY id LIMIT $2`,
	ScanDue: `SELECT id, revision, due_ns, state FROM workflow_runs
		WHERE due_ns <= $1 ORDER BY due_ns, id LIMIT $2`,
	ScanDueAfter: `SELECT id, revision, due_ns, state FROM workflow_runs
		WHERE due_ns <= $1 AND due_ns >= $3 AND (due_ns, id) > ($2, $4) ORDER BY due_ns, id LIMIT $5`,
	Finished:     `SELECT id, revision FROM workflow_runs WHERE finished_ns <= $1 ORDER BY finished_ns, id LIMIT $2`,
	FinishedPage: `SELECT id, revision, finished_ns FROM workflow_runs WHERE finished_ns <= $1 ORDER BY finished_ns, id LIMIT $2`,
	FinishedAfter: `SELECT id, revision, finished_ns FROM workflow_runs
		WHERE finished_ns <= $1 AND finished_ns >= $3 AND (finished_ns, id) > ($2, $4) ORDER BY finished_ns, id LIMIT $5`,
}

type relationalStore = sqlstore.Store

// Store holds PostgreSQL-backed workflow state, deadlines, and retention data.
type Store struct{ *relationalStore }

var _ workflow.FinishedScanner = (*Store)(nil)

// FinishedAfter reads a page of finished revisions after the cursor.
func (s *Store) FinishedAfter(ctx context.Context, through time.Time, after workflow.FinishedCursor, limit int) ([]workflow.FinishedEntry, error) {
	return sqlstore.ReadFinishedPage(ctx, s.relationalStore, through, after, limit)
}

// New borrows db without running migrations. Apply SchemaV1 or call Migrate
// before using the store. The caller closes the pool after workers stop.
func New(db *sql.DB) (*Store, error) {
	store, err := sqlstore.New(db, statements, nil)
	if err != nil {
		return nil, err
	}
	return &Store{relationalStore: store}, nil
}

// Migrate installs the workflow schema in the pool's search path. It is safe
// to repeat from concurrent startup processes using the same search path.
func Migrate(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return workflow.ErrInvalid
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
		return err
	}
	for _, statement := range []string{createRuns, createDue, createFinished} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create PostgreSQL workflow schema: %w", err)
		}
	}
	if err := validateSchema(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// validateSchema checks the storage types and primary key used by revision writes.
func validateSchema(ctx context.Context, tx *sql.Tx) error {
	var columns string
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(string_agg(attname || ':' || format_type(atttypid, atttypmod), ',' ORDER BY attname::text COLLATE "C"), '')
		FROM pg_attribute WHERE attrelid = 'workflow_runs'::regclass AND attnum > 0 AND NOT attisdropped
		AND ((attname IN ('id','state','revision') AND attnotnull) OR
			(attname IN ('due_ns','finished_ns') AND NOT attnotnull))`).Scan(&columns)
	if err != nil {
		return err
	}
	var primaryKey bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_constraint
		WHERE conrelid = 'workflow_runs'::regclass AND contype = 'p' AND
		conkey = ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid = 'workflow_runs'::regclass AND attname = 'id')])`).Scan(&primaryKey)
	if err != nil {
		return err
	}
	const expected = "due_ns:bigint,finished_ns:bigint,id:bytea,revision:bigint,state:bytea"
	if !primaryKey || columns != expected {
		return fmt.Errorf("%w: incompatible PostgreSQL workflow_runs schema", workflow.ErrInvalid)
	}
	return nil
}
