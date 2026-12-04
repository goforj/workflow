// Package mysql persists workflow runs in MySQL through a caller-owned SQL pool.
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/goforj/workflow"
	"github.com/goforj/workflow/internal/sqlstore"
)

// SchemaV1 defines the initial MySQL schema for caller-managed migrations.
const SchemaV1 = `CREATE TABLE IF NOT EXISTS workflow_runs (
	id VARBINARY(128) PRIMARY KEY,
	revision BIGINT NOT NULL,
	due_ns BIGINT,
	state LONGBLOB NOT NULL,
	finished_ns BIGINT,
	INDEX workflow_runs_due (due_ns, id),
	INDEX workflow_runs_finished (finished_ns, id)
) ENGINE=InnoDB`

var statements = sqlstore.Statements{
	Create: `INSERT INTO workflow_runs (id, revision, due_ns, state) VALUES (?, ?, ?, ?)`,
	Load:   `SELECT id, revision, due_ns, state FROM workflow_runs WHERE id = ?`,
	Update: `UPDATE workflow_runs SET revision = ?, due_ns = ?, state = ?, finished_ns = ? WHERE id = ? AND revision = ?`,
	Due:    `SELECT id FROM workflow_runs WHERE due_ns <= ? ORDER BY due_ns, id LIMIT ?`,
	Scan:   `SELECT id, revision, due_ns, state FROM workflow_runs WHERE id > ? ORDER BY id LIMIT ?`,
	ScanDue: `SELECT id, revision, due_ns, state FROM workflow_runs
		WHERE due_ns <= ? ORDER BY due_ns, id LIMIT ?`,
	ScanDueAfter: `SELECT id, revision, due_ns, state FROM workflow_runs
		WHERE due_ns <= ? AND (due_ns > ? OR (due_ns = ? AND id > ?)) ORDER BY due_ns, id LIMIT ?`,
	Finished:     `SELECT id, revision FROM workflow_runs WHERE finished_ns <= ? ORDER BY finished_ns, id LIMIT ?`,
	FinishedPage: `SELECT id, revision, finished_ns FROM workflow_runs WHERE finished_ns <= ? ORDER BY finished_ns, id LIMIT ?`,
	FinishedAfter: `SELECT id, revision, finished_ns FROM workflow_runs
		WHERE finished_ns <= ? AND (finished_ns > ? OR (finished_ns = ? AND id > ?)) ORDER BY finished_ns, id LIMIT ?`,
}

type relationalStore = sqlstore.Store

// Store holds MySQL-backed workflow state, deadlines, and retention data.
type Store struct{ *relationalStore }

var _ workflow.FinishedScanner = (*Store)(nil)

// FinishedAfter reads a page of finished revisions after the cursor.
func (s *Store) FinishedAfter(ctx context.Context, through time.Time, after workflow.FinishedCursor, limit int) ([]workflow.FinishedEntry, error) {
	return sqlstore.ReadFinishedPage(ctx, s.relationalStore, through, after, limit)
}

// New borrows db without running migrations. Apply SchemaV1 or call Migrate
// before using the store. The caller closes the pool after workers stop.
func New(db *sql.DB) (*Store, error) {
	store, err := sqlstore.New(db, statements, duplicateKey)
	if err != nil {
		return nil, err
	}
	return &Store{relationalStore: store}, nil
}

// duplicateKey recognizes the server's duplicate-key error without ignoring other failed inserts.
func duplicateKey(err error) bool {
	var server *mysql.MySQLError
	return errors.As(err, &server) && server.Number == 1062
}

// Migrate installs the workflow schema in the pool's current database.
// MySQL serializes concurrent creation of the table with its indexes.
func Migrate(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return workflow.ErrInvalid
	}
	if _, err := db.ExecContext(ctx, SchemaV1); err != nil {
		return fmt.Errorf("create MySQL workflow schema: %w", err)
	}
	var columns int
	err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns c
		JOIN information_schema.tables t ON c.table_schema = t.table_schema AND c.table_name = t.table_name
		WHERE c.table_schema = DATABASE() AND c.table_name = 'workflow_runs' AND t.engine = 'InnoDB'
		AND ((c.column_name = 'id' AND c.column_type = 'varbinary(128)' AND c.column_key = 'PRI')
		OR (c.column_name = 'state' AND c.column_type = 'longblob' AND c.is_nullable = 'NO')
		OR (c.column_name = 'revision' AND c.column_type = 'bigint' AND c.is_nullable = 'NO')
		OR (c.column_name IN ('due_ns','finished_ns') AND c.column_type = 'bigint' AND c.is_nullable = 'YES'))`).Scan(&columns)
	if err != nil {
		return err
	}
	var primaryColumns int
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.statistics
		WHERE table_schema = DATABASE() AND table_name = 'workflow_runs' AND index_name = 'PRIMARY'`).Scan(&primaryColumns)
	if err != nil {
		return err
	}
	if columns != 5 || primaryColumns != 1 {
		return fmt.Errorf("%w: incompatible MySQL workflow_runs schema", workflow.ErrInvalid)
	}
	return nil
}
