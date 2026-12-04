// Package sqlite persists workflow runs in an embedded SQLite database.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/goforj/workflow"
	"modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS workflow_runs (
	id TEXT PRIMARY KEY NOT NULL,
	revision INTEGER NOT NULL,
	due_ns INTEGER,
	state BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS workflow_runs_due
	ON workflow_runs (due_ns, id) WHERE due_ns IS NOT NULL;
`

const updateRun = `UPDATE workflow_runs SET revision = ?, due_ns = ?, state = ?
	WHERE id = ? AND revision = ?`

const dueIDsQuery = `SELECT id FROM workflow_runs WHERE due_ns <= ? ORDER BY due_ns, id LIMIT ?`
const dueRecordsQuery = `SELECT id, revision, due_ns, state FROM workflow_runs WHERE due_ns <= ?`

// Store persists workflow state and an index of due runs in a SQLite file.
type Store struct {
	db *sql.DB
}

var _ workflow.Store = (*Store)(nil)
var _ workflow.RunScanner = (*Store)(nil)
var _ workflow.DueScanner = (*Store)(nil)

var createMu sync.Mutex

// Open prepares a local database file and enables WAL mode for concurrent readers.
// Close the returned store after all producers and workers stop using it.
func Open(ctx context.Context, filename string) (*Store, error) {
	if filename == "" {
		return nil, workflow.ErrInvalid
	}
	path, err := filepath.Abs(filename)
	if err == nil {
		err = createPrivateFile(path)
	}
	if err != nil {
		return nil, err
	}

	location := url.URL{
		Scheme: "file",
		Path:   filepath.ToSlash(path),
		RawQuery: url.Values{"_pragma": {
			"busy_timeout(5000)",
			"journal_mode(WAL)",
			"synchronous(FULL)",
		}}.Encode(),
	}
	return openDatabase(ctx, location.String())
}

// openDatabase validates the DSN before creating the pool that owns the SQLite connection.
func openDatabase(ctx context.Context, dsn string) (*Store, error) {
	connector, err := sqlite.NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, schema+retentionSchema); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &Store{db: db}, nil
}

// createPrivateFile gives new databases private permissions without opening and
// closing a second file descriptor on a database SQLite may already have locked.
func createPrivateFile(path string) error {
	createMu.Lock()
	defer createMu.Unlock()
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return file.Close()
}

// Close releases the underlying SQL connection.
func (s *Store) Close() error {
	return s.db.Close()
}

// Create commits the first revision and preserves the record if another producer won.
func (s *Store) Create(ctx context.Context, record workflow.Record) (bool, error) {
	due, err := deadline(record.DueAt)
	if err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, `
		INSERT INTO workflow_runs (id, revision, due_ns, state)
		VALUES (?, ?, ?, ?) ON CONFLICT (id) DO NOTHING`,
		record.ID, record.Revision, due, record.State)
	return changed(result, err)
}

// Load reads state and its scheduling metadata from the same committed row.
func (s *Store) Load(ctx context.Context, id string) (workflow.Record, error) {
	record := workflow.Record{ID: id}
	var due sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT revision, due_ns, state FROM workflow_runs WHERE id = ?`, id).
		Scan(&record.Revision, &due, &record.State)
	if errors.Is(err, sql.ErrNoRows) {
		return workflow.Record{}, workflow.ErrNotFound
	}
	if err != nil {
		return workflow.Record{}, err
	}
	if due.Valid {
		record.DueAt = time.Unix(0, due.Int64).UTC()
	}
	return record, nil
}

// Update fences the write with the previous revision in the same SQL statement.
func (s *Store) Update(ctx context.Context, record workflow.Record) (bool, error) {
	due, err := deadline(record.DueAt)
	if err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, updateRun,
		record.Revision, due, record.State, record.ID, record.Revision-1)
	return changed(result, err)
}

// Due scans the deadline index for pending timers and expired worker claims.
func (s *Store) Due(ctx context.Context, through time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, workflow.ErrInvalid
	}
	due, err := deadline(through)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, dueIDsQuery, due, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ScanDue uses the deadline index to resume past the previous page's last run.
func (s *Store) ScanDue(ctx context.Context, through time.Time, after workflow.DueCursor, limit int, visit func(workflow.Record) error) error {
	if limit < 1 {
		return workflow.ErrInvalid
	}
	due, err := deadline(through)
	if err != nil {
		return err
	}
	previous, err := deadline(after.DueAt)
	if err != nil {
		return err
	}
	query := dueRecordsQuery
	args := []any{due}
	if previous.Valid {
		query += ` AND (due_ns, id) > (?, ?)`
		args = append(args, previous, after.ID)
	}
	query += ` ORDER BY due_ns, id LIMIT ?`
	return s.visitRecords(ctx, visit, query, append(args, limit)...)
}

// Scan streams a page in primary-key order without loading all run payloads
// into memory. The visitor must avoid calling back into this store.
func (s *Store) Scan(ctx context.Context, afterID string, limit int, visit func(workflow.Record) error) error {
	if limit < 1 {
		return workflow.ErrInvalid
	}
	return s.visitRecords(ctx, visit, `
		SELECT id, revision, due_ns, state FROM workflow_runs WHERE id > ?
		ORDER BY id LIMIT ?`, afterID, limit)
}

// visitRecords decodes the fields shared by due scans and operator listing.
func (s *Store) visitRecords(ctx context.Context, visit func(workflow.Record) error, query string, args ...any) error {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var record workflow.Record
		var due sql.NullInt64
		if err := rows.Scan(&record.ID, &record.Revision, &due, &record.State); err != nil {
			return err
		}
		if due.Valid {
			record.DueAt = time.Unix(0, due.Int64).UTC()
		}
		if err := visit(record); err != nil {
			return err
		}
	}
	return rows.Err()
}

// deadline maps unscheduled runs to SQL NULL and rejects timestamps that would wrap.
func deadline(value time.Time) (sql.NullInt64, error) {
	if value.IsZero() {
		return sql.NullInt64{}, nil
	}
	nanos := value.UnixNano()
	if !time.Unix(0, nanos).Equal(value) {
		return sql.NullInt64{}, fmt.Errorf("%w: SQLite deadline outside the nanosecond range", workflow.ErrInvalid)
	}
	return sql.NullInt64{Int64: nanos, Valid: true}, nil
}

// changed reports whether the insert or compare-and-swap affected a row.
func changed(result sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}
