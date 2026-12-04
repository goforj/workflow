// Package sqlstore implements the shared operations of the networked SQL stores.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/goforj/workflow"
)

// Statements defines the bound queries for one SQL dialect.
type Statements struct {
	Create, Load, Update                  string
	Due, Scan, ScanDue                    string
	ScanDueAfter                          string
	Finished, FinishedPage, FinishedAfter string
}

// Store persists opaque workflow state and its scheduling indexes through a caller-owned pool.
type Store struct {
	db        *sql.DB
	queries   Statements
	duplicate func(error) bool
}

var (
	_ workflow.Store          = (*Store)(nil)
	_ workflow.DueScanner     = (*Store)(nil)
	_ workflow.RunScanner     = (*Store)(nil)
	_ workflow.RetentionStore = (*Store)(nil)
)

// New borrows a database pool. A duplicate matcher is optional for dialects
// whose INSERT can report a duplicate without returning an error.
func New(db *sql.DB, queries Statements, duplicate func(error) bool) (*Store, error) {
	if db == nil {
		return nil, workflow.ErrInvalid
	}
	return &Store{db: db, queries: queries, duplicate: duplicate}, nil
}

// Create reserves a run ID before another producer can insert it.
func (s *Store) Create(ctx context.Context, record workflow.Record) (bool, error) {
	due, err := deadline(record.DueAt)
	if err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, s.queries.Create, []byte(record.ID), record.Revision, due, record.State)
	if err != nil && s.duplicate != nil && s.duplicate(err) {
		return false, nil
	}
	return changed(result, err)
}

// Load reads the revision, wake-up, and state from the same committed row.
func (s *Store) Load(ctx context.Context, id string) (workflow.Record, error) {
	record, err := readRecord(s.db.QueryRowContext(ctx, s.queries.Load, []byte(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return workflow.Record{}, workflow.ErrNotFound
	}
	return record, err
}

// Update commits the next revision and supersedes its earlier finish time.
func (s *Store) Update(ctx context.Context, record workflow.Record) (bool, error) {
	return s.UpdateFinished(ctx, record, time.Time{})
}

// UpdateFinished commits the next revision and finish time in one statement.
func (s *Store) UpdateFinished(ctx context.Context, record workflow.Record, finishedAt time.Time) (bool, error) {
	due, err := deadline(record.DueAt)
	if err != nil {
		return false, err
	}
	finished, err := deadline(finishedAt)
	if err != nil {
		return false, err
	}
	return changed(s.db.ExecContext(ctx, s.queries.Update,
		record.Revision, due, record.State, finished, []byte(record.ID), record.Revision-1))
}

// Due lists bounded wake-ups in deadline and byte-wise ID order.
func (s *Store) Due(ctx context.Context, through time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, workflow.ErrInvalid
	}
	due, err := deadline(through)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, s.queries.Due, due, limit)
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

// Scan visits a bounded page in byte-wise ID order.
func (s *Store) Scan(ctx context.Context, afterID string, limit int, visit func(workflow.Record) error) error {
	if limit < 1 {
		return workflow.ErrInvalid
	}
	return s.visit(ctx, visit, s.queries.Scan, []byte(afterID), limit)
}

// ScanDue resumes the deadline scan after the previous page's final row.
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
	if previous.Valid {
		return s.visit(ctx, visit, s.queries.ScanDueAfter, due, previous, previous, []byte(after.ID), limit)
	}
	return s.visit(ctx, visit, s.queries.ScanDue, due, limit)
}

// Finished lists current finish revisions in cutoff and byte-wise ID order.
func (s *Store) Finished(ctx context.Context, through time.Time, limit int) ([]workflow.FinishedRun, error) {
	if limit < 1 {
		return nil, workflow.ErrInvalid
	}
	cutoff, err := deadline(through)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, s.queries.Finished, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var runs []workflow.FinishedRun
	for rows.Next() {
		var run workflow.FinishedRun
		if err := rows.Scan(&run.ID, &run.Revision); err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

// ReadFinishedPage lists one page using the driver's cursor-aware queries.
// Drivers opt into FinishedScanner by exposing this as FinishedAfter.
func ReadFinishedPage(ctx context.Context, s *Store, through time.Time, after workflow.FinishedCursor, limit int) ([]workflow.FinishedEntry, error) {
	if limit < 1 {
		return nil, workflow.ErrInvalid
	}
	cutoff, err := deadline(through)
	if err != nil {
		return nil, err
	}
	previous, err := deadline(after.FinishedAt)
	if err != nil {
		return nil, err
	}
	query, args := s.queries.FinishedPage, []any{cutoff, limit}
	if previous.Valid {
		query, args = s.queries.FinishedAfter, []any{cutoff, previous, previous, []byte(after.ID), limit}
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []workflow.FinishedEntry
	for rows.Next() {
		var entry workflow.FinishedEntry
		var finished int64
		if err := rows.Scan(&entry.ID, &entry.Revision, &finished); err != nil {
			return nil, err
		}
		entry.FinishedAt = time.Unix(0, finished).UTC()
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

// visit leaves row ownership with the caller and closes the cursor when visiting stops.
func (s *Store) visit(ctx context.Context, visit func(workflow.Record) error, query string, args ...any) error {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		record, err := readRecord(rows)
		if err != nil {
			return err
		}
		if err := visit(record); err != nil {
			return err
		}
	}
	return rows.Err()
}

// readRecord keeps row decoding identical for point reads and scans.
func readRecord(row interface{ Scan(...any) error }) (workflow.Record, error) {
	var record workflow.Record
	var due sql.NullInt64
	if err := row.Scan(&record.ID, &record.Revision, &due, &record.State); err != nil {
		return workflow.Record{}, err
	}
	if due.Valid {
		record.DueAt = time.Unix(0, due.Int64).UTC()
	}
	return record, nil
}

// deadline keeps nullable deadlines exact and rejects dates that overflow int64 nanoseconds.
func deadline(at time.Time) (sql.NullInt64, error) {
	if at.IsZero() {
		return sql.NullInt64{}, nil
	}
	nanos := at.UnixNano()
	if !time.Unix(0, nanos).Equal(at) {
		return sql.NullInt64{}, fmt.Errorf("%w: SQL deadline outside the nanosecond range", workflow.ErrInvalid)
	}
	return sql.NullInt64{Int64: nanos, Valid: true}, nil
}

// changed distinguishes a lost revision race from a database error.
func changed(result sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}
