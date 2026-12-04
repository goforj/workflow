package sqlite

import (
	"context"
	"time"

	"github.com/goforj/workflow"
)

const retentionSchema = `
CREATE TABLE IF NOT EXISTS workflow_finished (
	id TEXT PRIMARY KEY NOT NULL,
	revision INTEGER NOT NULL,
	finished_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS workflow_finished_age ON workflow_finished (finished_ns, id);
`

const finishedQuery = `SELECT f.id, f.revision FROM workflow_finished f
	JOIN workflow_runs r ON r.id = f.id AND r.revision = f.revision
	WHERE f.finished_ns <= ? ORDER BY f.finished_ns, f.id LIMIT ?`

var _ workflow.RetentionStore = (*Store)(nil)

// UpdateFinished commits finish metadata in the same transaction as the run.
func (s *Store) UpdateFinished(ctx context.Context, record workflow.Record, finishedAt time.Time) (bool, error) {
	due, err := deadline(record.DueAt)
	if err != nil {
		return false, err
	}
	finished, err := deadline(finishedAt)
	if err != nil {
		return false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	updated, err := changed(tx.ExecContext(ctx, updateRun,
		record.Revision, due, record.State, record.ID, record.Revision-1))
	if err != nil || !updated {
		return false, err
	}
	if finished.Valid {
		_, err = tx.ExecContext(ctx, `INSERT INTO workflow_finished (id, revision, finished_ns) VALUES (?, ?, ?)
			ON CONFLICT (id) DO UPDATE SET revision = excluded.revision, finished_ns = excluded.finished_ns`,
			record.ID, record.Revision, finished)
	} else {
		_, err = tx.ExecContext(ctx, `DELETE FROM workflow_finished WHERE id = ?`, record.ID)
	}
	if err != nil {
		return false, err
	}
	err = tx.Commit()
	return err == nil, err
}

// Finished scans the age index and ignores superseded revisions.
func (s *Store) Finished(ctx context.Context, through time.Time, limit int) ([]workflow.FinishedRun, error) {
	if limit < 1 {
		return nil, workflow.ErrInvalid
	}
	cutoff, err := deadline(through)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, finishedQuery, cutoff, limit)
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
