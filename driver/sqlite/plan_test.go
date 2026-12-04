package sqlite

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

// TestSQLiteIndexedDiscovery checks bounded scans on a database with an established run history.
func TestSQLiteIndexedDiscovery(t *testing.T) {
	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "plans.db"))
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	var version string
	require(t, store.db.QueryRowContext(ctx, `SELECT sqlite_version()`).Scan(&version), nil)
	t.Logf("SQLite %s", version)
	_, err = store.db.ExecContext(ctx, `WITH RECURSIVE seq(n) AS (
		VALUES (1) UNION ALL SELECT n + 1 FROM seq WHERE n < 10000
	) INSERT INTO workflow_runs (id, revision, due_ns, state)
		SELECT printf('run-%06d', n), 1, CASE WHEN n <= 60 THEN n END, X'' FROM seq;
	WITH RECURSIVE seq(n) AS (VALUES (61) UNION ALL SELECT n + 1 FROM seq WHERE n < 10000)
	INSERT INTO workflow_finished (id, revision, finished_ns) SELECT printf('run-%06d', n), 1, n FROM seq;
	ANALYZE`)
	require(t, err, nil)
	assertSQLiteIndex(t, store.db, "workflow_runs_due", dueIDsQuery, int64(40), 10)
	assertSQLiteIndex(t, store.db, "workflow_runs_due", dueRecordsQuery+` AND (due_ns, id) > (?, ?) ORDER BY due_ns, id LIMIT ?`,
		int64(40), int64(18), "run-000018", 10)
	assertSQLiteIndex(t, store.db, "workflow_finished_age", finishedQuery, int64(100), 10)
	assertSQLiteIndex(t, store.db, "workflow_finished_age", finishedAfterQuery, int64(100), int64(66), "run-000066", 10)
}

// assertSQLiteIndex checks that SQLite plans the actual store query with the expected index.
func assertSQLiteIndex(t *testing.T, db *sql.DB, index, statement string, args ...any) {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `EXPLAIN QUERY PLAN `+statement, args...)
	require(t, err, nil)
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var node, parent, unused int
		var detail string
		require(t, rows.Scan(&node, &parent, &unused, &detail), nil)
		lines = append(lines, detail)
	}
	require(t, rows.Err(), nil)
	plan := strings.Join(lines, "\n")
	t.Log(plan)
	if !strings.Contains(plan, index) {
		t.Fatalf("query plan did not use %s", index)
	}
}
