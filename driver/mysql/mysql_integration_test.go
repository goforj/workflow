//go:build integration

package mysql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/goforj/workflow"
	"github.com/goforj/workflow/workflowtest"
)

// TestMySQLStoreContracts exercises the real driver from two connection pools.
func TestMySQLStoreContracts(t *testing.T) {
	t.Run("single connection", func(t *testing.T) {
		first, _ := mysqlPools(t)
		requireMySQL(t, Migrate(t.Context(), first), nil)
		store, err := New(first)
		requireMySQL(t, err, nil)
		requireMySQL(t, workflowtest.CheckStore(t.Context(), store), nil)
	})
	t.Run("independent connections", func(t *testing.T) {
		first, second := mysqlStores(t)
		requireMySQL(t, workflowtest.CheckSharedStore(t.Context(), first, second), nil)
	})
	t.Run("retention", func(t *testing.T) {
		first, second := mysqlStores(t)
		requireMySQL(t, workflowtest.CheckSharedRetention(t.Context(), first, second), nil)
	})
}

// TestMySQLMigrations checks repeatable and caller-managed setup and rejects a mismatched schema.
func TestMySQLMigrations(t *testing.T) {
	t.Run("concurrent", func(t *testing.T) {
		first, second := mysqlPools(t)
		errs := make(chan error, 6)
		for _, pool := range []*sql.DB{first, second, first, second, first, second} {
			go func() { errs <- Migrate(t.Context(), pool) }()
		}
		for range cap(errs) {
			requireMySQL(t, <-errs, nil)
		}
	})
	t.Run("external migration", func(t *testing.T) {
		first, second := mysqlPools(t)
		_, err := first.ExecContext(t.Context(), SchemaV1)
		requireMySQL(t, err, nil)
		store, err := New(second)
		requireMySQL(t, err, nil)
		requireMySQL(t, workflowtest.CheckStore(t.Context(), store), nil)
		requireMySQL(t, Migrate(t.Context(), second), nil)
	})
	t.Run("incompatible", func(t *testing.T) {
		first, _ := mysqlPools(t)
		_, err := first.ExecContext(t.Context(), `CREATE TABLE workflow_runs (
			id varchar(128) PRIMARY KEY, revision bigint NOT NULL, due_ns bigint, state longblob NOT NULL, finished_ns bigint)
			ENGINE=InnoDB`)
		requireMySQL(t, err, nil)
		requireMySQL(t, Migrate(t.Context(), first), workflow.ErrInvalid)
	})
}

// TestMySQLIndexedDiscovery verifies bounded scans use the intended indexes on a settled history.
func TestMySQLIndexedDiscovery(t *testing.T) {
	ctx := t.Context()
	db, _ := mysqlPools(t)
	requireMySQL(t, Migrate(ctx, db), nil)
	_, err := db.ExecContext(ctx, `INSERT INTO workflow_runs (id, revision, due_ns, state, finished_ns)
		WITH RECURSIVE seq AS (SELECT 0 AS i UNION ALL SELECT i + 1 FROM seq WHERE i < 99)
		SELECT CONCAT('run-', LPAD(n, 6, '0')), 1,
			CASE WHEN n <= 60 THEN n END, X'', CASE WHEN n > 60 THEN n END
		FROM (SELECT row_part.i * 100 + column_part.i + 1 AS n FROM seq row_part CROSS JOIN seq column_part) numbers`)
	requireMySQL(t, err, nil)
	_, err = db.ExecContext(ctx, `ANALYZE TABLE workflow_runs`)
	requireMySQL(t, err, nil)
	assertMySQLIndex(t, db, "workflow_runs_due", statements.Due, int64(40), 10)
	assertMySQLIndex(t, db, "workflow_runs_due", statements.ScanDueAfter, int64(40), int64(18), int64(18), []byte("run-000018"), 10)
	assertMySQLIndex(t, db, "workflow_runs_finished", statements.Finished, int64(100), 10)
	assertMySQLIndex(t, db, "workflow_runs_finished", statements.FinishedAfter, int64(100), int64(66), int64(66), []byte("run-000066"), 10)
}

// assertMySQLIndex checks the database's plan for the actual store statement.
func assertMySQLIndex(t *testing.T, db *sql.DB, index, query string, args ...any) {
	t.Helper()
	var plan string
	requireMySQL(t, db.QueryRowContext(t.Context(), `EXPLAIN FORMAT=TREE `+query, args...).Scan(&plan), nil)
	t.Log(plan)
	if !strings.Contains(plan, index) {
		t.Fatalf("query plan did not use %s", index)
	}
}

// mysqlStores provisions an isolated database and constructs both stores.
func mysqlStores(t *testing.T) (*Store, *Store) {
	t.Helper()
	first, second := mysqlPools(t)
	requireMySQL(t, Migrate(t.Context(), first), nil)
	writer, err := New(first)
	requireMySQL(t, err, nil)
	reader, err := New(second)
	requireMySQL(t, err, nil)
	return writer, reader
}

// mysqlPools uses a separate database for every test, including against external fixtures.
func mysqlPools(t *testing.T) (*sql.DB, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("WORKFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Fatal("WORKFLOW_TEST_MYSQL_DSN is required by the integration test")
	}
	config, err := mysql.ParseDSN(dsn)
	requireMySQL(t, err, nil)
	adminConnector, err := mysql.NewConnector(config)
	requireMySQL(t, err, nil)
	admin := sql.OpenDB(adminConnector)
	t.Cleanup(func() { requireMySQL(t, admin.Close(), nil) })
	name := "workflow_test_" + rand.Text()
	_, err = admin.ExecContext(t.Context(), "CREATE DATABASE `"+name+"`")
	requireMySQL(t, err, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.ExecContext(ctx, "DROP DATABASE `"+name+"`")
		requireMySQL(t, err, nil)
	})
	config.DBName = name
	connector, err := mysql.NewConnector(config)
	requireMySQL(t, err, nil)
	first, second := sql.OpenDB(connector), sql.OpenDB(connector)
	t.Cleanup(func() { requireMySQL(t, errors.Join(first.Close(), second.Close()), nil) })
	return first, second
}
