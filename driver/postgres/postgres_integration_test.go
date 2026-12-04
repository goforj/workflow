//go:build integration

package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/workflowtest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// TestPostgresStoreContracts exercises the real driver from two connection pools.
func TestPostgresStoreContracts(t *testing.T) {
	t.Run("single connection", func(t *testing.T) {
		first, _ := postgresPools(t)
		requirePostgres(t, Migrate(t.Context(), first), nil)
		store, err := New(first)
		requirePostgres(t, err, nil)
		requirePostgres(t, workflowtest.CheckStore(t.Context(), store), nil)
	})
	t.Run("independent connections", func(t *testing.T) {
		first, second := postgresStores(t)
		requirePostgres(t, workflowtest.CheckSharedStore(t.Context(), first, second), nil)
	})
	t.Run("retention", func(t *testing.T) {
		first, second := postgresStores(t)
		requirePostgres(t, workflowtest.CheckSharedRetention(t.Context(), first, second), nil)
	})
}

// TestPostgresMigrations checks repeatable and caller-managed setup and rejects a mismatched schema.
func TestPostgresMigrations(t *testing.T) {
	t.Run("concurrent", func(t *testing.T) {
		first, second := postgresPools(t)
		errs := make(chan error, 6)
		for _, pool := range []*sql.DB{first, second, first, second, first, second} {
			go func() { errs <- Migrate(t.Context(), pool) }()
		}
		for range cap(errs) {
			requirePostgres(t, <-errs, nil)
		}
	})
	t.Run("external migration", func(t *testing.T) {
		first, second := postgresPools(t)
		_, err := first.ExecContext(t.Context(), SchemaV1)
		requirePostgres(t, err, nil)
		store, err := New(second)
		requirePostgres(t, err, nil)
		requirePostgres(t, workflowtest.CheckStore(t.Context(), store), nil)
		requirePostgres(t, Migrate(t.Context(), second), nil)
	})
	t.Run("incompatible", func(t *testing.T) {
		first, _ := postgresPools(t)
		_, err := first.ExecContext(t.Context(), `CREATE TABLE workflow_runs (
			id text PRIMARY KEY, revision bigint NOT NULL, due_ns bigint, state bytea NOT NULL, finished_ns bigint)`)
		requirePostgres(t, err, nil)
		requirePostgres(t, Migrate(t.Context(), first), workflow.ErrInvalid)
	})
}

// postgresStores provisions an isolated schema and constructs both stores.
func postgresStores(t *testing.T) (*Store, *Store) {
	t.Helper()
	first, second := postgresPools(t)
	requirePostgres(t, Migrate(t.Context(), first), nil)
	writer, err := New(first)
	requirePostgres(t, err, nil)
	reader, err := New(second)
	requirePostgres(t, err, nil)
	return writer, reader
}

// postgresPools uses a separate schema for every test, including against external fixtures.
func postgresPools(t *testing.T) (*sql.DB, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("WORKFLOW_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Fatal("WORKFLOW_TEST_POSTGRES_DSN is required by the integration test")
	}
	config, err := pgx.ParseConfig(dsn)
	requirePostgres(t, err, nil)
	admin := stdlib.OpenDB(*config)
	t.Cleanup(func() { requirePostgres(t, admin.Close(), nil) })
	name := "workflow_test_" + rand.Text()
	identifier := pgx.Identifier{name}.Sanitize()
	_, err = admin.ExecContext(t.Context(), `CREATE SCHEMA `+identifier)
	requirePostgres(t, err, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.ExecContext(ctx, `DROP SCHEMA `+identifier+` CASCADE`)
		requirePostgres(t, err, nil)
	})
	config.RuntimeParams["search_path"] = identifier
	first, second := stdlib.OpenDB(*config), stdlib.OpenDB(*config)
	t.Cleanup(func() { requirePostgres(t, errors.Join(first.Close(), second.Close()), nil) })
	return first, second
}
