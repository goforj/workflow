package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/goforj/workflow"
	mysqlstore "github.com/goforj/workflow/driver/mysql"
	"github.com/goforj/workflow/driver/postgres"
)

// TestDatabaseLostConnection aborts a blocked write on an identified fixture session.
func TestDatabaseLostConnection(t *testing.T) {
	for _, driver := range []string{"postgres", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			db := testDatabase(t, driver)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			sqlDriver, session, lock, blocked := "pgx", "SELECT pg_backend_pid()",
				"SELECT id FROM workflow_runs WHERE id = $1 FOR UPDATE",
				"SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock')"
			if driver == "mysql" {
				sqlDriver, session, lock, blocked = "mysql", "SELECT CONNECTION_ID()",
					"SELECT id FROM workflow_runs WHERE id = ? FOR UPDATE",
					"SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits w JOIN performance_schema.threads t ON w.REQUESTING_THREAD_ID=t.THREAD_ID WHERE t.PROCESSLIST_ID = ?)"
			}
			control, err := sql.Open(sqlDriver, db.dsn)
			require(t, err, nil)
			defer control.Close()
			pool, err := sql.Open(sqlDriver, db.dsn)
			require(t, err, nil)
			defer pool.Close()
			pool.SetMaxOpenConns(1)
			var store workflow.Store
			if driver == "mysql" {
				require(t, mysqlstore.Migrate(ctx, control), nil)
				store, err = mysqlstore.New(pool)
			} else {
				require(t, postgres.Migrate(ctx, control), nil)
				store, err = postgres.New(pool)
			}
			require(t, err, nil)
			engine, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)
			const definition = workflow.Definition[int, int]("wire.v1")
			const inbox = workflow.Inbox[int]("reply")
			require(t, definition.Register(engine, func(r *workflow.Run, _ int) (int, error) {
				return inbox.Next(r, "reply")
			}), nil)
			_, err = definition.Start(ctx, engine, "run", 0)
			require(t, err, nil)
			require(t, engine.Advance(ctx, "run"), nil)
			before, err := engine.InspectRevision(ctx, "run")
			require(t, err, nil)
			var pid int64
			require(t, pool.QueryRowContext(ctx, session).Scan(&pid), nil)
			tx, err := control.BeginTx(ctx, nil)
			require(t, err, nil)
			defer tx.Rollback()
			var id string
			require(t, tx.QueryRowContext(ctx, lock, "run").Scan(&id), nil)
			done := make(chan error, 1)
			go func() { done <- inbox.Send(ctx, engine, "run", "message", 42) }()
			waitForBlockedSession(t, ctx, control, blocked, pid)
			if driver == "mysql" {
				_, err = control.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", pid))
			} else {
				var terminated bool
				err = control.QueryRowContext(ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&terminated)
				if err == nil && !terminated {
					t.Fatal("fixture session was not terminated")
				}
			}
			require(t, err, nil)
			require(t, <-done, workflow.ErrCommitUnknown)
			require(t, tx.Rollback(), nil)
			after, err := engine.InspectRevision(ctx, "run")
			require(t, err, nil)
			if after.Revision != before.Revision || after.Run.Status != workflow.Waiting {
				t.Fatalf("interrupted write changed the run: %+v", after)
			}
			require(t, inbox.Send(ctx, engine, "run", "message", 42), nil)
			require(t, inbox.Send(ctx, engine, "run", "message", 42), nil)
			require(t, engine.Advance(ctx, "run"), nil)
			value, err := definition.Result(ctx, engine, "run")
			require(t, err, nil)
			if value != 42 {
				t.Fatalf("restored write produced %d", value)
			}
		})
	}
}

// waitForBlockedSession verifies the exact fixture connection is waiting on a lock.
func waitForBlockedSession(t *testing.T, ctx context.Context, pool *sql.DB, query string, pid int64) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		require(t, pool.QueryRowContext(ctx, query, pid).Scan(&waiting), nil)
		if waiting {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("fixture session did not block on the workflow row")
		case <-ticker.C:
		}
	}
}

// TestDatabaseRollingDeploymentAndRestore resumes a parked definition from a native backup.
func TestDatabaseRollingDeploymentAndRestore(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			db := testDatabase(t, driver)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			store, closeStore, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { _ = closeStore() })
			old, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)
			const v1 = workflow.Definition[int, int]("quote.v1")
			const v2 = workflow.Definition[int, int]("quote.v2")
			const reply = workflow.Signal[int]("decision")
			oldCalls := 0
			original := func(run *workflow.Run, price int) (int, error) {
				if err := run.Do("reserve", func(context.Context) error {
					oldCalls++
					return nil
				}); err != nil {
					return 0, err
				}
				decision, err := reply.Await(run)
				return price + decision, err
			}
			require(t, v1.Register(old, original), nil)
			_, err = v1.Start(ctx, old, "old", 40)
			require(t, err, nil)
			require(t, old.Advance(ctx, "old"), nil)
			awaitRun(t, ctx, old, "old", workflow.Waiting, "decision")
			bad, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)
			require(t, v1.Register(bad, func(run *workflow.Run, _ int) (int, error) {
				return 0, run.Do("renamed", func(context.Context) error {
					t.Error("incompatible replacement called an external effect")
					return nil
				})
			}), nil)
			require(t, bad.CheckReplay(ctx, "old"), workflow.ErrReplay)
			restore := backupFixture(t, ctx, db)
			_, err = v2.Start(ctx, old, "new", 42)
			require(t, err, nil)
			require(t, old.Advance(ctx, "new"), workflow.ErrDefinition)
			require(t, reply.Send(ctx, old, "old", 1), nil)
			require(t, old.Advance(ctx, "old"), nil)
			require(t, closeStore(), nil)

			db = restore()
			store, closeRestored, err := db.open(ctx, false)
			require(t, err, nil)
			defer closeRestored()
			replacement, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)
			require(t, v1.Register(replacement, original), nil)
			require(t, v2.Register(replacement, func(_ *workflow.Run, price int) (int, error) {
				return price * 2, nil
			}), nil)
			_, err = replacement.Inspect(ctx, "new")
			require(t, err, workflow.ErrNotFound)
			require(t, replacement.CheckReplay(ctx, "old"), nil)
			require(t, reply.Send(ctx, replacement, "old", 2), nil)
			require(t, replacement.Advance(ctx, "old"), nil)
			_, err = v2.Start(ctx, replacement, "new", 21)
			require(t, err, nil)
			require(t, replacement.Advance(ctx, "new"), nil)
			oldResult, err := v1.Result(ctx, replacement, "old")
			require(t, err, nil)
			newResult, err := v2.Result(ctx, replacement, "new")
			require(t, err, nil)
			if oldResult != 42 || newResult != 42 || oldCalls != 1 {
				t.Fatalf("old result = %d, new result = %d, external calls = %d", oldResult, newResult, oldCalls)
			}
		})
	}
}

// backupFixture captures a native snapshot and returns a restore operation for that fixture.
func backupFixture(t *testing.T, ctx context.Context, db database) func() database {
	t.Helper()
	if db.name == "sqlite" {
		backup := filepath.Join(t.TempDir(), "restored.db")
		pool, err := sql.Open("sqlite", db.dsn)
		require(t, err, nil)
		defer pool.Close()
		_, err = pool.ExecContext(ctx, "VACUUM main INTO ?", backup)
		require(t, err, nil)
		return func() database { return database{"sqlite", backup} }
	}
	container := os.Getenv("WORKFLOW_TEST_" + map[string]string{"postgres": "POSTGRES", "mysql": "MYSQL"}[db.name] + "_CONTAINER")
	if container == "" {
		t.Skip("run make test-sql for native backup and restore")
	}
	if db.name == "postgres" {
		location, err := url.Parse(db.dsn)
		require(t, err, nil)
		schema := location.Query().Get("search_path")
		backup := dockerSQL(t, ctx, nil, container, "pg_dump", "-U", "postgres", "--schema="+schema, "--clean", "--if-exists")
		return func() database {
			dockerSQL(t, ctx, backup, container, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1")
			return db
		}
	}
	config, err := mysql.ParseDSN(db.dsn)
	require(t, err, nil)
	backup := dockerSQL(t, ctx, nil, container, "sh", "-c", `MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysqldump -uroot "$1"`, "backup", config.DBName)
	return func() database {
		dockerSQL(t, ctx, backup, container, "sh", "-c", `MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot "$1"`, "restore", config.DBName)
		return db
	}
}

// dockerSQL runs native backup and restore tools on the explicitly configured test container.
func dockerSQL(t *testing.T, ctx context.Context, input []byte, container string, args ...string) []byte {
	t.Helper()
	command := exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", container}, args...)...)
	command.Stdin = bytes.NewReader(input)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("native fixture tool %s: %v: %s", args[0], err, stderr.String())
	}
	return output
}
