package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/mysql"
	"github.com/goforj/workflow/driver/postgres"
	"github.com/goforj/workflow/driver/sqlite"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type database struct{ name, dsn string }

// databaseFromEnv uses a local file by default and accepts a DSN for either server store.
func databaseFromEnv() database {
	name, dsn := os.Getenv("WORKFLOW_SQL_DRIVER"), os.Getenv("WORKFLOW_SQL_DSN")
	if name == "" {
		name = "sqlite"
	}
	if name == "sqlite" && dsn == "" {
		dsn = "workflow.db"
	}
	return database{name: name, dsn: dsn}
}

// open leaves pool ownership with the command that creates it.
func (d database) open(ctx context.Context, migrate bool) (workflow.Store, func() error, error) {
	switch d.name {
	case "sqlite":
		store, err := sqlite.Open(ctx, d.dsn)
		if err != nil {
			return nil, nil, err
		}
		return store, store.Close, nil
	case "postgres":
		return openSQL(ctx, "pgx", d.dsn, migrate, postgres.Migrate, postgres.New)
	case "mysql":
		return openSQL(ctx, "mysql", d.dsn, migrate, mysql.Migrate, mysql.New)
	default:
		return nil, nil, fmt.Errorf("unknown WORKFLOW_SQL_DRIVER %q", d.name)
	}
}

// openSQL installs the schema only for the initiating command and lets workers borrow the pool.
func openSQL[S workflow.Store](ctx context.Context, driver, dsn string, migrate bool,
	install func(context.Context, *sql.DB) error, newStore func(*sql.DB) (S, error),
) (workflow.Store, func() error, error) {
	if dsn == "" {
		return nil, nil, errors.New("WORKFLOW_SQL_DSN is required for PostgreSQL and MySQL")
	}
	pool, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, nil, err
	}
	if migrate {
		if err := install(ctx, pool); err != nil {
			return nil, nil, errors.Join(err, pool.Close())
		}
	}
	store, err := newStore(pool)
	if err != nil {
		return nil, nil, errors.Join(err, pool.Close())
	}
	return store, pool.Close, nil
}
