package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

type testConnection struct {
	exec  func(string, []driver.NamedValue) (driver.Result, error)
	query func(string, []driver.NamedValue) (driver.Rows, error)
}

// Connect supplies one connection for the database/sql test pool.
func (c *testConnection) Connect(context.Context) (driver.Conn, error) { return c, nil }

// Driver returns the connector's underlying driver.
func (c *testConnection) Driver() driver.Driver { return c }

// Open opens the same connection when using the non-context driver API.
func (c *testConnection) Open(string) (driver.Conn, error) { return c, nil }

// Close leaves the fixture available for subsequent assertions.
func (*testConnection) Close() error { return nil }

// Prepare rejects any unexpected fallback to prepared statements in the fixture.
func (*testConnection) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }

// Begin rejects transactions because shared store writes use a single statement.
func (*testConnection) Begin() (driver.Tx, error) { return nil, driver.ErrSkip }

// ExecContext runs the scripted write and exposes the bound parameters.
func (c *testConnection) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.exec(query, args)
}

// QueryContext runs the scripted read and exposes the bound parameters.
func (c *testConnection) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.query(query, args)
}

type testRows struct {
	columns []string
	values  [][]driver.Value
	end     error
	closed  bool
}

// Columns identifies the fields that database/sql decodes.
func (r *testRows) Columns() []string { return r.columns }

// Close records whether an interrupted scan released its cursor.
func (r *testRows) Close() error { r.closed = true; return nil }

// Next supplies the next scripted row or the configured iteration failure.
func (r *testRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		if r.end != nil {
			return r.end
		}
		return io.EOF
	}
	copy(dest, r.values[0])
	r.values = r.values[1:]
	return nil
}

var queries = Statements{
	Create: "create", Load: "load", Update: "update", Due: "due", Scan: "scan",
	ScanDue: "scan-due", ScanDueAfter: "scan-due-after",
	Finished: "finished", FinishedPage: "finished-page", FinishedAfter: "finished-after",
}

// TestWrites checks byte arguments, lost revisions, and error classification at the driver boundary.
func TestWrites(t *testing.T) {
	ctx := t.Context()
	badDate := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Unix(0, 33).UTC()
	record := workflow.Record{ID: "a\x00b", Revision: 1, DueAt: now, State: []byte{0, 0xff}}
	duplicate, broken := errors.New("duplicate key"), errors.New("write failed")
	connection := &testConnection{}
	db := sql.OpenDB(connection)
	t.Cleanup(func() { _ = db.Close() })
	s, err := New(db, queries, func(err error) bool { return errors.Is(err, duplicate) })
	checkErr(t, err, nil)
	_, err = New(nil, queries, nil)
	checkErr(t, err, workflow.ErrInvalid)
	for _, tc := range []struct {
		result driver.Result
		cause  error
		won    bool
		want   error
	}{
		{driver.RowsAffected(1), nil, true, nil},
		{driver.RowsAffected(0), nil, false, nil},
		{nil, duplicate, false, nil},
		{nil, broken, false, broken},
	} {
		connection.exec = func(query string, args []driver.NamedValue) (driver.Result, error) {
			assertQuery(t, query, args, queries.Create, []byte("a\x00b"), int64(1), int64(33), []byte{0, 0xff})
			return tc.result, tc.cause
		}
		won, err := s.Create(ctx, record)
		checkErr(t, err, tc.want)
		if won != tc.won {
			t.Fatalf("create won = %t, want %t", won, tc.won)
		}
	}
	record.Revision = 2
	record.DueAt = time.Time{}
	for _, finish := range []time.Time{now, {}} {
		connection.exec = func(query string, args []driver.NamedValue) (driver.Result, error) {
			var marked driver.Value
			if !finish.IsZero() {
				marked = int64(33)
			}
			assertQuery(t, query, args, queries.Update, int64(2), nil, []byte{0, 0xff}, marked, []byte("a\x00b"), int64(1))
			return driver.RowsAffected(1), nil
		}
		var won bool
		if finish.IsZero() {
			won, err = s.Update(ctx, record)
		} else {
			won, err = s.UpdateFinished(ctx, record, finish)
		}
		checkErr(t, err, nil)
		if !won {
			t.Fatalf("update missed revision at finish %v", finish)
		}
	}
	_, err = s.UpdateFinished(ctx, record, badDate)
	checkErr(t, err, workflow.ErrInvalid)
	record.DueAt = badDate
	_, err = s.Create(ctx, record)
	checkErr(t, err, workflow.ErrInvalid)
	_, err = s.Update(ctx, record)
	checkErr(t, err, workflow.ErrInvalid)
}

// TestQueries verifies bounds, parameter order, and cleanup on read failures.
func TestQueries(t *testing.T) {
	ctx := t.Context()
	connection := &testConnection{}
	db := sql.OpenDB(connection)
	t.Cleanup(func() { _ = db.Close() })
	s, err := New(db, queries, nil)
	checkErr(t, err, nil)
	badDate := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Unix(0, 33).UTC()
	visitErr := errors.New("stop visiting")
	visit := func(workflow.Record) error { return nil }
	for _, check := range []error{
		s.Scan(ctx, "", 0, visit),
		s.ScanDue(ctx, now, workflow.DueCursor{}, 0, visit),
		s.ScanDue(ctx, badDate, workflow.DueCursor{}, 1, visit),
		s.ScanDue(ctx, now, workflow.DueCursor{DueAt: badDate}, 1, visit),
	} {
		checkErr(t, check, workflow.ErrInvalid)
	}
	for _, boundary := range []struct {
		at    time.Time
		limit int
	}{{now, 0}, {badDate, 1}} {
		_, err := s.Due(ctx, boundary.at, boundary.limit)
		checkErr(t, err, workflow.ErrInvalid)
		_, err = s.Finished(ctx, boundary.at, boundary.limit)
		checkErr(t, err, workflow.ErrInvalid)
		_, err = ReadFinishedPage(ctx, s, boundary.at, workflow.FinishedCursor{}, boundary.limit)
		checkErr(t, err, workflow.ErrInvalid)
	}
	malformed := errors.New("query failed")
	connection.query = func(string, []driver.NamedValue) (driver.Rows, error) { return nil, malformed }
	_, err = s.Due(ctx, now, 1)
	checkErr(t, err, malformed)
	_, err = s.Finished(ctx, now, 1)
	checkErr(t, err, malformed)
	_, err = ReadFinishedPage(ctx, s, now, workflow.FinishedCursor{}, 1)
	checkErr(t, err, malformed)
	_, err = ReadFinishedPage(ctx, s, now, workflow.FinishedCursor{FinishedAt: badDate}, 1)
	checkErr(t, err, workflow.ErrInvalid)
	checkErr(t, s.Scan(ctx, "", 1, visit), malformed)
	for _, tc := range []struct {
		row driver.Value
		err error
	}{{[]byte("a"), nil}, {nil, malformed}} {
		connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
			assertQuery(t, query, args, queries.Due, int64(33), int64(2))
			return &testRows{columns: []string{"id"}, values: [][]driver.Value{{tc.row}}}, nil
		}
		ids, err := s.Due(ctx, now, 2)
		if tc.err == nil {
			checkErr(t, err, nil)
			if !reflect.DeepEqual(ids, []string{"a"}) {
				t.Fatalf("due IDs = %v", ids)
			}
		} else if err == nil {
			t.Fatal("due scan accepted NULL ID")
		}
		connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
			assertQuery(t, query, args, queries.Finished, int64(33), int64(2))
			return &testRows{columns: []string{"id", "revision"}, values: [][]driver.Value{{tc.row, int64(2)}}}, nil
		}
		finished, err := s.Finished(ctx, now, 2)
		if tc.err == nil {
			checkErr(t, err, nil)
			if !reflect.DeepEqual(finished, []workflow.FinishedRun{{ID: "a", Revision: 2}}) {
				t.Fatalf("finished runs = %v", finished)
			}
		} else if err == nil {
			t.Fatal("finished scan accepted NULL ID")
		}
		connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
			assertQuery(t, query, args, queries.FinishedPage, int64(33), int64(2))
			return &testRows{columns: []string{"id", "revision", "finished_ns"}, values: [][]driver.Value{{tc.row, int64(2), int64(32)}}}, nil
		}
		page, err := ReadFinishedPage(ctx, s, now, workflow.FinishedCursor{}, 2)
		if tc.err == nil {
			checkErr(t, err, nil)
			want := []workflow.FinishedEntry{{FinishedRun: workflow.FinishedRun{ID: "a", Revision: 2}, FinishedAt: time.Unix(0, 32).UTC()}}
			if !reflect.DeepEqual(page, want) {
				t.Fatalf("first finished page = %v", page)
			}
		} else if err == nil {
			t.Fatal("finished page accepted NULL ID")
		}
	}
	after := workflow.FinishedCursor{FinishedAt: time.Unix(0, 31).UTC(), ID: "a\x00b"}
	connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		assertQuery(t, query, args, queries.FinishedAfter, int64(33), int64(31), int64(31), []byte(after.ID), int64(2))
		return &testRows{columns: []string{"id", "revision", "finished_ns"}, values: [][]driver.Value{{[]byte("b"), int64(2), int64(32)}}}, nil
	}
	finished, err := ReadFinishedPage(ctx, s, now, after, 2)
	checkErr(t, err, nil)
	want := []workflow.FinishedEntry{{FinishedRun: workflow.FinishedRun{ID: "b", Revision: 2}, FinishedAt: time.Unix(0, 32).UTC()}}
	if !reflect.DeepEqual(finished, want) {
		t.Fatalf("finished page = %v", finished)
	}
	columns := []string{"id", "revision", "due_ns", "state"}
	connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		assertQuery(t, query, args, queries.Load, []byte("missing"))
		return &testRows{columns: columns}, nil
	}
	_, err = s.Load(ctx, "missing")
	checkErr(t, err, workflow.ErrNotFound)
	connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		assertQuery(t, query, args, queries.Load, []byte("a"))
		return &testRows{columns: columns, values: [][]driver.Value{{[]byte("a"), int64(1), nil, []byte{0}}}}, nil
	}
	loaded, err := s.Load(ctx, "a")
	checkErr(t, err, nil)
	if !reflect.DeepEqual(loaded, workflow.Record{ID: "a", Revision: 1, State: []byte{0}}) {
		t.Fatalf("loaded parked row = %+v", loaded)
	}
	connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		assertQuery(t, query, args, queries.Scan, []byte("a"), int64(1))
		return &testRows{columns: columns, values: [][]driver.Value{{[]byte("b"), "bad revision", nil, []byte{0}}}}, nil
	}
	if err := s.Scan(ctx, "a", 1, visit); err == nil {
		t.Fatal("scan accepted invalid revision")
	}
	rows := &testRows{columns: columns, values: [][]driver.Value{{[]byte("a\x00b"), int64(1), int64(33), []byte{0}}}}
	connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		assertQuery(t, query, args, queries.ScanDue, int64(33), int64(2))
		return rows, nil
	}
	checkErr(t, s.ScanDue(ctx, now, workflow.DueCursor{}, 2, func(r workflow.Record) error {
		if r.ID != "a\x00b" || !r.DueAt.Equal(now) {
			t.Fatalf("scan returned %+v", r)
		}
		return visitErr
	}), visitErr)
	if !rows.closed {
		t.Fatal("aborted scan did not release its rows")
	}
	connection.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		assertQuery(t, query, args, queries.ScanDueAfter, int64(33), int64(33), int64(33), []byte("a\x00b"), int64(2))
		return &testRows{columns: columns, values: [][]driver.Value{{[]byte("b"), int64(1), int64(33), []byte{0}}}, end: malformed}, nil
	}
	checkErr(t, s.ScanDue(ctx, now, workflow.DueCursor{DueAt: now, ID: "a\x00b"}, 2, visit), malformed)
}

// assertQuery verifies the statement and arguments sent to database/sql's driver.
func assertQuery(t *testing.T, query string, args []driver.NamedValue, wantQuery string, want ...driver.Value) {
	t.Helper()
	var values []driver.Value
	for _, arg := range args {
		values = append(values, arg.Value)
	}
	if query != wantQuery || !reflect.DeepEqual(values, want) {
		t.Fatalf("executed %q %v, want %q %v", query, values, wantQuery, want)
	}
}

// checkErr checks the stable error category while preserving the driver error in output.
func checkErr(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}
