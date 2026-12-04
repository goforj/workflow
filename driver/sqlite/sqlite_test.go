package sqlite

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

const crashCode = 73

// TestSQLiteResultSurvivesReopen reads a completed result from a separate engine and connection.
func TestSQLiteResultSurvivesReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	store, err := Open(ctx, path)
	require(t, err, nil)
	engine, err := workflow.New(store, workflow.Config{})
	require(t, err, nil)
	require(t, workflow.RegisterResult(engine, "expense", func(_ *workflow.Run, id string) (string, error) {
		return "approved " + id, nil
	}), nil)
	require(t, engine.Start(ctx, "expense-42", "expense", "EXP-42"), nil)
	require(t, engine.Advance(ctx, "expense-42"), nil)
	require(t, store.Close(), nil)

	store, err = Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	reader, err := workflow.New(store, workflow.Config{})
	require(t, err, nil)
	var result string
	require(t, reader.Result(ctx, "expense-42", &result), nil)
	if result != "approved EXP-42" {
		t.Fatalf("result = %q", result)
	}
}

// TestSQLiteStoreContract exercises durable revisions, ownership, and deadline ordering.
func TestSQLiteStoreContract(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow #1.db")
	store, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, store.Close(), nil) })
	second, err := Open(ctx, path)
	require(t, err, nil)
	t.Cleanup(func() { require(t, second.Close(), nil) })
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	for _, rec := range []workflow.Record{
		{ID: "b", DueAt: now},
		{ID: "a", DueAt: now},
		{ID: "first", DueAt: now.Add(-time.Second)},
		{ID: "later", DueAt: now.Add(time.Second)},
		{ID: "terminal"},
	} {
		rec.Revision = 1
		rec.State = []byte("original")
		ok, err := store.Create(ctx, rec)
		require(t, err, nil)
		if !ok {
			t.Fatal("create lost without a contender")
		}
		ok, err = second.Create(ctx, rec)
		require(t, err, nil)
		if ok {
			t.Fatal("duplicate create overwrote a record")
		}
		rec.State[0] = 'X'
		got, err := second.Load(ctx, rec.ID)
		require(t, err, nil)
		if got.ID != rec.ID || got.Revision != 1 || !got.DueAt.Equal(rec.DueAt) || string(got.State) != "original" {
			t.Fatalf("record = %+v", got)
		}
	}
	ids, err := second.Due(ctx, now, 2)
	require(t, err, nil)
	if !reflect.DeepEqual(ids, []string{"first", "a"}) {
		t.Fatalf("due IDs = %v", ids)
	}
	ok, err := second.Update(ctx, workflow.Record{ID: "first", Revision: 2, State: []byte("settled")})
	require(t, err, nil)
	if !ok {
		t.Fatal("update failed")
	}
	ok, err = store.Update(ctx, workflow.Record{ID: "first", Revision: 2, DueAt: now, State: []byte("stale")})
	require(t, err, nil)
	if ok {
		t.Fatal("stale worker updated a committed revision")
	}
	_, err = store.Load(ctx, "missing")
	require(t, err, workflow.ErrNotFound)
	ids, err = store.Due(ctx, now, 10)
	require(t, err, nil)
	if !reflect.DeepEqual(ids, []string{"a", "b"}) {
		t.Fatalf("due IDs after settlement = %v", ids)
	}
}

// TestSQLiteFailurePaths checks invalid deadlines and unavailable database handles.
func TestSQLiteFailurePaths(t *testing.T) {
	ctx := t.Context()
	_, err := Open(ctx, "")
	require(t, err, workflow.ErrInvalid)
	_, err = Open(ctx, filepath.Join(t.TempDir(), "missing", "file"))
	if err == nil {
		t.Fatal("opened a DB in a missing directory")
	}
	bad := filepath.Join(t.TempDir(), "corrupt.db")
	require(t, os.WriteFile(bad, []byte("not a sqlite database"), 0o600), nil)
	if _, err := Open(ctx, bad); err == nil {
		t.Fatal("opened a corrupt database")
	}

	store, err := Open(ctx, filepath.Join(t.TempDir(), "workflow.db"))
	require(t, err, nil)
	invalidTime := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
	invalid := workflow.Record{ID: "invalid", DueAt: invalidTime}
	_, err = store.Create(ctx, invalid)
	require(t, err, workflow.ErrInvalid)
	_, err = store.Update(ctx, invalid)
	require(t, err, workflow.ErrInvalid)
	_, err = store.Due(ctx, invalidTime, 1)
	require(t, err, workflow.ErrInvalid)
	_, err = store.Due(ctx, time.Now(), 0)
	require(t, err, workflow.ErrInvalid)
	require(t, store.Close(), nil)
	if _, err := store.Create(ctx, workflow.Record{}); err == nil {
		t.Fatal("created record after close")
	}
	if _, err := store.Load(ctx, "absent"); err == nil || errors.Is(err, workflow.ErrNotFound) {
		t.Fatalf("closed DB load = %v", err)
	}
	if _, err := store.Due(ctx, time.Now(), 1); err == nil {
		t.Fatal("queried closed DB")
	}
}

// TestSQLiteRecoversProcessExit tests recovery on both sides of the checkpoint write.
func TestSQLiteRecoversProcessExit(t *testing.T) {
	for _, tc := range []struct {
		point    string
		attempts int
	}{{"before checkpoint", 2}, {"after checkpoint", 1}} {
		t.Run(tc.point, func(t *testing.T) {
			recoverProcessExit(t, tc.point, tc.attempts)
		})
	}
}

// recoverProcessExit checks that replacement workers preserve the external operation key.
func recoverProcessExit(t *testing.T, crashAt string, attempts int) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSQLiteCrashWorker$")
	cmd.Env = append(os.Environ(), "WORKFLOW_CRASH_TEST_DIR="+dir, "WORKFLOW_CRASH_TEST_POINT="+crashAt)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashCode {
		t.Fatalf("worker exit = %v, output: %s", err, out)
	}
	e, store := crashEngine(t, dir, time.Minute, "")
	defer store.Close()
	ids, err := e.Due(ctx, 10)
	require(t, err, nil)
	if !reflect.DeepEqual(ids, []string{"approval"}) {
		t.Fatalf("dead worker's expired claim is missing: %v", ids)
	}
	require(t, e.Advance(ctx, ids[0]), nil)
	state, err := e.Inspect(ctx, ids[0])
	require(t, err, nil)
	if state.Status != workflow.Waiting {
		t.Fatalf("expected recovered wait, got %+v", state)
	}
	require(t, e.Signal(ctx, ids[0], "decision", true), nil)
	require(t, e.Advance(ctx, ids[0]), nil)
	state, err = e.Inspect(ctx, ids[0])
	require(t, err, nil)
	if state.Status != workflow.Completed {
		t.Fatalf("expected completed, got %+v", state)
	}
	content, err := os.ReadFile(filepath.Join(dir, "requests.log"))
	require(t, err, nil)
	keys := strings.Fields(string(content))
	if len(keys) != attempts {
		t.Fatalf("expected %d requests, got %q", attempts, content)
	}
	for _, key := range keys[1:] {
		if key != keys[0] {
			t.Fatalf("run recovery changed the request's idempotency key: %v", keys)
		}
	}
}

// TestSQLiteCrashWorker is executed in a child process by the recovery test.
func TestSQLiteCrashWorker(t *testing.T) {
	dir := os.Getenv("WORKFLOW_CRASH_TEST_DIR")
	if dir == "" {
		return
	}
	e, store := crashEngine(t, dir, 0, os.Getenv("WORKFLOW_CRASH_TEST_POINT"))
	defer store.Close()
	require(t, e.Start(t.Context(), "approval", "approval.v1", nil), nil)
	require(t, e.Advance(t.Context(), "approval"), nil)
	t.Fatal("worker survived the injected exit")
}

// crashEngine registers the same workflow in the original process and its replacement.
func crashEngine(t *testing.T, dir string, offset time.Duration, crashAt string) (*workflow.Engine, *Store) {
	t.Helper()
	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(dir, "workflow.db"))
	require(t, err, nil)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC).Add(offset)
	e, err := workflow.New(store, workflow.Config{Clock: func() time.Time { return now }})
	require(t, err, nil)
	require(t, workflow.Register(e, "approval.v1", func(r *workflow.Run, _ any) error {
		if err := r.Do("request", func(ctx context.Context) error {
			step, _ := workflow.CurrentStep(ctx)
			file, err := os.OpenFile(filepath.Join(dir, "requests.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
			if err != nil {
				return err
			}
			_, err = file.WriteString(step.Key + "\n")
			if err := errors.Join(err, file.Close()); err != nil {
				return err
			}
			if crashAt == "before checkpoint" {
				os.Exit(crashCode)
			}
			return nil
		}); err != nil {
			return err
		}
		if crashAt == "after checkpoint" {
			os.Exit(crashCode)
		}
		_, _, err := workflow.Wait[bool](r, "decision", time.Hour)
		return err
	}), nil)
	return e, store
}

// require preserves the store call site when reporting an error.
func require(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

// TestSQLiteMalformedDueRows proves a mismatched older schema cannot yield a fabricated run ID.
func TestSQLiteMalformedDueRows(t *testing.T) {
	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "workflow.db"))
	require(t, err, nil)
	defer store.Close()
	_, err = store.db.ExecContext(ctx, "CREATE TEMP TABLE workflow_runs (id TEXT, due_ns INTEGER); INSERT INTO workflow_runs VALUES (NULL, 1)")
	require(t, err, nil)
	if _, err := store.Due(ctx, time.Now(), 1); err == nil {
		t.Fatal("null run ID did not surface a read error")
	}
}

// TestSQLiteOpenPaths verifies invalid DSNs and a relative path without a working directory.
func TestSQLiteOpenPaths(t *testing.T) {
	if _, err := openDatabase(t.Context(), "file:expenses.db?invalid=%"); err == nil {
		t.Fatal("invalid DSN was accepted")
	}

	cwd := filepath.Join(t.TempDir(), "deleted")
	require(t, os.Mkdir(cwd, 0o700), nil)
	t.Chdir(cwd)
	if err := os.Remove(cwd); err != nil {
		t.Skipf("platform prohibits removing the current directory: %v", err)
	}
	if _, err := Open(t.Context(), "expenses.db"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("relative path in deleted directory = %v", err)
	}
}

// TestSQLiteRetryAcrossReopen proves a reopened store retains the failed
// attempt and its backoff deadline.
func TestSQLiteRetryAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retry.db")
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	calls := 0
	handle := func(r *workflow.Run, _ int) error {
		return r.Do("export", func(context.Context) error {
			calls++
			return errors.New("provider unavailable")
		}, workflow.WithRetry(2, time.Hour))
	}
	first, err := Open(t.Context(), path)
	require(t, err, nil)
	engine, err := workflow.New(first, workflow.Config{Clock: func() time.Time { return now }})
	require(t, err, nil)
	require(t, workflow.Register(engine, "invoice.v1", handle), nil)
	require(t, engine.Start(t.Context(), "invoice-42", "invoice.v1", 0), nil)
	require(t, engine.Advance(t.Context(), "invoice-42"), nil)
	require(t, first.Close(), nil)

	second, err := Open(t.Context(), path)
	require(t, err, nil)
	defer second.Close()
	engine, err = workflow.New(second, workflow.Config{Clock: func() time.Time { return now }})
	require(t, err, nil)
	require(t, workflow.Register(engine, "invoice.v1", handle), nil)
	require(t, engine.Advance(t.Context(), "invoice-42"), nil)
	if calls != 1 {
		t.Fatalf("early delivery repeated the failed call: %d", calls)
	}
	now = now.Add(time.Hour)
	require(t, engine.Advance(t.Context(), "invoice-42"), nil)
	state, err := engine.Inspect(t.Context(), "invoice-42")
	require(t, err, nil)
	if state.Status != workflow.Failed || state.Failure != "step attempts exhausted" || calls != 2 {
		t.Fatalf("different retry budget after reopening: %+v, %d calls", state, calls)
	}

	require(t, engine.RetryWithID(t.Context(), "invoice-42", "retry-1"), nil)
	replacement, err := Open(t.Context(), path)
	require(t, err, nil)
	defer replacement.Close()
	worker, err := workflow.New(replacement, workflow.Config{Clock: func() time.Time { return now }})
	require(t, err, nil)
	require(t, workflow.Register(worker, "invoice.v1", handle), nil)
	require(t, worker.Advance(t.Context(), "invoice-42"), nil)
	now = now.Add(time.Hour)
	require(t, worker.Advance(t.Context(), "invoice-42"), nil)
	require(t, worker.RetryWithID(t.Context(), "invoice-42", "retry-1"), nil)
	state, err = worker.Inspect(t.Context(), "invoice-42")
	require(t, err, nil)
	if state.Status != workflow.Failed || calls != 4 {
		t.Fatalf("retry replay reopened a newer failure: %+v, %d calls", state, calls)
	}
}
