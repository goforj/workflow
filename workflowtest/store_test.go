package workflowtest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// TestMemoryStoreContract runs the same portable checks as the SQLite driver.
func TestMemoryStoreContract(t *testing.T) {
	if err := CheckStore(t.Context(), workflow.NewMemoryStore()); err != nil {
		t.Fatal(err)
	}
}

type brokenLoadStore struct{ workflow.Store }

type deadlineOnlyStore struct {
	workflow.Store
	workflow.DueScanner
}

// Load simulates a store returning a record with the wrong state.
func (s brokenLoadStore) Load(ctx context.Context, id string) (workflow.Record, error) {
	record, err := s.Store.Load(ctx, id)
	record.State = nil
	return record, err
}

// TestCheckStoreReportsBrokenBackends verifies the check identifies the failed operation.
func TestCheckStoreReportsBrokenBackends(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := CheckStore(ctx, workflow.NewMemoryStore()); err == nil || !strings.Contains(err.Error(), "create third") {
		t.Fatalf("canceled contract = %v", err)
	}
	if err := CheckStore(t.Context(), brokenLoadStore{workflow.NewMemoryStore()}); err == nil || !strings.Contains(err.Error(), "load independent state") {
		t.Fatalf("bad load contract = %v", err)
	}
}

// TestMemorySharedStoreContract exercises the shared-store checks and capability guard.
func TestMemorySharedStoreContract(t *testing.T) {
	store := workflow.NewMemoryStore()
	if err := CheckSharedStore(t.Context(), store, store); err != nil {
		t.Fatal(err)
	}
	if err := CheckSharedStore(t.Context(), store, brokenLoadStore{store}); err != workflow.ErrUnsupported {
		t.Fatalf("store without scanner: %v", err)
	}
	withoutRunScan := workflow.NewMemoryStore()
	if err := CheckSharedStore(t.Context(), withoutRunScan, deadlineOnlyStore{withoutRunScan, withoutRunScan}); err != nil {
		t.Fatal(err)
	}
}

// TestMemorySharedRetentionContract runs the same retention checks as persistent stores.
func TestMemorySharedRetentionContract(t *testing.T) {
	store := workflow.NewMemoryStore()
	if err := CheckSharedRetention(t.Context(), store, store); err != nil {
		t.Fatal(err)
	}
	if err := CheckSharedRetention(t.Context(), store, brokenLoadStore{store}); err != workflow.ErrUnsupported {
		t.Fatalf("store without retention: %v", err)
	}
}

// TestRetentionFixtureErrors keeps a failed selection from running a competing write.
func TestRetentionFixtureErrors(t *testing.T) {
	store := workflow.NewMemoryStore()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reader := selectionHook{retainedStore: store, after: func() error {
		t.Fatal("ran selection hook after canceled read")
		return nil
	}}
	if _, err := reader.Finished(ctx, time.Now(), 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled selection: %v", err)
	}
	if err := checkRetryDuringPrune(t.Context(), nil, store, time.Now()); !errors.Is(err, workflow.ErrInvalid) {
		t.Fatalf("missing fixture store: %v", err)
	}
}
