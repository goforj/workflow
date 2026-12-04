package workflowtest

import (
	"context"
	"strings"
	"testing"

	"github.com/goforj/workflow"
)

// TestMemoryStoreContract runs the same portable checks as the SQLite driver.
func TestMemoryStoreContract(t *testing.T) {
	if err := CheckStore(t.Context(), workflow.NewMemoryStore()); err != nil {
		t.Fatal(err)
	}
}

type brokenLoadStore struct{ workflow.Store }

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
}
