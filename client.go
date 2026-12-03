package workflow

import "context"

// Client controls named workflow runs. Each backend defines its start
// deduplication, signal delivery, and cancellation semantics.
type Client interface {
	// Start submits a definition with an application-owned run ID.
	Start(ctx context.Context, id, definition string, input any) error
	// Inspect reports the backend's latest visible state for a run ID.
	Inspect(ctx context.Context, id string) (Snapshot, error)
	// Signal sends a named value to a run.
	Signal(ctx context.Context, id, name string, input any) error
	// Cancel requests cancellation of a run.
	Cancel(ctx context.Context, id string) error
}

var _ Client = (*Engine)(nil)
