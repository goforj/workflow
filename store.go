package workflow

import (
	"bytes"
	"context"
	"sort"
	"sync"
	"time"
)

// Record is the versioned unit of durable storage. A zero DueAt marks a run
// that does not need a worker. State is opaque to stores.
type Record struct {
	ID       string
	Revision int64
	DueAt    time.Time
	State    []byte
}

// Store persists workflow runs and supports concurrent producers and workers.
// Implementations must atomically commit each write, retain their own copy of
// State, and return a caller-owned copy when loading a record.
// A false write result with no error confirms no change. An error can follow
// a committed write if the backend lost the acknowledgement.
type Store interface {
	// Create inserts revision 1 and reports whether it won a race for the ID.
	Create(ctx context.Context, record Record) (bool, error)
	// Load returns ErrNotFound when the ID is absent.
	Load(ctx context.Context, id string) (Record, error)
	// Update replaces a record only if its current revision is one less than
	// record.Revision. It reports false for missing rows and lost races.
	Update(ctx context.Context, record Record) (bool, error)
	// Due returns up to limit nonzero deadlines at or before through.
	// It orders results by deadline, then by ID.
	Due(ctx context.Context, through time.Time, limit int) ([]string, error)
}

// MemoryStore keeps workflow records in a single process for tests and local use.
type MemoryStore struct {
	mu       sync.Mutex
	records  map[string]Record
	finished map[string]time.Time
}

// NewMemoryStore returns an empty store for workflows that can lose state on exit.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{records: make(map[string]Record), finished: make(map[string]time.Time)}
}

// Create reserves the ID before another goroutine can insert the same run.
func (s *MemoryStore) Create(ctx context.Context, record Record) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.records[record.ID]; exists {
		return false, nil
	}
	record.State = bytes.Clone(record.State)
	s.records[record.ID] = record
	return true, nil
}

// Load returns a snapshot that the caller can decode without holding the lock.
func (s *MemoryStore) Load(ctx context.Context, id string) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	record, exists := s.records[id]
	if !exists {
		return Record{}, ErrNotFound
	}
	record.State = bytes.Clone(record.State)
	return record, nil
}

// Update commits the next revision without overwriting another worker's changes.
func (s *MemoryStore) Update(ctx context.Context, record Record) (bool, error) {
	return s.UpdateFinished(ctx, record, time.Time{})
}

// UpdateFinished updates the finish index under the same lock as the revision.
func (s *MemoryStore) UpdateFinished(ctx context.Context, record Record, finishedAt time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.records[record.ID]
	if !exists || current.Revision != record.Revision-1 {
		return false, nil
	}
	record.State = bytes.Clone(record.State)
	s.records[record.ID] = record
	if finishedAt.IsZero() {
		delete(s.finished, record.ID)
	} else {
		s.finished[record.ID] = finishedAt
	}
	return true, nil
}

// Finished lists current finished revisions in retention order.
func (s *MemoryStore) Finished(ctx context.Context, through time.Time, limit int) ([]FinishedRun, error) {
	entries, err := s.FinishedAfter(ctx, through, FinishedCursor{}, limit)
	var runs []FinishedRun
	for _, entry := range entries {
		runs = append(runs, entry.FinishedRun)
	}
	return runs, err
}

// FinishedAfter lists a page of finished revisions after the requested position.
func (s *MemoryStore) FinishedAfter(ctx context.Context, through time.Time, after FinishedCursor, limit int) ([]FinishedEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit < 1 {
		return nil, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var matches []FinishedEntry
	for id, finishedAt := range s.finished {
		entry := FinishedEntry{FinishedRun: FinishedRun{ID: id, Revision: s.records[id].Revision}, FinishedAt: finishedAt}
		if !finishedAt.After(through) && entry.cursor().after(after) {
			matches = append(matches, entry)
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		return matches[j].cursor().after(matches[i].cursor())
	})
	return matches[:min(limit, len(matches))], nil
}

// Due orders work consistently with persistent stores so tests observe the same priority.
func (s *MemoryStore) Due(ctx context.Context, through time.Time, limit int) ([]string, error) {
	matches, err := s.dueRecords(ctx, through, DueCursor{}, limit)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(matches))
	for i, record := range matches {
		ids[i] = record.ID
	}
	return ids, nil
}

// ScanDue enumerates an ordered page while leaving the visitor outside the lock.
func (s *MemoryStore) ScanDue(ctx context.Context, through time.Time, after DueCursor, limit int, visit func(Record) error) error {
	matches, err := s.dueRecords(ctx, through, after, limit)
	if err != nil {
		return err
	}
	for _, record := range matches {
		if err := ctx.Err(); err != nil {
			return err
		}
		record.State = bytes.Clone(record.State)
		if err := visit(record); err != nil {
			return err
		}
	}
	return nil
}

// dueRecords copies records under the lock. Their state bytes remain immutable in the store.
func (s *MemoryStore) dueRecords(ctx context.Context, through time.Time, after DueCursor, limit int) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit < 1 {
		return nil, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var matches []Record
	for _, record := range s.records {
		position := DueCursor{DueAt: record.DueAt, ID: record.ID}
		if !position.DueAt.IsZero() && !position.DueAt.After(through) && position.after(after) {
			matches = append(matches, record)
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].DueAt.Equal(matches[j].DueAt) {
			return matches[i].ID < matches[j].ID
		}
		return matches[i].DueAt.Before(matches[j].DueAt)
	})
	return matches[:min(limit, len(matches))], nil
}

// Scan visits runs in ID order for operator listing. It releases the store lock
// before calling visit so the callback can safely use the store.
func (s *MemoryStore) Scan(ctx context.Context, afterID string, limit int, visit func(Record) error) error {
	if limit < 1 {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	ids := make([]string, 0, len(s.records))
	for id := range s.records {
		if id > afterID {
			ids = append(ids, id)
		}
	}
	s.mu.Unlock()
	sort.Strings(ids)
	for _, id := range ids[:min(limit, len(ids))] {
		record, err := s.Load(ctx, id)
		if err != nil {
			return err
		}
		if err := visit(record); err != nil {
			return err
		}
	}
	return nil
}
