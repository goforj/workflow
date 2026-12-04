package workflow

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type workerStore struct {
	*MemoryStore
	offline atomic.Bool
	fail    bool
}

// ScanDue permits the test to observe recovery from a failed database poll.
func (s *workerStore) ScanDue(ctx context.Context, through time.Time, after DueCursor, limit int, visit func(Record) error) error {
	if s.offline.Load() {
		return ErrClosed
	}
	return s.MemoryStore.ScanDue(ctx, through, after, limit, visit)
}

// Update fails a single claim while leaving the underlying record due.
func (s *workerStore) Update(ctx context.Context, record Record) (bool, error) {
	if s.fail {
		s.fail = false
		return false, ErrClosed
	}
	return s.MemoryStore.Update(ctx, record)
}

// TestWorkerAdmissionValidation checks store capabilities and explicit polling budgets.
func TestWorkerAdmissionValidation(t *testing.T) {
	e, _ := testEngine(t, NewMemoryStore())
	for _, config := range []WorkerConfig{
		{Concurrency: -1}, {Concurrency: 201}, {PollMin: -1}, {PollMax: -1},
		{PollMin: time.Second, PollMax: time.Millisecond},
	} {
		_, err := NewWorker(e, config)
		check(t, err, ErrInvalid)
	}
	_, err := NewWorker(nil, WorkerConfig{})
	check(t, err, ErrInvalid)
	bare, _ := testEngine(t, struct{ Store }{NewMemoryStore()})
	_, err = NewWorker(bare, WorkerConfig{})
	check(t, err, ErrUnsupported)
}

// TestWorkerRecoversAndDrains checks poll backoff, failed claims, skip reporting and shutdown.
func TestWorkerRecoversAndDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &workerStore{MemoryStore: NewMemoryStore(), fail: true}
		store.offline.Store(true)
		e, err := New(store, Config{})
		check(t, err, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		check(t, Register(e, "test", func(r *Run, _ int) error {
			return r.Do("work", func(ctx context.Context) error {
				<-release
				return ctx.Err()
			})
		}), nil)
		_, err = store.Create(ctx, Record{ID: "bad", Revision: 1, DueAt: e.now().UTC(), State: []byte("invalid")})
		check(t, err, nil)
		check(t, e.Start(ctx, "run", "test", 0), nil)
		events := make(chan WorkerEvent, 20)
		w, err := NewWorker(e, WorkerConfig{Observe: func(event WorkerEvent) {
			events <- event
			if event.Operation == "skip" {
				panic("observer failure")
			}
		}})
		check(t, err, nil)
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		synctest.Wait()
		check(t, w.Run(ctx), ErrConflict)
		first := <-events
		if first.Operation != "poll" || !errors.Is(first.Err, ErrClosed) {
			t.Fatalf("first poll: %+v", first)
		}
		store.offline.Store(false)
		time.Sleep(101 * time.Millisecond)
		synctest.Wait()
		second, skipped, failure := <-events, <-events, <-events
		if second.Due != 1 || skipped.RunID != "bad" || !errors.Is(failure.Err, ErrCommitUnknown) {
			t.Fatalf("second poll: %+v, skip: %+v, advance: %+v", second, skipped, failure)
		}
		time.Sleep(201 * time.Millisecond)
		synctest.Wait()
		assertStatus(t, e, "run", Running)
		cancel()
		close(release)
		check(t, <-done, nil)
		assertStatus(t, e, "run", Completed)
		check(t, w.Run(ctx), nil)
		w.config.Observe = nil
		check(t, w.Run(ctx), nil)
		if event := w.advance(ctx, Snapshot{ID: "unadmitted"}); event.Operation != "" || event.RunID != "unadmitted" {
			t.Fatalf("canceled admission reported an advance: %+v", event)
		}
	})
}

// TestWorkerContinuesAfterASuccessfulPage verifies immediate polling after work.
func TestWorkerContinuesAfterASuccessfulPage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, err := New(NewMemoryStore(), Config{})
		check(t, err, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		check(t, Register(e, "test", func(*Run, int) error { return nil }), nil)
		check(t, e.Start(ctx, "run", "test", 0), nil)
		w, err := NewWorker(e, WorkerConfig{Observe: func(event WorkerEvent) {
			if event.Operation == "poll" && event.Due == 0 {
				cancel()
			}
		}})
		check(t, err, nil)
		check(t, w.Run(ctx), nil)
		assertStatus(t, e, "run", Completed)
	})
}

// TestWorkerRefillsAnAvailableSlot keeps a slow callback open while unrelated runs finish.
func TestWorkerRefillsAnAvailableSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, err := New(NewMemoryStore(), Config{})
		check(t, err, nil)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		check(t, Register(e, "test", func(r *Run, slow bool) error {
			return r.Do("work", func(context.Context) error {
				if slow {
					<-release
				}
				return nil
			})
		}), nil)
		for i, id := range []string{"a-slow", "b-fast", "c-due", "d-due"} {
			check(t, e.Start(ctx, id, "test", i == 0), nil)
		}
		w, err := NewWorker(e, WorkerConfig{Concurrency: 2})
		check(t, err, nil)
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		synctest.Wait()
		assertStatus(t, e, "a-slow", Running)
		for _, id := range []string{"b-fast", "c-due", "d-due"} {
			assertStatus(t, e, id, Completed)
		}
		stop()
		unblock()
		check(t, <-done, nil)
		assertStatus(t, e, "a-slow", Completed)
	})
}

type blockedClaimStore struct {
	*MemoryStore
	claims  atomic.Int64
	release <-chan struct{}
}

// Update keeps a claim visible in due scans until the test allows its write.
func (s *blockedClaimStore) Update(ctx context.Context, record Record) (bool, error) {
	if record.ID == "a-claim" && record.Revision == 2 {
		s.claims.Add(1)
		<-s.release
	}
	return s.MemoryStore.Update(ctx, record)
}

// TestWorkerScansPastAnInFlightClaim verifies an unacknowledged claim does not hide later runs.
func TestWorkerScansPastAnInFlightClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		store := &blockedClaimStore{MemoryStore: NewMemoryStore(), release: release}
		e, err := New(store, Config{})
		check(t, err, nil)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		check(t, Register(e, "test", func(*Run, bool) error { return nil }), nil)
		check(t, e.Start(ctx, "a-claim", "test", false), nil)
		w, err := NewWorker(e, WorkerConfig{Concurrency: 2, PollMin: time.Millisecond})
		check(t, err, nil)
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		synctest.Wait()
		assertStatus(t, e, "a-claim", Pending)
		check(t, e.Start(ctx, "b-due", "test", false), nil)
		time.Sleep(time.Millisecond)
		synctest.Wait()
		assertStatus(t, e, "b-due", Completed)
		if claims := store.claims.Load(); claims != 1 {
			t.Fatalf("claim attempts = %d, want 1", claims)
		}
		stop()
		unblock()
		check(t, <-done, nil)
		assertStatus(t, e, "a-claim", Completed)
	})
}
