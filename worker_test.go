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
		{Concurrency: -1}, {Concurrency: 201}, {PollMin: -1}, {PollMax: -1}, {DrainTimeout: -1},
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

type slowClaimRead struct{ *MemoryStore }

// Load reports expiration of the worker's own advance context during a claim read.
func (slowClaimRead) Load(ctx context.Context, _ string) (Record, error) {
	<-ctx.Done()
	return Record{}, ctx.Err()
}

// TestWorkerBacksOffOnlyForInfrastructure distinguishes run budgets from store deadlines.
func TestWorkerBacksOffOnlyForInfrastructure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, err := New(slowClaimRead{NewMemoryStore()}, Config{Lease: time.Second})
		check(t, err, nil)
		w, err := NewWorker(e, WorkerConfig{})
		check(t, err, nil)
		ctx := t.Context()
		event := w.advance(ctx, ctx, Snapshot{ID: "due"})
		check(t, event.Err, ErrLeaseLost)
		check(t, event.Err, context.DeadlineExceeded)
		for _, isolated := range []error{nil, event.Err, ErrDefinition, ErrNotFound, ErrStateVersion} {
			if admissionUnavailable(isolated) {
				t.Errorf("run outcome paused admission: %v", isolated)
			}
		}
		for _, failure := range []error{context.DeadlineExceeded, context.Canceled, errors.Join(ErrCommitUnknown, ErrState)} {
			if !admissionUnavailable(failure) {
				t.Errorf("store failure did not pause admission: %v", failure)
			}
		}
	})
}

type stalledFirstPoll struct {
	*MemoryStore
	blocked bool
}

// ScanDue simulates a database that honors cancellation and recovers after the first scan.
func (s *stalledFirstPoll) ScanDue(ctx context.Context, through time.Time, after DueCursor, limit int, visit func(Record) error) error {
	if !s.blocked {
		s.blocked = true
		<-ctx.Done()
		return ctx.Err()
	}
	return s.MemoryStore.ScanDue(ctx, through, after, limit, visit)
}

// TestWorkerPollDeadline verifies a stalled scan backs off and the next poll admits work.
func TestWorkerPollDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
		defer stop()
		engine, err := New(&stalledFirstPoll{MemoryStore: NewMemoryStore()}, Config{Lease: time.Second})
		check(t, err, nil)
		advanced := make(chan struct{}, 1)
		check(t, Register(engine, "test", func(*Run, int) error { return nil }), nil)
		check(t, engine.Start(ctx, "ready", "test", 0), nil)
		worker, err := NewWorker(engine, WorkerConfig{
			Observe: func(event WorkerEvent) {
				if event.Operation == "poll" && event.Err != nil && !errors.Is(event.Err, context.DeadlineExceeded) {
					t.Errorf("poll error = %v, want deadline exceeded", event.Err)
				}
				if event.Operation == "advance" {
					advanced <- struct{}{}
				}
			},
		})
		check(t, err, nil)
		started := time.Now()
		done := make(chan error, 1)
		go func() { done <- worker.Run(ctx) }()
		select {
		case <-ctx.Done():
			t.Fatal("a stalled poll blocked admission until shutdown")
		case <-advanced:
			if got, want := time.Since(started), time.Second+100*time.Millisecond; got != want {
				t.Fatalf("first advance took %s, want %s", got, want)
			}
		}
		assertStatus(t, engine, "ready", Completed)
		stop()
		check(t, <-done, nil)
	})
}

// TestCanceledRunsDoNotBackOffHealthyAdmission isolates flow control from store availability.
func TestCanceledRunsDoNotBackOffHealthyAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		e, err := New(NewMemoryStore(), Config{})
		check(t, err, nil)
		entered := make(chan string)
		proceed := make(chan struct{})
		check(t, Register(e, "test", func(run *Run, _ int) error {
			return run.Do("write", func(context.Context) error {
				entered <- run.ID()
				<-proceed
				return nil
			})
		}), nil)
		for _, id := range []string{"a", "b", "c", "healthy"} {
			check(t, e.Start(ctx, id, "test", 0), nil)
		}
		worker, err := NewWorker(e, WorkerConfig{Concurrency: 1, PollMin: 250 * time.Millisecond})
		check(t, err, nil)
		done := make(chan error, 1)
		now := time.Now()
		go func() { done <- worker.Run(ctx) }()
		for _, want := range []string{"a", "b", "c", "healthy"} {
			id := <-entered
			if id != want {
				t.Errorf("admitted %q, want %q", id, want)
			}
			if want != "healthy" {
				check(t, e.Cancel(ctx, id), nil)
			}
			proceed <- struct{}{}
		}
		if delay := time.Since(now); delay != 0 {
			t.Fatalf("healthy run was delayed by %v", delay)
		}
		stop()
		check(t, <-done, nil)
		assertStatus(t, e, "healthy", Completed)
	})
}

// TestWorkerDrainTimeout fences progress after shutdown and preserves the worker's slot limit.
func TestWorkerDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		e, err := New(NewMemoryStore(), Config{Lease: time.Second})
		check(t, err, nil)
		entered := make(chan context.Context, 1)
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		check(t, Register(e, "test", func(run *Run, _ int) error {
			return run.Do("write", func(ctx context.Context) error {
				entered <- ctx
				<-release
				return nil
			})
		}), nil)
		check(t, e.Start(ctx, "slow", "test", 0), nil)
		w, err := NewWorker(e, WorkerConfig{DrainTimeout: 10 * time.Millisecond})
		check(t, err, nil)
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		callback := <-entered
		start := time.Now()
		stop()
		check(t, <-done, ErrDrainTimeout)
		if elapsed := time.Since(start); elapsed != 10*time.Millisecond {
			t.Errorf("shutdown took %v", elapsed)
		}
		check(t, callback.Err(), context.Canceled)
		check(t, w.Run(ctx), ErrConflict)
		unblock()
		synctest.Wait()
		check(t, w.Run(ctx), nil)
		assertStatus(t, e, "slow", Running)
		view, err := e.InspectRevision(t.Context(), "slow")
		check(t, err, nil)
		if len(view.Checkpoints) != 0 {
			t.Fatalf("canceled advance checkpointed: %+v", view.Checkpoints)
		}
	})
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
		if event := w.advance(ctx, context.Background(), Snapshot{ID: "unadmitted"}); event.Operation != "" || event.RunID != "unadmitted" {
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
