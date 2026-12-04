package workflow

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"
)

type lostAcknowledgementStore struct {
	*MemoryStore
	lost  bool
	read  error
	write error
}

// Create lets a producer lose the acknowledgement after inserting a run.
func (s *lostAcknowledgementStore) Create(ctx context.Context, record Record) (bool, error) {
	return s.acknowledge(s.MemoryStore.Create(ctx, record))
}

// Load lets the test distinguish an unavailable read from a failed write response.
func (s *lostAcknowledgementStore) Load(ctx context.Context, id string) (Record, error) {
	if s.read != nil {
		return Record{}, s.read
	}
	return s.MemoryStore.Load(ctx, id)
}

// Update lets a producer lose the acknowledgement after writing a signal or message.
func (s *lostAcknowledgementStore) Update(ctx context.Context, record Record) (bool, error) {
	return s.acknowledge(s.MemoryStore.Update(ctx, record))
}

// UpdateFinished lets an operator lose the acknowledgement after moving a run out of retention.
func (s *lostAcknowledgementStore) UpdateFinished(ctx context.Context, record Record, finishedAt time.Time) (bool, error) {
	return s.acknowledge(s.MemoryStore.UpdateFinished(ctx, record, finishedAt))
}

// acknowledge drops the next matching response after the base store commits.
func (s *lostAcknowledgementStore) acknowledge(committed bool, err error) (bool, error) {
	if s.lost && committed && err == nil {
		s.lost = false
		return false, s.write
	}
	return committed, err
}

// TestRecoverProducerWrites repeats the same application identities after a lost response.
func TestRecoverProducerWrites(t *testing.T) {
	ctx := t.Context()
	writeErr := errors.New("database response lost")
	store := &lostAcknowledgementStore{MemoryStore: NewMemoryStore(), write: writeErr}
	producer, _ := testEngine(t, store)
	worker, _ := testEngine(t, store.MemoryStore)
	const reviews = Inbox[int]("reviews")
	const approval = Signal[bool]("approved")
	handle := func(run *Run, input int) (int, error) {
		approved, err := approval.Await(run)
		if err != nil || !approved {
			return 0, err
		}
		first, err := reviews.Next(run, "first review")
		if err != nil {
			return 0, err
		}
		second, err := reviews.Next(run, "second review")
		return input + first*10 + second, err
	}
	check(t, RegisterResult(producer, "review", handle), nil)
	check(t, RegisterResult(worker, "review", handle), nil)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	check(t, producer.Start(canceled, "run", "review", 100), context.Canceled)
	for _, write := range []func() error{
		func() error { return producer.Start(ctx, "run", "review", 100) },
		func() error { return producer.Signal(ctx, "run", "approved", true) },
		func() error { return reviews.Send(ctx, producer, "run", "first", 2) },
	} {
		store.lost = true
		uncertain := write()
		check(t, uncertain, ErrCommitUnknown)
		check(t, uncertain, writeErr)
		check(t, write(), nil)
	}
	for _, conflict := range []error{
		producer.Start(ctx, "run", "review", 150),
		producer.Signal(ctx, "run", "approved", false),
		reviews.Send(ctx, producer, "run", "first", 3),
	} {
		check(t, conflict, ErrConflict)
		if errors.Is(conflict, ErrCommitUnknown) {
			t.Fatalf("identity conflict classified as unconfirmed: %v", conflict)
		}
	}
	check(t, reviews.Send(ctx, producer, "run", "second", 3), nil)
	check(t, worker.Advance(ctx, "run"), nil)
	var result int
	check(t, worker.Result(ctx, "run", &result), nil)
	if result != 123 {
		t.Fatalf("result = %d, want 123 after two ordered messages", result)
	}
}

// TestRecoverOperatorRetry verifies an older command cannot reopen a newer failure.
func TestRecoverOperatorRetry(t *testing.T) {
	ctx := t.Context()
	writeErr := errors.New("database response lost")
	store := &lostAcknowledgementStore{MemoryStore: NewMemoryStore(), write: writeErr}
	operator, _ := testEngine(t, store)
	worker, _ := testEngine(t, store.MemoryStore)
	execute := errors.New("application failed")
	check(t, Register(operator, "test", func(*Run, int) error { return execute }), nil)
	check(t, Register(worker, "test", func(*Run, int) error { return execute }), nil)
	check(t, operator.Start(ctx, "run", "test", 0), nil)
	check(t, operator.RetryWithID(ctx, "run", "retry-1"), ErrClosed)
	check(t, operator.RetryWithID(ctx, "run", ""), ErrInvalid)
	check(t, worker.Advance(ctx, "run"), nil)
	assertStatus(t, operator, "run", Failed)

	store.read = writeErr
	err := operator.RetryWithID(ctx, "run", "retry-1")
	check(t, err, writeErr)
	if errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("read failure classified as unconfirmed write: %v", err)
	}
	store.read = nil
	store.lost = true
	err = operator.RetryWithID(ctx, "run", "retry-1")
	check(t, err, ErrCommitUnknown)
	check(t, err, writeErr)
	assertStatus(t, operator, "run", Pending)
	check(t, worker.Advance(ctx, "run"), nil)
	assertStatus(t, operator, "run", Failed)
	before, state, err := operator.load(ctx, "run")
	check(t, err, nil)
	if state.Version != retryIDStateVersion {
		t.Fatalf("retry receipt written as state version %d", state.Version)
	}
	check(t, operator.RetryWithID(ctx, "run", "retry-1"), nil)
	after, err := store.Load(ctx, "run")
	check(t, err, nil)
	if after.Revision != before.Revision {
		t.Fatal("reconciled command reopened a newer failure")
	}
	check(t, operator.RetryWithID(ctx, "run", "retry-2"), nil)
	check(t, worker.Advance(ctx, "run"), nil)
	check(t, operator.Purge(ctx, "run"), nil)
	check(t, operator.RetryWithID(ctx, "run", "retry-1"), ErrPurged)
}

// TestRetryWithIDLimitsReceipts keeps the bound while honoring existing IDs.
func TestRetryWithIDLimitsReceipts(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t, NewMemoryStore())
	ids := make(map[string]struct{}, maxEntries)
	for index := range maxEntries {
		ids[strconv.Itoa(index)] = struct{}{}
	}
	_, err := engine.persist(ctx, Record{ID: "run"}, runState{
		Version: retryIDStateVersion, Definition: "retry", Status: Failed, RetryIDs: ids,
	}, nil)
	check(t, err, nil)
	check(t, engine.RetryWithID(ctx, "run", "0"), nil)
	check(t, engine.RetryWithID(ctx, "run", "new command"), ErrLimit)
	check(t, engine.Retry(ctx, "run"), nil)
	assertStatus(t, engine, "run", Pending)
}
