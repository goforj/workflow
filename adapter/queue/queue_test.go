package queueadapter

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/goforj/queue"
	"github.com/goforj/workflow"
)

// TestAdapterAdvancesAndResumes uses Queue's synchronous worker and the normal dispatch path.
func TestAdapterAdvancesAndResumes(t *testing.T) {
	ctx := t.Context()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	require(t, err, nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	adapter, err := New(engine, transport, "expense-workflow:advance")
	require(t, err, nil)
	adapter.Register()
	require(t, transport.StartWorkers(ctx), nil)
	defer func() { require(t, transport.Shutdown(ctx), nil) }()

	approved := false
	require(t, workflow.Register(engine, "expense.v1", func(run *workflow.Run, _ int) error {
		decision, received, err := workflow.Wait[bool](run, "decision", time.Hour)
		approved = received && decision
		return err
	}), nil)
	require(t, engine.Start(ctx, "expense-42", "expense.v1", 42), nil)
	require(t, adapter.DispatchDue(ctx, 10), nil)
	state, err := engine.Inspect(ctx, "expense-42")
	require(t, err, nil)
	if state.Status != workflow.Waiting || approved {
		t.Fatalf("expected waiting, got %+v", state)
	}
	require(t, engine.Signal(ctx, "expense-42", "decision", true), nil)
	require(t, adapter.DispatchDue(ctx, 10), nil)
	state, err = engine.Inspect(ctx, "expense-42")
	require(t, err, nil)
	if state.Status != workflow.Completed || !approved {
		t.Fatalf("expected approval, got %+v", state)
	}
	require(t, adapter.DispatchDue(ctx, 0), workflow.ErrInvalid)
	_, err = New(engine, transport, "")
	require(t, err, workflow.ErrInvalid)
}

// TestAdapterWakesInbox verifies inbox messages become due through normal queue dispatch.
func TestAdapterWakesInbox(t *testing.T) {
	ctx := t.Context()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	require(t, err, nil)
	const replies = workflow.Inbox[int]("replies")
	require(t, workflow.RegisterResult(engine, "review.v1", func(run *workflow.Run, _ int) (int, error) {
		return replies.Next(run, "review score")
	}), nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	adapter, err := New(engine, transport, "review:advance")
	require(t, err, nil)
	adapter.Register()
	require(t, transport.StartWorkers(ctx), nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
	require(t, engine.Start(ctx, "run", "review.v1", 0), nil)
	require(t, adapter.DispatchDue(ctx, 1), nil)
	state, err := engine.Inspect(ctx, "run")
	require(t, err, nil)
	if state.Status != workflow.Waiting || !state.DueAt.IsZero() {
		t.Fatalf("inbox did not park: %+v", state)
	}
	require(t, replies.Send(ctx, engine, "run", "reply-1", 42), nil)
	require(t, adapter.DispatchDue(ctx, 1), nil)
	var result int
	require(t, engine.Result(ctx, "run", &result), nil)
	if result != 42 {
		t.Fatalf("queue worker received %d, want 42", result)
	}
}

// TestInvalidQueuePayloads proves an incompatible wire payload cannot advance a run.
func TestInvalidQueuePayloads(t *testing.T) {
	ctx := t.Context()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	require(t, err, nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	adapter, err := New(engine, transport, "workflow:advance")
	require(t, err, nil)
	adapter.Register()
	require(t, transport.StartWorkers(ctx), nil)
	defer func() { require(t, transport.Shutdown(ctx), nil) }()
	for _, payload := range []any{false, advancePayload{}} {
		_, err := transport.WithContext(ctx).Dispatch(queue.NewJob("workflow:advance").Payload(payload))
		if err == nil {
			t.Fatal("invalid job accepted by synchronous worker")
		}
	}
}

// TestPublisherKeepsCallerRouting verifies that a dedicated producer can route
// the job without changing which worker handles advancement.
func TestPublisherKeepsCallerRouting(t *testing.T) {
	ctx := t.Context()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	require(t, err, nil)
	worker, err := queue.NewSync()
	require(t, err, nil)
	base, err := New(engine, worker, "workflow:advance")
	require(t, err, nil)
	_, err = base.WithPublisher(nil)
	require(t, err, workflow.ErrInvalid)
	publishes := 0
	adapter, err := base.WithPublisher(func(got context.Context, job queue.Job) error {
		if got != ctx || job.Type != "workflow:advance" {
			t.Fatalf("unexpected workflow publication for job %q", job.Type)
		}
		publishes++
		_, err := worker.WithContext(got).Dispatch(job.OnQueue("custom"))
		return err
	})
	require(t, err, nil)
	adapter.Register()
	require(t, worker.StartWorkers(ctx), nil)
	t.Cleanup(func() { require(t, worker.Shutdown(context.WithoutCancel(ctx)), nil) })
	require(t, workflow.Register(engine, "review", func(*workflow.Run, int) error { return nil }), nil)
	require(t, engine.Start(ctx, "routed", "review", 1), nil)
	require(t, adapter.DispatchDue(ctx, 1), nil)
	require(t, engine.Start(ctx, "direct", "review", 2), nil)
	require(t, base.DispatchDue(ctx, 1), nil)
	if publishes != 1 {
		t.Fatalf("custom publications = %d", publishes)
	}
}

// require keeps any queue or workflow error tied to the call that produced it.
func require(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

type dueStore struct {
	workflow.Store
	cancel func()
}

// Due simulates cancellation between discovery and enqueue.
func (s dueStore) Due(ctx context.Context, now time.Time, limit int) ([]string, error) {
	s.cancel()
	return s.Store.Due(context.WithoutCancel(ctx), now, limit)
}

// TestDispatchFailure recovers from an unavailable worker and a cancelled poll.
func TestDispatchFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q, err := queue.NewSync()
	require(t, err, nil)
	src := workflow.NewMemoryStore()
	engine, err := workflow.New(src, workflow.Config{})
	require(t, err, nil)
	require(t, workflow.Register(engine, "test", func(*workflow.Run, int) error { return nil }), nil)
	require(t, engine.Start(ctx, "run", "test", 0), nil)
	a, err := New(engine, q, "missing:handler")
	require(t, err, nil)
	if err := a.DispatchDue(ctx, 1); err == nil {
		t.Fatal("dispatch without a handler succeeded")
	}
	another, err := workflow.New(dueStore{Store: src, cancel: cancel}, workflow.Config{})
	require(t, err, nil)
	b, err := New(another, q, "missing:handler")
	require(t, err, nil)
	require(t, b.DispatchDue(ctx, 1), context.Canceled)
}

// TestDispatchDuePassesUnreadableRun verifies a scheduler can continue after a skipped page.
func TestDispatchDuePassesUnreadableRun(t *testing.T) {
	ctx := t.Context()
	store := workflow.NewMemoryStore()
	now := time.Unix(100, 0).UTC()
	engine, err := workflow.New(store, workflow.Config{Clock: func() time.Time { return now }})
	require(t, err, nil)
	_, err = store.Create(ctx, workflow.Record{ID: "oldest", Revision: 1, DueAt: now.Add(-time.Second), State: []byte(`{"version":99}`)})
	require(t, err, nil)
	require(t, workflow.Register(engine, "review", func(*workflow.Run, int) error { return nil }), nil)
	require(t, engine.Start(ctx, "healthy", "review", 0), nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	adapter, err := New(engine, transport, "review:advance")
	require(t, err, nil)
	adapter.Register()
	require(t, transport.StartWorkers(ctx), nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })

	require(t, adapter.DispatchDue(ctx, 1), workflow.ErrStateVersion)
	require(t, adapter.DispatchDue(ctx, 1), nil)
	state, err := engine.Inspect(ctx, "healthy")
	require(t, err, nil)
	if state.Status != workflow.Completed {
		t.Fatalf("unreadable row blocked healthy run: %+v", state)
	}
	record, err := store.Load(ctx, "oldest")
	require(t, err, nil)
	if record.Revision != 1 {
		t.Fatalf("discovery rewrote unsupported state: %+v", record)
	}
	require(t, adapter.DispatchDue(ctx, 1), workflow.ErrStateVersion)
}

// TestDispatchDueLargeBatch preserves the caller's requested limit across store pages.
func TestDispatchDueLargeBatch(t *testing.T) {
	ctx := t.Context()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	require(t, err, nil)
	require(t, workflow.Register(engine, "review", func(*workflow.Run, int) error { return nil }), nil)
	for index := range 201 {
		require(t, engine.Start(ctx, strconv.Itoa(index), "review", index), nil)
	}
	transport, err := queue.NewSync()
	require(t, err, nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
	adapter, err := New(engine, transport, "review:advance")
	require(t, err, nil)
	publishes := 0
	adapter, err = adapter.WithPublisher(func(context.Context, queue.Job) error {
		publishes++
		return nil
	})
	require(t, err, nil)
	require(t, adapter.DispatchDue(ctx, 201), nil)
	if publishes != 201 {
		t.Fatalf("published %d runs, want 201", publishes)
	}
}

// TestDispatchDueBacklog reaches every batch without republishing unconsumed jobs.
func TestDispatchDueBacklog(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(100, 0).UTC()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{Clock: func() time.Time { return now }})
	require(t, err, nil)
	require(t, workflow.Register(engine, "review", func(*workflow.Run, int) error { return nil }), nil)
	for _, id := range []string{"a", "b", "c"} {
		require(t, engine.Start(ctx, id, "review", 0), nil)
	}
	transport, err := queue.NewSync()
	require(t, err, nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
	adapter, err := New(engine, transport, "review:advance")
	require(t, err, nil)
	_, err = adapter.WithRedeliveryDelay(0)
	require(t, err, workflow.ErrInvalid)
	const delay = time.Second
	adapter, err = adapter.WithRedeliveryDelay(delay)
	require(t, err, nil)
	var published []string
	adapter, err = adapter.WithPublisher(func(_ context.Context, job queue.Job) error {
		var payload advancePayload
		if err := json.Unmarshal(job.PayloadBytes(), &payload); err != nil {
			return err
		}
		published = append(published, payload.RunID)
		return nil
	})
	require(t, err, nil)
	for range 9 {
		require(t, adapter.DispatchDue(ctx, 1), nil)
	}
	if !slices.Equal(published, []string{"a", "b", "c"}) {
		t.Fatalf("publications before consuming work = %v", published)
	}
	now = now.Add(delay)
	require(t, adapter.DispatchDue(ctx, 1), nil)
	if !slices.Equal(published, []string{"a", "b", "c", "a"}) {
		t.Fatalf("publications after redelivery delay = %v", published)
	}
}

// TestDispatchDueFiltersBeforeReservation keeps unrelated runs available to their schedulers.
func TestDispatchDueFiltersBeforeReservation(t *testing.T) {
	ctx := t.Context()
	store := workflow.NewMemoryStore()
	engine, err := workflow.New(store, workflow.Config{Clock: func() time.Time { return time.Unix(100, 0) }})
	require(t, err, nil)
	const shipping = workflow.Definition[int, int]("shipping.v1")
	const finance = workflow.Definition[int, int]("finance.v1")
	_, err = shipping.Start(ctx, engine, "a-shipping", 0)
	require(t, err, nil)
	_, err = finance.Start(ctx, engine, "b-finance", 0)
	require(t, err, nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
	base, err := New(engine, transport, "finance:advance")
	require(t, err, nil)
	for _, names := range [][]string{nil, {""}, {" finance.v1"}} {
		_, err = base.WithDefinitions(names...)
		require(t, err, workflow.ErrInvalid)
	}

	names := []string{string(finance)}
	scheduler, err := base.WithDefinitions(names...)
	require(t, err, nil)
	names[0] = string(shipping)
	scheduler, err = scheduler.WithRedeliveryDelay(time.Second)
	require(t, err, nil)
	var published []string
	scheduler, err = scheduler.WithPublisher(func(_ context.Context, job queue.Job) error {
		var payload advancePayload
		if err := json.Unmarshal(job.PayloadBytes(), &payload); err != nil {
			return err
		}
		published = append(published, payload.RunID)
		return nil
	})
	require(t, err, nil)
	require(t, scheduler.DispatchDue(ctx, 1), nil)
	require(t, scheduler.DispatchDue(ctx, 1), nil)
	if !slices.Equal(published, []string{"b-finance"}) {
		t.Fatalf("finance scheduler published %v", published)
	}
	record, err := store.Load(ctx, "a-shipping")
	require(t, err, nil)
	if record.Revision != 1 {
		t.Fatalf("unrelated run has revision %d, want 1", record.Revision)
	}
}

// TestDispatchDueScanLimit finds eligible runs without exceeding the publication limit.
func TestDispatchDueScanLimit(t *testing.T) {
	ctx := t.Context()
	engine, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{
		Clock: func() time.Time { return time.Unix(100, 0) },
	})
	require(t, err, nil)
	const finance = workflow.Definition[int, int]("finance.v1")
	const shipping = workflow.Definition[int, int]("shipping.v1")
	for n := range 400 {
		_, err = finance.Start(ctx, engine, "finance-"+strconv.Itoa(n), n)
		require(t, err, nil)
	}
	for _, id := range []string{"ship-first", "ship-second"} {
		_, err = shipping.Start(ctx, engine, id, 0)
		require(t, err, nil)
	}
	transport, err := queue.NewSync()
	require(t, err, nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
	base, err := New(engine, transport, "shipping:advance")
	require(t, err, nil)
	_, err = base.WithScanLimit(0)
	require(t, err, workflow.ErrInvalid)
	route, err := base.WithDefinitions(string(shipping))
	require(t, err, nil)

	var published []string
	route, err = route.WithPublisher(func(_ context.Context, job queue.Job) error {
		var payload advancePayload
		if err := json.Unmarshal(job.PayloadBytes(), &payload); err != nil {
			return err
		}
		published = append(published, payload.RunID)
		return nil
	})
	require(t, err, nil)
	small, err := route.WithScanLimit(400)
	require(t, err, nil)
	require(t, small.DispatchDue(ctx, 50), nil)
	if len(published) != 0 {
		t.Fatalf("the scan exceeded its limit: %v", published)
	}

	wider, err := route.WithScanLimit(500)
	require(t, err, nil)
	require(t, wider.DispatchDue(ctx, 1), nil)
	if !slices.Equal(published, []string{"ship-first"}) {
		t.Fatalf("first scan published %v", published)
	}
	require(t, wider.DispatchDue(ctx, 1), nil)
	if !slices.Equal(published, []string{"ship-first", "ship-second"}) {
		t.Fatalf("continuing within the same page published %v", published)
	}
}

// TestDispatchDueRequiresPagedStoreForRoutes prevents an unfiltered legacy scan.
func TestDispatchDueRequiresPagedStoreForRoutes(t *testing.T) {
	engine, err := workflow.New(struct{ workflow.Store }{workflow.NewMemoryStore()}, workflow.Config{})
	require(t, err, nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.Background()), nil) })
	scheduler, err := New(engine, transport, "finance:advance")
	require(t, err, nil)
	scheduler, err = scheduler.WithDefinitions("finance.v1")
	require(t, err, nil)
	require(t, scheduler.DispatchDue(t.Context(), 1), workflow.ErrUnsupported)
}

type failingReservationStore struct {
	*workflow.MemoryStore
	err error
}

// Update simulates a lost acknowledgement after the reservation is committed.
func (s failingReservationStore) Update(ctx context.Context, record workflow.Record) (bool, error) {
	if _, err := s.MemoryStore.Update(ctx, record); err != nil {
		return false, err
	}
	return false, s.err
}

// TestDispatchDueReservationError never publishes unless the store acknowledges ownership.
func TestDispatchDueReservationError(t *testing.T) {
	ctx := t.Context()
	want := errors.New("reservation acknowledgement lost")
	store := workflow.NewMemoryStore()
	engine, err := workflow.New(failingReservationStore{MemoryStore: store, err: want}, workflow.Config{})
	require(t, err, nil)
	require(t, workflow.Register(engine, "review", func(*workflow.Run, int) error { return nil }), nil)
	require(t, engine.Start(ctx, "run", "review", 0), nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
	adapter, err := New(engine, transport, "review:advance")
	require(t, err, nil)
	adapter, err = adapter.WithPublisher(func(context.Context, queue.Job) error {
		t.Fatal("published after uncertain reservation")
		return nil
	})
	require(t, err, nil)
	require(t, adapter.DispatchDue(ctx, 1), want)
	require(t, adapter.DispatchDue(ctx, 1), nil)
}

type failingDueScanner struct {
	*workflow.MemoryStore
	err error
}

// ScanDue simulates a paged store returning a database error.
func (s failingDueScanner) ScanDue(context.Context, time.Time, workflow.DueCursor, int, func(workflow.Record) error) error {
	return s.err
}

// TestDispatchDueScanError surfaces discovery failures before publishing.
func TestDispatchDueScanError(t *testing.T) {
	ctx := t.Context()
	want := errors.New("due query interrupted")
	engine, err := workflow.New(failingDueScanner{MemoryStore: workflow.NewMemoryStore(), err: want}, workflow.Config{})
	require(t, err, nil)
	transport, err := queue.NewSync()
	require(t, err, nil)
	t.Cleanup(func() { require(t, transport.Shutdown(context.WithoutCancel(ctx)), nil) })
	adapter, err := New(engine, transport, "review:advance")
	require(t, err, nil)
	require(t, adapter.DispatchDue(ctx, 1), want)
}
