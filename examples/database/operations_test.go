package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

// TestDatabaseCheckReplayBufferedMessages verifies read-only rollout checks across separate connections.
func TestDatabaseCheckReplayBufferedMessages(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			writer, closeWriter, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeWriter(), nil) })
			reader, closeReader, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeReader(), nil) })
			original, err := workflow.New(writer, workflow.Config{})
			require(t, err, nil)
			candidate, err := workflow.New(reader, workflow.Config{})
			require(t, err, nil)

			const approval = workflow.Definition[string, bool]("rollout.approval.v1")
			const decision = workflow.Signal[bool]("decision.v1")
			const reviews = workflow.Inbox[string]("reviews.v1")
			require(t, original.RegisterMessages(string(approval), decision.Schema(), reviews.Schema()), nil)
			require(t, approval.Register(original, func(run *workflow.Run, _ string) (bool, error) {
				approved, err := decision.Await(run)
				if err != nil {
					return false, err
				}
				_, err = reviews.Next(run, "review")
				return approved, err
			}), nil)
			require(t, approval.Register(candidate, func(run *workflow.Run, _ string) (bool, error) {
				if _, err := decision.Await(run); err != nil {
					return false, err
				}
				const updated = workflow.Inbox[bool]("reviews.v1")
				return updated.Next(run, "review")
			}), nil)
			const id = "review-rollout"
			_, err = approval.Start(ctx, original, id, "EXP-42")
			require(t, err, nil)
			require(t, original.Advance(ctx, id), nil)
			require(t, original.Signal(ctx, id, string(decision), nil), workflow.ErrInvalid)
			require(t, decision.Send(ctx, original, id, false), nil)
			require(t, reviews.Send(ctx, original, id, "review-1", "sent by the old producer"), nil)
			before, err := writer.Load(ctx, id)
			require(t, err, nil)
			require(t, candidate.CheckReplay(ctx, id), workflow.ErrReplay)
			after, err := writer.Load(ctx, id)
			require(t, err, nil)
			if before.Revision != after.Revision || !bytes.Equal(before.State, after.State) {
				t.Fatalf("preflight changed revision %d to %d", before.Revision, after.Revision)
			}
			require(t, original.Advance(ctx, id), nil)
			approved, err := approval.Result(ctx, original, id)
			require(t, err, nil)
			if approved {
				t.Fatal("explicit false became true")
			}
		})
	}
}

// TestDatabaseRetryPreservesHandledFailure verifies guarded recovery across independent connections.
func TestDatabaseRetryPreservesHandledFailure(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			store, closeStore, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeStore(), nil) })
			e, err := workflow.New(store, workflow.Config{})
			require(t, err, nil)
			const definition = workflow.Definition[string, float64]("review.test.v1")
			const decision = workflow.Signal[int]("decision.v1")
			require(t, e.RegisterMessages(string(definition), decision.Schema()), nil)
			calls := 0
			handler := func(badResult bool) func(*workflow.Run, string) (float64, error) {
				return func(run *workflow.Run, _ string) (float64, error) {
					result, err := decision.Await(run)
					if err != nil {
						return 0, err
					}
					err = run.Do("optional notification", func(context.Context) error {
						calls++
						return errors.New("notification unavailable")
					})
					if !errors.Is(err, workflow.ErrStepFailed) {
						return 0, err
					}
					if badResult {
						return math.NaN(), nil
					}
					return float64(result), nil
				}
			}
			require(t, definition.Register(e, handler(true)), nil)
			_, err = definition.Start(ctx, e, "repair-result", "expense")
			require(t, err, nil)
			require(t, e.Signal(ctx, "repair-result", string(decision), "1"), workflow.ErrInvalid)
			require(t, decision.Send(ctx, e, "repair-result", 1), nil)
			require(t, e.Advance(ctx, "repair-result"), nil)

			second, closeSecond, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeSecond(), nil) })
			replacement, err := workflow.New(second, workflow.Config{})
			require(t, err, nil)
			require(t, definition.Register(replacement, handler(false)), nil)
			view, err := replacement.InspectRevision(ctx, "repair-result")
			require(t, err, nil)
			if view.Run.Status != workflow.Failed || view.FailedStep != "" {
				t.Fatalf("result encoding failure = %+v", view)
			}
			require(t, replacement.RetryFailed(ctx, "repair-result", view.Revision, "result-fixed"), nil)
			require(t, replacement.Advance(ctx, "repair-result"), nil)
			result, err := definition.Result(ctx, replacement, "repair-result")
			require(t, err, nil)
			if result != 1 || calls != 1 {
				t.Fatalf("result = %v, handled step calls = %d", result, calls)
			}
		})
	}
}

// TestDatabaseOperatorHistory exercises status and definition filters and bounded pruning through each store.
func TestDatabaseOperatorHistory(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			writer, closeWriter, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeWriter(), nil) })
			reader, closeReader, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeReader(), nil) })
			base := time.Unix(100, 0).UTC()
			retention := writer.(workflow.RetentionStore)
			const history = 512
			var failedApprovals []string
			var firstFinished []string
			for i := range history {
				id := fmt.Sprintf("expense-%04d", i)
				status, definition := workflow.Pending, approvalDefinition
				switch i % 4 {
				case 1:
					status = workflow.Failed
					failedApprovals = append(failedApprovals, id)
				case 2:
					status, definition = workflow.Failed, "expense.archive.v1"
				case 3:
					status = workflow.Completed
				}
				record := workflow.Record{ID: id, Revision: 1, DueAt: base,
					State: fmt.Appendf(nil, `{"version":1,"definition":%q,"status":"pending","input":null}`, definition)}
				created, err := writer.Create(ctx, record)
				require(t, err, nil)
				if !created {
					t.Fatalf("fixture %s already exists", id)
				}
				if status != workflow.Pending {
					firstFinished = append(firstFinished, id)
					record.Revision++
					record.DueAt = time.Time{}
					record.State = fmt.Appendf(nil, `{"version":1,"definition":%q,"status":%q,"input":null,"result":true}`, definition, status)
					settled, err := retention.UpdateFinished(ctx, record, base.Add(time.Duration(i)))
					require(t, err, nil)
					if !settled {
						t.Fatalf("did not settle fixture %s", id)
					}
				}
			}
			engine, err := workflow.New(reader, workflow.Config{})
			require(t, err, nil)
			for id, state := range map[string]string{"broken": "invalid", "future": `{"version":99}`} {
				created, err := writer.Create(ctx, workflow.Record{ID: id, Revision: 1, State: []byte(state)})
				require(t, err, nil)
				if !created {
					t.Fatalf("fixture %s already exists", id)
				}
			}
			options := workflow.ListOptions{Definition: approvalDefinition, Status: workflow.Failed, PageSize: 3}
			_, err = engine.ListRuns(ctx, options)
			require(t, err, workflow.ErrState)
			var matches []string
			var unreadable []workflow.RunIssue
			emptyPage := false
			endOfScan := false
			for range history {
				// begin search-runs
				page, err := engine.SearchRuns(ctx, options)
				if err != nil {
					t.Fatal(err)
				}
				unreadable = append(unreadable, page.Skipped...)
				// end search-runs
				for _, run := range page.Runs {
					if run.Definition != options.Definition || run.Status != options.Status {
						t.Fatalf("listing returned a run outside its filters: %+v", run)
					}
					matches = append(matches, run.ID)
				}
				if page.NextAfterID == "" {
					endOfScan = true
					break
				}
				if page.NextAfterID <= options.AfterID {
					t.Fatalf("listing did not advance cursor %q", page.NextAfterID)
				}
				emptyPage = emptyPage || len(page.Runs) == 0
				options.AfterID = page.NextAfterID
			}
			if len(unreadable) != 2 || unreadable[0].ID != "broken" || unreadable[1].ID != "future" {
				t.Fatalf("unreadable records = %+v", unreadable)
			}
			require(t, unreadable[0].Err, workflow.ErrState)
			require(t, unreadable[1].Err, workflow.ErrStateVersion)
			if !slices.Equal(matches, failedApprovals) || !emptyPage || !endOfScan {
				t.Fatalf("listing found %d of %d matches, empty page %t, scan exhausted %t", len(matches), len(failedApprovals), emptyPage, endOfScan)
			}
			cutoff := base.Add(history * time.Nanosecond)
			const limit = 11
			removed, err := engine.Prune(ctx, cutoff, limit)
			require(t, err, nil)
			if removed != limit {
				t.Fatalf("pruned %d runs, want %d", removed, limit)
			}
			var result bool
			for _, id := range firstFinished[:limit] {
				require(t, engine.Result(ctx, id, &result), workflow.ErrPurged)
			}
			remaining, err := retention.Finished(ctx, cutoff, 1)
			require(t, err, nil)
			if len(remaining) != 1 || remaining[0].ID != firstFinished[limit] {
				t.Fatalf("next retention candidate = %+v, want %s", remaining, firstFinished[limit])
			}
		})
	}
}

// TestDatabasePrunePagePassesUnreadableRuns verifies finish cursors over unreadable persisted state.
func TestDatabasePrunePagePassesUnreadableRuns(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			writer, closeWriter, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeWriter(), nil) })
			reader, closeReader, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeReader(), nil) })
			cutoff := time.Unix(100, 123).UTC()
			want := []workflow.Record{
				{ID: "Z-future", Revision: 2, State: []byte(`{"version":99}`)},
				{ID: "a-broken", Revision: 2, State: []byte("invalid")},
				{ID: "z-finished", Revision: 2, State: []byte(`{"version":1,"definition":"test","status":"completed","result":true}`)},
			}
			for _, record := range want {
				seedFinishedRun(t, writer, record, cutoff)
			}
			engine, err := workflow.New(reader, workflow.Config{})
			require(t, err, nil)
			_, err = engine.Prune(ctx, cutoff, 1)
			require(t, err, workflow.ErrStateVersion)
			var cursor workflow.FinishedCursor
			for i, reason := range []error{workflow.ErrStateVersion, workflow.ErrState} {
				page, err := engine.PrunePage(ctx, cutoff, cursor, 1)
				require(t, err, nil)
				record := want[i]
				if page.Purged != 0 || len(page.Skipped) != 1 || page.Skipped[0].ID != record.ID ||
					page.Next.ID != record.ID || !page.Next.FinishedAt.Equal(cutoff) {
					t.Fatalf("page for %q = %+v", record.ID, page)
				}
				require(t, page.Skipped[0].Err, reason)
				current, err := writer.Load(ctx, record.ID)
				require(t, err, nil)
				if current.Revision != record.Revision || !slices.Equal(current.State, record.State) {
					t.Fatalf("unreadable revision changed: %+v", current)
				}
				cursor = page.Next
			}
			page, err := engine.PrunePage(ctx, cutoff, cursor, 1)
			require(t, err, nil)
			if page.Purged != 1 || len(page.Skipped) != 0 || page.Next != (workflow.FinishedCursor{}) {
				t.Fatalf("last page = %+v", page)
			}
			var result bool
			require(t, engine.Result(ctx, "z-finished", &result), workflow.ErrPurged)
		})
	}
}

// seedFinishedRun writes a fixture and its finish index through the public store contract.
func seedFinishedRun(t *testing.T, store workflow.Store, final workflow.Record, at time.Time) {
	t.Helper()
	initial := workflow.Record{ID: final.ID, Revision: 1, State: final.State}
	created, err := store.Create(t.Context(), initial)
	require(t, err, nil)
	settled, err := store.(workflow.RetentionStore).UpdateFinished(t.Context(), final, at)
	require(t, err, nil)
	if !created || !settled {
		t.Fatalf("could not seed %q", final.ID)
	}
}

type delayedReservationStore struct {
	workflow.Store
	cancel func() error
}

// Update delays acknowledgement of the step reservation until a second connection cancels the run.
func (s delayedReservationStore) Update(ctx context.Context, record workflow.Record) (bool, error) {
	won, err := s.Store.Update(ctx, record)
	if won && record.Revision == 3 {
		return won, s.cancel()
	}
	return won, err
}

// TestDatabaseCancelBeforeCallback verifies cancellation after the reservation commits.
func TestDatabaseCancelBeforeCallback(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			operatorStore, closeOperator, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeOperator(), nil) })
			store, closeWorker, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeWorker(), nil) })
			operator, err := workflow.New(operatorStore, workflow.Config{})
			require(t, err, nil)
			const id = "cancel-before-callback"
			worker, err := workflow.New(delayedReservationStore{
				Store: store, cancel: func() error { return operator.Cancel(ctx, id) },
			}, workflow.Config{})
			require(t, err, nil)
			const definition = workflow.Definition[string, string]("test.cancel.v1")
			calls := 0
			require(t, definition.Register(worker, func(run *workflow.Run, input string) (string, error) {
				err := run.Do("external write", func(context.Context) error {
					calls++
					return nil
				})
				return input, err
			}), nil)
			_, err = definition.Start(ctx, operator, id, "write")
			require(t, err, nil)
			require(t, worker.Advance(ctx, id), workflow.ErrLeaseLost)
			run, err := operator.Inspect(ctx, id)
			require(t, err, nil)
			if run.Status != workflow.Canceled || calls != 0 {
				t.Fatalf("run %s executed %d external calls", run.Status, calls)
			}
		})
	}
}

type replayStore struct {
	workflow.Store
	workflow.RetentionStore
	loads, updates int
}

// Load counts full-state reads while executing the driver's actual SELECT.
func (s *replayStore) Load(ctx context.Context, id string) (workflow.Record, error) {
	s.loads++
	return s.Store.Load(ctx, id)
}

// Update counts each fenced nonterminal write made by the engine.
func (s *replayStore) Update(ctx context.Context, record workflow.Record) (bool, error) {
	s.updates++
	return s.Store.Update(ctx, record)
}

// UpdateFinished counts the fenced write that also changes the retention index.
func (s *replayStore) UpdateFinished(ctx context.Context, record workflow.Record, at time.Time) (bool, error) {
	s.updates++
	return s.RetentionStore.UpdateFinished(ctx, record, at)
}

// TestDatabaseReplayReads measures replay through the real database/sql store implementations.
func TestDatabaseReplayReads(t *testing.T) {
	for _, driver := range databases {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			db := testDatabase(t, driver)
			original, closeOriginal, err := db.open(ctx, true)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeOriginal(), nil) })
			replacement, closeReplacement, err := db.open(ctx, false)
			require(t, err, nil)
			t.Cleanup(func() { require(t, closeReplacement(), nil) })
			base := time.Unix(100, 0).UTC()
			config := workflow.Config{Clock: func() time.Time { return base }}
			producer, err := workflow.New(original, config)
			require(t, err, nil)
			measured := &replayStore{Store: replacement, RetentionStore: replacement.(workflow.RetentionStore)}
			worker, err := workflow.New(measured, config)
			require(t, err, nil)
			calls := 0
			definition := func(run *workflow.Run, count int) error {
				for i := range count {
					if err := run.Do(fmt.Sprintf("write-%d", i), func(context.Context) error {
						calls++
						return nil
					}); err != nil {
						return err
					}
				}
				return run.Sleep("wait", time.Hour)
			}
			const name = "measurement.v1"
			require(t, workflow.Register(producer, name, definition), nil)
			require(t, workflow.Register(worker, name, definition), nil)
			require(t, producer.Start(ctx, "replay", name, 64), nil)
			require(t, producer.Advance(ctx, "replay"), nil)
			base = base.Add(time.Hour)
			require(t, worker.Advance(ctx, "replay"), nil)
			if measured.loads != 4 || measured.updates != 3 || calls != 64 {
				t.Fatalf("resume read %d rows, wrote %d revisions, ran %d total effects", measured.loads, measured.updates, calls)
			}
			run, err := producer.Inspect(ctx, "replay")
			require(t, err, nil)
			if run.Status != workflow.Completed {
				t.Fatalf("replay left the run in %s", run.Status)
			}
			t.Logf("replayed %d completed steps with %d full-state SELECTs and %d revision writes", calls, measured.loads, measured.updates)
		})
	}
}
