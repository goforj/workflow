package main

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/goforj/workflow"
)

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
