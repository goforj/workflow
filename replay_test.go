package workflow

import (
	"context"
	"fmt"
	"testing"
	"time"
)

type countingReplayStore struct {
	Store
	loads int
}

// Load counts full-state reads without counting writes or due scans.
func (s *countingReplayStore) Load(ctx context.Context, id string) (Record, error) {
	s.loads++
	return s.Store.Load(ctx, id)
}

// TestReplayUsesClaimSnapshot measures the reads for a checkpoint-heavy resume.
func TestReplayUsesClaimSnapshot(t *testing.T) {
	ctx := t.Context()
	store := &countingReplayStore{Store: NewMemoryStore()}
	engine, now := testEngine(t, store)
	calls := 0
	check(t, Register(engine, "export", func(run *Run, count int) error {
		for index := range count {
			if err := run.Do(fmt.Sprintf("write-%d", index), func(context.Context) error {
				calls++
				return nil
			}); err != nil {
				return err
			}
		}
		return run.Sleep("wait", time.Hour)
	}), nil)
	check(t, engine.Start(ctx, "run", "export", 64), nil)
	check(t, engine.Advance(ctx, "run"), nil)
	store.loads = 0
	now.Add(int64(time.Hour))
	check(t, engine.Advance(ctx, "run"), nil)
	if store.loads != 4 || calls != 64 {
		t.Fatalf("replay used %d full reads and %d total calls, want 4 reads and 64 calls", store.loads, calls)
	}
	assertStatus(t, engine, "run", Completed)
}

// TestReplayRespectsLocalCancellationAndLease verifies replay still stops promptly.
func TestReplayRespectsLocalCancellationAndLease(t *testing.T) {
	for _, want := range []error{context.Canceled, ErrLeaseLost} {
		t.Run(want.Error(), func(t *testing.T) {
			ctx := t.Context()
			engine, now := testEngine(t, NewMemoryStore())
			advanceCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			resuming := false
			check(t, Register(engine, "export", func(run *Run, _ int) error {
				if resuming {
					if want == context.Canceled {
						cancel()
					} else {
						now.Add(int64(engine.lease))
					}
				}
				if err := run.Do("completed", func(context.Context) error { return nil }); err != nil {
					return err
				}
				return run.Sleep("wait", time.Hour)
			}), nil)
			check(t, engine.Start(ctx, "run", "export", 0), nil)
			check(t, engine.Advance(ctx, "run"), nil)
			resuming = true
			now.Add(int64(time.Hour))
			check(t, engine.Advance(advanceCtx, "run"), want)
			assertStatus(t, engine, "run", Running)
		})
	}
}

// TestReplayCannotUseRevokedClaim fences writes and new effects after snapshot replay.
func TestReplayCannotUseRevokedClaim(t *testing.T) {
	for _, nextEffect := range []bool{false, true} {
		t.Run(fmt.Sprintf("next effect %t", nextEffect), func(t *testing.T) {
			ctx := t.Context()
			engine, now := testEngine(t, NewMemoryStore())
			resuming := false
			newEffect := false
			check(t, Register(engine, "export", func(run *Run, _ int) error {
				if resuming {
					if err := engine.Cancel(ctx, run.ID()); err != nil {
						return err
					}
				}
				if err := run.Do("completed", func(context.Context) error { return nil }); err != nil {
					return err
				}
				if !resuming {
					return run.Sleep("wait", time.Hour)
				}
				if nextEffect {
					return run.Do("new effect", func(context.Context) error {
						newEffect = true
						return nil
					})
				}
				return nil
			}), nil)
			check(t, engine.Start(ctx, "run", "export", 0), nil)
			check(t, engine.Advance(ctx, "run"), nil)
			resuming = true
			now.Add(int64(time.Hour))
			check(t, engine.Advance(ctx, "run"), ErrLeaseLost)
			assertStatus(t, engine, "run", Canceled)
			if newEffect {
				t.Fatal("started an effect with a revoked claim")
			}
		})
	}
}
