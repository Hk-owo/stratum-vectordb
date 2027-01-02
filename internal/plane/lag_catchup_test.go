package plane

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"stratum/testutil"
)

type ensureCall struct {
	kbID   string
	target int64
}

// SetChainTails reserves slots synchronously, releasing each after Ensure.
func waitCatchups(t *testing.T, l *LagCatchup) {
	t.Helper()
	if !testutil.Eventually(3*time.Second, func() bool { return l.cfg.NodeState.CatchingUpCount() == 0 }) {
		t.Fatalf("%d catch-ups still running", l.cfg.NodeState.CatchingUpCount())
	}
}

func TestLagCatchup_Threshold(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		minLag, behind, other int64
	}{
		{"default", 0, 8, 9},
		{"level", 1, 3, 9},
		{"one_below_threshold", 2, 7, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := make(chan ensureCall, 2)
			l := NewLagCatchup(LagCatchupConfig{
				MinLagVersions: tc.minLag,
				Ensure:         func(_ context.Context, kb string, target int64) error { calls <- ensureCall{kb, target}; return nil },
				Cursor:         func() map[string]int64 { return map[string]int64{"behind": tc.behind, "other": tc.other} },
			})
			l.SetChainTails(map[string]int64{"behind": 9, "other": 9})
			waitCatchups(t, l)
			if len(calls) != 1 {
				t.Fatalf("catch-up count = %d, want 1", len(calls))
			}
			if got := <-calls; got != (ensureCall{"behind", 9}) {
				t.Fatalf("caught up %v, want behind to v9", got)
			}
		})
	}
}

func TestLagCatchup_UnwiredDoesNothing(t *testing.T) {
	l := NewLagCatchup(LagCatchupConfig{})

	// No Ensure and no Cursor: this must be a no-op, not a panic.
	l.SetChainTails(map[string]int64{"kb": 99})
	if l.cfg.NodeState.CatchingUpCount() != 0 {
		t.Fatal("started without a data source")
	}
}

// A knowledge base already catching up is not started again: the signal repeats every
// report interval, so without this every interval would begin another pass over the
// same gap.
func TestLagCatchup_DoesNotStartTheSameKnowledgeBaseTwice(t *testing.T) {
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()

	l := NewLagCatchup(LagCatchupConfig{
		Ensure: func(ctx context.Context, _ string, _ int64) error {
			started <- struct{}{}
			<-release
			return nil
		},
		Cursor: func() map[string]int64 { return map[string]int64{"kb": 1} },
	})

	l.SetChainTails(map[string]int64{"kb": 99})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("the first catch-up never started")
	}

	// Three more reports while it is still running: all must be ignored.
	l.SetChainTails(map[string]int64{"kb": 99})
	l.SetChainTails(map[string]int64{"kb": 99})
	l.SetChainTails(map[string]int64{"kb": 99})
	unblock()

	// Drain: exactly one start, and after it finishes the slot is free again.
	waitCatchups(t, l)
	if n := len(started); n != 0 {
		t.Fatalf("%d further catch-ups started while one was already running", n)
	}
}

// Jitter alone is not an upper bound once more knowledge bases are behind than anyone
// expected, so the concurrency bound is what actually caps the burst.
func TestLagCatchup_BoundsConcurrentCatchUps(t *testing.T) {
	started := make(chan struct{}, 8)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()

	l := NewLagCatchup(LagCatchupConfig{
		MaxConcurrentKBs: 1,
		Ensure: func(ctx context.Context, _ string, _ int64) error {
			started <- struct{}{}
			<-release
			return nil
		},
		Cursor: func() map[string]int64 {
			return map[string]int64{"kb-a": 1, "kb-b": 1, "kb-c": 1}
		},
	})

	l.SetChainTails(map[string]int64{"kb-a": 99, "kb-b": 99, "kb-c": 99})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("nothing started")
	}
	if n := l.cfg.NodeState.CatchingUpCount(); n != 1 {
		t.Fatalf("active=%d, want 1", n)
	}
	if n := len(started); n != 0 {
		t.Fatalf("%d catch-ups started past the bound of 1", n)
	}
	unblock()
	waitCatchups(t, l)
	if n := len(started); n != 0 {
		t.Fatalf("extra starts: %d", n)
	}
}

// The delay is real, bounded by Jitter, and derived from the knowledge base id — two
// nodes behind on the same knowledge base should not land in the same slot.
func TestLagCatchup_JitterIsBoundedAndDelaysTheStart(t *testing.T) {
	var mu sync.Mutex
	var slept []time.Duration
	done := make(chan struct{}, 1)

	cfg := LagCatchupConfig{
		Jitter: 500 * time.Millisecond,
		Ensure: func(_ context.Context, _ string, _ int64) error {
			done <- struct{}{}
			return nil
		},
		Cursor: func() map[string]int64 { return map[string]int64{"kb": 1} },
	}
	cfg.sleep = func(d time.Duration) {
		mu.Lock()
		slept = append(slept, d)
		mu.Unlock()
	}
	l := NewLagCatchup(cfg)

	l.SetChainTails(map[string]int64{"kb": 99})
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the catch-up never ran")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(slept) != 1 {
		t.Fatalf("slept %v, want exactly one delay", slept)
	}
	if slept[0] < 0 || slept[0] >= 500*time.Millisecond {
		t.Fatalf("jitter = %v, want it inside [0, 500ms)", slept[0])
	}
}

// TestLagCatchup_ChainTailsKeepsTheMirrorWithoutCatchUpWiring: §8.6(d)'s tombstone scan
// reads the tail mirror, and a node that cannot catch up (no Ensure/Cursor wired) is
// still a node whose scan wants to know where the chain ends. The returned map is a
// copy — the caller must not be able to mutate the mirror the next report replaces.
func TestLagCatchup_ChainTailsKeepsTheMirrorWithoutCatchUpWiring(t *testing.T) {
	lc := NewLagCatchup(LagCatchupConfig{})
	lc.SetChainTails(map[string]int64{"kb-1": 7})

	got := lc.ChainTails()
	if len(got) != 1 || got["kb-1"] != 7 {
		t.Fatalf("ChainTails = %v, want kb-1→7 kept even without catch-up wiring", got)
	}

	got["kb-1"] = 99
	got["kb-2"] = 1
	again := lc.ChainTails()
	if again["kb-1"] != 7 || len(again) != 1 {
		t.Fatalf("ChainTails handed out the live mirror: %v", again)
	}

	// "Not told yet" must read as nil rather than as an empty set: the difference
	// matters to callers that treat absence as a fact about a knowledge base.
	if empty := NewLagCatchup(LagCatchupConfig{}).ChainTails(); empty != nil {
		t.Errorf("an unwired mirror = %v, want nil", empty)
	}
}

// A catch-up must find out who can serve it BEFORE it needs the answer, because the
// lookup Ensure ends up in cannot ask for itself.
func TestLagCatchup_FindsHoldersBeforeEnsure(t *testing.T) {
	var mu sync.Mutex
	var order []string
	note := func(what string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, what)
	}
	done := make(chan struct{})

	l := NewLagCatchup(LagCatchupConfig{
		Cursor:      func() map[string]int64 { return map[string]int64{"kb-1": 1} },
		FindHolders: func(context.Context, string) { note("find") },
		Ensure: func(context.Context, string, int64) error {
			note("ensure")
			close(done)
			return nil
		},
		sleep: func(time.Duration) {},
	})
	l.SetChainTails(map[string]int64{"kb-1": 5})
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "find" || order[1] != "ensure" {
		t.Fatalf("order = %v, want find before ensure", order)
	}
}

func TestLagCatchup_SyncActiveOnCaughtUpAndAfterCatchUp(t *testing.T) {
	syncErr := errors.New("standby pull transient failure")
	var mu sync.Mutex
	var syncCalls []string
	caughtUpCh := make(chan string, 4)
	postEnsureCh := make(chan string, 4)
	ensureDone := make(chan struct{}, 2)

	var cursorVal int64 = 5
	lc := NewLagCatchup(LagCatchupConfig{
		MinLagVersions: 1,
		Timeout:        time.Second,
		Cursor: func() map[string]int64 {
			mu.Lock()
			defer mu.Unlock()
			return map[string]int64{"kb-1": cursorVal}
		},
		Ensure: func(context.Context, string, int64) error {
			ensureDone <- struct{}{}
			return nil
		},
		SyncActive: func(_ context.Context, kbID string) error {
			mu.Lock()
			err := syncErr
			syncCalls = append(syncCalls, kbID)
			mu.Unlock()
			if kbID == "kb-1" {
				caughtUpCh <- kbID
			} else {
				postEnsureCh <- kbID
			}
			return err
		},
		sleep: func(time.Duration) {},
	})

	// Caught-up KB invokes SyncActive asynchronously (error branch first, then nil).
	lc.SetChainTails(map[string]int64{"kb-1": 5})
	select {
	case got := <-caughtUpCh:
		if got != "kb-1" {
			t.Fatalf("SyncActive kb = %q, want kb-1", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SyncActive on caught-up kb-1")
	}

	// Wait for runSyncActive's deferred delete(l.syncingActive, kbID), then trigger success branch.
	deadline := time.Now().Add(2 * time.Second)
	for {
		lc.mu.Lock()
		busy := lc.syncingActive["kb-1"]
		lc.mu.Unlock()
		if !busy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("syncingActive[kb-1] was not cleared")
		}
		time.Sleep(5 * time.Millisecond)
	}

	mu.Lock()
	syncErr = nil
	mu.Unlock()
	lc.SetChainTails(map[string]int64{"kb-1": 5})
	select {
	case <-caughtUpCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for second SyncActive on caught-up kb-1")
	}

	// Lagging KB invokes SyncActive after Ensure succeeds (covering post-catchUp error logging).
	mu.Lock()
	syncErr = errors.New("post-catchup standby skipped")
	mu.Unlock()
	lc.SetChainTails(map[string]int64{"kb-2": 3})
	select {
	case <-ensureDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Ensure on kb-2")
	}
	select {
	case got := <-postEnsureCh:
		if got != "kb-2" {
			t.Fatalf("post-catchUp SyncActive kb = %q, want kb-2", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SyncActive after catchUp on kb-2")
	}
}

func TestLagCatchup_SetChainTailsDoesNotBlockOnSlowMissingHistory(t *testing.T) {
	histRelease := make(chan struct{}, 1)
	ensuredP1 := make(chan int64, 4)

	lc := NewLagCatchup(LagCatchupConfig{
		MinLagVersions:   1,
		MaxConcurrentKBs: 2,
		Cursor:           func() map[string]int64 { return map[string]int64{"kb-1": 10} },
		HasVersion: func(_ context.Context, _ string, v int64) bool {
			return v == 10
		},
		MissingHistory: func(ctx context.Context, _ string, _ int64) ([]int64, error) {
			select {
			case <-histRelease:
				return []int64{7}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		Ensure: func(_ context.Context, _ string, versionID int64) error {
			ensuredP1 <- versionID
			return nil
		},
	})

	start := time.Now()
	lc.SetChainTails(map[string]int64{"kb-1": 10})
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("SetChainTails blocked for %s waiting on slow MissingHistory", elapsed)
	}

	// Unblock async MissingHistory (buffered send cannot block even if ctx timed out).
	histRelease <- struct{}{}
	select {
	case got := <-ensuredP1:
		if got != 7 {
			t.Fatalf("ensured P1 version = %d, want 7", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async MissingHistory P1 dispatch")
	}
}

func TestLagCatchup_MissingHistoryAdmissionRotatesAcrossKBs(t *testing.T) {
	var mu sync.Mutex
	queried := make(map[string]int)
	ensuredC := make(chan int64, 4)

	lc := NewLagCatchup(LagCatchupConfig{
		MinLagVersions:   1,
		MaxConcurrentKBs: 2,
		Cursor:           func() map[string]int64 { return map[string]int64{"a": 10, "b": 10, "c": 10} },
		HasVersion:       func(_ context.Context, _ string, v int64) bool { return v == 10 },
		MissingHistory: func(_ context.Context, kbID string, _ int64) ([]int64, error) {
			mu.Lock()
			queried[kbID]++
			mu.Unlock()
			if kbID == "c" {
				return []int64{4}, nil
			}
			return nil, nil
		},
		Ensure: func(_ context.Context, kbID string, versionID int64) error {
			if kbID == "c" {
				ensuredC <- versionID
			}
			return nil
		},
	})

	// Heartbeat 1 admits a & b; heartbeat 2 must rotate and admit c.
	for i := 0; i < 4; i++ {
		lc.SetChainTails(map[string]int64{"a": 10, "b": 10, "c": 10})
		time.Sleep(20 * time.Millisecond)
	}

	select {
	case v := <-ensuredC:
		if v != 4 {
			t.Fatalf("ensured P1 for kb c = %d, want 4", v)
		}
	case <-time.After(2 * time.Second):
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("kb c starved out of MissingHistory admission; queried=%v", queried)
	}
}

func TestLagCatchup_MissingHistoryErrorPreservesP1AndAging(t *testing.T) {
	now := time.Unix(1000, 0)
	var nowMu sync.Mutex
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	var failNext sync.Mutex
	shouldFail := false
	histDone := make(chan struct{}, 4)
	ensureHold := make(chan struct{})
	defer close(ensureHold)

	lc := NewLagCatchup(LagCatchupConfig{
		MinLagVersions:   1,
		MaxConcurrentKBs: 1,
		AgingThreshold:   5 * time.Minute,
		now:              getNow,
		Cursor:           func() map[string]int64 { return map[string]int64{"kb-1": 10} },
		HasVersion:       func(_ context.Context, _ string, v int64) bool { return v == 10 },
		MissingHistory: func(_ context.Context, _ string, _ int64) ([]int64, error) {
			defer func() { histDone <- struct{}{} }()
			failNext.Lock()
			fail := shouldFail
			failNext.Unlock()
			if fail {
				return nil, errors.New("control plane timeout")
			}
			return []int64{3, 4}, nil
		},
		Ensure: func(_ context.Context, _ string, _ int64) error {
			<-ensureHold
			return nil
		},
	})

	// Seed P1=[3, 4] at t0 directly via scheduler (4 will be dispatched first as
	// newest and held in Ensure; 3 stays queued), then trigger a failing refresh at t0+3m.
	lc.mu.Lock()
	lc.sched.UpdateP1("kb-1", []int64{3, 4}, getNow())
	lc.mu.Unlock()

	failNext.Lock()
	shouldFail = true
	failNext.Unlock()
	nowMu.Lock()
	now = now.Add(3 * time.Minute)
	nowMu.Unlock()

	lc.SetChainTails(map[string]int64{"kb-1": 10})
	select {
	case <-histDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for failing MissingHistory")
	}

	// Wait until refreshMissingHistory finishes releasing histRefreshing under lc.mu
	// (histDone fires before refreshMissingHistory acquires lc.mu to process the error).
	deadline := time.Now().Add(2 * time.Second)
	for {
		lc.mu.Lock()
		refreshing := lc.histRefreshing["kb-1"]
		lc.mu.Unlock()
		if !refreshing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for refreshMissingHistory to finish")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Verify P1=[3] and its original t0 timestamp were preserved (not wiped by error).
	lc.mu.Lock()
	p1List := append([]int64(nil), lc.sched.p1Pending["kb-1"]...)
	firstSeen, ok := lc.sched.p1FirstSeen[kbVersionKey{kbID: "kb-1", versionID: 3}]
	lc.mu.Unlock()
	hasV3 := false
	for _, v := range p1List {
		if v == 3 {
			hasV3 = true
			break
		}
	}
	if !hasV3 {
		t.Fatalf("p1Pending[kb-1] = %v, want version 3 preserved after MissingHistory error", p1List)
	}
	if !ok {
		t.Fatal("P1 version 3 firstSeen was wiped when MissingHistory returned an error")
	}
	if !firstSeen.Equal(time.Unix(1000, 0)) {
		t.Fatalf("p1FirstSeen = %v, want original %v", firstSeen, time.Unix(1000, 0))
	}
}

func TestLagCatchup_HasVersionSkipsAlreadyCommittedTailAfterRestart(t *testing.T) {
	ensured := make(chan int64, 4)
	lc := NewLagCatchup(LagCatchupConfig{
		MinLagVersions: 1,
		// Simulated restarted node: in-memory cursor is empty, but Pebble commit
		// store reports v10 is already committed.
		Cursor: func() map[string]int64 { return map[string]int64{} },
		HasVersion: func(_ context.Context, kbID string, v int64) bool {
			return kbID == "kb-1" && v == 10
		},
		Ensure: func(_ context.Context, _ string, versionID int64) error {
			ensured <- versionID
			return nil
		},
	})

	lc.SetChainTails(map[string]int64{"kb-1": 10})
	select {
	case v := <-ensured:
		t.Fatalf("unexpected Ensure(v%d) for tail already committed on disk", v)
	case <-time.After(150 * time.Millisecond):
	}
}
