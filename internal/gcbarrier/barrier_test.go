package gcbarrier

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"testing"
	"time"
)

func TestBarrier_IdleFastPathAndLifecycle(t *testing.T) {
	b := New()
	const kb = "kb-1"
	cid := hex.EncodeToString(sha256.New().Sum(nil))

	if got := b.Phase(kb); got != PhaseIdle {
		t.Fatalf("initial phase = %v, want idle", got)
	}
	// Marking in PhaseIdle is a no-op.
	b.MarkChunk(kb, cid)
	b.MarkVersion(kb, 1)
	b.MarkArtifact(kb, 1)

	ep, ok := b.BeginMark(kb)
	if !ok || ep != 1 {
		t.Fatalf("BeginMark = (%d, %v), want (1, true)", ep, ok)
	}
	if _, ok := b.BeginMark(kb); ok {
		t.Fatal("second concurrent BeginMark must be rejected")
	}

	b.MarkChunk(kb, cid)
	b.MarkVersion(kb, 7)
	b.MarkArtifact(kb, 9)

	hadPre, err := b.WaitQuiesce(context.Background(), kb, ep)
	if err != nil || hadPre {
		t.Fatalf("WaitQuiesce = (%v, %v), want (false, nil)", hadPre, err)
	}

	chunks, versions, artifacts := b.BeginSweep(kb)
	if _, ok := chunks[ParseChunkKey(cid)]; !ok {
		t.Fatal("expected marked chunk in BeginSweep snapshot")
	}
	if _, ok := versions[7]; !ok {
		t.Fatal("expected marked version 7 in BeginSweep snapshot")
	}
	if _, ok := artifacts[9]; !ok {
		t.Fatal("expected marked artifact 9 in BeginSweep snapshot")
	}

	// Late mark during PhaseSweeping is observed by WithChunkDeleteGuard.
	lateCID := "late-chunk-resurrected"
	b.MarkChunk(kb, lateCID)
	var sawResurrected bool
	if err := b.WithChunkDeleteGuard(kb, lateCID, func(resurrected bool) error {
		sawResurrected = resurrected
		return nil
	}); err != nil {
		t.Fatalf("WithChunkDeleteGuard: %v", err)
	}
	if !sawResurrected {
		t.Fatal("expected resurrected=true for chunk marked during PhaseSweeping")
	}

	b.EndCycle(kb)
	if got := b.Phase(kb); got != PhaseIdle {
		t.Fatalf("post-EndCycle phase = %v, want idle", got)
	}
	if b.IsVersionMarked(kb, 7) || b.IsArtifactMarked(kb, 9) {
		t.Fatal("EndCycle must clear barrier mark sets")
	}
}

func TestBarrier_WaitQuiesceDrainsOnlyPreFenceWriters(t *testing.T) {
	b := New()
	const kb = "kb-quiesce"

	// Writer 1 enters BEFORE BeginMark.
	preTok := b.EnterWrite(kb)

	ep, ok := b.BeginMark(kb)
	if !ok {
		t.Fatal("BeginMark failed")
	}

	// Writer 2 enters AFTER BeginMark — must NOT block WaitQuiesce.
	postTok := b.EnterWrite(kb)
	defer b.LeaveWrite(postTok)

	done := make(chan bool, 1)
	go func() {
		hadPre, err := b.WaitQuiesce(context.Background(), kb, ep)
		if err != nil {
			t.Errorf("WaitQuiesce error: %v", err)
		}
		done <- hadPre
	}()

	// Wait deterministically until WaitQuiesce has entered PhaseQuiescing.
	deadline := time.Now().Add(2 * time.Second)
	for b.Phase(kb) != PhaseQuiescing {
		if time.Now().After(deadline) {
			t.Fatal("WaitQuiesce never transitioned to PhaseQuiescing")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-done:
		t.Fatal("WaitQuiesce returned while pre-fence writer was still active")
	default:
	}

	// Release only the pre-fence writer; postTok is still active!
	b.LeaveWrite(preTok)

	select {
	case hadPre := <-done:
		if !hadPre {
			t.Fatal("expected hadPreFence=true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitQuiesce blocked on post-fence writer")
	}
	b.EndCycle(kb)
}

func TestBarrier_PreFenceExitBeforeWaitQuiesceStillReported(t *testing.T) {
	b := New()
	const kb = "kb-early-exit"

	preTok := b.EnterWrite(kb)
	ep, ok := b.BeginMark(kb)
	if !ok {
		t.Fatal("BeginMark failed")
	}
	// Pre-fence writer exits during Phase 1 (before WaitQuiesce is called).
	b.LeaveWrite(preTok)

	hadPre, err := b.WaitQuiesce(context.Background(), kb, ep)
	if err != nil {
		t.Fatalf("WaitQuiesce: %v", err)
	}
	if !hadPre {
		t.Fatal("expected hadPreFence=true even when pre-fence writer exited before WaitQuiesce")
	}
	b.EndCycle(kb)
}

func TestBarrier_BeginMarkWaitAndContextCancel(t *testing.T) {
	b := New()
	const kb = "kb-wait"

	ep1, ok := b.BeginMark(kb)
	if !ok || ep1 != 1 {
		t.Fatalf("BeginMark = (%d, %v), want (1, true)", ep1, ok)
	}

	// Context cancellation while waiting for idle returns ctx.Err().
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.BeginMarkWait(cancelCtx, kb); err == nil {
		t.Fatal("expected context.Canceled from BeginMarkWait")
	}

	// Wait for cycle 1 to end, then acquire cycle 2.
	ep2Ch := make(chan uint64, 1)
	go func() {
		ep2, err := b.BeginMarkWait(context.Background(), kb)
		if err != nil {
			t.Errorf("BeginMarkWait: %v", err)
			return
		}
		ep2Ch <- ep2
	}()

	time.Sleep(10 * time.Millisecond)
	b.EndCycle(kb)

	select {
	case ep2 := <-ep2Ch:
		if ep2 != 2 {
			t.Fatalf("ep2 = %d, want 2", ep2)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("BeginMarkWait did not wake after EndCycle")
	}

	// WaitQuiesce context cancel when a pre-fence writer is active.
	b.EndCycle(kb)
	preTok := b.EnterWrite(kb)
	ep3, _ := b.BeginMark(kb)
	qCtx, qCancel := context.WithCancel(context.Background())
	qCancel()
	if hadPre, err := b.WaitQuiesce(qCtx, kb, ep3); err == nil || !hadPre {
		t.Fatalf("WaitQuiesce(canceled) = (%v, %v), want (true, canceled)", hadPre, err)
	}
	b.LeaveWrite(preTok)
	b.EndCycle(kb)
}

func TestBarrier_NilAndPhaseStrings(t *testing.T) {
	var nilB *Barrier
	tok := nilB.EnterWrite("kb")
	nilB.LeaveWrite(tok)
	nilB.MarkChunk("kb", "c1")
	nilB.MarkVersion("kb", 1)
	nilB.MarkArtifact("kb", 1)
	if nilB.Phase("kb") != PhaseIdle {
		t.Fatal("nil barrier phase must be idle")
	}
	if nilB.IsVersionMarked("kb", 1) || nilB.IsArtifactMarked("kb", 1) {
		t.Fatal("nil barrier must report unmarked")
	}
	if had, err := nilB.WaitQuiesce(context.Background(), "kb", 1); had || err != nil {
		t.Fatalf("nil WaitQuiesce = (%v, %v)", had, err)
	}
	c, v, a := nilB.BeginSweep("kb")
	if c != nil || v != nil || a != nil {
		t.Fatal("nil BeginSweep must return nils")
	}
	if err := nilB.WithChunkDeleteGuard("kb", "c1", func(res bool) error {
		if res {
			t.Fatal("nil guard must report resurrected=false")
		}
		return nil
	}); err != nil {
		t.Fatalf("nil WithChunkDeleteGuard: %v", err)
	}
	nilB.EndCycle("kb")

	for _, tc := range []struct {
		p    Phase
		want string
	}{
		{PhaseIdle, "idle"},
		{PhaseMarking, "marking"},
		{PhaseQuiescing, "quiescing"},
		{PhaseSweeping, "sweeping"},
		{Phase(99), "unknown"},
	} {
		if got := tc.p.String(); got != tc.want {
			t.Errorf("Phase(%d).String() = %q, want %q", tc.p, got, tc.want)
		}
	}
}

func TestBarrier_WithChunkBatchDeleteGuard(t *testing.T) {
	b := New()
	const kb = "kb-batch-guard"

	// Empty batch is a no-op.
	called := false
	if err := b.WithChunkBatchDeleteGuard(kb, nil, func([]string, int) error {
		called = true
		return nil
	}); err != nil || called {
		t.Fatalf("empty batch called=%v err=%v", called, err)
	}

	ep, ok := b.BeginMark(kb)
	if !ok {
		t.Fatal("BeginMark failed")
	}
	_, _ = b.WaitQuiesce(context.Background(), kb, ep)
	b.BeginSweep(kb)

	// Mark two chunks as resurrected in the barrier; leave two white.
	b.MarkChunk(kb, "c-res-1")
	b.MarkChunk(kb, "c-res-2")

	var gotDelete []string
	var gotRes int
	if err := b.WithChunkBatchDeleteGuard(kb, []string{"c-white-1", "c-res-1", "c-white-2", "c-res-2"}, func(toDelete []string, res int) error {
		gotDelete = append([]string(nil), toDelete...)
		gotRes = res
		return nil
	}); err != nil {
		t.Fatalf("WithChunkBatchDeleteGuard: %v", err)
	}
	if gotRes != 2 || len(gotDelete) != 2 || gotDelete[0] != "c-white-1" || gotDelete[1] != "c-white-2" {
		t.Fatalf("got toDelete=%v resurrected=%d, want [c-white-1 c-white-2] resurrected=2", gotDelete, gotRes)
	}

	// Concurrent MarkChunk + WithChunkBatchDeleteGuard across overlapping shards
	// must be race-free and deadlock-free.
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			batch := []string{"c-a", "c-b", "c-c", "c-d", "c-e", "c-f"}
			for i := 0; i < 100; i++ {
				b.MarkChunk(kb, batch[(id+i)%len(batch)])
				_ = b.WithChunkBatchDeleteGuard(kb, batch, func([]string, int) error { return nil })
			}
		}(g)
	}
	wg.Wait()
	b.EndCycle(kb)
}

func TestBarrier_ConcurrentMarkAndDeleteGuard_RaceFree(t *testing.T) {
	b := New()
	const kb = "kb-race"

	ep, ok := b.BeginMark(kb)
	if !ok {
		t.Fatal("BeginMark failed")
	}
	_, _ = b.WaitQuiesce(context.Background(), kb, ep)
	b.BeginSweep(kb)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				tok := b.EnterWrite(kb)
				b.MarkChunk(kb, "chunk-shared")
				b.MarkVersion(kb, int64(i))
				b.LeaveWrite(tok)
				_ = b.WithChunkDeleteGuard(kb, "chunk-shared", func(bool) error { return nil })
			}
		}(g)
	}
	wg.Wait()
	b.EndCycle(kb)
}
