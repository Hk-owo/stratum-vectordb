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

	select {
	case <-done:
		t.Fatal("WaitQuiesce returned while pre-fence writer was still active")
	case <-time.After(50 * time.Millisecond):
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
