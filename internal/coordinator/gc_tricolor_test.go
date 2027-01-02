package coordinator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"stratum/internal/chunkdoc"
	"stratum/internal/docstore"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/gcbarrier"
	"stratum/internal/raft"
	"stratum/internal/types"
)

type syncGCRaftNode struct {
	mu       sync.Mutex
	kbs      []types.KnowledgeBaseMeta
	versions map[string][]types.VersionMeta
	getKBErr error
}

var _ raft.MetaReader = (*syncGCRaftNode)(nil)

func (r *syncGCRaftNode) GetKB(_ context.Context, kbID string) (types.KnowledgeBaseMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.getKBErr != nil {
		return types.KnowledgeBaseMeta{}, r.getKBErr
	}
	for _, kb := range r.kbs {
		if kb.KBID == kbID {
			return kb, nil
		}
	}
	return types.KnowledgeBaseMeta{}, nil
}

func (r *syncGCRaftNode) ListKnowledgeBases(_ context.Context) ([]types.KnowledgeBaseMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]types.KnowledgeBaseMeta, len(r.kbs))
	copy(out, r.kbs)
	return out, nil
}

func (r *syncGCRaftNode) ListVersions(_ context.Context, kbID string) ([]types.VersionMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	src := r.versions[kbID]
	out := make([]types.VersionMeta, len(src))
	copy(out, src)
	return out, nil
}

func (r *syncGCRaftNode) LastVersionID(_ context.Context, kbID string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var tail int64
	for _, v := range r.versions[kbID] {
		if v.VersionID > tail {
			tail = v.VersionID
		}
	}
	return tail, nil
}

func (r *syncGCRaftNode) ListVersionsInRange(context.Context, string, *int64, *int64) ([]types.VersionMeta, error) {
	return nil, nil
}

func (r *syncGCRaftNode) GetVersion(_ context.Context, kbID string, versionID int64) (types.VersionMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, v := range r.versions[kbID] {
		if v.VersionID == versionID {
			return v, nil
		}
	}
	return types.VersionMeta{}, nil
}

type faultableGCChunkStore struct {
	*gcChunkStore
	faultMu   sync.Mutex
	deleteErr error
}

func (f *faultableGCChunkStore) Delete(ctx context.Context, kbID, chunkID string) error {
	f.faultMu.Lock()
	err := f.deleteErr
	f.faultMu.Unlock()
	if err != nil {
		return err
	}
	return f.gcChunkStore.Delete(ctx, kbID, chunkID)
}

type triColorHarness struct {
	kbID    string
	barrier *gcbarrier.Barrier
	locks   *KBLockSet
	cdm     *chunkdoc.PebbleChunkDocMapper
	ds      *testDocStore
	cs      *faultableGCChunkStore
	vd      *testVersionDocList
	rn      *syncGCRaftNode
	gc      *ChunkGarbageCollectorImpl
}

func newTriColorHarness(t *testing.T, kbID string, checkmark bool, hooks *GCCycleHooks) *triColorHarness {
	t.Helper()
	cdm, err := chunkdoc.NewPebbleChunkDocMapper(t.TempDir())
	if err != nil {
		t.Fatalf("chunkdoc: %v", err)
	}
	t.Cleanup(func() { cdm.Close() })

	h := &triColorHarness{
		kbID:    kbID,
		barrier: gcbarrier.New(),
		locks:   NewKBLockSet(),
		cdm:     cdm,
		ds:      newTestDocStore(),
		cs:      &faultableGCChunkStore{gcChunkStore: newGCChunkStore()},
		vd:      newTestVersionDocList(),
		rn: &syncGCRaftNode{
			kbs:      []types.KnowledgeBaseMeta{{KBID: kbID}},
			versions: map[string][]types.VersionMeta{kbID: {}},
		},
	}
	h.gc = NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
		SweepIntervalSec:        3600,
		Locks:                   h.locks,
		Barrier:                 h.barrier,
		RaftNode:                h.rn,
		ChunkDocMapper:          h.cdm,
		DocStore:                h.ds,
		ChunkStore:              h.cs,
		VersionDocList:          h.vd,
		CheckmarkMode:           checkmark,
		CycleHooks:              hooks,
		GCTriggerRatio:          0.2,
		GCDirtyVersionThreshold: 3,
	})
	return h
}

func (h *triColorHarness) seedVersion(t *testing.T, v int64, docs map[string][]string) {
	t.Helper()
	ctx := context.Background()
	h.rn.mu.Lock()
	h.rn.versions[h.kbID] = append(h.rn.versions[h.kbID], types.VersionMeta{VersionID: v, KBID: h.kbID})
	h.rn.mu.Unlock()

	docIDs := make([]string, 0, len(docs))
	for docID, chunks := range docs {
		docIDs = append(docIDs, docID)
		for _, cid := range chunks {
			if err := h.cs.Write(ctx, h.kbID, cid, []float32{1}); err != nil {
				t.Fatalf("cs.Write: %v", err)
			}
		}
		if err := h.cdm.WriteMany(ctx, h.kbID, docID, chunks); err != nil {
			t.Fatalf("cdm.WriteMany: %v", err)
		}
		if err := h.ds.Write(ctx, h.kbID, docID, v, []byte("body-"+docID)); err != nil {
			t.Fatalf("ds.Write: %v", err)
		}
	}
	if err := h.vd.WriteMany(ctx, h.kbID, v, docIDs); err != nil {
		t.Fatalf("vd.WriteMany: %v", err)
	}
}

func (h *triColorHarness) removeVersionMeta(v int64) {
	h.rn.mu.Lock()
	defer h.rn.mu.Unlock()
	cur := h.rn.versions[h.kbID]
	next := make([]types.VersionMeta, 0, len(cur))
	for _, m := range cur {
		if m.VersionID != v {
			next = append(next, m)
		}
	}
	h.rn.versions[h.kbID] = next
}

// TestTriColorGC_HistoricalLiveVersionProtected verifies that a chunk referenced
// only by an older live version is kept until that older version is deleted.
func TestTriColorGC_HistoricalLiveVersionProtected(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-hist", true, nil)

	h.seedVersion(t, 1, map[string][]string{"doc-old": {"chunk-old"}, "doc-shared": {"chunk-shared"}})
	h.seedVersion(t, 2, map[string][]string{"doc-shared": {"chunk-shared"}})

	// Both v1 and v2 are live: chunk-old must survive.
	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle (both live): %v", err)
	}
	if stats.ReclaimedChunks != 0 {
		t.Fatalf("reclaimed = %d, want 0 while v1 is live", stats.ReclaimedChunks)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-old"); !ok {
		t.Fatal("chunk-old was prematurely reclaimed while v1 was live")
	}

	// Delete v1: now chunk-old is orphaned and must be reclaimed.
	h.removeVersionMeta(1)
	stats, err = h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle (after v1 deleted): %v", err)
	}
	if stats.ReclaimedChunks != 1 {
		t.Fatalf("reclaimed = %d, want 1", stats.ReclaimedChunks)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-old"); ok {
		t.Fatal("chunk-old should have been reclaimed")
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-shared"); !ok {
		t.Fatal("chunk-shared must remain alive for v2")
	}
}

// TestTriColorGC_ResurrectionDuringMark_BarrierSavesChunk uses deterministic
// Phase hooks to simulate a concurrent write reusing an orphaned chunk during
// Phase 1 Mark. The write barrier must shade it black and prevent reclamation.
func TestTriColorGC_ResurrectionDuringMark_BarrierSavesChunk(t *testing.T) {
	ctx := context.Background()
	var h *triColorHarness
	hooks := &GCCycleHooks{
		OnMidMark: func(kbID string, _ uint64) {
			// Simulate concurrent mutator reviving "chunk-orphan" via write barrier.
			tok := h.barrier.EnterWrite(kbID)
			defer h.barrier.LeaveWrite(tok)
			h.barrier.MarkChunk(kbID, "chunk-orphan")
		},
	}
	h = newTriColorHarness(t, "kb-resurrect-mark", true, hooks)

	h.seedVersion(t, 1, map[string][]string{"doc-live": {"chunk-live"}})
	// Seed an orphan chunk not referenced by v1.
	_ = h.cs.Write(ctx, h.kbID, "chunk-orphan", []float32{2})
	_ = h.cdm.Write(ctx, h.kbID, "chunk-orphan", "doc-dead")

	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if stats.ReclaimedChunks != 0 {
		t.Fatalf("reclaimed = %d, want 0 (chunk-orphan resurrected in Phase 1)", stats.ReclaimedChunks)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-orphan"); !ok {
		t.Fatal("chunk-orphan was deleted despite write-barrier mark during Phase 1")
	}
}

// TestTriColorGC_ResurrectionDuringSweep_ShardGuardSavesChunk uses deterministic
// Phase hooks to revive a white chunk right before Phase 3 deletes it.
func TestTriColorGC_ResurrectionDuringSweep_ShardGuardSavesChunk(t *testing.T) {
	ctx := context.Background()
	var h *triColorHarness
	hooks := &GCCycleHooks{
		OnBeforeSweepChunk: func(kbID, chunkID string) {
			if chunkID == "chunk-orphan" {
				// Concurrent writer reuses chunk-orphan right before sweep deletes it.
				h.barrier.MarkChunk(kbID, chunkID)
			}
		},
	}
	h = newTriColorHarness(t, "kb-resurrect-sweep", true, hooks)

	h.seedVersion(t, 1, map[string][]string{"doc-live": {"chunk-live"}})
	_ = h.cs.Write(ctx, h.kbID, "chunk-orphan", []float32{2})
	_ = h.cdm.Write(ctx, h.kbID, "chunk-orphan", "doc-dead")

	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if stats.ResurrectedChunks != 1 || stats.ReclaimedChunks != 0 {
		t.Fatalf("stats = %+v, want ResurrectedChunks=1 ReclaimedChunks=0", stats)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-orphan"); !ok {
		t.Fatal("chunk-orphan was deleted despite late resurrection in Phase 3")
	}
}

// TestTriColorGC_PreFenceWriterDrainedInQuiesce verifies Phase 2 WaitQuiesce:
// a writer that entered BEFORE Phase 0 (so it bypassed the write barrier) has
// its writes drained and incrementally marked before Phase 3 sweeps.
func TestTriColorGC_PreFenceWriterDrainedInQuiesce(t *testing.T) {
	ctx := context.Background()
	quiesceEntered := make(chan struct{})
	var h *triColorHarness
	hooks := &GCCycleHooks{
		OnBeforeQuiesce: func(string, uint64) {
			close(quiesceEntered)
		},
	}
	h = newTriColorHarness(t, "kb-prefence", true, hooks)

	h.seedVersion(t, 1, map[string][]string{"doc-1": {"chunk-1"}})

	// Pre-fence writer enters BEFORE Phase 0, allocates v2 in Raft, but has NOT
	// landed VersionDocList yet when Phase 1 scans.
	preTok := h.barrier.EnterWrite(h.kbID)
	h.rn.mu.Lock()
	h.rn.versions[h.kbID] = append(h.rn.versions[h.kbID], types.VersionMeta{VersionID: 2, KBID: h.kbID})
	h.rn.mu.Unlock()

	cycleDone := make(chan error, 1)
	go func() {
		_, err := h.gc.RunCycle(ctx, h.kbID)
		cycleDone <- err
	}()

	<-quiesceEntered
	// Now the pre-fence writer finishes landing v2's data (WITHOUT calling
	// MarkChunk, simulating a writer that passed the mark point before Phase 0).
	_ = h.cs.Write(ctx, h.kbID, "chunk-v2", []float32{3})
	_ = h.cdm.Write(ctx, h.kbID, "chunk-v2", "doc-v2")
	_ = h.vd.WriteMany(ctx, h.kbID, 2, []string{"doc-v2"})
	h.barrier.LeaveWrite(preTok)

	if err := <-cycleDone; err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-v2"); !ok {
		t.Fatal("pre-fence writer's chunk-v2 was lost")
	}
}

// TestTriColorGC_CheckmarkOracleCatchesMissingBarrier verifies our Go-style
// GODEBUG=gccheckmark=1 oracle itself: if a rogue writer bypasses both
// EnterWrite and MarkChunk, CheckmarkMode must fail with ErrCheckmarkViolation.
func TestTriColorGC_CheckmarkOracleCatchesMissingBarrier(t *testing.T) {
	ctx := context.Background()
	var h *triColorHarness
	hooks := &GCCycleHooks{
		OnMidMark: func(kbID string, _ uint64) {
			// Deliberately buggy writer: modifies v1's doc list directly after
			// Phase 1 WITHOUT calling EnterWrite or MarkChunk!
			_ = h.cs.Write(ctx, kbID, "chunk-rogue", []float32{9})
			_ = h.cdm.Write(ctx, kbID, "chunk-rogue", "doc-rogue")
			_ = h.vd.WriteMany(ctx, kbID, 1, []string{"doc-1", "doc-rogue"})
		},
	}
	h = newTriColorHarness(t, "kb-checkmark-oracle", true, hooks)
	h.seedVersion(t, 1, map[string][]string{"doc-1": {"chunk-1"}})

	_, err := h.gc.RunCycle(ctx, h.kbID)
	if !errors.Is(err, ErrCheckmarkViolation) {
		t.Fatalf("err = %v, want ErrCheckmarkViolation", err)
	}
	// Barrier must still cleanly reset to PhaseIdle on error.
	if got := h.barrier.Phase(h.kbID); got != gcbarrier.PhaseIdle {
		t.Fatalf("phase after checkmark error = %v, want idle", got)
	}
}

// TestTriColorGC_PacerTriggersOnDirtyThreshold mirrors Go's mgcpacer tests:
// below threshold does not enqueue; hitting ratio or version limit enqueues
// and coalesces duplicate notifications.
func TestTriColorGC_PacerTriggersOnDirtyThreshold(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := newTriColorHarness(t, "kb-pacer", true, nil)
	h.seedVersion(t, 1, map[string][]string{
		"d1": {"c1"}, "d2": {"c2"}, "d3": {"c3"}, "d4": {"c4"}, "d5": {"c5"},
	})
	// Establish baseline lastLiveDocs = 5.
	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("baseline RunCycle: %v", err)
	}

	// 1 version deleted (limit 3), 0 docs -> below threshold.
	if triggered := h.gc.NotifyDirty(h.kbID, 1, 0); triggered {
		t.Fatal("expected no trigger below threshold")
	}

	// Seed an orphan and trigger by dirtyDocs ratio (1/5 = 0.2 >= 0.2).
	_ = h.cs.Write(ctx, h.kbID, "c-orphan", []float32{1})
	_ = h.cdm.Write(ctx, h.kbID, "c-orphan", "d-dead")

	if triggered := h.gc.NotifyDirty(h.kbID, 0, 1); !triggered {
		t.Fatal("expected trigger at 0.2 dirty ratio")
	}
	// Coalescing: second notify while already queued returns false.
	if triggered := h.gc.NotifyDirty(h.kbID, 1, 5); triggered {
		t.Fatal("expected duplicate notify to coalesce while queued")
	}

	go h.gc.Run(ctx)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if ok, _ := h.cs.Exists(ctx, h.kbID, "c-orphan"); !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("pacer-triggered background GC did not reclaim c-orphan in time")
}

// TestTriColorGC_CrashPointRecovery verifies that a failure mid-sweep (after
// DeleteMapping, inside ChunkStore.Delete) leaves the barrier in PhaseIdle and
// allows a subsequent cycle to converge cleanly.
func TestTriColorGC_CrashPointRecovery(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-crash", true, nil)

	h.seedVersion(t, 1, map[string][]string{"doc-live": {"chunk-live"}})
	_ = h.cs.Write(ctx, h.kbID, "chunk-dead-1", []float32{1})
	_ = h.cdm.Write(ctx, h.kbID, "chunk-dead-1", "doc-dead")
	_ = h.cs.Write(ctx, h.kbID, "chunk-dead-2", []float32{2})
	_ = h.cdm.Write(ctx, h.kbID, "chunk-dead-2", "doc-dead")

	// Inject failure on chunk-dead-1's vector delete.
	h.cs.faultMu.Lock()
	h.cs.deleteErr = errors.New("injected crash during ChunkStore.Delete")
	h.cs.faultMu.Unlock()

	if _, err := h.gc.RunCycle(ctx, h.kbID); err == nil {
		t.Fatal("expected injected delete error")
	}
	if got := h.barrier.Phase(h.kbID); got != gcbarrier.PhaseIdle {
		t.Fatalf("phase after crash = %v, want idle", got)
	}

	// Clear injected error and re-run: remaining dead chunks must be reclaimed
	// and live chunk must stay intact.
	h.cs.faultMu.Lock()
	h.cs.deleteErr = nil
	h.cs.faultMu.Unlock()

	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("recovery RunCycle: %v", err)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-live"); !ok {
		t.Fatal("chunk-live must survive crash recovery")
	}
	// chunk-dead-1 had its mapping removed before the injected vector-delete
	// crash (crash-safe order: mapping first, vector second), so its mapping
	// must be gone; chunk-dead-2 was untouched before the crash and must be
	// fully reclaimed on recovery.
	if docs, err := h.cdm.ListDocIDs(ctx, h.kbID, "chunk-dead-1"); err != nil || len(docs) != 0 {
		t.Fatalf("chunk-dead-1 mappings after crash = (%v, %v), want empty", docs, err)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-dead-2"); ok {
		t.Fatal("chunk-dead-2 should be reclaimed after recovery")
	}
	if snap := h.gc.MetricsSnapshot(); snap.CyclesFailedTotal != 1 || snap.CyclesTotal != 1 {
		t.Fatalf("MetricsSnapshot = %+v, want failed=1 succeeded=1", snap)
	}
}

// TestTriColorGC_ConcurrentMutatorCollector_RaceStress mirrors Go's
// TestConcurrentMark / gc_test.go stress suite: concurrent writers reusing
// content-addressed chunks and deleting older versions while GC runs
// back-to-back cycles with CheckmarkMode enabled.
func TestTriColorGC_ConcurrentMutatorCollector_RaceStress(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-stress", true, nil)

	// Shared pool of 20 content-addressed chunk IDs so mutators constantly
	// resurrect chunks that older versions dropped.
	const chunkPool = 20
	poolIDs := make([]string, chunkPool)
	for i := range poolIDs {
		poolIDs[i] = fmt.Sprintf("stress-chunk-%02d", i)
	}

	h.seedVersion(t, 1, map[string][]string{"doc-0": {poolIDs[0], poolIDs[1]}})

	// Independently record the chunks written per version so the post-stress
	// oracle does not rely on ChunkDocMapper (which a buggy GC could also wipe).
	var oracleMu sync.Mutex
	writtenByVersion := map[int64][]string{
		1: {poolIDs[0], poolIDs[1]},
	}

	var nextVer atomic.Int64
	nextVer.Store(1)
	stop := make(chan struct{})

	var mutatorWG sync.WaitGroup
	// 4 concurrent writers reusing chunks from poolIDs.
	for w := 0; w < 4; w++ {
		mutatorWG.Add(1)
		go func(workerID int) {
			defer mutatorWG.Done()
			for i := 0; i < 40; i++ {
				v := nextVer.Add(1)
				docID := fmt.Sprintf("doc-w%d-%d", workerID, i)
				c1 := poolIDs[(workerID*7+i)%chunkPool]
				c2 := poolIDs[(workerID*13+i*3)%chunkPool]

				tok := h.barrier.EnterWrite(h.kbID)
				h.barrier.MarkVersion(h.kbID, v)
				h.barrier.MarkChunk(h.kbID, c1)
				h.barrier.MarkChunk(h.kbID, c2)

				// Simulate Exists -> Write dedup check.
				for _, cid := range []string{c1, c2} {
					if ok, _ := h.cs.Exists(ctx, h.kbID, cid); !ok {
						_ = h.cs.Write(ctx, h.kbID, cid, []float32{float32(v)})
					}
				}
				_ = h.cdm.WriteMany(ctx, h.kbID, docID, []string{c1, c2})
				_ = h.ds.Write(ctx, h.kbID, docID, v, []byte("body"))
				_ = h.vd.WriteMany(ctx, h.kbID, v, []string{docID})

				oracleMu.Lock()
				writtenByVersion[v] = []string{c1, c2}
				oracleMu.Unlock()

				h.rn.mu.Lock()
				h.rn.versions[h.kbID] = append(h.rn.versions[h.kbID], types.VersionMeta{VersionID: v, KBID: h.kbID})
				// Keep only the newest 4 versions live so older versions turn into garbage.
				if len(h.rn.versions[h.kbID]) > 4 {
					h.rn.versions[h.kbID] = h.rn.versions[h.kbID][len(h.rn.versions[h.kbID])-4:]
				}
				h.rn.mu.Unlock()
				h.barrier.LeaveWrite(tok)
			}
		}(w)
	}

	// Concurrent collector running back-to-back cycles with CheckmarkMode=true.
	collectorErr := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				collectorErr <- nil
				return
			default:
				if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
					collectorErr <- err
					return
				}
			}
		}
	}()

	mutatorWG.Wait()
	close(stop)
	if err := <-collectorErr; err != nil {
		t.Fatalf("concurrent RunCycle failed: %v", err)
	}

	// Final quiescent cycle: verify BOTH zero-false-deletion and zero-leak invariants
	// against the independent mutator oracle.
	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("final RunCycle: %v", err)
	}

	liveVersions, err := h.rn.ListVersions(ctx, h.kbID)
	if err != nil {
		t.Fatalf("ListVersions: %v", err)
	}
	expectedLiveChunks := make(map[string]struct{})
	for _, v := range liveVersions {
		for _, cid := range writtenByVersion[v.VersionID] {
			expectedLiveChunks[cid] = struct{}{}
			if ok, err := h.cs.Exists(ctx, h.kbID, cid); err != nil || !ok {
				t.Fatalf("FALSE DELETION: live chunk %s (v%d) missing from ChunkStore (ok=%v err=%v)", cid, v.VersionID, ok, err)
			}
			if docs, err := h.cdm.ListDocIDs(ctx, h.kbID, cid); err != nil || len(docs) == 0 {
				t.Fatalf("FALSE DELETION: live chunk %s (v%d) missing mapping (docs=%v err=%v)", cid, v.VersionID, docs, err)
			}
		}
	}

	// Zero-leak check: neither ChunkDocMapper nor ChunkStore may retain any
	// chunk outside expectedLiveChunks.
	remaining, err := h.cdm.ListChunkIDs(ctx, h.kbID)
	if err != nil {
		t.Fatalf("ListChunkIDs: %v", err)
	}
	for _, cid := range remaining {
		if _, ok := expectedLiveChunks[cid]; !ok {
			t.Fatalf("LEAK: orphan chunk %s still present in ChunkDocMapper after final RunCycle", cid)
		}
	}
	for _, cid := range poolIDs {
		if _, live := expectedLiveChunks[cid]; live {
			continue
		}
		if ok, _ := h.cs.Exists(ctx, h.kbID, cid); ok {
			t.Fatalf("LEAK: orphan chunk %s still present in ChunkStore after final RunCycle", cid)
		}
	}
}

type stubVersionViews struct {
	mu       sync.Mutex
	versions map[int64]bool
}

func (s *stubVersionViews) ListVersionIDs(string) ([]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int64, 0, len(s.versions))
	for v := range s.versions {
		out = append(out, v)
	}
	return out, nil
}

func (s *stubVersionViews) DeleteVersion(_ string, versionID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.versions, versionID)
	return nil
}

type stubDiskRetention struct {
	mu          sync.Mutex
	calls       int
	lastKB      string
	lastProtect []int64
}

func (s *stubDiskRetention) EnforceDiskRetention(_ context.Context, kbID string, protectedIDs []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.lastKB = kbID
	s.lastProtect = append([]int64(nil), protectedIDs...)
	return nil
}

// TestTriColorGC_Stage3a_DerivedFilesAndMetrics verifies Stage 3a sweeps
// orphaned .vview entries while keeping live and barrier-marked versions,
// invokes EnforceDiskRetention with protected IDs, and updates MetricsSnapshot.
func TestTriColorGC_Stage3a_DerivedFilesAndMetrics(t *testing.T) {
	ctx := context.Background()
	vv := &stubVersionViews{versions: map[int64]bool{
		1:  true, // orphan
		2:  true, // live
		99: true, // resurrected via barrier during Mark
	}}
	ret := &stubDiskRetention{}

	var h *triColorHarness
	hooks := &GCCycleHooks{
		OnMidMark: func(kbID string, _ uint64) {
			h.barrier.MarkVersion(kbID, 99)
			h.barrier.MarkArtifact(kbID, 99)
		},
	}
	h = newTriColorHarness(t, "kb-stage3a", true, hooks)
	h.gc.cfg.VersionViews = vv
	h.gc.cfg.IndexRetention = ret

	h.seedVersion(t, 2, map[string][]string{"doc-2": {"chunk-2"}})
	_ = h.cs.Write(ctx, h.kbID, "chunk-dead", []float32{1})
	_ = h.cdm.Write(ctx, h.kbID, "chunk-dead", "doc-dead")

	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if stats.ReclaimedDerivedFiles != 1 {
		t.Fatalf("ReclaimedDerivedFiles = %d, want 1 (only v1 orphan)", stats.ReclaimedDerivedFiles)
	}
	if stats.ReclaimedChunks != 1 {
		t.Fatalf("ReclaimedChunks = %d, want 1", stats.ReclaimedChunks)
	}
	if vv.versions[1] {
		t.Fatal("orphan v1 .vview should have been deleted")
	}
	if !vv.versions[2] || !vv.versions[99] {
		t.Fatalf("live v2 and barrier-marked v99 .vview must survive, got %v", vv.versions)
	}
	if ret.calls != 1 || ret.lastKB != h.kbID {
		t.Fatalf("EnforceDiskRetention calls=%d kb=%q, want 1 %q", ret.calls, ret.lastKB, h.kbID)
	}
	protectedSet := make(map[int64]bool)
	for _, id := range ret.lastProtect {
		protectedSet[id] = true
	}
	if !protectedSet[2] || !protectedSet[99] {
		t.Fatalf("protectedIDs = %v, want both tail(2) and barrier artifact(99)", ret.lastProtect)
	}

	snap := h.gc.MetricsSnapshot()
	if snap.CyclesTotal != 1 || snap.CyclesFailedTotal != 0 ||
		snap.ReclaimedChunksTotal != 1 || snap.ReclaimedDerivedFilesTotal != 1 {
		t.Fatalf("MetricsSnapshot = %+v, unexpected counters", snap)
	}
}

// TestTriColorGC_PreFenceWriterExitsDuringMark_UpdatingExistingDoc covers BOTH
// subtle Phase 2 edge cases flagged in review:
//  1. A pre-fence writer enters BEFORE Phase 0 and exits DURING Phase 1 (before
//     WaitQuiesce is called), so WaitQuiesce must still observe hadPreFence=true.
//  2. The pre-fence writer updates an EXISTING docID ("doc-1") already visited
//     in Phase 1 with a brand-new chunk ("chunk-updated"); Phase 2 re-mark must
//     use a fresh doc dedup set so "chunk-updated" is shaded black and kept.
func TestTriColorGC_PreFenceWriterExitsDuringMark_UpdatingExistingDoc(t *testing.T) {
	ctx := context.Background()
	var h *triColorHarness
	var preTok gcbarrier.WriteToken
	hooks := &GCCycleHooks{
		OnMidMark: func(kbID string, _ uint64) {
			// Pre-fence writer lands its update to existing "doc-1" and exits
			// BEFORE WaitQuiesce is reached!
			_ = h.cs.Write(ctx, kbID, "chunk-updated", []float32{7})
			_ = h.cdm.Write(ctx, kbID, "chunk-updated", "doc-1")
			_ = h.vd.WriteMany(ctx, kbID, 2, []string{"doc-1"})
			h.barrier.LeaveWrite(preTok)
		},
	}
	h = newTriColorHarness(t, "kb-prefence-update", true, hooks)
	h.seedVersion(t, 1, map[string][]string{"doc-1": {"chunk-old"}})

	// Pre-fence writer enters BEFORE Phase 0 and allocates v2 in Raft.
	preTok = h.barrier.EnterWrite(h.kbID)
	h.rn.mu.Lock()
	h.rn.versions[h.kbID] = append(h.rn.versions[h.kbID], types.VersionMeta{VersionID: 2, KBID: h.kbID})
	h.rn.mu.Unlock()

	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-updated"); !ok {
		t.Fatal("chunk-updated added to existing doc-1 by pre-fence writer was wrongly reclaimed")
	}
}

// TestTriColorGC_ReclaimVersionChunks_SoleVersionAndOverlap verifies:
//  1. Deleting the sole remaining version (empty liveVersions after excluding
//     exceptVersionID) still reclaims its chunks.
//  2. ReclaimVersionChunks waits for an overlapping background cycle instead of
//     silently returning nil without reclaiming.
func TestTriColorGC_ReclaimVersionChunks_SoleVersionAndOverlap(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-reclaim-sole", true, nil)

	h.seedVersion(t, 1, map[string][]string{"doc-sole": {"chunk-sole"}})

	// Simulate an overlapping background cycle holding kbID in PhaseMarking.
	ep, ok := h.barrier.BeginMark(h.kbID)
	if !ok || ep == 0 {
		t.Fatal("BeginMark failed")
	}

	reclaimDone := make(chan error, 1)
	go func() {
		reclaimDone <- h.gc.ReclaimVersionChunks(ctx, h.kbID, 1)
	}()

	// ReclaimVersionChunks must wait while the overlapping cycle is active.
	select {
	case err := <-reclaimDone:
		t.Fatalf("ReclaimVersionChunks returned early during overlapping cycle (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}

	// Release the overlapping cycle; ReclaimVersionChunks must now run and
	// reclaim chunk-sole even though liveVersions (excluding v1) is empty.
	h.barrier.EndCycle(h.kbID)

	select {
	case err := <-reclaimDone:
		if err != nil {
			t.Fatalf("ReclaimVersionChunks: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ReclaimVersionChunks did not finish after overlapping cycle ended")
	}
	if ok, _ := h.cs.Exists(ctx, h.kbID, "chunk-sole"); ok {
		t.Fatal("chunk-sole should have been reclaimed when sole version v1 was deleted")
	}
}

// TestTriColorGC_Stage3a_GetKBErrorSkipsRetention verifies that a transient
// GetKB failure skips EnforceDiskRetention rather than running with an
// incomplete protected set.
func TestTriColorGC_Stage3a_GetKBErrorSkipsRetention(t *testing.T) {
	ctx := context.Background()
	ret := &stubDiskRetention{}
	h := newTriColorHarness(t, "kb-getkb-err", true, nil)
	h.gc.cfg.IndexRetention = ret
	h.seedVersion(t, 1, map[string][]string{"doc-1": {"chunk-1"}})

	h.rn.mu.Lock()
	h.rn.getKBErr = errors.New("transient raft read error")
	h.rn.mu.Unlock()

	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if ret.calls != 0 {
		t.Fatalf("EnforceDiskRetention was called %d times despite GetKB error, want 0", ret.calls)
	}
}

type batchCountingChunkStore struct {
	*faultableGCChunkStore
	mu              sync.Mutex
	deleteBatchCall int
	batchErr        error
}

func (b *batchCountingChunkStore) DeleteBatch(ctx context.Context, kbID string, chunkIDs []string) error {
	b.mu.Lock()
	b.deleteBatchCall++
	err := b.batchErr
	b.mu.Unlock()
	if err != nil {
		return err
	}
	for _, cid := range chunkIDs {
		if err := b.faultableGCChunkStore.Delete(ctx, kbID, cid); err != nil {
			return err
		}
	}
	return nil
}

// TestTriColorGC_BatchDeleter_ReducesRPCCountAndRespectsResurrection verifies
// that when ChunkStore satisfies chunkstore.BatchDeleter:
//  1. 150 white chunks are deleted in ceil(150/64)=3 DeleteBatch calls instead
//     of 150 per-chunk Delete calls.
//  2. Chunks resurrected via MarkChunk inside a batch are skipped while the
//     remaining white chunks in the same batch are deleted.
//  3. DeleteBatch errors propagate and reset the barrier to PhaseIdle.
func TestTriColorGC_BatchDeleter_ReducesRPCCountAndRespectsResurrection(t *testing.T) {
	ctx := context.Background()
	var h *triColorHarness
	resurrectTarget := "batch-dead-042"
	hooks := &GCCycleHooks{
		OnBeforeSweepChunk: func(kbID, chunkID string) {
			if chunkID == resurrectTarget {
				h.barrier.MarkChunk(kbID, chunkID)
			}
		},
	}
	h = newTriColorHarness(t, "kb-batch-sweep", true, hooks)
	bcs := &batchCountingChunkStore{faultableGCChunkStore: h.cs}
	h.gc.cfg.ChunkStore = bcs

	h.seedVersion(t, 1, map[string][]string{"doc-live": {"chunk-live"}})
	const totalDead = 150
	for i := range totalDead {
		cid := fmt.Sprintf("batch-dead-%03d", i)
		_ = bcs.Write(ctx, h.kbID, cid, []float32{float32(i)})
		_ = h.cdm.Write(ctx, h.kbID, cid, "doc-dead")
	}

	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if stats.ResurrectedChunks != 1 || stats.ReclaimedChunks != totalDead-1 {
		t.Fatalf("stats = %+v, want ResurrectedChunks=1 ReclaimedChunks=%d", stats, totalDead-1)
	}
	if bcs.deleteBatchCall != 3 {
		t.Fatalf("DeleteBatch calls = %d, want 3 (ceil(150/64))", bcs.deleteBatchCall)
	}
	if ok, _ := bcs.Exists(ctx, h.kbID, resurrectTarget); !ok {
		t.Fatal("resurrected chunk inside batch must survive")
	}
	if ok, _ := bcs.Exists(ctx, h.kbID, "batch-dead-000"); ok {
		t.Fatal("batch-dead-000 should have been deleted")
	}
	if ok, _ := bcs.Exists(ctx, h.kbID, "chunk-live"); !ok {
		t.Fatal("chunk-live must survive")
	}

	// Error propagation path: injected DeleteBatch error resets barrier to PhaseIdle.
	_ = bcs.Write(ctx, h.kbID, "batch-err-chunk", []float32{1})
	_ = h.cdm.Write(ctx, h.kbID, "batch-err-chunk", "doc-dead-2")
	bcs.mu.Lock()
	bcs.batchErr = errors.New("injected DeleteBatch failure")
	bcs.mu.Unlock()
	if _, err := h.gc.RunCycle(ctx, h.kbID); err == nil {
		t.Fatal("expected injected DeleteBatch error")
	}
	if got := h.barrier.Phase(h.kbID); got != gcbarrier.PhaseIdle {
		t.Fatalf("barrier phase after DeleteBatch error = %v, want idle", got)
	}
	// Vector must still exist because DeleteBatch failed, and the next GC cycle
	// must retry the pending vector delete and reclaim it once vecstore recovers.
	if ok, _ := bcs.Exists(ctx, h.kbID, "batch-err-chunk"); !ok {
		t.Fatal("batch-err-chunk should still exist while DeleteBatch is failing")
	}
	bcs.mu.Lock()
	bcs.batchErr = nil
	bcs.mu.Unlock()
	retryStats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("retry RunCycle after DeleteBatch recovery: %v", err)
	}
	if retryStats.ReclaimedChunks != 1 {
		t.Fatalf("retry ReclaimedChunks = %d, want 1", retryStats.ReclaimedChunks)
	}
	if ok, _ := bcs.Exists(ctx, h.kbID, "batch-err-chunk"); ok {
		t.Fatal("batch-err-chunk must be deleted on the retry cycle")
	}
}

// TestTriColorGC_RunCycleReturnsErrCycleInProgress verifies that a synchronous
// RunCycle call returns ErrCycleInProgress instead of silently succeeding with
// epoch=0 when another cycle is already active for the same KB.
func TestTriColorGC_RunCycleReturnsErrCycleInProgress(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-busy", true, nil)

	if _, ok := h.barrier.BeginMark(h.kbID); !ok {
		t.Fatal("BeginMark failed")
	}
	defer h.barrier.EndCycle(h.kbID)

	if _, err := h.gc.RunCycle(ctx, h.kbID); !errors.Is(err, ErrCycleInProgress) {
		t.Fatalf("RunCycle while busy = %v, want ErrCycleInProgress", err)
	}
}

// TestTriColorGC_Stage3b_PrunesInvisibleMVCCDocRecords verifies end-to-end
// integration of PebbleDocStore.PruneInvisibleMVCC in Stage 3b: overwritten
// historical records and dead leading tombstones are reclaimed, live version
// reads and masking tombstones stay exact, and metrics track reclaimed records.
func TestTriColorGC_Stage3b_PrunesInvisibleMVCCDocRecords(t *testing.T) {
	ctx := context.Background()
	pds, err := docstore.NewPebbleDocStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebbleDocStore: %v", err)
	}
	defer pds.Close()

	h := newTriColorHarness(t, "kb-mvcc-gc", true, nil)
	h.gc.cfg.DocStore = pds

	// Live versions: v2 and v5.
	h.rn.mu.Lock()
	h.rn.versions[h.kbID] = []types.VersionMeta{
		{VersionID: 2, KBID: h.kbID},
		{VersionID: 5, KBID: h.kbID},
	}
	h.rn.mu.Unlock()

	// Seed MVCC history in PebbleDocStore:
	// - doc-a: v1 (invisible, pruned), v2 (live@2, kept), v5 (live@5, kept)
	// - doc-b: v1 (invisible, pruned), v2 (leading tombstone -> kept against follower backfill)
	// - doc-c: v2 (live@2, kept), v4 (tombstone masking v2 at v5 -> kept!)
	_ = pds.Write(ctx, h.kbID, "doc-a", 1, []byte("a-v1"))
	_ = pds.Write(ctx, h.kbID, "doc-a", 2, []byte("a-v2"))
	_ = pds.Write(ctx, h.kbID, "doc-a", 5, []byte("a-v5"))
	_ = pds.Write(ctx, h.kbID, "doc-b", 1, []byte("b-v1"))
	_ = pds.Write(ctx, h.kbID, "doc-b", 2, nil)
	_ = pds.Write(ctx, h.kbID, "doc-c", 2, []byte("c-v2"))
	_ = pds.Write(ctx, h.kbID, "doc-c", 4, nil)
	_ = h.vd.WriteMany(ctx, h.kbID, 2, []string{"doc-a", "doc-c"})
	_ = h.vd.WriteMany(ctx, h.kbID, 5, []string{"doc-a"})

	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if stats.ReclaimedDocRecords != 2 {
		t.Fatalf("ReclaimedDocRecords = %d, want 2 (doc-a@1, doc-b@1)", stats.ReclaimedDocRecords)
	}
	if snap := h.gc.MetricsSnapshot(); snap.ReclaimedDocRecordsTotal != 2 {
		t.Fatalf("MetricsSnapshot.ReclaimedDocRecordsTotal = %d, want 2", snap.ReclaimedDocRecordsTotal)
	}

	if got, err := pds.ReadAt(ctx, h.kbID, "doc-a", 2); err != nil || string(got) != "a-v2" {
		t.Fatalf("doc-a@2 = (%q, %v), want a-v2", got, err)
	}
	if got, err := pds.ReadAt(ctx, h.kbID, "doc-a", 5); err != nil || string(got) != "a-v5" {
		t.Fatalf("doc-a@5 = (%q, %v), want a-v5", got, err)
	}
	if got, err := pds.ReadAt(ctx, h.kbID, "doc-c", 2); err != nil || string(got) != "c-v2" {
		t.Fatalf("doc-c@2 = (%q, %v), want c-v2", got, err)
	}
	if _, err := pds.ReadAt(ctx, h.kbID, "doc-c", 5); err == nil {
		t.Fatal("doc-c@5 must remain tombstoned")
	}

	// Partial progress on failure: when PruneInvisibleMVCC succeeds and a later
	// sweep stage fails (e.g. DeleteBatch error), ReclaimedDocRecordsTotal must
	// still account for the already-committed doc pruning.
	bcs := &batchCountingChunkStore{
		faultableGCChunkStore: h.cs,
		batchErr:              errors.New("injected DeleteBatch failure after doc prune"),
	}
	h.gc.cfg.ChunkStore = bcs
	_ = pds.Write(ctx, h.kbID, "doc-a", 3, []byte("a-v3-invisible"))
	_ = bcs.Write(ctx, h.kbID, "orphan-after-prune", []float32{1})
	_ = h.cdm.Write(ctx, h.kbID, "orphan-after-prune", "doc-dead")
	if _, err := h.gc.RunCycle(ctx, h.kbID); err == nil {
		t.Fatal("expected DeleteBatch error after doc prune")
	}
	if snap := h.gc.MetricsSnapshot(); snap.ReclaimedDocRecordsTotal != 3 {
		t.Fatalf("ReclaimedDocRecordsTotal after partial failure = %d, want 3", snap.ReclaimedDocRecordsTotal)
	}
}

// TestTriColorGC_PendingVecDeleteDeferredWhenTemporarilyShadedBlack verifies
// that a pending vector delete whose chunk is temporarily shaded black (e.g.
// by a concurrent writer that fails after MarkChunk without creating a mapping)
// is deferred rather than dropped, and reclaimed on the next unshaded cycle.
func TestTriColorGC_PendingVecDeleteDeferredWhenTemporarilyShadedBlack(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-pending-defer", true, nil)
	bcs := &batchCountingChunkStore{faultableGCChunkStore: h.cs}
	h.gc.cfg.ChunkStore = bcs
	h.seedVersion(t, 1, map[string][]string{"doc-live": {"chunk-live"}})
	_ = bcs.Write(ctx, h.kbID, "chunk-pending", []float32{2})

	h.gc.addPendingVecDeletes(h.kbID, []string{"chunk-pending"})

	// Cycle 1: temporarily shade chunk-pending black during Phase 1 (simulating
	// a writer that calls MarkChunk and later fails before writing a mapping).
	h.gc.cfg.CycleHooks = &GCCycleHooks{
		OnMidMark: func(kbID string, _ uint64) {
			h.barrier.MarkChunk(kbID, "chunk-pending")
		},
	}
	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("RunCycle (shaded): %v", err)
	}
	if ok, _ := bcs.Exists(ctx, h.kbID, "chunk-pending"); !ok {
		t.Fatal("chunk-pending must not be deleted while shaded black")
	}

	// Cycle 2: no concurrent shading — deferred pending delete must now reclaim it.
	h.gc.cfg.CycleHooks = nil
	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle (deferred retry): %v", err)
	}
	if stats.ReclaimedChunks != 1 {
		t.Fatalf("deferred retry ReclaimedChunks = %d, want 1", stats.ReclaimedChunks)
	}
	if ok, _ := bcs.Exists(ctx, h.kbID, "chunk-pending"); ok {
		t.Fatal("chunk-pending must be reclaimed once no longer shaded black")
	}
}

// TestTriColorGC_SweepSkipsNonReplicaKB verifies that full-node Sweep skips
// KBs for which this storage node is not a replica (ErrNotKBReplica) without
// failing the sweep or incrementing failure metrics, while single-KB RunCycle
// still surfaces ErrNotKBReplica to the caller.
func TestTriColorGC_SweepSkipsNonReplicaKB(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-local", true, nil)
	h.seedVersion(t, 1, map[string][]string{"doc-live": {"chunk-live"}})
	_ = h.cs.Write(ctx, "kb-local", "chunk-dead", []float32{9})
	_ = h.cdm.Write(ctx, "kb-local", "chunk-dead", "doc-dead")

	h.rn.mu.Lock()
	h.rn.kbs = append(h.rn.kbs, types.KnowledgeBaseMeta{KBID: "kb-remote"})
	h.rn.mu.Unlock()

	h.gc.mutationGuard.Store(&gcMutationGuard{
		enter: func(c context.Context, kbID string) (context.Context, func(), error) {
			if kbID == "kb-remote" {
				return nil, nil, stratumerrors.ErrNotKBReplica
			}
			return c, func() {}, nil
		},
	})

	if err := h.gc.Sweep(ctx); err != nil {
		t.Fatalf("Sweep with non-replica KB failed: %v", err)
	}
	if ok, _ := h.cs.Exists(ctx, "kb-local", "chunk-dead"); ok {
		t.Fatal("local KB orphan chunk-dead should have been reclaimed by Sweep")
	}
	if snap := h.gc.MetricsSnapshot(); snap.CyclesFailedTotal != 0 {
		t.Fatalf("CyclesFailedTotal = %d, want 0 when skipping non-replica KB", snap.CyclesFailedTotal)
	}
	if _, err := h.gc.RunCycle(ctx, "kb-remote"); !errors.Is(err, stratumerrors.ErrNotKBReplica) {
		t.Fatalf("RunCycle(kb-remote) = %v, want ErrNotKBReplica", err)
	}
}
