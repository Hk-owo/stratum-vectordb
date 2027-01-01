package coordinator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"stratum/internal/chunkdoc"
	"stratum/internal/gcbarrier"
	"stratum/internal/types"
)

// gc_suite_migrated_test.go adapts battle-tested GC test matrices from peer
// open-source Go storage & runtime systems to Stratum's tri-color phased GC:
//
//   - containerd/containerd core/metadata/gc_test.go:
//       Multi-namespace (multi-KB) isolation, Deleting-version root exclusion,
//       shared content-addressed references across docs & versions, and
//       derived-resource co-existence.
//   - containerd/containerd plugins/gc/scheduler_test.go:
//       Exact deletion threshold triggering (TestDeletionThreshold) and
//       mutations arriving during collection (TestMutationDuringCollection).
//   - golang/go src/runtime/gc_test.go & mgcpacer_test.go:
//       Weak-to-strong resurrection at mark termination
//       (TestWeakToStrongMarkTermination) and pacer adaptation across sudden
//       live-set growth and shrinkage.
//   - restic/restic internal/repository/prune_test.go:
//       Systematic I/O fault-injection matrix across every store/RPC boundary
//       (TestPrunePackListError) verifying error propagation, zero live-data
//       loss, failure accounting, and PhaseIdle cleanup.

// ---------------------------------------------------------------------------
// 1. Migrated from containerd/containerd core/metadata/gc_test.go
// ---------------------------------------------------------------------------

// TestMigrated_Containerd_MultiKBIsolationAndSharedRefs mirrors containerd's
// multi-namespace TestGCRoots / TestGCRemove / TestCollectionWithReferences:
//   - Identical content-addressed chunk IDs in kb-1 and kb-2 are strictly
//     isolated: sweeping kb-1 never deletes kb-2's vector or mapping.
//   - Versions marked Deleting are excluded from Roots even if still present in
//     ListVersions.
//   - A chunk referenced by both a dead doc and a live doc survives.
//   - Orphan .vview files are swept in Stage 3a while live .vview files survive.
func TestMigrated_Containerd_MultiKBIsolationAndSharedRefs(t *testing.T) {
	ctx := context.Background()
	cdm, err := chunkdoc.NewPebbleChunkDocMapper(t.TempDir())
	if err != nil {
		t.Fatalf("chunkdoc: %v", err)
	}
	defer cdm.Close()

	barrier := gcbarrier.New()
	locks := NewKBLockSet()
	ds := newTestDocStore()
	cs := &faultableGCChunkStore{gcChunkStore: newGCChunkStore()}
	vd := newTestVersionDocList()
	rn := &syncGCRaftNode{
		kbs: []types.KnowledgeBaseMeta{
			{KBID: "kb-1", ActiveVersionID: 2},
			{KBID: "kb-2", ActiveVersionID: 1},
		},
		versions: map[string][]types.VersionMeta{
			"kb-1": {
				{VersionID: 1, KBID: "kb-1", Deleting: true}, // excluded from roots
				{VersionID: 2, KBID: "kb-1"},
			},
			"kb-2": {
				{VersionID: 1, KBID: "kb-2"},
			},
		},
	}

	vv := &stubVersionViews{versions: map[int64]bool{1: true, 2: true, 9: true}}
	gc := NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
		SweepIntervalSec: 3600,
		Locks:            locks,
		Barrier:          barrier,
		RaftNode:         rn,
		ChunkDocMapper:   cdm,
		DocStore:         ds,
		ChunkStore:       cs,
		VersionDocList:   vd,
		VersionViews:     vv,
		CheckmarkMode:    true,
	})

	// Shared content-addressed chunk ID present in BOTH kb-1 (dead) and kb-2 (live).
	const sharedCrossKBChunk = "chunk-cross-kb-shared"
	// Chunk referenced by both a dead doc (v1 Deleting) and a live doc (v2) in kb-1.
	const sharedIntraKBChunk = "chunk-intra-kb-shared"
	// Chunk referenced only by v1 (Deleting) in kb-1.
	const deadOnlyChunk = "chunk-kb1-dead-only"

	// Seed kb-1 v1 (Deleting) and v2 (Live).
	for _, cid := range []string{sharedCrossKBChunk, sharedIntraKBChunk, deadOnlyChunk} {
		_ = cs.Write(ctx, "kb-1", cid, []float32{1})
	}
	_ = cdm.WriteMany(ctx, "kb-1", "doc-v1-dead", []string{sharedCrossKBChunk, sharedIntraKBChunk, deadOnlyChunk})
	_ = cdm.WriteMany(ctx, "kb-1", "doc-v2-live", []string{sharedIntraKBChunk})
	_ = vd.WriteMany(ctx, "kb-1", 1, []string{"doc-v1-dead"})
	_ = vd.WriteMany(ctx, "kb-1", 2, []string{"doc-v2-live"})

	// Seed kb-2 v1 (Live) holding the exact same chunk ID sharedCrossKBChunk.
	_ = cs.Write(ctx, "kb-2", sharedCrossKBChunk, []float32{2})
	_ = cdm.WriteMany(ctx, "kb-2", "doc-kb2", []string{sharedCrossKBChunk})
	_ = vd.WriteMany(ctx, "kb-2", 1, []string{"doc-kb2"})

	// Sweep only kb-1.
	stats, err := gc.RunCycle(ctx, "kb-1")
	if err != nil {
		t.Fatalf("RunCycle(kb-1): %v", err)
	}
	if stats.ReclaimedChunks != 2 {
		t.Fatalf("kb-1 ReclaimedChunks = %d, want 2 (sharedCrossKBChunk + deadOnlyChunk)", stats.ReclaimedChunks)
	}
	if stats.ReclaimedDerivedFiles != 2 {
		t.Fatalf("kb-1 ReclaimedDerivedFiles = %d, want 2 (v1 Deleting + v9 orphan)", stats.ReclaimedDerivedFiles)
	}
	if keptViews, err := vv.ListVersionIDs("kb-1"); err != nil || len(keptViews) != 1 || keptViews[0] != 2 {
		t.Fatalf("kb-1 remaining version views = (%v, %v), want [2]", keptViews, err)
	}

	// kb-1 assertions: dead chunks gone, intra-KB shared chunk kept.
	if ok, _ := cs.Exists(ctx, "kb-1", deadOnlyChunk); ok {
		t.Fatal("kb-1 deadOnlyChunk must be reclaimed")
	}
	if ok, _ := cs.Exists(ctx, "kb-1", sharedCrossKBChunk); ok {
		t.Fatal("kb-1 sharedCrossKBChunk must be reclaimed")
	}
	if ok, _ := cs.Exists(ctx, "kb-1", sharedIntraKBChunk); !ok {
		t.Fatal("kb-1 sharedIntraKBChunk must survive via doc-v2-live")
	}
	// kb-2 isolation assertion: identical chunk ID in kb-2 must be untouched!
	if ok, _ := cs.Exists(ctx, "kb-2", sharedCrossKBChunk); !ok {
		t.Fatal("NAMESPACE ISOLATION VIOLATION: kb-2 sharedCrossKBChunk was deleted by kb-1 GC")
	}
	if docs, err := cdm.ListDocIDs(ctx, "kb-2", sharedCrossKBChunk); err != nil || len(docs) != 1 || docs[0] != "doc-kb2" {
		t.Fatalf("kb-2 mapping corrupted: docs=%v err=%v", docs, err)
	}
}

// ---------------------------------------------------------------------------
// 2. Migrated from containerd/containerd plugins/gc/scheduler_test.go
// ---------------------------------------------------------------------------

// TestMigrated_Containerd_DeletionThresholdExactTrigger mirrors containerd's
// TestDeletionThreshold: increments deleted version count 1..(N-1) asserting
// no trigger fires, then on the Nth deletion asserts exactly 1 trigger fires.
func TestMigrated_Containerd_DeletionThresholdExactTrigger(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := newTriColorHarness(t, "kb-del-thresh", true, nil)
	h.seedVersion(t, 1, map[string][]string{"d1": {"c1"}})
	// Baseline cycle sets lastLiveDocs = 1, CyclesTotal = 1.
	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("baseline RunCycle: %v", err)
	}

	go h.gc.Run(ctx)

	// GCDirtyVersionThreshold is 3 in newTriColorHarness.
	// Deletions 1 and 2 must NOT trigger a background cycle.
	for i := 1; i < 3; i++ {
		if triggered := h.gc.NotifyDirty(h.kbID, 1, 0); triggered {
			t.Fatalf("deletion #%d triggered unexpectedly before threshold 3", i)
		}
		if snap := h.gc.MetricsSnapshot(); snap.CyclesTotal != 1 {
			t.Fatalf("GC ran unexpectedly after %d deletions (cycles=%d)", i, snap.CyclesTotal)
		}
	}

	// 3rd deletion hits threshold -> triggers exactly 1 background cycle.
	if triggered := h.gc.NotifyDirty(h.kbID, 1, 0); !triggered {
		t.Fatal("3rd deletion must trigger background cycle")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if snap := h.gc.MetricsSnapshot(); snap.CyclesTotal == 2 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected CyclesTotal=2 after hitting deletion threshold, got %d", h.gc.MetricsSnapshot().CyclesTotal)
}

// TestMigrated_Containerd_MutationDuringCollection mirrors containerd's
// TestMutationDuringCollection: when dirty notifications arrive WHILE a GC
// cycle is actively running, the pacer records them and schedules a follow-up
// cycle after the active cycle finishes.
func TestMigrated_Containerd_MutationDuringCollection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	inMark := make(chan struct{})
	releaseMark := make(chan struct{})
	var markOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseMark) }) }
	t.Cleanup(release)

	var h *triColorHarness
	hooks := &GCCycleHooks{
		OnMidMark: func(string, uint64) {
			markOnce.Do(func() {
				close(inMark)
				<-releaseMark
			})
		},
	}
	h = newTriColorHarness(t, "kb-mut-during-gc", true, hooks)
	h.seedVersion(t, 1, map[string][]string{"d1": {"c1"}})

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		h.gc.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		release()
		<-runDone
	})

	// Trigger cycle 1 via version threshold (3).
	if !h.gc.NotifyDirty(h.kbID, 3, 0) {
		t.Fatal("initial NotifyDirty did not trigger")
	}
	select {
	case <-inMark:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cycle 1 to reach OnMidMark")
	}

	// While cycle 1 is paused in Phase 1, add a new orphan and mark KB dirty
	// again (above threshold) so a follow-up cycle is queued.
	_ = h.cs.Write(ctx, h.kbID, "c-late-orphan", []float32{1})
	_ = h.cdm.Write(ctx, h.kbID, "c-late-orphan", "d-late-dead")
	if !h.gc.NotifyDirty(h.kbID, 3, 0) {
		t.Fatal("NotifyDirty during active collection should queue follow-up cycle")
	}

	release()

	// Wait for BOTH cycle 1 and follow-up cycle 2 to complete and reclaim c-late-orphan.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if snap := h.gc.MetricsSnapshot(); snap.CyclesTotal >= 2 {
			if ok, _ := h.cs.Exists(ctx, h.kbID, "c-late-orphan"); !ok {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("follow-up cycle did not complete (cycles=%d)", h.gc.MetricsSnapshot().CyclesTotal)
}

// ---------------------------------------------------------------------------
// 3. Migrated from golang/go src/runtime/gc_test.go & mgcpacer_test.go
// ---------------------------------------------------------------------------

// TestMigrated_GoRuntime_WeakToStrongMarkTermination mirrors Go runtime's
// TestWeakToStrongMarkTermination: a large batch (256) of white chunks is
// resurrected right at the mark-termination / sweep boundary across all 256
// barrier shards. Every single resurrected chunk must survive.
func TestMigrated_GoRuntime_WeakToStrongMarkTermination(t *testing.T) {
	ctx := context.Background()
	const batch = 256

	var h *triColorHarness
	hooks := &GCCycleHooks{
		OnBeforeSweepChunk: func(kbID, chunkID string) {
			// Resurrect every white candidate right at the sweep boundary.
			h.barrier.MarkChunk(kbID, chunkID)
		},
	}
	h = newTriColorHarness(t, "kb-weak-to-strong", true, hooks)
	h.seedVersion(t, 1, map[string][]string{"doc-anchor": {"chunk-anchor"}})

	whiteIDs := make([]string, batch)
	for i := range batch {
		cid := fmt.Sprintf("weak-chunk-%03d", i)
		whiteIDs[i] = cid
		_ = h.cs.Write(ctx, h.kbID, cid, []float32{float32(i)})
		_ = h.cdm.Write(ctx, h.kbID, cid, "doc-dead")
	}

	stats, err := h.gc.RunCycle(ctx, h.kbID)
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if stats.ResurrectedChunks != batch || stats.ReclaimedChunks != 0 {
		t.Fatalf("stats = %+v, want ResurrectedChunks=%d ReclaimedChunks=0", stats, batch)
	}
	for _, cid := range whiteIDs {
		if ok, _ := h.cs.Exists(ctx, h.kbID, cid); !ok {
			t.Fatalf("resurrected chunk %s was lost at mark-termination boundary", cid)
		}
	}
}

// TestMigrated_GoRuntime_PacerStepGrowthAndShrinkage mirrors Go's
// mgcpacer_test.go step-function workload tests: verifies the pacer's dirty
// threshold adapts smoothly when lastLiveDocs grows 5 -> 50 and shrinks 50 -> 2.
func TestMigrated_GoRuntime_PacerStepGrowthAndShrinkage(t *testing.T) {
	ctx := context.Background()
	h := newTriColorHarness(t, "kb-pacer-step", true, nil)

	// Step 1: 5 live docs -> 0.2 ratio means 1 dirty doc triggers.
	docs5 := make(map[string][]string, 5)
	for i := range 5 {
		docs5[fmt.Sprintf("d5-%d", i)] = []string{fmt.Sprintf("c5-%d", i)}
	}
	h.seedVersion(t, 1, docs5)
	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("step1 RunCycle: %v", err)
	}
	if !h.gc.NotifyDirty(h.kbID, 0, 1) {
		t.Fatal("step1 (live=5): 1 dirty doc (20%) must trigger")
	}
	// Drain queue.
	<-h.gc.pacer.triggerCh
	h.gc.pacer.clearQueued(h.kbID)

	// Step 2: Sudden 10x growth to 50 live docs -> 1 dirty doc (2%) must NOT trigger;
	// 10 dirty docs (20%) MUST trigger.
	h.removeVersionMeta(1)
	docs50 := make(map[string][]string, 50)
	for i := range 50 {
		docs50[fmt.Sprintf("d50-%d", i)] = []string{fmt.Sprintf("c50-%d", i)}
	}
	h.seedVersion(t, 2, docs50)
	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("step2 RunCycle: %v", err)
	}
	if h.gc.NotifyDirty(h.kbID, 0, 9) {
		t.Fatal("step2 (live=50): 9 dirty docs (18%) must NOT trigger")
	}
	if !h.gc.NotifyDirty(h.kbID, 0, 1) { // cumulative 10/50 = 20%
		t.Fatal("step2 (live=50): 10 cumulative dirty docs (20%) must trigger")
	}
	<-h.gc.pacer.triggerCh
	h.gc.pacer.clearQueued(h.kbID)

	// Step 3: Sudden shrinkage to 2 live docs -> 1 dirty doc (50%) must trigger immediately.
	h.removeVersionMeta(2)
	h.seedVersion(t, 3, map[string][]string{"ds-0": {"cs-0"}, "ds-1": {"cs-1"}})
	if _, err := h.gc.RunCycle(ctx, h.kbID); err != nil {
		t.Fatalf("step3 RunCycle: %v", err)
	}
	if !h.gc.NotifyDirty(h.kbID, 0, 1) {
		t.Fatal("step3 (live=2): 1 dirty doc (50%) must trigger")
	}
}

// ---------------------------------------------------------------------------
// 4. Migrated from restic/restic internal/repository/prune_test.go
// ---------------------------------------------------------------------------

type faultMatrixRaft struct {
	*syncGCRaftNode
	listVersionsErr  error
	lastVersionIDErr error
}

func (r *faultMatrixRaft) ListVersions(ctx context.Context, kbID string) ([]types.VersionMeta, error) {
	if r.listVersionsErr != nil {
		return nil, r.listVersionsErr
	}
	return r.syncGCRaftNode.ListVersions(ctx, kbID)
}

func (r *faultMatrixRaft) LastVersionID(ctx context.Context, kbID string) (int64, error) {
	if r.lastVersionIDErr != nil {
		return 0, r.lastVersionIDErr
	}
	return r.syncGCRaftNode.LastVersionID(ctx, kbID)
}

type faultMatrixCDM struct {
	chunkdoc.ChunkDocMapper
	listByDocsErr    error
	listChunkIDsErr  error
	deleteMappingErr error
}

func (f *faultMatrixCDM) ListChunkIDsByDocs(ctx context.Context, kbID string, docIDs []string) ([]string, error) {
	if f.listByDocsErr != nil {
		return nil, f.listByDocsErr
	}
	return f.ChunkDocMapper.ListChunkIDsByDocs(ctx, kbID, docIDs)
}

func (f *faultMatrixCDM) ListChunkIDs(ctx context.Context, kbID string) ([]string, error) {
	if f.listChunkIDsErr != nil {
		return nil, f.listChunkIDsErr
	}
	return f.ChunkDocMapper.ListChunkIDs(ctx, kbID)
}

func (f *faultMatrixCDM) DeleteMapping(ctx context.Context, kbID, chunkID, docID string) error {
	if f.deleteMappingErr != nil {
		return f.deleteMappingErr
	}
	return f.ChunkDocMapper.DeleteMapping(ctx, kbID, chunkID, docID)
}

type faultMatrixChunkStore struct {
	*faultableGCChunkStore
	flushErr error
}

func (f *faultMatrixChunkStore) FlushWAL(ctx context.Context) error {
	if f.flushErr != nil {
		return f.flushErr
	}
	return f.faultableGCChunkStore.FlushWAL(ctx)
}

type faultMatrixVersionViews struct {
	*stubVersionViews
	listErr   error
	deleteErr error
}

func (f *faultMatrixVersionViews) ListVersionIDs(kbID string) ([]int64, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.stubVersionViews.ListVersionIDs(kbID)
}

func (f *faultMatrixVersionViews) DeleteVersion(kbID string, versionID int64) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	return f.stubVersionViews.DeleteVersion(kbID, versionID)
}

type faultMatrixRetention struct {
	err error
}

func (f *faultMatrixRetention) EnforceDiskRetention(context.Context, string, []int64) error {
	return f.err
}

// TestMigrated_Restic_ErrorInjectionMatrix mirrors restic's
// TestPrunePackListError: systematically injects faults at every I/O seam in
// Phases 0, 1, 2, 3a, 3b, 3c and asserts:
//  1. Every error is propagated to the caller.
//  2. Barrier phase ALWAYS returns to PhaseIdle (never wedges the KB).
//  3. CyclesFailedTotal increments by 1.
//  4. Live chunk data is NEVER deleted on any error path.
func TestMigrated_Restic_ErrorInjectionMatrix(t *testing.T) {
	injected := errors.New("injected I/O fault")

	cases := []struct {
		name  string
		setup func(rn *faultMatrixRaft, cdm *faultMatrixCDM, cs *faultMatrixChunkStore, vv *faultMatrixVersionViews, ret *faultMatrixRetention)
	}{
		{"phase0_ListVersions", func(rn *faultMatrixRaft, _ *faultMatrixCDM, _ *faultMatrixChunkStore, _ *faultMatrixVersionViews, _ *faultMatrixRetention) {
			rn.listVersionsErr = injected
		}},
		{"phase1_ListChunkIDsByDocs", func(_ *faultMatrixRaft, cdm *faultMatrixCDM, _ *faultMatrixChunkStore, _ *faultMatrixVersionViews, _ *faultMatrixRetention) {
			cdm.listByDocsErr = injected
		}},
		{"phase2_LastVersionID", func(rn *faultMatrixRaft, _ *faultMatrixCDM, _ *faultMatrixChunkStore, _ *faultMatrixVersionViews, _ *faultMatrixRetention) {
			rn.lastVersionIDErr = injected
		}},
		{"stage3a_VersionViewsList", func(_ *faultMatrixRaft, _ *faultMatrixCDM, _ *faultMatrixChunkStore, vv *faultMatrixVersionViews, _ *faultMatrixRetention) {
			vv.listErr = injected
		}},
		{"stage3a_VersionViewsDelete", func(_ *faultMatrixRaft, _ *faultMatrixCDM, _ *faultMatrixChunkStore, vv *faultMatrixVersionViews, _ *faultMatrixRetention) {
			vv.deleteErr = injected
		}},
		{"stage3a_EnforceDiskRetention", func(_ *faultMatrixRaft, _ *faultMatrixCDM, _ *faultMatrixChunkStore, _ *faultMatrixVersionViews, ret *faultMatrixRetention) {
			ret.err = injected
		}},
		{"stage3b_ListChunkIDs", func(_ *faultMatrixRaft, cdm *faultMatrixCDM, _ *faultMatrixChunkStore, _ *faultMatrixVersionViews, _ *faultMatrixRetention) {
			cdm.listChunkIDsErr = injected
		}},
		{"stage3b_DeleteMapping", func(_ *faultMatrixRaft, cdm *faultMatrixCDM, _ *faultMatrixChunkStore, _ *faultMatrixVersionViews, _ *faultMatrixRetention) {
			cdm.deleteMappingErr = injected
		}},
		{"stage3c_ChunkStoreDelete", func(_ *faultMatrixRaft, _ *faultMatrixCDM, cs *faultMatrixChunkStore, _ *faultMatrixVersionViews, _ *faultMatrixRetention) {
			cs.deleteErr = injected
		}},
		{"stage3c_FlushWAL", func(_ *faultMatrixRaft, _ *faultMatrixCDM, cs *faultMatrixChunkStore, _ *faultMatrixVersionViews, _ *faultMatrixRetention) {
			cs.flushErr = injected
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			base := newTriColorHarness(t, "kb-fault", false, nil)
			base.seedVersion(t, 2, map[string][]string{"doc-live": {"chunk-live"}})
			_ = base.cs.Write(ctx, base.kbID, "chunk-dead", []float32{1})
			_ = base.cdm.Write(ctx, base.kbID, "chunk-dead", "doc-dead")

			rn := &faultMatrixRaft{syncGCRaftNode: base.rn}
			cdm := &faultMatrixCDM{ChunkDocMapper: base.cdm}
			cs := &faultMatrixChunkStore{faultableGCChunkStore: base.cs}
			vv := &faultMatrixVersionViews{stubVersionViews: &stubVersionViews{versions: map[int64]bool{1: true, 2: true}}}
			ret := &faultMatrixRetention{}
			tc.setup(rn, cdm, cs, vv, ret)

			gc := NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
				SweepIntervalSec: 3600,
				Locks:            base.locks,
				Barrier:          base.barrier,
				RaftNode:         rn,
				ChunkDocMapper:   cdm,
				DocStore:         base.ds,
				ChunkStore:       cs,
				VersionDocList:   base.vd,
				VersionViews:     vv,
				IndexRetention:   ret,
			})

			if _, err := gc.RunCycle(ctx, base.kbID); err == nil {
				t.Fatalf("%s: expected injected error, got nil", tc.name)
			}
			if got := base.barrier.Phase(base.kbID); got != gcbarrier.PhaseIdle {
				t.Fatalf("%s: barrier left in phase %v, want idle", tc.name, got)
			}
			if snap := gc.MetricsSnapshot(); snap.CyclesFailedTotal != 1 {
				t.Fatalf("%s: CyclesFailedTotal = %d, want 1", tc.name, snap.CyclesFailedTotal)
			}
			if ok, _ := base.cs.Exists(ctx, base.kbID, "chunk-live"); !ok {
				t.Fatalf("%s: live chunk was deleted during fault path", tc.name)
			}
		})
	}
}
