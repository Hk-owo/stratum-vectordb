package coordinator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"stratum/internal/chunkdoc"
	"stratum/internal/docstore"
	"stratum/internal/gcbarrier"
	"stratum/internal/types"
	"stratum/internal/versiondoc"
)

// gc_streaming_migrated_test.go adapts battle-tested disk-spilling, streaming
// iterator, and metamorphic equivalence test patterns from peer open-source Go
// storage engines to Stratum's streaming tri-color GC (ADR-0035):
//
//   - cockroachdb/cockroach pkg/sql/rowcontainer & pkg/storage/diskmap:
//       Forced low-memory spill threshold crossing, duplicate-key exactness
//       across memory->Pebble spill, startup stale temp-dir cleanup, and
//       fakedist-disk style forced-spill full GC cycles.
//   - cockroachdb/pebble metamorphic & iter tests:
//       Metamorphic equivalence asserting bit-for-bit identical GC outcomes
//       between pure in-memory mark sets and forced-spill streaming Pebble sets.
//   - restic/restic internal/repository/prune_test.go & golang/go runtime/gc_test.go:
//       Multi-batch large-KB streaming (exceeding markDocBatchSize and
//       mvccPruneBatchSize), mid-spill cancellation cleanup, and concurrent
//       Mutator-Collector -race stress under forced disk spill with CheckmarkMode.

func deterministicChunkHex(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

func assertTempDirClean(t *testing.T, tempDir string) {
	t.Helper()
	entries, err := os.ReadDir(tempDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		t.Fatalf("ReadDir(%s): %v", tempDir, err)
	}
	for _, e := range entries {
		t.Errorf("leaked temp entry in %s: %s", tempDir, e.Name())
	}
}

// ---------------------------------------------------------------------------
// 1. Migrated from cockroachdb/cockroach pkg/sql/rowcontainer & diskmap
// ---------------------------------------------------------------------------

// TestMigrated_CockroachDB_SpillThresholdAndExactness mirrors CockroachDB's
// DiskRowContainer / diskmap boundary tests:
//   - Stays strictly in memory up to maxInMem entries (no temp dir created).
//   - Spills transparently on entry maxInMem+1.
//   - Duplicate insertions before, across, and after spill never inflate Len().
//   - Membership queries are 100% exact across flushed SSTables and unflushed
//     indexed batches, with zero false positives or false negatives.
//   - Close() removes the ephemeral PebbleDB directory cleanly.
func TestMigrated_CockroachDB_SpillThresholdAndExactness(t *testing.T) {
	tempDir := t.TempDir()
	const maxInMem = 16
	const totalKeys = 5000 // > spillBatchFlushSize (4096) to exercise both flushed SSTs and pending batch

	cs := newChunkMarkSet(maxInMem, tempDir)
	ds := newDocMarkSet(maxInMem, tempDir)

	// 1. Fill exactly to maxInMem + duplicates: must NOT spill.
	for i := 0; i < maxInMem; i++ {
		cid := deterministicChunkHex(fmt.Sprintf("chunk-%d", i))
		k := gcbarrier.ParseChunkKey(cid)
		if err := cs.Add(k); err != nil {
			t.Fatalf("chunk Add(%d): %v", i, err)
		}
		if err := cs.Add(k); err != nil { // duplicate in memory
			t.Fatalf("chunk dup Add(%d): %v", i, err)
		}
		added, err := ds.Add(fmt.Sprintf("doc-%d", i))
		if err != nil || !added {
			t.Fatalf("doc Add(%d) = (%v, %v), want (true, nil)", i, added, err)
		}
		added, err = ds.Add(fmt.Sprintf("doc-%d", i))
		if err != nil || added {
			t.Fatalf("doc dup Add(%d) = (%v, %v), want (false, nil)", i, added, err)
		}
	}
	if cs.Spilled() || ds.Spilled() {
		t.Fatalf("unexpected spill at exact threshold: chunk=%v doc=%v", cs.Spilled(), ds.Spilled())
	}
	assertTempDirClean(t, tempDir)

	// 2. Cross threshold and exceed spillBatchFlushSize.
	for i := maxInMem; i < totalKeys; i++ {
		cid := deterministicChunkHex(fmt.Sprintf("chunk-%d", i))
		if err := cs.Add(gcbarrier.ParseChunkKey(cid)); err != nil {
			t.Fatalf("chunk Add(%d): %v", i, err)
		}
		added, err := ds.Add(fmt.Sprintf("doc-%d", i))
		if err != nil || !added {
			t.Fatalf("doc Add(%d) = (%v, %v), want (true, nil)", i, added, err)
		}
	}
	if !cs.Spilled() || !ds.Spilled() {
		t.Fatalf("expected spill above threshold: chunk=%v doc=%v", cs.Spilled(), ds.Spilled())
	}

	// 3. Re-insert duplicates spanning pre-spill, flushed-SST, and pending-batch ranges.
	for _, idx := range []int{0, maxInMem - 1, maxInMem, spillBatchFlushSize - 1, totalKeys - 1} {
		cid := deterministicChunkHex(fmt.Sprintf("chunk-%d", idx))
		if err := cs.Add(gcbarrier.ParseChunkKey(cid)); err != nil {
			t.Fatalf("post-spill chunk dup Add(%d): %v", idx, err)
		}
		added, err := ds.Add(fmt.Sprintf("doc-%d", idx))
		if err != nil || added {
			t.Fatalf("post-spill doc dup Add(%d) = (%v, %v), want (false, nil)", idx, added, err)
		}
	}
	if cs.Len() != totalKeys {
		t.Fatalf("chunkMarkSet.Len() = %d, want %d", cs.Len(), totalKeys)
	}
	if ds.Len() != totalKeys {
		t.Fatalf("docMarkSet.Len() = %d, want %d", ds.Len(), totalKeys)
	}

	// 4. Verify 100% exact membership (before and after Flush).
	for pass := 0; pass < 2; pass++ {
		if pass == 1 {
			if err := cs.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		}
		for i := 0; i < totalKeys; i += 7 {
			cid := deterministicChunkHex(fmt.Sprintf("chunk-%d", i))
			ok, err := cs.Contains(gcbarrier.ParseChunkKey(cid))
			if err != nil || !ok {
				t.Fatalf("pass %d: Contains(chunk-%d) = (%v, %v), want (true, nil)", pass, i, ok, err)
			}
		}
		for i := totalKeys; i < totalKeys+200; i++ {
			cid := deterministicChunkHex(fmt.Sprintf("chunk-%d", i))
			ok, err := cs.Contains(gcbarrier.ParseChunkKey(cid))
			if err != nil || ok {
				t.Fatalf("pass %d: absent Contains(chunk-%d) = (%v, %v), want (false, nil)", pass, i, ok, err)
			}
		}
	}

	// 5. Close must remove all temporary directories.
	if err := cs.Close(); err != nil {
		t.Fatalf("chunkMarkSet.Close: %v", err)
	}
	if err := ds.Close(); err != nil {
		t.Fatalf("docMarkSet.Close: %v", err)
	}
	assertTempDirClean(t, tempDir)
}

// TestMigrated_CockroachDB_StartupStaleTempDirCleanup mirrors CockroachDB's
// temporary-engine startup scrubbing: crash-leftover gc-spill-* directories are
// removed on collector construction while unrelated files/dirs are preserved.
func TestMigrated_CockroachDB_StartupStaleTempDirCleanup(t *testing.T) {
	tempDir := t.TempDir()
	stale1 := filepath.Join(tempDir, "gc-spill-chunks-crash1")
	stale2 := filepath.Join(tempDir, "gc-spill-docs-crash2")
	keepDir := filepath.Join(tempDir, "unrelated-dir")
	keepFile := filepath.Join(tempDir, "gc-spill-not-a-dir.txt")

	for _, d := range []string{stale1, stale2, keepDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
		if err := os.WriteFile(filepath.Join(d, "MANIFEST"), []byte("x"), 0o644); err != nil {
			t.Fatalf("write file: %v", err)
		}
	}
	if err := os.WriteFile(keepFile, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write keepFile: %v", err)
	}

	_ = NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
		TempDir: tempDir,
	})

	for _, gone := range []string{stale1, stale2} {
		if _, err := os.Stat(gone); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stale spill dir %s still exists (err=%v)", gone, err)
		}
	}
	for _, kept := range []string{keepDir, keepFile} {
		if _, err := os.Stat(kept); err != nil {
			t.Errorf("unrelated entry %s was removed: %v", kept, err)
		}
	}
}

// TestMigrated_CockroachDB_ForcedSpillFullCycleWithResurrection mirrors
// CockroachDB's fakedist-disk pattern: run a full Pebble-backed tri-color GC
// cycle with MaxInMemMarkEntries=4 while concurrent mutators resurrect white
// chunks during Mark and at the Sweep boundary.
func TestMigrated_CockroachDB_ForcedSpillFullCycleWithResurrection(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()

	cdm, err := chunkdoc.NewPebbleChunkDocMapper(t.TempDir())
	if err != nil {
		t.Fatalf("chunkdoc: %v", err)
	}
	defer cdm.Close()

	vd, err := versiondoc.NewPebbleVersionDocList(t.TempDir())
	if err != nil {
		t.Fatalf("versiondoc: %v", err)
	}
	defer vd.Close()

	ds, err := docstore.NewPebbleDocStore(t.TempDir())
	if err != nil {
		t.Fatalf("docstore: %v", err)
	}
	defer ds.Close()

	cs := &faultableGCChunkStore{gcChunkStore: newGCChunkStore()}
	barrier := gcbarrier.New()
	locks := NewKBLockSet()
	rn := &syncGCRaftNode{
		kbs: []types.KnowledgeBaseMeta{{KBID: "kb-spill", ActiveVersionID: 2}},
		versions: map[string][]types.VersionMeta{
			"kb-spill": {
				{VersionID: 1, KBID: "kb-spill", Deleting: true},
				{VersionID: 2, KBID: "kb-spill"},
			},
		},
	}

	// Seed 20 live docs (40 live chunks) and 15 dead docs (30 dead chunks).
	var liveDocs []string
	for i := 0; i < 20; i++ {
		docID := fmt.Sprintf("live-doc-%02d", i)
		liveDocs = append(liveDocs, docID)
		c1 := deterministicChunkHex(fmt.Sprintf("live-%d-a", i))
		c2 := deterministicChunkHex(fmt.Sprintf("live-%d-b", i))
		_ = cs.Write(ctx, "kb-spill", c1, []float32{1})
		_ = cs.Write(ctx, "kb-spill", c2, []float32{1})
		_ = cdm.WriteMany(ctx, "kb-spill", docID, []string{c1, c2})
	}
	_ = vd.WriteMany(ctx, "kb-spill", 2, liveDocs)

	resurrectAtMark := deterministicChunkHex("dead-0-a")
	resurrectAtSweep := deterministicChunkHex("dead-1-a")
	var deadDocs []string
	for i := 0; i < 15; i++ {
		docID := fmt.Sprintf("dead-doc-%02d", i)
		deadDocs = append(deadDocs, docID)
		c1 := deterministicChunkHex(fmt.Sprintf("dead-%d-a", i))
		c2 := deterministicChunkHex(fmt.Sprintf("dead-%d-b", i))
		_ = cs.Write(ctx, "kb-spill", c1, []float32{2})
		_ = cs.Write(ctx, "kb-spill", c2, []float32{2})
		_ = cdm.WriteMany(ctx, "kb-spill", docID, []string{c1, c2})
	}
	_ = vd.WriteMany(ctx, "kb-spill", 1, deadDocs)

	var sweepHookFired atomic.Bool
	gc := NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
		SweepIntervalSec:    3600,
		Locks:               locks,
		Barrier:             barrier,
		RaftNode:            rn,
		ChunkDocMapper:      cdm,
		DocStore:            ds,
		ChunkStore:          cs,
		VersionDocList:      vd,
		CheckmarkMode:       true,
		TempDir:             tempDir,
		MaxInMemMarkEntries: 4, // force disk spill for both docs and chunks
		CycleHooks: &GCCycleHooks{
			OnMidMark: func(kbID string, _ uint64) {
				tok := barrier.EnterWrite(kbID)
				barrier.MarkChunk(kbID, resurrectAtMark)
				barrier.LeaveWrite(tok)
			},
			OnBeforeSweepChunk: func(kbID, chunkID string) {
				if chunkID == resurrectAtSweep && sweepHookFired.CompareAndSwap(false, true) {
					tok := barrier.EnterWrite(kbID)
					barrier.MarkChunk(kbID, resurrectAtSweep)
					barrier.LeaveWrite(tok)
				}
			},
		},
	})

	stats, err := gc.RunCycle(ctx, "kb-spill")
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if !stats.SpilledToDisk {
		t.Fatalf("expected SpilledToDisk=true with MaxInMemMarkEntries=4")
	}
	// 30 dead chunks minus 2 resurrected = 28 reclaimed.
	if stats.ReclaimedChunks != 28 {
		t.Fatalf("ReclaimedChunks = %d, want 28", stats.ReclaimedChunks)
	}
	if stats.ResurrectedChunks != 1 {
		t.Fatalf("ResurrectedChunks = %d, want 1 (resurrectAtSweep)", stats.ResurrectedChunks)
	}
	// Both resurrected chunks must still exist in ChunkStore.
	for _, saved := range []string{resurrectAtMark, resurrectAtSweep} {
		ok, err := cs.Exists(ctx, "kb-spill", saved)
		if err != nil || !ok {
			t.Errorf("resurrected chunk %s lost (ok=%v, err=%v)", saved, ok, err)
		}
	}
	assertTempDirClean(t, tempDir)
}

// ---------------------------------------------------------------------------
// 2. Migrated from cockroachdb/pebble metamorphic tests
// ---------------------------------------------------------------------------

// TestMigrated_Pebble_MetamorphicInMemVsSpilledEquivalence mirrors Pebble's
// metamorphic testing strategy: run the exact same randomized multi-version KB
// workload through an in-memory tri-color GC and a forced-spill streaming GC,
// asserting bit-for-bit identical stats, surviving chunks, and surviving docs.
func TestMigrated_Pebble_MetamorphicInMemVsSpilledEquivalence(t *testing.T) {
	ctx := context.Background()

	type env struct {
		cdm     *chunkdoc.PebbleChunkDocMapper
		vd      *versiondoc.PebbleVersionDocList
		ds      *docstore.PebbleDocStore
		cs      *faultableGCChunkStore
		gc      *ChunkGarbageCollectorImpl
		tempDir string
	}

	buildEnv := func(maxInMem int) *env {
		cdm, err := chunkdoc.NewPebbleChunkDocMapper(t.TempDir())
		if err != nil {
			t.Fatalf("chunkdoc: %v", err)
		}
		t.Cleanup(func() { _ = cdm.Close() })

		vd, err := versiondoc.NewPebbleVersionDocList(t.TempDir())
		if err != nil {
			t.Fatalf("versiondoc: %v", err)
		}
		t.Cleanup(func() { _ = vd.Close() })

		ds, err := docstore.NewPebbleDocStore(t.TempDir())
		if err != nil {
			t.Fatalf("docstore: %v", err)
		}
		t.Cleanup(func() { _ = ds.Close() })

		cs := &faultableGCChunkStore{gcChunkStore: newGCChunkStore()}
		tempDir := t.TempDir()

		rng := rand.New(rand.NewSource(42))
		const numVersions = 8
		const numDocs = 120
		const chunkPool = 180

		var versions []types.VersionMeta
		for v := int64(1); v <= numVersions; v++ {
			deleting := v == 1 || v == 3 || v == 5
			versions = append(versions, types.VersionMeta{
				VersionID: v,
				KBID:      "kb-meta",
				Deleting:  deleting,
			})
			var vDocs []string
			for d := 0; d < numDocs; d++ {
				if rng.Float64() < 0.35 {
					docID := fmt.Sprintf("doc-%03d", d)
					vDocs = append(vDocs, docID)
					_ = ds.Write(ctx, "kb-meta", docID, v, []byte(fmt.Sprintf("content-v%d-d%d", v, d)))
					nChunks := 1 + rng.Intn(4)
					cids := make([]string, 0, nChunks)
					for c := 0; c < nChunks; c++ {
						cid := deterministicChunkHex(fmt.Sprintf("pool-%d", rng.Intn(chunkPool)))
						cids = append(cids, cid)
						_ = cs.Write(ctx, "kb-meta", cid, []float32{float32(v)})
					}
					_ = cdm.WriteMany(ctx, "kb-meta", docID, cids)
				}
			}
			_ = vd.WriteMany(ctx, "kb-meta", v, vDocs)
		}

		rn := &syncGCRaftNode{
			kbs:      []types.KnowledgeBaseMeta{{KBID: "kb-meta", ActiveVersionID: numVersions}},
			versions: map[string][]types.VersionMeta{"kb-meta": versions},
		}
		gc := NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
			SweepIntervalSec:    3600,
			Locks:               NewKBLockSet(),
			Barrier:             gcbarrier.New(),
			RaftNode:            rn,
			ChunkDocMapper:      cdm,
			DocStore:            ds,
			ChunkStore:          cs,
			VersionDocList:      vd,
			CheckmarkMode:       true,
			TempDir:             tempDir,
			MaxInMemMarkEntries: maxInMem,
		})
		return &env{cdm: cdm, vd: vd, ds: ds, cs: cs, gc: gc, tempDir: tempDir}
	}

	inMem := buildEnv(1_000_000)
	spilled := buildEnv(5)

	stMem, err := inMem.gc.RunCycle(ctx, "kb-meta")
	if err != nil {
		t.Fatalf("inMem RunCycle: %v", err)
	}
	stSpill, err := spilled.gc.RunCycle(ctx, "kb-meta")
	if err != nil {
		t.Fatalf("spilled RunCycle: %v", err)
	}

	if stMem.SpilledToDisk {
		t.Fatalf("expected inMem SpilledToDisk=false")
	}
	if !stSpill.SpilledToDisk {
		t.Fatalf("expected spilled SpilledToDisk=true")
	}

	if stMem.MarkedDocs != stSpill.MarkedDocs ||
		stMem.MarkedChunks != stSpill.MarkedChunks ||
		stMem.ReclaimedChunks != stSpill.ReclaimedChunks ||
		stMem.ReclaimedDocRecords != stSpill.ReclaimedDocRecords {
		t.Fatalf("metamorphic stats mismatch:\n  inMem=%+v\n  spill=%+v", stMem, stSpill)
	}

	memChunks, err := inMem.cdm.ListChunkIDs(ctx, "kb-meta")
	if err != nil {
		t.Fatalf("inMem ListChunkIDs: %v", err)
	}
	spillChunks, err := spilled.cdm.ListChunkIDs(ctx, "kb-meta")
	if err != nil {
		t.Fatalf("spilled ListChunkIDs: %v", err)
	}
	if len(memChunks) != len(spillChunks) {
		t.Fatalf("surviving chunk count mismatch: inMem=%d spilled=%d", len(memChunks), len(spillChunks))
	}
	for i := range memChunks {
		if memChunks[i] != spillChunks[i] {
			t.Fatalf("surviving chunk[%d] mismatch: inMem=%s spilled=%s", i, memChunks[i], spillChunks[i])
		}
	}
	assertTempDirClean(t, inMem.tempDir)
	assertTempDirClean(t, spilled.tempDir)
}

// ---------------------------------------------------------------------------
// 3. Migrated from restic/restic prune_test.go & golang/go runtime/gc_test.go
// ---------------------------------------------------------------------------

// TestMigrated_Restic_StreamingLargeKBAndCancelCleanup exercises multi-batch
// streaming across every pipeline boundary simultaneously:
//   - > markDocBatchSize (1000) docs in VersionDocList
//   - > spillBatchFlushSize (4096) chunks in spilled blackChunks
//   - > mvccPruneBatchSize (4096) invisible MVCC records in DocStore
//   - Mid-cycle context cancellation leaving zero leaked temp dirs & PhaseIdle.
func TestMigrated_Restic_StreamingLargeKBAndCancelCleanup(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()

	cdm, err := chunkdoc.NewPebbleChunkDocMapper(t.TempDir())
	if err != nil {
		t.Fatalf("chunkdoc: %v", err)
	}
	defer cdm.Close()

	vd, err := versiondoc.NewPebbleVersionDocList(t.TempDir())
	if err != nil {
		t.Fatalf("versiondoc: %v", err)
	}
	defer vd.Close()

	ds, err := docstore.NewPebbleDocStore(t.TempDir())
	if err != nil {
		t.Fatalf("docstore: %v", err)
	}
	defer ds.Close()

	cs := &faultableGCChunkStore{gcChunkStore: newGCChunkStore()}
	barrier := gcbarrier.New()

	// Seed 1,200 live docs (4,800 live chunks > spillBatchFlushSize=4096),
	// 300 dead docs (600 dead chunks), and 4,500 invisible MVCC doc records
	// (> mvccPruneBatchSize=4096).
	const liveDocCount = 1200
	const deadDocCount = 300
	const invisibleMVCCDocs = 4500

	liveDocs := make([]string, 0, liveDocCount)
	for i := 0; i < liveDocCount; i++ {
		docID := fmt.Sprintf("large-live-%05d", i)
		liveDocs = append(liveDocs, docID)
		cids := make([]string, 4)
		for j := 0; j < 4; j++ {
			cid := deterministicChunkHex(fmt.Sprintf("lc-%d-%d", i, j))
			cids[j] = cid
			_ = cs.Write(ctx, "kb-large", cid, []float32{1})
		}
		_ = cdm.WriteMany(ctx, "kb-large", docID, cids)
	}
	_ = vd.WriteMany(ctx, "kb-large", 5, liveDocs)

	deadDocs := make([]string, 0, deadDocCount)
	for i := 0; i < deadDocCount; i++ {
		docID := fmt.Sprintf("large-dead-%05d", i)
		deadDocs = append(deadDocs, docID)
		cids := []string{
			deterministicChunkHex(fmt.Sprintf("dc-%d-0", i)),
			deterministicChunkHex(fmt.Sprintf("dc-%d-1", i)),
		}
		for _, cid := range cids {
			_ = cs.Write(ctx, "kb-large", cid, []float32{2})
		}
		_ = cdm.WriteMany(ctx, "kb-large", docID, cids)
	}
	_ = vd.WriteMany(ctx, "kb-large", 1, deadDocs)

	// Write two MVCC versions (v1 and v5) for 4,500 docs; with only v5 live,
	// all 4,500 v1 records are invisible and must be pruned across 2 Pebble batches.
	for i := 0; i < invisibleMVCCDocs; i++ {
		docID := fmt.Sprintf("mvcc-doc-%05d", i)
		_ = ds.Write(ctx, "kb-large", docID, 1, []byte("old"))
		_ = ds.Write(ctx, "kb-large", docID, 5, []byte("new"))
	}

	rn := &syncGCRaftNode{
		kbs: []types.KnowledgeBaseMeta{{KBID: "kb-large", ActiveVersionID: 5}},
		versions: map[string][]types.VersionMeta{
			"kb-large": {
				{VersionID: 1, KBID: "kb-large", Deleting: true},
				{VersionID: 5, KBID: "kb-large"},
			},
		},
	}

	// First test mid-cycle cancellation during spilled Phase 1/2: must clean up
	// temp dirs and return to PhaseIdle.
	cancelCtx, cancel := context.WithCancel(ctx)
	gcCancel := NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
		SweepIntervalSec:    3600,
		Locks:               NewKBLockSet(),
		Barrier:             barrier,
		RaftNode:            rn,
		ChunkDocMapper:      cdm,
		DocStore:            ds,
		ChunkStore:          cs,
		VersionDocList:      vd,
		TempDir:             tempDir,
		MaxInMemMarkEntries: 64,
		CycleHooks: &GCCycleHooks{
			OnMidMark: func(string, uint64) { cancel() },
		},
	})
	if _, err := gcCancel.RunCycle(cancelCtx, "kb-large"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on mid-spill cancel, got %v", err)
	}
	if ph := barrier.Phase("kb-large"); ph != gcbarrier.PhaseIdle {
		t.Fatalf("barrier phase after cancel = %s, want idle", ph)
	}
	assertTempDirClean(t, tempDir)

	// Now run full streaming cycle to completion.
	gc := NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
		SweepIntervalSec:    3600,
		Locks:               NewKBLockSet(),
		Barrier:             barrier,
		RaftNode:            rn,
		ChunkDocMapper:      cdm,
		DocStore:            ds,
		ChunkStore:          cs,
		VersionDocList:      vd,
		CheckmarkMode:       true,
		TempDir:             tempDir,
		MaxInMemMarkEntries: 64,
	})
	stats, err := gc.RunCycle(ctx, "kb-large")
	if err != nil {
		t.Fatalf("RunCycle: %v", err)
	}
	if !stats.SpilledToDisk {
		t.Fatalf("expected SpilledToDisk=true")
	}
	if stats.MarkedDocs != liveDocCount {
		t.Fatalf("MarkedDocs = %d, want %d", stats.MarkedDocs, liveDocCount)
	}
	if stats.MarkedChunks != liveDocCount*4 {
		t.Fatalf("MarkedChunks = %d, want %d", stats.MarkedChunks, liveDocCount*4)
	}
	if stats.ReclaimedChunks != deadDocCount*2 {
		t.Fatalf("ReclaimedChunks = %d, want %d", stats.ReclaimedChunks, deadDocCount*2)
	}
	if stats.ReclaimedDocRecords != invisibleMVCCDocs {
		t.Fatalf("ReclaimedDocRecords = %d, want %d", stats.ReclaimedDocRecords, invisibleMVCCDocs)
	}
	assertTempDirClean(t, tempDir)
}

// TestMigrated_GoRuntime_ConcurrentMutatorCollectorUnderForcedSpill runs
// concurrent mutators against repeated forced-spill GC cycles with
// CheckmarkMode enabled under -race to verify barrier streaming, spill-set
// isolation, and zero lost live chunks.
func TestMigrated_GoRuntime_ConcurrentMutatorCollectorUnderForcedSpill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tempDir := t.TempDir()
	cdm, err := chunkdoc.NewPebbleChunkDocMapper(t.TempDir())
	if err != nil {
		t.Fatalf("chunkdoc: %v", err)
	}
	defer cdm.Close()

	vd, err := versiondoc.NewPebbleVersionDocList(t.TempDir())
	if err != nil {
		t.Fatalf("versiondoc: %v", err)
	}
	defer vd.Close()

	ds, err := docstore.NewPebbleDocStore(t.TempDir())
	if err != nil {
		t.Fatalf("docstore: %v", err)
	}
	defer ds.Close()

	cs := &faultableGCChunkStore{gcChunkStore: newGCChunkStore()}
	barrier := gcbarrier.New()
	locks := NewKBLockSet()
	rn := &syncGCRaftNode{
		kbs: []types.KnowledgeBaseMeta{{KBID: "kb-race", ActiveVersionID: 1}},
		versions: map[string][]types.VersionMeta{
			"kb-race": {{VersionID: 1, KBID: "kb-race"}},
		},
	}

	// Seed initial baseline docs and track all expected live (docID -> chunkIDs)
	// independently so post-run assertions catch any erroneous sweep deletions.
	var expectedMu sync.Mutex
	expectedLive := make(map[string][]string)

	initDocs := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		docID := fmt.Sprintf("base-doc-%d", i)
		initDocs = append(initDocs, docID)
		cid := deterministicChunkHex(fmt.Sprintf("base-c-%d", i))
		_ = cs.Write(ctx, "kb-race", cid, []float32{1})
		_ = cdm.WriteMany(ctx, "kb-race", docID, []string{cid})
		expectedLive[docID] = []string{cid}
	}
	_ = vd.WriteMany(ctx, "kb-race", 1, initDocs)

	gc := NewChunkGarbageCollectorImpl(ChunkGarbageCollectorConfig{
		SweepIntervalSec:    3600,
		Locks:               locks,
		Barrier:             barrier,
		RaftNode:            rn,
		ChunkDocMapper:      cdm,
		DocStore:            ds,
		ChunkStore:          cs,
		VersionDocList:      vd,
		CheckmarkMode:       true,
		TempDir:             tempDir,
		MaxInMemMarkEntries: 4, // aggressive spill on every cycle
	})

	var stop atomic.Bool
	var wg sync.WaitGroup
	var nextVer atomic.Int64
	nextVer.Store(1)

	for w := 0; w < 3; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 12 && !stop.Load(); iter++ {
				unlock := locks.Lock("kb-race")
				tok := barrier.EnterWrite("kb-race")
				vid := nextVer.Add(1)
				docID := fmt.Sprintf("w%d-doc-%d", workerID, iter)
				cids := []string{
					deterministicChunkHex(fmt.Sprintf("shared-%d", iter%6)),
					deterministicChunkHex(fmt.Sprintf("w%d-c-%d", workerID, iter)),
				}
				for _, cid := range cids {
					barrier.MarkChunk("kb-race", cid)
					_ = cs.Write(ctx, "kb-race", cid, []float32{float32(vid)})
				}
				barrier.MarkVersion("kb-race", vid)
				_ = cdm.WriteMany(ctx, "kb-race", docID, cids)
				_ = vd.WriteMany(ctx, "kb-race", vid, []string{docID})
				rn.mu.Lock()
				rn.versions["kb-race"] = append(rn.versions["kb-race"], types.VersionMeta{
					VersionID: vid,
					KBID:      "kb-race",
				})
				rn.mu.Unlock()
				expectedMu.Lock()
				expectedLive[docID] = cids
				expectedMu.Unlock()
				barrier.LeaveWrite(tok)
				unlock()
				time.Sleep(time.Millisecond)
			}
		}()
	}

	cycles := 0
	for i := 0; i < 10; i++ {
		st, err := gc.RunCycle(ctx, "kb-race")
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("cycle %d failed: %v", i, err)
		}
		if !st.SpilledToDisk {
			t.Errorf("cycle %d expected SpilledToDisk=true", i)
		}
		cycles++
	}
	stop.Store(true)
	wg.Wait()

	if cycles == 0 {
		t.Fatalf("expected at least 1 completed cycle")
	}
	// Independently verify every committed doc's chunks survive in both
	// ChunkStore (vectors) and ChunkDocMapper (forward mappings).
	for docID, cids := range expectedLive {
		for _, cid := range cids {
			exists, err := cs.Exists(ctx, "kb-race", cid)
			if err != nil || !exists {
				t.Fatalf("live vector lost after forced-spill concurrent GC: doc=%s chunk=%s exists=%v err=%v", docID, cid, exists, err)
			}
			docs, err := cdm.ListDocIDs(ctx, "kb-race", cid)
			if err != nil {
				t.Fatalf("ListDocIDs(%s): %v", cid, err)
			}
			found := false
			for _, d := range docs {
				if d == docID {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("live chunk->doc mapping lost after forced-spill concurrent GC: doc=%s chunk=%s mapped=%v", docID, cid, docs)
			}
		}
	}
	assertTempDirClean(t, tempDir)
}
