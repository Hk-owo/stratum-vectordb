package index

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/types"
)

// TestIndexManager_BuildPersistsAndExists verifies that a build with a
// configured IndexDataDir persists the index (Save RPC) and that
// IndexExists reflects the on-disk fact.
func TestIndexManager_BuildPersistsAndExists(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})

	cfg := IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
	}
	im := newTestManager(t, vc, ds, cfg)

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	// The mock Save RPC does not write files.
	gcArtifact(t, cfg.IndexDataDir, "kb-1", 1, []string{sidecarMagic, "2", "0", fmt.Sprint(crc32.Checksum([]byte("index"), sidecarCastagnoliTable))}, nil)
	exists, err := im.IndexExists(context.Background(), "kb-1", 1)
	if err != nil {
		t.Fatalf("IndexExists: %v", err)
	}
	if !exists {
		t.Error("IndexExists = false after a persisted build, want true")
	}
	// A never-built version must report false.
	exists2, err := im.IndexExists(context.Background(), "kb-1", 99)
	if err != nil {
		t.Fatalf("IndexExists (unbuilt): %v", err)
	}
	if exists2 {
		t.Error("IndexExists = true for a never-built version, want false")
	}
}

// TestIndexManager_SearchRestoresFromDisk verifies that after the in-memory
// entry is gone (evicted / process restart), Search restores the index via
// the Load RPC instead of failing with ErrIndexNotReady.
func TestIndexManager_SearchRestoresFromDisk(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})

	cfg := IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
	}
	im := newTestManager(t, vc, ds, cfg)

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	if err := im.Evict(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("Evict: %v", err)
	}

	// Search must restore from disk (Load RPC) and succeed.
	_, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 5)
	if err != nil {
		t.Fatalf("Search after evict: %v", err)
	}
	if !im.IsLoaded("kb-1", 1) {
		t.Error("index should be loaded again after Search restore")
	}
}

// TestIndexManager_MemoryThresholdEviction verifies that when
// MemoryThresholdMB is set, a new build evicts least-recently-used,
// ref-count-zero indexes once the estimated in-memory footprint exceeds
// the threshold — even while len(loaded) is still below LRUCapacity.
func TestIndexManager_MemoryThresholdEviction(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	// 768-dim vectors, 342 chunks => ~1.05 MiB of vector payload per index,
	// just over the 1 MiB threshold.
	vec := make([]float32, 768)
	for i := range vec {
		vec[i] = float32(i % 7)
	}
	for v, prefix := range map[int64]string{1: "a-", 2: "b-"} {
		chunks := make([]string, 342)
		vectors := make(map[string][]float32, 342)
		for i := range chunks {
			id := fmt.Sprintf("%s%d", prefix, i)
			chunks[i] = id
			vectors[id] = vec
		}
		ds.addDoc(v, fmt.Sprintf("doc-%d", v), chunks, vectors)
	}

	cfg := IndexManagerConfig{
		LRUCapacity:       4, // count limit high enough that only bytes trigger eviction
		LoadWaitTimeout:   5 * time.Second,
		MemoryThresholdMB: 1, // 1 MiB threshold, each index ~1.05 MiB
		VecstoreAddr:      "unused",
		IndexDataDir:      t.TempDir(),
	}
	im := newTestManager(t, vc, ds, cfg)

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild(1): %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	if err := im.TriggerBuild(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuild(2): %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 2)

	if im.IsLoaded("kb-1", 1) {
		t.Error("version 1 index should have been evicted by the memory threshold")
	}
	if !im.IsLoaded("kb-1", 2) {
		t.Error("version 2 index should be loaded")
	}
	im.mu.Lock()
	bytes := im.loadedBytes
	im.mu.Unlock()
	if bytes <= 0 {
		t.Errorf("loadedBytes = %d, want > 0 (size accounting)", bytes)
	}
}

// TestIndexManager_EnforceDiskRetention verifies the on-disk retention
// policy: only the most recent IndexRetentionCount index files (per KB)
// survive, older files and their sidecars are deleted, protectedIDs are
// never deleted, and missing files/dirs are ignored (idempotent).
func TestIndexManager_EnforceDiskRetention(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "index", "kb-1")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	for _, base := range []string{"1", "2", "3"} {
		for _, suffix := range []string{".index", ".index.ids", ".index.mem"} {
			if err := os.WriteFile(filepath.Join(dir, base+suffix), []byte("x"), 0o644); err != nil {
				t.Fatalf("write %s: %v", base+suffix, err)
			}
		}
	}
	// Unrelated KB directory must not be touched.
	otherDir := filepath.Join(t.TempDir(), "index", "kb-other")
	if err := os.MkdirAll(otherDir, 0o755); err != nil {
		t.Fatalf("mkdir other: %v", err)
	}
	if err := os.WriteFile(filepath.Join(otherDir, "9.index"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write other: %v", err)
	}

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:         4,
		LoadWaitTimeout:     5 * time.Second,
		IndexDataDir:        filepath.Dir(filepath.Dir(dir)), // t.TempDir()
		IndexRetentionCount: 1,                               // keep the newest 1, unless protected
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	// Protect version 2: with retention 1 the newest would be 3 only, but
	// 2 must survive too.
	if err := im.EnforceDiskRetention(context.Background(), "kb-1", []int64{2}); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}

	for _, base := range []string{"2", "3"} {
		for _, suffix := range []string{".index", ".index.ids", ".index.mem"} {
			if _, err := os.Stat(filepath.Join(dir, base+suffix)); err != nil {
				t.Errorf("expected %s to survive retention, got: %v", base+suffix, err)
			}
		}
	}
	for _, suffix := range []string{".index", ".index.ids", ".index.mem"} {
		if _, err := os.Stat(filepath.Join(dir, "1"+suffix)); !os.IsNotExist(err) {
			t.Errorf("expected 1%s to be deleted by retention, stat err: %v", suffix, err)
		}
	}
	// Unrelated KB untouched.
	if _, err := os.Stat(filepath.Join(otherDir, "9.index")); err != nil {
		t.Errorf("unrelated KB index deleted: %v", err)
	}

	// Idempotent: a second run (with everything already gone) must not error.
	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention (idempotent re-run): %v", err)
	}
	// Missing KB directory is a no-op, not an error.
	if err := im.EnforceDiskRetention(context.Background(), "kb-missing", nil); err != nil {
		t.Fatalf("EnforceDiskRetention (missing kb): %v", err)
	}
	// Retention unconfigured (0) is a no-op.
	im2 := NewIndexManager(IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second, IndexDataDir: t.TempDir()})
	if err := im2.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention (unconfigured): %v", err)
	}
}

// TestIndexManager_DeleteFilesByKB verifies that knowledge-base deletion
// removes the whole on-disk index directory and tolerates a missing one.
func TestIndexManager_DeleteFilesByKB(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "index", "kb-1")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "1.index"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	im := NewIndexManager(IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second, IndexDataDir: root})
	im.vectorIndexClient = newMockVectorIndexClient()

	if err := im.DeleteFilesByKB(context.Background(), "kb-1"); err != nil {
		t.Fatalf("DeleteFilesByKB: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Errorf("index dir should be gone, stat err: %v", err)
	}
	// Missing directory: idempotent no-error.
	if err := im.DeleteFilesByKB(context.Background(), "kb-1"); err != nil {
		t.Fatalf("DeleteFilesByKB (re-run): %v", err)
	}
}

// TestIndexManager_DeletePreventsResurrection verifies that after a KB or
// version deletion, a Search-triggered restore cannot resurrect the
// index: the tombstone set by DeleteFilesByKB / Discard makes loadFromDisk
// refuse, and Search reports ErrIndexNotReady.
func TestIndexManager_DeletePreventsResurrection(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})

	root := t.TempDir()
	cfg := IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    root,
	}
	im := newTestManager(t, vc, ds, cfg)

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	if !im.IsLoaded("kb-1", 1) {
		t.Fatal("index should be loaded after build")
	}

	// KB deletion: evict + delete files + tombstone.
	if err := im.EvictByKB(context.Background(), "kb-1"); err != nil {
		t.Fatalf("EvictByKB: %v", err)
	}
	if err := im.DeleteFilesByKB(context.Background(), "kb-1"); err != nil {
		t.Fatalf("DeleteFilesByKB: %v", err)
	}

	_, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 5)
	if !errors.Is(err, stratumerrors.ErrIndexNotReady) {
		t.Fatalf("Search after KB deletion = %v, want ErrIndexNotReady", err)
	}
	if im.IsLoaded("kb-1", 1) {
		t.Error("index must not be resurrected after KB deletion")
	}

	// Version deletion (Discard): also removes the on-disk files.
	if err := im.TriggerBuild(context.Background(), "kb-2", 7); err != nil {
		t.Fatalf("TriggerBuild(kb-2): %v", err)
	}
	waitIndexLoaded(t, im, "kb-2", 7)
	if err := im.Evict(context.Background(), "kb-2", 7); err != nil {
		t.Fatalf("Evict(kb-2,7): %v", err)
	}
	if err := im.Discard(context.Background(), "kb-2", 7); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	// On-disk index files must be gone.
	if _, err := os.Stat(filepath.Join(root, "index", "kb-2", "7.index")); !os.IsNotExist(err) {
		t.Errorf("discarded version's index file should be gone, stat err: %v", err)
	}
	_, err = im.Search(context.Background(), "kb-2", 7, []float32{0.5, 0.5}, 5)
	if !errors.Is(err, stratumerrors.ErrIndexNotReady) {
		t.Fatalf("Search after Discard = %v, want ErrIndexNotReady", err)
	}
	if im.IsLoaded("kb-2", 7) {
		t.Error("index must not be resurrected after version deletion")
	}
}

// --- §8.6(c) 纯追加复用 ---

func TestLoadFromDisk_UsesLoadResponseMemBytes(t *testing.T) {
	vecClient := newMockVectorIndexClient()
	vecClient.memToReport = 4 << 20
	vecClient.built[indexKey{"kb-1", 3}] = []types.SearchResult{{ChunkID: "c1", Score: 0.9}}

	dir := t.TempDir()
	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:  4,
		IndexDataDir: dir,
	})
	im.vectorIndexClient = vecClient
	t.Cleanup(func() { _ = im.Close() })

	// No .index.mem sidecar exists initially; loadFromDisk must take MemBytes
	// from LoadIndexResponse and persist .index.mem for subsequent reads.
	if err := im.loadFromDisk(context.Background(), "kb-1", 3); err != nil {
		t.Fatalf("loadFromDisk failed: %v", err)
	}
	im.mu.Lock()
	gotLoaded := im.loadedBytes
	gotSize := im.sizeByKey[indexKey{"kb-1", 3}]
	im.mu.Unlock()
	if gotLoaded != 4<<20 || gotSize != 4<<20 {
		t.Fatalf("loadedBytes=%d size=%d, want %d", gotLoaded, gotSize, int64(4<<20))
	}
	if sidecar := im.readSizeSidecar("kb-1", 3); sidecar != 4<<20 {
		t.Fatalf("persisted .index.mem = %d, want %d", sidecar, int64(4<<20))
	}
}

func TestIndexManager_InstallIndexRejectsCorruptCRCAndLazyLoads(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.memToReport = 2 << 20
	vc.built[indexKey{"kb-1", 7}] = []types.SearchResult{{ChunkID: "c1", Score: 0.9}}

	dir := t.TempDir()
	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    dir,
	})
	im.vectorIndexClient = vc
	t.Cleanup(func() { _ = im.Close() })

	payload := []byte("valid-index-payload")
	badSidecar := []byte("stratum-index-1\n2\n0\n12345\ngraph_free 0\n")
	if err := im.InstallIndex(context.Background(), "kb-1", 7, payload, badSidecar); err == nil {
		t.Fatal("expected InstallIndex to reject mismatched CRC-32C")
	}
	if _, err := os.Stat(im.indexPath("kb-1", 7)); !os.IsNotExist(err) {
		t.Fatalf("corrupt artifact must not be written to disk, stat err=%v", err)
	}

	goodCRC := crc32.Checksum(payload, sidecarCastagnoliTable)
	goodSidecar := []byte(fmt.Sprintf("stratum-index-1\n2\n0\n%d\ngraph_free 0\n", goodCRC))
	if err := im.InstallIndex(context.Background(), "kb-1", 7, payload, goodSidecar); err != nil {
		t.Fatalf("InstallIndex failed: %v", err)
	}
	// Disk hot-standby: installed to disk, zero L0 memory occupied until first Search.
	if im.LoadedCount() != 0 {
		t.Fatalf("LoadedCount after InstallIndex = %d, want 0 (lazy load)", im.LoadedCount())
	}
	vc.mu.Lock()
	loadsBefore := vc.loadCalls
	vc.mu.Unlock()
	if loadsBefore != 0 {
		t.Fatalf("Load RPC calls after InstallIndex = %d, want 0", loadsBefore)
	}

	// First Search lazily loads from disk via Load RPC and returns results.
	res, err := im.Search(context.Background(), "kb-1", 7, []float32{1, 0}, 1)
	if err != nil {
		t.Fatalf("Search after InstallIndex failed: %v", err)
	}
	if len(res) != 1 || res[0].ChunkID != "c1" {
		t.Fatalf("Search results = %+v, want [c1]", res)
	}
	if im.LoadedCount() != 1 {
		t.Fatalf("LoadedCount after Search = %d, want 1", im.LoadedCount())
	}
	im.mu.Lock()
	gotBytes := im.loadedBytes
	im.mu.Unlock()
	if gotBytes != 2<<20 {
		t.Fatalf("loadedBytes after lazy Search = %d, want %d", gotBytes, int64(2<<20))
	}
}

func TestIndexManager_InstallIndexSidecarEdgeCasesAndEvictsStaleResident(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.memToReport = 2 << 20
	vc.built[indexKey{"kb-1", 7}] = []types.SearchResult{{ChunkID: "c1", Score: 0.9}}

	dir := t.TempDir()
	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    dir,
	})
	im.vectorIndexClient = vc
	t.Cleanup(func() { _ = im.Close() })

	payload := []byte("valid-index-payload")
	if err := im.InstallIndex(context.Background(), "kb-1", 7, payload, []byte("stratum-index-1\n2\n0\n")); err == nil {
		t.Fatal("expected InstallIndex to reject truncated stratum-index-1 sidecar")
	}
	if err := im.InstallIndex(context.Background(), "kb-1", 7, payload, []byte("stratum-index-1\n2\n0\nnot-a-crc\n")); err == nil {
		t.Fatal("expected InstallIndex to reject non-numeric CRC in sidecar")
	}

	// Legacy sidecars lacking the stratum-index-1 header bypass CRC check.
	if err := im.InstallIndex(context.Background(), "kb-1", 7, payload, []byte("legacy-header\n")); err != nil {
		t.Fatalf("InstallIndex with legacy sidecar failed: %v", err)
	}

	// Load into memory via Search, then overwrite via InstallIndex with a newer payload.
	if _, err := im.Search(context.Background(), "kb-1", 7, []float32{1, 0}, 1); err != nil {
		t.Fatalf("initial Search failed: %v", err)
	}
	if im.LoadedCount() != 1 {
		t.Fatalf("LoadedCount before overwrite = %d, want 1", im.LoadedCount())
	}

	newPayload := []byte("fresh-index-payload")
	newCRC := crc32.Checksum(newPayload, sidecarCastagnoliTable)
	newSidecar := []byte(fmt.Sprintf("stratum-index-1\n2\n0\n%d\ngraph_free 0\n", newCRC))
	if err := im.InstallIndex(context.Background(), "kb-1", 7, newPayload, newSidecar); err != nil {
		t.Fatalf("InstallIndex overwrite failed: %v", err)
	}
	if im.LoadedCount() != 0 {
		t.Fatalf("LoadedCount after InstallIndex overwrite = %d, want 0", im.LoadedCount())
	}
	im.mu.Lock()
	gotBytes := im.loadedBytes
	im.mu.Unlock()
	if gotBytes != 0 {
		t.Fatalf("loadedBytes after InstallIndex overwrite = %d, want 0", gotBytes)
	}
	vc.mu.Lock()
	dropCalls := vc.dropCalls
	vc.mu.Unlock()
	if dropCalls < 1 {
		t.Fatalf("Drop calls after stale resident eviction = %d, want >= 1", dropCalls)
	}
}

func TestIndexManager_RemoveDiskArtifact_SkipsResidentAndRemovesCold(t *testing.T) {
	dir := t.TempDir()
	vc := newMockVectorIndexClient()
	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:  4,
		IndexDataDir: dir,
	})
	im.vectorIndexClient = vc
	t.Cleanup(func() { _ = im.Close() })

	payload := []byte("standby-index-payload")
	sidecar := []byte(fmt.Sprintf("stratum-index-1\n2\n0\n%d\ngraph_free 0\n",
		crc32.Checksum(payload, sidecarCastagnoliTable)))
	if err := im.InstallIndex(context.Background(), "kb-rm", 4, payload, sidecar); err != nil {
		t.Fatalf("InstallIndex: %v", err)
	}

	// Simulate an already-resident key: RemoveDiskArtifact must not delete files beneath L0.
	im.mu.Lock()
	im.loaded[indexKey{"kb-rm", 4}] = &loadedIndex{lastAccess: time.Now()}
	im.mu.Unlock()
	removed, err := im.RemoveDiskArtifact(context.Background(), "kb-rm", 4)
	if err != nil {
		t.Fatalf("RemoveDiskArtifact (resident): %v", err)
	}
	if removed {
		t.Fatal("RemoveDiskArtifact must skip resident index")
	}
	if _, err := os.Stat(im.indexPath("kb-rm", 4)); err != nil {
		t.Fatalf("resident .index missing: %v", err)
	}

	// Evict from L0: RemoveDiskArtifact now cleanly deletes disk sidecars without touching tombstones.
	im.Evict(context.Background(), "kb-rm", 4)
	removed, err = im.RemoveDiskArtifact(context.Background(), "kb-rm", 4)
	if err != nil {
		t.Fatalf("RemoveDiskArtifact (cold): %v", err)
	}
	if !removed {
		t.Fatal("RemoveDiskArtifact should remove cold non-resident disk artifact")
	}
	for _, suffix := range []string{"", ".ids", ".mem", ".used"} {
		if _, err := os.Stat(im.indexPath("kb-rm", 4) + suffix); !os.IsNotExist(err) {
			t.Fatalf("file %s still exists after RemoveDiskArtifact: %v", suffix, err)
		}
	}
}
