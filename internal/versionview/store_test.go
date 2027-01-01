package versionview_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"stratum/internal/chunkdoc"
	stratumerrors "stratum/internal/errors"
	stratinternalsync "stratum/internal/sync" //nolint:depguard // 跨包一致性测试：校验 ComputeDocIDSetHash 与 internal/sync 一致
	"stratum/internal/versiondoc"
	"stratum/internal/versionview"
)

type countingVDL struct {
	versiondoc.VersionDocList
	calls int
}

func (c *countingVDL) ListDocIDs(ctx context.Context, kbID string, versionID int64) ([]string, error) {
	c.calls++
	return c.VersionDocList.ListDocIDs(ctx, kbID, versionID)
}

// legacyChunkDocMapper implements only chunkdoc.ChunkDocMapper (NOT ChunkDocBatchMapper)
// to verify the fallback path in Store.
type legacyChunkDocMapper struct {
	inner chunkdoc.ChunkDocMapper
}

func (l *legacyChunkDocMapper) Write(ctx context.Context, kbID, chunkID, docID string) error {
	return l.inner.Write(ctx, kbID, chunkID, docID)
}
func (l *legacyChunkDocMapper) ListDocIDs(ctx context.Context, kbID, chunkID string) ([]string, error) {
	return l.inner.ListDocIDs(ctx, kbID, chunkID)
}
func (l *legacyChunkDocMapper) WriteMany(ctx context.Context, kbID, docID string, chunkIDs []string) error {
	return l.inner.WriteMany(ctx, kbID, docID, chunkIDs)
}
func (l *legacyChunkDocMapper) ListChunkIDs(ctx context.Context, kbID string) ([]string, error) {
	return l.inner.ListChunkIDs(ctx, kbID)
}
func (l *legacyChunkDocMapper) ListChunkIDsByDocs(ctx context.Context, kbID string, docIDs []string) ([]string, error) {
	return l.inner.ListChunkIDsByDocs(ctx, kbID, docIDs)
}
func (l *legacyChunkDocMapper) DeleteByKB(ctx context.Context, kbID string) error {
	return l.inner.DeleteByKB(ctx, kbID)
}
func (l *legacyChunkDocMapper) DeleteByDoc(ctx context.Context, kbID, docID string) error {
	return l.inner.DeleteByDoc(ctx, kbID, docID)
}
func (l *legacyChunkDocMapper) DeleteMapping(ctx context.Context, kbID, chunkID, docID string) error {
	return l.inner.DeleteMapping(ctx, kbID, chunkID, docID)
}

func seedStores(t *testing.T, kbID string, versionID int64, docs map[string][]string) (*versiondoc.MockVersionDocList, *chunkdoc.MockChunkDocMapper, string) {
	t.Helper()
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	cdm := chunkdoc.NewMockChunkDocMapper()
	var docIDs []string
	for docID, chunks := range docs {
		docIDs = append(docIDs, docID)
		if err := vdl.Write(ctx, kbID, versionID, docID); err != nil {
			t.Fatal(err)
		}
		if err := cdm.WriteMany(ctx, kbID, docID, chunks); err != nil {
			t.Fatal(err)
		}
	}
	return vdl, cdm, stratinternalsync.ComputeDocIDSetHash(docIDs)
}

func TestComputeDocIDSetHash_MatchesSyncPackage(t *testing.T) {
	cases := [][]string{
		nil,
		{},
		{"doc-a"},
		{"doc-c", "doc-a", "doc-b"},
		{"ab", "c"},
		{"a", "bc"},
	}
	for _, tc := range cases {
		got := versionview.ComputeDocIDSetHash(tc)
		want := stratinternalsync.ComputeDocIDSetHash(tc)
		if got != want {
			t.Fatalf("ComputeDocIDSetHash(%v) = %q, sync = %q", tc, got, want)
		}
	}
}

func TestStore_L2L1L0LifecycleAndSelfHealing(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	vdl, cdm, digest := seedStores(t, "kb-1", 5, map[string][]string{
		"doc-b": {"c-shared", "c-b"},
		"doc-a": {"c-shared", "c-a"},
		"doc-c": {"c-c"},
	})
	cvdl := &countingVDL{VersionDocList: vdl}

	store := versionview.NewStore(versionview.Config{
		DataDir:        dataDir,
		MaxEntries:     4,
		VersionDocList: cvdl,
		ChunkDocMapper: cdm,
	})

	// 1. Cold miss -> L2 build, populates L1 and L0.
	v, src, err := store.Lookup(ctx, "kb-1", 5, digest)
	if err != nil {
		t.Fatalf("Lookup L2: %v", err)
	}
	if src != versionview.HitL2 || cvdl.calls != 1 {
		t.Fatalf("src=%s calls=%d, want l2 / 1", src, cvdl.calls)
	}
	if !reflect.DeepEqual(v.DocIDsSlice(), []string{"doc-a", "doc-b", "doc-c"}) {
		t.Fatalf("DocIDs = %v", v.DocIDsSlice())
	}
	if !reflect.DeepEqual(v.LookupChunk("c-shared"), []uint32{0, 1}) {
		t.Fatalf("c-shared postings = %v, want [0 1]", v.LookupChunk("c-shared"))
	}
	if v.MemBytes <= 0 {
		t.Fatalf("MemBytes = %d, want > 0", v.MemBytes)
	}

	vviewPath := filepath.Join(dataDir, "version-view", "kb-1", "5.vview")
	if _, err := os.Stat(vviewPath); err != nil {
		t.Fatalf("L1 sidecar missing: %v", err)
	}

	// 2. Warm -> L0 hit without touching VDL or disk.
	v2, src, err := store.Lookup(ctx, "kb-1", 5, digest)
	if err != nil {
		t.Fatalf("Lookup L0: %v", err)
	}
	if src != versionview.HitL0 || cvdl.calls != 1 {
		t.Fatalf("src=%s calls=%d, want l0 / 1", src, cvdl.calls)
	}
	if v2 != v {
		t.Fatalf("expected same immutable View pointer on L0 hit")
	}

	// 3. Evict from L0 -> L1 hit on next Lookup (still no L2 read).
	store.Evict("kb-1", 5)
	v3, src, err := store.Lookup(ctx, "kb-1", 5, digest)
	if err != nil {
		t.Fatalf("Lookup L1: %v", err)
	}
	if src != versionview.HitL1 || cvdl.calls != 1 {
		t.Fatalf("src=%s calls=%d, want l1 / 1", src, cvdl.calls)
	}
	if !viewsEqual(v3, v) {
		t.Fatalf("L1 decoded view disagrees with L2 original")
	}

	// 4. Corrupt L1 CRC -> evict L0 -> self-heals via L2 and rewrites L1.
	store.Evict("kb-1", 5)
	raw, err := os.ReadFile(vviewPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(vviewPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	v4, src, err := store.Lookup(ctx, "kb-1", 5, digest)
	if err != nil {
		t.Fatalf("Lookup after CRC corruption: %v", err)
	}
	if src != versionview.HitL2 || cvdl.calls != 2 {
		t.Fatalf("expected L2 self-heal after CRC corruption: src=%s calls=%d", src, cvdl.calls)
	}
	if !viewsEqual(v4, v) {
		t.Fatalf("self-healed view mismatch")
	}

	// Verify L1 was rewritten cleanly so another store can load it from L1.
	store2 := versionview.NewStore(versionview.Config{
		DataDir:        dataDir,
		MaxEntries:     4,
		VersionDocList: cvdl,
		ChunkDocMapper: cdm,
	})
	_, src, err = store2.Lookup(ctx, "kb-1", 5, digest)
	if err != nil || src != versionview.HitL1 {
		t.Fatalf("reopened store Lookup = (%s, %v), want l1", src, err)
	}
}

func TestStore_DigestRules(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	vdl, cdm, _ := seedStores(t, "kb-1", 1, map[string][]string{
		"doc-1": {"chunk-1"},
	})
	cvdl := &countingVDL{VersionDocList: vdl}
	store := versionview.NewStore(versionview.Config{
		DataDir:        dataDir,
		MaxEntries:     4,
		VersionDocList: cvdl,
		ChunkDocMapper: cdm,
	})

	// Mismatched digest -> ErrIndexNotReady, never cached in L0 or L1.
	for i := 0; i < 2; i++ {
		if _, err := store.Get(ctx, "kb-1", 1, "wrong-digest"); !errors.Is(err, stratumerrors.ErrIndexNotReady) {
			t.Fatalf("Get wrong digest = %v, want ErrIndexNotReady", err)
		}
	}
	if cvdl.calls != 2 {
		t.Fatalf("expected 2 L2 reads on mismatch, got %d", cvdl.calls)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "version-view", "kb-1", "1.vview")); !os.IsNotExist(err) {
		t.Fatalf("mismatch must not write L1 file, stat err = %v", err)
	}

	// Empty expected digest -> returns result, never cached in L0 or L1.
	for i := 0; i < 2; i++ {
		v, src, err := store.Lookup(ctx, "kb-1", 1, "")
		if err != nil {
			t.Fatalf("Lookup empty digest: %v", err)
		}
		if src != versionview.HitL2 || v.DocCount() != 1 {
			t.Fatalf("Lookup empty digest = (%s, %v)", src, v.DocIDsSlice())
		}
	}
	if cvdl.calls != 4 || store.Stats().Entries != 0 {
		t.Fatalf("empty digest must bypass cache: calls=%d entries=%d", cvdl.calls, store.Stats().Entries)
	}
}

func TestStore_LRUEvictionAndLifecycleDeletes(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	vdl := versiondoc.NewMockVersionDocList()
	cdm := chunkdoc.NewMockChunkDocMapper()
	digests := make(map[int64]string)
	for vid := int64(1); vid <= 4; vid++ {
		doc := fmt.Sprintf("doc-%d", vid)
		if err := vdl.Write(ctx, "kb-1", vid, doc); err != nil {
			t.Fatal(err)
		}
		if err := cdm.Write(ctx, "kb-1", "c1", doc); err != nil {
			t.Fatal(err)
		}
		digests[vid] = stratinternalsync.ComputeDocIDSetHash([]string{doc})
	}

	store := versionview.NewStore(versionview.Config{
		DataDir:        dataDir,
		MaxEntries:     2,
		VersionDocList: vdl,
		ChunkDocMapper: cdm,
	})

	if _, err := store.Get(ctx, "kb-1", 1, digests[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, "kb-1", 2, digests[2]); err != nil {
		t.Fatal(err)
	}
	// Touch v1 so v2 becomes LRU.
	if _, src, err := store.Lookup(ctx, "kb-1", 1, digests[1]); err != nil || src != versionview.HitL0 {
		t.Fatalf("expected v1 L0 hit, got %s %v", src, err)
	}
	// Insert v3 -> evicts v2 from L0 (remains on L1).
	if _, err := store.Get(ctx, "kb-1", 3, digests[3]); err != nil {
		t.Fatal(err)
	}
	st := store.Stats()
	if st.Entries != 2 || st.Evictions != 1 {
		t.Fatalf("stats = %+v, want entries=2 evictions=1", st)
	}
	// v2 must come from L1 now (and evict v1).
	if _, src, err := store.Lookup(ctx, "kb-1", 2, digests[2]); err != nil || src != versionview.HitL1 {
		t.Fatalf("expected v2 L1 hit, got %s %v", src, err)
	}

	// Warm from unsorted inputs still produces canonical sorted view & hits L0.
	if err := store.Warm("kb-2", 9, []string{"z", "a"}, map[string][]uint32{"cz": {0}, "ca": {1}}); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	wantKB2 := stratinternalsync.ComputeDocIDSetHash([]string{"a", "z"})
	vKB2, src, err := store.Lookup(ctx, "kb-2", 9, wantKB2)
	if err != nil || src != versionview.HitL0 {
		t.Fatalf("Warm Lookup = (%s, %v)", src, err)
	}
	if !reflect.DeepEqual(vKB2.DocIDsSlice(), []string{"a", "z"}) || !reflect.DeepEqual(vKB2.LookupChunk("cz"), []uint32{1}) || !reflect.DeepEqual(vKB2.LookupChunk("ca"), []uint32{0}) {
		t.Fatalf("remapped warm view = %+v", vKB2)
	}

	// DeleteVersion drops L0 and L1.
	if err := store.DeleteVersion("kb-1", 2); err != nil {
		t.Fatalf("DeleteVersion: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "version-view", "kb-1", "2.vview")); !os.IsNotExist(err) {
		t.Fatalf("vview still exists after DeleteVersion: %v", err)
	}

	// EvictByKB leaves L1 intact, DeleteKB removes L1 dir.
	store.EvictByKB("kb-1")
	if _, err := os.Stat(filepath.Join(dataDir, "version-view", "kb-1", "1.vview")); err != nil {
		t.Fatalf("EvictByKB must preserve L1 files: %v", err)
	}
	if err := store.DeleteKB("kb-1"); err != nil {
		t.Fatalf("DeleteKB: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "version-view", "kb-1")); !os.IsNotExist(err) {
		t.Fatalf("kb dir still exists after DeleteKB: %v", err)
	}

	// Path traversal kbID must be refused.
	if _, err := store.Get(ctx, "../escape", 1, "abc"); err == nil {
		t.Fatal("expected path traversal kbID to be rejected")
	}
	if err := store.DeleteKB("../escape"); err == nil {
		t.Fatal("expected DeleteKB traversal kbID to be rejected")
	}
}

func TestStore_LegacyChunkDocMapperFallbackAndConcurrency(t *testing.T) {
	ctx := context.Background()
	vdl, cdm, digest := seedStores(t, "kb-legacy", 11, map[string][]string{
		"doc-1": {"c1", "c2"},
		"doc-2": {"c2"},
	})
	store := versionview.NewStore(versionview.Config{
		DataDir:        t.TempDir(),
		MaxEntries:     8,
		VersionDocList: vdl,
		ChunkDocMapper: &legacyChunkDocMapper{inner: cdm},
	})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := store.Get(ctx, "kb-legacy", 11, digest)
			if err != nil {
				t.Errorf("concurrent Get: %v", err)
				return
			}
			if !reflect.DeepEqual(v.LookupChunk("c2"), []uint32{0, 1}) {
				t.Errorf("c2 postings = %v, want [0 1]", v.LookupChunk("c2"))
			}
		}()
	}
	wg.Wait()
}

func TestStore_WarmNormalizeAndNoDiskPaths(t *testing.T) {
	ctx := context.Background()
	// Memory-only store (empty DataDir).
	memStore := versionview.NewStore(versionview.Config{MaxEntries: 4})
	if err := memStore.Warm("kb-m", 1, nil, nil); err != nil {
		t.Fatalf("Warm empty: %v", err)
	}
	// Duplicate sorted docIDs + empty/out-of-range postings are normalized cleanly.
	if err := memStore.Warm("kb-m", 2, []string{"a", "a", "b"}, map[string][]uint32{
		"empty": nil,
		"oob":   {99},
		"c1":    {2, 0, 1},
	}); err != nil {
		t.Fatalf("Warm duplicate docIDs: %v", err)
	}
	wantHash := stratinternalsync.ComputeDocIDSetHash([]string{"a", "b"})
	v, src, err := memStore.Lookup(ctx, "kb-m", 2, wantHash)
	if err != nil || src != versionview.HitL0 {
		t.Fatalf("Lookup = (%s, %v)", src, err)
	}
	if !reflect.DeepEqual(v.DocIDsSlice(), []string{"a", "b"}) || !reflect.DeepEqual(v.LookupChunk("c1"), []uint32{0, 1}) {
		t.Fatalf("normalized view = %+v", v)
	}
	if v.LookupChunk("empty") != nil {
		t.Fatal("expected empty chunk entry to be dropped")
	}
	if v.LookupChunk("oob") != nil {
		t.Fatal("expected out-of-range chunk entry to be dropped")
	}

	if err := memStore.DeleteVersion("kb-m", 2); err != nil {
		t.Fatalf("memStore.DeleteVersion: %v", err)
	}
	if err := memStore.DeleteKB("kb-m"); err != nil {
		t.Fatalf("memStore.DeleteKB: %v", err)
	}
	if err := memStore.DeleteVersion("../bad", 1); err == nil {
		t.Fatal("expected DeleteVersion invalid kbID error")
	}

	// Disk store: DeleteVersion on non-existent file is idempotent.
	diskStore := versionview.NewStore(versionview.Config{DataDir: t.TempDir()})
	if err := diskStore.DeleteVersion("kb-missing", 42); err != nil {
		t.Fatalf("DeleteVersion missing file: %v", err)
	}
	if err := diskStore.Warm("../bad", 1, []string{"a"}, nil); err == nil {
		t.Fatal("expected Warm invalid kbID error")
	}
}

func viewsEqual(a, b *versionview.View) bool {
	if a.DocIDSetHash != b.DocIDSetHash || !reflect.DeepEqual(a.DocIDsSlice(), b.DocIDsSlice()) || a.ChunkCount() != b.ChunkCount() {
		return false
	}
	equal := true
	a.ForEachChunk(func(cid string, docs []uint32) bool {
		if !reflect.DeepEqual(docs, b.LookupChunk(cid)) {
			equal = false
			return false
		}
		return true
	})
	return equal
}

func TestStore_HexPackedLookupRoundTripAndSliceIsolation(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	c1 := fmt.Sprintf("%064x", 1)
	c2 := fmt.Sprintf("%064x", 2)
	cMissing := fmt.Sprintf("%064x", 99)

	vdl, cdm, digest := seedStores(t, "kb-hex", 1, map[string][]string{
		"doc-1": {c1, c2},
		"doc-2": {c2},
	})
	store := versionview.NewStore(versionview.Config{
		DataDir:        dataDir,
		MaxEntries:     4,
		VersionDocList: vdl,
		ChunkDocMapper: cdm,
	})

	v, src, err := store.Lookup(ctx, "kb-hex", 1, digest)
	if err != nil || src != versionview.HitL2 {
		t.Fatalf("Lookup = (%s, %v)", src, err)
	}
	gotC2 := v.LookupChunk(c2)
	if !reflect.DeepEqual(gotC2, []uint32{0, 1}) {
		t.Fatalf("LookupChunk(c2) = %v, want [0 1]", gotC2)
	}
	if v.LookupChunk(cMissing) != nil || v.LookupChunk("not-hex") != nil {
		t.Fatal("expected nil for missing/non-hex key in hex-packed view")
	}
	// 3-index slice must prevent append from overwriting adjacent postings.
	_ = append(v.LookupChunk(c1), 999)
	if !reflect.DeepEqual(v.LookupChunk(c2), []uint32{0, 1}) {
		t.Fatalf("c2 postings mutated after append on c1 slice: %v", v.LookupChunk(c2))
	}

	// Evict L0 and verify L1 .vview round-trip preserves hex postings.
	store.Evict("kb-hex", 1)
	vL1, src, err := store.Lookup(ctx, "kb-hex", 1, digest)
	if err != nil || src != versionview.HitL1 {
		t.Fatalf("L1 Lookup = (%s, %v)", src, err)
	}
	if !viewsEqual(v, vL1) {
		t.Fatal("hex-packed view mismatch after L1 round-trip")
	}
}

func TestStore_MaxBytesLRUEviction(t *testing.T) {
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	cdm := chunkdoc.NewMockChunkDocMapper()
	digests := make(map[int64]string)
	for vid := int64(1); vid <= 3; vid++ {
		var docs []string
		for d := 0; d < 20; d++ {
			doc := fmt.Sprintf("doc-%d-%02d", vid, d)
			docs = append(docs, doc)
			if err := vdl.Write(ctx, "kb-mem", vid, doc); err != nil {
				t.Fatal(err)
			}
			cid := fmt.Sprintf("%064x", int(vid)*100+d)
			if err := cdm.Write(ctx, "kb-mem", cid, doc); err != nil {
				t.Fatal(err)
			}
		}
		digests[vid] = stratinternalsync.ComputeDocIDSetHash(docs)
	}

	// Measure one view's MemBytes, then set MaxBytes to ~1.5x of one view
	// so MaxEntries=16 cannot hold 2 views simultaneously.
	probe := versionview.NewStore(versionview.Config{
		MaxEntries:     16,
		MaxBytes:       -1,
		VersionDocList: vdl,
		ChunkDocMapper: cdm,
	})
	v1, err := probe.Get(ctx, "kb-mem", 1, digests[1])
	if err != nil {
		t.Fatal(err)
	}

	budget := v1.MemBytes + v1.MemBytes/2
	store := versionview.NewStore(versionview.Config{
		MaxEntries:     16,
		MaxBytes:       budget,
		VersionDocList: vdl,
		ChunkDocMapper: cdm,
	})
	if _, err := store.Get(ctx, "kb-mem", 1, digests[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, "kb-mem", 2, digests[2]); err != nil {
		t.Fatal(err)
	}
	st := store.Stats()
	if st.Entries != 1 || st.Evictions != 1 || st.MemBytes > budget {
		t.Fatalf("after 2nd view stats = %+v (budget=%d), want entries=1 evictions=1 mem<=budget", st, budget)
	}
}

func TestStore_ListVersionIDs(t *testing.T) {
	dir := t.TempDir()
	store := versionview.NewStore(versionview.Config{DataDir: dir, MaxEntries: 4})

	// Empty KB returns nil without error.
	if got, err := store.ListVersionIDs("kb-empty"); err != nil || len(got) != 0 {
		t.Fatalf("empty KB ListVersionIDs = (%v, %v), want (nil, nil)", got, err)
	}
	// Invalid KB path segment is rejected.
	if _, err := store.ListVersionIDs("../escape"); err == nil {
		t.Fatal("expected error for invalid kbID")
	}

	// Warm v1 (both L0 + L1) and v2 (both L0 + L1), then create an L1-only v5
	// plus a non-.vview temp file and subdirectory that should be ignored.
	store.Warm("kb-list", 1, []string{"d1"}, map[string][]uint32{"c1": {0}})
	store.Warm("kb-list", 2, []string{"d2"}, map[string][]uint32{"c2": {0}})
	kbDir := filepath.Join(dir, "version-view", "kb-list")
	if err := os.WriteFile(filepath.Join(kbDir, "5.vview"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(kbDir, "7.vview.tmp"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(kbDir, "subdir"), 0o755); err != nil {
		t.Fatal(err)
	}

	got, err := store.ListVersionIDs("kb-list")
	if err != nil {
		t.Fatalf("ListVersionIDs: %v", err)
	}
	want := []int64{1, 2, 5}
	if len(got) != len(want) {
		t.Fatalf("ListVersionIDs = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ListVersionIDs[%d] = %d, want %d (full=%v)", i, got[i], want[i], got)
		}
	}
}
