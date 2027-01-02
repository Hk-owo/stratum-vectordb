package index

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/nodestate"
)

func TestTrySearchWithWarmHint_BaseDeltaServesWithoutWarmBelowThreshold(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {0.6, 0.8}, "c2": {0.0, 1.0}})
	ds.addDoc(1, "d2", []string{"c3"}, map[string][]float32{"c3": {0.1, 0.99}})
	ds.addDoc(2, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {0.6, 0.8}, "c2": {0.0, 1.0}})
	ds.addDoc(2, "d2", []string{"c3"}, map[string][]float32{"c3": {0.1, 0.99}})
	ds.addDoc(2, "d3", []string{"c4"}, map[string][]float32{"c4": {1.0, 0.0}}) // best match for [1, 0]

	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onSearch: func(_ context.Context, _ *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error) {
			return &vecstorepb.SearchIndexResponse{
				Results: []*vecstorepb.SearchResultProto{
					{ChunkId: "c1", Score: 0.6},
					{ChunkId: "c3", Score: 0.1},
					{ChunkId: "c2", Score: 0.0},
				},
			}, nil
		},
	}
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		BruteForceMaxChunks:       2, // force v2 (4 chunks) above brute-force threshold
		DeltaSearchMaxChunks:      10,
		MaterializeMinDeltaChunks: 5,
		MaterializeMaxVersionSpan: 10,
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v > 1 {
			return v - 1, nil
		}
		return 0, nil
	}))
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	results, answered, shouldWarm, err := im.TrySearchWithWarmHint(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 3)
	if err != nil {
		t.Fatalf("TrySearchWithWarmHint v2: %v", err)
	}
	if !answered {
		t.Fatalf("expected Base+Delta to answer v2 immediately without ErrVersionPending")
	}
	if shouldWarm {
		t.Fatalf("expected shouldWarm=false below checkpoint thresholds, got true")
	}
	if len(results) == 0 || results[0].ChunkID != "c4" {
		t.Fatalf("expected newly added delta chunk c4 to rank first, got %+v", results)
	}
}

func TestTrySearchWithWarmHint_BaseDeltaTriggersWarmAtCheckpoint(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {1.0, 0.0}, "c2": {1.0, 0.0}})
	ds.addDoc(2, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {1.0, 0.0}, "c2": {1.0, 0.0}})
	ds.addDoc(2, "d2", []string{"c3", "c4"}, map[string][]float32{"c3": {1.0, 0.0}, "c4": {1.0, 0.0}})
	ds.addDoc(3, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {1.0, 0.0}, "c2": {1.0, 0.0}})
	ds.addDoc(3, "d2", []string{"c3", "c4"}, map[string][]float32{"c3": {1.0, 0.0}, "c4": {1.0, 0.0}})
	ds.addDoc(3, "d3", []string{"c5"}, map[string][]float32{"c5": {1.0, 0.0}})

	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		BruteForceMaxChunks:       1, // force all versions above brute-force threshold
		DeltaSearchMaxChunks:      10,
		MaterializeMinDeltaChunks: 3, // v3 has 3 new chunks relative to v1
		MaterializeMaxVersionSpan: 10,
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v > 1 {
			return v - 1, nil
		}
		return 0, nil
	}))
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	// v2 has 2 delta chunks (< 3): answered without warm.
	_, answered, shouldWarm, err := im.TrySearchWithWarmHint(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 2)
	if err != nil || !answered || shouldWarm {
		t.Fatalf("v2: answered=%v shouldWarm=%v err=%v, want answered=true shouldWarm=false err=nil", answered, shouldWarm, err)
	}

	// v3 has 3 delta chunks (>= 3): still answered immediately, but requests checkpoint warm.
	_, answered, shouldWarm, err = im.TrySearchWithWarmHint(context.Background(), "kb-1", 3, []float32{1.0, 0.0}, 2)
	if err != nil || !answered || !shouldWarm {
		t.Fatalf("v3: answered=%v shouldWarm=%v err=%v, want answered=true shouldWarm=true err=nil", answered, shouldWarm, err)
	}
}

func TestTrySearchWithWarmHint_BaseDeltaOversamplesForDeletions(t *testing.T) {
	ds := newDocSource()
	vecs := map[string][]float32{
		"c1": {1.0, 0.0}, "c2": {1.0, 0.0}, "c3": {1.0, 0.0}, "c4": {1.0, 0.0}, "c5": {1.0, 0.0},
	}
	ds.addDoc(1, "d1", []string{"c1", "c2", "c3", "c4"}, vecs)
	ds.addDoc(1, "d2", []string{"c5"}, vecs)
	ds.addDoc(2, "d1", []string{"c1", "c2", "c3", "c4"}, vecs) // d2 (c5) deleted: deadRatio = 1/5 = 0.20 <= 0.25

	vc := newMockVectorIndexClient()
	var (
		mu           sync.Mutex
		observedTopK int32
	)
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onSearch: func(_ context.Context, req *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error) {
			mu.Lock()
			observedTopK = req.GetTopK()
			mu.Unlock()
			return &vecstorepb.SearchIndexResponse{
				Results: []*vecstorepb.SearchResultProto{
					{ChunkId: "c1", Score: 1.0},
					{ChunkId: "c2", Score: 0.9},
				},
			}, nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		BruteForceMaxChunks:       1,
		DeltaSearchMaxDeadRatio:   0.25,
		MaterializeMaxDeadRatio:   0.15, // 0.20 >= 0.15 triggers warm
		MaterializeMinDeltaChunks: 100,
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v == 2 {
			return 1, nil
		}
		return 0, nil
	}))
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	_, answered, shouldWarm, err := im.TrySearchWithWarmHint(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 2)
	if err != nil || !answered || !shouldWarm {
		t.Fatalf("v2: answered=%v shouldWarm=%v err=%v, want answered=true shouldWarm=true err=nil", answered, shouldWarm, err)
	}
	mu.Lock()
	gotTopK := observedTopK
	mu.Unlock()
	if gotTopK <= 2 {
		t.Fatalf("expected oversampled baseTopK > 2 for deletion compensation, got %d", gotTopK)
	}
}

// Migrated from Milvus/LanceDB adversarial high-churn deletion recall tests:
// when the highest-scoring base chunks are all deleted in the target version,
// they MUST be filtered out before merging/truncating so they never evict a
// lower-scoring newly added delta chunk.
func TestTrySearchWithWarmHint_AdversarialHighScoreDeletionsDoNotEvictDelta(t *testing.T) {
	ds := newDocSource()
	// v1 has 100 chunks: 10 deleted high-score chunks (dead-0..9) + 90 surviving low-score chunks.
	deletedChunks := make([]string, 0, 10)
	deletedVecs := make(map[string][]float32, 10)
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("dead-%02d", i)
		deletedChunks = append(deletedChunks, id)
		deletedVecs[id] = []float32{1.0, 0.0}
	}
	aliveChunks := make([]string, 0, 90)
	aliveVecs := make(map[string][]float32, 90)
	for i := 0; i < 90; i++ {
		id := fmt.Sprintf("alive-%02d", i)
		aliveChunks = append(aliveChunks, id)
		aliveVecs[id] = []float32{0.1, 0.99}
	}
	ds.addDoc(1, "doc-deleted", deletedChunks, deletedVecs)
	ds.addDoc(1, "doc-alive", aliveChunks, aliveVecs)

	// v2 deletes doc-deleted (deadRatio = 10/100 = 0.10) and adds 1 valid delta chunk.
	ds.addDoc(2, "doc-alive", aliveChunks, aliveVecs)
	ds.addDoc(2, "doc-new", []string{"delta-new"}, map[string][]float32{"delta-new": {0.5, 0.866}})

	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onSearch: func(_ context.Context, req *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error) {
			// Base index returns all 10 deleted high-score chunks first, followed by surviving chunks.
			res := make([]*vecstorepb.SearchResultProto, 0, req.GetTopK())
			for _, id := range deletedChunks {
				if int32(len(res)) >= req.GetTopK() {
					break
				}
				res = append(res, &vecstorepb.SearchResultProto{ChunkId: id, Score: 0.99})
			}
			for _, id := range aliveChunks {
				if int32(len(res)) >= req.GetTopK() {
					break
				}
				res = append(res, &vecstorepb.SearchResultProto{ChunkId: id, Score: 0.10})
			}
			return &vecstorepb.SearchIndexResponse{Results: res}, nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		BruteForceMaxChunks:       10, // force Base+Delta path
		DeltaSearchMaxChunks:      100,
		DeltaSearchMaxDeadRatio:   0.25,
		MaterializeMinDeltaChunks: 50,
		MaterializeMaxDeadRatio:   0.15,
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v == 2 {
			return 1, nil
		}
		return 0, nil
	}))
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	results, answered, _, err := im.TrySearchWithWarmHint(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 5)
	if err != nil {
		t.Fatalf("TrySearchWithWarmHint v2: %v", err)
	}
	if !answered {
		t.Fatalf("expected v2 to be answered")
	}
	if len(results) != 5 {
		t.Fatalf("expected 5 surviving results, got %d (%+v)", len(results), results)
	}
	if results[0].ChunkID != "delta-new" {
		t.Fatalf("expected delta-new to rank first after filtering deleted base hits, got %+v", results)
	}
	for _, r := range results {
		for _, dead := range deletedChunks {
			if r.ChunkID == dead {
				t.Fatalf("deleted base chunk %s leaked into Base+Delta results", dead)
			}
		}
	}
}

// Migrated from LanceDB versioned mutation oracle tests: across a chain of
// incremental additions and deletions, Base+Delta results must match the exact
// brute-force oracle for every version with zero ghost (deleted) chunks.
func TestTrySearchWithWarmHint_MultiVersionMutationOracle(t *testing.T) {
	ds := newDocSource()
	allVecs := make(map[string][]float32)
	makeUnit := func(angle float64) []float32 {
		return []float32{float32(math.Cos(angle)), float32(math.Sin(angle))}
	}

	// Build 20 base docs in v1.
	activeDocs := make(map[string]string) // docID -> chunkID
	for i := 0; i < 20; i++ {
		docID := fmt.Sprintf("doc-%02d", i)
		chunkID := fmt.Sprintf("chunk-%02d", i)
		allVecs[chunkID] = makeUnit(float64(i) * 0.15)
		activeDocs[docID] = chunkID
		ds.addDoc(1, docID, []string{chunkID}, allVecs)
	}

	// Evolve v2..v8 with interleaved inserts and deletes.
	for v := int64(2); v <= 8; v++ {
		// Delete one older doc every even version (keeps deadRatio <= 20%).
		if v%2 == 0 {
			delete(activeDocs, fmt.Sprintf("doc-%02d", v))
		}
		// Add a new doc on every version.
		docID := fmt.Sprintf("doc-v%d", v)
		chunkID := fmt.Sprintf("chunk-v%d", v)
		allVecs[chunkID] = makeUnit(0.05*float64(v) + 0.017)
		activeDocs[docID] = chunkID
		for d, c := range activeDocs {
			ds.addDoc(v, d, []string{c}, allVecs)
		}
	}

	queryVec := []float32{1.0, 0.0}
	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onSearch: func(ctx context.Context, req *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error) {
			// Exact cosine search over v1's chunks to isolate Base+Delta merge correctness.
			v1Chunks := make([]string, 0, 20)
			for i := 0; i < 20; i++ {
				v1Chunks = append(v1Chunks, fmt.Sprintf("chunk-%02d", i))
			}
			type item struct {
				id    string
				score float32
			}
			items := make([]item, 0, len(v1Chunks))
			for _, id := range v1Chunks {
				sc, _ := similarityScore("COSINE", req.GetVector(), allVecs[id])
				items = append(items, item{id: id, score: sc})
			}
			// Simple descending sort.
			for i := 0; i < len(items); i++ {
				for j := i + 1; j < len(items); j++ {
					if items[j].score > items[i].score || (items[j].score == items[i].score && items[j].id < items[i].id) {
						items[i], items[j] = items[j], items[i]
					}
				}
			}
			limit := int(req.GetTopK())
			if limit > len(items) {
				limit = len(items)
			}
			out := make([]*vecstorepb.SearchResultProto, 0, limit)
			for i := 0; i < limit; i++ {
				out = append(out, &vecstorepb.SearchResultProto{ChunkId: items[i].id, Score: items[i].score})
			}
			return &vecstorepb.SearchIndexResponse{Results: out}, nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		BruteForceMaxChunks:       5,
		DeltaSearchMaxChunks:      100,
		DeltaSearchMaxDeadRatio:   0.25,
		DeltaSearchMaxVersionSpan: 16,
		MaterializeMinDeltaChunks: 50,
		MaterializeMaxVersionSpan: 16,
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v > 1 {
			return v - 1, nil
		}
		return 0, nil
	}))
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	for v := int64(2); v <= 8; v++ {
		got, answered, _, err := im.TrySearchWithWarmHint(context.Background(), "kb-1", v, queryVec, 5)
		if err != nil || !answered {
			t.Fatalf("v%d: answered=%v err=%v", v, answered, err)
		}
		chunks, err := im.listChunkIDs(context.Background(), "kb-1", v)
		if err != nil {
			t.Fatalf("listChunkIDs v%d: %v", v, err)
		}
		oracle, err := im.bruteForceSearch(context.Background(), "kb-1", v, chunks, queryVec, 5)
		if err != nil {
			t.Fatalf("oracle v%d: %v", v, err)
		}
		if len(got) != len(oracle) {
			t.Fatalf("v%d: got %d results, oracle has %d", v, len(got), len(oracle))
		}
		for i := range oracle {
			if got[i].ChunkID != oracle[i].ChunkID {
				t.Fatalf("v%d rank %d: got %s (%.4f), want oracle %s (%.4f)",
					v, i, got[i].ChunkID, got[i].Score, oracle[i].ChunkID, oracle[i].Score)
			}
		}
	}
}

func TestDeltaCache_OversizedDiffDoesNotRetainChunkSlices(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	newChunks := make([]string, 0, 10)
	vecs := map[string][]float32{"c1": {1.0, 0.0}}
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("new-%d", i)
		newChunks = append(newChunks, id)
		vecs[id] = []float32{1.0, 0.0}
	}
	ds.addDoc(2, "d1", []string{"c1"}, vecs)
	ds.addDoc(2, "d2", newChunks, vecs)

	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:          4,
		LoadWaitTimeout:      5 * time.Second,
		IndexDataDir:         t.TempDir(),
		BruteForceMaxChunks:  1,
		DeltaSearchMaxChunks: 3, // v2 has 10 new chunks > 3
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v == 2 {
			return 1, nil
		}
		return 0, nil
	}))
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	_, answered, _, err := im.TrySearchWithWarmHint(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 2)
	if err != nil || answered {
		t.Fatalf("expected oversized delta to decline Base+Delta (answered=false, err=nil), got answered=%v err=%v", answered, err)
	}
	cached, ok := im.getDeltaCache(deltaCacheKey{kbID: "kb-1", baseVersionID: 1, targetVersionID: 2})
	if !ok {
		t.Fatalf("expected negative cache entry for oversized diff")
	}
	if cached.eligible {
		t.Fatalf("expected cached.eligible=false for oversized diff")
	}
	if len(cached.deltaChunkIDs) != 0 {
		t.Fatalf("oversized negative cache must not retain chunk slices, got delta=%d",
			len(cached.deltaChunkIDs))
	}
}

// Regression test for PR #23 Major finding: an append-reused HNSW base index
// (v2) may still physically hold chunks deleted in v1->v2. When v3 uses v2 as
// its base with deadCount=0, filtering by target-version membership (not just
// base\target diff) must still exclude those historical tombstones.
func TestTrySearchWithWarmHint_FiltersHistoricalHNSWTombstonesFromBase(t *testing.T) {
	ds := newDocSource()
	// v2's logical set has c-alive; v3 adds c-new (deadCount(v2->v3) == 0).
	ds.addDoc(2, "d-alive", []string{"c-alive"}, map[string][]float32{"c-alive": {0.2, 0.98}})
	ds.addDoc(3, "d-alive", []string{"c-alive"}, map[string][]float32{"c-alive": {0.2, 0.98}})
	ds.addDoc(3, "d-new", []string{"c-new"}, map[string][]float32{"c-new": {0.6, 0.8}})

	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onSearch: func(_ context.Context, req *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error) {
			// Simulate historical physical tombstones from v1 still resident in v2's HNSW graph.
			res := []*vecstorepb.SearchResultProto{
				{ChunkId: "hist-dead-1", Score: 0.99},
				{ChunkId: "hist-dead-2", Score: 0.98},
				{ChunkId: "c-alive", Score: 0.20},
			}
			if int(req.GetTopK()) < len(res) {
				res = res[:req.GetTopK()]
			}
			return &vecstorepb.SearchIndexResponse{Results: res}, nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		BruteForceMaxChunks:       1, // force Base+Delta path
		DeltaSearchMaxChunks:      10,
		MaterializeMinDeltaChunks: 5,
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v == 3 {
			return 2, nil
		}
		return 0, nil
	}))
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuild v2: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 2)

	results, answered, _, err := im.TrySearchWithWarmHint(context.Background(), "kb-1", 3, []float32{1.0, 0.0}, 2)
	if err != nil || !answered {
		t.Fatalf("v3: answered=%v err=%v", answered, err)
	}
	if len(results) != 2 || results[0].ChunkID != "c-new" || results[1].ChunkID != "c-alive" {
		t.Fatalf("expected [c-new, c-alive] after filtering historical tombstones, got %+v", results)
	}
}

// Regression test for PR #23 Major finding: a lagging replica whose local
// contiguous cursor has not yet reached target versionID must NOT serve
// Base+Delta or cache a partial diff in deltaCache; once the cursor catches up,
// Base+Delta must serve the full newly landed chunks.
func TestTrySearchWithWarmHint_SkipsBaseDeltaAndCacheWhenLocalCursorBehind(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {0.1, 0.99}})
	// Simulate partial catch-up: d1 is visible in v2, but d2's chunk hasn't landed yet.
	ds.addDoc(2, "d1", []string{"c1"}, map[string][]float32{"c1": {0.1, 0.99}})

	var (
		cursorMu sync.Mutex
		cursor   int64 = 1
	)
	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onSearch: func(_ context.Context, _ *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error) {
			return &vecstorepb.SearchIndexResponse{
				Results: []*vecstorepb.SearchResultProto{{ChunkId: "c1", Score: 0.1}},
			}, nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		BruteForceMaxChunks:       0, // allow default; test checks Base+Delta & cache directly
		DeltaSearchMaxChunks:      10,
		MaterializeMinDeltaChunks: 5,
		LocalDataCursor: func(string) int64 {
			cursorMu.Lock()
			defer cursorMu.Unlock()
			return cursor
		},
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v == 2 {
			return 1, nil
		}
		return 0, nil
	}))
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	// Query while local cursor is still 1 (< 2): Base+Delta must decline and leave deltaCache empty.
	_, answered, _, err := im.tryBaseDeltaSearch(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 2)
	if err != nil || answered {
		t.Fatalf("while lagging: answered=%v err=%v, want answered=false err=nil", answered, err)
	}
	if _, cached := im.getDeltaCache(deltaCacheKey{kbID: "kb-1", baseVersionID: 1, targetVersionID: 2}); cached {
		t.Fatalf("lagging replica must not poison deltaCache before cursor reaches v2")
	}

	// Now v2's remaining doc lands and the contiguous cursor advances to 2.
	ds.addDoc(2, "d2", []string{"c2"}, map[string][]float32{"c2": {1.0, 0.0}})
	cursorMu.Lock()
	cursor = 2
	cursorMu.Unlock()

	results, answered, shouldWarm, err := im.tryBaseDeltaSearch(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 2)
	if err != nil || !answered || shouldWarm {
		t.Fatalf("after catch-up: answered=%v shouldWarm=%v err=%v, want true/false/nil", answered, shouldWarm, err)
	}
	if len(results) != 2 || results[0].ChunkID != "c2" {
		t.Fatalf("expected caught-up Base+Delta to return newly landed c2 first, got %+v", results)
	}
}

// TestBaseDeltaSearch_UsesCommitMarkerAfterRestartAndWithHistoryGap verifies
// that when HasCommittedVersion is wired, Base+Delta serves committed targets
// even when LocalDataCursor is 0 (restarted node with no new writes) or stuck
// below a historical version gap, while still refusing uncommitted targets.
func TestBaseDeltaSearch_UsesCommitMarkerAfterRestartAndWithHistoryGap(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {0.0, 1.0}})
	ds.addDoc(2, "d1", []string{"c1"}, map[string][]float32{"c1": {0.0, 1.0}})
	ds.addDoc(3, "d1", []string{"c1"}, map[string][]float32{"c1": {0.0, 1.0}})
	ds.addDoc(3, "d3", []string{"c3"}, map[string][]float32{"c3": {1.0, 0.0}})

	committed := map[int64]bool{1: true, 3: true} // v2 uncommitted (historical gap)
	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onSearch: func(_ context.Context, _ *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error) {
			return &vecstorepb.SearchIndexResponse{
				Results: []*vecstorepb.SearchResultProto{{ChunkId: "c1", Score: 0.1}},
			}, nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:               4,
		LoadWaitTimeout:           5 * time.Second,
		IndexDataDir:              t.TempDir(),
		DeltaSearchMaxChunks:      10,
		MaterializeMinDeltaChunks: 5,
		// Simulated restarted node: in-memory cursor is 0, while commit store holds v1 and v3.
		LocalDataCursor: func(string) int64 { return 0 },
		HasCommittedVersion: func(_ context.Context, _ string, v int64) bool {
			return committed[v]
		},
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		switch v {
		case 3:
			return 2, nil
		case 2:
			return 1, nil
		default:
			return 0, nil
		}
	}))
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	// 1. Uncommitted gap version v2 must still be declined without poisoning deltaCache.
	if _, answered, _, err := im.tryBaseDeltaSearch(context.Background(), "kb-1", 2, []float32{1.0, 0.0}, 2); err != nil || answered {
		t.Fatalf("uncommitted v2: answered=%v err=%v, want false/nil", answered, err)
	}
	if _, cached := im.getDeltaCache(deltaCacheKey{kbID: "kb-1", baseVersionID: 1, targetVersionID: 2}); cached {
		t.Fatal("uncommitted v2 poisoned deltaCache")
	}

	// 2. Committed v3 must be served via Base+Delta from base v1 despite LocalDataCursor==0 and gap at v2.
	results, answered, shouldWarm, err := im.tryBaseDeltaSearch(context.Background(), "kb-1", 3, []float32{1.0, 0.0}, 2)
	if err != nil || !answered || shouldWarm {
		t.Fatalf("committed v3 after restart with v2 gap: answered=%v shouldWarm=%v err=%v, want true/false/nil", answered, shouldWarm, err)
	}
	if len(results) != 2 || results[0].ChunkID != "c3" {
		t.Fatalf("expected Base+Delta on v3 to return c3 first, got %+v", results)
	}
}

// Regression test for PR #23 chained replacement finding (A -> B -> C):
// if A is still running Drop cleanup, B is queued (waiting on A.done) and
// superseded before starting, C must inherit A.done so C never races A's Drop.
func TestTriggerBuildReplaceable_ChainedSupersedePreservesPrevDoneBarrier(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(3, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})

	aEnteredSave := make(chan struct{})
	dropStarted := make(chan struct{})
	releaseDrop := make(chan struct{})

	var (
		mu           sync.Mutex
		v1BuildCount int
		events       []string
	)

	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onBuild: func(_ context.Context, req *vecstorepb.BuildIndexRequest) error {
			if req.GetVersionId() == 1 {
				mu.Lock()
				v1BuildCount++
				events = append(events, fmt.Sprintf("build-%d", v1BuildCount))
				mu.Unlock()
			}
			return nil
		},
		onSave: func(ctx context.Context, req *vecstorepb.SaveIndexRequest) error {
			if req.GetVersionId() == 1 {
				mu.Lock()
				n := v1BuildCount
				mu.Unlock()
				if n == 1 {
					close(aEnteredSave)
					<-ctx.Done()
					return ctx.Err()
				}
			}
			return nil
		},
		onDrop: func(_ context.Context, req *vecstorepb.DropIndexRequest) error {
			if req.GetVersionId() == 1 {
				mu.Lock()
				events = append(events, "drop-A-start")
				mu.Unlock()
				select {
				case <-dropStarted:
				default:
					close(dropStarted)
				}
				<-releaseDrop
				mu.Lock()
				events = append(events, "drop-A-end")
				mu.Unlock()
			}
			return nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:      4,
		LoadWaitTimeout:  5 * time.Second,
		IndexDataDir:     t.TempDir(),
		BuildConcurrency: 4,
	})
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()
	var closeDropOnce sync.Once
	closeDrop := func() { closeDropOnce.Do(func() { close(releaseDrop) }) }
	defer closeDrop()

	// Build A (v1, replaceable) enters Save.
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuildReplaceable v1 (A): %v", err)
	}
	<-aEnteredSave

	// v2 supersedes A -> A enters blocked Drop.
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuildReplaceable v2: %v", err)
	}
	<-dropStarted

	// Build B (v1, replaceable) chains behind A.done, then v3 supersedes B
	// before B starts and we wait briefly so B can exit and clear activeBuilds.
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuildReplaceable v1 (B): %v", err)
	}
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 3); err != nil {
		t.Fatalf("TriggerBuildReplaceable v3: %v", err)
	}
	time.Sleep(30 * time.Millisecond)

	// Build C (v1, non-replaceable) must still find A's barrier in im.cleaning
	// even after B has exited.
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1 (C): %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	gotCount := v1BuildCount
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if gotCount != 1 {
		t.Fatalf("build C started before build A's Drop finished! events=%v", gotEvents)
	}

	closeDrop()
	waitIndexLoaded(t, im, "kb-1", 1)

	mu.Lock()
	defer mu.Unlock()
	want := []string{"build-1", "drop-A-start", "drop-A-end", "build-2"}
	if len(events) != len(want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("events = %v, want %v", events, want)
		}
	}
}

func TestAppendBase_MultiHopAncestorReuse(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {1.0, 0.0}, "c2": {1.0, 0.0}})
	ds.addDoc(2, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {1.0, 0.0}, "c2": {1.0, 0.0}})
	ds.addDoc(2, "d2", []string{"c3"}, map[string][]float32{"c3": {1.0, 0.0}})
	ds.addDoc(3, "d1", []string{"c1", "c2"}, map[string][]float32{"c1": {1.0, 0.0}, "c2": {1.0, 0.0}})
	ds.addDoc(3, "d2", []string{"c3"}, map[string][]float32{"c3": {1.0, 0.0}})
	ds.addDoc(3, "d3", []string{"c4"}, map[string][]float32{"c4": {1.0, 0.0}})

	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
	}, WithVersionParentGetter(func(_ context.Context, _ string, v int64) (int64, error) {
		if v > 1 {
			return v - 1, nil
		}
		return 0, nil
	}))
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	writeFile(t, im.indexPath("kb-1", 1), "base-index")
	writeFile(t, im.sidecarPath("kb-1", 1), "base-sidecar")
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 2
	vc.mu.Unlock()

	if err := im.TriggerBuild(context.Background(), "kb-1", 3); err != nil {
		t.Fatalf("TriggerBuild v3: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 3)

	vc.mu.Lock()
	loadCalls, buildCalls := vc.loadForAppendCalls, vc.buildCalls
	vc.mu.Unlock()
	if loadCalls == 0 {
		t.Fatalf("expected v3 build to reuse ancestor v1 via LoadForAppend, got 0 LoadForAppend calls")
	}
	if buildCalls != 1 {
		t.Fatalf("expected only v1 to run full Build RPC, got %d Build calls", buildCalls)
	}
}

// Regression test for PR #23 Major bug: a queued replaceable build upgraded to
// non-replaceable via TriggerBuild (e.g. WarmupVersion or pinned query) MUST
// survive when a newer version is submitted and complete cleanly.
func TestTriggerBuildReplaceable_UpgradedQueuedBuildIsNotDroppedByNewerVersion(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(100, "d0", []string{"c0"}, map[string][]float32{"c0": {1.0, 0.0}})
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d2", []string{"c2"}, map[string][]float32{"c2": {0.0, 1.0}})

	blockerEntered := make(chan struct{})
	releaseBlocker := make(chan struct{})

	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onBuild: func(_ context.Context, req *vecstorepb.BuildIndexRequest) error {
			if req.GetKbId() == "kb-other" {
				close(blockerEntered)
				<-releaseBlocker
			}
			return nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:      4,
		LoadWaitTimeout:  5 * time.Second,
		IndexDataDir:     t.TempDir(),
		BuildConcurrency: 1, // single worker so v1 stays queued while upgraded
	})
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	// Occupy the single worker with an unrelated KB.
	if err := im.TriggerBuild(context.Background(), "kb-other", 100); err != nil {
		t.Fatalf("TriggerBuild blocker: %v", err)
	}
	<-blockerEntered

	// 1. Queue v1 as replaceable.
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuildReplaceable v1: %v", err)
	}
	// 2. Upgrade queued v1 to non-replaceable via regular TriggerBuild.
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild upgrade v1: %v", err)
	}
	// 3. Submit newer v2 as replaceable — must NOT cancel or drop upgraded v1.
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuildReplaceable v2: %v", err)
	}

	close(releaseBlocker)
	waitIndexLoaded(t, im, "kb-1", 1)
	waitIndexLoaded(t, im, "kb-1", 2)
}

func TestTriggerBuildReplaceable_SupersedesOlderInFlightBuildAndClearsNodeState(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d2", []string{"c2"}, map[string][]float32{"c2": {0.0, 1.0}})

	ns := nodestate.New(nodestate.Options{})
	_ = ns.DataLanded("kb-1", 1)
	_ = ns.DataLanded("kb-1", 2)

	v1Entered := make(chan struct{})
	v1Cancelled := make(chan struct{})

	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onBuild: func(ctx context.Context, req *vecstorepb.BuildIndexRequest) error {
			if req.GetVersionId() == 1 {
				close(v1Entered)
				<-ctx.Done()
				close(v1Cancelled)
				return ctx.Err()
			}
			return nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:      4,
		LoadWaitTimeout:  5 * time.Second,
		IndexDataDir:     t.TempDir(),
		BuildConcurrency: 2,
		BuildState:       ns,
	})
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuildReplaceable v1: %v", err)
	}
	<-v1Entered

	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuildReplaceable v2: %v", err)
	}

	select {
	case <-v1Cancelled:
	case <-time.After(3 * time.Second):
		t.Fatalf("expected in-flight replaceable v1 build to be cancelled when v2 was scheduled")
	}

	waitIndexLoaded(t, im, "kb-1", 2)
	if st := ns.VersionState("kb-1", 1); st != nodestate.VersionDataPresent {
		t.Fatalf("superseded v1 nodestate = %s, want DATA_PRESENT (must not remain stuck in BUILDING)", st)
	}
	if _, open := im.BuildCircuitOpen("kb-1", 1); open {
		t.Fatalf("superseded v1 must not trip the build failure circuit breaker")
	}
}

// Regression test for PR #23 stability finding: if a superseded build is still
// running abortRewrite/Drop cleanup, a fresh build for the exact same (kb, v)
// must wait for the old cleanup to finish before calling Build on vecstore.
func TestTriggerBuildReplaceable_SameKeyRebuildSerializesBehindSupersededDrop(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d2", []string{"c2"}, map[string][]float32{"c2": {0.0, 1.0}})

	v1EnteredSave := make(chan struct{})
	dropStarted := make(chan struct{})
	releaseDrop := make(chan struct{})

	var (
		mu           sync.Mutex
		v1BuildCount int
		events       []string
	)

	vc := newMockVectorIndexClient()
	wrapped := &interceptingMockVecClient{
		mockVectorIndexClient: vc,
		onBuild: func(_ context.Context, req *vecstorepb.BuildIndexRequest) error {
			if req.GetVersionId() == 1 {
				mu.Lock()
				v1BuildCount++
				n := v1BuildCount
				events = append(events, fmt.Sprintf("build-%d", n))
				mu.Unlock()
			}
			return nil
		},
		onSave: func(ctx context.Context, req *vecstorepb.SaveIndexRequest) error {
			if req.GetVersionId() == 1 {
				mu.Lock()
				n := v1BuildCount
				mu.Unlock()
				if n == 1 {
					close(v1EnteredSave)
					<-ctx.Done()
					return ctx.Err()
				}
			}
			return nil
		},
		onDrop: func(_ context.Context, req *vecstorepb.DropIndexRequest) error {
			if req.GetVersionId() == 1 {
				mu.Lock()
				events = append(events, "drop-1-start")
				mu.Unlock()
				select {
				case <-dropStarted:
				default:
					close(dropStarted)
				}
				<-releaseDrop
				mu.Lock()
				events = append(events, "drop-1-end")
				mu.Unlock()
			}
			return nil
		},
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:      4,
		LoadWaitTimeout:  5 * time.Second,
		IndexDataDir:     t.TempDir(),
		BuildConcurrency: 3,
	})
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()
	var closeDropOnce sync.Once
	closeDrop := func() { closeDropOnce.Do(func() { close(releaseDrop) }) }
	defer closeDrop()

	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuildReplaceable v1: %v", err)
	}
	<-v1EnteredSave

	// Supersede v1 with v2 -> triggers abortRewrite/Drop for v1.
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuildReplaceable v2: %v", err)
	}
	<-dropStarted

	// Immediately schedule a fresh non-replaceable build for v1 while old Drop is blocked.
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1 rebuild: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	// New build-2 must NOT have started before drop-1 finishes.
	mu.Lock()
	gotCount := v1BuildCount
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if gotCount != 1 {
		t.Fatalf("v1 build-2 started before superseded drop-1 finished! events=%v", gotEvents)
	}

	closeDrop()
	waitIndexLoaded(t, im, "kb-1", 1)
	waitIndexLoaded(t, im, "kb-1", 2)

	mu.Lock()
	defer mu.Unlock()
	want := []string{"build-1", "drop-1-start", "drop-1-end", "build-2"}
	if len(events) != len(want) {
		t.Fatalf("event order = %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("event order = %v, want %v", events, want)
		}
	}
}

type interceptingMockVecClient struct {
	*mockVectorIndexClient
	onBuild  func(ctx context.Context, req *vecstorepb.BuildIndexRequest) error
	onSave   func(ctx context.Context, req *vecstorepb.SaveIndexRequest) error
	onDrop   func(ctx context.Context, req *vecstorepb.DropIndexRequest) error
	onSearch func(ctx context.Context, req *vecstorepb.SearchIndexRequest) (*vecstorepb.SearchIndexResponse, error)
}

func (c *interceptingMockVecClient) Build(ctx context.Context, req *vecstorepb.BuildIndexRequest, opts ...grpc.CallOption) (*vecstorepb.BuildIndexResponse, error) {
	if c.onBuild != nil {
		if err := c.onBuild(ctx, req); err != nil {
			return nil, err
		}
	}
	return c.mockVectorIndexClient.Build(ctx, req, opts...)
}

func (c *interceptingMockVecClient) Save(ctx context.Context, req *vecstorepb.SaveIndexRequest, opts ...grpc.CallOption) (*vecstorepb.SaveIndexResponse, error) {
	if c.onSave != nil {
		if err := c.onSave(ctx, req); err != nil {
			return nil, err
		}
	}
	return c.mockVectorIndexClient.Save(ctx, req, opts...)
}

func (c *interceptingMockVecClient) Drop(ctx context.Context, req *vecstorepb.DropIndexRequest, opts ...grpc.CallOption) (*vecstorepb.DropIndexResponse, error) {
	if c.onDrop != nil {
		if err := c.onDrop(ctx, req); err != nil {
			return nil, err
		}
	}
	return c.mockVectorIndexClient.Drop(ctx, req, opts...)
}

func (c *interceptingMockVecClient) Search(ctx context.Context, req *vecstorepb.SearchIndexRequest, opts ...grpc.CallOption) (*vecstorepb.SearchIndexResponse, error) {
	if c.onSearch != nil {
		return c.onSearch(ctx, req)
	}
	return c.mockVectorIndexClient.Search(ctx, req, opts...)
}
