package index

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	vecstorepb "stratum/api/proto/vecstore"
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

	// Build only v1 and persist its files; v2 is intentionally skipped (never materialized).
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	writeFile(t, im.indexPath("kb-1", 1), "base-index")
	writeFile(t, im.sidecarPath("kb-1", 1), "base-sidecar")
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 2
	vc.mu.Unlock()

	// Building v3 should walk past unmaterialized v2 and append onto v1.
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

func TestBuildPool_CoalescesStaleReplaceableBuilds(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan int64, 10)
	var (
		mu       sync.Mutex
		executed []int64
	)
	pool := newBuildPool(1, func(r buildRequest) {
		started <- r.versionID
		if r.versionID == 100 {
			<-gate
		}
		mu.Lock()
		executed = append(executed, r.versionID)
		mu.Unlock()
	}, nil)

	// Block the single worker with an unrelated KB build.
	pool.Submit(buildRequest{kbID: "kb-other", versionID: 100, priority: BuildPriorityInteractive})
	<-started

	// Queue replaceable v2, non-replaceable pinned v1, replaceable v3, replaceable v4 for kb-1.
	pool.Submit(buildRequest{kbID: "kb-1", versionID: 2, priority: BuildPriorityInteractive, replaceable: true})
	pool.Submit(buildRequest{kbID: "kb-1", versionID: 1, priority: BuildPriorityInteractive, replaceable: false})
	pool.Submit(buildRequest{kbID: "kb-1", versionID: 3, priority: BuildPriorityInteractive, replaceable: true})
	pool.Submit(buildRequest{kbID: "kb-1", versionID: 4, priority: BuildPriorityInteractive, replaceable: true})

	close(gate)
	pool.Close()

	mu.Lock()
	defer mu.Unlock()
	// v2 and v3 must be pruned; pinned v1 and latest v4 must run.
	want := []int64{100, 1, 4}
	if len(executed) != len(want) {
		t.Fatalf("executed = %v, want %v", executed, want)
	}
	for i := range want {
		if executed[i] != want[i] {
			t.Fatalf("executed = %v, want %v", executed, want)
		}
	}
}

func TestTriggerBuildReplaceable_SupersedesOlderInFlightBuild(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d1", []string{"c1"}, map[string][]float32{"c1": {1.0, 0.0}})
	ds.addDoc(2, "d2", []string{"c2"}, map[string][]float32{"c2": {0.0, 1.0}})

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
	})
	im.vectorIndexClient = wrapped
	defer func() { _ = im.Close() }()

	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuildReplaceable v1: %v", err)
	}
	<-v1Entered

	// Scheduling v2 should cancel in-flight replaceable v1 and build v2 cleanly.
	if err := im.TriggerBuildReplaceable(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuildReplaceable v2: %v", err)
	}

	select {
	case <-v1Cancelled:
	case <-time.After(3 * time.Second):
		t.Fatalf("expected in-flight replaceable v1 build to be cancelled when v2 was scheduled")
	}

	waitIndexLoaded(t, im, "kb-1", 2)
	if im.Resident("kb-1", 1) {
		t.Fatalf("superseded v1 must not remain resident")
	}
}

type interceptingMockVecClient struct {
	*mockVectorIndexClient
	onBuild  func(ctx context.Context, req *vecstorepb.BuildIndexRequest) error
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

func (c *interceptingMockVecClient) Search(ctx context.Context, req *vecstorepb.SearchIndexRequest, opts ...grpc.CallOption) (*vecstorepb.SearchIndexResponse, error) {
	if c.onSearch != nil {
		return c.onSearch(ctx, req)
	}
	return c.mockVectorIndexClient.Search(ctx, req, opts...)
}
