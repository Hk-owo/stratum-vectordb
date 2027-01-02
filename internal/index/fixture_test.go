package index

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/types"
	"stratum/testutil"
)

// === Test doubles for IndexManagerImpl dependencies ===

// mockVectorIndexClient implements vecstorepb.VectorIndexServiceClient for tests.
type mockVectorIndexClient struct {
	mu             sync.Mutex
	built          map[indexKey][]types.SearchResult                                                            // stored results for Search
	buildErr       error                                                                                        // injectable build failure
	searchFn       func(kbID string, versionID int64, vector []float32, topK int) ([]types.SearchResult, error) // per-call override
	buildCalls     int                                                                                          // number of Build RPC invocations
	addChunksCalls int                                                                                          // number of AddChunks RPC invocations
	// §8.6(c) append reuse: how many times LoadForAppend was called, with
	// which base path, an injectable failure, and how many vectors the base
	// artifact should pretend to hold (the real vecstore reports the loaded
	// artifact's ntotal).
	loadForAppendCalls      int
	lastLoadForAppendPath   string
	loadForAppendErr        error
	loadForAppendBaseNtotal int64
	// chunk IDs passed to each AddChunks call, in order.
	addedChunkIDs [][]string
	// §8.6(c) deletion path: how many times RemoveChunks was called, with which
	// chunk ids, and an injectable failure.
	removeChunksCalls int
	removedChunkIDs   []string
	removeChunksErr   error
	// last Build RPC's quantizer fields, for asserting config forwarding.
	lastBuildRequest   *vecstorepb.BuildIndexRequest
	sealedBytes        int64
	lastBuildQuantizer vecstorepb.QuantizerTypeProto
	// memToReport, when > 0, is returned as the mem_bytes in Build /
	// AddChunks responses, simulating the vecstore's memory estimate.
	memToReport int64
	// H5: the Drop calls this node made, and an injectable failure for them.
	dropCalls int
	dropped   []indexKey
	dropErr   error
	dropFn    func(kbID string, versionID int64) error
	saveFn    func(kbID string, versionID int64, path string) error
	// Load calls, with the last path asked for — H5's re-load compensation goes
	// through Load, and a test needs to see both.
	loadCalls    int
	lastLoadPath string
}

func newMockVectorIndexClient() *mockVectorIndexClient {
	return &mockVectorIndexClient{built: make(map[indexKey][]types.SearchResult)}
}

func (m *mockVectorIndexClient) Build(_ context.Context, in *vecstorepb.BuildIndexRequest, _ ...grpc.CallOption) (*vecstorepb.BuildIndexResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buildErr != nil {
		return nil, m.buildErr
	}
	// Store chunk vectors as "built" with their IDs as search results
	key := indexKey{kbID: in.KbId, versionID: in.VersionId}
	results := make([]types.SearchResult, len(in.Chunks))
	for i, c := range in.Chunks {
		results[i] = types.SearchResult{ChunkID: c.ChunkId, Score: 1.0} // placeholder score
	}
	m.built[key] = results
	m.buildCalls++
	m.lastBuildRequest = in
	m.lastBuildQuantizer = in.Quantizer
	if m.memToReport > 0 {
		return &vecstorepb.BuildIndexResponse{MemBytes: m.memToReport}, nil
	}
	return &vecstorepb.BuildIndexResponse{}, nil
}

func (m *mockVectorIndexClient) AddChunks(_ context.Context, in *vecstorepb.AddChunksRequest, _ ...grpc.CallOption) (*vecstorepb.AddChunksResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buildErr != nil {
		return nil, m.buildErr
	}
	// Append to whatever Build already stored for this key, mirroring the
	// real vecstore's incremental-add semantics.
	key := indexKey{kbID: in.KbId, versionID: in.VersionId}
	results := m.built[key]
	for _, c := range in.Chunks {
		results = append(results, types.SearchResult{ChunkID: c.ChunkId, Score: 1.0})
	}
	m.built[key] = results
	m.addChunksCalls++
	ids := make([]string, 0, len(in.Chunks))
	for _, c := range in.Chunks {
		ids = append(ids, c.ChunkId)
	}
	m.addedChunkIDs = append(m.addedChunkIDs, ids)
	if m.memToReport > 0 {
		return &vecstorepb.AddChunksResponse{MemBytes: m.memToReport}, nil
	}
	return &vecstorepb.AddChunksResponse{}, nil
}

func (m *mockVectorIndexClient) Search(_ context.Context, in *vecstorepb.SearchIndexRequest, _ ...grpc.CallOption) (*vecstorepb.SearchIndexResponse, error) {
	m.mu.Lock()
	if m.searchFn != nil {
		fn := m.searchFn
		m.mu.Unlock()
		results, err := fn(in.KbId, in.VersionId, in.Vector, int(in.TopK))
		if err != nil {
			return nil, err
		}
		resp := &vecstorepb.SearchIndexResponse{}
		for _, r := range results {
			resp.Results = append(resp.Results, &vecstorepb.SearchResultProto{ChunkId: r.ChunkID, Score: r.Score})
		}
		return resp, nil
	}
	key := indexKey{kbID: in.KbId, versionID: in.VersionId}
	stored, ok := m.built[key]
	m.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no built index for %s/%d", in.KbId, in.VersionId)
	}
	// Simple "search": return stored results, truncated to topK
	limit := int(in.TopK)
	if limit > len(stored) {
		limit = len(stored)
	}
	resp := &vecstorepb.SearchIndexResponse{}
	for i := 0; i < limit; i++ {
		resp.Results = append(resp.Results, &vecstorepb.SearchResultProto{
			ChunkId: stored[i].ChunkID,
			Score:   stored[i].Score,
		})
	}
	return resp, nil
}

func (m *mockVectorIndexClient) Save(_ context.Context, in *vecstorepb.SaveIndexRequest, _ ...grpc.CallOption) (*vecstorepb.SaveIndexResponse, error) {
	m.mu.Lock()
	fn := m.saveFn
	sealed := m.sealedBytes
	m.mu.Unlock()
	if fn != nil {
		if err := fn(in.KbId, in.VersionId, in.Path); err != nil {
			return nil, err
		}
	}
	return &vecstorepb.SaveIndexResponse{MemBytes: sealed}, nil
}

func (m *mockVectorIndexClient) Load(_ context.Context, in *vecstorepb.LoadIndexRequest, _ ...grpc.CallOption) (*vecstorepb.LoadIndexResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loadCalls++
	m.lastLoadPath = in.Path
	if _, ok := m.built[indexKey{kbID: in.KbId, versionID: in.VersionId}]; !ok {
		// Mirrors the real vecstore: loading a never-built index fails.
		return nil, status.Error(codes.NotFound, "no index built or loaded")
	}
	if m.memToReport > 0 {
		return &vecstorepb.LoadIndexResponse{MemBytes: m.memToReport}, nil
	}
	return &vecstorepb.LoadIndexResponse{}, nil
}

// LoadForAppend mirrors the real vecstore's §8.6(c) entry point: it reads a
// persisted artifact as the starting point of a build, so the target key ends
// up "built" (and therefore appendable) without a Build RPC. baseNtotal is
// what a test wants the base artifact to pretend it holds.
func (m *mockVectorIndexClient) LoadForAppend(_ context.Context, in *vecstorepb.LoadIndexForAppendRequest, _ ...grpc.CallOption) (*vecstorepb.LoadIndexForAppendResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Counted before the injectable failure: the counter means "attempts",
	// which is what a test asserting a fallback wants to see.
	m.loadForAppendCalls++
	if m.loadForAppendErr != nil {
		return nil, m.loadForAppendErr
	}
	m.lastLoadForAppendPath = in.Path
	if _, ok := m.built[indexKey{kbID: in.KbId, versionID: in.VersionId}]; !ok {
		m.built[indexKey{kbID: in.KbId, versionID: in.VersionId}] = nil
	}
	return &vecstorepb.LoadIndexForAppendResponse{BaseNtotal: m.loadForAppendBaseNtotal}, nil
}

func (m *mockVectorIndexClient) ExistsIndex(_ context.Context, in *vecstorepb.ExistsIndexRequest, _ ...grpc.CallOption) (*vecstorepb.ExistsIndexResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.built[indexKey{kbID: in.KbId, versionID: in.VersionId}]
	return &vecstorepb.ExistsIndexResponse{Exists: ok}, nil
}

func (m *mockVectorIndexClient) Reset(_ context.Context, _ *vecstorepb.ResetIndexRequest, _ ...grpc.CallOption) (*vecstorepb.ResetIndexResponse, error) {
	return &vecstorepb.ResetIndexResponse{}, nil
}

// Drop mirrors the real vecstore's H5 reclamation: the resident index for the key
// goes away. It records who was told to drop what, so a test can assert that
// pruning the manager's own view also frees the vecstore's object.
func (m *mockVectorIndexClient) Drop(_ context.Context, in *vecstorepb.DropIndexRequest, _ ...grpc.CallOption) (*vecstorepb.DropIndexResponse, error) {
	m.mu.Lock()
	m.dropCalls++
	key := indexKey{kbID: in.KbId, versionID: in.VersionId}
	m.dropped = append(m.dropped, key)
	fn := m.dropFn
	dropErr := m.dropErr
	m.mu.Unlock()
	// Deliberately NOT deleting m.built here. The real vecstore's Drop releases the
	// in-memory index object; the artifact that Save wrote stays on disk and Load
	// rebuilds from it. This mock has no disk, so keeping the entry is what makes
	// "evict, then search again" behave like production — which is exactly the path
	// L6 of docs/参考/code-review-2026-10-18.md made reachable (Evict now drops).
	if fn != nil {
		if err := fn(in.KbId, in.VersionId); err != nil {
			return nil, err
		}
	}
	if dropErr != nil {
		return nil, dropErr
	}
	return &vecstorepb.DropIndexResponse{}, nil
}

// RemoveChunks mirrors the real vecstore's §8.6(c) deletion path: it reports
// the requested ids as removed (a graph-free index can drop all of them) and
// the resulting vector count.
func (m *mockVectorIndexClient) RemoveChunks(_ context.Context, in *vecstorepb.RemoveChunksRequest, _ ...grpc.CallOption) (*vecstorepb.RemoveChunksResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removeChunksCalls++
	if m.removeChunksErr != nil {
		return nil, m.removeChunksErr
	}
	m.removedChunkIDs = append(m.removedChunkIDs, in.ChunkIds...)
	removed := int64(len(in.ChunkIds))
	return &vecstorepb.RemoveChunksResponse{
		Removed: removed,
		Ntotal:  m.loadForAppendBaseNtotal - removed,
	}, nil
}

// docSource is a test double providing VersionDocList + ChunkDocMapper + ChunkStore
// data for IndexManagerImpl builds.
type docSource struct {
	mu      sync.Mutex
	docs    map[int64][]string   // versionID -> []docID
	chunks  map[string][]string  // docID -> []chunkID
	vectors map[string][]float32 // chunkID -> vector
	// missing counts down the reads of a chunk whose vector has not landed yet:
	// each read while the counter is positive answers NOT FOUND, the way vecstore
	// does for a key it does not have yet. Zero (the default) means the vector is
	// there — this is how a test builds "the build raced the data sync".
	missing map[string]int
}

func newDocSource() *docSource {
	return &docSource{
		docs:    make(map[int64][]string),
		chunks:  make(map[string][]string),
		vectors: make(map[string][]float32),
		missing: make(map[string]int),
	}
}

func (d *docSource) ListDocIDs(_ context.Context, kbID string, versionID int64) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.docs[versionID]...), nil
}

func (d *docSource) ListChunkIDsByDocs(_ context.Context, kbID string, docIDs []string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	seen := make(map[string]bool)
	var out []string
	for _, docID := range docIDs {
		for _, chunkID := range d.chunks[docID] {
			if !seen[chunkID] {
				seen[chunkID] = true
				out = append(out, chunkID)
			}
		}
	}
	return out, nil
}

func (d *docSource) ReadChunkVector(_ context.Context, kbID, chunkID string) ([]float32, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := d.missing[chunkID]; n > 0 {
		d.missing[chunkID] = n - 1
		return nil, status.Error(codes.NotFound, "NotFound: ")
	}
	v, ok := d.vectors[chunkID]
	if !ok {
		return nil, fmt.Errorf("chunk %s not found", chunkID)
	}
	return v, nil
}

func (d *docSource) addDoc(versionID int64, docID string, chunkIDs []string, vectors map[string][]float32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.docs[versionID] = append(d.docs[versionID], docID)
	d.chunks[docID] = append([]string(nil), chunkIDs...)
	for k, v := range vectors {
		d.vectors[k] = v
	}
}

// waitIndexLoaded blocks until (kbID, versionID)'s build has finished and
// claimed its in-memory entry.
func waitIndexLoaded(t *testing.T, im *IndexManagerImpl, kbID string, versionID int64) {
	t.Helper()
	if !testutil.Eventually(5*time.Second, func() bool { return im.IsLoaded(kbID, versionID) }) {
		t.Fatalf("version %s/%d was never built", kbID, versionID)
	}
}

// waitGraphFreeShape blocks until (kbID, versionID) is recorded as built
// graph-free, failing the test on timeout.
func waitGraphFreeShape(t *testing.T, im *IndexManagerImpl, kbID string, versionID int64) {
	t.Helper()
	key := indexKey{kbID, versionID}
	if !testutil.Eventually(5*time.Second, func() bool {
		im.mu.Lock()
		defer im.mu.Unlock()
		return im.builtGraphFree[key]
	}) {
		t.Fatalf("version %s/%d was never reshaped graph-free", kbID, versionID)
	}
}

// waitGraphHotShape waits for versionID's shape to stop being graph-free.
func waitGraphHotShape(t *testing.T, im *IndexManagerImpl, kbID string, versionID int64) {
	t.Helper()
	key := indexKey{kbID, versionID}
	if !testutil.Eventually(5*time.Second, func() bool {
		im.mu.Lock()
		defer im.mu.Unlock()
		return !im.builtGraphFree[key]
	}) {
		t.Fatalf("version %s/%d never got its graph back", kbID, versionID)
	}
}

// waitForNoBuildsInFlight 等到没有构建在进行（loading 表清空）。
func waitForNoBuildsInFlight(t *testing.T, im *IndexManagerImpl) {
	t.Helper()
	if !testutil.Eventually(10*time.Second, func() bool {
		im.mu.Lock()
		defer im.mu.Unlock()
		return len(im.loading) == 0
	}) {
		t.Fatal("a build stayed in flight")
	}
}

func newTestManager(t *testing.T, vc *mockVectorIndexClient, ds *docSource, cfg IndexManagerConfig, opts ...IndexManagerOption) *IndexManagerImpl {
	t.Helper()
	im := NewIndexManager(cfg, opts...)
	t.Cleanup(func() {
		if err := im.Close(); err != nil {
			t.Error(err)
		}
	})
	im.vectorIndexClient = vc
	im.listDocIDs = ds.ListDocIDs
	im.listChunkIDsByDocs = ds.ListChunkIDsByDocs
	im.readChunkVector = ds.ReadChunkVector
	return im
}
