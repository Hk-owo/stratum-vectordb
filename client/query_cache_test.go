package client

import (
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	pb "stratum/api/proto/stratum"
)

type fakeQueryServer struct {
	pb.UnimplementedQueryServiceServer

	mu         sync.Mutex
	calls      int
	lastAuth   string
	versionID  int64
	degraded   bool
	resultDocs []*pb.QueryResult
}

func (f *fakeQueryServer) Query(ctx context.Context, req *pb.QueryRequest) (*pb.QueryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("authorization"); len(vals) > 0 {
			f.lastAuth = vals[0]
		}
	}
	ver := f.versionID
	if req.VersionId != nil && *req.VersionId > 0 {
		ver = *req.VersionId
	}
	return &pb.QueryResponse{
		Results:         f.resultDocs,
		VersionId:       ver,
		StorageDegraded: f.degraded,
	}, nil
}

func dialFakeQuery(t *testing.T, srv *fakeQueryServer, token string, cache QueryCache) *Client {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	pb.RegisterQueryServiceServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	return &Client{
		conn:  conn,
		query: pb.NewQueryServiceClient(conn),
		store: store,
		token: token,
		cache: cache,
		now:   time.Now,
		newID: newRequestID,
	}
}

func TestMemoryQueryCache_LifecycleAndEviction(t *testing.T) {
	ctx := context.Background()
	cache := NewMemoryQueryCache(2)

	req1 := &pb.QueryRequest{KnowledgeBaseId: "kb-a", Vector: []float32{1, 2}, TopK: 5}
	req2 := &pb.QueryRequest{KnowledgeBaseId: "kb-a", Vector: []float32{3, 4}, TopK: 5}
	req3 := &pb.QueryRequest{KnowledgeBaseId: "kb-b", Vector: []float32{5, 6}, TopK: 5}

	k1 := NewQueryCacheKey(req1, 1)
	k2 := NewQueryCacheKey(req2, 2)
	k3 := NewQueryCacheKey(req3, 1)

	if _, ok, err := cache.Get(ctx, k1); err != nil || ok {
		t.Fatalf("expected miss, got ok=%v err=%v", ok, err)
	}
	_ = cache.Put(ctx, k1, &pb.QueryResponse{VersionId: 1, Results: []*pb.QueryResult{{DocId: "d1", Score: 0.9}}})
	_ = cache.Put(ctx, k2, &pb.QueryResponse{VersionId: 2, Results: []*pb.QueryResult{{DocId: "d2", Score: 0.8}}})

	got, ok, err := cache.Get(ctx, k1)
	if err != nil || !ok || len(got.Results) != 1 || got.Results[0].DocId != "d1" {
		t.Fatalf("unexpected hit: ok=%v err=%v resp=%v", ok, err, got)
	}
	// Mutating returned response must not corrupt cached copy.
	got.Results[0].DocId = "mutated"
	got2, _, _ := cache.Get(ctx, k1)
	if got2.Results[0].DocId != "d1" {
		t.Fatalf("cache was mutated through returned pointer")
	}

	// Inserting k3 evicts oldest (k1).
	_ = cache.Put(ctx, k3, &pb.QueryResponse{VersionId: 1})
	if _, ok, _ := cache.Get(ctx, k1); ok {
		t.Fatalf("expected k1 to be evicted")
	}
	if _, ok, _ := cache.Get(ctx, k2); !ok {
		t.Fatalf("expected k2 to remain cached")
	}

	// Invalidate single version.
	_ = cache.InvalidateVersion("kb-a", 2)
	if _, ok, _ := cache.Get(ctx, k2); ok {
		t.Fatalf("expected k2 invalidated")
	}
	if _, ok, _ := cache.Get(ctx, k3); !ok {
		t.Fatalf("expected kb-b/v1 untouched")
	}

	// Invalidate whole KB.
	_ = cache.InvalidateKB("kb-b")
	stats, _ := cache.Stats()
	if stats.Entries != 0 {
		t.Fatalf("expected 0 entries after invalidate, got %d", stats.Entries)
	}
}

func TestDiskQueryCache_PersistAndInvalidate(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "qcache")

	cache, err := NewDiskQueryCache(dir, 10)
	if err != nil {
		t.Fatalf("NewDiskQueryCache: %v", err)
	}

	th := float32(0.5)
	req := &pb.QueryRequest{
		KnowledgeBaseId: "kb-disk",
		Vector:          []float32{0.1, 0.2, 0.3},
		TopK:            3,
		Threshold:       &th,
		Aggregation:     pb.AggregationMethod_AGGREGATION_METHOD_MAX,
	}
	key := NewQueryCacheKey(req, 7)
	want := &pb.QueryResponse{
		VersionId: 7,
		Results:   []*pb.QueryResult{{DocId: "doc-7", Content: "hello", Score: 0.95}},
	}
	if err := cache.Put(ctx, key, want); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Re-open from disk to confirm persistence across processes.
	reopened, err := NewDiskQueryCache(dir, 10)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got, ok, err := reopened.Get(ctx, key)
	if err != nil || !ok {
		t.Fatalf("expected disk hit, got ok=%v err=%v", ok, err)
	}
	if got.GetVersionId() != 7 || len(got.GetResults()) != 1 || got.GetResults()[0].GetDocId() != "doc-7" {
		t.Fatalf("unexpected cached payload: %+v", got)
	}

	// Different threshold (unset vs 0.5) must produce a different key.
	reqNoTh := &pb.QueryRequest{
		KnowledgeBaseId: "kb-disk",
		Vector:          []float32{0.1, 0.2, 0.3},
		TopK:            3,
		Aggregation:     pb.AggregationMethod_AGGREGATION_METHOD_MAX,
	}
	if _, ok, _ := reopened.Get(ctx, NewQueryCacheKey(reqNoTh, 7)); ok {
		t.Fatalf("unset threshold must not collide with threshold=0.5")
	}

	stats, err := reopened.Stats()
	if err != nil || stats.Entries != 1 || stats.Bytes == 0 {
		t.Fatalf("unexpected stats: %+v err=%v", stats, err)
	}

	if err := reopened.InvalidateVersion("kb-disk", 7); err != nil {
		t.Fatalf("InvalidateVersion: %v", err)
	}
	if _, ok, _ := reopened.Get(ctx, key); ok {
		t.Fatalf("expected miss after InvalidateVersion")
	}
}

func TestClientQueryWithOptions_CacheAndAuthSemantics(t *testing.T) {
	ctx := context.Background()
	srv := &fakeQueryServer{
		versionID:  4,
		resultDocs: []*pb.QueryResult{{DocId: "d1", Score: 0.9}},
	}
	cache := NewMemoryQueryCache(16)
	c := dialFakeQuery(t, srv, "secret-token", cache)

	// 1. Unpinned query (VersionID=0) always hits server, and backfills cache under resp.VersionId (4).
	resp, hit, err := c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: "kb-1",
		Vector:          []float32{1, 0},
		TopK:            5,
	})
	if err != nil || hit || resp.GetVersionId() != 4 || srv.calls != 1 {
		t.Fatalf("step 1 failed: hit=%v ver=%d calls=%d err=%v", hit, resp.GetVersionId(), srv.calls, err)
	}
	if srv.lastAuth != "Bearer secret-token" {
		t.Fatalf("expected Bearer auth header, got %q", srv.lastAuth)
	}

	// 2. Second unpinned query STILL goes to server (active version may have moved).
	_, hit, err = c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: "kb-1",
		Vector:          []float32{1, 0},
		TopK:            5,
	})
	if err != nil || hit || srv.calls != 2 {
		t.Fatalf("step 2: unpinned query must not serve from cache: hit=%v calls=%d err=%v", hit, srv.calls, err)
	}

	// 3. Pinned query to version 4 hits the backfilled cache without another RPC.
	resp, hit, err = c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: "kb-1",
		VersionID:       4,
		Vector:          []float32{1, 0},
		TopK:            5,
	})
	if err != nil || !hit || srv.calls != 2 || len(resp.Results) != 1 {
		t.Fatalf("step 3: expected cache hit without RPC: hit=%v calls=%d err=%v", hit, srv.calls, err)
	}

	// 4. BypassCache forces RPC even when pinned.
	_, hit, err = c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: "kb-1",
		VersionID:       4,
		Vector:          []float32{1, 0},
		TopK:            5,
		BypassCache:     true,
	})
	if err != nil || hit || srv.calls != 3 {
		t.Fatalf("step 4: BypassCache must call server: hit=%v calls=%d err=%v", hit, srv.calls, err)
	}

	// 5. Degraded response must NOT be cached.
	srv.degraded = true
	_, hit, err = c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: "kb-1",
		VersionID:       5,
		Vector:          []float32{1, 0},
		TopK:            5,
	})
	if err != nil || hit || srv.calls != 4 {
		t.Fatalf("step 5 failed: hit=%v calls=%d err=%v", hit, srv.calls, err)
	}
	_, hit, err = c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: "kb-1",
		VersionID:       5,
		Vector:          []float32{1, 0},
		TopK:            5,
	})
	if err != nil || hit || srv.calls != 5 {
		t.Fatalf("step 5b: degraded response must not be cached: hit=%v calls=%d err=%v", hit, srv.calls, err)
	}
}
