package client

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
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

	// Invalid keys (empty KB or non-positive version) must be ignored cleanly.
	if _, ok, err := cache.Get(ctx, QueryCacheKey{KnowledgeBaseID: "", VersionID: 1}); err != nil || ok {
		t.Fatalf("expected miss for empty kb")
	}
	if err := cache.Put(ctx, QueryCacheKey{KnowledgeBaseID: "kb-a", VersionID: 0}, &pb.QueryResponse{}); err != nil {
		t.Fatalf("unexpected error putting version 0: %v", err)
	}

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

	// Invalidate whole KB and Clear.
	_ = cache.InvalidateKB("kb-b")
	stats, _ := cache.Stats()
	if stats.Entries != 0 {
		t.Fatalf("expected 0 entries after invalidate, got %d", stats.Entries)
	}
	_ = cache.Put(ctx, k1, &pb.QueryResponse{VersionId: 1})
	_ = cache.Clear()
	stats, _ = cache.Stats()
	if stats.Entries != 0 {
		t.Fatalf("expected 0 entries after Clear, got %d", stats.Entries)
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

	// Different threshold (unset vs 0.0 vs 0.5) must produce distinct keys.
	zero := float32(0)
	reqNoTh := &pb.QueryRequest{
		KnowledgeBaseId: "kb-disk",
		Vector:          []float32{0.1, 0.2, 0.3},
		TopK:            3,
		Aggregation:     pb.AggregationMethod_AGGREGATION_METHOD_MAX,
	}
	reqZeroTh := &pb.QueryRequest{
		KnowledgeBaseId: "kb-disk",
		Vector:          []float32{0.1, 0.2, 0.3},
		TopK:            3,
		Threshold:       &zero,
		Aggregation:     pb.AggregationMethod_AGGREGATION_METHOD_MAX,
	}
	if NewQueryCacheKey(reqNoTh, 7).Digest() == NewQueryCacheKey(reqZeroTh, 7).Digest() {
		t.Fatalf("unset threshold must not collide with explicit threshold=0")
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

// TestDiskQueryCache_CorruptEntrySelfHeals mirrors Go's cmd/go/internal/cache
// corruption recovery tests: truncated or malformed files on disk must degrade
// to a clean cache miss, remove the bad entry, and allow subsequent Put recovery.
func TestDiskQueryCache_CorruptEntrySelfHeals(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskQueryCache(filepath.Join(t.TempDir(), "qcache"), 16)
	if err != nil {
		t.Fatalf("NewDiskQueryCache: %v", err)
	}

	req := &pb.QueryRequest{KnowledgeBaseId: "kb-corrupt", Vector: []float32{1, 2}, TopK: 2}
	key := NewQueryCacheKey(req, 3)
	if err := cache.Put(ctx, key, &pb.QueryResponse{VersionId: 3, Results: []*pb.QueryResult{{DocId: "good"}}}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Overwrite the cached file with truncated/corrupt JSON.
	p := cache.entryPath(key)
	if err := os.WriteFile(p, []byte(`{"version_id": 3, "results": [`), 0o644); err != nil {
		t.Fatalf("corrupt file: %v", err)
	}

	got, ok, err := cache.Get(ctx, key)
	if err != nil || ok || got != nil {
		t.Fatalf("corrupt entry must return clean miss: got=%v ok=%v err=%v", got, ok, err)
	}
	if _, statErr := os.Stat(p); !os.IsNotExist(statErr) {
		t.Fatalf("expected corrupt file to be removed, stat err=%v", statErr)
	}

	// Subsequent Put restores the entry cleanly.
	if err := cache.Put(ctx, key, &pb.QueryResponse{VersionId: 3, Results: []*pb.QueryResult{{DocId: "healed"}}}); err != nil {
		t.Fatalf("Put after heal: %v", err)
	}
	got, ok, err = cache.Get(ctx, key)
	if err != nil || !ok || got.GetResults()[0].GetDocId() != "healed" {
		t.Fatalf("expected healed hit, got=%v ok=%v err=%v", got, ok, err)
	}
}

// TestDiskQueryCache_ConcurrentAtomicAccess mirrors Go's cmd/go/internal/cache
// concurrency tests: simultaneous Put/Get/Invalidate/Stats across goroutines
// must never observe torn reads or leave lingering temp files.
func TestDiskQueryCache_ConcurrentAtomicAccess(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskQueryCache(filepath.Join(t.TempDir(), "qcache"), 8)
	if err != nil {
		t.Fatalf("NewDiskQueryCache: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				ver := int64((worker+i)%4 + 1)
				req := &pb.QueryRequest{
					KnowledgeBaseId: fmt.Sprintf("kb-%d", worker%2),
					Vector:          []float32{float32(worker), float32(i)},
					TopK:            3,
				}
				key := NewQueryCacheKey(req, ver)
				_ = cache.Put(ctx, key, &pb.QueryResponse{
					VersionId: ver,
					Results:   []*pb.QueryResult{{DocId: fmt.Sprintf("doc-%d-%d", worker, i), Score: 0.5}},
				})
				if resp, ok, err := cache.Get(ctx, key); err != nil {
					t.Errorf("concurrent Get error: %v", err)
				} else if ok && resp.GetVersionId() != ver {
					t.Errorf("torn/mismatched version: want %d got %d", ver, resp.GetVersionId())
				}
				if i%7 == 0 {
					_, _ = cache.Stats()
				}
			}
		}(g)
	}
	wg.Wait()

	stats, err := cache.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Entries > 8 {
		t.Fatalf("expected capacity bound <= 8, got %d", stats.Entries)
	}

	// Ensure no leftover .tmp-* files remain after atomic renames.
	_ = filepath.WalkDir(cache.Dir(), func(path string, d os.DirEntry, walkErr error) error {
		if walkErr == nil && !d.IsDir() && strings.HasPrefix(d.Name(), ".tmp-") {
			t.Errorf("lingering temp file: %s", path)
		}
		return nil
	})
}

func TestClientQueryWithOptions_CacheAndAuthSemantics(t *testing.T) {
	ctx := context.Background()
	srv := &fakeQueryServer{
		versionID:  4,
		resultDocs: []*pb.QueryResult{{DocId: "d1", Score: 0.9}},
	}
	cache := NewMemoryQueryCache(16)
	c := dialFakeQuery(t, srv, "secret-token", cache)

	// 0. Negative version_id must be rejected instead of falling back to active version.
	if _, _, err := c.QueryWithOptions(ctx, QueryOptions{
		KnowledgeBaseID: "kb-1",
		VersionID:       -1,
		Vector:          []float32{1, 0},
		TopK:            5,
	}); err == nil {
		t.Fatalf("expected error for negative version_id")
	}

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

func TestDial_RefusesPlaintextTokenToRemoteHostByDefault(t *testing.T) {
	stateDir := t.TempDir()

	// Remote address + token without opt-in must be rejected.
	if _, err := Dial("10.0.0.5:7009", stateDir, WithToken("tok-secret")); err == nil {
		t.Fatalf("expected Dial to refuse plaintext token to remote address")
	}

	// Remote address + token WITH explicit opt-in succeeds (lazy gRPC dial).
	c, err := Dial("10.0.0.5:7009", stateDir, WithToken("tok-secret"), WithAllowInsecureToken(true))
	if err != nil {
		t.Fatalf("expected Dial with WithAllowInsecureToken(true) to succeed: %v", err)
	}
	_ = c.Close()

	// Loopback address + token is allowed by default.
	c2, err := Dial("127.0.0.1:7009", stateDir, WithToken("tok-secret"))
	if err != nil {
		t.Fatalf("expected Dial to loopback with token to succeed: %v", err)
	}
	_ = c2.Close()

	// isLoopbackAddr covers localhost and IPv6 ::1.
	for _, addr := range []string{"localhost:7009", "[::1]:7009", "127.0.0.1:7009"} {
		if !isLoopbackAddr(addr) {
			t.Errorf("expected %q to be detected as loopback", addr)
		}
	}
	for _, addr := range []string{"10.0.0.5:7009", "stratum.example.com:7009"} {
		if isLoopbackAddr(addr) {
			t.Errorf("expected %q not to be loopback", addr)
		}
	}
}

func TestClient_SubmitWithParentAndResendPreservesParent(t *testing.T) {
	ctx := context.Background()
	cluster := newFakeCluster()
	c := newTestClient(t, cluster)

	rec, err := c.SubmitWithParent(ctx, "kb-1", 7, []Change{{Op: "ADD", DocID: "d1", Content: "body"}})
	if err != nil {
		t.Fatalf("SubmitWithParent: %v", err)
	}
	if rec.ParentVersionID != 7 {
		t.Fatalf("expected ParentVersionID=7 in local record, got %d", rec.ParentVersionID)
	}
	if len(cluster.versionCalls) != 1 || cluster.versionCalls[0].GetParentVersionId() != 7 {
		t.Fatalf("expected ParentVersionId=7 in CreateVersion RPC, got %+v", cluster.versionCalls)
	}

	if _, err := c.Resend(ctx, rec.ID); err != nil {
		t.Fatalf("Resend: %v", err)
	}
	if len(cluster.versionCalls) != 2 || cluster.versionCalls[1].GetParentVersionId() != 7 {
		t.Fatalf("expected Resend to preserve ParentVersionId=7, got %d", cluster.versionCalls[1].GetParentVersionId())
	}

	if _, err := c.SubmitWithParent(ctx, "kb-1", -1, []Change{{Op: "ADD", DocID: "d2", Content: "x"}}); err == nil {
		t.Fatalf("expected negative parent_version_id to fail")
	}

	// Settled/discarded records must be refused before sending another RPC.
	if err := c.Discard(ctx, rec.ID); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if _, err := c.Resend(ctx, rec.ID); err == nil {
		t.Fatalf("expected Resend on settled/discarded record to fail")
	}
	if len(cluster.versionCalls) != 2 {
		t.Fatalf("Resend on settled record must not send RPC, got %d calls", len(cluster.versionCalls))
	}
}

func TestStore_ConcurrentUpsertPreservesAllRecords(t *testing.T) {
	dir := t.TempDir()
	const workers = 6
	const perWorker = 8

	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			store, err := NewStore(dir)
			if err != nil {
				errs <- err
				return
			}
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("req-%d-%d", worker, i)
				if err := store.Upsert(PendingWrite{
					ID:              id,
					KnowledgeBaseID: "kb-1",
					ClientRequestID: id,
					VersionID:       int64(worker*100 + i + 1),
					SubmittedAt:     time.Now(),
				}); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Upsert error: %v", err)
	}

	store, err := NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	records, err := store.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(records) != workers*perWorker {
		t.Fatalf("expected %d records without lost updates, got %d", workers*perWorker, len(records))
	}
}
