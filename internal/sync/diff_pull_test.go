package sync

import (
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/chunkdoc"
	"stratum/internal/chunkstore"
	"stratum/internal/docstore"
	"stratum/internal/gcbarrier"
	"stratum/internal/types"
	"stratum/internal/versiondoc"
)

type countingEncodedReader struct {
	mu      sync.Mutex
	vectors map[string][]byte
	reads   atomic.Int64
}

func (r *countingEncodedReader) ReadEncoded(_ context.Context, req *vecstorepb.ReadChunkRequest, _ ...grpc.CallOption) (*vecstorepb.EncodedVector, error) {
	r.reads.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.vectors[req.GetKey()]
	if !ok {
		return nil, status.Error(codes.NotFound, "chunk not found")
	}
	return &vecstorepb.EncodedVector{Value: append([]byte(nil), v...)}, nil
}

type staticHashReader map[int64]string

func (s staticHashReader) DocIDSetHash(_ context.Context, _ string, versionID int64) (string, error) {
	return s[versionID], nil
}

func startDiffTestServer(t *testing.T, srv pb.DataSyncServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	pb.RegisterDataSyncServiceServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.GracefulStop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestDiffPull_DeduplicatesExistingChunksAndCommitsMarker(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	leaderDoc, err := docstore.NewPebbleDocStore(filepath.Join(dir, "doc"))
	if err != nil {
		t.Fatal(err)
	}
	defer leaderDoc.Close()
	leaderCDM, err := chunkdoc.NewPebbleChunkDocMapper(filepath.Join(dir, "cdm"))
	if err != nil {
		t.Fatal(err)
	}
	defer leaderCDM.Close()
	leaderVDL, err := versiondoc.NewPebbleVersionDocList(filepath.Join(dir, "vdl"))
	if err != nil {
		t.Fatal(err)
	}
	defer leaderVDL.Close()

	kb := "kb-diff"
	_ = leaderDoc.Write(ctx, kb, "doc-1", 1, []byte("hello"))
	_ = leaderDoc.Write(ctx, kb, "doc-2", 1, []byte("world"))
	_ = leaderCDM.WriteMany(ctx, kb, "doc-1", []string{"c1", "c2"})
	_ = leaderCDM.WriteMany(ctx, kb, "doc-2", []string{"c2", "c3"})
	_ = leaderVDL.CommitVersion(ctx, kb, 1, []string{"doc-1", "doc-2"})

	v1 := testSF16(0x3c00, 0x0000, 0x0000)
	v2 := testSF16(0x0000, 0x3c00, 0x0000)
	v3 := testSF16(0x0000, 0x0000, 0x3c00)
	vecReader := &countingEncodedReader{
		vectors: map[string][]byte{
			chunkstore.EncodeKey(kb, "c1"): v1,
			chunkstore.EncodeKey(kb, "c2"): v2,
			chunkstore.EncodeKey(kb, "c3"): v3,
		},
	}

	leader := NewLeaderHandler(leaderDoc.DB(), leaderCDM.DB(), leaderVDL.DB(), vecReader)
	addr := startDiffTestServer(t, leader)

	// 1. Partial overlap: follower already holds c1 and c2; only c3 must be read from leader.
	fDoc := docstore.NewMockDocStore()
	fCDM := chunkdoc.NewMockChunkDocMapper()
	fVDL := versiondoc.NewMockVersionDocList()
	fCS := chunkstore.NewMockChunkStore()
	_ = fCS.WriteEncoded(ctx, kb, "c1", v1)
	_ = fCS.WriteEncoded(ctx, kb, "c2", v2)

	barrier := gcbarrier.New()
	barrier.BeginMark(kb)
	follower := NewFollower(fDoc, fCDM, fVDL, fCS, nil, WithFollowerGCBarrier(barrier))

	if err := follower.PullVersionData(ctx, addr, kb, 1); err != nil {
		t.Fatalf("PullVersionData (partial overlap): %v", err)
	}
	if got := vecReader.reads.Load(); got != 1 {
		t.Fatalf("leader ReadEncoded count = %d, want 1 (only missing chunk c3)", got)
	}
	if ok, err := fVDL.HasCommittedVersion(ctx, kb, 1); err != nil || !ok {
		t.Fatalf("HasCommittedVersion(v1) = (%v, %v), want (true, nil)", ok, err)
	}
	// Verify GC barrier shaded already-present chunks c1/c2 and pulled c3 black.
	for _, cid := range []string{"c1", "c2", "c3"} {
		if err := barrier.WithChunkDeleteGuard(kb, cid, func(resurrected bool) error {
			if !resurrected {
				t.Fatalf("chunk %s was not shaded black in gcBarrier during diff pull", cid)
			}
			return nil
		}); err != nil {
			t.Fatalf("WithChunkDeleteGuard(%s): %v", cid, err)
		}
	}

	// 2. 100% overlap: pulling again must trigger 0 ReadEncoded calls.
	vecReader.reads.Store(0)
	if err := follower.PullVersionData(ctx, addr, kb, 1); err != nil {
		t.Fatalf("PullVersionData (100%% overlap): %v", err)
	}
	if got := vecReader.reads.Load(); got != 0 {
		t.Fatalf("leader ReadEncoded count on 100%% overlap = %d, want 0", got)
	}
}

func TestDiffPull_EmptyDocSetAndTOCTOUFailureNeverCommits(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	leaderDoc, _ := docstore.NewPebbleDocStore(filepath.Join(dir, "doc"))
	defer leaderDoc.Close()
	leaderCDM, _ := chunkdoc.NewPebbleChunkDocMapper(filepath.Join(dir, "cdm"))
	defer leaderCDM.Close()
	leaderVDL, _ := versiondoc.NewPebbleVersionDocList(filepath.Join(dir, "vdl"))
	defer leaderVDL.Close()

	kb := "kb-edge"
	// Empty doc-set version v2 on leader.
	_ = leaderVDL.CommitVersion(ctx, kb, 2, nil)
	// Non-empty v3 whose chunk vector is missing on leader (simulates TOCTOU GC/deletion between manifest and diff).
	_ = leaderDoc.Write(ctx, kb, "doc-3", 3, []byte("gone"))
	_ = leaderCDM.WriteMany(ctx, kb, "doc-3", []string{"c-missing"})
	_ = leaderVDL.CommitVersion(ctx, kb, 3, []string{"doc-3"})

	vecReader := &countingEncodedReader{vectors: map[string][]byte{}}
	leader := NewLeaderHandler(leaderDoc.DB(), leaderCDM.DB(), leaderVDL.DB(), vecReader)
	addr := startDiffTestServer(t, leader)

	fVDL := versiondoc.NewMockVersionDocList()
	hashes := staticHashReader{
		2: types.EmptyDocIDSetHash,
		3: "non-empty-hash",
	}
	follower := NewFollower(
		docstore.NewMockDocStore(),
		chunkdoc.NewMockChunkDocMapper(),
		fVDL,
		chunkstore.NewMockChunkStore(),
		nil,
		WithVersionDocIDSetHash(hashes),
	)

	// Empty doc-set v2 confirmed against EmptyDocIDSetHash commits its marker.
	if err := follower.PullVersionData(ctx, addr, kb, 2); err != nil {
		t.Fatalf("PullVersionData(empty v2): %v", err)
	}
	if ok, err := fVDL.HasCommittedVersion(ctx, kb, 2); err != nil || !ok {
		t.Fatalf("HasCommittedVersion(empty v2) = (%v, %v), want (true, nil)", ok, err)
	}

	// TOCTOU: v3 vector missing on leader -> PullVersionData fails and MUST NOT commit marker.
	if err := follower.PullVersionData(ctx, addr, kb, 3); err == nil {
		t.Fatalf("PullVersionData(v3 missing vector) succeeded, want error")
	}
	if ok, err := fVDL.HasCommittedVersion(ctx, kb, 3); err != nil || ok {
		t.Fatalf("HasCommittedVersion(failed v3) = (%v, %v), want (false, nil)", ok, err)
	}

	// Repair vector on leader -> retry succeeds idempotently.
	v3 := testSF16(0x3800, 0x3800)
	vecReader.mu.Lock()
	vecReader.vectors[chunkstore.EncodeKey(kb, "c-missing")] = v3
	vecReader.mu.Unlock()

	if err := follower.PullVersionData(ctx, addr, kb, 3); err != nil {
		t.Fatalf("PullVersionData(v3 retry): %v", err)
	}
	if ok, err := fVDL.HasCommittedVersion(ctx, kb, 3); err != nil || !ok {
		t.Fatalf("HasCommittedVersion(v3 after retry) = (%v, %v), want (true, nil)", ok, err)
	}
}

type manifestHookServer struct {
	pb.UnimplementedDataSyncServiceServer
	inner           *LeaderHandler
	afterManifestFn func()
}

func (s *manifestHookServer) PullVersionManifest(req *pb.PullVersionManifestRequest, stream pb.DataSyncService_PullVersionManifestServer) error {
	if err := s.inner.PullVersionManifest(req, stream); err != nil {
		return err
	}
	if s.afterManifestFn != nil {
		s.afterManifestFn()
	}
	return nil
}

func (s *manifestHookServer) PullVersionDiff(req *pb.PullVersionDiffRequest, stream pb.DataSyncService_PullVersionDiffServer) error {
	return s.inner.PullVersionDiff(req, stream)
}

// TestDiffPull_ConcurrentUpdateClosurePullsNewlyReferencedChunk exercises the
// Dolt/Noms TOCTOU pattern: between PullVersionManifest and PullVersionDiff,
// a concurrent UPDATE on the source adds a new chunk to a document in the
// manifest. The follower must pull that newly referenced chunk vector before
// committing, or refuse to commit if the vector is missing.
func TestDiffPull_ConcurrentUpdateClosurePullsNewlyReferencedChunk(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	leaderDoc, _ := docstore.NewPebbleDocStore(filepath.Join(dir, "doc"))
	defer leaderDoc.Close()
	leaderCDM, _ := chunkdoc.NewPebbleChunkDocMapper(filepath.Join(dir, "cdm"))
	defer leaderCDM.Close()
	leaderVDL, _ := versiondoc.NewPebbleVersionDocList(filepath.Join(dir, "vdl"))
	defer leaderVDL.Close()

	kb := "kb-toctou"
	_ = leaderDoc.Write(ctx, kb, "doc-1", 1, []byte("v1"))
	_ = leaderCDM.WriteMany(ctx, kb, "doc-1", []string{"c1"})
	_ = leaderVDL.CommitVersion(ctx, kb, 1, []string{"doc-1"})

	v1 := testSF16(0x3c00, 0x0000)
	vNew := testSF16(0x0000, 0x3c00)
	vecReader := &countingEncodedReader{
		vectors: map[string][]byte{
			chunkstore.EncodeKey(kb, "c1"): v1,
		},
	}

	// Case A: concurrent UPDATE adds c-new to doc-1 after manifest, WITH vector present.
	var hooked atomic.Bool
	srv := &manifestHookServer{
		inner: NewLeaderHandler(leaderDoc.DB(), leaderCDM.DB(), leaderVDL.DB(), vecReader),
		afterManifestFn: func() {
			if hooked.CompareAndSwap(false, true) {
				_ = leaderCDM.Write(ctx, kb, "c-new", "doc-1")
				vecReader.mu.Lock()
				vecReader.vectors[chunkstore.EncodeKey(kb, "c-new")] = vNew
				vecReader.mu.Unlock()
			}
		},
	}
	addr := startDiffTestServer(t, srv)

	fCS := chunkstore.NewMockChunkStore()
	fVDL := versiondoc.NewMockVersionDocList()
	follower := NewFollower(docstore.NewMockDocStore(), chunkdoc.NewMockChunkDocMapper(), fVDL, fCS, nil)
	if err := follower.PullVersionData(ctx, addr, kb, 1); err != nil {
		t.Fatalf("PullVersionData with concurrent UPDATE: %v", err)
	}
	if ok, err := fCS.Exists(ctx, kb, "c-new"); err != nil || !ok {
		t.Fatalf("follower ChunkStore.Exists(c-new) = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := fVDL.HasCommittedVersion(ctx, kb, 1); err != nil || !ok {
		t.Fatalf("HasCommittedVersion(v1) = (%v, %v), want (true, nil)", ok, err)
	}

	// Case B: concurrent UPDATE adds c-missing-vec WITHOUT vector on source -> must NOT commit.
	var hooked2 atomic.Bool
	srv.afterManifestFn = func() {
		if hooked2.CompareAndSwap(false, true) {
			_ = leaderCDM.Write(ctx, kb, "c-missing-vec", "doc-1")
		}
	}
	fVDL2 := versiondoc.NewMockVersionDocList()
	follower2 := NewFollower(docstore.NewMockDocStore(), chunkdoc.NewMockChunkDocMapper(), fVDL2, chunkstore.NewMockChunkStore(), nil)
	if err := follower2.PullVersionData(ctx, addr, kb, 1); err == nil {
		t.Fatalf("PullVersionData with missing concurrent chunk vector succeeded, want error")
	}
	if ok, err := fVDL2.HasCommittedVersion(ctx, kb, 1); err != nil || ok {
		t.Fatalf("HasCommittedVersion(failed concurrent v1) = (%v, %v), want (false, nil)", ok, err)
	}
}

// TestDiffPull_DoesNotEmitRedundantForwardChunkDocEntries ensures PullVersionDiff
// streams only reverse ChunkDocMapper entries (which Follower.applyEntry writes
// bidirectionally), avoiding O(batches * shared_docs) forward amplification.
func TestDiffPull_DoesNotEmitRedundantForwardChunkDocEntries(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	leaderDoc, _ := docstore.NewPebbleDocStore(filepath.Join(dir, "doc"))
	defer leaderDoc.Close()
	leaderCDM, _ := chunkdoc.NewPebbleChunkDocMapper(filepath.Join(dir, "cdm"))
	defer leaderCDM.Close()
	leaderVDL, _ := versiondoc.NewPebbleVersionDocList(filepath.Join(dir, "vdl"))
	defer leaderVDL.Close()

	kb := "kb-nofwd"
	_ = leaderDoc.Write(ctx, kb, "doc-1", 1, []byte("a"))
	_ = leaderDoc.Write(ctx, kb, "doc-2", 1, []byte("b"))
	_ = leaderCDM.WriteMany(ctx, kb, "doc-1", []string{"c-shared"})
	_ = leaderCDM.WriteMany(ctx, kb, "doc-2", []string{"c-shared"})
	_ = leaderVDL.CommitVersion(ctx, kb, 1, []string{"doc-1", "doc-2"})

	vecReader := &countingEncodedReader{
		vectors: map[string][]byte{chunkstore.EncodeKey(kb, "c-shared"): testSF16(0x3c00)},
	}
	leader := NewLeaderHandler(leaderDoc.DB(), leaderCDM.DB(), leaderVDL.DB(), vecReader)
	addr := startDiffTestServer(t, leader)

	client := dialSyncServer(t, addr)
	stream, err := client.PullVersionDiff(ctx, &pb.PullVersionDiffRequest{
		KnowledgeBaseId: kb,
		VersionId:       1,
		DocIds:          []string{"doc-1"},
	})
	if err != nil {
		t.Fatalf("PullVersionDiff: %v", err)
	}
	var gotDocStore, gotReverse bool
	for {
		entry, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("PullVersionDiff Recv: %v", err)
		}
		switch entry.GetEntryType() {
		case pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD:
			t.Fatalf("unexpected SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD entry for (%s, %s)", entry.GetChunkId(), entry.GetDocId())
		case pb.SyncEntryType_SYNC_ENTRY_TYPE_DOC_STORE:
			if entry.GetDocId() == "doc-1" {
				gotDocStore = true
			}
		case pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_REVERSE:
			if entry.GetDocId() == "doc-1" && entry.GetChunkId() == "c-shared" {
				gotReverse = true
			}
		}
	}
	if !gotDocStore || !gotReverse {
		t.Fatalf("expected DOC_STORE (got=%v) and CHUNK_DOC_REVERSE (got=%v) for doc-1/c-shared", gotDocStore, gotReverse)
	}
}
