package integration_test

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/internal/bloom"
	"stratum/internal/chunkdoc"
	"stratum/internal/chunkstore"
	"stratum/internal/coordinator"
	"stratum/internal/docstore"
	"stratum/internal/embed"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/index"
	"stratum/internal/raft"
	"stratum/internal/splitter"
	"stratum/internal/versiondoc"
	"stratum/internal/wal"
	"stratum/service"
)

// TestIntegration_BoundedKBVersions_RollingPruneAndWriteGate exercises the
// complete bounded-version lifecycle on a real single-node RaftNodeImpl +
// real FileWAL + real DeleteVersionCoordinatorImpl:
//   - CreateKnowledgeBase(max_versions=2) rolls oldest versions off as new
//     versions become durable and asynchronously removes their metadata.
//   - Pinning ActiveVersionID blocks pruning and allows temporary excess,
//     while rejecting subsequent CreateVersion calls with version_limit_exceeded.
//   - Moving ActiveVersionID via RollbackVersion immediately unlocks pruning
//     and restores writes.
//   - UpdateKnowledgeBaseMaxVersions dynamically adjusts the cap at runtime.
func TestIntegration_BoundedKBVersions_RollingPruneAndWriteGate(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	w, err := wal.NewFileWAL(filepath.Join(tmpDir, "wal"))
	if err != nil {
		t.Fatalf("NewFileWAL: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	raftLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen raft: %v", err)
	}
	raftAddr := raftLis.Addr().String()
	_ = raftLis.Close()

	var deleteVersionCoord *coordinator.DeleteVersionCoordinatorImpl
	rn, err := raft.NewRaftNodeImpl(raft.Config{
		NodeID:   1,
		DataDir:  filepath.Join(tmpDir, "raft"),
		RaftAddr: raftAddr,
		Peers:    []raft.PeerConfig{{ID: 1, RaftAddr: raftAddr}},
		WAL:      w,
		Logger:   zap.NewNop(),
	},
		raft.WithNodeID(1),
		raft.WithOnVersionsMarkedDeleting(func(kbID string) {
			if deleteVersionCoord != nil {
				_ = deleteVersionCoord.Execute(context.Background(), kbID)
			}
		}),
	)
	if err != nil {
		t.Fatalf("NewRaftNodeImpl: %v", err)
	}
	t.Cleanup(rn.Stop)

	// Wait for single-node election.
	waitDeadline := time.Now().Add(5 * time.Second)
	for !rn.IsLeader() {
		if time.Now().After(waitDeadline) {
			t.Fatal("single raft node did not become leader")
		}
		time.Sleep(20 * time.Millisecond)
	}

	ds := docstore.NewMockDocStore()
	vd := versiondoc.NewMockVersionDocList()
	cdm := chunkdoc.NewMockChunkDocMapper()
	cs := chunkstore.NewMockChunkStore()
	ec := embed.NewMockEmbedClient(8)
	chunkBF := bloom.NewMockBloomFilter()
	im := index.NewMockIndexManager(index.MockIndexManagerDeps{
		ListDocIDs:         vd.ListDocIDs,
		ListChunkIDsByDocs: cdm.ListChunkIDsByDocs,
		ReadChunkVector: func(ctx context.Context, kbID, chunkID string) ([]float32, error) {
			return cs.Read(kbID, chunkID)
		},
	}, 16, 5*time.Second)

	wc := coordinator.NewWriteCoordinatorImpl(coordinator.WriteCoordinatorConfig{
		MaxRetries:          2,
		RetryBaseIntervalMS: 10,
		WAL:                 w,
		RaftNode:            rn,
		Splitter:            &splitter.SlidingWindowSplitter{},
		EmbedClient:         ec,
		ChunkBloom:          chunkBF,
		ChunkStore:          cs,
		ChunkDocMapper:      cdm,
		DocStore:            ds,
		VersionDocList:      vd,
		IndexManager:        im,
	})
	dc := coordinator.NewDeleteCoordinatorImpl(coordinator.DeleteCoordinatorConfig{
		MaxRetries:          2,
		RetryBaseIntervalMS: 10,
		WAL:                 w,
		RaftNode:            rn,
		IndexManager:        im,
		DocStore:            ds,
		ChunkStore:          cs,
		ChunkDocMapper:      cdm,
		VersionDocList:      vd,
	})
	deleteVersionCoord = coordinator.NewDeleteVersionCoordinatorImpl(coordinator.DeleteVersionCoordinatorConfig{
		MaxRetries:          2,
		RetryBaseIntervalMS: 10,
		WAL:                 w,
		RaftNode:            rn,
		IndexManager:        im,
		DocStore:            ds,
		VersionDocList:      vd,
	})

	kbSvc := service.NewKnowledgeBaseService(rn, wc, dc, deleteVersionCoord)
	srv := grpc.NewServer()
	pb.RegisterKnowledgeBaseServiceServer(srv, kbSvc)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen grpc: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.GracefulStop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewKnowledgeBaseServiceClient(conn)

	// 1. Create KB with max_versions = 2.
	created, err := client.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
		Name:        "bounded-e2e",
		MaxVersions: 2,
		EmbedConfig: &pb.EmbedConfig{ServiceAddr: "mock:8080", ModelId: "m1"},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase: %v", err)
	}
	kbID := created.GetKnowledgeBaseId()

	writeVer := func(parent int64, docID, content string) int64 {
		t.Helper()
		resp, err := client.CreateVersion(ctx, &pb.CreateVersionRequest{
			KnowledgeBaseId: kbID,
			ParentVersionId: parent,
			Changes:         []*pb.DocChange{{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: docID, Content: content}},
		})
		if err != nil {
			t.Fatalf("CreateVersion(parent=%d): %v", parent, err)
		}
		return resp.GetVersionId()
	}

	// 2. Write v1 -> v2 -> v3 -> v4; auto-prune should reclaim v1 and v2.
	v1 := writeVer(0, "d1", "one")
	v2 := writeVer(v1, "d2", "two")
	v3 := writeVer(v2, "d3", "three")
	v4 := writeVer(v3, "d4", "four")

	if !waitUntil(5*time.Second, func() bool {
		resp, err := client.ListVersions(ctx, &pb.ListVersionsRequest{KnowledgeBaseId: kbID})
		if err != nil {
			return false
		}
		return len(resp.GetVersions()) == 2 &&
			resp.GetVersions()[0].GetVersionId() == v3 &&
			resp.GetVersions()[1].GetVersionId() == v4
	}) {
		t.Fatal("rolling auto-prune did not converge to [v3, v4]")
	}

	// 3. Pin ActiveVersionID at v3, write v5 (temporarily 3 > 2 because v3 is active).
	if _, err := client.RollbackVersion(ctx, &pb.RollbackVersionRequest{
		KnowledgeBaseId: kbID,
		TargetVersionId: v3,
	}); err != nil {
		t.Fatalf("RollbackVersion(v3): %v", err)
	}
	v5 := writeVer(v4, "d5", "five")

	// Next write must be refused with ErrVersionLimitExceeded (version_limit_exceeded).
	_, err = client.CreateVersion(ctx, &pb.CreateVersionRequest{
		KnowledgeBaseId: kbID,
		ParentVersionId: v5,
		Changes:         []*pb.DocChange{{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: "d6", Content: "six"}},
	})
	if status.Code(err) != codes.FailedPrecondition || stratumerrors.ReasonOf(err) != "version_limit_exceeded" {
		t.Fatalf("over-limit CreateVersion = (%v, reason=%q), want FailedPrecondition/version_limit_exceeded",
			status.Code(err), stratumerrors.ReasonOf(err))
	}

	// 4. Move ActiveVersionID to v5 -> unlocks pruning of v3, converges to [v4, v5].
	if _, err := client.RollbackVersion(ctx, &pb.RollbackVersionRequest{
		KnowledgeBaseId: kbID,
		TargetVersionId: v5,
	}); err != nil {
		t.Fatalf("RollbackVersion(v5): %v", err)
	}
	if !waitUntil(5*time.Second, func() bool {
		resp, err := client.ListVersions(ctx, &pb.ListVersionsRequest{KnowledgeBaseId: kbID})
		return err == nil && len(resp.GetVersions()) == 2 && resp.GetVersions()[0].GetVersionId() == v4
	}) {
		t.Fatal("rollback did not unlock pruning to [v4, v5]")
	}

	// 5. Dynamically lower max_versions to 1 -> prunes v4, leaves only v5.
	upd, err := client.UpdateKnowledgeBaseMaxVersions(ctx, &pb.UpdateKnowledgeBaseMaxVersionsRequest{
		KnowledgeBaseId: kbID,
		MaxVersions:     1,
	})
	if err != nil {
		t.Fatalf("UpdateKnowledgeBaseMaxVersions(1): %v", err)
	}
	if len(upd.GetPrunedVersionIds()) != 1 || upd.GetPrunedVersionIds()[0] != v4 || upd.GetLiveVersionCount() != 1 {
		t.Fatalf("unexpected UpdateKnowledgeBaseMaxVersions response: %+v", upd)
	}
	if !waitUntil(5*time.Second, func() bool {
		resp, err := client.ListVersions(ctx, &pb.ListVersionsRequest{KnowledgeBaseId: kbID})
		return err == nil && len(resp.GetVersions()) == 1 && resp.GetVersions()[0].GetVersionId() == v5
	}) {
		t.Fatal("dynamic lower to 1 did not converge to [v5]")
	}
}
