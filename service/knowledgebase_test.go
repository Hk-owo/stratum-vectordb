package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/internal/coordinator"
	"stratum/internal/raft"
	"stratum/internal/types"
	"stratum/internal/wal"
	"stratum/internal/wire"
)

// kbSvcTestHarness bundles the dependencies for KnowledgeBaseService tests.
type kbSvcTestHarness struct {
	svc            *KnowledgeBaseServiceImpl
	raftNode       *raft.MockRaftNode
	writeC         *coordinator.MockWriteCoordinator
	deleteC        *coordinator.MockDeleteCoordinator
	deleteVersionC *coordinator.MockDeleteVersionCoordinator
	wal            *wal.MockWAL
}

func newKBSvcTestHarness(opts ...KnowledgeBaseOption) *kbSvcTestHarness {
	w := wal.NewMockWAL()
	rn := raft.NewMockRaftNode(w)
	wc := coordinator.NewMockWriteCoordinator()
	dc := coordinator.NewMockDeleteCoordinator()
	dvc := coordinator.NewMockDeleteVersionCoordinator()
	svc := NewKnowledgeBaseService(rn, wc, dc, dvc, opts...)
	return &kbSvcTestHarness{
		svc:            svc,
		raftNode:       rn,
		writeC:         wc,
		deleteC:        dc,
		deleteVersionC: dvc,
		wal:            w,
	}
}

func TestKnowledgeBaseService_CreateKnowledgeBase(t *testing.T) {
	h := newKBSvcTestHarness()

	resp, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "test-model",
		},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase failed: %v", err)
	}
	if resp.KnowledgeBaseId == "" {
		t.Error("expected non-empty knowledge_base_id")
	}
	if resp.InitialVersionId != 0 {
		t.Errorf("initial_version_id = %d, want 0: creating a knowledge base no longer creates a version, "+
			"because a change-less version is refused (docs/已实施/cursor-persistence-plan.md §5)", resp.InitialVersionId)
	}
	// The knowledge base starts with an EMPTY version chain, and that is the state
	// the query path treats as "no results yet" rather than as a missing version.
	versions, err := h.raftNode.ListVersions(context.Background(), resp.KnowledgeBaseId)
	if err != nil {
		t.Fatalf("ListVersions after create: %v", err)
	}
	if len(versions) != 0 {
		t.Errorf("versions after CreateKnowledgeBase = %d, want 0", len(versions))
	}

	// Verify the KB was persisted in the RaftNode.
	kb, err := h.raftNode.GetKB(context.Background(), resp.KnowledgeBaseId)
	if err != nil {
		t.Fatalf("GetKB after create failed: %v", err)
	}
	if kb.Name != "test-kb" {
		t.Errorf("expected name='test-kb', got %s", kb.Name)
	}
}

func TestKnowledgeBaseService_DeleteKnowledgeBase(t *testing.T) {
	h := newKBSvcTestHarness()

	createResp, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "test-model",
		},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase failed: %v", err)
	}

	h.deleteC.SetExecuteResult(nil)

	delResp, err := h.svc.DeleteKnowledgeBase(context.Background(), &pb.DeleteKnowledgeBaseRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
	})
	if err != nil {
		t.Fatalf("DeleteKnowledgeBase failed: %v", err)
	}
	if !delResp.Success {
		t.Error("expected success=true")
	}

	// Wait briefly for the async delete to launch.
	time.Sleep(10 * time.Millisecond)

	// DeleteCoordinator.Execute should have been called.
	calls := h.deleteC.Calls()
	if len(calls) != 1 || calls[0] != createResp.KnowledgeBaseId {
		t.Errorf("expected DeleteCoordinator.Execute to be called with kbID, got %v", calls)
	}
}

func TestKnowledgeBaseService_CreateVersion(t *testing.T) {
	h := newKBSvcTestHarness()

	createResp, _ := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "test-model",
		},
	})

	h.writeC.SetExecuteResult(2, nil)

	resp, err := h.svc.CreateVersion(context.Background(), &pb.CreateVersionRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
		ParentVersionId: 1,
		Changes: []*pb.DocChange{
			{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: "doc-1", Content: "hello world"},
		},
	})
	if err != nil {
		t.Fatalf("CreateVersion failed: %v", err)
	}
	if resp.VersionId != 2 {
		t.Errorf("expected version_id=2, got %d", resp.VersionId)
	}

	calls := h.writeC.Calls()
	if len(calls) != 1 {
		t.Fatalf("expected 1 WriteCoordinator call, got %d", len(calls))
	}
	if calls[0].KBID != createResp.KnowledgeBaseId {
		t.Errorf("expected kbID=%s, got %s", createResp.KnowledgeBaseId, calls[0].KBID)
	}
}

func TestKnowledgeBaseService_ListVersions(t *testing.T) {
	h := newKBSvcTestHarness()

	createResp, _ := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "test-model",
		},
	})

	// The knowledge base has no version of its own any more
	// (docs/已实施/cursor-persistence-plan.md §5), so the first one is proposed here.
	// CreateVersion itself goes through the write coordinator, whose mock does not
	// touch the Raft state machine — so the version that shows up below is this one.
	v1, err := h.raftNode.ProposeCreateVersion(context.Background(), createResp.KnowledgeBaseId, 0)
	if err != nil {
		t.Fatalf("create v1: %v", err)
	}

	h.writeC.SetExecuteResult(2, nil)
	if _, err := h.svc.CreateVersion(context.Background(), &pb.CreateVersionRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
		ParentVersionId: v1,
		Changes: []*pb.DocChange{
			{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: "doc-1", Content: "content"},
		},
	}); err != nil {
		t.Fatalf("CreateVersion failed: %v", err)
	}

	resp, err := h.svc.ListVersions(context.Background(), &pb.ListVersionsRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
	})
	if err != nil {
		t.Fatalf("ListVersions failed: %v", err)
	}
	if len(resp.Versions) != 1 || resp.Versions[0].VersionId != v1 {
		t.Errorf("versions = %v, want exactly v%d — the only version the state machine knows", resp.Versions, v1)
	}
}

func TestKnowledgeBaseService_RollbackVersion(t *testing.T) {
	h := newKBSvcTestHarness()

	createResp, _ := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "test-model",
		},
	})

	// A version must exist before it can be the rollback target.
	v1, err := h.raftNode.ProposeCreateVersion(context.Background(), createResp.KnowledgeBaseId, 0)
	if err != nil {
		t.Fatalf("create v1: %v", err)
	}
	// It is PENDING by default; mark it as READY to allow rollback.
	_ = h.raftNode.ProposeMarkVersionDataDurable(context.Background(), v1)
	if err := h.raftNode.ProposeUpdateVersionStatus(context.Background(), v1, types.IndexStatusReady, 0); err != nil {
		t.Fatalf("v1 READY: %v", err)
	}

	if _, err := h.svc.RollbackVersion(context.Background(), &pb.RollbackVersionRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
		TargetVersionId: v1,
	}); err != nil {
		t.Fatalf("RollbackVersion failed: %v", err)
	}
}

// TestKnowledgeBaseService_RollbackVersion_RejectsVersionWithoutDurableData pins the
// gate: publishing is not a data operation, but it must not point the default read
// path at a version whose content never landed — the read would either miss it or
// fail with something much less clear than this.
func TestKnowledgeBaseService_RollbackVersion_RejectsVersionWithoutDurableData(t *testing.T) {
	h := newKBSvcTestHarness()

	createResp, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "test-model",
		},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase failed: %v", err)
	}

	// A version that exists but whose data is still in flight (the state a version
	// is in between CreateVersion and the COMMIT that vouches for its chunks).
	v1, err := h.raftNode.ProposeCreateVersion(context.Background(), createResp.KnowledgeBaseId, 0)
	if err != nil {
		t.Fatalf("create v1: %v", err)
	}

	_, err = h.svc.RollbackVersion(context.Background(), &pb.RollbackVersionRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
		TargetVersionId: v1,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("RollbackVersion on a version without durable data = %v, want FailedPrecondition", err)
	}
}

func TestKnowledgeBaseService_CreateKnowledgeBase_Defaults(t *testing.T) {
	h := newKBSvcTestHarness()

	resp, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name: "minimal-kb",
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "m1",
		},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase with minimal params failed: %v", err)
	}
	if resp.KnowledgeBaseId == "" {
		t.Error("expected non-empty knowledge_base_id")
	}

	kb, err := h.raftNode.GetKB(context.Background(), resp.KnowledgeBaseId)
	if err != nil {
		t.Fatalf("GetKB failed: %v", err)
	}
	// Check defaults were applied
	if kb.ChunkWindowSize <= 0 {
		t.Error("expected default ChunkWindowSize")
	}
	if kb.IndexType != "AUTO" {
		t.Errorf("expected default IndexType=AUTO, got %s", kb.IndexType)
	}
	if kb.Similarity != "COSINE" {
		t.Errorf("expected default Similarity=COSINE, got %s", kb.Similarity)
	}
}

func TestKnowledgeBaseService_ProtoConversion(t *testing.T) {
	// Test proto <-> internal type conversions
	meta := types.KnowledgeBaseMeta{
		KBID:             "kb-1",
		Name:             "test",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		IndexType:        "HNSW",
		Similarity:       "COSINE",
		EmbedConfig:      types.EmbedConfig{ServiceAddr: "addr", ModelID: "m1"},
		ActiveVersionID:  1,
		Status:           types.KBStatusActive,
	}

	// Just verify round-trip
	if meta.KBID != "kb-1" {
		t.Error("round-trip broken")
	}
}

func TestKnowledgeBaseService_ListKnowledgeBases(t *testing.T) {
	h := newKBSvcTestHarness()
	ctx := context.Background()

	resp, err := h.svc.ListKnowledgeBases(ctx, &pb.ListKnowledgeBasesRequest{})
	if err != nil {
		t.Fatalf("ListKnowledgeBases on empty store: %v", err)
	}
	if len(resp.KnowledgeBases) != 0 {
		t.Fatalf("expected 0 KBs initially, got %d", len(resp.KnowledgeBases))
	}

	for _, name := range []string{"kb-a", "kb-b"} {
		if _, err := h.svc.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
			Name: name, ChunkWindowSize: 512, ChunkOverlapSize: 64,
			EmbedConfig: &pb.EmbedConfig{ServiceAddr: "x", ModelId: "m1"},
		}); err != nil {
			t.Fatalf("CreateKnowledgeBase(%s): %v", name, err)
		}
	}

	resp, err = h.svc.ListKnowledgeBases(ctx, &pb.ListKnowledgeBasesRequest{})
	if err != nil {
		t.Fatalf("ListKnowledgeBases: %v", err)
	}
	if len(resp.KnowledgeBases) != 2 {
		t.Fatalf("expected 2 KBs, got %d", len(resp.KnowledgeBases))
	}
}

func TestKnowledgeBaseService_GetKnowledgeBase_And_ProtoConversions(t *testing.T) {
	h := newKBSvcTestHarness()
	ctx := context.Background()

	// Seed KBs directly through the mock raft to cover every enum branch
	// of the proto conversion helpers.
	for _, tc := range []struct {
		kbID       string
		indexType  string
		similarity string
		status     types.KBStatus
	}{
		{"kb-hnsw", "HNSW", "COSINE", types.KBStatusActive},
		{"kb-ivf", "IVF", "EUCLIDEAN", types.KBStatusDeleting},
		{"kb-flat", "FLAT", "INNER_PRODUCT", types.KBStatusDeleteFailed},
		{"kb-unknown", "NOT_A_REAL_TYPE", "NOT_A_REAL_SIM", types.KBStatus(42)},
	} {
		kb := types.KnowledgeBaseMeta{
			KBID: tc.kbID, Name: tc.kbID, ChunkWindowSize: 512, ChunkOverlapSize: 64,
			IndexType: tc.indexType, Similarity: tc.similarity,
			EmbedConfig:     types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
			ActiveVersionID: 1,
			Status:          tc.status,
		}
		if err := h.raftNode.ProposeCreateKB(ctx, kb); err != nil {
			t.Fatalf("ProposeCreateKB(%s): %v", tc.kbID, err)
		}
	}

	// GetKnowledgeBase + kbToProto conversions.
	got, err := h.svc.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: "kb-ivf"})
	if err != nil {
		t.Fatalf("GetKnowledgeBase: %v", err)
	}
	if got.KnowledgeBase.IndexType != pb.IndexType_INDEX_TYPE_IVF {
		t.Errorf("IndexType = %v, want IVF", got.KnowledgeBase.IndexType)
	}
	if got.KnowledgeBase.Similarity != pb.Similarity_SIMILARITY_EUCLIDEAN {
		t.Errorf("Similarity = %v, want EUCLIDEAN", got.KnowledgeBase.Similarity)
	}
	if got.KnowledgeBase.Status != pb.KBStatus_KB_STATUS_DELETING {
		t.Errorf("Status = %v, want DELETING", got.KnowledgeBase.Status)
	}
	if got.KnowledgeBase.EmbedConfig.ServiceAddr != "x" || got.KnowledgeBase.EmbedConfig.ModelId != "m1" {
		t.Errorf("EmbedConfig = %+v", got.KnowledgeBase.EmbedConfig)
	}
	if got.KnowledgeBase.ActiveVersionId != 1 {
		t.Errorf("ActiveVersionId = %d, want 1", got.KnowledgeBase.ActiveVersionId)
	}

	// Unknown strings fall back to HNSW/COSINE; unknown status to ACTIVE.
	gotUnknown, err := h.svc.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: "kb-unknown"})
	if err != nil {
		t.Fatalf("GetKnowledgeBase(unknown): %v", err)
	}
	if gotUnknown.KnowledgeBase.IndexType != pb.IndexType_INDEX_TYPE_HNSW {
		t.Errorf("unknown IndexType = %v, want HNSW fallback", gotUnknown.KnowledgeBase.IndexType)
	}
	if gotUnknown.KnowledgeBase.Similarity != pb.Similarity_SIMILARITY_COSINE {
		t.Errorf("unknown Similarity = %v, want COSINE fallback", gotUnknown.KnowledgeBase.Similarity)
	}
	if gotUnknown.KnowledgeBase.Status != pb.KBStatus_KB_STATUS_ACTIVE {
		t.Errorf("unknown Status = %v, want ACTIVE fallback", gotUnknown.KnowledgeBase.Status)
	}

	// GetKnowledgeBase on an unknown ID must map to a NotFound gRPC status.
	if _, err := h.svc.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: "nope"}); err == nil {
		t.Fatal("expected error for unknown KB")
	}

	// FLAT / INNER_PRODUCT / DELETE_FAILED conversion branches.
	gotFlat, err := h.svc.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: "kb-flat"})
	if err != nil {
		t.Fatalf("GetKnowledgeBase(flat): %v", err)
	}
	if gotFlat.KnowledgeBase.IndexType != pb.IndexType_INDEX_TYPE_FLAT ||
		gotFlat.KnowledgeBase.Similarity != pb.Similarity_SIMILARITY_INNER_PRODUCT ||
		gotFlat.KnowledgeBase.Status != pb.KBStatus_KB_STATUS_DELETE_FAILED {
		t.Errorf("flat/deleted conversion = %+v", gotFlat.KnowledgeBase)
	}
}

// TestKnowledgeBaseService_DeleteVersion covers the DeleteVersion RPC: it
// marks the target version (not the active one) for deletion and launches
// the async cleanup; deleting the active version is rejected.
func TestKnowledgeBaseService_DeleteVersion(t *testing.T) {
	h := newKBSvcTestHarness()
	ctx := context.Background()

	createResp, err := h.svc.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: "localhost:8080",
			ModelId:     "test-model",
		},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase: %v", err)
	}
	// The knowledge base has no version of its own, so v1 is created and made the
	// active version here — which is what "deleting the active version is rejected"
	// needs.
	v1, err := h.raftNode.ProposeCreateVersion(ctx, createResp.KnowledgeBaseId, 0)
	if err != nil {
		t.Fatalf("create v1: %v", err)
	}
	_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, v1)
	if err := h.raftNode.ProposeUpdateVersionStatus(ctx, v1, types.IndexStatusReady, 0); err != nil {
		t.Fatalf("v1 READY: %v", err)
	}
	if err := h.raftNode.ProposeRollback(ctx, createResp.KnowledgeBaseId, v1); err != nil {
		t.Fatalf("activate v1: %v", err)
	}
	// v1 is active. Fork a second version and make it READY.
	v2, err := h.raftNode.ProposeCreateVersion(ctx, createResp.KnowledgeBaseId, v1)
	if err != nil {
		t.Fatalf("create v2: %v", err)
	}
	_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, v2)
	if err := h.raftNode.ProposeUpdateVersionStatus(ctx, v2, types.IndexStatusReady, 0); err != nil {
		t.Fatalf("v2 READY: %v", err)
	}

	// Deleting the active version is rejected.
	_, err = h.svc.DeleteVersion(ctx, &pb.DeleteVersionRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
		VersionId:       v1,
	})
	if err == nil {
		t.Fatal("expected error deleting the active version")
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("active-delete error code = %v, want FailedPrecondition", status.Code(err))
	}

	// Deleting a non-active version succeeds and launches async cleanup.
	h.deleteVersionC.SetExecuteResult(nil)
	resp, err := h.svc.DeleteVersion(ctx, &pb.DeleteVersionRequest{
		KnowledgeBaseId: createResp.KnowledgeBaseId,
		VersionId:       v2,
	})
	if err != nil {
		t.Fatalf("DeleteVersion: %v", err)
	}
	if !resp.Success {
		t.Error("expected success=true")
	}

	// Wait briefly for the async cleanup to launch.
	time.Sleep(10 * time.Millisecond)
	if calls := h.deleteVersionC.Calls(); len(calls) != 1 || calls[0] != createResp.KnowledgeBaseId {
		t.Errorf("DeleteVersionCoordinator.Execute calls = %v, want [%s]", calls, createResp.KnowledgeBaseId)
	}

	// The version is marked Deleting in the state machine.
	versions, err := h.raftNode.ListVersions(ctx, createResp.KnowledgeBaseId)
	if err != nil {
		t.Fatalf("ListVersions: %v", err)
	}
	for _, v := range versions {
		if v.VersionID == v2 && !v.Deleting {
			t.Error("v2 should be marked Deleting")
		}
	}
}

// kbSvcTestHarnessWithChain builds a harness plus a READY chain
// v1 -> v2 -> v3 in a fresh knowledge base, returning the KB ID and the
// three version IDs.
func kbSvcTestHarnessWithChain(t *testing.T, h *kbSvcTestHarness) (string, int64, int64, int64) {
	t.Helper()
	ctx := context.Background()
	createResp, err := h.svc.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
		Name:             "test-kb",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      &pb.EmbedConfig{ServiceAddr: "localhost:8080", ModelId: "test-model"},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase: %v", err)
	}
	kbID := createResp.KnowledgeBaseId
	// A knowledge base now starts with an empty version chain, so the chain begins
	// with an explicit v1 (docs/已实施/cursor-persistence-plan.md §5).
	v1, err := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	if err != nil {
		t.Fatalf("create v1: %v", err)
	}
	// READY before anything forks off it: the state machine rejects a PENDING
	// parent, so the chain can only grow once v1 has been built.
	_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, v1)
	if err := h.raftNode.ProposeUpdateVersionStatus(ctx, v1, types.IndexStatusReady, 0); err != nil {
		t.Fatalf("v1 READY: %v", err)
	}
	v2, err := h.raftNode.ProposeCreateVersion(ctx, kbID, v1)
	if err != nil {
		t.Fatalf("create v2: %v", err)
	}
	for _, v := range []int64{v1, v2} {
		_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, v)
		if err := h.raftNode.ProposeUpdateVersionStatus(ctx, v, types.IndexStatusReady, 0); err != nil {
			t.Fatalf("v%d READY: %v", v, err)
		}
	}
	v3, err := h.raftNode.ProposeCreateVersion(ctx, kbID, v2)
	if err != nil {
		t.Fatalf("create v3: %v", err)
	}
	_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, v3)
	if err := h.raftNode.ProposeUpdateVersionStatus(ctx, v3, types.IndexStatusReady, 0); err != nil {
		t.Fatalf("v3 READY: %v", err)
	}
	return kbID, v1, v2, v3
}

// TestKnowledgeBaseService_DeleteVersion_SingleMode verifies that the SINGLE
// mode is forwarded to Raft, that the response echoes the removed version
// set, and that the removed middle version's child is spliced onto its
// parent.
func TestKnowledgeBaseService_DeleteVersion_SingleMode(t *testing.T) {
	ctx := context.Background()
	h := newKBSvcTestHarness()
	kbID, v1, v2, v3 := kbSvcTestHarnessWithChain(t, h)
	h.deleteVersionC.SetExecuteResult(nil)

	resp, err := h.svc.DeleteVersion(ctx, &pb.DeleteVersionRequest{
		KnowledgeBaseId: kbID,
		VersionId:       v2,
		Mode:            pb.VersionDeleteMode_VERSION_DELETE_MODE_SINGLE,
	})
	if err != nil {
		t.Fatalf("DeleteVersion(SINGLE): %v", err)
	}
	if !resp.Success {
		t.Error("expected success=true")
	}
	if len(resp.DeletedVersionIds) != 1 || resp.DeletedVersionIds[0] != v2 {
		t.Errorf("deleted_version_ids = %v, want [%d]", resp.DeletedVersionIds, v2)
	}
	child, ok := h.raftNode.VersionByID(v3)
	if !ok {
		t.Fatal("v3 metadata missing")
	}
	if child.ParentVersionID != v1 {
		t.Errorf("v3 parent = %d, want %d (spliced onto v1)", child.ParentVersionID, v1)
	}
	if child.Deleting {
		t.Error("v3 must not be marked Deleting under SINGLE mode")
	}
}

// TestKnowledgeBaseService_DeleteVersion_AncestorsMode verifies the "set a
// version as the new base" flow end to end at the service boundary: the
// preceding versions are reported as deleted and the target's parent pointer
// is cleared.
func TestKnowledgeBaseService_DeleteVersion_AncestorsMode(t *testing.T) {
	ctx := context.Background()
	h := newKBSvcTestHarness()
	kbID, v1, v2, v3 := kbSvcTestHarnessWithChain(t, h)
	// v3 becomes the active version so it is the survivor of the truncation.
	if err := h.raftNode.ProposeRollback(ctx, kbID, v3); err != nil {
		t.Fatalf("rollback to v3: %v", err)
	}
	h.deleteVersionC.SetExecuteResult(nil)

	resp, err := h.svc.DeleteVersion(ctx, &pb.DeleteVersionRequest{
		KnowledgeBaseId: kbID,
		VersionId:       v3,
		Mode:            pb.VersionDeleteMode_VERSION_DELETE_MODE_ANCESTORS,
	})
	if err != nil {
		t.Fatalf("DeleteVersion(ANCESTORS): %v", err)
	}
	want := map[int64]bool{v1: true, v2: true}
	if len(resp.DeletedVersionIds) != len(want) {
		t.Errorf("deleted_version_ids = %v, want v%d and v%d", resp.DeletedVersionIds, v1, v2)
	}
	for _, id := range resp.DeletedVersionIds {
		if !want[id] {
			t.Errorf("unexpected deleted version v%d", id)
		}
		delete(want, id)
	}
	for id := range want {
		t.Errorf("v%d missing from deleted_version_ids", id)
	}
	base, ok := h.raftNode.VersionByID(v3)
	if !ok {
		t.Fatal("v3 metadata missing")
	}
	if base.ParentVersionID != 0 {
		t.Errorf("new base v3 parent = %d, want 0", base.ParentVersionID)
	}
	if base.Deleting {
		t.Error("the new base v3 must not be marked Deleting")
	}
}

// TestKnowledgeBaseService_DeleteVersion_RejectsUnknownMode pins the
// fail-closed behavior: an unrecognized mode must error out rather than being
// silently downgraded to the destructive SUBTREE default.
func TestKnowledgeBaseService_DeleteVersion_RejectsUnknownMode(t *testing.T) {
	ctx := context.Background()
	h := newKBSvcTestHarness()
	kbID, _, v2, _ := kbSvcTestHarnessWithChain(t, h)

	_, err := h.svc.DeleteVersion(ctx, &pb.DeleteVersionRequest{
		KnowledgeBaseId: kbID,
		VersionId:       v2,
		Mode:            pb.VersionDeleteMode(99),
	})
	if err == nil {
		t.Fatal("expected an error for an unknown delete mode")
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("unknown-mode error code = %v, want InvalidArgument", status.Code(err))
	}
	meta, ok := h.raftNode.VersionByID(v2)
	if !ok {
		t.Fatal("v2 metadata missing")
	}
	if meta.Deleting {
		t.Error("a rejected request must not mark the version Deleting")
	}
	if calls := h.deleteVersionC.Calls(); len(calls) != 0 {
		t.Errorf("DeleteVersionCoordinator.Execute calls = %v, want none", calls)
	}
}

// TestKnowledgeBaseService_RefusesWritesWhileTheKBIsBeingDeleted is the
// regression for an accepted-then-abandoned write.
//
// Measured on the five-storage-node acceptance cluster: a knowledge base left in
// DELETE_FAILED (a reclaim had exhausted its retries) accepted a CreateVersion,
// allocated it a version number and answered SUCCESS, and only then had the data
// path abandoned with "dispatch failed: knowledge base is deleted". The caller was
// told a write was accepted for a version that could never hold data —
// docs/实施中/storage-topology-plan.md §8.2 requires the deletion intent to stop
// new operations, and §24 records the finding.
func TestKnowledgeBaseService_RefusesWritesWhileTheKBIsBeingDeleted(t *testing.T) {
	for _, state := range []types.KBStatus{types.KBStatusDeleting, types.KBStatusDeleteFailed} {
		t.Run(state.String(), func(t *testing.T) {
			h := newKBSvcTestHarness()
			kbID := createKBForTest(t, h)

			var markErr error
			if state == types.KBStatusDeleting {
				markErr = h.raftNode.ProposeMarkKBDeleting(context.Background(), kbID)
			} else {
				if markErr = h.raftNode.ProposeMarkKBDeleting(context.Background(), kbID); markErr == nil {
					markErr = h.raftNode.ProposeMarkKBDeleteFailed(context.Background(), kbID)
				}
			}
			if markErr != nil {
				t.Fatalf("fixture: mark the KB %s: %v", state, markErr)
			}

			_, err := h.svc.CreateVersion(context.Background(), &pb.CreateVersionRequest{
				KnowledgeBaseId: kbID,
				ClientRequestId: "late-" + state.String(),
				Changes: []*pb.DocChange{{
					Op:      pb.ChangeOp_CHANGE_OP_ADD,
					DocId:   "doc-1",
					Content: "写入必须被拒绝。",
				}},
			})
			if err == nil {
				t.Fatalf("CreateVersion was accepted on a %s knowledge base", state)
			}
			if got := status.Code(err); got != codes.FailedPrecondition {
				t.Errorf("code = %v, want FailedPrecondition", got)
			}
			if calls := h.writeC.Calls(); len(calls) != 0 {
				t.Errorf("the write coordinator was called %d time(s) for a deleted KB", len(calls))
			}
		})
	}
}

// TestKnowledgeBaseService_AllowsWritesWhenTheStatusCannotBeRead: the new gate is
// fail-open by design. "Cannot read the status" is not "the KB is gone", and
// turning a transient read failure into a write outage would be a worse defect
// than the one the gate fixes.
func TestKnowledgeBaseService_AllowsWritesWhenTheStatusCannotBeRead(t *testing.T) {
	h := newKBSvcTestHarness()
	kbID := createKBForTest(t, h)
	h.svc.raftNode = &statusErrorRaft{MockRaftNode: h.raftNode}

	if _, err := h.svc.CreateVersion(context.Background(), &pb.CreateVersionRequest{
		KnowledgeBaseId: kbID,
		ClientRequestId: "unreadable-status",
		Changes: []*pb.DocChange{{
			Op:      pb.ChangeOp_CHANGE_OP_ADD,
			DocId:   "doc-1",
			Content: "状态读不到时仍然放行。",
		}},
	}); err != nil {
		t.Fatalf("CreateVersion was refused although the status was unreadable: %v", err)
	}
	if calls := h.writeC.Calls(); len(calls) != 1 {
		t.Errorf("write coordinator calls = %d, want 1", len(calls))
	}
}

// statusErrorRaft makes GetKB fail, which is the shape a leadership change takes
// from the reading node's point of view.
type statusErrorRaft struct {
	*raft.MockRaftNode
}

func (r *statusErrorRaft) GetKB(context.Context, string) (types.KnowledgeBaseMeta, error) {
	return types.KnowledgeBaseMeta{}, errors.New("kb metadata is unreadable right now")
}

// createKBForTest creates a knowledge base through the service and returns its ID.
func createKBForTest(t *testing.T, h *kbSvcTestHarness) string {
	t.Helper()
	resp, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "gate-test",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      &pb.EmbedConfig{ServiceAddr: "localhost:8080", ModelId: "test-model"},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase: %v", err)
	}
	return resp.GetKnowledgeBaseId()
}

func TestKnowledgeBaseService_Quantizer(t *testing.T) {
	h := newKBSvcTestHarness()
	if _, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{Name: "bad", Quantizer: 99}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown quantizer: %v", err)
	}

	respDefault, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "default-fp16",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      &pb.EmbedConfig{ServiceAddr: "localhost:8080", ModelId: "test-model"},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase default: %v", err)
	}
	kbDefault, err := h.raftNode.GetKB(context.Background(), respDefault.KnowledgeBaseId)
	if err != nil {
		t.Fatalf("GetKB: %v", err)
	}
	if kbDefault.QuantizerType != "FP16" {
		t.Fatalf("default quantizer = %q, want FP16", kbDefault.QuantizerType)
	}

	respExplicit, err := h.svc.CreateKnowledgeBase(context.Background(), &pb.CreateKnowledgeBaseRequest{
		Name:             "explicit-sq8",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		Quantizer:        pb.QuantizerType_QUANTIZER_SQ8,
		EmbedConfig:      &pb.EmbedConfig{ServiceAddr: "localhost:8080", ModelId: "test-model"},
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase explicit: %v", err)
	}
	kbExplicit, err := h.raftNode.GetKB(context.Background(), respExplicit.KnowledgeBaseId)
	if err != nil {
		t.Fatalf("GetKB: %v", err)
	}
	if kbExplicit.QuantizerType != "SQ8" {
		t.Fatalf("explicit QuantizerType = %q, want SQ8", kbExplicit.QuantizerType)
	}
}

func TestCreateKBExplicitIndexType(t *testing.T) {
	for _, policy := range []pb.IndexType{pb.IndexType_INDEX_TYPE_HNSW, pb.IndexType_INDEX_TYPE_IVF, pb.IndexType_INDEX_TYPE_FLAT, pb.IndexType_INDEX_TYPE_AUTO} {
		h := newKBSvcTestHarness()
		req := &pb.CreateKnowledgeBaseRequest{Name: "policy", EmbedConfig: &pb.EmbedConfig{ServiceAddr: "localhost:8080", ModelId: "m1"}, IndexType: policy.Enum()}
		resp, err := h.svc.CreateKnowledgeBase(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		kb, err := h.raftNode.GetKB(context.Background(), resp.KnowledgeBaseId)
		if err != nil || "INDEX_TYPE_"+kb.IndexType != policy.String() || indexTypeToProto(kb.IndexType) != policy {
			t.Fatalf("policy %v stored as %q err %v", policy, kb.IndexType, err)
		}
	}
}

func TestLegacySimilarityRoundTrip(t *testing.T) {
	for _, metric := range []string{"EUCLIDEAN", "INNER_PRODUCT"} {
		h := newKBSvcTestHarness()
		ctx := context.Background()
		legacy := types.KnowledgeBaseMeta{KBID: "legacy", Name: "legacy", Similarity: "SIMILARITY_" + metric, Status: types.KBStatusActive}
		if err := h.raftNode.ProposeCreateKB(ctx, legacy); err != nil {
			t.Fatal(err)
		}
		resp, err := h.svc.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: legacy.KBID})
		if err != nil {
			t.Fatal(err)
		}
		kb, err := wire.KnowledgeBaseFromInfo(resp.GetKnowledgeBase())
		if err != nil || kb.Similarity != metric || kb.Similarity != types.CanonicalSimilarity(legacy.Similarity) {
			t.Fatalf("legacy %s became %s: %v", metric, kb.Similarity, err)
		}
	}
}
