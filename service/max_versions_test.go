package service

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	stratumerrors "stratum/internal/errors"
)

func TestKnowledgeBaseService_MaxVersions_CreateUpdateAndOverLimit(t *testing.T) {
	h := newKBSvcTestHarness()
	ctx := context.Background()

	// Negative max_versions rejected on CreateKnowledgeBase.
	if _, err := h.svc.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
		Name:        "bad",
		MaxVersions: -1,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateKnowledgeBase(-1) code = %v, want InvalidArgument", status.Code(err))
	}

	created, err := h.svc.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
		Name:        "bounded",
		MaxVersions: 3,
	})
	if err != nil {
		t.Fatalf("CreateKnowledgeBase: %v", err)
	}
	kbID := created.GetKnowledgeBaseId()

	got, err := h.svc.GetKnowledgeBase(ctx, &pb.GetKnowledgeBaseRequest{KnowledgeBaseId: kbID})
	if err != nil {
		t.Fatalf("GetKnowledgeBase: %v", err)
	}
	if got.GetKnowledgeBase().GetMaxVersions() != 3 {
		t.Fatalf("MaxVersions = %d, want 3", got.GetKnowledgeBase().GetMaxVersions())
	}

	// Seed 3 durable versions and pin active at v2.
	var prev int64
	var ids []int64
	for i := 0; i < 3; i++ {
		v, err := h.raftNode.ProposeCreateVersion(ctx, kbID, prev)
		if err != nil {
			t.Fatalf("create v%d: %v", i+1, err)
		}
		if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, v); err != nil {
			t.Fatalf("durable v%d: %v", v, err)
		}
		ids = append(ids, v)
		prev = v
	}
	if err := h.raftNode.ProposeRollback(ctx, kbID, ids[1]); err != nil {
		t.Fatalf("rollback v2: %v", err)
	}

	// Invalid arguments rejected on UpdateKnowledgeBaseMaxVersions.
	if _, err := h.svc.UpdateKnowledgeBaseMaxVersions(ctx, &pb.UpdateKnowledgeBaseMaxVersionsRequest{
		KnowledgeBaseId: "",
		MaxVersions:     1,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty kb_id code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := h.svc.UpdateKnowledgeBaseMaxVersions(ctx, &pb.UpdateKnowledgeBaseMaxVersionsRequest{
		KnowledgeBaseId: kbID,
		MaxVersions:     -2,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative max_versions code = %v, want InvalidArgument", status.Code(err))
	}

	// Lower max_versions to 1: v1 pruned, v2 (active) and v3 stay (liveCount=2 > 1).
	upd, err := h.svc.UpdateKnowledgeBaseMaxVersions(ctx, &pb.UpdateKnowledgeBaseMaxVersionsRequest{
		KnowledgeBaseId: kbID,
		MaxVersions:     1,
	})
	if err != nil {
		t.Fatalf("UpdateKnowledgeBaseMaxVersions(1): %v", err)
	}
	if !upd.GetSuccess() || len(upd.GetPrunedVersionIds()) != 1 || upd.GetPrunedVersionIds()[0] != ids[0] || upd.GetLiveVersionCount() != 2 {
		t.Fatalf("unexpected update response: %+v", upd)
	}

	// Confirm ErrVersionLimitExceeded maps to FailedPrecondition with wire name.
	stErr := stratumerrors.ToGRPCStatus(stratumerrors.ErrVersionLimitExceeded)
	if status.Code(stErr) != codes.FailedPrecondition || stratumerrors.ReasonOf(stErr) != "version_limit_exceeded" {
		t.Fatalf("ToGRPCStatus(ErrVersionLimitExceeded) = (%v, reason=%q)", status.Code(stErr), stratumerrors.ReasonOf(stErr))
	}
}
