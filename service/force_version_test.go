package service

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/internal/coordinator"
	"stratum/internal/types"
)

// mustKB / mustVersion keep the tests below about the operator-facing behaviour
// rather than about fixture plumbing.
func mustKB(t *testing.T, h *adminHarness, kbID string) {
	t.Helper()
	if err := h.raftNode.ProposeCreateKB(context.Background(), types.KnowledgeBaseMeta{
		KBID: kbID, Name: kbID, Status: types.KBStatusActive,
	}); err != nil {
		t.Fatalf("ProposeCreateKB(%s): %v", kbID, err)
	}
}

func mustVersion(t *testing.T, h *adminHarness, kbID string) int64 {
	t.Helper()
	id, err := h.raftNode.ProposeCreateVersion(context.Background(), kbID, 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion(%s): %v", kbID, err)
	}
	return id
}

// ListFailedVersions is the operator's work queue (§10.1): every version carrying a
// terminal verdict, with the cause chain, per knowledge base and cluster-wide.
func TestListFailedVersions_ReportsEveryTerminalVerdict(t *testing.T) {
	h := newAdminHarness()
	ctx := context.Background()

	mustKB(t, h, "kb-1")
	dataV := mustVersion(t, h, "kb-1")
	healthyV := mustVersion(t, h, "kb-1")
	if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, healthyV); err != nil {
		t.Fatal(err)
	}
	if err := h.raftNode.ProposeMarkVersionFailedPermanent(ctx, "kb-1", dataV, "data unavailable on every replica", 5); err != nil {
		t.Fatal(err)
	}
	// A second knowledge base: the cluster-wide form has to span them, which is the
	// question an operator asks right after finding the first one.
	mustKB(t, h, "kb-2")
	otherV := mustVersion(t, h, "kb-2")
	if err := h.raftNode.ProposeMarkVersionFailedPermanent(ctx, "kb-2", otherV, "disk full", 5); err != nil {
		t.Fatal(err)
	}

	one, err := h.svc.ListFailedVersions(ctx, &pb.ListFailedVersionsRequest{KnowledgeBaseId: "kb-1"})
	if err != nil {
		t.Fatalf("ListFailedVersions(kb-1): %v", err)
	}
	if got := len(one.GetVersions()); got != 1 {
		t.Fatalf("kb-1 failed versions = %d, want 1 (the healthy version is not in the queue)", got)
	}
	byVersion := map[int64]*pb.FailedVersion{}
	for _, v := range one.GetVersions() {
		byVersion[v.GetVersionId()] = v
	}
	if v := byVersion[dataV]; v == nil {
		t.Fatal("the data-side verdict is missing from the queue")
	} else if v.GetReason() != "data unavailable on every replica" || v.GetFailureCount() != 5 {
		t.Errorf("cause chain = (%q, %d), want the recorded one", v.GetReason(), v.GetFailureCount())
	}
	if _, ok := byVersion[healthyV]; ok {
		t.Error("a durable version is not waiting for anyone")
	}
	if _, ok := byVersion[otherV]; ok {
		t.Error("a version of another knowledge base leaked into the per-knowledge-base answer")
	}

	all, err := h.svc.ListFailedVersions(ctx, &pb.ListFailedVersionsRequest{})
	if err != nil {
		t.Fatalf("ListFailedVersions(everything): %v", err)
	}
	if got := len(all.GetVersions()); got != 2 {
		t.Errorf("cluster-wide failed versions = %d, want 2", got)
	}

	// A version already on its way out is not "waiting for a human": it is being
	// removed, and it is reported as such by deleting_versions instead.
	if _, err := h.raftNode.ProposeMarkVersionDeleting(ctx, "kb-1", dataV, types.VersionDeleteSubtree); err != nil {
		t.Fatalf("MarkVersionDeleting on a data-terminal version: %v", err)
	}
	after, err := h.svc.ListFailedVersions(ctx, &pb.ListFailedVersionsRequest{KnowledgeBaseId: "kb-1"})
	if err != nil {
		t.Fatalf("ListFailedVersions after the delete: %v", err)
	}
	if got := len(after.GetVersions()); got != 0 {
		t.Errorf("failed versions after the delete = %v, want empty (the one being removed is not a task)", after.GetVersions())
	}
}

// ForceAbandonVersion is the other answer: the terminated version leaves the chain,
// with the same asynchronous cleanup DeleteVersion uses.
func TestForceAbandonVersion_RemovesATerminatedVersion(t *testing.T) {
	ctx := context.Background()
	dvc := coordinator.NewMockDeleteVersionCoordinator()
	h := newAdminHarness(WithDeleteVersionCoordinator(dvc))

	mustKB(t, h, "kb-1")
	versionID := mustVersion(t, h, "kb-1")
	if err := h.raftNode.ProposeMarkVersionFailedPermanent(ctx, "kb-1", versionID,
		"data unavailable", 5); err != nil {
		t.Fatal(err)
	}

	resp, err := h.svc.ForceAbandonVersion(ctx, &pb.ForceAbandonVersionRequest{KnowledgeBaseId: "kb-1", VersionId: versionID})
	if err != nil {
		t.Fatalf("ForceAbandonVersion: %v", err)
	}
	if !resp.GetSuccess() {
		t.Error("expected success=true")
	}
	if got := resp.GetDeletedVersionIds(); len(got) != 1 || got[0] != versionID {
		t.Errorf("deleted_version_ids = %v, want [%d]: SINGLE mode, the version the operator named", got, versionID)
	}

	// The cleanup is asynchronous, exactly as DeleteVersion's is.
	time.Sleep(10 * time.Millisecond)
	if calls := dvc.Calls(); len(calls) != 1 || calls[0] != "kb-1" {
		t.Errorf("DeleteVersionCoordinator.Execute calls = %v, want [kb-1]", calls)
	}

	versions, err := h.raftNode.ListVersions(ctx, "kb-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range versions {
		if v.VersionID == versionID && !v.Deleting {
			t.Error("the version should be marked Deleting")
		}
	}
}

func TestForceAbandonVersion_Refusals(t *testing.T) {
	ctx := context.Background()

	t.Run("a healthy version is DeleteVersion's business", func(t *testing.T) {
		h := newAdminHarness(WithDeleteVersionCoordinator(coordinator.NewMockDeleteVersionCoordinator()))
		mustKB(t, h, "kb-1")
		versionID := mustVersion(t, h, "kb-1")
		if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, versionID); err != nil {
			t.Fatal(err)
		}

		_, err := h.svc.ForceAbandonVersion(ctx, &pb.ForceAbandonVersionRequest{KnowledgeBaseId: "kb-1", VersionId: versionID})
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("abandoning a healthy version = %v (%v), want FailedPrecondition", err, status.Code(err))
		}
	})

	t.Run("missing version", func(t *testing.T) {
		h := newAdminHarness(WithDeleteVersionCoordinator(coordinator.NewMockDeleteVersionCoordinator()))
		mustKB(t, h, "kb-1")

		_, err := h.svc.ForceAbandonVersion(ctx, &pb.ForceAbandonVersionRequest{KnowledgeBaseId: "kb-1", VersionId: 999})
		if status.Code(err) != codes.NotFound {
			t.Errorf("abandoning a missing version = %v (%v), want NotFound", err, status.Code(err))
		}
	})

	t.Run("without a cleanup coordinator", func(t *testing.T) {
		h := newAdminHarness() // no SetDeleteVersionCoordinator
		mustKB(t, h, "kb-1")
		versionID := mustVersion(t, h, "kb-1")
		if err := h.raftNode.ProposeMarkVersionFailedPermanent(ctx, "kb-1", versionID,
			"data unavailable", 5); err != nil {
			t.Fatal(err)
		}

		_, err := h.svc.ForceAbandonVersion(ctx, &pb.ForceAbandonVersionRequest{KnowledgeBaseId: "kb-1", VersionId: versionID})
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("abandoning without a coordinator = %v (%v), want Unimplemented: marking a version Deleting and leaving nobody to clean it up is worse than refusing", err, status.Code(err))
		}
	})
}
