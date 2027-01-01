package service

import (
	"context"
	"testing"

	pb "stratum/api/proto/stratum"
	"stratum/internal/index"
	"stratum/internal/types"
)

// TestGetSystemStatus_ReportsFailedPermanentVersions pins the operator-visible
// half of docs/参考/历史/Stratum_设计文档v13.md §10.1: a version the control layer declared dead
// shows up with its cause chain, so someone can act on it.
func TestGetSystemStatus_ReportsFailedPermanentVersions(t *testing.T) {
	ctx := context.Background()

	h := newAdminHarness()
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID: "kb-1", Name: "kb-1", Status: types.KBStatusActive,
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	versionID, err := h.raftNode.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := h.raftNode.ProposeMarkVersionFailedPermanent(ctx, "kb-1", versionID,
		"data unavailable on every replica", 4); err != nil {
		t.Fatalf("ProposeMarkVersionFailedPermanent: %v", err)
	}

	resp, err := h.svc.GetSystemStatus(ctx, &pb.GetSystemStatusRequest{})
	if err != nil {
		t.Fatalf("GetSystemStatus: %v", err)
	}

	failed := resp.GetFailedPermanentVersions()
	if len(failed) != 1 {
		t.Fatalf("failed_permanent_versions = %v, want the one declared version", failed)
	}
	got := failed[0]
	if got.GetKbId() != "kb-1" || got.GetVersionId() != versionID {
		t.Errorf("reported %s/v%d, want kb-1/v%d", got.GetKbId(), got.GetVersionId(), versionID)
	}
	if got.GetReason() != "data unavailable on every replica" {
		t.Errorf("reason = %q, want the recorded cause", got.GetReason())
	}
	if got.GetFailureCount() != 4 {
		t.Errorf("failure_count = %d, want 4", got.GetFailureCount())
	}

	// A permanent failure is a terminal verdict, not a version waiting to be
	// recovered: it must not be reported as merely data-missing.
	if n := len(resp.GetDataMissingVersions()); n != 0 {
		t.Errorf("data_missing_versions = %d, want 0 for a terminal verdict", n)
	}
}

// A local index build failure is not reported as a permanent data failure:
// it is surfaced in index_build_failures instead.
func TestGetSystemStatus_RetryableFailureIsNotPermanent(t *testing.T) {
	ctx := context.Background()

	h := newAdminHarness()
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID: "kb-1", Name: "kb-1", Status: types.KBStatusActive,
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	versionID, err := h.raftNode.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, versionID); err != nil {
		t.Fatalf("ProposeMarkVersionDataDurable: %v", err)
	}
	h.svc.indexManager = &failedBuildsIndexMgr{
		MockIndexManager: h.indexMgr,
		failed: []index.BuildFailureSnapshot{{
			KBID:         "kb-1",
			VersionID:    versionID,
			FailureCount: 1,
			LastError:    "build crashed",
		}},
	}

	resp, err := h.svc.GetSystemStatus(ctx, &pb.GetSystemStatusRequest{})
	if err != nil {
		t.Fatalf("GetSystemStatus: %v", err)
	}
	if n := len(resp.GetFailedPermanentVersions()); n != 0 {
		t.Errorf("failed_permanent_versions = %d, want 0 for a local index build failure", n)
	}
	if n := len(resp.GetIndexBuildFailures()); n != 1 {
		t.Errorf("index_build_failures = %d, want 1", n)
	}
}
