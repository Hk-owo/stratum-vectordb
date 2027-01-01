package service

import (
	"context"
	"slices"
	"testing"

	pb "stratum/api/proto/stratum"
	"stratum/internal/chunkstore"
	"stratum/internal/docstore"
	"stratum/internal/index"
	"stratum/internal/raft"
	"stratum/internal/types"
	"stratum/internal/wal"
)

// adminHarness bundles dependencies for AdminService tests.
type adminHarness struct {
	svc      *AdminServiceImpl
	raftNode *raft.MockRaftNode
	indexMgr *index.MockIndexManager
	wal      *wal.MockWAL
}

func newAdminHarness(opts ...AdminOption) *adminHarness {
	w := wal.NewMockWAL()
	rn := raft.NewMockRaftNode(w)
	// Wire index deps with trivial in-memory data sources so the async
	// build goroutine TriggerBuild spawns never panics on nil callbacks.
	im := index.NewMockIndexManager(index.MockIndexManagerDeps{
		ListDocIDs:         func(ctx context.Context, kbID string, versionID int64) ([]string, error) { return nil, nil },
		ListChunkIDsByDocs: func(ctx context.Context, kbID string, docIDs []string) ([]string, error) { return nil, nil },
		ReadChunkVector:    func(ctx context.Context, kbID, chunkID string) ([]float32, error) { return nil, nil },
	}, 16, 0)
	svc := NewAdminService(1, rn, im, docstore.NewMockDocStore(), chunkstore.NewMockChunkStore(), w, nil, nil, opts...)
	return &adminHarness{svc: svc, raftNode: rn, indexMgr: im, wal: w}
}

// noLeaderRaft wraps MockRaftNode to report a leaderless cluster, for
// HealthCheck's degraded path.
type noLeaderRaft struct {
	*raft.MockRaftNode
}

func (r *noLeaderRaft) GetClusterStatus(context.Context) (types.ClusterStatus, error) {
	return types.ClusterStatus{HasLeader: false, MemberCount: 1}, nil
}

// failingTriggerBuild wraps MockIndexManager to make TriggerBuild fail.
type failingTriggerBuild struct {
	*index.MockIndexManager
}

func (m *failingTriggerBuild) TriggerBuild(context.Context, string, int64) error {
	return context.DeadlineExceeded
}

func TestAdmin_HealthCheck_Healthy(t *testing.T) {
	h := newAdminHarness()
	resp, err := h.svc.HealthCheck(context.Background(), &pb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if resp.Status != pb.HealthStatus_HEALTH_STATUS_HEALTHY {
		t.Errorf("status = %v, want HEALTHY", resp.Status)
	}
	if resp.Details != "ok" {
		t.Errorf("details = %q, want %q", resp.Details, "ok")
	}
}

func TestAdmin_HealthCheck_DegradedNoLeader(t *testing.T) {
	w := wal.NewMockWAL()
	rn := &noLeaderRaft{MockRaftNode: raft.NewMockRaftNode(w)}
	im := index.NewMockIndexManager(index.MockIndexManagerDeps{}, 16, 0)
	svc := NewAdminService(1, rn, im, docstore.NewMockDocStore(), chunkstore.NewMockChunkStore(), w, nil, nil)

	resp, err := svc.HealthCheck(context.Background(), &pb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if resp.Status != pb.HealthStatus_HEALTH_STATUS_DEGRADED {
		t.Errorf("status = %v, want DEGRADED", resp.Status)
	}
	if resp.Details == "" {
		t.Error("expected non-empty details for degraded health")
	}
}

func TestAdmin_HealthCheck_DegradedIndex(t *testing.T) {
	h := newAdminHarness()
	h.indexMgr.SetPingError(context.DeadlineExceeded)

	resp, err := h.svc.HealthCheck(context.Background(), &pb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if resp.Status != pb.HealthStatus_HEALTH_STATUS_DEGRADED {
		t.Errorf("status = %v, want DEGRADED", resp.Status)
	}
}

func TestAdmin_GetClusterStatus_Leader(t *testing.T) {
	h := newAdminHarness()
	resp, err := h.svc.GetClusterStatus(context.Background(), &pb.GetClusterStatusRequest{})
	if err != nil {
		t.Fatalf("GetClusterStatus: %v", err)
	}
	if resp.NodeId != 1 {
		t.Errorf("node_id = %d, want 1", resp.NodeId)
	}
	if !resp.HasLeader {
		t.Error("has_leader = false, want true")
	}
	if resp.LeaderId != 1 {
		t.Errorf("leader_id = %d, want 1", resp.LeaderId)
	}
	if resp.MemberCount != 1 {
		t.Errorf("member_count = %d, want 1", resp.MemberCount)
	}
}

func TestAdmin_GetClusterStatus_NoLeader(t *testing.T) {
	w := wal.NewMockWAL()
	rn := &noLeaderRaft{MockRaftNode: raft.NewMockRaftNode(w)}
	im := index.NewMockIndexManager(index.MockIndexManagerDeps{}, 16, 0)
	svc := NewAdminService(1, rn, im, docstore.NewMockDocStore(), chunkstore.NewMockChunkStore(), w, nil, nil)

	resp, err := svc.GetClusterStatus(context.Background(), &pb.GetClusterStatusRequest{})
	if err != nil {
		t.Fatalf("GetClusterStatus: %v", err)
	}
	if resp.HasLeader {
		t.Error("has_leader = true, want false")
	}
	if resp.LeaderId != 0 {
		t.Errorf("leader_id = %d, want 0", resp.LeaderId)
	}
}

// failedBuildsIndexMgr wraps MockIndexManager to report local index build failures.
type failedBuildsIndexMgr struct {
	*index.MockIndexManager
	failed []index.BuildFailureSnapshot
}

func (m *failedBuildsIndexMgr) FailedBuilds() []index.BuildFailureSnapshot {
	return m.failed
}

func TestAdmin_GetSystemStatus_StuckAndFailed(t *testing.T) {
	h := newAdminHarness()
	ctx := context.Background()

	// kb-good: one healthy version.
	if err := h.raftNode.ProposeCreateKB(ctx, kbMeta("kb-good", types.KBStatusActive)); err != nil {
		t.Fatal(err)
	}
	goodV, err := h.raftNode.ProposeCreateVersion(ctx, "kb-good", 0)
	if err != nil {
		t.Fatal(err)
	}

	// kb-stuck: a version with a local index build failure.
	if err := h.raftNode.ProposeCreateKB(ctx, kbMeta("kb-stuck", types.KBStatusActive)); err != nil {
		t.Fatal(err)
	}
	stuckV, err := h.raftNode.ProposeCreateVersion(ctx, "kb-stuck", 0)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.indexManager = &failedBuildsIndexMgr{
		MockIndexManager: h.indexMgr,
		failed: []index.BuildFailureSnapshot{{
			KBID:         "kb-stuck",
			VersionID:    stuckV,
			FailureCount: 2,
			LastError:    "vecstore unavailable",
		}},
	}

	// kb-dead: delete failed.
	if err := h.raftNode.ProposeCreateKB(ctx, kbMeta("kb-dead", types.KBStatusDeleteFailed)); err != nil {
		t.Fatal(err)
	}

	// WAL replay counters: one delete-mark stuck, one version write stuck.
	h.wal.IncrementReplayCounter(types.PendingRecord{Type: types.PendingRecordTypeDeleteMark, KBID: "kb-dead"})
	h.wal.IncrementReplayCounter(types.PendingRecord{Type: types.PendingRecordTypeVersionWrite, VersionID: stuckV})

	resp, err := h.svc.GetSystemStatus(ctx, &pb.GetSystemStatusRequest{})
	if err != nil {
		t.Fatalf("GetSystemStatus: %v", err)
	}
	if resp.Health == nil {
		t.Fatal("expected health in system status")
	}

	// Index build failures: exactly the failed one.
	if len(resp.IndexBuildFailures) != 1 || resp.IndexBuildFailures[0].KbId != "kb-stuck" || resp.IndexBuildFailures[0].VersionId != stuckV {
		t.Errorf("index_build_failures = %+v, want [kb-stuck v%d]", resp.IndexBuildFailures, stuckV)
	}
	if resp.IndexBuildFailures[0].FailureCount != 2 || resp.IndexBuildFailures[0].LastError != "vecstore unavailable" {
		t.Errorf("index_build_failures[0] = %+v, want failure_count=2 last_error='vecstore unavailable'", resp.IndexBuildFailures[0])
	}

	// Delete-failed KBs.
	if len(resp.DeleteFailedKbs) != 1 || resp.DeleteFailedKbs[0] != "kb-dead" {
		t.Errorf("delete_failed_kbs = %v, want [kb-dead]", resp.DeleteFailedKbs)
	}

	// WAL alerts: two counters.
	if len(resp.WalAlerts) != 2 {
		t.Fatalf("wal_alerts = %+v, want 2 entries", resp.WalAlerts)
	}
	hasDeleteAlert := false
	for _, a := range resp.WalAlerts {
		if a.RetryCount == 1 && a.Description != "" {
			if a.Description == "delete mark for kb-dead" {
				hasDeleteAlert = true
			}
		}
	}
	if !hasDeleteAlert {
		t.Errorf("expected a delete-mark WAL alert, got %+v", resp.WalAlerts)
	}

	// A healthy version must not be reported as failed.
	_ = goodV
}

// Both entry points must validate the KB/version pair and durable data before
// registering retention interest or triggering a build.
func TestAdmin_IndexRequests(t *testing.T) {
	for _, op := range []string{"rebuild", "warmup"} {
		for _, scenario := range []string{"success", "missing", "foreign", "not_durable", "build_error"} {
			t.Run(op+"/"+scenario, func(t *testing.T) {
				ctx := t.Context()
				h := newAdminHarness()
				if scenario == "build_error" {
					h.svc.indexManager = &failingTriggerBuild{MockIndexManager: h.indexMgr}
				}
				create := func(kb string) int64 {
					t.Helper()
					if err := h.raftNode.ProposeCreateKB(ctx, kbMeta(kb, types.KBStatusActive)); err != nil {
						t.Fatal(err)
					}
					id, err := h.raftNode.ProposeCreateVersion(ctx, kb, 0)
					if err != nil {
						t.Fatal(err)
					}
					return id
				}
				id := create("kb-a")
				if scenario == "foreign" {
					id = create("kb-b")
				}
				if scenario != "not_durable" {
					if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, id); err != nil {
						t.Fatal(err)
					}
				}
				requestID := id
				if scenario == "missing" {
					requestID += 999
				}
				var success bool
				var err error
				if op == "warmup" {
					resp, e := h.svc.WarmupVersion(ctx, &pb.WarmupVersionRequest{KnowledgeBaseId: "kb-a", VersionId: requestID})
					success, err = resp.GetSuccess(), e
				} else {
					resp, e := h.svc.RebuildIndex(ctx, &pb.RebuildIndexRequest{KnowledgeBaseId: "kb-a", VersionId: requestID})
					success, err = resp.GetSuccess(), e
				}
				wantSuccess := scenario == "success"
				if (err == nil) != wantSuccess || success != wantSuccess {
					t.Fatalf("success=%v err=%v", success, err)
				}
				wantInterest := []int64{id}
				if scenario == "missing" || scenario == "foreign" || scenario == "not_durable" {
					wantInterest = nil
				}
				if got := h.indexMgr.Interested(); !slices.Equal(got, wantInterest) {
					t.Fatalf("interest=%v, want %v", got, wantInterest)
				}
			})
		}
	}
}

func kbMeta(kbID string, status types.KBStatus) types.KnowledgeBaseMeta {
	return types.KnowledgeBaseMeta{
		KBID:             kbID,
		Name:             kbID,
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
		Status:           status,
	}
}

// TriggerBuildBackfill satisfies index.IndexManager. Reconcile schedules through
// this one; for this implementation it is the same build as TriggerBuild.
func (m *failingTriggerBuild) TriggerBuildBackfill(ctx context.Context, kbID string, versionID int64) error {
	return m.TriggerBuild(ctx, kbID, versionID)
}

// RebuildIndex and WarmupVersion must register the version with the retention
// policy. Both ask for an artifact that is usually outside the newest-N window
// — that is precisely why someone rebuilds it by hand — so without the
// registration the next retention pass drops what they just built.
func TestAdmin_RebuildAndWarmupRegisterRetentionInterest(t *testing.T) {
	h := newAdminHarness()
	ctx := context.Background()

	// Two knowledge bases, one version each: a version cannot parent another
	// while it is still PENDING, and what matters here is which versions got
	// registered, not how they were created.
	var rebuildID, warmupID int64
	for i, kbID := range []string{"kb-rebuild", "kb-warmup"} {
		if err := h.raftNode.ProposeCreateKB(ctx, kbMeta(kbID, types.KBStatusActive)); err != nil {
			t.Fatal(err)
		}
		v, err := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, v); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			rebuildID = v
		} else {
			warmupID = v
		}
	}

	if _, err := h.svc.RebuildIndex(ctx, &pb.RebuildIndexRequest{KnowledgeBaseId: "kb-rebuild", VersionId: rebuildID}); err != nil {
		t.Fatalf("RebuildIndex: %v", err)
	}
	if _, err := h.svc.WarmupVersion(ctx, &pb.WarmupVersionRequest{KnowledgeBaseId: "kb-warmup", VersionId: warmupID}); err != nil {
		t.Fatalf("WarmupVersion: %v", err)
	}

	got := h.indexMgr.Interested()
	want := []int64{rebuildID, warmupID}
	if len(got) != len(want) {
		t.Fatalf("RecordInterest called for %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("RecordInterest called for %v, want %v", got, want)
		}
	}
}
