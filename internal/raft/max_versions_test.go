package raft

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	pb "stratum/api/proto/stratum"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/storage"
	"stratum/internal/types"
	"stratum/internal/wal"
)

func createAndSettleVersion(t *testing.T, sm *stateMachine, w wal.WAL, kbID string, parentID int64, reqID string) (int64, applyResult) {
	t.Helper()
	ctx := context.Background()
	created := sm.apply(ctx, newCreateVersionCommand(kbID, parentID, reqID), w, zap.NewNop())
	if created.Err != nil {
		t.Fatalf("create version (parent=%d): %v", parentID, created.Err)
	}
	res := sm.apply(ctx, newUpdateVersionSummaryCommand(created.VersionID, types.EmptyDocIDSetHash), w, zap.NewNop())
	if res.Err != nil {
		t.Fatalf("update summary v%d: %v", created.VersionID, res.Err)
	}
	return created.VersionID, res
}

func TestStateMachine_MaxVersions_RollingAutoPrune(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := context.Background()

	kb := testKB("kb-bounded")
	kb.MaxVersions = 2
	if res := sm.apply(ctx, newCreateKBCommand(kb), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}

	v1, res1 := createAndSettleVersion(t, sm, w, "kb-bounded", 0, "r1")
	if len(res1.DeletedVersionIDs) != 0 {
		t.Fatalf("v1 should not prune, got %v", res1.DeletedVersionIDs)
	}
	v2, res2 := createAndSettleVersion(t, sm, w, "kb-bounded", v1, "r2")
	if len(res2.DeletedVersionIDs) != 0 {
		t.Fatalf("v2 should not prune, got %v", res2.DeletedVersionIDs)
	}

	// v3 settles -> v1 must be pruned and v2 becomes the new root.
	v3, res3 := createAndSettleVersion(t, sm, w, "kb-bounded", v2, "r3")
	if !reflect.DeepEqual(res3.DeletedVersionIDs, []int64{v1}) {
		t.Fatalf("v3 pruned = %v, want [%d]", res3.DeletedVersionIDs, v1)
	}
	if res3.PrunedKBID != "kb-bounded" {
		t.Fatalf("PrunedKBID = %q, want kb-bounded", res3.PrunedKBID)
	}
	if !sm.versions[v1].Deleting {
		t.Fatalf("v1 should be marked Deleting")
	}
	if sm.versions[v2].ParentVersionID != 0 {
		t.Fatalf("v2 parent = %d, want 0 (new root)", sm.versions[v2].ParentVersionID)
	}

	// v4 settles (even while v1 is still Deleting) -> v2 is pruned, v3 becomes root.
	v4, res4 := createAndSettleVersion(t, sm, w, "kb-bounded", v3, "r4")
	if !reflect.DeepEqual(res4.DeletedVersionIDs, []int64{v2}) {
		t.Fatalf("v4 pruned = %v, want [%d]", res4.DeletedVersionIDs, v2)
	}
	if sm.versions[v3].ParentVersionID != 0 {
		t.Fatalf("v3 parent = %d, want 0", sm.versions[v3].ParentVersionID)
	}
	if live := sm.liveVersionsLocked("kb-bounded"); !reflect.DeepEqual(live, []int64{v3, v4}) {
		t.Fatalf("live versions = %v, want [%d %d]", live, v3, v4)
	}
}

func TestStateMachine_MaxVersions_One_ActivePinned_NoDeadlockAndWriteGate(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := context.Background()

	kb := testKB("kb-one")
	kb.MaxVersions = 1
	if res := sm.apply(ctx, newCreateKBCommand(kb), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}

	v1, _ := createAndSettleVersion(t, sm, w, "kb-one", 0, "r1")
	if res := sm.apply(ctx, newRollbackCommand("kb-one", v1), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("activate v1: %v", res.Err)
	}

	// liveCount(1) == MaxVersions(1): writing v2 MUST be allowed so MaxVersions=1
	// does not deadlock when v1 is ActiveVersionID.
	v2, res2 := createAndSettleVersion(t, sm, w, "kb-one", v1, "r2")
	if len(res2.DeletedVersionIDs) != 0 {
		t.Fatalf("v1 is active and must not be pruned, got %v", res2.DeletedVersionIDs)
	}
	if sm.countLiveVersionsLocked("kb-one") != 2 {
		t.Fatalf("live count = %d, want 2 (temporarily over limit)", sm.countLiveVersionsLocked("kb-one"))
	}

	// Idempotent retry for v2 MUST still succeed even while over limit.
	retryRes := sm.apply(ctx, newCreateVersionCommand("kb-one", v1, "r2"), w, zap.NewNop())
	if retryRes.Err != nil || retryRes.VersionID != v2 {
		t.Fatalf("idempotent retry = (%d, %v), want (%d, nil)", retryRes.VersionID, retryRes.Err, v2)
	}

	// A brand new write while liveCount(2) > MaxVersions(1) MUST be rejected.
	blocked := sm.apply(ctx, newCreateVersionCommand("kb-one", v2, "r3"), w, zap.NewNop())
	if !errors.Is(blocked.Err, stratumerrors.ErrVersionLimitExceeded) {
		t.Fatalf("over-limit CreateVersion err = %v, want ErrVersionLimitExceeded", blocked.Err)
	}

	// Switching ActiveVersionID to v2 immediately prunes v1 and unblocks writes.
	rbRes := sm.apply(ctx, newRollbackCommand("kb-one", v2), w, zap.NewNop())
	if rbRes.Err != nil {
		t.Fatalf("rollback to v2: %v", rbRes.Err)
	}
	if !reflect.DeepEqual(rbRes.DeletedVersionIDs, []int64{v1}) {
		t.Fatalf("rollback pruned = %v, want [%d]", rbRes.DeletedVersionIDs, v1)
	}
	if sm.countLiveVersionsLocked("kb-one") != 1 {
		t.Fatalf("live count after rollback = %d, want 1", sm.countLiveVersionsLocked("kb-one"))
	}

	// Now writing v3 succeeds.
	v3, _ := createAndSettleVersion(t, sm, w, "kb-one", v2, "r3")
	if v3 <= v2 {
		t.Fatalf("expected new version > v%d, got v%d", v2, v3)
	}
}

func TestStateMachine_UpdateKBMaxVersions_DynamicLowerRaiseAndActiveBlock(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := context.Background()

	kb := testKB("kb-dyn")
	if res := sm.apply(ctx, newCreateKBCommand(kb), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}

	// Negative max_versions rejected on both CreateKB and UpdateKBMaxVersions.
	badKB := testKB("kb-neg")
	badKB.MaxVersions = -1
	if res := sm.apply(ctx, newCreateKBCommand(badKB), w, zap.NewNop()); !errors.Is(res.Err, stratumerrors.ErrInvalidArgument) {
		t.Fatalf("CreateKB(-1) err = %v, want ErrInvalidArgument", res.Err)
	}
	if res := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb-dyn", -1), w, zap.NewNop()); !errors.Is(res.Err, stratumerrors.ErrInvalidArgument) {
		t.Fatalf("UpdateKBMaxVersions(-1) err = %v, want ErrInvalidArgument", res.Err)
	}

	var prev int64
	var ids []int64
	for i := 0; i < 5; i++ {
		v, _ := createAndSettleVersion(t, sm, w, "kb-dyn", prev, "")
		ids = append(ids, v)
		prev = v
	}
	// Pin ActiveVersionID at ids[1] (v2).
	if res := sm.apply(ctx, newRollbackCommand("kb-dyn", ids[1]), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("activate v2: %v", res.Err)
	}

	// Lower max_versions to 2: only ids[0] (v1) can be pruned because ids[1] is active.
	upd := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb-dyn", 2), w, zap.NewNop())
	if upd.Err != nil {
		t.Fatalf("UpdateKBMaxVersions(2): %v", upd.Err)
	}
	if !reflect.DeepEqual(upd.DeletedVersionIDs, []int64{ids[0]}) {
		t.Fatalf("pruned = %v, want [%d]", upd.DeletedVersionIDs, ids[0])
	}
	if upd.LiveVersionCount != 4 {
		t.Fatalf("live count = %d, want 4", upd.LiveVersionCount)
	}
	if sm.versions[ids[1]].ParentVersionID != 0 {
		t.Fatalf("v2 should become new root, parent = %d", sm.versions[ids[1]].ParentVersionID)
	}

	// Over limit (4 > 2): new write rejected.
	if res := sm.apply(ctx, newCreateVersionCommand("kb-dyn", ids[4], ""), w, zap.NewNop()); !errors.Is(res.Err, stratumerrors.ErrVersionLimitExceeded) {
		t.Fatalf("over-limit write err = %v, want ErrVersionLimitExceeded", res.Err)
	}

	// Raising back to 0 (unbounded) immediately lifts the write gate.
	unbounded := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb-dyn", 0), w, zap.NewNop())
	if unbounded.Err != nil || unbounded.LiveVersionCount != 4 || len(unbounded.DeletedVersionIDs) != 0 {
		t.Fatalf("UpdateKBMaxVersions(0) = %+v", unbounded)
	}
	v6, _ := createAndSettleVersion(t, sm, w, "kb-dyn", ids[4], "")
	if v6 <= ids[4] {
		t.Fatalf("expected v6 > v5")
	}
}

func TestStateMachine_MaxVersions_SkipsDuringMigrationAndPreservesSnapshot(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := context.Background()

	kb := testKB("kb-mig")
	kb.MaxVersions = 5
	if res := sm.apply(ctx, newCreateKBCommand(kb), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}
	v1, _ := createAndSettleVersion(t, sm, w, "kb-mig", 0, "")
	v2, _ := createAndSettleVersion(t, sm, w, "kb-mig", v1, "")
	_, _ = createAndSettleVersion(t, sm, w, "kb-mig", v2, "")

	// Simulate an active migration on kb-mig.
	if sm.directory.Migrations == nil {
		sm.directory.Migrations = make(map[string]storage.Migration)
	}
	sm.directory.Migrations["op-1"] = storage.Migration{
		Request: storage.MigrationRequest{OperationID: "op-1", KBID: "kb-mig"},
		Phase:   storage.MigrationDraining,
	}
	upd := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb-mig", 1), w, zap.NewNop())
	if upd.Err != nil {
		t.Fatalf("UpdateKBMaxVersions during migration: %v", upd.Err)
	}
	if len(upd.DeletedVersionIDs) != 0 || upd.LiveVersionCount != 3 {
		t.Fatalf("migration should pause pruning, got pruned=%v live=%d", upd.DeletedVersionIDs, upd.LiveVersionCount)
	}

	// Snapshot round-trip preserves MaxVersions.
	data, err := sm.serialize()
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	restored := newStateMachine()
	if err := restored.restore(data); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restored.kbs["kb-mig"].MaxVersions != 1 {
		t.Fatalf("restored MaxVersions = %d, want 1", restored.kbs["kb-mig"].MaxVersions)
	}
}

func TestRaftNodeImpl_AutoPruneTriggersDirtyAndLeaderCallback(t *testing.T) {
	ctx := context.Background()
	prunedCh := make(chan string, 4)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	raftAddr := lis.Addr().String()
	_ = lis.Close()

	node, err := NewRaftNodeImpl(Config{
		NodeID:   1,
		DataDir:  filepath.Join(t.TempDir(), "raft"),
		RaftAddr: raftAddr,
		Peers:    []PeerConfig{{ID: 1, RaftAddr: raftAddr}},
		WAL:      wal.NewMockWAL(),
		Logger:   zap.NewNop(),
	},
		WithNodeID(1),
		WithOnVersionsMarkedDeleting(func(kbID string) {
			prunedCh <- kbID
		}),
	)
	if err != nil {
		t.Fatalf("NewRaftNodeImpl: %v", err)
	}
	defer node.Stop()

	deadline := time.Now().Add(5 * time.Second)
	for !node.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("single raft node did not become leader")
		}
		time.Sleep(20 * time.Millisecond)
	}

	kb := testKB("kb-hook")
	kb.MaxVersions = 1
	if err := node.ProposeCreateKB(ctx, kb); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}

	v1, err := node.ProposeCreateVersion(ctx, "kb-hook", 0)
	if err != nil {
		t.Fatalf("v1: %v", err)
	}
	if err := node.ProposeUpdateVersionSummary(ctx, v1, "h1"); err != nil {
		t.Fatalf("summary v1: %v", err)
	}

	v2, err := node.ProposeCreateVersion(ctx, "kb-hook", v1)
	if err != nil {
		t.Fatalf("v2: %v", err)
	}
	if err := node.ProposeUpdateVersionSummary(ctx, v2, "h2"); err != nil {
		t.Fatalf("summary v2: %v", err)
	}

	select {
	case got := <-prunedCh:
		if got != "kb-hook" {
			t.Fatalf("callback kbID = %q, want kb-hook", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for onVersionsMarkedDeleting callback")
	}

	dirty := node.TakeDirtyDeletingKBs()
	if !reflect.DeepEqual(dirty, []string{"kb-hook"}) {
		t.Fatalf("dirty KBs = %v, want [kb-hook]", dirty)
	}

	// Verify RemoteRaftNode + InternalServiceServer.Propose round-trip for
	// ProposeUpdateKBMaxVersions (including LiveVersionCount & DeletedVersionIDs).
	bufLis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterInternalServiceServer(srv, NewInternalServiceServer(node))
	go func() { _ = srv.Serve(bufLis) }()
	t.Cleanup(srv.Stop)

	remote := &RemoteRaftNode{
		ControlAddrs: map[int64]string{1: "passthrough:///bufnet"},
		Dial: func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
			return grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return bufLis.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
		},
	}

	pruned, liveCount, err := remote.ProposeUpdateKBMaxVersions(ctx, "kb-hook", 0)
	if err != nil {
		t.Fatalf("RemoteRaftNode.ProposeUpdateKBMaxVersions: %v", err)
	}
	if len(pruned) != 0 || liveCount != 1 {
		t.Fatalf("RemoteRaftNode update = (pruned=%v, live=%d), want ([], 1)", pruned, liveCount)
	}
}

func TestStateMachine_MaxVersions_MigrationCancelAndActivateResumePruning(t *testing.T) {
	ctx := context.Background()

	// Case 1: Cancel migration resumes deferred pruning and unblocks writes.
	sm, w := migrationSM(t)
	kb := sm.kbs["kb"]
	kb.ActiveVersionID = 0
	kb.MaxVersions = 5
	sm.kbs["kb"] = kb
	sm.nextVersionID = 2
	v2, _ := createAndSettleVersion(t, sm, w, "kb", 1, "")
	v3, _ := createAndSettleVersion(t, sm, w, "kb", v2, "")

	migReq := storage.MigrationRequest{
		OperationID:   "op-cancel",
		KBID:          "kb",
		ExpectedEpoch: 1,
		FromID:        2,
		ToID:          3,
	}
	if res := sm.apply(ctx, command{Type: cmdBeginKBMigration, Migration: &migReq}, w, zap.NewNop()); res.Err != nil {
		t.Fatalf("begin migration: %v", res.Err)
	}
	// Lower cap during migration: saved, but pruning deferred.
	upd := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb", 1), w, zap.NewNop())
	if upd.Err != nil || len(upd.DeletedVersionIDs) != 0 || upd.LiveVersionCount != 3 {
		t.Fatalf("update during migration = %+v, want deferred pruning with live=3", upd)
	}
	// Cancel migration: immediately prunes [1, v2] and sets PrunedKBID.
	cancelRes := sm.apply(ctx, command{Type: cmdCancelKBMigration, OperationID: "op-cancel"}, w, zap.NewNop())
	if cancelRes.Err != nil {
		t.Fatalf("cancel migration: %v", cancelRes.Err)
	}
	if !reflect.DeepEqual(cancelRes.DeletedVersionIDs, []int64{1, v2}) || cancelRes.PrunedKBID != "kb" {
		t.Fatalf("cancel migration pruned = (%v, %q), want ([1 %d], kb)", cancelRes.DeletedVersionIDs, cancelRes.PrunedKBID, v2)
	}
	// Writes are unblocked immediately after migration ends.
	if _, err := createAndSettleVersion(t, sm, w, "kb", v3, ""); err.Err != nil {
		t.Fatalf("write after cancel: %v", err.Err)
	}

	// Case 2: Activate migration resumes deferred pruning and unblocks writes.
	sm2, w2 := migrationSM(t)
	kb2 := sm2.kbs["kb"]
	kb2.ActiveVersionID = 0
	kb2.MaxVersions = 5
	sm2.kbs["kb"] = kb2
	sm2.nextVersionID = 2
	a2, _ := createAndSettleVersion(t, sm2, w2, "kb", 1, "")
	a3, _ := createAndSettleVersion(t, sm2, w2, "kb", a2, "")

	migReq2 := storage.MigrationRequest{
		OperationID:   "op-activate",
		KBID:          "kb",
		ExpectedEpoch: 1,
		FromID:        2,
		ToID:          3,
	}
	if res := sm2.apply(ctx, command{Type: cmdBeginKBMigration, Migration: &migReq2}, w2, zap.NewNop()); res.Err != nil {
		t.Fatalf("begin migration 2: %v", res.Err)
	}
	if res := sm2.apply(ctx, command{Type: cmdFenceKBMigration, OperationID: "op-activate"}, w2, zap.NewNop()); res.Err != nil {
		t.Fatalf("fence migration: %v", res.Err)
	}
	for _, nid := range sm2.directory.Migrations["op-activate"].FenceIDs() {
		if res := sm2.apply(ctx, command{Type: cmdAckKBMigrationFence, OperationID: "op-activate", PlacementEpoch: 1, NodeID: nid}, w2, zap.NewNop()); res.Err != nil {
			t.Fatalf("ack fence %d: %v", nid, res.Err)
		}
	}
	_, manifest, err := sm2.migrationManifest("op-activate")
	if err != nil {
		t.Fatalf("migrationManifest: %v", err)
	}
	stage := storage.MigrationStageReceipt{
		SourceID:     1,
		TargetID:     3,
		ManifestHash: manifest.Hash(),
		PayloadHash:  types.EmptyDocIDSetHash,
		Entries:      1,
		Bytes:        1,
	}
	if res := sm2.apply(ctx, command{Type: cmdRecordKBMigrationStage, OperationID: "op-activate", StageReceipt: &stage}, w2, zap.NewNop()); res.Err != nil {
		t.Fatalf("stage: %v", res.Err)
	}
	install := storage.MigrationInstallReceipt{
		SourceID:     1,
		TargetID:     3,
		ManifestHash: manifest.Hash(),
		StageHash:    stage.PayloadHash,
		Versions:     uint64(len(manifest.Versions)),
	}
	if res := sm2.apply(ctx, command{Type: cmdRecordKBMigrationInstall, OperationID: "op-activate", InstallReceipt: &install}, w2, zap.NewNop()); res.Err != nil {
		t.Fatalf("install: %v", res.Err)
	}
	serve := storage.MigrationServeReceipt{
		TargetID:      3,
		ManifestHash:  manifest.Hash(),
		ActiveVersion: 0,
		CursorVersion: a3,
		BloomVersions: uint64(len(manifest.Versions)),
		IndexReady:    true,
	}
	if res := sm2.apply(ctx, command{Type: cmdRecordKBMigrationServe, OperationID: "op-activate", ServeReceipt: &serve}, w2, zap.NewNop()); res.Err != nil {
		t.Fatalf("serve: %v", res.Err)
	}
	// Lower cap during migration before activation.
	if upd2 := sm2.apply(ctx, newUpdateKBMaxVersionsCommand("kb", 1), w2, zap.NewNop()); upd2.Err != nil || len(upd2.DeletedVersionIDs) != 0 {
		t.Fatalf("update during migration 2 = %+v", upd2)
	}
	act := storage.MigrationActivation{
		Epoch:   1,
		Install: install,
		Serve:   serve,
	}
	actRes := sm2.apply(ctx, command{Type: cmdActivateKBMigration, OperationID: "op-activate", Activation: &act}, w2, zap.NewNop())
	if actRes.Err != nil {
		t.Fatalf("activate migration: %v", actRes.Err)
	}
	if !reflect.DeepEqual(actRes.DeletedVersionIDs, []int64{1, a2}) || actRes.PrunedKBID != "kb" {
		t.Fatalf("activate migration pruned = (%v, %q), want ([1 %d], kb)", actRes.DeletedVersionIDs, actRes.PrunedKBID, a2)
	}
	if _, err := createAndSettleVersion(t, sm2, w2, "kb", a3, ""); err.Err != nil {
		t.Fatalf("write after activate: %v", err.Err)
	}
}

func TestStateMachine_MaxVersions_NonAdjacentPendingChildBlocksPruning(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := context.Background()

	kb := testKB("kb-pending-child")
	if res := sm.apply(ctx, newCreateKBCommand(kb), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}
	// Build v1(parent=0, DURABLE), v2(parent=0, DURABLE), v3(parent=v1, PENDING).
	v1, _ := createAndSettleVersion(t, sm, w, "kb-pending-child", 0, "")
	_, _ = createAndSettleVersion(t, sm, w, "kb-pending-child", 0, "")
	v3Res := sm.apply(ctx, newCreateVersionCommand("kb-pending-child", v1, ""), w, zap.NewNop())
	if v3Res.Err != nil {
		t.Fatalf("create pending v3: %v", v3Res.Err)
	}

	upd := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb-pending-child", 1), w, zap.NewNop())
	if upd.Err != nil {
		t.Fatalf("UpdateKBMaxVersions: %v", upd.Err)
	}
	if len(upd.DeletedVersionIDs) != 0 {
		t.Fatalf("v1 has non-adjacent PENDING child v%d and must not be pruned, got %v", v3Res.VersionID, upd.DeletedVersionIDs)
	}

	// Discarding the blocking PENDING child immediately resumes pruning and lifts
	// the write gate.
	discardRes := sm.apply(ctx, newDiscardVersionCommand("kb-pending-child", v3Res.VersionID), w, zap.NewNop())
	if discardRes.Err != nil {
		t.Fatalf("DiscardVersion(v%d): %v", v3Res.VersionID, discardRes.Err)
	}
	if !reflect.DeepEqual(discardRes.DeletedVersionIDs, []int64{v1}) || discardRes.PrunedKBID != "kb-pending-child" {
		t.Fatalf("discard pruned = (%v, %q), want ([%d], kb-pending-child)", discardRes.DeletedVersionIDs, discardRes.PrunedKBID, v1)
	}
	if sm.countLiveVersionsLocked("kb-pending-child") != 1 {
		t.Fatalf("live count after discard = %d, want 1", sm.countLiveVersionsLocked("kb-pending-child"))
	}
	if createRes := sm.apply(ctx, newCreateVersionCommand("kb-pending-child", 0, ""), w, zap.NewNop()); createRes.Err != nil {
		t.Fatalf("CreateVersion after discard failed: %v", createRes.Err)
	}

	// Verify MockRaftNode matches both PENDING-child protection and post-discard pruning.
	mock := NewMockRaftNode(wal.NewMockWAL())
	if err := mock.ProposeCreateKB(ctx, testKB("kb-mock-pending")); err != nil {
		t.Fatalf("mock create kb: %v", err)
	}
	mv1, _ := mock.ProposeCreateVersion(ctx, "kb-mock-pending", 0)
	_ = mock.ProposeMarkVersionDataDurable(ctx, mv1)
	mv2, _ := mock.ProposeCreateVersion(ctx, "kb-mock-pending", 0)
	_ = mock.ProposeMarkVersionDataDurable(ctx, mv2)
	mv3, _ := mock.ProposeCreateVersion(ctx, "kb-mock-pending", mv1) // stays PENDING
	pruned, live, err := mock.ProposeUpdateKBMaxVersions(ctx, "kb-mock-pending", 1)
	if err != nil || len(pruned) != 0 || live != 3 {
		t.Fatalf("mock ProposeUpdateKBMaxVersions = (pruned=%v, live=%d, err=%v), want ([], 3, nil)", pruned, live, err)
	}
	if err := mock.ProposeDiscardVersion(ctx, "kb-mock-pending", mv3); err != nil {
		t.Fatalf("mock ProposeDiscardVersion: %v", err)
	}
	if _, err := mock.ProposeCreateVersion(ctx, "kb-mock-pending", 0); err != nil {
		t.Fatalf("mock CreateVersion after discard failed: %v", err)
	}
}

func TestStateMachine_MaxVersions_ProtectsLatestDurableVersion(t *testing.T) {
	ctx := context.Background()

	// Case 1: max_versions=1, v1=DURABLE, v2=FAILED_PERMANENT -> v1 must NOT be pruned.
	sm, w := newTestSM(t)
	kb := testKB("kb-failed-tail")
	kb.MaxVersions = 1
	if res := sm.apply(ctx, newCreateKBCommand(kb), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}
	v1, _ := createAndSettleVersion(t, sm, w, "kb-failed-tail", 0, "")
	v2Created := sm.apply(ctx, newCreateVersionCommand("kb-failed-tail", v1, ""), w, zap.NewNop())
	if v2Created.Err != nil {
		t.Fatalf("create v2: %v", v2Created.Err)
	}
	if res := sm.apply(ctx, newMarkVersionFailedPermanentCommand("kb-failed-tail", v2Created.VersionID, "boom", 3), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("mark v2 failed permanent: %v", res.Err)
	}
	if upd := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb-failed-tail", 1), w, zap.NewNop()); upd.Err != nil || len(upd.DeletedVersionIDs) != 0 {
		t.Fatalf("only durable v1 must not be pruned when v2 is FAILED_PERMANENT, got %+v", upd)
	}
	if sm.versions[v1].Deleting {
		t.Fatalf("v1 should remain live")
	}

	// Case 2: max_versions lowered from 2 to 1 with v1=DURABLE, v2=FAILED_PERMANENT -> v1 preserved.
	sm2, w2 := newTestSM(t)
	kb2 := testKB("kb-lower-failed")
	kb2.MaxVersions = 2
	if res := sm2.apply(ctx, newCreateKBCommand(kb2), w2, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb2: %v", res.Err)
	}
	lv1, _ := createAndSettleVersion(t, sm2, w2, "kb-lower-failed", 0, "")
	lv2 := sm2.apply(ctx, newCreateVersionCommand("kb-lower-failed", lv1, ""), w2, zap.NewNop())
	_ = sm2.apply(ctx, newMarkVersionFailedPermanentCommand("kb-lower-failed", lv2.VersionID, "boom", 3), w2, zap.NewNop())
	if upd := sm2.apply(ctx, newUpdateKBMaxVersionsCommand("kb-lower-failed", 1), w2, zap.NewNop()); upd.Err != nil || len(upd.DeletedVersionIDs) != 0 || upd.LiveVersionCount != 2 {
		t.Fatalf("lowering cap from 2 to 1 must protect v1, got %+v", upd)
	}

	// Case 3: independent root PENDING v2 must not cause only durable v1 to be pruned.
	sm3, w3 := newTestSM(t)
	kb3 := testKB("kb-root-pending")
	kb3.MaxVersions = 1
	if res := sm3.apply(ctx, newCreateKBCommand(kb3), w3, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb3: %v", res.Err)
	}
	rv1, _ := createAndSettleVersion(t, sm3, w3, "kb-root-pending", 0, "")
	rv2 := sm3.apply(ctx, newCreateVersionCommand("kb-root-pending", 0, ""), w3, zap.NewNop())
	if rv2.Err != nil {
		t.Fatalf("create independent root pending v2: %v", rv2.Err)
	}
	if upd := sm3.apply(ctx, newUpdateKBMaxVersionsCommand("kb-root-pending", 1), w3, zap.NewNop()); upd.Err != nil || len(upd.DeletedVersionIDs) != 0 {
		t.Fatalf("only durable v1 must not be pruned while independent root v2 is PENDING, got %+v", upd)
	}
	if sm3.versions[rv1].Deleting {
		t.Fatalf("rv1 should remain live")
	}

	// Verify MockRaftNode protects the latest durable version identically.
	mock := NewMockRaftNode(wal.NewMockWAL())
	mkb := testKB("kb-mock-durable")
	mkb.MaxVersions = 2
	_ = mock.ProposeCreateKB(ctx, mkb)
	mv1, _ := mock.ProposeCreateVersion(ctx, "kb-mock-durable", 0)
	_ = mock.ProposeMarkVersionDataDurable(ctx, mv1)
	mv2, _ := mock.ProposeCreateVersion(ctx, "kb-mock-durable", mv1)
	_ = mock.ProposeMarkVersionFailedPermanent(ctx, "kb-mock-durable", mv2, "boom", 3)
	if pruned, live, err := mock.ProposeUpdateKBMaxVersions(ctx, "kb-mock-durable", 1); err != nil || len(pruned) != 0 || live != 2 {
		t.Fatalf("mock must protect latest durable version, got (pruned=%v, live=%d, err=%v)", pruned, live, err)
	}
}

func TestStateMachine_MaxVersions_MarkVersionFailedPermanentResumesPruning(t *testing.T) {
	ctx := context.Background()
	sm, w := newTestSM(t)

	kb := testKB("kb-fp-prune")
	if res := sm.apply(ctx, newCreateKBCommand(kb), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}
	v1, _ := createAndSettleVersion(t, sm, w, "kb-fp-prune", 0, "")
	_, _ = createAndSettleVersion(t, sm, w, "kb-fp-prune", 0, "")
	v3Res := sm.apply(ctx, newCreateVersionCommand("kb-fp-prune", v1, ""), w, zap.NewNop())
	if v3Res.Err != nil {
		t.Fatalf("create pending v3: %v", v3Res.Err)
	}

	// Lower cap to 2: v3 (PENDING child of v1) blocks pruning v1.
	if upd := sm.apply(ctx, newUpdateKBMaxVersionsCommand("kb-fp-prune", 2), w, zap.NewNop()); upd.Err != nil || len(upd.DeletedVersionIDs) != 0 || upd.LiveVersionCount != 3 {
		t.Fatalf("update to 2 = %+v, want deferred pruning with live=3", upd)
	}

	// Legacy index-side failure record is ignored and must NOT prune.
	legacyCmd := newMarkVersionFailedPermanentCommand("kb-fp-prune", v3Res.VersionID, "legacy", 1)
	legacyCmd.LegacyFailureSide = legacyFailureSideIndex
	if legRes := sm.apply(ctx, legacyCmd, w, zap.NewNop()); legRes.Err != nil || len(legRes.DeletedVersionIDs) != 0 {
		t.Fatalf("legacy index failure should be ignored without pruning, got %+v", legRes)
	}

	// Real data-side FAILED_PERMANENT lifts PENDING-child protection and prunes v1.
	fpRes := sm.apply(ctx, newMarkVersionFailedPermanentCommand("kb-fp-prune", v3Res.VersionID, "fatal", 3), w, zap.NewNop())
	if fpRes.Err != nil {
		t.Fatalf("MarkVersionFailedPermanent: %v", fpRes.Err)
	}
	if !reflect.DeepEqual(fpRes.DeletedVersionIDs, []int64{v1}) || fpRes.PrunedKBID != "kb-fp-prune" {
		t.Fatalf("failed-permanent pruned = (%v, %q), want ([%d], kb-fp-prune)", fpRes.DeletedVersionIDs, fpRes.PrunedKBID, v1)
	}
	// Non-adjacent survivor v3 pointed at pruned v1; its ParentVersionID must be cleared.
	if sm.versions[v3Res.VersionID].ParentVersionID != 0 {
		t.Fatalf("non-adjacent survivor v%d parent = %d, want 0", v3Res.VersionID, sm.versions[v3Res.VersionID].ParentVersionID)
	}
	if sm.countLiveVersionsLocked("kb-fp-prune") != 2 {
		t.Fatalf("live count = %d, want 2", sm.countLiveVersionsLocked("kb-fp-prune"))
	}
	if res := sm.apply(ctx, newCreateVersionCommand("kb-fp-prune", 0, ""), w, zap.NewNop()); res.Err != nil {
		t.Fatalf("CreateVersion after failed-permanent prune failed: %v", res.Err)
	}

	// Verify MockRaftNode matches.
	mock := NewMockRaftNode(wal.NewMockWAL())
	_ = mock.ProposeCreateKB(ctx, testKB("kb-mock-fp"))
	mv1, _ := mock.ProposeCreateVersion(ctx, "kb-mock-fp", 0)
	_ = mock.ProposeMarkVersionDataDurable(ctx, mv1)
	mv2, _ := mock.ProposeCreateVersion(ctx, "kb-mock-fp", 0)
	_ = mock.ProposeMarkVersionDataDurable(ctx, mv2)
	mv3, _ := mock.ProposeCreateVersion(ctx, "kb-mock-fp", mv1)
	_, _, _ = mock.ProposeUpdateKBMaxVersions(ctx, "kb-mock-fp", 2)
	if err := mock.ProposeMarkVersionFailedPermanent(ctx, "kb-mock-fp", mv3, "fatal", 3); err != nil {
		t.Fatalf("mock ProposeMarkVersionFailedPermanent: %v", err)
	}
	if gotV3, err := mock.GetVersion(ctx, "kb-mock-fp", mv3); err != nil || gotV3.ParentVersionID != 0 {
		t.Fatalf("mock non-adjacent survivor v%d parent = %d (err=%v), want 0", mv3, gotV3.ParentVersionID, err)
	}
	if _, err := mock.ProposeCreateVersion(ctx, "kb-mock-fp", 0); err != nil {
		t.Fatalf("mock CreateVersion after failed-permanent prune failed: %v", err)
	}
}
