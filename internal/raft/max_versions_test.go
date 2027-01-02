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

	stratumerrors "stratum/internal/errors"
	"stratum/internal/storage"
	"stratum/internal/wal"
)

func createAndSettleVersion(t *testing.T, sm *stateMachine, w wal.WAL, kbID string, parentID int64, reqID string) (int64, applyResult) {
	t.Helper()
	ctx := context.Background()
	created := sm.apply(ctx, newCreateVersionCommand(kbID, parentID, reqID), w, zap.NewNop())
	if created.Err != nil {
		t.Fatalf("create version (parent=%d): %v", parentID, created.Err)
	}
	res := sm.apply(ctx, newUpdateVersionSummaryCommand(created.VersionID, "hash-"+kbID), w, zap.NewNop())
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
}
