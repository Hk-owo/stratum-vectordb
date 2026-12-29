package raft

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/storage"
	"stratum/internal/types"
	"stratum/internal/wal"
	"stratum/testutil"
)

// newTestRaftNodeImpl constructs a single-node RaftNodeImpl wired to a
// fresh in-memory WAL and a temp-dir-backed kvraft instance, already
// running and elected leader (single-node clusters always win their own
// election — see internal/kvraft's single-node fixes).
func newTestRaftNodeImpl(t *testing.T, opts ...RaftOption) (*RaftNodeImpl, *wal.MockWAL) {
	t.Helper()
	w := wal.NewMockWAL()
	impl, err := NewRaftNodeImpl(Config{
		NodeID:             1,
		DataDir:            t.TempDir(),
		RaftAddr:           freeLoopbackAddrForTest(t),
		WAL:                w,
		ElectionTimeoutMin: 30 * time.Millisecond,
		ElectionTimeoutMax: 60 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
	}, opts...)
	if err != nil {
		t.Fatalf("NewRaftNodeImpl: %v", err)
	}
	t.Cleanup(impl.Stop)

	if !testutil.Eventually(2*time.Second, impl.raft.IsLeader) {
		t.Fatalf("single-node RaftNodeImpl never became leader")
	}
	return impl, w
}

// proposeCtx is the context these tests propose with: a DEADLINE rather than
// context.Background(), so a proposal whose result goes missing fails with the
// awaiting test named instead of hanging the package.
//
// That is not hypothetical. The suite used Background() everywhere, and a dropped
// apply result — see rememberSettledLocked: Propose returns an index before its
// caller can register a waiter for it — blocked one test forever. CI reported
// `FAIL stratum/internal/raft 180.007s`, the package's own timeout, with every
// other test's outcome lost in the dump. The product-side fix removes that window;
// this keeps any future one diagnosable as a failure rather than a hang.
func proposeCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func freeLoopbackAddrForTest(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find free port: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

func TestRaftNodeImpl_ProposeCreateVersion_WritesWALBeforeReturning(t *testing.T) {
	ctx := proposeCtx(t)
	impl, w := newTestRaftNodeImpl(t)
	mustCreateKB(t, impl, "kb1")

	versionID, err := impl.ProposeCreateVersion(ctx, "kb1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}

	pending := w.PendingVersionIDs()
	found := false
	for _, id := range pending {
		if id == versionID {
			found = true
		}
	}
	if !found {
		t.Fatalf("WAL has no VERSION_ID record for newly created version %d; PendingVersionIDs = %v", versionID, pending)
	}
}

func TestRaftNodeImpl_GetClusterStatus(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	status, err := impl.GetClusterStatus(context.Background())
	if err != nil {
		t.Fatalf("GetClusterStatus: %v", err)
	}
	if !status.HasLeader || status.MemberCount < 1 {
		t.Fatalf("GetClusterStatus = %+v, want a healthy single-node status", status)
	}
}

// TestRaftNodeImpl_SingleNodeSurvivesRestart covers the Phase 3 test node
// "单节点 leader 切换后元数据不丢失": a single-node deployment's metadata
// (knowledge bases and versions) must survive the node going away and a
// new incarnation taking over leadership (simulated here as a full
// process restart against the same data directory).
func TestRaftNodeImpl_SingleNodeSurvivesRestart(t *testing.T) {
	ctx := proposeCtx(t)
	dataDir := t.TempDir()
	w := wal.NewMockWAL()

	impl1, err := NewRaftNodeImpl(Config{
		NodeID:             1,
		DataDir:            dataDir,
		RaftAddr:           freeLoopbackAddrForTest(t),
		WAL:                w,
		ElectionTimeoutMin: 30 * time.Millisecond,
		ElectionTimeoutMax: 60 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRaftNodeImpl: %v", err)
	}
	if !testutil.Eventually(2*time.Second, impl1.raft.IsLeader) {
		t.Fatalf("never became leader")
	}

	mustCreateKB(t, impl1, "kb1")
	v1, err := impl1.ProposeCreateVersion(ctx, "kb1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	mustUpdateStatus(t, impl1, v1, types.IndexStatusReady)

	impl1.Stop()

	// New incarnation, same data directory and WAL: this simulates the
	// "old leader process dies, a new one takes over" scenario for a
	// single-node deployment.
	impl2, err := NewRaftNodeImpl(Config{
		NodeID:             1,
		DataDir:            dataDir,
		RaftAddr:           freeLoopbackAddrForTest(t),
		WAL:                w,
		ElectionTimeoutMin: 30 * time.Millisecond,
		ElectionTimeoutMax: 60 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRaftNodeImpl (restart): %v", err)
	}
	t.Cleanup(impl2.Stop)
	if !testutil.Eventually(2*time.Second, impl2.raft.IsLeader) {
		t.Fatalf("new incarnation never became leader")
	}

	// Becoming leader triggers an asynchronous no-op proposal (see
	// internal/kvraft's SendVoteRequest doc comment) whose commit is what
	// actually makes pre-restart entries visible; this can lag slightly
	// behind IsLeader() becoming true, so poll rather than checking once.
	var kb types.KnowledgeBaseMeta
	if !testutil.Eventually(2*time.Second, func() bool {
		var err error
		kb, err = impl2.GetKB(ctx, "kb1")
		return err == nil
	}) {
		t.Fatalf("GetKB after restart never succeeded (KB metadata lost across restart)")
	}
	if kb.KBID != "kb1" {
		t.Fatalf("KB metadata lost across restart: %+v", kb)
	}

	versions, err := impl2.ListVersions(ctx, "kb1")
	if err != nil {
		t.Fatalf("ListVersions after restart: %v", err)
	}
	found := false
	for _, v := range versions {
		if v.VersionID == v1 && v.IndexStatus == types.IndexStatusReady {
			found = true
		}
	}
	if !found {
		t.Fatalf("version %d lost or status not preserved across restart: %+v", v1, versions)
	}

	// The version counter itself must also have survived (not reset to
	// 1), or a post-restart CreateVersion could collide with a
	// pre-restart version ID.
	v2, err := impl2.ProposeCreateVersion(ctx, "kb1", v1)
	if err != nil {
		t.Fatalf("ProposeCreateVersion after restart: %v", err)
	}
	if v2 <= v1 {
		t.Fatalf("post-restart version ID %d is not greater than pre-restart version ID %d (counter did not survive restart)", v2, v1)
	}
}

func TestRaftNodeImpl_StorageAndVersionHelpers(t *testing.T) {
	ctx := proposeCtx(t)
	impl, _ := newTestRaftNodeImpl(t)

	// StorageDirectoryRevision, ProposeAssignKBPlacement, migration stage/install/serve/activate,
	// cleanup ack, node manage/drain, and service block/resume.
	if err := impl.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{KBID: "kb-init"}); err != nil {
		t.Fatal(err)
	}
	if err := impl.ProposeRegisterStorageNodes(ctx, 0, directoryTestNodes); err != nil {
		t.Fatal(err)
	}
	rev0 := impl.StorageDirectoryRevision()
	if rev0 == 0 {
		t.Fatal("expected non-zero StorageDirectoryRevision after node registration")
	}

	if err := impl.ProposeAssignKBPlacement(ctx, storage.Placement{
		KBID:             "kb-init",
		Epoch:            1,
		ReplicaIDs:       []int64{1, 2, 3},
		RequiredReplicas: 3,
		OperationID:      "init-place",
	}); err != nil {
		t.Fatalf("ProposeAssignKBPlacement: %v", err)
	}
	if err := impl.ProposeCreateKBWithPlacement(ctx, types.KnowledgeBaseMeta{KBID: "kb-mig"}, []int64{1, 2}); err != nil {
		t.Fatal(err)
	}

	op := "mig-op-1"
	if err := impl.ProposeBeginKBMigration(ctx, storage.MigrationRequest{
		OperationID:   op,
		KBID:          "kb-mig",
		ExpectedEpoch: 1,
		FromID:        2,
		ToID:          3,
	}); err != nil {
		t.Fatalf("ProposeBeginKBMigration: %v", err)
	}
	if err := impl.ProposeFenceKBMigration(ctx, op); err != nil {
		t.Fatal(err)
	}
	for _, nid := range []int64{1, 2, 3} {
		if err := impl.ProposeAckKBMigrationFence(ctx, op, 1, nid); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := storage.BuildMigrationManifest("kb-mig", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	stageReceipt := storage.MigrationStageReceipt{
		SourceID:     1,
		TargetID:     3,
		ManifestHash: manifest.Hash(),
		PayloadHash:  types.EmptyDocIDSetHash,
		Bytes:        64,
	}
	if err := impl.ProposeRecordKBMigrationStage(ctx, op, stageReceipt); err != nil {
		t.Fatalf("ProposeRecordKBMigrationStage: %v", err)
	}
	installReceipt := storage.MigrationInstallReceipt{
		SourceID:     1,
		TargetID:     3,
		ManifestHash: manifest.Hash(),
		StageHash:    stageReceipt.PayloadHash,
	}
	if err := impl.ProposeRecordKBMigrationInstall(ctx, op, installReceipt); err != nil {
		t.Fatalf("ProposeRecordKBMigrationInstall: %v", err)
	}
	serveReceipt := storage.MigrationServeReceipt{
		TargetID:     3,
		ManifestHash: manifest.Hash(),
		IndexReady:   true,
	}
	if err := impl.ProposeRecordKBMigrationServe(ctx, op, serveReceipt); err != nil {
		t.Fatalf("ProposeRecordKBMigrationServe: %v", err)
	}
	if err := impl.ProposeActivateKBMigration(ctx, op, storage.MigrationActivation{
		Epoch:   1,
		Install: installReceipt,
		Serve:   serveReceipt,
	}); err != nil {
		t.Fatalf("ProposeActivateKBMigration: %v", err)
	}
	dirAfterAct, err := impl.StorageDirectory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for cid, c := range dirAfterAct.Cleanups {
		if c.KBID == "kb-mig" {
			if err := impl.ProposeAckStorageCleanup(ctx, cid); err != nil {
				t.Fatalf("ProposeAckStorageCleanup(%s): %v", cid, err)
			}
		}
	}

	rev := impl.StorageDirectoryRevision()
	if err := impl.ProposeRegisterStorageNodes(ctx, rev, append(append([]storage.Node(nil), directoryTestNodes...), storage.Node{ID: 4, Addr: "s4"})); err != nil {
		t.Fatal(err)
	}
	rev = impl.StorageDirectoryRevision()
	if err := impl.ProposeBlockStorageService(ctx, storage.ServiceRequest{NodeID: 3, ExpectedRevision: rev, OperationID: "svc-op"}); err != nil {
		t.Fatalf("ProposeBlockStorageService: %v", err)
	}
	dir, err := impl.StorageDirectory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := impl.ProposeResumeStorageService(ctx, storage.ServiceRequest{
		NodeID:           3,
		ExpectedRevision: dir.Revision,
		OperationID:      "svc-op",
		BlockRevision:    dir.ServiceBlocks[3].Revision,
	}); err != nil {
		t.Fatalf("ProposeResumeStorageService: %v", err)
	}
	rev = impl.StorageDirectoryRevision()
	if err := impl.ProposeManageStorageNode(ctx, storage.NodeChange{NodeID: 2, ExpectedRevision: rev, Action: "drain"}); err != nil {
		t.Fatalf("ProposeManageStorageNode: %v", err)
	}
	rev = impl.StorageDirectoryRevision()
	if err := impl.ProposeDrainStorageNode(ctx, storage.DrainRequest{OperationID: "drain-op", NodeID: 2, ExpectedRevision: rev, TargetIDs: []int64{4}}); err != nil {
		t.Fatalf("ProposeDrainStorageNode: %v", err)
	}

	// ChainGeneration, VersionLiveness, ProposeRetryVersion, DeletingKBIDs.
	term, seq0 := impl.ChainGeneration()
	if term == 0 {
		t.Fatal("expected non-zero term from ChainGeneration")
	}
	v1, err := impl.ProposeCreateVersion(ctx, "kb-mig", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := impl.ProposeMarkVersionFailedPermanent(ctx, "kb-mig", v1, types.FailureSideIndex, "boom", 1); err != nil {
		t.Fatal(err)
	}
	if err := impl.ProposeRetryVersion(ctx, "kb-mig", v1, types.FailureSideIndex); err != nil {
		t.Fatalf("ProposeRetryVersion: %v", err)
	}
	_, seq1 := impl.ChainGeneration()
	if seq1 <= seq0 {
		t.Fatalf("expected ChainGeneration seq to advance (%d -> %d)", seq0, seq1)
	}
	from := int64(0)
	to := v1
	alive, alloc, err := impl.VersionLiveness(ctx, "kb-mig", &from, &to)
	if err != nil || len(alive) != 1 || alive[0] != v1 || alloc < v1 {
		t.Fatalf("VersionLiveness = (%v, %d, %v)", alive, alloc, err)
	}
	if _, _, err := impl.VersionLiveness(ctx, "missing", nil, nil); !errors.Is(err, stratumerrors.ErrKnowledgeBaseNotFound) {
		t.Fatalf("VersionLiveness missing err = %v", err)
	}
	if err := impl.ProposeMarkKBDeleting(ctx, "kb-mig"); err != nil {
		t.Fatal(err)
	}
	delKBs, err := impl.DeletingKBIDs(ctx)
	if err != nil || len(delKBs) != 1 || delKBs[0] != "kb-mig" {
		t.Fatalf("DeletingKBIDs = (%v, %v)", delKBs, err)
	}
}
