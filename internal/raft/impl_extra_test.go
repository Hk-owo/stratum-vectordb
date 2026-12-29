package raft

import (
	"context"
	"errors"
	"testing"
	"time"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/types"
	"stratum/internal/wal"
	"stratum/testutil"
)

// TestRaftNodeImpl_ProposeMarkKBDeleting covers the KB lifecycle
// transition to DELETING and its error path for unknown KBs.
func TestRaftNodeImpl_ProposeMarkKBDeleting(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	ctx := proposeCtx(t)

	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	if err := impl.ProposeMarkKBDeleting(ctx, "kb-1"); err != nil {
		t.Fatalf("ProposeMarkKBDeleting: %v", err)
	}
	kb, err := impl.GetKB(ctx, "kb-1")
	if err != nil {
		t.Fatalf("GetKB: %v", err)
	}
	if kb.Status != types.KBStatusDeleting {
		t.Errorf("status = %v, want DELETING", kb.Status)
	}

	if err := impl.ProposeMarkKBDeleting(ctx, "nope"); err == nil {
		t.Error("expected error marking an unknown KB as deleting")
	}
}

// TestRaftNodeImpl_ProposeMarkKBDeleteFailed covers the transition to
// DELETE_FAILED surfaced by GetSystemStatus.
func TestRaftNodeImpl_ProposeMarkKBDeleteFailed(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	ctx := proposeCtx(t)

	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	if err := impl.ProposeMarkKBDeleteFailed(ctx, "kb-1"); err != nil {
		t.Fatalf("ProposeMarkKBDeleteFailed: %v", err)
	}
	kb, _ := impl.GetKB(ctx, "kb-1")
	if kb.Status != types.KBStatusDeleteFailed {
		t.Errorf("status = %v, want DELETE_FAILED", kb.Status)
	}

	if err := impl.ProposeMarkKBDeleteFailed(ctx, "nope"); err == nil {
		t.Error("expected error marking an unknown KB delete-failed")
	}
}

// TestRaftNodeImpl_ListKnowledgeBases verifies the full-KB scan used by
// the console and GetSystemStatus, including the empty case.
func TestRaftNodeImpl_ListKnowledgeBases(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	ctx := proposeCtx(t)

	kbs, err := impl.ListKnowledgeBases(ctx)
	if err != nil {
		t.Fatalf("ListKnowledgeBases on empty cluster: %v", err)
	}
	if len(kbs) != 0 {
		t.Fatalf("expected 0 KBs initially, got %d", len(kbs))
	}

	for _, id := range []string{"kb-a", "kb-b", "kb-c"} {
		if err := impl.ProposeCreateKB(ctx, testKB(id)); err != nil {
			t.Fatalf("ProposeCreateKB(%s): %v", id, err)
		}
	}

	kbs, err = impl.ListKnowledgeBases(ctx)
	if err != nil {
		t.Fatalf("ListKnowledgeBases: %v", err)
	}
	if len(kbs) != 3 {
		t.Fatalf("expected 3 KBs, got %d", len(kbs))
	}
	seen := map[string]bool{}
	for _, kb := range kbs {
		seen[kb.KBID] = true
	}
	for _, id := range []string{"kb-a", "kb-b", "kb-c"} {
		if !seen[id] {
			t.Errorf("ListKnowledgeBases missing %s", id)
		}
	}
}

// TestRaftNodeImpl_ProposeRemoveKBMeta_And_ListVersions verifies the
// delete flow's metadata removal clears versions, and that subsequent
// reads fail with the documented errors.
func TestRaftNodeImpl_ProposeRemoveKBMeta_And_ListVersions(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	ctx := proposeCtx(t)

	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	vID, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}

	versions, err := impl.ListVersions(ctx, "kb-1")
	if err != nil || len(versions) != 1 || versions[0].VersionID != vID {
		t.Fatalf("ListVersions = %v, %v; want [v%d]", versions, err, vID)
	}
	if _, err := impl.ListVersions(ctx, "nope"); !isKBNotFound(err) {
		t.Errorf("ListVersions on unknown KB: got %v, want ErrKnowledgeBaseNotFound", err)
	}

	if err := impl.ProposeRemoveKBMeta(ctx, "kb-1"); err != nil {
		t.Fatalf("ProposeRemoveKBMeta: %v", err)
	}
	if _, err := impl.GetKB(ctx, "kb-1"); !isKBNotFound(err) {
		t.Errorf("GetKB after removal: got %v", err)
	}
	// Idempotent second removal (crash-recovery re-execution).
	if err := impl.ProposeRemoveKBMeta(ctx, "kb-1"); err != nil {
		t.Errorf("second ProposeRemoveKBMeta must be idempotent, got %v", err)
	}
}

// TestRaftNodeImpl_SetOnVersionCreated_FiresForProposerToo ensures the
// callback fires on *every* node that applies a CreateVersion, the proposer
// included (§8.5). Skipping the proposer encoded "the proposer wrote the data";
// that holds only while the coordinator is the leader, and it is wrong twice
// over once any node may coordinate — a forwarded proposal leaves a waiter on
// the leader too (which holds no data), and a non-leader coordinator holds data
// nobody else knows about. Deciding who pulls is the data plane's job.
func TestRaftNodeImpl_OnVersionCreated_FiresForProposerToo(t *testing.T) {
	called := make(chan struct{}, 1)
	impl, _ := newTestRaftNodeImpl(t, WithOnVersionCreated(func(kbID string, versionID int64) {
		called <- struct{}{}
	}))
	ctx := proposeCtx(t)

	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	if _, err := impl.ProposeCreateVersion(ctx, "kb-1", 0); err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}

	select {
	case <-called:
	case <-time.After(5 * time.Second):
		t.Fatal("onVersionCreated must fire on the proposing node: the data plane, not Raft, decides whether a pull is needed")
	}
}

func isKBNotFound(err error) bool {
	if err == nil {
		return false
	}
	return err == stratumerrors.ErrKnowledgeBaseNotFound
}

// TestRaftNodeImpl_LocalSnapshotCompaction verifies the locally-triggered
// snapshot path (handleSnapshotMsg with nil SnapshotData): once the log
// grows past MaxLogLength, the state machine serializes itself, kvraft
// compacts, and the node keeps serving correctly.
func TestRaftNodeImpl_LocalSnapshotCompaction(t *testing.T) {
	w := wal.NewMockWAL()
	impl, err := NewRaftNodeImpl(Config{
		NodeID:             1,
		DataDir:            t.TempDir(),
		RaftAddr:           freeLoopbackAddrForTest(t),
		WAL:                w,
		MaxLogLength:       8,
		ElectionTimeoutMin: 30 * time.Millisecond,
		ElectionTimeoutMax: 60 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRaftNodeImpl: %v", err)
	}
	t.Cleanup(impl.Stop)
	if !testutil.Eventually(2*time.Second, impl.raft.IsLeader) {
		t.Fatalf("single-node RaftNodeImpl never became leader")
	}

	ctx := proposeCtx(t)
	const n = 40 // comfortably past MaxLogLength=8 (each KB = 1 log entry)
	for i := 0; i < n; i++ {
		kb := testKB(kbIDFor(i))
		if err := impl.ProposeCreateKB(ctx, kb); err != nil {
			t.Fatalf("ProposeCreateKB #%d: %v", i, err)
		}
	}

	// Give the compaction / snapshot round-trip time to complete.
	if !testutil.Eventually(5*time.Second, func() bool {
		kbs, err := impl.ListKnowledgeBases(ctx)
		return err == nil && len(kbs) == n
	}) {
		t.Fatalf("only %d KBs visible after snapshot compaction", len(mustList(t, impl)))
	}

	// The state machine must still accept new writes after compaction.
	extra := testKB("kb-post-snapshot")
	if err := impl.ProposeCreateKB(ctx, extra); err != nil {
		t.Fatalf("propose after snapshot: %v", err)
	}
	if kb, err := impl.GetKB(ctx, "kb-post-snapshot"); err != nil || kb.KBID != "kb-post-snapshot" {
		t.Errorf("GetKB after snapshot = %+v, %v", kb, err)
	}
}

func mustList(t *testing.T, impl *RaftNodeImpl) []types.KnowledgeBaseMeta {
	t.Helper()
	kbs, err := impl.ListKnowledgeBases(context.Background())
	if err != nil {
		t.Fatalf("ListKnowledgeBases: %v", err)
	}
	return kbs
}

func kbIDFor(i int) string {
	return "kb-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
}

// TestRaftNodeImpl_ProposeUpdateVersionSummary covers committing the
// version's document-ID set digest and the error path for unknown versions.
func TestRaftNodeImpl_ProposeUpdateVersionSummary(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	ctx := proposeCtx(t)
	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	vID, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}

	if err := impl.ProposeUpdateVersionSummary(ctx, vID, "digest-123"); err != nil {
		t.Fatalf("ProposeUpdateVersionSummary: %v", err)
	}
	versions, err := impl.ListVersions(ctx, "kb-1")
	if err != nil || len(versions) != 1 {
		t.Fatalf("ListVersions = %v, %v", versions, err)
	}
	if versions[0].DocIDSetHash != "digest-123" {
		t.Errorf("DocIDSetHash = %q, want digest-123", versions[0].DocIDSetHash)
	}

	if err := impl.ProposeUpdateVersionSummary(ctx, vID+999, "x"); !isKBNotFound(err) && err == nil {
		t.Errorf("expected error for unknown version, got %v", err)
	}
}

// TestRaftNodeImpl_SetOnVersionFailedPermanent_FiresOnApply: the reclaim of a
// permanently failed version must not depend on §10.6's broadcast alone — that
// broadcast goes to the candidate replicas and a partitioned or restarting replica
// never hears it. Every node applies the same Raft entry, so the verdict has to
// travel the apply path too, and this is where it does.
func TestRaftNodeImpl_OnVersionFailedPermanent_FiresOnApply(t *testing.T) {
	type event struct {
		kbID      string
		versionID int64
	}
	called := make(chan event, 1)
	impl, _ := newTestRaftNodeImpl(t, WithOnVersionFailedPermanent(func(kbID string, versionID int64) {
		called <- event{kbID, versionID}
	}))
	ctx := proposeCtx(t)

	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	versionID, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := impl.ProposeMarkVersionFailedPermanent(ctx, "kb-1", versionID,
		types.FailureSideData, "replication fell short", 5); err != nil {
		t.Fatalf("ProposeMarkVersionFailedPermanent: %v", err)
	}

	select {
	case e := <-called:
		if e.kbID != "kb-1" || e.versionID != versionID {
			t.Errorf("got %s/v%d, want kb-1/v%d", e.kbID, e.versionID, versionID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the terminal verdict must reach the data plane through the apply path")
	}
}

// TestRaftNodeImpl_SetOnVersionFailedPermanent_SkipsTheIndexSide: the hook
// reclaims the version's PHYSICAL data, so an index-side verdict must not reach
// it. A version with durable data and a dead index is a state §10.1b keeps
// apart — the data is fine, only a rebuild is missing — and reclaiming its
// records would destroy what ForceRetryVersion needs. ReclaimTerminalVersions
// applies the same filter to its startup sweep, and the apply path has to agree
// with it: otherwise the side is decided in two places with two answers.
func TestRaftNodeImpl_OnVersionFailedPermanent_SkipsTheIndexSide(t *testing.T) {
	called := make(chan int64, 1)
	impl, _ := newTestRaftNodeImpl(t, WithOnVersionFailedPermanent(func(_ string, versionID int64) {
		called <- versionID
	}))
	ctx := proposeCtx(t)

	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	versionID, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := impl.ProposeMarkVersionFailedPermanent(ctx, "kb-1", versionID,
		types.FailureSideIndex, "every build attempt failed", 5); err != nil {
		t.Fatalf("ProposeMarkVersionFailedPermanent: %v", err)
	}

	// The verdict must actually have landed, or "no callback" would pass for the
	// wrong reason (e.g. nothing was applied at all).
	v, err := impl.GetVersion(ctx, "kb-1", versionID)
	if err != nil {
		t.Fatalf("GetVersion: %v", err)
	}
	if v.IndexStatus != types.IndexStatusFailedPermanent {
		t.Fatalf("index status = %s, want FAILED_PERMANENT: the setup did not land", v.IndexStatus)
	}
	if v.DataStatus == types.DataStatusFailedPermanent {
		t.Fatalf("data status = %s: this case needs a live data side", v.DataStatus)
	}

	select {
	case got := <-called:
		t.Fatalf("index-side verdict fired the data-reclaim hook for v%d", got)
	case <-time.After(500 * time.Millisecond):
	}
}

// TestRaftNodeImpl_WriteChainSurvivesTheFailureThatRacedTheAnnouncement is the whole
// scenario: the child waits on a PENDING parent, an announcement settles it, the child
// lands, and the writer's late verdict changes nothing for either of them.
func TestRaftNodeImpl_WriteChainSurvivesTheFailureThatRacedTheAnnouncement(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	ctx := proposeCtx(t)
	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	parent, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion(parent): %v", err)
	}

	if _, err := impl.ProposeCreateVersion(ctx, "kb-1", parent); !errors.Is(err, stratumerrors.ErrParentNotDurable) {
		t.Fatalf("child on a PENDING parent: err = %v, want ErrParentNotDurable", err)
	}

	if err := impl.ProposeUpdateVersionSummary(ctx, parent, "digest"); err != nil {
		t.Fatalf("ProposeUpdateVersionSummary: %v", err)
	}
	child, err := impl.ProposeCreateVersion(ctx, "kb-1", parent)
	if err != nil {
		t.Fatalf("child on a DURABLE parent: %v", err)
	}

	err = impl.ProposeMarkVersionFailedPermanent(ctx, "kb-1", parent, types.FailureSideData, "late", 5)
	if !errors.Is(err, stratumerrors.ErrVersionDataSettled) {
		t.Fatalf("late verdict: err = %v, want ErrVersionDataSettled", err)
	}
	for _, id := range []int64{parent, child} {
		if _, err := impl.GetVersion(ctx, "kb-1", id); err != nil {
			t.Errorf("v%d after the refused verdict: %v", id, err)
		}
	}
}

// TestRaftNodeImpl_TerminalParentIsNotARetryableAnswer: "not yet" and "never" must stay
// apart. A caller retrying on a parent that will never be durable waits forever.
func TestRaftNodeImpl_TerminalParentIsNotARetryableAnswer(t *testing.T) {
	impl, _ := newTestRaftNodeImpl(t)
	ctx := proposeCtx(t)
	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	parent, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := impl.ProposeMarkVersionFailedPermanent(ctx, "kb-1", parent, types.FailureSideData, "gone", 5); err != nil {
		t.Fatalf("ProposeMarkVersionFailedPermanent: %v", err)
	}

	_, err = impl.ProposeCreateVersion(ctx, "kb-1", parent)
	if !errors.Is(err, stratumerrors.ErrInvalidParentVersion) {
		t.Errorf("err = %v, want ErrInvalidParentVersion", err)
	}
	if errors.Is(err, stratumerrors.ErrParentNotDurable) {
		t.Error("a terminal parent must not read as \"not yet\"")
	}
}

// TestRaftNodeImpl_RefusedVerdictOnADurableVersionDoesNotReclaim: the refusal only
// protects the data if the reclaim hook stays quiet too. A hook firing on it would delete
// the version on every replica, whatever the state machine recorded.
func TestRaftNodeImpl_RefusedVerdictOnADurableVersionDoesNotReclaim(t *testing.T) {
	called := make(chan int64, 1)
	impl, _ := newTestRaftNodeImpl(t, WithOnVersionFailedPermanent(func(_ string, versionID int64) { called <- versionID }))
	ctx := proposeCtx(t)

	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	versionID, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := impl.ProposeUpdateVersionSummary(ctx, versionID, "digest"); err != nil {
		t.Fatalf("ProposeUpdateVersionSummary: %v", err)
	}

	err = impl.ProposeMarkVersionFailedPermanent(ctx, "kb-1", versionID, types.FailureSideData, "replication fell short", 5)
	if !errors.Is(err, stratumerrors.ErrVersionDataSettled) {
		t.Fatalf("err = %v, want ErrVersionDataSettled to reach the proposer", err)
	}

	select {
	case v := <-called:
		t.Fatalf("the reclaim hook fired for v%d after the verdict was refused", v)
	case <-time.After(200 * time.Millisecond):
	}
	got, err := impl.GetVersion(ctx, "kb-1", versionID)
	if err != nil {
		t.Fatalf("GetVersion: %v", err)
	}
	if got.DataStatus != types.DataStatusDurable {
		t.Errorf("data status = %v, want DATA_DURABLE", got.DataStatus)
	}
}

// TestRaftNodeImpl_RefusedCreateVersionFiresNoHook: a refused create allocated nothing, and
// both hooks would otherwise run with version 0 on every apply of the refusal.
func TestRaftNodeImpl_RefusedCreateVersionFiresNoHook(t *testing.T) {
	created := make(chan int64, 4)
	impl, _ := newTestRaftNodeImpl(t, WithOnVersionCreated(func(_ string, versionID int64) { created <- versionID }))
	ctx := proposeCtx(t)
	if err := impl.ProposeCreateKB(ctx, testKB("kb-1")); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	parent, err := impl.ProposeCreateVersion(ctx, "kb-1", 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	select {
	case <-created:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for parent apply hook")
	}

	if _, err := impl.ProposeCreateVersion(ctx, "kb-1", parent); !errors.Is(err, stratumerrors.ErrParentNotDurable) {
		t.Fatalf("err = %v, want ErrParentNotDurable", err)
	}
	select {
	case v := <-created:
		t.Fatalf("the created hook fired for v%d after the create was refused", v)
	case <-time.After(200 * time.Millisecond):
	}
}
