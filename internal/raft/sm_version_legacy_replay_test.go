package raft

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"go.uber.org/zap"

	"stratum/internal/kvraft"
	"stratum/internal/types"
	"stratum/internal/wal"
)

// TestLegacyIndexFailurePermanentReplay_IsNoOpAndNeverTriggersReclaim verifies
// that replaying a pre-refactor Raft log entry for MarkVersionFailedPermanent
// with "failure_side": 1 (index-side failure) against a DATA_PENDING version
// leaves DataStatus untouched, never invokes onVersionFailedPermanent, and
// allows a subsequent UpdateVersionSummary to transition the version to
// DataStatusDurable.
func TestLegacyIndexFailurePermanentReplay_IsNoOpAndNeverTriggersReclaim(t *testing.T) {
	ctx := context.Background()
	w := wal.NewMockWAL()
	sm := newStateMachine()
	impl := &RaftNodeImpl{
		sm:      sm,
		wal:     w,
		settled: make(map[uint64]settledResult),
		logger:  zap.NewNop(),
	}

	var reclaimFired atomic.Int32
	var reclaimedVersion atomic.Int64
	impl.onVersionFailedPermanent = func(_ string, versionID int64) {
		reclaimFired.Add(1)
		reclaimedVersion.Store(versionID)
	}

	applyEntry := func(t *testing.T, idx uint64, raw []byte) {
		t.Helper()
		impl.handleEntryMsg(kvraft.ApplyMsg{
			Index:   idx,
			Term:    1,
			Command: raw,
		})
	}
	mustJSON := func(t *testing.T, c command) []byte {
		t.Helper()
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return b
	}

	// 1. Seed KB and v1 (starts DATA_PENDING).
	if res := sm.apply(ctx, command{
		Type: cmdCreateKB,
		KB:   &types.KnowledgeBaseMeta{KBID: "kb-legacy", Name: "kb-legacy", Status: types.KBStatusActive},
	}, w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create kb: %v", res.Err)
	}
	if res := sm.apply(ctx, command{
		Type:            cmdCreateVersion,
		KBID:            "kb-legacy",
		ParentVersionID: 0,
	}, w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create v1: %v", res.Err)
	}

	// 2. Replay raw legacy JSON with "failure_side": 1 (index-side permanent failure).
	legacyIndexFailJSON := []byte(`{"type":"MarkVersionFailedPermanent","kb_id":"kb-legacy","version_id":1,"failure_side":1,"failure_reason":"vecstore OOM","failure_count":5}`)
	applyEntry(t, 3, legacyIndexFailJSON)
	impl.callbackWG.Wait()

	if got := reclaimFired.Load(); got != 0 {
		t.Fatalf("legacy index-side replay triggered onVersionFailedPermanent %d times, want 0", got)
	}
	v1, err := impl.GetVersion(ctx, "kb-legacy", 1)
	if err != nil {
		t.Fatalf("GetVersion(1): %v", err)
	}
	if v1.DataStatus != types.DataStatusPending {
		t.Fatalf("v1 DataStatus after legacy index-side fail = %v, want DataStatusPending", v1.DataStatus)
	}

	// 3. Subsequent UpdateVersionSummary transitions v1 cleanly to DATA_DURABLE.
	applyEntry(t, 4, mustJSON(t, command{
		Type:         cmdUpdateVersionSummary,
		KBID:         "kb-legacy",
		VersionID:    1,
		DocIDSetHash: "abc123",
	}))
	v1, err = impl.GetVersion(ctx, "kb-legacy", 1)
	if err != nil {
		t.Fatalf("GetVersion(1) after summary: %v", err)
	}
	if v1.DataStatus != types.DataStatusDurable {
		t.Fatalf("v1 DataStatus after summary = %v, want DataStatusDurable", v1.DataStatus)
	}

	// 4. Control: a real data-side MarkVersionFailedPermanent (no failure_side=1)
	// on v2 DOES mark DATA_FAILED_PERMANENT and fires onVersionFailedPermanent.
	if res := sm.apply(ctx, command{
		Type:            cmdCreateVersion,
		KBID:            "kb-legacy",
		ParentVersionID: 1,
	}, w, zap.NewNop()); res.Err != nil {
		t.Fatalf("create v2: %v", res.Err)
	}
	applyEntry(t, 6, mustJSON(t, command{
		Type:          cmdMarkVersionFailedPermanent,
		KBID:          "kb-legacy",
		VersionID:     2,
		FailureReason: "quorum write exhausted",
		FailureCount:  3,
	}))
	impl.callbackWG.Wait()

	v2, err := impl.GetVersion(ctx, "kb-legacy", 2)
	if err != nil {
		t.Fatalf("GetVersion(2): %v", err)
	}
	if v2.DataStatus != types.DataStatusFailedPermanent {
		t.Fatalf("v2 DataStatus = %v, want DataStatusFailedPermanent", v2.DataStatus)
	}
	if got := reclaimFired.Load(); got != 1 || reclaimedVersion.Load() != 2 {
		t.Fatalf("onVersionFailedPermanent = (count=%d, version=%d), want (1, 2)", got, reclaimedVersion.Load())
	}
}
