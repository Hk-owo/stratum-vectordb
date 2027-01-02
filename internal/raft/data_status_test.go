package raft

import (
	"context"
	"errors"
	"testing"

	"go.uber.org/zap"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/types"
)

// applyMarkDataDurable is the control layer's own data-side promotion
// (docs/参考/历史/Stratum_设计文档v13.md §10.1b), driven by the startup reconcile's cursor
// report (§7.9). These tests drive the state machine directly: what matters is
// the transition rule, not who calls it.

// TestStateMachine_MarkDataDurablePromotesPending covers the ordinary case.
func TestStateMachine_MarkDataDurablePromotesPending(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := proposeCtx(t)
	sm.apply(ctx, command{Type: cmdCreateKB, KB: kbPtr(testKB("kb-1"))}, w, zap.NewNop())
	v := sm.apply(ctx, command{Type: cmdCreateVersion, KBID: "kb-1"}, w, zap.NewNop())

	res := sm.apply(ctx, command{Type: cmdMarkDataDurable, VersionID: v.VersionID}, w, zap.NewNop())
	if res.Err != nil {
		t.Fatalf("MarkDataDurable: %v", res.Err)
	}
	got := sm.versions[v.VersionID]
	if got.DataStatus != types.DataStatusDurable {
		t.Errorf("data status = %v, want DATA_DURABLE", got.DataStatus)
	}
}

// A terminal data verdict wins over a later promotion: the reconcile snapshot is
// by construction older than the verdict, so re-applying it must not undo the
// control layer's decision.
func TestStateMachine_MarkDataDurableDoesNotUndoATerminalVerdict(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := proposeCtx(t)
	sm.apply(ctx, command{Type: cmdCreateKB, KB: kbPtr(testKB("kb-1"))}, w, zap.NewNop())
	v := sm.apply(ctx, command{Type: cmdCreateVersion, KBID: "kb-1"}, w, zap.NewNop())
	sm.apply(ctx, command{
		Type: cmdMarkVersionFailedPermanent, KBID: "kb-1", VersionID: v.VersionID,
		FailureReason: "gone", FailureCount: 5,
	}, w, zap.NewNop())

	if res := sm.apply(ctx, command{Type: cmdMarkDataDurable, VersionID: v.VersionID}, w, zap.NewNop()); res.Err != nil {
		t.Fatalf("MarkDataDurable: %v", res.Err)
	}
	got := sm.versions[v.VersionID]
	if got.DataStatus != types.DataStatusFailedPermanent {
		t.Errorf("data status = %v, want it to stay DATA_FAILED_PERMANENT", got.DataStatus)
	}
	if got.FailureReason != "gone" || got.FailureCount != 5 {
		t.Errorf("cause chain = (%q, %d), want it preserved", got.FailureReason, got.FailureCount)
	}
}

// Re-applying is a no-op rather than a failure: a replayed log entry converges.
func TestStateMachine_MarkDataDurableIsIdempotent(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := proposeCtx(t)
	sm.apply(ctx, command{Type: cmdCreateKB, KB: kbPtr(testKB("kb-1"))}, w, zap.NewNop())
	v := sm.apply(ctx, command{Type: cmdCreateVersion, KBID: "kb-1"}, w, zap.NewNop())

	for i := 0; i < 2; i++ {
		if res := sm.apply(ctx, command{Type: cmdMarkDataDurable, VersionID: v.VersionID}, w, zap.NewNop()); res.Err != nil {
			t.Fatalf("apply #%d: %v", i+1, res.Err)
		}
	}
	if got := sm.versions[v.VersionID]; got.DataStatus != types.DataStatusDurable {
		t.Errorf("data status = %v, want DATA_DURABLE", got.DataStatus)
	}
}

// An unknown version is rejected rather than silently created.
func TestStateMachine_MarkDataDurableRejectsUnknownVersion(t *testing.T) {
	sm, w := newTestSM(t)
	res := sm.apply(context.Background(), command{Type: cmdMarkDataDurable, VersionID: 4242}, w, zap.NewNop())
	if !errors.Is(res.Err, stratumerrors.ErrVersionNotFound) {
		t.Errorf("unknown version = %v, want ErrVersionNotFound", res.Err)
	}
}

// The data side's state must survive a snapshot, or a restart would forget which
// versions were already known durable and hand §10.6's cleanup a different
// picture than the one it had.
func TestStateMachine_DataDurableSurvivesSnapshot(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := proposeCtx(t)
	sm.apply(ctx, command{Type: cmdCreateKB, KB: kbPtr(testKB("kb-1"))}, w, zap.NewNop())
	v := sm.apply(ctx, command{Type: cmdCreateVersion, KBID: "kb-1"}, w, zap.NewNop())
	sm.apply(ctx, command{Type: cmdMarkDataDurable, VersionID: v.VersionID}, w, zap.NewNop())

	data, err := sm.serialize()
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	restored := newStateMachine()
	if err := restored.restore(data); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := restored.versions[v.VersionID]; got.DataStatus != types.DataStatusDurable {
		t.Errorf("restored data status = %v, want DATA_DURABLE", got.DataStatus)
	}
}

// The DATA side's terminal verdict still settles the version: a digest arriving
// after DATA_FAILED_PERMANENT must not quietly make it durable again.
func TestStateMachine_DigestAfterDataFailedPermanentIsDropped(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := proposeCtx(t)
	sm.apply(ctx, command{Type: cmdCreateKB, KB: kbPtr(testKB("kb-1"))}, w, zap.NewNop())
	v := sm.apply(ctx, command{Type: cmdCreateVersion, KBID: "kb-1"}, w, zap.NewNop())
	sm.apply(ctx, command{
		Type: cmdMarkVersionFailedPermanent, KBID: "kb-1", VersionID: v.VersionID,
		FailureReason: "test",
	}, w, zap.NewNop())

	sm.apply(ctx, command{Type: cmdUpdateVersionSummary, VersionID: v.VersionID, DocIDSetHash: "late"}, w, zap.NewNop())

	if got := sm.versions[v.VersionID]; got.DocIDSetHash != "" {
		t.Errorf("digest = %q, want it dropped: the data side is already retired", got.DocIDSetHash)
	}
}

// The reverse order must be refused too, and that is the direction that loses
// data if it is not: a version already DURABLE refuses a later data-terminal
// verdict, because every replica's apply would otherwise reclaim data a CHILD
// version already depends on (docs/未实施/known-gaps.md §K).
//
// The ordering is real, not hypothetical: the writer's fan-out falls short and
// reports a transient failure, a replica that caught up announces the version
// (so it becomes DURABLE), and the writer's next report — over budget by then —
// arrives afterwards.
func TestStateMachine_RefusesDataTerminalAfterDurable(t *testing.T) {
	sm, w := newTestSM(t)
	ctx := proposeCtx(t)
	sm.apply(ctx, command{Type: cmdCreateKB, KB: kbPtr(testKB("kb-1"))}, w, zap.NewNop())
	v := sm.apply(ctx, command{Type: cmdCreateVersion, KBID: "kb-1"}, w, zap.NewNop())

	// The quorum announcement lands first.
	if res := sm.apply(ctx, command{Type: cmdUpdateVersionSummary, VersionID: v.VersionID, DocIDSetHash: "digest"}, w, zap.NewNop()); res.Err != nil {
		t.Fatalf("UpdateVersionSummary: %v", res.Err)
	}

	res := sm.apply(ctx, command{
		Type: cmdMarkVersionFailedPermanent, KBID: "kb-1", VersionID: v.VersionID,
		FailureReason: "replication failed", FailureCount: 5,
	}, w, zap.NewNop())
	if !errors.Is(res.Err, stratumerrors.ErrVersionDataSettled) {
		t.Fatalf("err = %v, want ErrVersionDataSettled: a durable version must not be retired", res.Err)
	}

	got := sm.versions[v.VersionID]
	if got.DataStatus != types.DataStatusDurable {
		t.Errorf("data status = %v, want DATA_DURABLE (unchanged)", got.DataStatus)
	}
	if got.FailureReason != "" || got.FailureCount != 0 {
		t.Errorf("failure bookkeeping = (%q, %d), want none: the refused verdict must not be recorded",
			got.FailureReason, got.FailureCount)
	}
}
