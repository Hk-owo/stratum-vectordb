package raft

import (
	"errors"
	"testing"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/types"
)

func TestRaftNode(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(*testing.T) RaftNode
	}{
		{"mock", func(*testing.T) RaftNode { r, _ := newTestRaftNode(); return r }},
		{"single", func(t *testing.T) RaftNode { r, _ := newTestRaftNodeImpl(t); return r }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("KB lifecycle", func(t *testing.T) {
				r := tc.open(t)
				ctx := proposeCtx(t)
				if _, err := r.GetKB(ctx, "missing"); !errors.Is(err, stratumerrors.ErrKnowledgeBaseNotFound) {
					t.Fatalf("missing KB: %v", err)
				}
				if err := r.ProposeRemoveKBMeta(ctx, "missing"); err != nil {
					t.Fatal(err)
				}
				kb := types.KnowledgeBaseMeta{KBID: "kb1", Name: "test-kb"}
				if err := r.ProposeCreateKB(ctx, kb); err != nil {
					t.Fatal(err)
				}
				got, err := r.GetKB(ctx, kb.KBID)
				if err != nil || got.KBID != kb.KBID || got.Name != kb.Name || got.Status != types.KBStatusActive {
					t.Fatalf("GetKB = %+v, err = %v", got, err)
				}
				for i := range 2 {
					if err := r.ProposeRemoveKBMeta(ctx, kb.KBID); err != nil {
						t.Fatalf("remove %d: %v", i+1, err)
					}
					if _, err := r.GetKB(ctx, kb.KBID); !errors.Is(err, stratumerrors.ErrKnowledgeBaseNotFound) {
						t.Fatalf("removed KB: %v", err)
					}
				}
			})
			t.Run("linear history and rollback", func(t *testing.T) {
				r := tc.open(t)
				ctx := proposeCtx(t)
				mustCreateKB(t, r, "kb1")
				mustCreateKB(t, r, "kb2")
				create := func(parent int64) int64 {
					t.Helper()
					id, err := r.ProposeCreateVersion(ctx, "kb1", parent)
					if err != nil || id <= parent {
						t.Fatalf("parent %d, child %d, err = %v", parent, id, err)
					}
					return id
				}
				root := create(0)
				if _, err := r.ProposeCreateVersion(ctx, "kb1", root); !errors.Is(err, stratumerrors.ErrParentNotDurable) {
					t.Fatalf("pending parent: %v", err)
				}
				mustUpdateStatus(t, r, root, types.IndexStatusReady)
				if _, err := r.ProposeCreateVersion(ctx, "kb2", root); !errors.Is(err, stratumerrors.ErrInvalidParentVersion) {
					t.Fatalf("cross-KB parent: %v", err)
				}
				child := create(root)
				mustUpdateStatus(t, r, child, types.IndexStatusReady)
				if _, err := r.ProposeCreateVersion(ctx, "kb1", root); !errors.Is(err, stratumerrors.ErrInvalidParentVersion) {
					t.Fatalf("fork: %v", err)
				}
				tail := create(child)
				mustUpdateStatus(t, r, tail, types.IndexStatusReady)
				versions, err := r.ListVersions(ctx, "kb1")
				if err != nil || len(versions) != 3 {
					t.Fatalf("history = %+v, err = %v", versions, err)
				}
				parents := map[int64]int64{root: 0, child: root, tail: child}
				for _, v := range versions {
					if parent, ok := parents[v.VersionID]; !ok || v.ParentVersionID != parent {
						t.Fatalf("unexpected version %+v", v)
					}
					delete(parents, v.VersionID)
				}
				if err := r.ProposeRollback(ctx, "kb1", root); err != nil {
					t.Fatal(err)
				}
				kb, err := r.GetKB(ctx, "kb1")
				if err != nil || kb.ActiveVersionID != root {
					t.Fatalf("rollback to %d: kb = %+v, err = %v", root, kb, err)
				}
			})
		})
	}
}

func mustCreateKB(t *testing.T, impl RaftNode, kbID string) {
	t.Helper()
	if err := impl.ProposeCreateKB(proposeCtx(t), types.KnowledgeBaseMeta{KBID: kbID}); err != nil {
		t.Fatalf("ProposeCreateKB(%s): %v", kbID, err)
	}
}

func mustUpdateStatus(t *testing.T, impl RaftNode, versionID int64, status types.IndexStatus) {
	t.Helper()
	// A version only reaches INDEX_READY after its data has landed, so a test that
	// uses READY to mean "this version is complete" must mark the data side too:
	// the parent gate reads the DATA side now (stateMachine.applyCreateVersion).
	// Doing it here keeps every fixture as truthful as production.
	if status == types.IndexStatusReady {
		if err := impl.ProposeMarkVersionDataDurable(proposeCtx(t), versionID); err != nil {
			t.Fatalf("ProposeMarkVersionDataDurable(%d): %v", versionID, err)
		}
	}
	if err := impl.ProposeUpdateVersionStatus(proposeCtx(t), versionID, status, 0); err != nil {
		t.Fatalf("ProposeUpdateVersionStatus(%d, %v): %v", versionID, status, err)
	}
}
