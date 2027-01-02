package wal

import (
	"context"
	"path/filepath"
	"testing"

	"stratum/internal/types"
)

// M7 of docs/参考/code-review-2026-09-24.md: once writes to different knowledge bases
// run concurrently (they are serialized per KB, not globally), their
// BEGIN/VERSION_ID pairs interleave in the log. Pairing by "the most recent unpaired
// BEGIN" then binds KB A's version to KB B's replay input — so a lagging peer asking
// for A's changes would be handed B's.
func TestFileWAL_PairsInterleavedKnowledgeBases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "interleaved.wal")
	w, err := NewFileWAL(path)
	if err != nil {
		t.Fatalf("NewFileWAL: %v", err)
	}
	ctx := context.Background()

	// The interleaving a concurrent pair of writes produces: both BEGINs land
	// before either VERSION_ID (the ids come from the Raft apply loop, which is
	// serial and runs after both proposals are in flight).
	if err := w.WriteBegin(ctx, "kb-a", 0, changesFixture("doc-a")); err != nil {
		t.Fatalf("WriteBegin(kb-a): %v", err)
	}
	if err := w.WriteBegin(ctx, "kb-b", 0, changesFixture("doc-b")); err != nil {
		t.Fatalf("WriteBegin(kb-b): %v", err)
	}
	if err := w.WriteVersionID(ctx, "kb-a", 1); err != nil {
		t.Fatalf("WriteVersionID(kb-a): %v", err)
	}
	if err := w.WriteVersionID(ctx, "kb-b", 2); err != nil {
		t.Fatalf("WriteVersionID(kb-b): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewFileWAL(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	recs, err := reopened.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	byKB := make(map[string]types.PendingRecord, len(recs))
	for _, r := range recs {
		byKB[r.KBID] = r
	}
	if r := byKB["kb-a"]; r.VersionID != 1 || len(r.Changes) != 1 || r.Changes[0].DocID != "doc-a" {
		t.Fatalf("kb-a pending = %+v, want v1 doc-a", r)
	}
	if r := byKB["kb-b"]; r.VersionID != 2 || len(r.Changes) != 1 || r.Changes[0].DocID != "doc-b" {
		t.Fatalf("kb-b pending = %+v, want v2 doc-b", r)
	}
}

// The same interleaving has to survive compaction, which rewrites the log and
// decides which pairs to keep or drop — with a pairing rule of its own.
func TestFileWAL_CompactKeepsInterleavedPairings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "interleaved-compact.wal")
	w, err := NewFileWAL(path)
	if err != nil {
		t.Fatalf("NewFileWAL: %v", err)
	}
	ctx := context.Background()

	// Interleaved BEGINs, then the ids in the opposite order — nothing about the
	// pairing may depend on which order they happen to be in.
	if err := w.WriteBegin(ctx, "kb-a", 0, changesFixture("doc-a")); err != nil {
		t.Fatalf("WriteBegin(kb-a): %v", err)
	}
	if err := w.WriteBegin(ctx, "kb-b", 0, changesFixture("doc-b")); err != nil {
		t.Fatalf("WriteBegin(kb-b): %v", err)
	}
	if err := w.WriteVersionID(ctx, "kb-b", 2); err != nil {
		t.Fatalf("WriteVersionID(kb-b): %v", err)
	}
	if err := w.WriteVersionID(ctx, "kb-a", 1); err != nil {
		t.Fatalf("WriteVersionID(kb-a): %v", err)
	}
	for _, v := range []int64{1, 2} {
		if err := w.WriteCommit(ctx, v); err != nil {
			t.Fatalf("WriteCommit(v%d): %v", v, err)
		}
	}
	// Compact with uncommitted interleaved writes: every pending pairing must
	// survive the rewrite with its own KB's changes intact.
	if err := w.WriteBegin(ctx, "kb-a", 1, changesFixture("doc-a3")); err != nil {
		t.Fatalf("WriteBegin(kb-a v3): %v", err)
	}
	if err := w.WriteVersionID(ctx, "kb-a", 3); err != nil {
		t.Fatalf("WriteVersionID(kb-a v3): %v", err)
	}
	if err := w.Compact(ctx); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewFileWAL(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	recs, err := reopened.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(recs) != 1 || recs[0].KBID != "kb-a" || recs[0].VersionID != 3 || len(recs[0].Changes) != 1 || recs[0].Changes[0].DocID != "doc-a3" {
		t.Fatalf("Recover after Compact = %+v, want pending kb-a v3 doc-a3", recs)
	}
}

var _ = types.ChangeOpAdd
