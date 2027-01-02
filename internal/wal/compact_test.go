package wal

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"stratum/internal/types"
)

// TestFileWAL_CompactDropsCommittedAndKeepsUncommitted verifies pure local
// crash-recovery compaction: committed transactions and completed delete flows
// are reclaimed locally without peer watermarks, while uncommitted writes and
// incomplete delete markers survive intact across reopen.
func TestFileWAL_CompactDropsCommittedAndKeepsUncommitted(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "local-compact.wal")
	w := mustOpenFileWAL(t, path)

	// Two committed transactions (should be reclaimed).
	writeCommittedVersion(t, w, "kb-1", 0, 1)
	writeCommittedVersion(t, w, "kb-1", 1, 2)

	// One completed KB delete flow (should be reclaimed).
	if err := w.WriteDeleteMark(ctx, "kb-done"); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteDeleteComplete(ctx, "kb-done"); err != nil {
		t.Fatal(err)
	}

	// One uncommitted write (BEGIN + VERSION_ID, no COMMIT — must survive).
	if err := w.WriteBegin(ctx, "kb-1", 2, changesFixture("pending-v3")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteVersionID(ctx, "kb-1", 3); err != nil {
		t.Fatal(err)
	}

	// One incomplete delete mark (must survive).
	if err := w.WriteDeleteMark(ctx, "kb-pending-del"); err != nil {
		t.Fatal(err)
	}

	beforeInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	if err := w.Compact(ctx); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	afterInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("Compact did not shrink WAL: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := mustOpenFileWAL(t, path)
	defer mustCloseFileWAL(t, reopened)

	recs, err := reopened.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover after Compact: %v", err)
	}
	var gotWrite, gotDelete bool
	for _, r := range recs {
		switch r.Type {
		case types.PendingRecordTypeVersionWrite:
			if r.KBID == "kb-1" && r.VersionID == 3 && len(r.Changes) == 1 && r.Changes[0].DocID == "pending-v3" {
				gotWrite = true
			}
		case types.PendingRecordTypeDeleteMark:
			if r.KBID == "kb-pending-del" {
				gotDelete = true
			}
		}
	}
	if !gotWrite || !gotDelete || len(recs) != 2 {
		t.Fatalf("Recover after Compact = %+v, want exactly pending write v3 and pending delete kb-pending-del", recs)
	}
}

// TestFileWAL_CompactHighFrequencyRollover simulates CockroachDB/Pebble-style
// high-frequency WAL compaction interleaved with writes and verifies zero lost
// uncommitted transactions.
func TestFileWAL_CompactHighFrequencyRollover(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "rollover.wal")
	w := mustOpenFileWAL(t, path)

	for v := int64(1); v <= 20; v++ {
		if err := w.WriteBegin(ctx, "kb-1", v-1, changesFixture("d")); err != nil {
			t.Fatal(err)
		}
		if err := w.WriteVersionID(ctx, "kb-1", v); err != nil {
			t.Fatal(err)
		}
		if v%5 != 0 {
			if err := w.WriteCommit(ctx, v); err != nil {
				t.Fatal(err)
			}
		}
		if v%3 == 0 {
			if err := w.Compact(ctx); err != nil {
				t.Fatalf("Compact at v%d: %v", v, err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := mustOpenFileWAL(t, path)
	defer mustCloseFileWAL(t, reopened)

	recs, err := reopened.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	want := map[int64]bool{5: true, 10: true, 15: true, 20: true}
	if len(recs) != len(want) {
		t.Fatalf("Recover returned %d records (%+v), want %d uncommitted versions", len(recs), recs, len(want))
	}
	for _, r := range recs {
		if !want[r.VersionID] {
			t.Fatalf("unexpected pending record: %+v", r)
		}
	}
}

// TestFileWAL_CompactDispatchOrderVersionIDBeforeBegin pins the dispatch
// topology record order (VERSION_ID -> BEGIN -> COMMIT): compacting a committed
// v1 must drop v1's VERSION_ID, BEGIN, and COMMIT together without letting v1's
// BEGIN bleed into a subsequent uncommitted v2.
func TestFileWAL_CompactDispatchOrderVersionIDBeforeBegin(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "dispatch-order.wal")
	w := mustOpenFileWAL(t, path)

	// v1 committed in dispatch order: VERSION_ID -> BEGIN -> COMMIT.
	if err := w.WriteVersionID(ctx, "kb-1", 1); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBegin(ctx, "kb-1", 0, changesFixture("doc-v1")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteCommit(ctx, 1); err != nil {
		t.Fatal(err)
	}

	// v2 uncommitted in dispatch order: VERSION_ID -> BEGIN (no COMMIT).
	if err := w.WriteVersionID(ctx, "kb-1", 2); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBegin(ctx, "kb-1", 1, changesFixture("doc-v2")); err != nil {
		t.Fatal(err)
	}

	if err := w.Compact(ctx); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := mustOpenFileWAL(t, path)
	defer mustCloseFileWAL(t, reopened)

	recs, err := reopened.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover after Compact: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("Recover returned %d records (%+v), want 1 uncommitted v2", len(recs), recs)
	}
	got := recs[0]
	if got.KBID != "kb-1" || got.VersionID != 2 || got.ParentVersionID != 1 {
		t.Fatalf("recovered record = %+v, want kb-1 v2 parent=1", got)
	}
	if len(got.Changes) != 1 || got.Changes[0].DocID != "doc-v2" {
		t.Fatalf("recovered changes = %+v, want [doc-v2] (v1 BEGIN bled into v2!)", got.Changes)
	}
}

// TestFileWAL_CompactPreservesPairingBarrierOnRetryBegin pins the retry-BEGIN
// sequence (ID1, ID2, BEGIN2, COMMIT2, BEGIN2_retry): dropping v2 would leave
// ID1 followed by BEGIN2_retry and cause reopen to misbind v2's retry payload
// onto uncommitted v1. Compact must preserve the pairing barrier so Recover
// returns identical inputs before and after compaction.
func TestFileWAL_CompactPreservesPairingBarrierOnRetryBegin(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "retry-begin-barrier.wal")
	w := mustOpenFileWAL(t, path)

	// v1 has only VERSION_ID (no local BEGIN); v2 completes, then a retry appends BEGIN2_retry.
	if err := w.WriteVersionID(ctx, "kb-1", 1); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteVersionID(ctx, "kb-1", 2); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBegin(ctx, "kb-1", 1, changesFixture("doc-v2")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteCommit(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBegin(ctx, "kb-1", 1, changesFixture("doc-v2-retry")); err != nil {
		t.Fatal(err)
	}

	beforeRecs, err := w.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover before Compact: %v", err)
	}
	if len(beforeRecs) != 1 || beforeRecs[0].VersionID != 1 || len(beforeRecs[0].Changes) != 0 {
		t.Fatalf("precondition before Compact = %+v, want v1 with empty Changes", beforeRecs)
	}

	if err := w.Compact(ctx); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := mustOpenFileWAL(t, path)
	defer mustCloseFileWAL(t, reopened)

	afterRecs, err := reopened.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover after Compact: %v", err)
	}
	if len(afterRecs) != 1 || afterRecs[0].VersionID != 1 {
		t.Fatalf("Recover after Compact = %+v, want single uncommitted v1", afterRecs)
	}
	if len(afterRecs[0].Changes) != 0 || afterRecs[0].ParentVersionID != 0 {
		t.Fatalf("v1 misbound to retry BEGIN after Compact: got %+v, want empty Changes and ParentVersionID=0", afterRecs[0])
	}
}
