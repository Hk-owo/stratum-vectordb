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
