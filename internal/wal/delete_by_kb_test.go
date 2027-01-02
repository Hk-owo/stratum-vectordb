package wal

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"stratum/internal/types"
)

// assertOneKnowledgeBaseDropped checks both halves of the rewrite: the deleted
// knowledge base is gone from every read (including raw log records on FileWAL),
// and the other one retains all its uncommitted transactions intact.
//
// The version ids are deliberately interleaved (kb-drop owns 1, 3, 5; kb-keep owns 2, 4, 6)
// so that membership has to be decided by what the records say rather than by
// a numeric range.
func assertOneKnowledgeBaseDropped(t *testing.T, w WAL, dropped, kept string) {
	t.Helper()
	ctx := context.Background()

	recs, err := w.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	var keptDelete, keptWrite bool
	for _, rec := range recs {
		if rec.KBID == dropped {
			t.Errorf("a pending record survived for the dropped knowledge base: %+v", rec)
		}
		if rec.KBID == kept {
			switch rec.Type {
			case types.PendingRecordTypeDeleteMark:
				keptDelete = true
			case types.PendingRecordTypeVersionWrite:
				if rec.VersionID == 6 && rec.ParentVersionID == 4 && len(rec.Changes) == 1 && rec.Changes[0].DocID == "keep-v6" {
					keptWrite = true
				}
			}
		}
	}
	if !keptDelete {
		t.Errorf("kept knowledge base %s lost its pending delete mark after DeleteByKB(%s)", kept, dropped)
	}
	if !keptWrite {
		t.Errorf("kept knowledge base %s lost or corrupted its pending write v6 after DeleteByKB(%s): got %+v", kept, dropped, recs)
	}

	// For FileWAL, also verify at the raw-record level that committed records
	// belonging to dropped (v1, v3) were physically removed from disk.
	if fw, ok := w.(*FileWAL); ok && fw.path != "" {
		f, err := os.Open(fw.path)
		if err != nil {
			t.Fatalf("open compacted WAL: %v", err)
		}
		defer f.Close()
		r := bufio.NewReader(f)
		for {
			rec, _, err := readRawRecord(r)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("readRawRecord: %v", err)
			}
			if rec.kbID == dropped || rec.versionID == 1 || rec.versionID == 3 || rec.versionID == 5 {
				t.Errorf("raw WAL record for dropped KB %s survived DeleteByKB: kind=%d kb=%q vid=%d", dropped, rec.kind, rec.kbID, rec.versionID)
			}
		}
	}
}

func testDeleteByKB(t *testing.T, w WAL, reopen func() WAL) {
	ctx := t.Context()
	for i, kb := range []string{"kb-drop", "kb-keep"} {
		first := int64(i + 1)
		writeCommittedVersion(t, w, kb, 0, first)
		writeCommittedVersion(t, w, kb, first, first+2)
	}
	// Interleaved uncommitted writes for both KBs.
	if err := w.WriteBegin(ctx, "kb-drop", 3, changesFixture("drop-v5")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteVersionID(ctx, "kb-drop", 5); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBegin(ctx, "kb-keep", 4, changesFixture("keep-v6")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteVersionID(ctx, "kb-keep", 6); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteDeleteMark(ctx, "kb-drop"); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteDeleteMark(ctx, "kb-keep"); err != nil {
		t.Fatal(err)
	}
	w = reopen()
	if err := w.DeleteByKB(ctx, "kb-drop"); err != nil {
		t.Fatal(err)
	}
	assertOneKnowledgeBaseDropped(t, reopen(), "kb-drop", "kb-keep")
}
