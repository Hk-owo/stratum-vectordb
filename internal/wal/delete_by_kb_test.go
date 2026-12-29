package wal

import (
	"context"
	"testing"
)

// assertOneKnowledgeBaseDropped checks both halves of the rewrite: the deleted
// knowledge base is gone from every read, and the other one is untouched.
//
// The version ids are deliberately interleaved (kb-drop owns 1 and 3, kb-keep owns 2
// and 4) so that membership has to be decided by what the records say rather than by
// a numeric range.
func assertOneKnowledgeBaseDropped(t *testing.T, w WAL, dropped, kept string, keptVersions []int64) {
	t.Helper()
	ctx := context.Background()

	if deltas, err := w.ChangesInRange(ctx, dropped, 0, 100); err != nil {
		t.Fatalf("ChangesInRange(%s): %v", dropped, err)
	} else if len(deltas) != 0 {
		t.Errorf("dropped knowledge base still has changes: %v", deltas)
	}
	cursors, err := w.RecoverCursors(ctx)
	if err != nil {
		t.Fatalf("RecoverCursors: %v", err)
	}
	if _, ok := cursors[dropped]; ok {
		t.Errorf("cursor for the dropped knowledge base survived: %v", cursors)
	}
	if _, ok := cursors[kept]; !ok {
		t.Errorf("cursor for the kept knowledge base was dropped: %v", cursors)
	}
	recs, err := w.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	for _, rec := range recs {
		if rec.KBID == dropped {
			t.Errorf("a pending record survived for the dropped knowledge base: %+v", rec)
		}
	}

	// The half a too-wide rewrite would break: the other knowledge base's replay
	// input is what a lagging peer asks for.
	for _, v := range keptVersions {
		deltas, err := w.ChangesInRange(ctx, kept, v-1, v)
		if err != nil {
			t.Fatalf("ChangesInRange(%s, %d): %v", kept, v, err)
		}
		if delta, ok := deltas[v]; !ok || len(delta.Changes) == 0 {
			t.Errorf("kept knowledge base lost the replay input for v%d (ok=%v)", v, ok)
		}
	}
}

func testDeleteByKB(t *testing.T, w WAL, reopen func() WAL) {
	ctx := t.Context()
	for i, kb := range []string{"kb-drop", "kb-keep"} {
		first := int64(i + 1)
		writeCommittedVersion(t, w, kb, 0, first)
		writeCommittedVersion(t, w, kb, first, first+2)
		if err := w.WriteCursor(ctx, kb, first+2); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.WriteDeleteMark(ctx, "kb-drop"); err != nil {
		t.Fatal(err)
	}
	w = reopen()
	if err := w.DeleteByKB(ctx, "kb-drop"); err != nil {
		t.Fatal(err)
	}
	assertOneKnowledgeBaseDropped(t, reopen(), "kb-drop", "kb-keep", []int64{2, 4})
}
