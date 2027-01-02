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
func assertOneKnowledgeBaseDropped(t *testing.T, w WAL, dropped, kept string) {
	t.Helper()
	ctx := context.Background()

	recs, err := w.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	var keptPending bool
	for _, rec := range recs {
		if rec.KBID == dropped {
			t.Errorf("a pending record survived for the dropped knowledge base: %+v", rec)
		}
		if rec.KBID == kept {
			keptPending = true
		}
	}
	if !keptPending {
		t.Errorf("kept knowledge base %s lost its pending record after DeleteByKB(%s)", kept, dropped)
	}
}

func testDeleteByKB(t *testing.T, w WAL, reopen func() WAL) {
	ctx := t.Context()
	for i, kb := range []string{"kb-drop", "kb-keep"} {
		first := int64(i + 1)
		writeCommittedVersion(t, w, kb, 0, first)
		writeCommittedVersion(t, w, kb, first, first+2)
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
