package chunkdoc

import (
	"context"
	"testing"

	"stratum/testutil"
)

var storeBackends = []struct {
	name string
	open func(*testing.T) ChunkDocMapper
}{
	{"mock", func(*testing.T) ChunkDocMapper { return NewMockChunkDocMapper() }},
	{"pebble", func(t *testing.T) ChunkDocMapper { return newTestPebbleChunkDocMapper(t) }},
}

func TestChunkDocMapper(t *testing.T) {
	for _, backend := range storeBackends {
		t.Run(backend.name, func(t *testing.T) {
			testChunkDocMapper(t, backend.open)
		})
	}
}

func testChunkDocMapper(t *testing.T, open func(*testing.T) ChunkDocMapper) {
	ctx := t.Context()

	t.Run("forward write then read back", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		got := mustListDocIDs(t, m, "kb1", "chunk1")
		testutil.EqualStrings(t, got, []string{"doc1"})
	})

	t.Run("one chunk maps to multiple docs", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk1", "doc2")
		got := mustListDocIDs(t, m, "kb1", "chunk1")
		testutil.EqualStrings(t, got, []string{"doc1", "doc2"})
	})

	t.Run("reverse batch query", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk2", "doc1")
		got, err := m.ListChunkIDsByDocs(ctx, "kb1", []string{"doc1"})
		if err != nil {
			t.Fatalf("ListChunkIDsByDocs: %v", err)
		}
		testutil.EqualStrings(t, got, []string{"chunk1", "chunk2"})
	})

	t.Run("ListChunkIDs returns every distinct chunk per KB, deduped", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk1", "doc2") // shared chunk: must dedupe
		mustWrite(t, m, "kb1", "chunk2", "doc1")
		mustWrite(t, m, "kb2", "chunkA", "docX") // other KB: must not leak in
		got, err := m.ListChunkIDs(ctx, "kb1")
		if err != nil {
			t.Fatalf("ListChunkIDs: %v", err)
		}
		testutil.EqualStrings(t, got, []string{"chunk1", "chunk2"})
	})

	t.Run("multi-doc reverse batch query dedups", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk1", "doc2")
		got, err := m.ListChunkIDsByDocs(ctx, "kb1", []string{"doc1", "doc2"})
		if err != nil {
			t.Fatalf("ListChunkIDsByDocs: %v", err)
		}
		testutil.EqualStrings(t, got, []string{"chunk1"})
	})

	t.Run("idempotent write does not duplicate", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		got := mustListDocIDs(t, m, "kb1", "chunk1")
		testutil.EqualStrings(t, got, []string{"doc1"})
	})

	t.Run("DeleteByDoc clears both directions", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk2", "doc1")
		if err := m.DeleteByDoc(ctx, "kb1", "doc1"); err != nil {
			t.Fatalf("DeleteByDoc: %v", err)
		}
		got := mustListDocIDs(t, m, "kb1", "chunk1")
		testutil.EqualStrings(t, got, nil)
		got2 := mustListDocIDs(t, m, "kb1", "chunk2")
		testutil.EqualStrings(t, got2, nil)
		rev, err := m.ListChunkIDsByDocs(ctx, "kb1", []string{"doc1"})
		if err != nil {
			t.Fatalf("ListChunkIDsByDocs: %v", err)
		}
		testutil.EqualStrings(t, rev, nil)
	})

	t.Run("DeleteByKB clears everything", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk2", "doc2")
		if err := m.DeleteByKB(ctx, "kb1"); err != nil {
			t.Fatalf("DeleteByKB: %v", err)
		}
		got := mustListDocIDs(t, m, "kb1", "chunk1")
		testutil.EqualStrings(t, got, nil)
		got2 := mustListDocIDs(t, m, "kb1", "chunk2")
		testutil.EqualStrings(t, got2, nil)
	})

	t.Run("DeleteByDoc preserves other docs on a shared chunk", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb1", "chunk1", "doc2")
		if err := m.DeleteByDoc(ctx, "kb1", "doc1"); err != nil {
			t.Fatalf("DeleteByDoc: %v", err)
		}
		got := mustListDocIDs(t, m, "kb1", "chunk1")
		testutil.EqualStrings(t, got, []string{"doc2"})
	})

	t.Run("DeleteByKB does not affect other knowledge bases", func(t *testing.T) {
		m := open(t)
		mustWrite(t, m, "kb1", "chunk1", "doc1")
		mustWrite(t, m, "kb2", "chunk1", "doc1")
		if err := m.DeleteByKB(ctx, "kb1"); err != nil {
			t.Fatalf("DeleteByKB: %v", err)
		}
		got := mustListDocIDs(t, m, "kb2", "chunk1")
		testutil.EqualStrings(t, got, []string{"doc1"})
	})

	t.Run("no boundary collision between similar kbID/chunkID/docID splits", func(t *testing.T) {
		m := open(t)
		// kbID="ab"+chunkID="c"+docID="d" must not collide with
		// kbID="a"+chunkID="bc"+docID="d", etc.
		mustWrite(t, m, "ab", "c", "d1")
		mustWrite(t, m, "a", "bc", "d2")
		got1 := mustListDocIDs(t, m, "ab", "c")
		got2 := mustListDocIDs(t, m, "a", "bc")
		testutil.EqualStrings(t, got1, []string{"d1"})
		testutil.EqualStrings(t, got2, []string{"d2"})
	})

	t.Run("ListDocIDs / ListChunkIDsByDocs on nonexistent key returns empty, not error", func(t *testing.T) {
		m := open(t)
		got := mustListDocIDs(t, m, "kb1", "no-such-chunk")
		if len(got) != 0 {
			t.Fatalf("ListDocIDs on nonexistent chunk = %v, want empty", got)
		}
		rev, err := m.ListChunkIDsByDocs(ctx, "kb1", []string{"no-such-doc"})
		if err != nil {
			t.Fatalf("ListChunkIDsByDocs: %v", err)
		}
		if len(rev) != 0 {
			t.Fatalf("ListChunkIDsByDocs on nonexistent doc = %v, want empty", rev)
		}
	})
}

func mustWrite(t *testing.T, m ChunkDocMapper, kbID, chunkID, docID string) {
	t.Helper()
	if err := m.Write(context.Background(), kbID, chunkID, docID); err != nil {
		t.Fatalf("Write(%s,%s,%s): %v", kbID, chunkID, docID, err)
	}
}

func mustListDocIDs(t *testing.T, m ChunkDocMapper, kbID, chunkID string) []string {
	t.Helper()
	got, err := m.ListDocIDs(context.Background(), kbID, chunkID)
	if err != nil {
		t.Fatalf("ListDocIDs(%s,%s): %v", kbID, chunkID, err)
	}
	return got
}
