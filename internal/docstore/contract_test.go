package docstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"

	stratumerrors "stratum/internal/errors"
)

var storeBackends = []struct {
	name string
	open func(*testing.T) DocStore
}{
	{"mock", func(*testing.T) DocStore { return NewMockDocStore() }},
	{"pebble", func(t *testing.T) DocStore { return newTestPebbleDocStore(t) }},
}

func TestDocStore(t *testing.T) {
	for _, backend := range storeBackends {
		t.Run(backend.name, func(t *testing.T) {
			testDocStore(t, backend.open)
			t.Run("surviving_snapshots", func(t *testing.T) { testSurvivingSnapshots(t, backend.open(t)) })
		})
	}
}

func testDocStore(t *testing.T, open func(*testing.T) DocStore) {
	ctx := t.Context()

	t.Run("write then read back", func(t *testing.T) {
		s := open(t)
		if err := s.Write(ctx, "kb1", "doc1", 1, []byte("content")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		got, err := s.ReadAt(ctx, "kb1", "doc1", 1)
		if err != nil {
			t.Fatalf("ReadAt: %v", err)
		}
		if string(got) != "content" {
			t.Fatalf("ReadAt = %q, want %q", got, "content")
		}
	})

	t.Run("MVCC: read old version", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 1, "v1")
		mustWrite(t, s, "kb1", "doc1", 2, "v2")
		got, err := s.ReadAt(ctx, "kb1", "doc1", 1)
		if err != nil {
			t.Fatalf("ReadAt(maxV=1): %v", err)
		}
		if string(got) != "v1" {
			t.Fatalf("ReadAt(maxV=1) = %q, want %q", got, "v1")
		}
	})

	t.Run("MVCC: read latest version", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 1, "v1")
		mustWrite(t, s, "kb1", "doc1", 2, "v2")
		got, err := s.ReadAt(ctx, "kb1", "doc1", 5)
		if err != nil {
			t.Fatalf("ReadAt(maxV=5): %v", err)
		}
		if string(got) != "v2" {
			t.Fatalf("ReadAt(maxV=5) = %q, want %q", got, "v2")
		}
	})

	t.Run("tombstone marker hides document", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 1, "content")
		if err := s.Write(ctx, "kb1", "doc1", 2, nil); err != nil {
			t.Fatalf("Write tombstone: %v", err)
		}
		_, err := s.ReadAt(ctx, "kb1", "doc1", 2)
		if !errors.Is(err, stratumerrors.ErrVersionNotFound) {
			t.Fatalf("ReadAt(maxV=2) err = %v, want ErrVersionNotFound", err)
		}
	})

	t.Run("tombstone does not affect earlier version", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 1, "content")
		if err := s.Write(ctx, "kb1", "doc1", 2, nil); err != nil {
			t.Fatalf("Write tombstone: %v", err)
		}
		got, err := s.ReadAt(ctx, "kb1", "doc1", 1)
		if err != nil {
			t.Fatalf("ReadAt(maxV=1): %v", err)
		}
		if string(got) != "content" {
			t.Fatalf("ReadAt(maxV=1) = %q, want %q", got, "content")
		}
	})

	t.Run("DeleteByKB clears all entries", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 1, "a")
		mustWrite(t, s, "kb1", "doc2", 1, "b")
		mustWrite(t, s, "kb1", "doc1", 2, "a-v2")
		if err := s.DeleteByKB(ctx, "kb1"); err != nil {
			t.Fatalf("DeleteByKB: %v", err)
		}
		if _, err := s.ReadAt(ctx, "kb1", "doc1", 5); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
			t.Fatalf("ReadAt after DeleteByKB err = %v, want ErrVersionNotFound", err)
		}
		if _, err := s.ReadAt(ctx, "kb1", "doc2", 5); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
			t.Fatalf("ReadAt(doc2) after DeleteByKB err = %v, want ErrVersionNotFound", err)
		}
	})

	t.Run("DeleteByKB does not affect other knowledge bases", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 1, "a")
		mustWrite(t, s, "kb2", "doc1", 1, "b")
		if err := s.DeleteByKB(ctx, "kb1"); err != nil {
			t.Fatalf("DeleteByKB: %v", err)
		}
		got, err := s.ReadAt(ctx, "kb2", "doc1", 1)
		if err != nil {
			t.Fatalf("ReadAt(kb2): %v", err)
		}
		if string(got) != "b" {
			t.Fatalf("ReadAt(kb2) = %q, want %q", got, "b")
		}
	})

	t.Run("idempotent write: last write for a version wins", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 1, "first")
		mustWrite(t, s, "kb1", "doc1", 1, "second")
		got, err := s.ReadAt(ctx, "kb1", "doc1", 1)
		if err != nil {
			t.Fatalf("ReadAt: %v", err)
		}
		if string(got) != "second" {
			t.Fatalf("ReadAt = %q, want %q", got, "second")
		}
	})

	t.Run("no boundary collision between similar kbID/docID splits", func(t *testing.T) {
		s := open(t)
		// kbID="ab"+docID="c" must not collide with kbID="a"+docID="bc".
		mustWrite(t, s, "ab", "c", 1, "first")
		mustWrite(t, s, "a", "bc", 1, "second")

		got1, err := s.ReadAt(ctx, "ab", "c", 1)
		if err != nil {
			t.Fatalf("ReadAt(ab,c): %v", err)
		}
		got2, err := s.ReadAt(ctx, "a", "bc", 1)
		if err != nil {
			t.Fatalf("ReadAt(a,bc): %v", err)
		}
		if string(got1) != "first" || string(got2) != "second" {
			t.Fatalf("key boundary collision: got1=%q got2=%q", got1, got2)
		}
	})

	t.Run("empty string content distinct from tombstone", func(t *testing.T) {
		s := open(t)
		if err := s.Write(ctx, "kb1", "doc1", 1, []byte{}); err != nil {
			t.Fatalf("Write empty content: %v", err)
		}
		got, err := s.ReadAt(ctx, "kb1", "doc1", 1)
		if err != nil {
			t.Fatalf("ReadAt after empty-content write returned error (should be a live empty doc, not a tombstone): %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("ReadAt = %q, want empty content", got)
		}
	})

	t.Run("read at version below any write returns not found", func(t *testing.T) {
		s := open(t)
		mustWrite(t, s, "kb1", "doc1", 5, "content")
		_, err := s.ReadAt(ctx, "kb1", "doc1", 4)
		if !errors.Is(err, stratumerrors.ErrVersionNotFound) {
			t.Fatalf("err = %v, want ErrVersionNotFound", err)
		}
	})

	t.Run("DeleteByVersion", func(t *testing.T) {
		ctx := context.Background()
		s := open(t)

		// kb1/doc1: versions 1, 2, 3; kb1/doc2: versions 1, 2; kb2/doc1: version 1.
		mustWrite(t, s, "kb1", "doc1", 1, "v1")
		mustWrite(t, s, "kb1", "doc1", 2, "v2")
		mustWrite(t, s, "kb1", "doc1", 3, "v3")
		mustWrite(t, s, "kb1", "doc2", 1, "d2-v1")
		mustWrite(t, s, "kb1", "doc2", 2, "d2-v2")
		mustWrite(t, s, "kb2", "doc1", 1, "other-kb")

		if err := s.DeleteByVersion(ctx, "kb1", 2); err != nil {
			t.Fatalf("DeleteByVersion(kb1, 2): %v", err)
		}

		// doc1: version 2 gone; 1 and 3 still readable at their own versions.
		for v, want := range map[int64]string{1: "v1", 3: "v3"} {
			got, err := s.ReadAt(ctx, "kb1", "doc1", v)
			if err != nil {
				t.Fatalf("ReadAt(doc1, %d) after delete: %v", v, err)
			}
			if string(got) != want {
				t.Errorf("ReadAt(doc1, %d) = %q, want %q", v, got, want)
			}
		}
		// doc1 at maxV=2 now falls back to version 1 (the largest remaining <= 2).
		got, err := s.ReadAt(ctx, "kb1", "doc1", 2)
		if err != nil {
			t.Fatalf("ReadAt(doc1, 2) after delete: %v", err)
		}
		if string(got) != "v1" {
			t.Errorf("ReadAt(doc1, 2) = %q, want fallback %q", got, "v1")
		}

		// doc2: version 2 gone, version 1 remains.
		got, err = s.ReadAt(ctx, "kb1", "doc2", 2)
		if err != nil {
			t.Fatalf("ReadAt(doc2, 2) after delete: %v", err)
		}
		if string(got) != "d2-v1" {
			t.Errorf("ReadAt(doc2, 2) = %q, want %q", got, "d2-v1")
		}

		// Other knowledge base untouched.
		got, err = s.ReadAt(ctx, "kb2", "doc1", 1)
		if err != nil {
			t.Fatalf("ReadAt(kb2, doc1, 1): %v", err)
		}
		if string(got) != "other-kb" {
			t.Errorf("ReadAt(kb2) = %q, want %q", got, "other-kb")
		}

		// Idempotent: deleting the same version again is a no-op.
		if err := s.DeleteByVersion(ctx, "kb1", 2); err != nil {
			t.Fatalf("second DeleteByVersion(kb1, 2): %v", err)
		}

		// Deleting a version that removes a document's last entry clears it
		// entirely (tombstones included).
		if err := s.Write(ctx, "kb1", "doc3", 5, nil); err != nil { // tombstone only
			t.Fatalf("Write tombstone: %v", err)
		}
		if err := s.DeleteByVersion(ctx, "kb1", 5); err != nil {
			t.Fatalf("DeleteByVersion(kb1, 5): %v", err)
		}
		if _, err := s.ReadAt(ctx, "kb1", "doc3", 5); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
			t.Errorf("ReadAt(doc3, 5) after tombstone deletion err = %v, want ErrVersionNotFound", err)
		}
	})

	t.Run("DeleteByVersionExceptVisibleFrom", func(t *testing.T) {
		ctx := context.Background()
		s := open(t)

		// doc1 is rewritten at v3; doc2 is last written at v2 (so v3 still reads
		// v2's entry for it). Both also exist at v1.
		mustWrite(t, s, "kb1", "doc1", 1, "d1-v1")
		mustWrite(t, s, "kb1", "doc1", 2, "d1-v2")
		mustWrite(t, s, "kb1", "doc1", 3, "d1-v3")
		mustWrite(t, s, "kb1", "doc2", 1, "d2-v1")
		mustWrite(t, s, "kb1", "doc2", 2, "d2-v2")
		// doc3 is deleted at v2 (tombstone); v3 must not resurrect it.
		mustWrite(t, s, "kb1", "doc3", 1, "d3-v1")
		if err := s.Write(ctx, "kb1", "doc3", 2, nil); err != nil {
			t.Fatalf("Write doc3 tombstone: %v", err)
		}

		// Remove v2 while v3 survives.
		if err := s.DeleteByVersionExceptVisibleFrom(ctx, "kb1", 2, 3); err != nil {
			t.Fatalf("DeleteByVersionExceptVisibleFrom(kb1, 2, anchor=3): %v", err)
		}

		// doc2@v2 is v3's read source and must survive: without it, v3 would
		// silently fall back to the v1 content.
		if got, err := s.ReadAt(ctx, "kb1", "doc2", 3); err != nil || string(got) != "d2-v2" {
			t.Errorf("doc2 at v3 after delete = (%q, %v), want (\"d2-v2\", nil)", got, err)
		}
		// doc1@v2 is shadowed by v3's own entry, so it is reclaimed — and that
		// fallback is harmless because v3 never reads it.
		if got, err := s.ReadAt(ctx, "kb1", "doc1", 3); err != nil || string(got) != "d1-v3" {
			t.Errorf("doc1 at v3 after delete = (%q, %v), want (\"d1-v3\", nil)", got, err)
		}
		if got, err := s.ReadAt(ctx, "kb1", "doc1", 2); err != nil || string(got) != "d1-v1" {
			t.Errorf("doc1 at v2 after delete = (%q, %v), want (\"d1-v1\", nil)", got, err)
		}
		// The v2 tombstone for doc3 is v3's read source too, so it must survive:
		// dropping it would resurrect a document v2 deleted.
		if _, err := s.ReadAt(ctx, "kb1", "doc3", 3); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
			t.Errorf("doc3 at v3 after delete = %v, want ErrVersionNotFound (tombstone kept)", err)
		}

		// A zero anchor means nothing survives, so everything is reclaimable —
		// exactly DeleteByVersion's behavior.
		if err := s.DeleteByVersionExceptVisibleFrom(ctx, "kb1", 2, 0); err != nil {
			t.Fatalf("DeleteByVersionExceptVisibleFrom(kb1, 2, anchor=0): %v", err)
		}
		if got, err := s.ReadAt(ctx, "kb1", "doc2", 3); err != nil || string(got) != "d2-v1" {
			t.Errorf("doc2 at v3 after anchor=0 delete = (%q, %v), want (\"d2-v1\", nil)", got, err)
		}
	})
}

func mustWrite(t *testing.T, s DocStore, kbID, docID string, versionID int64, content string) {
	t.Helper()
	if err := s.Write(context.Background(), kbID, docID, versionID, []byte(content)); err != nil {
		t.Fatalf("Write(%s,%s,%d): %v", kbID, docID, versionID, err)
	}
}

// Pebble TestSnapshotRangeDeletionStress checks each surviving snapshot
// against an independent expectation after deletions. Here each round drops
// a version while its successor can still depend on values and tombstones.
func testSurvivingSnapshots(t *testing.T, store DocStore) {
	ctx := t.Context()
	const versions = 12
	ids := []string{"d", "d1", "d10", "d2"}
	var snapshots [versions + 1]map[string]string
	snapshots[0] = map[string]string{}
	for v := int64(1); v <= versions; v++ {
		visible := maps.Clone(snapshots[v-1])
		for i, id := range ids {
			switch (v + int64(i)) % 4 {
			case 0:
				if err := store.Write(ctx, "kb", id, v, nil); err != nil {
					t.Fatal(err)
				}
				delete(visible, id)
			case 2:
				visible[id] = fmt.Sprintf("%s-v%d", id, v)
				mustWrite(t, store, "kb", id, v, visible[id])
			}
		}
		snapshots[v] = visible
	}
	for drop := int64(1); drop < versions; drop++ {
		if err := store.DeleteByVersionExceptVisibleFrom(ctx, "kb", drop, drop+1); err != nil {
			t.Fatal(err)
		}
		for v := drop + 1; v <= versions; v++ {
			for _, id := range ids {
				want, exists := snapshots[v][id]
				got, err := store.ReadAt(ctx, "kb", id, v)
				if exists && (err != nil || string(got) != want) || !exists && !errors.Is(err, stratumerrors.ErrVersionNotFound) {
					t.Fatalf("after reclaim v%d, %s at v%d = %q, %v; want %q (visible=%v)", drop, id, v, got, err, want, exists)
				}
			}
		}
	}
}
