package versiondoc

import (
	"context"
	"testing"

	"stratum/testutil"
)

var storeBackends = []struct {
	name string
	open func(*testing.T) VersionDocList
}{
	{"mock", func(*testing.T) VersionDocList { return NewMockVersionDocList() }},
	{"pebble", func(t *testing.T) VersionDocList { return newTestPebbleVersionDocList(t) }},
}

func TestVersionDocList(t *testing.T) {
	for _, backend := range storeBackends {
		t.Run(backend.name, func(t *testing.T) {
			testVersionDocList(t, backend.open)
		})
	}
}

func testVersionDocList(t *testing.T, open func(*testing.T) VersionDocList) {
	ctx := t.Context()

	t.Run("write then read back", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc1")
		got := mustList(t, v, "kb1", 1)
		testutil.EqualStrings(t, got, []string{"doc1"})
	})

	t.Run("version isolation", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc1")
		mustWrite(t, v, "kb1", 2, "doc2")
		got := mustList(t, v, "kb1", 1)
		testutil.EqualStrings(t, got, []string{"doc1"})
	})

	t.Run("full document set for a version", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 2, "doc1")
		mustWrite(t, v, "kb1", 2, "doc2")
		got := mustList(t, v, "kb1", 2)
		testutil.EqualStrings(t, got, []string{"doc1", "doc2"})
	})

	t.Run("DeleteByVersion", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc1")
		if err := v.DeleteByVersion(ctx, "kb1", 1); err != nil {
			t.Fatalf("DeleteByVersion: %v", err)
		}
		got := mustList(t, v, "kb1", 1)
		testutil.EqualStrings(t, got, nil)
	})

	t.Run("DeleteByKB clears all versions", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc1")
		mustWrite(t, v, "kb1", 2, "doc2")
		mustWrite(t, v, "kb1", 3, "doc3")
		if err := v.DeleteByKB(ctx, "kb1"); err != nil {
			t.Fatalf("DeleteByKB: %v", err)
		}
		for _, ver := range []int64{1, 2, 3} {
			got := mustList(t, v, "kb1", ver)
			testutil.EqualStrings(t, got, nil)
		}
	})

	t.Run("idempotent write", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc1")
		mustWrite(t, v, "kb1", 1, "doc1")
		got := mustList(t, v, "kb1", 1)
		testutil.EqualStrings(t, got, []string{"doc1"})
	})

	t.Run("DeleteByKB does not affect other knowledge bases", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc1")
		mustWrite(t, v, "kb2", 1, "doc2")
		if err := v.DeleteByKB(ctx, "kb1"); err != nil {
			t.Fatalf("DeleteByKB: %v", err)
		}
		got := mustList(t, v, "kb2", 1)
		testutil.EqualStrings(t, got, []string{"doc2"})
	})

	t.Run("DeleteByVersion does not affect other versions in same KB", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc1")
		mustWrite(t, v, "kb1", 2, "doc2")
		if err := v.DeleteByVersion(ctx, "kb1", 1); err != nil {
			t.Fatalf("DeleteByVersion: %v", err)
		}
		got := mustList(t, v, "kb1", 2)
		testutil.EqualStrings(t, got, []string{"doc2"})
	})

	t.Run("no boundary collision between similar kbID/docID splits", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "ab", 1, "c")
		mustWrite(t, v, "a", 1, "...") // distinct docID, same version number, different kbID split
		got1 := mustList(t, v, "ab", 1)
		testutil.EqualStrings(t, got1, []string{"c"})
	})

	t.Run("ListDocIDs on nonexistent version returns empty, not error", func(t *testing.T) {
		v := open(t)
		got := mustList(t, v, "kb1", 999)
		if len(got) != 0 {
			t.Fatalf("ListDocIDs on nonexistent version = %v, want empty", got)
		}
	})

	t.Run("version IDs spanning the full int64 range do not collide in ordering", func(t *testing.T) {
		v := open(t)
		mustWrite(t, v, "kb1", 1, "doc-low")
		mustWrite(t, v, "kb1", 1<<32, "doc-mid")
		mustWrite(t, v, "kb1", 1<<62, "doc-high")
		testutil.EqualStrings(t, mustList(t, v, "kb1", 1), []string{"doc-low"})
		testutil.EqualStrings(t, mustList(t, v, "kb1", 1<<32), []string{"doc-mid"})
		testutil.EqualStrings(t, mustList(t, v, "kb1", 1<<62), []string{"doc-high"})
	})
}

func mustWrite(t *testing.T, v VersionDocList, kbID string, versionID int64, docID string) {
	t.Helper()
	if err := v.Write(context.Background(), kbID, versionID, docID); err != nil {
		t.Fatalf("Write(%s,%d,%s): %v", kbID, versionID, docID, err)
	}
}

func mustList(t *testing.T, v VersionDocList, kbID string, versionID int64) []string {
	t.Helper()
	got, err := v.ListDocIDs(context.Background(), kbID, versionID)
	if err != nil {
		t.Fatalf("ListDocIDs(%s,%d): %v", kbID, versionID, err)
	}
	return got
}
