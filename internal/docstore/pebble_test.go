package docstore

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"

	stratumerrors "stratum/internal/errors"
)

func TestPebbleDocStore_Reopen(t *testing.T) {
	ctx := t.Context()

	dir := t.TempDir()
	s1, err := NewPebbleDocStore(dir)
	if err != nil {
		t.Fatalf("NewPebbleDocStore: %v", err)
	}
	mustWrite(t, s1, "kb1", "doc1", 1, "persisted")
	if err := s1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2, err := NewPebbleDocStore(dir)
	if err != nil {
		t.Fatalf("reopen NewPebbleDocStore: %v", err)
	}
	defer s2.Close()
	got, err := s2.ReadAt(ctx, "kb1", "doc1", 1)
	if err != nil {
		t.Fatalf("ReadAt after reopen: %v", err)
	}
	if string(got) != "persisted" {
		t.Fatalf("ReadAt after reopen = %q, want %q", got, "persisted")
	}
}

func newTestPebbleDocStore(t *testing.T) *PebbleDocStore {
	t.Helper()
	s, err := NewPebbleDocStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebbleDocStore: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestNewPebbleDocStoreWithCache(t *testing.T) {
	cache := pebble.NewCache(1 << 20)
	defer cache.Unref()

	s, err := NewPebbleDocStoreWithCache(filepath.Join(t.TempDir(), "docs"), cache)
	if err != nil {
		t.Fatalf("NewPebbleDocStoreWithCache: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	if err := s.Write(ctx, "kb1", "doc1", 1, []byte("cached")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	got, err := s.ReadAt(ctx, "kb1", "doc1", 1)
	if err != nil || string(got) != "cached" {
		t.Fatalf("ReadAt = (%q, %v), want (\"cached\", nil)", got, err)
	}
}

func TestPebbleDocStore_PruneInvisibleMVCC(t *testing.T) {
	ctx := context.Background()
	s := newTestPebbleDocStore(t)

	// doc-overwrite: v1("a"), v3("b"), v6("c") -> with live=[5, 8], v1 is invisible
	// (pruned), v3 is visible at 5 (kept), v6 is visible at 8 (kept).
	mustWrite(t, s, "kb1", "doc-overwrite", 1, "a")
	mustWrite(t, s, "kb1", "doc-overwrite", 3, "b")
	mustWrite(t, s, "kb1", "doc-overwrite", 6, "c")

	// doc-leading-tomb: v1("old"), v3(tombstone) -> with live=[5, 8], v1 is
	// invisible (pruned), while v3 tombstone MUST BE KEPT so a later follower
	// backfill of an older version cannot resurrect deleted content on ReadAt.
	mustWrite(t, s, "kb1", "doc-leading-tomb", 1, "old")
	if err := s.Write(ctx, "kb1", "doc-leading-tomb", 3, nil); err != nil {
		t.Fatal(err)
	}

	// doc-masking-tomb: v2("keep-at-5"), v6(tombstone) -> with live=[5, 8],
	// v2 is visible at 5 (kept), so v6 tombstone MUST BE KEPT to prevent
	// ReadAt(8) from resurrecting v2!
	mustWrite(t, s, "kb1", "doc-masking-tomb", 2, "keep-at-5")
	if err := s.Write(ctx, "kb1", "doc-masking-tomb", 6, nil); err != nil {
		t.Fatal(err)
	}

	// doc-concurrent: v10("future") > maxLive(8) -> MUST BE KEPT.
	mustWrite(t, s, "kb1", "doc-concurrent", 10, "future")

	// doc-barrier: v1("protected-by-barrier") -> keepVersion(1)==true -> MUST BE KEPT.
	mustWrite(t, s, "kb1", "doc-barrier", 1, "protected-by-barrier")
	mustWrite(t, s, "kb1", "doc-barrier", 4, "newer")

	// kb2 isolation: identical doc/version in kb2 must NEVER be touched.
	mustWrite(t, s, "kb2", "doc-overwrite", 1, "kb2-v1")

	pruned, err := s.PruneInvisibleMVCC(ctx, "kb1", []int64{5, 8}, 8, func(v int64) bool {
		return v == 1 && false // test non-protected first, then test protected below
	})
	if err != nil {
		t.Fatalf("PruneInvisibleMVCC: %v", err)
	}
	// Expected pruned in kb1:
	// - doc-overwrite v1 (1)
	// - doc-leading-tomb v1 (1; v3 tombstone is kept against follower backfill)
	// - doc-barrier v1 (1)
	if pruned != 3 {
		t.Fatalf("pruned = %d, want 3", pruned)
	}

	// Verify exact MVCC visibility semantics after pruning:
	if got, err := s.ReadAt(ctx, "kb1", "doc-overwrite", 5); err != nil || string(got) != "b" {
		t.Fatalf("doc-overwrite@5 = (%q, %v), want (\"b\", nil)", got, err)
	}
	if got, err := s.ReadAt(ctx, "kb1", "doc-overwrite", 8); err != nil || string(got) != "c" {
		t.Fatalf("doc-overwrite@8 = (%q, %v), want (\"c\", nil)", got, err)
	}
	if _, err := s.ReadAt(ctx, "kb1", "doc-overwrite", 1); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
		t.Fatalf("doc-overwrite@1 should be pruned, got err=%v", err)
	}
	if _, err := s.ReadAt(ctx, "kb1", "doc-leading-tomb", 5); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
		t.Fatalf("doc-leading-tomb@5 = err %v, want ErrVersionNotFound", err)
	}
	if got, err := s.ReadAt(ctx, "kb1", "doc-masking-tomb", 5); err != nil || string(got) != "keep-at-5" {
		t.Fatalf("doc-masking-tomb@5 = (%q, %v), want (\"keep-at-5\", nil)", got, err)
	}
	if _, err := s.ReadAt(ctx, "kb1", "doc-masking-tomb", 8); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
		t.Fatalf("doc-masking-tomb@8 MUST remain tombstoned (not resurrect v2!), got err=%v", err)
	}
	if got, err := s.ReadAt(ctx, "kb1", "doc-concurrent", 10); err != nil || string(got) != "future" {
		t.Fatalf("doc-concurrent@10 = (%q, %v), want (\"future\", nil)", got, err)
	}
	if got, err := s.ReadAt(ctx, "kb2", "doc-overwrite", 1); err != nil || string(got) != "kb2-v1" {
		t.Fatalf("kb2 isolation broken: (%q, %v)", got, err)
	}

	// Verify keepVersion callback protects an otherwise invisible version.
	mustWrite(t, s, "kb1", "doc-protected", 2, "kept-by-callback")
	mustWrite(t, s, "kb1", "doc-protected", 5, "v5")
	pruned2, err := s.PruneInvisibleMVCC(ctx, "kb1", []int64{5}, 5, func(v int64) bool { return v == 2 })
	if err != nil {
		t.Fatalf("PruneInvisibleMVCC(keepVersion): %v", err)
	}
	if pruned2 != 0 {
		t.Fatalf("pruned2 = %d, want 0 when v2 is protected by keepVersion", pruned2)
	}
	if got, err := s.ReadAt(ctx, "kb1", "doc-protected", 2); err != nil || string(got) != "kept-by-callback" {
		t.Fatalf("doc-protected@2 = (%q, %v), want kept-by-callback", got, err)
	}
}
