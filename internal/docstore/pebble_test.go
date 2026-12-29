package docstore

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"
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
