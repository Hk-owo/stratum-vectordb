package chunkdoc

import (
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"

	"stratum/testutil"
)

func TestPebbleChunkDocMapper_Reopen(t *testing.T) {
	ctx := t.Context()

	dir := t.TempDir()
	m1, err := NewPebbleChunkDocMapper(dir)
	if err != nil {
		t.Fatalf("NewPebbleChunkDocMapper: %v", err)
	}
	mustWrite(t, m1, "kb1", "chunk1", "doc1")
	if err := m1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	m2, err := NewPebbleChunkDocMapper(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer m2.Close()
	got := mustListDocIDs(t, m2, "kb1", "chunk1")
	testutil.EqualStrings(t, got, []string{"doc1"})
	rev, err := m2.ListChunkIDsByDocs(ctx, "kb1", []string{"doc1"})
	if err != nil {
		t.Fatalf("ListChunkIDsByDocs after reopen: %v", err)
	}
	testutil.EqualStrings(t, rev, []string{"chunk1"})
}

func newTestPebbleChunkDocMapper(t *testing.T) *PebbleChunkDocMapper {
	t.Helper()
	m, err := NewPebbleChunkDocMapper(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebbleChunkDocMapper: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

func TestNewPebbleChunkDocMapperWithCache(t *testing.T) {
	cache := pebble.NewCache(1 << 20)
	defer cache.Unref()

	m, err := NewPebbleChunkDocMapperWithCache(filepath.Join(t.TempDir(), "chunkdoc"), cache)
	if err != nil {
		t.Fatalf("NewPebbleChunkDocMapperWithCache: %v", err)
	}
	defer m.Close()

	mustWrite(t, m, "kb1", "c1", "doc1")
	testutil.EqualStrings(t, mustListDocIDs(t, m, "kb1", "c1"), []string{"doc1"})
}
