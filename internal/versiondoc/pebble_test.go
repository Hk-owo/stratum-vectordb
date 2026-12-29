package versiondoc

import (
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"

	"stratum/testutil"
)

func TestPebbleVersionDocList_Reopen(t *testing.T) {

	dir := t.TempDir()
	v1, err := NewPebbleVersionDocList(dir)
	if err != nil {
		t.Fatalf("NewPebbleVersionDocList: %v", err)
	}
	mustWrite(t, v1, "kb1", 1, "doc1")
	if err := v1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	v2, err := NewPebbleVersionDocList(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer v2.Close()
	got := mustList(t, v2, "kb1", 1)
	testutil.EqualStrings(t, got, []string{"doc1"})
}

func newTestPebbleVersionDocList(t *testing.T) *PebbleVersionDocList {
	t.Helper()
	v, err := NewPebbleVersionDocList(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebbleVersionDocList: %v", err)
	}
	t.Cleanup(func() { v.Close() })
	return v
}

func TestNewPebbleVersionDocListWithCache(t *testing.T) {
	cache := pebble.NewCache(1 << 20)
	defer cache.Unref()

	v, err := NewPebbleVersionDocListWithCache(filepath.Join(t.TempDir(), "versiondoc"), cache)
	if err != nil {
		t.Fatalf("NewPebbleVersionDocListWithCache: %v", err)
	}
	defer v.Close()

	mustWrite(t, v, "kb1", 1, "doc1")
	testutil.EqualStrings(t, mustList(t, v, "kb1", 1), []string{"doc1"})
}
