package wal

import (
	"context"
	"slices"
	"testing"
)

func TestMockWAL(t *testing.T) {
	ctx := context.Background()

	t.Run("pending version IDs", func(t *testing.T) {
		w := NewMockWAL()
		mustWriteBegin(t, w)
		checkIDs := func(want ...int64) {
			t.Helper()
			if got := w.PendingVersionIDs(); !slices.Equal(got, want) {
				t.Fatalf("pending IDs = %v, want %v", got, want)
			}
		}
		checkIDs()
		mustWriteVersionID(t, w, 5)
		mustWriteVersionID(t, w, 5)
		checkIDs(5)
		if err := w.WriteCommit(ctx, 5); err != nil {
			t.Fatal(err)
		}
		checkIDs()
	})
	t.Run("truncate simulates crash mid-write", func(t *testing.T) {
		w := NewMockWAL()
		mustWriteBegin(t, w)
		mustWriteVersionID(t, w, 7)
		if err := w.WriteCommit(ctx, 7); err != nil {
			t.Fatalf("WriteCommit: %v", err)
		}
		// Simulate a crash that lost the last record (COMMIT) before it
		// hit disk.
		w.Truncate(1)
		pending := w.PendingVersionIDs()
		if len(pending) != 1 || pending[0] != 7 {
			t.Fatalf("after truncating COMMIT, PendingVersionIDs = %v, want [7]", pending)
		}
	})
}

func mustWriteBegin(t *testing.T, w *MockWAL) {
	t.Helper()
	if err := w.WriteBegin(context.Background(), "", 0, nil); err != nil {
		t.Fatalf("WriteBegin: %v", err)
	}
}

func mustWriteVersionID(t *testing.T, w *MockWAL, versionID int64) {
	t.Helper()
	if err := w.WriteVersionID(context.Background(), "", versionID); err != nil {
		t.Fatalf("WriteVersionID(%d): %v", versionID, err)
	}
}
