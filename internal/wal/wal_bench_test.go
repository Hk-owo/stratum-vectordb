package wal

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"stratum/internal/types"
)

func BenchmarkFileWAL_GroupCommit(b *testing.B) {
	ctx := context.Background()
	payload := strings.Repeat("stratum-wal-payload-", 64) // ~1.2 KB per change
	changes := []types.DocChange{
		{Op: types.ChangeOpAdd, DocID: "doc-1", Content: payload},
		{Op: types.ChangeOpAdd, DocID: "doc-2", Content: payload},
	}

	b.Run("serial", func(b *testing.B) {
		w, err := NewFileWAL(filepath.Join(b.TempDir(), "bench.wal"))
		if err != nil {
			b.Fatalf("NewFileWAL: %v", err)
		}
		defer w.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vid := int64(i + 1)
			kbID := fmt.Sprintf("kb-%d", i%8)
			if err := w.WriteBegin(ctx, kbID, vid-1, changes); err != nil {
				b.Fatalf("WriteBegin: %v", err)
			}
			if err := w.WriteVersionID(ctx, kbID, vid); err != nil {
				b.Fatalf("WriteVersionID: %v", err)
			}
			if err := w.WriteCommit(ctx, vid); err != nil {
				b.Fatalf("WriteCommit: %v", err)
			}
		}
	})

	b.Run("parallel", func(b *testing.B) {
		w, err := NewFileWAL(filepath.Join(b.TempDir(), "bench-par.wal"))
		if err != nil {
			b.Fatalf("NewFileWAL: %v", err)
		}
		defer w.Close()

		var seq atomic.Int64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				vid := seq.Add(1)
				kbID := fmt.Sprintf("kb-%d", vid%16)
				if err := w.WriteBegin(ctx, kbID, vid-1, changes); err != nil {
					b.Errorf("WriteBegin: %v", err)
					return
				}
				if err := w.WriteVersionID(ctx, kbID, vid); err != nil {
					b.Errorf("WriteVersionID: %v", err)
					return
				}
				if err := w.WriteCommit(ctx, vid); err != nil {
					b.Errorf("WriteCommit: %v", err)
					return
				}
			}
		})
	})
}

func BenchmarkFileWAL_Recover(b *testing.B) {
	ctx := context.Background()
	walPath := filepath.Join(b.TempDir(), "recover.wal")
	w, err := NewFileWAL(walPath)
	if err != nil {
		b.Fatalf("NewFileWAL: %v", err)
	}
	payload := strings.Repeat("x", 1024)
	changes := []types.DocChange{{Op: types.ChangeOpAdd, DocID: "doc-1", Content: payload}}
	const records = 500
	for i := 1; i <= records; i++ {
		kbID := fmt.Sprintf("kb-%d", i%8)
		if err := w.WriteBegin(ctx, kbID, int64(i-1), changes); err != nil {
			b.Fatalf("WriteBegin: %v", err)
		}
		if err := w.WriteVersionID(ctx, kbID, int64(i)); err != nil {
			b.Fatalf("WriteVersionID: %v", err)
		}
		if err := w.WriteCommit(ctx, int64(i)); err != nil {
			b.Fatalf("WriteCommit: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatalf("Close: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rw, err := NewFileWAL(walPath)
		if err != nil {
			b.Fatalf("reopen NewFileWAL: %v", err)
		}
		if _, err := rw.Recover(ctx); err != nil {
			_ = rw.Close()
			b.Fatalf("Recover: %v", err)
		}
		_ = rw.Close()
	}
}
