package docstore

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

func BenchmarkPebbleDocStore_WriteAndReadAt(b *testing.B) {
	ctx := context.Background()
	for _, docBytes := range []int{1024, 8192} {
		payload := bytes.Repeat([]byte("a"), docBytes)

		b.Run(fmt.Sprintf("write/bytes=%d", docBytes), func(b *testing.B) {
			ds, err := NewPebbleDocStore(b.TempDir())
			if err != nil {
				b.Fatalf("NewPebbleDocStore: %v", err)
			}
			defer ds.Close()

			b.SetBytes(int64(docBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				docID := fmt.Sprintf("doc-%06d", i%5000)
				ver := int64(i/5000 + 1)
				if err := ds.Write(ctx, "kb-bench", docID, ver, payload); err != nil {
					b.Fatalf("Write: %v", err)
				}
			}
		})

		b.Run(fmt.Sprintf("read_mvcc/bytes=%d", docBytes), func(b *testing.B) {
			ds, err := NewPebbleDocStore(b.TempDir())
			if err != nil {
				b.Fatalf("NewPebbleDocStore: %v", err)
			}
			defer ds.Close()

			// Populate 2,000 docs across 5 MVCC versions (20% rewritten per version).
			const numDocs = 2000
			const numVers = 5
			for v := int64(1); v <= numVers; v++ {
				for d := 0; d < numDocs; d++ {
					if v > 1 && d%5 != int(v%5) {
						continue
					}
					if err := ds.Write(ctx, "kb-bench", fmt.Sprintf("doc-%06d", d), v, payload); err != nil {
						b.Fatalf("seed Write: %v", err)
					}
				}
			}

			b.Run("serial", func(b *testing.B) {
				b.SetBytes(int64(docBytes))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					docID := fmt.Sprintf("doc-%06d", i%numDocs)
					ver := int64(i%numVers + 1)
					got, err := ds.ReadAt(ctx, "kb-bench", docID, ver)
					if err != nil || len(got) != docBytes {
						b.Fatalf("ReadAt(%s, v%d): len=%d err=%v", docID, ver, len(got), err)
					}
				}
			})

			b.Run("parallel", func(b *testing.B) {
				var seq atomic.Uint64
				b.SetBytes(int64(docBytes))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						idx := seq.Add(1)
						docID := fmt.Sprintf("doc-%06d", idx%numDocs)
						ver := int64(idx%numVers + 1)
						got, err := ds.ReadAt(ctx, "kb-bench", docID, ver)
						if err != nil || len(got) != docBytes {
							b.Errorf("ReadAt(%s, v%d): len=%d err=%v", docID, ver, len(got), err)
							return
						}
					}
				})
			})
		})
	}
}
