package splitter

import (
	"fmt"
	"strings"
	"testing"

	"stratum/internal/types"
)

func makeBenchDocument(sizeBytes int) string {
	const paragraph = "Stratum 分布式向量知识库采用内容定义切块（CDC）与 MVCC 版本链，" +
		"保证跨版本文档修改时未变动分块的 ChunkID 稳定复用，减少重复向量化与存储放大。" +
		"Consistent hashing over rolling fingerprints locates natural chunk boundaries.\n"
	var sb strings.Builder
	sb.Grow(sizeBytes + len(paragraph))
	for i := 0; sb.Len() < sizeBytes; i++ {
		sb.WriteString(paragraph)
		if i%4 == 0 {
			sb.WriteString(fmt.Sprintf("[section-%04d] ", i))
		}
	}
	return sb.String()[:sizeBytes]
}

func BenchmarkSplitter(b *testing.B) {
	s := NewDefault()
	modes := []struct {
		name string
		mode types.ChunkMode
	}{
		{"CDC", types.ChunkModeCDC},
		{"SlidingWindow", types.ChunkModeWindow},
	}
	sizes := []int{1 << 10, 8 << 10, 64 << 10}

	for _, m := range modes {
		for _, sz := range sizes {
			doc := makeBenchDocument(sz)
			params := types.ChunkParams{
				Mode:        m.mode,
				WindowSize:  512,
				OverlapSize: 64,
			}
			b.Run(fmt.Sprintf("%s/size=%dKB/serial", m.name, sz>>10), func(b *testing.B) {
				b.SetBytes(int64(len(doc)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					chunks := s.Split(doc, params, "embed-bench-v1")
					if len(chunks) == 0 {
						b.Fatal("expected non-empty chunks")
					}
				}
			})
			b.Run(fmt.Sprintf("%s/size=%dKB/parallel", m.name, sz>>10), func(b *testing.B) {
				b.SetBytes(int64(len(doc)))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						chunks := s.Split(doc, params, "embed-bench-v1")
						if len(chunks) == 0 {
							b.Fatal("expected non-empty chunks")
						}
					}
				})
			})
		}
	}
}
