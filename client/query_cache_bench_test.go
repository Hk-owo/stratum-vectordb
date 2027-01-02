package client

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	pb "stratum/api/proto/stratum"
)

func makeBenchQueryReq(seed int, dim int) *pb.QueryRequest {
	vec := make([]float32, dim)
	for i := range vec {
		vec[i] = float32((seed+i)%97) / 97.0
	}
	v := int64(1)
	return &pb.QueryRequest{
		KnowledgeBaseId: "kb-bench",
		VersionId:       &v,
		Vector:          vec,
		TopK:            10,
	}
}

func BenchmarkQueryCache(b *testing.B) {
	ctx := context.Background()
	resp := &pb.QueryResponse{
		VersionId: 1,
		Results: []*pb.QueryResult{
			{DocId: "doc-1", Content: "sample snippet", Score: 0.95},
			{DocId: "doc-2", Content: "sample snippet 2", Score: 0.91},
		},
	}

	b.Run("NewQueryCacheKey/dim=768", func(b *testing.B) {
		req := makeBenchQueryReq(1, 768)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := NewQueryCacheKey(req, 1)
			if k.Digest() == "" {
				b.Fatal("empty digest")
			}
		}
	})

	b.Run("MemoryQueryCache/hit_parallel", func(b *testing.B) {
		cache := NewMemoryQueryCache(1024)
		keys := make([]QueryCacheKey, 64)
		for i := range keys {
			keys[i] = NewQueryCacheKey(makeBenchQueryReq(i, 768), 1)
			if err := cache.Put(ctx, keys[i], resp); err != nil {
				b.Fatalf("Put: %v", err)
			}
		}
		var seq atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				k := keys[seq.Add(1)%uint64(len(keys))]
				got, hit, err := cache.Get(ctx, k)
				if err != nil || !hit || got == nil {
					b.Errorf("Get: hit=%v err=%v", hit, err)
					return
				}
			}
		})
	})

	b.Run("MemoryQueryCache/eviction_put", func(b *testing.B) {
		cache := NewMemoryQueryCache(64)
		keys := make([]QueryCacheKey, 256)
		for i := range keys {
			keys[i] = NewQueryCacheKey(makeBenchQueryReq(i, 64), int64(i%4+1))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := cache.Put(ctx, keys[i%len(keys)], resp); err != nil {
				b.Fatalf("Put: %v", err)
			}
		}
	})

	b.Run("DiskQueryCache/hit_serial", func(b *testing.B) {
		cache, err := NewDiskQueryCache(b.TempDir(), 256)
		if err != nil {
			b.Fatalf("NewDiskQueryCache: %v", err)
		}
		keys := make([]QueryCacheKey, 32)
		for i := range keys {
			keys[i] = NewQueryCacheKey(makeBenchQueryReq(i, 768), 1)
			if err := cache.Put(ctx, keys[i], resp); err != nil {
				b.Fatalf("Put %d: %v", i, err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := keys[i%len(keys)]
			got, hit, err := cache.Get(ctx, k)
			if err != nil || !hit || got == nil {
				b.Fatalf("DiskQueryCache.Get(%s): hit=%v err=%v", fmt.Sprint(i), hit, err)
			}
		}
	})
}
