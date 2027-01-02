package versionview

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"stratum/internal/chunkdoc"
	"stratum/internal/versiondoc"
)

func seedVersionViewFixture(b *testing.B, numVersions, docsPerVersion int) (*Store, string, []int64) {
	b.Helper()
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	cdm := chunkdoc.NewMockChunkDocMapper()
	const kbID = "kb-vv-bench"

	versions := make([]int64, numVersions)
	for v := 0; v < numVersions; v++ {
		vid := int64(v + 1)
		versions[v] = vid
		docs := make([]string, docsPerVersion)
		for d := 0; d < docsPerVersion; d++ {
			docID := fmt.Sprintf("v%d-doc-%05d", v, d)
			docs[d] = docID
			for c := 0; c < 3; c++ {
				chunkID := fmt.Sprintf("v%d-chunk-%05d-%d", v, d, c)
				if err := cdm.Write(ctx, kbID, chunkID, docID); err != nil {
					b.Fatalf("cdm.Write: %v", err)
				}
			}
		}
		if err := vdl.WriteMany(ctx, kbID, vid, docs); err != nil {
			b.Fatalf("vdl.WriteMany: %v", err)
		}
	}

	store := NewStore(Config{
		DataDir:        b.TempDir(),
		MaxEntries:     4,
		VersionDocList: vdl,
		ChunkDocMapper: cdm,
	})
	return store, kbID, versions
}

func BenchmarkVersionView_TiersAndEviction(b *testing.B) {
	ctx := context.Background()
	store, kbID, versions := seedVersionViewFixture(b, 8, 500)

	// Warm v1 into L0 and persist L1 sidecar for all versions.
	for _, vid := range versions {
		if _, err := store.Get(ctx, kbID, vid, ""); err != nil {
			b.Fatalf("seed Get v%d: %v", vid, err)
		}
	}

	b.Run("L0_hit_parallel", func(b *testing.B) {
		hotVer := versions[len(versions)-1]
		if _, err := store.Get(ctx, kbID, hotVer, ""); err != nil {
			b.Fatalf("warm L0: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				v, err := store.Get(ctx, kbID, hotVer, "")
				if err != nil || v == nil {
					b.Errorf("Get(L0): %v", err)
					return
				}
			}
		})
	})

	b.Run("L1_eviction_churn_parallel", func(b *testing.B) {
		// 8 versions rotating through MaxEntries=4 forces continuous L0 eviction + L1 .vview reload.
		var seq atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				vid := versions[seq.Add(1)%uint64(len(versions))]
				v, err := store.Get(ctx, kbID, vid, "")
				if err != nil || v == nil {
					b.Errorf("Get(L1 churn v%d): %v", vid, err)
					return
				}
			}
		})
	})
}
