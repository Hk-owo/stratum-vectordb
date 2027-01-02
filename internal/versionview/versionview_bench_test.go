package versionview

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"stratum/internal/chunkdoc"
	"stratum/internal/versiondoc"
)

type seededVersion struct {
	id     int64
	digest string
}

func seedVersionViewFixture(b *testing.B, numVersions, docsPerVersion int) (*Store, string, []seededVersion) {
	b.Helper()
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	cdm := chunkdoc.NewMockChunkDocMapper()
	const kbID = "kb-vv-bench"

	versions := make([]seededVersion, numVersions)
	for v := 0; v < numVersions; v++ {
		vid := int64(v + 1)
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
		versions[v] = seededVersion{
			id:     vid,
			digest: ComputeDocIDSetHash(docs),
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

	// Populate L1 .vview sidecars and L0 cache for all versions using real digests.
	for _, sv := range versions {
		if _, _, err := store.Lookup(ctx, kbID, sv.id, sv.digest); err != nil {
			b.Fatalf("seed Lookup v%d: %v", sv.id, err)
		}
	}

	b.Run("L0_hit_parallel", func(b *testing.B) {
		hot := versions[len(versions)-1]
		if _, src, err := store.Lookup(ctx, kbID, hot.id, hot.digest); err != nil || src != HitL0 {
			b.Fatalf("expected L0 warmup hit for v%d, got src=%v err=%v", hot.id, src, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				v, src, err := store.Lookup(ctx, kbID, hot.id, hot.digest)
				if err != nil || v == nil || src != HitL0 {
					b.Errorf("Lookup(L0): src=%v err=%v", src, err)
					return
				}
			}
		})
	})

	b.Run("L1_eviction_churn_parallel", func(b *testing.B) {
		// 8 versions rotating through MaxEntries=4 forces continuous L0 eviction + L1 .vview reload.
		var seq atomic.Uint64
		var l1Count atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				sv := versions[seq.Add(1)%uint64(len(versions))]
				v, src, err := store.Lookup(ctx, kbID, sv.id, sv.digest)
				if err != nil || v == nil {
					b.Errorf("Lookup(L1 churn v%d): err=%v", sv.id, err)
					return
				}
				if src == HitL1 {
					l1Count.Add(1)
				}
			}
		})
		b.StopTimer()
		if b.N >= 16 && l1Count.Load() == 0 {
			b.Fatalf("expected L1 reloads during eviction churn across %d versions (MaxEntries=4), got 0", len(versions))
		}
	})

	b.Run("L1_hit_only_serial", func(b *testing.B) {
		// MaxEntries=1 alternating between two seeded versions guarantees 100% pure L1 .vview reloads.
		l1Store := NewStore(Config{
			DataDir:        store.dataDir,
			MaxEntries:     1,
			VersionDocList: store.vdl,
			ChunkDocMapper: store.cdm,
		})
		pair := versions[:2]
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sv := pair[i&1]
			v, src, err := l1Store.Lookup(ctx, kbID, sv.id, sv.digest)
			if err != nil || v == nil || src != HitL1 {
				b.Fatalf("Lookup(L1 only v%d): src=%v err=%v", sv.id, src, err)
			}
		}
	})

	b.Run("L2_derive_uncached", func(b *testing.B) {
		target := versions[0]
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, src, err := store.Lookup(ctx, kbID, target.id, "")
			if err != nil || v == nil || src != HitL2 {
				b.Fatalf("Lookup(L2): src=%v err=%v", src, err)
			}
		}
	})
}
