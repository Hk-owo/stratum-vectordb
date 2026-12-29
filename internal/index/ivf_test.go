package index

import (
	"context"
	"testing"

	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/types"
)

func TestIVFPolicyAndSidecar(t *testing.T) {
	dir := t.TempDir()
	im := newGCCollectManager(t, IndexManagerConfig{IndexDataDir: dir, IVFThresholdChunks: 10000, FlatThresholdChunks: 100}, WithVersionParentGetter(func(context.Context, string, int64) (int64, error) { return 1, nil }))
	defer im.Close()
	ctx := context.Background()
	for _, tc := range []struct {
		policy string
		n      int
		cold   bool
		want   indexShape
	}{
		{"AUTO", 100, false, shapeFlat}, {"", 101, false, shapeHNSW}, {"AUTO", 9999, false, shapeHNSW}, {"AUTO", 10000, false, shapeIVF}, {"AUTO", 10000, true, shapeFlat},
		{"IVF", 9000, true, shapeIVF}, {"HNSW", 10000, true, shapeHNSW}, {"FLAT", 10000, false, shapeFlat},
	} {
		if got := im.chooseShape(ctx, "kb", 2, tc.policy, tc.n, tc.cold); got != tc.want {
			t.Errorf("%+v got %d", tc, got)
		}
	}
	for line, want := range map[string]indexShape{"graph_free 0": shapeHNSW, "graph_free 1": shapeFlat, "shape ivf_hnsw": shapeIVF} {
		gcArtifact(t, dir, "kb", 1, append(gcHeader(), line, "trained 10000 1"), []string{gcChunkID(1)})
		if im.artifactShape("kb", 1) != want || looksLikeChunkID(line) {
			t.Fatal(line)
		}
		if (im.chooseShape(ctx, "kb", 2, "AUTO", 8000, false) == shapeIVF) != (want == shapeIVF) {
			t.Fatal("hold only an IVF parent")
		}
		if im.chooseShape(ctx, "kb", 2, "AUTO", 7999, false) != shapeHNSW {
			t.Fatal("below hysteresis band")
		}
	}
	gcArtifact(t, dir, "kb", 1, append(gcHeader(), "shape ivf_hnsw", "trained 10000 1"), nil)
	needed, _, _ := im.codebookRefreshNeeded(ctx, "kb", 2, vecstorepb.QuantizerTypeProto_QUANTIZER_OFF, 0, 13000)
	if !needed {
		t.Fatal("IVF-Flat centroids must retrain even with quantization off")
	}
	im.cfg.IVFThresholdChunks = 0
	if im.chooseShape(ctx, "kb", 2, "AUTO", 20000, false) != shapeHNSW {
		t.Fatal("disabled IVF")
	}
}

func TestIVFBuildRPC(t *testing.T) {
	im := newIndexManagerWithData(t, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
		return types.KnowledgeBaseMeta{IndexType: "IVF", QuantizerType: "SQ8", Similarity: "EUCLIDEAN"}, nil
	}))
	defer im.Close()
	im.listChunkIDsByDocs = func(context.Context, string, []string) ([]string, error) {
		ids := make([]string, 2496)
		for i := range ids {
			ids[i] = gcChunkID(i)
		}
		return ids, nil
	}
	im.cfg.IVFLists = 64
	im.cfg.IVFProbes = 9
	vc := im.vectorIndexClient.(*mockVectorIndexClient)
	vc.sealedBytes = 54321
	size, err := im.buildWithRetry("kb", 1, true)
	if err != nil {
		t.Fatal(err)
	}
	r := vc.lastBuildRequest
	if !r.GetIvfHnsw() || r.GetNlist() != 64 || r.GetNprobe() != 9 || r.GetExpectedTotal() != 2496 || r.GetMetric() != vecstorepb.MetricTypeProto_EUCLIDEAN || r.GetQuantizer() != vecstorepb.QuantizerTypeProto_QUANTIZER_SQ8 || size != 54321 {
		t.Fatalf("build %v size %d", r, size)
	}
}

func TestIVFGCUsesInPlaceRemoval(t *testing.T) {
	dir := t.TempDir()
	ids := []string{gcChunkID(1), gcChunkID(2), gcChunkID(3)}
	gcArtifact(t, dir, "kb", 1, append(gcHeader(), "shape ivf_hnsw", "trained 3 0"), ids)
	im := newGCManager(t, dir, map[int64][]string{1: ids[:2]}, map[string]int64{"kb": 1}, WithGCReplicaCounter(&gcCountingCounter{others: 3}, 11))
	defer im.Close()
	im.cfg.GCEnabled = true
	vc := newMockVectorIndexClient()
	im.vectorIndexClient = vc
	vc.sealedBytes = 123
	ctx := context.Background()
	im.collectCandidates(ctx, im.scanGCCandidates(ctx))
	if vc.loadForAppendCalls != 1 || vc.removeChunksCalls != 1 || vc.buildCalls != 0 || len(vc.removedChunkIDs) != 1 || vc.removedChunkIDs[0] != ids[2] || im.inMaintenance(indexKey{"kb", 1}) || im.readSizeSidecar("kb", 1) != 123 {
		t.Fatalf("load %d remove %v build %d", vc.loadForAppendCalls, vc.removedChunkIDs, vc.buildCalls)
	}
}

func TestIVFDeletionOnlyAndShapeBoundary(t *testing.T) {
	for _, parent := range []string{"shape ivf_hnsw", "graph_free 0", "graph_free 1"} {
		t.Run(parent, func(t *testing.T) {
			ds := newDocSource()
			ids := make([]string, 41)
			vecs := make(map[string][]float32)
			for i := range ids {
				ids[i] = gcChunkID(i)
				vecs[ids[i]] = []float32{float32(i), 1}
			}
			ds.addDoc(1, "before", ids, vecs)
			ds.addDoc(2, "after", ids[1:], nil)
			vc, im := appendTestCase(t, ds)
			defer im.Close()
			im.cfg.IVFLists = 1
			im.kbMetaGetter = func(context.Context, string) (types.KnowledgeBaseMeta, error) {
				return types.KnowledgeBaseMeta{IndexType: "IVF"}, nil
			}
			gcArtifact(t, im.cfg.IndexDataDir, "kb-1", 1, append(gcHeader(), parent, "trained 41 0"), ids)
			vc.loadForAppendBaseNtotal = 41
			if _, err := im.buildWithRetry("kb-1", 2, false); err != nil {
				t.Fatal(err)
			}
			if parent == "shape ivf_hnsw" {
				if vc.loadForAppendCalls != 1 || vc.buildCalls != 0 || vc.addChunksCalls != 0 || len(vc.removedChunkIDs) != 1 || vc.removedChunkIDs[0] != ids[0] {
					t.Fatalf("unexpected deletion-only build: load=%d build=%d add=%d removed=%v", vc.loadForAppendCalls, vc.buildCalls, vc.addChunksCalls, vc.removedChunkIDs)
				}
			} else if vc.loadForAppendCalls != 0 || vc.buildCalls != 1 || !vc.lastBuildRequest.GetIvfHnsw() {
				t.Fatal("shape change must train a fresh IVF")
			}
		})
	}
}

func TestRefreshRequiresTrainingSamples(t *testing.T) {
	im := newGCCollectManager(t, IndexManagerConfig{IndexDataDir: t.TempDir(), IVFLists: 1}, WithVersionParentGetter(func(context.Context, string, int64) (int64, error) { return 1, nil }))
	defer im.Close()
	for _, tc := range []struct {
		shape string
		q     vecstorepb.QuantizerTypeProto
		bits  int32
		floor int
	}{
		{"shape ivf_hnsw", vecstorepb.QuantizerTypeProto_QUANTIZER_OFF, 6, 39},
		{"shape ivf_hnsw", vecstorepb.QuantizerTypeProto_QUANTIZER_PQ, 6, 64},
		{"graph_free 1", vecstorepb.QuantizerTypeProto_QUANTIZER_PQ_FLAT, 6, 64},
		{"graph_free 1", vecstorepb.QuantizerTypeProto_QUANTIZER_PQ_FLAT, 0, 256},
	} {
		for _, baseline := range []string{"trained 0 0", "trained 5000 999", "trained 5000 0"} {
			gcArtifact(t, im.cfg.IndexDataDir, "kb", 1, append(gcHeader(), tc.shape, baseline), nil)
			for _, n := range []int{tc.floor - 1, tc.floor} {
				needed, _, _ := im.codebookRefreshNeeded(context.Background(), "kb", 2, tc.q, tc.bits, n)
				want := n == tc.floor && (baseline != "trained 5000 0" || tc.shape == "shape ivf_hnsw")
				if needed != want {
					t.Errorf("%v %s n=%d refresh=%v", tc, baseline, n, needed)
				}
			}
		}
	}
}

func TestIVFIndependentSmallRebuild(t *testing.T) {
	im := newIndexManagerWithData(t, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
		return types.KnowledgeBaseMeta{IndexType: "IVF", QuantizerType: "PQ", QuantizerPQNBits: 8, QuantizerPQM: 1}, nil
	}))
	defer im.Close()
	if _, err := im.buildWithRetry("kb", 2, false); err != nil {
		t.Fatal(err)
	}
	r := im.vectorIndexClient.(*mockVectorIndexClient).lastBuildRequest
	if r.GetIvfHnsw() || r.GetQuantizer() != vecstorepb.QuantizerTypeProto_QUANTIZER_OFF_FLAT {
		t.Fatalf("expected exact FLAT fallback: %v", r)
	}
}

func TestAutoPQFlatFallbackReshape(t *testing.T) {
	dir := t.TempDir()
	im := newGCCollectManager(t, IndexManagerConfig{IndexDataDir: dir, IVFThresholdChunks: 10000, IVFLists: 64}, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
		return types.KnowledgeBaseMeta{IndexType: "AUTO", QuantizerType: "PQ", QuantizerPQNBits: 14}, nil
	}))
	defer im.Close()
	ids := make([]string, 1<<14)
	for i := range ids {
		ids[i] = gcChunkID(i)
	}
	for _, n := range []int{10000, 16383, 16384} {
		gcArtifact(t, dir, "kb", 1, append(gcHeader(), "graph_free 1"), ids[:n])
		if got := im.canReshape(context.Background(), indexKey{"kb", 1}); got != (n >= 1<<14) {
			t.Fatalf("n=%d canReshape=%v", n, got)
		}
	}
}
