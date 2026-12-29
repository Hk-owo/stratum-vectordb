package index

import (
	"context"
	"fmt"
	"testing"
	"time"

	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/types"
)

// sidecarWithCodebookBaseline 造一个形态正确的 sidecar ——
// magic / dim / metric / crc / shape / baseline / ids。这些用例只关心 baseline 行。
func sidecarWithCodebookBaseline(trainedNtotal, appends int64) string {
	return fmt.Sprintf("stratum-index-1\n2\n0\n1\ngraph_free 0\ntrained %d %d\n",
		trainedNtotal, appends)
}

// fourChunkDocSource：v1 有 chunk-a；v2 有 chunk-a 加三个新 chunk ⇒ v2 共 4 个
// 向量、其中 1 个继承自父版本。
func fourChunkDocSource() *docSource {
	ds := newDocSource()
	ds.addDoc(1, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-b", []string{"chunk-b"}, map[string][]float32{"chunk-b": {0.5, 0.5}})
	ds.addDoc(2, "doc-c", []string{"chunk-c"}, map[string][]float32{"chunk-c": {0.5, 0.5}})
	ds.addDoc(2, "doc-d", []string{"chunk-d"}, map[string][]float32{"chunk-d": {0.5, 0.5}})
	return ds
}

// installParentArtifact 把 v1 的产物与 sidecar 放到磁盘上（mock 的 Save 不碰盘），
// 然后触发 v2 的构建。
func installParentArtifact(t *testing.T, im *IndexManagerImpl, parentSidecar string) {
	t.Helper()
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	writeFile(t, im.indexPath("kb-1", 1), "base-index")
	writeFile(t, im.sidecarPath("kb-1", 1), parentSidecar)
	if err := im.TriggerBuild(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuild v2: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 2)
}

func codebookRefreshManager(
	t *testing.T, ds *docSource, quantizer string, vc *mockVectorIndexClient,
	maxDrift float64, maxAppends, minBaseline int64,
) *IndexManagerImpl {
	t.Helper()
	opts := []IndexManagerOption{
		WithVersionParentGetter(func(_ context.Context, _ string, versionID int64) (int64, error) {
			if versionID == 2 {
				return 1, nil
			}
			return 0, nil
		}),
	}
	if quantizer != "" {
		opts = append(opts, WithKBMetaGetter(func(_ context.Context, _ string) (types.KnowledgeBaseMeta, error) {
			return types.KnowledgeBaseMeta{QuantizerType: quantizer}, nil
		}))
	}
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:                4,
		LoadWaitTimeout:            5 * time.Second,
		IndexDataDir:               t.TempDir(),
		MaxCodebookDriftRatio:      maxDrift,
		MaxCodebookAppends:         maxAppends,
		MinCodebookBaselineVectors: minBaseline,
	}, opts...)
	return im
}

// v2 has four vectors. The baseline and thresholds determine whether
// the child reuses the parent or trains a new codebook.
func TestIndexManager_CodebookRefresh(t *testing.T) {
	const missing = "stratum-index-1\n2\n0\n1\ngraph_free 0\n"
	baseline := sidecarWithCodebookBaseline
	for _, tc := range []struct {
		name, quantizer, sidecar string
		drift                    float64
		maxAppends, minBaseline  int64
		reuse                    bool
	}{
		{"over_threshold", "SQ8", baseline(3, 0), 0, 0, 2, false},
		{"fresh", "SQ8", baseline(4, 0), 0, 0, 0, true},
		{"append_limit", "SQ8", baseline(4, 3), 0, 3, 0, false},
		{"before_append_limit", "SQ8", baseline(4, 2), 0, 3, 0, true},
		{"missing", "SQ8", missing, 0, 0, 0, false},
		{"malformed", "SQ8", missing + "trained not-a-number x\n", 0, 0, 0, false},
		{"training_free", "SQ_FP16", baseline(1, 0), 0, 0, 0, true},
		{"full_precision", "", baseline(1, 0), 0, 0, 0, true},
		{"below_minimum", "SQ8", baseline(3, 0), 0, 0, 0, true},
		{"disabled", "SQ8", baseline(1, 0), -1, 0, -1, true},
		{"exactly_doubled", "SQ8", baseline(2, 0), 1, 0, -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vc := newMockVectorIndexClient()
			im := codebookRefreshManager(t, fourChunkDocSource(), tc.quantizer, vc, tc.drift, tc.maxAppends, tc.minBaseline)
			installParentArtifact(t, im, tc.sidecar)
			builds, loads := 2, 0
			if tc.reuse {
				builds, loads = 1, 1
			}
			vc.mu.Lock()
			defer vc.mu.Unlock()
			if vc.buildCalls != builds || vc.loadForAppendCalls != loads {
				t.Fatalf("Build/LoadForAppend calls = %d/%d, want %d/%d", vc.buildCalls, vc.loadForAppendCalls, builds, loads)
			}
		})
	}
}

// 父产物不在本节点 ⇒ 这**不是**"基线丢失"。多节点下某台节点从没构建过父版本是常态，
// appendBase 本来就会因此放弃复用；这里必须返回 false，把归因留给 appendBase 的日志
// （报 baseline unknown 会让人去找一个根本不存在的损坏产物）。
func TestIndexManager_CodebookRefreshSkipsWhenParentArtifactIsAbsent(t *testing.T) {
	vc := newMockVectorIndexClient()
	im := codebookRefreshManager(t, fourChunkDocSource(), "SQ8", vc, 0, 0, 0)
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v1: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	// 刻意不写 im.indexPath("kb-1", 1)：父产物不在本节点。

	needed, reason, _ := im.codebookRefreshNeeded(context.Background(), "kb-1", 2,
		vecstorepb.QuantizerTypeProto_QUANTIZER_SQ8, 0, 4)
	if needed {
		t.Fatalf("codebookRefreshNeeded = true (reason %q), want false: an absent parent artifact is not a lost baseline", reason)
	}
}
