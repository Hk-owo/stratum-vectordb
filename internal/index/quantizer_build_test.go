package index

// quantizer_build_test.go — verifies that async builds forward the
// KB-level quantizer configuration (read via SetKBMetaGetter) in the
// vecstore Build RPC (docs/参考/历史/Stratum_设计文档v12.md 2.4 "透传路径").

import (
	"context"
	"testing"
	"time"

	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/types"
)

func TestBuildForwardsKBQuantizerConfig(t *testing.T) {
	im := newIndexManagerWithData(t, WithKBMetaGetter(func(_ context.Context, kbID string) (types.KnowledgeBaseMeta, error) {
		return types.KnowledgeBaseMeta{KBID: kbID, QuantizerType: "SQ8"}, nil
	}))

	if _, err := im.buildWithRetry("kb-quant", 1, false); err != nil {
		t.Fatalf("buildWithRetry: %v", err)
	}
	vc := im.vectorIndexClient.(*mockVectorIndexClient)
	if vc.buildCalls != 1 {
		t.Fatalf("buildCalls = %d, want 1", vc.buildCalls)
	}
	if vc.lastBuildQuantizer != vecstorepb.QuantizerTypeProto_QUANTIZER_SQ8 {
		t.Errorf("Build quantizer = %v, want QUANTIZER_SQ8", vc.lastBuildQuantizer)
	}
}

func TestBuildDefaultsToFP16WithoutKBMeta(t *testing.T) {
	im := newIndexManagerWithData(t)
	// No SetKBMetaGetter and no meta registered: FP16 default.
	if _, err := im.buildWithRetry("kb-plain", 1, false); err != nil {
		t.Fatalf("buildWithRetry: %v", err)
	}
	vc := im.vectorIndexClient.(*mockVectorIndexClient)
	if vc.buildCalls != 1 || vc.lastBuildQuantizer != vecstorepb.QuantizerTypeProto_QUANTIZER_FP16 {
		t.Errorf("Build quantizer = %v, want QUANTIZER_FP16 (default)", vc.lastBuildQuantizer)
	}
}

// newIndexManagerWithData returns an IndexManager whose build data flow
// yields exactly one chunk ("c1", 4 dims), so a single Build RPC fires.
func newIndexManagerWithData(t *testing.T, opts ...IndexManagerOption) *IndexManagerImpl {
	t.Helper()
	baseOpts := []IndexManagerOption{
		WithBuildDataSources(BuildDataSources{
			ListDocIDs:         func(_ context.Context, _ string, _ int64) ([]string, error) { return []string{"d1"}, nil },
			ListChunkIDsByDocs: func(_ context.Context, _ string, _ []string) ([]string, error) { return []string{"c1"}, nil },
			ReadChunkVector:    func(_ context.Context, _, _ string) ([]float32, error) { return []float32{1, 1, 1, 1}, nil },
		}),
	}
	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
	}, append(baseOpts, opts...)...)
	im.vectorIndexClient = newMockVectorIndexClient()
	return im
}

// The .index.mem sidecar and LRU must use the resident estimate for both encodings.
func TestBuildAccountingUsesResidentEstimate(t *testing.T) {
	for _, q := range []string{"FP16", "SQ8"} {
		t.Run(q, func(t *testing.T) {
			im := newIndexManagerWithData(t, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
				return types.KnowledgeBaseMeta{QuantizerType: q}, nil
			}))
			defer im.Close()
			vc := im.vectorIndexClient.(*mockVectorIndexClient)
			vc.memToReport = 50000
			size, err := im.buildWithRetry("kb", 1, false)
			if err != nil {
				t.Fatal(err)
			}
			if size != vc.memToReport {
				t.Fatalf("accounted size = %d, want %d", size, vc.memToReport)
			}
		})
	}
}

func TestRejectUnknownIndexEncoding(t *testing.T) {
	if _, err := quantizerForKB(types.KnowledgeBaseMeta{QuantizerType: "INVALID"}); err == nil {
		t.Fatal("unrecognized encoding accepted")
	}
}
