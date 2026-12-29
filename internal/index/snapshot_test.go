package index

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	vecstorepb "stratum/api/proto/vecstore"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/types"
)

type rewriteFaults struct {
	*mockVectorIndexClient
	fail           string
	cancel         context.CancelFunc
	duringRecovery func()
	reloads        int
	expected       *vecstorepb.MetricTypeProto
}

func (v *rewriteFaults) LoadForAppend(ctx context.Context, in *vecstorepb.LoadIndexForAppendRequest, opts ...grpc.CallOption) (*vecstorepb.LoadIndexForAppendResponse, error) {
	v.expected = in.ExpectedMetric
	return v.mockVectorIndexClient.LoadForAppend(ctx, in, opts...)
}

func (v *rewriteFaults) RemoveChunks(ctx context.Context, in *vecstorepb.RemoveChunksRequest, opts ...grpc.CallOption) (*vecstorepb.RemoveChunksResponse, error) {
	if v.fail == "second batch" && v.removeChunksCalls == 1 {
		v.cancel()
		return nil, ctx.Err()
	}
	return v.mockVectorIndexClient.RemoveChunks(ctx, in, opts...)
}

func (v *rewriteFaults) Save(ctx context.Context, in *vecstorepb.SaveIndexRequest, opts ...grpc.CallOption) (*vecstorepb.SaveIndexResponse, error) {
	if v.fail == "save" || v.fail == "reload" {
		return nil, errors.New("injected write failure")
	}
	return v.mockVectorIndexClient.Save(ctx, in, opts...)
}

func (v *rewriteFaults) AddChunks(ctx context.Context, in *vecstorepb.AddChunksRequest, opts ...grpc.CallOption) (*vecstorepb.AddChunksResponse, error) {
	if v.fail == "add" {
		return nil, errors.New("injected add failure")
	}
	return v.mockVectorIndexClient.AddChunks(ctx, in, opts...)
}

func (v *rewriteFaults) Load(ctx context.Context, in *vecstorepb.LoadIndexRequest, _ ...grpc.CallOption) (*vecstorepb.LoadIndexResponse, error) {
	v.reloads++
	if v.duringRecovery != nil {
		v.duringRecovery()
	}
	if ctx.Err() != nil || v.fail == "reload" || in.ExpectedMetric == nil || in.GetExpectedMetric() != vecstorepb.MetricTypeProto_EUCLIDEAN {
		return nil, errors.New("cannot restore")
	}
	v.built[indexKey{in.KbId, in.VersionId}] = []types.SearchResult{{ChunkID: "survivor", Score: -2}}
	return &vecstorepb.LoadIndexResponse{MemBytes: 80}, nil
}

func legacyL2(context.Context, string) (types.KnowledgeBaseMeta, error) {
	return types.KnowledgeBaseMeta{Similarity: "SIMILARITY_EUCLIDEAN"}, nil
}

func TestIVFCollectionRollback(t *testing.T) {
	for _, fail := range []string{"second batch", "save", "reload"} {
		t.Run(fail, func(t *testing.T) {
			im := newIndexManagerWithData(t, WithKBMetaGetter(legacyL2))
			defer im.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			key := indexKey{"kb", 1}
			im.loaded[key] = &loadedIndex{}
			im.loadedBytes = 100
			im.sizeByKey[key] = 100
			gcArtifact(t, im.cfg.IndexDataDir, "kb", 1, []string{sidecarMagic, "4", "1", fmt.Sprint(crc32.Checksum([]byte("index"), sidecarCastagnoliTable)), "shape ivf_hnsw"}, []string{gcChunkID(1)})
			v := &rewriteFaults{mockVectorIndexClient: newMockVectorIndexClient(), fail: fail, cancel: cancel}
			im.vectorIndexClient = v
			v.duringRecovery = func() {
				if !im.inMaintenance(key) {
					t.Error("maintenance cleared before reload")
				}
				if !errors.Is(im.TriggerBuild(context.Background(), "kb", 1), stratumerrors.ErrIndexMaintenance) {
					t.Error("allowed concurrent build")
				}
			}
			dead := []string{gcChunkID(2)}
			if fail == "second batch" {
				dead = make([]string, maxBuildMessageBytes/66+1)
				for i := range dead {
					dead[i] = gcChunkID(i + 2)
				}
			}
			if err := im.collectRemovable(ctx, "kb", 1, dead); err == nil {
				t.Fatal("expected failure")
			}
			if v.dropCalls != 1 || v.reloads != 1 || im.inMaintenance(key) || v.expected == nil || *v.expected != vecstorepb.MetricTypeProto_EUCLIDEAN {
				t.Fatalf("invalid rollback: drops %d reloads %d", v.dropCalls, v.reloads)
			}
			if fail == "reload" {
				if im.IsLoaded("kb", 1) || im.loadedBytes != 0 {
					t.Fatal("stale LRU entry after reload failure")
				}
			} else if !im.IsLoaded("kb", 1) || im.loadedBytes != 80 {
				t.Fatal("restored snapshot not accounted")
			}
			v.fail = ""
			v.duringRecovery = nil
			results, err := im.Search(context.Background(), "kb", 1, []float32{1, 0}, 1)
			if err != nil || len(results) != 1 || results[0].ChunkID != "survivor" {
				t.Fatalf("query after rollback: %v %v", results, err)
			}
			if err := im.collectRemovable(context.Background(), "kb", 1, dead[:1]); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBuildFailureDropsUnsealedIndex(t *testing.T) {
	for _, fail := range []string{"build", "add", "save"} {
		t.Run(fail, func(t *testing.T) {
			im := newIndexManagerWithData(t, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
				return types.KnowledgeBaseMeta{IndexType: "IVF"}, nil
			}))
			defer im.Close()
			im.cfg.IVFLists = 1
			im.listChunkIDsByDocs = func(context.Context, string, []string) ([]string, error) {
				ids := make([]string, 40)
				for i := range ids {
					ids[i] = gcChunkID(i)
				}
				return ids, nil
			}
			vec := make([]float32, 16384)
			im.readChunkVector = func(context.Context, string, string) ([]float32, error) { return vec, nil }
			v := &rewriteFaults{mockVectorIndexClient: newMockVectorIndexClient(), fail: fail}
			im.vectorIndexClient = v
			if fail == "build" {
				v.buildErr = errors.New("injected build failure")
			}
			if _, err := im.buildWithRetry("kb", 1, false); err == nil {
				t.Fatal("expected failure")
			}
			if v.dropCalls != 1 || len(v.built) != 0 {
				t.Fatalf("leaked object: drops=%d resident=%d", v.dropCalls, len(v.built))
			}
		})
	}
}

func TestLegacyMetricMismatchForcesFullBuild(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "a", []string{"a"}, map[string][]float32{"a": {10, 0}})
	ds.addDoc(2, "b", []string{"a", "b"}, map[string][]float32{"b": {1, 1}})
	base, im := appendTestCase(t, ds)
	defer im.Close()
	im.kbMetaGetter = legacyL2
	v := &rewriteFaults{mockVectorIndexClient: base}
	im.vectorIndexClient = v
	v.built[indexKey{"kb-1", 1}] = nil
	v.loadForAppendErr = status.Error(codes.FailedPrecondition, "metric mismatch")
	gcArtifact(t, im.cfg.IndexDataDir, "kb-1", 1, []string{sidecarMagic, "2", "0", "0", "graph_free 0"}, []string{"a"})
	ctx := context.Background()
	if ok, err := im.IndexExists(ctx, "kb-1", 1); err != nil || ok {
		t.Fatalf("wrong metric considered usable: %v %v", ok, err)
	}
	if err := im.InstallIndex(ctx, "kb-1", 1, []byte("index"), []byte("2\n0\na\n")); err == nil {
		t.Fatal("installed incompatible peer snapshot")
	}
	if _, err := im.buildWithRetry("kb-1", 2, false); err != nil {
		t.Fatal(err)
	}
	if v.expected == nil || *v.expected != vecstorepb.MetricTypeProto_EUCLIDEAN || v.buildCalls != 1 || v.lastBuildRequest.Metric != *v.expected || len(v.lastBuildRequest.Chunks) != 2 {
		t.Fatal("did not rebuild both chunks with L2")
	}
}

func TestLegacyMetricScan(t *testing.T) {
	for _, tc := range []struct {
		metric string
		want   float32
	}{{"EUCLIDEAN", -2}, {"INNER_PRODUCT", 6}} {
		im := newIndexManagerWithData(t, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
			return types.KnowledgeBaseMeta{Similarity: fmt.Sprintf("SIMILARITY_%s", tc.metric)}, nil
		}))
		defer im.Close()
		got, err := im.bruteForceSearch(context.Background(), "kb", 1, []string{"a"}, []float32{3, 1, 1, 1}, 1)
		if err != nil || len(got) != 1 || got[0].Score != tc.want {
			t.Fatalf("%s: %v %v", tc.metric, got, err)
		}
	}
}

// The shared mock uses built as its simulated disk. These tests restore from
// Load above, so built tracks just the live objects, including unsealed ones.
func (v *rewriteFaults) Drop(ctx context.Context, in *vecstorepb.DropIndexRequest, opts ...grpc.CallOption) (*vecstorepb.DropIndexResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	resp, err := v.mockVectorIndexClient.Drop(ctx, in, opts...)
	if err == nil {
		delete(v.built, indexKey{in.KbId, in.VersionId})
	}
	return resp, err
}

func TestInvalidIVFConfigSkipsVectorReads(t *testing.T) {
	im := newIndexManagerWithData(t, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
		return types.KnowledgeBaseMeta{IndexType: "IVF"}, nil
	}))
	defer im.Close()
	im.cfg.IVFProbes = -1
	im.readChunkVector = func(context.Context, string, string) ([]float32, error) {
		t.Fatal("read before IVF config check")
		return nil, nil
	}
	_, err := im.buildWithRetry("kb", 1, false)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected preflight failure: %v", err)
	}
}

func TestMetricLookupFailureDoesNotFallBackToCosine(t *testing.T) {
	failure := errors.New("control unavailable")
	im := newIndexManagerWithData(t, WithKBMetaGetter(func(context.Context, string) (types.KnowledgeBaseMeta, error) {
		return types.KnowledgeBaseMeta{}, failure
	}))
	defer im.Close()
	ctx := context.Background()
	if _, err := im.bruteForceSearch(ctx, "kb", 1, []string{"a"}, []float32{1, 0}, 1); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err := im.loadFromDisk(ctx, "kb", 1); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if _, err := im.buildWithRetry("kb", 1, false); !errors.Is(err, failure) {
		t.Fatal(err)
	}
}

func TestReloadAfterDropRevokesResidency(t *testing.T) {
	im := newIndexManagerWithData(t, WithKBMetaGetter(legacyL2))
	defer im.Close()
	key := indexKey{"kb", 1}
	im.loaded[key] = &loadedIndex{}
	im.sizeByKey[key] = 100
	im.loadedBytes = 100
	v := &rewriteFaults{mockVectorIndexClient: newMockVectorIndexClient(), fail: "reload"}
	im.vectorIndexClient = v
	im.reloadAfterDrop(context.Background(), key)
	if _, ok := im.sizeByKey[key]; ok || im.IsLoaded("kb", 1) || im.loadedBytes != 0 {
		t.Fatal("stale residency after Drop")
	}
	v.fail = ""
	if _, err := im.Search(context.Background(), "kb", 1, []float32{1, 0}, 1); err != nil || v.reloads != 2 {
		t.Fatalf("retry loads=%d err=%v", v.reloads, err)
	}
}

func TestTornSnapshotDiscoveryAndRollback(t *testing.T) {
	im := newIndexManagerWithData(t, WithKBMetaGetter(legacyL2))
	defer im.Close()
	key := indexKey{"kb", 1}
	v := &rewriteFaults{mockVectorIndexClient: newMockVectorIndexClient(), fail: "reload"}
	im.vectorIndexClient = v
	v.built[key] = nil
	im.loaded[key] = &loadedIndex{}
	gcArtifact(t, im.cfg.IndexDataDir, "kb", 1, []string{sidecarMagic, "2", "1", "0", "graph_free 1"}, nil)
	if ok, err := im.IndexExists(context.Background(), "kb", 1); ok || err != nil {
		t.Fatalf("torn pair exists=%v err=%v", ok, err)
	}
	im.abortRewrite(key, vecstorepb.MetricTypeProto_EUCLIDEAN)
	for _, suffix := range []string{"", ".ids"} {
		if _, err := os.Stat(im.indexPath("kb", 1) + suffix); !os.IsNotExist(err) {
			t.Fatalf("corrupt file %q survived: %v", suffix, err)
		}
	}
}

func TestReloadAfterDropPreservesReplacement(t *testing.T) {
	im := newIndexManagerWithData(t, WithKBMetaGetter(legacyL2))
	defer im.Close()
	key := indexKey{"kb", 1}
	im.loaded[key] = &loadedIndex{}
	replacement := &loadedIndex{}
	im.vectorIndexClient = &rewriteFaults{mockVectorIndexClient: newMockVectorIndexClient(), fail: "reload", duringRecovery: func() {
		im.mu.Lock()
		defer im.mu.Unlock()
		im.loaded[key] = replacement
		im.sizeByKey[key], im.loadedBytes = 80, 80
	}}
	im.reloadAfterDrop(context.Background(), key)
	if im.loaded[key] != replacement || im.sizeByKey[key] != 80 || im.loadedBytes != 80 {
		t.Fatal("failed compensation revoked the replacement")
	}
}

func TestIndexExistsCancelsWhileShardHeld(t *testing.T) {
	im := newIndexManagerWithData(t)
	defer im.Close()
	key := indexKey{"kb", 1}
	v := newMockVectorIndexClient()
	v.built[key] = nil
	im.vectorIndexClient = v
	shard := &im.installShards[installShardOf(key)]
	shard.Lock()
	defer shard.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := im.IndexExists(ctx, "kb", 1)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("IndexExists still waiting for publication")
	}
}

type cancelAfterRead struct {
	cancel context.CancelFunc
	reads  int
}

func (r *cancelAfterRead) Read(buf []byte) (int, error) {
	r.reads++
	if r.reads > 1 {
		return 0, errors.New("read past cancellation")
	}
	r.cancel()
	return len(buf), nil
}

func TestSnapshotCRCStopsBetweenReads(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &cancelAfterRead{cancel: cancel}
	if err := verifyPayloadCRC(ctx, r, 0); !errors.Is(err, context.Canceled) || r.reads != 1 {
		t.Fatalf("reads=%d err=%v", r.reads, err)
	}
}
