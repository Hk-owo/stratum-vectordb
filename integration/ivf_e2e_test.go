package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "stratum/api/proto/stratum"
	"stratum/internal/types"
)

func metricKB(t *testing.T, node *realNode, shape pb.IndexType) (string, int64) {
	t.Helper()
	ctx := context.Background()
	kb, err := node.KB.CreateKnowledgeBase(ctx, &pb.CreateKnowledgeBaseRequest{
		Name: "review-l2", ChunkWindowSize: 512, ChunkOverlapSize: 64,
		EmbedConfig: &pb.EmbedConfig{ServiceAddr: "mock-embed", ModelId: "m1"},
		Similarity:  pb.Similarity_SIMILARITY_EUCLIDEAN, IndexType: shape.Enum(),
	})
	if err != nil {
		t.Fatal(err)
	}
	id := kb.KnowledgeBaseId
	return id, seedRootVersion(t, node.raftNode, ctx, id)
}

func TestRealStackEuclideanThreshold(t *testing.T) {
	ctx := context.Background()
	node := waitForLeader(t, newRealNode(t, 1, nil, startVecstoreServerForTest(t), startMockEmbedForTest(t, 128)))
	id, root := metricKB(t, node, pb.IndexType_INDEX_TYPE_FLAT)
	v, err := node.KB.CreateVersion(ctx, &pb.CreateVersionRequest{KnowledgeBaseId: id, ParentVersionId: root,
		Changes: []*pb.DocChange{{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: "doc", Content: "abc"}}})
	if err != nil {
		t.Fatal(err)
	}
	node.waitVersionReady(ctx, id, v.VersionId)
	q := contentVector("abc", 128)
	q[127] = 2
	zero, loose, strict := float32(0), float32(-3), float32(-1)
	for _, tc := range []struct {
		threshold *float32
		hits      int
	}{{nil, 1}, {&zero, 0}, {&loose, 1}, {&strict, 0}} {
		r, err := node.Query.Query(ctx, &pb.QueryRequest{KnowledgeBaseId: id, VersionId: &v.VersionId, Vector: q, TopK: 1, Threshold: tc.threshold})
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Results) != tc.hits || tc.hits == 1 && r.Results[0].Score != -2 {
			t.Errorf("want %d results at -2, got %v", tc.hits, r.Results)
		}
	}
}

func TestRealStackIVFTrainingBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node := waitForLeader(t, newRealNode(t, 1, nil, startVecstoreServerForTest(t), startMockEmbedForTest(t, 32)))
	id, root := metricKB(t, node, pb.IndexType_INDEX_TYPE_IVF)
	create := func(parent int64, edits ...*pb.DocChange) int64 {
		t.Helper()
		r, err := node.KB.CreateVersion(ctx, &pb.CreateVersionRequest{KnowledgeBaseId: id, ParentVersionId: parent, Changes: edits})
		if err != nil {
			t.Fatal(err)
		}
		return r.VersionId
	}
	edits := make([]*pb.DocChange, 2496)
	for i := range edits {
		text := fmt.Sprintf("unique-%04d", i)
		edits[i] = &pb.DocChange{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: text, Content: text}
	}
	small := create(root, edits[:2495]...)
	if err := node.warmupViaLeader(ctx, id, small); err != nil {
		t.Fatal(err)
	}
	for {
		v, err := node.raftNode.GetVersion(ctx, id, small)
		if err != nil {
			t.Fatal(err)
		}
		if v.IndexStatus == types.IndexStatusFailedPermanent && v.DataStatus == types.DataStatusDurable {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("index=%v data=%v", v.IndexStatus, v.DataStatus)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if node.indexMgr.IsLoaded(id, small) {
		t.Fatal("failed build remains resident")
	}
	if exists, err := node.indexMgr.IndexExists(ctx, id, small); err != nil || exists {
		t.Fatalf("failed snapshot exists=%v err=%v", exists, err)
	}
	large := create(small, edits[2495])
	node.waitVersionReady(ctx, id, large)
	child := create(large, &pb.DocChange{Op: pb.ChangeOp_CHANGE_OP_DELETE, DocId: edits[0].DocId})
	node.waitVersionReady(ctx, id, child)
	for _, v := range []int64{large, child} {
		_, side, err := node.indexMgr.ReadIndexFiles(id, v)
		if err != nil || !bytes.Contains(side, []byte("shape ivf_hnsw\n")) {
			t.Fatalf("v%d missing IVF snapshot: %v", v, err)
		}
		if err := node.indexMgr.Evict(ctx, id, v); err != nil {
			t.Fatal(err)
		}
		q := contentVector(edits[0].Content, 32)
		hits := node.query(ctx, id, v, q, 10)
		if len(hits) == 0 || (findResult(hits, edits[0].DocId) != nil) != (v == large) || !node.indexMgr.IsLoaded(id, v) {
			t.Fatalf("v%d unexpected results after reload: %v", v, hits)
		}
	}
}

// Reproduce an upgrade using a genuine COSINE snapshot for the same document,
// as older builders always used COSINE even when the KB requested L2.
func TestRealStackLegacyParentMetric(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node := waitForLeader(t, newRealNode(t, 1, nil, startVecstoreServerForTest(t), startMockEmbedForTest(t, 32)))
	add := func(id string, parent int64, text string) int64 {
		t.Helper()
		r, err := node.KB.CreateVersion(ctx, &pb.CreateVersionRequest{KnowledgeBaseId: id, ParentVersionId: parent, Changes: []*pb.DocChange{{Op: pb.ChangeOp_CHANGE_OP_ADD, DocId: text, Content: text}}})
		if err != nil {
			t.Fatal(err)
		}
		return r.VersionId
	}
	source, root := node.createTestKB(ctx, "cosine")
	old := add(source, root, "abc")
	node.waitVersionReady(ctx, source, old)
	data, side, err := node.indexMgr.ReadIndexFiles(source, old)
	if err != nil || !bytes.Contains(side, []byte("graph_free 0")) {
		t.Fatalf("expected HNSW: %v", err)
	}
	id, root := metricKB(t, node, pb.IndexType_INDEX_TYPE_HNSW)
	parent := add(id, root, "abc")
	dir := filepath.Join(node.baseDir, "indexdata", "index", id)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, fmt.Sprintf("%d.index", parent))
	for suffix, buf := range map[string][]byte{"": data, ".ids": side} {
		if err := os.WriteFile(path+suffix, buf, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if exists, err := node.indexMgr.IndexExists(ctx, id, parent); err != nil || exists {
		t.Fatalf("legacy snapshot accepted: %v %v", exists, err)
	}
	q := contentVector("abc", 32)
	q[31] = 2
	results, answered, err := node.indexMgr.TrySearch(ctx, id, parent, q, 1)
	if err != nil || !answered || len(results) != 1 || results[0].Score != -2 || node.indexMgr.IsLoaded(id, parent) {
		t.Fatalf("expected L2 scan: %v %v", results, err)
	}
	child := add(id, parent, "xyz")
	node.waitVersionReady(ctx, id, child)
	hits := node.query(ctx, id, child, q, 1)
	if len(hits) != 1 || hits[0].DocId != "abc" || hits[0].Score != -2 {
		t.Fatalf("child inherited wrong metric: %v", hits)
	}
}
