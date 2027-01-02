package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/internal/chunkdoc"
	"stratum/internal/docstore"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/index"
	"stratum/internal/raft"
	"stratum/internal/types"
	"stratum/internal/versiondoc"
	"stratum/internal/versionview"
	"stratum/internal/wal"
)

// querySvcHarness bundles the dependencies for QueryService tests.
type querySvcHarness struct {
	svc          *QueryServiceImpl
	raftNode     *raft.MockRaftNode
	counting     *countingRaftNode
	indexMgr     *index.MockIndexManager
	chunkMapper  *chunkdoc.MockChunkDocMapper
	versionDocs  *versiondoc.MockVersionDocList
	docStore     *docstore.MockDocStore
	versionViews *versionview.Store
}

func newQuerySvcHarness(t *testing.T, opts ...QueryOption) *querySvcHarness {
	w := wal.NewMockWAL()
	rn := raft.NewMockRaftNode(w)
	cdm := chunkdoc.NewMockChunkDocMapper()
	vd := versiondoc.NewMockVersionDocList()
	ds := docstore.NewMockDocStore()

	im := index.NewMockIndexManager(index.MockIndexManagerDeps{
		ListDocIDs:         vd.ListDocIDs,
		ListChunkIDsByDocs: cdm.ListChunkIDsByDocs,
		ReadChunkVector: func(ctx context.Context, kbID, chunkID string) ([]float32, error) {
			return nil, nil
		},
	}, 4, 5*1000*1000*1000) // 5s timeout

	versionViews := versionview.NewStore(versionview.Config{
		DataDir:        t.TempDir(),
		MaxEntries:     8,
		VersionDocList: vd,
		ChunkDocMapper: cdm,
	})

	// The service gets a counting wrapper so a test can assert the ONE thing §F is
	// about: that a single-version question does not become a whole-chain read.
	counting := &countingRaftNode{MockRaftNode: rn}
	svc := NewQueryService(counting, im, cdm, vd, ds, versionViews, opts...)
	return &querySvcHarness{
		svc:          svc,
		raftNode:     rn,
		counting:     counting,
		indexMgr:     im,
		chunkMapper:  cdm,
		versionDocs:  vd,
		docStore:     ds,
		versionViews: versionViews,
	}
}

// countingRaftNode counts the reads a service makes, and which shape it used.
// §F's second half is "look at one version, read one version"; the meta stage of a
// query is where the opposite showed up most expensively — every query, on every
// storage node, over gRPC.
type countingRaftNode struct {
	*raft.MockRaftNode

	mu            sync.Mutex
	listVersionsN int
	getVersionN   int
}

func (c *countingRaftNode) ListVersions(ctx context.Context, kbID string) ([]types.VersionMeta, error) {
	c.mu.Lock()
	c.listVersionsN++
	c.mu.Unlock()
	return c.MockRaftNode.ListVersions(ctx, kbID)
}

func (c *countingRaftNode) GetVersion(ctx context.Context, kbID string, versionID int64) (types.VersionMeta, error) {
	c.mu.Lock()
	c.getVersionN++
	c.mu.Unlock()
	return c.MockRaftNode.GetVersion(ctx, kbID, versionID)
}

func (c *countingRaftNode) wholeChainReads() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.listVersionsN
}

func (c *countingRaftNode) singleVersionReads() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getVersionN
}

// TestQueryService_MetaStageReadsOnlyTheVersionItNames: §F's second half, seen
// from the service that paid for it on every request. The meta stage must ask for
// the version the query names — not the whole chain, which on a storage node is a
// control-plane RPC whose cost grows with the chain (see the meta_us note in
// query.go). Asserting the GetVersion call too keeps this from passing for the
// wrong reason (e.g. a query that returned before the meta stage).
func TestQueryService_MetaStageReadsOnlyTheVersionItNames(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	const kbID = "kb-one-version-read"
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID:             kbID,
		Name:             "one-version",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	versionID, err := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}

	// Whether this query answers or reports missing data is not what is being
	// pinned — the READ is. (A version created here carries no document-set digest,
	// so the data-missing branch may fire; it must fire without a chain read.)
	_, _ = h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &versionID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})

	if got := h.counting.wholeChainReads(); got != 0 {
		t.Errorf("ListVersions calls = %d, want 0: the meta stage must read the one version it names (§F)", got)
	}
	if got := h.counting.singleVersionReads(); got < 1 {
		t.Errorf("GetVersion calls = %d, want at least 1: the meta stage must use the single-version read", got)
	}
}

// TestQueryService_EmptyKnowledgeBaseAnswersWithNoResults pins §5.1 of
// docs/已实施/cursor-persistence-plan.md: a knowledge base that has never been written to
// has NO active version, and querying it answers with an empty result rather than
// version_not_found.
//
// Refusing would make "create a knowledge base, then query it" fail — for a
// knowledge base that has done nothing wrong, it is simply unpopulated. The
// version id in the response is 0, which is the honest report of "nothing has been
// written yet", and the freshness credential is absent for the same reason: there
// is no version for a node to be behind on (see KBServer.Query's ExpectedVersion
// use).
func TestQueryService_EmptyKnowledgeBaseAnswersWithNoResults(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	const kbID = "kb-empty"
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID:             kbID,
		Name:             "empty",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query on a knowledge base with no version: %v", err)
	}
	if len(resp.GetResults()) != 0 {
		t.Errorf("results = %d, want 0 (the knowledge base has nothing in it)", len(resp.GetResults()))
	}
	if resp.GetVersionId() != 0 {
		t.Errorf("version_id = %d, want 0: no version exists yet", resp.GetVersionId())
	}
}

// A caller that NAMES a version still gets version_not_found when that version
// does not exist: the empty-answer rule above is about the implicit "serve this
// knowledge base" lookup, not about a specific id someone asked for.
func TestQueryService_ExplicitMissingVersionIsStillNotFound(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	const kbID = "kb-empty"
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID:             kbID,
		Name:             "empty",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}

	missing := int64(4242)
	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &missing,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("explicit missing version: code = %v (err %v), want NotFound", status.Code(err), err)
	}
}

// TestQueryService_UnavailableVersionDataIsNotAnEmptyResult pins the difference between
// "this version has no documents" and "this node cannot serve it yet".
//
// The first is an ANSWER — the control layer records the empty set's digest for exactly
// that state — so an empty result is right. The second is a retryable failure, and
// answering it with an empty result (which the code did whenever the local document list
// was empty) made a replica that had not finished catching up indistinguishable from a
// version with nothing in it: the caller got a well-formed answer with no results and no
// reason to ask another node.
func TestQueryService_UnavailableVersionDataIsNotAnEmptyResult(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	const kbID = "kb-not-here-yet"
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID:             kbID,
		Name:             "not-here-yet",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	vID, err := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, vID); err != nil {
		t.Fatalf("DURABLE: %v", err)
	}
	// A committed digest that is NOT the empty set's: the version has documents, they
	// just have not reached this node.
	if err := h.raftNode.ProposeUpdateVersionSummary(ctx, vID, "digest-of-real-documents"); err != nil {
		t.Fatalf("ProposeUpdateVersionSummary: %v", err)
	}

	_, err = h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("want a retryable error for a version this node cannot serve yet, got an empty answer")
	}
	if code := status.Code(err); code != codes.FailedPrecondition {
		t.Errorf("code = %v, want FailedPrecondition (retryable: another replica may hold it)", code)
	}
}

// The other half: a version whose document set IS empty is answered with an empty
// result — the control layer records that digest precisely so this case is sayable.
func TestQueryService_EmptyDocumentSetVersionAnswersWithNoResults(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	const kbID = "kb-empty-set"
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID:             kbID,
		Name:             "empty-set",
		ChunkWindowSize:  512,
		ChunkOverlapSize: 64,
		EmbedConfig:      types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	vID, err := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := h.raftNode.ProposeMarkVersionDataDurable(ctx, vID); err != nil {
		t.Fatalf("DURABLE: %v", err)
	}
	if err := h.raftNode.ProposeUpdateVersionSummary(ctx, vID, types.EmptyDocIDSetHash); err != nil {
		t.Fatalf("ProposeUpdateVersionSummary: %v", err)
	}

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query on a version with an empty document set: %v", err)
	}
	if len(resp.GetResults()) != 0 {
		t.Errorf("results = %d, want 0", len(resp.GetResults()))
	}
}

// The same rule on the FILTER side, which is a different branch: a replica can
// hold the version's chunk mapping and its index — so the search finds
// candidates — while still lacking the version's document set. The mapping and
// the set land separately, so "search succeeded" says nothing about the set.
//
// Measured on the 3+3 cluster with one replica having missed the write: its query
// log read `candidates=1 matched_docs=0 chunkmap_calls=1` — the search found the
// chunk, the filter dropped it because the set it was filtering against was
// empty — and the caller got `results=0, err=nil` for ~14 s until the replica
// caught up. An empty answer carries no reason to retry, so nobody asks a
// replica that can serve it.
func TestQueryService_VersionSetMissingOnThisReplicaIsNotAnEmptyResult(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupQueryableKB(t, map[string][]string{
		"doc-1": {"chunk-x"},
	})
	// A committed digest that is NOT the empty set's: the version has documents,
	// they have just not reached this replica.
	if err := h.raftNode.ProposeUpdateVersionSummary(ctx, vID, "digest-of-real-documents"); err != nil {
		t.Fatalf("ProposeUpdateVersionSummary: %v", err)
	}
	// The index and the chunk→doc mapping stay; the version's document set goes.
	if err := h.versionDocs.DeleteByVersion(ctx, kbID, vID); err != nil {
		t.Fatalf("DeleteByVersion: %v", err)
	}

	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("want a retryable error for a version whose document set this replica does not have, got an empty answer")
	}
	if code := status.Code(err); code != codes.FailedPrecondition {
		t.Errorf("code = %v, want FailedPrecondition (retryable: another replica may hold it)", code)
	}
}

// setupQueryableKB creates a KB with a READY version containing the given
// doc-to-chunks mapping. Returns (kbID, versionID).
func (h *querySvcHarness) setupQueryableKB(t *testing.T, docChunks map[string][]string) (string, int64) {
	t.Helper()
	ctx := context.Background()

	kbID := "kb-test"
	_ = h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID: kbID, Name: "test",
		ChunkWindowSize: 512, ChunkOverlapSize: 64,
		EmbedConfig: types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	})
	vID, _ := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, vID)

	// Write doc-chunk mappings and doc content.
	for docID, chunkIDs := range docChunks {
		for _, cid := range chunkIDs {
			h.chunkMapper.Write(ctx, kbID, cid, docID)
		}
		h.versionDocs.Write(ctx, kbID, vID, docID)
		h.versionDocs.Write(ctx, kbID, vID, docID)
		h.docStore.Write(ctx, kbID, docID, vID, []byte("content of "+docID))
	}

	// Seed search results in the index manager.
	// We need to build first, then mock Search.
	// For MockIndexManager, we build first then Search works.
	_ = h.indexMgr.TriggerBuild(ctx, kbID, vID)

	return kbID, vID
}

// setupDurableDataWithoutIndex creates a version whose DATA has landed while its
// index has not been built — the PENDING state §8.6b exists for, and the one every
// freshly written version is in until somebody's query builds an index.
//
// The distinction that matters: DataStatus is promoted to DURABLE and IndexStatus
// is left at its zero value (PENDING).
func (h *querySvcHarness) setupDurableDataWithoutIndex(t *testing.T, docChunks map[string][]string) (string, int64) {
	t.Helper()
	ctx := context.Background()

	kbID := "kb-test"
	_ = h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID: kbID, Name: "test",
		ChunkWindowSize: 512, ChunkOverlapSize: 64,
		EmbedConfig: types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	})
	vID, _ := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, vID)

	for docID, chunkIDs := range docChunks {
		for _, cid := range chunkIDs {
			h.chunkMapper.Write(ctx, kbID, cid, docID)
		}
		h.versionDocs.Write(ctx, kbID, vID, docID)
		h.docStore.Write(ctx, kbID, docID, vID, []byte("content of "+docID))
	}
	return kbID, vID
}

func TestQueryService_VersionIsolation(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, v1ID := h.setupQueryableKB(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})
	_ = v1ID

	// Create a second version with a different document.
	v2ID, _ := h.raftNode.ProposeCreateVersion(ctx, kbID, v1ID)
	_ = h.raftNode.ProposeMarkVersionDataDurable(ctx, v2ID)
	h.chunkMapper.Write(ctx, kbID, "chunk-2", "doc-b")
	h.versionDocs.Write(ctx, kbID, v2ID, "doc-b")
	h.versionDocs.Write(ctx, kbID, v2ID, "doc-b")
	h.docStore.Write(ctx, kbID, "doc-b", v2ID, []byte("content of doc-b"))
	_ = h.indexMgr.TriggerBuild(ctx, kbID, v2ID)

	// Query version 1 — doc-b should NOT appear.
	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &v1ID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query v1 failed: %v", err)
	}
	for _, r := range resp.Results {
		if r.DocId == "doc-b" {
			t.Error("doc-b should not be visible in version 1")
		}
	}
}

func TestQueryService_ThresholdFiltering(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupQueryableKB(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	threshold := float32(0.9)
	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
		Threshold:       &threshold,
	})
	if err != nil {
		t.Fatalf("Query with threshold failed: %v", err)
	}
	// All results should have score >= threshold
	for _, r := range resp.Results {
		if r.Score < threshold {
			t.Errorf("result for %s has score %f below threshold %f", r.DocId, r.Score, threshold)
		}
	}
}

func TestQueryService_TopKLimit(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupQueryableKB(t, map[string][]string{
		"doc-a": {"chunk-1"},
		"doc-b": {"chunk-2"},
		"doc-c": {"chunk-3"},
	})

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            2,
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(resp.Results) > 2 {
		t.Errorf("expected at most 2 results, got %d", len(resp.Results))
	}
}

func TestQueryService_AggregationMedian(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupQueryableKB(t, map[string][]string{
		"doc-multi": {"chunk-a", "chunk-b", "chunk-c"},
	})

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
		Aggregation:     pb.AggregationMethod(0), // MEDIAN
	})
	if err != nil {
		t.Fatalf("Query with MEDIAN failed: %v", err)
	}
	_ = resp
}

func TestQueryService_VersionViewFiltersForeignDocs(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupQueryableKB(t, map[string][]string{
		"doc-real": {"chunk-1"},
	})

	// Attach a foreign document to chunk-1 in ChunkDocMapper (as if another
	// version wrote it) while leaving it out of vID's VersionDocList.
	if err := h.chunkMapper.Write(ctx, kbID, "chunk-1", "doc-fake"); err != nil {
		t.Fatalf("chunkMapper.Write: %v", err)
	}
	if err := h.docStore.Write(ctx, kbID, "doc-fake", vID, []byte("fake content")); err != nil {
		t.Fatalf("docStore.Write: %v", err)
	}

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].DocId != "doc-real" {
		t.Fatalf("Results = %+v, want only doc-real", resp.Results)
	}
}

// A version whose write has not landed is refused — and, unlike every other refusal on
// this path, NOT warmed. A build reads whatever documents and chunks happen to be here, so
// building now could persist an index over part of the write and report it READY, after
// which nothing repairs it. The first query after the data turns durable warms instead.
func TestQueryService_PendingWriteWithoutDurableDataIsRejected(t *testing.T) {
	fetcher := &recordingIndexFetcher{}
	h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
	ctx := context.Background()

	kbID := "kb-test"
	h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID: kbID, Name: "test",
		ChunkWindowSize: 512, ChunkOverlapSize: 64,
		EmbedConfig: types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	})
	vID, _ := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	// PENDING on both sides — the write has not been confirmed durable.

	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("expected error for PENDING version, got nil")
	}
	st := status.Convert(err)
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("expected FailedPrecondition, got %v", st.Code())
	}
	if reason := stratumerrors.ReasonOf(err); reason != "version_pending" {
		t.Errorf("reason = %q, want version_pending: the caller has to be able to tell \"still writing\" from \"too large to scan\"", reason)
	}

	assertNoWarmUp(t, h, fetcher)
}

// The case §8.6b exists for, and the one this path used to refuse: data durable,
// no index built, version small enough to scan. The answer comes from the chunks
// immediately instead of costing a build plus a retry.
func TestQueryService_PendingVersionWithDurableDataIsAnsweredByScan(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query on a PENDING version with durable data: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].DocId != "doc-a" {
		t.Fatalf("results = %+v, want doc-a answered from the version's chunks", resp.Results)
	}
	if resp.VersionId != vID {
		t.Errorf("VersionId = %d, want %d", resp.VersionId, vID)
	}
}

// Answering from a scan must not turn "this replica has none of the data" into
// "nothing matches" — the §9.1 risk 1 failure in its worst form, because an empty
// answer is not retryable and the caller never learns to ask another replica. The
// data is durable on a quorum, not on every replica.
func TestQueryService_PendingVersionWhoseDataIsNotHereIsNotAnEmptyResult(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	// Durable, but this replica holds no document set for the version.
	kbID, vID := h.setupDurableDataWithoutIndex(t, nil)

	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("an empty result here would read as \"no matches\"; this replica cannot serve the version")
	}
	if reason := stratumerrors.ReasonOf(err); reason != "index_not_ready" {
		t.Errorf("reason = %q, want index_not_ready: the station has to be able to retry another replica", reason)
	}
}

// The other side of the same test: a version whose document set is PROVABLY empty
// is answered with no results, not an error. The committed digest is what tells
// the two apart.
func TestQueryService_PendingEmptyVersionAnswersWithNoResults(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, nil)
	// The control layer committed the empty set's digest: "no documents" rather
	// than "this replica has not received them".
	if err := h.raftNode.ProposeUpdateVersionSummary(ctx, vID, types.EmptyDocIDSetHash); err != nil {
		t.Fatalf("ProposeUpdateVersionSummary: %v", err)
	}

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("a provably empty version must answer with no results: %v", err)
	}
	if len(resp.Results) != 0 {
		t.Errorf("results = %+v, want none", resp.Results)
	}
}

// A version whose DATA side was declared lost is terminal, and the reader has to
// say so. It is still PENDING on the index side by construction (§10.1b settles
// one side at a time), so answering version_pending would send the station to
// every other replica and the caller into a retry loop for a write that is never
// coming — the one state where a retryable answer is actively misleading.
func TestQueryService_DataSideTerminalVerdictIsNotRetryable(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID := "kb-test"
	if err := h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID: kbID, Name: "test",
		ChunkWindowSize: 512, ChunkOverlapSize: 64,
		EmbedConfig: types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	}); err != nil {
		t.Fatalf("ProposeCreateKB: %v", err)
	}
	vID, err := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	if err != nil {
		t.Fatalf("ProposeCreateVersion: %v", err)
	}
	if err := h.raftNode.ProposeMarkVersionFailedPermanent(ctx, kbID, vID, "retry budget exhausted", 3); err != nil {
		t.Fatalf("ProposeMarkVersionFailedPermanent: %v", err)
	}

	_, err = h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("expected an error for a version whose data was declared lost")
	}
	if code := status.Code(err); code != codes.FailedPrecondition {
		t.Errorf("code = %v, want FailedPrecondition", code)
	}
	if reason := stratumerrors.ReasonOf(err); reason != "version_data_failed" {
		t.Errorf("reason = %q, want version_data_failed: \"still writing\" would send the caller into a retry loop that cannot end", reason)
	}
	if got := h.indexMgr.TriggeredBuilds(); len(got) != 0 {
		t.Errorf("TriggeredBuilds = %v, want none — a version whose data will never arrive needs no index", got)
	}
}

// circuitOpenIndexManager stands in for a version whose local index build
// circuit breaker is open and cannot be answered by a brute-force scan.
type circuitOpenIndexManager struct {
	*index.MockIndexManager
	lastErr string
}

func (m *circuitOpenIndexManager) TrySearch(context.Context, string, int64, []float32, int) ([]types.SearchResult, bool, error) {
	return nil, false, nil
}

func (m *circuitOpenIndexManager) BuildCircuitOpen(kbID string, versionID int64) (index.BuildFailureSnapshot, bool) {
	return index.BuildFailureSnapshot{
		KBID:          kbID,
		VersionID:     versionID,
		FailureCount:  3,
		LastError:     m.lastErr,
		Deterministic: true,
	}, true
}

// An index-side failure (local build circuit breaker open) carries a wire name
// so a caller can branch on it instead of matching on a message.
func TestQueryService_IndexSideFailureCarriesItsWireName(t *testing.T) {
	h := newQuerySvcHarness(t)
	h.svc.indexManager = &circuitOpenIndexManager{
		MockIndexManager: h.indexMgr,
		lastErr:          "build crashed",
	}
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("expected an error for an open index build circuit")
	}
	if reason := stratumerrors.ReasonOf(err); reason != "version_failed" {
		t.Errorf("reason = %q, want version_failed", reason)
	}
}

// scanRefusingIndexManager stands in for a version above BruteForceMaxChunks: the
// scan is not the cheaper option, so TrySearch reports "not now" and the query
// path falls back to its refusal.
type scanRefusingIndexManager struct {
	*index.MockIndexManager
}

func (m *scanRefusingIndexManager) TrySearch(context.Context, string, int64, []float32, int) ([]types.SearchResult, bool, error) {
	return nil, false, nil
}

// Answering from a scan is an optimisation, not a promise: above the size
// threshold the caller still gets the retryable refusal, and the build it asked
// for then has to be requested.
func TestQueryService_PendingVersionTooLargeToScanStaysRetryable(t *testing.T) {
	h := newQuerySvcHarness(t)
	refusing := &scanRefusingIndexManager{MockIndexManager: h.indexMgr}
	h.svc.indexManager = refusing
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("expected an error when the version is too large to scan and no index exists")
	}
	if code := status.Code(err); code != codes.FailedPrecondition {
		t.Errorf("code = %v, want FailedPrecondition", code)
	}
	if reason := stratumerrors.ReasonOf(err); reason != "version_pending" {
		t.Errorf("reason = %q, want version_pending", reason)
	}
	waitFor(t, "the scheduled build", func() bool { return len(h.indexMgr.TriggeredBuilds()) == 1 })
	if got := h.indexMgr.TriggeredBuilds(); got[0] != vID {
		t.Errorf("TriggeredBuilds = %v, want [%d] — the version still needs its build", got, vID)
	}
}

func TestQueryService_FailedVersionRejected(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID := "kb-test"
	h.raftNode.ProposeCreateKB(ctx, types.KnowledgeBaseMeta{
		KBID: kbID, Name: "test",
		ChunkWindowSize: 512, ChunkOverlapSize: 64,
		EmbedConfig: types.EmbedConfig{ServiceAddr: "x", ModelID: "m1"},
	})
	vID, _ := h.raftNode.ProposeCreateVersion(ctx, kbID, 0)
	_ = h.raftNode.ProposeMarkVersionFailedPermanent(ctx, kbID, vID, "data lost", 3)

	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("expected error for FAILED version, got nil")
	}
	st := status.Convert(err)
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("expected FailedPrecondition, got %v", st.Code())
	}
}

func TestQueryService_ActiveVersionDefault(t *testing.T) {
	h := newQuerySvcHarness(t)
	ctx := context.Background()

	kbID, vID := h.setupQueryableKB(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	// Set active version to vID so default query uses it.
	_ = h.raftNode.ProposeRollback(ctx, kbID, vID)

	// Query without setting VersionId — should use active version.
	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query without explicit version failed: %v", err)
	}
	if resp.VersionId != vID {
		t.Errorf("expected active version %d, got %d", vID, resp.VersionId)
	}
}

// aggregate() is package-private; these tests cover the aggregation
// branches the RPC-level tests cannot reach (MAX / MEAN / MEDIAN with
// even and odd cardinalities).
func TestAggregate_AllMethods(t *testing.T) {
	cases := []struct {
		name   string
		scores []float32
		method pb.AggregationMethod
		want   float32
	}{
		{"median odd", []float32{1, 3, 2}, pb.AggregationMethod_AGGREGATION_METHOD_MEDIAN, 2},
		{"median even", []float32{1, 4, 2, 3}, pb.AggregationMethod_AGGREGATION_METHOD_MEDIAN, 2.5},
		{"max", []float32{1, 5, 3}, pb.AggregationMethod_AGGREGATION_METHOD_MAX, 5},
		{"mean", []float32{1, 2, 3, 4}, pb.AggregationMethod_AGGREGATION_METHOD_MEAN, 2.5},
		{"default is median", []float32{1, 3, 2}, pb.AggregationMethod(0), 2},
		{"single", []float32{7}, pb.AggregationMethod_AGGREGATION_METHOD_MEDIAN, 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := aggregate(tc.scores, tc.method); got != tc.want {
				t.Errorf("aggregate(%v, %v) = %v, want %v", tc.scores, tc.method, got, tc.want)
			}
		})
	}
}

func TestAggregate_Empty(t *testing.T) {
	if got := aggregate(nil, pb.AggregationMethod_AGGREGATION_METHOD_MEDIAN); got != 0 {
		t.Errorf("aggregate(empty) = %v, want 0", got)
	}
}

// stubCursor stands in for a node's contiguous data cursor.
type stubCursor int64

func (s stubCursor) LocalVersionOf(string) int64 { return int64(s) }

// TestQueryService_RefusesAStaleNodeForAFreshnessCredential pins §9.3(2): a node
// whose contiguous history has not reached the version the caller should be
// seeing must refuse the query. Its data is complete — merely older — and that
// is exactly the silent staleness §9.1 risk 1 describes: the caller would get a
// well-formed answer from the wrong point in time and no way to tell.
func TestQueryService_RefusesAStaleNodeForAFreshnessCredential(t *testing.T) {
	h := newQuerySvcHarness(t, WithLocalVersionReporter(stubCursor(5))) // this node's history reaches version 5

	required := int64(7)
	_, err := h.svc.Query(context.Background(), &pb.QueryRequest{
		KnowledgeBaseId: "kb-1",
		Vector:          make([]float32, 768),
		TopK:            5,
		MinVersion:      &required,
	})

	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("err = %v, want FailedPrecondition", err)
	}
	// The message has to name both versions: an operator seeing this needs to
	// know how far behind the node is.
	if msg := err.Error(); !strings.Contains(msg, "5") || !strings.Contains(msg, "7") {
		t.Errorf("error should name both the local and required version, got: %v", err)
	}
	// And the cursor has to be readable without parsing that message: it is what the
	// station remembers to avoid asking this node again straight away.
	if cursor, ok := stratumerrors.ReplicaCursorOf(err); !ok || cursor != 5 {
		t.Errorf("refusal carries cursor %d/%v, want 5/true", cursor, ok)
	}
}

// TestQueryService_AsksForAPullWhenItIsBehind: refusing a freshness credential
// is not enough on its own — the node must also ask for the data it is missing,
// and keep asking when the first attempt fails. Nothing else in this path
// fetches (the write reached quorum without this node, §7.1, and the
// announcement that would have told it to pull is best-effort), so a node that
// only refuses never catches up, and every query for a version it could serve
// returns an error it can never clear.
func TestQueryService_AsksForAPullWhenItIsBehind(t *testing.T) {
	// Fails twice, then succeeds — an attempt that lands while the control tier
	// is electing or a peer is restarting must not be the last word.
	puller := &countingBackfiller{failures: 2}
	h := newQuerySvcHarness(t,
		WithLocalVersionReporter(stubCursor(5)), // this node's history reaches version 5
		WithBackfiller(puller),
	)

	required := int64(7)
	_, err := h.svc.Query(context.Background(), &pb.QueryRequest{
		KnowledgeBaseId: "kb-1",
		Vector:          make([]float32, 768),
		TopK:            5,
		MinVersion:      &required,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("err = %v, want FailedPrecondition", err)
	}
	// Retryable, so a caller that has another replica to ask does so instead of
	// treating the refusal as terminal.
	if reason := stratumerrors.ReasonOf(err); reason != "index_not_ready" {
		t.Errorf("wire name = %q, want index_not_ready (the station only retries named reasons)", reason)
	}

	// The pull is asynchronous and retried with backoff (1s, 2s, …), so wait for
	// the retries rather than asserting on the first instant.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && puller.calls() < 3 {
		time.Sleep(50 * time.Millisecond)
	}
	if got := puller.calls(); got < 3 {
		t.Errorf("EnsureIndex called %d times, want >= 3 (one attempt plus retries)", got)
	}
}

// countingBackfiller counts pull attempts and fails the first `failures` of them.
type countingBackfiller struct {
	mu       sync.Mutex
	n        int
	failures int
}

func (b *countingBackfiller) EnsureIndex(context.Context, string, int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.n++
	if b.n <= b.failures {
		return errors.New("pull failed")
	}
	return nil
}

func (b *countingBackfiller) calls() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.n
}

// TestQueryService_NoCredentialIsNotARefusal: a query without min_version is
// served as it was before §9 — the credential is an addition, not a
// requirement, or a deployment that has not adopted a station would stop
// working the moment this check landed.
func TestQueryService_NoCredentialIsNotARefusal(t *testing.T) {
	h := newQuerySvcHarness(t, WithLocalVersionReporter(stubCursor(1)))

	_, err := h.svc.Query(context.Background(), &pb.QueryRequest{
		KnowledgeBaseId: "kb-1",
		Vector:          make([]float32, 768),
		TopK:            5,
	})

	// It may fail for other reasons (the harness's KB state); what it must not
	// fail on is the freshness check.
	if status.Code(err) == codes.FailedPrecondition && strings.Contains(err.Error(), "below the required") {
		t.Fatalf("a query with no credential must not be refused for freshness: %v", err)
	}
}

// TestQueryService_WithoutAReporterIgnoresACredential keeps an unconfigured
// node working: it cannot verify a credential, so it treats one as absent
// rather than refusing everything.
func TestQueryService_WithoutAReporterIgnoresACredential(t *testing.T) {
	h := newQuerySvcHarness(t) // no reporter wired

	required := int64(99)
	_, err := h.svc.Query(context.Background(), &pb.QueryRequest{
		KnowledgeBaseId: "kb-1",
		Vector:          make([]float32, 768),
		TopK:            5,
		MinVersion:      &required,
	})

	if strings.Contains(errString(err), "below the required") {
		t.Fatalf("a node with no cursor reporter must ignore the credential, not refuse: %v", err)
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// recordingIndexFetcher records the peer asks, so a case can assert the ORDER the query
// path uses: peers before building (§4.2) — and that neither happens on the request.
type recordingIndexFetcher struct {
	mu        sync.Mutex
	calls     int
	installed bool
	err       error
	// block, when non-nil, holds the fetch until the test releases it: that is how a case
	// proves the QUERY does not wait for the warm-up.
	block chan struct{}
}

func (f *recordingIndexFetcher) FetchIndexFromPeers(context.Context, string, int64) (bool, error) {
	f.mu.Lock()
	f.calls++
	block := f.block
	f.mu.Unlock()
	if block != nil {
		<-block
	}
	return f.installed, f.err
}

func (f *recordingIndexFetcher) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// waitFor polls cond until it holds. The index warm-up runs off the request (there is no
// in-flight table to watch — both of its steps de-duplicate per version themselves), so a
// case has to wait on the EFFECT it is asserting rather than on the task itself.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A PENDING version with durable data is answered from the scan, and the index's two-step
// rule (§4.2) runs BEHIND that answer: peers first, then a local build.
func TestQueryService_PendingVersionWarmsTheIndexBehindTheAnswer(t *testing.T) {
	fetcher := &recordingIndexFetcher{}
	h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].DocId != "doc-a" {
		t.Fatalf("results = %+v, want doc-a answered from the scan", resp.Results)
	}

	waitFor(t, "the peer ask", func() bool { return fetcher.count() == 1 })
	if got := fetcher.count(); got != 1 {
		t.Fatalf("peer asks = %d, want exactly 1", got)
	}
	if got := h.indexMgr.TriggeredBuilds(); len(got) != 1 || got[0] != vID {
		t.Fatalf("TriggeredBuilds = %v, want [%d] (the scan is a bridge, so a build follows)", got, vID)
	}
}

// The other half: when this node already has the artifact, the warm-up asks nobody.
func TestQueryService_PendingVersionWithALocalArtifactAsksNoPeer(t *testing.T) {
	fetcher := &recordingIndexFetcher{}
	h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})
	if err := h.indexMgr.TriggerBuild(ctx, kbID, vID); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !h.indexMgr.IsLoaded(kbID, vID) {
		if time.Now().After(deadline) {
			t.Fatal("the local build never landed, so this case cannot tell the two paths apart")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if _, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	}); err != nil {
		t.Fatalf("Query: %v", err)
	}
	// Negative confirmation: the warm-up's first step is the local check, so a short wait
	// is enough for it to have decided. Nothing else in it can be observed.
	time.Sleep(200 * time.Millisecond)
	if got := fetcher.count(); got != 0 {
		t.Fatalf("peer asks = %d, want 0: the artifact is already here", got)
	}
}

// A durable version too large to scan reaches BOTH paths (the scan's "not now" and the
// refusal). The warm-up is one per version, so the peers are asked once, not twice.
func TestQueryService_PendingVersionTooLargeToScanAsksPeersOnce(t *testing.T) {
	fetcher := &recordingIndexFetcher{}
	h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
	h.svc.indexManager = &scanRefusingIndexManager{MockIndexManager: h.indexMgr}
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	if err == nil {
		t.Fatal("expected the refusal for a version too large to scan")
	}
	if reason := stratumerrors.ReasonOf(err); reason != "version_pending" {
		t.Fatalf("reason = %q, want version_pending", reason)
	}
	waitFor(t, "the peer ask", func() bool { return fetcher.count() == 1 })
	if got := fetcher.count(); got != 1 {
		t.Fatalf("peer asks = %d, want exactly 1 for one version", got)
	}
}

// The point of doing it in the background: a slow or blocked peer fetch must not appear in
// the query's latency. The scan answers, the request returns, and the warm-up is still
// running behind it.
func TestQueryService_PendingVersionDoesNotWaitForTheWarmUp(t *testing.T) {
	release := make(chan struct{})
	fetcher := &recordingIndexFetcher{block: release}
	h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})

	start := time.Now()
	resp, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &vID,
		Vector:          []float32{0.1, 0.2, 0.3, 0.4},
		TopK:            10,
	})
	elapsed := time.Since(start)
	close(release) // let the warm-up finish so the test can clean up

	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].DocId != "doc-a" {
		t.Fatalf("results = %+v, want doc-a", resp.Results)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Query took %s while the peer fetch was blocked: the warm-up must not be on the request", elapsed)
	}
}

// assertNoWarmUp is the negative confirmation shared by the cases where the query path
// must leave the index alone. The warm-up runs off the request, so a short wait is what
// gives a wrongly-started one the time to show up.
func assertNoWarmUp(t *testing.T, h *querySvcHarness, fetcher *recordingIndexFetcher) {
	t.Helper()
	time.Sleep(200 * time.Millisecond)
	if got := fetcher.count(); got != 0 {
		t.Errorf("peer asks = %d, want 0", got)
	}
	if got := h.indexMgr.TriggeredBuilds(); len(got) != 0 {
		t.Errorf("TriggeredBuilds = %v, want none", got)
	}
}

// A scan that reaches a VERDICT is passed through without warming: none of those states is
// cured by an index, and some would be made worse by trying (a build over vectors this
// replica does not hold yet; a peer round on every query of a version that will never have
// an artifact). Both empty-looking cases are covered: provably empty, and "not here yet".
func TestQueryService_PendingVersionScanVerdictDoesNotWarm(t *testing.T) {
	t.Run("provably empty", func(t *testing.T) {
		fetcher := &recordingIndexFetcher{}
		h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
		ctx := context.Background()

		kbID, vID := h.setupDurableDataWithoutIndex(t, nil)
		if err := h.raftNode.ProposeUpdateVersionSummary(ctx, vID, types.EmptyDocIDSetHash); err != nil {
			t.Fatalf("ProposeUpdateVersionSummary: %v", err)
		}
		if _, err := h.svc.Query(ctx, &pb.QueryRequest{
			KnowledgeBaseId: kbID, VersionId: &vID,
			Vector: []float32{0.1, 0.2, 0.3, 0.4}, TopK: 10,
		}); err != nil {
			t.Fatalf("a provably empty version must answer with no results: %v", err)
		}
		assertNoWarmUp(t, h, fetcher)
	})
	t.Run("data not on this replica", func(t *testing.T) {
		fetcher := &recordingIndexFetcher{}
		h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
		ctx := context.Background()

		kbID, vID := h.setupDurableDataWithoutIndex(t, nil)
		_, err := h.svc.Query(ctx, &pb.QueryRequest{
			KnowledgeBaseId: kbID, VersionId: &vID,
			Vector: []float32{0.1, 0.2, 0.3, 0.4}, TopK: 10,
		})
		if reason := stratumerrors.ReasonOf(err); reason != "index_not_ready" {
			t.Fatalf("reason = %q, want index_not_ready", reason)
		}
		assertNoWarmUp(t, h, fetcher)
	})
}

// residentIndexManager reports the version as already in hand — a build in flight, whose
// artifact is not on disk yet — and cannot answer it now (too large to scan).
type residentIndexManager struct {
	scanRefusingIndexManager
}

func (m *residentIndexManager) Resident(string, int64) bool { return true }

// While this node is already building the version, repeated queries must not ask the
// peers again: FetchIndexFromPeers shares only asks that overlap, and the disk check
// cannot see a build until it finishes, so without the residency check every query of a
// minutes-long build was a fresh round to every replica.
func TestQueryService_PendingVersionBeingBuiltHereAsksNoPeer(t *testing.T) {
	fetcher := &recordingIndexFetcher{}
	h := newQuerySvcHarness(t, WithIndexFetcher(fetcher))
	h.svc.indexManager = &residentIndexManager{scanRefusingIndexManager{MockIndexManager: h.indexMgr}}
	ctx := context.Background()

	kbID, vID := h.setupDurableDataWithoutIndex(t, map[string][]string{
		"doc-a": {"chunk-1"},
	})
	for i := 0; i < 3; i++ {
		_, err := h.svc.Query(ctx, &pb.QueryRequest{
			KnowledgeBaseId: kbID, VersionId: &vID,
			Vector: []float32{0.1, 0.2, 0.3, 0.4}, TopK: 10,
		})
		if reason := stratumerrors.ReasonOf(err); reason != "version_pending" {
			t.Fatalf("query %d: reason = %q, want version_pending", i, reason)
		}
	}
	assertNoWarmUp(t, h, fetcher)
}
