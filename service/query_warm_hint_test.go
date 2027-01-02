package service

import (
	"context"
	"sync"
	"testing"
	"time"

	pb "stratum/api/proto/stratum"
	"stratum/internal/index"
	"stratum/internal/types"
)

type warmHintMockIndexManager struct {
	*index.MockIndexManager
	mu                sync.Mutex
	shouldWarm        bool
	resident          bool
	regularBuilds     []int64
	replaceableBuilds []int64
	promotedBuilds    []int64
	buildCalledCh     chan struct{}
}

func (m *warmHintMockIndexManager) Resident(string, int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resident
}

func (m *warmHintMockIndexManager) PromoteBuild(_ string, versionID int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.resident {
		return false
	}
	m.promotedBuilds = append(m.promotedBuilds, versionID)
	return true
}

func (m *warmHintMockIndexManager) IndexExists(context.Context, string, int64) (bool, error) {
	return false, nil
}

func (m *warmHintMockIndexManager) TrySearchWithWarmHint(_ context.Context, _ string, _ int64, _ []float32, _ int) ([]types.SearchResult, bool, bool, error) {
	m.mu.Lock()
	warm := m.shouldWarm
	m.mu.Unlock()
	return []types.SearchResult{{ChunkID: "c1", Score: 0.9}}, true, warm, nil
}

func (m *warmHintMockIndexManager) TriggerBuild(_ context.Context, _ string, versionID int64) error {
	m.mu.Lock()
	m.regularBuilds = append(m.regularBuilds, versionID)
	m.mu.Unlock()
	select {
	case m.buildCalledCh <- struct{}{}:
	default:
	}
	return nil
}

func (m *warmHintMockIndexManager) TriggerBuildReplaceable(_ context.Context, _ string, versionID int64) error {
	m.mu.Lock()
	m.replaceableBuilds = append(m.replaceableBuilds, versionID)
	m.mu.Unlock()
	select {
	case m.buildCalledCh <- struct{}{}:
	default:
	}
	return nil
}

func TestQueryService_WarmHintSkipsBuildAndUsesReplaceableForActive(t *testing.T) {
	ctx := context.Background()
	h := newQuerySvcHarness(t)
	kbID, v1 := h.setupDurableDataWithoutIndex(t, map[string][]string{"doc-1": {"c1"}})
	if err := h.raftNode.ProposeRollback(ctx, kbID, v1); err != nil {
		t.Fatalf("ProposeRollback: %v", err)
	}

	mockIM := &warmHintMockIndexManager{
		MockIndexManager: h.indexMgr,
		shouldWarm:       false,
		buildCalledCh:    make(chan struct{}, 4),
	}
	h.svc.indexManager = mockIM

	// 1. shouldWarm=false: query succeeds and triggers NO background build.
	if _, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		Vector:          []float32{1, 0},
		TopK:            1,
	}); err != nil {
		t.Fatalf("Query(shouldWarm=false): %v", err)
	}
	select {
	case <-mockIM.buildCalledCh:
		t.Fatalf("expected no background build when shouldWarm=false")
	case <-time.After(100 * time.Millisecond):
	}

	// 2. shouldWarm=true + implicit active query -> TriggerBuildReplaceable.
	mockIM.mu.Lock()
	mockIM.shouldWarm = true
	mockIM.mu.Unlock()
	if _, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		Vector:          []float32{1, 0},
		TopK:            1,
	}); err != nil {
		t.Fatalf("Query(active, shouldWarm=true): %v", err)
	}
	select {
	case <-mockIM.buildCalledCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected TriggerBuildReplaceable to be called for active query")
	}

	// 3. shouldWarm=true + pinned version query -> regular TriggerBuild (non-replaceable).
	pinned := v1
	if _, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &pinned,
		Vector:          []float32{1, 0},
		TopK:            1,
	}); err != nil {
		t.Fatalf("Query(pinned, shouldWarm=true): %v", err)
	}
	select {
	case <-mockIM.buildCalledCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected TriggerBuild to be called for pinned version query")
	}

	mockIM.mu.Lock()
	if len(mockIM.replaceableBuilds) != 1 || mockIM.replaceableBuilds[0] != v1 {
		mockIM.mu.Unlock()
		t.Fatalf("replaceableBuilds = %v, want [%d]", mockIM.replaceableBuilds, v1)
	}
	if len(mockIM.regularBuilds) != 1 || mockIM.regularBuilds[0] != v1 {
		mockIM.mu.Unlock()
		t.Fatalf("regularBuilds = %v, want [%d]", mockIM.regularBuilds, v1)
	}
	// 4. Pinned query while a replaceable build is already in flight (Resident=true,
	// shouldWarm=false as returned by TrySearchWithWarmHint's loading branch) must
	// still promote it to non-replaceable synchronously without starting a new build.
	mockIM.resident = true
	mockIM.shouldWarm = false
	mockIM.mu.Unlock()
	if _, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: kbID,
		VersionId:       &pinned,
		Vector:          []float32{1, 0},
		TopK:            1,
	}); err != nil {
		t.Fatalf("Query(pinned, resident): %v", err)
	}
	mockIM.mu.Lock()
	defer mockIM.mu.Unlock()
	if len(mockIM.promotedBuilds) != 1 || mockIM.promotedBuilds[0] != v1 {
		t.Fatalf("promotedBuilds = %v, want [%d]", mockIM.promotedBuilds, v1)
	}
}
