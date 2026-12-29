package index

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"stratum/internal/types"
	"stratum/testutil"
)

func TestIndexManager_TriggerBuildThenSearch(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a", "chunk-b"}, map[string][]float32{
		"chunk-a": {0.1, 0.2, 0.3},
		"chunk-b": {0.4, 0.5, 0.6},
	})

	cfg := IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		VecstoreAddr:    "unused", // we inject the client directly
	}
	im := newTestManager(t, vc, ds, cfg)

	// Register a callback to verify build completion
	var cbCalled atomic.Int32
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		cbCalled.Add(1)
		if status != types.IndexStatusReady {
			t.Errorf("expected READY, got %v", status)
		}
		return nil
	})

	err := im.TriggerBuild(context.Background(), "kb-1", 1)
	if err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}

	if !testutil.Eventually(5*time.Second, func() bool { return cbCalled.Load() > 0 }) {
		t.Fatal("build callback not received")
	}
	if cbCalled.Load() != 1 {
		t.Fatalf("expected callback to be called once, got %d", cbCalled.Load())
	}

	// Search should work now
	results, err := im.Search(context.Background(), "kb-1", 1, []float32{0.1, 0.2, 0.3}, 2)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(results) == 0 {
		t.Fatal("expected search results, got none")
	}
}

func TestIndexManager_TriggerBuildFailure(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.buildErr = errors.New("build explosion")

	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1}})

	cfg := IndexManagerConfig{
		LRUCapacity:         4,
		LoadWaitTimeout:     5 * time.Second,
		CallbackMaxRetries:  2,
		CallbackRetryBaseMS: 10,
	}
	im := newTestManager(t, vc, ds, cfg)

	var cbCalled atomic.Int32
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		cbCalled.Add(1)
		// 这个 mock 注入的是裸 error（不是 gRPC status），isTransientBuildErr 对
		// 它返回 false——重试没有意义，所以上报的是终态的 FAILED_PERMANENT，而不是
		// 会一直占着 PENDING 的 FAILED。断言 IsFailed() 保留用例本意（必须报告失败），
		// 不把「失败报成哪种形态」写死在这里。
		if !status.IsFailed() {
			t.Errorf("expected a failed status (FAILED or FAILED_PERMANENT), got %v", status)
		}
		return nil
	})

	err := im.TriggerBuild(context.Background(), "kb-1", 1)
	if err != nil {
		t.Fatalf("TriggerBuild should return immediately: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return cbCalled.Load() > 0 }) {
		t.Fatal("build callback not received")
	}
	if cbCalled.Load() != 1 {
		t.Fatalf("expected callback called once, got %d", cbCalled.Load())
	}
}

// TestIndexManager_BuildBatchesChunks 验证大批量构建会按字节预算分批：
// 第一批走 Build，后续批走 AddChunks，单条 RPC 载荷不超过预算。
func TestIndexManager_BuildBatchesChunks(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()

	// 每个 chunk 向量 2000 个 float32 ≈ 8000 字节，加上 chunk_id/字段头约
	// 8100 字节；2 MiB 预算下每批约 259 个，600 个 chunk 应切成 3 批。
	const numChunks = 600
	const vecDim = 2000
	chunkIDs := make([]string, numChunks)
	vectors := make(map[string][]float32, numChunks)
	vec := make([]float32, vecDim)
	for i := 0; i < numChunks; i++ {
		chunkID := fmt.Sprintf("chunk-%04d", i)
		chunkIDs[i] = chunkID
		vectors[chunkID] = vec
	}
	ds.addDoc(1, "doc-1", chunkIDs, vectors)

	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second, VecstoreAddr: "unused"})

	var cbCalled atomic.Int32
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		cbCalled.Add(1)
		if status != types.IndexStatusReady {
			t.Errorf("expected READY, got %v", status)
		}
		return nil
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return cbCalled.Load() > 0 }) {
		t.Fatal("build callback not received")
	}
	if cbCalled.Load() != 1 {
		t.Fatalf("expected callback called once, got %d", cbCalled.Load())
	}

	vc.mu.Lock()
	buildCalls := vc.buildCalls
	addCalls := vc.addChunksCalls
	totalChunks := len(vc.built[indexKey{kbID: "kb-1", versionID: 1}])
	vc.mu.Unlock()

	if buildCalls != 1 {
		t.Errorf("Build calls = %d, want 1 (first batch)", buildCalls)
	}
	if addCalls != 2 {
		t.Errorf("AddChunks calls = %d, want 2 (600 chunks in 3 batches)", addCalls)
	}
	if totalChunks != numChunks {
		t.Errorf("built chunk count = %d, want %d", totalChunks, numChunks)
	}
}

// TestIndexManager_BuildEmptyVersionDoesNotCallVecstore 固化空版本（无 chunk）
// 的构建契约：**不**向 vecstore 发 Build、也不 Save。
//
// 历史：这里曾经要求"空版本仍调一次 Build 建立索引条目"，但 vecstore 的
// AddChunksLocked 对空 batch 直接返回而不创建 Faiss 索引，于是随后的 Save
// 必然报 "no index has been built or loaded"，被当成可重试错误后进入 5 分钟
// 重试窗口，loading 标志长期占住，该版本上的查询全部以 index load timeout
// 失败。空版本没有可检索内容，构建在 Go 侧即算完成，查询由 tryBruteForce
// 直接回答空结果。
func TestIndexManager_BuildEmptyVersionDoesNotCallVecstore(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource() // 不添加任何 doc → ListDocIDs 返回空 → 无 chunk

	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second, VecstoreAddr: "unused"})

	var cbCalled atomic.Int32
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		cbCalled.Add(1)
		if status != types.IndexStatusReady {
			t.Errorf("expected READY, got %v", status)
		}
		return nil
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return cbCalled.Load() > 0 }) {
		t.Fatal("build callback not received")
	}
	if cbCalled.Load() != 1 {
		t.Fatalf("expected callback called once, got %d", cbCalled.Load())
	}

	vc.mu.Lock()
	buildCalls := vc.buildCalls
	addCalls := vc.addChunksCalls
	vc.mu.Unlock()

	if buildCalls != 0 {
		t.Errorf("Build calls = %d, want 0 (an empty version must not touch the vecstore: its empty Build creates no index, so the following Save would fail forever)", buildCalls)
	}
	if addCalls != 0 {
		t.Errorf("AddChunks calls = %d, want 0 (no chunks to append)", addCalls)
	}
}

// TestIndexManager_BuildReportsDocumentsWithoutChunks pins the diagnostic added
// after an embed-less cluster was found to be half-succeeding at writes.
//
// An empty build batch has two origins, and conflating them hid a real outage:
//
//   - the version has no documents at all — normal, and the empty version
//     deliberately never touches the vecstore;
//   - the version HAS documents but nothing produced a chunk — splitting yielded
//     nothing, or every embedding failed without failing its caller.
//
// The second one used to log the same Info line as the first. So with embed
// unreachable, writes were half-successful — version committed, data never
// landed, index stuck PENDING, queries refused with FailedPrecondition — and the
// log showed one innocuous-looking "nothing to build". It has to be an Error.
func TestIndexManager_BuildReportsDocumentsWithoutChunks(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	// 文档在,但一个 chunk 都没产出。
	ds.addDoc(1, "doc-1", nil, nil)

	core, logs := observer.New(zapcore.ErrorLevel)
	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second, VecstoreAddr: "unused"})
	im.logger = zap.New(core)

	var cbCalled atomic.Int32
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		cbCalled.Add(1)
		return nil
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return cbCalled.Load() > 0 }) {
		t.Fatal("build callback not received")
	}
	if cbCalled.Load() != 1 {
		t.Fatalf("expected the build callback once, got %d", cbCalled.Load())
	}

	found := false
	for _, e := range logs.All() {
		if e.Level == zapcore.ErrorLevel && strings.Contains(e.Message, "produced no chunks") {
			found = true
		}
	}
	if !found {
		t.Error("a version with documents but no chunks must be reported at Error — that is where a half-successful write becomes visible")
	}
}

// TestIndexManager_BuildEmptyVersionStaysInfo is the other side of the same
// branch: a genuinely empty version is routine and must not be alarming.
func TestIndexManager_BuildEmptyVersionStaysInfo(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource() // 无文档

	core, logs := observer.New(zapcore.ErrorLevel)
	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second, VecstoreAddr: "unused"})
	im.logger = zap.New(core)

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	waitForNoBuildsInFlight(t, im)

	if n := logs.Len(); n != 0 {
		t.Errorf("an empty version is routine, want no Error logs, got %d: %v", n, logs.All())
	}
}

// TestIndexManager_DocumentsWithoutChunksIsNeverReportedReady pins H7 of
// docs/参考/code-review-2026-10-18.md.
//
// "Has documents but produced no chunks" is a half-successful write: the version
// was committed, its data never landed. The build used to report it as SUCCEEDED —
// status stayed READY, the version went into `loaded`, and the control layer was
// told this node serves it. Nothing existed in vecstore, so every query was a
// `loaded` hit that failed with ErrIndexNotReady, and because the version was in
// `loaded` the lazy rebuild path could not fire either: unqueryable here, and
// routed here anyway.
func TestIndexManager_DocumentsWithoutChunksIsNeverReportedReady(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", nil, nil) // document present, zero chunks

	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second, VecstoreAddr: "unused"})
	im.logger = zap.NewNop()

	var reported atomic.Value
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		reported.Store(status)
		return nil
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return reported.Load() != nil }) {
		t.Fatal("the build never reported an outcome")
	}
	if got := reported.Load().(types.IndexStatus); got == types.IndexStatusReady {
		t.Errorf("build reported %v for a version with documents and no chunks", got)
	}
	if im.IsLoaded("kb-1", 1) {
		t.Error("the version was inserted into `loaded`, which short-circuits the lazy rebuild path and makes it permanently unqueryable here")
	}
}
