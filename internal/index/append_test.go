package index

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// writeFile writes content to path, creating parent directories. Used to put
// a base artifact on disk by hand: the mock vecstore's Save does not touch
// the filesystem, while appendBase treats the files as the fact.
func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// appendTestCase wires an IndexManager with a parent link (v2 -> v1) and one
// artifact directory, for the §8.6(c) tests below.
func appendTestCase(t *testing.T, ds *docSource) (*mockVectorIndexClient, *IndexManagerImpl) {
	t.Helper()
	return appendTestCaseWith(t, ds, 0)
}

// appendTestCaseWith is appendTestCase with an explicit AppendMaxDeadRatio
// (0 = the default).
func appendTestCaseWith(t *testing.T, ds *docSource, maxDeadRatio float64) (*mockVectorIndexClient, *IndexManagerImpl) {
	t.Helper()
	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:        4,
		LoadWaitTimeout:    5 * time.Second,
		IndexDataDir:       t.TempDir(),
		AppendMaxDeadRatio: maxDeadRatio,
		// §8.6a is what makes a build graph-free, and it is off unless a threshold
		// is set — so the shape tests need one. buildParentThenChildWith asks for a
		// graph-free build by ageing the version, which only reads cold if the
		// policy is on.
		ColdThreshold: time.Minute,
	}, WithVersionParentGetter(func(_ context.Context, _ string, versionID int64) (int64, error) {
		if versionID == 2 {
			return 1, nil
		}
		return 0, nil
	}))
	return vc, im
}

// buildParentThenChild builds v1, puts its artifact on disk, then builds v2
// (both graphed).
func buildParentThenChild(t *testing.T, im *IndexManagerImpl) {
	t.Helper()
	buildParentThenChildWith(t, im, false)
}

// buildParentThenChildWith is buildParentThenChild with an explicit shape.
//
// The shape is now a consequence of the access record rather than a separate
// entry point (§8.6a is decided at build time by coldShapeFor), so asking for a
// graph-free build means making the version look cold first — here, by stamping a
// last-query time far enough in the past.
func buildParentThenChildWith(t *testing.T, im *IndexManagerImpl, graphFree bool) {
	t.Helper()
	build := func(versionID int64) {
		if graphFree {
			im.mu.Lock()
			im.lastSearch[indexKey{"kb-1", versionID}] = time.Now().Add(-time.Hour)
			im.mu.Unlock()
		}
		err := im.TriggerBuild(context.Background(), "kb-1", versionID)
		if err != nil {
			t.Fatalf("TriggerBuild v%d (graph_free=%v): %v", versionID, graphFree, err)
		}
		waitIndexLoaded(t, im, "kb-1", versionID)
	}
	build(1)
	writeFile(t, im.indexPath("kb-1", 1), "base-index")
	writeFile(t, im.sidecarPath("kb-1", 1), "base-sidecar")
	build(2)
}

// §8.6(c) 的复用判据过去只认内存记录（`builtGraphFree`），而那个映射只有
// **自己构建过**父产物的节点才写过 —— 于是 §8.4 分发来的父产物在 3 副本里有
// 2 份永远不复用、静默整份重建。形状行本来就随产物一起走（vecstore 的 Save 写进
// `.index.ids`，加载时还会与文件实际形状交叉校验），所以判据改为"内存优先、
// sidecar 回退"。这条测试构造的正是以前测不到的场景：产物在磁盘上，而本进程
// 从未构建过它。
func TestIndexManager_BuildReusesAParentThisNodeNeverBuilt(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-b", []string{"chunk-b"}, map[string][]float32{"chunk-b": {0.5, 0.5}})

	vc, im := appendTestCase(t, ds)
	// v1 的产物在磁盘上（含形状行），但这个进程从未构建它 —— §8.4 交接后的样子。
	gcArtifact(t, im.cfg.IndexDataDir, "kb-1", 1,
		append(gcHeader(), "graph_free 0"), []string{"chunk-a"})
	im.mu.Lock()
	_, known := im.builtGraphFree[indexKey{"kb-1", 1}]
	im.mu.Unlock()
	if known {
		t.Fatal("precondition: this manager must have no in-memory record for v1")
	}
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 1 // v1 holds chunk-a
	vc.mu.Unlock()

	if err := im.TriggerBuild(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuild v2: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 2)

	vc.mu.Lock()
	loadCalls, buildCalls, basePath := vc.loadForAppendCalls, vc.buildCalls, vc.lastLoadForAppendPath
	vc.mu.Unlock()

	if loadCalls != 1 {
		t.Fatalf("LoadForAppend calls = %d, want 1: the parent's artifact is on disk AND its sidecar "+
			"records the shape, so §8.6(c) must reuse it even though this node never built it", loadCalls)
	}
	if want := im.indexPath("kb-1", 1); basePath != want {
		t.Fatalf("base path = %q, want the parent's artifact %q", basePath, want)
	}
	if buildCalls != 0 {
		t.Fatalf("Build calls = %d, want 0 — a full rebuild here is exactly the silent cost this "+
			"case exists to keep out", buildCalls)
	}
}

// 反面：sidecar 没有形状行（§8.6a 之前的产物）→ 形状仍然未知 → 保持保守，
// 整份重建。放宽的只是"从哪里读形状"，不是"读不到也要复用"。
func TestIndexManager_BuildRebuildsWhenTheParentSidecarHasNoShapeLine(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-b", []string{"chunk-b"}, map[string][]float32{"chunk-b": {0.5, 0.5}})

	vc, im := appendTestCase(t, ds)
	gcArtifact(t, im.cfg.IndexDataDir, "kb-1", 1, gcHeader(), []string{"chunk-a"}) // 无 graph_free 行
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 1
	vc.mu.Unlock()

	if err := im.TriggerBuild(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuild v2: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 2)

	vc.mu.Lock()
	loadCalls, buildCalls := vc.loadForAppendCalls, vc.buildCalls
	vc.mu.Unlock()
	if loadCalls != 0 {
		t.Fatalf("LoadForAppend calls = %d, want 0: an unrecorded shape must not be reused", loadCalls)
	}
	if buildCalls != 1 {
		t.Fatalf("Build calls = %d, want 1 (the conservative full rebuild)", buildCalls)
	}
}

// shapeGraphFree 两个来源的优先级：内存记录只由本节点自己的构建写入，那里必然
// 正确，优先；sidecar 是"本节点没构建过"时的回退；两者都没有即未知（保守）。
func TestShapeGraphFree_MemoryFirstThenSidecarThenUnknown(t *testing.T) {
	ds := newDocSource()
	_, im := appendTestCase(t, ds)

	// 只有 sidecar，且它说 graph_free=1 → 回退读盘。
	gcArtifact(t, im.cfg.IndexDataDir, "kb-1", 5, append(gcHeader(), "graph_free 1"), []string{"chunk-a"})
	if gf, known := im.shapeGraphFree("kb-1", 5); !known || !gf {
		t.Fatalf("sidecar fallback: got (graphFree=%v, known=%v), want (true, true)", gf, known)
	}
	// 内存记录在时以它为准，即使与 sidecar 相反。
	im.mu.Lock()
	im.builtGraphFree[indexKey{"kb-1", 5}] = false // graphed
	im.mu.Unlock()
	if gf, known := im.shapeGraphFree("kb-1", 5); !known || gf {
		t.Fatalf("in-memory record must win: got (graphFree=%v, known=%v), want (false, true)", gf, known)
	}
	// 两者都没有（如 §8.6a 之前的产物）→ 未知。
	if gf, known := im.shapeGraphFree("kb-1", 6); known {
		t.Fatalf("no record and no sidecar: got (graphFree=%v, known=%v), want known=false", gf, known)
	}
}

// §8.6(c)：v2 = v1 + 新增 chunk，且 v1 的产物还在本节点 —— 这时 v2 应当以
// v1 的产物为起点，只对 delta 追加，而不是整份重建。
func TestIndexManager_BuildReusesParentArtifactOnPureAppend(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-b", []string{"chunk-b"}, map[string][]float32{"chunk-b": {0.5, 0.5}})

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 1 // v1 holds chunk-a
	vc.mu.Unlock()
	buildParentThenChild(t, im)

	vc.mu.Lock()
	loadCalls := vc.loadForAppendCalls
	basePath := vc.lastLoadForAppendPath
	buildCalls := vc.buildCalls
	payloads := vc.addedChunkIDs
	vc.mu.Unlock()

	if loadCalls != 1 {
		t.Fatalf("LoadForAppend calls = %d, want 1", loadCalls)
	}
	if want := im.indexPath("kb-1", 1); basePath != want {
		t.Fatalf("base path = %q, want the parent's artifact %q", basePath, want)
	}
	if buildCalls != 1 {
		t.Fatalf("Build calls = %d, want 1 (v1 only): v2 must not rebuild from scratch", buildCalls)
	}
	if len(payloads) != 1 || len(payloads[0]) != 1 || payloads[0][0] != "chunk-b" {
		t.Fatalf("AddChunks payloads = %v, want exactly the delta [chunk-b]", payloads)
	}
}

// 本版本没有新增 chunk（只是父版本的子集）时不做复用：那顶多是一次拷贝，
// 而若还删了东西，死向量会一起被继承下来。直接整份重建。
func TestIndexManager_BuildRebuildsWhenThereIsNothingToAppend(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(1, "doc-b", []string{"chunk-b"}, map[string][]float32{"chunk-b": {0.5, 0.5}})
	ds.addDoc(2, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 2
	vc.mu.Unlock()
	buildParentThenChild(t, im)

	vc.mu.Lock()
	loadCalls := vc.loadForAppendCalls
	buildCalls := vc.buildCalls
	vc.mu.Unlock()

	if loadCalls != 0 {
		t.Fatalf("LoadForAppend calls = %d, want 0: nothing to append, so no reuse", loadCalls)
	}
	if buildCalls != 2 {
		t.Fatalf("Build calls = %d, want 2 (v1 and v2 both from scratch)", buildCalls)
	}
}

// §8.6(c) 的删除场景（小量）：HNSW 删不掉向量，被删文档的向量会以"墓碑"形式
// 留在产物里（查询路径会把它们的结果滤掉，代价是内存与候选名额）。删除不多时
// 增量仍然划算 —— 这正是本轮放开的场景。
func TestIndexManager_BuildReusesParentArtifactWhenDeletionsAreSmall(t *testing.T) {
	ds := newDocSource()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		ds.addDoc(1, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}
	// v2 删掉 doc-e，新增 doc-f：delta = [chunk-f]，墓碑 1 个 / 共 6 个 ≈ 0.17。
	for _, name := range []string{"a", "b", "c", "d", "f"} {
		ds.addDoc(2, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 5 // v1 holds chunk-a..e
	vc.mu.Unlock()
	buildParentThenChild(t, im)

	vc.mu.Lock()
	loadCalls := vc.loadForAppendCalls
	buildCalls := vc.buildCalls
	payloads := vc.addedChunkIDs
	vc.mu.Unlock()

	if loadCalls != 1 {
		t.Fatalf("LoadForAppend calls = %d, want 1: a small deletion must not force a rebuild", loadCalls)
	}
	if buildCalls != 1 {
		t.Fatalf("Build calls = %d, want 1 (v1 only)", buildCalls)
	}
	if len(payloads) != 1 || len(payloads[0]) != 1 || payloads[0][0] != "chunk-f" {
		t.Fatalf("AddChunks payloads = %v, want exactly the delta [chunk-f]", payloads)
	}
}

// 删除太多（墓碑占比超过阈值）时改用全量重建 —— 否则产物里大半是永远查不到
// 的死向量，白占内存与 top-K 候选名额。
func TestIndexManager_BuildRebuildsWhenTombstonesExceedRatio(t *testing.T) {
	ds := newDocSource()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		ds.addDoc(1, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}
	// v2 只留 doc-a，新增 doc-f/g/h：delta 3 个，墓碑 4 个 / 共 8 个 = 0.5。
	for _, name := range []string{"a", "f", "g", "h"} {
		ds.addDoc(2, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 5
	vc.mu.Unlock()
	buildParentThenChild(t, im)

	vc.mu.Lock()
	loadCalls := vc.loadForAppendCalls
	buildCalls := vc.buildCalls
	vc.mu.Unlock()

	if loadCalls != 1 {
		t.Fatalf("LoadForAppend calls = %d, want 1 (the base is loaded, then judged)", loadCalls)
	}
	if buildCalls != 2 {
		t.Fatalf("Build calls = %d, want 2: too many tombstones must trigger a full rebuild", buildCalls)
	}
}

// 阈值可关（1.0 = 不检查）：即使墓碑很多也照常增量。用于"重建代价远高于内存"
// 的部署取舍。
func TestIndexManager_BuildReusesDespiteTombstonesWhenRatioDisabled(t *testing.T) {
	ds := newDocSource()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		ds.addDoc(1, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}
	for _, name := range []string{"a", "f", "g", "h"} {
		ds.addDoc(2, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}

	vc, im := appendTestCaseWith(t, ds, 1.0)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 5
	vc.mu.Unlock()
	buildParentThenChild(t, im)

	vc.mu.Lock()
	buildCalls := vc.buildCalls
	payloads := vc.addedChunkIDs
	vc.mu.Unlock()

	if buildCalls != 1 {
		t.Fatalf("Build calls = %d, want 1 (v1 only): the ratio check is disabled", buildCalls)
	}
	want := map[string]bool{"chunk-f": true, "chunk-g": true, "chunk-h": true}
	if len(payloads) != 1 || len(payloads[0]) != len(want) {
		t.Fatalf("AddChunks payloads = %v, want one batch of the 3 delta chunks", payloads)
	}
	for _, id := range payloads[0] {
		if !want[id] {
			t.Fatalf("unexpected chunk %q in the append payload %v", id, payloads)
		}
	}
}

// 增量只是优化：起点加载失败时必须回退到全量构建，而不是让版本构建失败。
func TestIndexManager_BuildFallsBackWhenAppendReuseFails(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-b", []string{"chunk-b"}, map[string][]float32{"chunk-b": {0.5, 0.5}})

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendErr = status.Error(codes.Internal, "base artifact unreadable")
	vc.mu.Unlock()

	buildParentThenChild(t, im) // 必须仍然成功（回退到全量）

	vc.mu.Lock()
	loadCalls := vc.loadForAppendCalls
	buildCalls := vc.buildCalls
	vc.mu.Unlock()

	if loadCalls != 1 {
		t.Fatalf("LoadForAppend calls = %d, want 1 (one failed attempt)", loadCalls)
	}
	if buildCalls != 2 {
		t.Fatalf("Build calls = %d, want 2: after the reuse failed, v2 rebuilds from scratch", buildCalls)
	}
	if !im.IsLoaded("kb-1", 2) {
		t.Fatal("v2 must be READY even though the reuse failed")
	}
}

// 重启后没有父版本的形态记录：不确定它是不是本次想要的形态，保守选择重建
// （复用错形态会产出形态不符的产物）。
func TestIndexManager_BuildSkipsReuseWhenParentShapeIsUnknown(t *testing.T) {
	ds := newDocSource()
	ds.addDoc(1, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-a", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.5, 0.5}})
	ds.addDoc(2, "doc-b", []string{"chunk-b"}, map[string][]float32{"chunk-b": {0.5, 0.5}})

	vc, im := appendTestCase(t, ds)

	// Put the parent's artifact on disk *without* building it here, which is
	// what a restarted node sees.
	writeFile(t, im.indexPath("kb-1", 1), "base-index")
	writeFile(t, im.sidecarPath("kb-1", 1), "base-sidecar")

	if err := im.TriggerBuild(context.Background(), "kb-1", 2); err != nil {
		t.Fatalf("TriggerBuild v2: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 2)

	vc.mu.Lock()
	loadCalls := vc.loadForAppendCalls
	buildCalls := vc.buildCalls
	vc.mu.Unlock()

	if loadCalls != 0 {
		t.Fatalf("LoadForAppend calls = %d, want 0: an unknown base shape must not be reused", loadCalls)
	}
	if buildCalls != 1 {
		t.Fatalf("Build calls = %d, want 1 (v2 from scratch)", buildCalls)
	}
}

// §8.6(c) 删除场景的快路径：**免图**形态可以真删（faiss 压缩 IndexFlatCodes），
// 所以增量时把"本版本不再需要的 chunk"直接交给 vecstore 删掉，而不是留成墓碑
// 等阈值触发重建。
func TestIndexManager_BuildRemovesDeadChunksFromGraphFreeIndex(t *testing.T) {
	ds := newDocSource()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		ds.addDoc(1, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}
	// v2 删掉 doc-e，新增 doc-f（两个版本都是免图形态）。
	for _, name := range []string{"a", "b", "c", "d", "f"} {
		ds.addDoc(2, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 5 // v1 holds chunk-a..e
	vc.mu.Unlock()
	buildParentThenChildWith(t, im, true)

	vc.mu.Lock()
	removeCalls := vc.removeChunksCalls
	removed := append([]string(nil), vc.removedChunkIDs...)
	buildCalls := vc.buildCalls
	payloads := vc.addedChunkIDs
	vc.mu.Unlock()

	if removeCalls != 1 {
		t.Fatalf("RemoveChunks calls = %d, want 1 (a graph-free base can really delete)", removeCalls)
	}
	if len(removed) != 1 || removed[0] != "chunk-e" {
		t.Fatalf("removed chunk ids = %v, want exactly [chunk-e] (the deletion of this step)", removed)
	}
	if buildCalls != 1 {
		t.Fatalf("Build calls = %d, want 1 (v1 only): the reuse must still happen", buildCalls)
	}
	if len(payloads) != 1 || len(payloads[0]) != 1 || payloads[0][0] != "chunk-f" {
		t.Fatalf("AddChunks payloads = %v, want exactly the delta [chunk-f]", payloads)
	}
}

// 带图形态不能真删（faiss 对 HNSW 没有 remove_ids）：同样的删除场景下不调
// RemoveChunks，墓碑留着，由阈值判定兜底。
func TestIndexManager_BuildDoesNotRemoveChunksForGraphedIndex(t *testing.T) {
	ds := newDocSource()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		ds.addDoc(1, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}
	for _, name := range []string{"a", "b", "c", "d", "f"} {
		ds.addDoc(2, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 5
	vc.mu.Unlock()
	buildParentThenChildWith(t, im, false) // graphed

	vc.mu.Lock()
	removeCalls := vc.removeChunksCalls
	loadCalls := vc.loadForAppendCalls
	buildCalls := vc.buildCalls
	vc.mu.Unlock()

	if removeCalls != 0 {
		t.Fatalf("RemoveChunks calls = %d, want 0: HNSW cannot remove vectors", removeCalls)
	}
	if loadCalls != 1 || buildCalls != 1 {
		t.Fatalf("LoadForAppend=%d Build=%d, want 1/1: the reuse still happens, tombstones stay", loadCalls, buildCalls)
	}
}

// 真删失败也只是回退：删不掉（例如 vecstore 拒绝）时整份重建，版本构建照样成功。
func TestIndexManager_BuildFallsBackWhenRemoveChunksFails(t *testing.T) {
	ds := newDocSource()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		ds.addDoc(1, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}
	for _, name := range []string{"a", "b", "c", "d", "f"} {
		ds.addDoc(2, "doc-"+name, []string{"chunk-" + name}, map[string][]float32{"chunk-" + name: {0.5, 0.5}})
	}

	vc, im := appendTestCase(t, ds)
	vc.mu.Lock()
	vc.loadForAppendBaseNtotal = 5
	vc.removeChunksErr = status.Error(codes.FailedPrecondition, "index is sealed")
	vc.mu.Unlock()
	buildParentThenChildWith(t, im, true)

	vc.mu.Lock()
	removeCalls := vc.removeChunksCalls
	buildCalls := vc.buildCalls
	vc.mu.Unlock()

	if removeCalls != 1 {
		t.Fatalf("RemoveChunks calls = %d, want 1 (one failed attempt)", removeCalls)
	}
	if buildCalls != 2 {
		t.Fatalf("Build calls = %d, want 2: a failed removal falls back to a full rebuild", buildCalls)
	}
	if !im.IsLoaded("kb-1", 2) {
		t.Fatal("v2 must be READY even though the removal failed")
	}
}
