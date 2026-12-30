package index

import (
	"context"
	"fmt"
	"hash/crc32"
	"testing"
	"time"

	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/types"
)

// §8.6a: deciding "is this version cold?" is a question about query
// traffic, so the record must survive in-memory eviction and be dropped
// only when the version/KB is really gone.
func TestIndexManager_LastAccessTracking(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	for v := int64(1); v <= 2; v++ {
		ds.addDoc(v, fmt.Sprintf("doc-%d", v), []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})
	}

	cfg := IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
	}
	im := newTestManager(t, vc, ds, cfg)

	for v := int64(1); v <= 2; v++ {
		if err := im.TriggerBuild(context.Background(), "kb-1", v); err != nil {
			t.Fatalf("TriggerBuild v=%d failed: %v", v, err)
		}
	}
	waitForNoBuildsInFlight(t, im)

	// A build seeds a baseline — the version is known here, but its
	// recorded time is the build, not a query.
	if _, ok := im.LastAccess("kb-1", 1); !ok {
		t.Fatal("a build must give the cold policy a baseline for the version")
	}
	// A version this process has neither searched nor built is unknown to
	// the policy (and therefore never reshaped).
	if _, ok := im.LastAccess("kb-1", 99); ok {
		t.Fatal("an unknown version must have no access record")
	}

	before := time.Now()
	if _, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 1); err != nil {
		t.Fatalf("Search v=1 failed: %v", err)
	}
	after := time.Now()
	ts, ok := im.LastAccess("kb-1", 1)
	if !ok {
		t.Fatal("Search must record an access for the searched version")
	}
	if ts.Before(before) || ts.After(after) {
		t.Fatalf("recorded access %v outside [%v, %v]", ts, before, after)
	}

	// Eviction is an in-memory decision; the version itself is still
	// reachable, so its access history must stay.
	if err := im.Evict(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("Evict failed: %v", err)
	}
	if _, ok := im.LastAccess("kb-1", 1); !ok {
		t.Fatal("Evict must not forget the access record")
	}

	if _, err := im.Search(context.Background(), "kb-1", 2, []float32{0.5, 0.5}, 1); err != nil {
		t.Fatalf("Search v=2 failed: %v", err)
	}

	// Discard drops exactly one version's record.
	if err := im.Discard(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("Discard failed: %v", err)
	}
	if _, ok := im.LastAccess("kb-1", 1); ok {
		t.Fatal("Discard must forget the discarded version's access record")
	}
	if _, ok := im.LastAccess("kb-1", 2); !ok {
		t.Fatal("Discard must not touch another version's access record")
	}

	// KB deletion drops every record of that KB.
	if err := im.DeleteFilesByKB(context.Background(), "kb-1"); err != nil {
		t.Fatalf("DeleteFilesByKB failed: %v", err)
	}
	if _, ok := im.LastAccess("kb-1", 2); ok {
		t.Fatal("DeleteFilesByKB must forget the KB's access records")
	}
}

// §8.6a: the SHAPE a build uses comes from this node's own access record, decided
// when something asks for the version.
//
// This used to be a background evaluator picking candidates on a timer. Deciding
// inside the build is what keeps §8.6(a) consistent with §8.6(b) — nothing is
// built that nobody asked for — and with §8.4 — a node the router does not route
// to has no queries, so under the old timer it would build artifacts no query
// could reach.
func TestIndexManager_ColdShapeIsChosenAtBuildTime(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	for v := int64(1); v <= 2; v++ {
		ds.addDoc(v, fmt.Sprintf("doc-%d", v), []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})
	}
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
		ColdThreshold:   time.Minute,
	})

	for v := int64(1); v <= 2; v++ {
		if err := im.TriggerBuild(context.Background(), "kb-1", v); err != nil {
			t.Fatalf("TriggerBuild v=%d failed: %v", v, err)
		}
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	waitIndexLoaded(t, im, "kb-1", 2)

	// Freshly built versions were never searched, but the build itself seeds their
	// access record, so neither is cold yet — and both therefore carry a graph.
	im.mu.Lock()
	fresh1 := im.builtGraphFree[indexKey{"kb-1", 1}]
	fresh2 := im.builtGraphFree[indexKey{"kb-1", 2}]
	im.mu.Unlock()
	if fresh1 || fresh2 {
		t.Fatalf("freshly built versions must keep their graph (v1 free=%v, v2 free=%v)", fresh1, fresh2)
	}

	// Age version 1 by hand: nothing has asked about it for an hour. The NEXT
	// build of it is the one that should notice.
	im.mu.Lock()
	im.lastSearch[indexKey{"kb-1", 1}] = time.Now().Add(-time.Hour)
	im.mu.Unlock()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild v=1 failed: %v", err)
	}
	waitGraphFreeShape(t, im, "kb-1", 1)

	vc.mu.Lock()
	quantizer := vc.lastBuildQuantizer
	graphFree := vc.lastBuildRequest.GetGraphFree()
	vc.mu.Unlock()
	if quantizer != vecstorepb.QuantizerTypeProto_QUANTIZER_FP16 || !graphFree {
		t.Fatalf("a build of a cold version must ask for the graph-free variant, got %v", quantizer)
	}

	// The hot version keeps its graph: a build of it must not be reshaped.
	im.mu.Lock()
	hot := im.builtGraphFree[indexKey{"kb-1", 2}]
	im.mu.Unlock()
	if hot {
		t.Fatal("the version that was not cold must keep its HNSW graph")
	}
}

// §8.6a: a graph-free version that is queried again gets its graph back, and the
// check has to read the PREVIOUS query time — the reheat runs before Search
// stamps "now".
func TestIndexManager_QueryingAGraphFreeVersionRestoresItsGraph(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
		ColdThreshold:   time.Minute,
	})

	// Build it cold, then note the shape.
	im.mu.Lock()
	im.lastSearch[indexKey{"kb-1", 1}] = time.Now().Add(-time.Hour)
	im.mu.Unlock()
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	waitGraphFreeShape(t, im, "kb-1", 1)

	// Nothing has queried it for an hour, so a query now must NOT reheat: one
	// query is not "hot". (The threshold's other half is the bar.)
	if _, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 1); err != nil {
		t.Fatalf("Search: %v", err)
	}
	im.mu.Lock()
	firstShape := im.builtGraphFree[indexKey{"kb-1", 1}]
	im.mu.Unlock()
	if !firstShape {
		t.Fatal("a single query after an hour of silence must not restore the graph on its own")
	}

	// Now it has been queried within half the threshold, so the next query is
	// inside the reheat window and restores the graph.
	if _, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 1); err != nil {
		t.Fatalf("Search: %v", err)
	}
	waitGraphHotShape(t, im, "kb-1", 1)
}

// §8.4's first real reuse point: a build of a cold version is an ordinary build,
// so it reports through the same BuildCompleteCallback that drives index
// distribution — the replicas replace their copy of the artifact without any new
// plumbing.
func TestIndexManager_ColdRebuildReportsThroughBuildCallback(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		ColdThreshold:   time.Minute,
	})

	reports := make(chan types.IndexStatus, 4)
	im.RegisterBuildCallback(func(_ string, _ int64, status types.IndexStatus) error {
		reports <- status
		return nil
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	select {
	case <-reports: // the initial build
	case <-time.After(5 * time.Second):
		t.Fatal("the initial build never reported completion")
	}

	// Age it, then ask for it again: the second build is the cold one, and it has
	// to report READY like any other — that report is what refreshes the replicas.
	im.mu.Lock()
	im.lastSearch[indexKey{"kb-1", 1}] = time.Now().Add(-time.Hour)
	im.mu.Unlock()
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	waitGraphFreeShape(t, im, "kb-1", 1)

	select {
	case status := <-reports:
		if status != types.IndexStatusReady {
			t.Fatalf("a cold rebuild must report READY so distribution refreshes the replicas, got %v", status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cold rebuild never reported completion, so replicas would keep the hot artifact")
	}
}

// §8.6a: a version that only ever arrived from another node must still be
// visible to the cold policy — it is "received here", which is a baseline
// just like "built here".
func TestIndexManager_InstallIndexSeedsTheShapeBaseline(t *testing.T) {
	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, newDocSource(), IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
		ColdThreshold:   time.Minute,
	})

	// The mock vecstore, like the real one, refuses to Load an index it has
	// never built.
	vc.mu.Lock()
	vc.built[indexKey{"kb-1", 7}] = nil
	vc.mu.Unlock()

	if err := im.InstallIndex(context.Background(), "kb-1", 7, []byte("index-bytes"), []byte("sidecar")); err != nil {
		t.Fatalf("InstallIndex failed: %v", err)
	}
	if _, ok := im.LastAccess("kb-1", 7); !ok {
		t.Fatal("receiving an artifact must give the shape decision a baseline for the version")
	}

	// Age it: a later build of this version may now choose the graph-free shape
	// instead of keeping whatever was shipped.
	im.mu.Lock()
	im.lastSearch[indexKey{"kb-1", 7}] = time.Now().Add(-time.Hour)
	im.mu.Unlock()
	if !im.coldShapeFor(context.Background(), "kb-1", 7) {
		t.Fatal("a received artifact that has gone unqueried for an hour must be rebuilt graph-free")
	}
}

// A replica that RECEIVES an artifact must report it READY on itself, exactly as
// the builder does.
//
// The report is what puts this node into the version's IndexReadyNodes, and
// §8.6(d)'s rolling cleanup asks the control layer "how many OTHER replicas still
// serve this version?" before taking one out of service. Under §8.4 ("build once,
// distribute N") every replica but the builder gets its artifact this way, so
// without this report the count stays at 1 forever — measured on the 3+3 cluster
// as `index: gc: skipping collection — too few replicas would remain serving
// (others_serving=0, minimum_required=2)` on a version all three replicas were
// serving, i.e. collection could never start anywhere.
func TestIndexManager_InstallIndexReportsReadyOnThisNode(t *testing.T) {
	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, newDocSource(), IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
	})

	// The mock vecstore, like the real one, refuses to Load an index it has never
	// built.
	vc.mu.Lock()
	vc.built[indexKey{"kb-1", 7}] = nil
	vc.mu.Unlock()

	type report struct {
		kbID      string
		versionID int64
		status    types.IndexStatus
	}
	got := make(chan report, 2)
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		got <- report{kbID, versionID, status}
		return nil
	})

	if err := im.InstallIndex(context.Background(), "kb-1", 7, []byte("index-bytes"), []byte("sidecar")); err != nil {
		t.Fatalf("InstallIndex failed: %v", err)
	}

	select {
	case r := <-got:
		if r.kbID != "kb-1" || r.versionID != 7 || r.status != types.IndexStatusReady {
			t.Fatalf("callback = %+v, want kb-1/7/READY", r)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a received artifact must be reported READY on this node: the control layer's serving count, which §8.6(d) consults before collecting, depends on it")
	}
}

// §8.6a: the shape travels with the artifact, so a replica that receives a
// graph-free one can see what it got. Without that record every received
// graph-free artifact looks "not reshaped yet" and is rebuilt — and
// redistributed — into the very shape it already has.
func TestIndexManager_InstallIndexRecordsShippedShape(t *testing.T) {
	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, newDocSource(), IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
		ColdThreshold:   time.Minute,
	})

	vc.mu.Lock()
	vc.built[indexKey{"kb-1", 7}] = nil
	vc.mu.Unlock()

	payload := []byte("index-bytes")
	crc := crc32.Checksum(payload, sidecarCastagnoliTable)
	shapeSidecar := []byte(fmt.Sprintf("stratum-index-1\n2\n0\n%d\ngraph_free 1\n", crc))
	if err := im.InstallIndex(context.Background(), "kb-1", 7, payload, shapeSidecar); err != nil {
		t.Fatalf("InstallIndex failed: %v", err)
	}
	if graphFree, known := im.artifactGraphFree("kb-1", 7); !known || !graphFree {
		t.Fatalf("the shipped shape must be readable from the sidecar, got graphFree=%v known=%v", graphFree, known)
	}

	// Long idle: a build now would still choose graph-free, and there is nothing to
	// reheat — the artifact already has the shape the idle version wants.
	im.mu.Lock()
	im.lastSearch[indexKey{"kb-1", 7}] = time.Now().Add(-time.Hour)
	im.mu.Unlock()
	if !im.coldShapeFor(context.Background(), "kb-1", 7) {
		t.Fatal("a graph-free artifact idle for an hour must keep the graph-free shape")
	}
	if im.needsReshape("kb-1", 7) {
		t.Fatal("an idle graph-free artifact must not reheat: one shape already fits it")
	}

	// Queried again: that is the reheat direction, and it is the OPPOSITE answer
	// from coldShapeFor — which is the hysteresis, expressed in one place.
	im.mu.Lock()
	im.lastSearch[indexKey{"kb-1", 7}] = time.Now()
	im.mu.Unlock()
	if !im.needsReshape("kb-1", 7) {
		t.Fatal("a graph-free artifact queried again within half the threshold must reheat")
	}
	if im.coldShapeFor(context.Background(), "kb-1", 7) {
		t.Fatal("a version queried just now must not be built graph-free")
	}
}
