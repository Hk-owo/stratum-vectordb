package index

import (
	"context"
	"errors"
	"testing"
	"time"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/types"
)

// A version whose index has not been built is no longer an error: indexes are
// built lazily (§8.6b), so a query that arrives first is answered by scanning
// and a build is scheduled for the next one.
func TestIndexManager_SearchUnbuiltVersionScansInsteadOfFailing(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
	})

	results, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 2)
	if err != nil {
		t.Fatalf("an unbuilt version must be answered, not rejected: %v", err)
	}
	if len(results) != 1 || results[0].ChunkID != "chunk-x" {
		t.Fatalf("scan returned %+v, want the version's only chunk", results)
	}
	if results[0].Score <= 0 {
		t.Errorf("score = %v, want a positive cosine similarity for identical directions", results[0].Score)
	}
	_ = vc
}

// A genuinely empty version keeps its old answer: there is nothing to scan and
// nothing to build, so callers' existing "empty version" handling still applies.
func TestIndexManager_SearchUnbuiltEmptyVersionStillReportsNotReady(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
	})

	_, err := im.Search(context.Background(), "kb-1", 1, []float32{0.1, 0.2}, 2)
	if !errors.Is(err, stratumerrors.ErrIndexNotReady) {
		t.Fatalf("err = %v, want ErrIndexNotReady for an empty version", err)
	}
}

// A replica can hold a version's chunk MAPPING before it holds the vectors those
// chunks point at — that is the window a catching-up replica sits in, and it is
// invisible from the mapping side (the chunk list is non-empty, so the scan runs
// and finds nothing to score).
//
// The scan must say "this replica cannot serve the version yet" rather than
// "nothing matches": an empty answer carries no reason to retry, so the station
// forwards it to the caller as a fact about the data. Measured on the 3+3
// cluster before this was fixed: a replica that had missed a write answered
// `results=0, err=nil` for ~6 s (probes at t+8/10/12 s) between a correctly
// refused `index not ready` (t+4/6 s, chunk list still empty) and catching up
// (t+14 s).
func TestIndexManager_SearchUnbuiltVersionWithNoReadableVectorsReportsNotReady(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	// The document and its chunk are known; the chunk's vector is not.
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, nil)

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 50 * time.Millisecond,
	})

	results, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 2)
	if !errors.Is(err, stratumerrors.ErrIndexNotReady) {
		t.Fatalf("err = %v (results=%+v), want ErrIndexNotReady: an empty answer to a version this replica cannot serve is not retryable, so nobody ever asks a replica that can", err, results)
	}
}

// The partial case keeps the old tolerance: if SOME chunks are readable, the
// scan answers with what it could score. Only "not a single vector readable" is
// the unambiguous "this replica does not have the data" state.
func TestIndexManager_SearchUnbuiltVersionWithSomeReadableVectorsStillAnswers(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x", "chunk-y"}, map[string][]float32{
		"chunk-x": {0.5, 0.5}, // chunk-y has no vector
	})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 50 * time.Millisecond,
	})

	results, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 2)
	if err != nil {
		t.Fatalf("a partially readable version must still be answered by scanning: %v", err)
	}
	if len(results) != 1 || results[0].ChunkID != "chunk-x" {
		t.Fatalf("results = %+v, want the one chunk whose vector could be read", results)
	}
}

// Above the size threshold, scanning costs about as much as building, so the
// caller waits for the build instead of paying for a scan.
func TestIndexManager_SearchLargeUnbuiltVersionDoesNotScan(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"c1", "c2"}, map[string][]float32{
		"c1": {1, 0}, "c2": {0, 1},
	})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:         4,
		LoadWaitTimeout:     50 * time.Millisecond,
		BruteForceMaxChunks: 1, // two chunks: over the threshold
	})

	// A scan answers immediately; waiting for a build does not. The build here
	// never completes (the mock's Build is driven by the test), so the call
	// reports not-ready after its wait — which is exactly what distinguishes
	// "waited" from "scanned". Counting readChunkVector calls would not: the
	// background build reads vectors too.
	results, err := im.Search(context.Background(), "kb-1", 1, []float32{1, 0}, 2)
	if len(results) != 0 {
		t.Errorf("search returned %d results; an over-threshold version must be built, not scanned", len(results))
	}
	if err == nil {
		t.Error("want an error when the build did not finish within the wait")
	}
}

// §8.6b from the query path's side: TrySearch answers a version whose index
// nobody has built yet, without waiting for one.
func TestIndexManager_TrySearchAnswersASmallUnbuiltVersion(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {1, 0}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second})

	results, answered, err := im.TrySearch(context.Background(), "kb-1", 1, []float32{1, 0}, 2)
	if err != nil {
		t.Fatalf("TrySearch on a small unbuilt version: %v", err)
	}
	if !answered {
		t.Fatal("answered = false, want a scan to answer a version below BruteForceMaxChunks")
	}
	if len(results) != 1 || results[0].ChunkID != "chunk-x" {
		t.Fatalf("results = %+v, want the version's one chunk", results)
	}
}

// The other half of the same rule: above the threshold, scanning costs about what
// building costs, so TrySearch says "not now" instead of waiting. Reporting that
// rather than blocking is the difference from Search.
func TestIndexManager_TrySearchDoesNotWaitForAnOversizedVersion(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"c1", "c2"}, map[string][]float32{
		"c1": {1, 0}, "c2": {0, 1},
	})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:         4,
		LoadWaitTimeout:     time.Minute, // a wait would hang the test
		BruteForceMaxChunks: 1,           // two chunks: over the threshold
	})

	start := time.Now()
	results, answered, err := im.TrySearch(context.Background(), "kb-1", 1, []float32{1, 0}, 2)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("TrySearch must report \"not now\" with no error, got %v", err)
	}
	if answered {
		t.Errorf("answered = true, want false for an over-threshold version (results=%+v)", results)
	}
	if len(results) != 0 {
		t.Errorf("results = %+v, want none", results)
	}
	if elapsed > 5*time.Second {
		t.Errorf("TrySearch took %s: it must not wait for a build (LoadWaitTimeout is a minute)", elapsed)
	}
}

// An index that IS in memory is preferred over scanning: it is the cheaper answer
// and the exact one, and a version's artifact can be loaded before the control
// layer has been told the build finished — the very window the query path asks in.
func TestIndexManager_TrySearchUsesTheLoadedIndexInsteadOfScanning(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.searchFn = func(string, int64, []float32, int) ([]types.SearchResult, error) {
		return []types.SearchResult{{ChunkID: "from-index", Score: 0.9}}, nil
	}
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {1, 0}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)
	results, answered, err := im.TrySearch(context.Background(), "kb-1", 1, []float32{1, 0}, 2)
	if err != nil {
		t.Fatalf("TrySearch: %v", err)
	}
	if !answered || len(results) != 1 || results[0].ChunkID != "from-index" {
		t.Fatalf("results = %+v (answered=%v), want the answer the vector index gave", results, answered)
	}
}

// A build already in flight must not turn a small version into a wait.
//
// This is the regression that made TestT4_QueryLatency flaky under owner
// sharding: im.loading[key] is set by triggerBuild BEFORE the build is queued,
// so a candidate that had merely been asked for the version looked "unavailable"
// — Search skipped the scan branch (it was guarded by `!loaded && !loading`) and
// fell into acquire(), which waits load_wait_timeout_ms and then reports
// ErrIndexLoadTimeout. The version in that test has a dozen chunks; the scan
// answers it in microseconds.
//
// The mock's Build is driven by the test, so nothing here can finish the build:
// the only way to return a result is to scan.
func TestIndexManager_SearchScansWhileABuildIsInFlight(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"c1"}, map[string][]float32{"c1": {1, 0}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 50 * time.Millisecond,
	})

	key := indexKey{"kb-1", 1}
	im.mu.Lock()
	im.loading[key] = true // a build is on its way; it will never complete here
	im.mu.Unlock()
	defer func() {
		im.mu.Lock()
		delete(im.loading, key)
		im.mu.Unlock()
	}()

	results, err := im.Search(context.Background(), "kb-1", 1, []float32{1, 0}, 2)
	if err != nil {
		t.Fatalf("a version whose build is in flight must still be answered by scanning: %v", err)
	}
	if len(results) != 1 || results[0].ChunkID != "c1" {
		t.Fatalf("results = %+v, want the scanned chunk c1", results)
	}
}
