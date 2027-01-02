package index

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	stratumerrors "stratum/internal/errors"
	"stratum/testutil"
)

// Migrated index-build circuit breaker & concurrency test matrices adapted from:
//   - sony/gobreaker (gobreaker_test.go):
//       TestCircuitBreaker (Closed -> Open -> Cooldown expiry -> Closed),
//       TestGeneration (stale generation result must not corrupt newer generation),
//       TestCircuitBreakerInParallel (concurrent state/metrics stress under -race)
//   - golang.org/x/sync/singleflight (singleflight_test.go):
//       TestDoDupSuppress (concurrent TriggerBuild deduplication for the same key),
//       TestPanicErrorUnwrap (panic isolation clears in-flight marker and unblocks retry)
//   - milvus-io/milvus (internal/indexnode task cancel/drop) & qdrant (segment optimizer vs delete):
//       Discard racing with an in-flight succeeding build leaves zero disk/memory/circuit artifacts,
//       Superseded build Drop racing with concurrent loadFromDisk triggers reloadAfterDrop.

// TestMigrated_GoBreaker_CooldownExpiryAllowsRetryAndClosesOnSuccess adapts
// sony/gobreaker's TestCircuitBreaker state-transition test: a transient build
// failure opens the circuit until RetryAfter; once the cooldown expires, a
// subsequent TriggerBuild is admitted and closes the circuit on success.
func TestMigrated_GoBreaker_CooldownExpiryAllowsRetryAndClosesOnSuccess(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.buildErr = status.Error(codes.Unavailable, "vecstore restarting")

	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:        4,
		LoadWaitTimeout:    5 * time.Second,
		BuildRetryTimeout:  20 * time.Millisecond,
		BuildRetryInterval: 5 * time.Millisecond,
		VecstoreAddr:       "unused",
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("initial TriggerBuild: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool {
		_, open := im.BuildCircuitOpen("kb-1", 1)
		return open
	}) {
		t.Fatal("circuit did not open after transient build failure")
	}

	// While open, TriggerBuild rejects with ErrVersionFailed.
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); !errors.Is(err, stratumerrors.ErrVersionFailed) {
		t.Fatalf("TriggerBuild while open = %v, want ErrVersionFailed", err)
	}

	// Simulate cooldown expiry by backdating retryAfter into the past.
	im.mu.Lock()
	st := im.buildFailures[indexKey{"kb-1", 1}]
	if st == nil || st.deterministic {
		im.mu.Unlock()
		t.Fatalf("expected non-deterministic failure state, got %+v", st)
	}
	st.retryAfter = time.Now().Add(-time.Second)
	im.mu.Unlock()

	if _, open := im.BuildCircuitOpen("kb-1", 1); open {
		t.Fatal("circuit should report closed once RetryAfter has elapsed")
	}

	// Clear the upstream error and retry; circuit must close and FailedBuilds clear.
	vc.mu.Lock()
	vc.buildErr = nil
	vc.mu.Unlock()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild after cooldown expiry: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return im.IsLoaded("kb-1", 1) }) {
		t.Fatal("index did not become loaded after cooldown retry")
	}
	if got := im.FailedBuilds(); len(got) != 0 {
		t.Fatalf("FailedBuilds after recovery = %+v, want empty", got)
	}
	if m := im.BuildMetricsSnapshot(); m.CircuitOpen != 0 || m.BuildsOKTotal != 1 {
		t.Fatalf("unexpected build metrics after recovery: %+v", m)
	}
}

// TestMigrated_GoBreaker_GenerationIsolationOnStaleResult adapts
// sony/gobreaker's TestGeneration: a stale failure from an earlier build
// generation completing after InstallIndex must not alter the newer generation's
// circuit state or error counters.
func TestMigrated_GoBreaker_GenerationIsolationOnStaleResult(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.buildErr = errors.New("stale gen failure")

	block := make(chan struct{})
	started := make(chan struct{})
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
		VecstoreAddr:    "unused",
	})
	done := make(chan struct{}, 1)
	im.onBuildDone = func(string, int64) { done <- struct{}{} }
	origList := im.listDocIDs
	im.listDocIDs = func(ctx context.Context, kbID string, versionID int64) ([]string, error) {
		close(started)
		<-block
		return origList(ctx, kbID, versionID)
	}

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	<-started

	// Advance generation via InstallIndex while gen-0 build is still paused.
	if err := im.InstallIndex(context.Background(), "kb-1", 1, []byte("idx"), []byte("sidecar")); err != nil {
		t.Fatalf("InstallIndex: %v", err)
	}
	metricsBefore := im.BuildMetricsSnapshot()

	close(block)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stale generation build did not finish")
	}

	metricsAfter := im.BuildMetricsSnapshot()
	if metricsAfter.BuildsErrorTotal != metricsBefore.BuildsErrorTotal {
		t.Fatalf("stale generation incremented BuildsErrorTotal: before=%d after=%d",
			metricsBefore.BuildsErrorTotal, metricsAfter.BuildsErrorTotal)
	}
	if _, open := im.BuildCircuitOpen("kb-1", 1); open {
		t.Fatal("stale generation reopened circuit")
	}
}

// TestMigrated_GoBreaker_ConcurrentCircuitOperations adapts
// sony/gobreaker's TestCircuitBreakerInParallel: concurrent goroutines trigger
// builds, query circuit state, clear failures, and read metrics snapshots under
// -race without data races or panics.
func TestMigrated_GoBreaker_ConcurrentCircuitOperations(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	for v := int64(1); v <= 6; v++ {
		ds.addDoc(v, fmt.Sprintf("doc-%d", v), []string{fmt.Sprintf("chunk-%d", v)},
			map[string][]float32{fmt.Sprintf("chunk-%d", v): {0.1, float32(v)}})
	}

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:      8,
		LoadWaitTimeout:  5 * time.Second,
		BuildConcurrency: 4,
		VecstoreAddr:     "unused",
	})

	const workers = 12
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			kbID := fmt.Sprintf("kb-%d", id%3)
			versionID := int64((id % 6) + 1)
			for i := 0; i < 15; i++ {
				_ = im.TriggerBuild(context.Background(), kbID, versionID)
				_, _ = im.BuildCircuitOpen(kbID, versionID)
				_ = im.FailedBuilds()
				_ = im.BuildMetricsSnapshot()
				if i%4 == 0 {
					im.ClearBuildFailure(kbID, versionID)
				}
			}
		}(g)
	}
	wg.Wait()
}

// TestMigrated_Singleflight_DupBuildSuppression adapts
// golang.org/x/sync/singleflight's TestDoDupSuppress: concurrent TriggerBuild
// calls for the same (kbID, versionID) coalesce into a single in-flight build.
func TestMigrated_Singleflight_DupBuildSuppression(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	block := make(chan struct{})
	started := make(chan struct{})
	var listCalls atomic.Int32

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:      4,
		LoadWaitTimeout:  5 * time.Second,
		BuildConcurrency: 4,
		VecstoreAddr:     "unused",
	})
	origList := im.listDocIDs
	im.listDocIDs = func(ctx context.Context, kbID string, versionID int64) ([]string, error) {
		if listCalls.Add(1) == 1 {
			close(started)
		}
		<-block
		return origList(ctx, kbID, versionID)
	}

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("first TriggerBuild: %v", err)
	}
	<-started

	// Fire 8 concurrent duplicate TriggerBuild calls while the first is in flight.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- im.TriggerBuild(context.Background(), "kb-1", 1)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("duplicate TriggerBuild returned error: %v", err)
		}
	}

	close(block)
	if !testutil.Eventually(5*time.Second, func() bool { return im.IsLoaded("kb-1", 1) }) {
		t.Fatal("index did not finish loading")
	}

	vc.mu.Lock()
	buildCalls := vc.buildCalls
	vc.mu.Unlock()
	if buildCalls != 1 {
		t.Fatalf("vecstore Build calls = %d, want 1 (duplicate builds not suppressed)", buildCalls)
	}
	if got := listCalls.Load(); got != 1 {
		t.Fatalf("listDocIDs calls = %d, want 1", got)
	}
}

// TestMigrated_Singleflight_PanicIsolationUnblocksFutureBuilds adapts
// golang.org/x/sync/singleflight's panic-isolation guarantee: a panic inside
// doBuild is recovered, clears im.loading[key], records a circuit failure, and
// does not wedge future builds after ClearBuildFailure.
func TestMigrated_Singleflight_PanicIsolationUnblocksFutureBuilds(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	var shouldPanic atomic.Bool
	shouldPanic.Store(true)

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		VecstoreAddr:    "unused",
	})
	origList := im.listDocIDs
	im.listDocIDs = func(ctx context.Context, kbID string, versionID int64) ([]string, error) {
		if shouldPanic.Load() {
			panic("injected doc source panic")
		}
		return origList(ctx, kbID, versionID)
	}

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool {
		_, open := im.BuildCircuitOpen("kb-1", 1)
		return open
	}) {
		t.Fatal("panic inside doBuild did not open circuit")
	}

	im.mu.Lock()
	stillLoading := im.loading[indexKey{"kb-1", 1}]
	im.mu.Unlock()
	if stillLoading {
		t.Fatal("im.loading[key] remained true after recovered panic")
	}

	// Recover after ClearBuildFailure once the panic condition is resolved.
	shouldPanic.Store(false)
	im.ClearBuildFailure("kb-1", 1)
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild after panic recovery: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return im.IsLoaded("kb-1", 1) }) {
		t.Fatal("build did not succeed after panic recovery and ClearBuildFailure")
	}
}

// TestMigrated_Milvus_DiscardDuringInFlightSucceedingBuildLeavesZeroDiskArtifacts
// adapts milvus indexnode's cancel/drop-during-build invariant: when Discard
// races with an in-flight build that succeeds, neither saveToDisk nor doBuild's
// completion path may leave orphaned .index / .ids / .mem / .used files on disk
// or resurrect memory/circuit entries.
func TestMigrated_Milvus_DiscardDuringInFlightSucceedingBuildLeavesZeroDiskArtifacts(t *testing.T) {
	assertNoDiskArtifacts := func(t *testing.T, im *IndexManagerImpl, kbID string, versionID int64) {
		t.Helper()
		base := im.indexPath(kbID, versionID)
		for _, suffix := range []string{"", ".ids", ".mem", ".used"} {
			if _, err := os.Stat(base + suffix); !os.IsNotExist(err) {
				t.Fatalf("orphaned disk artifact remained after Discard: %s (err=%v)", base+suffix, err)
			}
		}
	}

	mapChunksFromDocSource := func(ds *docSource) func(context.Context, string, []string) ([]string, map[string][]uint32, error) {
		return func(_ context.Context, _ string, docIDs []string) ([]string, map[string][]uint32, error) {
			ds.mu.Lock()
			defer ds.mu.Unlock()
			seen := make(map[string]struct{})
			var chunks []string
			chunkToDocs := make(map[string][]uint32)
			for i, docID := range docIDs {
				idx := uint32(i)
				for _, cid := range ds.chunks[docID] {
					if _, ok := seen[cid]; !ok {
						seen[cid] = struct{}{}
						chunks = append(chunks, cid)
					}
					chunkToDocs[cid] = append(chunkToDocs[cid], idx)
				}
			}
			return chunks, chunkToDocs, nil
		}
	}

	t.Run("NormalBuildWarmsVersionViewControl", func(t *testing.T) {
		vc := newMockVectorIndexClient()
		ds := newDocSource()
		ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

		viewSink := &recordingViewSink{}
		im := newTestManager(t, vc, ds, IndexManagerConfig{
			LRUCapacity:     4,
			LoadWaitTimeout: 5 * time.Second,
			IndexDataDir:    t.TempDir(),
			VersionView:     viewSink,
			MapChunksByDocs: mapChunksFromDocSource(ds),
			VecstoreAddr:    "unused",
		})
		if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
			t.Fatalf("TriggerBuild: %v", err)
		}
		waitIndexLoaded(t, im, "kb-1", 1)
		viewSink.mu.Lock()
		warmCount := len(viewSink.warms)
		viewSink.mu.Unlock()
		if warmCount != 1 {
			t.Fatalf("control build VersionView.Warm calls = %d, want 1", warmCount)
		}
	})

	t.Run("DiscardBeforeSave", func(t *testing.T) {
		vc := newMockVectorIndexClient()
		var saveCalls atomic.Int32
		vc.saveFn = func(_ string, _ int64, path string) error {
			saveCalls.Add(1)
			if err := os.WriteFile(path, []byte("index-bytes"), 0o644); err != nil {
				return err
			}
			return os.WriteFile(path+".ids", []byte("ids-bytes"), 0o644)
		}

		block := make(chan struct{})
		started := make(chan struct{})
		ds := newDocSource()
		ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

		viewSink := &recordingViewSink{}
		im := newTestManager(t, vc, ds, IndexManagerConfig{
			LRUCapacity:     4,
			LoadWaitTimeout: 5 * time.Second,
			IndexDataDir:    t.TempDir(),
			VersionView:     viewSink,
			MapChunksByDocs: mapChunksFromDocSource(ds),
			VecstoreAddr:    "unused",
		})
		done := make(chan struct{}, 1)
		im.onBuildDone = func(string, int64) { done <- struct{}{} }
		origList := im.listDocIDs
		im.listDocIDs = func(ctx context.Context, kbID string, versionID int64) ([]string, error) {
			close(started)
			<-block
			return origList(ctx, kbID, versionID)
		}

		if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
			t.Fatalf("TriggerBuild: %v", err)
		}
		<-started

		if err := im.Discard(context.Background(), "kb-1", 1); err != nil {
			t.Fatalf("Discard: %v", err)
		}

		close(block)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("in-flight build did not finish")
		}

		if got := saveCalls.Load(); got != 0 {
			t.Fatalf("saveToDisk called Save RPC %d times after Discard, want 0", got)
		}
		assertNoDiskArtifacts(t, im, "kb-1", 1)
		viewSink.mu.Lock()
		warmCount := len(viewSink.warms)
		viewSink.mu.Unlock()
		if warmCount != 0 {
			t.Fatalf("VersionView.Warm called %d times after Discard, want 0", warmCount)
		}
		if im.IsLoaded("kb-1", 1) {
			t.Fatal("discarded version resurrected into im.loaded")
		}
		if len(im.FailedBuilds()) != 0 {
			t.Fatalf("discarded version appeared in FailedBuilds: %+v", im.FailedBuilds())
		}
		// Discard called Drop once, and doBuild's deleted branch must also drop the
		// vecstore object created by the late Build RPC even when saveToDisk fails
		// with ErrVersionNotFound.
		if drops := vc.droppedKeys(); len(drops) < 2 {
			t.Fatalf("vecstore Drop calls = %d (%v), want >= 2 (Discard + late build cleanup)", len(drops), drops)
		}
		// Direct saveToDisk call on a discarded version must fail with ErrVersionNotFound
		// so callers (build, rebuildGraphed) abort before warmVersionView/accountRewrite.
		if _, err := im.saveToDisk(context.Background(), "kb-1", 1); !errors.Is(err, stratumerrors.ErrVersionNotFound) {
			t.Fatalf("saveToDisk after Discard err = %v, want ErrVersionNotFound", err)
		}
	})

	t.Run("DiscardAfterSaveBeforePublish", func(t *testing.T) {
		vc := newMockVectorIndexClient()
		ds := newDocSource()
		ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

		im := newTestManager(t, vc, ds, IndexManagerConfig{
			LRUCapacity:     4,
			LoadWaitTimeout: 5 * time.Second,
			IndexDataDir:    t.TempDir(),
			VecstoreAddr:    "unused",
		})
		done := make(chan struct{}, 1)
		im.onBuildDone = func(string, int64) { done <- struct{}{} }

		// Simulate Save writing .index + .ids, and Discard marking the version
		// deleted before doBuild publishes (e.g., if files lingered on disk).
		vc.saveFn = func(kbID string, versionID int64, path string) error {
			if err := os.WriteFile(path, []byte("index-bytes"), 0o644); err != nil {
				return err
			}
			if err := os.WriteFile(path+".ids", []byte("ids-bytes"), 0o644); err != nil {
				return err
			}
			// Mark deleted under im.mu (matching Discard's tombstone) without
			// calling Discard's file removal yet — verifying doBuild's own
			// deleted&&buildOK cleanup removes the files under withInstallShard.
			im.mu.Lock()
			im.deletedVersions[indexKey{kbID, versionID}] = true
			im.mu.Unlock()
			return nil
		}

		if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
			t.Fatalf("TriggerBuild: %v", err)
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("build did not finish")
		}

		assertNoDiskArtifacts(t, im, "kb-1", 1)
		if im.IsLoaded("kb-1", 1) {
			t.Fatal("deleted version must not be marked loaded")
		}
	})
}

// TestMigrated_Qdrant_SupersededDropRacesWithConcurrentReload adapts qdrant's
// optimizer-vs-reader concurrency invariant: when a superseded local build runs
// Drop while a concurrent query loads the newly installed artifact into memory,
// dropEvicted detects the concurrent load and calls reloadAfterDrop so vecstore
// and im.loaded stay in sync.
func TestMigrated_Qdrant_SupersededDropRacesWithConcurrentReload(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	block := make(chan struct{})
	started := make(chan struct{})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		IndexDataDir:    t.TempDir(),
		VecstoreAddr:    "unused",
	})
	done := make(chan struct{}, 1)
	im.onBuildDone = func(string, int64) { done <- struct{}{} }
	origList := im.listDocIDs
	im.listDocIDs = func(ctx context.Context, kbID string, versionID int64) ([]string, error) {
		close(started)
		<-block
		return origList(ctx, kbID, versionID)
	}

	// Simulate a concurrent loadFromDisk completing while the superseded build's
	// Drop RPC is in flight.
	var concurrentLoadErr error
	var dropHookOnce sync.Once
	vc.dropFn = func(kbID string, versionID int64) error {
		dropHookOnce.Do(func() {
			concurrentLoadErr = im.loadFromDisk(context.Background(), kbID, versionID)
		})
		return nil
	}

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	<-started

	// InstallIndex writes the artifact and advances buildGen (does not populate im.loaded).
	if err := im.InstallIndex(context.Background(), "kb-1", 1, []byte("installed-idx"), []byte("installed-ids")); err != nil {
		t.Fatalf("InstallIndex: %v", err)
	}

	// Release the superseded build; it will call Drop, during which dropFn runs
	// loadFromDisk, after which dropEvicted must trigger reloadAfterDrop.
	close(block)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("superseded build did not finish")
	}

	if concurrentLoadErr != nil {
		t.Fatalf("concurrent loadFromDisk failed: %v", concurrentLoadErr)
	}
	if !im.IsLoaded("kb-1", 1) {
		t.Fatal("expected concurrently loaded index to remain resident")
	}
	vc.mu.Lock()
	loadCalls := vc.loadCalls
	dropCalls := vc.dropCalls
	vc.mu.Unlock()
	if dropCalls != 1 {
		t.Fatalf("vecstore Drop calls = %d, want 1", dropCalls)
	}
	if loadCalls != 2 {
		t.Fatalf("vecstore Load calls = %d, want 2 (1 concurrent loadFromDisk + 1 reloadAfterDrop)", loadCalls)
	}
}

// TestMigrated_GoBreaker_QueuedBuildSupersededByInstallBeforeDequeue verifies
// that a build request enqueued BEFORE InstallIndex cannot reopen the circuit
// breaker if InstallIndex completes while that request is still waiting in the
// build queue (before a worker dequeues it).
func TestMigrated_GoBreaker_QueuedBuildSupersededByInstallBeforeDequeue(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	blockerStarted := make(chan struct{})
	releaseBlocker := make(chan struct{})
	targetDone := make(chan struct{}, 1)

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:      4,
		LoadWaitTimeout:  5 * time.Second,
		BuildConcurrency: 1,
		IndexDataDir:     t.TempDir(),
		VecstoreAddr:     "unused",
	})
	im.onBuildDone = func(kbID string, versionID int64) {
		if kbID == "kb-target" && versionID == 1 {
			targetDone <- struct{}{}
		}
	}
	origList := im.listDocIDs
	im.listDocIDs = func(ctx context.Context, kbID string, versionID int64) ([]string, error) {
		if kbID == "kb-blocker" {
			close(blockerStarted)
			<-releaseBlocker
		}
		return origList(ctx, kbID, versionID)
	}

	// Occupy the single build worker with kb-blocker so kb-target stays queued.
	if err := im.TriggerBuild(context.Background(), "kb-blocker", 1); err != nil {
		t.Fatalf("TriggerBuild blocker: %v", err)
	}
	<-blockerStarted

	// Enqueue kb-target while the worker is busy.
	if err := im.TriggerBuild(context.Background(), "kb-target", 1); err != nil {
		t.Fatalf("TriggerBuild target: %v", err)
	}

	// InstallIndex completes for kb-target while its build is still queued.
	if err := im.InstallIndex(context.Background(), "kb-target", 1, []byte("installed-idx"), []byte("installed-ids")); err != nil {
		t.Fatalf("InstallIndex target: %v", err)
	}

	// Inject a deterministic failure for the queued stale build, then unblock the worker.
	vc.mu.Lock()
	vc.buildErr = errors.New("stale queued build failure")
	vc.mu.Unlock()
	close(releaseBlocker)

	select {
	case <-targetDone:
	case <-time.After(5 * time.Second):
		t.Fatal("queued target build did not finish")
	}

	if _, open := im.BuildCircuitOpen("kb-target", 1); open {
		t.Fatal("queued build superseded by InstallIndex reopened the circuit breaker")
	}
	if got := im.FailedBuilds(); len(got) != 0 {
		for _, f := range got {
			if f.KBID == "kb-target" {
				t.Fatalf("queued build superseded by InstallIndex recorded failure: %+v", got)
			}
		}
	}
}
