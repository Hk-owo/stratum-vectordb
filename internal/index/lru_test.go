package index

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"stratum/internal/types"
	"stratum/testutil"
)

func TestIndexManager_ConcurrentSearchSameVersion(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})

	cfg := IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
	}
	im := newTestManager(t, vc, ds, cfg)

	// Build first so it's available
	err := im.TriggerBuild(context.Background(), "kb-1", 1)
	if err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	// Run concurrent searches
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := im.Search(context.Background(), "kb-1", 1, []float32{0.1, 0.2, 0.3}, 2)
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Errorf("concurrent search failed: %v", e)
	}
}

// HashiCorp golang-lru TestLRUContains and TestLRUPeek distinguish
// observing membership from using an entry. A held pin also prevents eviction.
func TestIndexManager_LRUEviction(t *testing.T) {
	for _, tc := range []struct {
		name    string
		evicted int64
	}{{"oldest", 1}, {"inspect", 1}, {"search", 2}, {"pinned", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			im, _, ds := newDropTestManager(t, 2)
			ds.addDoc(3, "doc-3", []string{"chunk-z"}, map[string][]float32{"chunk-z": {1, 0}})
			build := func(id int64) {
				t.Helper()
				if err := im.TriggerBuild(t.Context(), "kb-1", id); err != nil {
					t.Fatal(err)
				}
				waitIndexLoaded(t, im, "kb-1", id)
			}
			build(1)
			first := indexKey{"kb-1", 1}
			if tc.name == "pinned" {
				if err := im.acquire(t.Context(), first); err != nil {
					t.Fatal(err)
				}
				defer im.release(first)
			}
			build(2)
			switch tc.name {
			case "inspect":
				if !im.IsLoaded("kb-1", 1) {
					t.Fatal("first build missing")
				}
			case "search":
				if _, err := im.Search(t.Context(), "kb-1", 1, []float32{1, 0}, 1); err != nil {
					t.Fatal(err)
				}
			}
			build(3)
			if _, err := im.Search(t.Context(), "kb-1", 3, []float32{1, 0}, 1); err != nil {
				t.Fatal(err)
			}
			for id := int64(1); id <= 3; id++ {
				if got := im.IsLoaded("kb-1", id); got != (id != tc.evicted) {
					t.Errorf("v%d loaded=%v, expected eviction of v%d", id, got, tc.evicted)
				}
			}
			if got := im.LoadedCount(); got != 2 {
				t.Errorf("loaded=%d, want 2", got)
			}
		})
	}
}

func TestIndexManager_Ping(t *testing.T) {
	cfg := IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
	}
	im := NewIndexManager(cfg)

	err := im.Ping(context.Background())
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	if im.LoadedCount() != 0 {
		t.Error("Ping should not trigger any index load")
	}
}

func TestIndexManager_Evict(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})

	cfg := IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second}
	im := newTestManager(t, vc, ds, cfg)

	err := im.TriggerBuild(context.Background(), "kb-1", 1)
	if err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	if !im.IsLoaded("kb-1", 1) {
		t.Fatal("expected index to be loaded after build")
	}

	err = im.Evict(context.Background(), "kb-1", 1)
	if err != nil {
		t.Fatalf("Evict failed: %v", err)
	}

	if im.IsLoaded("kb-1", 1) {
		t.Error("index should have been evicted")
	}
}

func TestIndexManager_EvictByKB(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()

	cfg := IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: 5 * time.Second}
	im := newTestManager(t, vc, ds, cfg)

	for v := int64(1); v <= 2; v++ {
		ds.addDoc(v, fmt.Sprintf("doc-%d", v), []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})
		err := im.TriggerBuild(context.Background(), "kb-1", v)
		if err != nil {
			t.Fatalf("TriggerBuild v=%d failed: %v", v, err)
		}
		waitIndexLoaded(t, im, "kb-1", v)
	}

	if err := im.EvictByKB(t.Context(), "kb-1"); err != nil {
		t.Fatal(err)
	}
	if im.LoadedCount() != 0 {
		t.Errorf("expected 0 loaded after EvictByKB, got %d", im.LoadedCount())
	}
}

func TestIndexManager_BuildCallbackRetrySuccess(t *testing.T) {
	// Test: callback fails once, then succeeds on retry.
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})

	cfg := IndexManagerConfig{
		LRUCapacity:         4,
		LoadWaitTimeout:     5 * time.Second,
		CallbackMaxRetries:  3,
		CallbackRetryBaseMS: 10,
	}
	im := newTestManager(t, vc, ds, cfg)

	var callCount atomic.Int32
	im.RegisterBuildCallback(func(kbID string, versionID int64, status types.IndexStatus) error {
		n := callCount.Add(1)
		if n == 1 {
			return errors.New("temporary Raft propose failure")
		}
		return nil
	})

	err := im.TriggerBuild(context.Background(), "kb-1", 1)
	if err != nil {
		t.Fatalf("TriggerBuild failed: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return callCount.Load() >= 2 }) {
		t.Fatal("build callback was not retried")
	}

	// Callback should have been retried: first call failed, second succeeded.
	count := callCount.Load()
	if count < 2 {
		t.Errorf("expected callback to be retried at least once, got %d calls", count)
	}
}

func TestIndexManager_SearchRespectsContext(t *testing.T) {
	cfg := IndexManagerConfig{
		LRUCapacity:     1,
		LoadWaitTimeout: 5 * time.Second,
	}
	im := NewIndexManager(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	_, err := im.Search(ctx, "kb-1", 1, []float32{0.1, 0.2, 0.3}, 2)
	if err == nil {
		t.Fatal("expected context error, got nil")
	}
}

// TestIndexManager_RebuildKeepsPinsAndAccounting pins H8 of
// docs/参考/code-review-2026-10-18.md.
//
// Rebuilding a version that is ALREADY resident used to replace its `loaded` entry
// wholesale. That dropped the refCount pins held by searches in flight — release()
// then decremented a fresh zero, leaving the version evictable (and Droppable in
// vecstore) while still in use — and it added the new size without subtracting the
// old one, so every rebuild inflated loadedBytes by a whole index.
func TestIndexManager_RebuildKeepsPinsAndAccounting(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-1"}, map[string][]float32{"chunk-1": {0.1, 0.2, 0.3, 0.4}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{LRUCapacity: 8, LoadWaitTimeout: 5 * time.Second, VecstoreAddr: "unused"})
	im.logger = zap.NewNop()

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("first TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	key := indexKey{"kb-1", 1}
	im.mu.Lock()
	firstBytes := im.loadedBytes
	firstSize := im.sizeByKey[key]
	// A search is in flight while the rebuild lands.
	im.loaded[key].refCount = 1
	im.mu.Unlock()
	if firstBytes <= 0 || firstSize <= 0 {
		t.Fatalf("precondition: first build recorded bytes=%d size=%d", firstBytes, firstSize)
	}

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("rebuild TriggerBuild: %v", err)
	}
	waitForNoBuildsInFlight(t, im)

	im.mu.Lock()
	refCount := im.loaded[key].refCount
	total := im.loadedBytes
	im.mu.Unlock()

	if refCount != 1 {
		t.Errorf("refCount = %d after the rebuild, want 1: the in-flight search's pin was thrown away", refCount)
	}
	if total != firstBytes {
		t.Errorf("loadedBytes = %d after rebuilding the same version, want %d (unchanged): the old size was never subtracted", total, firstBytes)
	}
}
