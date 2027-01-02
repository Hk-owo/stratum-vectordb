package index

import (
	"context"
	"errors"
	"testing"
	"time"

	stratumerrors "stratum/internal/errors"
	"stratum/testutil"
)

func TestBuildCircuit_OpensBlocksResetsAndExportsMetrics(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.buildErr = errors.New("vecstore rejected dimension")

	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		VecstoreAddr:    "unused",
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("first TriggerBuild: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool {
		_, open := im.BuildCircuitOpen("kb-1", 1)
		return open
	}) {
		t.Fatal("circuit did not open after deterministic build failure")
	}

	snap, open := im.BuildCircuitOpen("kb-1", 1)
	if !open || !snap.Deterministic || snap.FailureCount != 1 {
		t.Fatalf("unexpected circuit snapshot: %+v (open=%v)", snap, open)
	}
	if len(im.FailedBuilds()) != 1 {
		t.Fatalf("FailedBuilds len = %d, want 1", len(im.FailedBuilds()))
	}
	metrics := im.BuildMetricsSnapshot()
	if metrics.BuildsErrorTotal != 1 || metrics.CircuitOpen != 1 || metrics.BuildsOKTotal != 0 {
		t.Fatalf("unexpected build metrics: %+v", metrics)
	}

	// While the circuit is open, TriggerBuild refuses immediately.
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); !errors.Is(err, stratumerrors.ErrVersionFailed) {
		t.Fatalf("TriggerBuild while circuit open = %v, want ErrVersionFailed", err)
	}

	// ClearBuildFailure (called by RebuildIndex) resets the circuit and lets a fixed build succeed.
	vc.buildErr = nil
	im.ClearBuildFailure("kb-1", 1)
	if _, open := im.BuildCircuitOpen("kb-1", 1); open {
		t.Fatal("circuit still open after ClearBuildFailure")
	}
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild after clear: %v", err)
	}
	if !testutil.Eventually(5*time.Second, func() bool { return im.IsLoaded("kb-1", 1) }) {
		t.Fatal("build did not succeed after clearing circuit")
	}
	metrics = im.BuildMetricsSnapshot()
	if metrics.BuildsOKTotal != 1 || metrics.CircuitOpen != 0 {
		t.Fatalf("unexpected metrics after recovery: %+v", metrics)
	}
}

func TestBuildCircuit_StaleBuildAfterInstallDoesNotReopenCircuit(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.buildErr = errors.New("stale build boom")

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

	// Install succeeds while the earlier build is still in flight.
	if err := im.InstallIndex(context.Background(), "kb-1", 1, []byte("idx"), []byte("sidecar")); err != nil {
		t.Fatalf("InstallIndex: %v", err)
	}

	// Release the stale build so it fails after InstallIndex completed.
	close(block)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stale build did not finish")
	}

	if _, open := im.BuildCircuitOpen("kb-1", 1); open {
		t.Fatal("stale build failure reopened circuit after InstallIndex")
	}
	if len(im.FailedBuilds()) != 0 {
		t.Fatalf("FailedBuilds = %+v, want empty", im.FailedBuilds())
	}
}

func TestBuildCircuit_DiscardSuppressesInFlightBuildPublication(t *testing.T) {
	vc := newMockVectorIndexClient()
	vc.buildErr = errors.New("late build failure")

	block := make(chan struct{})
	started := make(chan struct{})
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-a"}, map[string][]float32{"chunk-a": {0.1, 0.2}})

	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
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

	if len(im.FailedBuilds()) != 0 {
		t.Fatalf("discarded version resurrected into FailedBuilds: %+v", im.FailedBuilds())
	}
	if im.IsLoaded("kb-1", 1) {
		t.Fatal("discarded version resurrected into loaded")
	}
}

func TestBuildCircuit_SupersededSuccessfulBuildDropsOrphanedVecstoreIndex(t *testing.T) {
	vc := newMockVectorIndexClient()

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

	// Install succeeds while the earlier build is in flight, advancing buildGen.
	if err := im.InstallIndex(context.Background(), "kb-1", 1, []byte("idx"), []byte("sidecar")); err != nil {
		t.Fatalf("InstallIndex: %v", err)
	}

	// Release the stale build so it succeeds in vecstore.
	close(block)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("superseded build did not finish")
	}

	if im.IsLoaded("kb-1", 1) {
		t.Fatal("superseded build should not register into im.loaded")
	}
	vc.mu.Lock()
	dropped := append([]indexKey(nil), vc.dropped...)
	vc.mu.Unlock()
	foundDrop := false
	for _, k := range dropped {
		if k == (indexKey{"kb-1", 1}) {
			foundDrop = true
			break
		}
	}
	if !foundDrop {
		t.Fatalf("superseded build did not call Drop in vecstore; dropped=%v", dropped)
	}
}

func TestBuildCircuit_TransientBackoffAndEvictByKB(t *testing.T) {
	if got := buildCircuitBackoff(1, false); got != defaultTransientBackoffBase {
		t.Fatalf("count=1 backoff = %v, want %v", got, defaultTransientBackoffBase)
	}
	if got := buildCircuitBackoff(2, false); got != 2*defaultTransientBackoffBase {
		t.Fatalf("count=2 backoff = %v, want %v", got, 2*defaultTransientBackoffBase)
	}
	if got := buildCircuitBackoff(10, false); got != defaultTransientBackoffMax {
		t.Fatalf("count=10 backoff = %v, want capped %v", got, defaultTransientBackoffMax)
	}
	if got := buildCircuitBackoff(1, true); got != defaultDeterministicBackoff {
		t.Fatalf("deterministic backoff = %v, want %v", got, defaultDeterministicBackoff)
	}

	vc := newMockVectorIndexClient()
	im := newTestManager(t, vc, newDocSource(), IndexManagerConfig{
		LRUCapacity:     4,
		LoadWaitTimeout: 5 * time.Second,
		VecstoreAddr:    "unused",
	})
	im.mu.Lock()
	im.recordBuildFailureLocked(indexKey{"kb-a", 1}, "boom-1", false, time.Now())
	im.recordBuildFailureLocked(indexKey{"kb-b", 2}, "boom-2", false, time.Now())
	im.mu.Unlock()

	if err := im.EvictByKB(context.Background(), "kb-a"); err != nil {
		t.Fatalf("EvictByKB: %v", err)
	}
	if _, open := im.BuildCircuitOpen("kb-a", 1); open {
		t.Fatal("EvictByKB did not clear circuit for kb-a")
	}
	if _, open := im.BuildCircuitOpen("kb-b", 2); !open {
		t.Fatal("EvictByKB should not clear circuit for kb-b")
	}
}
