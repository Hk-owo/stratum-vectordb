package router

import (
	"testing"
	"time"

	"stratum/internal/storage"
)

func TestRouterStatusSnapshotStatic(t *testing.T) {
	rt, err := NewRouter(Config{
		Addrs:        []string{"127.0.0.1:17000", "127.0.0.1:17001"},
		StorageAddrs: []string{"127.0.0.1:17011"},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer rt.Close()

	// Trip the first control breaker and simulate one in-flight storage request.
	now := time.Now()
	rt.controlBreakers[0].tripLocked(now)
	rt.storageInflight[0].n.Store(3)

	snap := rt.StatusSnapshot()
	if snap.OpenBreakers != 1 {
		t.Fatalf("OpenBreakers = %d, want 1", snap.OpenBreakers)
	}
	if len(snap.ControlNodes) != 2 {
		t.Fatalf("len(ControlNodes) = %d, want 2", len(snap.ControlNodes))
	}
	if snap.ControlNodes[0].BreakerState != "open" {
		t.Fatalf("control[0] breaker = %q, want open", snap.ControlNodes[0].BreakerState)
	}
	if snap.ControlNodes[1].BreakerState != "closed" {
		t.Fatalf("control[1] breaker = %q, want closed", snap.ControlNodes[1].BreakerState)
	}
	if len(snap.StorageNodes) != 1 || snap.StorageNodes[0].Inflight != 3 {
		t.Fatalf("storage snapshot unexpected: %+v", snap.StorageNodes)
	}
}

func TestBreakerSnapshotIsReadOnlyAndFiltersWindow(t *testing.T) {
	// nil breaker defaults to closed.
	var nilBreaker *breaker
	if st, f, tot := nilBreaker.snapshot(time.Now()); st != "closed" || f != 0 || tot != 0 {
		t.Fatalf("nil breaker snapshot = (%q, %d, %d), want (closed, 0, 0)", st, f, tot)
	}

	b := newBreaker(breakerConfig{
		window:         10 * time.Second,
		cooldown:       5 * time.Second,
		minSamples:     2,
		failureRatio:   0.5,
		halfOpenProbes: 1,
	})
	t0 := time.Now()
	b.addSampleLocked(t0.Add(-20*time.Second), false) // expired
	b.addSampleLocked(t0.Add(-2*time.Second), true)
	b.addSampleLocked(t0.Add(-1*time.Second), false)
	st, f, tot := b.snapshot(t0)
	if st != "closed" || f != 1 || tot != 2 {
		t.Fatalf("window snapshot = (%q, %d, %d), want (closed, 1, 2)", st, f, tot)
	}

	// Without recording new samples, snapshot itself must filter out buckets
	// that have aged past the window during idle periods without mutating state.
	stIdle, fIdle, totIdle := b.snapshot(t0.Add(20 * time.Second))
	if stIdle != "closed" || fIdle != 0 || totIdle != 0 {
		t.Fatalf("idle expired snapshot = (%q, %d, %d), want (closed, 0, 0)", stIdle, fIdle, totIdle)
	}
	if _, fAgain, totAgain := b.snapshot(t0); fAgain != 1 || totAgain != 2 {
		t.Fatalf("snapshot mutated bucket counts: got (%d, %d), want (1, 2)", fAgain, totAgain)
	}

	// After cooldown elapses, snapshot reports half-open without mutating b.state.
	b.tripLocked(t0)
	stAfter, _, _ := b.snapshot(t0.Add(6 * time.Second))
	if stAfter != "half-open" {
		t.Fatalf("post-cooldown snapshot = %q, want half-open", stAfter)
	}
	b.mu.Lock()
	actualState := b.state
	b.mu.Unlock()
	if actualState != breakerOpen {
		t.Fatalf("snapshot mutated breaker state to %v, want %v", actualState, breakerOpen)
	}
}

func TestRouterStatusSnapshotDirectoryModeUsesStoragePool(t *testing.T) {
	rt, err := NewRouter(Config{
		RequireDirectory: true,
		Addrs:            []string{"127.0.0.1:17000"},
		StorageAddrs:     []string{"127.0.0.1:17011"},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer rt.Close()

	n11 := storage.Node{ID: 11, Addr: "127.0.0.1:17101", State: storage.NodeActive}
	n12 := storage.Node{ID: 12, Addr: "127.0.0.1:17102", State: storage.NodeActive}
	dir := storage.Directory{
		Revision: 2,
		Nodes: map[int64]storage.Node{
			11: n11,
			12: n12,
		},
	}
	rt.storagePool.reconcile(dir)

	peers, release, err := rt.storagePool.acquire([]storage.Node{n11})
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer release()

	peers[0].breaker.tripLocked(time.Now())
	peers[0].load.n.Store(4)

	snap := rt.StatusSnapshot()
	if len(snap.StorageNodes) != 2 {
		t.Fatalf("len(StorageNodes) = %d, want 2: %+v", len(snap.StorageNodes), snap.StorageNodes)
	}
	if snap.StorageNodes[0].Addr != "127.0.0.1:17101" ||
		snap.StorageNodes[0].BreakerState != "open" ||
		snap.StorageNodes[0].Inflight != 4 {
		t.Fatalf("storage[0] unexpected: %+v", snap.StorageNodes[0])
	}
	if snap.StorageNodes[1].Addr != "127.0.0.1:17102" ||
		snap.StorageNodes[1].BreakerState != "closed" ||
		snap.StorageNodes[1].Inflight != 0 {
		t.Fatalf("storage[1] unexpected: %+v", snap.StorageNodes[1])
	}
	if snap.OpenBreakers != 1 {
		t.Fatalf("OpenBreakers = %d, want 1", snap.OpenBreakers)
	}
}
