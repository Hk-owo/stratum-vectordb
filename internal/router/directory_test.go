package router

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "stratum/api/proto/stratum"
	serrors "stratum/internal/errors"
	"stratum/internal/owner"
	"stratum/internal/storage"
)

func testRouteDirectory(t *testing.T) storage.Directory {
	t.Helper()
	d := storage.NewDirectory()
	var nodes []storage.Node
	for id := int64(1); id <= 5; id++ {
		nodes = append(nodes, storage.Node{ID: id, Addr: fmt.Sprintf("s%d", id)})
	}
	if err := d.RegisterNodes(0, nodes); err != nil {
		t.Fatal(err)
	}
	for kb, ids := range map[string][]int64{"A": {1, 2, 3}, "B": {2, 4, 5}} {
		if err := d.AssignNew(storage.Placement{KBID: kb, Epoch: 1, ReplicaIDs: ids, RequiredReplicas: 3, OperationID: kb}); err != nil {
			t.Fatal(err)
		}
	}
	d.ActiveVersions = map[string]int64{"A": 9, "B": 10}
	return d
}

func directoryRouter(t *testing.T, refresh func(context.Context) (routeSnapshot, error)) *Router {
	t.Helper()
	r := &Router{requireDirectory: true, storageAddrs: []string{"s1", "s2", "s3", "s4", "s5"}, ownerInactiveK: 1}
	r.routes = NewRouteTable(refresh, time.Minute, nil)
	r.routes.Refresh(context.Background())
	return r
}

func TestDirectoryRoutesOnlyOverlappingKBCandidates(t *testing.T) {
	d := testRouteDirectory(t)
	r := directoryRouter(t, func(context.Context) (routeSnapshot, error) {
		return routeSnapshot{directory: &d, expected: d.ActiveVersions}, nil
	})
	for _, kb := range []string{"A", "B"} {
		var tried []int
		_, _ = Forward(r, context.Background(), pb.QueryService_Query_FullMethodName, kb, func(idx int, ctx context.Context) (int, error) {
			snap, ok := storage.Bound(ctx, kb)
			if !ok || snap.ActiveVersion != d.ActiveVersions[kb] {
				t.Fatal("inconsistent route snapshot")
			}
			tried = append(tried, idx)
			return 0, serrors.ToGRPCStatus(serrors.ErrIndexNotReady)
		})
		sort.Ints(tried)
		want := map[string][]int{"A": {0, 1, 2}, "B": {1, 3, 4}}[kb]
		if !reflect.DeepEqual(tried, want) {
			t.Fatalf("%s candidates=%v want=%v", kb, tried, want)
		}
	}
}

func TestDirectoryUnknownNeverScansStorageAndDeletionStaysDistinct(t *testing.T) {
	d := testRouteDirectory(t)
	d.Delete("A")
	r := directoryRouter(t, func(context.Context) (routeSnapshot, error) { return routeSnapshot{directory: &d}, nil })
	for kb, reason := range map[string]string{"absent": "placement_unknown", "A": "knowledge_base_deleted"} {
		_, err := Forward(r, context.Background(), pb.QueryService_Query_FullMethodName, kb, func(int, context.Context) (int, error) { t.Fatal("unknown/deleted KB scanned storage"); return 0, nil })
		if serrors.ReasonOf(err) != reason {
			t.Fatalf("%s: %v", kb, err)
		}
	}
}

func TestDirectoryRefreshAfterStaleResponseIsBounded(t *testing.T) {
	d := testRouteDirectory(t)
	var refreshes atomic.Int32
	r := directoryRouter(t, func(context.Context) (routeSnapshot, error) {
		dir := d.Clone()
		if refreshes.Add(1) > 1 {
			p := dir.Placements["A"]
			p.Epoch = 2
			dir.Placements["A"] = p
			dir.ActiveVersions["A"] = 11
		}
		return routeSnapshot{directory: &dir, expected: dir.ActiveVersions}, nil
	})
	var calls int
	got, err := Forward(r, context.Background(), pb.QueryService_Query_FullMethodName, "A", func(_ int, ctx context.Context) (int, error) {
		calls++
		snap, _ := storage.Bound(ctx, "A")
		if snap.Placement.Epoch == 1 {
			return 0, serrors.ToGRPCStatus(serrors.ErrPlacementStale)
		}
		if snap.ActiveVersion != 11 {
			t.Fatal("refreshed placement mixed with previous active version")
		}
		return 7, nil
	})
	if err != nil || got != 7 || calls != 2 || refreshes.Load() != 2 {
		t.Fatalf("got=%d err=%v calls=%d refreshes=%d", got, err, calls, refreshes.Load())
	}
}

func TestDirectoryRefreshCoalescesConcurrentMisses(t *testing.T) {
	var calls atomic.Int32
	table := NewRouteTable(func(context.Context) (routeSnapshot, error) { calls.Add(1); return routeSnapshot{}, nil }, time.Minute, nil)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); table.RefreshAfter(context.Background(), 0) }()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatal("refresh storm:", calls.Load())
	}
}

func TestDirectoryMemberReorderKeepsConnectionIdentity(t *testing.T) {
	d := testRouteDirectory(t)
	s, err := d.Resolve("A")
	if err != nil {
		t.Fatal(err)
	}
	s.Nodes = []storage.Node{s.Nodes[2], s.Nodes[0], s.Nodes[1]}
	r := &Router{storageAddrs: []string{"s1", "s2", "s3", "s4", "s5"}}
	tiers, err := r.directoryTiers(s, 9, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	var flat []int
	for _, tier := range tiers {
		flat = append(flat, tier...)
	}
	sort.Ints(flat)
	if !reflect.DeepEqual(flat, []int{0, 1, 2}) {
		t.Fatal("directory order changed connection identity:", flat)
	}
}

func TestDirectoryHealthGatesOnlyItsOwnKnowledgeBase(t *testing.T) {
	d := testRouteDirectory(t)
	r := directoryRouter(t, func(context.Context) (routeSnapshot, error) {
		return routeSnapshot{directory: &d, health: map[string]storage.Health{
			"A": {Known: true}, "B": {Known: true, Degraded: true, Detail: "one of three replicas live"},
		}}, nil
	})
	if err := r.writeGate("A"); err != nil {
		t.Fatal("healthy KB blocked by unrelated replicas:", err)
	}
	if err := r.writeGate("B"); serrors.ReasonOf(err) != "kb_storage_degraded" {
		t.Fatal("KB-scoped health missing:", err)
	}
	if err := r.writeGate("unknown"); err != nil {
		t.Fatal("unknown soft state must allow the actual write to decide:", err)
	}
}

func TestDirectoryPinnedVersionUsesItsOwnOwnerWithinKB(t *testing.T) {
	d := testRouteDirectory(t)
	// Use an active version in a different owner bucket so active and pinned
	// versions have distinct primary owners; otherwise ignoring WithPinnedVersion
	// would still route to the same node and pass silently.
	d.ActiveVersions["A"] = 33
	r := directoryRouter(t, func(context.Context) (routeSnapshot, error) { return routeSnapshot{directory: &d}, nil })
	want := owner.BucketedOwners("A", 3, []string{"s1", "s2", "s3"}, 1, owner.DefaultVersionBucketSize)[0]
	activeOwner := owner.BucketedOwners("A", d.ActiveVersions["A"], []string{"s1", "s2", "s3"}, 1, owner.DefaultVersionBucketSize)[0]
	if want == activeOwner {
		t.Fatalf("precondition failed: pinned v3 and active v%d share primary owner %s", d.ActiveVersions["A"], want)
	}
	got, err := Forward(r, context.Background(), pb.QueryService_Query_FullMethodName, "A", func(i int, _ context.Context) (string, error) { return r.storageAddrs[i], nil }, WithPinnedVersion(3))
	if err != nil || got != want {
		t.Fatalf("pinned version owner=%s want=%s err=%v", got, want, err)
	}
}

func TestDirectoryActiveK1DeterministicOtherAndABOverflow(t *testing.T) {
	d := testRouteDirectory(t)
	snap, err := d.Resolve("A")
	if err != nil {
		t.Fatal(err)
	}
	snap.ActiveVersion = d.ActiveVersions["A"]

	r := &Router{
		requireDirectory:            true,
		storageAddrs:                []string{"s1", "s2", "s3", "s4", "s5"},
		ownerInactiveK:              1,
		ownerActiveK:                1,
		ownerActiveOverflowInflight: 24,
		storageInflight:             newInflight(5),
		activePriority:              newIndexPriorityWithTable(time.Minute, []float64{0, 5, 10}, nil),
	}
	r.routes = NewRouteTable(func(context.Context) (routeSnapshot, error) {
		return routeSnapshot{directory: &d, expected: d.ActiveVersions}, nil
	}, time.Minute, nil)
	r.routes.Refresh(context.Background())

	ranked := owner.BucketedOwners("A", snap.ActiveVersion, []string{"s1", "s2", "s3"}, 3, owner.DefaultVersionBucketSize)
	idxFor := map[string]int{"s1": 0, "s2": 1, "s3": 2}
	r0, r1, r2 := idxFor[ranked[0]], idxFor[ranked[1]], idxFor[ranked[2]]

	// 1. Steady-state k=1: primary=[rank0], other=[rank1, rank2] in exact Rendezvous order.
	for i := 0; i < 10; i++ {
		tiers, err := r.directoryTiers(snap, snap.ActiveVersion, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if len(tiers) != 2 || !reflect.DeepEqual(tiers[0], []int{r0}) || !reflect.DeepEqual(tiers[1], []int{r1, r2}) {
			t.Fatalf("steady tiers = %v, want [[%d] [%d %d]]", tiers, r0, r1, r2)
		}
	}

	// 2. Strategy B overflow suppressed when rank-1 is at least as busy as rank-0.
	r.storageInflight[r0].n.Store(24)
	r.storageInflight[r1].n.Store(24)
	tiers, err := r.directoryTiers(snap, snap.ActiveVersion, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(tiers) != 2 || !reflect.DeepEqual(tiers[0], []int{r0}) {
		t.Fatalf("equal-load tiers = %v, must NOT wake rank-1", tiers)
	}

	// 3. Strategy B overflow triggers when inflight(rank0) >= 24 && inflight(rank1) < inflight(rank0).
	r.storageInflight[r1].n.Store(2)
	tiers, err = r.directoryTiers(snap, snap.ActiveVersion, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(tiers) != 2 || !reflect.DeepEqual(sortedInts(tiers[0]), sortedInts([]int{r0, r1})) || !reflect.DeepEqual(tiers[1], []int{r2}) {
		t.Fatalf("overflow tiers = %v, want primary={%d,%d} other=[%d]", tiers, r0, r1, r2)
	}

	// Verify forwardPeers path applies identical Strategy B overflow and deterministic other order.
	r.storageInflight[r0].n.Store(0)
	r.storageInflight[r1].n.Store(0)
	peers := []*storagePeer{
		{key: endpointKey{addr: "s1"}, breaker: newBreaker(defaultBreakerConfig), load: newInflight(1)[0], lag: newLagRecords(time.Minute)},
		{key: endpointKey{addr: "s2"}, breaker: newBreaker(defaultBreakerConfig), load: newInflight(1)[0], lag: newLagRecords(time.Minute)},
		{key: endpointKey{addr: "s3"}, breaker: newBreaker(defaultBreakerConfig), load: newInflight(1)[0], lag: newLagRecords(time.Minute)},
	}
	peers[r0].load.n.Store(25)
	peers[r1].load.n.Store(1)
	var called []int
	got, err := forwardPeers(r, context.Background(), "A", snap.ActiveVersion, &snap, peers, func(idx int, _ context.Context) (int, error) {
		called = append(called, idx)
		return idx, nil
	}, time.Now())
	if err != nil {
		t.Fatalf("forwardPeers: %v", err)
	}
	if got != r1 || len(called) != 1 {
		t.Fatalf("forwardPeers with overflow chose idx=%d (called=%v), want least-loaded rank-1=%d", got, called, r1)
	}

	// 4. Strategy A scale-up: sustained active observations raise k=1 -> k=2 -> k=3.
	for i := 0; i < 6; i++ {
		r.observeQueryPriority("A", snap.ActiveVersion, true)
	}
	if gotK := r.effectiveOwnerK("A", snap.ActiveVersion, true, 3); gotK != 2 {
		t.Fatalf("after Strategy A tier 1, k = %d, want 2", gotK)
	}
	for i := 0; i < 6; i++ {
		r.observeQueryPriority("A", snap.ActiveVersion, true)
	}
	if gotK := r.effectiveOwnerK("A", snap.ActiveVersion, true, 3); gotK != 3 {
		t.Fatalf("after Strategy A tier 2, k = %d, want 3", gotK)
	}
}

func TestForwardTiers_RetriesAttemptTimeoutToRank1(t *testing.T) {
	addrs := []string{"s1", "s2", "s3"}
	ranked := owner.BucketedOwners("kb-failover", 2, addrs, len(addrs), owner.DefaultVersionBucketSize)
	idxOf := map[string]int{"s1": 0, "s2": 1, "s3": 2}
	r0, r1 := idxOf[ranked[0]], idxOf[ranked[1]]

	r := &Router{
		storageInflight: newInflight(3),
		activePriority:  newIndexPriorityWithTable(time.Minute, DefaultActivePriorityTable, nil),
		ownerActiveK:    1,
	}
	snap := storage.Snapshot{
		Placement:     storage.Placement{KBID: "kb-failover", Epoch: 1, ReplicaIDs: []int64{1, 2, 3}},
		Nodes:         []storage.Node{{ID: 1, Addr: "s1"}, {ID: 2, Addr: "s2"}, {ID: 3, Addr: "s3"}},
		ActiveVersion: 2,
	}
	peers := []*storagePeer{
		{key: endpointKey{addr: "s1"}, breaker: newBreaker(defaultBreakerConfig), load: newInflight(1)[0], lag: newLagRecords(time.Minute)},
		{key: endpointKey{addr: "s2"}, breaker: newBreaker(defaultBreakerConfig), load: newInflight(1)[0], lag: newLagRecords(time.Minute)},
		{key: endpointKey{addr: "s3"}, breaker: newBreaker(defaultBreakerConfig), load: newInflight(1)[0], lag: newLagRecords(time.Minute)},
	}

	parentCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var called []int
	got, err := forwardPeers(r, parentCtx, "kb-failover", 2, &snap, peers, func(idx int, attemptCtx context.Context) (int, error) {
		called = append(called, idx)
		if idx == r0 {
			<-attemptCtx.Done()
			return 0, attemptCtx.Err()
		}
		return idx, nil
	}, time.Now())
	if err != nil {
		t.Fatalf("forwardPeers failed to fail over past rank-0 attempt timeout: %v (called=%v)", err, called)
	}
	if got != r1 || !reflect.DeepEqual(called, []int{r0, r1}) {
		t.Fatalf("failover path = %v (winner=%d), want [%d %d] (winner=%d)", called, got, r0, r1, r1)
	}
}
