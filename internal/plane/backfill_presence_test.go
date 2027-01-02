package plane

import (
	"context"
	"errors"
	"testing"

	"stratum/internal/versiondoc"
)

type presencePullerStub struct {
	vdl          *versiondoc.MockVersionDocList
	pulledFrom   []string
	pulledTarget []int64
}

func (p *presencePullerStub) PullVersionData(ctx context.Context, addr, kbID string, versionID int64) error {
	p.pulledFrom = append(p.pulledFrom, addr)
	p.pulledTarget = append(p.pulledTarget, versionID)
	return p.vdl.CommitVersion(ctx, kbID, versionID, []string{"doc-1"})
}

type peerPresenceMap struct {
	has map[string]map[int64]bool
	err map[string]error
}

func (m *peerPresenceMap) HasVersion(_ context.Context, peerAddr, _ string, versionID int64) (bool, error) {
	if e := m.err[peerAddr]; e != nil {
		return false, e
	}
	return m.has[peerAddr][versionID], nil
}

// TestEnsureData_DiscoversPeerViaVersionPresenceWhenNoCursorQuerier pins the
// restarted two-tier storage node scenario: CursorQuerier is nil, DataSourceRegistry
// is empty, HoldersCache is empty, and LeaderDataSource is nil. EnsureData must
// probe replica peers via VersionPresence and pull from a confirmed holder.
func TestEnsureData_DiscoversPeerViaVersionPresenceWhenNoCursorQuerier(t *testing.T) {
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	puller := &presencePullerStub{vdl: vdl}
	presence := &peerPresenceMap{
		has: map[string]map[int64]bool{
			"peer-1:9000": {3: true},
			"peer-2:9000": {5: true},
		},
	}

	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		Puller:          puller,
		LocalVersions:   vdl,
		Presence:        presence,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"peer-1:9000", "peer-2:9000"}, nil },
		ReplicaCount:    3,
		// Two-tier topology: no CursorQuerier, no LeaderDataSource, empty HoldersCache.
		Resolve: func(context.Context, string, int64) (string, bool, error) { return "", false, nil },
		Verify:  func(context.Context, string, int64) bool { return true },
	})

	if err := dp.EnsureData(ctx, "kb-1", 5); err != nil {
		t.Fatalf("EnsureData(kb-1, 5): %v", err)
	}
	if len(puller.pulledFrom) != 1 || puller.pulledFrom[0] != "peer-2:9000" {
		t.Fatalf("pulledFrom = %v, want [peer-2:9000]", puller.pulledFrom)
	}
	if !dp.HasCommittedVersion(ctx, "kb-1", 5) {
		t.Fatal("expected v5 to be committed locally after EnsureData")
	}
}

// TestHoldersCache_StoreExactDoesNotAssumeLowerVersions verifies that exact
// VersionPresence entries only answer for the exact version they proved.
func TestHoldersCache_StoreExactDoesNotAssumeLowerVersions(t *testing.T) {
	c := NewHoldersCache(HoldersCacheConfig{})
	c.StoreExact("kb-1", 10, []string{"peer-2:9000"})

	if addrs, ok := c.Lookup("kb-1", 10); !ok || len(addrs) != 1 || addrs[0] != "peer-2:9000" {
		t.Fatalf("Lookup(10) = (%v, %v), want ([peer-2:9000], true)", addrs, ok)
	}
	if addrs, ok := c.Lookup("kb-1", 9); ok {
		t.Fatalf("Lookup(9) = (%v, true), want miss for exact-version entry", addrs)
	}
}

// TestConfirmVersionQuorum_HandlesReachableAndBootingPeers verifies exact
// per-version quorum probing during startup recovery.
func TestConfirmVersionQuorum_HandlesReachableAndBootingPeers(t *testing.T) {
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	if err := vdl.CommitVersion(ctx, "kb-1", 4, []string{"doc-1"}); err != nil {
		t.Fatal(err)
	}

	// 1. Both peers unreachable -> error (retryable).
	dpBooting := NewLocalDataPlane(LocalDataPlaneConfig{
		LocalVersions:   vdl,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"p1", "p2"}, nil },
		ReplicaCount:    3,
		Presence: &peerPresenceMap{
			err: map[string]error{"p1": errors.New("refused"), "p2": errors.New("refused")},
		},
	})
	if ok, err := dpBooting.ConfirmVersionQuorum(ctx, "kb-1", 4); err == nil || ok {
		t.Fatalf("booting peers: ConfirmVersionQuorum = (%v, %v), want (false, err)", ok, err)
	}

	// 2. One peer holds v4 -> 2/3 quorum reached.
	dpQuorum := NewLocalDataPlane(LocalDataPlaneConfig{
		LocalVersions:   vdl,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"p1", "p2"}, nil },
		ReplicaCount:    3,
		Presence: &peerPresenceMap{
			has: map[string]map[int64]bool{"p1": {4: true}, "p2": {}},
		},
	})
	if ok, err := dpQuorum.ConfirmVersionQuorum(ctx, "kb-1", 4); err != nil || !ok {
		t.Fatalf("quorum reached: ConfirmVersionQuorum = (%v, %v), want (true, nil)", ok, err)
	}

	// 3. Both peers reachable and neither holds v4 -> (false, nil).
	dpMinority := NewLocalDataPlane(LocalDataPlaneConfig{
		LocalVersions:   vdl,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"p1", "p2"}, nil },
		ReplicaCount:    3,
		Presence: &peerPresenceMap{
			has: map[string]map[int64]bool{"p1": {}, "p2": {}},
		},
	})
	if ok, err := dpMinority.ConfirmVersionQuorum(ctx, "kb-1", 4); err != nil || ok {
		t.Fatalf("minority: ConfirmVersionQuorum = (%v, %v), want (false, nil)", ok, err)
	}

	// 4. 3 replicas: local holds (1), p1 says false, p2 times out -> holders(1)+unanswered(1)=2 >= quorum(2),
	//    must return retryable error rather than definite negative.
	dpUncertain := NewLocalDataPlane(LocalDataPlaneConfig{
		LocalVersions:   vdl,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"p1", "p2"}, nil },
		ReplicaCount:    3,
		Presence: &peerPresenceMap{
			has: map[string]map[int64]bool{"p1": {}},
			err: map[string]error{"p2": context.DeadlineExceeded},
		},
	})
	if ok, err := dpUncertain.ConfirmVersionQuorum(ctx, "kb-1", 4); err == nil || ok {
		t.Fatalf("uncertain quorum (1 holder + 1 false + 1 unanswered): ConfirmVersionQuorum = (%v, %v), want (false, retryable err)", ok, err)
	}
}

// TestEnsureData_IndependentTargetPullNotBlockedByMissingHistory verifies that
// pulling target v5 succeeds directly from peer-A even when local cursor is 1
// and peer-B (holding v4) is missing historical v2.
func TestEnsureData_IndependentTargetPullNotBlockedByMissingHistory(t *testing.T) {
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	if err := vdl.CommitVersion(ctx, "kb-1", 1, []string{"doc-1"}); err != nil {
		t.Fatal(err)
	}
	puller := &presencePullerStub{vdl: vdl}
	presence := &peerPresenceMap{
		has: map[string]map[int64]bool{
			"peer-a:9000": {5: true},
			"peer-b:9000": {4: true},
		},
	}

	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		Puller:          puller,
		LocalVersions:   vdl,
		Presence:        presence,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"peer-a:9000", "peer-b:9000"}, nil },
		ReplicaCount:    3,
		Resolve:         func(context.Context, string, int64) (string, bool, error) { return "", false, nil },
		Verify:          func(context.Context, string, int64) bool { return true },
	})
	dp.MarkVersionContiguous("kb-1", 1)

	if err := dp.EnsureData(ctx, "kb-1", 5); err != nil {
		t.Fatalf("EnsureData(kb-1, 5) blocked by missing history: %v", err)
	}
	if len(puller.pulledTarget) != 1 || puller.pulledTarget[0] != 5 || puller.pulledFrom[0] != "peer-a:9000" {
		t.Fatalf("pulled = (%v from %v), want ([5] from [peer-a:9000])", puller.pulledTarget, puller.pulledFrom)
	}
}
