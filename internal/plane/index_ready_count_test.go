package plane

import (
	"context"
	"errors"
	"testing"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/storage"
	"stratum/internal/types"
)

// TestIndexReadyReplicaCount_ExcludesTheAsker is the exact question §8.6(d)'s
// rolling cleanup asks before it takes a replica out of service: it probes the
// KB's other replicas via WithIndexPresence and counts those holding an index.
func TestIndexReadyReplicaCount_ExcludesTheAsker(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {{VersionID: 7}},
	}}
	snap := storage.Snapshot{
		Placement: storage.Placement{KBID: "kb-1", Epoch: 1, ReplicaIDs: []int64{1, 2, 3}, RequiredReplicas: 3},
		Nodes: []storage.Node{
			{ID: 1, Addr: "s1:7000", State: storage.NodeActive},
			{ID: 2, Addr: "s2:7000", State: storage.NodeActive},
			{ID: 3, Addr: "s3:7000", State: storage.NodeActive},
		},
	}
	present := map[string]struct {
		ok bool
		id int64
	}{
		"s1:7000": {true, 1},
		"s2:7000": {true, 2},
		"s3:7000": {true, 3},
	}
	cp := NewLocalControlPlane(
		meta,
		WithKBPlacement(func(context.Context, string) (storage.Snapshot, error) { return snap, nil }),
		WithIndexPresence(func(_ context.Context, addr, _ string, _ int64) (bool, int64, error) {
			p := present[addr]
			return p.ok, p.id, nil
		}),
	)

	got, err := cp.IndexReadyReplicaCount(context.Background(), "kb-1", 7, 2)
	if err != nil {
		t.Fatalf("IndexReadyReplicaCount: %v", err)
	}
	if got != 2 {
		t.Fatalf("count = %d, want 2 (three are serving, one of them is the asker)", got)
	}

	// A node that is not in the set changes nothing.
	got, err = cp.IndexReadyReplicaCount(context.Background(), "kb-1", 7, 99)
	if err != nil {
		t.Fatalf("IndexReadyReplicaCount: %v", err)
	}
	if got != 3 {
		t.Fatalf("count = %d, want 3 when the asker is not among the servers", got)
	}
}

func TestIndexReadyReplicaCount_RejectsAliasedOrMismatchedIdentity(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {{VersionID: 7}},
	}}
	snap := storage.Snapshot{
		Placement: storage.Placement{KBID: "kb-1", Epoch: 1, ReplicaIDs: []int64{1, 2, 3}, RequiredReplicas: 3},
		Nodes: []storage.Node{
			{ID: 1, Addr: "s1:7000", State: storage.NodeActive},
			{ID: 2, Addr: "s2-alias:7000", State: storage.NodeActive}, // misconfigured alias pointing to node 1
			{ID: 3, Addr: "s3:7000", State: storage.NodeActive},
		},
	}
	cp := NewLocalControlPlane(
		meta,
		WithKBPlacement(func(context.Context, string) (storage.Snapshot, error) { return snap, nil }),
		WithIndexPresence(func(_ context.Context, addr, _ string, _ int64) (bool, int64, error) {
			switch addr {
			case "s1:7000", "s2-alias:7000":
				return true, 1, nil // answers as node 1
			case "s3:7000":
				return true, 3, nil
			default:
				return false, 0, nil
			}
		}),
	)

	got, err := cp.IndexReadyReplicaCount(context.Background(), "kb-1", 7, 1)
	if err != nil {
		t.Fatalf("IndexReadyReplicaCount: %v", err)
	}
	if got != 1 {
		t.Fatalf("count = %d, want 1 (s2-alias answered as asker node 1 and must not be counted)", got)
	}
}

// TestIndexReadyReplicaCount_WithoutProberReturnsZero verifies that an unwired
// prober safely under-reports 0 rather than failing.
func TestIndexReadyReplicaCount_WithoutProberReturnsZero(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {{VersionID: 7}},
	}}
	cp := NewLocalControlPlane(meta)

	got, err := cp.IndexReadyReplicaCount(context.Background(), "kb-1", 7, 1)
	if err != nil {
		t.Fatalf("IndexReadyReplicaCount: %v", err)
	}
	if got != 0 {
		t.Fatalf("count = %d, want 0 when no prober is wired", got)
	}
}

// TestIndexReadyReplicaCount_UnknownVersionIsAnError: "this version is gone" and
// "nobody is serving it" call for opposite actions — the first means stop, the
// second means wait — so the caller has to be able to tell them apart.
func TestIndexReadyReplicaCount_UnknownVersionIsAnError(t *testing.T) {
	meta := &stubMeta{versions: map[string][]types.VersionMeta{
		"kb-1": {{VersionID: 7}},
	}}
	cp := NewLocalControlPlane(meta)

	_, err := cp.IndexReadyReplicaCount(context.Background(), "kb-1", 8, 1)
	if !errors.Is(err, stratumerrors.ErrVersionNotFound) {
		t.Fatalf("error = %v, want ErrVersionNotFound", err)
	}
}
