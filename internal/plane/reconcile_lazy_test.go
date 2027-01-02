package plane

import (
	"context"
	"testing"

	"stratum/internal/types"
)

// TestReconcileIndexes_RebuildsOnlyActive pins the policy reconcile must
// follow INSIDE the retention window — the same policy the branch just below the
// window already follows.
//
// Leaving an artifact absent is always a valid answer, because EnsureIndex rebuilds
// on demand the moment anyone actually asks for the version. Reconcile's job is to
// give a HEAD START to the durable active version that every query hits.
func TestReconcileIndexes_RebuildsOnlyActive(t *testing.T) {
	meta := &stubMeta{
		kbs: []types.KnowledgeBaseMeta{{KBID: "kb-1", ActiveVersionID: 3}},
		versions: map[string][]types.VersionMeta{
			"kb-1": {
				// Non-durable: skipped entirely.
				{VersionID: 1, KBID: "kb-1", DataStatus: types.DataStatusPending},
				// Durable and missing, but NOT active: leave it absent. Whoever wants
				// it triggers the build through EnsureIndex.
				{VersionID: 2, KBID: "kb-1", DataStatus: types.DataStatusDurable},
				// ACTIVE, durable, missing: worth a head start, every query hits it.
				{VersionID: 3, KBID: "kb-1", DataStatus: types.DataStatusDurable},
				// Durable, missing, not active — same as v2.
				{VersionID: 4, KBID: "kb-1", DataStatus: types.DataStatusDurable},
			},
		},
	}
	store := &stubIndexStore{}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{IndexManager: store})

	if _, err := dp.ReconcileIndexes(context.Background(), meta, 0); err != nil {
		t.Fatalf("ReconcileIndexes: %v", err)
	}

	triggered := map[int64]bool{}
	for _, id := range store.triggered {
		triggered[id] = true
	}
	if !triggered[3] {
		t.Errorf("triggered = %v, want v3 — it is the durable active version", store.triggered)
	}
	if triggered[1] || triggered[2] || triggered[4] {
		t.Errorf("triggered = %v, want only v3: non-durable or non-active missing "+
			"artifacts are not rebuilt eagerly at reconcile", store.triggered)
	}
}

// TestReconcileIndexes_DoesNotRebuildInactiveDurableAfterRestart is the scenario from
// the pressure test, reduced to its essentials: a knowledge base whose history lost
// every artifact, plus one knowledge base with a pending write. Reconcile must
// not bury the cluster under the historical backlog.
func TestReconcileIndexes_DoesNotRebuildInactiveDurableAfterRestart(t *testing.T) {
	history := make([]types.VersionMeta, 0, 40)
	for id := int64(1); id <= 40; id++ {
		history = append(history, types.VersionMeta{
			VersionID: id, KBID: "kb-old", DataStatus: types.DataStatusDurable,
		})
	}
	meta := &stubMeta{
		kbs: []types.KnowledgeBaseMeta{
			{KBID: "kb-old", ActiveVersionID: 40}, // serving the newest version of an old KB
			{KBID: "kb-new"},                      // no active version yet: being created
		},
		versions: map[string][]types.VersionMeta{
			"kb-old": history,
			"kb-new": {{VersionID: 41, KBID: "kb-new", DataStatus: types.DataStatusPending}},
		},
	}
	store := &stubIndexStore{}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{IndexManager: store})

	if _, err := dp.ReconcileIndexes(context.Background(), meta, 0); err != nil {
		t.Fatalf("ReconcileIndexes: %v", err)
	}

	// Only the active version of the old KB is rebuilt; thirty-nine historical
	// artifacts stay absent and the non-durable pending write is left untouched.
	if len(store.triggered) != 1 || store.triggered[0] != 40 {
		t.Fatalf("triggered = %v, want only [40] (active durable version of kb-old)", store.triggered)
	}
}

// The retention window is counted over artifacts ON DISK, not over the control
// layer's version set — EnforceDiskRetention works on the `.index` files it
// finds, and a version that never produced one here is not in its window either.
//
// Here the set holds versions 1..10, only 8..10 ever produced an artifact, and the
// policy keeps 3. Counted over the version set the window would start at version 8
// — so the rolled-back active v2 would look "dropped" and be skipped. Counted over
// what is on disk there is nothing to drop (the three artifacts fit inside the
// window), and the active version keeps its head start.
func TestReconcileIndexes_WindowFollowsArtifactsNotTheVersionSet(t *testing.T) {
	versions := make([]types.VersionMeta, 0, 10)
	for id := int64(1); id <= 10; id++ {
		versions = append(versions, types.VersionMeta{VersionID: id, KBID: "kb-1", DataStatus: types.DataStatusDurable})
	}
	meta := &stubMeta{
		kbs:      []types.KnowledgeBaseMeta{{KBID: "kb-1", ActiveVersionID: 2}},
		versions: map[string][]types.VersionMeta{"kb-1": versions},
	}
	// Only 8..10 are on disk; 1..7 never had an artifact here.
	store := &stubIndexStore{exists: map[int64]bool{8: true, 9: true, 10: true}}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{IndexManager: store})

	// Guard the premise: counted over the version set, the window would start at
	// version 8 and the active v2 would be skipped as "retention-dropped". If
	// that stops holding, the assertions below stop proving anything.
	versionIDs := make([]int64, 0, len(versions))
	for _, v := range versions {
		versionIDs = append(versionIDs, v.VersionID)
	}
	if old := retentionCutoffOf(versionIDs, 3); old != 8 {
		t.Fatalf("premise changed: counting the window over the version set gives cutoff %d, want 8", old)
	}

	durable, err := dp.ReconcileIndexes(context.Background(), meta, 3)
	if err != nil {
		t.Fatalf("ReconcileIndexes: %v", err)
	}
	if len(durable) != 3 {
		t.Fatalf("durable = %v, want exactly the three artifacts on disk", durable)
	}

	if len(store.triggered) != 1 || store.triggered[0] != 2 {
		t.Errorf("triggered = %v, want only v2: it is ACTIVE, and once the window is "+
			"counted over on-disk artifacts there is nothing below it to call dropped", store.triggered)
	}
}

// retentionCutoffOf counts files, which is why the same retentionCount yields
// different answers for different on-disk sets.
func TestRetentionCutoffOf(t *testing.T) {
	cases := []struct {
		name   string
		onDisk []int64
		keep   int
		want   int64
	}{
		{"policy off", []int64{1, 2, 3}, 0, -1},
		{"nothing on disk", nil, 3, -1},
		{"fewer artifacts than the window keeps", []int64{8, 9, 10}, 3, -1},
		{"window starts inside the on-disk set", []int64{1, 2, 3, 4, 5}, 2, 4},
		{"unsorted input", []int64{5, 1, 4, 2, 3}, 2, 4},
		{"single artifact kept", []int64{1, 2, 3}, 1, 3},
	}
	for _, tc := range cases {
		if got := retentionCutoffOf(tc.onDisk, tc.keep); got != tc.want {
			t.Errorf("%s: retentionCutoffOf(%v, %d) = %d, want %d",
				tc.name, tc.onDisk, tc.keep, got, tc.want)
		}
	}
}

// A version under deletion is not reconciled at all: not reported durable, not given a
// build. The deletion flow owns its bytes, and its metadata is what names the work, so
// there is nothing here to repair — while building it would compete with the reclaim for
// the same artifact.
func TestReconcileIndexes_SkipsVersionsUnderDeletion(t *testing.T) {
	meta := &stubMeta{
		kbs: []types.KnowledgeBaseMeta{
			{KBID: "kb-1", ActiveVersionID: 1},
			{KBID: "kb-2", ActiveVersionID: 3},
		},
		versions: map[string][]types.VersionMeta{
			"kb-1": {
				// ACTIVE and durable, on disk, but Deleting: must not be reported durable.
				{VersionID: 1, KBID: "kb-1", DataStatus: types.DataStatusDurable, Deleting: true},
				// Deleting and missing: must not be rebuilt.
				{VersionID: 2, KBID: "kb-1", DataStatus: types.DataStatusDurable, Deleting: true},
			},
			"kb-2": {
				// The control: ACTIVE, durable, alive, so reconcile must still schedule it.
				{VersionID: 3, KBID: "kb-2", DataStatus: types.DataStatusDurable},
			},
		},
	}
	// v1's artifact is on disk; a Deleting version must not be reported durable from it.
	store := &stubIndexStore{exists: map[int64]bool{1: true}}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{IndexManager: store})

	durable, err := dp.ReconcileIndexes(context.Background(), meta, 0)
	if err != nil {
		t.Fatalf("ReconcileIndexes: %v", err)
	}

	if len(store.triggered) != 1 || store.triggered[0] != 3 {
		t.Fatalf("triggered = %v, want only [3]: a version under deletion gets no head start", store.triggered)
	}
	for _, ref := range durable {
		if ref.VersionID == 1 || ref.VersionID == 2 {
			t.Fatalf("durable = %+v, want no version under deletion", durable)
		}
	}
}
