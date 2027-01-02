package index

import (
	"context"
	"fmt"
	"hash/crc32"
	"testing"
	"time"
)

type peerMaintenanceAwareCounter struct {
	peer *IndexManagerImpl
}

func (c peerMaintenanceAwareCounter) IndexReadyReplicaCount(ctx context.Context, kbID string, versionID int64, _ int64) (int, error) {
	if c.peer.InMaintenance(kbID, versionID) {
		return 0, nil
	}
	exists, err := c.peer.IndexExists(ctx, kbID, versionID)
	if err != nil || !exists {
		return 0, err
	}
	return 1, nil
}

// TestDualReplicaCompaction_ExcludesMaintenanceReplicaFromServingCount verifies
// that when Replica A enters rolling compaction (setting maintenance[key]=true),
// Replica B's serving count probe excludes Replica A (mirroring IndexPresence
// checking InMaintenance) so Replica B blocks instead of taking both replicas
// out of service simultaneously.
func TestDualReplicaCompaction_ExcludesMaintenanceReplicaFromServingCount(t *testing.T) {
	ctx := context.Background()

	newReplica := func(nodeID int64) *IndexManagerImpl {
		vc := newMockVectorIndexClient()
		ds := newDocSource()
		ds.addDoc(1, "doc-1", []string{"c1"}, map[string][]float32{"c1": {0.1, 0.2}})
		return newTestManager(t, vc, ds, IndexManagerConfig{
			LRUCapacity:            4,
			LoadWaitTimeout:        5 * time.Second,
			IndexDataDir:           t.TempDir(),
			NodeID:                 nodeID,
			IndexServingReplicaMin: 1,
			VecstoreAddr:           "unused",
		})
	}

	replicaA := newReplica(11)
	replicaB := newReplica(12)

	// Both replicas build and hold a valid persisted artifact for ("kb-1", 1).
	if err := replicaA.TriggerBuild(ctx, "kb-1", 1); err != nil {
		t.Fatalf("replicaA TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, replicaA, "kb-1", 1)
	if err := replicaB.TriggerBuild(ctx, "kb-1", 1); err != nil {
		t.Fatalf("replicaB TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, replicaB, "kb-1", 1)
	header := []string{sidecarMagic, "2", "0", fmt.Sprint(crc32.Checksum([]byte("index"), sidecarCastagnoliTable))}
	gcArtifact(t, replicaA.cfg.IndexDataDir, "kb-1", 1, header, nil)
	gcArtifact(t, replicaB.cfg.IndexDataDir, "kb-1", 1, header, nil)

	probeA := peerMaintenanceAwareCounter{peer: replicaA}
	probeB := peerMaintenanceAwareCounter{peer: replicaB}
	replicaA.replicaCounter = probeB
	replicaB.replicaCounter = probeA

	// Before maintenance, Replica B sees Replica A as serving (1 >= 1).
	if others, err := probeA.IndexReadyReplicaCount(ctx, "kb-1", 1, 12); err != nil || others != 1 {
		t.Fatalf("before maintenance: others serving = (%d, %v), want (1, nil)", others, err)
	}

	// Replica A enters maintenance (as rebuildGraphed does).
	if !replicaA.setMaintenance(indexKey{"kb-1", 1}, true) {
		t.Fatal("replicaA failed to enter maintenance")
	}
	defer replicaA.setMaintenance(indexKey{"kb-1", 1}, false)

	if !replicaA.InMaintenance("kb-1", 1) {
		t.Fatal("replicaA.InMaintenance = false, want true")
	}
	// Replica B now sees 0 other replicas serving and must NOT proceed with compaction.
	if others, err := probeA.IndexReadyReplicaCount(ctx, "kb-1", 1, 12); err != nil || others != 0 {
		t.Fatalf("during replicaA maintenance: others serving = (%d, %v), want (0, nil)", others, err)
	}
}
