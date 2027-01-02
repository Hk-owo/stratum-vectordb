package router

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	pb "stratum/api/proto/stratum"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/owner"
)

// storageDegradation asks the control layer for the storage layer's redundancy verdict.
// Only the leader can judge, so the question goes round the control set until a node can.
func (r *Router) storageDegradation(ctx context.Context) (degradationVerdict, bool) {
	var lastErr error
	for i := range r.kbs {
		resp, err := r.kbs[i].GetStorageDegradation(ctx, &pb.GetStorageDegradationRequest{})
		if err != nil {
			lastErr = err
			continue
		}
		if !resp.GetKnown() {
			continue
		}
		return degradationVerdict{
			degraded:    resp.GetDegraded(),
			unavailable: resp.GetStorageUnavailable(),
			detail:      resp.GetDetail(),
		}, true
	}
	r.loggerOrNop().Debug("route table: no control node could judge storage redundancy", zap.Error(lastErr))
	return degradationVerdict{}, false
}

// routeTiers orders a storage-layer call's nodes into the tiers it tries them in:
//
//  1. the version's index OWNERS, which is what keeps every node's LRU from filling
//     with the same working set (R3 of docs/code-review-2026-10-14.md);
//  2. everyone else, because an owner can be behind or down while another replica
//     holds the data, and that replica's answer is just as correct;
//  3. nodes a recent refusal says are behind on this version, last rather than never.
//     A record is only a hint: the node may have caught up since, and when nobody else
//     could answer, asking it again is better than refusing on the strength of a hint.
//
// Nobody is ruled out. The freshness credential on the forwarded query is what makes a
// node that does not hold the version refuse, so the order only decides how many round
// trips finding the right node costs.
func (r *Router) routeTiers(kbID string, versionID int64, n int, now time.Time) [][]int {
	if r.routes == nil {
		return [][]int{allIndexes(n)}
	}
	isActive := false
	if expected, ok := r.ExpectedVersion(kbID); ok && expected == versionID {
		isActive = true
	}
	if len(r.storageAddrs) == 0 || (r.ownerInactiveK <= 0 && r.ownerActiveK <= 0) {
		var primary, behind []int
		for _, idx := range allIndexes(n) {
			if versionID > 0 && r.lag.behind(kbID, idx, versionID, now) {
				behind = append(behind, idx)
			} else {
				primary = append(primary, idx)
			}
		}
		var tiers [][]int
		if len(primary) > 0 {
			tiers = append(tiers, leastLoadedFirst(primary, r.storageInflight))
		}
		if len(behind) > 0 {
			tiers = append(tiers, leastLoadedFirst(behind, r.storageInflight))
		}
		return tiers
	}
	idxByAddr := make(map[string]int, n)
	addrs := make([]string, 0, n)
	for i := 0; i < n && i < len(r.storageAddrs); i++ {
		idxByAddr[r.storageAddrs[i]] = i
		addrs = append(addrs, r.storageAddrs[i])
	}
	return r.buildRankedTiers(kbID, versionID, isActive, addrs, idxByAddr, func(idx int) bool {
		return versionID > 0 && r.lag.behind(kbID, idx, versionID, now)
	}, r.storageInflight)
}

func (r *Router) observeQueryPriority(kbID string, versionID int64, isActive bool) {
	if versionID <= 0 {
		return
	}
	if isActive {
		if r.activePriority != nil {
			r.activePriority.Observe(kbID, versionID)
		}
		return
	}
	if r.priority != nil {
		r.priority.Observe(kbID, versionID)
	}
}

func (r *Router) effectiveOwnerK(kbID string, versionID int64, isActive bool, replicaCount int) int {
	var k int
	if isActive {
		if r.ownerActiveK <= 0 {
			return 0
		}
		k = r.ownerActiveK
		if r.activePriority != nil {
			k += r.activePriority.Tier(kbID, versionID)
		}
	} else {
		if r.ownerInactiveK <= 0 {
			return 0
		}
		k = r.ownerInactiveK
		if r.priority != nil {
			k += r.priority.Tier(kbID, versionID)
		}
	}
	if replicaCount > 0 && k > replicaCount {
		k = replicaCount
	}
	return k
}

// buildRankedTiers partitions nodes into [primary, other, behind] using
// Rendezvous order. Strategy B overflows rank-0 into rank-1 when rank-0's
// inflight meets the threshold and rank-1 is strictly less busy. The other tier
// preserves deterministic Rendezvous rank order (rank-1 before rank-2) instead of
// shuffling, so failovers concentrate on the hot-standby disk replica.
func (r *Router) buildRankedTiers(
	kbID string,
	versionID int64,
	isActive bool,
	addrs []string,
	idxByAddr map[string]int,
	behindFn func(idx int) bool,
	loads []*inflight,
) [][]int {
	ranked := owner.BucketedOwners(kbID, versionID, addrs, len(addrs), owner.DefaultVersionBucketSize)
	k := r.effectiveOwnerK(kbID, versionID, isActive, len(addrs))
	effectiveK := len(ranked)
	if k > 0 && k < effectiveK {
		effectiveK = k
	}

	if isActive && effectiveK == 1 && len(ranked) > 1 && r.ownerActiveOverflowInflight > 0 && len(loads) > 0 {
		idx0, ok0 := idxByAddr[ranked[0]]
		idx1, ok1 := idxByAddr[ranked[1]]
		if ok0 && ok1 && idx0 >= 0 && idx1 >= 0 && idx0 < len(loads) && idx1 < len(loads) &&
			!behindFn(idx0) && !behindFn(idx1) {
			load0 := loads[idx0].n.Load()
			load1 := loads[idx1].n.Load()
			if load0 >= int64(r.ownerActiveOverflowInflight) && load1 < load0 {
				effectiveK = 2
			}
		}
	}

	var primary, other, behind []int
	for pos, addr := range ranked {
		idx, ok := idxByAddr[addr]
		if !ok {
			continue
		}
		switch {
		case behindFn(idx):
			behind = append(behind, idx)
		case pos < effectiveK:
			primary = append(primary, idx)
		default:
			other = append(other, idx)
		}
	}

	var tiers [][]int
	if len(primary) > 0 {
		tiers = append(tiers, leastLoadedFirst(primary, loads))
	}
	if len(other) > 0 {
		tiers = append(tiers, other)
	}
	if len(behind) > 0 {
		tiers = append(tiers, leastLoadedFirst(behind, loads))
	}
	return tiers
}

// ownerKFor decides how many replicas should hold this version's index.
func (r *Router) ownerKFor(kbID string, versionID int64) int {
	isActive := false
	if expected, ok := r.ExpectedVersion(kbID); ok && expected == versionID {
		isActive = true
	}
	return r.effectiveOwnerK(kbID, versionID, isActive, len(r.storageAddrs))
}

// ownersOf computes the index owner set for one version, as the set of addresses
// that should hold it.
func (r *Router) ownersOf(kbID string, versionID int64) map[string]bool {
	owners := owner.BucketedOwners(kbID, versionID, r.storageAddrs, r.ownerKFor(kbID, versionID), owner.DefaultVersionBucketSize)
	if len(owners) == 0 {
		return nil
	}
	set := make(map[string]bool, len(owners))
	for _, addr := range owners {
		set[addr] = true
	}
	return set
}

// ExpectedVersion exposes the control layer's answer for kbID, so a caller can
// stamp it on the request it forwards (§9.3(2)).
func (r *Router) ExpectedVersion(kbID string) (int64, bool) {
	if r.routes == nil {
		return 0, false
	}
	return r.routes.ExpectedVersion(kbID)
}

// writeGate refuses a write the routing cache already knows cannot reach quorum
// (docs/已实施/storage-degradation-signal-plan.md §4.3, first line).
//
// This is the station's half of the gate and deliberately the cheap half: it
// answers from the snapshot the background refresh already took, so the common
// case costs a map lookup and the doomed control-layer round trip never happens.
// The control layer checks again regardless, because a request can reach it
// without passing a station at all.
//
// Unknown ALWAYS allows: no verdict in the snapshot, or an unwired table. The snapshot is periodic and what it carries is soft state,
// so it can be wrong in either direction — which is why the refusal is retryable
// (both sentinels are codes.Unavailable) and why this signal never decides
// correctness, only fails earlier and with a reason the caller can read.
//
// Which sentinel it carries follows the leader's verdict: the two tiers get the
// two names, so a client sees the same error whether the station caught it or the
// control layer did (§4.1).
func (r *Router) writeGate(kbID string) error {
	if r.routes == nil || kbID == "" {
		return nil
	}
	verdict, known := r.routes.Degradation()
	if r.requireDirectory {
		verdict, known = r.routes.KBDegradation(kbID)
	}
	if !known || !verdict.unhealthy() {
		return nil
	}
	sentinel := stratumerrors.ErrKBStorageDegraded
	if verdict.unavailable {
		sentinel = stratumerrors.ErrStorageUnavailable
	}
	return stratumerrors.ToGRPCStatus(fmt.Errorf("%w: %s: %s", sentinel, kbID, verdict.detail))
}
