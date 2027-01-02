package plane

import (
	"context"

	"stratum/internal/versiondoc"
)

// HasCommittedVersion reports whether this node holds a durable version commit
// marker for (kbID, versionID). When LocalVersions implements CommitStore (the
// production PebbleVersionDocList and MockVersionDocList), this is an exact
// per-version check that is unaffected by missing older versions.
func (d *LocalDataPlane) HasCommittedVersion(ctx context.Context, kbID string, versionID int64) bool {
	if versionID <= 0 {
		return false
	}
	if cs, ok := d.localVersions.(versiondoc.CommitStore); ok {
		committed, err := cs.HasCommittedVersion(ctx, kbID, versionID)
		if err == nil {
			return committed
		}
	}
	return d.localVersionOf(kbID) >= versionID
}

// ListCommittedVersions returns all version IDs committed locally for kbID in
// ascending order.
func (d *LocalDataPlane) ListCommittedVersions(ctx context.Context, kbID string) ([]int64, error) {
	if cs, ok := d.localVersions.(versiondoc.CommitStore); ok {
		return cs.ListCommittedVersions(ctx, kbID)
	}
	if d.localVersions != nil {
		return d.localVersions.ListVersions(ctx, kbID)
	}
	return nil, nil
}

// MaxCommittedVersion returns the highest version ID committed locally for kbID
// (0 if none).
func (d *LocalDataPlane) MaxCommittedVersion(ctx context.Context, kbID string) int64 {
	if cs, ok := d.localVersions.(versiondoc.CommitStore); ok {
		maxV, err := cs.MaxCommittedVersion(ctx, kbID)
		if err == nil {
			return maxV
		}
	}
	return d.localVersionOf(kbID)
}

// MissingHistoryVersions returns live historical versions (< tail) that are not
// committed locally for kbID. Used by LagCatchup's P1 lane for starvation-free
// historical redundancy backfill. Returns a non-nil error when liveness or local
// commit inspection fails so callers preserve existing P1 state and aging timers.
func (d *LocalDataPlane) MissingHistoryVersions(ctx context.Context, kbID string, tail int64) ([]int64, error) {
	if d.liveness == nil || tail <= 1 {
		return nil, nil
	}
	to := tail - 1
	alive, _, err := d.liveness.VersionLiveness(ctx, kbID, nil, &to)
	if err != nil {
		return nil, err
	}
	if len(alive) == 0 {
		return nil, nil
	}
	localList, err := d.ListCommittedVersions(ctx, kbID)
	if err != nil {
		return nil, err
	}
	localSet := make(map[int64]struct{}, len(localList))
	for _, v := range localList {
		localSet[v] = struct{}{}
	}
	var missing []int64
	for _, v := range alive {
		if v <= 0 || v >= tail {
			continue
		}
		if _, ok := localSet[v]; !ok {
			missing = append(missing, v)
		}
	}
	return missing, nil
}
