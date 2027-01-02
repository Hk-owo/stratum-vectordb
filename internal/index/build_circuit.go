package index

import (
	"context"
	"sort"
	"sync/atomic"
	"time"
)

// activeBuild is the per-(kbID, versionID) lifecycle handle minted at
// triggerBuild admission. It pairs the admission generation with a cancellable
// context so Discard, InstallIndex, and DeleteFilesByKB can supersede and
// cancel a queued or in-flight build in one place.
type activeBuild struct {
	gen            uint64
	ctx            context.Context
	cancel         context.CancelFunc
	replaceable    bool
	superseded     bool
	started        bool
	stateScheduled bool
	prevDone       <-chan struct{}
	done           chan struct{}
}

// BuildFailureSnapshot is a read-only copy of a version's local in-memory
// index build circuit-breaker entry. Exposed by IndexManager.FailedBuilds for
// GetSystemStatus and checked by Query / TriggerBuild to avoid repeated OOM or
// CPU storms on broken versions without persisting index state in Raft.
type BuildFailureSnapshot struct {
	KBID          string
	VersionID     int64
	FailureCount  int32
	LastError     string
	RetryAfter    time.Time
	Deterministic bool
}

// BuildMetricsSnapshot holds monotonic build counters and the current number of
// open circuit-breaker entries on this storage node, exported via /metrics.
type BuildMetricsSnapshot struct {
	BuildsOKTotal    uint64
	BuildsErrorTotal uint64
	CircuitOpen      int
}

type buildFailureEntry struct {
	failureCount  int32
	lastError     string
	lastFailedAt  time.Time
	retryAfter    time.Time
	deterministic bool
}

const (
	defaultTransientBackoffBase = 30 * time.Second
	defaultTransientBackoffMax  = 5 * time.Minute
	defaultDeterministicBackoff = 30 * time.Minute
)

func buildCircuitBackoff(count int32, deterministic bool) time.Duration {
	if deterministic {
		return defaultDeterministicBackoff
	}
	if count <= 1 {
		return defaultTransientBackoffBase
	}
	d := defaultTransientBackoffBase
	for i := int32(1); i < count; i++ {
		d *= 2
		if d >= defaultTransientBackoffMax {
			return defaultTransientBackoffMax
		}
	}
	return d
}

// recordBuildFailureLocked records a failed build attempt in the local circuit
// breaker. Caller holds im.mu.
func (im *IndexManagerImpl) recordBuildFailureLocked(key indexKey, errMsg string, deterministic bool, now time.Time) {
	if im.buildFailures == nil {
		im.buildFailures = make(map[indexKey]*buildFailureEntry)
	}
	entry := im.buildFailures[key]
	if entry == nil {
		entry = &buildFailureEntry{}
		im.buildFailures[key] = entry
	}
	entry.failureCount++
	entry.lastError = errMsg
	entry.lastFailedAt = now
	entry.deterministic = deterministic
	entry.retryAfter = now.Add(buildCircuitBackoff(entry.failureCount, deterministic))
	atomic.AddUint64(&im.buildsErrTotal, 1)
}

// clearBuildFailureLocked resets the circuit breaker entry for key.
// Caller holds im.mu.
func (im *IndexManagerImpl) clearBuildFailureLocked(key indexKey) {
	delete(im.buildFailures, key)
}

// advanceBuildGenLocked increments key's build generation so any in-flight build
// started before an InstallIndex or Discard will not publish stale results or
// reopen the circuit breaker. Caller holds im.mu.
func (im *IndexManagerImpl) advanceBuildGenLocked(key indexKey) uint64 {
	if im.buildGen == nil {
		im.buildGen = make(map[indexKey]uint64)
	}
	im.buildGen[key]++
	return im.buildGen[key]
}

// supersedeBuildLocked advances key's build generation and cancels any queued
// or in-flight build handle for key. The handle stays in activeBuilds marked
// superseded until its goroutine finishes cleanup so a subsequent build for
// the same key can serialize behind its vecstore Drop. Caller holds im.mu.
func (im *IndexManagerImpl) supersedeBuildLocked(key indexKey) {
	im.advanceBuildGenLocked(key)
	if ab, ok := im.activeBuilds[key]; ok {
		ab.superseded = true
		ab.cancel()
	}
}

// supersedeBuildsByKBLocked cancels and supersedes all queued or in-flight
// builds belonging to kbID. Caller holds im.mu.
func (im *IndexManagerImpl) supersedeBuildsByKBLocked(kbID string) {
	for key, ab := range im.activeBuilds {
		if key.kbID == kbID {
			im.advanceBuildGenLocked(key)
			ab.superseded = true
			ab.cancel()
		}
	}
}

type supersededBuild struct {
	versionID int64
	handle    *activeBuild
}

// supersedeStaleReplaceableBuildsLocked cancels and supersedes any queued or
// in-flight replaceable builds for older versions of the same KB. Non-replaceable
// builds (e.g. pinned historical queries or explicit RebuildIndex) are untouched.
// Returns the superseded build handles so the caller can report BuildCancelled
// bound to each specific handle after releasing im.mu. Caller holds im.mu.
func (im *IndexManagerImpl) supersedeStaleReplaceableBuildsLocked(kbID string, newerVersionID int64) []supersededBuild {
	var superseded []supersededBuild
	for key, ab := range im.activeBuilds {
		if key.kbID == kbID && key.versionID < newerVersionID && ab.replaceable && !ab.superseded {
			im.advanceBuildGenLocked(key)
			ab.superseded = true
			ab.cancel()
			superseded = append(superseded, supersededBuild{versionID: key.versionID, handle: ab})
		}
	}
	if len(superseded) > 0 && im.cond != nil {
		im.cond.Broadcast()
	}
	return superseded
}

// clearBuildFailuresByKBLocked drops all circuit breaker entries for kbID.
// Caller holds im.mu.
func (im *IndexManagerImpl) clearBuildFailuresByKBLocked(kbID string) {
	for k := range im.buildFailures {
		if k.kbID == kbID {
			delete(im.buildFailures, k)
		}
	}
}

// buildCircuitOpenLocked reports whether key is currently within its failure
// cooldown window. Caller holds im.mu.
func (im *IndexManagerImpl) buildCircuitOpenLocked(key indexKey, now time.Time) (BuildFailureSnapshot, bool) {
	entry, ok := im.buildFailures[key]
	if !ok || !now.Before(entry.retryAfter) {
		return BuildFailureSnapshot{}, false
	}
	return BuildFailureSnapshot{
		KBID:          key.kbID,
		VersionID:     key.versionID,
		FailureCount:  entry.failureCount,
		LastError:     entry.lastError,
		RetryAfter:    entry.retryAfter,
		Deterministic: entry.deterministic,
	}, true
}

// BuildCircuitOpen reports whether (kbID, versionID)'s local build circuit is
// currently open (inside its cooldown window).
func (im *IndexManagerImpl) BuildCircuitOpen(kbID string, versionID int64) (BuildFailureSnapshot, bool) {
	im.mu.Lock()
	defer im.mu.Unlock()
	return im.buildCircuitOpenLocked(indexKey{kbID, versionID}, time.Now())
}

// ClearBuildFailure clears the local build circuit breaker entry for
// (kbID, versionID), allowing an operator-triggered RebuildIndex to run
// immediately.
func (im *IndexManagerImpl) ClearBuildFailure(kbID string, versionID int64) {
	im.mu.Lock()
	im.clearBuildFailureLocked(indexKey{kbID, versionID})
	im.mu.Unlock()
}

// FailedBuilds returns a sorted snapshot of all local build failure entries
// whose circuit is currently tracked on this node.
func (im *IndexManagerImpl) FailedBuilds() []BuildFailureSnapshot {
	im.mu.Lock()
	out := make([]BuildFailureSnapshot, 0, len(im.buildFailures))
	for k, e := range im.buildFailures {
		out = append(out, BuildFailureSnapshot{
			KBID:          k.kbID,
			VersionID:     k.versionID,
			FailureCount:  e.failureCount,
			LastError:     e.lastError,
			RetryAfter:    e.retryAfter,
			Deterministic: e.deterministic,
		})
	}
	im.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].KBID != out[j].KBID {
			return out[i].KBID < out[j].KBID
		}
		return out[i].VersionID < out[j].VersionID
	})
	return out
}

// BuildMetricsSnapshot returns monotonic build counters and the current number
// of open circuits on this node.
func (im *IndexManagerImpl) BuildMetricsSnapshot() BuildMetricsSnapshot {
	now := time.Now()
	im.mu.Lock()
	open := 0
	for _, e := range im.buildFailures {
		if now.Before(e.retryAfter) {
			open++
		}
	}
	im.mu.Unlock()
	return BuildMetricsSnapshot{
		BuildsOKTotal:    atomic.LoadUint64(&im.buildsOKTotal),
		BuildsErrorTotal: atomic.LoadUint64(&im.buildsErrTotal),
		CircuitOpen:      open,
	}
}
