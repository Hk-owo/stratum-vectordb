package plane

import (
	"sort"
	"time"
)

// catchupPriority distinguishes service-restoring catch-up (P0) from historical
// redundancy backfill (P1).
type catchupPriority int

const (
	catchupPriorityP0 catchupPriority = iota // active_version / on-demand query version
	catchupPriorityP1                        // missing live historical versions (descending)
)

const (
	// DefaultCatchupWRRRatio guarantees that under continuous P0 write storms,
	// at least 1 P1 historical backfill slot is dispatched after every K P0 slots.
	DefaultCatchupWRRRatio = 4

	// DefaultCatchupAgingThreshold promotes any P1 historical version waiting
	// longer than this duration into P0 so wait time has a strict upper bound.
	DefaultCatchupAgingThreshold = 5 * time.Minute
)

type kbVersionKey struct {
	kbID      string
	versionID int64
}

type catchupTask struct {
	KBID      string
	VersionID int64
	Priority  catchupPriority
	Aged      bool
}

// catchupScheduler implements starvation-free two-lane scheduling across KBs:
//   - P0 lane: missing active/tail version (restores serving fastest).
//   - P1 lane: missing live historical versions (newest-first descending order).
//   - Starvation freedom across lanes: WRR (4:1) quota + Aging promotion.
//   - Starvation freedom across KBs: explicit round-robin KB rotation (replacing
//     random Go map iteration).
//
// Not thread-safe on its own; callers hold LagCatchup.mu.
type catchupScheduler struct {
	wrrRatio       int
	agingThreshold time.Duration

	kbOrder        []string
	kbPresent      map[string]bool
	p0Pending      map[string]int64
	p1Pending      map[string][]int64
	p1FirstSeen    map[kbVersionKey]time.Time
	lastPickedAged map[string]bool
	p0Streak       int
}

func newCatchupScheduler(wrrRatio int, agingThreshold time.Duration) *catchupScheduler {
	if wrrRatio <= 0 {
		wrrRatio = DefaultCatchupWRRRatio
	}
	if agingThreshold <= 0 {
		agingThreshold = DefaultCatchupAgingThreshold
	}
	return &catchupScheduler{
		wrrRatio:       wrrRatio,
		agingThreshold: agingThreshold,
		kbPresent:      make(map[string]bool),
		p0Pending:      make(map[string]int64),
		p1Pending:      make(map[string][]int64),
		p1FirstSeen:    make(map[kbVersionKey]time.Time),
		lastPickedAged: make(map[string]bool),
	}
}

// UpdateKB refreshes both P0 and P1 pending tasks for kbID.
func (s *catchupScheduler) UpdateKB(kbID string, targetVersion int64, missingHistory []int64, now time.Time) {
	s.UpdateP0(kbID, targetVersion)
	s.UpdateP1(kbID, missingHistory, now)
}

// UpdateP0 refreshes only the pending P0 target for kbID without disturbing
// existing P1 history queues or their aging timestamps.
func (s *catchupScheduler) UpdateP0(kbID string, targetVersion int64) {
	if kbID == "" {
		return
	}
	if !s.kbPresent[kbID] && targetVersion > 0 {
		s.kbPresent[kbID] = true
		s.kbOrder = append(s.kbOrder, kbID)
	}
	if targetVersion > 0 {
		s.p0Pending[kbID] = targetVersion
	} else {
		delete(s.p0Pending, kbID)
	}
}

// UpdateP1 refreshes only the pending P1 historical versions for kbID,
// preserving existing p1FirstSeen timestamps for versions that remain missing.
func (s *catchupScheduler) UpdateP1(kbID string, missingHistory []int64, now time.Time) {
	if kbID == "" {
		return
	}
	if !s.kbPresent[kbID] && len(missingHistory) > 0 {
		s.kbPresent[kbID] = true
		s.kbOrder = append(s.kbOrder, kbID)
	}

	targetVersion := s.p0Pending[kbID]
	liveP1 := make(map[int64]struct{}, len(missingHistory))
	var cleaned []int64
	for _, v := range missingHistory {
		if v <= 0 || v == targetVersion {
			continue
		}
		if _, dup := liveP1[v]; dup {
			continue
		}
		liveP1[v] = struct{}{}
		cleaned = append(cleaned, v)
		key := kbVersionKey{kbID: kbID, versionID: v}
		if _, seen := s.p1FirstSeen[key]; !seen {
			s.p1FirstSeen[key] = now
		}
	}
	// Newest historical versions first (most likely to be queried or share chunks).
	sort.Slice(cleaned, func(i, j int) bool { return cleaned[i] > cleaned[j] })
	if len(cleaned) > 0 {
		s.p1Pending[kbID] = cleaned
	} else {
		delete(s.p1Pending, kbID)
	}

	// Prune first-seen records for versions that are no longer missing.
	for key := range s.p1FirstSeen {
		if key.kbID != kbID {
			continue
		}
		if _, stillMissing := liveP1[key.versionID]; !stillMissing {
			delete(s.p1FirstSeen, key)
		}
	}
}

// Complete removes a finished version from the scheduler's pending queues.
func (s *catchupScheduler) Complete(kbID string, versionID int64) {
	if s.p0Pending[kbID] == versionID {
		delete(s.p0Pending, kbID)
	}
	if list := s.p1Pending[kbID]; len(list) > 0 {
		filtered := list[:0]
		for _, v := range list {
			if v != versionID {
				filtered = append(filtered, v)
			}
		}
		if len(filtered) > 0 {
			s.p1Pending[kbID] = filtered
		} else {
			delete(s.p1Pending, kbID)
		}
	}
	delete(s.p1FirstSeen, kbVersionKey{kbID: kbID, versionID: versionID})
}

// Next selects the next task to dispatch whose KB is not currently inFlight.
//
// Selection order:
//  1. WRR quota P1 task when p0Streak >= wrrRatio.
//  2. High-priority lane (round-robin across KBs): for the next idle KB in
//     kbOrder, pick its oldest aged P1 (promoted to P0) or its normal P0, so
//     aged P1s on one KB cannot starve another KB's fresh P0.
//  3. Fallback P1 task (round-robin across KBs).
func (s *catchupScheduler) Next(now time.Time, inFlight func(kbID string) bool) (catchupTask, bool) {
	if len(s.kbOrder) == 0 {
		return catchupTask{}, false
	}

	// 1. WRR quota: guarantee P1 makes progress after wrrRatio consecutive P0s.
	if s.p0Streak >= s.wrrRatio {
		if task, idx, ok := s.pickP1(inFlight); ok {
			s.rotateKB(idx)
			s.p0Streak = 0
			return task, true
		}
	}

	// 2. High-priority dispatch (fair round-robin across KBs for P0 & aged P1).
	if task, idx, ok := s.pickHighPriority(now, inFlight); ok {
		s.rotateKB(idx)
		if task.Aged {
			s.p0Streak = 0
		} else {
			s.p0Streak++
		}
		return task, true
	}

	// 3. Fallback P1 dispatch when no P0 or aged P1 is runnable.
	if task, idx, ok := s.pickP1(inFlight); ok {
		s.rotateKB(idx)
		s.p0Streak = 0
		return task, true
	}

	return catchupTask{}, false
}

func (s *catchupScheduler) oldestAgedP1ForKB(kbID string, now time.Time) (int64, bool) {
	var bestVersion int64
	var oldest time.Time
	found := false
	for _, v := range s.p1Pending[kbID] {
		seenAt, ok := s.p1FirstSeen[kbVersionKey{kbID: kbID, versionID: v}]
		if !ok || now.Sub(seenAt) < s.agingThreshold {
			continue
		}
		if !found || seenAt.Before(oldest) {
			found = true
			bestVersion = v
			oldest = seenAt
		}
	}
	return bestVersion, found
}

func (s *catchupScheduler) pickHighPriority(now time.Time, inFlight func(string) bool) (catchupTask, int, bool) {
	for idx, kbID := range s.kbOrder {
		if inFlight != nil && inFlight(kbID) {
			continue
		}
		agedV, hasAged := s.oldestAgedP1ForKB(kbID, now)
		p0V := s.p0Pending[kbID]
		if !hasAged && p0V <= 0 {
			continue
		}
		// Within the same KB, alternate 1:1 between aged P1 and normal P0 so a
		// backlog of aged historical versions cannot starve the KB's latest tail.
		if hasAged && (p0V <= 0 || !s.lastPickedAged[kbID]) {
			s.lastPickedAged[kbID] = true
			return catchupTask{
				KBID:      kbID,
				VersionID: agedV,
				Priority:  catchupPriorityP0,
				Aged:      true,
			}, idx, true
		}
		s.lastPickedAged[kbID] = false
		return catchupTask{KBID: kbID, VersionID: p0V, Priority: catchupPriorityP0}, idx, true
	}
	return catchupTask{}, -1, false
}

func (s *catchupScheduler) pickP1(inFlight func(string) bool) (catchupTask, int, bool) {
	for idx, kbID := range s.kbOrder {
		if inFlight != nil && inFlight(kbID) {
			continue
		}
		if list := s.p1Pending[kbID]; len(list) > 0 {
			return catchupTask{KBID: kbID, VersionID: list[0], Priority: catchupPriorityP1}, idx, true
		}
	}
	return catchupTask{}, -1, false
}

func (s *catchupScheduler) rotateKB(idx int) {
	if idx < 0 || idx >= len(s.kbOrder) {
		return
	}
	kb := s.kbOrder[idx]
	copy(s.kbOrder[idx:], s.kbOrder[idx+1:])
	s.kbOrder[len(s.kbOrder)-1] = kb
}
