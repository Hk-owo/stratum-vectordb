package plane

import (
	"fmt"
	"testing"
	"time"
)

func TestCatchupScheduler_WRRPreventsP1StarvationUnderP0Storm(t *testing.T) {
	s := newCatchupScheduler(4, 5*time.Minute)
	now := time.Unix(1000, 0)

	// Continuous P0 write storm on kb-hot + 3 missing historical versions.
	p1History := []int64{10, 11, 12}
	var dispatched []catchupTask
	for round := int64(20); round < 35; round++ {
		s.UpdateKB("kb-hot", round, p1History, now)
		task, ok := s.Next(now, nil)
		if !ok {
			t.Fatalf("round %d: expected a task", round)
		}
		dispatched = append(dispatched, task)
		s.Complete(task.KBID, task.VersionID)
		if task.Priority == catchupPriorityP1 {
			// Remove completed version from p1History.
			nextHist := p1History[:0]
			for _, v := range p1History {
				if v != task.VersionID {
					nextHist = append(nextHist, v)
				}
			}
			p1History = nextHist
		}
	}

	// Under 4:1 WRR, indices 4, 9, 14 (0-based) must be P1 in descending order: 12, 11, 10.
	wantP1Order := []int64{12, 11, 10}
	var gotP1Order []int64
	for idx, task := range dispatched {
		if task.Priority == catchupPriorityP1 {
			if (idx+1)%5 != 0 {
				t.Fatalf("P1 dispatched at unexpected position %d (want every 5th slot under 4:1 WRR)", idx)
			}
			gotP1Order = append(gotP1Order, task.VersionID)
		}
	}
	if len(gotP1Order) != len(wantP1Order) {
		t.Fatalf("P1 dispatched = %v, want %v", gotP1Order, wantP1Order)
	}
	for i := range wantP1Order {
		if gotP1Order[i] != wantP1Order[i] {
			t.Fatalf("P1 order = %v, want %v (newest history first)", gotP1Order, wantP1Order)
		}
	}
}

func TestCatchupScheduler_AgingPromotesOldHistoryToP0(t *testing.T) {
	s := newCatchupScheduler(100, 5*time.Minute) // huge WRR so only aging can promote
	t0 := time.Unix(1000, 0)

	s.UpdateKB("kb-a", 50, []int64{10, 20}, t0)

	// Before aging threshold, P0 wins.
	task, ok := s.Next(t0.Add(4*time.Minute), nil)
	if !ok || task.VersionID != 50 || task.Aged {
		t.Fatalf("before aging: got %+v, want P0 v50", task)
	}

	// Re-arm P0, advance clock past 5m -> oldest P1 version is promoted to P0 immediately.
	s.UpdateKB("kb-a", 51, []int64{10, 20}, t0.Add(6*time.Minute))
	task, ok = s.Next(t0.Add(6*time.Minute), nil)
	if !ok || !task.Aged || task.Priority != catchupPriorityP0 || (task.VersionID != 10 && task.VersionID != 20) {
		t.Fatalf("after aging: got %+v, want aged P0 promotion of v10 or v20", task)
	}
}

func TestCatchupScheduler_RoundRobinAcrossKBsNoStarvation(t *testing.T) {
	s := newCatchupScheduler(4, 5*time.Minute)
	now := time.Unix(1000, 0)

	const numKBs = 10
	for i := 0; i < numKBs; i++ {
		kb := fmt.Sprintf("kb-%02d", i)
		s.UpdateKB(kb, 100, nil, now)
	}

	// With max 2 concurrent slots, every KB must be visited once in the first 10 dispatches.
	seen := make(map[string]int)
	for step := 0; step < numKBs; step++ {
		task, ok := s.Next(now, nil)
		if !ok {
			t.Fatalf("step %d: expected task", step)
		}
		seen[task.KBID]++
		// Even if kb-00 keeps getting new writes, rotation moves it to the back.
		s.UpdateKB(task.KBID, int64(101+step), nil, now)
	}
	if len(seen) != numKBs {
		t.Fatalf("visited %d distinct KBs in %d dispatches, want all %d (got %v)", len(seen), numKBs, numKBs, seen)
	}
}
