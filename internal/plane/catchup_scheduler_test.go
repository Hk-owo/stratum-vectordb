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

func TestCatchupScheduler_AgedP1SharesFairRoundRobinWithOtherKBsP0(t *testing.T) {
	s := newCatchupScheduler(4, 5*time.Minute)
	t0 := time.Unix(1000, 0)

	// KB-A accumulates 20 aged P1 versions.
	var hist []int64
	for v := int64(1); v <= 20; v++ {
		hist = append(hist, v)
	}
	s.UpdateKB("kb-a", 0, hist, t0)

	// 6 minutes later, KB-B receives a fresh P0 tail.
	t1 := t0.Add(6 * time.Minute)
	s.UpdateP0("kb-b", 100)

	first, ok := s.Next(t1, nil)
	if !ok {
		t.Fatal("expected first task")
	}
	s.Complete(first.KBID, first.VersionID)

	second, ok := s.Next(t1, nil)
	if !ok {
		t.Fatal("expected second task")
	}
	// KB-B's P0 must run within the first 2 slots rather than starving behind all 20 aged P1s on KB-A.
	if first.KBID != "kb-b" && second.KBID != "kb-b" {
		t.Fatalf("kb-b P0 starved behind kb-a aged P1s: first=%+v, second=%+v", first, second)
	}
}

func TestCatchupScheduler_UpdateP0PreservesP1AndAgingTimestamps(t *testing.T) {
	s := newCatchupScheduler(100, 5*time.Minute)
	t0 := time.Unix(1000, 0)

	s.UpdateKB("kb-a", 50, []int64{10, 20}, t0)

	// Repeated P0-only updates (e.g., while catching up skips history refresh)
	// must NOT clear P1 versions or reset their first-seen aging timestamps.
	s.UpdateP0("kb-a", 51)
	s.UpdateP0("kb-a", 52)

	task, ok := s.Next(t0.Add(6*time.Minute), nil)
	if !ok || !task.Aged || (task.VersionID != 10 && task.VersionID != 20) {
		t.Fatalf("expected preserved aged P1 after UpdateP0, got %+v (ok=%v)", task, ok)
	}
}

func TestCatchupScheduler_SameKBAgedP1AlternatesWithNormalP0(t *testing.T) {
	s := newCatchupScheduler(100, 5*time.Minute)
	t0 := time.Unix(1000, 0)

	var hist []int64
	for v := int64(1); v <= 20; v++ {
		hist = append(hist, v)
	}
	s.UpdateKB("kb-a", 100, hist, t0)

	t1 := t0.Add(6 * time.Minute)
	first, ok := s.Next(t1, nil)
	if !ok {
		t.Fatal("expected first task")
	}
	s.Complete(first.KBID, first.VersionID)

	second, ok := s.Next(t1, nil)
	if !ok {
		t.Fatal("expected second task")
	}
	// Within the same KB, normal P0=100 must not wait behind all 20 aged P1s.
	gotP0 := (first.VersionID == 100 && !first.Aged) || (second.VersionID == 100 && !second.Aged)
	gotAged := first.Aged || second.Aged
	if !gotP0 || !gotAged {
		t.Fatalf("expected 1:1 alternation between aged P1 and normal P0=100, got first=%+v second=%+v", first, second)
	}
}
