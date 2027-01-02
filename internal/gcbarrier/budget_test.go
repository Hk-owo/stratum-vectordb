package gcbarrier

import (
	"context"
	"testing"
	"time"
)

func TestMaintenanceBudget_CapCancelAndNilSafety(t *testing.T) {
	// Nil budget is unlimited and safe.
	var nilB *MaintenanceBudget
	if nilB.Limit() != 0 || nilB.InFlight() != 0 {
		t.Fatalf("nil budget limit=%d inflight=%d", nilB.Limit(), nilB.InFlight())
	}
	rel, err := nilB.Acquire(context.Background())
	if err != nil {
		t.Fatalf("nil Acquire: %v", err)
	}
	rel()
	rel2, ok := nilB.TryAcquire()
	if !ok {
		t.Fatal("nil TryAcquire must succeed")
	}
	rel2()

	// Default limit on <= 0.
	defB := NewMaintenanceBudget(0)
	if defB.Limit() != DefaultMaintenanceConcurrency {
		t.Fatalf("default limit = %d, want %d", defB.Limit(), DefaultMaintenanceConcurrency)
	}

	// Capacity = 1 enforces mutual exclusion across background tasks.
	b := NewMaintenanceBudget(1)
	r1, ok := b.TryAcquire()
	if !ok || b.InFlight() != 1 {
		t.Fatalf("TryAcquire = %v, inflight = %d", ok, b.InFlight())
	}
	if _, ok := b.TryAcquire(); ok {
		t.Fatal("second TryAcquire must fail when budget is full")
	}

	// Canceled context returns immediately.
	cCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.Acquire(cCtx); err == nil {
		t.Fatal("expected context.Canceled from Acquire")
	}

	// Blocking Acquire unblocks as soon as r1 releases; double-release is safe.
	acquired := make(chan func(), 1)
	go func() {
		r, err := b.Acquire(context.Background())
		if err != nil {
			t.Errorf("Acquire: %v", err)
			return
		}
		acquired <- r
	}()

	r1()
	r1() // idempotent double release must not underflow/block

	select {
	case r2 := <-acquired:
		if b.InFlight() != 1 {
			t.Fatalf("inflight = %d, want 1", b.InFlight())
		}
		r2()
		if b.InFlight() != 0 {
			t.Fatalf("inflight after release = %d, want 0", b.InFlight())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Acquire did not unblock after release")
	}
}
