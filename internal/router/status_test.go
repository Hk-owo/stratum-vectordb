package router

import (
	"testing"
	"time"
)

func TestRouterStatusSnapshot(t *testing.T) {
	rt, err := NewRouter(Config{
		Addrs:        []string{"127.0.0.1:17000", "127.0.0.1:17001"},
		StorageAddrs: []string{"127.0.0.1:17011"},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer rt.Close()

	// Trip the first control breaker and simulate one in-flight storage request.
	now := time.Now()
	rt.controlBreakers[0].tripLocked(now)
	rt.storageInflight[0].n.Store(3)

	snap := rt.StatusSnapshot()
	if snap.OpenBreakers != 1 {
		t.Fatalf("OpenBreakers = %d, want 1", snap.OpenBreakers)
	}
	if len(snap.ControlNodes) != 2 {
		t.Fatalf("len(ControlNodes) = %d, want 2", len(snap.ControlNodes))
	}
	if snap.ControlNodes[0].BreakerState != "open" {
		t.Fatalf("control[0] breaker = %q, want open", snap.ControlNodes[0].BreakerState)
	}
	if snap.ControlNodes[1].BreakerState != "closed" {
		t.Fatalf("control[1] breaker = %q, want closed", snap.ControlNodes[1].BreakerState)
	}
	if len(snap.StorageNodes) != 1 || snap.StorageNodes[0].Inflight != 3 {
		t.Fatalf("storage snapshot unexpected: %+v", snap.StorageNodes)
	}
}
