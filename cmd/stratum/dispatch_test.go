package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"stratum/internal/coordinator"
)

type blockingDeleteCoord struct {
	coordinator.DeleteVersionCoordinator
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingDeleteCoord) Execute(_ context.Context, _ string) error {
	b.calls.Add(1)
	b.once.Do(func() { close(b.started) })
	<-b.release
	return nil
}

func TestCoalescedDeleteTrigger_DeduplicatesAndReruns(t *testing.T) {
	coord := &blockingDeleteCoord{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	trigger := newCoalescedDeleteTrigger(context.Background(), coord, zap.NewNop())

	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		trigger("kb-1")
	}()
	<-coord.started

	// Trigger multiple times while pass 1 is in flight: coalesced into one rerun.
	trigger("kb-1")
	trigger("kb-1")
	trigger("kb-1")

	close(coord.release)
	select {
	case <-done1:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for coalesced trigger")
	}

	if got := coord.calls.Load(); got != 2 {
		t.Fatalf("Execute calls = %d, want 2 (initial + single coalesced rerun)", got)
	}
}
