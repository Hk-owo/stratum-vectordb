package coordinator

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"stratum/internal/types"
	"stratum/testutil"
)

// M7 of docs/参考/code-review-2026-09-24.md: one global write lock serialized every
// knowledge base behind every other one's network round trip. What has to stay
// serialized is per knowledge base — that is the granularity the WAL's
// BEGIN/VERSION_ID pairing needs — and these tests pin both halves of that.
func TestKBLockSet_SerializesPerKnowledgeBase(t *testing.T) {
	locks := NewKBLockSet()

	unlockA := sync.OnceFunc(locks.Lock("kb-a"))
	defer unlockA()
	acquiredB := make(chan func(), 1)
	go func() { acquiredB <- locks.Lock("kb-b") }()

	select {
	case unlockB := <-acquiredB:
		unlockB()
	case <-time.After(2 * time.Second):
		t.Fatal("locking kb-b waited on kb-a's lock: the set is not per knowledge base")
	}

	// Same knowledge base still serializes — that is the property the WAL relies on.
	acquiredA2 := make(chan func(), 1)
	go func() { acquiredA2 <- locks.Lock("kb-a") }()
	waitForKBWaiter(t, locks, "kb-a")
	select {
	case unlock := <-acquiredA2:
		unlock()
		t.Fatal("a second writer entered kb-a before the first unlocked")
	default:
	}
	unlockA()
	select {
	case unlockA2 := <-acquiredA2:
		unlockA2()
	case <-time.After(2 * time.Second):
		t.Fatal("kb-a's lock was never released to the waiter")
	}
}

// The set must forget knowledge bases that are no longer writing: a deployment can
// create them forever, and a map that only grows is the same unbounded bookkeeping
// this review keeps finding.
func TestKBLockSet_ForgetsIdleKnowledgeBases(t *testing.T) {
	locks := NewKBLockSet()

	for i := 0; i < 100; i++ {
		unlock := locks.Lock("kb-1")
		unlock()
	}
	if got := locks.Len(); got != 0 {
		t.Fatalf("idle entries kept: Len() = %d, want 0", got)
	}

	// While one holder (or waiter) remains, the entry stays.
	unlock := locks.Lock("kb-1")
	if got := locks.Len(); got != 1 {
		t.Fatalf("Len() = %d with one holder, want 1", got)
	}
	unlock()
	if got := locks.Len(); got != 0 {
		t.Fatalf("Len() = %d after release, want 0", got)
	}
}

// A nil set is what a directly-constructed coordinator can hold, so the calls have to
// be safe on it rather than panicking deep inside a write.
func TestKBLockSet_NilIsSafe(t *testing.T) {
	var s *KBLockSet
	unlock := s.Lock("kb-1")
	unlock() // must not panic: there is nothing to unlock
	if got := s.Len(); got != 0 {
		t.Fatalf("Len() on a nil set = %d, want 0", got)
	}
}

// And the coordinator uses it that way: a write to one knowledge base proceeds
// while another knowledge base's write is in flight, while a second write to the
// SAME knowledge base still queues.
func TestWriteCoordinator_OnlyWaitsForTheSameKnowledgeBase(t *testing.T) {
	locks := NewKBLockSet()
	coord := configuredWriteFixture(t, func(cfg *WriteCoordinatorConfig) { cfg.Locks = locks; cfg.Logger = zap.NewNop() })
	rn := coord.raft
	for _, kbID := range []string{"kb-a", "kb-b"} {
		if err := rn.ProposeCreateKB(context.Background(), types.KnowledgeBaseMeta{
			KBID: kbID, Name: kbID, ChunkWindowSize: 100, ChunkOverlapSize: 20,
			EmbedConfig: types.EmbedConfig{ServiceAddr: "emb:8080", ModelID: "m1"},
		}); err != nil {
			t.Fatalf("ProposeCreateKB(%s): %v", kbID, err)
		}
	}

	changes := []types.DocChange{{Op: types.ChangeOpAdd, DocID: "doc-1", Content: "body"}}
	ctx := context.Background()

	// Hold kb-a until the second write joins the wait queue.
	unlockA := sync.OnceFunc(locks.Lock("kb-a"))
	defer unlockA()

	other := make(chan error, 1)
	go func() {
		_, err := coord.Execute(ctx, "kb-b", 0, changes, "")
		other <- err
	}()
	select {
	case err := <-other:
		if err != nil {
			t.Fatalf("Execute(kb-b): %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a write to kb-b waited behind kb-a: the write lock is global again")
	}

	same := make(chan error, 1)
	go func() {
		_, err := coord.Execute(ctx, "kb-a", 0, changes, "")
		same <- err
	}()
	waitForKBWaiter(t, locks, "kb-a")
	select {
	case err := <-same:
		t.Fatalf("Execute(kb-a) returned while the lock was held: %v", err)
	default:
	}
	unlockA()
	select {
	case err := <-same:
		if err != nil {
			t.Fatalf("Execute(kb-a) after release: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a write to kb-a never proceeded after its lock was released")
	}
}

// Wait for a real contender instead of inferring contention from a sleep.
func waitForKBWaiter(t *testing.T, locks *KBLockSet, key string) {
	t.Helper()
	if !testutil.Eventually(2*time.Second, func() bool {
		locks.mu.Lock()
		defer locks.mu.Unlock()
		entry := locks.locks[key]
		return entry != nil && entry.refs == 2
	}) {
		t.Fatalf("no waiter for %s", key)
	}
}

// Adapt Go sync.TestMutex to per-KB lock creation, handoff and removal.
func TestKBLockSet_Contention(t *testing.T) {
	var locks KBLockSet
	keys := []string{"a", "b", "c"}
	var active [3]atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for round := range 1000 {
				i := (worker + round) % len(keys)
				unlock := locks.Lock(keys[i])
				if active[i].Add(1) != 1 {
					t.Errorf("overlapping writers for %q", keys[i])
				}
				runtime.Gosched()
				active[i].Add(-1)
				unlock()
			}
		}()
	}
	close(start)
	wg.Wait()
	if n := locks.Len(); n != 0 {
		t.Fatalf("%d idle locks retained", n)
	}
}
