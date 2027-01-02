// Package gcbarrier implements a lightweight, per-KB tri-color GC write barrier
// with 256-way sharded chunk guards and epoch-based writer quiescence.
//
// It sits in the foundation layer (zero internal/ imports) so write paths
// (coordinator), replication paths (sync), and index paths (index) can all
// invoke the barrier without violating layered dependency boundaries.
package gcbarrier

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"sync/atomic"
)

// Phase is the current GC lifecycle phase for a knowledge base.
type Phase uint32

const (
	// PhaseIdle means no GC cycle is running for the KB. Mutator barriers
	// return immediately after a single atomic load.
	PhaseIdle Phase = iota
	// PhaseMarking means concurrent marking is in progress. New or reused
	// objects touched by mutators are shaded black in the barrier.
	PhaseMarking
	// PhaseQuiescing means the collector is draining writers that entered
	// before PhaseMarking began (without blocking writers that entered after).
	PhaseQuiescing
	// PhaseSweeping means phased reclamation is running. The barrier stays
	// active so chunks resurrected during sweep are protected from deletion.
	PhaseSweeping
)

func (p Phase) String() string {
	switch p {
	case PhaseIdle:
		return "idle"
	case PhaseMarking:
		return "marking"
	case PhaseQuiescing:
		return "quiescing"
	case PhaseSweeping:
		return "sweeping"
	default:
		return "unknown"
	}
}

const numShards = 256

// ChunkKey is a fixed-size, pointer-free 32-byte key for a chunk ID so large
// mark sets impose minimal overhead on Go's own runtime garbage collector.
type ChunkKey [32]byte

// ParseChunkKey converts a chunk ID into a 32-byte ChunkKey. Standard 64-char
// hex SHA-256 chunk IDs are decoded directly; non-hex test IDs fall back to
// SHA-256 hashing so the barrier works uniformly across production and tests.
func ParseChunkKey(chunkID string) ChunkKey {
	var key ChunkKey
	if len(chunkID) == 64 {
		if n, err := hex.Decode(key[:], []byte(chunkID)); err == nil && n == len(key) {
			return key
		}
	}
	return sha256.Sum256([]byte(chunkID))
}

// WriteToken identifies an in-flight mutator transaction registered via
// EnterWrite and released via LeaveWrite.
type WriteToken struct {
	kbID   string
	epoch  uint64
	active bool
}

type chunkShard struct {
	mu     sync.Mutex
	marked map[ChunkKey]struct{}
}

type kbBarrier struct {
	phase atomic.Uint32

	// Lock ordering: mu -> shards[i].mu. Mutators and delete guards only ever
	// acquire a single shard mutex (never mu), so deadlock is impossible.
	mu                 sync.Mutex
	epoch              uint64
	activeWriters      map[uint64]int
	hadPreFenceWriters bool
	quiesceCh          chan struct{}
	idleCh             chan struct{}
	markedVersions     map[int64]struct{}
	markedArtifacts    map[int64]struct{}

	shards [numShards]chunkShard
}

// Barrier coordinates mutator write barriers and collector phase transitions
// independently per knowledge base. A nil *Barrier is safe to call on mutator
// paths and acts as a no-op.
type Barrier struct {
	mu  sync.RWMutex
	kbs map[string]*kbBarrier
}

// New constructs a new Barrier.
func New() *Barrier {
	return &Barrier{
		kbs: make(map[string]*kbBarrier),
	}
}

func (b *Barrier) getKB(kbID string) *kbBarrier {
	if b == nil {
		return nil
	}
	b.mu.RLock()
	kb := b.kbs[kbID]
	b.mu.RUnlock()
	return kb
}

func (b *Barrier) getOrCreateKB(kbID string) *kbBarrier {
	if kb := b.getKB(kbID); kb != nil {
		return kb
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	kb := b.kbs[kbID]
	if kb == nil {
		kb = &kbBarrier{
			activeWriters: make(map[uint64]int),
			quiesceCh:     make(chan struct{}),
			idleCh:        make(chan struct{}),
		}
		b.kbs[kbID] = kb
	}
	return kb
}

// Phase returns the current GC phase of kbID.
func (b *Barrier) Phase(kbID string) Phase {
	kb := b.getKB(kbID)
	if kb == nil {
		return PhaseIdle
	}
	return Phase(kb.phase.Load())
}

// EnterWrite registers the start of a storage mutation transaction on kbID.
// Callers must pair every EnterWrite with LeaveWrite.
func (b *Barrier) EnterWrite(kbID string) WriteToken {
	if b == nil {
		return WriteToken{}
	}
	kb := b.getOrCreateKB(kbID)
	kb.mu.Lock()
	ep := kb.epoch
	kb.activeWriters[ep]++
	kb.mu.Unlock()
	return WriteToken{kbID: kbID, epoch: ep, active: true}
}

// LeaveWrite releases a WriteToken previously returned by EnterWrite.
func (b *Barrier) LeaveWrite(tok WriteToken) {
	if b == nil || !tok.active {
		return
	}
	kb := b.getKB(tok.kbID)
	if kb == nil {
		return
	}
	kb.mu.Lock()
	if n := kb.activeWriters[tok.epoch]; n <= 1 {
		delete(kb.activeWriters, tok.epoch)
	} else {
		kb.activeWriters[tok.epoch] = n - 1
	}
	close(kb.quiesceCh)
	kb.quiesceCh = make(chan struct{})
	kb.mu.Unlock()
}

// MarkChunk shades chunkID black in the write barrier if kbID has an active GC
// cycle. In PhaseIdle it returns immediately after a single atomic load.
func (b *Barrier) MarkChunk(kbID, chunkID string) {
	kb := b.getKB(kbID)
	if kb == nil || Phase(kb.phase.Load()) == PhaseIdle {
		return
	}
	key := ParseChunkKey(chunkID)
	sh := &kb.shards[key[0]]
	sh.mu.Lock()
	if Phase(kb.phase.Load()) != PhaseIdle {
		if sh.marked == nil {
			sh.marked = make(map[ChunkKey]struct{})
		}
		sh.marked[key] = struct{}{}
	}
	sh.mu.Unlock()
}

// MarkVersion shades versionID black in the write barrier if kbID has an active
// GC cycle.
func (b *Barrier) MarkVersion(kbID string, versionID int64) {
	kb := b.getKB(kbID)
	if kb == nil || Phase(kb.phase.Load()) == PhaseIdle {
		return
	}
	kb.mu.Lock()
	if Phase(kb.phase.Load()) != PhaseIdle {
		if kb.markedVersions == nil {
			kb.markedVersions = make(map[int64]struct{})
		}
		kb.markedVersions[versionID] = struct{}{}
	}
	kb.mu.Unlock()
}

// MarkArtifact shades a version's derived index artifact black in the write
// barrier if kbID has an active GC cycle.
func (b *Barrier) MarkArtifact(kbID string, versionID int64) {
	kb := b.getKB(kbID)
	if kb == nil || Phase(kb.phase.Load()) == PhaseIdle {
		return
	}
	kb.mu.Lock()
	if Phase(kb.phase.Load()) != PhaseIdle {
		if kb.markedArtifacts == nil {
			kb.markedArtifacts = make(map[int64]struct{})
		}
		kb.markedArtifacts[versionID] = struct{}{}
	}
	kb.mu.Unlock()
}

// BeginMark transitions kbID from PhaseIdle to PhaseMarking and returns the new
// cycle epoch. Returns (0, false) if a cycle is already active for kbID.
func (b *Barrier) BeginMark(kbID string) (uint64, bool) {
	kb := b.getOrCreateKB(kbID)
	kb.mu.Lock()
	defer kb.mu.Unlock()
	if Phase(kb.phase.Load()) != PhaseIdle {
		return 0, false
	}
	return b.startMarkLocked(kb), true
}

// BeginMarkWait waits until kbID is in PhaseIdle (respecting ctx) and then
// transitions it to PhaseMarking. Used by synchronous version reclamation
// (ReclaimVersionChunks) so an overlapping background cycle never causes
// per-version reclamation to be silently skipped.
func (b *Barrier) BeginMarkWait(ctx context.Context, kbID string) (uint64, error) {
	kb := b.getOrCreateKB(kbID)
	kb.mu.Lock()
	for Phase(kb.phase.Load()) != PhaseIdle {
		ch := kb.idleCh
		kb.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ch:
		}
		kb.mu.Lock()
	}
	ep := b.startMarkLocked(kb)
	kb.mu.Unlock()
	return ep, nil
}

func (b *Barrier) startMarkLocked(kb *kbBarrier) uint64 {
	kb.epoch++
	// Record whether ANY pre-fence writer was already active at Phase 0 so
	// WaitQuiesce reports hadPreFence=true even if that writer exits during
	// Phase 1 before WaitQuiesce is called.
	kb.hadPreFenceWriters = false
	for ep, count := range kb.activeWriters {
		if ep < kb.epoch && count > 0 {
			kb.hadPreFenceWriters = true
			break
		}
	}
	kb.markedVersions = make(map[int64]struct{})
	kb.markedArtifacts = make(map[int64]struct{})
	for i := range kb.shards {
		sh := &kb.shards[i]
		sh.mu.Lock()
		sh.marked = nil
		sh.mu.Unlock()
	}
	kb.phase.Store(uint32(PhaseMarking))
	return kb.epoch
}

// WaitQuiesce transitions kbID to PhaseQuiescing and waits until all writers
// that entered with epoch < fenceEpoch have called LeaveWrite. Writers entering
// at or after fenceEpoch are NOT blocked because they are already covered by
// the active write barrier.
//
// Returns hadPreFence=true if at least one pre-fence writer was active at
// BeginMark or when WaitQuiesce started.
func (b *Barrier) WaitQuiesce(ctx context.Context, kbID string, fenceEpoch uint64) (hadPreFence bool, err error) {
	kb := b.getKB(kbID)
	if kb == nil {
		return false, nil
	}
	kb.mu.Lock()
	hadPreFence = kb.hadPreFenceWriters
	if Phase(kb.phase.Load()) == PhaseMarking {
		kb.phase.Store(uint32(PhaseQuiescing))
	}
	for {
		pending := false
		for ep, count := range kb.activeWriters {
			if ep < fenceEpoch && count > 0 {
				pending = true
				hadPreFence = true
				break
			}
		}
		if !pending {
			kb.mu.Unlock()
			return hadPreFence, nil
		}
		ch := kb.quiesceCh
		kb.mu.Unlock()

		select {
		case <-ctx.Done():
			return hadPreFence, ctx.Err()
		case <-ch:
		}
		kb.mu.Lock()
	}
}

// BeginSweep transitions kbID to PhaseSweeping and returns a snapshot of all
// objects shaded black by the write barrier so far. The write barrier remains
// active throughout PhaseSweeping.
func (b *Barrier) BeginSweep(kbID string) (chunks map[ChunkKey]struct{}, versions map[int64]struct{}, artifacts map[int64]struct{}) {
	chunks = make(map[ChunkKey]struct{})
	versions, artifacts, _ = b.BeginSweepStream(kbID, func(k ChunkKey) error {
		chunks[k] = struct{}{}
		return nil
	})
	if versions == nil && artifacts == nil && len(chunks) == 0 {
		return nil, nil, nil
	}
	return chunks, versions, artifacts
}

// BeginSweepStream transitions kbID to PhaseSweeping and streams every
// barrier-marked chunk key to onChunk one shard at a time (releasing each
// shard mutex before invoking onChunk so disk-spilling callbacks never stall
// concurrent MarkChunk calls).
func (b *Barrier) BeginSweepStream(
	kbID string,
	onChunk func(ChunkKey) error,
) (versions map[int64]struct{}, artifacts map[int64]struct{}, err error) {
	kb := b.getKB(kbID)
	if kb == nil {
		return nil, nil, nil
	}
	kb.mu.Lock()
	kb.phase.Store(uint32(PhaseSweeping))

	versions = make(map[int64]struct{}, len(kb.markedVersions))
	for v := range kb.markedVersions {
		versions[v] = struct{}{}
	}
	artifacts = make(map[int64]struct{}, len(kb.markedArtifacts))
	for v := range kb.markedArtifacts {
		artifacts[v] = struct{}{}
	}
	kb.mu.Unlock()

	if onChunk != nil {
		var shardBuf []ChunkKey
		for i := range kb.shards {
			sh := &kb.shards[i]
			sh.mu.Lock()
			shardBuf = shardBuf[:0]
			for k := range sh.marked {
				shardBuf = append(shardBuf, k)
			}
			sh.mu.Unlock()

			for _, k := range shardBuf {
				if err := onChunk(k); err != nil {
					return versions, artifacts, err
				}
			}
		}
	}
	return versions, artifacts, nil
}

// WithChunkDeleteGuard serializes a white chunk's deletion against concurrent
// MarkChunk calls on the same 1/256 shard. If the chunk was shaded black by a
// concurrent mutator, fn is invoked with resurrected=true while holding the
// shard lock; otherwise fn is invoked with resurrected=false and may safely
// remove the chunk's mapping and vector.
func (b *Barrier) WithChunkDeleteGuard(kbID, chunkID string, fn func(resurrected bool) error) error {
	kb := b.getKB(kbID)
	if kb == nil {
		return fn(false)
	}
	key := ParseChunkKey(chunkID)
	sh := &kb.shards[key[0]]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	_, resurrected := sh.marked[key]
	return fn(resurrected)
}

// WithChunkBatchDeleteGuard serializes a batch of white chunks' deletion
// against concurrent MarkChunk calls across their 1/256 shards. Unique shard
// indices are locked strictly in ascending order (0..255), guaranteeing
// deadlock freedom with both single-shard MarkChunk/WithChunkDeleteGuard calls
// and other batch guards.
//
// Inside the locked shards, any chunk shaded black by a concurrent mutator is
// filtered out and counted in resurrectedCount; fn receives only the surviving
// white chunks toDelete.
func (b *Barrier) WithChunkBatchDeleteGuard(kbID string, chunkIDs []string, fn func(toDelete []string, resurrectedCount int) error) error {
	if len(chunkIDs) == 0 {
		return nil
	}
	kb := b.getKB(kbID)
	if kb == nil {
		return fn(chunkIDs, 0)
	}

	keys := make([]ChunkKey, len(chunkIDs))
	var shardPresent [numShards]bool
	for i, cid := range chunkIDs {
		k := ParseChunkKey(cid)
		keys[i] = k
		shardPresent[k[0]] = true
	}

	// Lock shards strictly in ascending index order (0..255) for deadlock freedom.
	locked := make([]int, 0, len(chunkIDs))
	for idx := 0; idx < numShards; idx++ {
		if shardPresent[idx] {
			kb.shards[idx].mu.Lock()
			locked = append(locked, idx)
		}
	}
	defer func() {
		for i := len(locked) - 1; i >= 0; i-- {
			kb.shards[locked[i]].mu.Unlock()
		}
	}()

	toDelete := make([]string, 0, len(chunkIDs))
	resurrected := 0
	for i, cid := range chunkIDs {
		k := keys[i]
		if _, ok := kb.shards[k[0]].marked[k]; ok {
			resurrected++
			continue
		}
		toDelete = append(toDelete, cid)
	}
	return fn(toDelete, resurrected)
}

// IsVersionMarked reports whether versionID was shaded black by the write
// barrier during the current cycle.
func (b *Barrier) IsVersionMarked(kbID string, versionID int64) bool {
	kb := b.getKB(kbID)
	if kb == nil {
		return false
	}
	kb.mu.Lock()
	_, ok := kb.markedVersions[versionID]
	kb.mu.Unlock()
	return ok
}

// IsArtifactMarked reports whether versionID's artifact was shaded black by the
// write barrier during the current cycle.
func (b *Barrier) IsArtifactMarked(kbID string, versionID int64) bool {
	kb := b.getKB(kbID)
	if kb == nil {
		return false
	}
	kb.mu.Lock()
	_, ok := kb.markedArtifacts[versionID]
	kb.mu.Unlock()
	return ok
}

// EndCycle transitions kbID back to PhaseIdle and releases all barrier mark
// sets for the completed cycle.
func (b *Barrier) EndCycle(kbID string) {
	kb := b.getKB(kbID)
	if kb == nil {
		return
	}
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.phase.Store(uint32(PhaseIdle))
	kb.hadPreFenceWriters = false
	kb.markedVersions = nil
	kb.markedArtifacts = nil
	for i := range kb.shards {
		sh := &kb.shards[i]
		sh.mu.Lock()
		sh.marked = nil
		sh.mu.Unlock()
	}
	close(kb.idleCh)
	kb.idleCh = make(chan struct{})
}
