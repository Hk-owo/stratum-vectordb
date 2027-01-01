package coordinator

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"stratum/internal/gcbarrier"
)

const (
	// DefaultGCTriggerRatio is the default GOGC-style dirty ratio threshold
	// (dirtyDocs / max(lastLiveDocs, 1)) that triggers a background tri-color
	// GC cycle for a knowledge base.
	DefaultGCTriggerRatio = 0.2

	// DefaultGCDirtyVersionThreshold triggers a background GC cycle once this
	// many versions have been deleted on a knowledge base.
	DefaultGCDirtyVersionThreshold = 5

	markDocBatchSize = 1000
	sweepFlushBatch  = 256
)

// kbPacerState tracks per-KB dirty counters for GOGC-style scheduling.
type kbPacerState struct {
	dirtyDocs     int
	dirtyVersions int
	lastLiveDocs  int
	lastCycleAt   time.Time
	queued        bool
}

type gcPacer struct {
	mu           sync.Mutex
	ratio        float64
	versionLimit int
	kbs          map[string]*kbPacerState
	triggerCh    chan string
}

func newGCPacer(ratio float64, versionLimit int) *gcPacer {
	if ratio <= 0 {
		ratio = DefaultGCTriggerRatio
	}
	if versionLimit <= 0 {
		versionLimit = DefaultGCDirtyVersionThreshold
	}
	return &gcPacer{
		ratio:        ratio,
		versionLimit: versionLimit,
		kbs:          make(map[string]*kbPacerState),
		triggerCh:    make(chan string, 256),
	}
}

// notify records newly dirtied versions/docs for kbID and enqueues kbID on
// triggerCh when the GOGC-style threshold is reached. Returns true if kbID was
// newly enqueued.
func (p *gcPacer) notify(kbID string, deletedVersions, deletedDocs int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.kbs[kbID]
	if st == nil {
		st = &kbPacerState{}
		p.kbs[kbID] = st
	}
	if deletedVersions > 0 {
		st.dirtyVersions += deletedVersions
	}
	if deletedDocs > 0 {
		st.dirtyDocs += deletedDocs
	}
	if st.queued {
		return false
	}
	denom := st.lastLiveDocs
	if denom < 1 {
		denom = 1
	}
	ratioHit := st.dirtyDocs > 0 && float64(st.dirtyDocs)/float64(denom) >= p.ratio
	versionHit := st.dirtyVersions >= p.versionLimit
	if !ratioHit && !versionHit {
		return false
	}
	select {
	case p.triggerCh <- kbID:
		st.queued = true
		return true
	default:
		// Queue full; the periodic fallback sweep will catch it.
		return false
	}
}

// recordCycleDone clears dirty counters and records the observed live doc count.
func (p *gcPacer) recordCycleDone(kbID string, liveDocs int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.kbs[kbID]
	if st == nil {
		st = &kbPacerState{}
		p.kbs[kbID] = st
	}
	st.dirtyDocs = 0
	st.dirtyVersions = 0
	st.lastLiveDocs = liveDocs
	st.lastCycleAt = time.Now()
	st.queued = false
}

// clearQueued marks kbID as dequeued before executing a triggered cycle.
func (p *gcPacer) clearQueued(kbID string) {
	p.mu.Lock()
	if st := p.kbs[kbID]; st != nil {
		st.queued = false
	}
	p.mu.Unlock()
}

// NotifyDirty records deleted versions/docs for kbID and schedules a background
// tri-color GC cycle when the GOGC-style threshold is met.
func (g *ChunkGarbageCollectorImpl) NotifyDirty(kbID string, deletedVersions, deletedDocs int) bool {
	if g.pacer == nil {
		return false
	}
	return g.pacer.notify(kbID, deletedVersions, deletedDocs)
}

// useTriColor reports whether this collector is wired for the tri-color phased
// GC engine.
func (g *ChunkGarbageCollectorImpl) useTriColor() bool {
	return g.cfg.Barrier != nil && g.cfg.VersionDocList != nil
}

// RunCycle executes one synchronous tri-color phased GC cycle on kbID (the
// Stratum equivalent of runtime.GC()). When Barrier or VersionDocList is not
// configured, it delegates to the legacy sweepKB path.
func (g *ChunkGarbageCollectorImpl) RunCycle(ctx context.Context, kbID string) (CycleStats, error) {
	if !g.useTriColor() {
		return CycleStats{KBID: kbID}, g.sweepKB(ctx, kbID)
	}
	return g.runTriColorCycle(ctx, kbID, 0)
}

// runTriColorCycle runs the 4-phase tri-color mark-quiesce-sweep cycle for one
// knowledge base:
//
//   - Phase 0 (Root Freeze): acquire lease/mutation guard, open write barrier,
//     snapshot live versions from the control layer.
//   - Phase 1 (Concurrent Mark): lock-free forward traversal over live
//     versions' VersionDocList (deduplicated by docID) -> batch reverse lookup
//     ChunkDocMapper -> shade chunks black in pointer-free [32]byte set.
//   - Phase 2 (Quiesce): drain writers that entered before Phase 0 (without
//     blocking post-fence writers), incrementally re-mark any versions whose
//     data landed after Phase 0, and merge barrier-marked chunks.
//   - Phase 3 (Phased Sweep): scan ChunkDocMapper, skip black chunks, and
//     reclaim white chunks under 1/256 sharded WithChunkDeleteGuard (mappings
//     first, vector second, batched FlushWAL).
func (g *ChunkGarbageCollectorImpl) runTriColorCycle(ctx context.Context, kbID string, exceptVersionID int64) (CycleStats, error) {
	stats := CycleStats{KBID: kbID}

	mutationCtx, leaveMutation, mutationErr := g.enterMutation(ctx, kbID)
	if mutationErr != nil {
		return stats, mutationErr
	}
	defer leaveMutation()
	ctx = mutationCtx

	c, releaseLease, leaseErr := g.serviceLease.Load().Enter(ctx)
	if leaseErr != nil {
		return stats, leaseErr
	}
	defer releaseLease()
	ctx = c

	// Phase 0: Root Freeze & Barrier On.
	epoch, ok := g.cfg.Barrier.BeginMark(kbID)
	if !ok {
		// Another cycle is already running on this KB.
		return stats, nil
	}
	defer g.cfg.Barrier.EndCycle(kbID)
	stats.Epoch = epoch

	liveVersions, err := g.liveVersionIDs(ctx, kbID, exceptVersionID)
	if err != nil {
		return stats, fmt.Errorf("chunk-gc: phase0 ListVersions(%s): %w", kbID, err)
	}
	stats.LiveVersions = len(liveVersions)
	if len(liveVersions) == 0 {
		// Empty KB or every version is Deleting: leave cleanup to the delete
		// flow itself (matching ADR-0016).
		if g.pacer != nil {
			g.pacer.recordCycleDone(kbID, 0)
		}
		return stats, nil
	}

	if g.cfg.CycleHooks != nil && g.cfg.CycleHooks.OnAfterPhase0 != nil {
		g.cfg.CycleHooks.OnAfterPhase0(kbID, epoch)
	}

	// Phase 1: Concurrent Mark (completely free of KB write locks).
	markStart := time.Now()
	visitedDocs := make(map[string]struct{})
	blackChunks := make(map[gcbarrier.ChunkKey]struct{})

	if err := g.markVersions(ctx, kbID, liveVersions, visitedDocs, blackChunks); err != nil {
		return stats, err
	}
	stats.MarkDuration = time.Since(markStart)

	if g.cfg.CycleHooks != nil && g.cfg.CycleHooks.OnMidMark != nil {
		g.cfg.CycleHooks.OnMidMark(kbID, epoch)
	}

	// Phase 2: Quiesce (drain pre-fence writers; post-fence writers proceed
	// concurrently under the active write barrier).
	if g.cfg.CycleHooks != nil && g.cfg.CycleHooks.OnBeforeQuiesce != nil {
		g.cfg.CycleHooks.OnBeforeQuiesce(kbID, epoch)
	}
	quiesceStart := time.Now()
	hadPreFence, err := g.cfg.Barrier.WaitQuiesce(ctx, kbID, epoch)
	if err != nil {
		return stats, fmt.Errorf("chunk-gc: phase2 WaitQuiesce(%s): %w", kbID, err)
	}

	// If pre-fence writers finished after Phase 0 or a newer version committed,
	// incrementally mark any newly landed VersionDocList entries.
	tail, err := g.cfg.RaftNode.LastVersionID(ctx, kbID)
	if err != nil {
		return stats, fmt.Errorf("chunk-gc: phase2 LastVersionID(%s): %w", kbID, err)
	}
	if tail == 0 {
		return stats, nil
	}
	if hadPreFence || tail != liveVersions[len(liveVersions)-1] {
		freshLive, err := g.liveVersionIDs(ctx, kbID, exceptVersionID)
		if err != nil {
			return stats, fmt.Errorf("chunk-gc: phase2 re-read ListVersions(%s): %w", kbID, err)
		}
		if len(freshLive) == 0 {
			return stats, nil
		}
		if err := g.markVersions(ctx, kbID, freshLive, visitedDocs, blackChunks); err != nil {
			return stats, err
		}
	}

	barrierChunks, _, _ := g.cfg.Barrier.BeginSweep(kbID)
	for k := range barrierChunks {
		blackChunks[k] = struct{}{}
	}
	stats.QuiesceDuration = time.Since(quiesceStart)
	stats.MarkedDocs = len(visitedDocs)
	stats.MarkedChunks = len(blackChunks)

	// Optional Go-style GODEBUG=gccheckmark=1 dual-mark oracle.
	if g.cfg.CheckmarkMode {
		if err := g.verifyCheckmark(ctx, kbID, exceptVersionID, blackChunks); err != nil {
			return stats, err
		}
	}

	// Phase 3: Phased Sweep (L2 mappings first, vectors second, batched flush).
	sweepStart := time.Now()
	allChunks, err := g.cfg.ChunkDocMapper.ListChunkIDs(ctx, kbID)
	if err != nil {
		return stats, fmt.Errorf("chunk-gc: phase3 ListChunkIDs(%s): %w", kbID, err)
	}

	deletedSinceFlush := 0
	for _, chunkID := range allChunks {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		key := gcbarrier.ParseChunkKey(chunkID)
		if _, alive := blackChunks[key]; alive {
			continue
		}

		if g.cfg.CycleHooks != nil && g.cfg.CycleHooks.OnBeforeSweepChunk != nil {
			g.cfg.CycleHooks.OnBeforeSweepChunk(kbID, chunkID)
		}

		var reclaimed, resurrected bool
		err := g.cfg.Barrier.WithChunkDeleteGuard(kbID, chunkID, func(isResurrected bool) error {
			if isResurrected {
				resurrected = true
				return nil
			}
			docIDs, err := g.cfg.ChunkDocMapper.ListDocIDs(ctx, kbID, chunkID)
			if err != nil {
				return fmt.Errorf("chunk-gc: phase3 ListDocIDs(%s,%s): %w", kbID, chunkID, err)
			}
			if len(docIDs) == 0 {
				return nil
			}
			// Crash-safe order: remove mappings first, vector second.
			for _, docID := range docIDs {
				if err := g.cfg.ChunkDocMapper.DeleteMapping(ctx, kbID, chunkID, docID); err != nil {
					return fmt.Errorf("chunk-gc: phase3 DeleteMapping(%s,%s,%s): %w", kbID, chunkID, docID, err)
				}
			}
			if err := g.cfg.ChunkStore.Delete(ctx, kbID, chunkID); err != nil {
				return fmt.Errorf("chunk-gc: phase3 ChunkStore.Delete(%s,%s): %w", kbID, chunkID, err)
			}
			reclaimed = true
			return nil
		})
		if err != nil {
			return stats, err
		}
		if resurrected {
			stats.ResurrectedChunks++
			continue
		}
		if reclaimed {
			stats.ReclaimedChunks++
			deletedSinceFlush++
			if deletedSinceFlush >= sweepFlushBatch {
				if err := g.cfg.ChunkStore.FlushWAL(ctx); err != nil {
					return stats, fmt.Errorf("chunk-gc: phase3 FlushWAL(%s): %w", kbID, err)
				}
				deletedSinceFlush = 0
			}
		}
	}

	if deletedSinceFlush > 0 {
		if err := g.cfg.ChunkStore.FlushWAL(ctx); err != nil {
			return stats, fmt.Errorf("chunk-gc: phase3 final FlushWAL(%s): %w", kbID, err)
		}
	}
	stats.SweepDuration = time.Since(sweepStart)

	if g.pacer != nil {
		g.pacer.recordCycleDone(kbID, stats.MarkedDocs)
	}
	if g.logger != nil && stats.ReclaimedChunks > 0 {
		g.logger.Info("chunk GC tri-color cycle completed",
			zap.String("kb_id", kbID),
			zap.Uint64("epoch", stats.Epoch),
			zap.Int("live_versions", stats.LiveVersions),
			zap.Int("marked_docs", stats.MarkedDocs),
			zap.Int("marked_chunks", stats.MarkedChunks),
			zap.Int("reclaimed_chunks", stats.ReclaimedChunks),
			zap.Int("resurrected_chunks", stats.ResurrectedChunks),
			zap.Duration("mark_dur", stats.MarkDuration),
			zap.Duration("quiesce_dur", stats.QuiesceDuration),
			zap.Duration("sweep_dur", stats.SweepDuration))
	}
	return stats, nil
}

// markVersions walks versions from newest to oldest, deduplicating docIDs in
// visitedDocs, and batch-marks all referenced chunks into blackChunks.
func (g *ChunkGarbageCollectorImpl) markVersions(
	ctx context.Context,
	kbID string,
	versions []int64,
	visitedDocs map[string]struct{},
	blackChunks map[gcbarrier.ChunkKey]struct{},
) error {
	newDocs := make([]string, 0)
	for i := len(versions) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		docIDs, err := g.cfg.VersionDocList.ListDocIDs(ctx, kbID, versions[i])
		if err != nil {
			return fmt.Errorf("chunk-gc: mark ListDocIDs(%s v%d): %w", kbID, versions[i], err)
		}
		for _, docID := range docIDs {
			if _, seen := visitedDocs[docID]; seen {
				continue
			}
			visitedDocs[docID] = struct{}{}
			newDocs = append(newDocs, docID)
		}
	}

	for start := 0; start < len(newDocs); start += markDocBatchSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := start + markDocBatchSize
		if end > len(newDocs) {
			end = len(newDocs)
		}
		chunkIDs, err := g.cfg.ChunkDocMapper.ListChunkIDsByDocs(ctx, kbID, newDocs[start:end])
		if err != nil {
			return fmt.Errorf("chunk-gc: mark ListChunkIDsByDocs(%s): %w", kbID, err)
		}
		for _, cid := range chunkIDs {
			blackChunks[gcbarrier.ParseChunkKey(cid)] = struct{}{}
		}
	}
	return nil
}

// verifyCheckmark is Stratum's equivalent of Go's GODEBUG=gccheckmark=1:
// under an exclusive KB lock, it performs an authoritative synchronous scan of
// all live versions and fails immediately if any reachable chunk was missed by
// the concurrent mark pass AND is not protected by the active write barrier.
func (g *ChunkGarbageCollectorImpl) verifyCheckmark(
	ctx context.Context,
	kbID string,
	exceptVersionID int64,
	blackChunks map[gcbarrier.ChunkKey]struct{},
) error {
	unlock := g.cfg.Locks.Lock(kbID)
	defer unlock()

	authLive, err := g.liveVersionIDs(ctx, kbID, exceptVersionID)
	if err != nil {
		return fmt.Errorf("chunk-gc: checkmark ListVersions(%s): %w", kbID, err)
	}
	if len(authLive) == 0 {
		return nil
	}

	authDocs := make(map[string]struct{})
	for _, v := range authLive {
		docIDs, err := g.cfg.VersionDocList.ListDocIDs(ctx, kbID, v)
		if err != nil {
			return fmt.Errorf("chunk-gc: checkmark ListDocIDs(%s v%d): %w", kbID, v, err)
		}
		for _, d := range docIDs {
			authDocs[d] = struct{}{}
		}
	}
	if len(authDocs) == 0 {
		return nil
	}

	docSlice := make([]string, 0, len(authDocs))
	for d := range authDocs {
		docSlice = append(docSlice, d)
	}
	authChunks, err := g.cfg.ChunkDocMapper.ListChunkIDsByDocs(ctx, kbID, docSlice)
	if err != nil {
		return fmt.Errorf("chunk-gc: checkmark ListChunkIDsByDocs(%s): %w", kbID, err)
	}
	for _, cid := range authChunks {
		key := gcbarrier.ParseChunkKey(cid)
		if _, ok := blackChunks[key]; ok {
			continue
		}
		var protectedByBarrier bool
		_ = g.cfg.Barrier.WithChunkDeleteGuard(kbID, cid, func(resurrected bool) error {
			protectedByBarrier = resurrected
			return nil
		})
		if !protectedByBarrier {
			return fmt.Errorf("%w: kb=%s chunk=%s", ErrCheckmarkViolation, kbID, cid)
		}
	}
	return nil
}
