package coordinator

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	"stratum/internal/chunkdoc"
	"stratum/internal/chunkstore"
	"stratum/internal/docstore"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/gcbarrier"
	"stratum/internal/versiondoc"
)

const (
	// DefaultGCTriggerRatio is the default GOGC-style dirty ratio threshold
	// (dirtyDocs / max(lastLiveDocs, 1)) that triggers a background tri-color
	// GC cycle for a knowledge base.
	DefaultGCTriggerRatio = 0.2

	// DefaultGCDirtyVersionThreshold triggers a background GC cycle once this
	// many versions have been deleted on a knowledge base.
	DefaultGCDirtyVersionThreshold = 5

	markDocBatchSize     = 1000
	sweepDeleteBatchSize = 64
	sweepFlushBatch      = 256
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

// gcMetrics tracks cumulative tri-color GC counters and last-cycle durations.
type gcMetrics struct {
	mu                     sync.Mutex
	cyclesTotal            uint64
	cyclesFailedTotal      uint64
	reclaimedChunksTotal   uint64
	resurrectedChunksTotal uint64
	reclaimedDerivedTotal  uint64
	reclaimedDocTotal      uint64
	lastMarkDurationSec    float64
	lastQuiesceDurationSec float64
	lastSweepDurationSec   float64
}

func (m *gcMetrics) recordSuccess(st CycleStats) {
	m.mu.Lock()
	m.cyclesTotal++
	m.reclaimedChunksTotal += uint64(st.ReclaimedChunks)
	m.resurrectedChunksTotal += uint64(st.ResurrectedChunks)
	m.reclaimedDerivedTotal += uint64(st.ReclaimedDerivedFiles)
	m.lastMarkDurationSec = st.MarkDuration.Seconds()
	m.lastQuiesceDurationSec = st.QuiesceDuration.Seconds()
	m.lastSweepDurationSec = st.SweepDuration.Seconds()
	m.mu.Unlock()
}

func (m *gcMetrics) recordReclaimedDocRecords(n int) {
	if n <= 0 {
		return
	}
	m.mu.Lock()
	m.reclaimedDocTotal += uint64(n)
	m.mu.Unlock()
}

func (m *gcMetrics) recordFailure() {
	m.mu.Lock()
	m.cyclesFailedTotal++
	m.mu.Unlock()
}

func (m *gcMetrics) snapshot() GCMetricsSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return GCMetricsSnapshot{
		CyclesTotal:                m.cyclesTotal,
		CyclesFailedTotal:          m.cyclesFailedTotal,
		ReclaimedChunksTotal:       m.reclaimedChunksTotal,
		ResurrectedChunksTotal:     m.resurrectedChunksTotal,
		ReclaimedDerivedFilesTotal: m.reclaimedDerivedTotal,
		ReclaimedDocRecordsTotal:   m.reclaimedDocTotal,
		LastMarkDurationSec:        m.lastMarkDurationSec,
		LastQuiesceDurationSec:     m.lastQuiesceDurationSec,
		LastSweepDurationSec:       m.lastSweepDurationSec,
	}
}

// MetricsSnapshot returns cumulative tri-color GC counters and phase durations.
func (g *ChunkGarbageCollectorImpl) MetricsSnapshot() GCMetricsSnapshot {
	if g == nil {
		return GCMetricsSnapshot{}
	}
	return g.metrics.snapshot()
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
	return g.runTriColorCycle(ctx, kbID, 0, false)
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
func (g *ChunkGarbageCollectorImpl) runTriColorCycle(ctx context.Context, kbID string, exceptVersionID int64, waitIfBusy bool) (stats CycleStats, retErr error) {
	stats = CycleStats{KBID: kbID}
	defer func() {
		if retErr != nil && !errors.Is(retErr, stratumerrors.ErrNotKBReplica) {
			g.metrics.recordFailure()
		}
	}()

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

	releaseBudget, budgetErr := g.cfg.MaintenanceBudget.Acquire(ctx)
	if budgetErr != nil {
		return stats, budgetErr
	}
	defer releaseBudget()

	// Phase 0: Root Freeze & Barrier On.
	// When reclaiming a specific deleted version (exceptVersionID > 0) or when
	// waitIfBusy is requested (e.g. full Sweep), wait for any overlapping cycle
	// to finish so we never silently skip reclamation. Otherwise return
	// ErrCycleInProgress so synchronous callers know the KB is busy.
	var epoch uint64
	if exceptVersionID > 0 || waitIfBusy {
		var waitErr error
		epoch, waitErr = g.cfg.Barrier.BeginMarkWait(ctx, kbID)
		if waitErr != nil {
			return stats, fmt.Errorf("chunk-gc: phase0 BeginMarkWait(%s): %w", kbID, waitErr)
		}
	} else {
		var ok bool
		epoch, ok = g.cfg.Barrier.BeginMark(kbID)
		if !ok {
			return stats, ErrCycleInProgress
		}
	}
	defer g.cfg.Barrier.EndCycle(kbID)
	stats.Epoch = epoch

	liveVersions, err := g.liveVersionIDs(ctx, kbID, exceptVersionID)
	if err != nil {
		return stats, fmt.Errorf("chunk-gc: phase0 ListVersions(%s): %w", kbID, err)
	}
	stats.LiveVersions = len(liveVersions)
	if len(liveVersions) == 0 && exceptVersionID == 0 {
		// Background sweep on an empty KB or a KB whose every version is
		// Deleting: leave cleanup to the delete flow itself (ADR-0016).
		// When exceptVersionID > 0, proceed so the deleted sole version's
		// chunks are actually reclaimed.
		if g.pacer != nil {
			g.pacer.recordCycleDone(kbID, 0)
		}
		return stats, nil
	}

	if g.cfg.CycleHooks != nil && g.cfg.CycleHooks.OnAfterPhase0 != nil {
		g.cfg.CycleHooks.OnAfterPhase0(kbID, epoch)
	}

	// Phase 1: Concurrent Mark (completely free of KB write locks).
	// Both visitedDocs and blackChunks stay in memory for small/medium KBs and
	// transparently spill to ephemeral PebbleDBs when exceeding
	// MaxInMemMarkEntries so large KBs remain strictly memory-bounded.
	markStart := time.Now()
	visitedDocs := newDocMarkSet(g.cfg.MaxInMemMarkEntries, g.cfg.TempDir)
	defer func() { _ = visitedDocs.Close() }()
	blackChunks := newChunkMarkSet(g.cfg.MaxInMemMarkEntries, g.cfg.TempDir)
	defer func() { _ = blackChunks.Close() }()
	blackVersions := make(map[int64]struct{}, len(liveVersions))
	for _, v := range liveVersions {
		blackVersions[v] = struct{}{}
	}

	if err := g.markVersions(ctx, kbID, liveVersions, visitedDocs, nil, blackChunks); err != nil {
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
	// re-mark live versions using a fresh doc deduplication set so updates to
	// previously visited docIDs pick up newly added chunk mappings.
	tail, err := g.cfg.RaftNode.LastVersionID(ctx, kbID)
	if err != nil {
		return stats, fmt.Errorf("chunk-gc: phase2 LastVersionID(%s): %w", kbID, err)
	}
	if tail == 0 && exceptVersionID == 0 {
		return stats, nil
	}
	var prevTail int64
	if len(liveVersions) > 0 {
		prevTail = liveVersions[len(liveVersions)-1]
	}
	remarkSpilled := false
	if hadPreFence || (tail != 0 && tail != prevTail) {
		freshLive, err := g.liveVersionIDs(ctx, kbID, exceptVersionID)
		if err != nil {
			return stats, fmt.Errorf("chunk-gc: phase2 re-read ListVersions(%s): %w", kbID, err)
		}
		if len(freshLive) == 0 && exceptVersionID == 0 {
			return stats, nil
		}
		for _, v := range freshLive {
			blackVersions[v] = struct{}{}
		}
		remarkDocs := newDocMarkSet(g.cfg.MaxInMemMarkEntries, g.cfg.TempDir)
		markErr := g.markVersions(ctx, kbID, freshLive, remarkDocs, visitedDocs, blackChunks)
		remarkSpilled = remarkDocs.Spilled()
		_ = remarkDocs.Close()
		if markErr != nil {
			return stats, markErr
		}
	}

	barrierVersions, barrierArtifacts, err := g.cfg.Barrier.BeginSweepStream(kbID, func(k gcbarrier.ChunkKey) error {
		return blackChunks.Add(k)
	})
	if err != nil {
		return stats, fmt.Errorf("chunk-gc: phase2 BeginSweepStream(%s): %w", kbID, err)
	}
	if err := blackChunks.Flush(); err != nil {
		return stats, fmt.Errorf("chunk-gc: phase2 flush mark set(%s): %w", kbID, err)
	}
	for v := range barrierVersions {
		blackVersions[v] = struct{}{}
	}
	stats.QuiesceDuration = time.Since(quiesceStart)
	stats.MarkedDocs = visitedDocs.Len()
	stats.MarkedChunks = blackChunks.Len()
	stats.SpilledToDisk = blackChunks.Spilled() || visitedDocs.Spilled() || remarkSpilled

	// visitedDocs is no longer needed during Sweep; release it immediately.
	_ = visitedDocs.Close()

	// Optional Go-style GODEBUG=gccheckmark=1 dual-mark oracle.
	if g.cfg.CheckmarkMode {
		if err := g.verifyCheckmark(ctx, kbID, exceptVersionID, blackChunks); err != nil {
			return stats, err
		}
	}

	// Phase 3: Phased Sweep.
	// Stage 3a: L1 derived files (.vview orphans + on-disk .index retention).
	sweepStart := time.Now()
	derivedReclaimed, err := g.sweepDerivedFiles(ctx, kbID, tail, blackVersions, barrierArtifacts)
	if err != nil {
		return stats, err
	}
	stats.ReclaimedDerivedFiles = derivedReclaimed

	// Stage 3b (MVCC DocStore): prune invisible historical document records
	// while preserving all entries > maxLive, shaded black by the write
	// barrier, or serving as leading tombstones.
	if pruner, ok := g.cfg.DocStore.(docstore.MVCCPruner); ok && len(blackVersions) > 0 {
		liveSorted := make([]int64, 0, len(blackVersions))
		for v := range blackVersions {
			liveSorted = append(liveSorted, v)
		}
		sort.Slice(liveSorted, func(i, j int) bool { return liveSorted[i] < liveSorted[j] })
		maxLive := liveSorted[len(liveSorted)-1]
		prunedDocs, err := pruner.PruneInvisibleMVCC(ctx, kbID, liveSorted, maxLive, func(v int64) bool {
			return g.cfg.Barrier.IsVersionMarked(kbID, v)
		})
		if prunedDocs > 0 {
			stats.ReclaimedDocRecords = prunedDocs
			g.metrics.recordReclaimedDocRecords(prunedDocs)
		}
		if err != nil {
			return stats, fmt.Errorf("chunk-gc: stage3b PruneInvisibleMVCC(%s): %w", kbID, err)
		}
	}

	// Stage 3b/3c: L2 mappings first, vectors second, batched flush.
	// Stream chunks directly from ChunkDocMapper without materializing full
	// allChunks or whiteCandidates slices in heap memory.
	deletedSinceFlush := 0
	if batchDeleter, ok := g.cfg.ChunkStore.(chunkstore.BatchDeleter); ok {
		// Retry any vectors whose mappings were removed in an earlier cycle
		// before a transient DeleteMapping/DeleteBatch failure prevented vector
		// deletion. Guard every retry under WithChunkBatchDeleteGuard +
		// ListDocIDs so a concurrently rewritten chunk is never deleted.
		retryCandidates, err := g.takePendingVecDeletes(kbID, blackChunks)
		if err != nil {
			return stats, fmt.Errorf("chunk-gc: phase3 takePendingVecDeletes(%s): %w", kbID, err)
		}
		if len(retryCandidates) > 0 {
			for start := 0; start < len(retryCandidates); start += sweepDeleteBatchSize {
				if err := ctx.Err(); err != nil {
					g.addPendingVecDeletes(kbID, retryCandidates[start:])
					return stats, err
				}
				end := start + sweepDeleteBatchSize
				if end > len(retryCandidates) {
					end = len(retryCandidates)
				}
				batch := retryCandidates[start:end]
				var batchReclaimed, batchResurrected int
				err := g.cfg.Barrier.WithChunkBatchDeleteGuard(kbID, batch, func(toDelete []string, resurrected int) error {
					batchResurrected = resurrected
					// If any pending chunk was temporarily shaded black by the
					// write barrier, defer its retry instead of dropping it: a
					// writer calls MarkChunk before mapping creation and may
					// fail before writing the mapping.
					if resurrected > 0 {
						toDeleteSet := make(map[string]struct{}, len(toDelete))
						for _, cid := range toDelete {
							toDeleteSet[cid] = struct{}{}
						}
						var deferred []string
						for _, cid := range batch {
							if _, ok := toDeleteSet[cid]; !ok {
								deferred = append(deferred, cid)
							}
						}
						g.addPendingVecDeletes(kbID, deferred)
					}
					if len(toDelete) == 0 {
						return nil
					}
					stillOrphan := make([]string, 0, len(toDelete))
					for _, cid := range toDelete {
						docIDs, err := g.cfg.ChunkDocMapper.ListDocIDs(ctx, kbID, cid)
						if err != nil {
							g.addPendingVecDeletes(kbID, toDelete)
							return fmt.Errorf("chunk-gc: phase3 retry ListDocIDs(%s,%s): %w", kbID, cid, err)
						}
						if len(docIDs) == 0 {
							stillOrphan = append(stillOrphan, cid)
						}
					}
					if len(stillOrphan) == 0 {
						return nil
					}
					if err := batchDeleter.DeleteBatch(ctx, kbID, stillOrphan); err != nil {
						g.addPendingVecDeletes(kbID, stillOrphan)
						return fmt.Errorf("chunk-gc: phase3 retry DeleteBatch(%s, n=%d): %w", kbID, len(stillOrphan), err)
					}
					batchReclaimed = len(stillOrphan)
					return nil
				})
				if err != nil {
					if end < len(retryCandidates) {
						g.addPendingVecDeletes(kbID, retryCandidates[end:])
					}
					return stats, err
				}
				stats.ResurrectedChunks += batchResurrected
				if batchReclaimed > 0 {
					stats.ReclaimedChunks += batchReclaimed
					deletedSinceFlush += batchReclaimed
					if deletedSinceFlush >= sweepFlushBatch {
						if err := g.cfg.ChunkStore.FlushWAL(ctx); err != nil {
							return stats, fmt.Errorf("chunk-gc: phase3 FlushWAL(%s): %w", kbID, err)
						}
						deletedSinceFlush = 0
					}
				}
			}
		}

		whiteBatch := make([]string, 0, sweepDeleteBatchSize)
		flushWhiteBatch := func() error {
			if len(whiteBatch) == 0 {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if g.cfg.CycleHooks != nil && g.cfg.CycleHooks.OnBeforeSweepChunk != nil {
				for _, cid := range whiteBatch {
					g.cfg.CycleHooks.OnBeforeSweepChunk(kbID, cid)
				}
			}
			var batchReclaimed, batchResurrected int
			err := g.cfg.Barrier.WithChunkBatchDeleteGuard(kbID, whiteBatch, func(toDelete []string, resurrected int) error {
				batchResurrected = resurrected
				if len(toDelete) == 0 {
					return nil
				}
				// Read all doc mappings first so a ListDocIDs error leaves zero
				// partially unmapped chunks.
				type chunkDocs struct {
					cid    string
					docIDs []string
				}
				planned := make([]chunkDocs, 0, len(toDelete))
				for _, cid := range toDelete {
					docIDs, err := g.cfg.ChunkDocMapper.ListDocIDs(ctx, kbID, cid)
					if err != nil {
						return fmt.Errorf("chunk-gc: phase3 ListDocIDs(%s,%s): %w", kbID, cid, err)
					}
					if len(docIDs) == 0 {
						continue
					}
					planned = append(planned, chunkDocs{cid: cid, docIDs: docIDs})
				}
				if len(planned) == 0 {
					return nil
				}
				// Crash-safe order: remove mappings first, vectors second.
				// Any chunk whose mappings are removed before a subsequent
				// DeleteMapping or DeleteBatch error is recorded in
				// pendingVecDeletes so the next GC cycle retries DeleteBatch.
				mappedDeleted := make([]string, 0, len(planned))
				for _, item := range planned {
					for _, docID := range item.docIDs {
						if err := g.cfg.ChunkDocMapper.DeleteMapping(ctx, kbID, item.cid, docID); err != nil {
							g.addPendingVecDeletes(kbID, mappedDeleted)
							return fmt.Errorf("chunk-gc: phase3 DeleteMapping(%s,%s,%s): %w", kbID, item.cid, docID, err)
						}
					}
					mappedDeleted = append(mappedDeleted, item.cid)
				}
				if err := batchDeleter.DeleteBatch(ctx, kbID, mappedDeleted); err != nil {
					g.addPendingVecDeletes(kbID, mappedDeleted)
					return fmt.Errorf("chunk-gc: phase3 DeleteBatch(%s, n=%d): %w", kbID, len(mappedDeleted), err)
				}
				batchReclaimed = len(mappedDeleted)
				return nil
			})
			whiteBatch = whiteBatch[:0]
			if err != nil {
				return err
			}
			stats.ResurrectedChunks += batchResurrected
			if batchReclaimed > 0 {
				stats.ReclaimedChunks += batchReclaimed
				deletedSinceFlush += batchReclaimed
				if deletedSinceFlush >= sweepFlushBatch {
					if err := g.cfg.ChunkStore.FlushWAL(ctx); err != nil {
						return fmt.Errorf("chunk-gc: phase3 FlushWAL(%s): %w", kbID, err)
					}
					deletedSinceFlush = 0
				}
			}
			return nil
		}

		err = g.scanAllChunks(ctx, kbID, func(chunkID string) error {
			alive, err := blackChunks.Contains(gcbarrier.ParseChunkKey(chunkID))
			if err != nil {
				return fmt.Errorf("chunk-gc: phase3 check mark set(%s,%s): %w", kbID, chunkID, err)
			}
			if alive {
				return nil
			}
			whiteBatch = append(whiteBatch, chunkID)
			if len(whiteBatch) >= sweepDeleteBatchSize {
				return flushWhiteBatch()
			}
			return nil
		})
		if err != nil {
			return stats, err
		}
		if err := flushWhiteBatch(); err != nil {
			return stats, err
		}
	} else {
		err = g.scanAllChunks(ctx, kbID, func(chunkID string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			alive, err := blackChunks.Contains(gcbarrier.ParseChunkKey(chunkID))
			if err != nil {
				return fmt.Errorf("chunk-gc: phase3 check mark set(%s,%s): %w", kbID, chunkID, err)
			}
			if alive {
				return nil
			}
			if g.cfg.CycleHooks != nil && g.cfg.CycleHooks.OnBeforeSweepChunk != nil {
				g.cfg.CycleHooks.OnBeforeSweepChunk(kbID, chunkID)
			}

			var reclaimed, resurrected bool
			err = g.cfg.Barrier.WithChunkDeleteGuard(kbID, chunkID, func(isResurrected bool) error {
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
				return err
			}
			if resurrected {
				stats.ResurrectedChunks++
				return nil
			}
			if reclaimed {
				stats.ReclaimedChunks++
				deletedSinceFlush++
				if deletedSinceFlush >= sweepFlushBatch {
					if err := g.cfg.ChunkStore.FlushWAL(ctx); err != nil {
						return fmt.Errorf("chunk-gc: phase3 FlushWAL(%s): %w", kbID, err)
					}
					deletedSinceFlush = 0
				}
			}
			return nil
		})
		if err != nil {
			return stats, err
		}
	}

	if deletedSinceFlush > 0 {
		if err := g.cfg.ChunkStore.FlushWAL(ctx); err != nil {
			return stats, fmt.Errorf("chunk-gc: phase3 final FlushWAL(%s): %w", kbID, err)
		}
	}
	stats.SweepDuration = time.Since(sweepStart)
	g.metrics.recordSuccess(stats)

	if g.pacer != nil {
		g.pacer.recordCycleDone(kbID, stats.MarkedDocs)
	}
	if g.logger != nil && (stats.ReclaimedChunks > 0 || stats.ReclaimedDerivedFiles > 0 || stats.ReclaimedDocRecords > 0) {
		g.logger.Info("chunk GC tri-color cycle completed",
			zap.String("kb_id", kbID),
			zap.Uint64("epoch", stats.Epoch),
			zap.Int("live_versions", stats.LiveVersions),
			zap.Int("marked_docs", stats.MarkedDocs),
			zap.Int("marked_chunks", stats.MarkedChunks),
			zap.Int("reclaimed_chunks", stats.ReclaimedChunks),
			zap.Int("resurrected_chunks", stats.ResurrectedChunks),
			zap.Int("reclaimed_derived_files", stats.ReclaimedDerivedFiles),
			zap.Int("reclaimed_doc_records", stats.ReclaimedDocRecords),
			zap.Duration("mark_dur", stats.MarkDuration),
			zap.Duration("quiesce_dur", stats.QuiesceDuration),
			zap.Duration("sweep_dur", stats.SweepDuration))
	}
	return stats, nil
}

// sweepDerivedFiles implements Stage 3a of tri-color GC:
//  1. Removes orphaned L0/L1 .vview entries whose version is not in
//     blackVersions and not shaded black by the active write barrier.
//  2. Applies on-disk .index retention (EnforceDiskRetention) while protecting
//     the KB's active version, chain tail, and barrier-marked artifacts.
func (g *ChunkGarbageCollectorImpl) sweepDerivedFiles(
	ctx context.Context,
	kbID string,
	tailVersion int64,
	blackVersions map[int64]struct{},
	barrierArtifacts map[int64]struct{},
) (int, error) {
	reclaimed := 0
	if g.cfg.VersionViews != nil {
		vids, err := g.cfg.VersionViews.ListVersionIDs(kbID)
		if err != nil {
			return reclaimed, fmt.Errorf("chunk-gc: stage3a ListVersionIDs(%s): %w", kbID, err)
		}
		for _, v := range vids {
			if err := ctx.Err(); err != nil {
				return reclaimed, err
			}
			if _, alive := blackVersions[v]; alive {
				continue
			}
			if g.cfg.Barrier.IsVersionMarked(kbID, v) {
				continue
			}
			if err := g.cfg.VersionViews.DeleteVersion(kbID, v); err != nil {
				return reclaimed, fmt.Errorf("chunk-gc: stage3a DeleteVersion(%s v%d): %w", kbID, v, err)
			}
			reclaimed++
		}
	}

	if g.cfg.IndexRetention != nil {
		kbMeta, err := g.cfg.RaftNode.GetKB(ctx, kbID)
		if err != nil {
			// Skip disk retention when the active version cannot be read,
			// avoiding deleting the active version's on-disk index under an
			// incomplete protection set.
			if g.logger != nil {
				g.logger.Warn("chunk-gc: stage3a GetKB failed; skipping index retention",
					zap.String("kb_id", kbID), zap.Error(err))
			}
			return reclaimed, nil
		}
		protectedSet := make(map[int64]struct{}, len(barrierArtifacts)+2)
		if tailVersion > 0 {
			protectedSet[tailVersion] = struct{}{}
		}
		if kbMeta.ActiveVersionID > 0 {
			protectedSet[kbMeta.ActiveVersionID] = struct{}{}
		}
		for v := range barrierArtifacts {
			if v > 0 {
				protectedSet[v] = struct{}{}
			}
		}
		protected := make([]int64, 0, len(protectedSet))
		for v := range protectedSet {
			protected = append(protected, v)
		}
		if err := g.cfg.IndexRetention.EnforceDiskRetention(ctx, kbID, protected); err != nil {
			return reclaimed, fmt.Errorf("chunk-gc: stage3a EnforceDiskRetention(%s): %w", kbID, err)
		}
	}
	return reclaimed, nil
}

func (g *ChunkGarbageCollectorImpl) scanVersionDocs(ctx context.Context, kbID string, versionID int64, fn func(docID string) error) error {
	if scanner, ok := g.cfg.VersionDocList.(versiondoc.DocIDScanner); ok {
		return scanner.ScanDocIDs(ctx, kbID, versionID, fn)
	}
	docIDs, err := g.cfg.VersionDocList.ListDocIDs(ctx, kbID, versionID)
	if err != nil {
		return err
	}
	for _, docID := range docIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(docID); err != nil {
			return err
		}
	}
	return nil
}

func (g *ChunkGarbageCollectorImpl) scanChunksByDocs(ctx context.Context, kbID string, docIDs []string, fn func(chunkID string) error) error {
	if len(docIDs) == 0 {
		return nil
	}
	if scanner, ok := g.cfg.ChunkDocMapper.(chunkdoc.ChunkScanner); ok {
		return scanner.ScanChunkIDsByDocs(ctx, kbID, docIDs, fn)
	}
	chunkIDs, err := g.cfg.ChunkDocMapper.ListChunkIDsByDocs(ctx, kbID, docIDs)
	if err != nil {
		return err
	}
	for _, cid := range chunkIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(cid); err != nil {
			return err
		}
	}
	return nil
}

func (g *ChunkGarbageCollectorImpl) scanAllChunks(ctx context.Context, kbID string, fn func(chunkID string) error) error {
	if scanner, ok := g.cfg.ChunkDocMapper.(chunkdoc.ChunkScanner); ok {
		return scanner.ScanChunkIDs(ctx, kbID, fn)
	}
	allChunks, err := g.cfg.ChunkDocMapper.ListChunkIDs(ctx, kbID)
	if err != nil {
		return fmt.Errorf("chunk-gc: phase3 ListChunkIDs(%s): %w", kbID, err)
	}
	for _, cid := range allChunks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(cid); err != nil {
			return err
		}
	}
	return nil
}

// markVersions walks versions from newest to oldest, streaming docIDs into
// bounded markDocBatchSize batches (deduplicated via dedupDocs) and marking
// all referenced chunks into blackChunks. When unionDocs is non-nil, newly seen
// docIDs are also recorded in unionDocs to maintain total cycle doc count.
func (g *ChunkGarbageCollectorImpl) markVersions(
	ctx context.Context,
	kbID string,
	versions []int64,
	dedupDocs *docMarkSet,
	unionDocs *docMarkSet,
	blackChunks *chunkMarkSet,
) error {
	docBatch := make([]string, 0, markDocBatchSize)
	flushDocBatch := func() error {
		if len(docBatch) == 0 {
			return nil
		}
		err := g.scanChunksByDocs(ctx, kbID, docBatch, func(cid string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return blackChunks.Add(gcbarrier.ParseChunkKey(cid))
		})
		docBatch = docBatch[:0]
		if err != nil {
			return fmt.Errorf("chunk-gc: mark ListChunkIDsByDocs(%s): %w", kbID, err)
		}
		return nil
	}

	for i := len(versions) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		v := versions[i]
		err := g.scanVersionDocs(ctx, kbID, v, func(docID string) error {
			added, err := dedupDocs.Add(docID)
			if err != nil {
				return err
			}
			if !added {
				return nil
			}
			if unionDocs != nil && unionDocs != dedupDocs {
				if _, err := unionDocs.Add(docID); err != nil {
					return err
				}
			}
			docBatch = append(docBatch, docID)
			if len(docBatch) >= markDocBatchSize {
				return flushDocBatch()
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("chunk-gc: mark ListDocIDs(%s v%d): %w", kbID, v, err)
		}
	}
	return flushDocBatch()
}

// verifyCheckmark is Stratum's equivalent of Go's GODEBUG=gccheckmark=1:
// under an exclusive KB lock, it performs an authoritative synchronous scan of
// all live versions and fails immediately if any reachable chunk was missed by
// the concurrent mark pass AND is not protected by the active write barrier.
func (g *ChunkGarbageCollectorImpl) verifyCheckmark(
	ctx context.Context,
	kbID string,
	exceptVersionID int64,
	blackChunks *chunkMarkSet,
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

	authDocs := newDocMarkSet(g.cfg.MaxInMemMarkEntries, g.cfg.TempDir)
	defer func() { _ = authDocs.Close() }()

	docBatch := make([]string, 0, markDocBatchSize)
	verifyBatch := func() error {
		if len(docBatch) == 0 {
			return nil
		}
		err := g.scanChunksByDocs(ctx, kbID, docBatch, func(cid string) error {
			key := gcbarrier.ParseChunkKey(cid)
			alive, err := blackChunks.Contains(key)
			if err != nil {
				return err
			}
			if alive {
				return nil
			}
			var protectedByBarrier bool
			_ = g.cfg.Barrier.WithChunkDeleteGuard(kbID, cid, func(resurrected bool) error {
				protectedByBarrier = resurrected
				return nil
			})
			if !protectedByBarrier {
				return fmt.Errorf("%w: kb=%s chunk=%s", ErrCheckmarkViolation, kbID, cid)
			}
			return nil
		})
		docBatch = docBatch[:0]
		if err != nil {
			if errors.Is(err, ErrCheckmarkViolation) {
				return err
			}
			return fmt.Errorf("chunk-gc: checkmark ListChunkIDsByDocs(%s): %w", kbID, err)
		}
		return nil
	}

	for _, v := range authLive {
		err := g.scanVersionDocs(ctx, kbID, v, func(docID string) error {
			added, err := authDocs.Add(docID)
			if err != nil {
				return err
			}
			if !added {
				return nil
			}
			docBatch = append(docBatch, docID)
			if len(docBatch) >= markDocBatchSize {
				return verifyBatch()
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, ErrCheckmarkViolation) {
				return err
			}
			return fmt.Errorf("chunk-gc: checkmark ListDocIDs(%s v%d): %w", kbID, v, err)
		}
	}
	return verifyBatch()
}

// addPendingVecDeletes records chunk IDs whose chunk-doc mappings were already
// removed before a subsequent DeleteMapping or DeleteBatch error prevented
// vector deletion, so the next GC cycle can retry DeleteBatch safely.
func (g *ChunkGarbageCollectorImpl) addPendingVecDeletes(kbID string, chunkIDs []string) {
	if len(chunkIDs) == 0 {
		return
	}
	g.pendingMu.Lock()
	defer g.pendingMu.Unlock()
	if g.pendingVecDeletes == nil {
		g.pendingVecDeletes = make(map[string]map[string]struct{})
	}
	set := g.pendingVecDeletes[kbID]
	if set == nil {
		set = make(map[string]struct{}, len(chunkIDs))
		g.pendingVecDeletes[kbID] = set
	}
	for _, cid := range chunkIDs {
		set[cid] = struct{}{}
	}
}

// takePendingVecDeletes returns pending vector-delete retries for kbID that are
// not currently shaded black, keeping black-shaded entries in the pending set
// so a concurrent writer that fails after MarkChunk cannot permanently leak
// the vector.
func (g *ChunkGarbageCollectorImpl) takePendingVecDeletes(kbID string, blackChunks *chunkMarkSet) ([]string, error) {
	g.pendingMu.Lock()
	defer g.pendingMu.Unlock()
	set := g.pendingVecDeletes[kbID]
	if len(set) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(set))
	for cid := range set {
		alive, err := blackChunks.Contains(gcbarrier.ParseChunkKey(cid))
		if err != nil {
			return nil, err
		}
		if alive {
			continue
		}
		out = append(out, cid)
	}
	for _, cid := range out {
		delete(set, cid)
	}
	if len(set) == 0 {
		delete(g.pendingVecDeletes, kbID)
	}
	sort.Strings(out)
	return out, nil
}
