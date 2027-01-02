package index

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"go.uber.org/zap"

	vecstorepb "stratum/api/proto/vecstore"
	stratumerrors "stratum/internal/errors"
)

// §8.6(d) phase 2: collect the dead vectors out of a sealed flat or IVF artifact.
//
// The rolling rule the whole design rests on lives here: before this node takes a
// version out of service, it asks the CONTROL LAYER how many other replicas are
// serving it — not itself, not the station, not a guess. The control layer is the
// authority on index readiness (§1.2), so its answer is state rather than
// opinion; the station's health view is a lagging soft signal and using it for a
// hard precondition is exactly the mistake §8.6(d) rules out.

// ReplicaCounter answers "how many OTHER replicas are currently serving this
// version's index".
//
// An interface, injected, rather than a call into the control layer, because this
// package must keep the storage layer's seams narrow: it talks to the control
// layer through interfaces the assembly wires, and this is one of them.
type ReplicaCounter interface {
	IndexReadyReplicaCount(ctx context.Context, kbID string, versionID int64, except int64) (int, error)
}

// WithCompactorReplicaCounter wires the serving-replica lookup and this node's identity.
//
// nodeID matters because the question is "how many OTHERS are serving": a node
// about to step out must not count itself among the servers still up. A nil
// counter or a zero nodeID leaves collection off.
func WithCompactorReplicaCounter(counter ReplicaCounter, nodeID int64) IndexManagerOption {
	return func(im *IndexManagerImpl) {
		im.replicaCounter = counter
		if nodeID != 0 {
			im.cfg.NodeID = nodeID
		}
	}
}

// inMaintenance reports whether this node has the version out of service for
// collection.
func (im *IndexManagerImpl) inMaintenance(key indexKey) bool {
	im.mu.Lock()
	defer im.mu.Unlock()
	return im.maintenance[key]
}

// setMaintenance marks a version as in service or out of it.
func (im *IndexManagerImpl) setMaintenance(key indexKey, active bool) bool {
	im.mu.Lock()
	defer im.mu.Unlock()
	if active {
		if im.maintenance[key] || im.loading[key] || im.pausedKB[key.kbID] || im.deletedKBs[key.kbID] || im.deletedVersions[key] {
			return false
		}
		im.maintenance[key] = true
		return true
	}
	delete(im.maintenance, key)
	return true
}

// compactCandidates turns scan candidates into collections, one at a time, each
// gated on the control layer's answer about remaining service capacity.
func (im *IndexManagerImpl) compactCandidates(ctx context.Context, candidates []compactCandidate) {
	guarded, release, guardErr := im.serviceLease.Load().Enter(ctx)
	if guardErr != nil {
		return
	}
	defer release()
	ctx = guarded

	if !im.cfg.CompactEnabled || len(candidates) == 0 {
		return
	}
	im.mu.Lock()
	counter := im.replicaCounter
	im.mu.Unlock()
	if counter == nil || im.cfg.NodeID == 0 {
		return
	}
	minimum := im.cfg.IndexServingReplicaMin
	if minimum <= 0 {
		minimum = DefaultIndexServingReplicaMin
	}

	for _, c := range candidates {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Asked BEFORE anything is taken out of service, and asked of the control
		// layer: a wrong answer here costs reads, not just work.
		others, err := counter.IndexReadyReplicaCount(ctx, c.KBID, c.VersionID, im.cfg.NodeID)
		if err != nil {
			im.logger.Warn("index: gc: could not ask how many replicas serve the version; leaving it alone",
				zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID), zap.Error(err))
			continue
		}
		if others < minimum {
			// §8.6(d) names the shape this can become: if every replica is needed,
			// collection can never start and the artifact keeps its dead weight
			// forever. That must not pass silently, so it is reported here — the
			// log line is the observable half until the system-status report
			// (phase 4 of the design) lands.
			im.logger.Info("index: gc: skipping collection — too few replicas would remain serving",
				zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID),
				zap.Int("others_serving", others), zap.Int("minimum_required", minimum))
			// Recorded, not just logged (§8.6(d)): if every replica is needed, this
			// condition never clears on its own, and "the dead weight is permanent
			// because the deployment has no slack" is something an operator has to
			// be able to see — see BlockedCompactions → GetSystemStatus.
			im.noteCompactBlocked(indexKey{c.KBID, c.VersionID}, c.DeadShare, others, minimum)
			continue
		}

		dead, err := im.deadChunksOf(ctx, c.KBID, c.VersionID)
		if err != nil {
			im.logger.Warn("index: gc: could not determine the dead chunks; leaving the version alone",
				zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID), zap.Error(err))
			continue
		}
		if len(dead) == 0 {
			continue
		}

		// Only plain HNSW needs a full rebuild. The on-disk shape also
		// covers artifacts installed from peers.
		removable, shapeKnown := im.removableShape(c.KBID, c.VersionID)
		if !shapeKnown {
			// Neither path can be chosen safely. collectRemovable would refuse and
			// rebuildGraphed would too; saying so here makes the reason visible
			// instead of leaving two identical refusals in the log.
			im.logger.Info("index: gc: skipping — this node does not know the version's index shape",
				zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID))
			continue
		}
		if !removable && c.DeadShare < im.graphRebuildRatio() {
			continue
		}

		releaseBudget, budgetErr := im.cfg.MaintenanceBudget.Acquire(ctx)
		if budgetErr != nil {
			return
		}
		// Waiting on MaintenanceBudget can span an entire GC cycle, during which
		// peer replicas may have entered maintenance. Re-check serviceable replica
		// count while holding the budget slot before taking this replica offline.
		if im.cfg.MaintenanceBudget != nil {
			othersAfter, recheckErr := counter.IndexReadyReplicaCount(ctx, c.KBID, c.VersionID, im.cfg.NodeID)
			if recheckErr != nil {
				releaseBudget()
				im.logger.Warn("index: gc: could not re-check replica count after budget acquire; leaving it alone",
					zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID), zap.Error(recheckErr))
				continue
			}
			if othersAfter < minimum {
				releaseBudget()
				im.logger.Info("index: gc: skipping collection after budget acquire — too few replicas would remain serving",
					zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID),
					zap.Int("others_serving", othersAfter), zap.Int("minimum_required", minimum))
				im.noteCompactBlocked(indexKey{c.KBID, c.VersionID}, c.DeadShare, othersAfter, minimum)
				continue
			}
		}
		if removable {
			err = im.collectRemovable(ctx, c.KBID, c.VersionID, dead)
		} else {
			err = im.rebuildGraphed(ctx, c.KBID, c.VersionID)
		}
		releaseBudget()
		if err != nil {
			im.logger.Warn("index: gc: collection failed; the artifact is unchanged",
				zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID),
				zap.Bool("removable", removable), zap.Int("dead_chunks", len(dead)), zap.Error(err))
			continue
		}
		im.logger.Info("index: gc: collected dead vectors",
			zap.String("kb_id", c.KBID), zap.Int64("version_id", c.VersionID),
			zap.Bool("removable", removable), zap.Int("dead_chunks", len(dead)),
			zap.Float64("was_dead_share", c.DeadShare))
		// Collected, so whatever blocked this version before no longer describes
		// it. Clearing here (and only here, on success) is what makes the report
		// mean "stuck now" rather than "was stuck once".
		im.clearCompactBlocked(indexKey{c.KBID, c.VersionID})
		im.notifyArtifactRewritten(c.KBID, c.VersionID, ctx)
	}
}

// graphRebuildRatio is the dead-share bar for rebuilding a graphed artifact.
func (im *IndexManagerImpl) graphRebuildRatio() float64 {
	if im.cfg.CompactGraphRebuildRatio > 0 {
		return im.cfg.CompactGraphRebuildRatio
	}
	return DefaultCompactGraphRebuildRatio
}

// rebuildGraphed rebuilds a plain HNSW artifact from the current document set.
//
// A plain HNSW artifact cannot be edited in place: faiss rejects remove_ids on HNSW
// (§8.6c's verification table), so its tombstones are permanent unless the graph is
// built again. The rebuild passes skipReuse=true — reusing the parent's artifact
// would inherit exactly the tombstones this exists to discard.
//
// The rolling rule is the caller's (it already asked the control layer), and the
// safety is the same as the graph-free path: build() writes through Save, which is
// atomic, so a failure leaves the previous artifact untouched. The version is out
// of service on this node for the duration — longer than the graph-free edit,
// which is why the bar for starting is higher.
func (im *IndexManagerImpl) rebuildGraphed(ctx context.Context, kbID string, versionID int64) error {
	key := indexKey{kbID, versionID}

	removable, known := im.removableShape(kbID, versionID)
	if !known {
		return fmt.Errorf("%w: version %d's index shape is unknown on this node",
			stratumerrors.ErrInvalidArgument, versionID)
	}
	if removable {
		return fmt.Errorf("%w: version %d is removable; that artifact is edited in place, not rebuilt",
			stratumerrors.ErrInvalidArgument, versionID)
	}
	if im.vectorIndexClient == nil {
		return errors.New("index: gc: no vecstore client is wired on this node")
	}

	if !im.setMaintenance(key, true) {
		return stratumerrors.ErrIndexMaintenance
	}
	defer im.setMaintenance(key, false)

	size, err := im.build(ctx, kbID, versionID, false, true)
	if err != nil {
		return fmt.Errorf("index: gc: graphed rebuild: %w", err)
	}
	im.accountRewrite(key, size)
	im.dropEvicted([]indexKey{key})
	return nil
}

// compactBlockedState is what this node remembers about a version whose collection is
// stuck behind the service-capacity check.
type compactBlockedState struct {
	deadShare float64
	others    int
	minimum   int
	since     time.Time
}

// CompactPressure is one version whose §8.6(d) collection is blocked: its artifact
// carries more dead weight than the ratio allows, and too few other replicas are
// serving it for this node to step out and collect.
//
// Reported, never acted on. The condition is a configuration problem
// (IndexServingReplicaMin leaves no slack), the data is intact, and the version is
// queryable — the only thing wrong is that the dead weight cannot be reclaimed.
type CompactPressure struct {
	KBID            string
	VersionID       int64
	DeadShare       float64
	OthersServing   int
	MinimumRequired int
	// Since is when this node FIRST saw the version blocked. The age is the point:
	// a version blocked for a minute is a moment, one blocked for a day is a
	// deployment that needs its replica count raised.
	Since time.Time
}

// noteCompactBlocked records that a version's collection is blocked.
//
// The first sighting is kept as `since`: refreshing it on every pass would make a
// long-standing problem look perpetually new, which is the opposite of what this
// signal is for.
func (im *IndexManagerImpl) noteCompactBlocked(key indexKey, deadShare float64, others, minimum int) {
	im.mu.Lock()
	defer im.mu.Unlock()
	if existing, ok := im.compactBlocked[key]; ok {
		existing.deadShare = deadShare
		existing.others = others
		existing.minimum = minimum
		return
	}
	im.compactBlocked[key] = &compactBlockedState{
		deadShare: deadShare,
		others:    others,
		minimum:   minimum,
		since:     time.Now(),
	}
}

// clearCompactBlocked forgets a version's blocked state — called when a collection
// actually succeeds, because the condition described by the record has ended.
func (im *IndexManagerImpl) clearCompactBlocked(key indexKey) {
	im.mu.Lock()
	defer im.mu.Unlock()
	delete(im.compactBlocked, key)
}

// BlockedCompactions reports the versions whose §8.6(d) collection is stuck.
//
// Sorted by (kb, version) so repeated status calls produce the same order: an
// alerting surface that reshuffles itself between calls is harder to read than one
// that does not. Nil when nothing is blocked, which is the normal state.
func (im *IndexManagerImpl) BlockedCompactions() []CompactPressure {
	im.mu.Lock()
	defer im.mu.Unlock()
	if len(im.compactBlocked) == 0 {
		return nil
	}
	out := make([]CompactPressure, 0, len(im.compactBlocked))
	for key, state := range im.compactBlocked {
		out = append(out, CompactPressure{
			KBID:            key.kbID,
			VersionID:       key.versionID,
			DeadShare:       state.deadShare,
			OthersServing:   state.others,
			MinimumRequired: state.minimum,
			Since:           state.since,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].KBID != out[j].KBID {
			return out[i].KBID < out[j].KBID
		}
		return out[i].VersionID < out[j].VersionID
	})
	return out
}

// collectRemovable edits a flat or IVF snapshot inside the maintenance window.
// The IVF centroid graph stays intact while inverted lists lose dead labels.
//
// Save publishes two files with separate renames. A crash between them leaves
// a torn pair that discovery rejects by CRC so reconciliation can rebuild it.
// Maintenance keeps local queries out until sealing or rollback finishes.
func (im *IndexManagerImpl) collectRemovable(ctx context.Context, kbID string, versionID int64, dead []string) error {
	key := indexKey{kbID, versionID}

	removable, known := im.removableShape(kbID, versionID)
	if !known || !removable {
		return fmt.Errorf("%w: version %d is not known to be removable on this node, refusing to reopen it",
			stratumerrors.ErrInvalidArgument, versionID)
	}
	// Both checks above are "may I do this", and they come before the reopen: a
	// version whose shape cannot be collected is never disturbed at all.
	if im.vectorIndexClient == nil {
		return errors.New("index: gc: no vecstore client is wired on this node")
	}

	if !im.setMaintenance(key, true) {
		return stratumerrors.ErrIndexMaintenance
	}
	defer im.setMaintenance(key, false)

	kb, err := im.buildMetadata(ctx, kbID)
	if err != nil {
		return err
	}
	metric := snapshotMetric(kb)
	sealed := false
	defer func() {
		if !sealed {
			im.abortRewrite(key, metric)
		}
	}()
	path := im.indexPath(kbID, versionID)
	if _, err := im.vectorIndexClient.LoadForAppend(ctx, &vecstorepb.LoadIndexForAppendRequest{
		KbId: kbID, VersionId: versionID, Path: path, ExpectedMetric: &metric,
	}); err != nil {
		return fmt.Errorf("index: gc: LoadForAppend: %w", err)
	}
	// Reopened, so it is BUILDING now — which is the only state RemoveChunks
	// accepts, and the reason the version had to be taken out of service.
	if _, err := im.removeDeadChunks(ctx, kbID, versionID, dead); err != nil {
		return fmt.Errorf("index: gc: RemoveChunks: %w", err)
	}
	size, err := im.saveToDisk(ctx, kbID, versionID)
	if err != nil {
		return fmt.Errorf("index: gc: Save: %w", err)
	}
	sealed = true
	im.accountRewrite(key, size)
	im.dropEvicted([]indexKey{key})
	return nil
}

// notifyArtifactRewritten tells the assembly that this version's artifact changed
// on disk, so the new bytes can be shipped to the replicas (§8.4).
//
// It reuses the build-completion callbacks on purpose: the assemblies already wire
// those to distributeIndex, and "the artifact is present and different" is the
// same instruction the §8.6a cold reshape gives through the same path. A version's
// state does not change here — it stays READY throughout — only its bytes do,
// which is exactly what distribution cares about.
func (im *IndexManagerImpl) notifyArtifactRewritten(kbID string, versionID int64, parents ...context.Context) {
	ctx := context.Background()
	if len(parents) > 0 {
		ctx = parents[0]
	}
	if im.serviceLease.Load().CheckContext(ctx) != nil {
		return
	}
	im.mu.Lock()
	callbacks := im.callbacksLocked(ctx)
	im.mu.Unlock()

	for _, cb := range callbacks {
		if im.serviceLease.Load().CheckContext(ctx) != nil {
			return
		}
		if cb == nil {
			continue
		}
		if err := cb(kbID, versionID); err != nil {
			im.logger.Warn("index: gc: artifact-changed notification failed; replicas keep the previous artifact",
				zap.String("kb_id", kbID), zap.Int64("version_id", versionID), zap.Error(err))
		}
	}
}

func (im *IndexManagerImpl) accountRewrite(key indexKey, size int64) {
	if size <= 0 {
		return
	}
	im.persistSizeSidecar(key.kbID, key.versionID, size)
	im.mu.Lock()
	defer im.mu.Unlock()
	delete(im.builtGraphFree, key)
	if im.loaded[key] != nil {
		im.loadedBytes += size - im.sizeByKey[key]
		im.sizeByKey[key] = size
	}
}
