// The index side of the storage layer (§5): making a version's index
// serviceable on this node, and reconciling what the control layer believes with
// what is actually on disk.
//
// The reconcile is the authority for "built and durable" — a persisted index
// file, not a callback that may never have been delivered (see
// ReconcileIndexes for the four cases it derives).

package plane

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"go.uber.org/zap"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/owner"
	"stratum/internal/storage"
	stratinternalsync "stratum/internal/sync"
	"stratum/internal/types"
)

// EnsureData brings (kbID, versionID)'s replicated data onto this node without
// triggering an index build or fetching an index artifact. Background catch-up
// uses this so lagging replicas converge data only and do not break memory k=1.
func (d *LocalDataPlane) EnsureData(ctx context.Context, kbID string, versionID int64) error {
	return d.ensureData(ctx, kbID, versionID, "EnsureData")
}

// EnsureIndex brings (kbID, versionID) to the state THIS NODE is meant to hold
// it in: always the data, and the index if this node was asked for it.
//
// Callers are therefore of two kinds, and the difference matters:
//
//   - Background catch-up (lag catch-up): calls EnsureData so non-owners stop
//     at the data and never trigger duplicate HNSW builds.
//   - A caller that needs to ANSWER FROM THIS NODE NOW (service/query.go):
//     calls EnsureIndex to pull data if needed, then fetch/build the index.
//
// Idempotent, so re-running it after a crash is safe.
func (d *LocalDataPlane) EnsureIndex(ctx context.Context, kbID string, versionID int64) error {
	if err := d.ensureData(ctx, kbID, versionID, "EnsureIndex"); err != nil {
		return err
	}
	boundCtx, err := d.bindPlacement(ctx, kbID)
	if err != nil {
		return err
	}
	return d.ensureOwnIndex(boundCtx, kbID, versionID)
}

func (d *LocalDataPlane) ensureData(ctx context.Context, kbID string, versionID int64, op string) error {
	var bindErr error
	ctx, bindErr = d.bindPlacement(ctx, kbID)
	if bindErr != nil {
		return bindErr
	}
	if d.puller == nil {
		// Nowhere to fetch from: this node has no storage-layer connection to a peer
		// (a control node, or a plane assembled without one). Failing loudly beats
		// dereferencing a nil puller, and it is also the truth the caller needs — this
		// node cannot bring the version here.
		return fmt.Errorf("plane: %s(%s, %d): this node has no puller", op, kbID, versionID)
	}
	if d.skipIfDeleted(ctx, kbID, versionID, op) {
		return nil
	}
	if d.localVersionOf(kbID) >= versionID {
		return nil
	}
	addr, ok, err := d.resolveSource(ctx, kbID, versionID)
	if err != nil {
		return fmt.Errorf("plane: %s(%s, %d): resolve data source: %w", op, kbID, versionID, err)
	}
	if !ok {
		return fmt.Errorf("%w: %s(%s, %d): no data source known yet "+
			"(no replica has announced this version, and no leader is a usable data source in this topology)",
			stratumerrors.ErrIndexNotReady, op, kbID, versionID)
	}

	if err := d.backfillTo(ctx, addr, kbID, versionID); err != nil {
		return err
	}

	pullIdleTimeout := d.effectivePullIdleTimeout()
	pullMaxDuration := d.effectivePullMaxDuration()
	start := time.Now()
	lastProgress := start
	attempts := 0
	var lastErr error
	backoff := 200 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("plane: %s(%s, %d): pull cancelled after %s (attempts=%d, local cursor=%d): %w",
				op, kbID, versionID, time.Since(start).Round(time.Millisecond), attempts,
				d.localVersionOf(kbID), err)
		}
		if d.localVersionOf(kbID) >= versionID {
			d.watchForDurability(ctx, kbID, versionID)
			return nil
		}
		if fresh, freshOK, freshErr := d.resolveSource(ctx, kbID, versionID); freshErr != nil {
			d.logger.Warn("plane: resolve data source failed, will retry",
				zap.String("kb_id", kbID), zap.Int64("version_id", versionID), zap.Error(freshErr))
		} else if freshOK && fresh != addr {
			addr = fresh
		}
		attempts++
		err := d.puller.PullVersionData(ctx, addr, kbID, versionID)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return fmt.Errorf("plane: %s(%s, %d): pull cancelled after %s (attempts=%d, local cursor=%d): %w",
					op, kbID, versionID, time.Since(start).Round(time.Millisecond), attempts,
					d.localVersionOf(kbID), ctxErr)
			}
			lastErr = err
			d.logger.Warn("plane: data pull failed, will retry",
				zap.String("kb_id", kbID), zap.Int64("version_id", versionID),
				zap.Int("attempt", attempts),
				zap.Duration("no_progress_for", time.Since(lastProgress)),
				zap.Error(err))
		} else {
			lastProgress = time.Now()
			lastErr = nil
			if d.verify(ctx, kbID, versionID) {
				d.dataLanded(kbID, versionID)
				d.watchForDurability(ctx, kbID, versionID)
				return nil
			}
			if empty, emptyErr := d.versionHasNoDocuments(ctx, kbID, versionID); emptyErr == nil && empty {
				d.dataLanded(kbID, versionID)
				d.watchForDurability(ctx, kbID, versionID)
				return nil
			}
		}
		if idle := time.Since(lastProgress); idle > pullIdleTimeout {
			return fmt.Errorf(
				"plane: %s(%s, %d): version data did not converge — %s without progress "+
					"(attempts=%d, local cursor=%d, target=%d, elapsed=%s, last error=%v)",
				op, kbID, versionID, idle.Round(time.Second), attempts,
				d.localVersionOf(kbID), versionID, time.Since(start).Round(time.Second), lastErr)
		}
		if elapsed := time.Since(start); elapsed > pullMaxDuration {
			return fmt.Errorf(
				"plane: %s(%s, %d): version data did not converge within %s "+
					"(attempts=%d, local cursor=%d, target=%d, last error=%v)",
				op, kbID, versionID, pullMaxDuration, attempts,
				d.localVersionOf(kbID), versionID, lastErr)
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return fmt.Errorf("plane: %s(%s, %d): pull cancelled after %s (attempts=%d, local cursor=%d): %w",
				op, kbID, versionID, time.Since(start).Round(time.Millisecond), attempts,
				d.localVersionOf(kbID), ctx.Err())
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

// versionHasNoDocuments reports whether this node holds no documents for the
// version — so the empty set IS the version's content.
//
// Why it needs saying out loud: §7.5's pull loop waits for the writer's
// document-set digest to match, and a version created with no changes never gets
// one (there is no document set to hash). Left alone, the loop spins out its
// whole timeout while the node's contiguous cursor stays below a version it in
// fact holds. A freshly created knowledge base is exactly that state, and the
// station's freshness check (§9.3(2)) reads the cursor — so its first query was
// refused with "local history reaches version 0" depending on whether the route
// table had refreshed yet.
//
// Conservative by construction: with no digest source it answers "no", so a gap
// here degrades to the previous behaviour (wait, then fail) instead of advancing
// the cursor on evidence it does not have. Callers must have a successful pull
// behind them before trusting the answer.
func (d *LocalDataPlane) versionHasNoDocuments(ctx context.Context, kbID string, versionID int64) (bool, error) {
	if d.digest == nil {
		return false, nil
	}
	got, err := d.digest.DigestOf(ctx, kbID, versionID)
	if err != nil {
		return false, err
	}
	return got == stratinternalsync.ComputeDocIDSetHash(nil), nil
}

// ensureOwnIndex makes this node able to serve versionID: it takes an existing
// artifact from a peer if one has it, and builds the index itself if none does.
//
// This is the whole of a storage node's rule, and it needs no knowledge of who
// owns what. WHO builds is decided in the station (§8.4 owner sets,
// internal/router): queries are routed to a version's owners, so a node that is
// never asked never builds anything. What happens here is the other half — a node
// that HAS been asked becomes able to answer.
//
// ORDER MATTERS, and it is the reason this is called only once the data has
// landed. Asking for the artifact is cheap and is tried first, but an artifact
// existing somewhere says nothing about THIS node's data: a replica can hold a
// peer's index and none of the version's records. Taking the index and returning
// early on that basis left the version's data unfetched — measured on the 3+3
// cluster, a catch-up logged "caught up with the chain tail" while the node's
// cursor stayed 55 versions behind, which is exactly the misleading-success trap
// the resolve() comment above describes.
func (d *LocalDataPlane) ensureOwnIndex(ctx context.Context, kbID string, versionID int64) error {
	if d.indexMgr == nil {
		return nil
	}
	// The artifact on THIS node's disk is the cheaper and more authoritative answer,
	// so it is asked FIRST (H9 of docs/参考/code-review-2026-10-18.md). The order used to
	// be the other way round, which meant a version that already had a READY artifact
	// here still asked every replica for a copy on every EnsureIndex — every catch-up
	// round, every query — and installed the first one that answered, re-downloading
	// tens of megabytes and rewriting the file each time. IndexExists is what makes
	// that unnecessary; it just has to run before the question goes out.
	//
	// It deliberately does not call TriggerBuild unconditionally: a build for a
	// version whose artifact is already on disk is a FULL REBUILD — triggerBuild
	// de-duplicates in-flight builds, not finished ones — so every catch-up round
	// would rebuild.
	exists, err := d.indexMgr.IndexExists(ctx, kbID, versionID)
	if err != nil {
		// Unknown is not "absent": building on an unanswered question risks a
		// redundant rebuild, so the failure is reported and the caller retries.
		return fmt.Errorf("plane: ensureOwnIndex(%s, %d): check for an existing artifact: %w", kbID, versionID, err)
	}
	if exists {
		return nil
	}
	// Nothing here: somebody else's artifact costs a round trip to install, against
	// minutes to build.
	if installed, err := d.FetchIndexFromPeers(ctx, kbID, versionID); err == nil && installed {
		return nil
	}
	if err := d.indexMgr.TriggerBuild(ctx, kbID, versionID); err != nil {
		return fmt.Errorf("plane: ensureOwnIndex(%s, %d): schedule the build: %w", kbID, versionID, err)
	}
	return nil
}

// holdsVersionLocally reports whether this node holds the version's data —
// judged only by facts about this node and the version's own metadata — and
// says why, so the startup log shows an operator which version broke the chain.
//
// Deprecated: this is the FALLBACK, reached only for a knowledge base that has
// no persisted cursor record — an older WAL, or one this node has not advanced
// since the record type existed (docs/已实施/cursor-persistence-plan.md §3.5). Every
// knowledge base with a record is answered by that record instead, which is the
// only evidence here that is not a cache: both branches below bottom out in an
// index artifact, which the retention policy is free to delete.
//
// The order matters, and the artifact is consulted first: of the three facts it
// is the only one backed by a completed build, so no inference is involved. The
// two document-set facts follow, because a version with no document set has no
// artifact either — the index manager answers "version has no chunks; nothing to
// build" for it — and a disk-only order would report a gap where there is none
// and stop the recovery at the very first version of the knowledge base.
//
// An absent artifact is NOT evidence of absence for a version that HAS a
// document set: §8.6(b) builds lazily, so such a version may legitimately have
// no local artifact while its records sit in the stores. That case is reported
// as "not held" — conservative on purpose, since claiming a version whose
// records did not land would make this node serve an incomplete result instead
// of refusing. The cost is a cursor that stays low (and a replica the station
// keeps off) rather than a wrong answer.
func (d *LocalDataPlane) holdsVersionLocally(ctx context.Context, kbID string, v types.VersionMeta) (string, bool) {
	if d.hasLocalArtifact(ctx, kbID, v.VersionID) {
		return "local artifact", true
	}
	if v.DocIDSetHash == emptyDocIDSetHash {
		// The empty set IS this version's content: there is nothing on disk to look for
		// and nothing to fetch from anyone. This is what keeps an empty knowledge base
		// servable, and it is the ONLY thing that may claim a version this node holds no
		// artifact for.
		//
		// It used to be a second branch as well — "durable DATA with no committed
		// digest" — and that branch is gone because it could not tell two states apart.
		// A version carrying real documents whose digest was never committed has
		// exactly that pair, since a cursor promotion (§7.9) settles the data side
		// without a digest. Reading it as "I hold this" is what let a replica that had
		// missed ONE version report the whole chain as its cursor and then skip the fetch
		// it needed (measured: cursor recovery returned v6 for a node holding only v5, so
		// EnsureIndex concluded there was nothing to do — and the node stayed without
		// the data while claiming to have it).
		//
		// The control layer now records the empty set's digest when it creates a version
		// with no document changes, so "no documents" travels as a value instead of
		// being inferred — see types.EmptyDocIDSetHash and the doc_id_set_hash field.
		return "empty document set", true
	}
	return "no local artifact", false
}

// hasLocalArtifact reports whether this node holds the version's artifact on
// disk. A missing index store means "no".
//
// Deprecated: only the holdsVersionLocally fallback calls this. An artifact is a
// cache, not a source of truth about what this node holds — the persisted cursor
// record is (docs/已实施/cursor-persistence-plan.md §4.1).
func (d *LocalDataPlane) hasLocalArtifact(ctx context.Context, kbID string, versionID int64) bool {
	if d.indexMgr == nil {
		return false
	}
	exists, err := d.indexMgr.IndexExists(ctx, kbID, versionID)
	if err != nil {
		d.logger.Warn("plane: cursor recovery: IndexExists failed",
			zap.String("kb_id", kbID), zap.Int64("version_id", versionID), zap.Error(err))
		return false
	}
	return exists
}

// ReconcileIndexes is the storage layer's half of the startup reconcile — the
// "block report" of docs/已实施/control-data-separation-design.md §5.3. It walks the
// versions the control layer knows about, compares them against the indexes
// actually present on this node's disk, (re)schedules builds for the ones
// missing inside the retention window, and returns the versions whose index is
// durable. The caller hands that set to ControlPlane.ReportEpoch, which is
// what promotes a lost READY proposal.
//
// Storage-layer policy (the retention window, rebuild-on-demand) stays in
// here; every control-layer state change stays on the other side of the
// contract.
func (d *LocalDataPlane) ReconcileIndexes(ctx context.Context, meta MetadataLister, retentionCount int) ([]VersionRef, error) {
	kbs, err := meta.ListKnowledgeBases(ctx)
	if err != nil {
		return nil, fmt.Errorf("plane: ReconcileIndexes: list knowledge bases: %w", err)
	}

	var durable []VersionRef
	for _, kb := range kbs {
		owned, ownErr := d.OwnsKnowledgeBase(ctx, kb.KBID)
		if ownErr != nil || !owned {
			continue
		}
		versions, err := meta.ListVersions(ctx, kb.KBID)
		if err != nil {
			d.logger.Warn("plane: reconcile: ListVersions failed",
				zap.String("kb_id", kb.KBID), zap.Error(err))
			continue
		}

		// Which versions actually have an artifact on disk? The retention window is
		// defined over on-disk artifacts — EnforceDiskRetention counts files —
		// while the control layer's version set also holds plenty that never
		// produced one here (PENDING, FAILED, versions built elsewhere). Deriving
		// the window from the version set instead would call versions
		// "retention-dropped" that the policy never even saw.
		present := make(map[int64]bool, len(versions))
		unknown := make(map[int64]bool)
		var onDisk []int64
		for _, v := range versions {
			// A version under deletion is not a candidate for anything here: the deletion
			// flow owns its bytes right now (usually having dropped the artifact already),
			// so counting it as durable would report READY for a version that is about to
			// stop existing, and scheduling a build below would race the reclaim for the
			// same files. The metadata is what names the work, so leaving it out costs
			// nothing: the deletion removes the metadata.
			//
			// Skipping it is only safe because the version is unqueryable while Deleting
			// (visibility is the control layer's judgement), so no reader is waiting on an
			// artifact this reconcile declined to build.
			if v.Deleting {
				continue
			}
			// FAILED is retryable — RebuildIndex may trigger another attempt — but
			// FAILED_PERMANENT is the control layer's terminal verdict (§10.1):
			// nothing re-triggers it, and its data may already have been reclaimed
			// (§10.6). Rebuilding here would contradict the recorded verdict and,
			// with the data gone, fail on every sweep.
			//
			// The DATA side's verdict counts too: data that will never arrive
			// cannot produce an index, so scheduling a build for it would fail on
			// every sweep for the same reason (§10.1b).
			if v.IndexStatus.IsFailed() ||
				v.DataStatus == types.DataStatusFailedPermanent {
				continue
			}
			exists, err := d.indexMgr.IndexExists(ctx, kb.KBID, v.VersionID)
			if err != nil {
				d.logger.Warn("plane: reconcile: IndexExists failed",
					zap.String("kb_id", kb.KBID), zap.Int64("version_id", v.VersionID), zap.Error(err))
				unknown[v.VersionID] = true
				continue
			}
			if exists {
				present[v.VersionID] = true
				onDisk = append(onDisk, v.VersionID)
			}
		}

		// retentionCutoff is the smallest version ID the on-disk retention policy
		// would keep. Below it, an absent artifact was dropped by the policy rather
		// than lost — the very set EnforceDiskRetention works with.
		retentionCutoff := retentionCutoffOf(onDisk, retentionCount)

		for _, v := range versions {
			// Same skip as the presence scan above: a version under deletion is not a
			// rebuild candidate, and its metadata (which the deletion removes) is what names
			// the work. Without this, a restart during a deletion gives the version a fresh
			// build that competes with the reclaim for the same artifact.
			if v.Deleting {
				continue
			}
			if v.IndexStatus.IsFailed() ||
				v.DataStatus == types.DataStatusFailedPermanent {
				continue
			}
			if unknown[v.VersionID] {
				// IndexExists failed for this version; anything said about it
				// would be a guess.
				continue
			}
			switch {
			case present[v.VersionID]:
				// The index is on disk: the version is durable, and the
				// control layer promotes a lost READY proposal from this
				// report.
				durable = append(durable, VersionRef{KBID: kb.KBID, VersionID: v.VersionID})
			case retentionCount > 0 && v.VersionID < retentionCutoff:
				// Intentionally dropped by the disk retention policy
				// (PENDING or READY, outside the newest retentionCount
				// versions): leave it absent and rebuild on demand.
				d.logger.Info("plane: reconcile: skipping rebuild of retention-dropped index",
					zap.String("kb_id", kb.KBID), zap.Int64("version_id", v.VersionID))
			case v.IndexStatus == types.IndexStatusPending || v.VersionID == kb.ActiveVersionID:
				// Worth a head start, and only these two:
				//
				//   PENDING — the writer is waiting for this very build; without it
				//   the write stalls instead of merely being slower.
				//
				//   the active version — every query for this knowledge base lands on
				//   it, so its build is needed immediately.
				//
				// TriggerBuild is idempotent, and the build re-persists and
				// re-reports the status.
				d.logger.Info("plane: reconcile: (re)building missing index",
					zap.String("kb_id", kb.KBID), zap.Int64("version_id", v.VersionID),
					zap.String("status", v.IndexStatus.String()))
				if err := d.indexMgr.TriggerBuildBackfill(ctx, kb.KBID, v.VersionID); err != nil {
					d.logger.Warn("plane: reconcile: TriggerBuildBackfill failed",
						zap.String("kb_id", kb.KBID), zap.Int64("version_id", v.VersionID), zap.Error(err))
				}
			default:
				// READY, artifact missing, inside the window, and NOT the active
				// version: leave it absent.
				//
				// The retention branch above gives the same answer for the same
				// reason — EnsureIndex builds on demand, so an absent artifact costs a
				// slow first query and nothing else. Rebuilding it here instead is how
				// a restart over a populated volume turns into a rebuild storm: one
				// eager build per historical version, every one of them competing with
				// the writes that actually need the CPU, disk and vecstore. Measured: a
				// fresh write waited 601s for READY while 41 historical artifacts were
				// rebuilt ahead of it.
				d.logger.Info("plane: reconcile: leaving a non-active missing index absent",
					zap.String("kb_id", kb.KBID), zap.Int64("version_id", v.VersionID),
					zap.String("status", v.IndexStatus.String()))
			}
		}
	}
	return durable, nil
}

// retentionCutoffOf returns the oldest version ID the on-disk retention policy
// would keep, given the version IDs whose artifacts are actually on disk: the
// smallest of the newest retentionCount. It returns -1 when the policy is off or
// when nothing would be dropped, which reads as "no absence can be explained by
// retention".
//
// It counts files, not versions, deliberately: EnforceDiskRetention works on the
// `.index` files it finds, so a version that never produced one here is not part
// of its window either.
func retentionCutoffOf(onDisk []int64, retentionCount int) int64 {
	if retentionCount <= 0 || len(onDisk) <= retentionCount {
		return -1
	}
	ids := append([]int64(nil), onDisk...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids[len(ids)-retentionCount]
}

// FetchIndexFromPeers asks the other replicas whether any of them holds
// versionID's artifact, and installs the first one that answers.
//
// Under §8.4 owner sharding a version's index lives on ONE node, so every other
// replica that needs it has to get it from there — and asking is the only way,
// because distribution is pull-only (the push half was removed; see
// sync.IndexFetcher for why a fire-and-forget ship was the wrong mechanism).
// This is the ask.
//
// Returns installed=false (with a nil error) when nothing needed doing or nobody
// had it — "no peer holds this" is an ordinary answer, not a failure, and the
// caller falls through to building. Errors are reserved for transport trouble
// worth a log line, and even then the caller may still build.
func (d *LocalDataPlane) FetchIndexFromPeers(ctx context.Context, kbID string, versionID int64) (bool, error) {
	var bindErr error
	ctx, bindErr = d.bindPlacement(ctx, kbID)
	if bindErr != nil {
		return false, bindErr
	}
	if d.indexFetcher == nil || d.indexInstaller == nil || !d.hasReplicaResolver() {
		return false, nil // nothing to fetch with, or nobody to fetch from
	}

	// One fetch per version at a time, shared with everyone who asks meanwhile (H9 of
	// docs/参考/code-review-2026-10-18.md). Without this, N concurrent asks produced N
	// downloads of the same artifact and N serialised rewrites of the same file.
	key := fetchInflightKey{kbID: kbID, versionID: versionID}
	d.indexFetchMu.Lock()
	if call, ok := d.indexFetchInflight[key]; ok {
		d.indexFetchMu.Unlock()
		select {
		case <-call.done:
			return call.installed, call.err
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	if d.indexFetchInflight == nil {
		d.indexFetchInflight = make(map[fetchInflightKey]*indexFetchCall)
	}
	call := &indexFetchCall{done: make(chan struct{})}
	d.indexFetchInflight[key] = call
	d.indexFetchMu.Unlock()

	call.installed, call.err = d.fetchIndexFromPeers(ctx, kbID, versionID)

	d.indexFetchMu.Lock()
	delete(d.indexFetchInflight, key)
	d.indexFetchMu.Unlock()
	close(call.done)
	return call.installed, call.err
}

// fetchIndexFromPeers is the unshared body of FetchIndexFromPeers.
func (d *LocalDataPlane) fetchIndexFromPeers(ctx context.Context, kbID string, versionID int64) (bool, error) {
	peers, err := d.replicaPeers(ctx, kbID)
	if err != nil {
		return false, fmt.Errorf("plane: FetchIndexFromPeers: resolve replicas: %w", err)
	}

	var lastErr error
	for _, peer := range peers {
		if peer == "" {
			continue
		}
		fetchCtx, cancel := context.WithTimeout(ctx, d.effectivePullIdleTimeout())
		indexData, sidecarData, fetchErr := d.indexFetcher.FetchIndex(fetchCtx, peer, kbID, versionID)
		cancel()
		if fetchErr != nil {
			if errors.Is(fetchErr, stratinternalsync.ErrIndexNotExported) {
				// This peer does not have it. Ordinary; try the next.
				continue
			}
			lastErr = fetchErr
			d.logger.Warn("plane: fetching an index artifact from a peer failed",
				zap.String("kb_id", kbID), zap.Int64("version_id", versionID),
				zap.String("peer", peer), zap.Error(fetchErr))
			continue
		}
		if err := d.indexInstaller.InstallIndex(ctx, kbID, versionID, indexData, sidecarData); err != nil {
			lastErr = err
			d.logger.Warn("plane: installing a fetched index artifact failed",
				zap.String("kb_id", kbID), zap.Int64("version_id", versionID),
				zap.String("peer", peer), zap.Error(err))
			continue
		}
		d.logger.Info("plane: fetched an index artifact from a peer instead of building",
			zap.String("kb_id", kbID), zap.Int64("version_id", versionID), zap.String("peer", peer))
		return true, nil
	}
	return false, lastErr
}

// SyncActiveArtifactToDisk ensures the rank-1 backup owner of kbID's active
// version holds its .index artifact on local disk without loading it into L0
// memory (disk k=2 / memory k=1). Rank-2+ replicas normally skip pulling and it
// never triggers a local index build; when a Top-2 peer has remained unreachable
// past ActiveStandbyFailoverGrace, a promoted rank-2 backfills the active
// .index to disk and automatically garbage-collects it once both static Top-2
// owners have recovered and caught up past ActiveStandbyRecoveryGCGrace.
func (d *LocalDataPlane) SyncActiveArtifactToDisk(ctx context.Context, kbID string) error {
	if d.indexMgr == nil || d.indexFetcher == nil || d.indexInstaller == nil || d.activeMeta == nil {
		return nil
	}
	boundCtx, bindErr := d.bindPlacement(ctx, kbID)
	if bindErr != nil {
		return nil
	}
	snap, ok := storage.Bound(boundCtx, kbID)
	if !ok {
		return nil
	}
	addrs := snap.Addresses(0)
	if len(addrs) < 2 {
		return nil
	}
	selfAddr := d.selfDataSyncAddr
	for _, n := range snap.Nodes {
		if n.ID == d.nodeID && n.Addr != "" {
			selfAddr = n.Addr
			break
		}
	}
	if selfAddr == "" {
		return nil
	}

	kb, err := d.activeMeta.GetKB(boundCtx, kbID)
	if err != nil || kb.ActiveVersionID <= 0 {
		return nil
	}
	activeID := kb.ActiveVersionID
	if d.localVersionOf(kbID) < activeID {
		return nil
	}

	ranked := owner.Owners(kbID, activeID, addrs, len(addrs))
	selfRank := -1
	for i, a := range ranked {
		if a == selfAddr {
			selfRank = i
			break
		}
	}
	if selfRank < 0 {
		return nil
	}

	isResident := false
	if rc, ok := d.indexMgr.(interface{ Resident(string, int64) bool }); ok && rc.Resident(kbID, activeID) {
		isResident = true
	}

	if selfRank < 2 {
		if isResident {
			return nil
		}
		exists, err := d.indexMgr.IndexExists(boundCtx, kbID, activeID)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
		v, err := d.activeMeta.GetVersion(boundCtx, kbID, activeID)
		if err != nil || v.Deleting || v.IndexStatus != types.IndexStatusReady {
			return nil
		}
		_, err = d.FetchIndexFromPeers(boundCtx, kbID, activeID)
		return err
	}

	// Static rank-2+: requires peer liveness/cursor probing.
	if d.cursorQuerier == nil {
		return nil
	}
	top2 := ranked[:2]
	peerOK := make(map[string]bool, 2)
	peerCursor := make(map[string]int64, 2)
	for _, p := range top2 {
		peerCtx, cancel := context.WithTimeout(boundCtx, d.peerCursorTimeoutOrDefault())
		cursor, probeErr := d.cursorQuerier.LocalVersionOf(peerCtx, p, kbID)
		cancel()
		if probeErr == nil {
			peerOK[p] = true
			peerCursor[p] = cursor
		}
	}

	now := d.now()
	d.standbyMu.Lock()
	for _, p := range top2 {
		if peerOK[p] {
			delete(d.peerUnhealthySince, p)
		} else if d.peerUnhealthySince[p].IsZero() {
			d.peerUnhealthySince[p] = now
		}
	}
	effectiveAddrs := make([]string, 0, len(addrs))
	for _, a := range addrs {
		unhealthyExpired := false
		if !peerOK[a] && (a == top2[0] || a == top2[1]) && d.standbyFailoverGrace >= 0 {
			since := d.peerUnhealthySince[a]
			if !since.IsZero() && now.Sub(since) >= d.standbyFailoverGrace {
				unhealthyExpired = true
			}
		}
		if !unhealthyExpired {
			effectiveAddrs = append(effectiveAddrs, a)
		}
	}
	d.standbyMu.Unlock()

	effectiveTop2 := owner.Owners(kbID, activeID, effectiveAddrs, 2)
	promoted := false
	for _, a := range effectiveTop2 {
		if a == selfAddr {
			promoted = true
			break
		}
	}

	if promoted {
		d.standbyMu.Lock()
		delete(d.top2HealthySince, kbID)
		d.standbyMu.Unlock()

		if isResident {
			return nil
		}
		exists, err := d.indexMgr.IndexExists(boundCtx, kbID, activeID)
		if err != nil || exists {
			return err
		}
		v, err := d.activeMeta.GetVersion(boundCtx, kbID, activeID)
		if err != nil || v.Deleting || v.IndexStatus != types.IndexStatusReady {
			return nil
		}
		installed, err := d.FetchIndexFromPeers(boundCtx, kbID, activeID)
		if err == nil && installed {
			d.logger.Info("plane: rank-2 standby backfilled active index artifact to disk",
				zap.String("kb_id", kbID), zap.Int64("version_id", activeID))
		}
		return err
	}

	// Recovery auto-GC for temporary rank-2 disk copy.
	if d.standbyRecoveryGCGrace < 0 || isResident {
		return nil
	}
	exists, err := d.indexMgr.IndexExists(boundCtx, kbID, activeID)
	if err != nil || !exists {
		d.standbyMu.Lock()
		delete(d.top2HealthySince, kbID)
		d.standbyMu.Unlock()
		return err
	}
	bothRecovered := peerOK[top2[0]] && peerCursor[top2[0]] >= activeID &&
		peerOK[top2[1]] && peerCursor[top2[1]] >= activeID

	var readyToGC bool
	d.standbyMu.Lock()
	if !bothRecovered {
		delete(d.top2HealthySince, kbID)
		d.standbyMu.Unlock()
		return nil
	}
	since := d.top2HealthySince[kbID]
	if since.IsZero() {
		d.top2HealthySince[kbID] = now
		since = now
	}
	readyToGC = now.Sub(since) >= d.standbyRecoveryGCGrace
	d.standbyMu.Unlock()

	if !readyToGC {
		return nil
	}
	if remover, ok := d.indexMgr.(interface {
		RemoveDiskArtifact(context.Context, string, int64) (bool, error)
	}); ok {
		removed, err := remover.RemoveDiskArtifact(boundCtx, kbID, activeID)
		if err != nil {
			return err
		}
		d.standbyMu.Lock()
		delete(d.top2HealthySince, kbID)
		d.standbyMu.Unlock()
		if removed {
			d.logger.Info("plane: rank-2 garbage-collected standby active index artifact after Top-2 recovery",
				zap.String("kb_id", kbID), zap.Int64("version_id", activeID))
		}
	}
	return nil
}

func (d *LocalDataPlane) peerCursorTimeoutOrDefault() time.Duration {
	if d.peerCursorTimeout > 0 {
		return d.peerCursorTimeout
	}
	return peerCursorTimeout
}
