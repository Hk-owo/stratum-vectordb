package index

import (
	"context"
	"errors"
	"math"
	"sort"

	"go.uber.org/zap"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/types"
)

const (
	// DefaultDeltaSearchMaxChunks is the upper bound on new chunks (relative to a
	// local materialized ancestor base index) that TrySearch will serve by merging
	// base ANN results with an exact scan of the delta chunks.
	DefaultDeltaSearchMaxChunks = 2000

	// DefaultDeltaSearchMaxDeadRatio is the upper bound on the fraction of base
	// chunks deleted in the target version for Base+Delta serving.
	DefaultDeltaSearchMaxDeadRatio = 0.25

	// DefaultDeltaSearchMaxVersionSpan bounds how many generations back
	// TrySearch walks along the linear version chain to find a base index.
	DefaultDeltaSearchMaxVersionSpan = 32

	// DefaultMaterializeMinDeltaChunks is the delta-chunk threshold at which a
	// Base+Delta-served version triggers an asynchronous checkpoint index build.
	DefaultMaterializeMinDeltaChunks = 500

	// DefaultMaterializeMaxDeadRatio is the deleted-chunk ratio at which a
	// Base+Delta-served version triggers an asynchronous checkpoint index build.
	DefaultMaterializeMaxDeadRatio = 0.15

	// DefaultMaterializeMaxVersionSpan is the version-hop span at which a
	// Base+Delta-served version triggers an asynchronous checkpoint index build.
	DefaultMaterializeMaxVersionSpan = 16

	defaultDeltaCacheCapacity = 256

	// vecstoreMaxSearchTopK matches vecstore/src/grpc_service.cpp's hard top_k
	// ceiling so retry/fallback exhaustion checks never compare against a limit
	// larger than vecstore can actually return.
	vecstoreMaxSearchTopK = 4096
)

type targetDocDigestCtxKey struct{}

// WithTargetDocDigest attaches the authoritative document-set digest for the
// target version to ctx so TargetChunkAlive can reuse verified VersionView
// L0/L1 caches without triggering an uncached full L2 rebuild.
func WithTargetDocDigest(ctx context.Context, digest string) context.Context {
	if digest == "" {
		return ctx
	}
	return context.WithValue(ctx, targetDocDigestCtxKey{}, digest)
}

// TargetDocDigestFromContext extracts the target version's document-set digest
// attached by WithTargetDocDigest, or returns "" if absent.
func TargetDocDigestFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(targetDocDigestCtxKey{}).(string); ok {
		return v
	}
	return ""
}

type deltaCacheKey struct {
	kbID            string
	baseVersionID   int64
	targetVersionID int64
}

type deltaCacheEntry struct {
	// eligible is false when the version pair exceeds Base+Delta serving bounds.
	// In that case deltaChunkIDs is nil so oversized diffs never retain large
	// string slices in memory.
	eligible      bool
	deltaChunkIDs []string
	deadCount     int
	baseTotal     int
	targetTotal   int
}

func (im *IndexManagerImpl) deltaSearchEnabled() bool {
	return im.cfg.DeltaSearchMaxChunks >= 0
}

func (im *IndexManagerImpl) deltaSearchMaxChunks() int {
	if im.cfg.DeltaSearchMaxChunks > 0 {
		return im.cfg.DeltaSearchMaxChunks
	}
	return DefaultDeltaSearchMaxChunks
}

func (im *IndexManagerImpl) deltaSearchMaxDeadRatio() float64 {
	if im.cfg.DeltaSearchMaxDeadRatio > 0 {
		return im.cfg.DeltaSearchMaxDeadRatio
	}
	return DefaultDeltaSearchMaxDeadRatio
}

func (im *IndexManagerImpl) deltaSearchMaxVersionSpan() int {
	if im.cfg.DeltaSearchMaxVersionSpan > 0 {
		return im.cfg.DeltaSearchMaxVersionSpan
	}
	return DefaultDeltaSearchMaxVersionSpan
}

func (im *IndexManagerImpl) materializeMinDeltaChunks() int {
	if im.cfg.MaterializeMinDeltaChunks > 0 {
		return im.cfg.MaterializeMinDeltaChunks
	}
	return DefaultMaterializeMinDeltaChunks
}

func (im *IndexManagerImpl) materializeMaxDeadRatio() float64 {
	if im.cfg.MaterializeMaxDeadRatio > 0 {
		return im.cfg.MaterializeMaxDeadRatio
	}
	return DefaultMaterializeMaxDeadRatio
}

func (im *IndexManagerImpl) materializeMaxVersionSpan() int {
	if im.cfg.MaterializeMaxVersionSpan > 0 {
		return im.cfg.MaterializeMaxVersionSpan
	}
	return DefaultMaterializeMaxVersionSpan
}

func (im *IndexManagerImpl) getDeltaCache(key deltaCacheKey) (deltaCacheEntry, bool) {
	im.mu.Lock()
	defer im.mu.Unlock()
	if im.deltaCache == nil {
		return deltaCacheEntry{}, false
	}
	entry, ok := im.deltaCache[key]
	return entry, ok
}

func (im *IndexManagerImpl) putDeltaCache(key deltaCacheKey, entry deltaCacheEntry) {
	im.mu.Lock()
	defer im.mu.Unlock()
	if im.deletedKBs[key.kbID] || im.deletedVersions[indexKey{key.kbID, key.baseVersionID}] || im.deletedVersions[indexKey{key.kbID, key.targetVersionID}] {
		return
	}
	if im.deltaCache == nil {
		im.deltaCache = make(map[deltaCacheKey]deltaCacheEntry)
	}
	if len(im.deltaCache) >= defaultDeltaCacheCapacity {
		for k := range im.deltaCache {
			delete(im.deltaCache, k)
			if len(im.deltaCache) < defaultDeltaCacheCapacity {
				break
			}
		}
	}
	im.deltaCache[key] = entry
}

func (im *IndexManagerImpl) invalidateDeltaCacheVersionLocked(kbID string, versionID int64) {
	for k := range im.deltaCache {
		if k.kbID == kbID && (k.baseVersionID == versionID || k.targetVersionID == versionID) {
			delete(im.deltaCache, k)
		}
	}
}

func (im *IndexManagerImpl) invalidateDeltaCacheKBLocked(kbID string) {
	for k := range im.deltaCache {
		if k.kbID == kbID {
			delete(im.deltaCache, k)
		}
	}
}

// findDeltaBase walks up versionID's linear ancestor chain (up to maxHops) to
// find the nearest ancestor that already has a usable local index (in memory or
// on disk) and is neither deleted, in maintenance, nor currently loading.
func (im *IndexManagerImpl) findDeltaBase(ctx context.Context, kbID string, versionID int64, maxHops int) (baseID int64, hops int, inMem bool, ok bool) {
	if im.versionParent == nil || maxHops <= 0 {
		return 0, 0, false, false
	}
	cur := versionID
	for hops = 1; hops <= maxHops; hops++ {
		if ctx.Err() != nil {
			return 0, 0, false, false
		}
		parent, err := im.versionParent(ctx, kbID, cur)
		if err != nil || parent <= 0 || parent == cur {
			return 0, 0, false, false
		}
		key := indexKey{kbID, parent}
		im.mu.Lock()
		unavailable := im.deletedKBs[kbID] || im.deletedVersions[key] || im.maintenance[key] || im.loading[key]
		_, loaded := im.loaded[key]
		im.mu.Unlock()
		if !unavailable {
			if loaded {
				return parent, hops, true, true
			}
			if im.cfg.IndexDataDir != "" && fileExists(im.indexPath(kbID, parent)) && fileExists(im.sidecarPath(kbID, parent)) {
				return parent, hops, false, true
			}
		}
		cur = parent
	}
	return 0, 0, false, false
}

func (im *IndexManagerImpl) computeOrLoadDelta(ctx context.Context, kbID string, baseVersionID, targetVersionID int64) (deltaCacheEntry, bool, error) {
	cacheKey := deltaCacheKey{kbID: kbID, baseVersionID: baseVersionID, targetVersionID: targetVersionID}
	if cached, ok := im.getDeltaCache(cacheKey); ok {
		return cached, true, nil
	}
	targetChunks, err := im.listChunkIDs(ctx, kbID, targetVersionID)
	if err != nil {
		return deltaCacheEntry{}, false, err
	}
	if len(targetChunks) == 0 {
		return deltaCacheEntry{}, false, nil
	}
	baseChunks, err := im.listChunkIDs(ctx, kbID, baseVersionID)
	if err != nil {
		return deltaCacheEntry{}, false, err
	}
	if len(baseChunks) == 0 {
		return deltaCacheEntry{}, false, nil
	}

	maxDelta := im.deltaSearchMaxChunks()
	maxDeadRatio := im.deltaSearchMaxDeadRatio()

	baseSet := make(map[string]struct{}, len(baseChunks))
	for _, id := range baseChunks {
		baseSet[id] = struct{}{}
	}
	targetSet := make(map[string]struct{}, len(targetChunks))
	delta := make([]string, 0)
	oversizedDelta := false
	for _, id := range targetChunks {
		targetSet[id] = struct{}{}
		if _, inBase := baseSet[id]; !inBase {
			if len(delta) < maxDelta {
				delta = append(delta, id)
			} else {
				oversizedDelta = true
			}
		}
	}
	deadCount := 0
	for _, id := range baseChunks {
		if _, inTarget := targetSet[id]; !inTarget {
			deadCount++
		}
	}
	deadRatio := float64(deadCount) / float64(max(len(baseChunks), 1))
	if oversizedDelta || deadRatio > maxDeadRatio {
		// Cache only a lightweight negative marker so oversized diffs do not
		// pin large ChunkID slices in memory.
		entry := deltaCacheEntry{
			eligible:    false,
			deadCount:   deadCount,
			baseTotal:   len(baseChunks),
			targetTotal: len(targetChunks),
		}
		im.putDeltaCache(cacheKey, entry)
		return entry, true, nil
	}

	entry := deltaCacheEntry{
		eligible:      true,
		deltaChunkIDs: delta,
		deadCount:     deadCount,
		baseTotal:     len(baseChunks),
		targetTotal:   len(targetChunks),
	}
	im.putDeltaCache(cacheKey, entry)
	return entry, true, nil
}

// filterBaseResultsForTarget keeps only base candidates that are members of
// versionID's actual logical chunk set. Filtering by target membership (rather
// than base\target difference alone) also eliminates historical physical
// tombstones carried forward inside an append-reused HNSW base index.
func (im *IndexManagerImpl) filterBaseResultsForTarget(
	ctx context.Context, kbID string, versionID int64, baseResults []types.SearchResult,
) ([]types.SearchResult, error) {
	if len(baseResults) == 0 {
		return baseResults, nil
	}
	var aliveSet map[string]struct{}
	if im.cfg.TargetChunkAlive != nil {
		candidates := make([]string, len(baseResults))
		for i, r := range baseResults {
			candidates[i] = r.ChunkID
		}
		var err error
		aliveSet, err = im.cfg.TargetChunkAlive(ctx, kbID, versionID, candidates)
		if err != nil {
			return nil, err
		}
	} else {
		targetChunks, err := im.listChunkIDs(ctx, kbID, versionID)
		if err != nil {
			return nil, err
		}
		aliveSet = make(map[string]struct{}, len(targetChunks))
		for _, id := range targetChunks {
			aliveSet[id] = struct{}{}
		}
	}
	alive := make([]types.SearchResult, 0, len(baseResults))
	for _, r := range baseResults {
		if _, ok := aliveSet[r.ChunkID]; ok {
			alive = append(alive, r)
		}
	}
	return alive, nil
}

// tryBaseDeltaSearch answers a query for an unmaterialized version by searching
// the nearest local ancestor index (base) with oversampling for deleted chunks,
// filtering candidates by target-version membership before merging, and
// combining with exact scan results over the newly added delta chunks.
//
// It returns (results, answered, shouldWarm, err):
//   - answered=true, shouldWarm=false: served within checkpoint thresholds;
//     caller should NOT trigger a background index build.
//   - answered=true, shouldWarm=true: served immediately without ErrVersionPending,
//     but thresholds were reached so caller should asynchronously materialize a
//     new checkpoint index for versionID.
//   - answered=false: no usable base or delta exceeded DeltaSearchMaxChunks /
//     DeltaSearchMaxDeadRatio (or deletions starved base recall on a scannable
//     version); caller falls back to brute-force or pending build.
func (im *IndexManagerImpl) tryBaseDeltaSearch(
	ctx context.Context, kbID string, versionID int64, vector []float32, topK int,
) ([]types.SearchResult, bool, bool, error) {
	if !im.deltaSearchEnabled() || im.vectorIndexClient == nil || im.listDocIDs == nil || im.listChunkIDsByDocs == nil || im.readChunkVector == nil {
		return nil, false, true, nil
	}

	im.mu.Lock()
	deleted := im.deletedKBs[kbID] || im.deletedVersions[indexKey{kbID, versionID}]
	im.mu.Unlock()
	if deleted {
		return nil, true, false, stratumerrors.ErrIndexNotReady
	}
	// Never compute or cache a version diff before versionID has a durable
	// commit marker on this replica: an in-progress follower catch-up can
	// expose a partial document/chunk subset that would otherwise poison
	// deltaCache permanently. Checking the per-version commit marker also keeps
	// Base+Delta working after restarts (when the in-memory cursor is 0) and
	// across historical version gaps.
	if im.cfg.HasCommittedVersion != nil {
		if !im.cfg.HasCommittedVersion(ctx, kbID, versionID) {
			return nil, false, false, nil
		}
	} else if im.cfg.LocalDataCursor != nil && im.cfg.LocalDataCursor(kbID) < versionID {
		return nil, false, false, nil
	}

	baseID, hops, inMem, found := im.findDeltaBase(ctx, kbID, versionID, im.deltaSearchMaxVersionSpan())
	if !found {
		return nil, false, true, nil
	}

	entry, ok, err := im.computeOrLoadDelta(ctx, kbID, baseID, versionID)
	if err != nil || !ok || !entry.eligible {
		return nil, false, true, nil
	}

	deadRatio := float64(entry.deadCount) / float64(max(entry.baseTotal, 1))
	if len(entry.deltaChunkIDs) > im.deltaSearchMaxChunks() || deadRatio > im.deltaSearchMaxDeadRatio() {
		return nil, false, true, nil
	}

	if !inMem {
		if loadErr := im.loadFromDisk(ctx, kbID, baseID); loadErr != nil {
			return nil, false, true, nil
		}
	}

	baseTopK := min(topK, vecstoreMaxSearchTopK)
	if entry.deadCount > 0 {
		surviving := 1.0 - deadRatio
		if surviving < 0.25 {
			surviving = 0.25
		}
		oversampled := int(math.Ceil(float64(topK)/surviving)) + min(entry.deadCount, topK)
		if oversampled > baseTopK {
			baseTopK = oversampled
		}
		maxCap := min(max(topK*4, 1000), vecstoreMaxSearchTopK)
		if baseTopK > maxCap {
			baseTopK = maxCap
		}
	}

	baseKey := indexKey{kbID, baseID}
	baseSearch, err := im.searchLoaded(ctx, baseKey, vector, baseTopK)
	if err != nil {
		if ctx.Err() != nil {
			return nil, true, false, ctx.Err()
		}
		return nil, false, true, nil
	}
	aliveBase, filterErr := im.filterBaseResultsForTarget(ctx, kbID, versionID, baseSearch.results)
	if filterErr != nil {
		if ctx.Err() != nil {
			return nil, true, false, ctx.Err()
		}
		return nil, false, true, nil
	}

	// If deletions (either direct base->target deletions or historical HNSW
	// tombstones carried in the base artifact) clustered in the top-ranked
	// region and starved surviving base candidates, widen the base search once
	// up to vecstore's hard limit before merging.
	aliveTarget := min(topK, max(entry.baseTotal-entry.deadCount, 0))
	if len(aliveBase) < aliveTarget && len(baseSearch.results) >= baseTopK {
		retryTopK := min(max(baseTopK*4, topK*8), vecstoreMaxSearchTopK)
		if retryTopK > baseTopK {
			if retrySearch, retryErr := im.searchLoaded(ctx, baseKey, vector, retryTopK); retryErr == nil {
				baseSearch = retrySearch
				baseTopK = retryTopK
				aliveBase, filterErr = im.filterBaseResultsForTarget(ctx, kbID, versionID, baseSearch.results)
				if filterErr != nil {
					if ctx.Err() != nil {
						return nil, true, false, ctx.Err()
					}
					return nil, false, true, nil
				}
			} else if ctx.Err() != nil {
				return nil, true, false, ctx.Err()
			}
		}
		// Still starved after hitting the effective baseTopK ceiling: if the
		// version is small enough to scan directly, fall back to exact scan
		// rather than returning truncated recall.
		if len(aliveBase) < aliveTarget && len(baseSearch.results) >= baseTopK && entry.targetTotal <= im.bruteForceMaxChunks() {
			return nil, false, true, nil
		}
	}

	var deltaResults []types.SearchResult
	if len(entry.deltaChunkIDs) > 0 {
		deltaResults, err = im.bruteForceSearch(ctx, kbID, versionID, entry.deltaChunkIDs, vector, topK)
		if err != nil {
			if errors.Is(err, stratumerrors.ErrIndexNotReady) || ctx.Err() != nil {
				return nil, true, false, err
			}
			return nil, false, true, nil
		}
	}

	// Both aliveBase and deltaResults contain only chunks alive in versionID, so
	// deleted base chunks (including historical HNSW tombstones) can never evict
	// valid delta or surviving base hits.
	merged := mergeSearchResults(aliveBase, deltaResults, topK)
	shouldWarm := len(entry.deltaChunkIDs) >= im.materializeMinDeltaChunks() ||
		deadRatio >= im.materializeMaxDeadRatio() ||
		hops >= im.materializeMaxVersionSpan()

	im.loggerOrNop().Debug("index: served via base+delta search",
		zap.String("kb_id", kbID),
		zap.Int64("version_id", versionID),
		zap.Int64("base_version_id", baseID),
		zap.Int("version_hops", hops),
		zap.Int("delta_chunks", len(entry.deltaChunkIDs)),
		zap.Int("dead_chunks", entry.deadCount),
		zap.Bool("should_warm", shouldWarm))

	return merged, true, shouldWarm, nil
}

func mergeSearchResults(baseResults, deltaResults []types.SearchResult, limit int) []types.SearchResult {
	if len(deltaResults) == 0 {
		if limit > 0 && len(baseResults) > limit {
			return baseResults[:limit]
		}
		return baseResults
	}
	byID := make(map[string]float32, len(baseResults)+len(deltaResults))
	for _, r := range baseResults {
		if prev, exists := byID[r.ChunkID]; !exists || r.Score > prev {
			byID[r.ChunkID] = r.Score
		}
	}
	for _, r := range deltaResults {
		if prev, exists := byID[r.ChunkID]; !exists || r.Score > prev {
			byID[r.ChunkID] = r.Score
		}
	}
	out := make([]types.SearchResult, 0, len(byID))
	for id, score := range byID {
		out = append(out, types.SearchResult{ChunkID: id, Score: score})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ChunkID < out[j].ChunkID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}
