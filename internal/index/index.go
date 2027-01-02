// Package index defines the IndexManager interface — the vector index
// manager responsible for loading, evicting, and querying per-version HNSW
// indexes, and for orchestrating asynchronous index builds.
//
// See docs/参考/历史/Stratum_接口设计v9.md "IndexManager" and docs/参考/历史/Stratum_设计文档v10.md "索引
// 管理器" for the authoritative design. This file contains only the
// interface definition; the real implementation (IndexManagerImpl, with
// LRU eviction, reference counting, and a real vecstore gRPC client) is
// built in Phase 4 (4-B).
package index

import (
	"context"

	"stratum/internal/types"
)

// BuildCompleteCallback is invoked once an asynchronous index build or install
// for (kbID, versionID) succeeds, e.g. to enforce disk retention or trigger
// standby distribution. Failures are tracked locally by the build circuit
// breaker rather than reported to Raft.
type BuildCompleteCallback func(kbID string, versionID int64) error

// BuildStateRecorder is the slice of the node state machine the index manager
// reports to (docs/已实施/storage-node-state-machine-plan.md §7, item 4).
//
// The manager owns these transitions because it is the ONLY entry point a build
// has: TriggerBuild, TriggerBuildBackfill and the install path all funnel
// through it, whereas a callback-based report misses the case where the build
// never starts at all (the pool is closed, so triggerBuild clears its in-progress
// marker and returns an error — a version that looks BUILDING forever to anyone
// reading the state machine).
//
// Declared here, by the producer's own package, as a narrow interface so the
// manager keeps its independence from the state machine's construction — the
// same reason the plane declares its recorders. A nil recorder means the
// transitions are simply not reported, which is the unit-test default.
type BuildStateRecorder interface {
	// BuildScheduled reports that a build for versionID is queued or running.
	BuildScheduled(kbID string, versionID int64) error
	// BuildSucceeded reports that the build finished and the artifact is on
	// disk. Only ever sent after BuildScheduled.
	BuildSucceeded(kbID string, versionID int64) error
	// BuildFailed reports that the attempt failed, with the cause.
	BuildFailed(kbID string, versionID int64, detail string) error
	// IndexInstalled reports that an index for versionID arrived from another
	// replica and is now on this node's disk. It is NOT a build: the artifact
	// was produced elsewhere and copied here, so it is recorded the same way the
	// startup reconcile records what it finds on disk (§8.4's distribution).
	IndexInstalled(kbID string, versionID int64) error
	// IndexDropped reports that versionID's artifact was removed from this
	// node's disk by the retention policy, so the version is no longer READY
	// here — its data is untouched and it will be rebuilt on demand, which is
	// what that policy means.
	IndexDropped(kbID string, versionID int64) error
}

// VersionViewSink receives per-version read-view lifecycle notifications from
// IndexManagerImpl (warm on build, evict from L0 on LRU/explicit eviction,
// delete L0+L1 on discard/delete/retention). Declared here as a narrow
// interface so internal/index has no dependency on internal/versionview.
type VersionViewSink interface {
	Warm(kbID string, versionID int64, docIDs []string, chunkToDocs map[string][]uint32) error
	Evict(kbID string, versionID int64)
	EvictByKB(kbID string)
	DeleteVersion(kbID string, versionID int64) error
	DeleteKB(kbID string) error
}

// IndexManager manages the lifecycle of per-version HNSW indexes:
// asynchronous building, in-memory LRU caching with reference-counted
// eviction protection, and search.
//
// Build data flow (executed asynchronously by TriggerBuild):
//
//	VersionDocList.ListDocIDs(kbID, versionID)        -> full doc ID set for the version
//	  -> ChunkDocMapper.ListChunkIDsByDocs(kbID, docIDs) -> full chunk ID set (deduped)
//	  -> batched ChunkStorage.Read (via ChunkStore, internal gRPC)        -> chunk vectors
//	  -> VectorIndex.Build(chunks, metric)
//
// Concurrent load wait: if every index currently in memory has a non-zero
// reference count, a new Search-triggered load waits until one becomes
// evictable. The wait is bounded by load_wait_timeout_ms; on timeout,
// Search returns errors.ErrIndexLoadTimeout (mapped to gRPC
// DEADLINE_EXCEEDED). The wait also obeys ctx.Done(), per the project's
// context-handling convention: whichever fires first wins.
//
// Ping is a lightweight liveness probe for HealthCheck: it must not
// trigger any index load and must not touch the reference-count
// bookkeeping.
//
// Build-callback retries: when a BuildCompleteCallback returns an error
// (e.g. the underlying RaftNode.ProposeUpdateVersionStatus call failed),
// the implementation retries with exponential backoff up to
// CallbackMaxRetries, then logs the failure.
type IndexManager interface {
	// Search loads versionID's index (LRU semantics; a cold version is
	// loaded on demand), increments its reference count for the duration
	// of the call, runs the vector search, and returns the top results
	// before topK x N filtering/aggregation happens upstream in the Query
	// read path.
	Search(ctx context.Context, kbID string, versionID int64, vector []float32, topK int) ([]types.SearchResult, error)

	// TrySearch answers a query from what this node can serve RIGHT NOW: the
	// in-memory index if there is one, the artifact on disk if it loads, and
	// otherwise a scan of the version's chunks (§8.6b). Unlike Search it never
	// waits for a build.
	//
	// answered=false (always with a nil error) means "not now, and scanning is
	// not the cheaper option either" — the version is above BruteForceMaxChunks
	// or none of its vectors could be read. The caller decides what that means;
	// the query path refuses with version_pending, because the build it just
	// asked for will answer a retry.
	//
	// It exists so a PENDING version's small-size case can be served instead of
	// waited out: Search's answer to "no index" is to block until one appears,
	// which is right for a READY version and wrong for one whose index nobody has
	// built yet (§8.6(b)).
	TrySearch(ctx context.Context, kbID string, versionID int64, vector []float32, topK int) ([]types.SearchResult, bool, error)

	// TriggerBuild asynchronously builds the index for (kbID, versionID).
	// It returns once the build has been scheduled, not once it
	// completes; completion is reported via the registered
	// BuildCompleteCallback.
	//
	// It schedules at INTERACTIVE priority: somebody is waiting for this build.
	TriggerBuild(ctx context.Context, kbID string, versionID int64) error

	// TriggerBuildBackfill schedules the same build at BACKFILL priority — a
	// head start for a version nobody is waiting for yet, typically a
	// reconcile sweep restoring what it can after a restart.
	//
	// The distinction exists so that a large backlog of these can never
	// outrank the build a live write is waiting on. Callers that are not
	// serving anybody should use this one.
	TriggerBuildBackfill(ctx context.Context, kbID string, versionID int64) error

	// RegisterBuildCallback registers cb to be invoked when an
	// asynchronous build started by TriggerBuild completes (successfully
	// or not). Implementations may support multiple registered callbacks
	// or a single one; callers should not depend on a specific arity
	// beyond "registered callbacks are invoked."
	RegisterBuildCallback(cb BuildCompleteCallback)

	// IndexExists reports whether a persisted index for (kbID, versionID)
	// exists on disk at this node's index directory (both the Faiss file
	// and its sidecar). Stateless on the vecstore side — it inspects the
	// filesystem, so it answers correctly even right after a vecstore
	// restart. This is the authoritative "is this version's index built
	// and durable" fact that the startup reconcile derives READY status
	// from, and what ensureOwnIndex asks before scheduling a build — a
	// build for an artifact already on disk is a FULL rebuild, since
	// triggerBuild de-duplicates in-flight builds, not finished ones.
	//
	// Do NOT delete it because "holding a version must not be judged from an
	// artifact" (docs/已实施/cursor-persistence-plan.md §4). That rule is about the
	// CURSOR, and it is right there: an artifact is a cache the retention policy
	// may delete, so it cannot answer "does this node hold the version". The
	// question asked here is the narrower "is this file on your disk", and for
	// deciding whether to build it IS the answer: a file that is not there is a
	// build that has to be scheduled. (It is also the fallback the cursor's own
	// recovery uses, marked deprecated there for the same §4 reason.)
	IndexExists(ctx context.Context, kbID string, versionID int64) (bool, error)

	// Resident reports whether this node already has (kbID, versionID)'s index in
	// hand or on its way: loaded in memory, or a build/load in flight. It is the
	// in-memory half of "is there anything to do" that IndexExists cannot answer —
	// a build writes its artifact only when it finishes, so during the build the
	// disk says "absent" while the work is already happening.
	//
	// The query path's background warm-up checks it first, so a PENDING version
	// queried repeatedly during its build does not ask every peer again on each
	// query (FetchIndexFromPeers only shares asks that overlap in time).
	Resident(kbID string, versionID int64) bool

	// Evict removes a single version's index from memory (if loaded; a
	// no-op otherwise).
	Evict(ctx context.Context, kbID string, versionID int64) error

	// Discard removes a single version's index entirely: evicts the
	// in-memory entry and resets the (kbID, versionID) index on the
	// vecstore side. Used by the DeleteVersion cleanup. Resetting a
	// never-built index is a no-op server-side; the local evict is
	// idempotent too.
	Discard(ctx context.Context, kbID string, versionID int64) error

	// EvictByKB removes every loaded index belonging to kbID. Used by
	// knowledge base deletion.
	EvictByKB(ctx context.Context, kbID string) error

	// DeleteFilesByKB deletes kbID's on-disk persisted index files
	// (<IndexDataDir>/index/<kbID>/), ignoring a missing directory
	// (ErrNotExist) so re-running the delete flow after a crash is safe.
	// In-memory entries are NOT touched — callers pair this with
	// EvictByKB. Used by knowledge base deletion (docs/参考/历史/Stratum_设计文档v10.md
	// "删除知识库" 第 4 步). No-op when disk persistence is unconfigured.
	DeleteFilesByKB(ctx context.Context, kbID string) error

	// EnforceDiskRetention applies the per-KB on-disk retention policy:
	// keeps the most recent cfg.IndexRetentionCount index files per
	// knowledge base and deletes older ones (plus sidecars). protectedIDs
	// are never deleted (used to shield the active version). Missing
	// files/directories are ignored; no-op when retention is unconfigured.
	EnforceDiskRetention(ctx context.Context, kbID string, protectedIDs []int64) error

	// RecordInterest marks (kbID, versionID) as explicitly needed by an operator
	// request (RebuildIndex / WarmupVersion). That is the same evidence a query
	// leaves — "this version is wanted here, now" — and is recorded the same way,
	// so the on-disk retention policy shields its artifact for the same window.
	// Without it, the artifact such a request builds survives only until the next
	// retention pass.
	RecordInterest(kbID string, versionID int64)

	// Ping is a lightweight health probe: it reports whether IndexManager
	// itself is operating normally, without loading any index or touching
	// reference counts.
	Ping(ctx context.Context) error

	// LoadedCount returns how many version indexes are currently held in
	// memory. Used by GetSystemStatus's resource-usage snapshot.
	LoadedCount() int

	// BuildCircuitOpen reports whether (kbID, versionID)'s local build circuit
	// is currently open (inside its failure cooldown window).
	BuildCircuitOpen(kbID string, versionID int64) (BuildFailureSnapshot, bool)

	// ClearBuildFailure resets the local build circuit breaker for
	// (kbID, versionID) so an explicit RebuildIndex can proceed immediately.
	ClearBuildFailure(kbID string, versionID int64)

	// FailedBuilds returns a sorted snapshot of local index build failures
	// currently tracked on this node for GetSystemStatus.
	FailedBuilds() []BuildFailureSnapshot
}
