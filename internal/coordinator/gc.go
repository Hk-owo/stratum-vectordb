// Package coordinator — ChunkGarbageCollector interface.
package coordinator

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"

	"stratum/internal/chunkdoc"
	"stratum/internal/chunkstore"
	"stratum/internal/docstore"
	"stratum/internal/gcbarrier"
	"stratum/internal/raft"
	"stratum/internal/storage"
	"stratum/internal/versiondoc"
)

// ErrCheckmarkViolation is returned when CheckmarkMode (Stratum's equivalent of
// Go's GODEBUG=gccheckmark=1) detects a live chunk that was missed by the
// concurrent tri-color mark pass and write barrier.
var ErrCheckmarkViolation = errors.New("chunk-gc: checkmark violation: live chunk missing from mark set")

// ErrCycleInProgress is returned by RunCycle when another tri-color GC cycle
// is already active for the same knowledge base.
var ErrCycleInProgress = errors.New("chunk-gc: cycle already in progress")

// GCCycleHooks provides deterministic pause/observation points inside a
// tri-color GC cycle for concurrency and crash-recovery tests. All fields are
// optional; nil hooks are skipped.
type GCCycleHooks struct {
	OnAfterPhase0      func(kbID string, epoch uint64)
	OnMidMark          func(kbID string, epoch uint64)
	OnBeforeQuiesce    func(kbID string, epoch uint64)
	OnBeforeSweepChunk func(kbID, chunkID string)
}

// VersionViewReclaimer is the narrow L1 read-view interface used by Stage 3a
// of tri-color GC to sweep orphaned .vview files and L0 entries.
// *versionview.Store satisfies it.
type VersionViewReclaimer interface {
	ListVersionIDs(kbID string) ([]int64, error)
	DeleteVersion(kbID string, versionID int64) error
}

// DiskRetentionEnforcer is the narrow L1 index-retention interface used by
// Stage 3a of tri-color GC to reclaim expired on-disk .index files while
// preserving active/protected/recently-queried (.used) versions.
// index.IndexManager satisfies it.
type DiskRetentionEnforcer interface {
	EnforceDiskRetention(ctx context.Context, kbID string, protectedIDs []int64) error
}

// CycleStats summarizes one completed tri-color GC cycle for a knowledge base.
type CycleStats struct {
	KBID                  string
	Epoch                 uint64
	LiveVersions          int
	MarkedDocs            int
	MarkedChunks          int
	ReclaimedChunks       int
	ResurrectedChunks     int
	ReclaimedDerivedFiles int
	ReclaimedDocRecords   int
	SpilledToDisk         bool
	MarkDuration          time.Duration
	QuiesceDuration       time.Duration
	SweepDuration         time.Duration
}

// GCMetricsSnapshot holds cumulative tri-color GC counters and last-cycle
// phase durations exported on the node's /metrics endpoint.
type GCMetricsSnapshot struct {
	CyclesTotal                uint64
	CyclesFailedTotal          uint64
	ReclaimedChunksTotal       uint64
	ResurrectedChunksTotal     uint64
	ReclaimedDerivedFilesTotal uint64
	ReclaimedDocRecordsTotal   uint64
	LastMarkDurationSec        float64
	LastQuiesceDurationSec     float64
	LastSweepDurationSec       float64
}

// ChunkGarbageCollectorConfig bundles the dependencies of the orphan-chunk
// garbage collector.
type ChunkGarbageCollectorConfig struct {
	// SweepInterval is the delay between two full sweeps.
	SweepIntervalSec int

	RaftNode       raft.MetaReader
	ChunkDocMapper chunkdoc.ChunkDocMapper
	DocStore       docstore.DocStore
	ChunkStore     chunkstore.ChunkStore

	// VersionDocList is how the event-driven half finds the chunks a deleted
	// version maps to: the version's document set is read here BEFORE the delete
	// flow drops it, then turned into chunk ids through the reverse mapping. Nil
	// disables that half (ReclaimVersionChunks becomes a no-op), which is what a
	// node holding no version data wants.
	VersionDocList versiondoc.VersionDocList

	// Locks is the per-knowledge-base write lock shared with WriteCoordinatorImpl:
	// the GC's reclaim phase takes this KNOWLEDGE BASE's lock, re-checks orphanhood
	// against the raft CURRENT version while holding it, then deletes the mapping and
	// the vector. Mutual exclusion with a write to the same KB closes the
	// stale-snapshot race (a sweep erasing data a newer version committed between the
	// snapshot and the delete), and taking it per KB keeps a sweep from stopping
	// writes to every other knowledge base (M7 of docs/参考/code-review-2026-09-24.md).
	// When nil a private set is allocated — sufficient only for tests without
	// concurrent writes; production wiring MUST inject the same set as
	// WriteCoordinatorConfig.Locks.
	Locks *KBLockSet

	// Barrier enables the tri-color phased GC engine (ADR-0035): concurrent
	// lock-free marking, epoch-based writer quiescence, and 256-way sharded
	// chunk delete guards instead of per-KB exclusive write locks. When nil
	// (or when VersionDocList is nil), the collector falls back to the legacy
	// per-KB lock path.
	Barrier *gcbarrier.Barrier

	// MaintenanceBudget optionally caps node-wide concurrent background
	// maintenance work shared with IndexCompactor. Nil disables the gate.
	MaintenanceBudget *gcbarrier.MaintenanceBudget

	// GCTriggerRatio is the GOGC-style dirty ratio threshold (dirtyDocs /
	// max(lastLiveDocs, 1)) that schedules a background GC cycle for a KB.
	// <= 0 defaults to DefaultGCTriggerRatio (0.2).
	GCTriggerRatio float64

	// GCDirtyVersionThreshold is the number of deleted versions on a KB that
	// schedules a background GC cycle even if dirtyDocs is below ratio.
	// <= 0 defaults to DefaultGCDirtyVersionThreshold (5).
	GCDirtyVersionThreshold int

	// CheckmarkMode enables Go-style GODEBUG=gccheckmark=1 dual-mark
	// verification before Phase 3 Sweep. Intended for tests and audits.
	CheckmarkMode bool

	// TempDir is the root directory used for ephemeral PebbleDB spill sets when
	// a large KB's mark/dedup set exceeds MaxInMemMarkEntries. When empty,
	// os.TempDir() is used.
	TempDir string

	// MaxInMemMarkEntries caps how many entries a GC mark or doc-dedup set
	// keeps in heap memory before spilling to a temporary PebbleDB.
	// <= 0 defaults to DefaultMaxInMemMarkEntries (256K).
	MaxInMemMarkEntries int

	// CycleHooks injects deterministic test callbacks at GC phase boundaries.
	CycleHooks *GCCycleHooks

	// VersionViews and IndexRetention optionally wire L1 derived-file sweep
	// into Stage 3a of tri-color GC (orphaned .vview cleanup and on-disk index
	// retention respecting .used shields).
	VersionViews   VersionViewReclaimer
	IndexRetention DiskRetentionEnforcer

	// Optional storage authorization and mutation guard wired at assembly time.
	ServiceLease         *storage.ServiceLease
	StorageMutationGuard func(context.Context, string) (context.Context, func(), error)
	Logger               *zap.Logger
}

// ChunkGarbageCollector reclaims orphan chunks — chunk vectors whose every
// referencing document has been deleted from the knowledge base (see
// docs/参考/历史/Stratum_设计文档v10.md "chunk-doc 映射" 异步 GC). It has two halves:
//
//   - ReclaimVersionChunks (VersionChunkReclaimer) is the PRIMARY trigger. It
//     runs from the delete-version flow and reclaims the chunks of the version
//     being deleted that no live version references any more. A chunk can only
//     become orphaned when the version that referenced it is deleted, so the
//     deletion event is exactly the right moment — and delays nothing.
//   - Sweep is the periodic safety net. Nothing names the leftovers it hunts: a
//     write path that crashed between its vector write and its mapping write
//     leaves a mapping no version deletion will ever mention. That is rare, so
//     the interval is long (an hour by default), and every sweep costs one
//     whole-chain read per knowledge base plus a scan of every chunk mapping.
//
// A chunk is orphaned when NO live version of the knowledge base can still
// read one of the documents it maps to — every referencing document is
// tombstoned or absent in every version the control layer still holds metadata
// for, and a version marked Deleting never counts as live. It is the whole live
// chain, not the newest version: an older version stays queryable
// (QueryRequest.version_id) and is rebuilt from the same chunk vectors, so a
// document deleted at the newest version still pins its chunks until the
// version that contains it is deleted too. Such chunks can never be reached by
// a query of any live version, so both their ChunkDocMapper entries and their
// vecstore vectors are reclaimed: mappings first, vectors second, so a crash
// between the two leaves a state that a later run can safely repeat (both
// deletions are idempotent; a vector whose mapping was already removed is
// simply not scanned again).
type ChunkGarbageCollector interface {
	// Run launches the background sweep loop; it returns when ctx is
	// cancelled. Non-blocking startup: the first sweep runs after one
	// interval.
	Run(ctx context.Context)

	// Sweep performs a single full sweep over every knowledge base. Safe
	// to call concurrently with itself (a second sweep finds nothing
	// already collected). Exposed for tests.
	Sweep(ctx context.Context) error
}

// VersionChunkReclaimer is the event-driven half of the chunk GC: it reclaims
// the chunks whose last live referent was versionID.
//
// It hangs off the delete-version flow (coordinator.LocalVersionDropper and
// WriteCoordinatorImpl.DropVersionStorage) instead of off a scan, because a
// chunk can only BECOME an orphan when the version that referenced it is
// deleted — a document deleted at a newer version is still part of every older
// live version. Doing it there means the sweep does not have to scan the whole
// knowledge base every interval to notice.
//
// It is idempotent and cheap when there is nothing to do: a version this node
// holds no document list for (the usual case on a replica that never received
// it) is a no-op.
type VersionChunkReclaimer interface {
	// ReclaimVersionChunks reclaims the chunks of versionID that no live version
	// references any more. It must run BEFORE the delete flow drops the version's
	// document list — that list is what names the candidate chunks — and it
	// returns an error rather than swallowing one, so the delete flow's retries
	// (and the tombstone's PENDING entry) can run it again.
	ReclaimVersionChunks(ctx context.Context, kbID string, versionID int64) error
}
