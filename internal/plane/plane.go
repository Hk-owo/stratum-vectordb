// Package plane defines the contract between Stratum's control layer and its
// storage layer.
//
// The control layer owns Raft-replicated metadata only: knowledge bases, the
// version chain, the active version and abstract availability state. The
// storage layer owns everything physical: documents, chunks, vector indexes,
// replication, placement and repair. The contract between them carries
// logical objects only — never a replica count, an erasure-coding scheme, a
// file path or a node identity — which is what lets the two layers be split
// into separate processes (or clusters) without the control layer learning
// anything about placement. See docs/已实施/control-data-separation-design.md (v1) §4 and
// docs/参考/历史/Stratum_设计文档v13.md §7.0.
//
// Stage ① of that roadmap ("抽出 DataPlane/ControlPlane 契约，同进程实现")
// draws the boundary first, at zero distributed cost: the in-process
// implementations (see the local*.go files in this package) wrap the existing
// components, so the control layer stops reaching into local disks and the
// storage layer stops reaching into the Raft state machine. Later stages move
// the same contract across a process boundary (v1 §7 阶段 2).
package plane

import (
	"context"

	"stratum/internal/types"
)

// VersionRef names one (knowledge base, version) pair for bulk reports.
type VersionRef struct {
	KBID      string
	VersionID int64
}

// DataPlane is what the control layer calls on the storage layer (v1 §4.1).
// Implementations may be in-process (stage ①, see LocalDataPlane) or remote
// (stage ② onwards).
type DataPlane interface {
	// WriteVersionData durably stores one version's document changes. The
	// storage layer owns replication and placement, and it owns the write
	// transaction itself (BEGIN through COMMIT) — see docs/参考/历史/Stratum_设计文档v13.md
	// §7.12. Completion is reported back through
	// ControlPlane.ReportDataDurable, not through this call.
	//
	// parentVersionID is required because a version's document set is derived
	// from its parent's (the version→document list is inherited rather than
	// restated), and the storage layer does not hold the version chain.
	WriteVersionData(ctx context.Context, kbID string, versionID, parentVersionID int64, changes []types.DocChange) error

	// EnsureIndex makes versionID's vector index built and serviceable.
	// Idempotent: repeating the call for an already-built version is a
	// no-op. Only "ActiveVersionID or explicitly accessed" versions need to
	// be built eagerly (docs/参考/历史/Stratum_设计文档v13.md §8.6b), which is why this is
	// a declaration rather than part of WriteVersionData.
	EnsureIndex(ctx context.Context, kbID string, versionID int64) error

	// FetchVersionData brings versionID's data to this node but leaves the
	// index unbuilt: the version is not the active one, so its index is worth
	// building only if something actually queries it (§8.6b). Data still has to
	// be here — "all replicas hold the data" is what makes the version durable.
	FetchVersionData(ctx context.Context, kbID string, versionID int64) error

	// ResumeVersionWrite completes a write transaction whose BEGIN record is
	// already durable (crash recovery): it re-runs the version's storage
	// writes and commits, without writing a second BEGIN. Every storage write
	// is idempotent, so resuming an interrupted transaction is safe.
	ResumeVersionWrite(ctx context.Context, kbID string, versionID, parentVersionID int64, changes []types.DocChange) error

	// DropVersionData removes versionID's physical data: its documents, any
	// chunk that no surviving version references, and its index files.
	DropVersionData(ctx context.Context, kbID string, versionID int64) error

	// ReclaimVersionDataLocally is the local half of DropVersionData: it removes what
	// THIS node holds and steps its cursor past the version, without telling anyone.
	//
	// Callers that already know every replica got the news use it — the terminal-failure
	// cleanup after a DATA-side verdict, because each replica learns that from its own
	// apply (see LocalDataPlane.NoteTerminalVersion). Broadcasting from there re-reached
	// replicas that were already doing it, and turned N nodes into N×N calls.
	ReclaimVersionDataLocally(ctx context.Context, kbID string, versionID int64) error

	// Search runs a vector query against versionID's index.
	Search(ctx context.Context, kbID string, versionID int64, vector []float32, topK int) ([]types.SearchResult, error)
}

// ControlPlane is what the storage layer calls back on the control layer
// (v1 §4.2). It is the only channel through which storage-layer progress
// reaches the replicated metadata, and it has no counterpart for reads — the
// read path never touches the control layer (v1 §5.2, revised in
// docs/参考/历史/Stratum_设计文档v13.md §9 to route through the service station instead).
type ControlPlane interface {
	// ReportDataDurable reports that versionID's data has reached the
	// durability policy. digest is the version's document-set digest, the
	// equivalent of the committed VersionMeta.DocIDSetHash that followers
	// already use to verify a data pull.
	ReportDataDurable(ctx context.Context, kbID string, versionID int64, digest string) error

	// ReportVersionFailure records a failed attempt at making versionID's data
	// durable. Once the retry budget is spent (or on FailureFatalGlobal), the
	// control layer records DATA_FAILED_PERMANENT and returns terminal=true so
	// the caller can reclaim local leftovers.
	ReportVersionFailure(ctx context.Context, kbID string, versionID int64, class types.FailureClass, detail string) (terminal bool, err error)

	// SetFailureBudget declares how many failed attempts kbID tolerates before
	// its versions are declared DATA_FAILED_PERMANENT. A non-positive value
	// resets to the process default.
	SetFailureBudget(ctx context.Context, kbID string, maxFailures int) error

	// ReportEpoch reconciles control-layer data durability state with
	// storage-layer cursors after a restart.
	ReportEpoch(ctx context.Context, epoch uint64, dataVersions map[string]int64) error
}
