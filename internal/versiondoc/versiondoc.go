// Package versiondoc defines the VersionDocList interface: the full set of
// document IDs belonging to a given version of a knowledge base.
//
// See docs/参考/历史/Stratum_接口设计v9.md "VersionDocList" and docs/参考/历史/Stratum_设计文档v10.md
// "版本文档列表" for the authoritative design. This file contains only the
// interface definition; the PebbleDB-backed implementation is built in
// Phase 1.
package versiondoc

import "context"

// VersionDocList records, for each (kbID, versionID), the complete set of
// document IDs that belong to that version. The key is
// kbID + versionID + docID with an empty value.
//
// Write semantics: when a new version is created, the writer first
// prefix-scans the parent version's VersionDocList to obtain its full
// document ID set, applies this version's changes (ADD appends, DELETE
// removes, UPDATE leaves the document ID in place), and writes the
// resulting full set under the new version ID. Writes are naturally
// idempotent because the key includes the document ID.
//
// Read semantics: ListDocIDs prefix-scans by kbID + versionID and returns
// every document ID belonging to that version.
type VersionDocList interface {
	// Write records that docID belongs to versionID within kbID.
	// Idempotent: writing the same (kbID, versionID, docID) triple more
	// than once does not produce duplicate entries on read.
	Write(ctx context.Context, kbID string, versionID int64, docID string) error

	// WriteMany records that every one of docIDs belongs to versionID within
	// kbID, in a single durable commit. Same semantics as Write, N times.
	//
	// It exists because the write path's version document set is written whole:
	// one version's full docID set arrives at once, and writing it one Write per
	// docID meant one durable commit per document. On the 3+3 cluster that made
	// that step 29% of a version's entire storage write (423 ms of 1.44 s for a
	// 1,000-document batch), paid twice over because every replica runs the same
	// transaction.
	WriteMany(ctx context.Context, kbID string, versionID int64, docIDs []string) error

	// ListDocIDs returns the full set of document IDs belonging to
	// versionID within kbID, via a kbID+versionID prefix scan.
	ListDocIDs(ctx context.Context, kbID string, versionID int64) ([]string, error)

	// ListVersions returns, in ascending order and without duplicates, the
	// version ids this store currently holds documents for within kbID.
	//
	// It exists for reconciliation (docs/未实施/known-gaps.md §B): a node comparing what
	// it locally holds against the control layer needs to enumerate its own
	// versions, and this store is what knows them. A version disappears from this
	// list the moment its last document does, which is exactly the "local
	// leftovers" shape a reconciler is looking for — pair it with the control layer's
	// allocation bound and live version list to tell "deleted" apart from "never had it".
	ListVersions(ctx context.Context, kbID string) ([]int64, error)

	// DeleteByVersion removes all entries for a single version. Used by GC
	// when retiring old versions.
	DeleteByVersion(ctx context.Context, kbID string, versionID int64) error

	// DeleteByKB removes all entries for kbID across all versions. Used by
	// knowledge base deletion. Idempotent (prefix-scan based).
	DeleteByKB(ctx context.Context, kbID string) error
}

// DocIDScanner is an optional streaming extension of VersionDocList that visits
// every document ID in (kbID, versionID) without materializing the full
// []string slice in memory.
type DocIDScanner interface {
	ScanDocIDs(ctx context.Context, kbID string, versionID int64, fn func(docID string) error) error
}

// CommitStore is the atomic version-manifest extension of VersionDocList.
//
// A version's commit marker is persisted in the same PebbleDB WriteBatch as its
// document-ID list (after vecstore.Flush, DocStore, and ChunkDocMapper land).
// Presence of the commit marker is the single local source of truth that this
// node holds (kbID, versionID) completely — including empty-document-set
// versions whose docID list is empty.
type CommitStore interface {
	// CommitVersion atomically writes docIDs (which may be empty) and the
	// version's commit marker in a single durable batch.
	CommitVersion(ctx context.Context, kbID string, versionID int64, docIDs []string) error

	// HasCommittedVersion reports whether (kbID, versionID) has a durable
	// commit marker on this node.
	HasCommittedVersion(ctx context.Context, kbID string, versionID int64) (bool, error)

	// ListCommittedVersions returns all version IDs with a commit marker for
	// kbID, in ascending order.
	ListCommittedVersions(ctx context.Context, kbID string) ([]int64, error)

	// MaxCommittedVersion returns the highest committed version ID for kbID,
	// or 0 if no version is committed locally.
	MaxCommittedVersion(ctx context.Context, kbID string) (int64, error)
}

// CommitVersion atomically commits docIDs and the version's commit marker when
// vdl implements CommitStore, falling back to WriteMany for lightweight test
// stubs that do not implement CommitStore.
func CommitVersion(ctx context.Context, vdl VersionDocList, kbID string, versionID int64, docIDs []string) error {
	if cs, ok := vdl.(CommitStore); ok {
		return cs.CommitVersion(ctx, kbID, versionID, docIDs)
	}
	return vdl.WriteMany(ctx, kbID, versionID, docIDs)
}

// HasCommittedVersion reports whether (kbID, versionID) is committed locally.
// For implementations without CommitStore, it falls back to checking whether
// ListDocIDs is non-empty.
func HasCommittedVersion(ctx context.Context, vdl VersionDocList, kbID string, versionID int64) (bool, error) {
	if cs, ok := vdl.(CommitStore); ok {
		return cs.HasCommittedVersion(ctx, kbID, versionID)
	}
	docs, err := vdl.ListDocIDs(ctx, kbID, versionID)
	if err != nil {
		return false, err
	}
	return len(docs) > 0, nil
}

// ListCommittedVersions returns all committed version IDs for kbID in ascending
// order, falling back to ListVersions for stubs without CommitStore.
func ListCommittedVersions(ctx context.Context, vdl VersionDocList, kbID string) ([]int64, error) {
	if cs, ok := vdl.(CommitStore); ok {
		return cs.ListCommittedVersions(ctx, kbID)
	}
	return vdl.ListVersions(ctx, kbID)
}

// MaxCommittedVersion returns the highest committed version ID for kbID (0 if
// none), falling back to the tail of ListVersions for stubs without CommitStore.
func MaxCommittedVersion(ctx context.Context, vdl VersionDocList, kbID string) (int64, error) {
	if cs, ok := vdl.(CommitStore); ok {
		return cs.MaxCommittedVersion(ctx, kbID)
	}
	versions, err := vdl.ListVersions(ctx, kbID)
	if err != nil || len(versions) == 0 {
		return 0, err
	}
	return versions[len(versions)-1], nil
}
