// Package chunkdoc defines the ChunkDocMapper interface: a bidirectional
// mapping between chunk IDs and document IDs, scoped per knowledge base.
//
// See docs/参考/历史/Stratum_接口设计v9.md "ChunkDocMapper" and docs/参考/历史/Stratum_设计文档v10.md
// "chunk-doc 映射" for the authoritative design. This file contains only
// the interface definition; the PebbleDB-backed implementation is built in
// Phase 1.
package chunkdoc

import "context"

// ChunkDocMapper maintains two directions of the chunk <-> document
// relationship, written together in a single Write call so they never
// diverge:
//
//   - forward:  kbID + chunkID + docID  (chunk -> documents), used by the
//     Query read path to find which documents a hit chunk belongs to.
//   - reverse:  kbID + docID + chunkID  (document -> chunks), used by
//     IndexManager's async build to batch-reverse-lookup all chunks for a
//     version's document set.
//
// All writes are idempotent: writing the same (kbID, chunkID, docID)
// triple more than once does not produce duplicate entries on read.
type ChunkDocMapper interface {
	// Write records that chunkID belongs to docID within kbID, updating
	// both the forward and reverse mappings atomically (from the caller's
	// perspective). Idempotent.
	Write(ctx context.Context, kbID, chunkID, docID string) error

	// ListDocIDs returns all document IDs associated with chunkID within
	// kbID, via a forward-prefix scan. Used by the Query read path.
	ListDocIDs(ctx context.Context, kbID, chunkID string) ([]string, error)

	// WriteMany records that docID belongs to every one of chunkIDs within kbID,
	// in a single durable commit. Same semantics as Write, once per chunkID.
	//
	// It exists because one document maps to several chunks and the write path
	// recorded those mappings one at a time — one durable commit per chunk. A
	// document is the natural batch here: its mapping rows arrive together and are
	// idempotent, so grouping them is both the smallest safe unit and the one that
	// removes the per-chunk commit.
	WriteMany(ctx context.Context, kbID, docID string, chunkIDs []string) error

	// ListChunkIDs returns every chunk ID that has at least one mapping
	// entry within kbID, via a forward-prefix scan, de-duplicated. Used by
	// the chunk-existence bloom filter's crash-recovery rebuild and by the
	// orphan-chunk GC sweep.
	ListChunkIDs(ctx context.Context, kbID string) ([]string, error)

	// ListChunkIDsByDocs batch-reverse-looks-up all chunk IDs associated
	// with any of docIDs within kbID, merging and de-duplicating results
	// across documents. Used by IndexManager.TriggerBuild to gather the
	// full chunk set for a version.
	ListChunkIDsByDocs(ctx context.Context, kbID string, docIDs []string) ([]string, error)

	// DeleteByKB removes all forward and reverse entries for kbID. Used by
	// knowledge base deletion. Idempotent (prefix-scan based).
	DeleteByKB(ctx context.Context, kbID string) error

	// DeleteByDoc removes all forward and reverse entries that mention
	// docID within kbID. Used by knowledge base / document deletion, where the
	// whole document is going away.
	DeleteByDoc(ctx context.Context, kbID, docID string) error

	// DeleteMapping removes exactly one (chunkID, docID) pair within kbID: the
	// forward entry for that chunk and the reverse entry for that chunk only.
	//
	// It exists because DeleteByDoc is the wrong tool for reclaiming one chunk.
	// DeleteByDoc drops the document's mapping to EVERY chunk it has, which makes
	// the document's other chunks invisible to the orphan sweep (the sweep finds
	// candidates by scanning the forward keyspace) while their vectors stay in the
	// store forever — H3 of docs/参考/code-review-2026-10-18.md. Reclaiming a chunk
	// must only unpin that chunk.
	DeleteMapping(ctx context.Context, kbID, chunkID, docID string) error
}

// ChunkDocBatchMapper is an optional extension of ChunkDocMapper that builds
// the deduplicated chunk set and chunk -> []docIdx inverted index in a single
// reverse pass over docIDs. Each uint32 entry in chunkToDocs is an index into
// the caller-supplied docIDs slice, appended in ascending docIDs order.
type ChunkDocBatchMapper interface {
	MapChunksByDocs(ctx context.Context, kbID string, docIDs []string) (chunkIDs []string, chunkToDocs map[string][]uint32, err error)
}

// ChunkScanner is an optional streaming extension of ChunkDocMapper that visits
// chunk IDs via callbacks without materializing full []string slices in memory.
type ChunkScanner interface {
	// ScanChunkIDs visits every distinct chunk ID in kbID via a forward-prefix
	// scan without allocating a full []string slice.
	ScanChunkIDs(ctx context.Context, kbID string, fn func(chunkID string) error) error

	// ScanChunkIDsByDocs reverse-scans each document in docIDs and invokes fn
	// for every mapped chunk ID. A chunk referenced by multiple documents in
	// docIDs may be visited more than once; callers deduplicate into their own
	// mark set to keep scanner memory O(1).
	ScanChunkIDsByDocs(ctx context.Context, kbID string, docIDs []string, fn func(chunkID string) error) error
}
