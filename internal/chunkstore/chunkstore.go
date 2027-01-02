// Package chunkstore defines the ChunkStore interface — the Go-side client
// wrapper around the C++ vecstore's internal gRPC ChunkStorageService.
//
// The authoritative storage for chunk vectors lives in C++ vecstore's
// RocksDB (ChunkStorage); ChunkStore is purely a client wrapper. No vector
// data is duplicated in PebbleDB.
//
// See docs/参考/历史/Stratum_接口设计v9.md "ChunkStore" and docs/参考/历史/Stratum_设计文档v10.md
// "chunk store" for the authoritative design. This file contains only the
// interface definition; the gRPC-backed implementation (VecstoreChunkStore)
// is built in Phase 2 (2-B), against the real vecstore gRPC server from
// Phase 1 (1-B-3).
package chunkstore

import "context"

// ChunkStore stores chunk vectors, keyed by kbID + chunkID. Chunks are
// content-addressed (ChunkID = SHA-256(chunk text + embed config ID)), so
// writing the same key with the same vector is naturally idempotent.
type ChunkStore interface {
	// Write stores vector under kbID + chunkID.
	Write(ctx context.Context, kbID, chunkID string, vector []float32) error

	// Exists reports whether kbID + chunkID is already stored. Used on the
	// write path to confirm a BloomFilter positive (which may be a false
	// positive) before deciding whether a write is actually needed.
	Exists(ctx context.Context, kbID, chunkID string) (bool, error)

	// Delete removes a single chunk's vector. Used by the asynchronous
	// orphan-chunk GC path once no surviving document references the
	// chunk.
	Delete(ctx context.Context, kbID, chunkID string) error

	// DeleteByKB removes all chunk vectors for kbID. Used by knowledge
	// base deletion.
	DeleteByKB(ctx context.Context, kbID string) error

	// DiskUsage returns the approximate on-disk size in bytes used by the
	// chunk store (the C++ vecstore's RocksDB). Used by GetSystemStatus's
	// resource-usage snapshot.
	DiskUsage(ctx context.Context) (uint64, error)

	// FlushWAL makes every Write/Delete that already returned success durable on
	// stable storage.
	//
	// It exists to order the two stores against each other. Chunk vectors live in
	// the vecstore's RocksDB and are written with sync=false; the durability
	// record for a version ("this version's data has landed") is the Go-side WAL
	// COMMIT, which IS fsynced. Writing COMMIT without first flushing the vector
	// writes produces a COMMIT that vouches for writes still sitting in the OS
	// page cache: a power loss then keeps the record and drops the data it
	// describes, and recovery never replays a version whose COMMIT is present —
	// and chunk vectors are the only copy (no PebbleDB duplication), so nothing
	// notices afterwards. The knowledge-base delete flow has the same shape (the
	// vectors are gone but DELETE_COMPLETE is not, so deleted content comes
	// back).
	//
	// Call it once per transaction, immediately BEFORE writing that record. One
	// flush covers a version's whole chunk set, so the cost is a single fsync
	// amortised over the write.
	FlushWAL(ctx context.Context) error
}

// ReplicaStore can also install a validated SF16 vector from a peer.
type ReplicaStore interface {
	ChunkStore
	WriteEncoded(ctx context.Context, kbID, chunkID string, value []byte) error
}

// BatchDeleter is an optional extension of ChunkStore that deletes multiple
// chunk vectors in a single RocksDB WriteBatch RPC, reducing round-trip
// latency during tri-color GC sweeps. Callers fall back to per-chunk Delete
// when a ChunkStore implementation does not satisfy BatchDeleter.
type BatchDeleter interface {
	DeleteBatch(ctx context.Context, kbID string, chunkIDs []string) error
}
