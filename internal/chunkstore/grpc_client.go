package chunkstore

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"

	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/rpcpool"
)

// VecstoreChunkStore is the real ChunkStore implementation: a gRPC client
// wrapper around the C++ vecstore process's ChunkStorageService, per
// docs/参考/历史/Stratum_接口设计v9.md "ChunkStore". The key passed to vecstore is
// kbID encoded with a length prefix followed by chunkID — see encodeKey —
// so that DeleteByKB's prefix delete cannot accidentally match a
// different knowledge base whose ID happens to be a string prefix of
// another (e.g. "kb" vs "kb-extended").
type VecstoreChunkStore struct {
	conn     *grpc.ClientConn
	ownsConn bool
	client   vecstorepb.ChunkStorageServiceClient
}

// ClientOptions tunes the gRPC channel this client owns. The zero value takes
// the defaults below, which is what every caller used before they were
// configurable (vecstore.keepalive_interval_ms / keepalive_timeout_ms).
type ClientOptions struct {
	// KeepaliveInterval / KeepaliveTimeout are the keepalive probe's period and
	// answer window. Only ACTIVE streams are probed: pinging without one gets
	// this client GoAway'd by the vecstore's C++ server.
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
}

// DefaultKeepaliveInterval / DefaultKeepaliveTimeout are the values a client
// built without ClientOptions uses.
const (
	DefaultKeepaliveInterval = rpcpool.DefaultKeepaliveInterval
	DefaultKeepaliveTimeout  = rpcpool.DefaultKeepaliveTimeout
)

// NewVecstoreChunkStore dials addr (the vecstore.grpc_addr config value)
// and returns a ready-to-use ChunkStore. Dialing is non-blocking by
// default (grpc-go lazily connects on first RPC and transparently
// reconnects on transient failures with its own internal backoff), which
// is why this constructor does not itself implement an app-level retry
// loop — connection-level retry/backoff is handled by the gRPC channel
// itself; RPC-level retry policy belongs to callers like WriteCoordinator
// (configured via write_coordinator.max_retries), not to this thin client
// wrapper.
func NewVecstoreChunkStore(addr string) (*VecstoreChunkStore, error) {
	return NewVecstoreChunkStoreWithOptions(addr, ClientOptions{})
}

// NewVecstoreChunkStoreWithOptions is NewVecstoreChunkStore with the channel's
// keepalive parameters exposed.
func NewVecstoreChunkStoreWithOptions(addr string, opts ClientOptions) (*VecstoreChunkStore, error) {
	conn, err := rpcpool.NewDialer(rpcpool.DialConfig{
		KeepaliveInterval: opts.KeepaliveInterval,
		KeepaliveTimeout:  opts.KeepaliveTimeout,
	}).Dial(addr)
	if err != nil {
		return nil, fmt.Errorf("chunkstore: dial %s: %w", addr, err)
	}
	return &VecstoreChunkStore{
		conn:     conn,
		ownsConn: true,
		client:   vecstorepb.NewChunkStorageServiceClient(conn),
	}, nil
}

// NewVecstoreChunkStoreFromConn wraps an externally managed gRPC connection to
// vecstore. Close() leaves conn untouched so the caller can share one channel
// across ChunkStore and IndexManager.
func NewVecstoreChunkStoreFromConn(conn *grpc.ClientConn) (*VecstoreChunkStore, error) {
	if conn == nil {
		return nil, fmt.Errorf("chunkstore: nil vecstore connection")
	}
	return &VecstoreChunkStore{
		conn:     conn,
		ownsConn: false,
		client:   vecstorepb.NewChunkStorageServiceClient(conn),
	}, nil
}

// Close releases the underlying gRPC connection when owned by this client.
func (s *VecstoreChunkStore) Close() error {
	if s.ownsConn && s.conn != nil {
		return s.conn.Close()
	}
	return nil
}

// VecstoreClient returns the underlying ChunkStorageServiceClient. Used
// by the data-sync leader handler to read chunk vectors directly.
func (s *VecstoreChunkStore) VecstoreClient() vecstorepb.ChunkStorageServiceClient {
	return s.client
}

// encodeKey builds the vecstore key for (kbID, chunkID): a 4-byte
// big-endian length prefix on kbID followed by kbID's raw bytes, followed
// by chunkID's raw bytes. The length prefix on kbID (mirroring
// internal/pebbleutil.EncodeString's approach on the Go-storage side)
// guarantees DeleteByPrefix(encodeKBPrefix(kbID)) can never match a
// different, longer kbID that happens to start with the same characters.
func encodeKey(kbID, chunkID string) string {
	return string(encodeKBPrefix(kbID)) + chunkID
}

// EncodeKey is the exported form of encodeKey. Used by IndexManager build
// data-source wiring (cmd/stratum/main.go) to read chunk vectors back
// from the vecstore's ChunkStorageService with the exact key the write
// path used.
func EncodeKey(kbID, chunkID string) string {
	return encodeKey(kbID, chunkID)
}

// encodeKBPrefix returns the length-prefixed encoding of kbID alone,
// usable both as the leading portion of encodeKey and as an exact,
// collision-free DeleteByPrefix argument.
func encodeKBPrefix(kbID string) []byte {
	b := make([]byte, 4+len(kbID))
	n := len(kbID)
	b[0] = byte(n >> 24)
	b[1] = byte(n >> 16)
	b[2] = byte(n >> 8)
	b[3] = byte(n)
	copy(b[4:], kbID)
	return b
}

func (s *VecstoreChunkStore) Write(ctx context.Context, kbID, chunkID string, vector []float32) error {
	_, err := s.client.Write(ctx, &vecstorepb.WriteChunkRequest{
		Key:    encodeKey(kbID, chunkID),
		Vector: vector,
	})
	if err != nil {
		return fmt.Errorf("chunkstore: Write(%s,%s): %w", kbID, chunkID, err)
	}
	return nil
}

func (s *VecstoreChunkStore) Exists(ctx context.Context, kbID, chunkID string) (bool, error) {
	resp, err := s.client.Exists(ctx, &vecstorepb.ExistsChunkRequest{
		Key: encodeKey(kbID, chunkID),
	})
	if err != nil {
		return false, fmt.Errorf("chunkstore: Exists(%s,%s): %w", kbID, chunkID, err)
	}
	return resp.GetExists(), nil
}

const maxDeleteBatchSize = 256

func (s *VecstoreChunkStore) Delete(ctx context.Context, kbID, chunkID string) error {
	_, err := s.client.Delete(ctx, &vecstorepb.DeleteChunkRequest{
		Key: encodeKey(kbID, chunkID),
	})
	if err != nil {
		return fmt.Errorf("chunkstore: Delete(%s,%s): %w", kbID, chunkID, err)
	}
	return nil
}

// DeleteBatch implements BatchDeleter: deletes chunkIDs in bounded batches
// using vecstore's DeleteBatch RPC (single RocksDB WriteBatch per RPC).
func (s *VecstoreChunkStore) DeleteBatch(ctx context.Context, kbID string, chunkIDs []string) error {
	if len(chunkIDs) == 0 {
		return nil
	}
	for start := 0; start < len(chunkIDs); start += maxDeleteBatchSize {
		end := start + maxDeleteBatchSize
		if end > len(chunkIDs) {
			end = len(chunkIDs)
		}
		keys := make([]string, 0, end-start)
		for _, cid := range chunkIDs[start:end] {
			keys = append(keys, encodeKey(kbID, cid))
		}
		if _, err := s.client.DeleteBatch(ctx, &vecstorepb.DeleteBatchRequest{
			Keys: keys,
		}); err != nil {
			return fmt.Errorf("chunkstore: DeleteBatch(%s, n=%d): %w", kbID, len(keys), err)
		}
	}
	return nil
}

func (s *VecstoreChunkStore) DeleteByKB(ctx context.Context, kbID string) error {
	_, err := s.client.DeleteByPrefix(ctx, &vecstorepb.DeleteByPrefixRequest{
		Prefix: string(encodeKBPrefix(kbID)),
	})
	if err != nil {
		return fmt.Errorf("chunkstore: DeleteByKB(%s): %w", kbID, err)
	}
	return nil
}

// DiskUsage implements ChunkStore: asks the C++ vecstore for its RocksDB
// on-disk size.
func (s *VecstoreChunkStore) DiskUsage(ctx context.Context) (uint64, error) {
	resp, err := s.client.DiskUsage(ctx, &vecstorepb.DiskUsageRequest{})
	if err != nil {
		return 0, fmt.Errorf("chunkstore: DiskUsage: %w", err)
	}
	return resp.GetBytes(), nil
}

// FlushWAL implements ChunkStore: one round trip to the vecstore, whose handler
// runs RocksDB's FlushWAL(sync=true) and only answers once the device has
// confirmed the bytes. Called immediately before the write path's WAL COMMIT,
// so that record never becomes durable ahead of the vectors it vouches for.
//
// A failure here must fail the transaction rather than be logged and skipped: the
// caller is about to make a durable claim about data that is not durable, which
// is exactly the silent-loss window this RPC exists to close.
func (s *VecstoreChunkStore) FlushWAL(ctx context.Context) error {
	if _, err := s.client.FlushWAL(ctx, &vecstorepb.FlushWALRequest{}); err != nil {
		return fmt.Errorf("chunkstore: FlushWAL: %w", err)
	}
	return nil
}

var _ ChunkStore = (*VecstoreChunkStore)(nil)
