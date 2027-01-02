package chunkdoc

import (
	"bytes"
	"context"
	"fmt"

	"github.com/cockroachdb/pebble"

	"stratum/internal/pebbleutil"
)

// PebbleChunkDocMapper is the real, disk-persistent ChunkDocMapper
// implementation, backed by PebbleDB. Key layout (see
// docs/参考/历史/Stratum_设计文档v10.md "chunk-doc 映射"):
//
//	forward: 'F' + EncodeString(kbID) + EncodeString(chunkID) + EncodeString(docID)
//	reverse: 'R' + EncodeString(kbID) + EncodeString(docID) + EncodeString(chunkID)
//
// Both directions live in the same PebbleDB instance under a one-byte
// direction tag prefix, so a single Write call can update both with one
// batch. Values are empty (presence in the keyspace is the only
// information carried).
type PebbleChunkDocMapper struct {
	db *pebble.DB
}

const (
	dirForward byte = 'F'
	dirReverse byte = 'R'
)

// NewPebbleChunkDocMapper opens (creating if necessary) a PebbleDB
// database at path and wraps it as a ChunkDocMapper.
func NewPebbleChunkDocMapper(path string) (*PebbleChunkDocMapper, error) {
	return NewPebbleChunkDocMapperWithCache(path, nil)
}

// NewPebbleChunkDocMapperWithCache opens a PebbleDB database at path sharing
// cache when non-nil.
func NewPebbleChunkDocMapperWithCache(path string, cache *pebble.Cache) (*PebbleChunkDocMapper, error) {
	opts := &pebble.Options{}
	if cache != nil {
		opts.Cache = cache
	}
	db, err := pebble.Open(path, opts)
	if err != nil {
		return nil, fmt.Errorf("chunkdoc: open PebbleDB at %s: %w", path, err)
	}
	return &PebbleChunkDocMapper{db: db}, nil
}

// Close releases the underlying PebbleDB handle.
func (m *PebbleChunkDocMapper) Close() error {
	return m.db.Close()
}

// DB returns the underlying *pebble.DB handle. Used by the data-sync
// leader handler.
func (m *PebbleChunkDocMapper) DB() *pebble.DB { return m.db }

func encodeForwardKey(kbID, chunkID, docID string) []byte {
	key := []byte{dirForward}
	key = append(key, pebbleutil.EncodeString(kbID)...)
	key = append(key, pebbleutil.EncodeString(chunkID)...)
	key = append(key, pebbleutil.EncodeString(docID)...)
	return key
}

func encodeForwardPrefix(kbID, chunkID string) []byte {
	key := []byte{dirForward}
	key = append(key, pebbleutil.EncodeString(kbID)...)
	key = append(key, pebbleutil.EncodeString(chunkID)...)
	return key
}

func encodeReverseKey(kbID, docID, chunkID string) []byte {
	key := []byte{dirReverse}
	key = append(key, pebbleutil.EncodeString(kbID)...)
	key = append(key, pebbleutil.EncodeString(docID)...)
	key = append(key, pebbleutil.EncodeString(chunkID)...)
	return key
}

func encodeReversePrefix(kbID, docID string) []byte {
	key := []byte{dirReverse}
	key = append(key, pebbleutil.EncodeString(kbID)...)
	key = append(key, pebbleutil.EncodeString(docID)...)
	return key
}

// encodeKBPrefix returns the prefix matching every forward or reverse key
// for kbID under the given direction tag.
func encodeKBPrefix(dir byte, kbID string) []byte {
	key := []byte{dir}
	key = append(key, pebbleutil.EncodeString(kbID)...)
	return key
}

// Write implements ChunkDocMapper: writes the forward and reverse entries
// for (kbID, chunkID, docID) together in a single batch so they can never
// diverge. Idempotent: PebbleDB Set on an already-present key is a no-op
// in effect (same empty value).
func (m *PebbleChunkDocMapper) Write(_ context.Context, kbID, chunkID, docID string) error {
	batch := m.db.NewBatch()
	defer batch.Close()

	if err := batch.Set(encodeForwardKey(kbID, chunkID, docID), nil, nil); err != nil {
		return fmt.Errorf("chunkdoc: Write(%s,%s,%s): forward Set: %w", kbID, chunkID, docID, err)
	}
	if err := batch.Set(encodeReverseKey(kbID, docID, chunkID), nil, nil); err != nil {
		return fmt.Errorf("chunkdoc: Write(%s,%s,%s): reverse Set: %w", kbID, chunkID, docID, err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("chunkdoc: Write(%s,%s,%s): commit: %w", kbID, chunkID, docID, err)
	}
	return nil
}

// ListDocIDs implements ChunkDocMapper: forward-prefix-scans for all
// document IDs associated with chunkID within kbID.
func (m *PebbleChunkDocMapper) ListDocIDs(_ context.Context, kbID, chunkID string) ([]string, error) {
	prefix := encodeForwardPrefix(kbID, chunkID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)

	iter, err := m.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upperBound})
	if err != nil {
		return nil, fmt.Errorf("chunkdoc: ListDocIDs(%s,%s): new iterator: %w", kbID, chunkID, err)
	}
	defer iter.Close()

	var docIDs []string
	for iter.First(); iter.Valid(); iter.Next() {
		docID, err := decodeSuffixString(iter.Key(), prefix)
		if err != nil {
			return nil, fmt.Errorf("chunkdoc: ListDocIDs(%s,%s): %w", kbID, chunkID, err)
		}
		docIDs = append(docIDs, docID)
	}
	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("chunkdoc: ListDocIDs(%s,%s): iterator error: %w", kbID, chunkID, err)
	}
	return docIDs, nil
}

// WriteMany implements ChunkDocMapper: the forward and reverse entries for one
// document and all of its chunks, in one batch and one durable commit.
//
// Why: a document maps to several chunks, and the write path recorded those
// mappings one Write per chunk — one durable commit each. The rows for one
// document arrive together and are idempotent, so batching them is the smallest
// safe unit, and it is what removes the per-chunk commit.
func (m *PebbleChunkDocMapper) WriteMany(_ context.Context, kbID, docID string, chunkIDs []string) error {
	if len(chunkIDs) == 0 {
		return nil
	}
	batch := m.db.NewBatch()
	defer batch.Close()

	for _, chunkID := range chunkIDs {
		if err := batch.Set(encodeForwardKey(kbID, chunkID, docID), nil, nil); err != nil {
			return fmt.Errorf("chunkdoc: WriteMany(%s,%s): forward Set %s: %w", kbID, docID, chunkID, err)
		}
		if err := batch.Set(encodeReverseKey(kbID, docID, chunkID), nil, nil); err != nil {
			return fmt.Errorf("chunkdoc: WriteMany(%s,%s): reverse Set %s: %w", kbID, docID, chunkID, err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("chunkdoc: WriteMany(%s,%s): commit: %w", kbID, docID, err)
	}
	return nil
}

// ListChunkIDs implements ChunkDocMapper: forward-prefix-scans kbID's
// entire keyspace (dirForward + kbID) and returns every distinct chunkID,
// de-duplicated. Consecutive keys sharing a chunkID (same chunk mapped to
// multiple documents) are adjacent in key order, so de-dup only needs to
// compare against the previously emitted chunkID.
func (m *PebbleChunkDocMapper) ListChunkIDs(ctx context.Context, kbID string) ([]string, error) {
	var out []string
	err := m.ScanChunkIDs(ctx, kbID, func(chunkID string) error {
		out = append(out, chunkID)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ScanChunkIDs implements ChunkScanner: forward-prefix-scans kbID and streams
// every distinct chunk ID to fn in O(1) memory.
func (m *PebbleChunkDocMapper) ScanChunkIDs(ctx context.Context, kbID string, fn func(chunkID string) error) error {
	prefix := []byte{dirForward}
	prefix = append(prefix, pebbleutil.EncodeString(kbID)...)
	upperBound := pebbleutil.PrefixSuccessor(prefix)

	iter, err := m.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upperBound})
	if err != nil {
		return fmt.Errorf("chunkdoc: ScanChunkIDs(%s): new iterator: %w", kbID, err)
	}
	defer iter.Close()

	var prev string
	hasPrev := false
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunkID, err := decodeSuffixString(iter.Key(), prefix)
		if err != nil {
			return fmt.Errorf("chunkdoc: ScanChunkIDs(%s): %w", kbID, err)
		}
		if !hasPrev || chunkID != prev {
			prev = chunkID
			hasPrev = true
			if err := fn(chunkID); err != nil {
				return err
			}
		}
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("chunkdoc: ScanChunkIDs(%s): iterator error: %w", kbID, err)
	}
	return nil
}

// ScanChunkIDsByDocs implements ChunkScanner: reverse-scans each document in
// docIDs with a single reused Pebble iterator and streams mapped chunk IDs to
// fn without allocating a seen map or output slice.
func (m *PebbleChunkDocMapper) ScanChunkIDsByDocs(ctx context.Context, kbID string, docIDs []string, fn func(chunkID string) error) error {
	if len(docIDs) == 0 {
		return nil
	}
	iter, err := m.db.NewIter(nil)
	if err != nil {
		return fmt.Errorf("chunkdoc: ScanChunkIDsByDocs(%s): new iterator: %w", kbID, err)
	}
	defer iter.Close()

	for _, docID := range docIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		prefix := encodeReversePrefix(kbID, docID)
		for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := iter.Key()
			if !bytes.HasPrefix(key, prefix) {
				break
			}
			chunkID, decErr := decodeSuffixString(key, prefix)
			if decErr != nil {
				return fmt.Errorf("chunkdoc: ScanChunkIDsByDocs(%s): %w", kbID, decErr)
			}
			if err := fn(chunkID); err != nil {
				return err
			}
		}
		if iterErr := iter.Error(); iterErr != nil {
			return fmt.Errorf("chunkdoc: ScanChunkIDsByDocs(%s): iterator error for doc %s: %w", kbID, docID, iterErr)
		}
	}
	return nil
}

// ListChunkIDsByDocs implements ChunkDocMapper: reverse-prefix-scans each
// docID in turn, merging and de-duplicating the resulting chunk IDs.
//
// ONE iterator serves the whole batch, SeekGE'd per document. It used to build an
// iterator per docID — and the caller passes a version's entire document set, so a
// large version paid thousands of iterator allocations for what is thousands of
// seeks' worth of work (M9 of docs/参考/code-review-2026-09-24.md). Nothing about the
// scan needs a fresh iterator: the prefixes are disjoint, and SeekGE positions the
// same one at each in turn. The upper bound is checked by hand (HasPrefix) because
// it differs per document, which is why this cannot use IterOptions bounds.
func (m *PebbleChunkDocMapper) ListChunkIDsByDocs(ctx context.Context, kbID string, docIDs []string) ([]string, error) {
	chunkIDs, _, err := m.scanChunksByDocs(ctx, kbID, docIDs, false)
	return chunkIDs, err
}

// MapChunksByDocs implements ChunkDocBatchMapper: scans each document's reverse
// prefix once using a single Pebble iterator and builds both the deduplicated
// chunk list and the ascending chunk -> []docIdx inverted map.
func (m *PebbleChunkDocMapper) MapChunksByDocs(ctx context.Context, kbID string, docIDs []string) ([]string, map[string][]uint32, error) {
	return m.scanChunksByDocs(ctx, kbID, docIDs, true)
}

func (m *PebbleChunkDocMapper) scanChunksByDocs(_ context.Context, kbID string, docIDs []string, buildMap bool) ([]string, map[string][]uint32, error) {
	if len(docIDs) == 0 {
		if buildMap {
			return nil, map[string][]uint32{}, nil
		}
		return nil, nil, nil
	}
	seen := make(map[string]struct{})
	var out []string
	var chunkToDocs map[string][]uint32
	if buildMap {
		chunkToDocs = make(map[string][]uint32)
	}

	iter, err := m.db.NewIter(nil)
	if err != nil {
		return nil, nil, fmt.Errorf("chunkdoc: ListChunkIDsByDocs(%s): new iterator: %w", kbID, err)
	}
	defer iter.Close()

	for i, docID := range docIDs {
		prefix := encodeReversePrefix(kbID, docID)
		docIdx := uint32(i)

		for iter.SeekGE(prefix); iter.Valid(); iter.Next() {
			key := iter.Key()
			if !bytes.HasPrefix(key, prefix) {
				break // moved past this document's entries
			}
			chunkID, decErr := decodeSuffixString(key, prefix)
			if decErr != nil {
				return nil, nil, fmt.Errorf("chunkdoc: ListChunkIDsByDocs(%s): %w", kbID, decErr)
			}
			if _, ok := seen[chunkID]; !ok {
				seen[chunkID] = struct{}{}
				out = append(out, chunkID)
			}
			if buildMap {
				docs := chunkToDocs[chunkID]
				if len(docs) == 0 || docs[len(docs)-1] != docIdx {
					chunkToDocs[chunkID] = append(docs, docIdx)
				}
			}
		}
		if iterErr := iter.Error(); iterErr != nil {
			return nil, nil, fmt.Errorf("chunkdoc: ListChunkIDsByDocs(%s): iterator error for doc %s: %w", kbID, docID, iterErr)
		}
	}
	return out, chunkToDocs, nil
}

// DeleteByKB implements ChunkDocMapper: range-deletes every forward and
// reverse entry for kbID.
func (m *PebbleChunkDocMapper) DeleteByKB(_ context.Context, kbID string) error {
	for _, dir := range []byte{dirForward, dirReverse} {
		prefix := encodeKBPrefix(dir, kbID)
		upperBound := pebbleutil.PrefixSuccessor(prefix)
		if upperBound == nil {
			return fmt.Errorf("chunkdoc: DeleteByKB(%s): prefix has no successor (unexpected)", kbID)
		}
		if err := m.db.DeleteRange(prefix, upperBound, pebble.Sync); err != nil {
			return fmt.Errorf("chunkdoc: DeleteByKB(%s): %w", kbID, err)
		}
	}
	return nil
}

// DeleteByDoc implements ChunkDocMapper: removes every forward and reverse
// entry mentioning docID within kbID. Unlike DeleteByKB, this cannot be a
// single range delete (the forward entries for docID are scattered across
// many different chunkID prefixes), so it first reverse-scans to find
// every chunkID referencing docID, then deletes the corresponding forward
// entry for each, plus the entire reverse range for docID.
func (m *PebbleChunkDocMapper) DeleteByDoc(_ context.Context, kbID, docID string) error {
	reversePrefix := encodeReversePrefix(kbID, docID)
	reverseUpperBound := pebbleutil.PrefixSuccessor(reversePrefix)

	iter, err := m.db.NewIter(&pebble.IterOptions{LowerBound: reversePrefix, UpperBound: reverseUpperBound})
	if err != nil {
		return fmt.Errorf("chunkdoc: DeleteByDoc(%s,%s): new iterator: %w", kbID, docID, err)
	}

	var chunkIDs []string
	for iter.First(); iter.Valid(); iter.Next() {
		chunkID, decErr := decodeSuffixString(iter.Key(), reversePrefix)
		if decErr != nil {
			iter.Close()
			return fmt.Errorf("chunkdoc: DeleteByDoc(%s,%s): %w", kbID, docID, decErr)
		}
		chunkIDs = append(chunkIDs, chunkID)
	}
	iterErr := iter.Error()
	iter.Close()
	if iterErr != nil {
		return fmt.Errorf("chunkdoc: DeleteByDoc(%s,%s): iterator error: %w", kbID, docID, iterErr)
	}

	batch := m.db.NewBatch()
	defer batch.Close()

	for _, chunkID := range chunkIDs {
		if err := batch.Delete(encodeForwardKey(kbID, chunkID, docID), nil); err != nil {
			return fmt.Errorf("chunkdoc: DeleteByDoc(%s,%s): delete forward entry for chunk %s: %w", kbID, docID, chunkID, err)
		}
	}
	if reverseUpperBound != nil {
		if err := batch.DeleteRange(reversePrefix, reverseUpperBound, nil); err != nil {
			return fmt.Errorf("chunkdoc: DeleteByDoc(%s,%s): delete reverse range: %w", kbID, docID, err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("chunkdoc: DeleteByDoc(%s,%s): commit: %w", kbID, docID, err)
	}
	return nil
}

// DeleteMapping implements ChunkDocMapper: one (chunkID, docID) pair, both
// directions, one durable commit.
//
// Both directions go in the same batch for the same reason Write does: a forward
// entry without its reverse is a document whose chunk is invisible to the build
// path, and a reverse entry without its forward is a chunk whose documents are
// invisible to the query path. Deleting one side only would trade one leak for
// another.
func (m *PebbleChunkDocMapper) DeleteMapping(_ context.Context, kbID, chunkID, docID string) error {
	batch := m.db.NewBatch()
	defer batch.Close()

	if err := batch.Delete(encodeForwardKey(kbID, chunkID, docID), nil); err != nil {
		return fmt.Errorf("chunkdoc: DeleteMapping(%s,%s,%s): delete forward entry: %w", kbID, chunkID, docID, err)
	}
	if err := batch.Delete(encodeReverseKey(kbID, docID, chunkID), nil); err != nil {
		return fmt.Errorf("chunkdoc: DeleteMapping(%s,%s,%s): delete reverse entry: %w", kbID, chunkID, docID, err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("chunkdoc: DeleteMapping(%s,%s,%s): commit: %w", kbID, chunkID, docID, err)
	}
	return nil
}

// decodeSuffixString strips prefix from key and decodes the remaining
// bytes as a single EncodeString-encoded string (the final component of
// either a forward or reverse key).
func decodeSuffixString(key, prefix []byte) (string, error) {
	if len(key) < len(prefix) {
		return "", fmt.Errorf("chunkdoc: key shorter than expected prefix")
	}
	suffix := key[len(prefix):]
	if len(suffix) < 4 {
		return "", fmt.Errorf("chunkdoc: corrupt key: suffix too short for length prefix")
	}
	strLen := int(suffix[0])<<24 | int(suffix[1])<<16 | int(suffix[2])<<8 | int(suffix[3])
	if len(suffix) < 4+strLen {
		return "", fmt.Errorf("chunkdoc: corrupt key: declared string length exceeds available bytes")
	}
	return string(suffix[4 : 4+strLen]), nil
}

var (
	_ ChunkDocMapper      = (*PebbleChunkDocMapper)(nil)
	_ ChunkDocBatchMapper = (*PebbleChunkDocMapper)(nil)
	_ ChunkScanner        = (*PebbleChunkDocMapper)(nil)
)
