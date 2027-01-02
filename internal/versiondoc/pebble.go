package versiondoc

import (
	"context"
	"fmt"
	"math"

	"github.com/cockroachdb/pebble"

	"stratum/internal/pebbleutil"
)

// PebbleVersionDocList is the real, disk-persistent VersionDocList
// implementation, backed by PebbleDB. Key layout (see
// docs/参考/历史/Stratum_设计文档v10.md "版本文档列表"):
//
//	EncodeString(kbID) + EncodeVersionID(versionID) + EncodeString(docID)
//
// Values are empty; presence in the keyspace is the only information
// carried.
type PebbleVersionDocList struct {
	db *pebble.DB
}

// NewPebbleVersionDocList opens (creating if necessary) a PebbleDB
// database at path and wraps it as a VersionDocList.
func NewPebbleVersionDocList(path string) (*PebbleVersionDocList, error) {
	return NewPebbleVersionDocListWithCache(path, nil)
}

// NewPebbleVersionDocListWithCache opens a PebbleDB database at path sharing
// cache when non-nil.
func NewPebbleVersionDocListWithCache(path string, cache *pebble.Cache) (*PebbleVersionDocList, error) {
	opts := &pebble.Options{}
	if cache != nil {
		opts.Cache = cache
	}
	db, err := pebble.Open(path, opts)
	if err != nil {
		return nil, fmt.Errorf("versiondoc: open PebbleDB at %s: %w", path, err)
	}
	return &PebbleVersionDocList{db: db}, nil
}

// Close releases the underlying PebbleDB handle.
func (v *PebbleVersionDocList) Close() error {
	return v.db.Close()
}

// DB returns the underlying *pebble.DB handle. Used by the data-sync
// leader handler.
func (v *PebbleVersionDocList) DB() *pebble.DB { return v.db }

func encodeVersionDocKey(kbID string, versionID int64, docID string) []byte {
	key := pebbleutil.EncodeString(kbID)
	key = append(key, pebbleutil.EncodeVersionID(versionID)...)
	key = append(key, pebbleutil.EncodeString(docID)...)
	return key
}

func encodeVersionPrefix(kbID string, versionID int64) []byte {
	key := pebbleutil.EncodeString(kbID)
	key = append(key, pebbleutil.EncodeVersionID(versionID)...)
	return key
}

func encodeVDLKBPrefix(kbID string) []byte {
	return pebbleutil.EncodeString(kbID)
}

// Write implements VersionDocList. Idempotent: Set on an already-present
// key (same empty value) is a no-op in effect.
func (v *PebbleVersionDocList) Write(_ context.Context, kbID string, versionID int64, docID string) error {
	key := encodeVersionDocKey(kbID, versionID, docID)
	if err := v.db.Set(key, nil, pebble.Sync); err != nil {
		return fmt.Errorf("versiondoc: Write(%s,%d,%s): %w", kbID, versionID, docID, err)
	}
	return nil
}

// WriteMany implements VersionDocList: the whole set in one batch, one commit.
//
// Why it exists: writeVersionDocList writes a version's FULL document-ID set, and
// it used to go in one Write per docID — one durable commit each. On the 3+3
// cluster that was 0.42 ms per document, 423 ms for a 1,000-document batch, 29% of
// the version's whole storage write, and every replica pays it because every
// replica runs the same transaction. The writes are idempotent, so committing the
// batch again after a partial failure is safe.
func (v *PebbleVersionDocList) WriteMany(_ context.Context, kbID string, versionID int64, docIDs []string) error {
	if len(docIDs) == 0 {
		return nil
	}
	batch := v.db.NewBatch()
	defer batch.Close()
	for _, docID := range docIDs {
		if err := batch.Set(encodeVersionDocKey(kbID, versionID, docID), nil, nil); err != nil {
			return fmt.Errorf("versiondoc: WriteMany(%s,%d): set %s: %w", kbID, versionID, docID, err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("versiondoc: WriteMany(%s,%d): commit: %w", kbID, versionID, err)
	}
	return nil
}

// ListDocIDs implements VersionDocList: prefix-scans by kbID + versionID
// and returns every document ID belonging to that version.
func (v *PebbleVersionDocList) ListDocIDs(ctx context.Context, kbID string, versionID int64) ([]string, error) {
	var docIDs []string
	err := v.ScanDocIDs(ctx, kbID, versionID, func(docID string) error {
		docIDs = append(docIDs, docID)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return docIDs, nil
}

// ScanDocIDs implements DocIDScanner: streams every document ID belonging to
// (kbID, versionID) to fn without materializing the full slice in memory.
func (v *PebbleVersionDocList) ScanDocIDs(ctx context.Context, kbID string, versionID int64, fn func(docID string) error) error {
	prefix := encodeVersionPrefix(kbID, versionID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)

	iter, err := v.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upperBound})
	if err != nil {
		return fmt.Errorf("versiondoc: ScanDocIDs(%s,%d): new iterator: %w", kbID, versionID, err)
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		docID, decErr := decodeVDLSuffixString(iter.Key(), prefix)
		if decErr != nil {
			return fmt.Errorf("versiondoc: ScanDocIDs(%s,%d): %w", kbID, versionID, decErr)
		}
		if err := fn(docID); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("versiondoc: ScanDocIDs(%s,%d): iterator error: %w", kbID, versionID, err)
	}
	return nil
}

// ListVersions implements VersionDocList: prefix-scans by kbID and returns the
// DISTINCT version ids that still hold at least one document, ascending.
//
// One SeekGE per version, not a Next over every entry. Version ids are
// big-endian encoded, so byte order is numeric order and all entries of one
// version are contiguous — which is what lets the NEXT version be found by
// seeking to prefix + versionID + 1 instead of walking the doc ids in between.
//
// Measured on 1000 versions x 1000 documents (1M entries): 3.5 ms against
// 67 ms for the entry-by-entry walk. The walk is not merely slower, it is
// slower in a different variable: its cost follows the ENTRY count while this
// one follows the VERSION count, and every version stores its full document
// set — so "documents per version" is the knowledge base's document count, and
// the product is what the walk pays for.
//
// The walk does win one regime, and it is worth knowing where: at roughly 50
// documents per version the two cross over (a SeekGE re-locates in the LSM,
// while Next advances an already-decoded block), so a knowledge base smaller
// than that — a handful of documents per version — is still cheaper to scan
// entry by entry. Real knowledge bases are orders of magnitude past it.
func (v *PebbleVersionDocList) ListVersions(_ context.Context, kbID string) ([]int64, error) {
	prefix := encodeVDLKBPrefix(kbID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)

	iter, err := v.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upperBound})
	if err != nil {
		return nil, fmt.Errorf("versiondoc: ListVersions(%s): new iterator: %w", kbID, err)
	}
	defer iter.Close()

	afterPrefix := len(prefix)
	var out []int64
	seekKey := make([]byte, 0, len(prefix)+8)
	for next := int64(1); ; {
		seekKey = append(seekKey[:0], prefix...)
		seekKey = append(seekKey, pebbleutil.EncodeVersionID(next)...)
		if !iter.SeekGE(seekKey) {
			break
		}
		versionID, ok := pebbleutil.DecodeVersionID(iter.Key()[afterPrefix:])
		if !ok {
			return nil, fmt.Errorf("versiondoc: ListVersions(%s): malformed key %q", kbID, iter.Key())
		}
		out = append(out, versionID)
		if versionID == math.MaxInt64 {
			// Only reachable if an id ever gets that far; the loop below would
			// wrap to a negative seek target and spin.
			break
		}
		next = versionID + 1
	}
	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("versiondoc: ListVersions(%s): iterator error: %w", kbID, err)
	}
	return out, nil
}

// DeleteByVersion implements VersionDocList: range-deletes every entry for
// a single (kbID, versionID).
func (v *PebbleVersionDocList) DeleteByVersion(_ context.Context, kbID string, versionID int64) error {
	prefix := encodeVersionPrefix(kbID, versionID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)
	if upperBound == nil {
		return fmt.Errorf("versiondoc: DeleteByVersion(%s,%d): prefix has no successor (unexpected)", kbID, versionID)
	}
	if err := v.db.DeleteRange(prefix, upperBound, pebble.Sync); err != nil {
		return fmt.Errorf("versiondoc: DeleteByVersion(%s,%d): %w", kbID, versionID, err)
	}
	return nil
}

// DeleteByKB implements VersionDocList: range-deletes every entry for
// kbID across all versions.
func (v *PebbleVersionDocList) DeleteByKB(_ context.Context, kbID string) error {
	prefix := encodeVDLKBPrefix(kbID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)
	if upperBound == nil {
		return fmt.Errorf("versiondoc: DeleteByKB(%s): prefix has no successor (unexpected)", kbID)
	}
	if err := v.db.DeleteRange(prefix, upperBound, pebble.Sync); err != nil {
		return fmt.Errorf("versiondoc: DeleteByKB(%s): %w", kbID, err)
	}
	return nil
}

// decodeVDLSuffixString strips prefix from key and decodes the remaining
// bytes as a single EncodeString-encoded string (the docID component of a
// version-doc key).
func decodeVDLSuffixString(key, prefix []byte) (string, error) {
	if len(key) < len(prefix) {
		return "", fmt.Errorf("versiondoc: key shorter than expected prefix")
	}
	suffix := key[len(prefix):]
	if len(suffix) < 4 {
		return "", fmt.Errorf("versiondoc: corrupt key: suffix too short for length prefix")
	}
	strLen := int(suffix[0])<<24 | int(suffix[1])<<16 | int(suffix[2])<<8 | int(suffix[3])
	if len(suffix) < 4+strLen {
		return "", fmt.Errorf("versiondoc: corrupt key: declared string length exceeds available bytes")
	}
	return string(suffix[4 : 4+strLen]), nil
}

var (
	_ VersionDocList = (*PebbleVersionDocList)(nil)
	_ DocIDScanner   = (*PebbleVersionDocList)(nil)
)
