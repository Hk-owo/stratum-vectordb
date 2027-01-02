package versiondoc

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"sync"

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

	// commitMu guards the lazy per-KB in-memory mirror of durable commit
	// markers. Populated on first read per KB and updated strictly AFTER
	// pebble.Sync commits on CommitVersion/DeleteByVersion/DeleteByKB, keeping
	// Query freshness checks in-memory (~ns) without sacrificing durability.
	commitMu     sync.RWMutex
	commitLoaded map[string]bool
	commitCache  map[string]map[int64]struct{}
	commitMax    map[string]int64

	// kbWriteLocks serializes disk commit + cache update per KB across
	// CommitVersion/DeleteByVersion/DeleteByKB so concurrent mutations on the
	// same KB apply to PebbleDB and commitCache in the exact same order without
	// blocking read-path commitMu.RLock() callers on disk fsyncs.
	kbWriteLocks [64]sync.Mutex
}

func (v *PebbleVersionDocList) kbWriteLock(kbID string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(kbID))
	return &v.kbWriteLocks[h.Sum32()%uint32(len(v.kbWriteLocks))]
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
	return &PebbleVersionDocList{
		db:           db,
		commitLoaded: make(map[string]bool),
		commitCache:  make(map[string]map[int64]struct{}),
		commitMax:    make(map[string]int64),
	}, nil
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

// Commit-marker keys live under a disjoint namespace prefixed by EncodeString("")
// (four zero bytes). Because valid kbIDs are non-empty, their EncodeString(kbID)
// prefix never starts with four zero bytes, so commit markers are completely
// isolated from ScanDocIDs, ListDocIDs, and ListVersions scans.
func encodeCommitKBPrefix(kbID string) []byte {
	key := pebbleutil.EncodeString("")
	key = append(key, pebbleutil.EncodeString(kbID)...)
	return key
}

func encodeCommitKey(kbID string, versionID int64) []byte {
	key := encodeCommitKBPrefix(kbID)
	key = append(key, pebbleutil.EncodeVersionID(versionID)...)
	return key
}

var commitMarkerValue = []byte{1}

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

// CommitVersion implements CommitStore: atomically writes docIDs (which may be
// empty for an empty-document-set version) and the version's commit marker in
// one durable PebbleDB batch.
func (v *PebbleVersionDocList) CommitVersion(_ context.Context, kbID string, versionID int64, docIDs []string) error {
	if kbID == "" || versionID <= 0 {
		return fmt.Errorf("versiondoc: CommitVersion(%q,%d): invalid kbID or versionID", kbID, versionID)
	}
	wmu := v.kbWriteLock(kbID)
	wmu.Lock()
	defer wmu.Unlock()
	batch := v.db.NewBatch()
	defer batch.Close()
	for _, docID := range docIDs {
		if err := batch.Set(encodeVersionDocKey(kbID, versionID, docID), nil, nil); err != nil {
			return fmt.Errorf("versiondoc: CommitVersion(%s,%d): set %s: %w", kbID, versionID, docID, err)
		}
	}
	if err := batch.Set(encodeCommitKey(kbID, versionID), commitMarkerValue, nil); err != nil {
		return fmt.Errorf("versiondoc: CommitVersion(%s,%d): set commit marker: %w", kbID, versionID, err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("versiondoc: CommitVersion(%s,%d): commit: %w", kbID, versionID, err)
	}
	v.commitMu.Lock()
	if v.commitLoaded[kbID] {
		set := v.commitCache[kbID]
		if set == nil {
			set = make(map[int64]struct{})
			v.commitCache[kbID] = set
		}
		set[versionID] = struct{}{}
		if versionID > v.commitMax[kbID] {
			v.commitMax[kbID] = versionID
		}
	}
	v.commitMu.Unlock()
	return nil
}

// ensureCommitCacheLocked loads kbID's commit markers from PebbleDB into memory
// on first access. Caller must hold v.commitMu.Lock().
func (v *PebbleVersionDocList) ensureCommitCacheLocked(ctx context.Context, kbID string) error {
	if v.commitLoaded[kbID] {
		return nil
	}
	prefix := encodeCommitKBPrefix(kbID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)
	iter, err := v.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upperBound})
	if err != nil {
		return fmt.Errorf("versiondoc: load commit cache (%s): new iterator: %w", kbID, err)
	}
	defer iter.Close()

	afterPrefix := len(prefix)
	var set map[int64]struct{}
	var maxV int64
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		versionID, ok := pebbleutil.DecodeVersionID(iter.Key()[afterPrefix:])
		if !ok {
			return fmt.Errorf("versiondoc: load commit cache (%s): malformed key %q", kbID, iter.Key())
		}
		if set == nil {
			set = make(map[int64]struct{})
		}
		set[versionID] = struct{}{}
		if versionID > maxV {
			maxV = versionID
		}
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("versiondoc: load commit cache (%s): iterator error: %w", kbID, err)
	}
	v.commitCache[kbID] = set
	v.commitMax[kbID] = maxV
	v.commitLoaded[kbID] = true
	return nil
}

// HasCommittedVersion implements CommitStore: O(1) in-memory lookup backed by
// lazy per-KB loading from PebbleDB.
func (v *PebbleVersionDocList) HasCommittedVersion(ctx context.Context, kbID string, versionID int64) (bool, error) {
	if kbID == "" || versionID <= 0 {
		return false, nil
	}
	v.commitMu.RLock()
	if v.commitLoaded[kbID] {
		_, ok := v.commitCache[kbID][versionID]
		v.commitMu.RUnlock()
		return ok, nil
	}
	v.commitMu.RUnlock()

	v.commitMu.Lock()
	defer v.commitMu.Unlock()
	if err := v.ensureCommitCacheLocked(ctx, kbID); err != nil {
		return false, err
	}
	_, ok := v.commitCache[kbID][versionID]
	return ok, nil
}

// ListCommittedVersions implements CommitStore: returns all committed version
// IDs for kbID in ascending order from the per-KB cache (loaded lazily on first
// read).
func (v *PebbleVersionDocList) ListCommittedVersions(ctx context.Context, kbID string) ([]int64, error) {
	if kbID == "" {
		return nil, nil
	}
	v.commitMu.RLock()
	if v.commitLoaded[kbID] {
		set := v.commitCache[kbID]
		out := make([]int64, 0, len(set))
		for id := range set {
			out = append(out, id)
		}
		v.commitMu.RUnlock()
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out, nil
	}
	v.commitMu.RUnlock()

	v.commitMu.Lock()
	if err := v.ensureCommitCacheLocked(ctx, kbID); err != nil {
		v.commitMu.Unlock()
		return nil, err
	}
	set := v.commitCache[kbID]
	out := make([]int64, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	v.commitMu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// MaxCommittedVersion implements CommitStore: O(1) lookup of the highest
// committed version ID for kbID (0 if none).
func (v *PebbleVersionDocList) MaxCommittedVersion(ctx context.Context, kbID string) (int64, error) {
	if kbID == "" {
		return 0, nil
	}
	v.commitMu.RLock()
	if v.commitLoaded[kbID] {
		maxV := v.commitMax[kbID]
		v.commitMu.RUnlock()
		return maxV, nil
	}
	v.commitMu.RUnlock()

	v.commitMu.Lock()
	defer v.commitMu.Unlock()
	if err := v.ensureCommitCacheLocked(ctx, kbID); err != nil {
		return 0, err
	}
	return v.commitMax[kbID], nil
}

// DeleteByVersion implements VersionDocList: atomically range-deletes every
// doc entry and the commit marker for a single (kbID, versionID).
func (v *PebbleVersionDocList) DeleteByVersion(_ context.Context, kbID string, versionID int64) error {
	wmu := v.kbWriteLock(kbID)
	wmu.Lock()
	defer wmu.Unlock()
	prefix := encodeVersionPrefix(kbID, versionID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)
	if upperBound == nil {
		return fmt.Errorf("versiondoc: DeleteByVersion(%s,%d): prefix has no successor (unexpected)", kbID, versionID)
	}
	batch := v.db.NewBatch()
	defer batch.Close()
	if err := batch.DeleteRange(prefix, upperBound, nil); err != nil {
		return fmt.Errorf("versiondoc: DeleteByVersion(%s,%d): delete docs: %w", kbID, versionID, err)
	}
	if kbID != "" && versionID > 0 {
		if err := batch.Delete(encodeCommitKey(kbID, versionID), nil); err != nil {
			return fmt.Errorf("versiondoc: DeleteByVersion(%s,%d): delete commit marker: %w", kbID, versionID, err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("versiondoc: DeleteByVersion(%s,%d): commit: %w", kbID, versionID, err)
	}
	if kbID != "" && versionID > 0 {
		v.commitMu.Lock()
		if v.commitLoaded[kbID] {
			delete(v.commitCache[kbID], versionID)
			if v.commitMax[kbID] == versionID {
				var newMax int64
				for id := range v.commitCache[kbID] {
					if id > newMax {
						newMax = id
					}
				}
				v.commitMax[kbID] = newMax
			}
		}
		v.commitMu.Unlock()
	}
	return nil
}

// DeleteByKB implements VersionDocList: atomically range-deletes every doc
// entry and every commit marker for kbID across all versions.
func (v *PebbleVersionDocList) DeleteByKB(_ context.Context, kbID string) error {
	wmu := v.kbWriteLock(kbID)
	wmu.Lock()
	defer wmu.Unlock()
	prefix := encodeVDLKBPrefix(kbID)
	upperBound := pebbleutil.PrefixSuccessor(prefix)
	if upperBound == nil {
		return fmt.Errorf("versiondoc: DeleteByKB(%s): prefix has no successor (unexpected)", kbID)
	}
	batch := v.db.NewBatch()
	defer batch.Close()
	if err := batch.DeleteRange(prefix, upperBound, nil); err != nil {
		return fmt.Errorf("versiondoc: DeleteByKB(%s): delete docs: %w", kbID, err)
	}
	if kbID != "" {
		commitPrefix := encodeCommitKBPrefix(kbID)
		commitUpper := pebbleutil.PrefixSuccessor(commitPrefix)
		if commitUpper == nil {
			return fmt.Errorf("versiondoc: DeleteByKB(%s): commit prefix has no successor (unexpected)", kbID)
		}
		if err := batch.DeleteRange(commitPrefix, commitUpper, nil); err != nil {
			return fmt.Errorf("versiondoc: DeleteByKB(%s): delete commit markers: %w", kbID, err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("versiondoc: DeleteByKB(%s): commit: %w", kbID, err)
	}
	if kbID != "" {
		v.commitMu.Lock()
		delete(v.commitCache, kbID)
		delete(v.commitMax, kbID)
		delete(v.commitLoaded, kbID)
		v.commitMu.Unlock()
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
	_ CommitStore    = (*PebbleVersionDocList)(nil)
)
