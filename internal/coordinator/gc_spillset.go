package coordinator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/pebble"
	pebblebloom "github.com/cockroachdb/pebble/bloom"

	"stratum/internal/gcbarrier"
)

const (
	// DefaultMaxInMemMarkEntries is the default per-set in-memory entry cap
	// before a tri-color GC mark/dedup set spills to a temporary PebbleDB.
	// 256K 32-byte ChunkKeys occupy ~12 MiB of pointer-free map storage, so
	// small and medium KBs stay 100% in memory with zero temp disk I/O while
	// multi-million-chunk KBs remain strictly memory-bounded.
	DefaultMaxInMemMarkEntries = 256 * 1024

	// gcSpillDirPrefix prefixes every temporary PebbleDB directory created by
	// spilled GC mark sets so startup cleanup can safely remove crash leftovers.
	gcSpillDirPrefix = "gc-spill-"

	// spillBatchFlushSize bounds the Pebble write batch size used during
	// initial in-memory -> disk spill and steady-state inserts.
	spillBatchFlushSize = 4096
)

// CleanupStaleGCTempDirs removes any leftover temporary GC spill directories
// under tempRoot left behind by a prior crash. Safe to call when tempRoot does
// not exist or is empty.
func CleanupStaleGCTempDirs(tempRoot string) error {
	if tempRoot == "" {
		return nil
	}
	entries, err := os.ReadDir(tempRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("chunk-gc: read temp dir %s: %w", tempRoot, err)
	}
	var firstErr error
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), gcSpillDirPrefix) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(tempRoot, entry.Name())); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// openSpillPebble opens an ephemeral, memory-bounded PebbleDB under tempRoot
// (or os.TempDir() when tempRoot is empty) with WAL disabled and 10-bit Bloom
// filters so Sweep lookups on white chunks skip SSTable disk reads.
func openSpillPebble(tempRoot, label string) (*pebble.DB, *pebble.Cache, string, error) {
	if tempRoot != "" {
		if err := os.MkdirAll(tempRoot, 0o755); err != nil {
			return nil, nil, "", fmt.Errorf("chunk-gc: mkdir spill root %s: %w", tempRoot, err)
		}
	}
	dir, err := os.MkdirTemp(tempRoot, gcSpillDirPrefix+label+"-*")
	if err != nil {
		return nil, nil, "", fmt.Errorf("chunk-gc: create spill dir: %w", err)
	}

	cache := pebble.NewCache(8 << 20) // 8 MiB bounded block cache
	opts := &pebble.Options{
		Cache:        cache,
		DisableWAL:   true,
		MemTableSize: 4 << 20, // 4 MiB memtable
		Levels: []pebble.LevelOptions{
			{FilterPolicy: pebblebloom.FilterPolicy(10)},
		},
	}
	opts.EnsureDefaults()

	db, err := pebble.Open(dir, opts)
	if err != nil {
		cache.Unref()
		_ = os.RemoveAll(dir)
		return nil, nil, "", fmt.Errorf("chunk-gc: open spill pebble at %s: %w", dir, err)
	}
	return db, cache, dir, nil
}

// chunkMarkSet stores black-shaded ChunkKeys for one GC cycle. It begins as a
// pointer-free Go map[gcbarrier.ChunkKey]struct{} and transparently spills to
// an ephemeral PebbleDB once its cardinality exceeds maxInMem.
//
// Not safe for concurrent use; owned exclusively by a single GC cycle goroutine.
type chunkMarkSet struct {
	maxInMem int
	tempRoot string

	mem      map[gcbarrier.ChunkKey]struct{}
	db       *pebble.DB
	cache    *pebble.Cache
	dir      string
	pending  *pebble.Batch
	pendSize int
	count    int
	spilled  bool
}

func newChunkMarkSet(maxInMem int, tempRoot string) *chunkMarkSet {
	if maxInMem <= 0 {
		maxInMem = DefaultMaxInMemMarkEntries
	}
	return &chunkMarkSet{
		maxInMem: maxInMem,
		tempRoot: tempRoot,
		mem:      make(map[gcbarrier.ChunkKey]struct{}),
	}
}

// Add inserts key into the set, spilling to temporary PebbleDB if needed.
func (s *chunkMarkSet) Add(key gcbarrier.ChunkKey) error {
	if !s.spilled {
		if _, exists := s.mem[key]; exists {
			return nil
		}
		if len(s.mem) < s.maxInMem {
			s.mem[key] = struct{}{}
			s.count++
			return nil
		}
		if err := s.spillToDisk(); err != nil {
			return err
		}
	}
	// When spilled, avoid double-counting duplicates by checking presence
	// only if needed? Tracking exact distinct count across millions of inserts
	// via point-Get would double write cost; instead flush pending batch and
	// count via Pebble only on distinctness or check pending/db.
	// Since Add is called during Mark and Len() is informational (stats), we
	// check membership cheaply only when batch is small or accept fast blind
	// Set + exact distinctness check via Get. Actually, Bloom filter makes
	// negative Get fast; let's keep exact count accurate by checking only
	// when key is not already in DB/batch? Even better: Pebble's indexed batch
	// supports O(log B) Get in memory + Bloom-filtered DB Get, giving exact
	// Len() with minimal overhead.
	exists, err := s.containsDisk(key[:])
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	if err := s.pending.Set(key[:], nil, nil); err != nil {
		return fmt.Errorf("chunk-gc: spill chunk set: %w", err)
	}
	s.pendSize++
	s.count++
	if s.pendSize >= spillBatchFlushSize {
		return s.flushPending()
	}
	return nil
}

// Contains reports whether key is present in the mark set.
func (s *chunkMarkSet) Contains(key gcbarrier.ChunkKey) (bool, error) {
	if !s.spilled {
		_, ok := s.mem[key]
		return ok, nil
	}
	return s.containsDisk(key[:])
}

// Len returns the number of distinct keys in the mark set.
func (s *chunkMarkSet) Len() int {
	return s.count
}

// Spilled reports whether this mark set spilled to disk during the cycle.
func (s *chunkMarkSet) Spilled() bool {
	return s.spilled
}

// Flush commits any buffered writes when spilled (useful before Sweep begins).
func (s *chunkMarkSet) Flush() error {
	if !s.spilled {
		return nil
	}
	return s.flushPending()
}

// Close releases any temporary PebbleDB resources and deletes the temp dir.
func (s *chunkMarkSet) Close() error {
	var firstErr error
	if s.pending != nil {
		if err := s.pending.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.pending = nil
		s.pendSize = 0
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.db = nil
	}
	if s.cache != nil {
		s.cache.Unref()
		s.cache = nil
	}
	if s.dir != "" {
		if err := os.RemoveAll(s.dir); err != nil && firstErr == nil {
			firstErr = err
		}
		s.dir = ""
	}
	s.mem = nil
	return firstErr
}

func (s *chunkMarkSet) spillToDisk() error {
	db, cache, dir, err := openSpillPebble(s.tempRoot, "chunks")
	if err != nil {
		return err
	}
	batch := db.NewBatch()
	n := 0
	for k := range s.mem {
		if err := batch.Set(k[:], nil, nil); err != nil {
			_ = batch.Close()
			_ = db.Close()
			cache.Unref()
			_ = os.RemoveAll(dir)
			return fmt.Errorf("chunk-gc: spill chunks batch set: %w", err)
		}
		n++
		if n >= spillBatchFlushSize {
			if err := batch.Commit(pebble.NoSync); err != nil {
				_ = batch.Close()
				_ = db.Close()
				cache.Unref()
				_ = os.RemoveAll(dir)
				return fmt.Errorf("chunk-gc: spill chunks batch commit: %w", err)
			}
			batch.Reset()
			n = 0
		}
	}
	if n > 0 {
		if err := batch.Commit(pebble.NoSync); err != nil {
			_ = batch.Close()
			_ = db.Close()
			cache.Unref()
			_ = os.RemoveAll(dir)
			return fmt.Errorf("chunk-gc: spill chunks final commit: %w", err)
		}
	}
	_ = batch.Close()

	s.db = db
	s.cache = cache
	s.dir = dir
	s.pending = db.NewIndexedBatch()
	s.pendSize = 0
	s.mem = nil // release in-memory map immediately
	s.spilled = true
	return nil
}

func (s *chunkMarkSet) flushPending() error {
	if s.pending == nil || s.pendSize == 0 {
		return nil
	}
	if err := s.pending.Commit(pebble.NoSync); err != nil {
		return fmt.Errorf("chunk-gc: spill chunks commit: %w", err)
	}
	s.pending.Reset()
	s.pendSize = 0
	return nil
}

func (s *chunkMarkSet) containsDisk(key []byte) (bool, error) {
	if s.pendSize > 0 {
		_, closer, err := s.pending.Get(key)
		if err == nil {
			_ = closer.Close()
			return true, nil
		}
		if errors.Is(err, pebble.ErrNotFound) {
			// NewIndexedBatch.Get already checks both the batch and the underlying DB.
			return false, nil
		}
		return false, fmt.Errorf("chunk-gc: spill chunk pending get: %w", err)
	}
	_, closer, err := s.db.Get(key)
	if err == nil {
		_ = closer.Close()
		return true, nil
	}
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	return false, fmt.Errorf("chunk-gc: spill chunk db get: %w", err)
}

// docMarkSet deduplicates visited docIDs across live versions during Phase 1
// and Phase 2 without retaining millions of Go string pointers in heap memory.
// It uses a Go map up to maxInMem entries and spills to an ephemeral PebbleDB
// beyond that threshold.
type docMarkSet struct {
	maxInMem int
	tempRoot string

	mem      map[string]struct{}
	db       *pebble.DB
	cache    *pebble.Cache
	dir      string
	pending  *pebble.Batch
	pendSize int
	count    int
	spilled  bool
}

func newDocMarkSet(maxInMem int, tempRoot string) *docMarkSet {
	if maxInMem <= 0 {
		maxInMem = DefaultMaxInMemMarkEntries
	}
	return &docMarkSet{
		maxInMem: maxInMem,
		tempRoot: tempRoot,
		mem:      make(map[string]struct{}),
	}
}

// Add inserts docID and reports whether it was newly added (true) or already
// present (false).
func (s *docMarkSet) Add(docID string) (added bool, err error) {
	if !s.spilled {
		if _, exists := s.mem[docID]; exists {
			return false, nil
		}
		if len(s.mem) < s.maxInMem {
			s.mem[docID] = struct{}{}
			s.count++
			return true, nil
		}
		if err := s.spillToDisk(); err != nil {
			return false, err
		}
	}
	key := []byte(docID)
	exists, err := s.containsDisk(key)
	if err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}
	if err := s.pending.Set(key, nil, nil); err != nil {
		return false, fmt.Errorf("chunk-gc: spill doc set: %w", err)
	}
	s.pendSize++
	s.count++
	if s.pendSize >= spillBatchFlushSize {
		if err := s.flushPending(); err != nil {
			return false, err
		}
	}
	return true, nil
}

// Len returns the number of distinct docIDs seen.
func (s *docMarkSet) Len() int {
	return s.count
}

// Spilled reports whether this doc dedup set spilled to disk.
func (s *docMarkSet) Spilled() bool {
	return s.spilled
}

// Close releases temporary PebbleDB resources and deletes the temp directory.
func (s *docMarkSet) Close() error {
	var firstErr error
	if s.pending != nil {
		if err := s.pending.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.pending = nil
		s.pendSize = 0
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.db = nil
	}
	if s.cache != nil {
		s.cache.Unref()
		s.cache = nil
	}
	if s.dir != "" {
		if err := os.RemoveAll(s.dir); err != nil && firstErr == nil {
			firstErr = err
		}
		s.dir = ""
	}
	s.mem = nil
	return firstErr
}

func (s *docMarkSet) spillToDisk() error {
	db, cache, dir, err := openSpillPebble(s.tempRoot, "docs")
	if err != nil {
		return err
	}
	batch := db.NewBatch()
	n := 0
	for d := range s.mem {
		if err := batch.Set([]byte(d), nil, nil); err != nil {
			_ = batch.Close()
			_ = db.Close()
			cache.Unref()
			_ = os.RemoveAll(dir)
			return fmt.Errorf("chunk-gc: spill docs batch set: %w", err)
		}
		n++
		if n >= spillBatchFlushSize {
			if err := batch.Commit(pebble.NoSync); err != nil {
				_ = batch.Close()
				_ = db.Close()
				cache.Unref()
				_ = os.RemoveAll(dir)
				return fmt.Errorf("chunk-gc: spill docs batch commit: %w", err)
			}
			batch.Reset()
			n = 0
		}
	}
	if n > 0 {
		if err := batch.Commit(pebble.NoSync); err != nil {
			_ = batch.Close()
			_ = db.Close()
			cache.Unref()
			_ = os.RemoveAll(dir)
			return fmt.Errorf("chunk-gc: spill docs final commit: %w", err)
		}
	}
	_ = batch.Close()

	s.db = db
	s.cache = cache
	s.dir = dir
	s.pending = db.NewIndexedBatch()
	s.pendSize = 0
	s.mem = nil
	s.spilled = true
	return nil
}

func (s *docMarkSet) flushPending() error {
	if s.pending == nil || s.pendSize == 0 {
		return nil
	}
	if err := s.pending.Commit(pebble.NoSync); err != nil {
		return fmt.Errorf("chunk-gc: spill docs commit: %w", err)
	}
	s.pending.Reset()
	s.pendSize = 0
	return nil
}

func (s *docMarkSet) containsDisk(key []byte) (bool, error) {
	if s.pendSize > 0 {
		_, closer, err := s.pending.Get(key)
		if err == nil {
			_ = closer.Close()
			return true, nil
		}
		if errors.Is(err, pebble.ErrNotFound) {
			// NewIndexedBatch.Get already checks both the batch and the underlying DB.
			return false, nil
		}
		return false, fmt.Errorf("chunk-gc: spill doc pending get: %w", err)
	}
	_, closer, err := s.db.Get(key)
	if err == nil {
		_ = closer.Close()
		return true, nil
	}
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	return false, fmt.Errorf("chunk-gc: spill doc db get: %w", err)
}
