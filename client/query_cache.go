package client

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "stratum/api/proto/stratum"
)

const (
	queryCacheSchemaVersion = "v1"
	defaultMaxCacheEntries  = 1024
)

// QueryCacheKey identifies an immutable versioned query result.
//
// Because MVCC version contents never mutate once committed, any query pinned
// to a concrete VersionID (> 0) with identical retrieval parameters and vector
// can be safely cached on the client side.
type QueryCacheKey struct {
	KnowledgeBaseID string
	VersionID       int64
	TopK            int32
	Threshold       *float32
	Aggregation     pb.AggregationMethod
	VectorHash      string
}

// NewQueryCacheKey builds a deterministic cache key for req pinned to versionID.
func NewQueryCacheKey(req *pb.QueryRequest, versionID int64) QueryCacheKey {
	var th *float32
	if req.Threshold != nil {
		v := req.GetThreshold()
		th = &v
	}
	return QueryCacheKey{
		KnowledgeBaseID: req.GetKnowledgeBaseId(),
		VersionID:       versionID,
		TopK:            req.GetTopK(),
		Threshold:       th,
		Aggregation:     req.GetAggregation(),
		VectorHash:      hashVector(req.GetVector()),
	}
}

// Digest returns a stable hex digest for this key, suitable as a map key or filename.
func (k QueryCacheKey) Digest() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%d|%d|%d|%s|",
		queryCacheSchemaVersion,
		k.KnowledgeBaseID,
		k.VersionID,
		k.TopK,
		int32(k.Aggregation),
		k.VectorHash,
	)
	if k.Threshold != nil {
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], math.Float32bits(*k.Threshold))
		_, _ = h.Write([]byte("t:"))
		_, _ = h.Write(buf[:])
	} else {
		_, _ = h.Write([]byte("t:none"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func hashVector(vec []float32) string {
	h := sha256.New()
	var buf [4]byte
	for _, v := range vec {
		binary.LittleEndian.PutUint32(buf[:], math.Float32bits(v))
		_, _ = h.Write(buf[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// QueryCacheStats summarizes cache occupancy and process-local hit counters.
type QueryCacheStats struct {
	Entries int   `json:"entries"`
	Bytes   int64 `json:"bytes"`
	Hits    int64 `json:"hits"`
	Misses  int64 `json:"misses"`
}

// QueryCache is the extension point for client-side caching of immutable
// versioned query results. Callers may plug in MemoryQueryCache, DiskQueryCache,
// or a custom implementation via WithQueryCache.
type QueryCache interface {
	Get(ctx context.Context, key QueryCacheKey) (*pb.QueryResponse, bool, error)
	Put(ctx context.Context, key QueryCacheKey, resp *pb.QueryResponse) error
	InvalidateKB(kbID string) error
	InvalidateVersion(kbID string, versionID int64) error
	Clear() error
	Stats() (QueryCacheStats, error)
}

// MemoryQueryCache is a lightweight in-process cache with FIFO capacity eviction.
type MemoryQueryCache struct {
	mu         sync.Mutex
	maxEntries int
	entries    map[string]memCacheEntry
	order      []string
	hits       atomic.Int64
	misses     atomic.Int64
}

type memCacheEntry struct {
	kbID      string
	versionID int64
	resp      *pb.QueryResponse
}

// NewMemoryQueryCache creates an in-process query cache bounded to maxEntries
// (<= 0 defaults to 1024).
func NewMemoryQueryCache(maxEntries int) *MemoryQueryCache {
	if maxEntries <= 0 {
		maxEntries = defaultMaxCacheEntries
	}
	return &MemoryQueryCache{
		maxEntries: maxEntries,
		entries:    make(map[string]memCacheEntry),
	}
}

func (m *MemoryQueryCache) Get(_ context.Context, key QueryCacheKey) (*pb.QueryResponse, bool, error) {
	if key.KnowledgeBaseID == "" || key.VersionID <= 0 {
		return nil, false, nil
	}
	d := key.Digest()
	m.mu.Lock()
	entry, ok := m.entries[d]
	m.mu.Unlock()
	if !ok {
		m.misses.Add(1)
		return nil, false, nil
	}
	m.hits.Add(1)
	return proto.Clone(entry.resp).(*pb.QueryResponse), true, nil
}

func (m *MemoryQueryCache) Put(_ context.Context, key QueryCacheKey, resp *pb.QueryResponse) error {
	if key.KnowledgeBaseID == "" || key.VersionID <= 0 || resp == nil {
		return nil
	}
	d := key.Digest()
	cloned := proto.Clone(resp).(*pb.QueryResponse)

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.entries[d]; !exists {
		for len(m.entries) >= m.maxEntries && len(m.order) > 0 {
			oldest := m.order[0]
			m.order = m.order[1:]
			delete(m.entries, oldest)
		}
		m.order = append(m.order, d)
	}
	m.entries[d] = memCacheEntry{
		kbID:      key.KnowledgeBaseID,
		versionID: key.VersionID,
		resp:      cloned,
	}
	return nil
}

func (m *MemoryQueryCache) InvalidateKB(kbID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, e := range m.entries {
		if e.kbID == kbID {
			delete(m.entries, k)
		}
	}
	m.compactOrderLocked()
	return nil
}

func (m *MemoryQueryCache) InvalidateVersion(kbID string, versionID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, e := range m.entries {
		if e.kbID == kbID && e.versionID == versionID {
			delete(m.entries, k)
		}
	}
	m.compactOrderLocked()
	return nil
}

func (m *MemoryQueryCache) Clear() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = make(map[string]memCacheEntry)
	m.order = nil
	return nil
}

func (m *MemoryQueryCache) Stats() (QueryCacheStats, error) {
	m.mu.Lock()
	n := len(m.entries)
	m.mu.Unlock()
	return QueryCacheStats{
		Entries: n,
		Hits:    m.hits.Load(),
		Misses:  m.misses.Load(),
	}, nil
}

func (m *MemoryQueryCache) compactOrderLocked() {
	kept := m.order[:0]
	for _, k := range m.order {
		if _, ok := m.entries[k]; ok {
			kept = append(kept, k)
		}
	}
	m.order = kept
}

// DiskQueryCache stores cached QueryResponse payloads on disk under
// <dir>/<kb_hash>/<vN>/<digest>.json using atomic temp+rename writes.
// Partitioning by KB and version keeps invalidation O(1) directory removal.
type DiskQueryCache struct {
	mu         sync.Mutex
	dir        string
	maxEntries int
	hits       atomic.Int64
	misses     atomic.Int64
}

// NewDiskQueryCache creates a disk-backed query cache rooted at dir.
func NewDiskQueryCache(dir string, maxEntries int) (*DiskQueryCache, error) {
	if maxEntries <= 0 {
		maxEntries = defaultMaxCacheEntries
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("client: create query cache dir %s: %w", dir, err)
	}
	return &DiskQueryCache{
		dir:        dir,
		maxEntries: maxEntries,
	}, nil
}

// Dir returns the cache root directory.
func (d *DiskQueryCache) Dir() string { return d.dir }

func (d *DiskQueryCache) kbDir(kbID string) string {
	// Hash kbID into a fixed safe directory name to prevent path traversal or
	// invalid path characters while remaining deterministic for invalidation.
	sum := sha256.Sum256([]byte(kbID))
	return filepath.Join(d.dir, "kb-"+hex.EncodeToString(sum[:8]))
}

func (d *DiskQueryCache) versionDir(kbID string, versionID int64) string {
	return filepath.Join(d.kbDir(kbID), "v"+strconv.FormatInt(versionID, 10))
}

func (d *DiskQueryCache) entryPath(key QueryCacheKey) string {
	return filepath.Join(d.versionDir(key.KnowledgeBaseID, key.VersionID), key.Digest()+".json")
}

func (d *DiskQueryCache) Get(_ context.Context, key QueryCacheKey) (*pb.QueryResponse, bool, error) {
	if key.KnowledgeBaseID == "" || key.VersionID <= 0 {
		return nil, false, nil
	}
	path := d.entryPath(key)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		d.misses.Add(1)
		return nil, false, nil
	}
	if err != nil {
		d.misses.Add(1)
		return nil, false, fmt.Errorf("client: read query cache %s: %w", path, err)
	}
	resp := &pb.QueryResponse{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, resp); err != nil {
		// Corrupted cache entry: remove best-effort and treat as cache miss.
		_ = os.Remove(path)
		d.misses.Add(1)
		return nil, false, nil
	}
	d.hits.Add(1)
	return resp, true, nil
}

func (d *DiskQueryCache) Put(_ context.Context, key QueryCacheKey, resp *pb.QueryResponse) error {
	if key.KnowledgeBaseID == "" || key.VersionID <= 0 || resp == nil {
		return nil
	}
	data, err := (protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}).Marshal(resp)
	if err != nil {
		return fmt.Errorf("client: marshal query cache entry: %w", err)
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	vdir := d.versionDir(key.KnowledgeBaseID, key.VersionID)
	if err := os.MkdirAll(vdir, 0o755); err != nil {
		return fmt.Errorf("client: create cache version dir: %w", err)
	}
	target := d.entryPath(key)
	tmp, err := os.CreateTemp(vdir, ".tmp-*")
	if err != nil {
		return fmt.Errorf("client: create temp cache file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("client: write temp cache file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("client: close temp cache file: %w", err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("client: rename cache file: %w", err)
	}

	d.evictIfNeededLocked()
	return nil
}

func (d *DiskQueryCache) InvalidateKB(kbID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := os.RemoveAll(d.kbDir(kbID)); err != nil {
		return fmt.Errorf("client: invalidate kb cache %s: %w", kbID, err)
	}
	return nil
}

func (d *DiskQueryCache) InvalidateVersion(kbID string, versionID int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := os.RemoveAll(d.versionDir(kbID, versionID)); err != nil {
		return fmt.Errorf("client: invalidate version cache %s/%d: %w", kbID, versionID, err)
	}
	return nil
}

func (d *DiskQueryCache) Clear() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	entries, err := os.ReadDir(d.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("client: list cache dir: %w", err)
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(d.dir, e.Name())); err != nil {
			return fmt.Errorf("client: clear cache entry %s: %w", e.Name(), err)
		}
	}
	return nil
}

func (d *DiskQueryCache) Stats() (QueryCacheStats, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	files, totalBytes, err := d.scanFilesLocked()
	if err != nil {
		return QueryCacheStats{}, err
	}
	return QueryCacheStats{
		Entries: len(files),
		Bytes:   totalBytes,
		Hits:    d.hits.Load(),
		Misses:  d.misses.Load(),
	}, nil
}

type cachedFile struct {
	path    string
	modUnix int64
}

func (d *DiskQueryCache) scanFilesLocked() ([]cachedFile, int64, error) {
	var files []cachedFile
	var totalBytes int64
	err := filepath.WalkDir(d.dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return nil
		}
		files = append(files, cachedFile{path: path, modUnix: info.ModTime().UnixNano()})
		totalBytes += info.Size()
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, nil
	}
	return files, totalBytes, err
}

func (d *DiskQueryCache) evictIfNeededLocked() {
	files, _, err := d.scanFilesLocked()
	if err != nil || len(files) <= d.maxEntries {
		return
	}
	sort.Slice(files, func(i, j int) bool { return files[i].modUnix < files[j].modUnix })
	excess := len(files) - d.maxEntries
	for i := 0; i < excess; i++ {
		_ = os.Remove(files[i].path)
	}
}
