// Package versionview provides an immutable per-version read view combining a
// version's verified document-ID set and its compact chunk -> []docIdx
// inverted index, backed by a three-tier cache: L0 (in-memory LRU), L1
// (checksummed local .vview sidecars), and L2 (authoritative PebbleDB lookup).
package versionview

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"sort"
)

// HitSource identifies which cache tier satisfied a Lookup call.
type HitSource string

const (
	HitNone HitSource = "none"
	HitL0   HitSource = "l0"
	HitL1   HitSource = "l1"
	HitL2   HitSource = "l2"
)

// Stats reports current residency and cumulative hit/eviction counts of a Store.
type Stats struct {
	Entries   int
	MemBytes  int64
	L0Hits    uint64
	L1Hits    uint64
	L2Builds  uint64
	Evictions uint64
}

// View is an immutable read snapshot of one version's document set and
// inverted chunk-to-document index. All internal tables use pointer-free flat
// slices to minimize heap overhead and Go GC scanning.
type View struct {
	DocIDSetHash string
	MemBytes     int64

	docData    []byte
	docOffsets []uint32

	hexMode        bool
	hexKeys        [][32]byte
	rawKeyData     []byte
	rawKeyOffsets  []uint32
	postings       []uint32
	postingOffsets []uint32
}

// DocCount returns the number of documents in this version view.
func (v *View) DocCount() int {
	if v == nil || len(v.docOffsets) <= 1 {
		return 0
	}
	return len(v.docOffsets) - 1
}

// DocID returns the document ID at sorted index idx.
func (v *View) DocID(idx uint32) string {
	start := v.docOffsets[idx]
	end := v.docOffsets[idx+1]
	return string(v.docData[start:end])
}

// DocIDsSlice returns a newly allocated slice of all sorted document IDs.
// Intended for diagnostics and tests; production read paths should use DocCount/DocID.
func (v *View) DocIDsSlice() []string {
	n := v.DocCount()
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = v.DocID(uint32(i))
	}
	return out
}

// ChunkCount returns the number of distinct chunk IDs indexed in this view.
func (v *View) ChunkCount() int {
	if v == nil {
		return 0
	}
	if v.hexMode {
		return len(v.hexKeys)
	}
	if len(v.rawKeyOffsets) <= 1 {
		return 0
	}
	return len(v.rawKeyOffsets) - 1
}

// LookupChunk returns the sorted document indices mapped to chunkID, or nil if absent.
// The returned slice uses a 3-index cap so callers cannot append into shared storage.
func (v *View) LookupChunk(chunkID string) []uint32 {
	n := v.ChunkCount()
	if n == 0 {
		return nil
	}
	if v.hexMode {
		var key [32]byte
		if !tryDecodeHex32(chunkID, &key) {
			return nil
		}
		idx := sort.Search(n, func(i int) bool {
			return bytes.Compare(v.hexKeys[i][:], key[:]) >= 0
		})
		if idx >= n || v.hexKeys[idx] != key {
			return nil
		}
		start, end := v.postingOffsets[idx], v.postingOffsets[idx+1]
		return v.postings[start:end:end]
	}
	idx := sort.Search(n, func(i int) bool {
		return compareBytesString(v.rawKeyData[v.rawKeyOffsets[i]:v.rawKeyOffsets[i+1]], chunkID) >= 0
	})
	if idx >= n || compareBytesString(v.rawKeyData[v.rawKeyOffsets[idx]:v.rawKeyOffsets[idx+1]], chunkID) != 0 {
		return nil
	}
	start, end := v.postingOffsets[idx], v.postingOffsets[idx+1]
	return v.postings[start:end:end]
}

// ForEachChunk invokes fn for each chunk in sorted key order until fn returns false.
func (v *View) ForEachChunk(fn func(chunkID string, docs []uint32) bool) {
	n := v.ChunkCount()
	for i := 0; i < n; i++ {
		var cid string
		if v.hexMode {
			cid = hex.EncodeToString(v.hexKeys[i][:])
		} else {
			cid = string(v.rawKeyData[v.rawKeyOffsets[i]:v.rawKeyOffsets[i+1]])
		}
		start, end := v.postingOffsets[i], v.postingOffsets[i+1]
		if !fn(cid, v.postings[start:end:end]) {
			return
		}
	}
}

func compareBytesString(b []byte, s string) int {
	minLen := len(b)
	if len(s) < minLen {
		minLen = len(s)
	}
	for i := 0; i < minLen; i++ {
		if b[i] < s[i] {
			return -1
		}
		if b[i] > s[i] {
			return 1
		}
	}
	if len(b) < len(s) {
		return -1
	}
	if len(b) > len(s) {
		return 1
	}
	return 0
}

func tryDecodeHex32(s string, out *[32]byte) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 32; i++ {
		hi := hexVal(s[2*i])
		lo := hexVal(s[2*i+1])
		if hi < 0 || lo < 0 {
			return false
		}
		out[i] = byte((hi << 4) | lo)
	}
	return true
}

func hexVal(c byte) int {
	if c >= '0' && c <= '9' {
		return int(c - '0')
	}
	if c >= 'a' && c <= 'f' {
		return int(c-'a') + 10
	}
	return -1
}

// ComputeDocIDSetHash computes the canonical SHA-256 digest of docIDs: byte-wise
// sorted, '\n'-joined, hex-encoded. Matches internal/sync.ComputeDocIDSetHash.
func ComputeDocIDSetHash(docIDs []string) string {
	sorted := docIDs
	if !slices.IsSorted(docIDs) {
		sorted = make([]string, len(docIDs))
		copy(sorted, docIDs)
		slices.Sort(sorted)
	}

	h := sha256.New()
	var buf [1024]byte
	n := 0
	for i, id := range sorted {
		need := len(id)
		if i > 0 {
			need++
		}
		if n > 0 && n+need > len(buf) {
			_, _ = h.Write(buf[:n])
			n = 0
		}
		if i > 0 {
			buf[n] = '\n'
			n++
		}
		if len(id) <= len(buf)-n {
			n += copy(buf[n:], id)
		} else {
			if n > 0 {
				_, _ = h.Write(buf[:n])
				n = 0
			}
			_, _ = h.Write([]byte(id))
		}
	}
	if n > 0 {
		_, _ = h.Write(buf[:n])
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sum[:])
	return string(out[:])
}

func newView(digest string, sortedDocIDs []string, chunkToDocs map[string][]uint32) *View {
	totalDocBytes := 0
	for _, id := range sortedDocIDs {
		totalDocBytes += len(id)
	}
	docData := make([]byte, 0, totalDocBytes)
	docOffsets := make([]uint32, 0, len(sortedDocIDs)+1)
	docOffsets = append(docOffsets, 0)
	for _, id := range sortedDocIDs {
		docData = append(docData, id...)
		docOffsets = append(docOffsets, uint32(len(docData)))
	}

	numChunks := len(chunkToDocs)
	allHex := true
	totalPostings := 0
	totalRawKeyBytes := 0
	for cid, list := range chunkToDocs {
		var tmp [32]byte
		if allHex && !tryDecodeHex32(cid, &tmp) {
			allHex = false
		}
		totalRawKeyBytes += len(cid)
		totalPostings += len(list)
	}

	postings := make([]uint32, 0, totalPostings)
	postingOffsets := make([]uint32, 0, numChunks+1)
	postingOffsets = append(postingOffsets, 0)

	var (
		hexKeys       [][32]byte
		rawKeyData    []byte
		rawKeyOffsets []uint32
	)

	if numChunks > 0 && allHex {
		type hexEntry struct {
			key  [32]byte
			docs []uint32
		}
		entries := make([]hexEntry, 0, numChunks)
		for cid, list := range chunkToDocs {
			var k [32]byte
			tryDecodeHex32(cid, &k)
			entries = append(entries, hexEntry{key: k, docs: list})
		}
		slices.SortFunc(entries, func(a, b hexEntry) int {
			return bytes.Compare(a.key[:], b.key[:])
		})
		hexKeys = make([][32]byte, len(entries))
		for i, e := range entries {
			hexKeys[i] = e.key
			postings = append(postings, e.docs...)
			postingOffsets = append(postingOffsets, uint32(len(postings)))
		}
	} else if numChunks > 0 {
		allHex = false
		type rawEntry struct {
			key  string
			docs []uint32
		}
		entries := make([]rawEntry, 0, numChunks)
		for cid, list := range chunkToDocs {
			entries = append(entries, rawEntry{key: cid, docs: list})
		}
		slices.SortFunc(entries, func(a, b rawEntry) int {
			return cmp.Compare(a.key, b.key)
		})
		rawKeyData = make([]byte, 0, totalRawKeyBytes)
		rawKeyOffsets = make([]uint32, 0, len(entries)+1)
		rawKeyOffsets = append(rawKeyOffsets, 0)
		for _, e := range entries {
			rawKeyData = append(rawKeyData, e.key...)
			rawKeyOffsets = append(rawKeyOffsets, uint32(len(rawKeyData)))
			postings = append(postings, e.docs...)
			postingOffsets = append(postingOffsets, uint32(len(postings)))
		}
	}

	mem := int64(96 + len(digest) + cap(docData) + 4*cap(docOffsets) +
		32*cap(hexKeys) + cap(rawKeyData) + 4*cap(rawKeyOffsets) +
		4*cap(postings) + 4*cap(postingOffsets))

	return &View{
		DocIDSetHash:   digest,
		MemBytes:       mem,
		docData:        docData,
		docOffsets:     docOffsets,
		hexMode:        allHex,
		hexKeys:        hexKeys,
		rawKeyData:     rawKeyData,
		rawKeyOffsets:  rawKeyOffsets,
		postings:       postings,
		postingOffsets: postingOffsets,
	}
}
