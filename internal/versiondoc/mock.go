package versiondoc

import (
	"context"
	"sort"
	"sync"
)

// versionKey is the in-memory composite key for a (kbID, versionID) pair.
type versionKey struct {
	kbID      string
	versionID int64
}

// MockVersionDocList is an in-memory VersionDocList for use in unit tests
// of modules that depend on VersionDocList (WriteCoordinator, IndexManager,
// QueryService, etc.). It is not a substitute for the real PebbleDB-backed
// implementation's own tests (see T1-3 in docs/已实施/Stratum_测试顺序.md).
type MockVersionDocList struct {
	mu sync.Mutex
	// docs[versionKey] = set of docIDs
	docs map[versionKey]map[string]struct{}
	// committed tracks versions that have an explicit commit marker.
	committed map[versionKey]struct{}
}

// NewMockVersionDocList constructs an empty MockVersionDocList.
func NewMockVersionDocList() *MockVersionDocList {
	return &MockVersionDocList{
		docs:      make(map[versionKey]map[string]struct{}),
		committed: make(map[versionKey]struct{}),
	}
}

func (v *MockVersionDocList) Write(_ context.Context, kbID string, versionID int64, docID string) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	key := versionKey{kbID, versionID}
	if v.docs[key] == nil {
		v.docs[key] = make(map[string]struct{})
	}
	v.docs[key][docID] = struct{}{}
	return nil
}

func (v *MockVersionDocList) WriteMany(_ context.Context, kbID string, versionID int64, docIDs []string) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	set := v.docs[versionKey{kbID, versionID}]
	if set == nil {
		set = make(map[string]struct{})
		v.docs[versionKey{kbID, versionID}] = set
	}
	for _, docID := range docIDs {
		set[docID] = struct{}{}
	}
	return nil
}

func (v *MockVersionDocList) ListDocIDs(_ context.Context, kbID string, versionID int64) ([]string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	set := v.docs[versionKey{kbID, versionID}]
	out := make([]string, 0, len(set))
	for docID := range set {
		out = append(out, docID)
	}
	return out, nil
}

func (v *MockVersionDocList) ListVersions(_ context.Context, kbID string) ([]int64, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	seen := make(map[int64]struct{})
	for key := range v.docs {
		if key.kbID == kbID {
			seen[key.versionID] = struct{}{}
		}
	}
	out := make([]int64, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func (v *MockVersionDocList) CommitVersion(_ context.Context, kbID string, versionID int64, docIDs []string) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	key := versionKey{kbID, versionID}
	if len(docIDs) > 0 {
		set := v.docs[key]
		if set == nil {
			set = make(map[string]struct{}, len(docIDs))
			v.docs[key] = set
		}
		for _, docID := range docIDs {
			set[docID] = struct{}{}
		}
	}
	if v.committed == nil {
		v.committed = make(map[versionKey]struct{})
	}
	v.committed[key] = struct{}{}
	return nil
}

func (v *MockVersionDocList) HasCommittedVersion(_ context.Context, kbID string, versionID int64) (bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	_, ok := v.committed[versionKey{kbID, versionID}]
	return ok, nil
}

func (v *MockVersionDocList) ListCommittedVersions(_ context.Context, kbID string) ([]int64, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	var out []int64
	for key := range v.committed {
		if key.kbID == kbID {
			out = append(out, key.versionID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func (v *MockVersionDocList) MaxCommittedVersion(_ context.Context, kbID string) (int64, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	var maxV int64
	for key := range v.committed {
		if key.kbID == kbID && key.versionID > maxV {
			maxV = key.versionID
		}
	}
	return maxV, nil
}

func (v *MockVersionDocList) DeleteByVersion(_ context.Context, kbID string, versionID int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	key := versionKey{kbID, versionID}
	delete(v.docs, key)
	delete(v.committed, key)
	return nil
}

func (v *MockVersionDocList) DeleteByKB(_ context.Context, kbID string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	for key := range v.docs {
		if key.kbID == kbID {
			delete(v.docs, key)
		}
	}
	for key := range v.committed {
		if key.kbID == kbID {
			delete(v.committed, key)
		}
	}
	return nil
}

// Reset clears all stored state. Convenience for tests; not part of the
// VersionDocList interface.
func (v *MockVersionDocList) Reset() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.docs = make(map[versionKey]map[string]struct{})
	v.committed = make(map[versionKey]struct{})
}

var (
	_ VersionDocList = (*MockVersionDocList)(nil)
	_ CommitStore    = (*MockVersionDocList)(nil)
)
