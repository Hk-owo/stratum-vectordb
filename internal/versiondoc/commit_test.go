package versiondoc

import (
	"context"
	"math/rand"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
)

func TestCommitStore_Contract(t *testing.T) {
	ctx := context.Background()

	newStores := []struct {
		name string
		make func(t *testing.T) (VersionDocList, func() VersionDocList)
	}{
		{
			name: "mock",
			make: func(t *testing.T) (VersionDocList, func() VersionDocList) {
				m := NewMockVersionDocList()
				return m, func() VersionDocList { return m }
			},
		},
		{
			name: "pebble",
			make: func(t *testing.T) (VersionDocList, func() VersionDocList) {
				dir := filepath.Join(t.TempDir(), "vdl")
				open := func() *PebbleVersionDocList {
					p, err := NewPebbleVersionDocList(dir)
					if err != nil {
						t.Fatalf("NewPebbleVersionDocList: %v", err)
					}
					return p
				}
				cur := open()
				t.Cleanup(func() { _ = cur.Close() })
				return cur, func() VersionDocList {
					if err := cur.Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}
					cur = open()
					return cur
				}
			},
		},
	}

	for _, tc := range newStores {
		t.Run(tc.name, func(t *testing.T) {
			store, reopen := tc.make(t)

			// 1. Empty store reports false / empty / 0.
			if ok, err := HasCommittedVersion(ctx, store, "kb-1", 1); err != nil || ok {
				t.Fatalf("HasCommittedVersion(empty) = (%v, %v), want (false, nil)", ok, err)
			}
			if got, err := MaxCommittedVersion(ctx, store, "kb-1"); err != nil || got != 0 {
				t.Fatalf("MaxCommittedVersion(empty) = (%d, %v), want (0, nil)", got, err)
			}

			// 2. Non-empty version commits atomically and does not leak marker into ScanDocIDs/ListDocIDs.
			if err := CommitVersion(ctx, store, "kb-1", 1, []string{"doc-b", "doc-a"}); err != nil {
				t.Fatalf("CommitVersion(v1): %v", err)
			}
			if ok, err := HasCommittedVersion(ctx, store, "kb-1", 1); err != nil || !ok {
				t.Fatalf("HasCommittedVersion(v1) = (%v, %v), want (true, nil)", ok, err)
			}
			docs, err := store.ListDocIDs(ctx, "kb-1", 1)
			if err != nil {
				t.Fatalf("ListDocIDs(v1): %v", err)
			}
			sort.Strings(docs)
			if !reflect.DeepEqual(docs, []string{"doc-a", "doc-b"}) {
				t.Fatalf("ListDocIDs(v1) = %v, want [doc-a doc-b]", docs)
			}

			// 3. Empty-document-set version has commit marker while ListDocIDs is empty.
			if err := CommitVersion(ctx, store, "kb-1", 2, nil); err != nil {
				t.Fatalf("CommitVersion(v2 empty): %v", err)
			}
			if ok, err := HasCommittedVersion(ctx, store, "kb-1", 2); err != nil || !ok {
				t.Fatalf("HasCommittedVersion(v2 empty) = (%v, %v), want (true, nil)", ok, err)
			}
			if emptyDocs, err := store.ListDocIDs(ctx, "kb-1", 2); err != nil || len(emptyDocs) != 0 {
				t.Fatalf("ListDocIDs(v2 empty) = (%v, %v), want empty", emptyDocs, err)
			}

			// 4. Out-of-order commit (v5 without v3/v4) leaves v3/v4 uncommitted and advances max to 5.
			if err := CommitVersion(ctx, store, "kb-1", 5, []string{"doc-z"}); err != nil {
				t.Fatalf("CommitVersion(v5): %v", err)
			}
			if ok, err := HasCommittedVersion(ctx, store, "kb-1", 4); err != nil || ok {
				t.Fatalf("HasCommittedVersion(v4 gap) = (%v, %v), want (false, nil)", ok, err)
			}
			if got, err := ListCommittedVersions(ctx, store, "kb-1"); err != nil || !reflect.DeepEqual(got, []int64{1, 2, 5}) {
				t.Fatalf("ListCommittedVersions = (%v, %v), want [1 2 5]", got, err)
			}
			if got, err := MaxCommittedVersion(ctx, store, "kb-1"); err != nil || got != 5 {
				t.Fatalf("MaxCommittedVersion = (%d, %v), want 5", got, err)
			}

			// 5. Reopen preserves commit markers (including empty-doc-set v2).
			store = reopen()
			if got, err := ListCommittedVersions(ctx, store, "kb-1"); err != nil || !reflect.DeepEqual(got, []int64{1, 2, 5}) {
				t.Fatalf("after reopen ListCommittedVersions = (%v, %v), want [1 2 5]", got, err)
			}

			// 6. DeleteByVersion removes both docs and commit marker atomically.
			if err := store.DeleteByVersion(ctx, "kb-1", 5); err != nil {
				t.Fatalf("DeleteByVersion(v5): %v", err)
			}
			if ok, err := HasCommittedVersion(ctx, store, "kb-1", 5); err != nil || ok {
				t.Fatalf("HasCommittedVersion(deleted v5) = (%v, %v), want (false, nil)", ok, err)
			}
			if got, err := MaxCommittedVersion(ctx, store, "kb-1"); err != nil || got != 2 {
				t.Fatalf("MaxCommittedVersion after delete v5 = (%d, %v), want 2", got, err)
			}

			// 7. KB isolation + DeleteByKB removes all commit markers for that KB only.
			if err := CommitVersion(ctx, store, "kb-2", 3, []string{"other"}); err != nil {
				t.Fatalf("CommitVersion(kb-2 v3): %v", err)
			}
			if err := store.DeleteByKB(ctx, "kb-1"); err != nil {
				t.Fatalf("DeleteByKB(kb-1): %v", err)
			}
			if got, err := ListCommittedVersions(ctx, store, "kb-1"); err != nil || len(got) != 0 {
				t.Fatalf("kb-1 committed after DeleteByKB = (%v, %v), want empty", got, err)
			}
			if ok, err := HasCommittedVersion(ctx, store, "kb-2", 3); err != nil || !ok {
				t.Fatalf("kb-2 v3 affected by DeleteByKB(kb-1): (%v, %v)", ok, err)
			}
		})
	}
}

// TestCommitStore_StatefulPropertyModel exercises PebbleVersionDocList with a
// randomized sequence of commits (including empty doc sets), version deletions,
// KB deletions, and DB reopens, asserting exact equivalence with a ghost oracle
// (CockroachDB/Pebble stateful property-testing pattern).
func TestCommitStore_StatefulPropertyModel(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "vdl-prop")
	db, err := NewPebbleVersionDocList(dir)
	if err != nil {
		t.Fatalf("NewPebbleVersionDocList: %v", err)
	}
	defer func() { _ = db.Close() }()

	type kbModel struct {
		committed map[int64]map[string]struct{}
	}
	model := map[string]*kbModel{}
	getKB := func(kb string) *kbModel {
		m := model[kb]
		if m == nil {
			m = &kbModel{committed: map[int64]map[string]struct{}{}}
			model[kb] = m
		}
		return m
	}

	kbs := []string{"kb-a", "kb-b", "kb-c"}
	rng := rand.New(rand.NewSource(42))

	for step := 0; step < 250; step++ {
		kb := kbs[rng.Intn(len(kbs))]
		v := int64(1 + rng.Intn(12))
		op := rng.Intn(10)

		switch {
		case op < 5: // CommitVersion (empty or non-empty)
			var docs []string
			n := rng.Intn(5) // 0..4 docs (0 exercises empty doc set)
			for i := 0; i < n; i++ {
				docs = append(docs, "doc-"+string(rune('a'+rng.Intn(6))))
			}
			if err := db.CommitVersion(ctx, kb, v, docs); err != nil {
				t.Fatalf("step %d CommitVersion(%s,%d): %v", step, kb, v, err)
			}
			km := getKB(kb)
			if km.committed[v] == nil {
				km.committed[v] = map[string]struct{}{}
			}
			for _, d := range docs {
				km.committed[v][d] = struct{}{}
			}
		case op < 8: // DeleteByVersion
			if err := db.DeleteByVersion(ctx, kb, v); err != nil {
				t.Fatalf("step %d DeleteByVersion(%s,%d): %v", step, kb, v, err)
			}
			delete(getKB(kb).committed, v)
		case op == 8: // DeleteByKB
			if err := db.DeleteByKB(ctx, kb); err != nil {
				t.Fatalf("step %d DeleteByKB(%s): %v", step, kb, err)
			}
			delete(model, kb)
		case op == 9: // Reopen DB
			if err := db.Close(); err != nil {
				t.Fatalf("step %d Close: %v", step, err)
			}
			db, err = NewPebbleVersionDocList(dir)
			if err != nil {
				t.Fatalf("step %d Reopen: %v", step, err)
			}
		}

		// Verify invariants against ghost oracle on every 10th step and final step.
		if step%10 == 0 || step == 249 {
			for _, checkKB := range kbs {
				var wantVersions []int64
				if km := model[checkKB]; km != nil {
					for vid := range km.committed {
						wantVersions = append(wantVersions, vid)
					}
				}
				sort.Slice(wantVersions, func(i, j int) bool { return wantVersions[i] < wantVersions[j] })

				gotVersions, err := db.ListCommittedVersions(ctx, checkKB)
				if err != nil {
					t.Fatalf("step %d ListCommittedVersions(%s): %v", step, checkKB, err)
				}
				if len(gotVersions) == 0 && len(wantVersions) == 0 {
					gotVersions = nil
					wantVersions = nil
				}
				if !reflect.DeepEqual(gotVersions, wantVersions) {
					t.Fatalf("step %d ListCommittedVersions(%s) = %v, want %v", step, checkKB, gotVersions, wantVersions)
				}

				var wantMax int64
				if len(wantVersions) > 0 {
					wantMax = wantVersions[len(wantVersions)-1]
				}
				gotMax, err := db.MaxCommittedVersion(ctx, checkKB)
				if err != nil || gotMax != wantMax {
					t.Fatalf("step %d MaxCommittedVersion(%s) = (%d, %v), want (%d, nil)", step, checkKB, gotMax, err, wantMax)
				}

				for vid := int64(1); vid <= 12; vid++ {
					var wantDocs []string
					wantCommitted := false
					if km := model[checkKB]; km != nil {
						if ds, ok := km.committed[vid]; ok {
							wantCommitted = true
							for d := range ds {
								wantDocs = append(wantDocs, d)
							}
						}
					}
					gotCommitted, err := db.HasCommittedVersion(ctx, checkKB, vid)
					if err != nil || gotCommitted != wantCommitted {
						t.Fatalf("step %d HasCommittedVersion(%s,%d) = (%v,%v), want %v", step, checkKB, vid, gotCommitted, err, wantCommitted)
					}
					gotDocs, err := db.ListDocIDs(ctx, checkKB, vid)
					if err != nil {
						t.Fatalf("step %d ListDocIDs(%s,%d): %v", step, checkKB, vid, err)
					}
					sort.Strings(gotDocs)
					sort.Strings(wantDocs)
					if len(gotDocs) == 0 && len(wantDocs) == 0 {
						continue
					}
					if !reflect.DeepEqual(gotDocs, wantDocs) {
						t.Fatalf("step %d ListDocIDs(%s,%d) = %v, want %v", step, checkKB, vid, gotDocs, wantDocs)
					}
				}
			}
		}
	}
}

// TestCommitStore_CacheConcurrencyAndReopenConsistency hammers the in-memory
// commit marker cache with concurrent writers (CommitVersion, DeleteByVersion,
// DeleteByKB) and readers (HasCommittedVersion, MaxCommittedVersion,
// ListCommittedVersions), then verifies the final cached view matches a fresh
// reopen from PebbleDB byte-for-byte.
func TestCommitStore_CacheConcurrencyAndReopenConsistency(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "vdl-cache-race")
	db, err := NewPebbleVersionDocList(dir)
	if err != nil {
		t.Fatalf("NewPebbleVersionDocList: %v", err)
	}

	kbs := []string{"kb-1", "kb-2", "kb-3"}
	var wg sync.WaitGroup

	// Concurrent writers.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 1; i <= 40; i++ {
				kb := kbs[(worker+i)%len(kbs)]
				v := int64((worker*10+i)%15 + 1)
				switch i % 7 {
				case 0:
					if err := db.DeleteByVersion(ctx, kb, v); err != nil {
						t.Errorf("DeleteByVersion(%s,%d): %v", kb, v, err)
					}
				case 6:
					if worker == 0 && i == 20 {
						if err := db.DeleteByKB(ctx, "kb-3"); err != nil {
							t.Errorf("DeleteByKB(kb-3): %v", err)
						}
					} else if err := db.CommitVersion(ctx, kb, v, nil); err != nil {
						t.Errorf("CommitVersion(%s,%d,nil): %v", kb, v, err)
					}
				default:
					if err := db.CommitVersion(ctx, kb, v, []string{"d1", "d2"}); err != nil {
						t.Errorf("CommitVersion(%s,%d): %v", kb, v, err)
					}
				}
			}
		}(w)
	}

	// Concurrent readers hitting the in-memory commit cache.
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()
			for i := 0; i < 120; i++ {
				kb := kbs[(reader+i)%len(kbs)]
				v := int64(i%15 + 1)
				if _, err := db.HasCommittedVersion(ctx, kb, v); err != nil {
					t.Errorf("HasCommittedVersion(%s,%d): %v", kb, v, err)
				}
				if _, err := db.MaxCommittedVersion(ctx, kb); err != nil {
					t.Errorf("MaxCommittedVersion(%s): %v", kb, err)
				}
				if _, err := db.ListCommittedVersions(ctx, kb); err != nil {
					t.Errorf("ListCommittedVersions(%s): %v", kb, err)
				}
			}
		}(r)
	}
	wg.Wait()

	// Snapshot cached view before closing.
	cachedVersions := make(map[string][]int64, len(kbs))
	cachedMax := make(map[string]int64, len(kbs))
	for _, kb := range kbs {
		vs, err := db.ListCommittedVersions(ctx, kb)
		if err != nil {
			t.Fatalf("ListCommittedVersions(%s) before close: %v", kb, err)
		}
		mx, err := db.MaxCommittedVersion(ctx, kb)
		if err != nil {
			t.Fatalf("MaxCommittedVersion(%s) before close: %v", kb, err)
		}
		cachedVersions[kb] = vs
		cachedMax[kb] = mx
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from disk and verify exact equivalence with the pre-close cached view.
	reopened, err := NewPebbleVersionDocList(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	for _, kb := range kbs {
		gotVS, err := reopened.ListCommittedVersions(ctx, kb)
		if err != nil {
			t.Fatalf("reopened ListCommittedVersions(%s): %v", kb, err)
		}
		gotMax, err := reopened.MaxCommittedVersion(ctx, kb)
		if err != nil {
			t.Fatalf("reopened MaxCommittedVersion(%s): %v", kb, err)
		}
		if !reflect.DeepEqual(gotVS, cachedVersions[kb]) {
			t.Fatalf("kb %s: cached versions %v != disk versions %v", kb, cachedVersions[kb], gotVS)
		}
		if gotMax != cachedMax[kb] {
			t.Fatalf("kb %s: cached max %d != disk max %d", kb, cachedMax[kb], gotMax)
		}
	}
}
