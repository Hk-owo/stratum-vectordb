package index

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"go.uber.org/zap"
)

// TestAbandonSweeper_RemovesOnlyUnsealedArtifacts pins §6.3's whole test: an
// artifact with no .ids sidecar was never sealed by a Save, so nothing can serve
// from it and nothing will ever come back for it.
//
// The gap it closes is the everyday one, not the rare one: a build that dies or
// times out leaves these remains, the control layer quietly moves on to the next
// candidate, that candidate succeeds, and the version never reaches
// FAILED_PERMANENT — so §1.4's cleanup broadcast never fires either.
func TestAbandonSweeper_RemovesOnlyUnsealedArtifacts(t *testing.T) {
	dir := t.TempDir()
	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:         4,
		LoadWaitTimeout:     time.Second,
		IndexDataDir:        dir,
		BuildAbandonTimeout: 30 * time.Minute,
	})
	im.logger = zap.NewNop()

	kbDir := filepath.Join(dir, "index", "kb-1")
	if err := os.MkdirAll(kbDir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name string, age time.Duration) string {
		p := filepath.Join(kbDir, name)
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		ts := time.Now().Add(-age)
		if err := os.Chtimes(p, ts, ts); err != nil {
			t.Fatal(err)
		}
		return p
	}

	now := time.Now()
	abandoned := write("7.index", 45*time.Minute) // unsealed + stale → reclaim
	sealedOld := write("8.index", 45*time.Minute) // sealed: never touched
	if err := os.WriteFile(filepath.Join(kbDir, "8.index.ids"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	fresh := write("9.index", 2*time.Minute) // unsealed but recent → keep

	// Save's own temporaries, the second kind of remains §8.8 named: it writes
	// <v>.index.tmp and <v>.index.ids.tmp and renames them into place, so a
	// stale one is a Save that died mid-write. Nothing else removes it — the
	// next Save overwrites it in place, and EnforceDiskRetention does not count
	// it — which is what makes it worth sweeping.
	staleTmp := write("10.index.tmp", 45*time.Minute)
	staleIDsTmp := write("10.index.ids.tmp", 45*time.Minute)
	freshTmp := write("11.index.tmp", 2*time.Minute) // a Save may still be writing

	im.sweepAbandonedArtifacts(now)

	if fileExists(abandoned) {
		t.Error("an unsealed artifact past the timeout must be reclaimed")
	}
	if !fileExists(sealedOld) {
		t.Error("a SEALED artifact is a completed index — its age is EnforceDiskRetention's business, not the sweeper's")
	}
	if !fileExists(fresh) {
		t.Error("an unsealed artifact younger than the timeout may be a build in progress and must be left alone")
	}
	if fileExists(staleTmp) {
		t.Error("a stale Save temporary must be reclaimed — nothing else ever removes it")
	}
	if fileExists(staleIDsTmp) {
		t.Error("the sidecar temporary must be reclaimed too")
	}
	if !fileExists(freshTmp) {
		t.Error("a fresh temporary may belong to a Save that is still writing and must be left alone")
	}
}

// TestAbandonSweeper_IsANoOpWithoutPersistenceOrWhenDisabled: with no
// IndexDataDir there is no artifact to look at, and a negative timeout asks for
// the sweeper to stay off.
func TestAbandonSweeper_IsANoOpWithoutPersistenceOrWhenDisabled(t *testing.T) {
	noDir := NewIndexManager(IndexManagerConfig{LRUCapacity: 4, LoadWaitTimeout: time.Second})
	noDir.logger = zap.NewNop()
	noDir.sweepAbandonedArtifacts(time.Now()) // must not panic on an empty data dir

	disabled := NewIndexManager(IndexManagerConfig{
		LRUCapacity:         4,
		LoadWaitTimeout:     time.Second,
		IndexDataDir:        t.TempDir(),
		BuildAbandonTimeout: -1,
	})
	disabled.logger = zap.NewNop()
	disabled.StartAbandonSweeper()
	disabled.mu.Lock()
	running := disabled.abandonCancel != nil
	disabled.mu.Unlock()
	if running {
		t.Error("a negative timeout must leave the sweeper off")
	}
	disabled.Close()
}

// seedIndexFiles lays down a version's on-disk file set (the Faiss file plus
// its sidecars), which is what the retention policy enumerates.
func seedIndexFiles(t *testing.T, dir, kbID string, versionIDs ...int64) string {
	t.Helper()
	kbDir := filepath.Join(dir, "index", kbID)
	if err := os.MkdirAll(kbDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	for _, v := range versionIDs {
		for _, suffix := range []string{".index", ".index.ids", ".index.mem"} {
			name := fmt.Sprintf("%d%s", v, suffix)
			if err := os.WriteFile(filepath.Join(kbDir, name), []byte("x"), 0o644); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}
	}
	return kbDir
}

// recordAccessForTest writes a version's access-time sidecar directly, standing
// in for a query this process never saw — which is exactly the state after a
// restart, and the state the shield exists for.
func recordAccessForTest(t *testing.T, kbDir string, versionID int64, at time.Time) {
	t.Helper()
	name := fmt.Sprintf("%d.index.used", versionID)
	if err := os.WriteFile(filepath.Join(kbDir, name),
		[]byte(strconv.FormatInt(at.UnixNano(), 10)), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// A version queried here recently is shielded from retention even when it is
// older than the newest IndexRetentionCount — and the shield comes from disk,
// so it survives a restart. The manager doing the enforcing is deliberately a
// FRESH one whose in-memory access table is empty: that is the case the shield
// exists for, and reading memory instead would protect nothing.
func TestIndexManager_RetentionShieldsRecentlyQueriedVersions(t *testing.T) {
	dir := t.TempDir()
	kbDir := seedIndexFiles(t, dir, "kb-1", 1, 2, 3)
	recordAccessForTest(t, kbDir, 1, time.Now().Add(-time.Minute))

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		IndexRetentionCount:    1,         // newest only ...
		RetentionProtectWindow: time.Hour, // ... plus what was just read
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}

	// 3 is newest, 1 is shielded by its recent query; 2 is the one dropped.
	for _, v := range []int64{1, 3} {
		if _, err := os.Stat(filepath.Join(kbDir, fmt.Sprintf("%d.index", v))); err != nil {
			t.Errorf("expected %d to survive retention, got: %v", v, err)
		}
	}
	if _, err := os.Stat(filepath.Join(kbDir, "2.index")); !os.IsNotExist(err) {
		t.Errorf("expected 2 to be dropped by retention, stat err: %v", err)
	}
}

// The shield is capped, and the cap is resolved by recency: the versions
// queried most recently win. Without a cap a knowledge base whose versions are
// all read regularly would grow its on-disk set without bound.
func TestIndexManager_RetentionProtectionKeepsTheMostRecent(t *testing.T) {
	dir := t.TempDir()
	kbDir := seedIndexFiles(t, dir, "kb-1", 1, 2, 3)
	// Both are inside the window; 2 was queried later, so only 2 survives the
	// cap of one.
	recordAccessForTest(t, kbDir, 1, time.Now().Add(-time.Hour))
	recordAccessForTest(t, kbDir, 2, time.Now().Add(-time.Minute))

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		IndexRetentionCount:    1,
		RetentionProtectWindow: time.Hour,
		RetentionProtectMax:    1,
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}

	for _, v := range []int64{2, 3} {
		if _, err := os.Stat(filepath.Join(kbDir, fmt.Sprintf("%d.index", v))); err != nil {
			t.Errorf("expected %d to survive retention, got: %v", v, err)
		}
	}
	if _, err := os.Stat(filepath.Join(kbDir, "1.index")); !os.IsNotExist(err) {
		t.Errorf("expected 1 to lose the cap and be dropped, stat err: %v", err)
	}
}

// A query older than the window does not shield anything: the protection is
// about what is still being read, not about what was read once.
func TestIndexManager_RetentionProtectionAgesOut(t *testing.T) {
	dir := t.TempDir()
	kbDir := seedIndexFiles(t, dir, "kb-1", 1, 2)
	recordAccessForTest(t, kbDir, 1, time.Now().Add(-2*time.Hour))

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		IndexRetentionCount:    1,
		RetentionProtectWindow: time.Hour, // the query is twice as old
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}

	if _, err := os.Stat(filepath.Join(kbDir, "2.index")); err != nil {
		t.Errorf("expected the newest version to survive, got: %v", err)
	}
	if _, err := os.Stat(filepath.Join(kbDir, "1.index")); !os.IsNotExist(err) {
		t.Errorf("an expired access record must not shield: stat err: %v", err)
	}
}

// The shield is disabled by a negative window, which is the historical
// behaviour: keep the newest N and nothing else.
func TestIndexManager_RetentionProtectionDisabled(t *testing.T) {
	dir := t.TempDir()
	kbDir := seedIndexFiles(t, dir, "kb-1", 1, 2)
	recordAccessForTest(t, kbDir, 1, time.Now())

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		IndexRetentionCount:    1,
		RetentionProtectWindow: -1,
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}
	if _, err := os.Stat(filepath.Join(kbDir, "1.index")); !os.IsNotExist(err) {
		t.Errorf("with the shield disabled, 1 must be dropped, stat err: %v", err)
	}
}

// Dropping a version's files must take the access sidecar with them, or the
// shield would outlive the version it shielded.
func TestIndexManager_RetentionDropsAccessSidecarOfDroppedVersion(t *testing.T) {
	dir := t.TempDir()
	kbDir := seedIndexFiles(t, dir, "kb-1", 1, 2)
	recordAccessForTest(t, kbDir, 1, time.Now().Add(-2*time.Hour)) // expired: 1 gets dropped

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		IndexRetentionCount:    1,
		RetentionProtectWindow: time.Hour,
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}
	for _, suffix := range []string{".index", ".index.ids", ".index.mem", ".index.used"} {
		if _, err := os.Stat(filepath.Join(kbDir, "1"+suffix)); !os.IsNotExist(err) {
			t.Errorf("1%s must be gone with the version, stat err: %v", suffix, err)
		}
	}
}

// Search is what records the access time on disk (throttled); that record is
// what the retention shield reads after a restart.
func TestIndexManager_SearchPersistsAccessTime(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           t.TempDir(),
		RetentionProtectWindow: time.Hour,
	})
	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	if _, err := im.Search(context.Background(), "kb-1", 1, []float32{0.5, 0.5}, 1); err != nil {
		t.Fatalf("Search: %v", err)
	}
	at, ok := im.readAccessTime("kb-1", 1)
	if !ok {
		t.Fatal("Search must persist the version's access time for the retention shield")
	}
	if age := time.Since(at); age < 0 || age > time.Minute {
		t.Fatalf("persisted access time is %v old, want it recorded just now", age)
	}
}

// An explicit operator request (RebuildIndex / WarmupVersion) is "this version
// is wanted here, now" — the same evidence a query leaves — so it must shield
// the artifact from retention too.
//
// The version an operator rebuilds is, by construction, usually OUTSIDE the
// newest-N window (otherwise there would be nothing to rebuild): without this
// the artifact would survive only until the next retention pass.
func TestIndexManager_RecordInterestShieldsFromRetention(t *testing.T) {
	dir := t.TempDir()
	kbDir := seedIndexFiles(t, dir, "kb-1", 1, 2, 3)

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		IndexRetentionCount:    1,         // newest only ...
		RetentionProtectWindow: time.Hour, // ... plus what was explicitly asked for
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	// Version 1 is the oldest, and the operator asked for it by hand.
	im.RecordInterest("kb-1", 1)
	if _, err := os.Stat(filepath.Join(kbDir, "1.index.used")); err != nil {
		t.Fatalf("RecordInterest must leave the access sidecar on disk, got: %v", err)
	}

	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}
	for _, v := range []int64{1, 3} {
		if _, err := os.Stat(filepath.Join(kbDir, fmt.Sprintf("%d.index", v))); err != nil {
			t.Errorf("expected %d to survive retention, got: %v", v, err)
		}
	}
	if _, err := os.Stat(filepath.Join(kbDir, "2.index")); !os.IsNotExist(err) {
		t.Errorf("expected 2 to be dropped, stat err: %v", err)
	}
}

// §8.4(a): a completed build must leave the retention shield on disk, not only in
// seedAccessLocked's in-memory table. The build callback ships this artifact to
// the replicas, and the retention pass that could drop it runs on the *next*
// build — possibly one that fires while the distribution is still queued behind
// the push gate.
func TestIndexManager_BuildCompleteShieldsArtifactOnDisk(t *testing.T) {
	vc := newMockVectorIndexClient()
	ds := newDocSource()
	ds.addDoc(1, "doc-1", []string{"chunk-x"}, map[string][]float32{"chunk-x": {0.5, 0.5}})
	dir := t.TempDir()
	im := newTestManager(t, vc, ds, IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		RetentionProtectWindow: time.Hour,
	})

	if err := im.TriggerBuild(context.Background(), "kb-1", 1); err != nil {
		t.Fatalf("TriggerBuild: %v", err)
	}
	waitIndexLoaded(t, im, "kb-1", 1)

	if _, err := os.Stat(filepath.Join(dir, "index", "kb-1", "1.index.used")); err != nil {
		t.Fatalf("a completed build must leave the .used shield on disk, got: %v", err)
	}
	at, ok := im.readAccessTime("kb-1", 1)
	if !ok {
		t.Fatal("build completion must persist an access time the retention shield can read after a restart")
	}
	if age := time.Since(at); age < 0 || age > time.Minute {
		t.Fatalf("persisted shield time is %v old, want it recorded just now", age)
	}
}

// §8.4(a): the same for an artifact received from another node. Without the
// on-disk shield a replica would install a version outside the newest-N window
// and then drop it on the next retention pass — installed, then deleted, for a
// version the sender just spent bandwidth shipping.
func TestIndexManager_InstallIndexShieldsArtifactOnDisk(t *testing.T) {
	vc := newMockVectorIndexClient()
	dir := t.TempDir()
	im := newTestManager(t, vc, newDocSource(), IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		RetentionProtectWindow: time.Hour,
	})

	// The mock vecstore, like the real one, refuses to Load an index it has
	// never built.
	vc.mu.Lock()
	vc.built[indexKey{"kb-1", 7}] = nil
	vc.mu.Unlock()

	if err := im.InstallIndex(context.Background(), "kb-1", 7, []byte("index-bytes"), []byte("sidecar")); err != nil {
		t.Fatalf("InstallIndex failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "index", "kb-1", "7.index.used")); err != nil {
		t.Fatalf("installing an artifact must leave the .used shield on disk, got: %v", err)
	}
}

// A version whose artifact is gone can leave its sidecars behind. The drop loop
// walks artifacts, so a `.index.used` (or `.index.mem`) with no `.index` beside it
// is never reached by it — which is how a lost artifact turns into a sidecar that
// outlives it forever. Retention clears those orphans in the same pass.
//
// The `.ids` file is a different animal and must survive: InstallIndex writes the
// pair BEFORE the index, so an ids-without-index is a normal in-flight install,
// not garbage.
func TestIndexManager_RetentionClearsOrphanedSidecars(t *testing.T) {
	dir := t.TempDir()
	kbDir := seedIndexFiles(t, dir, "kb-1", 1, 2)

	// Version 9's artifact is gone; its sidecars are not.
	for _, suffix := range []string{".index.used", ".index.mem", ".index.ids"} {
		if err := os.WriteFile(filepath.Join(kbDir, "9"+suffix), []byte("x"), 0o644); err != nil {
			t.Fatalf("write 9%s: %v", suffix, err)
		}
	}

	im := NewIndexManager(IndexManagerConfig{
		LRUCapacity:            4,
		LoadWaitTimeout:        5 * time.Second,
		IndexDataDir:           dir,
		IndexRetentionCount:    2, // as many artifacts as exist: nothing is dropped
		RetentionProtectWindow: time.Hour,
	})
	im.vectorIndexClient = newMockVectorIndexClient()

	if err := im.EnforceDiskRetention(context.Background(), "kb-1", nil); err != nil {
		t.Fatalf("EnforceDiskRetention: %v", err)
	}

	for _, suffix := range []string{".index.used", ".index.mem"} {
		if _, err := os.Stat(filepath.Join(kbDir, "9"+suffix)); !os.IsNotExist(err) {
			t.Errorf("orphaned 9%s must be cleared by retention, stat err: %v", suffix, err)
		}
	}
	if _, err := os.Stat(filepath.Join(kbDir, "9.index.ids")); err != nil {
		t.Errorf("a .ids without its index is an in-flight install, not garbage: %v", err)
	}
	// Sidecars of versions that DO have artifacts stay untouched.
	for _, base := range []string{"1", "2"} {
		for _, suffix := range []string{".index", ".index.ids", ".index.mem"} {
			if _, err := os.Stat(filepath.Join(kbDir, base+suffix)); err != nil {
				t.Errorf("version %s%s must survive retention: %v", base, suffix, err)
			}
		}
	}
}
