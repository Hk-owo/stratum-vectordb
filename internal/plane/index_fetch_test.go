package plane

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"stratum/internal/owner"
	"stratum/internal/storage"
	stratuminternalsync "stratum/internal/sync"
	"stratum/internal/types"
)

// stubIndexInstaller records what a fetched artifact lands as. Installation is
// the other half of a fetch: bytes that arrive and are not installed leave the
// version exactly as cold as before.
type stubIndexInstaller struct {
	mu        sync.Mutex
	installed []string
	err       error
}

func (s *stubIndexInstaller) InstallIndex(_ context.Context, kbID string, versionID int64, indexData, sidecarData []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.installed = append(s.installed, fmt.Sprintf("%s:%d:%d", kbID, versionID, len(indexData)))
	return nil
}

func (s *stubIndexInstaller) installedEntries() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.installed...)
}

// newFetchPlane builds a plane with just the three pieces an on-demand fetch
// needs, so a test failure can only come from the fetch logic itself.
// stubIndexFetcher answers FetchIndex for the peers named in fetchable; every
// other peer answers "not exported", which is the answer the caller is required
// to move on from rather than retry. fetches records who was ASKED, so a test can
// tell "asked and refused" from "never asked".
type stubIndexFetcher struct {
	mu        sync.Mutex
	fetchable map[string][]byte
	fetches   []string
}

func (s *stubIndexFetcher) FetchIndex(_ context.Context, sourceAddr, kbID string, versionID int64) ([]byte, []byte, error) {
	s.mu.Lock()
	s.fetches = append(s.fetches, sourceAddr)
	data, ok := s.fetchable[sourceAddr]
	s.mu.Unlock()
	if !ok {
		return nil, nil, fmt.Errorf("stub: %s v%d: %w", kbID, versionID, stratuminternalsync.ErrIndexNotExported)
	}
	return data, []byte("sidecar"), nil
}

func (s *stubIndexFetcher) fetchedTargets() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.fetches...)
}

var _ IndexFetcher = (*stubIndexFetcher)(nil)

func newFetchPlane(fetcher IndexFetcher, installer IndexInstaller, peers ...string) *LocalDataPlane {
	return NewLocalDataPlane(LocalDataPlaneConfig{
		IndexFetcher:   fetcher,
		IndexInstaller: installer,
		ResolveReplicas: func(context.Context) ([]string, error) {
			return append([]string(nil), peers...), nil
		},
		Logger: zap.NewNop(),
	})
}

// TestFetchIndexFromPeers_TakesTheFirstPeerThatHasIt: the fetch walks the peers
// and installs from the first one that answers with an artifact — including when
// an earlier peer answered "I do not have it", which is a reason to move on and
// not a failure.
func TestFetchIndexFromPeers_TakesTheFirstPeerThatHasIt(t *testing.T) {
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{"peer-b": []byte("artifact-bytes")}}
	installer := &stubIndexInstaller{}
	dp := newFetchPlane(fetcher, installer, "peer-a", "peer-b", "peer-c")

	fetched, err := dp.FetchIndexFromPeers(context.Background(), "kb-1", 7)
	if err != nil {
		t.Fatalf("FetchIndexFromPeers: %v", err)
	}
	if !fetched {
		t.Fatal("fetched = false, want true: peer-b holds the artifact")
	}

	if got := installer.installedEntries(); len(got) != 1 || got[0] != "kb-1:7:14" {
		t.Fatalf("installed = %v, want exactly one entry with the fetched payload", got)
	}
	// peer-a was asked and refused; peer-c was never reached, because the fetch
	// stops at the first peer that had it.
	if got := fetcher.fetchedTargets(); len(got) != 2 || got[0] != "peer-a" || got[1] != "peer-b" {
		t.Fatalf("asked %v, want [peer-a peer-b] — stop at the first holder", got)
	}
}

// TestFetchIndexFromPeers_NobodyHasItIsNotAnError: "no peer holds this" is the
// ordinary answer for the first query after a version is created. Reporting it
// as an error would send the caller down a failure path where the right move is
// simply to build.
func TestFetchIndexFromPeers_NobodyHasItIsNotAnError(t *testing.T) {
	fetcher := &stubIndexFetcher{}
	installer := &stubIndexInstaller{}
	dp := newFetchPlane(fetcher, installer, "peer-a", "peer-b")

	fetched, err := dp.FetchIndexFromPeers(context.Background(), "kb-1", 7)
	if err != nil {
		t.Fatalf("FetchIndexFromPeers = %v, want a nil error: nobody holding it is ordinary", err)
	}
	if fetched {
		t.Fatal("fetched = true, want false")
	}
	if got := installer.installedEntries(); len(got) != 0 {
		t.Fatalf("installed = %v, want nothing", got)
	}
	if got := fetcher.fetchedTargets(); len(got) != 2 {
		t.Fatalf("asked %v, want both peers tried", got)
	}
}

// TestFetchIndexFromPeers_SkipsAPeerThatFailsToAnswer: a peer that is
// unreachable or errors is not evidence about the others, so the walk continues
// — and the last error is still reported so the caller can log it.
func TestFetchIndexFromPeers_SkipsAPeerThatFailsToAnswer(t *testing.T) {
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{"peer-b": []byte("bytes")}}
	installer := &stubIndexInstaller{}

	// peer-a errors at the transport level rather than answering "not exported".
	transportFail := &failingFetchShipper{inner: fetcher, failOn: map[string]bool{"peer-a": true}}
	dp := newFetchPlane(transportFail, installer, "peer-a", "peer-b")

	fetched, err := dp.FetchIndexFromPeers(context.Background(), "kb-1", 7)
	if err != nil {
		t.Fatalf("FetchIndexFromPeers: %v — a failing peer must not stop the walk", err)
	}
	if !fetched {
		t.Fatal("fetched = false, want true: peer-b holds it even though peer-a failed")
	}
}

// TestFetchIndexFromPeers_NotWired: with no installer (or no fetcher) there is
// nowhere for an artifact to land, so the fetch reports "did nothing" rather
// than an error — the caller's fallback (build) is correct in that deployment.
func TestFetchIndexFromPeers_NotWired(t *testing.T) {
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{"peer-a": []byte("bytes")}}

	for _, tc := range []struct {
		name      string
		fetcher   IndexFetcher
		installer IndexInstaller
	}{
		{"no installer", fetcher, nil},
		{"no fetcher", nil, &stubIndexInstaller{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dp := newFetchPlane(tc.fetcher, tc.installer, "peer-a")
			fetched, err := dp.FetchIndexFromPeers(context.Background(), "kb-1", 7)
			if err != nil || fetched {
				t.Fatalf("FetchIndexFromPeers = (%v, %v), want (false, nil)", fetched, err)
			}
		})
	}
}

// TestFetchIndexFromPeers_InstallFailureIsReported: bytes that arrive but do not
// land are worth an error — the caller may still build, but it should be able to
// say why the fetch did not help.
func TestFetchIndexFromPeers_InstallFailureIsReported(t *testing.T) {
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{"peer-a": []byte("bytes")}}
	installer := &stubIndexInstaller{err: errors.New("disk full")}
	dp := newFetchPlane(fetcher, installer, "peer-a")

	fetched, err := dp.FetchIndexFromPeers(context.Background(), "kb-1", 7)
	if fetched {
		t.Fatal("fetched = true although the install failed")
	}
	if err == nil {
		t.Fatal("err = nil, want the install failure reported")
	}
}

// failingFetchShipper wraps a fetcher and makes FetchIndex fail at the transport
// level for the named peers — the case that must NOT be confused with "this peer
// answered that it holds nothing".
type failingFetchShipper struct {
	inner  *stubIndexFetcher
	failOn map[string]bool
}

func (f *failingFetchShipper) FetchIndex(ctx context.Context, sourceAddr, kbID string, versionID int64) ([]byte, []byte, error) {
	if f.failOn[sourceAddr] {
		return nil, nil, errors.New("connection refused")
	}
	return f.inner.FetchIndex(ctx, sourceAddr, kbID, versionID)
}

// TestEnsureIndex_FetchesTheArtifactBeforeBuildingIt pins why lag catch-up
// stopped building.
//
// A node can be behind on its contiguous cursor for a reason that has nothing to
// do with the version in question — a gap lower down the chain — and the catch-up
// then reaches EnsureIndex for a version whose data and index are already here.
// The order is: DATA first, then the artifact, then a build if nobody has one.
//
// It used to be artifact-first, which looked cheaper and was wrong: an artifact
// existing on some peer says nothing about THIS node's data. Taking it and
// returning early left the version's records unfetched — measured on the 3+3
// cluster, a catch-up logged "caught up with the chain tail" while the node's
// cursor stayed 55 versions behind.
func TestEnsureIndex_TakesAPeersArtifactOnceTheDataIsHere(t *testing.T) {
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{"peer-a": []byte("artifact-bytes")}}
	installer := &stubIndexInstaller{}
	puller := &recordingPuller{}
	store := &stubIndexStore{}
	tr := &tracer{}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		IndexFetcher:   fetcher,
		IndexInstaller: installer,
		IndexManager:   store,
		WAL:            &stubWAL{t: tr},
		Executor:       &stubExecutor{t: tr, docIDs: []string{"doc-1"}},
		Puller:         puller,
		Verify:         func(context.Context, string, int64) bool { return true },
		ResolveReplicas: func(context.Context) ([]string, error) {
			return []string{"peer-a", "peer-b"}, nil
		},
		Resolve: func(context.Context, string, int64) (string, bool, error) { return "peer-a", true, nil },
		Logger:  zap.NewNop(),
	})

	if err := dp.EnsureIndex(context.Background(), "kb-1", 7); err != nil {
		t.Fatalf("EnsureIndex: %v", err)
	}
	if len(puller.pulled) != 1 || puller.pulled[0] != 7 {
		t.Fatalf("pulled = %v, want [7]: the version's DATA has to be fetched here", puller.pulled)
	}
	if got := installer.installedEntries(); len(got) != 1 {
		t.Fatalf("installed = %v, want the artifact installed from the peer", got)
	}
	if len(store.triggered) != 0 {
		t.Fatalf("TriggerBuild calls = %v, want none: a peer had the artifact", store.triggered)
	}
}

// TestEnsureIndex_BuildsWhenNobodyHasTheArtifact is the other half, and the one
// that has to keep working: a node asked for a version nobody has an artifact for
// builds it itself. That is the ordinary path for the first request after a
// version is created, and the fallback that keeps a version servable when no peer
// ever built one.
func TestEnsureIndex_BuildsWhenNobodyHasTheArtifact(t *testing.T) {
	fetcher := &stubIndexFetcher{} // nobody holds anything
	installer := &stubIndexInstaller{}
	puller := &recordingPuller{}
	// The rest of the plane's dependencies are the ones newCursorPlane supplies:
	// this case has to run PAST the fetch, all the way into the ordinary pull.
	tr := &tracer{}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		IndexFetcher:   fetcher,
		IndexInstaller: installer,
		IndexManager:   &stubIndexStore{},
		WAL:            &stubWAL{t: tr},
		Executor:       &stubExecutor{t: tr, docIDs: []string{"doc-1"}},
		Puller:         puller,
		Verify:         func(context.Context, string, int64) bool { return true },
		ResolveReplicas: func(context.Context) ([]string, error) {
			return []string{"peer-a", "peer-b"}, nil
		},
		Resolve: func(context.Context, string, int64) (string, bool, error) { return "peer-a", true, nil },
		Logger:  zap.NewNop(),
	})

	if err := dp.EnsureIndex(context.Background(), "kb-1", 7); err != nil {
		t.Fatalf("EnsureIndex: %v", err)
	}
	if len(puller.pulled) != 1 || puller.pulled[0] != 7 {
		t.Fatalf("pulled = %v, want [7]: with no artifact anywhere the node has to pull and build", puller.pulled)
	}
	if got := installer.installedEntries(); len(got) != 0 {
		t.Fatalf("installed = %v, want nothing", got)
	}
}

// slowIndexFetcher blocks inside FetchIndex until released, so a test can hold a
// fetch open and watch what the second caller does.
type slowIndexFetcher struct {
	inner   *stubIndexFetcher
	entered chan struct{}
	release chan struct{}

	mu    sync.Mutex
	calls int
}

func (s *slowIndexFetcher) FetchIndex(ctx context.Context, sourceAddr, kbID string, versionID int64) ([]byte, []byte, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	select {
	case s.entered <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	return s.inner.FetchIndex(ctx, sourceAddr, kbID, versionID)
}

func (s *slowIndexFetcher) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// TestFetchIndexFromPeers_SharesOneFetchAcrossConcurrentCallers pins the
// deduplication half of H9 of docs/参考/code-review-2026-10-18.md.
//
// The query path asks for the artifact on every PENDING query and the catch-up loop
// on every round, so the same version is asked about repeatedly and concurrently.
// Each ask used to download the whole artifact and rewrite the file on disk
// (InstallIndex serialises per version, so the rewrites queued up rather than
// overlapping).
func TestFetchIndexFromPeers_SharesOneFetchAcrossConcurrentCallers(t *testing.T) {
	fetcher := &slowIndexFetcher{
		inner:   &stubIndexFetcher{fetchable: map[string][]byte{"peer-a": []byte("artifact")}},
		entered: make(chan struct{}, 8),
		release: make(chan struct{}),
	}
	dp := newFetchPlane(fetcher, &stubIndexInstaller{}, "peer-a")

	type result struct {
		installed bool
		err       error
	}

	// First caller: reaches the download and stays there.
	first := make(chan result, 1)
	go func() {
		installed, err := dp.FetchIndexFromPeers(context.Background(), "kb-1", 7)
		first <- result{installed, err}
	}()
	<-fetcher.entered

	// Second caller, while the first download is still open: it must attach to that
	// download instead of starting another.
	second := make(chan result, 1)
	go func() {
		installed, err := dp.FetchIndexFromPeers(context.Background(), "kb-1", 7)
		second <- result{installed, err}
	}()
	time.Sleep(100 * time.Millisecond)
	if got := fetcher.callCount(); got != 1 {
		t.Fatalf("FetchIndex was called %d times while one download was open, want 1 (the second caller must share it)", got)
	}

	close(fetcher.release)
	for i, ch := range []chan result{first, second} {
		r := <-ch
		if r.err != nil {
			t.Fatalf("caller %d: %v", i, r.err)
		}
		if !r.installed {
			t.Errorf("caller %d did not see the artifact as installed", i)
		}
	}
	if got := fetcher.callCount(); got != 1 {
		t.Errorf("FetchIndex ran %d times for one version, want 1", got)
	}
}

// existingArtifactIndexStore answers IndexExists with true and TriggerBuild with a
// tattle, so a test can tell "asked the disk" from "asked the cluster".
type existingArtifactIndexStore struct {
	mu          sync.Mutex
	existsCalls int
	builds      int
}

func (s *existingArtifactIndexStore) Search(context.Context, string, int64, []float32, int) ([]types.SearchResult, error) {
	return nil, nil
}

// TrySearch reports "cannot answer right now": an empty answer would read as "no
// matches" to the query path (§9.1 risk 1).
func (s *existingArtifactIndexStore) TrySearch(context.Context, string, int64, []float32, int) ([]types.SearchResult, bool, error) {
	return nil, false, nil
}

func (s *existingArtifactIndexStore) TriggerBuild(context.Context, string, int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.builds++
	return nil
}

func (s *existingArtifactIndexStore) TriggerBuildBackfill(context.Context, string, int64) error {
	return nil
}

func (s *existingArtifactIndexStore) IndexExists(context.Context, string, int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.existsCalls++
	return true, nil
}

func (s *existingArtifactIndexStore) EnforceDiskRetention(context.Context, string, []int64) error {
	return nil
}

// TestEnsureOwnIndex_AsksTheDiskBeforeTheCluster pins the ordering half of H9: a
// version whose artifact is already here must not be re-downloaded on every
// EnsureIndex.
func TestEnsureOwnIndex_AsksTheDiskBeforeTheCluster(t *testing.T) {
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{"peer-a": []byte("artifact")}}
	store := &existingArtifactIndexStore{}
	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		IndexManager:   store,
		IndexFetcher:   fetcher,
		IndexInstaller: &stubIndexInstaller{},
		ResolveReplicas: func(context.Context) ([]string, error) {
			return []string{"peer-a"}, nil
		},
		Logger: zap.NewNop(),
	})

	if err := dp.ensureOwnIndex(context.Background(), "kb-1", 7); err != nil {
		t.Fatalf("ensureOwnIndex: %v", err)
	}
	if got := fetcher.fetchedTargets(); len(got) != 0 {
		t.Errorf("the artifact was fetched from %v even though it is already on this node's disk", got)
	}
	store.mu.Lock()
	exists := store.existsCalls
	builds := store.builds
	store.mu.Unlock()
	if exists == 0 {
		t.Error("IndexExists was never consulted")
	}
	if builds != 0 {
		t.Errorf("TriggerBuild ran %d times for a version that is already present", builds)
	}
}

type stubActiveMeta struct {
	kb      types.KnowledgeBaseMeta
	version types.VersionMeta
}

func (s *stubActiveMeta) GetKB(_ context.Context, _ string) (types.KnowledgeBaseMeta, error) {
	return s.kb, nil
}

func (s *stubActiveMeta) GetVersion(_ context.Context, _ string, _ int64) (types.VersionMeta, error) {
	return s.version, nil
}

type syncActiveIndexStore struct {
	mu       sync.Mutex
	exists   bool
	resident bool
	builds   int
	removes  int
}

func (s *syncActiveIndexStore) Search(context.Context, string, int64, []float32, int) ([]types.SearchResult, error) {
	return nil, nil
}
func (s *syncActiveIndexStore) TriggerBuild(context.Context, string, int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.builds++
	return nil
}
func (s *syncActiveIndexStore) TriggerBuildBackfill(context.Context, string, int64) error {
	return nil
}
func (s *syncActiveIndexStore) IndexExists(context.Context, string, int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exists, nil
}
func (s *syncActiveIndexStore) Resident(string, int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resident
}
func (s *syncActiveIndexStore) RemoveDiskArtifact(context.Context, string, int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.resident || !s.exists {
		return false, nil
	}
	s.exists = false
	s.removes++
	return true, nil
}
func (s *syncActiveIndexStore) EnforceDiskRetention(context.Context, string, []int64) error {
	return nil
}

func TestSyncActiveArtifactToDisk_Rank1PullsRank2SkipsPendingSkips(t *testing.T) {
	const (
		kbID      = "kb-active"
		versionID = int64(5)
	)
	addrs := []string{"s1:7000", "s2:7000", "s3:7000"}
	ranked := owner.BucketedOwners(kbID, versionID, addrs, len(addrs), owner.DefaultVersionBucketSize)
	rank0Addr, rank1Addr, rank2Addr := ranked[0], ranked[1], ranked[2]
	nodeIDFor := map[string]int64{"s1:7000": 11, "s2:7000": 12, "s3:7000": 13}

	snap := storage.Snapshot{
		Placement: storage.Placement{KBID: kbID, Epoch: 1, ReplicaIDs: []int64{11, 12, 13}, RequiredReplicas: 3},
		Nodes: []storage.Node{
			{ID: 11, Addr: "s1:7000", State: storage.NodeActive},
			{ID: 12, Addr: "s2:7000", State: storage.NodeActive},
			{ID: 13, Addr: "s3:7000", State: storage.NodeActive},
		},
	}

	makePlane := func(selfAddr string, status types.DataStatus) (*LocalDataPlane, *stubIndexFetcher, *stubIndexInstaller, *syncActiveIndexStore) {
		fetcher := &stubIndexFetcher{fetchable: map[string][]byte{rank0Addr: []byte("index-payload")}}
		installer := &stubIndexInstaller{}
		idx := &syncActiveIndexStore{}
		dp := NewLocalDataPlane(LocalDataPlaneConfig{
			NodeID: nodeIDFor[selfAddr],
			Placement: func(context.Context, string) (storage.Snapshot, error) {
				return snap, nil
			},
			IndexManager:   idx,
			IndexFetcher:   fetcher,
			IndexInstaller: installer,
			ActiveMeta: &stubActiveMeta{
				kb:      types.KnowledgeBaseMeta{KBID: kbID, ActiveVersionID: versionID},
				version: types.VersionMeta{KBID: kbID, VersionID: versionID, DataStatus: status},
			},
			ResolveReplicas: func(context.Context) ([]string, error) {
				var peers []string
				for _, a := range addrs {
					if a != selfAddr {
						peers = append(peers, a)
					}
				}
				return peers, nil
			},
			Logger: zap.NewNop(),
		})
		dp.advanceLocalVersion(kbID, versionID)
		return dp, fetcher, installer, idx
	}

	// 1. rank-1 pulls durable active artifact from rank-0 onto disk without building.
	dp1, f1, inst1, idx1 := makePlane(rank1Addr, types.DataStatusDurable)
	if err := dp1.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("rank-1 SyncActiveArtifactToDisk: %v", err)
	}
	if len(f1.fetchedTargets()) == 0 || len(inst1.installedEntries()) != 1 {
		t.Fatalf("rank-1 should pull and install artifact: fetches=%v installed=%v", f1.fetchedTargets(), inst1.installedEntries())
	}
	if idx1.builds != 0 {
		t.Fatalf("SyncActiveArtifactToDisk must never trigger build, got %d", idx1.builds)
	}

	// 2. rank-2 skips pulling (disk k=2).
	dp2, f2, inst2, _ := makePlane(rank2Addr, types.DataStatusDurable)
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("rank-2 SyncActiveArtifactToDisk: %v", err)
	}
	if len(f2.fetchedTargets()) != 0 || len(inst2.installedEntries()) != 0 {
		t.Fatalf("rank-2 must skip pulling, got fetches=%v installed=%v", f2.fetchedTargets(), inst2.installedEntries())
	}

	// 3. PENDING version is skipped on rank-1.
	dpPending, fPending, instPending, _ := makePlane(rank1Addr, types.DataStatusPending)
	if err := dpPending.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("pending SyncActiveArtifactToDisk: %v", err)
	}
	if len(fPending.fetchedTargets()) != 0 || len(instPending.installedEntries()) != 0 {
		t.Fatalf("pending version must not be pulled, got fetches=%v installed=%v", fPending.fetchedTargets(), instPending.installedEntries())
	}
}

type dataOnlyPuller struct {
	mu    sync.Mutex
	pulls int
}

func (p *dataOnlyPuller) PullVersionData(_ context.Context, _ string, _ string, _ int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pulls++
	return nil
}

func TestEnsureData_DoesNotTriggerBuild(t *testing.T) {
	puller := &dataOnlyPuller{}
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{"peer:7000": []byte("idx")}}
	installer := &stubIndexInstaller{}
	idx := &syncActiveIndexStore{}

	dp := NewLocalDataPlane(LocalDataPlaneConfig{
		Puller:         puller,
		Verify:         func(context.Context, string, int64) bool { return true },
		Resolve:        func(context.Context, string, int64) (string, bool, error) { return "peer:7000", true, nil },
		IndexManager:   idx,
		IndexFetcher:   fetcher,
		IndexInstaller: installer,
		Logger:         zap.NewNop(),
	})

	if err := dp.EnsureData(context.Background(), "kb-data-only", 3); err != nil {
		t.Fatalf("EnsureData: %v", err)
	}
	if puller.pulls != 1 {
		t.Fatalf("pulls = %d, want 1", puller.pulls)
	}
	if got := dp.localVersionOf("kb-data-only"); got != 3 {
		t.Fatalf("local cursor = %d, want 3", got)
	}
	if idx.builds != 0 || len(fetcher.fetchedTargets()) != 0 || len(installer.installedEntries()) != 0 {
		t.Fatalf("EnsureData must not build or fetch index: builds=%d fetches=%v installs=%v",
			idx.builds, fetcher.fetchedTargets(), installer.installedEntries())
	}
}

type standbyPeerState struct {
	cursor int64
	err    error
}

type standbyCursorQuerier struct {
	mu    sync.Mutex
	peers map[string]standbyPeerState
}

func (q *standbyCursorQuerier) LocalVersionOf(_ context.Context, peerAddr, _ string) (int64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	st, ok := q.peers[peerAddr]
	if !ok {
		return 0, errors.New("unknown peer")
	}
	return st.cursor, st.err
}

func TestSyncActiveArtifactToDisk_Rank2BackfillAndRecoveryGC(t *testing.T) {
	const (
		kbID      = "kb-standby-gc"
		versionID = int64(5)
	)
	addrs := []string{"s1:7000", "s2:7000", "s3:7000"}
	ranked := owner.BucketedOwners(kbID, versionID, addrs, len(addrs), owner.DefaultVersionBucketSize)
	rank0Addr, rank1Addr, rank2Addr := ranked[0], ranked[1], ranked[2]
	nodeIDFor := map[string]int64{"s1:7000": 11, "s2:7000": 12, "s3:7000": 13}
	snap := storage.Snapshot{
		Placement: storage.Placement{KBID: kbID, Epoch: 1, ReplicaIDs: []int64{11, 12, 13}, RequiredReplicas: 3},
		Nodes: []storage.Node{
			{ID: 11, Addr: "s1:7000", State: storage.NodeActive},
			{ID: 12, Addr: "s2:7000", State: storage.NodeActive},
			{ID: 13, Addr: "s3:7000", State: storage.NodeActive},
		},
	}

	now := time.Unix(1000, 0)
	var nowMu sync.Mutex
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		nowMu.Lock()
		defer nowMu.Unlock()
		now = now.Add(d)
	}

	querier := &standbyCursorQuerier{
		peers: map[string]standbyPeerState{
			rank0Addr: {cursor: versionID},
			rank1Addr: {cursor: versionID},
		},
	}
	fetcher := &stubIndexFetcher{fetchable: map[string][]byte{rank1Addr: []byte("rank1-standby-payload")}}
	installer := &stubIndexInstaller{}
	idx := &syncActiveIndexStore{}

	dp2 := NewLocalDataPlane(LocalDataPlaneConfig{
		NodeID: nodeIDFor[rank2Addr],
		Placement: func(context.Context, string) (storage.Snapshot, error) {
			return snap, nil
		},
		IndexManager:   idx,
		IndexFetcher:   fetcher,
		IndexInstaller: installer,
		CursorQuerier:  querier,
		ActiveMeta: &stubActiveMeta{
			kb:      types.KnowledgeBaseMeta{KBID: kbID, ActiveVersionID: versionID},
			version: types.VersionMeta{KBID: kbID, VersionID: versionID, DataStatus: types.DataStatusDurable},
		},
		ResolveReplicas: func(context.Context) ([]string, error) {
			var peers []string
			for _, a := range addrs {
				if a != rank2Addr {
					peers = append(peers, a)
				}
			}
			return peers, nil
		},
		ActiveStandbyFailoverGrace:   10 * time.Second,
		ActiveStandbyRecoveryGCGrace: 20 * time.Second,
		Now:                          clock,
		Logger:                       zap.NewNop(),
	})
	dp2.advanceLocalVersion(kbID, versionID)

	// 1. Both Top-2 healthy: rank-2 skips pulling.
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("healthy SyncActiveArtifactToDisk: %v", err)
	}
	if len(installer.installedEntries()) != 0 {
		t.Fatalf("expected 0 installs while Top-2 healthy, got %v", installer.installedEntries())
	}

	// 2. rank-0 goes down -> before failover grace expires, rank-2 still skips.
	querier.mu.Lock()
	querier.peers[rank0Addr] = standbyPeerState{err: errors.New("connection refused")}
	querier.mu.Unlock()
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("pre-grace SyncActiveArtifactToDisk: %v", err)
	}
	if len(installer.installedEntries()) != 0 {
		t.Fatalf("expected 0 installs before failover grace, got %v", installer.installedEntries())
	}

	// 3. Past failover grace -> rank-2 backfills active artifact to disk (not memory).
	advanceClock(10 * time.Second)
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("post-grace SyncActiveArtifactToDisk: %v", err)
	}
	if len(installer.installedEntries()) != 1 {
		t.Fatalf("expected 1 standby backfill install, got %v", installer.installedEntries())
	}
	idx.mu.Lock()
	idx.exists = true
	idx.resident = true // Simulate rank-2 temporarily serving during outage
	idx.mu.Unlock()

	// 4. rank-0 comes back and catches up: if rank-2 is still resident in memory, GC must NOT remove it.
	querier.mu.Lock()
	querier.peers[rank0Addr] = standbyPeerState{cursor: versionID}
	querier.mu.Unlock()
	advanceClock(30 * time.Second)
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("resident GC guard SyncActiveArtifactToDisk: %v", err)
	}
	idx.mu.Lock()
	if !idx.exists || idx.removes != 0 {
		idx.mu.Unlock()
		t.Fatalf("resident rank-2 artifact must not be GC'd (exists=%v removes=%d)", idx.exists, idx.removes)
	}
	idx.resident = false // Evicted from L0 back to cold disk
	idx.mu.Unlock()

	// 5. Start recovery GC timer -> before grace expires, disk copy remains.
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("start recovery GC timer: %v", err)
	}
	advanceClock(10 * time.Second)
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("pre-GC-grace SyncActiveArtifactToDisk: %v", err)
	}
	idx.mu.Lock()
	if !idx.exists || idx.removes != 0 {
		idx.mu.Unlock()
		t.Fatalf("must not GC before recovery GC grace (exists=%v removes=%d)", idx.exists, idx.removes)
	}
	idx.mu.Unlock()

	// 6. Past recovery GC grace -> rank-2 removes temporary disk artifact.
	advanceClock(10 * time.Second)
	if err := dp2.SyncActiveArtifactToDisk(context.Background(), kbID); err != nil {
		t.Fatalf("post-GC-grace SyncActiveArtifactToDisk: %v", err)
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.exists || idx.removes != 1 {
		t.Fatalf("expected rank-2 standby artifact auto-GC'd after grace (exists=%v removes=%d)", idx.exists, idx.removes)
	}
}
