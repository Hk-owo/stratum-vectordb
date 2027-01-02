package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.uber.org/zap"

	"stratum/internal/coordinator"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/index"
	"stratum/internal/plane"
	"stratum/internal/raft"
	"stratum/internal/tombstone"
	"stratum/internal/types"
	"stratum/internal/versiondoc"
	"stratum/internal/wal"
)

// TestLoadConfig_OverlaysDefaults verifies that a YAML config file overrides
// the single-node defaults while unset fields keep their defaults.
// testReplayRetry is the crash-replay budget the tests drive: the same values
// defaultConfig() supplies, kept in one place so a test that wants a different
// budget does not have to restate the whole struct.
var testReplayRetry = replayRetry{MaxAttempts: crashReplayMaxAttempts, BaseMS: crashReplayRetryBaseMillis}

func TestLoadConfig_OverlaysDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	content := `node:
  node_id: 2
  grpc_addr: "0.0.0.0:7000"
  raft_addr: "0.0.0.0:8001"

raft:
  deleted_log_limit: 4096
  peers:
    - id: 1
      addr: "node1:8000"
      service_addr: "node1:7000"
    - id: 2
      addr: "node2:8001"
      service_addr: "node2:7001"
    - id: 3
      addr: "node3:8002"
      service_addr: "node3:7002"

storage:
  data_dir: "/var/lib/stratum/node2"

vecstore:
  grpc_addr: "mock-embed:8080"

embed:
  service_addr: "http://mock-embed:8080"

index_manager:
  lru_capacity: 32
  load_wait_timeout_ms: 8000
  callback_max_retries: 5
  callback_retry_base_interval_ms: 400

write_coordinator:
  max_retries: 6
  retry_base_interval_ms: 150

delete_coordinator:
  max_retries: 7
  retry_base_interval_ms: 600

bloom_filter:
  expected_items: 2000000
  false_positive_rate: 0.02

gc:
  sweep_interval_s: 1234

reconcile:
  deleted_versions_incremental: true
  deleted_versions_incremental_interval_s: 90
  deleted_versions_log_page: 256
  deleted_versions_interval_s: 7200
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}

	if cfg.NodeID != 2 {
		t.Errorf("NodeID = %d, want 2", cfg.NodeID)
	}
	if cfg.GRPCAddr != "0.0.0.0:7000" {
		t.Errorf("GRPCAddr = %q", cfg.GRPCAddr)
	}
	if cfg.RaftAddr != "0.0.0.0:8001" {
		t.Errorf("RaftAddr = %q", cfg.RaftAddr)
	}
	if cfg.DataDir != "/var/lib/stratum/node2" {
		t.Errorf("DataDir = %q", cfg.DataDir)
	}
	if cfg.VecstoreGRPCAddr != "mock-embed:8080" {
		t.Errorf("VecstoreGRPCAddr = %q", cfg.VecstoreGRPCAddr)
	}
	if cfg.EmbedServiceAddr != "http://mock-embed:8080" {
		t.Errorf("EmbedServiceAddr = %q", cfg.EmbedServiceAddr)
	}
	if len(cfg.Peers) != 3 {
		t.Fatalf("Peers = %d, want 3", len(cfg.Peers))
	}
	if cfg.Peers[1].ID != 2 || cfg.Peers[1].RaftAddr != "node2:8001" || cfg.Peers[1].ServiceAddr != "node2:7001" {
		t.Errorf("Peers[1] = %+v", cfg.Peers[1])
	}
	if cfg.DeletedLogLimit != 4096 {
		t.Errorf("DeletedLogLimit = %d, want the configured 4096", cfg.DeletedLogLimit)
	}
	if cfg.IndexLRUCapacity != 32 {
		t.Errorf("IndexLRUCapacity = %d, want 32", cfg.IndexLRUCapacity)
	}
	if cfg.IndexLoadWaitTimeout != 8*time.Second {
		t.Errorf("IndexLoadWaitTimeout = %v, want 8s", cfg.IndexLoadWaitTimeout)
	}
	if cfg.WriteMaxRetries != 6 || cfg.WriteRetryBaseMS != 150 {
		t.Errorf("write coordinator = %d/%d", cfg.WriteMaxRetries, cfg.WriteRetryBaseMS)
	}
	if cfg.DeleteMaxRetries != 7 || cfg.DeleteRetryBaseMS != 600 {
		t.Errorf("delete coordinator = %d/%d", cfg.DeleteMaxRetries, cfg.DeleteRetryBaseMS)
	}
	if cfg.BloomExpectedItems != 2000000 || cfg.BloomFalsePositiveRate != 0.02 {
		t.Errorf("bloom = %d/%f, want 2000000/0.02", cfg.BloomExpectedItems, cfg.BloomFalsePositiveRate)
	}
	if cfg.GCSweepIntervalSec != 1234 {
		t.Errorf("GCSweepIntervalSec = %d, want 1234", cfg.GCSweepIntervalSec)
	}
	// The deletion sweep's knobs. They used to be constants, and the interval's MEANING
	// changed with them (it now bounds how old the last full live-chain pass may get), so
	// an operator's value has to arrive intact.
	if !cfg.ReconcileDeletionsIncremental {
		t.Error("ReconcileDeletionsIncremental = false, want the configured true")
	}
	if cfg.ReconcileDeletionsIncrementalIntervalS != 90 {
		t.Errorf("ReconcileDeletionsIncrementalIntervalS = %d, want 90", cfg.ReconcileDeletionsIncrementalIntervalS)
	}
	if cfg.ReconcileDeletionsLogPage != 256 {
		t.Errorf("ReconcileDeletionsLogPage = %d, want 256", cfg.ReconcileDeletionsLogPage)
	}
	if cfg.ReconcileDeletedVersionsIntervalS != 7200 {
		t.Errorf("ReconcileDeletedVersionsIntervalS = %d, want 7200", cfg.ReconcileDeletedVersionsIntervalS)
	}
}

// TestLoadConfig_UnsetFieldsKeepDefaults verifies unset YAML fields fall back
// to defaultConfig() values.
func TestLoadConfig_UnsetFieldsKeepDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("node:\n  node_id: 3\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}

	if cfg.NodeID != 3 {
		t.Errorf("NodeID = %d, want 3", cfg.NodeID)
	}
	// Unset fields keep single-node defaults.
	if cfg.GRPCAddr != "0.0.0.0:7000" {
		t.Errorf("GRPCAddr = %q, want default", cfg.GRPCAddr)
	}
	if len(cfg.Peers) != 1 {
		t.Errorf("Peers = %d, want default 1", len(cfg.Peers))
	}
	if cfg.IndexLRUCapacity != 16 {
		t.Errorf("IndexLRUCapacity = %d, want default 16", cfg.IndexLRUCapacity)
	}
}

// TestLoadConfig_BuildAbandonWindowIsIndependentOfTheColdPolicy pins the bug
// this test was written with: the §8.8 abandoned-artifact window used to be
// parsed inside the cold-threshold branch, so a config that set only
// build_abandon_timeout_ms had it silently ignored — the sweeper kept its
// default while the operator believed they had chosen a value. The two settings
// are independent: a node that never reshapes a version still leaves remains
// behind when a build dies.
func TestLoadConfig_BuildAbandonWindowIsIndependentOfTheColdPolicy(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	content := "index_manager:\n  build_abandon_timeout_ms: 90000\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}

	if cfg.IndexBuildAbandonTimeout != 90*time.Second {
		t.Errorf("IndexBuildAbandonTimeout = %v, want 90s — the §8.8 window must not depend on cold_threshold_ms",
			cfg.IndexBuildAbandonTimeout)
	}
	if cfg.IndexColdThreshold != 0 {
		t.Errorf("IndexColdThreshold = %v, want 0 (unset)", cfg.IndexColdThreshold)
	}
}

// TestRunCrashRecovery verifies the three-way dispatch of WAL
// PendingRecords through the coordinator layer.
func TestRunCrashRecovery(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	wc := coordinator.NewMockWriteCoordinator()
	dc := coordinator.NewMockDeleteCoordinator()
	dvc := coordinator.NewMockDeleteVersionCoordinator()
	w := wal.NewMockWAL()

	changes := []types.DocChange{{Op: types.ChangeOpAdd, DocID: "doc-1", Content: "hello"}}

	records := []types.PendingRecord{
		{Type: types.PendingRecordTypeDeleteMark, KBID: "kb-del"},
		{Type: types.PendingRecordTypeVersionDelete, KBID: "kb-vdel", VersionID: 7},
		{Type: types.PendingRecordTypeVersionWrite, KBID: "kb-w", VersionID: 9, ParentVersionID: 3, Changes: changes},
		// No replay input: must be skipped (counter bumped), not replayed.
		{Type: types.PendingRecordTypeVersionWrite, KBID: "kb-x", VersionID: 11},
	}

	runCrashRecovery(ctx, logger, records, wc, dc, dvc, w, testReplayRetry)

	if got := dc.Calls(); len(got) != 1 || got[0] != "kb-del" {
		t.Errorf("DeleteCoordinator calls = %v, want [kb-del]", got)
	}
	if got := dvc.ResumeCalls(); len(got) != 1 || got[0] != (coordinator.VersionDeleteResume{KBID: "kb-vdel", VersionID: 7}) {
		t.Errorf("DeleteVersionCoordinator resume calls = %v, want [{kb-vdel 7}]", got)
	}
	if got := dvc.Calls(); len(got) != 1 || got[0] != "kb-vdel" {
		t.Errorf("DeleteVersionCoordinator calls = %v, want [kb-vdel] — the sibling sweep still runs", got)
	}
	replays := wc.ReplayCalls()
	if len(replays) != 1 {
		t.Fatalf("ReplayVersionStorageWrites calls = %d, want 1", len(replays))
	}
	if replays[0].KBID != "kb-w" || replays[0].VersionID != 9 || replays[0].ParentVersionID != 3 || len(replays[0].Changes) != 1 {
		t.Errorf("replay call = %+v, want {kb-w, parent 3, version 9, 1 change}", replays[0])
	}

	// The input-less VersionWrite must have bumped the replay counter
	// instead of being replayed.
	got := w.GetReplayCounters()
	if len(got) != 1 || got[0].Record.Type != types.PendingRecordTypeVersionWrite || got[0].Record.VersionID != 11 || got[0].RetryCount != 1 {
		t.Errorf("replay counters = %+v, want 1 bump for {VersionWrite, 11}", got)
	}
}

// TestRunCrashRecovery_ReplayFailuresSkipped verifies the crash-recovery
// replay policy: a PendingRecord that cannot be replayed (after the
// bounded in-process retries) is skipped and counted instead of aborting
// startup, and later records are still processed.
func TestRunCrashRecovery_ReplayFailuresSkipped(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	wc := coordinator.NewMockWriteCoordinator()
	dc := coordinator.NewMockDeleteCoordinator()
	dvc := coordinator.NewMockDeleteVersionCoordinator()
	w := wal.NewMockWAL()

	changes := []types.DocChange{{Op: types.ChangeOpAdd, DocID: "doc-1", Content: "hello"}}

	// Every coordinator call fails — recovery must skip each record
	// (bumping the replay counter) and keep going, never aborting.
	dc.SetExecuteResult(errors.New("boom"))
	dvc.SetExecuteResult(errors.New("boom"))
	dvc.SetResumeResult(errors.New("boom"))
	wc.SetReplayResult(errors.New("embed down"))

	records := []types.PendingRecord{
		{Type: types.PendingRecordTypeDeleteMark, KBID: "kb-del"},
		{Type: types.PendingRecordTypeVersionDelete, KBID: "kb-vdel", VersionID: 7},
		{Type: types.PendingRecordTypeVersionWrite, KBID: "kb-w", VersionID: 9, ParentVersionID: 3, Changes: changes},
		// No replay input: skipped without replaying, counter bumped.
		{Type: types.PendingRecordTypeVersionWrite, KBID: "kb-x", VersionID: 11},
	}

	// Must not abort: runCrashRecovery has no error return — all four
	// records are skipped and surfaced via the replay counter.
	runCrashRecovery(ctx, logger, records, wc, dc, dvc, w, testReplayRetry)

	// Each record was attempted (with retries) or skipped exactly once.
	if got := dc.Calls(); len(got) != crashReplayMaxAttempts {
		t.Errorf("DeleteCoordinator calls = %v, want %d retries of kb-del", got, crashReplayMaxAttempts)
	}
	if got := dvc.ResumeCalls(); len(got) != crashReplayMaxAttempts {
		t.Errorf("DeleteVersionCoordinator resume calls = %v, want %d retries of {kb-vdel, 7}", got, crashReplayMaxAttempts)
	}
	if got := dvc.Calls(); len(got) != 0 {
		t.Errorf("DeleteVersionCoordinator Execute calls = %v, want none: the record's own resume never finished, "+
			"so the sibling sweep must not run", got)
	}
	if got := wc.ReplayCalls(); len(got) != crashReplayMaxAttempts {
		t.Errorf("ReplayVersionStorageWrites calls = %v, want %d retries of kb-w", got, crashReplayMaxAttempts)
	}

	got := w.GetReplayCounters()
	if len(got) != 4 {
		t.Fatalf("replay counters = %+v, want 4 bumped records", got)
	}
	byType := map[types.PendingRecordType]bool{}
	for _, c := range got {
		byType[c.Record.Type] = true
		if c.RetryCount != 1 {
			t.Errorf("counter for %+v: RetryCount = %d, want 1", c.Record, c.RetryCount)
		}
	}
	if !byType[types.PendingRecordTypeDeleteMark] ||
		!byType[types.PendingRecordTypeVersionDelete] ||
		!byType[types.PendingRecordTypeVersionWrite] {
		t.Errorf("replay counters missing a record type: %+v", got)
	}
}

// TestRunCrashRecovery_VersionWriteKBNotFoundSkipped is the regression
// test for the reported crash loop: a node whose WAL holds a
// VERSION_ID-without-COMMIT record whose KB is absent from the (not yet
// caught-up) raft state machine must start up instead of dying on
// "crash recovery failed".
func TestRunCrashRecovery_VersionWriteKBNotFoundSkipped(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	wc := coordinator.NewMockWriteCoordinator()
	dc := coordinator.NewMockDeleteCoordinator()
	dvc := coordinator.NewMockDeleteVersionCoordinator()
	w := wal.NewMockWAL()

	changes := []types.DocChange{{Op: types.ChangeOpAdd, DocID: "doc-1", Content: "hello"}}
	wc.SetReplayResult(stratumerrors.ErrKnowledgeBaseNotFound)

	records := []types.PendingRecord{
		{Type: types.PendingRecordTypeVersionWrite, KBID: "kb-gone", VersionID: 2, ParentVersionID: 1, Changes: changes},
	}

	runCrashRecovery(ctx, logger, records, wc, dc, dvc, w, testReplayRetry)

	got := w.GetReplayCounters()
	if len(got) != 1 || got[0].Record.VersionID != 2 || got[0].Record.KBID != "kb-gone" {
		t.Fatalf("replay counters = %+v, want one bump for {VersionWrite, kb-gone, v2}", got)
	}
}

// TestRunCrashRecovery_VersionWriteRetrySucceeds verifies the bounded
// in-process retry window: a replay that fails transiently and then
// succeeds must not be skipped or counted.
func TestRunCrashRecovery_VersionWriteRetrySucceeds(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	wc := coordinator.NewMockWriteCoordinator()
	dc := coordinator.NewMockDeleteCoordinator()
	dvc := coordinator.NewMockDeleteVersionCoordinator()
	w := wal.NewMockWAL()

	changes := []types.DocChange{{Op: types.ChangeOpAdd, DocID: "doc-1", Content: "hello"}}
	attempts := 0
	wc.SetReplayFunc(func(_ context.Context, _ string, _, _ int64, _ []types.DocChange) error {
		attempts++
		if attempts < crashReplayMaxAttempts {
			return errors.New("transient")
		}
		return nil
	})

	records := []types.PendingRecord{
		{Type: types.PendingRecordTypeVersionWrite, KBID: "kb-ok", VersionID: 9, ParentVersionID: 3, Changes: changes},
	}

	runCrashRecovery(ctx, logger, records, wc, dc, dvc, w, testReplayRetry)

	if got := wc.ReplayCalls(); len(got) != crashReplayMaxAttempts {
		t.Errorf("ReplayVersionStorageWrites calls = %d, want %d (retried until success)", len(got), crashReplayMaxAttempts)
	}
	if got := w.GetReplayCounters(); len(got) != 0 {
		t.Errorf("replay counters = %+v, want none (replay eventually succeeded)", got)
	}
}

// reconcileRaftNode serves a fixed KB and version list for reconcile tests.
type reconcileRaftNode struct {
	kbs           []types.KnowledgeBaseMeta
	versions      map[string][]types.VersionMeta
	durableMarked []int64
}

func (r *reconcileRaftNode) ListKnowledgeBases(_ context.Context) ([]types.KnowledgeBaseMeta, error) {
	return r.kbs, nil
}
func (r *reconcileRaftNode) ListVersions(_ context.Context, kbID string) ([]types.VersionMeta, error) {
	return r.versions[kbID], nil
}

// LastVersionID mirrors the interface: the extreme value, from the same set.
// clusterStatusRaftNode embeds this stub, so it inherits the method too.
func (r *reconcileRaftNode) LastVersionID(_ context.Context, kbID string) (int64, error) {
	var tail int64
	for _, v := range r.versions[kbID] {
		if v.VersionID > tail {
			tail = v.VersionID
		}
	}
	return tail, nil
}

// ListVersionsInRange mirrors the interface; this stub is not exercised by it.
func (r *reconcileRaftNode) ListVersionsInRange(context.Context, string, *int64, *int64) ([]types.VersionMeta, error) {
	return nil, nil
}

// GetVersion satisfies raft.RaftNode, answering from the same fixture data.
func (r *reconcileRaftNode) GetVersion(_ context.Context, kbID string, versionID int64) (types.VersionMeta, error) {
	for _, v := range r.versions[kbID] {
		if v.VersionID == versionID {
			return v, nil
		}
	}
	return types.VersionMeta{}, nil
}
func (r *reconcileRaftNode) ProposeMarkVersionFailedPermanent(_ context.Context, _ string, _ int64, _ string, _ int32) error {
	return nil
}
func (r *reconcileRaftNode) ProposeCreateKB(_ context.Context, kb types.KnowledgeBaseMeta) error {
	return nil
}
func (r *reconcileRaftNode) ProposeUpdateKBMaxVersions(_ context.Context, _ string, _ int) ([]int64, int, error) {
	return nil, 0, nil
}
func (r *reconcileRaftNode) ProposeMarkKBDeleting(_ context.Context, kbID string) error { return nil }
func (r *reconcileRaftNode) ProposeMarkKBDeleteFailed(_ context.Context, kbID string) error {
	return nil
}
func (r *reconcileRaftNode) ProposeRemoveKBMeta(_ context.Context, kbID string) error { return nil }
func (r *reconcileRaftNode) IsLeader() bool                                           { return true }

func (r *reconcileRaftNode) ProposeCreateVersion(_ context.Context, kbID string, parentVersionID int64, opts ...raft.ProposeOption) (int64, error) {
	return 0, nil
}
func (r *reconcileRaftNode) ProposeMarkVersionDataDurable(_ context.Context, versionID int64) error {
	r.durableMarked = append(r.durableMarked, versionID)
	return nil
}

func (r *reconcileRaftNode) ProposeUpdateVersionSummary(_ context.Context, versionID int64, docIDSetHash string) error {
	r.durableMarked = append(r.durableMarked, versionID)
	return nil
}
func (r *reconcileRaftNode) ProposeRollback(_ context.Context, kbID string, targetVersionID int64) error {
	return nil
}
func (r *reconcileRaftNode) ProposeMarkVersionDeleting(_ context.Context, _ string, _ int64, _ types.VersionDeleteMode) ([]int64, error) {
	return nil, nil
}
func (r *reconcileRaftNode) ProposeRemoveVersionMeta(_ context.Context, kbID string, versionID int64) error {
	return nil
}

// ProposeDiscardVersion satisfies raft.RaftNode; these tests never discard.
func (r *reconcileRaftNode) ProposeDiscardVersion(_ context.Context, _ string, _ int64) error {
	return nil
}
func (r *reconcileRaftNode) GetKB(_ context.Context, kbID string) (types.KnowledgeBaseMeta, error) {
	return types.KnowledgeBaseMeta{}, nil
}
func (r *reconcileRaftNode) GetClusterStatus(_ context.Context) (types.ClusterStatus, error) {
	return types.ClusterStatus{}, nil
}

// TestReconcileIndexStatus verifies the disk-fact decision table:
// DURABLE+exists → reported in durable set; DURABLE+missing+ACTIVE → build triggered;
// DURABLE+missing+inactive → left absent; PENDING/FAILED_PERMANENT → skipped.
func TestReconcileIndexStatus(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	rn := &reconcileRaftNode{
		// v4 is the active version, which is what earns it a proactive rebuild now
		// that reconcile no longer rebuilds every missing artifact it can see (an
		// absent one is rebuilt on demand through EnsureIndex instead).
		kbs: []types.KnowledgeBaseMeta{{KBID: "kb-1", ActiveVersionID: 4}},
		versions: map[string][]types.VersionMeta{
			"kb-1": {
				{VersionID: 1, KBID: "kb-1", DataStatus: types.DataStatusDurable},         // exists: in durable set
				{VersionID: 2, KBID: "kb-1", DataStatus: types.DataStatusDurable},         // exists: in durable set
				{VersionID: 3, KBID: "kb-1", DataStatus: types.DataStatusPending},         // pending data: skipped
				{VersionID: 4, KBID: "kb-1", DataStatus: types.DataStatusDurable},         // missing + ACTIVE: rebuild
				{VersionID: 5, KBID: "kb-1", DataStatus: types.DataStatusFailedPermanent}, // terminal: skipped
				{VersionID: 6, KBID: "kb-1", DataStatus: types.DataStatusDurable},         // missing + inactive: left absent
			},
		},
	}
	exists := map[int64]bool{1: true, 2: true}
	im := &reconcileIndexMgr{
		exists:    exists,
		triggered: map[int64]bool{},
	}

	// Stage ①: the reconcile runs through the contract — the storage layer
	// reports the durable set (which owns the disk probing and the retention
	// policy), and reportEpoch publishes the data cursors.
	dp := plane.NewLocalDataPlane(plane.LocalDataPlaneConfig{IndexManager: im})
	cp := plane.NewLocalControlPlane(rn)
	durable := reconcileIndexStatus(ctx, logger, dp, cp, rn, 0)
	reportEpoch(ctx, logger, dp, cp, rn, durable)

	if len(durable) != 2 || durable[0].VersionID != 1 || durable[1].VersionID != 2 {
		t.Errorf("durable = %+v, want versions 1 and 2", durable)
	}
	if !im.triggered[4] {
		t.Error("version 4 (DURABLE+missing+ACTIVE) must trigger a rebuild")
	}
	if im.triggered[1] || im.triggered[2] || im.triggered[3] || im.triggered[5] || im.triggered[6] {
		t.Errorf("builds must not be triggered for versions 1/2/3/5/6; got %v", im.triggered)
	}
}

// TestReconcileIndexStatus_ReadsTheCursorBackBeforeAnythingElse pins the startup
// order docs/已实施/cursor-persistence-plan.md §3.5 asks for: the persisted cursor is read
// first, and it is right even when every artifact this node could have been
// inferred from is gone.
//
// The order matters because the step that follows (ReconcileIndexes) is about the
// ARTIFACTS — what to rebuild, what counts as durable. The cursor is not an input
// to that decision any more; it is a local fact read out of the node's own log, so
// what reconcile concludes about the disk cannot lower it.
func TestReconcileIndexStatus_ReadsTheCursorBackBeforeAnythingElse(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	const kbID = "kb-restart"
	rn := &reconcileRaftNode{
		kbs: []types.KnowledgeBaseMeta{{KBID: kbID, ActiveVersionID: 4}},
		versions: map[string][]types.VersionMeta{
			kbID: {
				{VersionID: 1, KBID: kbID, DataStatus: types.DataStatusDurable},
				{VersionID: 2, KBID: kbID, DataStatus: types.DataStatusDurable},
				{VersionID: 3, KBID: kbID, DataStatus: types.DataStatusDurable},
				{VersionID: 4, KBID: kbID, DataStatus: types.DataStatusDurable},
			},
		},
	}
	// Not one artifact survived — the state the retention policy leaves behind.
	im := &reconcileIndexMgr{exists: map[int64]bool{}, triggered: map[int64]bool{}}

	vdl := versiondoc.NewMockVersionDocList()
	if err := vdl.CommitVersion(ctx, kbID, 3, []string{"doc-1"}); err != nil {
		t.Fatalf("CommitVersion: %v", err)
	}

	dp := plane.NewLocalDataPlane(plane.LocalDataPlaneConfig{IndexManager: im, LocalVersions: vdl})
	cp := plane.NewLocalControlPlane(rn)

	durable := reconcileIndexStatus(ctx, logger, dp, cp, rn, 0)
	reportEpoch(ctx, logger, dp, cp, rn, durable)

	if !dp.HasCommittedVersion(ctx, kbID, 3) {
		t.Fatalf("HasCommittedVersion(v3) = false after startup reconcile, want true")
	}
	if len(durable) != 0 {
		t.Errorf("durable set = %v, want empty (no artifacts are on disk)", durable)
	}
}

func TestReportEpoch_ChecksQuorumForPendingOnlyKBWithRecoveredCursor(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	const kbID = "kb-pending-only"
	rn := &reconcileRaftNode{
		kbs: []types.KnowledgeBaseMeta{{KBID: kbID, ActiveVersionID: 0}},
		versions: map[string][]types.VersionMeta{
			kbID: {
				{VersionID: 1, KBID: kbID, DataStatus: types.DataStatusPending},
			},
		},
	}
	im := &reconcileIndexMgr{exists: map[int64]bool{1: true}, triggered: map[int64]bool{}}

	dp := plane.NewLocalDataPlane(plane.LocalDataPlaneConfig{
		IndexManager:    im,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"peer-2:9000"}, nil },
		ReplicaCount:    2,
		CursorQuerier: staticCursorQuerierStub{
			versions: map[string]int64{"peer-2:9000": 1},
		},
	})
	dp.MarkVersionContiguous(kbID, 1)
	cp := plane.NewLocalControlPlane(rn)

	durable := reconcileIndexStatus(ctx, logger, dp, cp, rn, 0)
	if len(durable) != 0 {
		t.Fatalf("ReconcileIndexes returned %v for PENDING-only KB, want empty", durable)
	}

	skipped := reportEpoch(ctx, logger, dp, cp, rn, durable)
	if skipped != 0 {
		t.Fatalf("reportEpoch skipped = %d, want 0", skipped)
	}
	if len(rn.durableMarked) != 1 || rn.durableMarked[0] != 1 {
		t.Fatalf("ReportEpoch marked data durable = %v, want [1]", rn.durableMarked)
	}
}

type staticPresenceStub struct {
	has map[string]bool
	err error
}

func (s staticPresenceStub) HasVersion(_ context.Context, peerAddr, _ string, _ int64) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	return s.has[peerAddr], nil
}

// TestReportEpoch_PromotesPendingViaVersionPresenceWithoutCursorQuerier pins
// production startup recovery after removing CursorQuerier: a restarted storage
// node with empty in-memory DataVersionsSnapshot discovers locally committed
// DATA_PENDING versions via CommitStore and promotes them to DATA_DURABLE once
// VersionPresence confirms quorum.
func TestReportEpoch_PromotesPendingViaVersionPresenceWithoutCursorQuerier(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	const kbID = "kb-pending-presence"
	rn := &reconcileRaftNode{
		kbs: []types.KnowledgeBaseMeta{{KBID: kbID, ActiveVersionID: 0}},
		versions: map[string][]types.VersionMeta{
			kbID: {
				{VersionID: 3, KBID: kbID, DataStatus: types.DataStatusPending},
			},
		},
	}
	vdl := versiondoc.NewMockVersionDocList()
	if err := vdl.CommitVersion(ctx, kbID, 3, []string{"doc-1"}); err != nil {
		t.Fatal(err)
	}

	// 1. Peer unreachable during boot -> skippedCount > 0 so startup retry continues.
	dpBooting := plane.NewLocalDataPlane(plane.LocalDataPlaneConfig{
		LocalVersions:   vdl,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"peer-2:9000"}, nil },
		ReplicaCount:    2,
		Presence:        staticPresenceStub{err: context.DeadlineExceeded},
	})
	cp := plane.NewLocalControlPlane(rn)
	if skipped := reportEpoch(ctx, logger, dpBooting, cp, rn, nil); skipped == 0 {
		t.Fatalf("reportEpoch while peer unreachable: skipped = 0, want > 0 to keep retrying")
	}
	if len(rn.durableMarked) != 0 {
		t.Fatalf("durableMarked while peer unreachable = %v, want empty", rn.durableMarked)
	}

	// 2. Peer comes up and confirms v3 -> promoted to DATA_DURABLE, skipped = 0.
	dpReady := plane.NewLocalDataPlane(plane.LocalDataPlaneConfig{
		LocalVersions:   vdl,
		ResolveReplicas: func(context.Context) ([]string, error) { return []string{"peer-2:9000"}, nil },
		ReplicaCount:    2,
		Presence:        staticPresenceStub{has: map[string]bool{"peer-2:9000": true}},
	})
	if skipped := reportEpoch(ctx, logger, dpReady, cp, rn, nil); skipped != 0 {
		t.Fatalf("reportEpoch with quorum: skipped = %d, want 0", skipped)
	}
	if len(rn.durableMarked) != 1 || rn.durableMarked[0] != 3 {
		t.Fatalf("durableMarked = %v, want [3]", rn.durableMarked)
	}
}

type staticCursorQuerierStub struct{ versions map[string]int64 }

func (s staticCursorQuerierStub) LocalVersionOf(_ context.Context, peerAddr, _ string) (int64, error) {
	return s.versions[peerAddr], nil
}

// reconcileIndexMgr implements index.IndexManager for reconcile tests.
type reconcileIndexMgr struct {
	exists    map[int64]bool
	triggered map[int64]bool
}

func (m *reconcileIndexMgr) IndexExists(_ context.Context, _ string, versionID int64) (bool, error) {
	return m.exists[versionID], nil
}
func (m *reconcileIndexMgr) TriggerBuild(_ context.Context, _ string, versionID int64) error {
	m.triggered[versionID] = true
	return nil
}
func (m *reconcileIndexMgr) Search(_ context.Context, kbID string, versionID int64, vector []float32, topK int) ([]types.SearchResult, error) {
	return nil, nil
}

// TrySearch reports "cannot answer right now": this stub exists for reconcile, and
// an empty answer here would read as "no matches" to the query path.
func (m *reconcileIndexMgr) Resident(string, int64) bool { return false }

func (m *reconcileIndexMgr) TrySearch(_ context.Context, kbID string, versionID int64, vector []float32, topK int) ([]types.SearchResult, bool, error) {
	return nil, false, nil
}
func (m *reconcileIndexMgr) RegisterBuildCallback(cb index.BuildCompleteCallback) {}
func (m *reconcileIndexMgr) RecordInterest(_ string, _ int64)                     {}
func (m *reconcileIndexMgr) Evict(_ context.Context, kbID string, versionID int64) error {
	return nil
}
func (m *reconcileIndexMgr) Discard(_ context.Context, kbID string, versionID int64) error {
	return nil
}
func (m *reconcileIndexMgr) EvictByKB(_ context.Context, kbID string) error { return nil }
func (m *reconcileIndexMgr) DeleteFilesByKB(_ context.Context, _ string) error {
	return nil
}
func (m *reconcileIndexMgr) EnforceDiskRetention(_ context.Context, _ string, _ []int64) error {
	return nil
}
func (m *reconcileIndexMgr) Ping(_ context.Context) error { return nil }
func (m *reconcileIndexMgr) LoadedCount() int             { return 0 }

// TriggerBuildBackfill satisfies index.IndexManager. Reconcile schedules through
// this one; for this implementation it is the same build as TriggerBuild.
func (m *reconcileIndexMgr) TriggerBuildBackfill(ctx context.Context, kbID string, versionID int64) error {
	return m.TriggerBuild(ctx, kbID, versionID)
}

func (m *reconcileIndexMgr) BuildCircuitOpen(string, int64) (index.BuildFailureSnapshot, bool) {
	return index.BuildFailureSnapshot{}, false
}
func (m *reconcileIndexMgr) ClearBuildFailure(string, int64)            {}
func (m *reconcileIndexMgr) FailedBuilds() []index.BuildFailureSnapshot { return nil }

// The recorder has to hand the coordinator an INTERFACE nil when this node keeps no table.
// A nil *PebbleStore wrapped in the interface would be non-nil, and the first call would
// dereference it.
func TestTombstoneRecorderKeepsNilUnwrapped(t *testing.T) {
	if got := tombstoneRecorder(nil); got != nil {
		t.Fatalf("tombstoneRecorder(nil) = %v, want a nil interface", got)
	}

	store, err := tombstone.NewPebbleStore(filepath.Join(t.TempDir(), "tombstone"))
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	defer store.Close()
	if got := tombstoneRecorder(store); got == nil {
		t.Fatal("tombstoneRecorder(store) = nil, want the store")
	}
}

// A sibling-sweep failure is not this record's debt: the targeted resume already wrote the
// completion record, so the WAL must not report the version as still pending.
func TestRunCrashRecovery_SiblingSweepFailureKeepsTheRecordPaid(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()

	wc := coordinator.NewMockWriteCoordinator()
	dc := coordinator.NewMockDeleteCoordinator()
	dvc := coordinator.NewMockDeleteVersionCoordinator()
	w := wal.NewMockWAL()

	dvc.SetExecuteResult(errors.New("sibling sweep is stuck"))

	records := []types.PendingRecord{
		{Type: types.PendingRecordTypeVersionDelete, KBID: "kb-vdel", VersionID: 7},
	}

	runCrashRecovery(ctx, logger, records, wc, dc, dvc, w, testReplayRetry)

	if got := dvc.ResumeCalls(); len(got) != 1 || got[0].VersionID != 7 {
		t.Fatalf("resume calls = %+v, want one for {kb-vdel, 7}", got)
	}
	// The scan still runs (and retries), but it is not what the record was waiting for.
	if got := dvc.Calls(); len(got) != crashReplayMaxAttempts {
		t.Errorf("Execute calls = %v, want %d retries of the sibling sweep", got, crashReplayMaxAttempts)
	}
	if got := w.GetReplayCounters(); len(got) != 0 {
		t.Errorf("replay counters = %+v, want none: the record itself was paid", got)
	}
}
