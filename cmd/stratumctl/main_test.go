package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/client"
)

type fakeStation struct {
	pb.UnimplementedKnowledgeBaseServiceServer
	pb.UnimplementedQueryServiceServer
	pb.UnimplementedAdminServiceServer
	pb.UnimplementedStorageAdminServiceServer

	mu               sync.Mutex
	queryCalls       int
	lastAuth         string
	lastCreateVerReq *pb.CreateVersionRequest
	createdByKey     map[string]int64
	nextVer          int64
	versions         []*pb.VersionInfo
	awaitStage       string
	awaitDataMissing bool
	healthStatus     pb.HealthStatus
	deleteFailedKBs  []string
	failedVersions   []*pb.FailedVersion
	queryContent     string
	prunedIDs        []int64
	embedAddr        string
	embedModel       string
}

func newFakeStation() *fakeStation {
	return &fakeStation{
		createdByKey: map[string]int64{},
		nextVer:      3,
		awaitStage:   "DATA_DURABLE",
		healthStatus: pb.HealthStatus_HEALTH_STATUS_HEALTHY,
		queryContent: "Stratum MVCC vector store",
		versions: []*pb.VersionInfo{
			{VersionId: 1, ParentVersionId: 0, DataStatus: pb.DataStatus_DATA_STATUS_DURABLE, CreatedAt: 1700000001},
			{VersionId: 3, ParentVersionId: 1, DataStatus: pb.DataStatus_DATA_STATUS_DURABLE, CreatedAt: 1700000003},
		},
		prunedIDs: []int64{1},
	}
}

func (f *fakeStation) captureAuth(ctx context.Context) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("authorization"); len(vals) > 0 {
			f.lastAuth = vals[0]
		}
	}
}

func (f *fakeStation) ListKnowledgeBases(ctx context.Context, _ *pb.ListKnowledgeBasesRequest) (*pb.ListKnowledgeBasesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.ListKnowledgeBasesResponse{
		KnowledgeBases: []*pb.KnowledgeBaseInfo{
			{
				KnowledgeBaseId: "kb-1",
				Name:            "docs",
				ActiveVersionId: 3,
				IndexType:       pb.IndexType_INDEX_TYPE_AUTO,
				Quantizer:       pb.QuantizerType_QUANTIZER_SQ8,
			},
		},
	}, nil
}

func (f *fakeStation) GetKnowledgeBase(ctx context.Context, req *pb.GetKnowledgeBaseRequest) (*pb.GetKnowledgeBaseResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.GetKnowledgeBaseResponse{
		KnowledgeBase: &pb.KnowledgeBaseInfo{
			KnowledgeBaseId:  req.GetKnowledgeBaseId(),
			Name:             "docs",
			ActiveVersionId:  3,
			ChunkWindowSize:  512,
			ChunkOverlapSize: 64,
			IndexType:        pb.IndexType_INDEX_TYPE_HNSW,
			Similarity:       pb.Similarity_SIMILARITY_COSINE,
			Quantizer:        pb.QuantizerType_QUANTIZER_SQ8,
			EmbedConfig: &pb.EmbedConfig{
				ServiceAddr: f.embedAddr,
				ModelId:     f.embedModel,
			},
		},
	}, nil
}

func (f *fakeStation) CreateKnowledgeBase(ctx context.Context, req *pb.CreateKnowledgeBaseRequest) (*pb.CreateKnowledgeBaseResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.CreateKnowledgeBaseResponse{KnowledgeBaseId: "kb-" + req.GetName()}, nil
}

func (f *fakeStation) DeleteKnowledgeBase(ctx context.Context, _ *pb.DeleteKnowledgeBaseRequest) (*pb.DeleteKnowledgeBaseResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.DeleteKnowledgeBaseResponse{Success: true}, nil
}

func (f *fakeStation) UpdateKnowledgeBaseMaxVersions(ctx context.Context, req *pb.UpdateKnowledgeBaseMaxVersionsRequest) (*pb.UpdateKnowledgeBaseMaxVersionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.UpdateKnowledgeBaseMaxVersionsResponse{
		Success:          true,
		PrunedVersionIds: append([]int64(nil), f.prunedIDs...),
		LiveVersionCount: req.GetMaxVersions(),
	}, nil
}

func (f *fakeStation) GetStorageDegradation(ctx context.Context, _ *pb.GetStorageDegradationRequest) (*pb.GetStorageDegradationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.GetStorageDegradationResponse{Known: true, Degraded: false, Detail: "healthy"}, nil
}

func (f *fakeStation) ListVersions(ctx context.Context, _ *pb.ListVersionsRequest) (*pb.ListVersionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.ListVersionsResponse{Versions: f.versions}, nil
}

func (f *fakeStation) CreateVersion(ctx context.Context, req *pb.CreateVersionRequest) (*pb.CreateVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	f.lastCreateVerReq = req
	if key := req.GetClientRequestId(); key != "" {
		if existing, ok := f.createdByKey[key]; ok {
			return &pb.CreateVersionResponse{VersionId: existing, ClientRequestId: key}, nil
		}
	}
	// Enforce linear chain constraint: parent cannot already have a child (even if deleting).
	for _, v := range f.versions {
		if req.GetParentVersionId() > 0 && v.GetParentVersionId() == req.GetParentVersionId() {
			return nil, status.Errorf(codes.FailedPrecondition, "parent %d already has child %d", req.GetParentVersionId(), v.GetVersionId())
		}
	}
	f.nextVer++
	if key := req.GetClientRequestId(); key != "" {
		f.createdByKey[key] = f.nextVer
	}
	return &pb.CreateVersionResponse{VersionId: f.nextVer, ClientRequestId: req.GetClientRequestId()}, nil
}

func (f *fakeStation) AwaitVersion(ctx context.Context, req *pb.AwaitVersionRequest) (*pb.AwaitVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.AwaitVersionResponse{
		Version:      &pb.VersionInfo{VersionId: req.GetVersionId(), DataStatus: pb.DataStatus_DATA_STATUS_DURABLE},
		Stage:        f.awaitStage,
		DataMissing:  f.awaitDataMissing,
		RetryAfterMs: 10,
	}, nil
}

func (f *fakeStation) RollbackVersion(ctx context.Context, _ *pb.RollbackVersionRequest) (*pb.RollbackVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.RollbackVersionResponse{Success: true}, nil
}

func (f *fakeStation) DeleteVersion(ctx context.Context, req *pb.DeleteVersionRequest) (*pb.DeleteVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.DeleteVersionResponse{Success: true, DeletedVersionIds: []int64{req.GetVersionId()}}, nil
}

func (f *fakeStation) DiscardVersion(ctx context.Context, req *pb.DiscardVersionRequest) (*pb.DiscardVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	// Match real state machine: only non-deleting PENDING versions may be discarded.
	for _, v := range f.versions {
		if v.GetVersionId() == req.GetVersionId() {
			if v.GetDeleting() || v.GetDataStatus() != pb.DataStatus_DATA_STATUS_PENDING {
				return nil, status.Errorf(codes.FailedPrecondition, "version_not_pending: version %d status=%s deleting=%v",
					v.GetVersionId(), v.GetDataStatus(), v.GetDeleting())
			}
			return &pb.DiscardVersionResponse{Discarded: true}, nil
		}
	}
	// Newly created pending version not yet promoted to durable.
	return &pb.DiscardVersionResponse{Discarded: true}, nil
}

func (f *fakeStation) Query(ctx context.Context, req *pb.QueryRequest) (*pb.QueryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	f.queryCalls++
	ver := int64(3)
	if req.VersionId != nil && *req.VersionId > 0 {
		ver = *req.VersionId
	}
	return &pb.QueryResponse{
		VersionId: ver,
		Results: []*pb.QueryResult{
			{DocId: "doc-1", Content: f.queryContent, Score: 0.91},
		},
	}, nil
}

func (f *fakeStation) HealthCheck(ctx context.Context, _ *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.HealthCheckResponse{Status: f.healthStatus, Details: "checked"}, nil
}

func (f *fakeStation) GetSystemStatus(ctx context.Context, _ *pb.GetSystemStatusRequest) (*pb.GetSystemStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.GetSystemStatusResponse{
		Health:                  &pb.HealthCheckResponse{Status: f.healthStatus, Details: "checked"},
		NodeState:               &pb.NodeState{State: "SERVING", Redundancy: "HEALTHY"},
		ResourceUsage:           &pb.ResourceUsage{LoadedIndexCount: 2},
		DeleteFailedKbs:         f.deleteFailedKBs,
		FailedPermanentVersions: f.failedVersions,
	}, nil
}

func (f *fakeStation) GetClusterStatus(ctx context.Context, _ *pb.GetClusterStatusRequest) (*pb.GetClusterStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.GetClusterStatusResponse{NodeId: 1, HasLeader: true, LeaderId: 1, MemberCount: 3}, nil
}

func (f *fakeStation) RebuildIndex(ctx context.Context, _ *pb.RebuildIndexRequest) (*pb.RebuildIndexResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.RebuildIndexResponse{Success: true}, nil
}

func (f *fakeStation) WarmupVersion(ctx context.Context, _ *pb.WarmupVersionRequest) (*pb.WarmupVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.WarmupVersionResponse{Success: true}, nil
}

func (f *fakeStation) ListFailedVersions(ctx context.Context, _ *pb.ListFailedVersionsRequest) (*pb.ListFailedVersionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.ListFailedVersionsResponse{Versions: f.failedVersions}, nil
}

func (f *fakeStation) ForceAbandonVersion(ctx context.Context, req *pb.ForceAbandonVersionRequest) (*pb.ForceAbandonVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.ForceAbandonVersionResponse{Success: true, DeletedVersionIds: []int64{req.GetVersionId()}}, nil
}

func (f *fakeStation) TriggerGC(ctx context.Context, _ *pb.TriggerGCRequest) (*pb.TriggerGCResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.TriggerGCResponse{Epoch: 5, LiveVersions: 2, ReclaimedChunks: 7}, nil
}

func (f *fakeStation) GetDirectory(ctx context.Context, _ *pb.GetStorageDirectoryRequest) (*pb.GetStorageDirectoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.GetStorageDirectoryResponse{
		Revision: 9,
		Nodes: []*pb.StorageNodeEntry{
			{NodeId: 11, Address: "127.0.0.1:17100", ManagementState: "ACTIVE"},
		},
	}, nil
}

func (f *fakeStation) RegisterNodes(ctx context.Context, _ *pb.RegisterStorageNodesRequest) (*pb.StorageAdminResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.StorageAdminResult{}, nil
}

func (f *fakeStation) ManageNode(ctx context.Context, _ *pb.ManageStorageNodeRequest) (*pb.StorageAdminResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.StorageAdminResult{}, nil
}

func (f *fakeStation) MigrateKB(ctx context.Context, req *pb.MigrateStorageKBRequest) (*pb.StorageAdminResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	if req.GetExpectedEpoch() == 0 {
		return nil, status.Error(codes.InvalidArgument, "expected_epoch must be > 0")
	}
	return &pb.StorageAdminResult{}, nil
}

func (f *fakeStation) CancelMigration(ctx context.Context, _ *pb.CancelStorageMigrationRequest) (*pb.StorageAdminResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.StorageAdminResult{}, nil
}

func (f *fakeStation) DrainNode(ctx context.Context, _ *pb.DrainStorageNodeRequest) (*pb.StorageAdminResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.StorageAdminResult{}, nil
}

func startFakeStation(t *testing.T) (string, *fakeStation) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := newFakeStation()
	gs := grpc.NewServer()
	pb.RegisterKnowledgeBaseServiceServer(gs, srv)
	pb.RegisterQueryServiceServer(gs, srv)
	pb.RegisterAdminServiceServer(gs, srv)
	pb.RegisterStorageAdminServiceServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String(), srv
}

func runCLIWithStdin(t *testing.T, stdin string, args ...string) (string, string, error) {
	t.Helper()
	var out, errBuf bytes.Buffer
	a := &app{
		stdin:  strings.NewReader(stdin),
		stdout: &out,
		stderr: &errBuf,
		dialer: client.Dial,
	}
	err := a.run(args)
	return out.String(), errBuf.String(), err
}

func runCLI(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return runCLIWithStdin(t, "", args...)
}

// TestCLI_ConfigPrecedenceAndConcurrency mirrors etcdctl's table-driven
// flag/env/config precedence tests and validates atomic config updates.
func TestCLI_ConfigPrecedenceAndConcurrency(t *testing.T) {
	stateDir := t.TempDir()

	// 1. config init + set + show (including cache_max_entries=10 accurately reported).
	out, _, err := runCLI(t, "--state-dir", stateDir, "config", "init", "--addr", "127.0.0.1:7111", "--cache-max-entries", "10")
	if err != nil || !strings.Contains(out, filepath.Join(stateDir, "config.yaml")) {
		t.Fatalf("config init failed: out=%q err=%v", out, err)
	}

	out, _, err = runCLI(t, "--state-dir", stateDir, "-o", "json", "config", "show")
	if err != nil {
		t.Fatalf("config show failed: %v", err)
	}
	var view map[string]any
	if err := json.Unmarshal([]byte(out), &view); err != nil {
		t.Fatalf("parse config show json: %v", err)
	}
	if view["addr"] != "127.0.0.1:7111" || view["cache_max_entries"] != float64(10) {
		t.Fatalf("unexpected config show view: %+v", view)
	}

	// 2. Env overrides config; flag overrides env.
	t.Setenv("STRATUM_ADDR", "127.0.0.1:7222")
	out, _, err = runCLI(t, "--state-dir", stateDir, "-o", "json", "config", "show")
	if err != nil || !strings.Contains(out, "127.0.0.1:7222") {
		t.Fatalf("expected env to override config: out=%q err=%v", out, err)
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", "127.0.0.1:7333", "-o", "json", "config", "show")
	if err != nil || !strings.Contains(out, "127.0.0.1:7333") {
		t.Fatalf("expected flag to override env: out=%q err=%v", out, err)
	}

	// 3. Stale/missing token_file must NOT block local config recovery or cache clear.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "config", "set", "token_file", "/nonexistent/deleted.tok"); err != nil {
		t.Fatalf("config set token_file failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "config", "set", "token_file", ""); err != nil {
		t.Fatalf("local config recovery blocked by missing token file: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "cache", "clear"); err != nil {
		t.Fatalf("cache clear failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "pending", "list"); err != nil {
		t.Fatalf("pending list failed: %v", err)
	}

	// 4. Concurrent config saves must never corrupt or empty config.yaml.
	cfgPath := filepath.Join(stateDir, "config.yaml")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_ = saveCLIConfig(cfgPath, cliConfig{Addr: "127.0.0.1:7009", CacheMaxEntries: n + 1})
		}(i)
	}
	wg.Wait()
	cfg, err := loadCLIConfig(cfgPath)
	if err != nil || cfg.Addr != "127.0.0.1:7009" {
		t.Fatalf("config corrupted after concurrent saves: cfg=%+v err=%v", cfg, err)
	}
}

func TestCLI_KBAndVersionLifecycle(t *testing.T) {
	addr, station := startFakeStation(t)
	stateDir := t.TempDir()

	// kb list / get / create / set-max-versions / degradation / delete
	out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "--token", "tok-123", "kb", "list")
	if err != nil || !strings.Contains(out, "kb-1") || station.lastAuth != "Bearer tok-123" {
		t.Fatalf("kb list failed: out=%q auth=%q err=%v", out, station.lastAuth, err)
	}
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "kb", "get", "kb-1"); err != nil || !strings.Contains(out, "docs") {
		t.Fatalf("kb get failed: out=%q err=%v", out, err)
	}
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "kb", "create", "--name", "manual", "--quantizer", "SQ8", "--index-type", "IVF", "--similarity", "EUCLIDEAN"); err != nil || !strings.Contains(out, "kb-manual") {
		t.Fatalf("kb create failed: out=%q err=%v", out, err)
	}
	// int32 overflow must be rejected before RPC.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "kb", "set-max-versions", "kb-1", "4294967297"); err == nil {
		t.Fatalf("expected int32 overflow rejection for set-max-versions")
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "kb", "create", "--name", "bad", "--chunk-window", "4294967297"); err == nil {
		t.Fatalf("expected int32 overflow rejection for --chunk-window")
	}
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "kb", "degradation"); err != nil || !strings.Contains(out, "healthy") {
		t.Fatalf("kb degradation failed: out=%q err=%v", out, err)
	}

	// version list / create (default parent = chain tail 3, skipping deleting v4)
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "list", "kb-1"); err != nil || !strings.Contains(out, "DATA_STATUS_DURABLE") {
		t.Fatalf("version list failed: out=%q err=%v", out, err)
	}
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "create", "kb-1", "--add", "d1", "--content", "hello", "--wait"); err != nil || !strings.Contains(out, "parent=3") || !strings.Contains(out, "decision=DONE") {
		t.Fatalf("version create default parent failed: out=%q err=%v", out, err)
	}
	if station.lastCreateVerReq.GetParentVersionId() != 3 {
		t.Fatalf("expected CreateVersion ParentVersionId=3, got %d", station.lastCreateVerReq.GetParentVersionId())
	}

	// version create supports wrapped {"changes":[...]} JSON via stdin ("-").
	wrappedJSON := `{"changes":[{"op":"UPDATE","doc_id":"d1","content":"updated"}]}`
	if out, _, err = runCLIWithStdin(t, wrappedJSON, "--state-dir", stateDir, "--addr", addr, "version", "create", "kb-1", "--parent", "3", "--file", "-"); err != nil || !strings.Contains(out, "parent=3") {
		t.Fatalf("version create wrapped json via stdin failed: out=%q err=%v", out, err)
	}

	// version await / rollback / warmup / rebuild / discard / delete
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "await", "kb-1", "3"); err != nil {
		t.Fatalf("version await DONE failed: %v", err)
	}
	station.awaitStage = "DATA_FAILED_PERMANENT"
	if out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "await", "kb-1", "3"); err == nil || !strings.Contains(out, "DATA_FAILED_PERMANENT") {
		t.Fatalf("version await terminal failure must output state AND return error: out=%q err=%v", out, err)
	}
	station.awaitStage = "DATA_DURABLE"

	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "rollback", "kb-1", "3"); err != nil {
		t.Fatalf("version rollback failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "warmup", "kb-1", "3"); err != nil {
		t.Fatalf("version warmup failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "rebuild", "kb-1", "3"); err != nil {
		t.Fatalf("version rebuild failed: %v", err)
	}
	// Discarding a durable version must fail; discarding a PENDING version succeeds.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "discard", "kb-1", "3"); err == nil {
		t.Fatalf("expected version discard on durable version 3 to fail")
	}
	station.versions = append(station.versions, &pb.VersionInfo{
		VersionId: 5, ParentVersionId: 3, DataStatus: pb.DataStatus_DATA_STATUS_PENDING,
	})
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "discard", "kb-1", "5"); err != nil {
		t.Fatalf("version discard on PENDING version 5 failed: %v", err)
	}
	// Deleting (but DURABLE) chain tail must fail specifically due to deletion state before recording a pending write.
	station.versions[len(station.versions)-1].DataStatus = pb.DataStatus_DATA_STATUS_DURABLE
	station.versions[len(station.versions)-1].Deleting = true
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "create", "kb-1", "--add", "d-blocked", "--content", "x"); err == nil || !strings.Contains(err.Error(), "deleting") {
		t.Fatalf("expected version create to fail with deleting error, got %v", err)
	}
	station.versions = station.versions[:2]

	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "delete", "kb-1", "3", "--mode", "single"); err != nil {
		t.Fatalf("version delete failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "kb", "delete", "kb-1"); err != nil {
		t.Fatalf("kb delete failed: %v", err)
	}
}

func TestCLI_QueryCacheIsolationInvalidationAndTextEmbed(t *testing.T) {
	addrA, stationA := startFakeStation(t)
	addrB, stationB := startFakeStation(t)
	stateDir := t.TempDir()

	// Set up mock HTTP embed server verifying ChunkID = SHA-256(text + modelID) without NUL separator.
	var gotChunkID string
	embedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Chunks []struct {
				ChunkID string `json:"chunk_id"`
				Content string `json:"content"`
			} `json:"chunks"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if len(body.Chunks) > 0 {
			gotChunkID = body.Chunks[0].ChunkID
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"vectors": map[string][]float32{gotChunkID: {0.1, 0.2, 0.3}},
		})
	}))
	defer embedSrv.Close()
	stationA.embedAddr = embedSrv.URL
	stationA.embedModel = "m1"
	stationA.queryContent = strings.Repeat("中", 40) // > 80 bytes, 40 runes

	// 1. Conflicting inputs & out-of-range top-k must be rejected.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "query", "kb-1", "--vector", "0.1,0.2", "--text", "hi"); err == nil {
		t.Fatalf("expected error for conflicting --vector and --text")
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "query", "kb-1", "--vector", "0.1,0.2", "--top-k", "4294967297"); err == nil {
		t.Fatalf("expected error for int32 overflow --top-k")
	}

	// 2. --text query computes gateway-compatible ChunkID and produces valid UTF-8 table output.
	out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "query", "kb-1", "--version", "3", "--text", "hello")
	if err != nil {
		t.Fatalf("text query failed: %v", err)
	}
	wantHash := sha256.Sum256([]byte("hellom1"))
	if gotChunkID != hex.EncodeToString(wantHash[:]) {
		t.Fatalf("ChunkID mismatch: got %q want %q", gotChunkID, hex.EncodeToString(wantHash[:]))
	}
	if !utf8.ValidString(out) {
		t.Fatalf("table output contains invalid UTF-8")
	}

	// 3. Same pinned query to station A hits cache; same query to station B MUST NOT hit A's cache!
	out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addrA, "-o", "json", "query", "kb-1", "--version", "3", "--vector", "0.1,0.2,0.3")
	if err != nil || !strings.Contains(out, `"cache_hit": true`) || stationA.queryCalls != 1 {
		t.Fatalf("expected station A cache hit: out=%q calls=%d err=%v", out, stationA.queryCalls, err)
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addrB, "-o", "json", "query", "kb-1", "--version", "3", "--vector", "0.1,0.2,0.3")
	if err != nil || !strings.Contains(out, `"cache_hit": false`) || stationB.queryCalls != 1 {
		t.Fatalf("station B must be isolated from station A cache: out=%q calls=%d err=%v", out, stationB.queryCalls, err)
	}

	// 4. --no-cache on version delete MUST still invalidate disk cache for that version.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "--no-cache", "version", "delete", "kb-1", "3"); err != nil {
		t.Fatalf("version delete --no-cache failed: %v", err)
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addrA, "-o", "json", "query", "kb-1", "--version", "3", "--vector", "0.1,0.2,0.3")
	if err != nil || !strings.Contains(out, `"cache_hit": false`) || stationA.queryCalls != 2 {
		t.Fatalf("expected cache miss after --no-cache version delete: out=%q calls=%d err=%v", out, stationA.queryCalls, err)
	}

	// 5. kb set-max-versions invalidates pruned versions (version 1).
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "query", "kb-1", "--version", "1", "--vector", "0.1,0.2,0.3"); err != nil {
		t.Fatalf("query v1 failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "kb", "set-max-versions", "kb-1", "2"); err != nil {
		t.Fatalf("set-max-versions failed: %v", err)
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addrA, "-o", "json", "query", "kb-1", "--version", "1", "--vector", "0.1,0.2,0.3")
	if err != nil || !strings.Contains(out, `"cache_hit": false`) {
		t.Fatalf("expected pruned version 1 cache to be invalidated: out=%q err=%v", out, err)
	}

	// 6. cache clear rejects negative or zero --version without wiping cache.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "cache", "clear", "--version", "-1"); err == nil {
		t.Fatalf("expected error for cache clear --version -1")
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addrA, "-o", "json", "cache", "stats")
	if err != nil || strings.Contains(out, `"entries": 0`) {
		t.Fatalf("invalid cache clear must not wipe existing entries: out=%q err=%v", out, err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addrA, "cache", "clear", "--all"); err != nil {
		t.Fatalf("cache clear --all failed: %v", err)
	}
}

func TestCLI_AdminAndStorageExitCodes(t *testing.T) {
	addr, station := startFakeStation(t)
	stateDir := t.TempDir()

	// Healthy admin health / status / cluster / gc / failed / abandon.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "admin", "health"); err != nil {
		t.Fatalf("healthy admin health failed: %v", err)
	}
	if out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "admin", "status"); err != nil || !strings.Contains(out, "delete_failed_kbs") {
		t.Fatalf("healthy admin status failed: out=%q err=%v", out, err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "admin", "cluster"); err != nil {
		t.Fatalf("admin cluster failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "admin", "gc", "--kb", "kb-1"); err != nil {
		t.Fatalf("admin gc failed: %v", err)
	}

	// Degraded health & actionable status must print output AND return non-nil error.
	station.healthStatus = pb.HealthStatus_HEALTH_STATUS_DEGRADED
	if out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "-o", "json", "admin", "health"); err == nil || !strings.Contains(out, "HEALTH_STATUS_DEGRADED") {
		t.Fatalf("degraded health must output JSON and return error: out=%q err=%v", out, err)
	}
	station.healthStatus = pb.HealthStatus_HEALTH_STATUS_HEALTHY
	station.deleteFailedKBs = []string{"kb-stuck"}
	station.failedVersions = []*pb.FailedVersion{{KbId: "kb-1", VersionId: 9, FailureCount: 3, Reason: "io"}}
	if out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "admin", "status"); err == nil || !strings.Contains(out, "delete_failed_kbs") {
		t.Fatalf("actionable status must return error: out=%q err=%v", out, err)
	}
	if out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "admin", "failed", "kb-1"); err != nil || !strings.Contains(out, "io") {
		t.Fatalf("admin failed error: out=%q err=%v", out, err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "admin", "abandon", "kb-1", "9"); err != nil {
		t.Fatalf("admin abandon failed: %v", err)
	}

	// Storage admin commands + required --targets check on drain.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "dir"); err != nil {
		t.Fatalf("storage dir failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "register", "--nodes", "11=127.0.0.1:17100,12=127.0.0.1:17101"); err != nil {
		t.Fatalf("storage register failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "node", "--node-id", "11", "--action", "resume"); err != nil {
		t.Fatalf("storage node failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "migrate", "--operation-id", "op-1", "--kb", "kb-1", "--from", "11", "--to", "12"); err == nil {
		t.Fatalf("storage migrate without --expected-epoch must fail")
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "migrate", "--operation-id", "op-1", "--kb", "kb-1", "--expected-epoch", "2", "--from", "11", "--to", "12"); err != nil {
		t.Fatalf("storage migrate with --expected-epoch failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "cancel-migration", "op-1"); err != nil {
		t.Fatalf("storage cancel-migration failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "drain", "--operation-id", "op-2", "--node-id", "11"); err == nil {
		t.Fatalf("storage drain without --targets must fail")
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "storage", "drain", "--operation-id", "op-2", "--node-id", "11", "--targets", "12,13"); err != nil {
		t.Fatalf("storage drain with --targets failed: %v", err)
	}
}

func TestCLI_PendingWorkflowAndVectorFile(t *testing.T) {
	addr, _ := startFakeStation(t)
	otherAddr, _ := startFakeStation(t)
	stateDir := t.TempDir()

	// Write raw-array changes file and submit without --wait.
	changesPath := filepath.Join(stateDir, "changes.json")
	if err := os.WriteFile(changesPath, []byte(`[{"op":"ADD","doc_id":"d9","content":"body"}]`), 0o644); err != nil {
		t.Fatalf("write changes file: %v", err)
	}
	out, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "-o", "json", "version", "create", "kb-1", "--file", changesPath)
	if err != nil {
		t.Fatalf("version create from file failed: %v", err)
	}
	var rec client.PendingWrite
	if err := json.Unmarshal([]byte(out), &rec); err != nil || rec.ID == "" {
		t.Fatalf("parse submit record json: %v (out=%q)", err, out)
	}

	// pending list / status / resend / cross-station guard (against a live second station) / discard / settled resend guard
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "pending", "list"); err != nil || !strings.Contains(out, rec.ID) {
		t.Fatalf("pending list failed: out=%q err=%v", out, err)
	}
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "pending", "status", rec.ID); err != nil || !strings.Contains(out, "decision=DONE") {
		t.Fatalf("pending status failed: out=%q err=%v", out, err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "pending", "resend", rec.ID); err != nil {
		t.Fatalf("pending resend failed: %v", err)
	}
	// Cross-station status/resend/discard against a reachable second station must fail with TargetAddr mismatch (not dial error).
	for _, sub := range []string{"status", "resend", "discard"} {
		_, _, err := runCLI(t, "--state-dir", stateDir, "--addr", otherAddr, "pending", sub, rec.ID)
		if err == nil || !strings.Contains(err.Error(), "was submitted to") {
			t.Fatalf("expected cross-station pending %s to be refused by TargetAddr guard, got %v", sub, err)
		}
	}
	// Explicit --force overrides the cross-station guard.
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", otherAddr, "pending", "status", rec.ID, "--force"); err != nil || !strings.Contains(out, "decision=DONE") {
		t.Fatalf("pending status --force failed: out=%q err=%v", out, err)
	}
	// Discard the still-pending newly allocated version, then confirm resend is refused once settled.
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "pending", "discard", rec.ID); err != nil {
		t.Fatalf("pending discard failed: %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "pending", "resend", rec.ID); err == nil || !strings.Contains(err.Error(), "already settled") {
		t.Fatalf("expected pending resend on already-discarded record to fail with settled error, got %v", err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "--addr", addr, "pending", "forget", rec.ID); err != nil {
		t.Fatalf("pending forget failed: %v", err)
	}

	// query --vector-file
	vecPath := filepath.Join(stateDir, "vec.json")
	if err := os.WriteFile(vecPath, []byte(`[0.1, 0.2, 0.3]`), 0o644); err != nil {
		t.Fatalf("write vector file: %v", err)
	}
	if out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "query", "kb-1", "--vector-file", vecPath, "--threshold", "0.2", "--aggregation", "MAX"); err != nil || !strings.Contains(out, "doc-1") {
		t.Fatalf("query --vector-file failed: out=%q err=%v", out, err)
	}
}

func TestCLI_FlagOverridesConfigAndAwaitTimeout(t *testing.T) {
	addr, station := startFakeStation(t)
	stateDir := t.TempDir()

	// 1. config set all supported keys + table output + invalid keys/values.
	for _, kv := range [][2]string{
		{"addr", addr},
		{"output", "table"},
		{"allow_insecure_token", "true"},
		{"cache_disabled", "false"},
		{"cache_max_entries", "32"},
	} {
		if _, _, err := runCLI(t, "--state-dir", stateDir, "config", "set", kv[0], kv[1]); err != nil {
			t.Fatalf("config set %s=%s failed: %v", kv[0], kv[1], err)
		}
	}
	if out, _, err := runCLI(t, "--state-dir", stateDir, "config", "show"); err != nil || !strings.Contains(out, "allow_insecure_token") {
		t.Fatalf("config show table failed: out=%q err=%v", out, err)
	}
	for _, bad := range [][]string{
		{"config", "set", "unknown_key", "1"},
		{"config", "set", "output", "xml"},
		{"config", "set", "allow_insecure_token", "notabool"},
		{"config", "set", "cache_disabled", "notabool"},
		{"config", "set", "cache_max_entries", "-5"},
		{"config", "unknown"},
		{"help"},
	} {
		_, _, err := runCLI(t, append([]string{"--state-dir", stateDir}, bad...)...)
		if bad[0] == "help" && err != nil {
			t.Fatalf("help should succeed, got %v", err)
		}
		if bad[0] != "help" && err == nil {
			t.Fatalf("expected error for %v", bad)
		}
	}

	// 2. Explicit --allow-insecure-token=false MUST override both config=true and env=true.
	t.Setenv("STRATUM_ALLOW_INSECURE_TOKEN", "true")
	out, _, err := runCLI(t, "--state-dir", stateDir, "--allow-insecure-token=false", "-o", "json", "config", "show")
	if err != nil || !strings.Contains(out, `"allow_insecure_token": false`) {
		t.Fatalf("expected --allow-insecure-token=false to override env/config: out=%q err=%v", out, err)
	}

	// 3. version await --timeout bounds total polling duration AND outputs last observed stage before failing.
	station.awaitStage = "DATA_PENDING"
	start := time.Now()
	out, _, err = runCLI(t, "--state-dir", stateDir, "--addr", addr, "version", "await", "kb-1", "3", "--timeout", "120ms")
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected version await to time out, got err=%v", err)
	}
	if !strings.Contains(out, "stage=DATA_PENDING") {
		t.Fatalf("expected version await timeout to print last observed stage, got out=%q", out)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("version await exceeded total timeout bound: %v", elapsed)
	}

	// 4. Exercise JSON output paths across kb/version/admin/storage/cache.
	station.awaitStage = "DATA_DURABLE"
	for _, cmd := range [][]string{
		{"kb", "list"},
		{"kb", "get", "kb-1"},
		{"kb", "create", "--name", "jkb", "--index-type", "FLAT", "--similarity", "INNER_PRODUCT", "--quantizer", "FP16"},
		{"kb", "set-max-versions", "kb-1", "5"},
		{"kb", "degradation"},
		{"kb", "delete", "kb-1"},
		{"version", "list", "kb-1"},
		{"version", "await", "kb-1", "3"},
		{"version", "rollback", "kb-1", "3"},
		{"version", "warmup", "kb-1", "3"},
		{"version", "rebuild", "kb-1", "3"},
		{"version", "delete", "kb-1", "3", "--mode", "ancestors"},
		{"admin", "health"},
		{"admin", "status"},
		{"admin", "cluster"},
		{"admin", "failed"},
		{"admin", "abandon", "kb-1", "9"},
		{"admin", "gc"},
		{"storage", "dir"},
		{"storage", "register", "--nodes", "11=127.0.0.1:17100"},
		{"storage", "node", "--node-id", "11", "--action", "resume"},
		{"storage", "migrate", "--operation-id", "op-j", "--kb", "kb-1", "--expected-epoch", "2", "--from", "11", "--to", "12"},
		{"storage", "cancel-migration", "op-j"},
		{"storage", "drain", "--operation-id", "op-d", "--node-id", "11", "--targets", "12"},
		{"cache", "stats"},
		{"cache", "clear", "--kb", "kb-1"},
	} {
		args := append([]string{"--state-dir", stateDir, "--addr", addr, "-o", "json"}, cmd...)
		if _, _, err := runCLI(t, args...); err != nil {
			t.Fatalf("json command %v failed: %v", cmd, err)
		}
	}
}
