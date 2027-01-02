package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	pb "stratum/api/proto/stratum"
	"stratum/client"
)

type fakeStation struct {
	pb.UnimplementedKnowledgeBaseServiceServer
	pb.UnimplementedQueryServiceServer
	pb.UnimplementedAdminServiceServer
	pb.UnimplementedStorageAdminServiceServer

	mu         sync.Mutex
	queryCalls int
	lastAuth   string
	nextVer    int64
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

func (f *fakeStation) CreateKnowledgeBase(ctx context.Context, req *pb.CreateKnowledgeBaseRequest) (*pb.CreateKnowledgeBaseResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.CreateKnowledgeBaseResponse{KnowledgeBaseId: "kb-" + req.GetName()}, nil
}

func (f *fakeStation) CreateVersion(ctx context.Context, _ *pb.CreateVersionRequest) (*pb.CreateVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	f.nextVer++
	return &pb.CreateVersionResponse{VersionId: f.nextVer}, nil
}

func (f *fakeStation) AwaitVersion(ctx context.Context, req *pb.AwaitVersionRequest) (*pb.AwaitVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.AwaitVersionResponse{
		Version: &pb.VersionInfo{VersionId: req.GetVersionId(), DataStatus: pb.DataStatus_DATA_STATUS_DURABLE},
		Stage:   "DATA_DURABLE",
	}, nil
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
			{DocId: "doc-1", Content: "Stratum MVCC vector store", Score: 0.91},
		},
	}, nil
}

func (f *fakeStation) HealthCheck(ctx context.Context, _ *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.captureAuth(ctx)
	return &pb.HealthCheckResponse{Status: pb.HealthStatus_HEALTH_STATUS_HEALTHY, Details: "ok"}, nil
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

func startFakeStation(t *testing.T) (string, *fakeStation) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &fakeStation{}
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

func runCLI(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	var out, errBuf bytes.Buffer
	a := &app{
		stdin:  strings.NewReader(""),
		stdout: &out,
		stderr: &errBuf,
		dialer: client.Dial,
	}
	err := a.run(args)
	return out.String(), errBuf.String(), err
}

func TestCLI_EndToEndCommandsAndQueryCache(t *testing.T) {
	addr, station := startFakeStation(t)
	stateDir := t.TempDir()

	// 1. config init & show
	out, _, err := runCLI(t, "--state-dir", stateDir, "config", "init", "--addr", addr, "--output", "table")
	if err != nil || !strings.Contains(out, filepath.Join(stateDir, "config.yaml")) {
		t.Fatalf("config init failed: out=%q err=%v", out, err)
	}

	// 2. kb list with auth token
	out, _, err = runCLI(t, "--state-dir", stateDir, "--token", "tok-123", "kb", "list")
	if err != nil || !strings.Contains(out, "kb-1") {
		t.Fatalf("kb list failed: out=%q err=%v", out, err)
	}
	if station.lastAuth != "Bearer tok-123" {
		t.Fatalf("expected Bearer tok-123, got %q", station.lastAuth)
	}

	// 3. version create + pending list
	out, _, err = runCLI(t, "--state-dir", stateDir, "version", "create", "kb-1", "--add", "d1", "--content", "hello", "--wait")
	if err != nil || !strings.Contains(out, "decision=DONE") {
		t.Fatalf("version create --wait failed: out=%q err=%v", out, err)
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "pending", "list")
	if err != nil || !strings.Contains(out, "kb-1") {
		t.Fatalf("pending list failed: out=%q err=%v", out, err)
	}

	// 4. query pinned version -> first miss, second disk cache hit!
	out, _, err = runCLI(t, "--state-dir", stateDir, "-o", "json", "query", "kb-1", "--version", "3", "--vector", "0.1,0.2,0.3")
	if err != nil {
		t.Fatalf("query #1 failed: %v", err)
	}
	var q1 map[string]any
	if err := json.Unmarshal([]byte(out), &q1); err != nil {
		t.Fatalf("parse query #1 json: %v", err)
	}
	if q1["cache_hit"] != false || station.queryCalls != 1 {
		t.Fatalf("expected miss on query #1: hit=%v calls=%d", q1["cache_hit"], station.queryCalls)
	}

	out, _, err = runCLI(t, "--state-dir", stateDir, "-o", "json", "query", "kb-1", "--version", "3", "--vector", "0.1,0.2,0.3")
	if err != nil {
		t.Fatalf("query #2 failed: %v", err)
	}
	var q2 map[string]any
	if err := json.Unmarshal([]byte(out), &q2); err != nil {
		t.Fatalf("parse query #2 json: %v", err)
	}
	if q2["cache_hit"] != true || station.queryCalls != 1 {
		t.Fatalf("expected disk cache hit on query #2: hit=%v calls=%d", q2["cache_hit"], station.queryCalls)
	}

	// 5. cache stats & clear
	out, _, err = runCLI(t, "--state-dir", stateDir, "-o", "json", "cache", "stats")
	if err != nil || !strings.Contains(out, `"entries": 1`) {
		t.Fatalf("cache stats failed: out=%q err=%v", out, err)
	}
	if _, _, err := runCLI(t, "--state-dir", stateDir, "cache", "clear", "--kb", "kb-1", "--version", "3"); err != nil {
		t.Fatalf("cache clear failed: %v", err)
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "-o", "json", "cache", "stats")
	if err != nil || !strings.Contains(out, `"entries": 0`) {
		t.Fatalf("cache stats after clear failed: out=%q err=%v", out, err)
	}

	// 6. admin health & storage dir
	out, _, err = runCLI(t, "--state-dir", stateDir, "admin", "health")
	if err != nil || !strings.Contains(out, "HEALTH_STATUS_HEALTHY") {
		t.Fatalf("admin health failed: out=%q err=%v", out, err)
	}
	out, _, err = runCLI(t, "--state-dir", stateDir, "storage", "dir")
	if err != nil || !strings.Contains(out, "127.0.0.1:17100") {
		t.Fatalf("storage dir failed: out=%q err=%v", out, err)
	}
}
