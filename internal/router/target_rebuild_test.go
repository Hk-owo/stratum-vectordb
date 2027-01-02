package router

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/internal/storage"
)

type targetRebuildFakeAdmin struct {
	pb.UnimplementedAdminServiceServer
	nodeID       int64
	rebuildCalls atomic.Int32
}

func (f *targetRebuildFakeAdmin) GetClusterStatus(context.Context, *pb.GetClusterStatusRequest) (*pb.GetClusterStatusResponse, error) {
	return &pb.GetClusterStatusResponse{NodeId: f.nodeID}, nil
}

func (f *targetRebuildFakeAdmin) RebuildIndex(context.Context, *pb.RebuildIndexRequest) (*pb.RebuildIndexResponse, error) {
	f.rebuildCalls.Add(1)
	return &pb.RebuildIndexResponse{Success: true}, nil
}

func startFakeAdminNode(t *testing.T, nodeID int64) (string, *targetRebuildFakeAdmin, pb.AdminServiceClient) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fake := &targetRebuildFakeAdmin{nodeID: nodeID}
	srv := grpc.NewServer()
	pb.RegisterAdminServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return lis.Addr().String(), fake, pb.NewAdminServiceClient(conn)
}

func TestAdminServer_RebuildIndex_TargetsSpecificNodeStaticMode(t *testing.T) {
	addr1, fake1, client1 := startFakeAdminNode(t, 11)
	addr2, fake2, client2 := startFakeAdminNode(t, 12)

	r := &Router{
		storageAddrs:    []string{addr1, addr2},
		admins:          []pb.AdminServiceClient{client1, client2},
		storageBreakers: []*breaker{newBreaker(breakerConfig{}), newBreaker(breakerConfig{})},
		storageInflight: []*inflight{{}, {}},
	}
	adminSrv := &AdminServer{r: r}

	if _, err := adminSrv.RebuildIndex(context.Background(), &pb.RebuildIndexRequest{
		KnowledgeBaseId: "kb-1",
		VersionId:       3,
		TargetNodeId:    12,
	}); err != nil {
		t.Fatalf("RebuildIndex(target=12): %v", err)
	}
	if fake1.rebuildCalls.Load() != 0 || fake2.rebuildCalls.Load() != 1 {
		t.Fatalf("rebuild calls = (node11=%d, node12=%d), want (0, 1)", fake1.rebuildCalls.Load(), fake2.rebuildCalls.Load())
	}

	if _, err := adminSrv.RebuildIndex(context.Background(), &pb.RebuildIndexRequest{
		KnowledgeBaseId: "kb-1",
		VersionId:       3,
		TargetNodeId:    99,
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("RebuildIndex(target=99) err = %v, want NotFound", err)
	}
}

func TestAdminServer_RebuildIndex_TargetsSpecificNodeDirectoryMode(t *testing.T) {
	addr1, fake1, _ := startFakeAdminNode(t, 11)
	addr2, fake2, _ := startFakeAdminNode(t, 12)

	dir := storage.NewDirectory()
	dir.Nodes[11] = storage.Node{ID: 11, Addr: addr1, State: storage.NodeActive}
	dir.Nodes[12] = storage.Node{ID: 12, Addr: addr2, State: storage.NodeActive}

	pool := newStoragePool()
	t.Cleanup(pool.close)
	pool.reconcile(dir)

	r := &Router{
		requireDirectory: true,
		storagePool:      pool,
		routes: NewRouteTable(func(context.Context) (routeSnapshot, error) {
			return routeSnapshot{directory: &dir}, nil
		}, time.Minute, nil),
	}
	r.routes.Refresh(context.Background())
	adminSrv := &AdminServer{r: r}

	if _, err := adminSrv.RebuildIndex(context.Background(), &pb.RebuildIndexRequest{
		KnowledgeBaseId: "kb-1",
		VersionId:       3,
		TargetNodeId:    11,
	}); err != nil {
		t.Fatalf("RebuildIndex(target=11): %v", err)
	}
	if fake1.rebuildCalls.Load() != 1 || fake2.rebuildCalls.Load() != 0 {
		t.Fatalf("rebuild calls = (node11=%d, node12=%d), want (1, 0)", fake1.rebuildCalls.Load(), fake2.rebuildCalls.Load())
	}

	if _, err := adminSrv.RebuildIndex(context.Background(), &pb.RebuildIndexRequest{
		KnowledgeBaseId: "kb-1",
		VersionId:       3,
		TargetNodeId:    99,
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("RebuildIndex(target=99) err = %v, want NotFound", err)
	}
}
