package sync

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "stratum/api/proto/stratum"
	"stratum/testutil"
)

// TestPushHandler_PingReportsNodeID pins the lightweight control-plane-free
// liveness probe used by router circuit-breaker recovery.
func TestPushHandler_PingReportsNodeID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, _, addr := startPushServer(t, 4)
	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()

	resp, err := pb.NewDataSyncServiceClient(conn).Ping(ctx, &pb.PingRequest{})
	if err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if resp.GetNodeId() != 4 {
		t.Errorf("node_id = %d, want 4", resp.GetNodeId())
	}
}

// TestNodeHandler_ServesEveryDirection pins that the single service a node
// registers covers both directions plus Ping and VersionPresence.
func TestNodeHandler_ServesEveryDirection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	leader := newLeaderFixture(t)
	kbID, versionID := "kb-node", int64(2)
	if err := leader.docStore.Write(ctx, kbID, "doc-1", versionID, []byte("content")); err != nil {
		t.Fatal(err)
	}
	if err := leader.versionDoc.Write(ctx, kbID, versionID, "doc-1"); err != nil {
		t.Fatal(err)
	}

	follower, _, _ := startPushServer(t, 9)
	node := NewNodeHandler(leader.handler, NewPushHandler(follower, 9))

	addr := testutil.ServeDataSync(t, node)

	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := pb.NewDataSyncServiceClient(conn)

	stream, err := client.PullVersionData(ctx, &pb.PullVersionDataRequest{KnowledgeBaseId: kbID, VersionId: versionID})
	if err != nil {
		t.Fatalf("PullVersionData: %v", err)
	}
	entries := 0
	for {
		if _, err := stream.Recv(); err != nil {
			break
		}
		entries++
	}
	if entries == 0 {
		t.Error("the combined handler exported no records")
	}

	if _, err := client.VersionPresence(ctx, &pb.VersionPresenceRequest{KnowledgeBaseId: kbID, VersionId: versionID}); err != nil {
		t.Fatalf("VersionPresence: %v", err)
	}
	pingResp, err := client.Ping(ctx, &pb.PingRequest{})
	if err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if pingResp.GetNodeId() != 9 {
		t.Errorf("ping node_id = %d, want 9", pingResp.GetNodeId())
	}
}
