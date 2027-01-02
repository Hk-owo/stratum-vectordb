package sync

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
)

type presenceStubIndexReader struct {
	exists      bool
	maintenance bool
	err         error
}

func (s presenceStubIndexReader) ReadIndexFiles(string, int64) ([]byte, []byte, error) {
	return nil, nil, nil
}

func (s presenceStubIndexReader) IndexExists(context.Context, string, int64) (bool, error) {
	return s.exists, s.err
}

func (s presenceStubIndexReader) InMaintenance(string, int64) bool {
	return s.maintenance
}

func TestNodeHandler_IndexPresence_IndexReaderOnlyWithoutReceiver(t *testing.T) {
	h := NewNodeHandler(nil, nil, WithNodeIndexReader(presenceStubIndexReader{exists: true}))
	resp, err := h.IndexPresence(context.Background(), &pb.IndexPresenceRequest{
		KnowledgeBaseId: "kb-1",
		VersionId:       3,
	})
	if err != nil {
		t.Fatalf("IndexPresence: %v", err)
	}
	if !resp.GetPresent() {
		t.Fatalf("Present = false, want true from indexReader fallback")
	}

	// Empty KB ID returns InvalidArgument.
	if _, err := h.IndexPresence(context.Background(), &pb.IndexPresenceRequest{VersionId: 3}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty kb err = %v, want InvalidArgument", err)
	}

	// Handler with neither receiver nor indexReader reports Present=false.
	empty := NewNodeHandler(nil, nil)
	resp, err = empty.IndexPresence(context.Background(), &pb.IndexPresenceRequest{
		KnowledgeBaseId: "kb-1",
		VersionId:       3,
	})
	if err != nil || resp.GetPresent() {
		t.Fatalf("empty handler = (%v, %v), want (false, nil)", resp.GetPresent(), err)
	}
}

func TestPresenceChecker_HasIndex_RoundTripOverGRPC(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	receiver := &PushHandler{nodeID: 12}
	handler := NewNodeHandler(nil, receiver, WithNodeIndexReader(presenceStubIndexReader{exists: true}))

	srv := grpc.NewServer()
	pb.RegisterDataSyncServiceServer(srv, handler)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	checker := NewPresenceChecker(PresenceCheckerConfig{})
	present, nodeID, err := checker.HasIndex(context.Background(), lis.Addr().String(), "kb-1", 5)
	if err != nil {
		t.Fatalf("HasIndex: %v", err)
	}
	if !present || nodeID != 12 {
		t.Fatalf("HasIndex = (present=%v, nodeID=%d), want (true, 12)", present, nodeID)
	}
}

func TestNodeHandler_IndexPresence_FalseDuringMaintenance(t *testing.T) {
	h := NewNodeHandler(nil, nil, WithNodeIndexReader(presenceStubIndexReader{
		exists:      true,
		maintenance: true,
	}))
	resp, err := h.IndexPresence(context.Background(), &pb.IndexPresenceRequest{
		KnowledgeBaseId: "kb-1",
		VersionId:       3,
	})
	if err != nil {
		t.Fatalf("IndexPresence: %v", err)
	}
	if resp.GetPresent() {
		t.Fatal("Present = true while version is in maintenance, want false")
	}
}
