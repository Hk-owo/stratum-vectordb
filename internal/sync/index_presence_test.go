package sync

import (
	"context"
	"testing"

	pb "stratum/api/proto/stratum"
)

type presenceStubIndexReader struct {
	exists bool
}

func (s presenceStubIndexReader) ReadIndexFiles(string, int64) ([]byte, []byte, error) {
	return nil, nil, nil
}

func (s presenceStubIndexReader) IndexExists(context.Context, string, int64) (bool, error) {
	return s.exists, nil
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
}
