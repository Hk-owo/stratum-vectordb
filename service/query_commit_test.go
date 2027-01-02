package service

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/versiondoc"
)

// TestQueryService_OutOfOrderCommittedVersionServesWithoutBlocking pins that
// when v5 is committed locally while older v4 is missing, querying with
// min_version=5 succeeds directly instead of being blocked by a contiguous
// prefix gap, whereas min_version=4 returns ReplicaBehindError carrying hint 5.
func TestQueryService_OutOfOrderCommittedVersionServesWithoutBlocking(t *testing.T) {
	ctx := context.Background()
	vdl := versiondoc.NewMockVersionDocList()
	if err := vdl.CommitVersion(ctx, "kb-1", 5, []string{"doc-1"}); err != nil {
		t.Fatalf("CommitVersion(v5): %v", err)
	}

	h := newQuerySvcHarness(t, WithVersionCommitStore(vdl))

	// Querying with min_version=5 passes the freshness gate even though v4 is
	// absent (it proceeds past the gate to GetKB, which returns NotFound on the
	// empty mock raft rather than FailedPrecondition / ReplicaBehindError).
	minV5 := int64(5)
	_, err := h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: "kb-1",
		MinVersion:      &minV5,
		Vector:          make([]float32, 768),
		TopK:            5,
	})
	if status.Code(err) == codes.FailedPrecondition {
		t.Fatalf("Query(min_version=5) blocked by freshness gate despite v5 being committed: %v", err)
	}

	// Querying with min_version=4 is refused at the freshness gate with hint 5.
	minV4 := int64(4)
	_, err = h.svc.Query(ctx, &pb.QueryRequest{
		KnowledgeBaseId: "kb-1",
		MinVersion:      &minV4,
		Vector:          make([]float32, 768),
		TopK:            5,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Query(min_version=4) err = %v, want FailedPrecondition", err)
	}
	if hint, ok := stratumerrors.ReplicaCursorOf(err); !ok || hint != 5 {
		t.Fatalf("ReplicaBehindError hint = (%d, %v), want (5, true)", hint, ok)
	}
}
