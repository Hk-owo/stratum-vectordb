package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/internal/coordinator"
)

type stubGCRunner struct {
	stats      coordinator.CycleStats
	runErr     error
	sweepErr   error
	runCalls   int
	sweepCalls int
	lastKB     string
}

func (s *stubGCRunner) RunCycle(_ context.Context, kbID string) (coordinator.CycleStats, error) {
	s.runCalls++
	s.lastKB = kbID
	return s.stats, s.runErr
}

func (s *stubGCRunner) Sweep(_ context.Context) error {
	s.sweepCalls++
	return s.sweepErr
}

func TestAdminService_TriggerGC(t *testing.T) {
	ctx := context.Background()

	// Unwired runner returns Unimplemented (control-only node).
	unwired := NewAdminService(1, nil, nil, nil, nil, nil, nil, nil)
	if _, err := unwired.TriggerGC(ctx, &pb.TriggerGCRequest{KnowledgeBaseId: "kb-1"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unwired TriggerGC code = %v, want Unimplemented", status.Code(err))
	}

	// Single-KB TriggerGC maps CycleStats cleanly.
	runner := &stubGCRunner{
		stats: coordinator.CycleStats{
			KBID:                  "kb-1",
			Epoch:                 5,
			LiveVersions:          3,
			MarkedDocs:            20,
			MarkedChunks:          40,
			ReclaimedChunks:       7,
			ResurrectedChunks:     1,
			ReclaimedDerivedFiles: 2,
			ReclaimedDocRecords:   4,
			MarkDuration:          5 * time.Millisecond,
			QuiesceDuration:       200 * time.Microsecond,
			SweepDuration:         3 * time.Millisecond,
		},
	}
	svc := NewAdminService(1, nil, nil, nil, nil, nil, nil, nil, WithGCTriggerRunner(runner))

	resp, err := svc.TriggerGC(ctx, &pb.TriggerGCRequest{KnowledgeBaseId: "kb-1"})
	if err != nil {
		t.Fatalf("TriggerGC(kb-1): %v", err)
	}
	if runner.runCalls != 1 || runner.lastKB != "kb-1" {
		t.Fatalf("runner calls=%d kb=%q", runner.runCalls, runner.lastKB)
	}
	if resp.GetEpoch() != 5 || resp.GetLiveVersions() != 3 ||
		resp.GetMarkedDocs() != 20 || resp.GetMarkedChunks() != 40 ||
		resp.GetReclaimedChunks() != 7 || resp.GetResurrectedChunks() != 1 ||
		resp.GetReclaimedDerivedFiles() != 2 || resp.GetReclaimedDocRecords() != 4 ||
		resp.GetMarkDurationUs() != 5000 || resp.GetQuiesceDurationUs() != 200 || resp.GetSweepDurationUs() != 3000 {
		t.Fatalf("unexpected TriggerGCResponse: %+v", resp)
	}

	// Empty KB ID triggers full-node Sweep.
	if _, err := svc.TriggerGC(ctx, &pb.TriggerGCRequest{}); err != nil {
		t.Fatalf("TriggerGC(all): %v", err)
	}
	if runner.sweepCalls != 1 {
		t.Fatalf("sweepCalls = %d, want 1", runner.sweepCalls)
	}

	// Concurrent cycle in progress maps to codes.Aborted instead of silent success.
	runner.runErr = coordinator.ErrCycleInProgress
	if _, err := svc.TriggerGC(ctx, &pb.TriggerGCRequest{KnowledgeBaseId: "kb-1"}); status.Code(err) != codes.Aborted {
		t.Fatalf("busy TriggerGC code = %v, want Aborted", status.Code(err))
	}

	// Error propagation for both single-KB and full-node paths.
	runner.runErr = errors.New("cycle boom")
	if _, err := svc.TriggerGC(ctx, &pb.TriggerGCRequest{KnowledgeBaseId: "kb-1"}); err == nil {
		t.Fatal("expected error from TriggerGC(kb-1)")
	}
	runner.sweepErr = errors.New("sweep boom")
	if _, err := svc.TriggerGC(ctx, &pb.TriggerGCRequest{}); err == nil {
		t.Fatal("expected error from TriggerGC(all)")
	}
}
