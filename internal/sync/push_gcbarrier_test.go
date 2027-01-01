package sync

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	pb "stratum/api/proto/stratum"
	"stratum/internal/chunkstore"
	"stratum/internal/gcbarrier"
	"stratum/testutil"
)

// TestPushHandler_PushVersionData_GCBarrierProtectsPushedChunks verifies that
// PushVersionData enters/leaves the shared gcbarrier.Barrier and shades pushed
// chunks and versions black during an active tri-color GC cycle (both metadata
// header path and legacy frame-header path).
func TestPushHandler_PushVersionData_GCBarrierProtectsPushedChunks(t *testing.T) {
	for _, tc := range []struct {
		name        string
		withHeaders bool
		kbID        string
		versionID   int64
		chunkID     string
	}{
		{"metadata_headers", true, "kb-push-gc-md", 7, "chunk-pushed-md"},
		{"legacy_frames", false, "kb-push-gc-legacy", 8, "chunk-pushed-legacy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			barrier := gcbarrier.New()
			ds, cdm, vd := newSyncStores(t)
			follower := NewFollower(ds, cdm, vd, chunkstore.NewMockChunkStore(), &recordingTrigger{}, WithFollowerGCBarrier(barrier))
			addr := testutil.ServeDataSync(t, NewPushHandler(follower, 11))

			// Start an active GC mark phase BEFORE the push arrives.
			ep, ok := barrier.BeginMark(tc.kbID)
			if !ok || ep == 0 {
				t.Fatal("BeginMark failed")
			}

			pushCtx := ctx
			if tc.withHeaders {
				pushCtx = metadata.NewOutgoingContext(ctx, metadata.Pairs(
					"x-stratum-push-kb", tc.kbID,
					"x-stratum-push-version", "7",
				))
			}
			stream, err := dialSyncServer(t, addr).PushVersionData(pushCtx)
			if err != nil {
				t.Fatalf("PushVersionData: %v", err)
			}
			if err := stream.Send(&pb.SyncEntry{
				EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_VERSION_DOC_LIST,
				KbId:      tc.kbID,
				VersionId: tc.versionID,
				DocId:     "doc-1",
			}); err != nil {
				t.Fatalf("Send VERSION_DOC_LIST: %v", err)
			}
			if err := stream.Send(&pb.SyncEntry{
				EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD,
				KbId:      tc.kbID,
				ChunkId:   tc.chunkID,
				DocId:     "doc-1",
			}); err != nil {
				t.Fatalf("Send CHUNK_DOC_FORWARD: %v", err)
			}
			if err := stream.Send(&pb.SyncEntry{
				EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_VECTOR_FP16,
				KbId:      tc.kbID,
				ChunkId:   tc.chunkID,
				Payload:   testSF16(0x3c00),
			}); err != nil {
				t.Fatalf("Send CHUNK_VECTOR_FP16: %v", err)
			}
			if _, err := stream.CloseAndRecv(); err != nil {
				t.Fatalf("CloseAndRecv: %v", err)
			}

			// WaitQuiesce must complete immediately (push left its WriteToken),
			// and BeginSweep must contain the pushed chunk shaded black.
			if _, err := barrier.WaitQuiesce(ctx, tc.kbID, ep); err != nil {
				t.Fatalf("WaitQuiesce: %v", err)
			}
			chunks, _, _ := barrier.BeginSweep(tc.kbID)
			if _, marked := chunks[gcbarrier.ParseChunkKey(tc.chunkID)]; !marked {
				t.Fatalf("pushed chunk %s was not shaded black in gcbarrier", tc.chunkID)
			}
			barrier.EndCycle(tc.kbID)
		})
	}
}
