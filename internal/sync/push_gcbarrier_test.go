package sync

import (
	"context"
	"strconv"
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

			// BeginSweep must contain BOTH the pushed chunk and version shaded black.
			if _, err := barrier.WaitQuiesce(ctx, tc.kbID, ep); err != nil {
				t.Fatalf("WaitQuiesce: %v", err)
			}
			chunks, versions, _ := barrier.BeginSweep(tc.kbID)
			if _, marked := chunks[gcbarrier.ParseChunkKey(tc.chunkID)]; !marked {
				t.Fatalf("pushed chunk %s was not shaded black in gcbarrier", tc.chunkID)
			}
			if _, marked := versions[tc.versionID]; !marked {
				t.Fatalf("pushed version %d was not shaded black in gcbarrier", tc.versionID)
			}
			barrier.EndCycle(tc.kbID)

			// Verify WriteToken enter/leave lifecycle across an epoch boundary:
			// open a push stream BEFORE BeginMark, confirm WaitQuiesce blocks
			// until the push finishes and releases its token.
			pushCtx2 := ctx
			if tc.withHeaders {
				pushCtx2 = metadata.NewOutgoingContext(ctx, metadata.Pairs(
					"x-stratum-push-kb", tc.kbID,
					"x-stratum-push-version", strconv.FormatInt(tc.versionID+10, 10),
				))
			}
			stream2, err := dialSyncServer(t, addr).PushVersionData(pushCtx2)
			if err != nil {
				t.Fatalf("PushVersionData(2): %v", err)
			}
			if err := stream2.Send(&pb.SyncEntry{
				EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_VERSION_DOC_LIST,
				KbId:      tc.kbID,
				VersionId: tc.versionID + 10,
				DocId:     "doc-2",
			}); err != nil {
				t.Fatalf("Send(2): %v", err)
			}
			// Wait until server has received the first frame and entered EnterWrite
			// by starting a cycle after a brief poll for the pre-fence writer.
			var ep2 uint64
			quiesceDone := make(chan bool, 1)
			deadline := time.Now().Add(2 * time.Second)
			for {
				ep2, ok = barrier.BeginMark(tc.kbID)
				if !ok {
					t.Fatal("BeginMark(2) failed")
				}
				// Try WaitQuiesce asynchronously; if pre-fence writer is active
				// WaitQuiesce transitions to PhaseQuiescing and blocks.
				qCtx, qCancel := context.WithTimeout(ctx, 20*time.Millisecond)
				hadPre, qErr := barrier.WaitQuiesce(qCtx, tc.kbID, ep2)
				qCancel()
				if hadPre && qErr != nil {
					break
				}
				barrier.EndCycle(tc.kbID)
				if time.Now().After(deadline) {
					t.Fatal("server never entered gcBarrier.EnterWrite for open push stream")
				}
				time.Sleep(5 * time.Millisecond)
			}
			go func() {
				hadPre, err := barrier.WaitQuiesce(ctx, tc.kbID, ep2)
				if err != nil {
					t.Errorf("WaitQuiesce(2): %v", err)
				}
				quiesceDone <- hadPre
			}()

			// Finish the push stream -> server must call LeaveWrite and unblock WaitQuiesce.
			if err := stream2.Send(&pb.SyncEntry{
				EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD,
				KbId:      tc.kbID,
				ChunkId:   tc.chunkID,
				DocId:     "doc-2",
			}); err != nil {
				t.Fatal(err)
			}
			if err := stream2.Send(&pb.SyncEntry{
				EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_VECTOR_FP16,
				KbId:      tc.kbID,
				ChunkId:   tc.chunkID,
				Payload:   testSF16(0x3c00),
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := stream2.CloseAndRecv(); err != nil {
				t.Fatalf("CloseAndRecv(2): %v", err)
			}
			select {
			case hadPre := <-quiesceDone:
				if !hadPre {
					t.Fatal("expected hadPreFence=true for pre-fence push stream")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("WaitQuiesce remained blocked after push stream closed (missing LeaveWrite)")
			}
			barrier.EndCycle(tc.kbID)
		})
	}
}
