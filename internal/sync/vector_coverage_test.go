package sync

import (
	"testing"

	pb "stratum/api/proto/stratum"
)

func TestVectorCoverage_ValidationErrors(t *testing.T) {
	t.Run("empty chunk id", func(t *testing.T) {
		var c vectorCoverage
		err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD,
			ChunkId:   "",
		})
		if err == nil {
			t.Fatal("expected error for empty chunk id")
		}
	})

	t.Run("late chunk reference after vector", func(t *testing.T) {
		var c vectorCoverage
		if err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_REVERSE,
			ChunkId:   "c1",
		}); err != nil {
			t.Fatalf("observe ref: %v", err)
		}
		if err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_VECTOR_FP16,
			ChunkId:   "c1",
			Payload:   testSF16(0x3c00, 0x4000),
		}); err != nil {
			t.Fatalf("observe vec: %v", err)
		}
		if err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD,
			ChunkId:   "c2",
		}); err == nil {
			t.Fatal("expected error for late chunk reference after vector")
		}
	})

	t.Run("unexpected vector", func(t *testing.T) {
		var c vectorCoverage
		err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_VECTOR_FP16,
			ChunkId:   "unreferenced",
			Payload:   testSF16(0x3c00),
		})
		if err == nil {
			t.Fatal("expected error for unexpected vector")
		}
	})

	t.Run("inconsistent vector dimension", func(t *testing.T) {
		var c vectorCoverage
		for _, id := range []string{"c1", "c2"} {
			if err := c.observe(&pb.SyncEntry{
				EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_REVERSE,
				ChunkId:   id,
			}); err != nil {
				t.Fatalf("observe ref %s: %v", id, err)
			}
		}
		if err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_VECTOR_FP16,
			ChunkId:   "c1",
			Payload:   testSF16(0x3c00, 0x4000),
		}); err != nil {
			t.Fatalf("observe c1: %v", err)
		}
		if err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_VECTOR_FP16,
			ChunkId:   "c2",
			Payload:   testSF16(0x3c00, 0x4000, 0x4200),
		}); err == nil {
			t.Fatal("expected error for inconsistent vector dimension")
		}
	})

	t.Run("missing referenced vector on finish", func(t *testing.T) {
		var c vectorCoverage
		if err := c.observe(&pb.SyncEntry{
			EntryType: pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD,
			ChunkId:   "c1",
		}); err != nil {
			t.Fatalf("observe ref: %v", err)
		}
		if err := c.finish(); err == nil {
			t.Fatal("expected error for missing vector")
		}
	})
}
