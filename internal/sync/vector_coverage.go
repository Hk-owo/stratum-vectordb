package sync

import (
	"fmt"

	pb "stratum/api/proto/stratum"
	"stratum/internal/chunkstore"
)

// ExportVersion emits all relationships before the distinct vectors.
// Do not publish the document list if the stream ends between those phases.
type vectorCoverage struct {
	pending map[string]struct{}
	dim     uint32
}

func (v *vectorCoverage) observe(e *pb.SyncEntry) error {
	switch e.GetEntryType() {
	case pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_REVERSE, pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_DOC_FORWARD:
		if e.ChunkId == "" || v.dim != 0 {
			return fmt.Errorf("sync: invalid or late chunk reference")
		}
		if v.pending == nil {
			v.pending = make(map[string]struct{})
		}
		v.pending[e.ChunkId] = struct{}{}
	case pb.SyncEntryType_SYNC_ENTRY_TYPE_CHUNK_VECTOR_FP16:
		if _, ok := v.pending[e.ChunkId]; !ok {
			return fmt.Errorf("sync: unexpected vector %q", e.ChunkId)
		}
		dim, err := chunkstore.ValidateSF16(e.Payload)
		if err != nil {
			return err
		}
		if v.dim != 0 && v.dim != dim {
			return fmt.Errorf("sync: inconsistent vector dimension")
		}
		v.dim = dim
		delete(v.pending, e.ChunkId)
	}
	return nil
}

func (v *vectorCoverage) finish() error {
	if len(v.pending) > 0 {
		return fmt.Errorf("sync: missing %d referenced vectors", len(v.pending))
	}
	return nil
}
