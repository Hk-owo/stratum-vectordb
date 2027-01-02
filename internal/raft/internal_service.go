package raft

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/storage"
	"stratum/internal/wire"
)

// InternalServiceServer serves node-to-node control-plane traffic — currently
// only Propose, the funnel that lets any node initiate a Raft proposal
// (docs/参考/历史/Stratum_设计文档v13.md §7.3).
type InternalServiceServer struct {
	pb.UnimplementedInternalServiceServer

	node   *RaftNodeImpl
	health func(string) storage.Health
}

// NewInternalServiceServer returns the handler for node's internal service.
func NewInternalServiceServer(node *RaftNodeImpl, health ...func(string) storage.Health) *InternalServiceServer {
	s := &InternalServiceServer{node: node}
	if len(health) > 0 {
		s.health = health[0]
	}
	return s
}

func (s *InternalServiceServer) directoryResponse(d storage.Directory) *pb.GetStorageDirectoryResponse {
	resp := wire.StorageDirectoryToProto(d)
	if s.health != nil {
		resp.Health = make(map[string]*pb.KBStorageHealth, len(d.Placements))
		for kb := range d.Placements {
			h := s.health(kb)
			resp.Health[kb] = &pb.KBStorageHealth{Known: h.Known, Degraded: h.Degraded, Unavailable: h.Unavailable, Detail: h.Detail}
		}
	}
	return resp
}

var _ pb.InternalServiceServer = (*InternalServiceServer)(nil)

func (s *InternalServiceServer) GetStorageDirectory(ctx context.Context, req *pb.GetStorageDirectoryRequest) (*pb.GetStorageDirectoryResponse, error) {
	// A lagging follower's absence is not authoritative placement absence.
	if !s.node.IsLeader() {
		return nil, stratumerrors.ToGRPCStatus(stratumerrors.ErrNoLeaderYet)
	}
	if req.GetNodeId() != 0 {
		if req.GetNodeId() < 0 || req.GetKnowledgeBaseId() != "" {
			return nil, stratumerrors.ToGRPCStatus(stratumerrors.ErrInvalidArgument)
		}
		d, err := s.node.GetNodeStorageDirectory(ctx, req.GetNodeId())
		if err != nil {
			return nil, stratumerrors.ToGRPCStatus(err)
		}
		return s.directoryResponse(d), nil
	}
	if req.GetKnowledgeBaseId() != "" {
		snap, err := s.node.GetKBPlacement(ctx, req.GetKnowledgeBaseId())
		if err != nil {
			return nil, stratumerrors.ToGRPCStatus(err)
		}
		d := storage.NewDirectory()
		d.Revision = snap.Revision
		d.Placements[snap.Placement.KBID] = snap.Placement
		if snap.Migration != nil {
			d.Migrations = map[string]storage.Migration{snap.Migration.Request.OperationID: snap.Migration.Clone()}
		}
		d.ActiveVersions = map[string]int64{snap.Placement.KBID: snap.ActiveVersion}
		for _, n := range snap.Nodes {
			d.Nodes[n.ID] = n
		}
		return s.directoryResponse(d), nil
	}
	d, err := s.node.StorageDirectory(ctx)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	return s.directoryResponse(d), nil
}

// VersionLiveness answers "which of these versions are still alive, and how far has
// allocation got" — the liveness read that does not decay: neither fact has a
// lifetime, so nothing can take the evidence away (docs/未实施/known-gaps.md §B).
//
// No leader requirement, unlike Propose: the fact is replicated state, so any node
// holding it answers the same thing, and finding the leader would add a redirect hop.
func (s *InternalServiceServer) VersionLiveness(ctx context.Context, req *pb.VersionLivenessRequest) (*pb.VersionLivenessResponse, error) {
	alive, lastAllocated, err := s.node.VersionLiveness(ctx, req.GetKnowledgeBaseId(), req.FromExclusive, req.ToInclusive)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	return &pb.VersionLivenessResponse{
		AliveVersionIds:      alive,
		LastAllocatedVersion: lastAllocated,
	}, nil
}

// DeletionsSince serves the incremental read of the bounded deletion log.
//
// No leader requirement, for the same reason VersionLiveness has none: the log is
// replicated state applied in the same order everywhere, so any node holding it
// answers consistently. A caller that reaches a replica which has not yet applied a
// newer entry simply gets a smaller latest_seq — which is why a consumer must read
// "my watermark is ahead of latest_seq" as "this replica is behind" (skip) rather
// than as "the cluster rolled back", and why the epoch travels alongside.
func (s *InternalServiceServer) DeletionsSince(ctx context.Context, req *pb.DeletionsSinceRequest) (*pb.DeletionsSinceResponse, error) {
	entries, latest, oldest, epoch, err := s.node.DeletionsSince(ctx, req.GetAfterSeq(), int(req.GetLimit()))
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	out := &pb.DeletionsSinceResponse{
		LatestSeq: latest,
		OldestSeq: oldest,
		Epoch:     epoch,
	}
	for _, entry := range entries {
		out.Entries = append(out.Entries, &pb.DeletedVersionEntry{
			Seq:             entry.Seq,
			KnowledgeBaseId: entry.KBID,
			VersionId:       entry.VersionID,
		})
	}
	return out, nil
}

// Propose decodes a forwarded command and runs it through this node's Raft.
//
// A node that is not the leader answers with a redirect (leader_id) instead of
// forwarding onwards: a chained forward would multiply the work and could loop
// forever between two peers that each believe the other leads.
func (s *InternalServiceServer) Propose(ctx context.Context, req *pb.ProposeRequest) (*pb.ProposeResponse, error) {
	cmd, err := decodeCommand(req.GetCommand())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "internal: decode forwarded command: %v", err)
	}

	// Refuse rather than forward: whoever asked us should ask the real leader.
	// A leadership change between this check and the append below is fine — the
	// append itself reports ErrNotLeader, and that is surfaced as Unavailable.
	if leaderID, known := s.node.raft.LeaderID(); !known || leaderID != s.node.nodeID {
		return &pb.ProposeResponse{LeaderId: leaderID}, nil
	}

	res, err := s.node.proposeAndWait(ctx, cmd)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "internal: propose: %v", err)
	}
	return &pb.ProposeResponse{
		VersionId:         res.VersionID,
		DeletedVersionIds: res.DeletedVersionIDs,
		LiveVersionCount:  int32(res.LiveVersionCount),
		ErrorName:         stratumerrors.Name(res.Err),
		ErrorMessage:      errorMessage(res.Err),
	}, nil
}

// DocIDSetHashReader adapts any RaftNode's per-version view onto the one fact the sync
// paths need from the replicated metadata: the document-set digest its writer committed.
//
// It exists because an empty data transfer is ambiguous — a version with no documents and
// a source with no data for the version both arrive as an empty stream that reports
// success — and the writer's digest is the only thing that separates them (see
// sync.Follower.confirmVersionIsEmpty). Any RaftNode answers it: a voter reads its own
// state machine, and a storage node asks the control tier through GetVersion.
type DocIDSetHashReader struct{ Node RaftNode }

// DocIDSetHash implements sync.VersionDocIDSetHash.
func (r DocIDSetHashReader) DocIDSetHash(ctx context.Context, kbID string, versionID int64) (string, error) {
	v, err := r.Node.GetVersion(ctx, kbID, versionID)
	if err != nil {
		return "", err
	}
	return v.DocIDSetHash, nil
}

// errorMessage renders err for the wire, or "" when there is nothing to say.
func errorMessage(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
