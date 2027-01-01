package service

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/internal/chunkstore"
	"stratum/internal/coordinator"
	"stratum/internal/docstore"
	stratumerrors "stratum/internal/errors"
	"stratum/internal/index"
	"stratum/internal/nodestate"
	"stratum/internal/raft"
	"stratum/internal/types"
	"stratum/internal/wal"
)

// AdminRaft is the Raft subset AdminServiceImpl uses: cluster connectivity
// and metadata reads plus index-status and retry proposals.
type AdminRaft interface {
	raft.ClusterReader
	raft.MetaReader
	raft.VersionWriter
}

// AdminServiceImpl implements pb.AdminServiceServer.
type AdminServiceImpl struct {
	pb.UnimplementedAdminServiceServer

	nodeID       int64
	raftNode     AdminRaft
	indexManager index.IndexManager
	docStore     docstore.DocStore
	chunkStore   chunkstore.ChunkStore
	wal          wal.WAL

	// replicas lists the addresses of the nodes that may hold a version's
	// data, and presence asks them whether they do. Both are optional: when
	// either is nil the data-missing check is skipped (a single-node
	// deployment has no other replica to ask).
	replicas   func() []string
	kbReplicas KBReplicaResolver
	presence   PresenceChecker

	// compactPressure reports versions whose §8.6(d) dead-weight compaction is
	// blocked because too few replicas would remain serving. Optional: a control node
	// keeps no index manager and has nothing to report.
	compactPressure CompactPressureReporter

	// storageGate answers whether the storage layer can still meet a write's
	// durability contract (docs/已实施/storage-degradation-signal-plan.md §4.5).
	// Optional, and nil means "unknown" — which reports nothing rather than
	// vouching for a storage layer it cannot see.
	storageGate StorageDegradationSource

	// reclaimDiag answers "which required replicas keep a knowledge base's §7.5 reclaim
	// watermark unavailable". Optional: nil means this node cannot tell, which is
	// reported as "judgement unavailable" rather than as "nothing is blocked".
	reclaimDiag ReclaimDiagnosticsSource

	// deleteVersionCoord runs the asynchronous cleanup ForceAbandonVersion starts.
	// Optional: without it that RPC refuses rather than marking a version Deleting
	// and leaving the reclamation to whoever happens to call DeleteVersion next.
	deleteVersionCoord coordinator.DeleteVersionCoordinator

	// nodeState answers "what state is THIS node in" — its lifecycle phase, its
	// own redundancy verdict, and where its versions stand
	// (docs/已实施/storage-node-state-machine-plan.md §6). Optional: a control node
	// runs no storage stack and has no state machine, which reports nothing
	// rather than inventing a phase.
	nodeState NodeStateSource

	// logger records what an operator-facing action did. An abandoned version's
	// cleanup failing must not be silent — the version stays DELETING, and this
	// line is what connects that state to the decision that put it there. Never
	// nil; see NewAdminService.
	logger *zap.Logger
}

// NodeStateSource is the storage node's own state machine, narrowed to the two
// reads the admin surface makes.
//
// Declared here, by the consumer, like GCPressureReporter and PresenceChecker:
// the service layer answers an operator without reaching into the state
// machine's construction. *nodestate.Machine satisfies it.
type NodeStateSource interface {
	// Snapshot returns the node layer's phase, redundancy verdict and activity
	// in one consistent read.
	Snapshot() nodestate.NodeSnapshot
	// NonSteadyVersions lists the versions that are not at rest — building, or
	// with a failed build — sorted. It deliberately excludes data-present
	// versions (the designed state of one nobody has asked for) and ready ones
	// (a node holding thousands has nothing to say about each).
	NonSteadyVersions() []nodestate.VersionEntry
}

// AdminOption configures optional capabilities of AdminServiceImpl at construction time.
type AdminOption func(*AdminServiceImpl)

// WithNodeStateSource wires the storage node's state machine into the admin
// surface (docs/已实施/storage-node-state-machine-plan.md §6).
func WithNodeStateSource(src NodeStateSource) AdminOption {
	return func(s *AdminServiceImpl) { s.nodeState = src }
}

// CompactPressureReporter reports the versions whose §8.6(d) dead-weight compaction is
// blocked behind the service-capacity check.
//
// Declared here, by the consumer, for the same reason PresenceChecker is: the
// service layer should depend on the one method it uses rather than on the whole
// index manager. *index.IndexManagerImpl satisfies it.
type CompactPressureReporter interface {
	BlockedCompactions() []index.CompactPressure
}

// WithCompactPressureReporter wires the §8.6(d) blocked-compaction report.
func WithCompactPressureReporter(r CompactPressureReporter) AdminOption {
	return func(s *AdminServiceImpl) { s.compactPressure = r }
}

// ReclaimBlockedReplica names one replica that kept a knowledge base's §7.5 reclaim
// watermark unavailable, and why. It mirrors plane.ReclaimBlocker rather than importing
// it, for the reason StorageDegradationSource mirrors the redundancy verdict instead of
// reusing plane's enum: the service layer carries the answer, and the plane's vocabulary
// does not cross that boundary.
type ReclaimBlockedReplica struct {
	Address string
	// Reason is one of two stable wire names (see the ReclaimBlocker message in
	// admin.proto): "unreachable" or "no_cursor_for_kb".
	Reason string
}

// ReclaimDiagnosticsSource answers "which replicas kept this knowledge base's reclaim
// watermark unavailable on this node's last pass". ok=false means the node has not judged
// yet.
type ReclaimDiagnosticsSource interface {
	ReclaimBlockedReplicas(kbID string) ([]ReclaimBlockedReplica, bool)
}

// WithReclaimDiagnosticsSource wires the §7.5 watermark diagnosis that GetSystemStatus
// reports.
func WithReclaimDiagnosticsSource(src ReclaimDiagnosticsSource) AdminOption {
	return func(s *AdminServiceImpl) { s.reclaimDiag = src }
}

// WithAdminLogger wires the logger the operator-facing actions write to. Optional:
// without it those lines go nowhere.
func WithAdminLogger(l *zap.Logger) AdminOption {
	return func(s *AdminServiceImpl) {
		if l != nil {
			s.logger = l
		}
	}
}

// WithDeleteVersionCoordinator wires the cleanup flow ForceAbandonVersion drives.
func WithDeleteVersionCoordinator(c coordinator.DeleteVersionCoordinator) AdminOption {
	return func(s *AdminServiceImpl) { s.deleteVersionCoord = c }
}

// WithAdminStorageDegradationSource wires the storage-redundancy verdict that
// HealthCheck reports in its details.
func WithAdminStorageDegradationSource(src StorageDegradationSource) AdminOption {
	return func(s *AdminServiceImpl) { s.storageGate = src }
}

// WithAdminKBReplicaResolver wires the per-KB replica resolver for AdminServiceImpl.
func WithAdminKBReplicaResolver(resolve KBReplicaResolver) AdminOption {
	return func(s *AdminServiceImpl) { s.kbReplicas = resolve }
}

// dataMissingMinAgeSec is how long a PENDING version may legitimately still be
// mid-write before the control layer probes its replicas. Without it every
// status call would probe versions that were allocated a moment ago.
//
// Placeholder: the value belongs with the other consistency-budget numbers
// (docs/参考/历史/Stratum_设计文档v13.md §10.4) once they are calibrated by measurement.
// It is a var (not a const) only so tests can shorten it.
var dataMissingMinAgeSec int64 = 120

// NewAdminService constructs an AdminServiceImpl. nodeID identifies this
// node in the Raft cluster; it is reported by GetClusterStatus so the
// routing layer can resolve the leader's gRPC address from its node list.
func NewAdminService(
	nodeID int64,
	rn AdminRaft,
	im index.IndexManager,
	ds docstore.DocStore,
	cs chunkstore.ChunkStore,
	w wal.WAL,
	replicas func() []string,
	presence PresenceChecker,
	opts ...AdminOption,
) *AdminServiceImpl {
	s := &AdminServiceImpl{
		nodeID:       nodeID,
		raftNode:     rn,
		indexManager: im,
		docStore:     ds,
		chunkStore:   cs,
		wal:          w,
		replicas:     replicas,
		presence:     presence,
		logger:       zap.NewNop(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// HealthCheck implements AdminServiceServer.
func (s *AdminServiceImpl) HealthCheck(ctx context.Context, req *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	status := pb.HealthStatus_HEALTH_STATUS_HEALTHY
	details := ""

	// Check Raft connectivity.
	cluster, err := s.raftNode.GetClusterStatus(ctx)
	if err != nil || !cluster.HasLeader {
		status = pb.HealthStatus_HEALTH_STATUS_DEGRADED
		details = "raft: no leader"
	}

	// Check IndexManager.
	if err := s.indexManager.Ping(ctx); err != nil {
		if status == pb.HealthStatus_HEALTH_STATUS_HEALTHY {
			status = pb.HealthStatus_HEALTH_STATUS_DEGRADED
		}
		if details != "" {
			details += "; "
		}
		details += "index manager: " + err.Error()
	}

	// Storage redundancy (docs/已实施/storage-degradation-signal-plan.md §4.5).
	//
	// It belongs in Details and NOT in the status, deliberately: a probe that
	// turned UNHEALTHY here would have a load balancer pull traffic off a node
	// whose READS are perfectly fine. Below quorum, a replica that still holds the
	// data still serves it, and keeping that is the availability trade-off §2
	// lists as a non-goal to change. The write side fails with a named, retryable
	// error instead; this line is for whoever has to diagnose it.
	//
	// The knowledge base is passed empty because the verdict is currently
	// KB-independent — the replica topology is cluster-wide, so every KB gets the
	// same answer (§3.1). Per-KB placement (§10.2) is what would make naming
	// individual knowledge bases meaningful.
	if s.storageGate != nil {
		// Either tier is worth reporting here: this line exists so an operator can
		// see the storage layer's state without attempting a write, and "nobody is
		// answering" matters at least as much as "one short". Which tier it was is
		// in the detail; the refusal's NAME is what distinguishes them, and that
		// belongs on the write (§4.1).
		if degraded, detail, ok := s.storageGate.StorageDegraded(""); ok && degraded {
			if details != "" {
				details += "; "
			}
			details += "storage: " + detail
		} else if unavailable, detail, ok := s.storageGate.StorageUnavailable(""); ok && unavailable {
			if details != "" {
				details += "; "
			}
			details += "storage: " + detail
		}
	}

	// The node's own phase and redundancy verdict
	// (docs/已实施/storage-node-state-machine-plan.md §6.2). Reported in Details and
	// NOT in the status, for the reason the storage line above gives: a probe
	// that turned UNHEALTHY here would have a load balancer pull traffic off a
	// node whose reads are perfectly fine.
	//
	// Only what an operator needs to act on is reported. SERVING is the
	// ordinary phase and says nothing; RedundancyUnknown says only that this
	// node has no basis for a verdict, which the write gate deliberately fails
	// OPEN on — printing it would put a line on every non-leader's health
	// output, which is the noise that hides the real thing.
	if s.nodeState != nil {
		snap := s.nodeState.Snapshot()
		if snap.State != nodestate.NodeServing {
			if details != "" {
				details += "; "
			}
			details += "node: " + snap.State.String()
		}
		switch snap.Redundancy {
		case nodestate.RedundancyDegraded, nodestate.RedundancyUnavailable:
			if details != "" {
				details += "; "
			}
			details += "node redundancy: " + snap.Redundancy.String()
			if snap.RedundancyDetail != "" {
				details += " (" + snap.RedundancyDetail + ")"
			}
		}
	}

	if status == pb.HealthStatus_HEALTH_STATUS_HEALTHY && details == "" {
		details = "ok"
	}

	return &pb.HealthCheckResponse{Status: status, Details: details}, nil
}

// GetSystemStatus implements AdminServiceServer.
func (s *AdminServiceImpl) GetSystemStatus(ctx context.Context, req *pb.GetSystemStatusRequest) (*pb.GetSystemStatusResponse, error) {
	health, _ := s.HealthCheck(ctx, &pb.HealthCheckRequest{})

	// Scan all KBs for stuck (FAILED) versions, Deleting versions, and
	// delete-failed KBs.
	var stuckVersions []*pb.StuckVersion
	var deletingVersions []*pb.StuckVersion
	var pendingVersions []types.VersionMeta
	var failedPermanent []*pb.FailedVersion
	var deleteFailed []string
	// §7.5: why the reclaim watermark is not moving, per knowledge base. Collected in the
	// same walk as the rest, because the question is asked of the same knowledge-base list.
	var reclaimBlocked []*pb.ReclaimBlockedKB
	reclaimJudgeable := false
	if kbs, err := s.raftNode.ListKnowledgeBases(ctx); err == nil {
		for _, kb := range kbs {
			if kb.Status == types.KBStatusDeleteFailed {
				deleteFailed = append(deleteFailed, kb.KBID)
			}
			versions, err := s.raftNode.ListVersions(ctx, kb.KBID)
			if err != nil {
				continue
			}
			for _, v := range versions {
				if v.Deleting {
					deletingVersions = append(deletingVersions, &pb.StuckVersion{
						KbId:      v.KBID,
						VersionId: v.VersionID,
						// UpdatedAt carries the version's creation time as
						// the best available proxy for "when did this
						// deletion start".
						UpdatedAt: v.CreatedAt,
					})
					continue
				}
				// 只认可重试的 FAILED（stuck = 卡在那儿等重试）。这里不能用
				// IndexStatus.IsFailed()：本分支以 continue 结尾，把终态的
				// FAILED_PERMANENT 一并收进来，就会让下面专门收集终态的
				// failedPermanent 永远收不到东西。
				if v.IndexStatus == types.IndexStatusFailed {
					stuckVersions = append(stuckVersions, &pb.StuckVersion{
						KbId:        v.KBID,
						VersionId:   v.VersionID,
						IndexStatus: pb.IndexStatus(v.IndexStatus),
						// VersionMeta has no separate status-updated timestamp;
						// use the creation time as the best available proxy.
						UpdatedAt: v.CreatedAt,
					})
					continue
				}
				if v.IndexStatus == types.IndexStatusPending {
					pendingVersions = append(pendingVersions, v)
				}
			}
			// The terminal verdicts of this knowledge base, collected by the same
			// function ListFailedVersions answers from — so the two cannot drift
			// apart about what "waiting for a human" means.
			failedPermanent = append(failedPermanent, failedVersionsOf(versions)...)

			// §7.5: which replicas kept THIS knowledge base's reclaim watermark unavailable
			// on this node's last pass. Per knowledge base, because the inputs are: a
			// replica can hold others and nothing of this one.
			if s.reclaimDiag != nil {
				if blockers, ok := s.reclaimDiag.ReclaimBlockedReplicas(kb.KBID); ok {
					reclaimJudgeable = true
					if entry := reclaimBlockedKB(kb.KBID, blockers); entry != nil {
						reclaimBlocked = append(reclaimBlocked, entry)
					}
				}
			}
		}
	}

	// WAL replay counters.
	var walAlerts []*pb.WALAlert
	for _, rc := range s.wal.GetReplayCounters() {
		desc := "WAL record stuck"
		if rc.Record.Type == types.PendingRecordTypeDeleteMark {
			desc = "delete mark for " + rc.Record.KBID
		}
		walAlerts = append(walAlerts, &pb.WALAlert{
			Description: desc,
			RetryCount:  int32(rc.RetryCount),
		})
	}

	// Resource usage snapshot.
	resourceUsage := &pb.ResourceUsage{
		LoadedIndexCount: int32(s.indexManager.LoadedCount()),
	}
	if n, err := s.docStore.DiskUsage(ctx); err == nil {
		resourceUsage.DocStoreBytes = int64(n)
	}
	if n, err := s.chunkStore.DiskUsage(ctx); err == nil {
		resourceUsage.ChunkStoreBytes = int64(n)
	}

	// A PENDING version that no candidate replica holds cannot become READY on
	// its own: its data never landed, so it is only recoverable by the writer
	// re-sending its changes under the same client_request_id
	// (docs/参考/历史/Stratum_设计文档v13.md §7.12). Surface it instead of leaving it to look
	// like an index build that is merely slow.
	dataMissing := s.collectDataMissingVersions(ctx, pendingVersions)

	return &pb.GetSystemStatusResponse{
		Health:                  health,
		StuckVersions:           stuckVersions,
		DeleteFailedKbs:         deleteFailed,
		DeletingVersions:        deletingVersions,
		WalAlerts:               walAlerts,
		ResourceUsage:           resourceUsage,
		DataMissingVersions:     dataMissing,
		FailedPermanentVersions: failedPermanent,
		// §8.6(d): an active version whose dead weight cannot be collected because
		// too few replicas would remain serving. Nothing else will clear it — the
		// remedy is a larger replica count — so it belongs next to the other
		// "needs a human" signals rather than in a log nobody tails.
		GcBlockedVersions: s.gcBlockedVersions(),
		// §7.5: the reclaim watermark is deliberately conservative, so a required replica
		// that is merely away holds it still — which stops WAL reclamation for that
		// knowledge base, and stops it silently. The remedy
		// (dropping the node from storage.nodes) is an operator's decision, so the
		// diagnosis belongs beside the other "needs a human" signals rather than only in a
		// log line.
		Reclaim: &pb.ReclaimDiagnostics{
			JudgementAvailable: reclaimJudgeable,
			Blocked:            reclaimBlocked,
		},
		// This node's own state (docs/已实施/storage-node-state-machine-plan.md §6.1).
		// It answers a different question from every field above: those name
		// conditions that need a human, this one describes the node itself.
		NodeState:     s.nodeStatePayload(),
		VersionStates: s.versionStatePayload(),
	}, nil
}

// nodeStatePayload maps the state machine's node layer onto the status
// payload. A nil state machine (a control node, which keeps no storage) yields
// nil, so the field is simply absent rather than claiming a phase.
func (s *AdminServiceImpl) nodeStatePayload() *pb.NodeState {
	if s.nodeState == nil {
		return nil
	}
	snap := s.nodeState.Snapshot()
	return &pb.NodeState{
		State:            snap.State.String(),
		Since:            snap.Since.Format(time.RFC3339),
		Redundancy:       snap.Redundancy.String(),
		RedundancyDetail: snap.RedundancyDetail,
		Actions:          snap.Actions,
	}
}

// versionStatePayload maps the versions that are not at rest onto the status
// payload. Same reasoning as nodeStatePayload for the nil case, and the same
// reasoning as gcBlockedVersions for why an empty list is the normal answer:
// an idle node has nothing building and nothing failed.
func (s *AdminServiceImpl) versionStatePayload() []*pb.VersionStateEntry {
	if s.nodeState == nil {
		return nil
	}
	entries := s.nodeState.NonSteadyVersions()
	if len(entries) == 0 {
		return nil
	}
	out := make([]*pb.VersionStateEntry, 0, len(entries))
	for _, e := range entries {
		out = append(out, &pb.VersionStateEntry{
			KbId:      e.KBID,
			VersionId: e.VersionID,
			State:     e.State.String(),
			Since:     e.Since.Format(time.RFC3339),
			Detail:    e.Detail,
		})
	}
	return out
}

// reclaimBlockedKB maps one knowledge base's watermark blockers onto the status payload.
// Nil when nothing blocks it, so a healthy fleet does not carry an entry per knowledge
// base — the list only ever names what is actually stuck.
func reclaimBlockedKB(kbID string, blockers []ReclaimBlockedReplica) *pb.ReclaimBlockedKB {
	if len(blockers) == 0 {
		return nil
	}
	out := &pb.ReclaimBlockedKB{KbId: kbID, Blockers: make([]*pb.ReclaimBlocker, 0, len(blockers))}
	for _, b := range blockers {
		out.Blockers = append(out.Blockers, &pb.ReclaimBlocker{Address: b.Address, Reason: b.Reason})
	}
	return out
}

// gcBlockedVersions maps the index manager's §8.6(d) blocked collections onto the
// status payload.
//
// Absent reporter or nothing blocked are the same answer — an empty list — and
// both are normal: a control node keeps no index manager, and a deployment with
// slack never blocks.
func (s *AdminServiceImpl) gcBlockedVersions() []*pb.GCBlockedVersion {
	if s.compactPressure == nil {
		return nil
	}
	blocked := s.compactPressure.BlockedCompactions()
	if len(blocked) == 0 {
		return nil
	}
	out := make([]*pb.GCBlockedVersion, 0, len(blocked))
	for _, b := range blocked {
		out = append(out, &pb.GCBlockedVersion{
			KbId:            b.KBID,
			VersionId:       b.VersionID,
			DeadShare:       b.DeadShare,
			OthersServing:   int32(b.OthersServing),
			MinimumRequired: int32(b.MinimumRequired),
			BlockedSince:    b.Since.Unix(),
		})
	}
	return out
}

// collectDataMissingVersions probes the candidate replicas for every PENDING
// version and reports the ones nobody holds. It is a no-op when the node has
// no replica set or no presence checker.
func (s *AdminServiceImpl) collectDataMissingVersions(ctx context.Context, versions []types.VersionMeta) []*pb.StuckVersion {
	if s.presence == nil || (s.replicas == nil && s.kbReplicas == nil) || len(versions) == 0 {
		return nil
	}
	var missing []types.VersionMeta
	if s.kbReplicas != nil {
		byKB := make(map[string][]types.VersionMeta)
		for _, v := range versions {
			byKB[v.KBID] = append(byKB[v.KBID], v)
		}
		for kbID, subset := range byKB {
			peers, err := s.kbReplicas(ctx, kbID)
			if err != nil {
				continue
			}
			missing = append(missing, dataMissingVersions(ctx, subset, peers, s.presence, time.Now().Unix(), dataMissingMinAgeSec)...)
		}
	} else {
		missing = dataMissingVersions(ctx, versions, s.replicas(), s.presence, time.Now().Unix(), dataMissingMinAgeSec)
	}
	if len(missing) == 0 {
		return nil
	}
	out := make([]*pb.StuckVersion, 0, len(missing))
	for _, v := range missing {
		out = append(out, &pb.StuckVersion{
			KbId:        v.KBID,
			VersionId:   v.VersionID,
			IndexStatus: pb.IndexStatus(v.IndexStatus),
			UpdatedAt:   v.CreatedAt,
		})
	}
	return out
}

// GetClusterStatus implements AdminServiceServer.
func (s *AdminServiceImpl) GetClusterStatus(ctx context.Context, req *pb.GetClusterStatusRequest) (*pb.GetClusterStatusResponse, error) {
	cluster, err := s.raftNode.GetClusterStatus(ctx)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	return &pb.GetClusterStatusResponse{
		NodeId:      s.nodeID,
		HasLeader:   cluster.HasLeader,
		LeaderId:    cluster.LeaderID,
		MemberCount: int64(cluster.MemberCount),
	}, nil
}

// requireVersionInKB refuses a (kbID, versionID) pair where versionID is not a
// version of kbID.
//
// It exists because version ids are GLOBAL while a caller's authorization is per
// knowledge base: the state machine keys the status change by versionID alone
// (state_machine.apply's cmdUpdateVersionStatus), so without this read a caller
// authorized for kb-A could name its own kb_id and another KB's version_id and have
// that version's status changed — flipping someone else's active version to
// PENDING, which refuses queries, rollback and parenting until a human notices (C6
// of docs/参考/code-review-2026-10-18.md). GetVersion is what refuses the combination:
// it answers ErrVersionNotFound when v.KBID != kbID.
func (s *AdminServiceImpl) requireVersionInKB(ctx context.Context, kbID string, versionID int64) error {
	if kbID == "" || versionID == 0 {
		return fmt.Errorf("%w: knowledge_base_id and version_id are required", stratumerrors.ErrInvalidArgument)
	}
	if _, err := s.raftNode.GetVersion(ctx, kbID, versionID); err != nil {
		return fmt.Errorf("version %d does not belong to knowledge base %s: %w", versionID, kbID, err)
	}
	return nil
}

// RebuildIndex implements AdminServiceServer.
func (s *AdminServiceImpl) RebuildIndex(ctx context.Context, req *pb.RebuildIndexRequest) (*pb.RebuildIndexResponse, error) {
	kbID, versionID := req.GetKnowledgeBaseId(), req.GetVersionId()
	if err := s.requireVersionInKB(ctx, kbID, versionID); err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	// Set status to PENDING, then trigger build.
	// nodeID 0: this is the control layer's verdict about the version, not a
	// replica reporting that it serves it.
	if err := s.raftNode.ProposeUpdateVersionStatus(ctx, versionID, 0, 0); err != nil { // 0 = IndexStatusPending
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	// Register the request with the retention policy BEFORE triggering the build.
	// An explicit rebuild is "this version is wanted here, now", and the version
	// is normally outside the newest-N window — that is why someone had to
	// rebuild it. The order matters: builds are asynchronous, and a small one can
	// finish — running the post-build retention pass — before the registration
	// would have executed, leaving the artifact unprotected at the exact moment
	// it is freshest.
	s.indexManager.RecordInterest(kbID, versionID)

	if err := s.indexManager.TriggerBuild(ctx, kbID, versionID); err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	return &pb.RebuildIndexResponse{Success: true}, nil
}

// WarmupVersion implements AdminServiceServer.
func (s *AdminServiceImpl) WarmupVersion(ctx context.Context, req *pb.WarmupVersionRequest) (*pb.WarmupVersionResponse, error) {
	kbID, versionID := req.GetKnowledgeBaseId(), req.GetVersionId()
	if err := s.requireVersionInKB(ctx, kbID, versionID); err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	// Warmup rebuilds and re-homes the version's index in memory. Mark the
	// version PENDING first so the console shows "warming up" and refuses
	// rollback/parenting while the async build runs, then trigger the build
	// exactly like RebuildIndex. Completion is reported via the registered
	// BuildCompleteCallback, which flips the status back to READY/FAILED.
	if err := s.raftNode.ProposeUpdateVersionStatus(ctx, versionID, types.IndexStatusPending, 0); err != nil { // nodeID 0: see RebuildIndex
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	// Same as RebuildIndex — warming a version up is asking the node to keep it
	// ready, so the retention policy must not drop the artifact afterwards — and
	// for the same reason the registration goes first: the build it starts is
	// asynchronous, so the shield has to be on disk before that build can finish.
	s.indexManager.RecordInterest(kbID, versionID)

	if err := s.indexManager.TriggerBuild(ctx, kbID, versionID); err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	return &pb.WarmupVersionResponse{Success: true}, nil
}

// failedVersionsOf collects the versions the control layer declared
// FAILED_PERMANENT on either side (docs/参考/历史/Stratum_设计文档v13.md §10.1, §10.1b).
//
// Either side's verdict counts: a version whose data will never arrive is just as
// dead as one whose index never built, and leaving the data side out would hide
// exactly the failures the storage layer reports most often (§10.1b). A version
// already marked Deleting is excluded — it is on its way out and is reported as such
// by deleting_versions, so listing it as "waiting for an operator" would ask someone
// to act on something already being removed.
//
// One function for both callers (GetSystemStatus and ListFailedVersions), so the two
// cannot drift apart about what "waiting for a human" means.
func failedVersionsOf(versions []types.VersionMeta) []*pb.FailedVersion {
	var out []*pb.FailedVersion
	for _, v := range versions {
		if v.Deleting {
			continue
		}
		if v.IndexStatus != types.IndexStatusFailedPermanent &&
			v.DataStatus != types.DataStatusFailedPermanent {
			continue
		}
		out = append(out, &pb.FailedVersion{
			KbId:         v.KBID,
			VersionId:    v.VersionID,
			Reason:       v.FailureReason,
			FailureCount: v.FailureCount,
			// The side the verdict settled, recorded at apply time rather than
			// inferred from the two statuses: a version can end up terminal on BOTH
			// sides, and then only the stored side says which one the cause chain
			// describes.
			Side: pb.FailureSide(v.FailureSide),
		})
	}
	return out
}

// ListFailedVersions implements AdminServiceServer: the queue of versions waiting
// for a human (docs/参考/历史/Stratum_设计文档v13.md §10.1). Nothing retries them automatically, so
// this list IS the work — an operator should not have to read it out of
// GetSystemStatus's much larger payload.
//
// A read of the replicated metadata, which is why any node holding it can answer.
// The knowledge base is optional because the two questions are different ones:
// "this knowledge base has a version stuck" (kb_id set) and "is anything else
// stuck?" (kb_id empty).
func (s *AdminServiceImpl) ListFailedVersions(ctx context.Context, req *pb.ListFailedVersionsRequest) (*pb.ListFailedVersionsResponse, error) {
	if kbID := req.GetKnowledgeBaseId(); kbID != "" {
		versions, err := s.raftNode.ListVersions(ctx, kbID)
		if err != nil {
			return nil, stratumerrors.ToGRPCStatus(err)
		}
		return &pb.ListFailedVersionsResponse{Versions: failedVersionsOf(versions)}, nil
	}

	kbs, err := s.raftNode.ListKnowledgeBases(ctx)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	var out []*pb.FailedVersion
	for _, kb := range kbs {
		versions, err := s.raftNode.ListVersions(ctx, kb.KBID)
		if err != nil {
			// One unreadable knowledge base must not hide the others: this call is
			// made when something is already wrong, and a partial answer beats an
			// error that names nothing.
			continue
		}
		out = append(out, failedVersionsOf(versions)...)
	}
	return &pb.ListFailedVersionsResponse{Versions: out}, nil
}

// ForceRetryVersion implements AdminServiceServer: an operator revoking the index
// side's terminal verdict and asking for another build
// (docs/参考/历史/Stratum_设计文档v13.md §10.1).
//
// The DATA side is not retried here, and that refusal is explicit rather than quiet:
// its verdict says the version's data will never arrive, so a rebuild would have
// nothing to build from. The operator's answer there is ForceAbandonVersion, and a
// caller who asks anyway is told exactly that instead of getting a success that
// means nothing.
//
// A version that is not index-terminal is refused by the state machine
// (ErrVersionNotFailedPermanent), which is where that rule belongs: every replica
// reaches the same verdict there, while a proposer that decided it could disagree
// with the state it is writing into.
func (s *AdminServiceImpl) ForceRetryVersion(ctx context.Context, req *pb.ForceRetryVersionRequest) (*pb.ForceRetryVersionResponse, error) {
	kbID, versionID := req.GetKnowledgeBaseId(), req.GetVersionId()
	if kbID == "" || versionID == 0 {
		return nil, stratumerrors.ToGRPCStatus(fmt.Errorf("%w: knowledge_base_id and version_id are required", stratumerrors.ErrInvalidArgument))
	}
	if s.indexManager == nil {
		return nil, status.Error(codes.Unimplemented, "this node holds no index, so it cannot rebuild a version")
	}

	// §F: one version, one read — see RaftNode.GetVersion.
	v, err := s.raftNode.GetVersion(ctx, kbID, versionID)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	if v.DataStatus == types.DataStatusFailedPermanent {
		return nil, status.Errorf(codes.FailedPrecondition,
			"version %d's data side is FAILED_PERMANENT: its data will never arrive, so its index cannot be rebuilt — abandon the version instead (ForceAbandonVersion)", versionID)
	}

	if err := s.raftNode.ProposeRetryVersion(ctx, kbID, versionID, types.FailureSideIndex); err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	// Register the request with the retention policy BEFORE triggering the build,
	// exactly as RebuildIndex does and for the same reason: a version someone had to
	// retry is normally outside the newest-N window — that is why a human was needed —
	// and the build is asynchronous, so a small one could finish (running the
	// post-build retention pass) before a later registration would have protected its
	// artifact.
	s.indexManager.RecordInterest(kbID, versionID)
	if err := s.indexManager.TriggerBuild(ctx, kbID, versionID); err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	return &pb.ForceRetryVersionResponse{Success: true, Side: pb.FailureSide(types.FailureSideIndex)}, nil
}

// ForceAbandonVersion implements AdminServiceServer: the other answer to a terminal
// verdict — the version leaves the chain (docs/参考/历史/Stratum_设计文档v13.md §10.1).
//
// It is DeleteVersion under SINGLE semantics plus one admission rule: the version
// must actually carry a FAILED_PERMANENT verdict. That rule is why this is its own
// RPC rather than documentation telling people to call DeleteVersion — "abandon" is
// an operation on a failure, and a name that also removes healthy versions invites
// the wrong call.
//
// SINGLE rather than SUBTREE because the operator named ONE version: a child, if
// there is one, is spliced onto its parent rather than removed with it.
//
// It is also the only cleanup path that reaches a STORAGE NODE at runtime for a terminal
// verdict. The verdict itself travels the Raft log, so every member learns it from its
// own apply — but a storage node does not participate in Raft, and its own sweep of
// terminal versions (ReclaimTerminalVersions) runs at start-up only. What does reach it
// is this flow's delete broadcast, because a version DELETE is broadcast to every
// candidate replica. So abandoning a dead version is what clears the bytes the verdict
// alone would have left on that node until its next restart — which is the practical
// reason "declare dead, then abandon" is the operator's path, and why nothing periodic
// was added on the verdict's behalf.
func (s *AdminServiceImpl) ForceAbandonVersion(ctx context.Context, req *pb.ForceAbandonVersionRequest) (*pb.ForceAbandonVersionResponse, error) {
	kbID, versionID := req.GetKnowledgeBaseId(), req.GetVersionId()
	if kbID == "" || versionID == 0 {
		return nil, stratumerrors.ToGRPCStatus(fmt.Errorf("%w: knowledge_base_id and version_id are required", stratumerrors.ErrInvalidArgument))
	}
	if s.deleteVersionCoord == nil {
		return nil, status.Error(codes.Unimplemented, "this node cannot run the delete-version cleanup, so it cannot abandon a version")
	}

	// §F: one version, one read — see RaftNode.GetVersion.
	v, err := s.raftNode.GetVersion(ctx, kbID, versionID)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	if v.IndexStatus != types.IndexStatusFailedPermanent &&
		v.DataStatus != types.DataStatusFailedPermanent {
		return nil, status.Errorf(codes.FailedPrecondition,
			"version %d carries no FAILED_PERMANENT verdict (index=%s, data=%s): a healthy version is DeleteVersion's business",
			versionID, v.IndexStatus, v.DataStatus)
	}

	deleted, err := markVersionDeletingThenCleanUp(ctx, s.raftNode, s.deleteVersionCoord, s.logger,
		kbID, versionID, types.VersionDeleteSingle)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	return &pb.ForceAbandonVersionResponse{Success: true, DeletedVersionIds: deleted}, nil
}

var _ pb.AdminServiceServer = (*AdminServiceImpl)(nil)
