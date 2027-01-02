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

	// gcRunner executes on-demand tri-color GC cycles via AdminService.TriggerGC.
	// Optional: nil on control-only nodes without local storage GC.
	gcRunner GCTriggerRunner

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

// GCTriggerRunner is the narrow tri-color GC surface invoked by
// AdminService.TriggerGC. *coordinator.ChunkGarbageCollectorImpl satisfies it.
type GCTriggerRunner interface {
	RunCycle(ctx context.Context, kbID string) (coordinator.CycleStats, error)
	Sweep(ctx context.Context) error
}

// WithGCTriggerRunner wires the on-demand tri-color GC runner into AdminService.
func WithGCTriggerRunner(r GCTriggerRunner) AdminOption {
	return func(s *AdminServiceImpl) { s.gcRunner = r }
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

	var deletingVersions []*pb.StuckVersion
	var pendingVersions []types.VersionMeta
	var failedPermanent []*pb.FailedVersion
	var deleteFailed []string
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
						UpdatedAt: v.CreatedAt,
					})
					continue
				}
				if v.DataStatus == types.DataStatusPending {
					pendingVersions = append(pendingVersions, v)
				}
			}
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
		DeleteFailedKbs:         deleteFailed,
		DeletingVersions:        deletingVersions,
		WalAlerts:               walAlerts,
		ResourceUsage:           resourceUsage,
		DataMissingVersions:     dataMissing,
		FailedPermanentVersions: failedPermanent,
		GcBlockedVersions:       s.gcBlockedVersions(),
		Reclaim: &pb.ReclaimDiagnostics{
			JudgementAvailable: reclaimJudgeable,
			Blocked:            reclaimBlocked,
		},
		NodeState:          s.nodeStatePayload(),
		VersionStates:      s.versionStatePayload(),
		IndexBuildFailures: s.indexBuildFailuresPayload(),
	}, nil
}

func (s *AdminServiceImpl) indexBuildFailuresPayload() []*pb.IndexBuildFailure {
	if s.indexManager == nil {
		return nil
	}
	snaps := s.indexManager.FailedBuilds()
	if len(snaps) == 0 {
		return nil
	}
	out := make([]*pb.IndexBuildFailure, 0, len(snaps))
	for _, f := range snaps {
		out = append(out, &pb.IndexBuildFailure{
			KbId:           f.KBID,
			VersionId:      f.VersionID,
			FailureCount:   f.FailureCount,
			LastError:      f.LastError,
			RetryAfterUnix: f.RetryAfter.Unix(),
			Deterministic:  f.Deterministic,
			NodeId:         s.nodeID,
		})
	}
	return out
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

// TriggerGC implements AdminService.TriggerGC: runs a synchronous tri-color GC
// cycle on the named knowledge base, or sweeps all knowledge bases when
// knowledge_base_id is empty.
func (s *AdminServiceImpl) TriggerGC(ctx context.Context, req *pb.TriggerGCRequest) (*pb.TriggerGCResponse, error) {
	if s.gcRunner == nil {
		return nil, status.Error(codes.Unimplemented, "admin: TriggerGC is not available on this node")
	}
	kbID := req.GetKnowledgeBaseId()
	if kbID == "" {
		if err := s.gcRunner.Sweep(ctx); err != nil {
			return nil, stratumerrors.ToGRPCStatus(err)
		}
		return &pb.TriggerGCResponse{}, nil
	}
	st, err := s.gcRunner.RunCycle(ctx, kbID)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	return &pb.TriggerGCResponse{
		Epoch:                 st.Epoch,
		LiveVersions:          int32(st.LiveVersions),
		MarkedDocs:            int32(st.MarkedDocs),
		MarkedChunks:          int32(st.MarkedChunks),
		ReclaimedChunks:       int32(st.ReclaimedChunks),
		ResurrectedChunks:     int32(st.ResurrectedChunks),
		ReclaimedDerivedFiles: int32(st.ReclaimedDerivedFiles),
		ReclaimedDocRecords:   int32(st.ReclaimedDocRecords),
		MarkDurationUs:        st.MarkDuration.Microseconds(),
		QuiesceDurationUs:     st.QuiesceDuration.Microseconds(),
		SweepDurationUs:       st.SweepDuration.Microseconds(),
	}, nil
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
			KbId:      v.KBID,
			VersionId: v.VersionID,
			UpdatedAt: v.CreatedAt,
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
	v, err := s.raftNode.GetVersion(ctx, kbID, versionID)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	if v.DataStatus != types.DataStatusDurable {
		return nil, status.Errorf(codes.FailedPrecondition,
			"version %d has no durable data yet (data_status=%s)", versionID, v.DataStatus)
	}

	// Clear any local build circuit breaker and shield from retention before
	// scheduling the async build.
	s.indexManager.ClearBuildFailure(kbID, versionID)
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
	v, err := s.raftNode.GetVersion(ctx, kbID, versionID)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}
	if v.DataStatus != types.DataStatusDurable {
		return nil, status.Errorf(codes.FailedPrecondition,
			"version %d has no durable data yet (data_status=%s)", versionID, v.DataStatus)
	}

	s.indexManager.ClearBuildFailure(kbID, versionID)
	s.indexManager.RecordInterest(kbID, versionID)

	if err := s.indexManager.TriggerBuild(ctx, kbID, versionID); err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	return &pb.WarmupVersionResponse{Success: true}, nil
}

// failedVersionsOf collects versions whose data was declared
// DATA_FAILED_PERMANENT and are not already being deleted.
func failedVersionsOf(versions []types.VersionMeta) []*pb.FailedVersion {
	var out []*pb.FailedVersion
	for _, v := range versions {
		if v.Deleting || v.DataStatus != types.DataStatusFailedPermanent {
			continue
		}
		out = append(out, &pb.FailedVersion{
			KbId:         v.KBID,
			VersionId:    v.VersionID,
			Reason:       v.FailureReason,
			FailureCount: v.FailureCount,
		})
	}
	return out
}

// ListFailedVersions implements AdminServiceServer.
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
			continue
		}
		out = append(out, failedVersionsOf(versions)...)
	}
	return &pb.ListFailedVersionsResponse{Versions: out}, nil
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
	if v.DataStatus != types.DataStatusFailedPermanent {
		return nil, status.Errorf(codes.FailedPrecondition,
			"version %d carries no DATA_FAILED_PERMANENT verdict (data=%s): a healthy version is DeleteVersion's business",
			versionID, v.DataStatus)
	}

	deleted, err := markVersionDeletingThenCleanUp(ctx, s.raftNode, s.deleteVersionCoord, s.logger,
		kbID, versionID, types.VersionDeleteSingle)
	if err != nil {
		return nil, stratumerrors.ToGRPCStatus(err)
	}

	return &pb.ForceAbandonVersionResponse{Success: true, DeletedVersionIds: deleted}, nil
}

var _ pb.AdminServiceServer = (*AdminServiceImpl)(nil)
