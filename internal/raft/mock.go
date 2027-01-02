package raft

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	stratumerrors "stratum/internal/errors"
	"stratum/internal/storage"
	"stratum/internal/types"
	"stratum/internal/wal"
)

// MockRaftNode is a single-process, in-memory RaftNode for use in unit
// tests of modules that depend on RaftNode (WriteCoordinator,
// DeleteCoordinator, QueryService, etc.). It implements real single-node
// semantics — version ID monotonicity, parent-version validation, and the
// WAL.WriteVersionID-before-state-machine-write ordering — rather than
// being a thin recorder, because those semantics are exactly what
// downstream modules need to exercise in isolation before a real
// multi-node Raft implementation exists (Phase 3).
//
// It is not a substitute for the real kvserver-Raft-backed implementation's
// own tests, which additionally cover multi-node consensus, leader
// election, and network partition behavior (see T3-* / T4-* in
// docs/已实施/Stratum_测试顺序.md).
type MockRaftNode struct {
	mu        sync.Mutex
	directory storage.Directory

	wal wal.WAL // used by ProposeCreateVersion to enforce the WAL-before-state-machine ordering

	kbs           map[string]types.KnowledgeBaseMeta
	versions      map[int64]types.VersionMeta
	versionsByKB  map[string][]int64
	nextVersionID int64
	// versionsByRequest mirrors the real state machine's idempotency map so
	// the two implementations agree on retry semantics
	// (docs/参考/历史/Stratum_设计文档v13.md §7.12). Tests are short-lived, so unlike the
	// real state machine this map is not pruned on version/KB removal.
	versionsByRequest map[string]int64
}

// NewMockRaftNode constructs an empty MockRaftNode. w is the WAL instance
// ProposeCreateVersion uses to enforce the documented apply-phase ordering
// (WriteVersionID before allocating the version into the state machine);
// pass a *wal.MockWAL in tests, consistent with how the real
// RaftNodeImpl would be wired to the real WAL implementation.
func NewMockRaftNode(w wal.WAL) *MockRaftNode {
	return &MockRaftNode{
		directory:         storage.NewDirectory(),
		wal:               w,
		kbs:               make(map[string]types.KnowledgeBaseMeta),
		versions:          make(map[int64]types.VersionMeta),
		versionsByKB:      make(map[string][]int64),
		nextVersionID:     1,
		versionsByRequest: make(map[string]int64),
	}
}

// IsLeader implements RaftNode. It always answers true: the mock drives
// single-node stacks, where the node is its own leader, so §7.13.2's "only the
// leader accepts a write" rule must never change their behaviour.
//
// A test that needs the FOLLOWER path has nothing to drive it with here — the
// mock has no way to stop being the leader (the SetLeader hook was removed
// unused). Such a test needs the real node, or the hook back.
func (r *MockRaftNode) IsLeader() bool {
	return true
}

func (r *MockRaftNode) ProposeCreateKB(_ context.Context, kb types.KnowledgeBaseMeta) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.createKBLocked(kb, nil)
}

func (r *MockRaftNode) createKBLocked(kb types.KnowledgeBaseMeta, placement *storage.Placement) error {
	if kb.KBID == "" || kb.MaxVersions < 0 {
		return stratumerrors.ErrInvalidArgument
	}
	if _, deleted := r.directory.Tombstones[kb.KBID]; deleted {
		return stratumerrors.ErrKnowledgeBaseDeleted
	}
	if _, assigned := r.directory.Placements[kb.KBID]; assigned {
		return stratumerrors.ErrInvalidArgument
	}
	if kb.Status == 0 {
		kb.Status = types.KBStatusActive
	}
	if placement != nil && kb.Status != types.KBStatusActive {
		return stratumerrors.ErrInvalidArgument
	}
	if len(r.directory.Nodes) > 0 && kb.Status == types.KBStatusActive {
		p := r.directory.InitialPlacement(kb.KBID, "create/"+kb.KBID)
		if placement != nil {
			p = placement.Clone()
		}
		if err := r.directory.AssignNew(p); err != nil {
			return err
		}
	}
	r.kbs[kb.KBID] = kb
	return nil
}

func (r *MockRaftNode) ProposeUpdateKBMaxVersions(_ context.Context, kbID string, maxVersions int) ([]int64, int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if kbID == "" || maxVersions < 0 {
		return nil, 0, stratumerrors.ErrInvalidArgument
	}
	kb, ok := r.kbs[kbID]
	if !ok {
		return nil, 0, stratumerrors.ErrKnowledgeBaseNotFound
	}
	if kb.Status != types.KBStatusActive {
		return nil, 0, stratumerrors.ErrKnowledgeBaseDeleted
	}
	kb.MaxVersions = maxVersions
	r.kbs[kbID] = kb
	pruned := r.pruneExcessVersionsLocked(kbID)
	return pruned, r.countLiveVersionsLocked(kbID), nil
}

func (r *MockRaftNode) liveVersionsLocked(kbID string) []int64 {
	ids := r.versionsByKB[kbID]
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if v, ok := r.versions[id]; ok && !v.Deleting {
			out = append(out, id)
		}
	}
	return out
}

func (r *MockRaftNode) countLiveVersionsLocked(kbID string) int {
	count := 0
	for _, id := range r.versionsByKB[kbID] {
		if v, ok := r.versions[id]; ok && !v.Deleting {
			count++
		}
	}
	return count
}

func (r *MockRaftNode) pruneExcessVersionsLocked(kbID string) []int64 {
	kb, ok := r.kbs[kbID]
	if !ok || kb.Status != types.KBStatusActive || kb.MaxVersions <= 0 {
		return nil
	}
	if _, active := r.directory.ActiveMigration(kbID); active {
		return nil
	}
	live := r.liveVersionsLocked(kbID)
	excess := len(live) - kb.MaxVersions
	if excess <= 0 {
		return nil
	}
	var latestDurableID int64
	for i := len(live) - 1; i >= 0; i-- {
		if r.versions[live[i]].DataStatus == types.DataStatusDurable {
			latestDurableID = live[i]
			break
		}
	}
	pruned := make([]int64, 0, excess)
	for i := 0; i < excess; i++ {
		id := live[i]
		v := r.versions[id]
		if kb.ActiveVersionID == id || id == latestDurableID || deleteBlockedByPending(v) || r.hasPendingChildLocked(kbID, id) {
			break
		}
		pruned = append(pruned, id)
	}
	if len(pruned) == 0 {
		return nil
	}
	prunedSet := make(map[int64]struct{}, len(pruned))
	for _, id := range pruned {
		prunedSet[id] = struct{}{}
		v := r.versions[id]
		v.Deleting = true
		r.versions[id] = v
	}
	for _, id := range live[len(pruned):] {
		survivor := r.versions[id]
		if _, parentPruned := prunedSet[survivor.ParentVersionID]; parentPruned {
			survivor.ParentVersionID = 0
			r.versions[id] = survivor
		}
	}
	return pruned
}

func (r *MockRaftNode) hasPendingChildLocked(kbID string, parentID int64) bool {
	for _, id := range r.versionsByKB[kbID] {
		v, ok := r.versions[id]
		if !ok || v.Deleting {
			continue
		}
		if v.ParentVersionID == parentID && deleteBlockedByPending(v) {
			return true
		}
	}
	return false
}

func (r *MockRaftNode) ProposeMarkKBDeleting(_ context.Context, kbID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.migrationBlocksLocked(newMarkKBDeletingCommand(kbID)) {
		return stratumerrors.ErrMigrationInProgress
	}
	kb, ok := r.kbs[kbID]
	if !ok {
		return stratumerrors.ErrKnowledgeBaseNotFound
	}
	kb.Status = types.KBStatusDeleting
	r.directory.Delete(kbID)
	r.kbs[kbID] = kb
	return nil
}

func (r *MockRaftNode) ProposeMarkKBDeleteFailed(_ context.Context, kbID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.migrationBlocksLocked(newMarkKBDeleteFailedCommand(kbID)) {
		return stratumerrors.ErrMigrationInProgress
	}
	kb, ok := r.kbs[kbID]
	if !ok {
		return stratumerrors.ErrKnowledgeBaseNotFound
	}
	kb.Status = types.KBStatusDeleteFailed
	r.kbs[kbID] = kb
	return nil
}

// ProposeRemoveKBMeta removes kbID's metadata. Idempotent: if the metadata
// is already gone, returns nil rather than ErrKnowledgeBaseNotFound, per
// the documented contract that lets the delete flow's crash-recovery path
// safely re-execute this step any number of times.
func (r *MockRaftNode) ProposeRemoveKBMeta(_ context.Context, kbID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.migrationBlocksLocked(newRemoveKBMetaCommand(kbID)) {
		return stratumerrors.ErrMigrationInProgress
	}
	if _, exists := r.kbs[kbID]; exists {
		r.directory.Delete(kbID)
	}
	delete(r.kbs, kbID)
	for _, vID := range r.versionsByKB[kbID] {
		delete(r.versions, vID)
	}
	delete(r.versionsByKB, kbID)
	return nil
}

// ProposeCreateVersion allocates a new version for kbID with the given
// parent, enforcing: (1) WAL.WriteVersionID is called before the version
// is written into the in-memory state machine, mirroring the real apply-
// phase ordering documented for RaftNodeImpl; (2) the parent version must
// belong to the same knowledge base; (3) the parent version must not be
// PENDING; (4) forking (multiple children of one parent) is allowed.
func (r *MockRaftNode) ProposeCreateVersion(ctx context.Context, kbID string, parentVersionID int64, opts ...ProposeOption) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	kb, ok := r.kbs[kbID]
	if !ok {
		return 0, stratumerrors.ErrKnowledgeBaseNotFound
	}

	// Idempotent retry: the same client key returns the same version, checked
	// before the parent constraints for the same reason the real state machine
	// checks it there (the parent may legitimately have moved on).
	clientRequestID := resolveProposeOptions(opts).clientRequestID
	if clientRequestID != "" {
		if id, ok := r.versionsByRequest[requestKey(kbID, clientRequestID)]; ok {
			return id, nil
		}
	}

	if _, active := r.directory.ActiveMigration(kbID); active {
		return 0, stratumerrors.ErrMigrationInProgress
	}
	if kb.MaxVersions > 0 {
		if liveCount := r.countLiveVersionsLocked(kbID); liveCount > kb.MaxVersions {
			return 0, fmt.Errorf("kb %s has %d live versions exceeding max_versions %d (active_version=%d): %w",
				kbID, liveCount, kb.MaxVersions, kb.ActiveVersionID, stratumerrors.ErrVersionLimitExceeded)
		}
	}

	// parentVersionID == 0 is treated as "no parent" (initial version of a
	// freshly created knowledge base). Any other value must reference an
	// existing version satisfying the constraints below.
	if parentVersionID != 0 {
		parent, ok := r.versions[parentVersionID]
		if !ok {
			return 0, stratumerrors.ErrInvalidParentVersion
		}
		if parent.KBID != kbID {
			return 0, fmt.Errorf("parent version %d belongs to a different knowledge base: %w", parentVersionID, stratumerrors.ErrInvalidParentVersion)
		}
		if parent.DataStatus == types.DataStatusPending {
			return 0, fmt.Errorf("parent version %d has no durable data: %w", parentVersionID, stratumerrors.ErrParentNotDurable)
		}
		if parent.DataStatus != types.DataStatusDurable {
			// Same rule as the real state machine: the parent gate reads the DATA
			// side. The index is a read-side product built on demand, so requiring
			// it here would make the two implementations disagree.
			return 0, fmt.Errorf("parent version %d has no durable data (data_status=%s): %w",
				parentVersionID, parent.DataStatus.String(), stratumerrors.ErrInvalidParentVersion)
		}
		if parent.Deleting {
			return 0, fmt.Errorf("parent version %d is being deleted: %w", parentVersionID, stratumerrors.ErrInvalidParentVersion)
		}
		// Strictly linear version chain: at most one child per parent (see
		// stateMachine.applyCreateVersion for the rationale).
		for _, id := range r.versionsByKB[kbID] {
			if v, ok := r.versions[id]; ok && v.ParentVersionID == parentVersionID {
				return 0, fmt.Errorf("parent version %d already has child version %d: %w", parentVersionID, id, stratumerrors.ErrInvalidParentVersion)
			}
		}
	}

	versionID := r.nextVersionID

	// Critical ordering: WAL.WriteVersionID must succeed before the
	// version is allocated into the state machine. This is what
	// eliminates orphan versions on crash recovery — see the WAL package
	// doc comment and docs/参考/历史/Stratum_设计文档v10.md "关键时序约束".
	if r.wal != nil {
		if err := r.wal.WriteVersionID(ctx, kbID, versionID); err != nil {
			return 0, fmt.Errorf("raft: WAL.WriteVersionID failed during apply: %w", err)
		}
	}

	r.nextVersionID++
	r.versions[versionID] = types.VersionMeta{
		VersionID:       versionID,
		ParentVersionID: parentVersionID,
		KBID:            kbID,
		CreatedAt:       time.Now().Unix(),
		DataStatus:      types.DataStatusPending,
	}
	r.versionsByKB[kbID] = append(r.versionsByKB[kbID], versionID)
	if clientRequestID != "" {
		r.versionsByRequest[requestKey(kbID, clientRequestID)] = versionID
	}

	return versionID, nil
}

// ProposeMarkVersionFailedPermanent mirrors the real state machine's terminal
// DATA_FAILED_PERMANENT verdict.
func (r *MockRaftNode) ProposeMarkVersionFailedPermanent(_ context.Context, kbID string, versionID int64, reason string, count int32) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.versions[versionID]
	if !ok || v.KBID != kbID {
		return stratumerrors.ErrVersionNotFound
	}
	if m, active := r.directory.ActiveMigration(kbID); active && m.BlocksDataWrites() && v.DataStatus != types.DataStatusFailedPermanent {
		return stratumerrors.ErrMigrationInProgress
	}
	if v.DataStatus == types.DataStatusDurable {
		return stratumerrors.ErrVersionDataSettled
	}
	v.DataStatus = types.DataStatusFailedPermanent
	v.FailureReason = reason
	v.FailureCount = count
	r.versions[versionID] = v
	r.pruneExcessVersionsLocked(kbID)
	return nil
}

// ProposeMarkVersionDataDurable mirrors the state machine's data-side promotion:
// only a PENDING side moves, so a reconcile snapshot cannot undo a verdict
// (docs/参考/历史/Stratum_设计文档v13.md §10.1b).
func (r *MockRaftNode) ProposeMarkVersionDataDurable(_ context.Context, versionID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.versions[versionID]
	if !ok {
		return stratumerrors.ErrVersionNotFound
	}
	if v.DataStatus == types.DataStatusPending {
		v.DataStatus = types.DataStatusDurable
		r.versions[versionID] = v
		r.pruneExcessVersionsLocked(v.KBID)
	}
	return nil
}

// ProposeUpdateVersionSummary records the version's document-ID set hash.
func (r *MockRaftNode) ProposeUpdateVersionSummary(_ context.Context, versionID int64, docIDSetHash string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.versions[versionID]
	if !ok {
		return stratumerrors.ErrVersionNotFound
	}
	if m, active := r.directory.ActiveMigration(v.KBID); active && m.BlocksDataWrites() && v.DocIDSetHash != docIDSetHash {
		return stratumerrors.ErrKBWritePaused
	}
	v.DocIDSetHash = docIDSetHash
	r.versions[versionID] = v
	r.pruneExcessVersionsLocked(v.KBID)
	return nil
}

// ProposeRollback switches kbID's active version to targetVersionID.
// Callers are expected to have already validated targetVersionID is READY
// via GetKB/ListVersions, per the documented RollbackVersion logical flow
// (RaftNode.GetKB -> RaftNode.ProposeRollback); this method itself only
// enforces that the target version exists and belongs to kbID.
func (r *MockRaftNode) ProposeRollback(_ context.Context, kbID string, targetVersionID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.migrationBlocksLocked(newRollbackCommand(kbID, targetVersionID)) {
		return stratumerrors.ErrMigrationInProgress
	}
	kb, ok := r.kbs[kbID]
	if !ok {
		return stratumerrors.ErrKnowledgeBaseNotFound
	}
	v, ok := r.versions[targetVersionID]
	if !ok || v.KBID != kbID {
		return stratumerrors.ErrVersionNotFound
	}
	if v.Deleting {
		return stratumerrors.ErrVersionDeleting
	}
	kb.ActiveVersionID = targetVersionID
	r.kbs[kbID] = kb
	r.pruneExcessVersionsLocked(kbID)
	return nil
}

// ProposeMarkVersionDeleting implements RaftNode, mirroring the real state
// machine's constraint checks and per-mode version-set selection: the
// selected versions must exist and belong to kbID, and none of them may be
// the active version or still PENDING. Idempotent for an already-Deleting
// set. Returns the IDs actually marked.
func (r *MockRaftNode) ProposeMarkVersionDeleting(_ context.Context, kbID string, versionID int64, mode types.VersionDeleteMode) ([]int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.migrationBlocksLocked(newMarkVersionDeletingCommand(kbID, versionID, mode)) {
		return nil, stratumerrors.ErrMigrationInProgress
	}
	if _, ok := r.kbs[kbID]; !ok {
		return nil, stratumerrors.ErrKnowledgeBaseNotFound
	}
	root, ok := r.versions[versionID]
	if !ok {
		return nil, stratumerrors.ErrVersionNotFound
	}
	if root.KBID != kbID {
		return nil, stratumerrors.ErrVersionNotFound
	}
	targets, err := r.mockVersionDeleteTargets(kbID, versionID, mode)
	if err != nil {
		return nil, err
	}
	for _, id := range targets {
		if r.kbs[kbID].ActiveVersionID == id {
			return nil, stratumerrors.ErrVersionIsActive
		}
		// Same rule as the real state machine's admission check — read through
		// deleteBlockedByPending rather than re-deriving it here, so the mock cannot
		// accept (or refuse) a set the real apply would treat differently: a
		// data-side terminal verdict is not "still writing" on either side.
		if deleteBlockedByPending(r.versions[id]) {
			return nil, stratumerrors.ErrVersionPending
		}
	}
	// Mirror validateSurvivorsNotPending: a survivor whose parent is about
	// to be removed must not still be PENDING, or its storage writes would
	// rebuild an incomplete doc set from a dropped parent VersionDocList.
	removedSet := make(map[int64]bool, len(targets))
	for _, id := range targets {
		removedSet[id] = true
	}
	for _, id := range r.versionsByKB[kbID] {
		if removedSet[id] {
			continue
		}
		v := r.versions[id]
		if removedSet[v.ParentVersionID] && deleteBlockedByPending(v) {
			return nil, stratumerrors.ErrVersionPending
		}
	}
	switch mode {
	case types.VersionDeleteSingle:
		r.mockReparentChildren(kbID, versionID, r.mockSpliceParent(kbID, root.ParentVersionID))
	case types.VersionDeleteAncestors:
		if root.ParentVersionID != 0 {
			root.ParentVersionID = 0
			r.versions[versionID] = root
		}
	}
	for _, id := range targets {
		v := r.versions[id]
		v.Deleting = true
		r.versions[id] = v
	}
	return targets, nil
}

// mockVersionDeleteTargets mirrors the state machine's versionDeleteTargets.
func (r *MockRaftNode) mockVersionDeleteTargets(kbID string, versionID int64, mode types.VersionDeleteMode) ([]int64, error) {
	switch mode {
	case types.VersionDeleteSubtree:
		return r.mockVersionSubtree(kbID, versionID), nil
	case types.VersionDeleteSingle:
		return []int64{versionID}, nil
	case types.VersionDeleteAncestors:
		ancestors := r.mockVersionAncestors(kbID, versionID)
		if len(ancestors) == 0 {
			return nil, nil
		}
		keep := make(map[int64]bool)
		for _, id := range r.mockVersionSubtree(kbID, versionID) {
			keep[id] = true
		}
		seen := make(map[int64]bool)
		var out []int64
		for _, ancestor := range ancestors {
			for _, id := range r.mockVersionSubtree(kbID, ancestor) {
				if keep[id] || seen[id] {
					continue
				}
				seen[id] = true
				out = append(out, id)
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown version delete mode %d: %w", mode, stratumerrors.ErrInvalidArgument)
	}
}

// mockVersionAncestors mirrors the state machine's collectVersionAncestors.
func (r *MockRaftNode) mockVersionAncestors(kbID string, versionID int64) []int64 {
	var out []int64
	seen := map[int64]bool{versionID: true}
	cur := versionID
	for {
		v, ok := r.versions[cur]
		if !ok {
			return out
		}
		parentID := v.ParentVersionID
		if parentID == 0 || seen[parentID] {
			return out
		}
		parent, ok := r.versions[parentID]
		if !ok || parent.KBID != kbID {
			return out
		}
		seen[parentID] = true
		out = append(out, parentID)
		cur = parentID
	}
}

// mockReparentChildren mirrors the state machine's reparentChildren.
func (r *MockRaftNode) mockReparentChildren(kbID string, fromVersionID, newParentVersionID int64) {
	for _, id := range r.versionsByKB[kbID] {
		if id == fromVersionID {
			continue
		}
		v, ok := r.versions[id]
		if !ok || v.ParentVersionID != fromVersionID {
			continue
		}
		v.ParentVersionID = newParentVersionID
		r.versions[id] = v
	}
}

// mockSpliceParent mirrors the state machine's spliceParent.
func (r *MockRaftNode) mockSpliceParent(kbID string, parentVersionID int64) int64 {
	if parentVersionID == 0 {
		return 0
	}
	parent, ok := r.versions[parentVersionID]
	if !ok || parent.KBID != kbID || parent.Deleting {
		return 0
	}
	return parentVersionID
}

// ProposeRemoveVersionMeta implements RaftNode: removes a single version's
// metadata. Idempotent — an already-absent version succeeds, mirroring the
// real apply path so the delete flow's crash-recovery re-execution is safe.
func (r *MockRaftNode) ProposeRemoveVersionMeta(_ context.Context, kbID string, versionID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.migrationBlocksLocked(newRemoveVersionMetaCommand(kbID, versionID)) {
		return stratumerrors.ErrMigrationInProgress
	}
	v, ok := r.versions[versionID]
	if !ok {
		return nil
	}
	if v.KBID != kbID {
		return stratumerrors.ErrVersionNotFound
	}
	delete(r.versions, versionID)
	list := r.versionsByKB[kbID]
	for i, id := range list {
		if id == versionID {
			r.versionsByKB[kbID] = append(list[:i], list[i+1:]...)
			break
		}
	}
	return nil
}

// VersionLiveness mirrors the real node's answer: the versions in the range that are
// still alive, plus the allocation counter — both from one lock hold, since the two must
// agree (see RaftNodeImpl.VersionLiveness).
func (r *MockRaftNode) VersionLiveness(_ context.Context, kbID string, fromExclusive, toInclusive *int64) ([]int64, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.kbs[kbID]; !ok {
		return nil, 0, stratumerrors.ErrKnowledgeBaseNotFound
	}
	ids := r.versionsByKB[kbID]
	alive := make([]int64, 0, len(ids))
	for _, id := range ids {
		if fromExclusive != nil && id <= *fromExclusive {
			continue
		}
		if toInclusive != nil && id > *toInclusive {
			break
		}
		alive = append(alive, id)
	}
	return alive, r.nextVersionID - 1, nil
}

// ProposeDiscardVersion implements RaftNode.
//
// The mock mirrors the state machine's compare-and-set so service-level tests
// exercise the same admission rule (docs/已实施/await-version-plan.md §5 contract 7):
// only a PENDING, non-active, childless version can be discarded. Unlike the
// mock's other removals it ALSO prunes versionsByRequest — that pruning is part
// of what discarding means (a re-send under the same key must allocate a new
// version, §7 Step 6), so a test that leaves it out would be testing a
// different operation.
func (r *MockRaftNode) ProposeDiscardVersion(_ context.Context, kbID string, versionID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.migrationBlocksLocked(newDiscardVersionCommand(kbID, versionID)) {
		return stratumerrors.ErrMigrationInProgress
	}
	kb, ok := r.kbs[kbID]
	if !ok {
		return stratumerrors.ErrKnowledgeBaseNotFound
	}
	v, ok := r.versions[versionID]
	if !ok || v.KBID != kbID {
		return stratumerrors.ErrVersionNotFound
	}
	if kb.ActiveVersionID == versionID {
		return stratumerrors.ErrVersionIsActive
	}
	if v.DataStatus != types.DataStatusPending || v.Deleting {
		return stratumerrors.ErrVersionNotPending
	}
	for _, id := range r.versionsByKB[kbID] {
		if child, ok := r.versions[id]; ok && child.ParentVersionID == versionID {
			return stratumerrors.ErrInvalidParentVersion
		}
	}
	delete(r.versions, versionID)
	list := r.versionsByKB[kbID]
	for i, id := range list {
		if id == versionID {
			r.versionsByKB[kbID] = append(list[:i], list[i+1:]...)
			break
		}
	}
	for key, id := range r.versionsByRequest {
		if id == versionID {
			delete(r.versionsByRequest, key)
		}
	}
	r.pruneExcessVersionsLocked(kbID)
	return nil
}

// mockVersionSubtree returns rootID plus every descendant of rootID within
// kbID (following ParentVersionID edges), mirroring the state machine's
// collectVersionSubtree.
func (r *MockRaftNode) mockVersionSubtree(kbID string, rootID int64) []int64 {
	visited := make(map[int64]bool)
	queue := []int64{rootID}
	var out []int64
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if visited[id] {
			continue
		}
		visited[id] = true
		out = append(out, id)
		for _, candidate := range r.versionsByKB[kbID] {
			if candidate == id {
				continue
			}
			child, ok := r.versions[candidate]
			if ok && child.ParentVersionID == id && !visited[candidate] {
				queue = append(queue, candidate)
			}
		}
	}
	return out
}

func (r *MockRaftNode) GetKB(_ context.Context, kbID string) (types.KnowledgeBaseMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kb, ok := r.kbs[kbID]
	if !ok {
		return types.KnowledgeBaseMeta{}, stratumerrors.ErrKnowledgeBaseNotFound
	}
	return kb, nil
}

// ListVersionsInRange mirrors the real node's narrowing (see the RaftNode interface).
func (r *MockRaftNode) ListVersionsInRange(_ context.Context, kbID string, fromExclusive, toInclusive *int64) ([]types.VersionMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]types.VersionMeta, 0)
	for _, id := range r.versionsByKB[kbID] {
		v, ok := r.versions[id]
		if !ok {
			continue
		}
		if fromExclusive != nil && v.VersionID <= *fromExclusive {
			continue
		}
		if toInclusive != nil && v.VersionID > *toInclusive {
			continue
		}
		out = append(out, v)
	}
	return out, nil
}

func (r *MockRaftNode) ListVersions(_ context.Context, kbID string) ([]types.VersionMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.kbs[kbID]; !ok {
		return nil, stratumerrors.ErrKnowledgeBaseNotFound
	}
	ids := r.versionsByKB[kbID]
	out := make([]types.VersionMeta, 0, len(ids))
	for _, id := range ids {
		out = append(out, r.versions[id])
	}
	return out, nil
}

// ListKnowledgeBases returns metadata for every knowledge base in the
// mock. Order is not specified (map iteration).
func (r *MockRaftNode) ListKnowledgeBases(_ context.Context) ([]types.KnowledgeBaseMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]types.KnowledgeBaseMeta, 0, len(r.kbs))
	for _, kb := range r.kbs {
		out = append(out, kb)
	}
	// 与 RaftNodeImpl 保持一致：按 KBID 字典序排序。
	sort.Slice(out, func(i, j int) bool { return out[i].KBID < out[j].KBID })
	return out, nil
}

// GetClusterStatus reports a trivial always-healthy single-node status,
// since MockRaftNode does not model multi-node consensus.
func (r *MockRaftNode) GetClusterStatus(_ context.Context) (types.ClusterStatus, error) {
	return types.ClusterStatus{HasLeader: true, MemberCount: 1, LeaderID: 1}, nil
}

// VersionByID is a test convenience helper (not part of the RaftNode
// interface) for tests that want to inspect a single version's metadata
// directly rather than scanning ListVersions. It is exported because tests in
// other packages use it; the interface method is GetVersion below, and the two
// cannot share a name.
func (r *MockRaftNode) VersionByID(versionID int64) (types.VersionMeta, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.versions[versionID]
	return v, ok
}

// GetVersion implements RaftNode.
func (r *MockRaftNode) GetVersion(_ context.Context, kbID string, versionID int64) (types.VersionMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.kbs[kbID]; !ok {
		return types.VersionMeta{}, stratumerrors.ErrKnowledgeBaseNotFound
	}
	v, ok := r.versions[versionID]
	if !ok || v.KBID != kbID {
		return types.VersionMeta{}, stratumerrors.ErrVersionNotFound
	}
	return v, nil
}

// LastVersionID mirrors the real node's O(1) answer (same slice discipline).
func (r *MockRaftNode) LastVersionID(_ context.Context, kbID string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.kbs[kbID]; !ok {
		return 0, stratumerrors.ErrKnowledgeBaseNotFound
	}
	ids := r.versionsByKB[kbID]
	if len(ids) == 0 {
		return 0, nil
	}
	return ids[len(ids)-1], nil
}

// Reset clears all stored state. Convenience for tests; not part of the
// RaftNode interface.
func (r *MockRaftNode) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.kbs = make(map[string]types.KnowledgeBaseMeta)
	r.versions = make(map[int64]types.VersionMeta)
	r.versionsByKB = make(map[string][]int64)
	r.nextVersionID = 1
	r.directory = storage.NewDirectory()
	r.versionsByRequest = make(map[string]int64)
}

var (
	_ ClusterReader = (*MockRaftNode)(nil)
	_ MetaReader    = (*MockRaftNode)(nil)
	_ KBWriter      = (*MockRaftNode)(nil)
	_ VersionWriter = (*MockRaftNode)(nil)
	_ RaftNode      = (*MockRaftNode)(nil)
)
