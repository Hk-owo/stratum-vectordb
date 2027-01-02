package raft

import (
	"encoding/json"
	"fmt"

	"stratum/internal/storage"
	"stratum/internal/types"
)

// commandType identifies the kind of state-machine mutation a command
// encodes.
type commandType string

const (
	cmdDrainStorageNode             commandType = "DrainStorageNode"
	cmdGetStorageMaintenance        commandType = "GetStorageMaintenance"
	cmdActivateKBMigration          commandType = "ActivateKBMigration"
	cmdAckStorageCleanup            commandType = "AckStorageCleanup"
	cmdManageStorageNode            commandType = "ManageStorageNode"
	cmdGetKBMigrationTransfer       commandType = "GetKBMigrationTransfer"
	cmdRecordKBMigrationStage       commandType = "RecordKBMigrationStage"
	cmdRecordKBMigrationInstall     commandType = "RecordKBMigrationInstall"
	cmdRecordKBMigrationServe       commandType = "RecordKBMigrationServe"
	cmdConfirmStorageServiceRevoked commandType = "ConfirmStorageServiceRevoked"
	cmdRenewStorageService          commandType = "RenewStorageService"
	cmdBlockStorageService          commandType = "BlockStorageService"
	cmdResumeStorageService         commandType = "ResumeStorageService"
	cmdBeginKBMigration             commandType = "BeginKBMigration"
	cmdFenceKBMigration             commandType = "FenceKBMigration"
	cmdAckKBMigrationFence          commandType = "AckKBMigrationFence"
	cmdCancelKBMigration            commandType = "CancelKBMigration"
	cmdRegisterStorageNodes         commandType = "RegisterStorageNodes"
	cmdAssignKBPlacement            commandType = "AssignKBPlacement"
	cmdCreateKB                     commandType = "CreateKB"
	cmdUpdateKBMaxVersions          commandType = "UpdateKBMaxVersions"
	cmdMarkKBDeleting               commandType = "MarkKBDeleting"
	cmdMarkKBDeleteFailed           commandType = "MarkKBDeleteFailed"
	cmdRemoveKBMeta                 commandType = "RemoveKBMeta"
	cmdCreateVersion                commandType = "CreateVersion"
	cmdUpdateVersionSummary         commandType = "UpdateVersionSummary"
	cmdRollback                     commandType = "Rollback"
	cmdMarkVersionDeleting          commandType = "MarkVersionDeleting"
	cmdRemoveVersionMeta            commandType = "RemoveVersionMeta"

	// cmdMarkVersionFailedPermanent records the control layer's verdict that a
	// version's data write has spent its retry budget and will not be retried again.
	cmdMarkVersionFailedPermanent commandType = "MarkVersionFailedPermanent"

	// cmdMarkDataDurable records the DATA side as durable on the control layer's
	// own authority rather than a writer's report.
	cmdMarkDataDurable commandType = "MarkDataDurable"

	// cmdDiscardVersion is the CALLER's declaration that it is abandoning a
	// version whose write never landed — the counterpart of §7.12's re-send,
	// for a caller that no longer holds the changes
	// (docs/已实施/await-version-plan.md §7 Step 6). It is deliberately not a
	// DeleteVersion: discarding has nothing to reclaim, so the whole operation
	// is removing metadata that never came with data.
	cmdDiscardVersion commandType = "DiscardVersion"
)

// command is the JSON-encoded payload carried inside each kvraft log
// entry. JSON (rather than gob or protobuf) was chosen for this
// admittedly low-traffic, low-volume control-plane command stream purely
// for debuggability: log entries dumped during troubleshooting are
// human-readable without needing a decoder.
type command struct {
	Drain             *storage.DrainRequest            `json:"drain,omitempty"`
	Activation        *storage.MigrationActivation     `json:"activation,omitempty"`
	NodeChange        *storage.NodeChange              `json:"node_change,omitempty"`
	StageReceipt      *storage.MigrationStageReceipt   `json:"stage_receipt,omitempty"`
	InstallReceipt    *storage.MigrationInstallReceipt `json:"install_receipt,omitempty"`
	ServeReceipt      *storage.MigrationServeReceipt   `json:"serve_receipt,omitempty"`
	Service           *storage.ServiceRequest          `json:"service,omitempty"`
	Type              commandType                      `json:"type"`
	StorageNodes      *storage.NodeRegistration        `json:"storage_nodes,omitempty"`
	DirectoryRevision uint64                           `json:"directory_revision,omitempty"`
	Placement         *storage.Placement               `json:"placement,omitempty"`
	Migration         *storage.MigrationRequest        `json:"migration,omitempty"`
	OperationID       string                           `json:"operation_id,omitempty"`
	PlacementEpoch    uint64                           `json:"placement_epoch,omitempty"`

	// cmdCreateKB
	KB *types.KnowledgeBaseMeta `json:"kb,omitempty"`

	// cmdUpdateKBMaxVersions
	MaxVersions int `json:"max_versions,omitempty"`

	// cmdMarkKBDeleting / cmdMarkKBDeleteFailed / cmdRemoveKBMeta /
	// cmdCreateVersion / cmdRollback / cmdMarkVersionDeleting /
	// cmdRemoveVersionMeta
	KBID string `json:"kb_id,omitempty"`

	// cmdCreateVersion
	ParentVersionID int64 `json:"parent_version_id,omitempty"`
	// cmdCreateVersion: optional client idempotency key. Re-applying a command
	// with the same (KBID, ClientRequestID) returns the version the first
	// apply allocated instead of allocating another one
	// (docs/参考/历史/Stratum_设计文档v13.md §7.12).
	ClientRequestID string `json:"client_request_id,omitempty"`

	// cmdMarkVersionDeleting / cmdRemoveVersionMeta / cmdUpdateVersionSummary / cmdMarkDataDurable
	VersionID int64 `json:"version_id,omitempty"`

	// Used by storage node migration/service commands.
	NodeID int64 `json:"node_id,omitempty"`

	// cmdMarkVersionDeleting: which versions to remove relative to
	// VersionID (subtree / single-with-splice / ancestors). Zero value
	// (VersionDeleteSubtree) keeps the historical behavior.
	Mode types.VersionDeleteMode `json:"mode,omitempty"`

	// cmdUpdateVersionSummary
	DocIDSetHash string `json:"doc_id_set_hash,omitempty"`

	// cmdMarkVersionFailedPermanent: the cause chain an operator needs.
	FailureReason string `json:"failure_reason,omitempty"`
	FailureCount  int32  `json:"failure_count,omitempty"`

	// LegacyFailureSide decodes the removed "failure_side" field from pre-refactor
	// MarkVersionFailedPermanent Raft log entries (1 = index-side failure). New
	// proposals never populate it; replay ignores index-side entries so historical
	// logs cannot mark valid data DATA_FAILED_PERMANENT or trigger physical reclaim.
	LegacyFailureSide int32 `json:"failure_side,omitempty"`

	// cmdRollback
	TargetVersionID int64 `json:"target_version_id,omitempty"`
}

// legacyFailureSideIndex is the historical numeric value of FailureSideIndex in
// pre-refactor MarkVersionFailedPermanent Raft log entries.
const legacyFailureSideIndex int32 = 1

func encodeCommand(c command) ([]byte, error) {
	data, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("raft: encode command: %w", err)
	}
	return data, nil
}

func decodeCommand(data []byte) (command, error) {
	var c command
	if err := json.Unmarshal(data, &c); err != nil {
		return command{}, fmt.Errorf("raft: decode command: %w", err)
	}
	return c, nil
}

// Command constructors.
//
// Both the local RaftNodeImpl (which appends to this node's own Raft) and
// RemoteRaftNode (which forwards the command to whichever control node leads)
// build their proposals through these. Sharing them is what keeps the two
// paths from drifting into encoding different commands for one logical
// operation: such a drift would not fail a build, it would surface as a
// storage node reporting something subtly different from what a same-process
// node reports — and only under the split topology.

func newCreateKBCommand(kb types.KnowledgeBaseMeta) command {
	return command{Type: cmdCreateKB, KB: &kb}
}

func newUpdateKBMaxVersionsCommand(kbID string, maxVersions int) command {
	return command{Type: cmdUpdateKBMaxVersions, KBID: kbID, MaxVersions: maxVersions}
}

func newMarkKBDeletingCommand(kbID string) command {
	return command{Type: cmdMarkKBDeleting, KBID: kbID}
}

func newMarkKBDeleteFailedCommand(kbID string) command {
	return command{Type: cmdMarkKBDeleteFailed, KBID: kbID}
}

func newRemoveKBMetaCommand(kbID string) command {
	return command{Type: cmdRemoveKBMeta, KBID: kbID}
}

func newCreateVersionCommand(kbID string, parentVersionID int64, clientRequestID string) command {
	return command{
		Type:            cmdCreateVersion,
		KBID:            kbID,
		ParentVersionID: parentVersionID,
		ClientRequestID: clientRequestID,
	}
}

func newUpdateVersionSummaryCommand(versionID int64, docIDSetHash string) command {
	return command{Type: cmdUpdateVersionSummary, VersionID: versionID, DocIDSetHash: docIDSetHash}
}

func newRollbackCommand(kbID string, targetVersionID int64) command {
	return command{Type: cmdRollback, KBID: kbID, TargetVersionID: targetVersionID}
}

func newMarkVersionDeletingCommand(kbID string, versionID int64, mode types.VersionDeleteMode) command {
	return command{Type: cmdMarkVersionDeleting, KBID: kbID, VersionID: versionID, Mode: mode}
}

func newRemoveVersionMetaCommand(kbID string, versionID int64) command {
	return command{Type: cmdRemoveVersionMeta, KBID: kbID, VersionID: versionID}
}

func newDiscardVersionCommand(kbID string, versionID int64) command {
	return command{Type: cmdDiscardVersion, KBID: kbID, VersionID: versionID}
}

func newMarkVersionFailedPermanentCommand(kbID string, versionID int64, reason string, count int32) command {
	return command{
		Type:          cmdMarkVersionFailedPermanent,
		KBID:          kbID,
		VersionID:     versionID,
		FailureReason: reason,
		FailureCount:  count,
	}
}

// newMarkDataDurableCommand is the control layer's own data-side promotion:
// no KB ID, because the version ID is globally unique and the state machine
// looks the version up by it.
func newMarkDataDurableCommand(versionID int64) command {
	return command{Type: cmdMarkDataDurable, VersionID: versionID}
}
