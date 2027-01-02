// Package errors defines Stratum's named business error sentinels and the
// mapping from those errors to gRPC status codes.
//
// Internal modules (DocStore, ChunkStore, Coordinator, etc.) only ever
// return these named errors (or errors wrapping them via fmt.Errorf with
// %w). They never construct gRPC status errors directly — that conversion
// happens exactly once, at the outermost layer of each gRPC method, via
// ToGRPCStatus.
package errors

import (
	"errors"
	"fmt"
	"strconv"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Named business errors. New error types are added here first; a single
// line is then added to grpcCodeMap to route them to the correct gRPC
// status code, and one to sentinelNames so the identity survives a process
// boundary.
var (
	ErrStorageServicePaused  = errors.New("storage service authorization is absent or expired")
	ErrMigrationInProgress   = errors.New("knowledge base migration is in progress")
	ErrMigrationConflict     = errors.New("migration operation or phase conflicts")
	ErrMigrationNotFound     = errors.New("migration operation not found")
	ErrMigrationBusy         = errors.New("migration is waiting for pending versions to settle")
	ErrKBWritePaused         = errors.New("knowledge base storage writes are fenced")
	ErrNotKBReplica          = errors.New("node is not a replica of this knowledge base")
	ErrPlacementUnknown      = errors.New("knowledge base placement is unknown")
	ErrPlacementStale        = errors.New("storage directory revision is stale")
	ErrPlacementChangeUnsafe = errors.New("existing placement membership changes require a migration")
	ErrVersionNotFound       = errors.New("version not found")
	ErrVersionPending        = errors.New("version is pending")   // storage-layer write for the version still in progress; not queryable
	ErrVersionFailed         = errors.New("version index failed") // index build failed; not queryable
	// ErrVersionDataFailed is the DATA side's terminal verdict reaching a READER
	// (docs/参考/历史/Stratum_设计文档v13.md §10.1b): the version's data will never arrive, so
	// nothing will ever make it queryable.
	//
	// Deliberately not ErrVersionPending, which every reader retries: a version
	// settled on the data side stays PENDING on the index side by construction
	// (the two halves settle independently), so a reader that only looked at
	// IndexStatus would answer "still writing, ask again" for a write that was
	// declared lost — and a retryable answer to an unrecoverable state is how a
	// caller polls until its deadline without learning anything. The move is a NEW
	// write under a NEW key; AwaitVersion reports the same state as
	// DATA_FAILED_PERMANENT.
	ErrVersionDataFailed = errors.New("version data will never arrive")
	// ErrVersionDataSettled is the control layer refusing to declare a version's
	// DATA side permanently failed after that side already reached DURABLE.
	//
	// The two claims contradict each other, and the durable one wins: the data is
	// on a quorum, so a later failure report describes a transient the system has
	// since resolved — typically a push that timed out while a lagging replica was
	// already catching up. Letting it through marks a perfectly good version
	// terminal, and every replica's apply then reclaims data a child version
	// already depends on (docs/未实施/known-gaps.md §K).
	//
	// NOT a retryable answer for the reporter: retrying the same report reaches the
	// same state machine and the same verdict. Callers treat it as "already
	// settled" and stop.
	ErrVersionDataSettled = errors.New("version data is already durable")
	ErrVersionDeleting    = errors.New("version is being deleted")
	ErrVersionIsActive    = errors.New("version is the active version")
	// ErrVersionLimitExceeded rejects a CreateVersion when the KB already has
	// more live (non-Deleting) versions than its configured MaxVersions (for
	// example after lowering MaxVersions or when ActiveVersionID blocks automatic
	// pruning of older versions).
	ErrVersionLimitExceeded  = errors.New("knowledge base version limit exceeded")
	ErrKnowledgeBaseNotFound = errors.New("knowledge base not found")
	ErrKnowledgeBaseDeleted  = errors.New("knowledge base is deleted")
	ErrIndexNotReady         = errors.New("index not ready")
	// ErrIndexMaintenance is this node deliberately taking a version's index out
	// of service: §8.6(d)'s rolling cleanup reopens a sealed artifact, which
	// leaves it in BUILDING until it is resealed. It is deliberately SEPARATE
	// from ErrIndexNotReady — "we took it down on purpose" and "it has not been
	// built yet" share a gRPC code (neither is fixable by retrying THIS node)
	// but are different root causes, and whoever reads a log wants to know which.
	ErrIndexMaintenance = errors.New("index under maintenance")
	ErrInvalidArgument  = errors.New("invalid argument")
	// ErrEmptyChanges rejects a CreateVersion whose changes list is empty. A
	// version's document set is INHERITED from its parent, so an empty changes
	// list does not mean "the empty set" — it means "the same set as my parent",
	// and only at the ROOT of a chain is there no parent to inherit from. The
	// control layer therefore refuses the write rather than creating a version
	// whose document set it cannot state (docs/已实施/cursor-persistence-plan.md §5).
	ErrEmptyChanges         = errors.New("empty changes")
	ErrIndexLoadTimeout     = errors.New("index load timeout")
	ErrInvalidParentVersion = errors.New("invalid parent version")
	// ErrParentNotDurable is a CreateVersion naming a parent whose DATA side is
	// still PENDING. Unlike ErrInvalidParentVersion it is not a statement about the
	// request: the parent exists, belongs to this knowledge base, and has no child
	// yet — the data simply has not been announced durable at this instant.
	//
	// That instant is real and getting wider: a replica that caught up builds the
	// parent's INDEX before the writer's digest round trip finishes, and callers
	// wait on index readiness. So the answer is "not yet, retry", never "your request
	// is invalid" — the latter made a transient state a permanent client error and
	// stalled write chains at 11–19 batches on the 3+3 cluster (docs/未实施/known-gaps.md §K).
	// The code is FailedPrecondition; grpcCodeMap says why it is not Unavailable.
	//
	// It deliberately does NOT spend the failure budget: the write was never
	// attempted (the propose never landed), so there is nothing to retry on the
	// storage side.
	ErrParentNotDurable = errors.New("parent version's data is not durable yet")
	// ErrControlCircuitOpen is the station not sending a call because every control node
	// it could ask is circuit-broken. Nothing is wrong with the leadership: naming this
	// no_leader_yet sent operators looking for an election that never happened
	// (measured: attempts=0 with one leader throughout). Worth retrying, because a
	// breaker reopens on its own after its cooldown.
	ErrControlCircuitOpen = errors.New("the control layer is circuit-broken at this station")
	// ErrVersionNotPending rejects a DiscardVersion for a version that is not
	// (or no longer) PENDING. Discarding is for a write that never landed; a
	// version whose data side has already settled is DeleteVersion's business
	// (docs/已实施/await-version-plan.md §5 contract 7, §7 Step 6).
	ErrVersionNotPending = errors.New("version is not pending")
	// ErrVersionNotFailedPermanent rejects a ForceRetryVersion (or
	// ForceAbandonVersion) for a side that is not FAILED_PERMANENT. Retrying is an
	// operator's answer to a terminal verdict (docs/参考/历史/Stratum_设计文档v13.md §10.1): a side
	// that is merely FAILED is already retried by the ordinary paths, and one that
	// is PENDING or READY has nothing to retry at all. Refusing loudly is the point
	// — silently "succeeding" at retrying a healthy version would tell an operator
	// the state changed when it did not.
	ErrVersionNotFailedPermanent = errors.New("version is not failed permanently")
	// ErrKBStorageDegraded refuses a WRITE to a knowledge base whose live
	// replicas are below quorum (docs/已实施/storage-degradation-signal-plan.md §4.1).
	//
	// It is deliberately Unavailable — retryable — and not a terminal
	// FailedPrecondition: the judgement behind it is soft state (a periodic
	// aggregate over node reports), so it can be stale in the optimistic
	// direction too, and the caller has to be able to come back and get the
	// authoritative verdict. A refusal that a caller cannot act on is worse than
	// the retry it saves.
	//
	// Reads are NOT refused by it. Below quorum a replica that still has the data
	// can still serve, and this design keeps that trade-off (§2, non-goals).
	ErrKBStorageDegraded = errors.New("knowledge base storage degraded")
	// ErrNoLeaderYet is "this cluster has no leader right now": an election is in
	// flight, or every control node refused the write. Unavailable — and therefore
	// retryable — because the same call succeeds as soon as a leader exists.
	//
	// It has a wire name because the alternative was a bare message. Measured in the T4
	// suite: every setup call failed with `code = Unknown desc = router: no leader
	// available`, and neither the test nor the station could tell from that whether
	// retrying was the right move — so a cluster that was merely electing looked exactly
	// like one that had lost its metadata for good.
	ErrNoLeaderYet = errors.New("no leader available")

	// ErrStorageUnavailable is the cluster-wide counterpart: the storage layer as
	// a whole is below quorum, so no knowledge base can be written. Retryable for
	// the same reason as ErrKBStorageDegraded.
	ErrStorageUnavailable = errors.New("storage unavailable")
)

// sentinelNames gives every sentinel a stable wire name. A proposal forwarded
// to the leader crosses a process boundary, so its outcome — error included —
// has to travel as data and be rebuilt on the caller's side; carrying the name
// is what keeps errors.Is working after the forward.
//
// A slice, not a map: Name must be deterministic when an error wraps more than
// one sentinel.
//
// These names are part of the node-to-node protocol. Renaming one means a
// mixed-version cluster stops agreeing on what an error means.
var sentinelNames = []struct {
	name     string
	sentinel error
}{
	{"storage_service_paused", ErrStorageServicePaused},
	{"migration_in_progress", ErrMigrationInProgress},
	{"migration_conflict", ErrMigrationConflict},
	{"migration_not_found", ErrMigrationNotFound},
	{"migration_busy", ErrMigrationBusy},
	{"kb_write_paused", ErrKBWritePaused},
	{"not_kb_replica", ErrNotKBReplica},
	{"placement_unknown", ErrPlacementUnknown},
	{"placement_stale", ErrPlacementStale},
	{"placement_change_unsafe", ErrPlacementChangeUnsafe},
	{"version_not_found", ErrVersionNotFound},
	{"version_pending", ErrVersionPending},
	{"version_failed", ErrVersionFailed},
	{"version_data_failed", ErrVersionDataFailed},
	{"version_data_settled", ErrVersionDataSettled},
	{"version_deleting", ErrVersionDeleting},
	{"version_is_active", ErrVersionIsActive},
	{"version_limit_exceeded", ErrVersionLimitExceeded},
	{"version_not_pending", ErrVersionNotPending},
	{"version_not_failed_permanent", ErrVersionNotFailedPermanent},
	{"knowledge_base_not_found", ErrKnowledgeBaseNotFound},
	{"knowledge_base_deleted", ErrKnowledgeBaseDeleted},
	{"index_not_ready", ErrIndexNotReady},
	{"index_maintenance", ErrIndexMaintenance},
	{"invalid_argument", ErrInvalidArgument},
	{"empty_changes", ErrEmptyChanges},
	{"index_load_timeout", ErrIndexLoadTimeout},
	{"invalid_parent_version", ErrInvalidParentVersion},
	{"parent_not_durable", ErrParentNotDurable},
	{"kb_storage_degraded", ErrKBStorageDegraded},
	{"no_leader_yet", ErrNoLeaderYet},
	{"control_circuit_open", ErrControlCircuitOpen},
	{"storage_unavailable", ErrStorageUnavailable},
}

// Name returns the stable wire name of the sentinel err wraps, or "" when err
// is not one of them (an unknown error travels as its message alone).
func Name(err error) string {
	if err == nil {
		return ""
	}
	for _, entry := range sentinelNames {
		if errors.Is(err, entry.sentinel) {
			return entry.name
		}
	}
	return ""
}

// ByName rebuilds a sentinel from its wire name, or nil when the name is
// unknown — a newer peer may know errors this build does not, and inventing one
// would be worse than reporting the message alone.
func ByName(name string) error {
	for _, entry := range sentinelNames {
		if entry.name == name {
			return entry.sentinel
		}
	}
	return nil
}

// grpcCodeMap is the single source of truth for business-error -> gRPC
// status code translation. Errors not present here map to codes.Internal.
var grpcCodeMap = map[error]codes.Code{
	ErrStorageServicePaused:      codes.Unavailable,
	ErrMigrationInProgress:       codes.Unavailable,
	ErrMigrationConflict:         codes.FailedPrecondition,
	ErrMigrationNotFound:         codes.NotFound,
	ErrMigrationBusy:             codes.Unavailable,
	ErrKBWritePaused:             codes.Unavailable,
	ErrNotKBReplica:              codes.FailedPrecondition,
	ErrPlacementUnknown:          codes.Unavailable,
	ErrPlacementStale:            codes.Aborted,
	ErrPlacementChangeUnsafe:     codes.FailedPrecondition,
	ErrVersionNotFound:           codes.NotFound,
	ErrVersionPending:            codes.FailedPrecondition,
	ErrVersionFailed:             codes.FailedPrecondition,
	ErrVersionDataFailed:         codes.FailedPrecondition,
	ErrVersionDeleting:           codes.FailedPrecondition,
	ErrVersionIsActive:           codes.FailedPrecondition,
	ErrVersionLimitExceeded:      codes.FailedPrecondition,
	ErrVersionNotPending:         codes.FailedPrecondition,
	ErrVersionNotFailedPermanent: codes.FailedPrecondition,
	ErrKnowledgeBaseNotFound:     codes.NotFound,
	ErrKnowledgeBaseDeleted:      codes.FailedPrecondition,
	ErrIndexNotReady:             codes.FailedPrecondition,
	ErrIndexMaintenance:          codes.FailedPrecondition,
	ErrInvalidArgument:           codes.InvalidArgument,
	ErrEmptyChanges:              codes.InvalidArgument,
	ErrIndexLoadTimeout:          codes.DeadlineExceeded,
	ErrInvalidParentVersion:      codes.InvalidArgument,
	// FailedPrecondition, not InvalidArgument: the parent is fine, its data side
	// just has not been announced durable yet. And deliberately NOT Unavailable —
	// that code means "this node failed", so the station's breaker would count a
	// business refusal as a node outage and blacklist every healthy control node
	// (measured: "every node for this layer is circuit-broken" after a burst of
	// these). The client waits and retries; see the sentinel's comment.
	ErrParentNotDurable:   codes.FailedPrecondition,
	ErrControlCircuitOpen: codes.Unavailable,
	// FailedPrecondition, not InvalidArgument: the request itself was fine — the
	// version simply is not in the state the reporter assumed. And not Unavailable:
	// repeating the same report reaches the same verdict, so "try again" would be
	// a lie (see the sentinel's comment).
	ErrVersionDataSettled: codes.FailedPrecondition,
	// Unavailable, not FailedPrecondition: below quorum the storage layer is
	// temporarily unable to accept this write — the storage layer is coming back
	// or a failover is in flight, and the caller should retry rather than treat
	// the version as rejected. See the sentinel's comment.
	ErrKBStorageDegraded:  codes.Unavailable,
	ErrNoLeaderYet:        codes.Unavailable,
	ErrStorageUnavailable: codes.Unavailable,
}

// ToGRPCStatus converts a business error into a gRPC status error. It walks
// the error chain with errors.Is so wrapped errors (fmt.Errorf("...: %w",
// err)) are correctly matched against the named sentinels. nil maps to nil.
//
// A NAMED sentinel carries its identity onto the wire, as a standard
// google.rpc.ErrorInfo detail (see ReasonOf). The status code alone cannot
// identify an error: FailedPrecondition covers both "retry elsewhere, another
// replica may be ready" (index_not_ready, index_maintenance) and "stop, this is
// terminal" (version_deleting, knowledge_base_deleted). Attaching the reason at
// this single conversion point means every named error travels with its
// identity — before this, only errors crossing the proposal-forwarding path
// carried one, so a caller across the network had nothing to match on but the
// message text.
//
// An error that is ALREADY a gRPC status (one that came back from another service, or
// from an internal boundary that returned one) is returned AS IS — code, message and
// details. That preservation was a real defect twice over: the vector store classifies
// a search on a still-building index as FAILED_PRECONDITION (its C++ side maps absl's
// FailedPrecondition straight to the gRPC code), and an earlier version of this function
// relabelled it Internal; rebuilding the status from (code, message) still threw away
// any details the producer attached.
//
// Only genuinely unrecognized errors map to codes.Internal — they should not normally
// reach this function uncategorized; treat repeated Internal mappings for the same
// error as a signal to add it to grpcCodeMap.
//
// Every gRPC method implementation calls ToGRPCStatus exactly once, at its
// outermost layer, on whatever error it is about to return.
func ToGRPCStatus(err error) error {
	if err == nil {
		return nil
	}
	if reason := Name(err); reason != "" {
		var behind *ReplicaBehindError
		if errors.As(err, &behind) {
			return statusWithMetadata(grpcCodeOf(err), err.Error(), reason, map[string]string{
				localVersionMetadataKey: strconv.FormatInt(behind.Have, 10),
			})
		}
		return statusWithReason(grpcCodeOf(err), err.Error(), reason)
	}
	// Checked with errors.As against the GRPCStatus interface rather than
	// status.FromError: the latter reports success for ANY error (it yields
	// codes.Unknown for those carrying no status at all), which would silently turn
	// every unclassifiable error into Unknown.
	var withStatus interface{ GRPCStatus() *status.Status }
	if errors.As(err, &withStatus) {
		return withStatus.GRPCStatus().Err()
	}
	return status.Error(codes.Internal, err.Error())
}

// grpcCodeOf maps a business error to its status code, defaulting to Internal
// for anything not in grpcCodeMap.
func grpcCodeOf(err error) codes.Code {
	for sentinel, code := range grpcCodeMap {
		if errors.Is(err, sentinel) {
			return code
		}
	}
	return codes.Internal
}

// statusWithReason builds a status carrying a sentinel's wire name as a
// google.rpc.ErrorInfo detail. A status that refuses the detail is still a valid
// status, so failing to attach is not an error: the reason is an improvement,
// not a requirement.
func statusWithReason(code codes.Code, msg, reason string) error {
	return statusWithMetadata(code, msg, reason, nil)
}

// statusWithMetadata is statusWithReason plus structured facts about the failure.
func statusWithMetadata(code codes.Code, msg, reason string, metadata map[string]string) error {
	st := status.New(code, msg)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{Reason: reason, Metadata: metadata})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
}

// localVersionMetadataKey carries a refusing replica's contiguous cursor on the wire.
const localVersionMetadataKey = "local_version"

// ReplicaBehindError is a replica refusing a query because its contiguous history
// has not reached the version the caller requires. It is an ErrIndexNotReady, so it
// stays retryable on another replica; the cursor is what lets the caller remember how
// far behind this replica was instead of asking it again straight away.
type ReplicaBehindError struct {
	KBID string
	Have int64
	Want int64
}

func (e *ReplicaBehindError) Error() string {
	return fmt.Sprintf("%v: %s: local history reaches version %d, below the required %d",
		ErrIndexNotReady, e.KBID, e.Have, e.Want)
}

// Unwrap keeps the sentinel reachable, which is what gives the error its wire name.
func (e *ReplicaBehindError) Unwrap() error { return ErrIndexNotReady }

// ReplicaCursorOf reads the cursor a refusing replica attached to a gRPC status. ok is
// false for every other error, including an older replica's refusal that carries the
// reason without the cursor.
func ReplicaCursorOf(err error) (int64, bool) {
	if err == nil {
		return 0, false
	}
	st, ok := status.FromError(err)
	if !ok {
		return 0, false
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		raw, ok := info.GetMetadata()[localVersionMetadataKey]
		if !ok {
			return 0, false
		}
		cursor, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil {
			return 0, false
		}
		return cursor, true
	}
	return 0, false
}

// ReasonOf returns the sentinel name a gRPC status carries as ErrorInfo, or ""
// when it carries none.
//
// This is how a caller across a process boundary tells two same-code failures
// apart. Matching on the message text instead is what this replaces: the codebase
// used to read codes.Internal plus strings.Contains(msg, "not leader"), which
// breaks the moment anyone rewords an error and cannot promise it will not catch
// something else.
func ReasonOf(err error) string {
	if err == nil {
		return ""
	}
	st, ok := status.FromError(err)
	if !ok {
		return ""
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}
