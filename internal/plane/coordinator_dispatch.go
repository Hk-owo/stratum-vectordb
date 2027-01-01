package plane

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"

	pb "stratum/api/proto/stratum"
	serrors "stratum/internal/errors"
	"stratum/internal/rpcpool"
	"stratum/internal/storage"
	stratuminternalsync "stratum/internal/sync"
	"stratum/internal/types"
)

// CoordinatorDispatcher hands a committed version's write to one of the
// knowledge base's replicas, which then acts as that write's coordinator
// (docs/参考/历史/Stratum_设计文档v13.md §7.13.2): the control layer picks the node, the node
// runs the storage-layer transaction locally and fans out from there. This is
// what moves the data-plane cost (split/embed/store + fan-out) off the control
// leader, which is the whole point of the §7.13 model.
//
// Candidates are the KB's replica topology (ResolveReplicas — "the *other*
// replicas that should hold a written version") plus this node itself, tried in
// a stable order so a failing sequence is reproducible in logs. Keeping this
// node in the list is deliberate: a single-node cluster, or one where every peer
// is unreachable, must still make progress — the leader simply coordinates
// itself.
type CoordinatorDispatcher struct {
	placements storage.Resolver
	replicas   ReplicaResolver
	selfAddr   string
	localhost  func(ctx context.Context, kbID string, versionID, parentVersionID int64, changes []types.DocChange) error
	pool       *rpcpool.Pool
	dial       func(ctx context.Context, addr string) (*grpc.ClientConn, error)
	logger     *zap.Logger

	// candidateTimeout bounds one candidate's turn at the write.
	candidateTimeout time.Duration
	// candidateTimeoutPerDoc / maxCandidateTimeout scale and cap that budget by
	// the batch the candidate was handed (see the const comments below).
	candidateTimeoutPerDoc time.Duration
	maxCandidateTimeout    time.Duration

	// health is this node's own view of which peers it recently reached
	// (§7.13.5). It only reorders candidates — it never removes one — and it is
	// fed by the attempts below, so it needs no probe loop of its own.
	health *LocalHealthView

	// redundancy is the sink for this node's own redundancy verdict, derived
	// from the SAME observations health is fed by. Optional: without it the
	// verdict is simply not reported.
	redundancy func(known bool, live, quorum int, detail string)
}

// defaultCandidateTimeout is how long one candidate may hold a dispatch.
//
// The candidate set is the knowledge base's replica topology, and a member of it
// can be gone. The caller's context cannot bound this for us: the write path
// dispatches from a background goroutine whose context is never cancelled, so
// without a per-candidate deadline the first unreachable replica absorbs the
// whole dispatch — and every replica that IS up goes unasked, leaving the
// version PENDING indefinitely rather than merely delayed.
//
// The default for CoordinatorDispatcherConfig.CandidateTimeout.
const defaultCandidateTimeout = 15 * time.Second

// candidateTimeoutPerDoc adds to a candidate's budget in proportion to the work
// it was handed.
//
// That floor is only right for a candidate doing no work: it bounds dialling and
// handshaking, and keeps a candidate that never answers from absorbing the whole
// dispatch. A candidate that IS answering is writing documents — split, embed,
// store, fan out — and that cost grows with the batch. Holding it to a constant
// turns an ordinary large write into "candidate did not take the write":
// TestT4_DataVolume (1000 docs per version) had every candidate cut off while
// writing the version's doc list, so the version stayed empty, its index never
// reached READY, and the test timed out at 603s.
//
// The budget therefore scales with the batch. The number is deliberately loose:
// overshooting only delays the next candidate, while undershooting throws away a
// write that was about to land.
//
// The default for CoordinatorDispatcherConfig.CandidateTimeoutPerDoc.
const candidateTimeoutPerDoc = 150 * time.Millisecond

// maxCandidateTimeout caps a scaled budget so a very large batch cannot hold one
// candidate indefinitely. Batches are bounded by the 4 MiB gRPC message limit
// (~1400 docs each), so this cap sits far above what a real batch needs.
//
// The default for CoordinatorDispatcherConfig.MaxCandidateTimeout.
const maxCandidateTimeout = 10 * time.Minute

// CoordinatorDispatcherConfig wires a CoordinatorDispatcher.
type CoordinatorDispatcherConfig struct {
	Placement storage.Resolver
	// Replicas lists the other replicas that should hold a written version.
	// Optional: without it this node is the only candidate.
	Replicas ReplicaResolver

	// SelfAddr is this node's own DataSyncService address. It is what lets the
	// dispatcher fall back to coordinating locally.
	SelfAddr string

	// LocalWrite runs the write on this node without an RPC. Required for
	// SelfAddr to be a usable candidate; without it this node is skipped.
	LocalWrite func(ctx context.Context, kbID string, versionID, parentVersionID int64, changes []types.DocChange) error

	// CandidateTimeout, CandidateTimeoutPerDoc and MaxCandidateTimeout bound one
	// candidate's turn: a floor, an allowance per document in the batch, and a
	// cap on the sum. Zero on any of them takes the package default.
	CandidateTimeout       time.Duration
	CandidateTimeoutPerDoc time.Duration
	MaxCandidateTimeout    time.Duration

	// Pool supplies long-lived outbound storage-peer channels when Dial is nil.
	// The pool retains ownership and closes those channels on shutdown.
	Pool *rpcpool.Pool

	// Dial overrides the gRPC dialer, so tests can point at an in-process
	// listener. Optional.
	Dial func(ctx context.Context, addr string) (*grpc.ClientConn, error)

	// Health is this node's view of which peers it recently reached (§7.13.5).
	// Optional — without it the dispatcher makes its own, so a node gets the
	// §7.13.5 ordering by default. Injected by an assembly that wants to share
	// one view across a node's outgoing traffic.
	Health *LocalHealthView

	// Redundancy, when set, receives this node's own verdict on whether a write
	// can still reach its durability target — derived from the peers it has
	// actually reached, at the moment it reaches them.
	//
	// It takes COUNTS rather than a verdict, deliberately: "how many of the
	// required replicas did this node reach, out of how many must be reached" is
	// the fact, and every caller can read it. Handing over a verdict instead
	// would mean two vocabularies for the same three states plus a mapping
	// between them that can drift.
	//
	// It is NOT the control leader's aggregate. That one is computed from every
	// replica's reports and exists only on the leader; this is what THIS node
	// saw, and the two disagreeing is expected rather than a bug to reconcile.
	Redundancy func(known bool, live, quorum int, detail string)

	Logger *zap.Logger
}

// NewCoordinatorDispatcher returns a dispatcher that dials replicas via Pool or Dial.
func NewCoordinatorDispatcher(cfg CoordinatorDispatcherConfig) *CoordinatorDispatcher {
	logger := cfg.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	health := cfg.Health
	if health == nil {
		health = NewLocalHealthView(HealthViewConfig{})
	}
	return &CoordinatorDispatcher{
		placements:             cfg.Placement,
		replicas:               cfg.Replicas,
		selfAddr:               cfg.SelfAddr,
		localhost:              cfg.LocalWrite,
		pool:                   cfg.Pool,
		dial:                   cfg.Dial,
		logger:                 logger,
		candidateTimeout:       durationOr(cfg.CandidateTimeout, defaultCandidateTimeout),
		candidateTimeoutPerDoc: durationOr(cfg.CandidateTimeoutPerDoc, candidateTimeoutPerDoc),
		maxCandidateTimeout:    durationOr(cfg.MaxCandidateTimeout, maxCandidateTimeout),
		health:                 health,
		redundancy:             cfg.Redundancy,
	}
}

// candidateBudget is how long one candidate may hold this dispatch's write.
//
// It is the fixed floor plus a per-document allowance, capped — see
// candidateTimeoutPerDoc for why a constant cannot be right.
func (d *CoordinatorDispatcher) candidateBudget(docs int) time.Duration {
	if docs < 0 {
		docs = 0
	}
	budget := d.candidateTimeout + time.Duration(docs)*d.candidateTimeoutPerDoc
	if budget > d.maxCandidateTimeout {
		budget = d.maxCandidateTimeout
	}
	if budget <= 0 {
		budget = defaultCandidateTimeout
	}
	return budget
}

// Dispatch tries each candidate until one of them completes the write locally,
// returning the address that did it. The error, when every candidate failed,
// wraps the last failure — the caller treats it as transient and lets the retry
// budget decide (§7.13.2: "try candidates in order until one succeeds").
func (d *CoordinatorDispatcher) Dispatch(ctx context.Context, kbID string, versionID, parentVersionID int64, changes []types.DocChange) (string, error) {
	if d.placements != nil {
		snap, err := storage.Resolve(ctx, d.placements, kbID)
		if err != nil {
			return "", err
		}
		ctx = storage.Bind(ctx, snap)
	}
	// Per-stage timings of one dispatch, at debug level.
	//
	// Why they are here: the client was already answered when the version was
	// committed (WriteCoordinator.Execute returns before this background
	// dispatch runs), so a dispatch that spends the whole candidate budget is
	// invisible from outside — its only symptom is a version that stays PENDING.
	// The three things that can spend that budget are separated here: resolving
	// the candidate list, the attempts themselves, and how many candidates were
	// needed before one took the write. Without the per-candidate split, "the
	// first candidate is gone and absorbed the budget" and "the candidate really
	// did write 1,000 documents" produce the same total.
	dispatchStart := time.Now()
	var candidates []string
	var budget time.Duration
	var resolveUs, attemptsUs time.Duration
	var tried []string
	var triedUs []int64
	var chosen string
	defer func() {
		d.logger.Debug("plane: dispatch timings",
			zap.String("kb_id", kbID), zap.Int64("version_id", versionID),
			zap.Int("changes", len(changes)), zap.Int("candidates", len(candidates)),
			zap.Int64("resolve_us", resolveUs.Microseconds()),
			zap.Strings("tried", tried), zap.Int64s("tried_us", triedUs),
			zap.Int64("attempts_us", attemptsUs.Microseconds()),
			zap.String("chosen", chosen),
			zap.Int64("budget_ms", budget.Milliseconds()),
			zap.Int64("total_us", time.Since(dispatchStart).Microseconds()))
	}()

	resolveStart := time.Now()
	candidates, err := d.candidates(ctx, kbID)
	resolveUs = time.Since(resolveStart)
	if err != nil {
		return "", err
	}

	// One budget for every candidate in this dispatch: they are being handed
	// the same work, so a candidate that needs longer than the others is not
	// slow, it is gone.
	budget = d.candidateBudget(len(changes))

	// recordAttempt is the one place an attempt is accounted for, so every exit
	// from the loop below lands in the line above without three copies of it.
	recordAttempt := func(addr string, dur time.Duration) {
		tried = append(tried, addr)
		triedUs = append(triedUs, dur.Microseconds())
		attemptsUs += dur
	}

	var lastErr error
	// A directory revision can pause every replica at the same renewal tick.
	// Keep the committed changes for one more pass over paused peers only.
	// Each new RPC must acquire fresh authorization under the bound placement.
	pending := candidates
	for pass := 0; len(pending) > 0; pass++ {
		if pass > 0 {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(time.Second):
			}
		}
		var paused []string
		for _, addr := range pending {
			// Each candidate gets its own bounded turn: one that is unreachable must
			// cost this dispatch a timeout, not the whole write.
			attemptCtx, cancel := context.WithTimeout(ctx, budget)
			attemptStart := time.Now()

			if addr == d.selfAddr {
				// Coordinating locally: no RPC, no serialization.
				err := d.localhost(attemptCtx, kbID, versionID, parentVersionID, changes)
				cancel()
				recordAttempt(addr, time.Since(attemptStart))
				// The local attempt is an observation too, but it is about this
				// node rather than a peer: recording it would let a node demote
				// itself, and §7.13.5's view exists to order PEERS.
				if err != nil {
					lastErr = fmt.Errorf("coordinate %s v%d locally: %w", kbID, versionID, err)
					d.logger.Warn("plane: dispatch: local coordination failed, trying the next candidate",
						zap.String("kb_id", kbID), zap.Int64("version_id", versionID), zap.Error(err))
					continue
				}
				chosen = addr
				return addr, nil
			}

			err := d.dispatchTo(attemptCtx, addr, kbID, versionID, parentVersionID, changes)
			cancel()
			recordAttempt(addr, time.Since(attemptStart))
			// §7.13.5: the attempt just made IS the observation — no probe loop,
			// no extra RPC. It only ever reorders later dispatches.
			d.health.Observe(addr, err == nil)
			// docs/已实施/storage-node-state-machine-plan.md §3.2: the same observation is
			// what this node knows about its own redundancy. Derived here rather than
			// on a timer, so the verdict follows real traffic — and so a node that
			// talks to nobody keeps saying UNKNOWN instead of guessing.
			d.reportRedundancy(candidates)
			if err != nil {
				lastErr = err
				if pass == 0 && serrors.ByName(serrors.ReasonOf(err)) == serrors.ErrStorageServicePaused {
					paused = append(paused, addr)
				}
				d.logger.Warn("plane: dispatch: candidate did not take the write",
					zap.String("kb_id", kbID), zap.Int64("version_id", versionID),
					zap.String("candidate", addr), zap.Int("pass", pass+1), zap.Error(err))
				continue
			}
			if pass > 0 {
				d.logger.Info("plane: dispatch: paused replica completed write on retry",
					zap.String("kb_id", kbID), zap.Int64("version_id", versionID),
					zap.String("candidate", addr), zap.Int("pass", pass+1))
			}
			chosen = addr
			return addr, nil
		}

		pending = paused
	}
	if lastErr == nil {
		lastErr = errors.New("no candidate replicas")
	}
	return "", fmt.Errorf("plane: dispatch write for %s v%d: %w", kbID, versionID, lastErr)
}

// candidates returns the addresses to try, in a stable order: the other
// replicas sorted, then this node last (so the local fallback is the last
// resort rather than the default).
func (d *CoordinatorDispatcher) candidates(ctx context.Context, kbIDs ...string) ([]string, error) {
	var others []string
	if d.placements != nil {
		if len(kbIDs) != 1 {
			return nil, fmt.Errorf("dispatch: knowledge base is required")
		}
		snap, err := storage.Resolve(ctx, d.placements, kbIDs[0])
		if err != nil {
			return nil, err
		}
		others = snap.Addresses(0)
		sort.Strings(others)
		return d.health.Rank(others), nil
	}
	if d.replicas != nil {
		got, err := d.replicas(ctx)
		if err != nil {
			return nil, fmt.Errorf("plane: dispatch: resolve replicas: %w", err)
		}
		others = got
	}
	sort.Strings(others)
	// §7.13.5: the sort above is what makes a failing sequence reproducible in
	// logs; the local view then moves peers this node recently could not reach
	// to the back, so a dispatch does not spend its first (expensive, scaled)
	// attempt on a node that is gone. It REORDERS only — every candidate is
	// still tried, which is what keeps a wrong verdict cheap.
	others = d.health.Rank(others)

	out := make([]string, 0, len(others)+1)
	for _, addr := range others {
		if addr != "" && addr != d.selfAddr {
			out = append(out, addr)
		}
	}
	if d.selfAddr != "" && d.localhost != nil {
		out = append(out, d.selfAddr)
	}
	return out, nil
}

// reportRedundancy derives this node's own redundancy verdict from the peers it
// has actually reached, and hands the counts to the sink.
//
// It is the LOCAL counterpart of the control leader's aggregate
// (LocalControlPlane.StorageDegradation), not a copy of it: the leader computes
// its view from every replica's periodic reports and can only do so while it
// leads, whereas this node computes its own from the calls it happened to make.
// The two disagreeing is expected — a health view needs no consensus
// (§5.1 of docs/已实施/coordinator-selection-and-node-liveness-design.md).
//
// The verdict is UNKNOWN whenever ANY required peer has never been observed:
// "I have not talked to it" is not evidence that it is up, and a verdict from a
// partial sample is exactly the guess a write gate must not act on. The counts
// travel even then, so an operator can see how far the sample got.
func (d *CoordinatorDispatcher) reportRedundancy(candidates []string) {
	if d.redundancy == nil {
		return
	}

	required, live, unobserved := 0, 0, 0
	for _, addr := range candidates {
		if addr == "" {
			continue
		}
		if addr == d.selfAddr {
			// This node is running the code that is asking, so it counts as
			// reached without an observation. Deliberately NOT fed into the
			// health view: §7.13.5's view exists to order PEERS, and a node that
			// could demote itself would be measuring something else.
			required++
			live++
			continue
		}
		required++
		switch d.health.State(addr) {
		case PeerReachable:
			live++
		case PeerDemoted:
			// Not live; already counted in `required`.
		default:
			unobserved++
		}
	}
	if required == 0 {
		// No topology was resolved, so there is nothing to judge. Not an error:
		// a single-node deployment's candidate set can legitimately hold only
		// itself, or be empty before the address map is wired.
		return
	}

	quorum := required/2 + 1
	if unobserved > 0 {
		d.redundancy(false, live, quorum, fmt.Sprintf(
			"%d of %d required replicas reached; %d never observed", live, required, unobserved))
		return
	}
	detail := ""
	if live < quorum {
		detail = fmt.Sprintf("%d of %d required replicas reachable (quorum needs %d)", live, required, quorum)
	}
	d.redundancy(true, live, quorum, detail)
}

// dispatchTo asks one replica to run the write, and insists on its answer: a
// candidate that accepts the call but does not complete the transaction is not a
// coordinator, and the caller must move on to the next one.
func (d *CoordinatorDispatcher) dispatchTo(ctx context.Context, addr, kbID string, versionID, parentVersionID int64, changes []types.DocChange) error {
	conn, release, err := rpcpool.Acquire(ctx, d.pool, d.dial, nil, addr)
	if err != nil {
		return fmt.Errorf("dial replica %s: %w", addr, err)
	}
	defer release()

	resp, err := pb.NewDataSyncServiceClient(conn).ExecuteVersionWrite(ctx, &pb.ExecuteVersionWriteRequest{
		KnowledgeBaseId: kbID,
		VersionId:       versionID,
		ParentVersionId: parentVersionID,
		Changes:         stratuminternalsync.DocChangesToProto(changes),
	})
	if err != nil {
		return fmt.Errorf("ExecuteVersionWrite(%s v%d) at %s: %w", kbID, versionID, addr, err)
	}
	if !resp.GetCompleted() {
		return fmt.Errorf("ExecuteVersionWrite(%s v%d) at %s: accepted but not completed", kbID, versionID, addr)
	}
	return nil
}
