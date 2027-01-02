package router

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	stratumerrors "stratum/internal/errors"
	"sync"
	"sync/atomic"
	"time"
)

const breakerBucketCount = 100

// breakerBucket aggregates outcomes within one fixed-width slice of the sliding window.
type breakerBucket struct {
	total    int
	failures int
}

// breaker is the §9.5 three-state circuit breaker for one upstream node.
//
// Why it exists (docs/参考/历史/Stratum_设计文档v13.md §9.3): the routing layer's only defence
// against a sick node was "forward, fail, try the next one" — so every client
// paid the failing node's timeout, every time, until an operator noticed. A
// breaker moves that cost to where it belongs: the node that is failing.
//
// It is per-instance, unsynchronised local state, which §9.5 calls out as a
// requirement rather than a limitation: a service station scales horizontally
// precisely because instances share nothing, and a shared breaker table would
// make every instance's view depend on the others'. Each station therefore
// learns a node's health on its own and converges by observing the same node.
//
// The slow-request half of §9.5 ("慢请求比例或错误率超阈值") is left to the error
// rate: a slow request that completes is a latency-budget concern, and
// conflating the two would make a node that is merely under load look dead.
// Timeout-shaped failures still count as failures here, so a hung node does
// trip the breaker — it just trips on the timeout, not on a latency histogram.
type breaker struct {
	cfg        breakerConfig
	bucketSpan time.Duration

	// stateAtomic mirrors state so allow() in the common breakerClosed case
	// returns without taking mu. Always updated under mu via setStateLocked.
	stateAtomic atomic.Int32

	mu     sync.Mutex
	state  breakerState
	opened time.Time

	// Fixed-width time-bucket ring covering cfg.window so record/counts stay O(1)
	// with zero per-call heap allocations regardless of QPS. origin anchors
	// bucket epochs via now.Sub(origin) to preserve Go's monotonic clock reading
	// across wall-clock adjustments.
	buckets      [breakerBucketCount]breakerBucket
	origin       time.Time
	headEpoch    int64
	hasHead      bool
	totalCount   int
	failureCount int

	probes  int // half-open admissions consumed
	probing bool

	// externalProbe hands recovery to a background prober: an open breaker then stays
	// open until probeResult closes it, so no client request is spent finding out
	// whether the node is back.
	externalProbe bool
}

// breakerConfig tunes one breaker. The defaults are starting points: §9.5 says
// the numbers are to be calibrated against a real deployment, so they are
// fields rather than constants.
type breakerConfig struct {
	// failureRatio is the failure share that trips the breaker, once the window
	// holds at least minSamples outcomes.
	failureRatio float64
	// minSamples keeps a single unlucky call from tripping a healthy node.
	minSamples int
	// window is how far back outcomes are counted.
	window time.Duration
	// cooldown is how long an open breaker refuses traffic before it lets a
	// probe through.
	cooldown time.Duration
	// halfOpenProbes is how many consecutive successes close it again. One
	// failure during probing reopens it.
	halfOpenProbes int
}

var defaultBreakerConfig = breakerConfig{
	failureRatio:   0.5,
	minSamples:     5,
	window:         10 * time.Second,
	cooldown:       5 * time.Second,
	halfOpenProbes: 2,
}

type breakerState int

const (
	breakerClosed breakerState = iota
	breakerOpen
	breakerHalfOpen
)

func (s breakerState) String() string {
	switch s {
	case breakerClosed:
		return "closed"
	case breakerOpen:
		return "open"
	case breakerHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

func newBreaker(cfg breakerConfig) *breaker {
	window := cfg.window
	if window <= 0 {
		window = defaultBreakerConfig.window
	}
	span := window / breakerBucketCount
	if span <= 0 {
		span = time.Nanosecond
	}
	b := &breaker{
		cfg:        cfg,
		bucketSpan: span,
		state:      breakerClosed,
	}
	b.stateAtomic.Store(int32(breakerClosed))
	return b
}

func (b *breaker) setStateLocked(s breakerState) {
	b.state = s
	b.stateAtomic.Store(int32(s))
}

// allow reports whether a call may be sent to this node right now.
//
// An open breaker lets nothing through until its cooldown elapses, at which
// point it becomes half-open and admits a bounded number of probes. A
// half-open breaker stops admitting once its probe budget is spent, so a node
// that is still sick is not re-tested by every in-flight request at once.
func (b *breaker) allow(now time.Time) bool {
	if breakerState(b.stateAtomic.Load()) == breakerClosed {
		return true
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case breakerClosed:
		return true
	case breakerOpen:
		if b.externalProbe || now.Sub(b.opened) < b.cfg.cooldown {
			return false
		}
		b.setStateLocked(breakerHalfOpen)
		b.probes = 0
		b.probing = true
	case breakerHalfOpen:
	}

	if b.probes >= b.cfg.halfOpenProbes {
		return false
	}
	b.probes++
	return true
}

// observe feeds one call's outcome to the breaker.
//
// The distinction it draws is the whole point: a breaker asks "can this node
// serve?", not "did this request succeed?". A node answering
// FailedPrecondition ("this version is still building its index") or NotFound
// ("no such knowledge base") is working correctly and telling the truth —
// counting those as failures means a client polling for readiness blacklists
// every healthy replica after minSamples attempts, which is a spectacular way
// for a health mechanism to cause the outage it exists to prevent.
func (b *breaker) observe(err error) {
	if err != nil && !nodeLevelFailure(err) {
		// An answer proves the node serves, which is what a half-open probe asks. Dropping
		// it would spend the probe with no outcome, and a half-open breaker whose probes
		// are all spent never admits anything again.
		if breakerState(b.stateAtomic.Load()) == breakerHalfOpen {
			b.record(time.Now(), true)
		}
		return
	}
	b.record(time.Now(), err == nil)
}

// observeFor is observe for a call made under the caller's ctx. A call that failed after
// the caller gave up says nothing about the node: the budget ran out, whoever spent it.
// The attempt's own smaller budget expiring is still evidence, since the caller was still
// waiting then.
func (b *breaker) observeFor(ctx context.Context, err error) {
	if err != nil && ctx.Err() != nil {
		b.release()
		return
	}
	b.observe(err)
}

// release returns a half-open probe that produced no verdict, so the next call can use it.
func (b *breaker) release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == breakerHalfOpen && b.probes > 0 {
		b.probes--
	}
}

// nodeLevelFailure reports whether err says something about the NODE rather than
// about the request.
//
// Unavailable and DeadlineExceeded are the node failing to hold up its end:
// unreachable, or accepting work and not answering. ResourceExhausted is a node
// shedding load, which is also a capacity fact.
//
// Everything else is an answer. Internal is deliberately excluded even though
// "not leader" travels as Internal: that is a routing mistake the station
// corrects by asking someone else, not a mark against the node that said it.
func nodeLevelFailure(err error) bool {
	switch stratumerrors.ReasonOf(err) {
	case "migration_in_progress", "migration_busy", "kb_write_paused":
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

// record feeds one outcome back. A failure during half-open reopens the
// breaker immediately: the node was given its chance and did not take it.
func (b *breaker) record(now time.Time, success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == breakerHalfOpen && !success {
		b.tripLocked(now)
		return
	}

	b.addSampleLocked(now, success)

	if b.state == breakerHalfOpen {
		// The probe budget doubling as the success count is the point: N
		// consecutive admissions that all succeeded close the breaker.
		if b.probes >= b.cfg.halfOpenProbes {
			b.setStateLocked(breakerClosed)
			b.probing = false
			b.resetWindowLocked()
		}
		return
	}

	if b.state == breakerClosed {
		if failures, total := b.countsLocked(); total >= b.cfg.minSamples &&
			float64(failures)/float64(total) >= b.cfg.failureRatio {
			b.tripLocked(now)
		}
	}
}

// stateNow reports the breaker's current state, advancing an elapsed cooldown
// to half-open. Exposed for tests and diagnostics.
func (b *breaker) stateNow(now time.Time) breakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.externalProbe && b.state == breakerOpen && now.Sub(b.opened) >= b.cfg.cooldown {
		b.setStateLocked(breakerHalfOpen)
		b.probes = 0
	}
	return b.state
}

// useExternalProbe hands this breaker's recovery to a background prober. Only the
// component that actually runs one may call this: without it an open breaker would
// never close again.
func (b *breaker) useExternalProbe() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.externalProbe = true
	if b.state == breakerHalfOpen {
		b.tripLocked(time.Now())
	}
}

// needsProbe reports whether an open breaker has waited out its cooldown.
func (b *breaker) needsProbe(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == breakerOpen && now.Sub(b.opened) >= b.cfg.cooldown
}

// probeResult feeds a background probe back: success closes the breaker, and failure
// starts a new cooldown.
func (b *breaker) probeResult(now time.Time, healthy bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != breakerOpen {
		return
	}
	if !healthy {
		b.opened = now
		return
	}
	b.setStateLocked(breakerClosed)
	b.resetWindowLocked()
	b.probes = 0
	b.probing = false
}

func (b *breaker) tripLocked(now time.Time) {
	b.setStateLocked(breakerOpen)
	b.opened = now
	b.resetWindowLocked()
	b.probes = 0
	b.probing = false
}

func bucketSlot(epoch int64) int {
	m := epoch % breakerBucketCount
	if m < 0 {
		m += breakerBucketCount
	}
	return int(m)
}

func (b *breaker) epochForLocked(now time.Time) int64 {
	d := now.Sub(b.origin).Nanoseconds()
	span := b.bucketSpan.Nanoseconds()
	if d < 0 {
		return (d - span + 1) / span
	}
	return d / span
}

func (b *breaker) addSampleLocked(now time.Time, success bool) {
	if !b.hasHead {
		b.origin = now
		b.headEpoch = 0
		b.hasHead = true
	}
	epoch := b.epochForLocked(now)
	if epoch > b.headEpoch {
		delta := epoch - b.headEpoch
		if delta >= breakerBucketCount {
			b.resetWindowLocked()
			b.origin = now
			b.headEpoch = 0
			b.hasHead = true
			epoch = 0
		} else {
			for step := int64(1); step <= delta; step++ {
				slot := bucketSlot(b.headEpoch + step)
				b.totalCount -= b.buckets[slot].total
				b.failureCount -= b.buckets[slot].failures
				b.buckets[slot] = breakerBucket{}
			}
			b.headEpoch = epoch
		}
	} else if b.headEpoch-epoch >= breakerBucketCount {
		return
	}

	slot := bucketSlot(epoch)
	b.buckets[slot].total++
	b.totalCount++
	if !success {
		b.buckets[slot].failures++
		b.failureCount++
	}
}

func (b *breaker) resetWindowLocked() {
	b.buckets = [breakerBucketCount]breakerBucket{}
	b.origin = time.Time{}
	b.hasHead = false
	b.headEpoch = 0
	b.totalCount = 0
	b.failureCount = 0
}

func (b *breaker) countsLocked() (failures, total int) {
	return b.failureCount, b.totalCount
}
