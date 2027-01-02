package router

import (
	"sort"
	"time"
)

// UpstreamNodeStatus captures the live circuit-breaker and load state of one
// upstream node as observed by this service station instance.
type UpstreamNodeStatus struct {
	Addr           string `json:"addr"`
	Layer          string `json:"layer"`
	BreakerState   string `json:"breaker_state"`
	WindowFailures int    `json:"window_failures"`
	WindowTotal    int    `json:"window_total"`
	Inflight       int64  `json:"inflight"`
}

// StatusSnapshot is a read-only, point-in-time view of the router's upstream
// health and in-flight load. Safe for concurrent inspection from HTTP handlers
// or Prometheus collectors without touching the forwarding hot path.
type StatusSnapshot struct {
	Timestamp    string               `json:"timestamp"`
	ControlNodes []UpstreamNodeStatus `json:"control_nodes"`
	StorageNodes []UpstreamNodeStatus `json:"storage_nodes"`
	OpenBreakers int                  `json:"open_breakers"`
}

// snapshot returns the breaker's effective display state and in-window counts
// without mutating b.state, b.probes, or b.buckets.
func (b *breaker) snapshot(now time.Time) (state string, failures, total int) {
	if b == nil {
		return breakerClosed.String(), 0, 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	st := b.state
	if !b.externalProbe && st == breakerOpen && now.Sub(b.opened) >= b.cfg.cooldown {
		st = breakerHalfOpen
	}
	if !b.hasHead {
		return st.String(), 0, 0
	}
	nowEpoch := now.UnixNano() / b.bucketSpan.Nanoseconds()
	if nowEpoch <= b.headEpoch {
		return st.String(), b.failureCount, b.totalCount
	}
	cutoffEpoch := nowEpoch - breakerBucketCount + 1
	if b.headEpoch < cutoffEpoch {
		return st.String(), 0, 0
	}
	for ep := cutoffEpoch; ep <= b.headEpoch; ep++ {
		bk := b.buckets[bucketSlot(ep)]
		total += bk.total
		failures += bk.failures
	}
	return st.String(), failures, total
}

// snapshotStatuses returns a deterministic, read-only status list for every
// storage endpoint currently tracked by the dynamic storagePool (both active
// peers and desired directory entries not yet dialed).
func (p *storagePool) snapshotStatuses(now time.Time) []UpstreamNodeStatus {
	type captured struct {
		key     endpointKey
		breaker *breaker
		load    *inflight
	}

	p.mu.Lock()
	seen := make(map[endpointKey]captured, len(p.peers)+len(p.desired))
	for k, peer := range p.peers {
		seen[k] = captured{key: k, breaker: peer.breaker, load: peer.load}
	}
	for k := range p.desired {
		if _, ok := seen[k]; !ok {
			seen[k] = captured{key: k}
		}
	}
	p.mu.Unlock()

	list := make([]captured, 0, len(seen))
	for _, c := range seen {
		list = append(list, c)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].key.id != list[j].key.id {
			return list[i].key.id < list[j].key.id
		}
		return list[i].key.addr < list[j].key.addr
	})

	out := make([]UpstreamNodeStatus, 0, len(list))
	for _, c := range list {
		st, f, t := c.breaker.snapshot(now)
		var inf int64
		if c.load != nil {
			inf = c.load.n.Load()
		}
		out = append(out, UpstreamNodeStatus{
			Addr:           c.key.addr,
			Layer:          "storage",
			BreakerState:   st,
			WindowFailures: f,
			WindowTotal:    t,
			Inflight:       inf,
		})
	}
	return out
}

// StatusSnapshot returns the current circuit-breaker state and in-flight counts
// for every configured control and storage upstream.
func (r *Router) StatusSnapshot() StatusSnapshot {
	now := time.Now()
	snap := StatusSnapshot{
		Timestamp:    now.UTC().Format(time.RFC3339),
		ControlNodes: make([]UpstreamNodeStatus, 0, len(r.controlAddrs)),
		StorageNodes: make([]UpstreamNodeStatus, 0, len(r.storageAddrs)),
	}

	for i, addr := range r.controlAddrs {
		var b *breaker
		if i < len(r.controlBreakers) {
			b = r.controlBreakers[i]
		}
		var inf int64
		if i < len(r.controlInflight) && r.controlInflight[i] != nil {
			inf = r.controlInflight[i].n.Load()
		}
		st, f, t := b.snapshot(now)
		if st == breakerOpen.String() {
			snap.OpenBreakers++
		}
		snap.ControlNodes = append(snap.ControlNodes, UpstreamNodeStatus{
			Addr:           addr,
			Layer:          "control",
			BreakerState:   st,
			WindowFailures: f,
			WindowTotal:    t,
			Inflight:       inf,
		})
	}

	if r.requireDirectory && r.storagePool != nil {
		snap.StorageNodes = r.storagePool.snapshotStatuses(now)
		for _, n := range snap.StorageNodes {
			if n.BreakerState == breakerOpen.String() {
				snap.OpenBreakers++
			}
		}
		return snap
	}

	for i, addr := range r.storageAddrs {
		var b *breaker
		if i < len(r.storageBreakers) {
			b = r.storageBreakers[i]
		}
		var inf int64
		if i < len(r.storageInflight) && r.storageInflight[i] != nil {
			inf = r.storageInflight[i].n.Load()
		}
		st, f, t := b.snapshot(now)
		if st == breakerOpen.String() {
			snap.OpenBreakers++
		}
		snap.StorageNodes = append(snap.StorageNodes, UpstreamNodeStatus{
			Addr:           addr,
			Layer:          "storage",
			BreakerState:   st,
			WindowFailures: f,
			WindowTotal:    t,
			Inflight:       inf,
		})
	}

	return snap
}
