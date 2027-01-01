package router

import "time"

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

// snapshot returns the breaker's current state and pruned window counts.
func (b *breaker) snapshot(now time.Time) (state string, failures, total int) {
	if b == nil {
		return breakerClosed.String(), 0, 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.externalProbe && b.state == breakerOpen && now.Sub(b.opened) >= b.cfg.cooldown {
		b.state = breakerHalfOpen
		b.probes = 0
	}
	b.pruneLocked(now)
	f, t := b.countsLocked()
	return b.state.String(), f, t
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
