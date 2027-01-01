package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"stratum/internal/router"
)

const (
	metricsHistoryCap    = 60 // ~5 minutes at 5s interval
	metricsScrapeTimeout = 2 * time.Second
)

// MetricTarget identifies one Prometheus /metrics target (a stratum node).
type MetricTarget struct {
	ID   string
	Addr string
}

// MetricsSample is one time-series point collected for a node or router.
type MetricsSample struct {
	TSMs            int64   `json:"ts_ms"`
	QPS             float64 `json:"qps"`
	ErrorRate       float64 `json:"error_rate"`
	P95Ms           float64 `json:"p95_ms"`
	AvgMs           float64 `json:"avg_ms"`
	LoadedIndexes   int64   `json:"loaded_indexes"`
	ChunkStoreBytes int64   `json:"chunk_store_bytes"`
	MemAllocBytes   int64   `json:"mem_alloc_bytes"`
	Goroutines      int64   `json:"goroutines"`
}

// NodeMetricsSnapshot is the live + historical view of one stratum node.
type NodeMetricsSnapshot struct {
	ID      string          `json:"id"`
	Addr    string          `json:"addr"`
	Online  bool            `json:"online"`
	Error   string          `json:"error,omitempty"`
	Current *MetricsSample  `json:"current,omitempty"`
	History []MetricsSample `json:"history"`
}

// RouterMetricsSnapshot combines the router's /metrics time series and /router/status.
type RouterMetricsSnapshot struct {
	Configured bool                   `json:"configured"`
	Addr       string                 `json:"addr,omitempty"`
	Online     bool                   `json:"online"`
	Error      string                 `json:"error,omitempty"`
	Current    *MetricsSample         `json:"current,omitempty"`
	History    []MetricsSample        `json:"history"`
	Status     *router.StatusSnapshot `json:"status,omitempty"`
}

// ClusterMetricsSnapshot is the payload returned by GET /ops/metrics.
type ClusterMetricsSnapshot struct {
	CollectedAt string                `json:"collected_at"`
	Configured  bool                  `json:"configured"`
	Nodes       []NodeMetricsSnapshot `json:"nodes"`
	Router      RouterMetricsSnapshot `json:"router"`
}

// rawPromState holds cumulative counters from a single /metrics scrape so the
// next scrape can derive per-interval QPS, error rate, and P95 latency.
type rawPromState struct {
	at              time.Time
	totalReqs       float64
	errorReqs       float64
	durSumSec       float64
	durCount        float64
	durBuckets      map[float64]float64 // le -> cumulative count
	loadedIndexes   int64
	chunkStoreBytes int64
	memAllocBytes   int64
	goroutines      int64
}

type targetSeries struct {
	id      string
	addr    string
	online  bool
	lastErr string
	prev    *rawPromState
	history []MetricsSample
}

type metricsHub struct {
	mu           sync.Mutex
	client       *http.Client
	nodeTargets  []MetricTarget
	routerAddr   string
	nodes        map[string]*targetSeries
	routerSeries *targetSeries
	routerStatus *router.StatusSnapshot
	collectedAt  time.Time
}

func newMetricsHub(nodeTargets []MetricTarget, routerAddr string) *metricsHub {
	normTargets := make([]MetricTarget, 0, len(nodeTargets))
	nodes := make(map[string]*targetSeries, len(nodeTargets))
	for _, t := range nodeTargets {
		addr := normalizeHTTPBase(t.Addr)
		if addr == "" {
			continue
		}
		id := strings.TrimSpace(t.ID)
		if id == "" {
			id = addr
		}
		normTargets = append(normTargets, MetricTarget{ID: id, Addr: addr})
		nodes[id] = &targetSeries{id: id, addr: addr}
	}

	rAddr := normalizeHTTPBase(routerAddr)
	var rSeries *targetSeries
	if rAddr != "" {
		rSeries = &targetSeries{id: "router", addr: rAddr}
	}

	return &metricsHub{
		client:       &http.Client{Timeout: metricsScrapeTimeout},
		nodeTargets:  normTargets,
		routerAddr:   rAddr,
		nodes:        nodes,
		routerSeries: rSeries,
	}
}

func normalizeHTTPBase(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "http://" + s
	}
	return strings.TrimRight(s, "/")
}

// parseNodeMetricsFlag parses "node1=127.0.0.1:9091,127.0.0.1:9092".
func parseNodeMetricsFlag(raw string) []MetricTarget {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]MetricTarget, 0, len(parts))
	for i, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if eq := strings.IndexByte(part, '='); eq > 0 {
			out = append(out, MetricTarget{
				ID:   strings.TrimSpace(part[:eq]),
				Addr: strings.TrimSpace(part[eq+1:]),
			})
		} else {
			out = append(out, MetricTarget{
				ID:   fmt.Sprintf("node-%d", i+1),
				Addr: part,
			})
		}
	}
	return out
}

// buildMetricsHubFromConfig constructs a metricsHub from CLI flag overrides
// with fallback to console.yaml's Cluster[].MetricsAddr and RouterMetricsAddr.
func buildMetricsHubFromConfig(nodeMetricsFlag, routerMetricsFlag string, cfg *OpsConfig) *metricsHub {
	targets := parseNodeMetricsFlag(nodeMetricsFlag)
	var cfgRouterMetrics string
	if cfg != nil {
		cfgRouterMetrics = cfg.RouterMetricsAddr
		if len(targets) == 0 {
			for _, cn := range cfg.Cluster {
				if strings.TrimSpace(cn.MetricsAddr) != "" {
					targets = append(targets, MetricTarget{
						ID:   "node-" + strconv.Itoa(cn.ID),
						Addr: cn.MetricsAddr,
					})
				}
			}
		}
	}
	rMetricsAddr := strings.TrimSpace(routerMetricsFlag)
	if rMetricsAddr == "" {
		rMetricsAddr = strings.TrimSpace(cfgRouterMetrics)
	}
	return newMetricsHub(targets, rMetricsAddr)
}

func (h *metricsHub) configured() bool {
	return len(h.nodeTargets) > 0 || h.routerAddr != ""
}

// Start launches the periodic background scraper until ctx is cancelled.
func (h *metricsHub) Start(ctx context.Context, interval time.Duration) {
	if !h.configured() {
		return
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}
	go func() {
		h.ScrapeOnce(ctx)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				h.ScrapeOnce(ctx)
			}
		}
	}()
}

// ScrapeOnce fetches /metrics from every configured node and /metrics +
// /router/status from the router in parallel.
func (h *metricsHub) ScrapeOnce(ctx context.Context) {
	if !h.configured() {
		return
	}
	now := time.Now()
	var wg sync.WaitGroup

	for _, t := range h.nodeTargets {
		wg.Add(1)
		go func(target MetricTarget) {
			defer wg.Done()
			raw, err := h.fetchProm(ctx, target.Addr+"/metrics", now)
			h.mu.Lock()
			defer h.mu.Unlock()
			ts := h.nodes[target.ID]
			if ts == nil {
				return
			}
			applyScrape(ts, raw, err, now)
		}(t)
	}

	if h.routerAddr != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			raw, metricsErr := h.fetchProm(ctx, h.routerAddr+"/metrics", now)
			statusSnap, statusErr := h.fetchRouterStatus(ctx, h.routerAddr+"/router/status")

			h.mu.Lock()
			defer h.mu.Unlock()
			if h.routerSeries != nil {
				err := metricsErr
				if err == nil && statusErr != nil {
					err = statusErr
				}
				applyScrape(h.routerSeries, raw, err, now)
			}
			if statusErr == nil {
				h.routerStatus = statusSnap
			}
		}()
	}

	wg.Wait()
	h.mu.Lock()
	h.collectedAt = now
	h.mu.Unlock()
}

func applyScrape(ts *targetSeries, raw *rawPromState, err error, now time.Time) {
	if err != nil {
		ts.online = false
		ts.lastErr = err.Error()
		return
	}
	ts.online = true
	ts.lastErr = ""
	sample := computeSample(ts.prev, raw, now)
	ts.prev = raw
	ts.history = append(ts.history, sample)
	if len(ts.history) > metricsHistoryCap {
		ts.history = ts.history[len(ts.history)-metricsHistoryCap:]
	}
}

func computeSample(prev, cur *rawPromState, now time.Time) MetricsSample {
	s := MetricsSample{
		TSMs:            now.UnixMilli(),
		LoadedIndexes:   cur.loadedIndexes,
		ChunkStoreBytes: cur.chunkStoreBytes,
		MemAllocBytes:   cur.memAllocBytes,
		Goroutines:      cur.goroutines,
	}
	if prev == nil {
		if cur.durCount > 0 {
			s.AvgMs = (cur.durSumSec / cur.durCount) * 1000
			s.P95Ms = estimateQuantileMs(cur.durBuckets, 0.95)
		}
		return s
	}

	dt := cur.at.Sub(prev.at).Seconds()
	if dt <= 0 {
		dt = 1
	}

	dTotal := cur.totalReqs - prev.totalReqs
	dErr := cur.errorReqs - prev.errorReqs
	if dTotal < 0 {
		// Counter reset after target restart.
		dTotal = cur.totalReqs
		dErr = cur.errorReqs
	}
	if dErr < 0 {
		dErr = 0
	}
	s.QPS = dTotal / dt
	if dTotal > 0 {
		s.ErrorRate = dErr / dTotal
	}

	dCount := cur.durCount - prev.durCount
	dSum := cur.durSumSec - prev.durSumSec
	if dCount < 0 || dSum < 0 {
		// Histogram counter reset after target restart: fall back to current
		// cumulative totals and buckets so the first post-restart sample does
		// not report a bogus 0 ms latency alongside positive QPS.
		if cur.durCount > 0 && cur.durSumSec >= 0 {
			s.AvgMs = (cur.durSumSec / cur.durCount) * 1000
			s.P95Ms = estimateQuantileMs(cur.durBuckets, 0.95)
		}
		return s
	}
	if dCount > 0 && dSum >= 0 {
		s.AvgMs = (dSum / dCount) * 1000
		deltaBuckets := make(map[float64]float64, len(cur.durBuckets))
		for le, c := range cur.durBuckets {
			diff := c - prev.durBuckets[le]
			if diff < 0 {
				diff = c
			}
			deltaBuckets[le] = diff
		}
		s.P95Ms = estimateQuantileMs(deltaBuckets, 0.95)
	}
	return s
}

func estimateQuantileMs(buckets map[float64]float64, q float64) float64 {
	if len(buckets) == 0 {
		return 0
	}
	type pair struct {
		le    float64
		count float64
	}
	pairs := make([]pair, 0, len(buckets))
	var total float64
	for le, c := range buckets {
		if math.IsInf(le, 1) {
			total = c
		}
		pairs = append(pairs, pair{le: le, count: c})
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].le < pairs[j].le })
	if total <= 0 {
		total = pairs[len(pairs)-1].count
	}
	if total <= 0 {
		return 0
	}

	target := total * q
	var prevLe, prevCount float64
	for _, p := range pairs {
		if math.IsInf(p.le, 1) {
			return prevLe * 1000
		}
		if p.count >= target {
			span := p.count - prevCount
			if span <= 0 {
				return p.le * 1000
			}
			frac := (target - prevCount) / span
			return (prevLe + (p.le-prevLe)*frac) * 1000
		}
		prevLe = p.le
		prevCount = p.count
	}
	return prevLe * 1000
}

func (h *metricsHub) fetchProm(ctx context.Context, url string, now time.Time) (*rawPromState, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return parsePromText(resp.Body, now)
}

func (h *metricsHub) fetchRouterStatus(ctx context.Context, url string) (*router.StatusSnapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var snap router.StatusSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

// parsePromText extracts Stratum's core metrics from Prometheus text format.
func parsePromText(r io.Reader, now time.Time) (*rawPromState, error) {
	state := &rawPromState{
		at:         now,
		durBuckets: make(map[float64]float64),
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, val, ok := parsePromLine(line)
		if !ok {
			continue
		}
		switch name {
		case "stratum_grpc_requests_total":
			state.totalReqs += val
			if code := extractLabel(labels, "code"); code != "" && code != "OK" {
				state.errorReqs += val
			}
		case "stratum_grpc_duration_seconds_sum":
			state.durSumSec += val
		case "stratum_grpc_duration_seconds_count":
			state.durCount += val
		case "stratum_grpc_duration_seconds_bucket":
			leStr := extractLabel(labels, "le")
			if leStr == "+Inf" {
				state.durBuckets[math.Inf(1)] += val
			} else if le, err := strconv.ParseFloat(leStr, 64); err == nil {
				state.durBuckets[le] += val
			}
		case "stratum_loaded_indexes":
			state.loadedIndexes = int64(val)
		case "stratum_chunk_store_bytes":
			state.chunkStoreBytes = int64(val)
		case "go_memstats_alloc_bytes":
			state.memAllocBytes = int64(val)
		case "go_goroutines":
			state.goroutines = int64(val)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return state, nil
}

func parsePromLine(line string) (name, labels string, val float64, ok bool) {
	var rest string
	if braceOpen := strings.IndexByte(line, '{'); braceOpen >= 0 {
		braceClose := strings.IndexByte(line[braceOpen:], '}')
		if braceClose < 0 {
			return "", "", 0, false
		}
		name = line[:braceOpen]
		labels = line[braceOpen+1 : braceOpen+braceClose]
		rest = strings.TrimSpace(line[braceOpen+braceClose+1:])
	} else {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return "", "", 0, false
		}
		name = fields[0]
		rest = fields[1]
	}

	valFields := strings.Fields(rest)
	if len(valFields) == 0 {
		return "", "", 0, false
	}
	v, err := strconv.ParseFloat(valFields[0], 64)
	if err != nil || math.IsNaN(v) {
		return "", "", 0, false
	}
	return name, labels, v, true
}

func extractLabel(labels, key string) string {
	needle := key + `="`
	idx := strings.Index(labels, needle)
	if idx < 0 {
		return ""
	}
	start := idx + len(needle)
	end := strings.IndexByte(labels[start:], '"')
	if end < 0 {
		return ""
	}
	return labels[start : start+end]
}

// Snapshot returns a JSON-ready copy of the collected cluster metrics.
func (h *metricsHub) Snapshot() ClusterMetricsSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()

	snap := ClusterMetricsSnapshot{
		Configured: h.configured(),
		Nodes:      make([]NodeMetricsSnapshot, 0, len(h.nodeTargets)),
		Router: RouterMetricsSnapshot{
			Configured: h.routerAddr != "",
			Addr:       h.routerAddr,
			History:    []MetricsSample{},
		},
	}
	if !h.collectedAt.IsZero() {
		snap.CollectedAt = h.collectedAt.UTC().Format(time.RFC3339)
	}

	for _, t := range h.nodeTargets {
		ts := h.nodes[t.ID]
		if ts == nil {
			continue
		}
		hist := make([]MetricsSample, len(ts.history))
		copy(hist, ts.history)
		var cur *MetricsSample
		if len(hist) > 0 {
			c := hist[len(hist)-1]
			cur = &c
		}
		snap.Nodes = append(snap.Nodes, NodeMetricsSnapshot{
			ID:      ts.id,
			Addr:    ts.addr,
			Online:  ts.online,
			Error:   ts.lastErr,
			Current: cur,
			History: hist,
		})
	}

	if h.routerSeries != nil {
		hist := make([]MetricsSample, len(h.routerSeries.history))
		copy(hist, h.routerSeries.history)
		var cur *MetricsSample
		if len(hist) > 0 {
			c := hist[len(hist)-1]
			cur = &c
		}
		snap.Router.Online = h.routerSeries.online
		snap.Router.Error = h.routerSeries.lastErr
		snap.Router.Current = cur
		snap.Router.History = hist
		if h.routerStatus != nil {
			copied := *h.routerStatus
			snap.Router.Status = &copied
		}
	}

	return snap
}
