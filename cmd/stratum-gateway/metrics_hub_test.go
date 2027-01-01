package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"stratum/internal/router"
)

func TestMetricsHubScrapeAndDelta(t *testing.T) {
	var scrapeCount atomic.Int64

	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		n := scrapeCount.Add(1)
		okReqs := n * 100
		errReqs := n * 5
		fmt.Fprintf(w, `
# HELP stratum_grpc_requests_total total
stratum_grpc_requests_total{service="QueryService",method="Query",code="OK"} %d
stratum_grpc_requests_total{service="QueryService",method="Query",code="Unavailable"} %d
stratum_grpc_duration_seconds_bucket{service="QueryService",method="Query",le="0.01"} %d
stratum_grpc_duration_seconds_bucket{service="QueryService",method="Query",le="0.05"} %d
stratum_grpc_duration_seconds_bucket{service="QueryService",method="Query",le="+Inf"} %d
stratum_grpc_duration_seconds_sum{service="QueryService",method="Query"} %f
stratum_grpc_duration_seconds_count{service="QueryService",method="Query"} %d
stratum_loaded_indexes 7
stratum_chunk_store_bytes 1048576
go_memstats_alloc_bytes 2097152
go_goroutines 42
`, okReqs, errReqs, n*80, n*100, n*105, float64(n)*2.1, n*105)
	}))
	defer nodeSrv.Close()

	routerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			_, _ = w.Write([]byte("go_goroutines 18\ngo_memstats_alloc_bytes 512000\n"))
		case "/router/status":
			_ = json.NewEncoder(w).Encode(router.StatusSnapshot{
				Timestamp:    "2027-01-01T20:00:00Z",
				OpenBreakers: 1,
				ControlNodes: []router.UpstreamNodeStatus{
					{Addr: "127.0.0.1:7000", Layer: "control", BreakerState: "closed", Inflight: 1},
				},
				StorageNodes: []router.UpstreamNodeStatus{
					{Addr: "127.0.0.1:7011", Layer: "storage", BreakerState: "open", WindowFailures: 5, WindowTotal: 5},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer routerSrv.Close()

	hub := newMetricsHub([]MetricTarget{{ID: "node-1", Addr: nodeSrv.URL}}, routerSrv.URL)
	hub.ScrapeOnce(context.Background())
	hub.ScrapeOnce(context.Background())

	snap := hub.Snapshot()
	if !snap.Configured {
		t.Fatal("expected Configured = true")
	}
	if len(snap.Nodes) != 1 || !snap.Nodes[0].Online {
		t.Fatalf("expected 1 online node, got %+v", snap.Nodes)
	}
	n := snap.Nodes[0]
	if len(n.History) != 2 || n.Current == nil {
		t.Fatalf("expected 2 history samples, got %d", len(n.History))
	}
	if n.Current.LoadedIndexes != 7 || n.Current.Goroutines != 42 || n.Current.ChunkStoreBytes != 1048576 {
		t.Fatalf("unexpected current gauges: %+v", n.Current)
	}
	if n.Current.ErrorRate <= 0 || n.Current.P95Ms <= 0 {
		t.Fatalf("expected positive error rate and P95 latency, got %+v", n.Current)
	}
	if !snap.Router.Configured || !snap.Router.Online || snap.Router.Status == nil {
		t.Fatalf("expected router status, got %+v", snap.Router)
	}
	if snap.Router.Status.OpenBreakers != 1 {
		t.Fatalf("OpenBreakers = %d, want 1", snap.Router.Status.OpenBreakers)
	}
}

func TestParseNodeMetricsFlagAndBuildFromConfig(t *testing.T) {
	if got := parseNodeMetricsFlag("  "); len(got) != 0 {
		t.Fatalf("empty flag = %+v, want empty", got)
	}

	got := parseNodeMetricsFlag("nodeA=127.0.0.1:9091, , http://127.0.0.1:9092/")
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2: %+v", len(got), got)
	}
	if got[0].ID != "nodeA" || got[0].Addr != "127.0.0.1:9091" {
		t.Fatalf("got[0] = %+v", got[0])
	}
	if got[1].ID != "node-3" || got[1].Addr != "http://127.0.0.1:9092/" {
		t.Fatalf("got[1] = %+v", got[1])
	}

	cfg := &OpsConfig{
		RouterMetricsAddr: "127.0.0.1:9099",
		Cluster: []ClusterNode{
			{ID: 1, MetricsAddr: "127.0.0.1:9091"},
			{ID: 2, MetricsAddr: ""},
		},
	}
	hub := buildMetricsHubFromConfig("", "", cfg)
	snap := hub.Snapshot()
	if !snap.Configured || len(snap.Nodes) != 1 || snap.Nodes[0].ID != "node-1" {
		t.Fatalf("fallback from config unexpected: %+v", snap)
	}
	if !snap.Router.Configured || snap.Router.Addr != "http://127.0.0.1:9099" {
		t.Fatalf("router addr from config unexpected: %+v", snap.Router)
	}

	// CLI flags override config.
	hubOverride := buildMetricsHubFromConfig("n9=127.0.0.1:9999", "https://router:9100/", cfg)
	snap2 := hubOverride.Snapshot()
	if len(snap2.Nodes) != 1 || snap2.Nodes[0].ID != "n9" || snap2.Router.Addr != "https://router:9100" {
		t.Fatalf("CLI override unexpected: %+v", snap2)
	}

	// Empty targets are skipped.
	emptyHub := newMetricsHub([]MetricTarget{{ID: "", Addr: "  "}, {ID: "", Addr: "127.0.0.1:9101"}}, "")
	if len(emptyHub.nodeTargets) != 1 || emptyHub.nodeTargets[0].ID != "http://127.0.0.1:9101" {
		t.Fatalf("unexpected emptyHub targets: %+v", emptyHub.nodeTargets)
	}
}

func TestComputeSampleCounterResetAndHistoryCap(t *testing.T) {
	t0 := time.Now()
	prev := &rawPromState{
		at:        t0,
		totalReqs: 100,
		errorReqs: 10,
		durCount:  100,
		durSumSec: 2.0,
		durBuckets: map[float64]float64{
			0.01:        50,
			0.05:        95,
			math.Inf(1): 100,
		},
	}
	// Simulate target restart: counters dropped to smaller values.
	cur := &rawPromState{
		at:        t0.Add(5 * time.Second),
		totalReqs: 10,
		errorReqs: 1,
		durCount:  10,
		durSumSec: 0.2,
		durBuckets: map[float64]float64{
			0.01:        5,
			0.05:        10,
			math.Inf(1): 10,
		},
	}
	sample := computeSample(prev, cur, cur.at)
	if sample.QPS != 2 {
		t.Fatalf("QPS = %v, want 2", sample.QPS)
	}
	if sample.AvgMs < 19.9 || sample.AvgMs > 20.1 {
		t.Fatalf("AvgMs = %v, want ~20ms after reset", sample.AvgMs)
	}
	if sample.P95Ms <= 0 {
		t.Fatalf("P95Ms = %v, want > 0 after reset", sample.P95Ms)
	}

	// applyScrape error branch and history ring cap.
	ts := &targetSeries{id: "n1", addr: "http://example"}
	applyScrape(ts, nil, errors.New("dial failed"), t0)
	if ts.online || ts.lastErr != "dial failed" {
		t.Fatalf("expected offline with error, got online=%v err=%q", ts.online, ts.lastErr)
	}
	for i := 0; i < metricsHistoryCap+10; i++ {
		applyScrape(ts, &rawPromState{at: t0.Add(time.Duration(i) * time.Second)}, nil, t0.Add(time.Duration(i)*time.Second))
	}
	if len(ts.history) != metricsHistoryCap {
		t.Fatalf("history len = %d, want %d", len(ts.history), metricsHistoryCap)
	}
}

func TestMetricsHubEdgeCasesAndStartAndOpsHandler(t *testing.T) {
	// estimateQuantileMs edge cases.
	if v := estimateQuantileMs(nil, 0.95); v != 0 {
		t.Fatalf("empty buckets = %v, want 0", v)
	}
	if v := estimateQuantileMs(map[float64]float64{0.01: 0, math.Inf(1): 0}, 0.95); v != 0 {
		t.Fatalf("zero buckets = %v, want 0", v)
	}
	if v := estimateQuantileMs(map[float64]float64{0.01: 1, math.Inf(1): 10}, 0.95); v != 10 {
		t.Fatalf("tail +Inf bucket = %v, want 10ms", v)
	}

	// parsePromLine & extractLabel malformed inputs.
	if _, _, _, ok := parsePromLine("broken{no_close 1"); ok {
		t.Fatal("expected parsePromLine failure on unclosed brace")
	}
	if _, _, _, ok := parsePromLine("singlefield"); ok {
		t.Fatal("expected parsePromLine failure on single field")
	}
	if _, _, _, ok := parsePromLine("metric{}"); ok {
		t.Fatal("expected parsePromLine failure on missing value")
	}
	if _, _, _, ok := parsePromLine("metric NaN"); ok {
		t.Fatal("expected parsePromLine failure on NaN")
	}
	if extractLabel(`code="OK`, "code") != "" || extractLabel(`a="b"`, "missing") != "" {
		t.Fatal("extractLabel should return empty on missing or unterminated label")
	}

	// Non-200 HTTP errors and malformed JSON from router/status.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			w.WriteHeader(http.StatusInternalServerError)
		case "/router/status":
			_, _ = w.Write([]byte("{bad-json"))
		}
	}))
	defer errSrv.Close()

	hub := newMetricsHub([]MetricTarget{{ID: "bad-node", Addr: errSrv.URL}}, errSrv.URL)
	// Synchronous ScrapeOnce avoids timing-dependent flakes for HTTP 500 / malformed JSON assertions.
	hub.ScrapeOnce(context.Background())

	snap := hub.Snapshot()
	if len(snap.Nodes) != 1 || snap.Nodes[0].Online || !strings.Contains(snap.Nodes[0].Error, "500") {
		t.Fatalf("expected offline node with HTTP 500, got %+v", snap.Nodes)
	}
	if snap.Router.Online || snap.Router.Error == "" {
		t.Fatalf("expected offline router with error, got %+v", snap.Router)
	}

	// Deterministic wait for Start() background loop using a deadline rather than fixed sleep.
	startHub := newMetricsHub([]MetricTarget{{ID: "bad-node", Addr: errSrv.URL}}, "")
	ctx, cancel := context.WithCancel(context.Background())
	startHub.Start(ctx, 10*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for startHub.Snapshot().CollectedAt == "" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if startHub.Snapshot().CollectedAt == "" {
		t.Fatal("Start() did not complete a scrape before deadline")
	}

	// Unconfigured hub Start/ScrapeOnce are no-ops.
	unconfigured := newMetricsHub(nil, "")
	unconfigured.Start(context.Background(), 0)
	unconfigured.ScrapeOnce(context.Background())

	// opsManager.handleMetrics with nil hub and non-nil hub.
	mgr := &opsManager{}
	recNil := httptest.NewRecorder()
	mgr.handleMetrics(recNil, httptest.NewRequest(http.MethodGet, "/ops/metrics", http.NoBody))
	if recNil.Code != http.StatusOK {
		t.Fatalf("nil hub /ops/metrics = %d, want 200", recNil.Code)
	}

	mgr.metrics = hub
	recSet := httptest.NewRecorder()
	mgr.handleMetrics(recSet, httptest.NewRequest(http.MethodGet, "/ops/metrics", http.NoBody))
	if recSet.Code != http.StatusOK {
		t.Fatalf("set hub /ops/metrics = %d, want 200", recSet.Code)
	}
}

// TestEstimateQuantileMsTable follows Prometheus promql quantile table-driven
// testing patterns to verify bucket interpolation accuracy across edge cases.
func TestEstimateQuantileMsTable(t *testing.T) {
	cases := []struct {
		name    string
		buckets map[float64]float64
		q       float64
		wantMin float64
		wantMax float64
	}{
		{
			name:    "linear interpolation inside middle bucket",
			buckets: map[float64]float64{0.01: 50, 0.05: 100, math.Inf(1): 100},
			q:       0.75, // halfway between 50 and 100 -> 0.03s = 30ms
			wantMin: 29.9,
			wantMax: 30.1,
		},
		{
			name:    "all observations in first bucket",
			buckets: map[float64]float64{0.005: 20, 0.01: 20, math.Inf(1): 20},
			q:       0.95, // 19/20 * 5ms = 4.75ms
			wantMin: 4.7,
			wantMax: 4.8,
		},
		{
			name:    "quantile falls into +Inf bucket clamps to highest finite le",
			buckets: map[float64]float64{0.01: 10, 0.1: 50, math.Inf(1): 100},
			q:       0.95,
			wantMin: 99.9,
			wantMax: 100.1,
		},
		{
			name:    "no +Inf bucket still uses largest bucket as total",
			buckets: map[float64]float64{0.02: 10, 0.04: 20},
			q:       0.5,
			wantMin: 19.9,
			wantMax: 20.1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := estimateQuantileMs(tc.buckets, tc.q)
			if got < tc.wantMin || got > tc.wantMax {
				t.Fatalf("estimateQuantileMs = %v, want in [%v, %v]", got, tc.wantMin, tc.wantMax)
			}
		})
	}
}

func TestParsePromTextScientificAndMultiLabel(t *testing.T) {
	raw := strings.NewReader(`
# TYPE stratum_grpc_requests_total counter
stratum_grpc_requests_total{code="OK",method="Query",service="QueryService"} 1.5e+03 1798806568472
stratum_grpc_requests_total{method="CreateVersion",service="KBService",code="Internal"} 25
stratum_chunk_store_bytes 2.5e+06
go_memstats_alloc_bytes 4.194304e+06
go_goroutines 33
`)
	st, err := parsePromText(raw, time.Now())
	if err != nil {
		t.Fatalf("parsePromText: %v", err)
	}
	if st.totalReqs != 1525 || st.errorReqs != 25 {
		t.Fatalf("reqs = (%v, %v), want (1525, 25)", st.totalReqs, st.errorReqs)
	}
	if st.chunkStoreBytes != 2500000 || st.memAllocBytes != 4194304 || st.goroutines != 33 {
		t.Fatalf("gauges unexpected: %+v", st)
	}
}
