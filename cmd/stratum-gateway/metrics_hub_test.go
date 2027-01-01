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
	ctx, cancel := context.WithCancel(context.Background())
	hub.Start(ctx, 20*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	cancel()

	snap := hub.Snapshot()
	if len(snap.Nodes) != 1 || snap.Nodes[0].Online || !strings.Contains(snap.Nodes[0].Error, "500") {
		t.Fatalf("expected offline node with HTTP 500, got %+v", snap.Nodes)
	}
	if snap.Router.Online || snap.Router.Error == "" {
		t.Fatalf("expected offline router with error, got %+v", snap.Router)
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
