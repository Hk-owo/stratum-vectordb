package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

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
