package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"stratum/internal/router"
	"stratum/service"
)

func TestRouterMetricsAndStatusEndpoints(t *testing.T) {
	rt, err := router.NewRouter(router.Config{
		Addrs:        []string{"127.0.0.1:17000"},
		StorageAddrs: []string{"127.0.0.1:17011", "127.0.0.1:17012"},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer rt.Close()

	mux := newRouterMetricsMux(rt, service.NewRPCMetrics())

	// 1. /metrics returns Prometheus text with router breaker and inflight gauges.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "stratum_router_breaker_open") {
		t.Fatalf("/metrics missing stratum_router_breaker_open")
	}
	if !strings.Contains(body, "stratum_router_inflight_requests") {
		t.Fatalf("/metrics missing stratum_router_inflight_requests")
	}

	// 2. /router/status returns JSON StatusSnapshot.
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/router/status", http.NoBody))
	if rec2.Code != http.StatusOK {
		t.Fatalf("/router/status status = %d, want 200", rec2.Code)
	}
	var snap router.StatusSnapshot
	if err := json.Unmarshal(rec2.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal /router/status: %v", err)
	}
	if len(snap.ControlNodes) != 1 || len(snap.StorageNodes) != 2 {
		t.Fatalf("unexpected status snapshot: %+v", snap)
	}
}
