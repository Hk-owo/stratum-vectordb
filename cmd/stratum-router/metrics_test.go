package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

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

	// 3. Nil router and nil rpcMetrics remain safe.
	nilMux := newRouterMetricsMux(nil, nil)
	recNil := httptest.NewRecorder()
	nilMux.ServeHTTP(recNil, httptest.NewRequest(http.MethodGet, "/router/status", http.NoBody))
	if recNil.Code != http.StatusOK {
		t.Fatalf("nil router /router/status = %d, want 200", recNil.Code)
	}
}

func TestStartRouterMetricsServer(t *testing.T) {
	logger := zap.NewNop()

	// Empty addr disables the server.
	srv, err := startRouterMetricsServer("", logger, nil, nil)
	if err != nil || srv != nil {
		t.Fatalf("empty addr = (%v, %v), want (nil, nil)", srv, err)
	}

	// Invalid addr returns a listen error.
	if _, err := startRouterMetricsServer("127.0.0.1:-1", logger, nil, nil); err == nil {
		t.Fatal("expected error for invalid listen addr")
	}

	rt, err := router.NewRouter(router.Config{
		Addrs: []string{"127.0.0.1:17000"},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer rt.Close()

	srv, err = startRouterMetricsServer("127.0.0.1:0", logger, rt, service.NewRPCMetrics())
	if err != nil || srv == nil {
		t.Fatalf("startRouterMetricsServer: srv=%v err=%v", srv, err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	resp, err := http.Get("http://" + srv.Addr + "/router/status")
	if err != nil {
		t.Fatalf("GET /router/status: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("read body: %v", err)
	}
}

type fakeSnapshotter struct {
	snap router.StatusSnapshot
}

func (f fakeSnapshotter) StatusSnapshot() router.StatusSnapshot { return f.snap }

func TestRouterBreakerCollectorAllThreeStates(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(newRouterBreakerCollector(fakeSnapshotter{
		snap: router.StatusSnapshot{
			ControlNodes: []router.UpstreamNodeStatus{
				{Addr: "ctrl-closed", Layer: "control", BreakerState: "closed", Inflight: 1},
				{Addr: "ctrl-half", Layer: "control", BreakerState: "half-open", Inflight: 2},
			},
			StorageNodes: []router.UpstreamNodeStatus{
				{Addr: "stor-open", Layer: "storage", BreakerState: "open", Inflight: 0},
			},
			OpenBreakers: 1,
		},
	}))

	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(
		rec, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody),
	)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	lines := make(map[string]bool)
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		lines[strings.TrimSpace(line)] = true
	}
	for _, want := range []string{
		`stratum_router_breaker_open{addr="ctrl-closed",layer="control"} 0`,
		`stratum_router_breaker_open{addr="ctrl-half",layer="control"} 0.5`,
		`stratum_router_breaker_open{addr="stor-open",layer="storage"} 1`,
		`stratum_router_inflight_requests{addr="ctrl-half",layer="control"} 2`,
	} {
		if !lines[want] {
			t.Fatalf("metrics output missing exact line %q:\n%s", want, rec.Body.String())
		}
	}
}
