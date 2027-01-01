package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"stratum/internal/router"
	"stratum/service"
)

type statusSnapshotter interface {
	StatusSnapshot() router.StatusSnapshot
}

// routerBreakerCollector exports the station's per-upstream breaker state and
// in-flight load on every Prometheus scrape.
type routerBreakerCollector struct {
	rt          statusSnapshotter
	breakerOpen *prometheus.Desc
	inflight    *prometheus.Desc
}

func newRouterBreakerCollector(rt statusSnapshotter) *routerBreakerCollector {
	return &routerBreakerCollector{
		rt: rt,
		breakerOpen: prometheus.NewDesc(
			"stratum_router_breaker_open",
			"Whether the router circuit breaker for an upstream node is currently open (1=open, 0.5=half-open, 0=closed).",
			[]string{"layer", "addr"},
			nil,
		),
		inflight: prometheus.NewDesc(
			"stratum_router_inflight_requests",
			"Current in-flight requests forwarded by this router to an upstream node.",
			[]string{"layer", "addr"},
			nil,
		),
	}
}

func (c *routerBreakerCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.breakerOpen
	ch <- c.inflight
}

func (c *routerBreakerCollector) Collect(ch chan<- prometheus.Metric) {
	if c.rt == nil {
		return
	}
	snap := c.rt.StatusSnapshot()
	emit := func(nodes []router.UpstreamNodeStatus) {
		for _, n := range nodes {
			var openVal float64
			switch n.BreakerState {
			case "open":
				openVal = 1
			case "half-open":
				openVal = 0.5
			}
			ch <- prometheus.MustNewConstMetric(c.breakerOpen, prometheus.GaugeValue, openVal, n.Layer, n.Addr)
			ch <- prometheus.MustNewConstMetric(c.inflight, prometheus.GaugeValue, float64(n.Inflight), n.Layer, n.Addr)
		}
	}
	emit(snap.ControlNodes)
	emit(snap.StorageNodes)
}

func newRouterMetricsMux(rt *router.Router, rpcMetrics *service.RPCMetrics) *http.ServeMux {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	if rpcMetrics != nil {
		for _, col := range rpcMetrics.Collectors() {
			reg.MustRegister(col)
		}
	}
	if rt != nil {
		reg.MustRegister(newRouterBreakerCollector(rt))
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /router/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if rt == nil {
			_ = json.NewEncoder(w).Encode(router.StatusSnapshot{})
			return
		}
		_ = json.NewEncoder(w).Encode(rt.StatusSnapshot())
	})
	return mux
}

// startRouterMetricsServer serves /metrics and /router/status when addr is set.
func startRouterMetricsServer(addr string, logger *zap.Logger, rt *router.Router, rpcMetrics *service.RPCMetrics) (*http.Server, error) {
	if addr == "" {
		return nil, nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("router metrics listen %s: %w", addr, err)
	}
	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           newRouterMetricsMux(rt, rpcMetrics),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Warn("router metrics endpoint stopped", zap.Error(serveErr))
		}
	}()
	logger.Info("router metrics endpoint listening",
		zap.String("addr", ln.Addr().String()),
		zap.Strings("paths", []string{"/metrics", "/router/status"}))
	return srv, nil
}
