package main

import (
	"testing"

	"stratum/internal/index"
)

func TestMetricsRegistry_ExposesIndexBuildMetrics(t *testing.T) {
	reg := metricsRegistry(nodeMetricsSource{
		IndexBuildMetrics: func() index.BuildMetricsSnapshot {
			return index.BuildMetricsSnapshot{
				BuildsOKTotal:    7,
				BuildsErrorTotal: 2,
				CircuitOpen:      1,
			}
		},
	})
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var gotOK, gotErr, gotOpen float64
	var seenOK, seenErr, seenOpen bool
	for _, mf := range families {
		switch mf.GetName() {
		case "stratum_index_builds_total":
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "result" && lp.GetValue() == "ok" {
						gotOK, seenOK = m.GetCounter().GetValue(), true
					}
					if lp.GetName() == "result" && lp.GetValue() == "err" {
						gotErr, seenErr = m.GetCounter().GetValue(), true
					}
				}
			}
		case "stratum_index_build_circuit_open":
			if len(mf.GetMetric()) > 0 {
				gotOpen, seenOpen = mf.GetMetric()[0].GetGauge().GetValue(), true
			}
		}
	}
	if !seenOK || gotOK != 7 {
		t.Fatalf("stratum_index_builds_total{result=ok} = (%v, %v), want (7, true)", gotOK, seenOK)
	}
	if !seenErr || gotErr != 2 {
		t.Fatalf("stratum_index_builds_total{result=err} = (%v, %v), want (2, true)", gotErr, seenErr)
	}
	if !seenOpen || gotOpen != 1 {
		t.Fatalf("stratum_index_build_circuit_open = (%v, %v), want (1, true)", gotOpen, seenOpen)
	}
}
