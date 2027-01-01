package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestLoadConfig_CompactorKnobs pins the canonical §8.6(d) compactor config
// surface (compact_* keys) and confirms they reach Config.
func TestLoadConfig_CompactorKnobs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	content := "index_manager:\n" +
		"  compact_enabled: true\n" +
		"  serving_replica_min: 3\n" +
		"  graph_rebuild_ratio: 0.6\n" +
		"  compact_ratio_threshold: 0.35\n" +
		"  compact_sweep_interval_ms: 2500\n" +
		"  build_concurrency: 3\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}

	if !cfg.IndexCompactEnabled {
		t.Error("IndexCompactEnabled = false, want true (compact_enabled: true)")
	}
	if cfg.IndexServingReplicaMin != 3 {
		t.Errorf("IndexServingReplicaMin = %d, want 3", cfg.IndexServingReplicaMin)
	}
	if cfg.IndexCompactGraphRebuildRatio != 0.6 {
		t.Errorf("IndexCompactGraphRebuildRatio = %v, want 0.6", cfg.IndexCompactGraphRebuildRatio)
	}
	if cfg.IndexCompactRatioThreshold != 0.35 {
		t.Errorf("IndexCompactRatioThreshold = %v, want 0.35", cfg.IndexCompactRatioThreshold)
	}
	if cfg.IndexCompactSweepInterval != 2500*time.Millisecond {
		t.Errorf("IndexCompactSweepInterval = %v, want 2.5s", cfg.IndexCompactSweepInterval)
	}
	if cfg.IndexBuildConcurrency != 3 {
		t.Errorf("IndexBuildConcurrency = %d, want 3", cfg.IndexBuildConcurrency)
	}
}

// TestLoadConfig_LegacyGCAliases pins backward-compatible parsing of legacy
// gc_* YAML keys and verifies canonical compact_* keys take precedence.
func TestLoadConfig_LegacyGCAliases(t *testing.T) {
	dir := t.TempDir()

	// Legacy keys alone still work.
	legacyPath := filepath.Join(dir, "legacy.yaml")
	legacy := "index_manager:\n" +
		"  gc_enabled: false\n" +
		"  gc_ratio_threshold: 0.4\n" +
		"  gc_sweep_interval_ms: 4000\n"
	if err := os.WriteFile(legacyPath, []byte(legacy), 0o644); err != nil {
		t.Fatalf("write legacy config: %v", err)
	}
	cfg, err := loadConfig(legacyPath)
	if err != nil {
		t.Fatalf("loadConfig(legacy): %v", err)
	}
	if cfg.IndexCompactEnabled {
		t.Error("IndexCompactEnabled = true, want false (legacy gc_enabled: false)")
	}
	if cfg.IndexCompactRatioThreshold != 0.4 {
		t.Errorf("IndexCompactRatioThreshold = %v, want 0.4", cfg.IndexCompactRatioThreshold)
	}
	if cfg.IndexCompactSweepInterval != 4000*time.Millisecond {
		t.Errorf("IndexCompactSweepInterval = %v, want 4s", cfg.IndexCompactSweepInterval)
	}

	// Canonical compact_* overrides legacy gc_* when both are present.
	bothPath := filepath.Join(dir, "both.yaml")
	both := "index_manager:\n" +
		"  gc_enabled: false\n" +
		"  compact_enabled: true\n" +
		"  gc_ratio_threshold: 0.4\n" +
		"  compact_ratio_threshold: 0.45\n" +
		"  gc_sweep_interval_ms: 4000\n" +
		"  compact_sweep_interval_ms: 1500\n"
	if err := os.WriteFile(bothPath, []byte(both), 0o644); err != nil {
		t.Fatalf("write both config: %v", err)
	}
	cfg, err = loadConfig(bothPath)
	if err != nil {
		t.Fatalf("loadConfig(both): %v", err)
	}
	if !cfg.IndexCompactEnabled {
		t.Error("IndexCompactEnabled = false, want true (compact_enabled overrides gc_enabled)")
	}
	if cfg.IndexCompactRatioThreshold != 0.45 {
		t.Errorf("IndexCompactRatioThreshold = %v, want 0.45", cfg.IndexCompactRatioThreshold)
	}
	if cfg.IndexCompactSweepInterval != 1500*time.Millisecond {
		t.Errorf("IndexCompactSweepInterval = %v, want 1.5s", cfg.IndexCompactSweepInterval)
	}
}

// TestLoadConfig_CompactorDefaultsOnButCanBeTurnedOff pins the 2026-10 default:
// an unconfigured node compacts (gated by serving_replica_min and
// compact_ratio_threshold), while an explicit `compact_enabled: false` (or
// legacy `gc_enabled: false`) restores report-only behaviour.
func TestLoadConfig_CompactorDefaultsOnButCanBeTurnedOff(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("index_manager:\n  lru_capacity: 8\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}

	if !cfg.IndexCompactEnabled {
		t.Error("IndexCompactEnabled = false for a config that never mentioned it; compaction is ON by default since 2026-10")
	}
	if cfg.IndexServingReplicaMin != 0 {
		t.Errorf("IndexServingReplicaMin = %d, want 0 (unset → IndexManager default)", cfg.IndexServingReplicaMin)
	}
	if cfg.IndexCompactGraphRebuildRatio != 0 {
		t.Errorf("IndexCompactGraphRebuildRatio = %v, want 0 (unset → IndexManager default)", cfg.IndexCompactGraphRebuildRatio)
	}
}
