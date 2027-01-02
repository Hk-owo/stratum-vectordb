package router

import (
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkBreaker_AllowAndRecord(b *testing.B) {
	// Advance synthetic time by 10ms per op over a 1s window so steady-state
	// window occupancy stays bounded at ~100 samples instead of growing O(b.N).
	cfg := defaultBreakerConfig
	cfg.window = time.Second
	const step = 10 * time.Millisecond
	const warmupOps = 120

	b.Run("closed_serial_steady_window", func(b *testing.B) {
		br := newBreaker(cfg)
		now := time.Now()
		for i := 0; i < warmupOps; i++ {
			now = now.Add(step)
			_ = br.allow(now)
			br.record(now, true)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			now = now.Add(step)
			if !br.allow(now) {
				b.Fatal("expected closed breaker to allow")
			}
			br.record(now, true)
		}
	})

	b.Run("closed_parallel_steady_window", func(b *testing.B) {
		br := newBreaker(cfg)
		base := time.Now()
		for i := 0; i < warmupOps; i++ {
			t := base.Add(time.Duration(i) * step)
			_ = br.allow(t)
			br.record(t, true)
		}
		var tick atomic.Int64
		tick.Store(warmupOps)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				t := base.Add(time.Duration(tick.Add(1)) * step)
				if br.allow(t) {
					br.record(t, true)
				}
			}
		})
	})
}
