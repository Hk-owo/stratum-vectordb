package router

import (
	"testing"
	"time"
)

func BenchmarkBreaker_AllowAndRecord(b *testing.B) {
	b.Run("closed_serial", func(b *testing.B) {
		br := newBreaker(defaultBreakerConfig)
		now := time.Now()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !br.allow(now) {
				b.Fatal("expected closed breaker to allow")
			}
			br.record(now, true)
		}
	})

	b.Run("closed_parallel", func(b *testing.B) {
		br := newBreaker(defaultBreakerConfig)
		now := time.Now()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if br.allow(now) {
					br.record(now, true)
				}
			}
		})
	})
}
