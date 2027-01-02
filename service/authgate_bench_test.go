package service

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"stratum/internal/authmeta"
)

func incomingStampedContext(signer *authmeta.Signer) context.Context {
	outCtx := signer.Stamp(context.Background())
	md, _ := metadata.FromOutgoingContext(outCtx)
	return metadata.NewIncomingContext(context.Background(), md)
}

func BenchmarkUnaryAuthGate(b *testing.B) {
	signer := authmeta.NewSigner([]byte("stratum-benchmark-hmac-secret-key-32b"), 5*time.Minute)
	interceptor := UnaryAuthGate(true, signer)
	info := &grpc.UnaryServerInfo{FullMethod: "/stratum.QueryService/Query"}
	noopHandler := func(_ context.Context, _ any) (any, error) { return nil, nil }

	b.Run("stamp_and_verify/serial", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ctx := incomingStampedContext(signer)
			if _, err := interceptor(ctx, nil, info, noopHandler); err != nil {
				b.Fatalf("UnaryAuthGate: %v", err)
			}
		}
	})

	b.Run("verify_only/parallel", func(b *testing.B) {
		ctx := incomingStampedContext(signer)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := interceptor(ctx, nil, info, noopHandler); err != nil {
					b.Errorf("UnaryAuthGate: %v", err)
					return
				}
			}
		})
	})
}
