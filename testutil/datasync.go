package testutil

import (
	"net"
	"testing"

	"google.golang.org/grpc"

	pb "stratum/api/proto/stratum"
)

// ServeDataSync binds a real loopback endpoint and stops it before the
// underlying stores registered by the caller are closed.
func ServeDataSync(t testing.TB, handler pb.DataSyncServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterDataSyncServiceServer(srv, handler)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-done; err != nil && err != grpc.ErrServerStopped {
			t.Errorf("DataSync Serve: %v", err)
		}
	})
	return lis.Addr().String()
}
