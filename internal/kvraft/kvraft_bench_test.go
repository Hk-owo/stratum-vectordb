package kvraft

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"stratum/internal/kvstorage"
	"stratum/testutil"
)

func BenchmarkSingleNode_ProposeCommit(b *testing.B) {
	transport := NewTransport(nil)
	applyCh := make(chan ApplyMsg, 1024)
	persister := kvstorage.NewPersister(filepath.Join(b.TempDir(), "raft-bench"))
	rf, err := NewRaft(1, transport, applyCh, persister,
		WithElectionTimeoutRange(30*time.Millisecond, 60*time.Millisecond),
		WithHeartbeatInterval(15*time.Millisecond),
	)
	if err != nil {
		b.Fatalf("NewRaft: %v", err)
	}
	defer rf.Stop()
	rf.Run()

	if !testutil.Eventually(3*time.Second, rf.IsLeader) {
		b.Fatal("single node never became leader")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for msg := range applyCh {
			if msg.IsSnapshot {
				rf.Snapshot(msg.SnapshotIndex, nil)
				rf.ResetSnapshotting()
			}
		}
	}()

	cmd := []byte(`{"op":"create_version","kb_id":"kb-bench","parent":0}`)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := rf.Propose(ctx, cmd); err != nil {
			b.Fatalf("Propose: %v", err)
		}
	}
	b.StopTimer()
	rf.Stop()
	close(applyCh)
	<-done
}
