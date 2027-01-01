package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/vecstore"
	"stratum/internal/chunkstore"
)

// Exercise real C++ rounding and three independent RocksDBs. Odd dimensions
// also catch any leftover assumption that payload length is a multiple of four.
func TestSF16ReplicaBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key := chunkstore.EncodeKey("kb", "chunk")
	expected := []byte{'S', 'F', '1', '6', 5, 0, 0, 0, 0, 0x3c, 0, 0x80, 1, 0, 0xff, 0x7b, 0, 0xc0}
	expected = binary.LittleEndian.AppendUint32(expected, crc32.Checksum(expected, crc32.MakeTable(crc32.Castagnoli)))
	var wire []byte
	for hop := 0; hop < 3; hop++ {
		store, err := chunkstore.NewVecstoreChunkStore(startVecstoreServerForTest(t))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if hop == 0 {
			err = store.Write(ctx, "kb", "chunk", []float32{1.0001, float32(math.Copysign(0, -1)), 0x1p-24, 65504, -2})
		} else {
			err = store.WriteEncoded(ctx, "kb", "chunk", wire)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = store.FlushWAL(ctx); err != nil {
			t.Fatal(err)
		}
		resp, err := store.VecstoreClient().ReadEncoded(ctx, &pb.ReadChunkRequest{Key: key})
		if err != nil {
			t.Fatal(err)
		}
		wire = resp.GetValue()
		if dim, err := chunkstore.ValidateSF16(wire); err != nil || dim != 5 || !bytes.Equal(wire, expected) {
			t.Fatalf("hop %d: %x dim=%d err=%v", hop, wire, dim, err)
		}
		corrupt := bytes.Clone(wire)
		corrupt[8] ^= 1
		if err = store.WriteEncoded(ctx, "kb", "chunk", corrupt); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("corrupt record: %v", err)
		}
		read, err := store.VecstoreClient().Read(ctx, &pb.ReadChunkRequest{Key: key})
		if err != nil || len(read.GetVector()) != 5 || read.Vector[0] != 1 || read.Vector[2] != 0x1p-24 {
			t.Fatalf("read after rejected overwrite: %v %v", read, err)
		}
	}
}
