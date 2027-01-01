package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func buildTestSF16(halfBits ...uint16) []byte {
	b := make([]byte, 0, 12+2*len(halfBits))
	b = append(b, "SF16"...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(halfBits)))
	for _, h := range halfBits {
		b = binary.LittleEndian.AppendUint16(b, h)
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, sf16CRC))
}

func TestValidateSF16(t *testing.T) {
	// 1.0 (0x3c00), -2.0 (0xc000), 0.0 (0x0000), smallest subnormal 2^-24 (0x0001)
	valid := buildTestSF16(0x3c00, 0xc000, 0x0000, 0x0001)
	dim, err := ValidateSF16(valid)
	if err != nil {
		t.Fatalf("ValidateSF16(valid): %v", err)
	}
	if dim != 4 {
		t.Fatalf("dim = %d, want 4", dim)
	}

	t.Run("rejects short or bad magic", func(t *testing.T) {
		if _, err := ValidateSF16([]byte("SF16")); err == nil {
			t.Fatal("expected error for short payload")
		}
		badMagic := append([]byte(nil), valid...)
		badMagic[0] = 'X'
		if _, err := ValidateSF16(badMagic); err == nil {
			t.Fatal("expected error for bad magic")
		}
	})

	t.Run("rejects length mismatch and dim above 65536", func(t *testing.T) {
		truncated := append([]byte(nil), valid[:len(valid)-2]...)
		if _, err := ValidateSF16(truncated); err == nil {
			t.Fatal("expected error for truncated payload")
		}
		hugeDim := append([]byte(nil), valid...)
		binary.LittleEndian.PutUint32(hugeDim[4:], 65537)
		if _, err := ValidateSF16(hugeDim); err == nil {
			t.Fatal("expected error for dim > 65536")
		}
	})

	t.Run("rejects checksum mismatch", func(t *testing.T) {
		corrupt := append([]byte(nil), valid...)
		corrupt[len(corrupt)-1] ^= 0xff
		if _, err := ValidateSF16(corrupt); err == nil {
			t.Fatal("expected error for checksum mismatch")
		}
	})

	t.Run("rejects nonfinite components", func(t *testing.T) {
		for _, bits := range []uint16{0x7c00, 0xfc00, 0x7e00} { // +Inf, -Inf, NaN
			if _, err := ValidateSF16(buildTestSF16(0x3c00, bits)); err == nil {
				t.Fatalf("expected error for nonfinite half 0x%04x", bits)
			}
		}
	})
}

func TestMockChunkStore_WriteEncoded(t *testing.T) {
	ctx := context.Background()
	s := NewMockChunkStore()

	// 1.0, -2.0, 0.0, subnormal 2^-24, negative subnormal -2^-24
	payload := buildTestSF16(0x3c00, 0xc000, 0x0000, 0x0001, 0x8001)
	if err := s.WriteEncoded(ctx, "kb1", "c1", payload); err != nil {
		t.Fatalf("WriteEncoded: %v", err)
	}
	got, err := s.Read("kb1", "c1")
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	want := []float32{1.0, -2.0, 0.0, float32(math.Ldexp(1, -24)), -float32(math.Ldexp(1, -24))}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got[%d] = %g, want %g", i, got[i], want[i])
		}
	}

	if err := s.WriteEncoded(ctx, "kb1", "bad", []byte("not-sf16")); err == nil {
		t.Fatal("expected error for invalid SF16")
	}
}

func TestVecstoreChunkStore_WriteEncoded_InProcess(t *testing.T) {
	ctx := context.Background()
	srv := newFakeChunkStorageService()
	store := newInProcessChunkStore(t, srv)

	payload := buildTestSF16(0x3c00, 0x4000)
	if err := store.WriteEncoded(ctx, "kb1", "c1", payload); err != nil {
		t.Fatalf("WriteEncoded: %v", err)
	}
	srv.mu.Lock()
	stored := srv.encoded[EncodeKey("kb1", "c1")]
	srv.mu.Unlock()
	if !bytes.Equal(stored, payload) {
		t.Fatalf("stored payload mismatch: got %x, want %x", stored, payload)
	}

	srv.writeErr = status.Error(codes.Internal, "disk full")
	if err := store.WriteEncoded(ctx, "kb1", "c2", payload); err == nil {
		t.Fatal("expected error from WriteEncoded when server fails")
	}
}
