package chunkstore

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	vecstorepb "stratum/api/proto/vecstore"
)

var sf16CRC = crc32.MakeTable(crc32.Castagnoli)

// ValidateSF16 checks the record without converting any components to float32.
func ValidateSF16(b []byte) (uint32, error) {
	if len(b) < 14 || string(b[:4]) != "SF16" {
		return 0, fmt.Errorf("invalid SF16 header")
	}
	dim := binary.LittleEndian.Uint32(b[4:])
	if dim > 65536 || len(b) != 12+2*int(dim) {
		return 0, fmt.Errorf("invalid SF16 length")
	}
	end := len(b) - 4
	if crc32.Checksum(b[:end], sf16CRC) != binary.LittleEndian.Uint32(b[end:]) {
		return 0, fmt.Errorf("SF16 checksum mismatch")
	}
	for i := 9; i < end; i += 2 {
		if b[i]&0x7c == 0x7c {
			return 0, fmt.Errorf("nonfinite SF16 component")
		}
	}
	return dim, nil
}

func (s *VecstoreChunkStore) WriteEncoded(ctx context.Context, kbID, chunkID string, value []byte) error {
	_, err := s.client.WriteEncoded(ctx, &vecstorepb.WriteEncodedRequest{Key: []byte(encodeKey(kbID, chunkID)), Value: value})
	if err != nil {
		return fmt.Errorf("chunkstore: WriteEncoded(%s,%s): %w", kbID, chunkID, err)
	}
	return nil
}
