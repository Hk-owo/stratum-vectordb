package sync

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "stratum/api/proto/stratum"
	"stratum/testutil"
)

// stubArtifactReader is the export side of FetchIndexData: it answers with fixed
// bytes, or with an error when the version is meant to be absent.
type stubArtifactReader struct {
	indexData   []byte
	sidecarData []byte
	err         error
}

func (s stubArtifactReader) ReadIndexFiles(string, int64) ([]byte, []byte, error) {
	return s.indexData, s.sidecarData, s.err
}

func TestIndexFetcher(t *testing.T) {
	index := make([]byte, indexChunkSize+1234)
	for i := range index {
		index[i] = byte(i)
	}
	sidecar := []byte("checksum-sidecar")
	for _, tc := range []struct {
		name       string
		reader     IndexArtifactReader
		wantAbsent bool
		code       codes.Code
	}{
		{"round_trip", stubArtifactReader{indexData: index, sidecarData: sidecar}, false, codes.OK},
		{"missing", stubArtifactReader{err: errors.New("not held")}, true, codes.Unknown},
		{"empty", stubArtifactReader{}, true, codes.Unknown},
		{"not_wired", nil, false, codes.Unimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			addr := testutil.ServeDataSync(t, NewNodeHandler(nil, nil, WithNodeIndexReader(tc.reader)))
			got, meta, err := NewIndexFetcher().FetchIndex(ctx, addr, "kb", 7)
			if errors.Is(err, ErrIndexNotExported) != tc.wantAbsent || (!tc.wantAbsent && status.Code(err) != tc.code) {
				t.Fatalf("FetchIndex: %v, want absent=%v code=%s", err, tc.wantAbsent, tc.code)
			}
			if err == nil && (!bytes.Equal(got, index) || !bytes.Equal(meta, sidecar)) {
				t.Fatal("index or sidecar changed in transit")
			}
			if err != nil && (got != nil || meta != nil) {
				t.Fatal("returned data on failure")
			}
		})
	}
}

// Like grpc-go TestMultipleParsing, verify each message boundary separately
// so concatenation cannot hide reordered frames or a missing terminator.
func TestSendIndexArtifact(t *testing.T) {
	for _, size := range []int{1, indexChunkSize - 1, indexChunkSize, indexChunkSize + 1, 2 * indexChunkSize} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			index := bytes.Repeat([]byte{3}, size)
			meta := bytes.Repeat([]byte{7}, indexChunkSize+1)
			index[len(index)-1] = 9
			meta[len(meta)-1] = 11
			frames := 0
			err := sendIndexArtifact(func(c *pb.IndexChunk) error {
				if c.KnowledgeBaseId != "kb" || c.VersionId != 7 {
					t.Fatalf("wrong identity on frame %d", frames)
				}
				frames++
				if c.Last {
					if len(c.Data) != 0 || c.Sidecar || len(index)+len(meta) != 0 {
						t.Fatal("invalid end frame")
					}
					return nil
				}
				if c.Sidecar != (len(meta) > 0) {
					t.Fatalf("sidecar order at frame %d", frames)
				}
				remaining := &index
				if c.Sidecar {
					remaining = &meta
				}
				n := min(len(*remaining), indexChunkSize)
				if n == 0 || !bytes.Equal(c.Data, (*remaining)[:n]) {
					t.Fatalf("frame %d: got %d bytes, want %d", frames, len(c.Data), n)
				}
				*remaining = (*remaining)[n:]
				return nil
			}, "kb", 7, index, meta)
			if want := 3 + (size+indexChunkSize-1)/indexChunkSize; err != nil || frames != want {
				t.Fatalf("frames=%d, want %d, err=%v", frames, want, err)
			}
		})
	}
}

type interruptedExport struct {
	pb.UnimplementedDataSyncServiceServer
}

func (interruptedExport) FetchIndexData(req *pb.FetchIndexDataRequest, stream grpc.ServerStreamingServer[pb.IndexChunk]) error {
	if err := stream.Send(&pb.IndexChunk{KnowledgeBaseId: req.KnowledgeBaseId, VersionId: req.VersionId, Data: []byte("partial")}); err != nil {
		return err
	}
	return status.Error(codes.Unavailable, "transfer interrupted")
}

func TestIndexFetcher_DiscardsPartialStream(t *testing.T) {
	addr := testutil.ServeDataSync(t, interruptedExport{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	index, meta, err := NewIndexFetcher().FetchIndex(ctx, addr, "kb", 7)
	if status.Code(err) != codes.Unavailable || errors.Is(err, ErrIndexNotExported) || index != nil || meta != nil {
		t.Fatalf("partial stream: index=%v meta=%v err=%v", index, meta, err)
	}
}
