package index

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"stratum/internal/fsutil"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"

	vecstorepb "stratum/api/proto/vecstore"
	"stratum/internal/types"
)

func (im *IndexManagerImpl) buildMetadata(ctx context.Context, kbID string) (types.KnowledgeBaseMeta, error) {
	if im.kbMetaGetter == nil {
		return types.KnowledgeBaseMeta{}, nil
	}
	kb, err := im.kbMetaGetter(ctx, kbID)
	if err != nil {
		return kb, fmt.Errorf("index: KB metadata: %w", err)
	}
	return kb, nil
}

func snapshotMetric(kb types.KnowledgeBaseMeta) vecstorepb.MetricTypeProto {
	switch types.CanonicalSimilarity(kb.Similarity) {
	case "EUCLIDEAN":
		return vecstorepb.MetricTypeProto_EUCLIDEAN
	case "INNER_PRODUCT":
		return vecstorepb.MetricTypeProto_INNER_PRODUCT
	default:
		return vecstorepb.MetricTypeProto_COSINE
	}
}

func (im *IndexManagerImpl) loadSnapshot(ctx context.Context, key indexKey) (*vecstorepb.LoadIndexResponse, error) {
	kb, err := im.buildMetadata(ctx, key.kbID)
	if err != nil {
		return nil, err
	}
	return im.loadWithMetric(ctx, key, snapshotMetric(kb))
}

func (im *IndexManagerImpl) loadWithMetric(ctx context.Context, key indexKey, metric vecstorepb.MetricTypeProto) (*vecstorepb.LoadIndexResponse, error) {
	return im.vectorIndexClient.Load(ctx, &vecstorepb.LoadIndexRequest{KbId: key.kbID, VersionId: key.versionID, Path: im.indexPath(key.kbID, key.versionID), ExpectedMetric: &metric})
}

// Called before releasing loading/maintenance ownership. Drop releases only
// the in-memory object. Only discard a confirmed torn index pair.
func (im *IndexManagerImpl) abortRewrite(key indexKey, metric vecstorepb.MetricTypeProto) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := im.vectorIndexClient.Drop(ctx, &vecstorepb.DropIndexRequest{KbId: key.kbID, VersionId: key.versionID})
	if err == nil && im.IsLoaded(key.kbID, key.versionID) && im.cfg.IndexDataDir != "" {
		var resp *vecstorepb.LoadIndexResponse
		resp, err = im.loadWithMetric(ctx, key, metric)
		if err == nil {
			im.accountRewrite(key, resp.GetMemBytes())
			im.dropEvicted([]indexKey{key})
			return
		}
	}
	if err != nil && im.cfg.IndexDataDir != "" && fsutil.ValidatePathSegment(key.kbID) == nil {
		// Recheck under the publication lock: a peer may already have repaired it.
		cleanupErr := im.withInstallShard(key.kbID, key.versionID, func() error {
			path := im.indexPath(key.kbID, key.versionID)
			if !errors.Is(checkSnapshotCRC(context.Background(), path), errCorruptSnapshot) {
				return nil
			}
			im.loggerOrNop().Error("index: removing corrupt snapshot after failed rewrite", zap.String("path", path), zap.Error(err))
			_, removeErr := removeIndexFiles(path)
			return removeErr
		})
		if cleanupErr != nil {
			im.loggerOrNop().Error("index: corrupt snapshot cleanup failed", zap.Error(cleanupErr))
		}
	}
	im.mu.Lock()
	im.forgetLoadedLocked(key)
	delete(im.builtGraphFree, key)
	im.mu.Unlock()
	if err != nil {
		im.loggerOrNop().Warn("index: failed to restore snapshot after interrupted rewrite", zap.String("kb_id", key.kbID), zap.Int64("version_id", key.versionID), zap.Error(err))
	}
}

// Check only the bounded header during discovery or peer installation.
// Load/LoadForAppend check again inside vecstore against the file actually read.
func (im *IndexManagerImpl) matchesSnapshotMetric(ctx context.Context, kbID string, r io.Reader) (bool, error) {
	kb, err := im.buildMetadata(ctx, kbID)
	if err != nil {
		return false, err
	}
	scanner := bufio.NewScanner(io.LimitReader(r, 256))
	if !scanner.Scan() {
		return false, scanner.Err()
	}
	if scanner.Text() == sidecarMagic && !scanner.Scan() {
		return false, scanner.Err()
	}
	if !scanner.Scan() {
		return false, scanner.Err()
	}
	metric, err := strconv.ParseInt(strings.TrimSpace(scanner.Text()), 10, 32)
	return err == nil && metric == int64(snapshotMetric(kb)), nil
}

var errCorruptSnapshot = errors.New("index: invalid snapshot checksum")

// checkSnapshotCRC streams the payload only for checksummed snapshots.
// Distinguish a torn pair from an I/O failure, which must never trigger deletion.
func checkSnapshotCRC(ctx context.Context, path string) error {
	f, err := os.Open(path + ".ids")
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(io.LimitReader(f, 256))
	if !sc.Scan() {
		if err := sc.Err(); err != nil {
			return err
		}
		return errCorruptSnapshot
	}
	if sc.Text() != sidecarMagic {
		return nil
	}
	for range 3 {
		if !sc.Scan() {
			if err := sc.Err(); err != nil {
				return err
			}
			return errCorruptSnapshot
		}
	}
	want, err := strconv.ParseUint(strings.TrimSpace(sc.Text()), 10, 32)
	if err != nil {
		return errCorruptSnapshot
	}
	payload, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = payload.Close() }()
	return verifyPayloadCRC(ctx, payload, uint32(want))
}

func verifyPayloadCRC(ctx context.Context, payload io.Reader, want uint32) error {
	sum := crc32.New(sidecarCastagnoliTable)
	buf := make([]byte, 64<<10)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := payload.Read(buf)
		_, _ = sum.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if sum.Sum32() != want {
		return errCorruptSnapshot
	}
	return nil
}
