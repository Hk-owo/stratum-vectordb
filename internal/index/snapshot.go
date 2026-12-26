package index

import (
	"bufio"
	"context"
	"fmt"
	"io"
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
// the in-memory object. Never discard the persisted snapshot or version data.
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
	im.mu.Lock()
	delete(im.loaded, key)
	im.loadedBytes -= im.sizeByKey[key]
	delete(im.sizeByKey, key)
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
