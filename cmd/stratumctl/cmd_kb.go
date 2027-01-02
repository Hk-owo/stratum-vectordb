package main

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"strconv"
	"strings"

	pb "stratum/api/proto/stratum"
)

func (a *app) runKB(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl kb <list|get|create|delete|set-max-versions|degradation>")
	}
	switch args[0] {
	case "list":
		return a.cmdKBList()
	case "get":
		return a.cmdKBGet(args[1:])
	case "create":
		return a.cmdKBCreate(args[1:])
	case "delete":
		return a.cmdKBDelete(args[1:])
	case "set-max-versions":
		return a.cmdKBSetMaxVersions(args[1:])
	case "degradation":
		return a.cmdKBDegradation()
	default:
		return fmt.Errorf("unknown kb subcommand %q", args[0])
	}
}

func (a *app) cmdKBList() error {
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.KBClient().ListKnowledgeBases(c.AuthContext(ctx), &pb.ListKnowledgeBasesRequest{})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	rows := make([][]string, 0, len(resp.GetKnowledgeBases()))
	for _, kb := range resp.GetKnowledgeBases() {
		rows = append(rows, []string{
			kb.GetKnowledgeBaseId(),
			kb.GetName(),
			kb.GetStatus().String(),
			strconv.FormatInt(kb.GetActiveVersionId(), 10),
			kb.GetIndexType().String(),
			kb.GetQuantizer().String(),
			strconv.Itoa(int(kb.GetMaxVersions())),
		})
	}
	return a.printTable([]string{"ID", "NAME", "STATUS", "ACTIVE_VER", "INDEX", "QUANTIZER", "MAX_VERSIONS"}, rows)
}

func (a *app) cmdKBGet(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: stratumctl kb get <kb-id>")
	}
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.KBClient().GetKnowledgeBase(c.AuthContext(ctx), &pb.GetKnowledgeBaseRequest{
		KnowledgeBaseId: args[0],
	})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	kb := resp.GetKnowledgeBase()
	rows := [][]string{
		{"id", kb.GetKnowledgeBaseId()},
		{"name", kb.GetName()},
		{"status", kb.GetStatus().String()},
		{"active_version", strconv.FormatInt(kb.GetActiveVersionId(), 10)},
		{"index_type", kb.GetIndexType().String()},
		{"similarity", kb.GetSimilarity().String()},
		{"quantizer", kb.GetQuantizer().String()},
		{"chunk_window", strconv.Itoa(int(kb.GetChunkWindowSize()))},
		{"chunk_overlap", strconv.Itoa(int(kb.GetChunkOverlapSize()))},
		{"max_versions", strconv.Itoa(int(kb.GetMaxVersions()))},
		{"embed_addr", kb.GetEmbedConfig().GetServiceAddr()},
		{"embed_model", kb.GetEmbedConfig().GetModelId()},
	}
	return a.printTable([]string{"FIELD", "VALUE"}, rows)
}

func (a *app) cmdKBCreate(args []string) error {
	fs := flag.NewFlagSet("kb create", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	name := fs.String("name", "", "knowledge base name (required)")
	embedAddr := fs.String("embed-addr", "http://127.0.0.1:8080", "embedding service URL")
	modelID := fs.String("model-id", "mock", "embedding model ID")
	window := fs.Int("chunk-window", 512, "chunk window size")
	overlap := fs.Int("chunk-overlap", 64, "chunk overlap size")
	indexType := fs.String("index-type", "AUTO", "index type: AUTO|HNSW|FLAT|IVF")
	similarity := fs.String("similarity", "COSINE", "similarity: COSINE|EUCLIDEAN|INNER_PRODUCT")
	quantizer := fs.String("quantizer", "FP16", "quantizer: FP16|SQ8")
	maxVersions := fs.Int("max-versions", 0, "optional live version cap (0 = unbounded)")
	replicas := fs.String("replicas", "", "optional comma-separated storage replica node IDs")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("kb create requires --name")
	}
	if *window <= 0 || *window > math.MaxInt32 {
		return fmt.Errorf("invalid --chunk-window %d (must be in 1..%d)", *window, math.MaxInt32)
	}
	if *overlap < 0 || *overlap > math.MaxInt32 {
		return fmt.Errorf("invalid --chunk-overlap %d (must be in 0..%d)", *overlap, math.MaxInt32)
	}
	if *maxVersions < 0 || *maxVersions > math.MaxInt32 {
		return fmt.Errorf("invalid --max-versions %d (must be in 0..%d)", *maxVersions, math.MaxInt32)
	}

	idx, err := parseIndexType(*indexType)
	if err != nil {
		return err
	}
	sim, err := parseSimilarity(*similarity)
	if err != nil {
		return err
	}
	q, err := parseQuantizer(*quantizer)
	if err != nil {
		return err
	}
	replicaIDs, err := parseInt64CSV(*replicas)
	if err != nil {
		return err
	}

	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	req := &pb.CreateKnowledgeBaseRequest{
		Name:              *name,
		ChunkWindowSize:   int32(*window),
		ChunkOverlapSize:  int32(*overlap),
		IndexType:         &idx,
		Similarity:        sim,
		Quantizer:         q,
		MaxVersions:       int32(*maxVersions),
		StorageReplicaIds: replicaIDs,
		EmbedConfig: &pb.EmbedConfig{
			ServiceAddr: *embedAddr,
			ModelId:     *modelID,
		},
	}
	resp, err := c.KBClient().CreateKnowledgeBase(c.AuthContext(ctx), req)
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "created knowledge base: %s\n", resp.GetKnowledgeBaseId())
	return err
}

func (a *app) cmdKBDelete(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: stratumctl kb delete <kb-id>")
	}
	kbID := args[0]
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.KBClient().DeleteKnowledgeBase(c.AuthContext(ctx), &pb.DeleteKnowledgeBaseRequest{
		KnowledgeBaseId: kbID,
	})
	if err != nil {
		return err
	}
	a.invalidateCacheKB(kbID)
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "marked knowledge base %s for deletion (success=%v)\n", kbID, resp.GetSuccess())
	return err
}

func (a *app) cmdKBSetMaxVersions(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: stratumctl kb set-max-versions <kb-id> <max-versions>")
	}
	kbID := args[0]
	maxVer64, err := strconv.ParseInt(args[1], 10, 32)
	if err != nil || maxVer64 < 0 {
		return fmt.Errorf("invalid max-versions %q (must be integer in 0..%d)", args[1], math.MaxInt32)
	}
	maxVer := int32(maxVer64)
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.KBClient().UpdateKnowledgeBaseMaxVersions(c.AuthContext(ctx), &pb.UpdateKnowledgeBaseMaxVersionsRequest{
		KnowledgeBaseId: kbID,
		MaxVersions:     maxVer,
	})
	if err != nil {
		return err
	}
	a.invalidateCacheVersions(kbID, resp.GetPrunedVersionIds()...)
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	_, err = fmt.Fprintf(a.stdout, "updated max_versions=%d (live=%d, pruned=%v)\n",
		maxVer, resp.GetLiveVersionCount(), resp.GetPrunedVersionIds())
	return err
}

func (a *app) cmdKBDegradation() error {
	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, err := c.KBClient().GetStorageDegradation(c.AuthContext(ctx), &pb.GetStorageDegradationRequest{})
	if err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printProtoJSON(resp)
	}
	rows := [][]string{
		{"known", strconv.FormatBool(resp.GetKnown())},
		{"degraded", strconv.FormatBool(resp.GetDegraded())},
		{"storage_unavailable", strconv.FormatBool(resp.GetStorageUnavailable())},
		{"detail", resp.GetDetail()},
	}
	return a.printTable([]string{"FIELD", "VALUE"}, rows)
}

func parseIndexType(s string) (pb.IndexType, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "", "AUTO", "INDEX_TYPE_AUTO":
		return pb.IndexType_INDEX_TYPE_AUTO, nil
	case "HNSW", "INDEX_TYPE_HNSW":
		return pb.IndexType_INDEX_TYPE_HNSW, nil
	case "FLAT", "INDEX_TYPE_FLAT":
		return pb.IndexType_INDEX_TYPE_FLAT, nil
	case "IVF", "INDEX_TYPE_IVF":
		return pb.IndexType_INDEX_TYPE_IVF, nil
	default:
		return 0, fmt.Errorf("unknown index type %q (want AUTO, HNSW, FLAT, IVF)", s)
	}
}

func parseSimilarity(s string) (pb.Similarity, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "", "COSINE", "SIMILARITY_COSINE":
		return pb.Similarity_SIMILARITY_COSINE, nil
	case "EUCLIDEAN", "SIMILARITY_EUCLIDEAN":
		return pb.Similarity_SIMILARITY_EUCLIDEAN, nil
	case "INNER_PRODUCT", "IP", "SIMILARITY_INNER_PRODUCT":
		return pb.Similarity_SIMILARITY_INNER_PRODUCT, nil
	default:
		return 0, fmt.Errorf("unknown similarity %q (want COSINE, EUCLIDEAN, INNER_PRODUCT)", s)
	}
}

func parseQuantizer(s string) (pb.QuantizerType, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "", "FP16", "QUANTIZER_FP16":
		return pb.QuantizerType_QUANTIZER_FP16, nil
	case "SQ8", "QUANTIZER_SQ8":
		return pb.QuantizerType_QUANTIZER_SQ8, nil
	default:
		return 0, fmt.Errorf("unknown quantizer %q (want FP16, SQ8)", s)
	}
}
