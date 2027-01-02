package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	pb "stratum/api/proto/stratum"
	"stratum/client"
	"stratum/internal/embed"
	"stratum/internal/types"
)

func (a *app) runQuery(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl query <kb-id> [--vector 0.1,0.2 | --vector-file f.json | --text '...'] [flags]")
	}
	kbID := args[0]
	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	vecCSV := fs.String("vector", "", "comma-separated float32 vector")
	vecFile := fs.String("vector-file", "", "path to JSON float32 array file")
	text := fs.String("text", "", "query text to embed before searching")
	embedAddr := fs.String("embed-addr", "", "override embedding service URL for --text")
	modelID := fs.String("model-id", "", "override embedding model ID for --text")
	versionID := fs.Int64("version", 0, "pin query to a specific version ID (enables local cache hits)")
	topK := fs.Int("top-k", 5, "number of documents to return")
	thresholdStr := fs.String("threshold", "", "optional chunk score threshold")
	aggStr := fs.String("aggregation", "MEDIAN", "aggregation method: MEDIAN|MAX|MEAN")
	noCache := fs.Bool("no-cache", false, "bypass local query cache for this call")

	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	if *versionID < 0 {
		return fmt.Errorf("invalid --version %d (must be >= 0)", *versionID)
	}
	if *topK <= 0 || *topK > math.MaxInt32 {
		return fmt.Errorf("invalid --top-k %d (must be in 1..%d)", *topK, math.MaxInt32)
	}

	agg, err := parseAggregation(*aggStr)
	if err != nil {
		return err
	}
	var threshold *float32
	if strings.TrimSpace(*thresholdStr) != "" {
		f, err := strconv.ParseFloat(strings.TrimSpace(*thresholdStr), 32)
		if err != nil {
			return fmt.Errorf("invalid --threshold %q: %w", *thresholdStr, err)
		}
		v := float32(f)
		threshold = &v
	}

	// Validate mutually exclusive input before dialing so bad invocations fail fast.
	if err := validateQueryInput(*vecCSV, *vecFile, *text); err != nil {
		return err
	}

	c, err := a.dial()
	if err != nil {
		return err
	}
	defer c.Close()

	vec, err := a.resolveQueryVector(c, kbID, *vecCSV, *vecFile, *text, *embedAddr, *modelID)
	if err != nil {
		return err
	}

	ctx, cancel := a.rpcContext()
	defer cancel()
	resp, hit, err := c.QueryWithOptions(ctx, client.QueryOptions{
		KnowledgeBaseID: kbID,
		VersionID:       *versionID,
		Vector:          vec,
		TopK:            int32(*topK),
		Threshold:       threshold,
		Aggregation:     agg,
		BypassCache:     a.opts.noCache || *noCache,
	})
	if err != nil {
		return err
	}

	if a.opts.output == "json" {
		return a.printJSON(map[string]any{
			"version_id":       resp.GetVersionId(),
			"storage_degraded": resp.GetStorageDegraded(),
			"cache_hit":        hit,
			"results":          resp.GetResults(),
		})
	}

	cacheNote := "miss"
	if hit {
		cacheNote = "hit"
	}
	if _, err := fmt.Fprintf(a.stdout, "version=%d cache=%s storage_degraded=%v hits=%d\n",
		resp.GetVersionId(), cacheNote, resp.GetStorageDegraded(), len(resp.GetResults())); err != nil {
		return err
	}
	rows := make([][]string, 0, len(resp.GetResults()))
	for i, r := range resp.GetResults() {
		rows = append(rows, []string{
			strconv.Itoa(i + 1),
			r.GetDocId(),
			fmt.Sprintf("%.4f", r.GetScore()),
			truncateRunes(strings.ReplaceAll(strings.TrimSpace(r.GetContent()), "\n", " "), 80),
		})
	}
	return a.printTable([]string{"RANK", "DOC_ID", "SCORE", "CONTENT"}, rows)
}

func validateQueryInput(vecCSV, vecFile, text string) error {
	count := 0
	if strings.TrimSpace(vecCSV) != "" {
		count++
	}
	if strings.TrimSpace(vecFile) != "" {
		count++
	}
	if strings.TrimSpace(text) != "" {
		count++
	}
	if count == 0 {
		return errors.New("query requires one of --vector, --vector-file, or --text")
	}
	if count > 1 {
		return errors.New("query accepts only one of --vector, --vector-file, or --text")
	}
	return nil
}

func truncateRunes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-3]) + "..."
}

func (a *app) resolveQueryVector(c *client.Client, kbID, vecCSV, vecFile, text, embedAddr, modelID string) ([]float32, error) {
	switch {
	case strings.TrimSpace(vecCSV) != "":
		return parseFloat32CSV(vecCSV)
	case strings.TrimSpace(vecFile) != "":
		raw, err := os.ReadFile(vecFile)
		if err != nil {
			return nil, fmt.Errorf("read vector file: %w", err)
		}
		var vec []float32
		if err := json.Unmarshal(raw, &vec); err != nil {
			return nil, fmt.Errorf("parse vector JSON: %w", err)
		}
		if len(vec) == 0 {
			return nil, errors.New("vector file is empty")
		}
		return vec, nil
	default:
		addr, model := strings.TrimSpace(embedAddr), strings.TrimSpace(modelID)
		if addr == "" || model == "" {
			ctx, cancel := a.rpcContext()
			kbResp, err := c.KBClient().GetKnowledgeBase(c.AuthContext(ctx), &pb.GetKnowledgeBaseRequest{
				KnowledgeBaseId: kbID,
			})
			cancel()
			if err != nil {
				return nil, fmt.Errorf("resolve KB embed config for --text: %w", err)
			}
			if addr == "" {
				addr = kbResp.GetKnowledgeBase().GetEmbedConfig().GetServiceAddr()
			}
			if model == "" {
				model = kbResp.GetKnowledgeBase().GetEmbedConfig().GetModelId()
			}
		}
		if addr == "" {
			return nil, errors.New("no embed service address available (pass --embed-addr)")
		}
		ec := embed.NewHTTPEmbedClient(addr, 10*time.Second)
		// Match gateway and splitter ChunkID rule: SHA-256(text + modelID).
		sum := sha256.Sum256([]byte(text + model))
		chunkID := hex.EncodeToString(sum[:])
		ctx, cancel := a.rpcContext()
		defer cancel()
		vecs, err := ec.Embed(ctx, []types.Chunk{{ChunkID: chunkID, Content: text}})
		if err != nil {
			return nil, fmt.Errorf("embed query text via %s: %w", addr, err)
		}
		vec, ok := vecs[chunkID]
		if !ok || len(vec) == 0 {
			return nil, errors.New("embed service returned empty vector")
		}
		return vec, nil
	}
}

func (a *app) runCache(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl cache <stats|clear>")
	}
	cache, err := a.openQueryCache()
	if err != nil {
		return err
	}
	switch args[0] {
	case "stats":
		stats, err := cache.Stats()
		if err != nil {
			return err
		}
		if a.opts.output == "json" {
			return a.printJSON(map[string]any{
				"station": a.opts.addr,
				"dir":     cache.Dir(),
				"entries": stats.Entries,
				"bytes":   stats.Bytes,
			})
		}
		rows := [][]string{
			{"station", a.opts.addr},
			{"dir", cache.Dir()},
			{"entries", strconv.Itoa(stats.Entries)},
			{"bytes", strconv.FormatInt(stats.Bytes, 10)},
		}
		return a.printTable([]string{"FIELD", "VALUE"}, rows)
	case "clear":
		fs := flag.NewFlagSet("cache clear", flag.ContinueOnError)
		fs.SetOutput(a.stderr)
		kbID := fs.String("kb", "", "clear entries for a specific knowledge base")
		versionID := fs.Int64("version", 0, "clear entries for a specific version (requires --kb)")
		allStations := fs.Bool("all", false, "clear cached entries across all service stations")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		versionProvided := false
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "version" {
				versionProvided = true
			}
		})
		if versionProvided {
			if *versionID <= 0 {
				return fmt.Errorf("invalid --version %d (must be > 0)", *versionID)
			}
			if *kbID == "" {
				return errors.New("cache clear --version requires --kb")
			}
		}
		if *allStations && (*kbID != "" || versionProvided) {
			return errors.New("cache clear --all cannot be combined with --kb or --version")
		}
		switch {
		case *allStations:
			err = os.RemoveAll(a.queryCacheRoot())
		case *kbID != "" && versionProvided:
			err = cache.InvalidateVersion(*kbID, *versionID)
		case *kbID != "":
			err = cache.InvalidateKB(*kbID)
		default:
			err = cache.Clear()
		}
		if err != nil {
			return err
		}
		if a.opts.output == "json" {
			return a.printJSON(map[string]any{
				"cleared": true,
				"all":     *allStations,
				"kb":      *kbID,
				"version": *versionID,
			})
		}
		_, err = fmt.Fprintln(a.stdout, "query cache cleared")
		return err
	default:
		return fmt.Errorf("unknown cache subcommand %q (want stats, clear)", args[0])
	}
}

func parseAggregation(s string) (pb.AggregationMethod, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "", "MEDIAN", "AGGREGATION_METHOD_MEDIAN":
		return pb.AggregationMethod_AGGREGATION_METHOD_MEDIAN, nil
	case "MAX", "AGGREGATION_METHOD_MAX":
		return pb.AggregationMethod_AGGREGATION_METHOD_MAX, nil
	case "MEAN", "AGGREGATION_METHOD_MEAN":
		return pb.AggregationMethod_AGGREGATION_METHOD_MEAN, nil
	default:
		return 0, fmt.Errorf("unknown aggregation %q (want MEDIAN, MAX, MEAN)", s)
	}
}

func parseFloat32CSV(s string) ([]float32, error) {
	parts := strings.Split(s, ",")
	out := make([]float32, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.ParseFloat(p, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid float32 %q: %w", p, err)
		}
		out = append(out, float32(v))
	}
	if len(out) == 0 {
		return nil, errors.New("empty vector")
	}
	return out, nil
}
