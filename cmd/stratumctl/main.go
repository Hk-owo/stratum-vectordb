// Command stratumctl is the unified CLI client for Stratum.
//
// It talks exclusively to the service station (cmd/stratum-router) over gRPC,
// keeping local durable state (config, pending write records, and an immutable
// versioned query cache) under ~/.stratum by default.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"stratum/client"
)

const (
	defaultAddr       = "127.0.0.1:7009"
	defaultTimeout    = 30 * time.Second
	defaultCacheLimit = 1024
)

type globalOpts struct {
	addr               string
	tokenFlag          string
	tokenFile          string
	allowInsecureToken bool
	stateDir           string
	configPath         string
	output             string
	timeout            time.Duration
	noCache            bool
}

type app struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer

	opts   globalOpts
	cfg    cliConfig
	dialer func(addr, stateDir string, opts ...client.DialOption) (*client.Client, error)
}

func newApp() *app {
	return &app{
		stdin:  os.Stdin,
		stdout: os.Stdout,
		stderr: os.Stderr,
		dialer: client.Dial,
	}
}

func main() {
	a := newApp()
	if err := a.run(os.Args[1:]); err != nil {
		fmt.Fprintf(a.stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func (a *app) run(args []string) error {
	fs := flag.NewFlagSet("stratumctl", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	fs.Usage = func() { a.printUsage() }

	var (
		addrFlag          = fs.String("addr", "", "service station gRPC address (default: 127.0.0.1:7009)")
		tokenFlag         = fs.String("token", "", "service station auth token")
		tokenFileFlag     = fs.String("token-file", "", "path to file containing service station auth token")
		allowInsecureFlag = fs.Bool("allow-insecure-token", false, "allow sending auth token over plaintext gRPC to non-loopback addresses")
		stateDirFlag      = fs.String("state-dir", "", "local state directory (default: ~/.stratum)")
		configPathFlag    = fs.String("config", "", "path to CLI config YAML (default: <state-dir>/config.yaml)")
		outputFlag        = fs.String("output", "", "output format: table | json")
		outputShort       = fs.String("o", "", "shorthand for --output")
		timeoutFlag       = fs.Duration("timeout", 0, "per-RPC timeout (default: 30s)")
		noCacheFlag       = fs.Bool("no-cache", false, "bypass local versioned query cache")
	)

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	rest := fs.Args()
	if len(rest) == 0 {
		a.printUsage()
		return errors.New("missing command")
	}

	stateDir := resolveStateDir(*stateDirFlag)
	cfgPath := *configPathFlag
	if cfgPath == "" {
		cfgPath = filepath.Join(stateDir, "config.yaml")
	}
	cfg, err := loadCLIConfig(cfgPath)
	if err != nil {
		return err
	}
	a.cfg = cfg

	outFmt := firstNonEmpty(*outputShort, *outputFlag, os.Getenv("STRATUM_OUTPUT"), cfg.Output, "table")
	if outFmt != "table" && outFmt != "json" {
		return fmt.Errorf("invalid --output %q (want table or json)", outFmt)
	}

	timeout := *timeoutFlag
	if timeout <= 0 {
		timeout = defaultTimeout
	}

	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })

	noCache := cfg.CacheDisabled
	if visited["no-cache"] {
		noCache = *noCacheFlag
	}

	allowInsecure := cfg.AllowInsecureToken
	if envVal, ok := os.LookupEnv("STRATUM_ALLOW_INSECURE_TOKEN"); ok && strings.TrimSpace(envVal) != "" {
		b, parseErr := strconv.ParseBool(strings.TrimSpace(envVal))
		if parseErr != nil {
			return fmt.Errorf("invalid STRATUM_ALLOW_INSECURE_TOKEN %q: %w", envVal, parseErr)
		}
		allowInsecure = b
	}
	if visited["allow-insecure-token"] {
		allowInsecure = *allowInsecureFlag
	}

	// Token file reading is intentionally deferred to dial() so local recovery
	// commands (config set/show, cache clear, pending list) are never blocked by
	// a deleted or unreadable token file.
	a.opts = globalOpts{
		addr:               firstNonEmpty(*addrFlag, os.Getenv("STRATUM_ADDR"), cfg.Addr, defaultAddr),
		tokenFlag:          firstNonEmpty(*tokenFlag, os.Getenv("STRATUM_TOKEN")),
		tokenFile:          firstNonEmpty(*tokenFileFlag, os.Getenv("STRATUM_TOKEN_FILE"), cfg.TokenFile),
		allowInsecureToken: allowInsecure,
		stateDir:           stateDir,
		configPath:         cfgPath,
		output:             outFmt,
		timeout:            timeout,
		noCache:            noCache,
	}

	cmd, subArgs := rest[0], rest[1:]
	switch cmd {
	case "kb":
		return a.runKB(subArgs)
	case "version":
		return a.runVersion(subArgs)
	case "pending":
		return a.runPending(subArgs)
	case "query":
		return a.runQuery(subArgs)
	case "admin":
		return a.runAdmin(subArgs)
	case "storage":
		return a.runStorage(subArgs)
	case "cache":
		return a.runCache(subArgs)
	case "config":
		return a.runConfig(subArgs)
	case "help", "-h", "--help":
		a.printUsage()
		return nil
	default:
		return fmt.Errorf("unknown command %q (run 'stratumctl help' for usage)", cmd)
	}
}

func (a *app) printUsage() {
	fmt.Fprint(a.stderr, `Usage: stratumctl [global flags] <command> <subcommand> [flags]

Global flags:
  --addr <host:port>          Service station gRPC address (env: STRATUM_ADDR, default: 127.0.0.1:7009)
  --token <secret>            Service station credential (env: STRATUM_TOKEN)
  --token-file <path>         Read credential from file (env: STRATUM_TOKEN_FILE)
  --allow-insecure-token      Allow sending token over plaintext gRPC to remote hosts
  --state-dir <dir>           Local state & cache directory (env: STRATUM_STATE_DIR, default: ~/.stratum)
  --config <path>             CLI config YAML path (default: <state-dir>/config.yaml)
  -o, --output <fmt>          Output format: table | json (default: table)
  --timeout <duration>        RPC timeout (default: 30s)
  --no-cache                  Bypass local versioned query cache for reads/writes

Commands:
  kb        Knowledge base management (list, get, create, delete, set-max-versions, degradation)
  version   Version & index lifecycle (list, create, await, rollback, delete, discard, rebuild, warmup)
  pending   Local idempotent write records (list, status, resend, discard, forget)
  query     Vector or text query against a knowledge base
  admin     Cluster health, diagnostics, failed versions & GC (health, status, cluster, failed, abandon, gc)
  storage   Storage directory & placement ops (dir, register, node, migrate, cancel-migration, drain)
  cache     Local versioned query cache management (stats, clear)
  config    Local CLI configuration (init, show, set)
`)
}

func (a *app) dial() (*client.Client, error) {
	token, err := a.resolveToken()
	if err != nil {
		return nil, err
	}
	var opts []client.DialOption
	if token != "" {
		opts = append(opts, client.WithToken(token))
	}
	if a.opts.allowInsecureToken {
		opts = append(opts, client.WithAllowInsecureToken(true))
	}
	if !a.opts.noCache {
		cache, err := a.openQueryCache()
		if err != nil {
			return nil, err
		}
		opts = append(opts, client.WithQueryCache(cache))
	}
	return a.dialer(a.opts.addr, a.opts.stateDir, opts...)
}

func (a *app) resolveToken() (string, error) {
	if a.opts.tokenFlag != "" {
		return a.opts.tokenFlag, nil
	}
	if a.opts.tokenFile == "" {
		return "", nil
	}
	raw, err := os.ReadFile(a.opts.tokenFile)
	if err != nil {
		return "", fmt.Errorf("read token file %s: %w", a.opts.tokenFile, err)
	}
	return strings.TrimSpace(string(raw)), nil
}

func effectiveCacheMaxEntries(configured int) int {
	if configured <= 0 {
		return defaultCacheLimit
	}
	return configured
}

func stationNamespace(addr string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(addr)))
	return "station-" + hex.EncodeToString(sum[:6])
}

func (a *app) queryCacheRoot() string {
	return filepath.Join(a.opts.stateDir, "cache", "query")
}

// openQueryCache opens the disk cache isolated per service station address so
// cloned clusters sharing KB IDs and version numbers never cross-contaminate.
func (a *app) openQueryCache() (*client.DiskQueryCache, error) {
	dir := filepath.Join(a.queryCacheRoot(), stationNamespace(a.opts.addr))
	return client.NewDiskQueryCache(dir, effectiveCacheMaxEntries(a.cfg.CacheMaxEntries))
}

// invalidateCacheKB removes cached entries for kbID even when --no-cache is set.
func (a *app) invalidateCacheKB(kbID string) {
	if cache, err := a.openQueryCache(); err == nil {
		_ = cache.InvalidateKB(kbID)
	}
}

// invalidateCacheVersions removes cached entries for versions even when --no-cache is set.
func (a *app) invalidateCacheVersions(kbID string, versionIDs ...int64) {
	if len(versionIDs) == 0 {
		return
	}
	cache, err := a.openQueryCache()
	if err != nil {
		return
	}
	for _, id := range versionIDs {
		if id > 0 {
			_ = cache.InvalidateVersion(kbID, id)
		}
	}
}

func (a *app) rpcContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), a.opts.timeout)
}

func (a *app) printProtoJSON(msg proto.Message) error {
	b, err := (protojson.MarshalOptions{
		UseProtoNames:   true,
		EmitUnpopulated: true,
		Multiline:       true,
		Indent:          "  ",
	}).Marshal(msg)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(a.stdout, string(b))
	return err
}

func (a *app) printJSON(v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(a.stdout, string(b))
	return err
}

func (a *app) printTable(headers []string, rows [][]string) error {
	tw := tabwriter.NewWriter(a.stdout, 0, 2, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, strings.Join(headers, "\t")); err != nil {
		return err
	}
	for _, r := range rows {
		if _, err := fmt.Fprintln(tw, strings.Join(r, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func resolveStateDir(flagVal string) string {
	if s := firstNonEmpty(flagVal, os.Getenv("STRATUM_STATE_DIR")); s != "" {
		return s
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ".stratum"
	}
	return filepath.Join(home, ".stratum")
}

func parseInt64CSV(s string) ([]int64, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	out := make([]int64, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid integer %q: %w", p, err)
		}
		out = append(out, v)
	}
	return out, nil
}
