package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

type cliConfig struct {
	Addr               string `yaml:"addr,omitempty" json:"addr,omitempty"`
	TokenFile          string `yaml:"token_file,omitempty" json:"token_file,omitempty"`
	AllowInsecureToken bool   `yaml:"allow_insecure_token,omitempty" json:"allow_insecure_token,omitempty"`
	Output             string `yaml:"output,omitempty" json:"output,omitempty"`
	CacheDisabled      bool   `yaml:"cache_disabled,omitempty" json:"cache_disabled,omitempty"`
	CacheMaxEntries    int    `yaml:"cache_max_entries,omitempty" json:"cache_max_entries,omitempty"`
}

func loadCLIConfig(path string) (cliConfig, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return cliConfig{}, nil
	}
	if err != nil {
		return cliConfig{}, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg cliConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cliConfig{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	return cfg, nil
}

func saveCLIConfig(path string, cfg cliConfig) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	data, err := yaml.Marshal(&cfg)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".config.yaml.tmp-*")
	if err != nil {
		return fmt.Errorf("create temp config: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chmod temp config: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write config %s: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close config %s: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace config %s: %w", path, err)
	}
	return nil
}

func (a *app) runConfig(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: stratumctl config <init|show|set>")
	}
	switch args[0] {
	case "init":
		return a.cmdConfigInit(args[1:])
	case "show":
		return a.cmdConfigShow()
	case "set":
		return a.cmdConfigSet(args[1:])
	default:
		return fmt.Errorf("unknown config subcommand %q (want init, show, set)", args[0])
	}
}

func (a *app) cmdConfigInit(args []string) error {
	fs := flag.NewFlagSet("config init", flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	addr := fs.String("addr", defaultAddr, "default service station address")
	tokenFile := fs.String("token-file", "", "default token file path")
	output := fs.String("output", "table", "default output format (table|json)")
	cacheMax := fs.Int("cache-max-entries", defaultCacheLimit, "max cached query entries")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *output != "table" && *output != "json" {
		return fmt.Errorf("invalid --output %q (want table or json)", *output)
	}
	if *cacheMax < 0 {
		return fmt.Errorf("invalid --cache-max-entries %d (must be >= 0)", *cacheMax)
	}
	cfg := cliConfig{
		Addr:            strings.TrimSpace(*addr),
		TokenFile:       strings.TrimSpace(*tokenFile),
		Output:          *output,
		CacheMaxEntries: *cacheMax,
	}
	if err := saveCLIConfig(a.opts.configPath, cfg); err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printJSON(map[string]any{"path": a.opts.configPath, "config": cfg})
	}
	_, err := fmt.Fprintf(a.stdout, "wrote %s\n", a.opts.configPath)
	return err
}

func (a *app) cmdConfigShow() error {
	cacheMax := effectiveCacheMaxEntries(a.cfg.CacheMaxEntries)
	tokenConfigured := a.opts.tokenFlag != "" || a.opts.tokenFile != ""
	view := map[string]any{
		"config_path":          a.opts.configPath,
		"state_dir":            a.opts.stateDir,
		"addr":                 a.opts.addr,
		"output":               a.opts.output,
		"token_configured":     tokenConfigured,
		"token_file":           a.opts.tokenFile,
		"allow_insecure_token": a.opts.allowInsecureToken,
		"cache_disabled":       a.opts.noCache,
		"cache_max_entries":    cacheMax,
	}
	if a.opts.output == "json" {
		return a.printJSON(view)
	}
	rows := [][]string{
		{"config_path", a.opts.configPath},
		{"state_dir", a.opts.stateDir},
		{"addr", a.opts.addr},
		{"output", a.opts.output},
		{"token_configured", strconv.FormatBool(tokenConfigured)},
		{"token_file", a.opts.tokenFile},
		{"allow_insecure_token", strconv.FormatBool(a.opts.allowInsecureToken)},
		{"cache_disabled", strconv.FormatBool(a.opts.noCache)},
		{"cache_max_entries", strconv.Itoa(cacheMax)},
	}
	return a.printTable([]string{"KEY", "VALUE"}, rows)
}

func (a *app) cmdConfigSet(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: stratumctl config set <addr|token_file|allow_insecure_token|output|cache_disabled|cache_max_entries> <value>")
	}
	cfg, err := loadCLIConfig(a.opts.configPath)
	if err != nil {
		return err
	}
	key, val := args[0], strings.TrimSpace(args[1])
	switch key {
	case "addr":
		cfg.Addr = val
	case "token_file":
		cfg.TokenFile = val
	case "allow_insecure_token":
		b, err := strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("invalid bool %q: %w", val, err)
		}
		cfg.AllowInsecureToken = b
	case "output":
		if val != "table" && val != "json" {
			return fmt.Errorf("invalid output %q (want table or json)", val)
		}
		cfg.Output = val
	case "cache_disabled":
		b, err := strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("invalid bool %q: %w", val, err)
		}
		cfg.CacheDisabled = b
	case "cache_max_entries":
		n, err := strconv.Atoi(val)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid cache_max_entries %q", val)
		}
		cfg.CacheMaxEntries = n
	default:
		return fmt.Errorf("unknown config key %q", key)
	}
	if err := saveCLIConfig(a.opts.configPath, cfg); err != nil {
		return err
	}
	if a.opts.output == "json" {
		return a.printJSON(map[string]any{"path": a.opts.configPath, "key": key, "value": val})
	}
	_, err = fmt.Fprintf(a.stdout, "updated %s = %s (%s)\n", key, val, a.opts.configPath)
	return err
}
