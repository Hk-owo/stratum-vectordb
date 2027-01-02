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
	Addr            string `yaml:"addr,omitempty" json:"addr,omitempty"`
	TokenFile       string `yaml:"token_file,omitempty" json:"token_file,omitempty"`
	Output          string `yaml:"output,omitempty" json:"output,omitempty"`
	CacheDisabled   bool   `yaml:"cache_disabled,omitempty" json:"cache_disabled,omitempty"`
	CacheMaxEntries int    `yaml:"cache_max_entries,omitempty" json:"cache_max_entries,omitempty"`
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
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	data, err := yaml.Marshal(&cfg)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write config %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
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
	view := map[string]any{
		"config_path":       a.opts.configPath,
		"state_dir":         a.opts.stateDir,
		"addr":              a.opts.addr,
		"output":            a.opts.output,
		"token_configured":  a.opts.token != "",
		"token_file":        a.opts.tokenFile,
		"cache_disabled":    a.opts.noCache,
		"cache_max_entries": max(a.cfg.CacheMaxEntries, defaultCacheLimit),
	}
	if a.opts.output == "json" {
		return a.printJSON(view)
	}
	rows := [][]string{
		{"config_path", a.opts.configPath},
		{"state_dir", a.opts.stateDir},
		{"addr", a.opts.addr},
		{"output", a.opts.output},
		{"token_configured", strconv.FormatBool(a.opts.token != "")},
		{"token_file", a.opts.tokenFile},
		{"cache_disabled", strconv.FormatBool(a.opts.noCache)},
		{"cache_max_entries", strconv.Itoa(max(a.cfg.CacheMaxEntries, defaultCacheLimit))},
	}
	return a.printTable([]string{"KEY", "VALUE"}, rows)
}

func (a *app) cmdConfigSet(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: stratumctl config set <addr|token_file|output|cache_disabled|cache_max_entries> <value>")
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
