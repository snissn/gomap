package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunArgs_VersionMode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := runArgs(context.Background(), []string{"-mode", "version"}, &stdout, &stderr); err != nil {
		t.Fatalf("runArgs(-mode version): %v (stderr=%s)", err, stderr.String())
	}

	var out versionOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode version JSON: %v (raw=%q)", err, stdout.String())
	}
	if out.Binary != binaryName {
		t.Fatalf("binary=%q want %q", out.Binary, binaryName)
	}
	if out.GoVersion == "" || out.GOOS == "" || out.GOARCH == "" {
		t.Fatalf("incomplete version output: %+v", out)
	}
}

func TestRunArgs_ValidateQuickstartDefaults(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := runArgs(context.Background(), []string{"-mode", "validate"}, &stdout, &stderr); err != nil {
		t.Fatalf("runArgs(-mode validate): %v (stderr=%s)", err, stderr.String())
	}

	var out validateOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode validate JSON: %v (raw=%q)", err, stdout.String())
	}
	if !out.Valid {
		t.Fatalf("expected valid=true: %+v", out)
	}
	if out.DataDir != defaultDataDir {
		t.Fatalf("data_dir=%q want %q", out.DataDir, defaultDataDir)
	}
	if out.Profile != "command_wal_durable" {
		t.Fatalf("profile=%q want command_wal_durable", out.Profile)
	}
	if len(out.Shards) != 2 || out.Shards[0] != "shard-1" || out.Shards[1] != "shard-2" {
		t.Fatalf("shards=%v want [shard-1 shard-2]", out.Shards)
	}
}

func TestRunArgs_ValidateQuickstartWithRoutes(t *testing.T) {
	dir := t.TempDir()
	var stdout, stderr bytes.Buffer
	args := []string{
		"-mode", "validate",
		"-data-dir", dir,
		"-shards", "3",
		"-replicas", "2",
		"-routes", "app.accounts=shard-1,app.ledger=shard-2",
		"-mongo-addr", "127.0.0.1:0",
		"-native-addr", "127.0.0.1:0",
		"-metrics-addr", "127.0.0.1:0",
	}
	if err := runArgs(context.Background(), args, &stdout, &stderr); err != nil {
		t.Fatalf("runArgs: %v (stderr=%s)", err, stderr.String())
	}

	var out validateOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode validate JSON: %v (raw=%q)", err, stdout.String())
	}
	if !out.Valid {
		t.Fatalf("expected valid=true: %+v", out)
	}
	if out.DataDir != dir {
		t.Fatalf("data_dir=%q want %q", out.DataDir, dir)
	}
	if len(out.Shards) != 3 {
		t.Fatalf("shards=%v want 3 shards", out.Shards)
	}
	if out.RouteCount != 2 {
		t.Fatalf("route_count=%d want 2", out.RouteCount)
	}
}

func TestRunArgs_ValidateJSONConfigAndCLIOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cluster.json")
	cfgJSON := `{
  "data_dir": "` + filepath.ToSlash(filepath.Join(dir, "data")) + `",
  "profile": "command_wal_durable",
  "mongo_addr": "127.0.0.1:27099",
  "native_addr": "127.0.0.1:7199",
  "metrics_addr": "127.0.0.1:9199",
  "shards": [
    {"group_id": "alpha", "replicas": [{"node_id": "alpha-1"}]},
    {"group_id": "beta", "replicas": [{"node_id": "beta-1"}]}
  ],
  "routes": {
    "app.accounts": "alpha"
  },
  "database_groups": {
    "app": ["alpha", "beta"]
  },
  "reaper_interval": "250ms",
  "orphan_abort_age": "45s",
  "leader_election_timeout": 20000000000
}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	// Verify loadClusterConfigFile parsed both string and integer-nanosecond durations.
	loaded, err := loadClusterConfigFile(cfgPath)
	if err != nil {
		t.Fatalf("loadClusterConfigFile: %v", err)
	}
	if loaded.ReaperInterval != 250*time.Millisecond {
		t.Fatalf("ReaperInterval=%v want 250ms", loaded.ReaperInterval)
	}
	if loaded.OrphanAbortAge != 45*time.Second {
		t.Fatalf("OrphanAbortAge=%v want 45s", loaded.OrphanAbortAge)
	}
	if loaded.LeaderElectionTimeout != 20*time.Second {
		t.Fatalf("LeaderElectionTimeout=%v want 20s", loaded.LeaderElectionTimeout)
	}

	// Override only -mongo-addr and add a route via -routes; unset flags must preserve JSON values.
	var stdout, stderr bytes.Buffer
	args := []string{
		"-mode", "validate",
		"-config", cfgPath,
		"-mongo-addr", "127.0.0.1:28000",
		"-routes", "app.ledger=beta",
	}
	if err := runArgs(context.Background(), args, &stdout, &stderr); err != nil {
		t.Fatalf("runArgs with config + overrides: %v (stderr=%s)", err, stderr.String())
	}

	var out validateOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode validate JSON: %v (raw=%q)", err, stdout.String())
	}
	if !out.Valid {
		t.Fatalf("expected valid=true: %+v", out)
	}
	if out.MongoAddr != "127.0.0.1:28000" {
		t.Fatalf("mongo_addr=%q want overridden 127.0.0.1:28000", out.MongoAddr)
	}
	if out.NativeAddr != "127.0.0.1:7199" {
		t.Fatalf("native_addr=%q want preserved 127.0.0.1:7199", out.NativeAddr)
	}
	if out.MetricsAddr != "127.0.0.1:9199" {
		t.Fatalf("metrics_addr=%q want preserved 127.0.0.1:9199", out.MetricsAddr)
	}
	if len(out.Shards) != 2 || out.Shards[0] != "alpha" || out.Shards[1] != "beta" {
		t.Fatalf("shards=%v want [alpha beta]", out.Shards)
	}
	if out.RouteCount != 2 {
		t.Fatalf("route_count=%d want 2 (1 from JSON + 1 from CLI)", out.RouteCount)
	}
}

func TestRunArgs_InvalidInputs(t *testing.T) {
	dir := t.TempDir()

	unknownFieldPath := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknownFieldPath, []byte(`{"data_dir":"/tmp/x","shards":[{"group_id":"s1","replicas":[{"node_id":"n1"}]}],"unknown_field":true}`), 0o644); err != nil {
		t.Fatalf("write unknown.json: %v", err)
	}

	badDurationPath := filepath.Join(dir, "bad_dur.json")
	if err := os.WriteFile(badDurationPath, []byte(`{"data_dir":"/tmp/x","shards":[{"group_id":"s1","replicas":[{"node_id":"n1"}]}],"reaper_interval":"not-a-duration"}`), 0o644); err != nil {
		t.Fatalf("write bad_dur.json: %v", err)
	}

	negDurationPath := filepath.Join(dir, "neg_dur.json")
	if err := os.WriteFile(negDurationPath, []byte(`{"data_dir":"/tmp/x","shards":[{"group_id":"s1","replicas":[{"node_id":"n1"}]}],"orphan_abort_age":"-5s"}`), 0o644); err != nil {
		t.Fatalf("write neg_dur.json: %v", err)
	}

	trailingJSONPath := filepath.Join(dir, "trailing.json")
	if err := os.WriteFile(trailingJSONPath, []byte(`{"data_dir":"/tmp/x","shards":[{"group_id":"s1","replicas":[{"node_id":"n1"}]}]}{}`), 0o644); err != nil {
		t.Fatalf("write trailing.json: %v", err)
	}

	cases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "unknown flag",
			args:    []string{"-not-a-real-flag"},
			wantErr: "flag provided but not defined",
		},
		{
			name:    "unexpected positional arg",
			args:    []string{"-mode", "validate", "extra"},
			wantErr: "unexpected positional arguments",
		},
		{
			name:    "invalid mode",
			args:    []string{"-mode", "bogus"},
			wantErr: "unsupported -mode",
		},
		{
			name:    "zero shards",
			args:    []string{"-mode", "validate", "-shards", "0"},
			wantErr: "-shards must be >= 1",
		},
		{
			name:    "zero replicas",
			args:    []string{"-mode", "validate", "-replicas", "0"},
			wantErr: "-replicas must be >= 1",
		},
		{
			name:    "bad route missing equals",
			args:    []string{"-mode", "validate", "-routes", "app.accounts"},
			wantErr: "invalid -routes entry",
		},
		{
			name:    "bad route missing dot",
			args:    []string{"-mode", "validate", "-routes", "accounts=shard-1"},
			wantErr: "invalid -routes namespace",
		},
		{
			name:    "bad route empty group",
			args:    []string{"-mode", "validate", "-routes", "app.accounts="},
			wantErr: "invalid -routes entry",
		},
		{
			name:    "bad route trailing comma",
			args:    []string{"-mode", "validate", "-routes", "app.accounts=shard-1,"},
			wantErr: "invalid -routes entry",
		},
		{
			name:    "duplicate route key",
			args:    []string{"-mode", "validate", "-routes", "app.accounts=shard-1,app.accounts=shard-2"},
			wantErr: "duplicate -routes namespace",
		},
		{
			name:    "route referencing unknown shard",
			args:    []string{"-mode", "validate", "-routes", "app.accounts=shard-99"},
			wantErr: "unknown shard group",
		},
		{
			name:    "invalid profile",
			args:    []string{"-mode", "validate", "-profile", "bogus_profile"},
			wantErr: "unsupported TreeDB profile",
		},
		{
			name:    "negative reaper interval",
			args:    []string{"-mode", "validate", "-reaper-interval", "-10ms"},
			wantErr: "-reaper-interval must be non-negative",
		},
		{
			name:    "missing config file",
			args:    []string{"-mode", "validate", "-config", filepath.Join(dir, "does-not-exist.json")},
			wantErr: "open config",
		},
		{
			name:    "unknown JSON field",
			args:    []string{"-mode", "validate", "-config", unknownFieldPath},
			wantErr: "unknown field",
		},
		{
			name:    "invalid duration string in JSON",
			args:    []string{"-mode", "validate", "-config", badDurationPath},
			wantErr: "parse duration",
		},
		{
			name:    "negative duration in JSON",
			args:    []string{"-mode", "validate", "-config", negDurationPath},
			wantErr: "must be non-negative",
		},
		{
			name:    "trailing JSON data",
			args:    []string{"-mode", "validate", "-config", trailingJSONPath},
			wantErr: "unexpected trailing JSON value",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := runArgs(context.Background(), tc.args, &stdout, &stderr)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil (stdout=%q)", tc.wantErr, stdout.String())
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error=%q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}
