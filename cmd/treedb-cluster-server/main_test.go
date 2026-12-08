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
		"-in-memory-transport",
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
		{
			name:    "mismatched tls-cert without tls-key",
			args:    []string{"-mode", "validate", "-tls-cert", "/tmp/server.crt"},
			wantErr: "TLSCertFile and TLSKeyFile must be supplied together",
		},
		{
			name:    "tls-require-client-cert without tls-ca",
			args:    []string{"-mode", "validate", "-tls-cert", "/tmp/server.crt", "-tls-key", "/tmp/server.key", "-tls-require-client-cert"},
			wantErr: "TLSCAFile is required when RequireClientCert is enabled",
		},
		{
			name:    "plaintext non-loopback mongo-addr without allow-insecure-remote",
			args:    []string{"-mode", "validate", "-mongo-addr", "0.0.0.0:27017"},
			wantErr: "refusing plaintext non-loopback",
		},
		{
			name:    "invalid bootstrap-user format",
			args:    []string{"-mode", "validate", "-auth", "-bootstrap-user", "missingcolon"},
			wantErr: "invalid -bootstrap-user",
		},
		{
			name:    "multi-replica TCP without static raft_addr rejected",
			args:    []string{"-mode", "validate", "-shards", "2", "-replicas", "2"},
			wantErr: "multi-replica TCP shard requires non-empty static raft_addr",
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

func TestRunArgs_ValidateTLSAuthAndStaticRaftAddr(t *testing.T) {
	dir := t.TempDir()

	// 1. CLI flags: -tls-cert/-tls-key + -auth + repeatable -bootstrap-user + -allow-ephemeral-multi-replica-raft-addr
	var stdout, stderr bytes.Buffer
	args := []string{
		"-mode", "validate",
		"-data-dir", dir,
		"-shards", "2",
		"-replicas", "3",
		"-allow-ephemeral-multi-replica-raft-addr",
		"-tls-cert", "/tmp/server.crt",
		"-tls-key", "/tmp/server.key",
		"-auth",
		"-bootstrap-user", "alice:secret1",
		"-bootstrap-user", "app:bob:secret2",
	}
	if err := runArgs(context.Background(), args, &stdout, &stderr); err != nil {
		t.Fatalf("runArgs TLS+auth validate: %v (stderr=%s)", err, stderr.String())
	}
	if strings.Contains(stdout.String(), "secret1") || strings.Contains(stdout.String(), "secret2") {
		t.Fatalf("validate output leaked password: %s", stdout.String())
	}
	var out validateOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode validate JSON: %v", err)
	}
	if !out.Valid || !out.TLSEnabled || !out.AuthEnabled {
		t.Fatalf("unexpected validate output: %+v", out)
	}

	// 2. JSON config with static multi-replica TCP raft_addr, TLS, and bootstrap_users.
	cfgPath := filepath.Join(dir, "prod.json")
	cfgJSON := `{
  "data_dir": "` + filepath.ToSlash(filepath.Join(dir, "data")) + `",
  "mongo_addr": "0.0.0.0:27017",
  "tls_cert_file": "/tmp/server.crt",
  "tls_key_file": "/tmp/server.key",
  "tls_ca_file": "/tmp/ca.pem",
  "require_client_cert": true,
  "tls_handshake_timeout": "5s",
  "authentication_enabled": true,
  "bootstrap_users": [
    {"username": "admin", "password": "pw1", "database": "admin"},
    {"username": "reader", "password": "pw2", "roles": ["read"]}
  ],
  "shards": [
    {
      "group_id": "shard-1",
      "replicas": [
        {"node_id": "s1-n1", "raft_addr": "127.0.0.1:24101"},
        {"node_id": "s1-n2", "raft_addr": "127.0.0.1:24102"},
        {"node_id": "s1-n3", "raft_addr": "127.0.0.1:24103"}
      ]
    }
  ]
}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o644); err != nil {
		t.Fatalf("write prod.json: %v", err)
	}
	loaded, err := loadClusterConfigFile(cfgPath)
	if err != nil {
		t.Fatalf("loadClusterConfigFile: %v", err)
	}
	if !loaded.AuthenticationEnabled || !loaded.RequireClientCert || loaded.TLSHandshakeTimeout != 5*time.Second || len(loaded.BootstrapUsers) != 2 {
		t.Fatalf("unexpected loaded TLS/auth config: %+v", loaded)
	}

	stdout.Reset()
	stderr.Reset()
	if err := runArgs(context.Background(), []string{"-mode", "validate", "-config", cfgPath}, &stdout, &stderr); err != nil {
		t.Fatalf("runArgs(-config prod.json): %v (stderr=%s)", err, stderr.String())
	}

	// 3. Parse helper checks default database "admin" for user:pass and explicit db for db:user:pass.
	parsed, err := parseBootstrapUserFlags([]string{"alice:pass1", "mydb:bob:pass:with:colons"})
	if err != nil {
		t.Fatalf("parseBootstrapUserFlags: %v", err)
	}
	if len(parsed) != 2 || parsed[0].Database != "admin" || parsed[0].Username != "alice" || parsed[0].Password != "pass1" {
		t.Fatalf("unexpected parsed[0]: %+v", parsed)
	}
	if parsed[1].Database != "mydb" || parsed[1].Username != "bob" || parsed[1].Password != "pass:with:colons" {
		t.Fatalf("unexpected parsed[1]: %+v", parsed[1])
	}

	// 4. Malformed -bootstrap-user errors and flag String() must never leak passwords.
	for _, bad := range []string{":supersecret123", "admin::supersecret123", "supersecret123"} {
		var outBuf, errBuf bytes.Buffer
		err := runArgs(context.Background(), []string{"-mode", "validate", "-auth", "-bootstrap-user", bad}, &outBuf, &errBuf)
		if err == nil {
			t.Fatalf("expected error for malformed -bootstrap-user %q, got nil", bad)
		}
		if strings.Contains(err.Error(), "supersecret123") || strings.Contains(errBuf.String(), "supersecret123") {
			t.Fatalf("malformed -bootstrap-user leaked password: err=%q stderr=%q", err.Error(), errBuf.String())
		}
	}
	var flagVals bootstrapUserFlags
	if got := flagVals.String(); got != "" {
		t.Fatalf("empty bootstrapUserFlags.String()=%q want empty", got)
	}
	_ = flagVals.Set("alice:supersecret123")
	if got := flagVals.String(); got != "[redacted]" || strings.Contains(got, "supersecret123") {
		t.Fatalf("populated bootstrapUserFlags.String()=%q want [redacted]", got)
	}
}
