package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	mongogateway "github.com/snissn/gomap/TreeDB/mongo_gateway"
)

const (
	binaryName           = "treedb-cluster-server"
	maxConfigFileBytes   = 8 << 20 // 8 MiB
	pprofShutdownTimeout = 5 * time.Second

	defaultDataDir               = "/tmp/treedb-cluster-server"
	defaultMongoAddr             = "127.0.0.1:27017"
	defaultNativeAddr            = "127.0.0.1:7100"
	defaultMetricsAddr           = "127.0.0.1:9100"
	defaultShards                = 2
	defaultReplicas              = 1
	defaultReaperInterval        = 100 * time.Millisecond
	defaultOrphanAbortAge        = 30 * time.Second
	defaultLeaderElectionTimeout = 15 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runArgs(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "%s: %v\n", binaryName, err)
		os.Exit(1)
	}
}

type jsonDuration time.Duration

func (d *jsonDuration) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*d = 0
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return fmt.Errorf("invalid duration string: %w", err)
		}
		if strings.TrimSpace(s) == "" {
			*d = 0
			return nil
		}
		parsed, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("parse duration %q: %w", s, err)
		}
		if parsed < 0 {
			return fmt.Errorf("duration %q must be non-negative", s)
		}
		*d = jsonDuration(parsed)
		return nil
	}
	var ns int64
	if err := json.Unmarshal(trimmed, &ns); err != nil {
		return fmt.Errorf("duration must be a string (e.g. \"100ms\") or integer nanoseconds: %w", err)
	}
	if ns < 0 {
		return fmt.Errorf("duration %d must be non-negative", ns)
	}
	*d = jsonDuration(time.Duration(ns))
	return nil
}

type clusterConfigFile struct {
	DataDir               string                            `json:"data_dir"`
	Profile               treedb.Profile                    `json:"profile,omitempty"`
	MongoAddr             string                            `json:"mongo_addr,omitempty"`
	NativeAddr            string                            `json:"native_addr,omitempty"`
	MetricsAddr           string                            `json:"metrics_addr,omitempty"`
	InMemoryTransport     bool                              `json:"in_memory_transport,omitempty"`
	Shards                []mongogateway.ClusterShardConfig `json:"shards"`
	Routes                map[string]string                 `json:"routes,omitempty"`
	DatabaseGroups        map[string][]string               `json:"database_groups,omitempty"`
	ReaperInterval        jsonDuration                      `json:"reaper_interval,omitempty"`
	OrphanAbortAge        jsonDuration                      `json:"orphan_abort_age,omitempty"`
	DisableReaper         bool                              `json:"disable_reaper,omitempty"`
	LeaderElectionTimeout jsonDuration                      `json:"leader_election_timeout,omitempty"`
}

func (f clusterConfigFile) toBootstrapConfig() mongogateway.ClusterBootstrapConfig {
	return mongogateway.ClusterBootstrapConfig{
		DataDir:               f.DataDir,
		Profile:               f.Profile,
		MongoAddr:             f.MongoAddr,
		NativeAddr:            f.NativeAddr,
		MetricsAddr:           f.MetricsAddr,
		InMemoryTransport:     f.InMemoryTransport,
		Shards:                f.Shards,
		Routes:                f.Routes,
		DatabaseGroups:        f.DatabaseGroups,
		ReaperInterval:        time.Duration(f.ReaperInterval),
		OrphanAbortAge:        time.Duration(f.OrphanAbortAge),
		DisableReaper:         f.DisableReaper,
		LeaderElectionTimeout: time.Duration(f.LeaderElectionTimeout),
	}
}

type versionOutput struct {
	Binary    string `json:"binary"`
	GoVersion string `json:"go_version"`
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	Revision  string `json:"revision,omitempty"`
}

type validateOutput struct {
	Valid       bool     `json:"valid"`
	DataDir     string   `json:"data_dir"`
	Profile     string   `json:"profile"`
	MongoAddr   string   `json:"mongo_addr,omitempty"`
	NativeAddr  string   `json:"native_addr,omitempty"`
	MetricsAddr string   `json:"metrics_addr,omitempty"`
	Shards      []string `json:"shards"`
	RouteCount  int      `json:"route_count"`
}

type readyEvent struct {
	Event       string   `json:"event"`
	MongoAddr   string   `json:"mongo_addr,omitempty"`
	NativeAddr  string   `json:"native_addr,omitempty"`
	MetricsAddr string   `json:"metrics_addr,omitempty"`
	Shards      []string `json:"shards"`
}

func runArgs(ctx context.Context, args []string, stdout, stderr io.Writer) (retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}

	fs := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("config", "", "optional path to JSON cluster configuration file")
	mode := fs.String("mode", "serve", "execution mode: serve, validate, or version")
	dataDir := fs.String("data-dir", defaultDataDir, "cluster data directory")
	profile := fs.String("profile", string(treedb.ProfileCommandWALDurable), "TreeDB profile: "+treedb.ProfileFlagHelp)
	mongoAddr := fs.String("mongo-addr", defaultMongoAddr, "Mongo wire TCP listen address (empty disables)")
	nativeAddr := fs.String("native-addr", defaultNativeAddr, "TDB1 nativewire TCP listen address (empty disables)")
	metricsAddr := fs.String("metrics-addr", defaultMetricsAddr, "HTTP health/metrics listen address (empty disables)")
	shards := fs.Int("shards", defaultShards, "number of quickstart Raft shard groups (shard-1..shard-N)")
	replicas := fs.Int("replicas", defaultReplicas, "number of Raft replicas per quickstart shard group")
	routesFlag := fs.String("routes", "", "comma-separated db.coll=groupID route overrides")
	inMemoryTransport := fs.Bool("in-memory-transport", false, "use in-memory Raft transport instead of TCP")
	reaperInterval := fs.Duration("reaper-interval", defaultReaperInterval, "2PC recovery reaper sweep interval")
	orphanAbortAge := fs.Duration("orphan-abort-age", defaultOrphanAbortAge, "age threshold before reaping orphaned prepared 2PC transactions")
	disableReaper := fs.Bool("disable-reaper", false, "disable background 2PC recovery reaper")
	leaderElectionTimeout := fs.Duration("leader-election-timeout", defaultLeaderElectionTimeout, "timeout waiting for initial Raft shard leader election")
	pprofAddr := fs.String("pprof", "", "optional net/http/pprof listen address, e.g. 127.0.0.1:6060")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}

	normalizedMode := strings.ToLower(strings.TrimSpace(*mode))
	switch normalizedMode {
	case "version":
		out := versionOutput{
			Binary:    binaryName,
			GoVersion: runtime.Version(),
			GOOS:      runtime.GOOS,
			GOARCH:    runtime.GOARCH,
			Revision:  vcsRevision(),
		}
		return writeJSONLine(stdout, out)
	case "validate", "serve":
	default:
		return fmt.Errorf("unsupported -mode %q (allowed: serve, validate, version)", *mode)
	}

	explicit := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		explicit[f.Name] = true
	})

	var cfg mongogateway.ClusterBootstrapConfig
	if strings.TrimSpace(*configPath) != "" {
		loaded, err := loadClusterConfigFile(*configPath)
		if err != nil {
			return err
		}
		cfg = loaded
		if explicit["data-dir"] {
			cfg.DataDir = *dataDir
		}
		if explicit["profile"] {
			cfg.Profile = treedb.Profile(*profile)
		}
		if explicit["mongo-addr"] {
			cfg.MongoAddr = *mongoAddr
		}
		if explicit["native-addr"] {
			cfg.NativeAddr = *nativeAddr
		}
		if explicit["metrics-addr"] {
			cfg.MetricsAddr = *metricsAddr
		}
		if explicit["in-memory-transport"] {
			cfg.InMemoryTransport = *inMemoryTransport
		}
		if explicit["reaper-interval"] {
			if *reaperInterval < 0 {
				return fmt.Errorf("-reaper-interval must be non-negative: %v", *reaperInterval)
			}
			cfg.ReaperInterval = *reaperInterval
		}
		if explicit["orphan-abort-age"] {
			if *orphanAbortAge < 0 {
				return fmt.Errorf("-orphan-abort-age must be non-negative: %v", *orphanAbortAge)
			}
			cfg.OrphanAbortAge = *orphanAbortAge
		}
		if explicit["disable-reaper"] {
			cfg.DisableReaper = *disableReaper
		}
		if explicit["leader-election-timeout"] {
			if *leaderElectionTimeout < 0 {
				return fmt.Errorf("-leader-election-timeout must be non-negative: %v", *leaderElectionTimeout)
			}
			cfg.LeaderElectionTimeout = *leaderElectionTimeout
		}
		if explicit["shards"] || explicit["replicas"] {
			built, err := buildQuickstartShards(*shards, *replicas)
			if err != nil {
				return err
			}
			cfg.Shards = built
		}
		if explicit["routes"] {
			parsedRoutes, err := parseRoutesFlag(*routesFlag)
			if err != nil {
				return err
			}
			if len(parsedRoutes) == 0 {
				cfg.Routes = nil
			} else {
				if cfg.Routes == nil {
					cfg.Routes = make(map[string]string, len(parsedRoutes))
				}
				for k, v := range parsedRoutes {
					cfg.Routes[k] = v
				}
			}
		}
	} else {
		if *reaperInterval < 0 {
			return fmt.Errorf("-reaper-interval must be non-negative: %v", *reaperInterval)
		}
		if *orphanAbortAge < 0 {
			return fmt.Errorf("-orphan-abort-age must be non-negative: %v", *orphanAbortAge)
		}
		if *leaderElectionTimeout < 0 {
			return fmt.Errorf("-leader-election-timeout must be non-negative: %v", *leaderElectionTimeout)
		}
		builtShards, err := buildQuickstartShards(*shards, *replicas)
		if err != nil {
			return err
		}
		parsedRoutes, err := parseRoutesFlag(*routesFlag)
		if err != nil {
			return err
		}
		cfg = mongogateway.ClusterBootstrapConfig{
			DataDir:               *dataDir,
			Profile:               treedb.Profile(*profile),
			MongoAddr:             *mongoAddr,
			NativeAddr:            *nativeAddr,
			MetricsAddr:           *metricsAddr,
			InMemoryTransport:     *inMemoryTransport,
			Shards:                builtShards,
			Routes:                parsedRoutes,
			ReaperInterval:        *reaperInterval,
			OrphanAbortAge:        *orphanAbortAge,
			DisableReaper:         *disableReaper,
			LeaderElectionTimeout: *leaderElectionTimeout,
		}
	}

	if err := cfg.Validate(); err != nil {
		return err
	}

	shardNames := make([]string, 0, len(cfg.Shards))
	for _, sh := range cfg.Shards {
		shardNames = append(shardNames, sh.GroupID)
	}

	if normalizedMode == "validate" {
		effectiveProfile, _ := treedb.ParsePublicProfile(string(cfg.Profile), treedb.ProfileCommandWALDurable)
		out := validateOutput{
			Valid:       true,
			DataDir:     cfg.DataDir,
			Profile:     string(effectiveProfile),
			MongoAddr:   cfg.MongoAddr,
			NativeAddr:  cfg.NativeAddr,
			MetricsAddr: cfg.MetricsAddr,
			Shards:      shardNames,
			RouteCount:  len(cfg.Routes),
		}
		return writeJSONLine(stdout, out)
	}

	var stderrMu sync.Mutex
	cfg.OnReaperError = func(txnID, groupID string, err error) {
		stderrMu.Lock()
		defer stderrMu.Unlock()
		_, _ = fmt.Fprintf(stderr, "%s: 2pc reaper error txn=%s group=%s: %v\n", binaryName, txnID, groupID, err)
	}

	if addr := strings.TrimSpace(*pprofAddr); addr != "" {
		pprofLn, err := net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("listen pprof %q: %w", addr, err)
		}
		pprofSrv := &http.Server{
			Handler:           http.DefaultServeMux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), pprofShutdownTimeout)
			defer cancel()
			if err := pprofSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				retErr = errors.Join(retErr, fmt.Errorf("shutdown pprof: %w", err))
			}
		}()
		go func() {
			if err := pprofSrv.Serve(pprofLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
				stderrMu.Lock()
				_, _ = fmt.Fprintf(stderr, "%s: pprof server error: %v\n", binaryName, err)
				stderrMu.Unlock()
			}
		}()
	}

	srv, err := mongogateway.OpenClusterBootstrap(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		if err := srv.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close cluster: %w", err))
		}
	}()

	ready := readyEvent{
		Event:       "ready",
		MongoAddr:   srv.MongoAddr(),
		NativeAddr:  srv.NativeAddr(),
		MetricsAddr: srv.MetricsAddr(),
		Shards:      shardNames,
	}
	if err := writeJSONLine(stdout, ready); err != nil {
		return fmt.Errorf("write ready event: %w", err)
	}

	<-ctx.Done()
	return nil
}

func loadClusterConfigFile(path string) (mongogateway.ClusterBootstrapConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return mongogateway.ClusterBootstrapConfig{}, fmt.Errorf("open config %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxConfigFileBytes+1))
	if err != nil {
		return mongogateway.ClusterBootstrapConfig{}, fmt.Errorf("read config %q: %w", path, err)
	}
	if len(data) > maxConfigFileBytes {
		return mongogateway.ClusterBootstrapConfig{}, fmt.Errorf("config %q exceeds maximum size of %d bytes", path, maxConfigFileBytes)
	}

	var fileCfg clusterConfigFile
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&fileCfg); err != nil {
		return mongogateway.ClusterBootstrapConfig{}, fmt.Errorf("decode config %q: %w", path, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return mongogateway.ClusterBootstrapConfig{}, fmt.Errorf("decode config %q: unexpected trailing JSON value", path)
		}
		return mongogateway.ClusterBootstrapConfig{}, fmt.Errorf("decode config %q: trailing data: %w", path, err)
	}
	return fileCfg.toBootstrapConfig(), nil
}

func buildQuickstartShards(shardCount, replicaCount int) ([]mongogateway.ClusterShardConfig, error) {
	if shardCount <= 0 {
		return nil, fmt.Errorf("-shards must be >= 1 (got %d)", shardCount)
	}
	if replicaCount <= 0 {
		return nil, fmt.Errorf("-replicas must be >= 1 (got %d)", replicaCount)
	}
	shards := make([]mongogateway.ClusterShardConfig, 0, shardCount)
	for i := 1; i <= shardCount; i++ {
		groupID := fmt.Sprintf("shard-%d", i)
		replicas := make([]mongogateway.ClusterReplicaConfig, 0, replicaCount)
		for j := 1; j <= replicaCount; j++ {
			replicas = append(replicas, mongogateway.ClusterReplicaConfig{
				NodeID: fmt.Sprintf("shard-%d-node-%d", i, j),
			})
		}
		shards = append(shards, mongogateway.ClusterShardConfig{
			GroupID:  groupID,
			Replicas: replicas,
		})
	}
	return shards, nil
}

func parseRoutesFlag(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")
	routes := make(map[string]string, len(parts))
	for _, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			return nil, fmt.Errorf("invalid -routes entry: empty item in %q", raw)
		}
		ns, groupID, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("invalid -routes entry %q (expected db.coll=groupID)", entry)
		}
		ns = strings.TrimSpace(ns)
		groupID = strings.TrimSpace(groupID)
		if ns == "" || groupID == "" {
			return nil, fmt.Errorf("invalid -routes entry %q (expected non-empty db.coll=groupID)", entry)
		}
		dbName, collName, hasDot := strings.Cut(ns, ".")
		if !hasDot || strings.TrimSpace(dbName) == "" || strings.TrimSpace(collName) == "" {
			return nil, fmt.Errorf("invalid -routes namespace %q (expected db.coll)", ns)
		}
		if _, dup := routes[ns]; dup {
			return nil, fmt.Errorf("duplicate -routes namespace %q", ns)
		}
		routes[ns] = groupID
	}
	return routes, nil
}

func vcsRevision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" {
			return s.Value
		}
	}
	return ""
}

func writeJSONLine(w io.Writer, payload any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(payload)
}
