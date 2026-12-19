package mongogateway

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	hraft "github.com/hashicorp/raft"
	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/raftapply"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftfsm"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
)

const (
	defaultClusterReaperInterval        = 100 * time.Millisecond
	defaultClusterOrphanAbortAge        = 30 * time.Second
	defaultClusterLeaderElectionTimeout = 15 * time.Second
	defaultClusterChangeStreamHistory   = 256
	defaultClusterMetricsShutdownWait   = 5 * time.Second
)

// ClusterReplicaConfig configures one Raft replica within a shard group.
type ClusterReplicaConfig struct {
	NodeID   string `json:"node_id"`
	RaftAddr string `json:"raft_addr,omitempty"`
}

// ClusterShardConfig configures one Raft shard group and its replicas.
type ClusterShardConfig struct {
	GroupID  string                 `json:"group_id"`
	Replicas []ClusterReplicaConfig `json:"replicas"`
}

// ClusterBootstrapUserConfig configures a SCRAM-SHA-256 user to upsert into
// the cluster AuthCatalog before serving Mongo wire traffic.
type ClusterBootstrapUserConfig struct {
	Username string   `json:"username"`
	Password string   `json:"password"`
	Database string   `json:"database,omitempty"`
	Roles    []string `json:"roles,omitempty"`
}

// ClusterBootstrapConfig configures an end-to-end multi-shard Raft TreeDB
// cluster hosting Mongo wire, TDB1 nativewire, and HTTP health/metrics
// endpoints backed by durable 2PC coordinator/participant WALs.
type ClusterBootstrapConfig struct {
	DataDir                            string                                 `json:"data_dir"`
	Profile                            treedb.Profile                         `json:"profile,omitempty"`
	MongoAddr                          string                                 `json:"mongo_addr,omitempty"`
	NativeAddr                         string                                 `json:"native_addr,omitempty"`
	MetricsAddr                        string                                 `json:"metrics_addr,omitempty"`
	InMemoryTransport                  bool                                   `json:"in_memory_transport,omitempty"`
	AllowEphemeralMultiReplicaRaftAddr bool                                   `json:"allow_ephemeral_multi_replica_raft_addr,omitempty"`
	Shards                             []ClusterShardConfig                   `json:"shards"`
	Routes                             map[string]string                      `json:"routes,omitempty"`
	DatabaseGroups                     map[string][]string                    `json:"database_groups,omitempty"`
	ReaperInterval                     time.Duration                          `json:"reaper_interval,omitempty"`
	OrphanAbortAge                     time.Duration                          `json:"orphan_abort_age,omitempty"`
	DisableReaper                      bool                                   `json:"disable_reaper,omitempty"`
	LeaderElectionTimeout              time.Duration                          `json:"leader_election_timeout,omitempty"`
	TLSCertFile                        string                                 `json:"tls_cert_file,omitempty"`
	TLSKeyFile                         string                                 `json:"tls_key_file,omitempty"`
	TLSCAFile                          string                                 `json:"tls_ca_file,omitempty"`
	RequireClientCert                  bool                                   `json:"require_client_cert,omitempty"`
	TLSMinVersion                      uint16                                 `json:"tls_min_version,omitempty"`
	TLSHandshakeTimeout                time.Duration                          `json:"tls_handshake_timeout,omitempty"`
	AllowInsecureRemote                bool                                   `json:"allow_insecure_remote,omitempty"`
	AuthenticationEnabled              bool                                   `json:"authentication_enabled,omitempty"`
	BootstrapUsers                     []ClusterBootstrapUserConfig           `json:"bootstrap_users,omitempty"`
	OnReaperError                      func(txnID, groupID string, err error) `json:"-"`
}

// Validate checks cfg for structural, routing, and path-safety errors.
func (cfg ClusterBootstrapConfig) Validate() error {
	if strings.TrimSpace(cfg.DataDir) == "" {
		return errors.New("mongogateway: cluster bootstrap requires non-empty DataDir")
	}
	if _, ok := treedb.ParsePublicProfile(string(cfg.Profile), treedb.ProfileCommandWALDurable); !ok {
		return fmt.Errorf("mongogateway: cluster bootstrap unsupported TreeDB profile %q; allowed: %s", cfg.Profile, treedb.ProfileFlagHelp)
	}
	if cfg.ReaperInterval < 0 {
		return fmt.Errorf("mongogateway: cluster bootstrap reaper_interval must be >= 0 (got %s)", cfg.ReaperInterval)
	}
	if cfg.OrphanAbortAge < 0 {
		return fmt.Errorf("mongogateway: cluster bootstrap orphan_abort_age must be >= 0 (got %s)", cfg.OrphanAbortAge)
	}
	if cfg.LeaderElectionTimeout < 0 {
		return fmt.Errorf("mongogateway: cluster bootstrap leader_election_timeout must be >= 0 (got %s)", cfg.LeaderElectionTimeout)
	}
	if len(cfg.Shards) == 0 {
		return errors.New("mongogateway: cluster bootstrap requires at least one shard")
	}
	shardSet := make(map[string]struct{}, len(cfg.Shards))
	for i, shard := range cfg.Shards {
		if err := validateClusterPathSegment("shard group_id", shard.GroupID); err != nil {
			return fmt.Errorf("mongogateway: cluster bootstrap shards[%d]: %w", i, err)
		}
		if _, dup := shardSet[shard.GroupID]; dup {
			return fmt.Errorf("mongogateway: cluster bootstrap duplicate shard group_id %q", shard.GroupID)
		}
		shardSet[shard.GroupID] = struct{}{}
		if len(shard.Replicas) == 0 {
			return fmt.Errorf("mongogateway: cluster bootstrap shard %q requires at least one replica", shard.GroupID)
		}
		requireStaticRaftAddr := len(shard.Replicas) > 1 && !cfg.InMemoryTransport && !cfg.AllowEphemeralMultiReplicaRaftAddr
		nodeSet := make(map[string]struct{}, len(shard.Replicas))
		for j, rep := range shard.Replicas {
			if err := validateClusterPathSegment("replica node_id", rep.NodeID); err != nil {
				return fmt.Errorf("mongogateway: cluster bootstrap shard %q replicas[%d]: %w", shard.GroupID, j, err)
			}
			if _, dup := nodeSet[rep.NodeID]; dup {
				return fmt.Errorf("mongogateway: cluster bootstrap shard %q duplicate replica node_id %q", shard.GroupID, rep.NodeID)
			}
			nodeSet[rep.NodeID] = struct{}{}
			if requireStaticRaftAddr {
				if err := validateStaticRaftAddr(rep.RaftAddr); err != nil {
					return fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q: %w", shard.GroupID, rep.NodeID, err)
				}
			}
		}
	}
	tlsCertFile := strings.TrimSpace(cfg.TLSCertFile)
	tlsKeyFile := strings.TrimSpace(cfg.TLSKeyFile)
	tlsCAFile := strings.TrimSpace(cfg.TLSCAFile)
	if (tlsCertFile == "") != (tlsKeyFile == "") {
		return errors.New("mongogateway: cluster bootstrap TLSCertFile and TLSKeyFile must be supplied together")
	}
	if cfg.RequireClientCert && tlsCAFile == "" {
		return errors.New("mongogateway: cluster bootstrap TLSCAFile is required when RequireClientCert is enabled")
	}
	if cfg.RequireClientCert && tlsCertFile == "" {
		return errors.New("mongogateway: cluster bootstrap TLSCertFile and TLSKeyFile are required when RequireClientCert is enabled")
	}
	if cfg.TLSMinVersion != 0 && cfg.TLSMinVersion != tls.VersionTLS12 && cfg.TLSMinVersion != tls.VersionTLS13 {
		return errors.New("mongogateway: cluster bootstrap TLSMinVersion must be TLS 1.2 or TLS 1.3")
	}
	if cfg.TLSHandshakeTimeout < 0 {
		return fmt.Errorf("mongogateway: cluster bootstrap tls_handshake_timeout must be >= 0 (got %s)", cfg.TLSHandshakeTimeout)
	}
	if mongoAddr := strings.TrimSpace(cfg.MongoAddr); mongoAddr != "" && tlsCertFile == "" {
		if !isLoopbackHostPort(mongoAddr) {
			if cfg.AuthenticationEnabled {
				return fmt.Errorf("mongogateway: cluster bootstrap refusing password authentication on plaintext non-loopback mongo_addr %q; configure TLS", mongoAddr)
			}
			if !cfg.AllowInsecureRemote {
				return fmt.Errorf("mongogateway: cluster bootstrap refusing plaintext non-loopback mongo_addr %q; configure TLS or set allow_insecure_remote", mongoAddr)
			}
		}
	}
	for i, user := range cfg.BootstrapUsers {
		if strings.TrimSpace(user.Username) == "" {
			return fmt.Errorf("mongogateway: cluster bootstrap bootstrap_users[%d]: username must be non-empty", i)
		}
		if user.Password == "" {
			return fmt.Errorf("mongogateway: cluster bootstrap bootstrap_users[%d]: password must be non-empty", i)
		}
		if len(user.Roles) > 0 {
			grants, err := parseBootstrapUserRoles(user.Roles)
			if err != nil {
				return fmt.Errorf("mongogateway: cluster bootstrap bootstrap_users[%d]: %w", i, err)
			}
			if _, err := canonicalAuthRoles(grants); err != nil {
				return fmt.Errorf("mongogateway: cluster bootstrap bootstrap_users[%d]: %w", i, err)
			}
		}
	}
	for routeKey, groupID := range cfg.Routes {
		if strings.TrimSpace(routeKey) == "" {
			return errors.New("mongogateway: cluster bootstrap route key must be non-empty")
		}
		if _, ok := shardSet[groupID]; !ok {
			return fmt.Errorf("mongogateway: cluster bootstrap route %q references unknown shard group %q", routeKey, groupID)
		}
	}
	for dbName, groups := range cfg.DatabaseGroups {
		if strings.TrimSpace(dbName) == "" {
			return errors.New("mongogateway: cluster bootstrap database_groups key must be non-empty")
		}
		for _, groupID := range groups {
			if _, ok := shardSet[groupID]; !ok {
				return fmt.Errorf("mongogateway: cluster bootstrap database_groups[%q] references unknown shard group %q", dbName, groupID)
			}
		}
	}
	return nil
}

func validateClusterPathSegment(kind, value string) error {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || trimmed != value {
		return fmt.Errorf("%s must be non-empty without leading or trailing whitespace", kind)
	}
	if value == "." || value == ".." || strings.Contains(value, "..") {
		return fmt.Errorf("%s %q must not contain path traversal segments", kind, value)
	}
	if strings.ContainsAny(value, `/\:*?"<>|`+"\x00") {
		return fmt.Errorf("%s %q must not contain path separators or Windows-reserved filename characters", kind, value)
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 0x20 {
			return fmt.Errorf("%s %q must not contain control characters", kind, value)
		}
	}
	if strings.HasSuffix(value, ".") {
		return fmt.Errorf("%s %q must not end with a dot", kind, value)
	}
	if isWindowsReservedDeviceName(value) {
		return fmt.Errorf("%s %q must not use a Windows-reserved device name", kind, value)
	}
	return nil
}

func validateStaticRaftAddr(raw string) error {
	addr := strings.TrimSpace(raw)
	if addr == "" {
		return errors.New("multi-replica TCP shard requires non-empty static raft_addr (or set in_memory_transport or allow_ephemeral_multi_replica_raft_addr)")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid static raft_addr %q: %w", addr, err)
	}
	if strings.TrimSpace(host) == "" {
		return fmt.Errorf("static raft_addr %q must specify a non-empty host", addr)
	}
	port = strings.TrimSpace(port)
	if port == "" || port == "0" {
		return fmt.Errorf("static raft_addr %q must specify a non-ephemeral port", addr)
	}
	portNum, err := strconv.Atoi(port)
	if err != nil {
		return fmt.Errorf("static raft_addr %q must specify a numeric port in [1, 65535]: %w", addr, err)
	}
	if portNum <= 0 || portNum > 65535 {
		return fmt.Errorf("static raft_addr %q port %d out of range [1, 65535]", addr, portNum)
	}
	return nil
}

func isLoopbackHostPort(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return false
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func parseBootstrapUserRoles(roles []string) ([]AuthRoleGrant, error) {
	grants := make([]AuthRoleGrant, 0, len(roles))
	for _, raw := range roles {
		r := strings.TrimSpace(raw)
		if r == "" {
			return nil, errors.New("role must be non-empty")
		}
		grants = append(grants, AuthRoleGrant{Role: AuthRole(r)})
	}
	return grants, nil
}

func isWindowsReservedDeviceName(value string) bool {
	base := value
	if dot := strings.IndexByte(base, '.'); dot >= 0 {
		base = base[:dot]
	}
	switch strings.ToUpper(base) {
	case "CON", "PRN", "AUX", "NUL",
		"COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
		"LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9":
		return true
	default:
		return false
	}
}

// ClusterShardStatus reports live leadership state for one Raft shard group.
type ClusterShardStatus struct {
	GroupID      string `json:"group_id"`
	HasLeader    bool   `json:"has_leader"`
	LeaderNodeID string `json:"leader_node_id,omitempty"`
	Term         uint64 `json:"term"`
	ReplicaCount int    `json:"replica_count"`
}

// ClusterBootstrapStatus reports live readiness, listener addresses, shard
// leadership state, and 2PC coordinator/participant/reaper metrics.
type ClusterBootstrapStatus struct {
	Ready       bool                 `json:"ready"`
	MongoAddr   string               `json:"mongo_addr,omitempty"`
	NativeAddr  string               `json:"native_addr,omitempty"`
	MetricsAddr string               `json:"metrics_addr,omitempty"`
	TLSEnabled  bool                 `json:"tls_enabled"`
	AuthEnabled bool                 `json:"auth_enabled"`
	Transport   *TransportStatus     `json:"transport,omitempty"`
	Shards      []ClusterShardStatus `json:"shards"`
	TwoPC       TwoPCClusterMetrics  `json:"twopc"`
}

type bootstrapReplicaResources struct {
	nodeID    raftcluster.NodeID
	dir       string
	db        *backenddb.DB
	manager   *collections.CollectionManager
	fsm       *raftfsm.FSM
	provider  *raftcluster.HashicorpRaftProvider
	submitter *raftcluster.SingleGroupSubmitter
	transport io.Closer
	adapter   *RaftShardReplica
}

type bootstrapShardResources struct {
	groupID    string
	replicas   []*bootstrapReplicaResources
	shardGroup *RaftShardGroup
}

// ClusterBootstrapServer owns a running multi-shard Raft TreeDB cluster along
// with its optional Mongo wire, TDB1 nativewire, and HTTP metrics listeners.
type ClusterBootstrapServer struct {
	cfg        ClusterBootstrapConfig
	shards     []*bootstrapShardResources
	coordStore *raftcluster.TwoPCCoordinatorStore
	submitter  *RaftMultiShardClusterSubmitter

	authDB           *treedb.DB
	transportStatus  TransportStatus
	hasTransport     bool
	transportMetrics *transportMetrics

	mongoServer   *Server
	mongoListener net.Listener
	mongoAddr     string

	nativeServer   *treenativewire.Server
	nativeListener net.Listener
	nativeAddr     string

	metricsServer       *http.Server
	metricsShutdownWait time.Duration
	metricsListener     net.Listener
	metricsAddr         string

	serveCtx    context.Context
	serveCancel context.CancelFunc
	serveWG     sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

type clusterBootstrapRaftTiming struct {
	heartbeatTimeout   time.Duration
	electionTimeout    time.Duration
	leaderLeaseTimeout time.Duration
}

// OpenClusterBootstrap validates cfg, opens durable per-replica TreeDB + Raft
// state and durable 2PC WALs, waits for initial shard leader election, starts
// configured protocol/metrics listeners, and returns the running cluster.
// On any initialization error, all partially opened resources are cleanly closed.
func OpenClusterBootstrap(ctx context.Context, cfg ClusterBootstrapConfig) (*ClusterBootstrapServer, error) {
	return openClusterBootstrap(ctx, cfg, clusterBootstrapRaftTiming{
		heartbeatTimeout:   150 * time.Millisecond,
		electionTimeout:    150 * time.Millisecond,
		leaderLeaseTimeout: 100 * time.Millisecond,
	})
}

func openClusterBootstrap(ctx context.Context, cfg ClusterBootstrapConfig, timing clusterBootstrapRaftTiming) (_ *ClusterBootstrapServer, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg.TLSCertFile = strings.TrimSpace(cfg.TLSCertFile)
	cfg.TLSKeyFile = strings.TrimSpace(cfg.TLSKeyFile)
	cfg.TLSCAFile = strings.TrimSpace(cfg.TLSCAFile)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	tlsMinVersion := cfg.TLSMinVersion
	if tlsMinVersion == 0 {
		tlsMinVersion = tls.VersionTLS12
	}
	tlsHandshakeTimeout := cfg.TLSHandshakeTimeout
	if tlsHandshakeTimeout == 0 {
		tlsHandshakeTimeout = defaultTLSHandshakeTimeout
	}
	tlsConfig, transportStatus, err := loadStandaloneTLS(StandaloneOptions{
		TLSCertFile:         cfg.TLSCertFile,
		TLSKeyFile:          cfg.TLSKeyFile,
		TLSCAFile:           cfg.TLSCAFile,
		RequireClientCert:   cfg.RequireClientCert,
		TLSMinVersion:       tlsMinVersion,
		TLSHandshakeTimeout: tlsHandshakeTimeout,
		AllowInsecureRemote: cfg.AllowInsecureRemote,
	})
	if err != nil {
		return nil, fmt.Errorf("mongogateway: cluster bootstrap load TLS: %w", err)
	}
	profile, _ := treedb.ParsePublicProfile(string(cfg.Profile), treedb.ProfileCommandWALDurable)
	reaperInterval := cfg.ReaperInterval
	if reaperInterval <= 0 {
		reaperInterval = defaultClusterReaperInterval
	}
	orphanAbortAge := cfg.OrphanAbortAge
	if orphanAbortAge <= 0 {
		orphanAbortAge = defaultClusterOrphanAbortAge
	}
	electionTimeout := cfg.LeaderElectionTimeout
	if electionTimeout <= 0 {
		electionTimeout = defaultClusterLeaderElectionTimeout
	}

	twopcDir := filepath.Join(cfg.DataDir, "twopc")
	if err := os.MkdirAll(twopcDir, 0o755); err != nil {
		return nil, fmt.Errorf("mongogateway: cluster bootstrap mkdir twopc dir: %w", err)
	}

	serveCtx, serveCancel := context.WithCancel(context.Background())
	s := &ClusterBootstrapServer{
		cfg:         cfg,
		shards:      make([]*bootstrapShardResources, 0, len(cfg.Shards)),
		serveCtx:    serveCtx,
		serveCancel: serveCancel,
	}
	defer func() {
		if retErr != nil {
			_ = s.Close()
		}
	}()

	disableApplySync := profile != treedb.ProfileCommandWALDurable
	shardGroups := make([]*RaftShardGroup, 0, len(cfg.Shards))

	for _, shardCfg := range cfg.Shards {
		shardRes := &bootstrapShardResources{
			groupID:  shardCfg.GroupID,
			replicas: make([]*bootstrapReplicaResources, 0, len(shardCfg.Replicas)),
		}
		s.shards = append(s.shards, shardRes)

		type pendingTransport struct {
			nodeID    raftcluster.NodeID
			transport hraft.Transport
			closer    io.Closer
			inmem     *hraft.InmemTransport
			addr      hraft.ServerAddress
		}
		pending := make([]pendingTransport, 0, len(shardCfg.Replicas))
		peers := make([]raftcluster.Peer, 0, len(shardCfg.Replicas))

		for _, repCfg := range shardCfg.Replicas {
			nodeID := raftcluster.NodeID(repCfg.NodeID)
			var (
				tr     hraft.Transport
				closer io.Closer
				inmem  *hraft.InmemTransport
				addr   hraft.ServerAddress
			)
			if cfg.InMemoryTransport {
				inmemAddr := hraft.ServerAddress(repCfg.RaftAddr)
				if strings.TrimSpace(string(inmemAddr)) == "" {
					inmemAddr = hraft.ServerAddress(shardCfg.GroupID + "/" + repCfg.NodeID)
				}
				a, itr := hraft.NewInmemTransport(inmemAddr)
				tr = itr
				closer = itr
				inmem = itr
				addr = a
			} else {
				bindAddr := strings.TrimSpace(repCfg.RaftAddr)
				if bindAddr == "" {
					bindAddr = "127.0.0.1:0"
				}
				netTr, err := hraft.NewTCPTransport(bindAddr, nil, 3, 10*time.Second, io.Discard)
				if err != nil {
					for _, p := range pending {
						if p.closer != nil {
							_ = p.closer.Close()
						}
					}
					return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q transport: %w", shardCfg.GroupID, repCfg.NodeID, err)
				}
				tr = netTr
				closer = netTr
				addr = netTr.LocalAddr()
			}
			pending = append(pending, pendingTransport{
				nodeID:    nodeID,
				transport: tr,
				closer:    closer,
				inmem:     inmem,
				addr:      addr,
			})
			peers = append(peers, raftcluster.Peer{
				ID:      nodeID,
				Address: string(addr),
			})
		}

		if cfg.InMemoryTransport {
			for i := range pending {
				for j := range pending {
					if i == j {
						continue
					}
					pending[i].inmem.Connect(pending[j].addr, pending[j].inmem)
				}
			}
		}

		adapterReplicas := make([]*RaftShardReplica, 0, len(shardCfg.Replicas))
		for i, p := range pending {
			nodeDir := filepath.Join(cfg.DataDir, "shards", shardCfg.GroupID, string(p.nodeID))
			if err := os.MkdirAll(nodeDir, 0o755); err != nil {
				for k := i; k < len(pending); k++ {
					if pending[k].closer != nil {
						_ = pending[k].closer.Close()
					}
				}
				return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q mkdir: %w", shardCfg.GroupID, p.nodeID, err)
			}

			repRes := &bootstrapReplicaResources{
				nodeID:    p.nodeID,
				dir:       nodeDir,
				transport: p.closer,
			}
			shardRes.replicas = append(shardRes.replicas, repRes)

			dbOpts := backenddb.Options{
				Dir:                          nodeDir,
				CommandWAL:                   true,
				CommandWALStatsScan:          true,
				CommandWALSegmentTargetBytes: 1 << 20,
				DisableBackgroundPrune:       true,
			}
			database, err := backenddb.Open(dbOpts)
			if err != nil {
				for k := i + 1; k < len(pending); k++ {
					if pending[k].closer != nil {
						_ = pending[k].closer.Close()
					}
				}
				return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q open db: %w", shardCfg.GroupID, p.nodeID, err)
			}
			repRes.db = database

			mgr := collections.NewCollectionManager(database)
			repRes.manager = mgr
			if err := mgr.EnableChangeStreamHistory(defaultClusterChangeStreamHistory); err != nil {
				for k := i + 1; k < len(pending); k++ {
					if pending[k].closer != nil {
						_ = pending[k].closer.Close()
					}
				}
				return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q enable change stream history: %w", shardCfg.GroupID, p.nodeID, err)
			}

			rcfg := raftcluster.Config{
				Dir:     nodeDir,
				NodeID:  p.nodeID,
				GroupID: raftcluster.GroupID(shardCfg.GroupID),
				Peers:   peers,
			}
			fsm, err := raftfsm.Open(raftfsm.Options{
				DB:                       database,
				Cluster:                  rcfg,
				SnapshotRestoreDBOptions: dbOpts,
				StoreOptions: raftapply.DurableApplyStoreOptions{
					DisableSync:          disableApplySync,
					AllowInitialIndexGap: true,
				},
			})
			if err != nil {
				for k := i + 1; k < len(pending); k++ {
					if pending[k].closer != nil {
						_ = pending[k].closer.Close()
					}
				}
				return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q open raftfsm: %w", shardCfg.GroupID, p.nodeID, err)
			}
			repRes.fsm = fsm

			raftCfg := hraft.DefaultConfig()
			raftCfg.LocalID = hraft.ServerID(p.nodeID)
			raftCfg.HeartbeatTimeout = timing.heartbeatTimeout
			raftCfg.ElectionTimeout = timing.electionTimeout
			raftCfg.LeaderLeaseTimeout = timing.leaderLeaseTimeout
			raftCfg.CommitTimeout = 10 * time.Millisecond
			raftCfg.TrailingLogs = 32
			raftCfg.LogOutput = io.Discard

			provider, err := raftcluster.OpenHashicorpRaftProvider(raftcluster.HashicorpRaftProviderOptions{
				Cluster:      rcfg,
				Applier:      fsm,
				Transport:    p.transport,
				RaftConfig:   raftCfg,
				Bootstrap:    i == 0,
				ApplyTimeout: 5 * time.Second,
			})
			if err != nil {
				for k := i + 1; k < len(pending); k++ {
					if pending[k].closer != nil {
						_ = pending[k].closer.Close()
					}
				}
				return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q open raft provider: %w", shardCfg.GroupID, p.nodeID, err)
			}
			repRes.provider = provider

			singleSub, err := raftcluster.NewSingleGroupSubmitter(raftcluster.SingleGroupSubmitterOptions{
				Cluster:                rcfg,
				AdmissionProvider:      provider,
				CommitSource:           provider,
				Preflight:              fsm,
				Applier:                fsm,
				CatalogVersionProvider: fsm,
			})
			if err != nil {
				for k := i + 1; k < len(pending); k++ {
					if pending[k].closer != nil {
						_ = pending[k].closer.Close()
					}
				}
				return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q replica %q create single-group submitter: %w", shardCfg.GroupID, p.nodeID, err)
			}
			repRes.submitter = singleSub

			fsmRef := fsm
			providerRef := provider
			adapterReplica := &RaftShardReplica{
				NodeID:                  p.nodeID,
				Manager:                 mgr,
				Provider:                providerRef,
				Submitter:               singleSub,
				CatalogVersion:          fsmRef.CurrentCatalogVersion,
				AppliedIdempotencyGuard: fsmRef.AppliedIdempotencyGuardV1,
				ReadIndex:               providerRef.ReadIndex,
			}
			repRes.adapter = adapterReplica
			adapterReplicas = append(adapterReplicas, adapterReplica)
		}

		shardGroup := &RaftShardGroup{
			GroupID:        shardCfg.GroupID,
			Replicas:       adapterReplicas,
			PrepareLogPath: filepath.Join(twopcDir, "group_"+shardCfg.GroupID+".wal"),
		}
		shardRes.shardGroup = shardGroup
		shardGroups = append(shardGroups, shardGroup)
	}

	// Wait for every shard to elect an initial leader before accepting traffic.
	waitCtx, waitCancel := context.WithTimeout(ctx, electionTimeout)
	defer waitCancel()
	for _, shardGroup := range shardGroups {
		if _, _, err := waitForShardGroupLeader(waitCtx, shardGroup); err != nil {
			return nil, fmt.Errorf("mongogateway: cluster bootstrap shard %q leader election: %w", shardGroup.GroupID, err)
		}
	}

	coordStore, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(twopcDir, "coordinator.wal"))
	if err != nil {
		return nil, fmt.Errorf("mongogateway: cluster bootstrap open 2pc coordinator store: %w", err)
	}
	s.coordStore = coordStore

	submitter, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups:           shardGroups,
		Routes:           cfg.Routes,
		DatabaseGroups:   cfg.DatabaseGroups,
		CoordinatorStore: coordStore,
		ReaperInterval:   reaperInterval,
		OrphanAbortAge:   orphanAbortAge,
		StartReaper:      !cfg.DisableReaper,
		OnReaperError:    cfg.OnReaperError,
	})
	if err != nil {
		return nil, fmt.Errorf("mongogateway: cluster bootstrap create cluster submitter: %w", err)
	}
	s.submitter = submitter

	var defaultManager *collections.CollectionManager
	var defaultBackend *backenddb.DB
	if len(shardGroups) > 0 {
		var chosenNodeID raftcluster.NodeID
		if leader, _, lerr := shardGroups[0].ResolveLeader(ctx); lerr == nil && leader != nil {
			defaultManager = leader.Manager
			chosenNodeID = leader.NodeID
		} else if len(shardGroups[0].Replicas) > 0 && shardGroups[0].Replicas[0] != nil {
			defaultManager = shardGroups[0].Replicas[0].Manager
			chosenNodeID = shardGroups[0].Replicas[0].NodeID
		}
		if len(s.shards) > 0 {
			for _, rep := range s.shards[0].replicas {
				if rep.nodeID == chosenNodeID {
					defaultBackend = rep.db
					break
				}
			}
		}
	}

	mongoServer := NewServer()
	mongoServer.ClusterSubmitter = submitter
	mongoServer.Collections = defaultManager
	mongoServer.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	mongoServer.AuthenticationEnabled = cfg.AuthenticationEnabled
	if cfg.AuthenticationEnabled {
		authDir := filepath.Join(cfg.DataDir, "auth")
		if err := os.MkdirAll(authDir, 0o755); err != nil {
			return nil, fmt.Errorf("mongogateway: cluster bootstrap mkdir auth dir: %w", err)
		}
		authDB, err := treedb.Open(treedb.OptionsForSemantic(profile, authDir))
		if err != nil {
			return nil, fmt.Errorf("mongogateway: cluster bootstrap open auth db: %w", err)
		}
		s.authDB = authDB
		catalog, err := NewAuthCatalog(authDB)
		if err != nil {
			return nil, fmt.Errorf("mongogateway: cluster bootstrap init auth catalog: %w", err)
		}
		type pendingUserRoles struct {
			authDB   string
			username string
			grants   []AuthRoleGrant
		}
		var adminRoles, nonAdminRoles []pendingUserRoles
		for _, user := range cfg.BootstrapUsers {
			authDBName := strings.TrimSpace(user.Database)
			if authDBName == "" {
				authDBName = "admin"
			}
			if err := catalog.UpsertPassword(authDBName, user.Username, []byte(user.Password)); err != nil {
				return nil, fmt.Errorf("mongogateway: cluster bootstrap upsert user %q: %w", user.Username, err)
			}
			if len(user.Roles) > 0 {
				grants, err := parseBootstrapUserRoles(user.Roles)
				if err != nil {
					return nil, fmt.Errorf("mongogateway: cluster bootstrap parse roles for user %q: %w", user.Username, err)
				}
				entry := pendingUserRoles{authDB: authDBName, username: user.Username, grants: grants}
				if hasServerAdmin(grants) {
					adminRoles = append(adminRoles, entry)
				} else {
					nonAdminRoles = append(nonAdminRoles, entry)
				}
			}
		}
		for _, entry := range adminRoles {
			if err := catalog.SetUserRoles(entry.authDB, entry.username, entry.grants); err != nil {
				return nil, fmt.Errorf("mongogateway: cluster bootstrap set roles for user %q: %w", entry.username, err)
			}
		}
		for _, entry := range nonAdminRoles {
			if err := catalog.SetUserRoles(entry.authDB, entry.username, entry.grants); err != nil {
				return nil, fmt.Errorf("mongogateway: cluster bootstrap set roles for user %q: %w", entry.username, err)
			}
		}
		mongoServer.AuthCatalog = catalog
	}
	s.mongoServer = mongoServer

	if strings.TrimSpace(cfg.MongoAddr) != "" {
		ln, err := net.Listen("tcp", cfg.MongoAddr)
		if err != nil {
			return nil, fmt.Errorf("mongogateway: cluster bootstrap listen mongo %q: %w", cfg.MongoAddr, err)
		}
		loopback := isLoopbackListener(ln.Addr())
		if cfg.AuthenticationEnabled && !loopback && cfg.TLSCertFile == "" {
			_ = ln.Close()
			return nil, fmt.Errorf("mongogateway: cluster bootstrap refusing password authentication on plaintext non-loopback listener %q; configure TLS", ln.Addr())
		}
		if !loopback && cfg.TLSCertFile == "" && !cfg.AllowInsecureRemote {
			_ = ln.Close()
			return nil, fmt.Errorf("mongogateway: cluster bootstrap refusing plaintext non-loopback listener %q; configure TLS or set allow_insecure_remote", ln.Addr())
		}
		if cfg.TLSCertFile != "" {
			transportStatus.Mode, transportStatus.InsecureRemoteOverride = "tls", false
		} else if loopback {
			transportStatus.Mode, transportStatus.InsecureRemoteOverride = "plaintext-loopback", false
		} else {
			transportStatus.Mode, transportStatus.InsecureRemoteOverride = "plaintext-insecure-remote", true
		}
		s.transportStatus = transportStatus
		s.hasTransport = true
		s.transportMetrics = &transportMetrics{}
		s.mongoAddr = ln.Addr().String()
		if cfg.TLSCertFile != "" {
			ln = newTLSHandshakeListener(ln, tlsConfig.Clone(), tlsHandshakeTimeout, s.transportMetrics)
		} else {
			ln = &countingListener{Listener: ln, metrics: s.transportMetrics}
		}
		s.mongoListener = ln
		s.serveWG.Add(1)
		go func(listener net.Listener) {
			defer s.serveWG.Done()
			_ = mongoServer.Serve(s.serveCtx, listener)
		}(ln)
	}

	if strings.TrimSpace(cfg.NativeAddr) != "" {
		nativeServer := treenativewire.NewServer(treenativewire.ServerOptions{
			ClusterSubmitter: submitter,
			Collections:      defaultManager,
			Backend:          defaultBackend,
		})
		s.nativeServer = nativeServer
		ln, err := net.Listen("tcp", cfg.NativeAddr)
		if err != nil {
			return nil, fmt.Errorf("mongogateway: cluster bootstrap listen native %q: %w", cfg.NativeAddr, err)
		}
		s.nativeListener = ln
		s.nativeAddr = ln.Addr().String()
		s.serveWG.Add(1)
		go func(listener net.Listener) {
			defer s.serveWG.Done()
			_ = nativeServer.Serve(s.serveCtx, listener)
		}(ln)
	}

	if strings.TrimSpace(cfg.MetricsAddr) != "" {
		ln, err := net.Listen("tcp", cfg.MetricsAddr)
		if err != nil {
			return nil, fmt.Errorf("mongogateway: cluster bootstrap listen metrics %q: %w", cfg.MetricsAddr, err)
		}
		s.metricsListener = ln
		s.metricsAddr = ln.Addr().String()
		httpSrv := &http.Server{
			Handler:           s.MetricsHTTPHandler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		s.metricsServer = httpSrv
		s.serveWG.Add(1)
		go func(listener net.Listener) {
			defer s.serveWG.Done()
			_ = httpSrv.Serve(listener)
		}(ln)
	}

	return s, nil
}

func waitForShardGroupLeader(ctx context.Context, group *RaftShardGroup) (*RaftShardReplica, uint64, error) {
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		leader, term, err := group.ResolveLeader(ctx)
		if err == nil && leader != nil {
			return leader, term, nil
		}
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case <-ticker.C:
		}
	}
}

// MongoAddr returns the bound Mongo wire TCP listen address, or "" if disabled.
func (s *ClusterBootstrapServer) MongoAddr() string {
	if s == nil {
		return ""
	}
	return s.mongoAddr
}

// NativeAddr returns the bound TDB1 nativewire TCP listen address, or "" if disabled.
func (s *ClusterBootstrapServer) NativeAddr() string {
	if s == nil {
		return ""
	}
	return s.nativeAddr
}

// MetricsAddr returns the bound HTTP health/metrics listen address, or "" if disabled.
func (s *ClusterBootstrapServer) MetricsAddr() string {
	if s == nil {
		return ""
	}
	return s.metricsAddr
}

// Submitter returns the cluster multi-shard Raft 2PC submitter.
func (s *ClusterBootstrapServer) Submitter() *RaftMultiShardClusterSubmitter {
	if s == nil {
		return nil
	}
	return s.submitter
}

// MongoServer returns the Mongo wire gateway server.
func (s *ClusterBootstrapServer) MongoServer() *Server {
	if s == nil {
		return nil
	}
	return s.mongoServer
}

// NativeServer returns the TDB1 nativewire server, or nil if NativeAddr was empty.
func (s *ClusterBootstrapServer) NativeServer() *treenativewire.Server {
	if s == nil {
		return nil
	}
	return s.nativeServer
}

// Status returns a point-in-time snapshot of cluster readiness, shard
// leadership, and 2PC coordinator/participant/reaper metrics.
func (s *ClusterBootstrapServer) Status(ctx context.Context) ClusterBootstrapStatus {
	if ctx == nil {
		ctx = context.Background()
	}
	st := ClusterBootstrapStatus{}
	if s == nil {
		return st
	}
	st.MongoAddr = s.mongoAddr
	st.NativeAddr = s.nativeAddr
	st.MetricsAddr = s.metricsAddr
	st.TLSEnabled = s.hasTransport && s.cfg.TLSCertFile != ""
	st.AuthEnabled = s.cfg.AuthenticationEnabled
	if s.hasTransport {
		ts := s.transportStatus
		st.Transport = &ts
	}

	allHaveLeader := len(s.shards) > 0
	st.Shards = make([]ClusterShardStatus, 0, len(s.shards))
	for _, shard := range s.shards {
		ss := ClusterShardStatus{
			GroupID:      shard.groupID,
			ReplicaCount: len(shard.replicas),
		}
		if shard.shardGroup != nil {
			if leader, term, err := shard.shardGroup.ResolveLeader(ctx); err == nil && leader != nil {
				ss.HasLeader = true
				ss.LeaderNodeID = string(leader.NodeID)
				ss.Term = term
			} else {
				allHaveLeader = false
			}
		} else {
			allHaveLeader = false
		}
		st.Shards = append(st.Shards, ss)
	}

	if s.submitter != nil {
		st.TwoPC = s.submitter.TwoPCMetricsSnapshot()
	}
	fenced := st.TwoPC.Coordinator.Fenced
	for _, p := range st.TwoPC.Participants {
		if p.Fenced {
			fenced = true
			break
		}
	}
	st.Ready = allHaveLeader && !fenced
	return st
}

// MetricsHTTPHandler returns an http.Handler serving /healthz, /readyz,
// /metrics/twopc, and Prometheus-format /metrics.
func (s *ClusterBootstrapServer) MetricsHTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		writeJSONResponse(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		st := s.Status(r.Context())
		code := http.StatusOK
		if !st.Ready {
			code = http.StatusServiceUnavailable
		}
		writeJSONResponse(w, code, st)
	})
	mux.HandleFunc("/metrics/twopc", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var snap TwoPCClusterMetrics
		if s != nil && s.submitter != nil {
			snap = s.submitter.TwoPCMetricsSnapshot()
		}
		writeJSONResponse(w, http.StatusOK, snap)
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		st := s.Status(r.Context())
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		_, _ = io.WriteString(w, formatClusterPrometheusMetrics(st))
	})
	return mux
}

func writeJSONResponse(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}

func boolToMetricInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func escapePrometheusLabelValue(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return r.Replace(v)
}

func formatClusterPrometheusMetrics(st ClusterBootstrapStatus) string {
	var b strings.Builder
	c := st.TwoPC.Coordinator
	r := st.TwoPC.Reaper

	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_decisions_recorded counter\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_decisions_recorded %d\n", c.DecisionsRecorded)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_commit_decisions gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_commit_decisions %d\n", c.CommitDecisions)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_abort_decisions gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_abort_decisions %d\n", c.AbortDecisions)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_resolved_decisions gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_resolved_decisions %d\n", c.ResolvedDecisions)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_pending_recoveries gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_pending_recoveries %d\n", c.PendingRecoveries)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_pending_commits gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_pending_commits %d\n", c.PendingCommits)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_pending_aborts gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_pending_aborts %d\n", c.PendingAborts)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_sync_pending_count gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_sync_pending_count %d\n", c.SyncPendingCount)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_coordinator_fenced gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_coordinator_fenced %d\n", boolToMetricInt(c.Fenced))

	participants := append([]raftcluster.Shard2PCParticipantStats(nil), st.TwoPC.Participants...)
	sort.Slice(participants, func(i, j int) bool {
		return participants[i].GroupID < participants[j].GroupID
	})
	if len(participants) > 0 {
		fmt.Fprintf(&b, "# TYPE treedb_twopc_participant_prepared_count gauge\n")
		for _, p := range participants {
			fmt.Fprintf(&b, "treedb_twopc_participant_prepared_count{group=\"%s\"} %d\n", escapePrometheusLabelValue(p.GroupID), p.PreparedCount)
		}
		fmt.Fprintf(&b, "# TYPE treedb_twopc_participant_locked_key_count gauge\n")
		for _, p := range participants {
			fmt.Fprintf(&b, "treedb_twopc_participant_locked_key_count{group=\"%s\"} %d\n", escapePrometheusLabelValue(p.GroupID), p.LockedKeyCount)
		}
		fmt.Fprintf(&b, "# TYPE treedb_twopc_participant_committed_count gauge\n")
		for _, p := range participants {
			fmt.Fprintf(&b, "treedb_twopc_participant_committed_count{group=\"%s\"} %d\n", escapePrometheusLabelValue(p.GroupID), p.CommittedCount)
		}
		fmt.Fprintf(&b, "# TYPE treedb_twopc_participant_aborted_count gauge\n")
		for _, p := range participants {
			fmt.Fprintf(&b, "treedb_twopc_participant_aborted_count{group=\"%s\"} %d\n", escapePrometheusLabelValue(p.GroupID), p.AbortedCount)
		}
		fmt.Fprintf(&b, "# TYPE treedb_twopc_participant_stale_aborted_total counter\n")
		for _, p := range participants {
			fmt.Fprintf(&b, "treedb_twopc_participant_stale_aborted_total{group=\"%s\"} %d\n", escapePrometheusLabelValue(p.GroupID), p.StaleAbortedTotal)
		}
		fmt.Fprintf(&b, "# TYPE treedb_twopc_participant_fenced gauge\n")
		for _, p := range participants {
			fmt.Fprintf(&b, "treedb_twopc_participant_fenced{group=\"%s\"} %d\n", escapePrometheusLabelValue(p.GroupID), boolToMetricInt(p.Fenced))
		}
	}

	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_enabled gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_enabled %d\n", boolToMetricInt(st.TwoPC.ReaperEnabled))
	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_running gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_running %d\n", boolToMetricInt(r.Running))
	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_sweeps_total counter\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_sweeps_total %d\n", r.SweepsTotal)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_resolved_total counter\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_resolved_total %d\n", r.ResolvedTotal)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_orphan_aborted_total counter\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_orphan_aborted_total %d\n", r.OrphanAbortedTotal)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_errors_total counter\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_errors_total %d\n", r.ErrorsTotal)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_last_sweep_unix_nano gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_last_sweep_unix_nano %d\n", r.LastSweepUnixNano)
	fmt.Fprintf(&b, "# TYPE treedb_twopc_reaper_last_sweep_duration_nanos gauge\n")
	fmt.Fprintf(&b, "treedb_twopc_reaper_last_sweep_duration_nanos %d\n", r.LastSweepDurationNanos)

	shards := append([]ClusterShardStatus(nil), st.Shards...)
	sort.Slice(shards, func(i, j int) bool {
		return shards[i].GroupID < shards[j].GroupID
	})
	if len(shards) > 0 {
		fmt.Fprintf(&b, "# TYPE treedb_cluster_shard_has_leader gauge\n")
		for _, sh := range shards {
			fmt.Fprintf(&b, "treedb_cluster_shard_has_leader{group=\"%s\"} %d\n", escapePrometheusLabelValue(sh.GroupID), boolToMetricInt(sh.HasLeader))
		}
		fmt.Fprintf(&b, "# TYPE treedb_cluster_shard_term gauge\n")
		for _, sh := range shards {
			fmt.Fprintf(&b, "treedb_cluster_shard_term{group=\"%s\"} %d\n", escapePrometheusLabelValue(sh.GroupID), sh.Term)
		}
		fmt.Fprintf(&b, "# TYPE treedb_cluster_shard_replicas gauge\n")
		for _, sh := range shards {
			fmt.Fprintf(&b, "treedb_cluster_shard_replicas{group=\"%s\"} %d\n", escapePrometheusLabelValue(sh.GroupID), sh.ReplicaCount)
		}
	}

	return b.String()
}

// Close shuts down all listeners, protocol servers, the 2PC submitter and
// coordinator WAL, Raft providers/FSMs/transports, and TreeDB backends.
// Close is safe to call multiple times.
func (s *ClusterBootstrapServer) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		var errs []error
		if s.serveCancel != nil {
			s.serveCancel()
		}
		if s.metricsServer != nil {
			wait := s.metricsShutdownWait
			if wait <= 0 {
				wait = defaultClusterMetricsShutdownWait
			}
			shutdownCtx, cancel := context.WithTimeout(context.Background(), wait)
			err := s.metricsServer.Shutdown(shutdownCtx)
			cancel()
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs = append(errs, err)
				if closeErr := s.metricsServer.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
					errs = append(errs, closeErr)
				}
			}
		}
		if s.metricsListener != nil {
			if err := s.metricsListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, err)
			}
		}
		if s.mongoListener != nil {
			if err := s.mongoListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, err)
			}
		}
		if s.mongoServer != nil {
			if err := s.mongoServer.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if s.nativeListener != nil {
			if err := s.nativeListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, err)
			}
		}
		if s.nativeServer != nil {
			if err := s.nativeServer.Close(); err != nil {
				errs = append(errs, err)
			}
		}

		s.serveWG.Wait()

		if s.submitter != nil {
			if err := s.submitter.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if s.coordStore != nil {
			if err := s.coordStore.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if s.authDB != nil {
			if err := s.authDB.Close(); err != nil {
				errs = append(errs, err)
			}
		}

		for _, shard := range s.shards {
			for _, rep := range shard.replicas {
				if rep.provider != nil {
					if err := rep.provider.Close(); err != nil {
						errs = append(errs, err)
					}
				}
			}
		}
		for _, shard := range s.shards {
			for _, rep := range shard.replicas {
				if rep.fsm != nil {
					if err := rep.fsm.Close(); err != nil {
						errs = append(errs, err)
					}
				}
			}
		}
		for _, shard := range s.shards {
			for _, rep := range shard.replicas {
				if rep.manager != nil {
					if err := rep.manager.Close(); err != nil {
						errs = append(errs, err)
					}
				}
			}
		}
		for _, shard := range s.shards {
			for _, rep := range shard.replicas {
				if rep.db != nil {
					if err := rep.db.Close(); err != nil {
						errs = append(errs, err)
					}
				}
			}
		}
		for _, shard := range s.shards {
			for _, rep := range shard.replicas {
				if rep.transport != nil {
					if err := rep.transport.Close(); err != nil {
						errs = append(errs, err)
					}
				}
			}
		}

		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}
