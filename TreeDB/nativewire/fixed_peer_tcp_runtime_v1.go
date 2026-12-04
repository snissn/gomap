package nativewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hraft "github.com/hashicorp/raft"
	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftentry"
	"github.com/snissn/gomap/TreeDB/internal/raftfsm"
	"github.com/snissn/gomap/TreeDB/internal/raftplacement"
	public "github.com/snissn/gomap/TreeDB/vectorpartition"
)

// This internal HTTP protocol is for fixed, trusted private peers. It is not a
// public mutation API. Both it and HashiCorp's TCP transport require a trusted
// network; neither authenticates peers cryptographically.
const fixedPeerMaxRPCBytesV1 = 8 << 20

// Inventory limits do not change the admitted size of any voting group.
const (
	fixedPeerMaxNodesV1            = 1024
	fixedPeerMaxDataGroupsV1       = raftplacement.MaxCatalogMetaGroupsV1
	fixedPeerMaxHostedDataGroupsV1 = 32
	fixedPeerMaxPeersV1            = 32
	fixedPeerMaxConfigBytesV1      = 8 << 20
	// The preclone walk charges conservative container and escaped-string
	// overhead. Keep it bounded separately from the encoded shared config.
	fixedPeerMaxConfigInventoryBytesV1 = 32 << 20
	fixedPeerClientInflightV1          = 32
)

type FixedPeerTCPNodeV1 struct {
	ID      raftcluster.NodeID
	Address string
}
type FixedPeerTCPGroupV1 struct {
	// NativeCollections selects the public COW native collection owner for this data group.
	// Omitted false preserves the existing backend-only role and config identity.
	NativeCollections bool `json:",omitempty"`
	ID                raftcluster.GroupID
	Peers             []raftcluster.Peer
	BootstrapNode     raftcluster.NodeID
	Features          raftcluster.FeatureSet
}

// Every process supplies the same Nodes/Catalog/Groups/timeouts and its own
// absolute roots/listen addresses. Only members open a data group. A single
// designated member bootstraps each group; restarts use existing Raft stores.
type FixedPeerTCPConfigV1 struct {
	// ClusterID is an optional stable bootstrap identity. Empty retains the
	// legacy exact-configuration identity. It never authorizes topology edits.
	ClusterID                         string             `json:",omitempty"`
	Credentials                       *PeerCredentialsV1 `json:",omitempty"`
	ResourceLimits                    *PeerNodeLimitsV1  `json:",omitempty"`
	NodeID                            raftcluster.NodeID
	DataRoot, RaftRoot, ListenAddress string
	RaftListen                        map[raftcluster.GroupID]string
	Nodes                             []FixedPeerTCPNodeV1
	Catalog                           FixedPeerTCPGroupV1
	Groups                            []FixedPeerTCPGroupV1
	RequestTimeout, RaftTimeout       time.Duration
	Vector                            *FixedPeerTCPVectorConfigV1
	VectorInitialization              *FixedPeerTCPVectorInitializationV1 `json:",omitempty"`
}

type FixedPeerTCPStatusV1 struct {
	VectorPhase                          string                   `json:",omitempty"`
	Resources                            *PeerNodeResourceStatsV1 `json:",omitempty"`
	ClusterID, CatalogRole               string
	NodeID                               raftcluster.NodeID
	Address, ConfigDigest, RecoveryState string
	Catalog                              raftplacement.CatalogMetaStatusV1
	CatalogRaft                          raftcluster.RuntimeStatusV1
	Groups                               []FixedPeerTCPGroupStatusV1
}

func (r *FixedPeerTCPRuntimeV1) LinearizableCatalogMetaReadProofV1(ctx context.Context) (raftcluster.CatalogMetaReadProofV1, error) {
	if r == nil || r.meta == nil {
		return raftcluster.CatalogMetaReadProofV1{}, raftplacement.ErrCatalogMetaUnavailable
	}
	return r.meta.LinearizableCatalogMetaReadProofV1(ctx)
}

func (r *FixedPeerTCPRuntimeV1) ValidateCatalogMetaReadProofLeaseV1(proof raftcluster.CatalogMetaReadProofV1) error {
	if r == nil || r.meta == nil {
		return raftplacement.ErrCatalogMetaUnavailable
	}
	return r.meta.ValidateCatalogMetaReadProofLeaseV1(proof)
}

type FixedPeerTCPGroupStatusV1 struct {
	raftcluster.RuntimeStatusV1
	CatalogVersion uint64
}

type fixedPeerDataV1 struct {
	startErr            error
	stream              *fixedPeerTCPStreamV1
	submitter           raftcluster.CommandSubmitterV1
	replacementWork     replacementNativeSlotV1
	replacementID       string
	replacementReceiver *replacementReceiverOwnerV1
	prejoin             *replacementPrejoinTransportV1
	transport           hraft.Transport
	db                  *backenddb.DB
	nativeCollections   bool
	nativeDatabase      *treedb.DB // Owned here only until successful FSM.Open.
	fsm                 *raftfsm.FSM
	provider            *raftcluster.HashicorpRaftProvider
}

type FixedPeerTCPRuntimeV1 struct {
	groupsMu       sync.RWMutex
	closeMu        sync.Mutex
	diagnostics    chan struct{}
	draining       atomic.Bool
	closed         atomic.Bool
	config         FixedPeerTCPConfigV1
	client         *FixedPeerTCPClientV1
	authority      *raftplacement.CatalogMetaAuthorityV1
	meta           *raftcluster.CatalogMetaRaftProviderV1
	data           map[raftcluster.GroupID]*fixedPeerDataV1
	local, routed  *raftcluster.GroupRoutedSubmitter
	localRegistry  raftcluster.GroupSubmitterRegistryV1
	vector         *fixedPeerVectorRuntimeV1
	preparedVector *FixedPeerTCPVectorConfigV1
	transports     []interface {
		Close() error
		CloseStreams()
	}
	server       *http.Server
	listener     net.Listener
	serveDone    chan struct{}
	listenersMu  sync.Mutex
	listeners    map[string]net.Listener
	reopened     bool
	closeOnce    sync.Once
	closeErr     error
	requests     chan struct{}
	forwards     chan struct{}
	reads        chan struct{}
	proofs       chan struct{}
	ownerReceipt chan struct{}
	splitRetryMu sync.Mutex
	splitRetry   *fixedPeerSplitRetryV1

	// Fixed asset bindings from the runtime-owned cloned config, never a serving grant.
	immutableVectorAssetDigests map[raftcluster.GroupID]string
}

type FixedPeerTCPClientV1 struct {
	config           FixedPeerTCPConfigV1
	digest           string
	http             *http.Client
	readHTTP         *http.Client
	addresses        map[raftcluster.NodeID]string
	calls, readCalls chan struct{}
	security         *peerTransportSecurityV1
	peerTransport    *PeerTransportV1
	ownPeerTransport bool
}

func validateFixedPeerConfigV1(c FixedPeerTCPConfigV1) (FixedPeerTCPConfigV1, string, error) {
	// Reject oversized caller-owned inventory before cloning it or opening
	// sockets/stores. Clone only mutable containers, not a JSON round trip.
	if err := preflightFixedPeerConfigV1(c); err != nil {
		return c, "", err
	}
	c.Nodes = slices.Clone(c.Nodes)
	if c.ResourceLimits != nil {
		limits, err := normalizePeerNodeLimitsV1(*c.ResourceLimits)
		if err != nil || c.Credentials == nil {
			return c, "", fmt.Errorf("%w: resource limits require valid authenticated configuration", raftcluster.ErrInvalidConfig)
		}
		c.ResourceLimits = &limits
	}
	if c.Credentials != nil {
		credentials := *c.Credentials
		c.Credentials = &credentials
	}
	c.RaftListen = maps.Clone(c.RaftListen)
	c.Vector = cloneFixedPeerVectorConfigV1(c.Vector)
	c.VectorInitialization = cloneFixedPeerVectorInitializationV1(c.VectorInitialization)
	c.Catalog = cloneFixedPeerGroupV1(c.Catalog)
	c.Groups = slices.Clone(c.Groups)
	for i := range c.Groups {
		c.Groups[i] = cloneFixedPeerGroupV1(c.Groups[i])
	}
	invalid := func(reason string) (FixedPeerTCPConfigV1, string, error) {
		return c, "", fmt.Errorf("%w: %s", raftcluster.ErrInvalidConfig, reason)
	}
	if !filepath.IsAbs(c.DataRoot) || !filepath.IsAbs(c.RaftRoot) || c.DataRoot == c.RaftRoot {
		return invalid("distinct absolute data and raft roots required")
	}
	for _, pair := range [][2]string{{c.DataRoot, c.RaftRoot}, {c.RaftRoot, c.DataRoot}} {
		rel, e := filepath.Rel(filepath.Clean(pair[0]), filepath.Clean(pair[1]))
		if e != nil || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return invalid("data and raft roots overlap")
		}
	}
	if c.RequestTimeout < time.Millisecond || c.RequestTimeout > time.Minute || c.RaftTimeout < 50*time.Millisecond || c.RaftTimeout > 30*time.Second {
		return invalid("bounded request and raft timeouts required")
	}
	addresses := map[string]bool{}
	addressOK := func(address string) bool {
		addr, e := netip.ParseAddrPort(address)
		if e != nil || addr.Addr().IsUnspecified() || addr.Addr().Is4In6() || addr.Port() == 0 || addresses[address] || addr.String() != address {
			return false
		}
		if c.Credentials != nil && !addr.Addr().IsPrivate() && !addr.Addr().IsLoopback() {
			return false
		}
		addresses[address] = true
		return true
	}
	nodes := map[raftcluster.NodeID]bool{}
	for _, n := range c.Nodes {
		if nodes[n.ID] || !fixedPeerIdentityV1(string(n.ID)) || !addressOK(n.Address) {
			return invalid("duplicate/invalid node identity or address")
		}
		nodes[n.ID] = true
		if n.ID == c.NodeID && n.Address != c.ListenAddress {
			return invalid("RPC listen must equal local advertised address")
		}
	}
	if !nodes[c.NodeID] {
		return invalid("local node absent")
	}
	if a, e := net.ResolveTCPAddr("tcp", c.ListenAddress); e != nil || a.Port <= 0 {
		return invalid("invalid RPC listen address")
	}
	groupIDs := map[raftcluster.GroupID]bool{}
	localGroups := map[raftcluster.GroupID]bool{}
	for i, g := range append([]FixedPeerTCPGroupV1{c.Catalog}, c.Groups...) {
		if groupIDs[g.ID] || len(g.Peers) == 0 || len(g.Peers) > fixedPeerMaxPeersV1 {
			return invalid("duplicate group or invalid member count")
		}
		groupIDs[g.ID] = true
		if g.NativeCollections && (i == 0 || c.Vector != nil || c.VectorInitialization != nil) {
			return invalid("native collections require a non-vector data group")
		}
		bootstrap := false
		for _, p := range g.Peers {
			if !nodes[p.ID] || !addressOK(p.Address) {
				return invalid("unknown peer or duplicate/invalid raft address")
			}
			if p.ID == g.BootstrapNode {
				bootstrap = true
			}
			if p.ID == c.NodeID {
				localGroups[g.ID] = true
				if c.RaftListen[g.ID] != p.Address {
					return invalid("raft listen must equal local advertised address")
				}
			}
		}
		if !bootstrap {
			return invalid("bootstrap responsibility must name one voter")
		}
		resolved, e := raftcluster.Validate(raftcluster.Config{Dir: filepath.Join(c.DataRoot, string(g.ID)), ClusterDir: c.RaftRoot, NodeID: g.Peers[0].ID, GroupID: g.ID, Peers: g.Peers, Features: g.Features})
		if e != nil {
			return c, "", e
		}
		if raftcluster.FeatureSetRequiresV1(resolved.Features, raftcluster.FeatureVectorPartitionLifecycle) && (i != 0 || c.Vector == nil && c.VectorInitialization == nil) {
			return invalid("vector lifecycle is only supported by the configured catalog runtime")
		}
		g.Peers, g.Features = resolved.Peers, resolved.Features
		for _, p := range g.Peers {
			for _, feature := range g.Features.Required {
				if !raftcluster.FeatureSetRequiresV1(p.Capabilities, feature.Name) {
					return invalid("voter lacks required feature floor")
				}
			}
			if i == 0 && !raftcluster.FeatureSetRequiresV1(p.Capabilities, raftcluster.FeatureCatalogMetaAuthority) {
				return invalid("meta voter lacks catalog authority feature")
			}
		}
		if i == 0 {
			c.Catalog = g
		} else {
			c.Groups[i-1] = g
		}
	}
	hostedDataGroups := len(localGroups)
	if localGroups[c.Catalog.ID] {
		hostedDataGroups--
	}
	if hostedDataGroups > fixedPeerMaxHostedDataGroupsV1 {
		return invalid("too many locally hosted data groups")
	}
	if raftcluster.FeatureSetRequiresV1(c.Catalog.Features, raftcluster.FeatureVectorPartitionLifecycle) != (c.Vector != nil || c.VectorInitialization != nil) {
		return invalid("vector runtime and catalog lifecycle feature must be enabled together")
	}
	if len(localGroups) != len(c.RaftListen) {
		return invalid("listen map must match hosted groups")
	}
	for g := range localGroups {
		a, e := net.ResolveTCPAddr("tcp", c.RaftListen[g])
		if e != nil || a.Port <= 0 {
			return invalid("explicit raft listen address required")
		}
	}
	if err := validateFixedPeerVectorConfigV1(c, localGroups); err != nil {
		return invalid(err.Error())
	}
	if err := validateFixedPeerVectorInitializationV1(&c, addressOK); err != nil {
		return invalid(err.Error())
	}
	if c.Vector != nil {
		for _, address := range c.Vector.PublicAddresses {
			if !addressOK(address) {
				return invalid("duplicate/invalid vector public address")
			}
		}
		for _, peers := range c.Vector.ShardAddresses {
			for _, address := range peers {
				if !addressOK(address) {
					return invalid("duplicate/invalid vector shard address")
				}
			}
		}
	}
	slices.SortFunc(c.Nodes, func(a, b FixedPeerTCPNodeV1) int { return strings.Compare(string(a.ID), string(b.ID)) })
	slices.SortFunc(c.Groups, func(a, b FixedPeerTCPGroupV1) int { return strings.Compare(string(a.ID), string(b.ID)) })
	if err := preflightFixedPeerConfigV1(c); err != nil {
		return c, "", err
	}
	shared := c
	shared.NodeID = ""
	shared.DataRoot = ""
	shared.RaftRoot = ""
	shared.ListenAddress = ""
	shared.RaftListen = nil
	shared.ResourceLimits = nil
	if shared.Credentials != nil {
		// Bind authenticated mode in the shared identity, but never equate
		// different nodes' local credential filenames or private keys.
		shared.Credentials = &PeerCredentialsV1{}
	}
	raw, err := json.Marshal(shared)
	if err != nil {
		return c, "", err
	}
	if len(raw) > fixedPeerMaxConfigBytesV1 {
		return invalid("shared configuration exceeds byte budget")
	}
	digest := sha256.Sum256(raw)
	return c, hex.EncodeToString(digest[:]), nil
}

func NewFixedPeerTCPClientV1(config FixedPeerTCPConfigV1) (*FixedPeerTCPClientV1, error) {
	return newFixedPeerTCPClientV1(config, nil)
}

// NewFixedPeerTCPClientWithTransportV1 attaches a control client to the node's
// existing identity and resource ledger. Closing this client closes its idle
// HTTP connections; the caller retains ownership of the shared transport.
func NewFixedPeerTCPClientWithTransportV1(config FixedPeerTCPConfigV1, shared *PeerTransportV1) (*FixedPeerTCPClientV1, error) {
	if shared == nil {
		return nil, errPeerAuthenticationV1
	}
	return newFixedPeerTCPClientV1(config, shared)
}

func newFixedPeerTCPClientV1(config FixedPeerTCPConfigV1, shared *PeerTransportV1) (*FixedPeerTCPClientV1, error) {
	c, digest, err := validateFixedPeerConfigV1(config)
	if err != nil {
		return nil, err
	}
	if shared != nil {
		var limits PeerNodeLimitsV1
		if c.ResourceLimits != nil {
			limits = *c.ResourceLimits
		}
		limits, err = normalizePeerNodeLimitsV1(limits)
		if err != nil || c.Credentials == nil || shared.node != c.NodeID || shared.configDigest != digest || shared.localLimits != limits {
			return nil, raftcluster.ErrInvalidConfig
		}
	}
	var security *peerTransportSecurityV1
	var endpointNodes map[string]raftcluster.NodeID
	if c.Credentials != nil {
		endpointNodes = make(map[string]raftcluster.NodeID, len(c.Nodes))
		for _, node := range c.Nodes {
			endpointNodes[node.Address] = node.ID
		}
		if shared != nil {
			security = shared.security
		} else {
			security, err = newPeerTransportSecurityV1(c)
			if err != nil {
				return nil, err
			}
		}
	}
	peerTransport := shared
	if peerTransport == nil {
		peerTransport, err = peerTransportFromSecurityV1(c, security, digest)
		if err != nil {
			return nil, err
		}
	}
	newHTTPClient := func() *http.Client {
		transport := &http.Transport{Proxy: nil, MaxConnsPerHost: 8, MaxIdleConns: fixedPeerClientInflightV1, MaxIdleConnsPerHost: 4, IdleConnTimeout: c.RequestTimeout}
		if security != nil {
			transport.DialTLSContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				node := endpointNodes[address]
				if network != "tcp" || node == "" {
					return nil, raftcluster.ErrRouteTargetUnknown
				}
				return peerTransport.dialScope(ctx, address, node, "control")
			}
		}
		return &http.Client{Timeout: c.RequestTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Transport: transport}
	}
	// Forwarded mutations can hold every ordinary connection while waiting for
	// a catalog read on the same endpoint. Reads have no nested RPC dependency.
	addresses := make(map[raftcluster.NodeID]string, len(c.Nodes))
	for _, node := range c.Nodes {
		addresses[node.ID] = node.Address
	}
	return &FixedPeerTCPClientV1{config: c, digest: digest, http: newHTTPClient(), readHTTP: newHTTPClient(), addresses: addresses, calls: make(chan struct{}, fixedPeerClientInflightV1), readCalls: make(chan struct{}, fixedPeerClientInflightV1), security: security, peerTransport: peerTransport, ownPeerTransport: shared == nil}, nil
}

func OpenFixedPeerTCPRuntimeV1(config FixedPeerTCPConfigV1) (*FixedPeerTCPRuntimeV1, error) {
	return openFixedPeerTCPRuntimeV1(config, nil)
}

func openFixedPeerTCPRuntimeV1(config FixedPeerTCPConfigV1, listeners map[string]net.Listener) (runtime *FixedPeerTCPRuntimeV1, openErr error) {
	defer func() {
		if openErr != nil {
			for _, listener := range listeners {
				if listener != nil {
					_ = listener.Close()
				}
			}
		}
	}()
	client, err := NewFixedPeerTCPClientV1(config)
	if err != nil {
		return nil, err
	}
	r := &FixedPeerTCPRuntimeV1{config: client.config, client: client, data: map[raftcluster.GroupID]*fixedPeerDataV1{}, requests: make(chan struct{}, 32), forwards: make(chan struct{}, 32), reads: make(chan struct{}, 32), proofs: make(chan struct{}, 32), diagnostics: make(chan struct{}, 4), ownerReceipt: make(chan struct{}, 1)}
	r.immutableVectorAssetDigests = fixedPeerImmutableVectorAssetDigestsV1(r.config.Vector)
	if _, hosted := r.config.RaftListen[r.config.Catalog.ID]; hosted {
		r.authority = raftplacement.NewCatalogMetaAuthorityV1()
	}
	fail := func(err error) (*FixedPeerTCPRuntimeV1, error) { _ = r.Close(); return nil, err }
	raw, _ := json.Marshal(r.config)
	if r.config.Credentials != nil {
		if err := preparePeerStorageV1(r.config, raw); err != nil {
			return fail(err)
		}
	}
	// Persist exact local configuration before opening any stores. A partial or
	// modified manifest refuses startup instead of silently reusing identities.
	if err := os.MkdirAll(r.config.RaftRoot, 0700); err != nil {
		return fail(err)
	}
	manifest := filepath.Join(r.config.RaftRoot, "fixed-peer-v1.json")
	old, err := os.ReadFile(manifest)
	switch {
	case err == nil:
		if !bytes.Equal(old, raw) {
			return fail(fmt.Errorf("%w: persisted fixed-peer configuration mismatch", raftcluster.ErrInvalidConfig))
		}
		r.reopened = true
	case errors.Is(err, os.ErrNotExist):
		file, e := os.OpenFile(manifest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			return fail(e)
		}
		_, e = file.Write(raw)
		e = errors.Join(e, file.Sync(), file.Close())
		if e != nil {
			return fail(e)
		}
	default:
		return fail(err)
	}
	// Sync the name as well as its contents before any identity-dependent store
	// is opened. Repeat on reopen so a previous failed directory sync is retried.
	if err := syncFixedPeerDirectoryV1(r.config.RaftRoot); err != nil {
		return fail(err)
	}
	// Bind every local role before providers can initiate outbound TCP. Unused
	// shard listeners remain owned until their backend starts or the runtime closes.
	r.listeners, err = bindFixedPeerTCPListenersV1(r.config, listeners)
	listeners = nil // bind owns cleanup from this point, including its failure.
	if err != nil {
		return fail(err)
	}
	reserveFixedPeerDormantListenersV1(r.config, r.listeners)
	var localEntries, routedEntries []raftcluster.GroupSubmitterV1
	for i, g := range append([]FixedPeerTCPGroupV1{r.config.Catalog}, r.config.Groups...) {
		if i > 0 {
			routedEntries = append(routedEntries, raftcluster.GroupSubmitterV1{GroupID: g.ID, Submitter: fixedPeerRemoteSubmitterV1{runtime: r, group: g}})
		}
		listen, hosted := r.config.RaftListen[g.ID]
		if !hosted {
			if i > 0 {
				marker, err := r.captureUnopenedReplacementReceiverV1(g.ID)
				if err != nil {
					return fail(err)
				}
				if marker != nil {
					r.data[g.ID] = marker
				}
			}
			continue
		}
		var advertised string
		for _, p := range g.Peers {
			if p.ID == r.config.NodeID {
				advertised = p.Address
			}
		}
		addr, e := net.ResolveTCPAddr("tcp", advertised)
		if e != nil {
			return fail(e)
		}
		var admission *peerNodeAdmissionV1
		if client.peerTransport != nil {
			admission = client.peerTransport.admission
		}
		listener, e := r.takeListenerV1(listen)
		if e != nil {
			return fail(e)
		}
		transport, stream, e := newFixedPeerTCPTransportListenerV1(listener, addr, r.config.RequestTimeout, client.security, g.Peers, admission, "raft:"+string(g.ID))
		if e != nil {
			return fail(e)
		}
		var providerTransport hraft.Transport = transport
		if admission != nil {
			bounded := newPeerRaftTransportV1(transport, admission, "raft:"+string(g.ID), g.ID == r.config.Catalog.ID)
			providerTransport = bounded
			r.transports = append(r.transports, bounded)
		} else {
			r.transports = append(r.transports, transport)
		}
		cfg := raftcluster.Config{Dir: filepath.Join(r.config.DataRoot, string(g.ID)), ClusterDir: r.config.RaftRoot, NodeID: r.config.NodeID, GroupID: g.ID, Peers: g.Peers, Features: g.Features}
		raftConfig := hraft.DefaultConfig()
		raftConfig.HeartbeatTimeout = r.config.RaftTimeout
		raftConfig.ElectionTimeout = r.config.RaftTimeout
		raftConfig.LeaderLeaseTimeout = r.config.RaftTimeout
		raftConfig.LogOutput = io.Discard
		// Bound the existing Raft envelope to one already-bounded command.
		// Pipelining remains HashiCorp's; snapshots retain streaming catch-up.
		if admission != nil {
			raftConfig.MaxAppendEntries = 1
		}
		bootstrap := g.BootstrapNode == r.config.NodeID
		if r.config.Credentials != nil && r.reopened {
			bootstrap = false
		}
		if i == 0 {
			r.meta, e = raftcluster.OpenCatalogMetaRaftProviderV1(raftcluster.CatalogMetaRaftProviderOptionsV1{Cluster: cfg, State: r.authority, Transport: providerTransport, RaftConfig: raftConfig, Bootstrap: bootstrap, ApplyTimeout: r.config.RequestTimeout})
			if e != nil {
				return fail(e)
			}
			continue
		}
		d, e := r.openDataGroupV1(cfg, g.NativeCollections, providerTransport, raftConfig, bootstrap, admission, nil)
		r.data[g.ID] = d
		if e != nil {
			return fail(e)
		}
		d.stream = stream
		r.data[g.ID] = d
		localEntries = append(localEntries, raftcluster.GroupSubmitterV1{GroupID: g.ID, Submitter: d.submitter})
	}
	if len(localEntries) > 0 {
		registry, e := raftcluster.NewGroupSubmitterRegistryV1(localEntries)
		if e != nil {
			return fail(e)
		}
		r.localRegistry = registry
		r.local, e = raftcluster.NewCatalogMetaGroupRoutedSubmitter(registry, r)
		if e != nil {
			return fail(e)
		}
	}
	registry, err := raftcluster.NewGroupSubmitterRegistryV1(routedEntries)
	if err != nil {
		return fail(err)
	}
	r.routed, err = raftcluster.NewCatalogMetaGroupRoutedSubmitter(registry, r)
	if err != nil {
		return fail(err)
	}
	r.listener, err = r.takeListenerV1(r.config.ListenAddress)
	if err != nil {
		return fail(err)
	}
	if client.security != nil {
		r.listener, err = client.peerTransport.admission.listener(r.listener)
		if err != nil {
			return fail(err)
		}
		r.listener = &peerSecureListenerV1{Listener: r.listener, security: client.security, admission: client.peerTransport.admission, scope: "control"}
	}
	r.server = &http.Server{Handler: http.HandlerFunc(r.serve), ReadHeaderTimeout: r.config.RequestTimeout, ReadTimeout: r.config.RequestTimeout, WriteTimeout: 2 * r.config.RequestTimeout, IdleTimeout: r.config.RequestTimeout, MaxHeaderBytes: 4096}
	if r.config.VectorInitialization != nil {
		r.preparedVector, err = r.derivePreparedVectorInitializationV1(context.Background())
		if err != nil {
			return fail(err)
		}
	}
	if r.servingVectorConfigV1() != nil && !fixedPeerImmutableVectorStandbyV1(r.config) {
		r.vector, err = openFixedPeerVectorRuntimeV1(r)
		if err != nil {
			return fail(err)
		}
		r.vector.start()
	}
	r.serveDone = make(chan struct{})
	server, listener, done := r.server, r.listener, r.serveDone
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	r.startSplitVectorRetryV1()
	return r, nil
}

func syncFixedPeerDirectoryV1(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	// Match the existing Raft apply/commit-log stores: Windows cannot fsync a
	// directory handle. Manifest contents and creation metadata use file.Sync.
	if runtime.GOOS == "windows" {
		return dir.Close()
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (r *FixedPeerTCPRuntimeV1) Close() error {
	if r == nil {
		return nil
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	r.closeOnce.Do(func() {
		r.BeginDrainV1()
		r.stopSplitVectorRetryV1()
		r.groupsMu.Lock()
		data := make([]*fixedPeerDataV1, 0, len(r.data))
		for _, d := range r.data {
			data = append(data, d)
		}
		transports := slices.Clone(r.transports)
		r.groupsMu.Unlock()
		var errs []error
		r.listenersMu.Lock()
		for address, listener := range r.listeners {
			errs = append(errs, listener.Close())
			delete(r.listeners, address)
		}
		r.listenersMu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), r.config.RequestTimeout)
		defer cancel()
		if r.client != nil && r.client.peerTransport != nil {
			err := r.client.peerTransport.admission.drainRequests(ctx)
			errs = append(errs, err)
			if err != nil {
				_ = r.client.peerTransport.Close()
			}
		}
		// A speculative self-dial may be idle in our outbound pool but still
		// StateNew to the HTTP server. Retire its owner before inbound shutdown.
		if r.client != nil {
			r.client.http.CloseIdleConnections()
			r.client.readHTTP.CloseIdleConnections()
		}
		if r.server != nil {
			err := r.server.Shutdown(ctx)
			if err != nil {
				_ = r.server.Close()
			}
			errs = append(errs, err)
		}
		// Shutdown only closes listeners already registered by Serve. The
		// consumed listener remains our owner even before Serve starts.
		if r.listener != nil {
			if err := r.listener.Close(); !errors.Is(err, net.ErrClosed) {
				errs = append(errs, err)
			}
		}
		if r.serveDone != nil {
			<-r.serveDone
		}
		workDone := make([]<-chan struct{}, 0, len(data))
		for _, d := range data {
			if done := d.cancelReplacementWorkV1(); done != nil {
				workDone = append(workDone, done)
			}
		}
		// The vector runtime pointer is immutable after Open. Keep it published
		// through shutdown so concurrent requests never race a nil assignment.
		// Drain the private forwarding endpoint before closing the public vector
		// endpoint and its shared topology; Raft/data remain live for both drains.
		if r.vector != nil {
			errs = append(errs, r.vector.Close())
		}
		for _, d := range data {
			d.replacementWork.mu.Lock()
			endpoint := d.replacementWork.ownerEndpoint
			d.replacementWork.mu.Unlock()
			errs = append(errs, endpoint.Close())
		}
		for _, t := range transports {
			errs = append(errs, t.Close())
			t.CloseStreams()
		}
		for _, done := range workDone {
			<-done
		}
		for _, d := range data {
			errs = append(errs, d.retireReplacementOwnerSourceV1())
		}
		if r.meta != nil {
			errs = append(errs, r.meta.Close())
		}
		for _, d := range data {
			if d.provider != nil {
				errs = append(errs, d.provider.Close())
			}
			if d.prejoin != nil {
				d.prejoin.providerStopped()
			}
			if d.replacementReceiver != nil {
				errs = append(errs, d.replacementReceiver.Close())
			}
		}
		for _, d := range data {
			if d.fsm != nil {
				errs = append(errs, d.fsm.Close())
			}
			if d.nativeDatabase != nil {
				errs = append(errs, d.nativeDatabase.Close())
			} else if !d.nativeCollections && d.db != nil {
				errs = append(errs, d.db.Close())
			}
		}
		if r.client != nil {
			r.client.Close()
		}
		r.closed.Store(true)
		r.closeErr = errors.Join(errs...)
	})
	// Provider/transport/DB shutdown runs once. Retry only retained FSM cleanup,
	// including debt left by a provider whose void Release discarded the error.
	var cleanup []error
	r.groupsMu.RLock()
	for _, d := range r.data {
		if d.fsm != nil {
			cleanup = append(cleanup, d.fsm.Close())
		}
		if d.nativeDatabase != nil {
			cleanup = append(cleanup, d.nativeDatabase.Close())
		}
		cleanup = append(cleanup, d.replacementCleanupErrorV1())
	}
	r.groupsMu.RUnlock()
	return errors.Join(r.closeErr, errors.Join(cleanup...))
}

func (r *FixedPeerTCPRuntimeV1) Status(ctx context.Context) (FixedPeerTCPStatusV1, error) {
	s := FixedPeerTCPStatusV1{NodeID: r.config.NodeID, ClusterID: r.config.ClusterID, ConfigDigest: r.client.digest, CatalogRole: "consumer", RecoveryState: "new", Address: r.client.addresses[r.config.NodeID]}
	if r.config.VectorInitialization != nil {
		s.VectorPhase = r.vectorInitializationPhaseV1()
	}
	if r.client.peerTransport != nil {
		resources := r.client.peerTransport.ResourceStatsV1()
		s.Resources = &resources
	}
	if r.meta != nil {
		s.CatalogRole = "voter"
		s.CatalogRaft = r.meta.RuntimeStatusV1()
		s.Catalog, _ = r.authority.Status()
	}
	if r.reopened {
		s.RecoveryState = "reopened"
	}
	for _, g := range r.config.Groups {
		if d := r.localDataV1(g.ID); d != nil {
			if d.startErr != nil {
				return s, d.startErr
			}
			status, err := d.provider.RuntimeStatusV1(ctx)
			if err != nil {
				return s, err
			}
			v, _, err := d.fsm.CurrentCatalogVersion(ctx)
			if err != nil {
				return s, err
			}
			s.Groups = append(s.Groups, FixedPeerTCPGroupStatusV1{RuntimeStatusV1: status, CatalogVersion: v})
		}
	}
	return s, nil
}

func (r *FixedPeerTCPRuntimeV1) catalogFence(ctx context.Context) (raftplacement.CatalogMetaStatusV1, error) {
	if r.meta == nil {
		return raftplacement.CatalogMetaStatusV1{}, raftplacement.ErrCatalogMetaUnavailable
	}
	leader, err := r.client.leader(ctx, r.config.Catalog)
	if err != nil {
		return raftplacement.CatalogMetaStatusV1{}, err
	}
	reply, err := r.client.call(ctx, leader, "catalog-read", fixedPeerRequestV1{}, false)
	if err != nil {
		return raftplacement.CatalogMetaStatusV1{}, err
	}
	local, ok := r.authority.Status()
	if !ok || local.AppliedIndex < reply.Catalog.AppliedIndex || local.Epoch != reply.Catalog.Epoch || local.Digest != reply.Catalog.Digest {
		return local, raftplacement.ErrCatalogMetaUnavailable
	}
	return local, nil
}

func (r *FixedPeerTCPRuntimeV1) ValidateCatalogRouteMetadata(ctx context.Context, metadata raftentry.RequestMetadataV1) error {
	if r.meta == nil {
		_, err := r.catalogConsumerCall(ctx, "catalog-validate", fixedPeerRequestV1{Metadata: metadata})
		return err
	}
	if _, err := r.catalogFence(ctx); err != nil {
		return err
	}
	return r.authority.ValidateCatalogRouteMetadata(ctx, metadata)
}

func (r *FixedPeerTCPRuntimeV1) route(ctx context.Context, request ClusterRouteRequest) (ClusterRouteTarget, error) {
	if r.meta == nil {
		reply, err := r.catalogConsumerCall(ctx, "catalog-route", fixedPeerRequestV1{Route: request})
		return reply.Route, err
	}
	if _, err := r.catalogFence(ctx); err != nil {
		return ClusterRouteTarget{}, err
	}
	provider, err := NewCatalogMetaClusterRouteProvider(r.authority, r.authority.CurrentCatalogProof, r.meta)
	if err != nil {
		return ClusterRouteTarget{}, err
	}
	return provider.ClusterRoute(ctx, request)
}

// A consumer receives an operation-specific decision, never a locally
// installable authority or cache. Discovery hints are not freshness evidence:
// the selected catalog endpoint must perform its own quorum-backed fence.
func (r *FixedPeerTCPRuntimeV1) catalogConsumerCall(ctx context.Context, operation string, request fixedPeerRequestV1) (fixedPeerReplyV1, error) {
	leader, err := r.client.leader(ctx, r.config.Catalog)
	if err != nil {
		return fixedPeerReplyV1{}, errors.Join(raftplacement.ErrCatalogMetaUnavailable, err)
	}
	return r.client.call(ctx, leader, operation, request, false)
}

// Authoritative read handlers use this local fence directly. Calling
// catalogFence here would issue a nested read RPC and could exhaust the same
// bounded read pool that the outer handler is holding.
func (r *FixedPeerTCPRuntimeV1) localCatalogFence(ctx context.Context) (raftplacement.CatalogMetaStatusV1, error) {
	if r.meta == nil || r.authority == nil {
		return raftplacement.CatalogMetaStatusV1{}, raftplacement.ErrCatalogMetaUnavailable
	}
	index, err := r.meta.LinearizableCatalogMetaAppliedIndexV1(ctx)
	if err != nil {
		return raftplacement.CatalogMetaStatusV1{}, err
	}
	status, ok := r.authority.Status()
	if !ok || index == 0 || status.AppliedIndex < index {
		return status, raftplacement.ErrCatalogMetaUnavailable
	}
	return status, nil
}

func validateFixedPeerEntryRouteV1(entry []byte, metadata raftentry.RequestMetadataV1) error {
	decoded, err := iwire.DecodeDeterministicEntry(entry, iwire.Limits{})
	if err != nil {
		return err
	}
	// Generic peer routes cannot supply the source proof required by the
	// dedicated authenticated producer. Reuse the one route-validation decode.
	if _, scoped, scopeErr := singletonSection(decoded.Sections, iwire.SectionColocatedVectorMutationScopeV1); scopeErr != nil || scoped || decoded.CommandID == iwire.CommandSplitVectorInsertV1 {
		return raftcluster.ErrRouteTargetUnsupported
	}
	request, err := clusterMutationRouteRequest(iwire.ValidatedCommand{Header: iwire.CommandHeader{ID: decoded.CommandID, Version: decoded.CommandVersion}, Known: decoded.Sections}, iwire.Limits{})
	if err != nil {
		return err
	}
	// Preserve the existing token/ring mutation refusal until authoritative
	// collection/index metadata is bound to the owner proof (#3473).
	if metadata.ClusterRoutePlacementMode != "collection" || metadata.ClusterRouteShape != "collection" {
		return raftcluster.ErrRouteTargetUnsupported
	}
	// Collection placement also collapses single/multiple document token inputs
	// to one collection route. Bind the actual command identity here; the existing
	// dispatcher performs the sole authoritative fence/re-resolution afterward.
	if !metadata.ClusterRouteKnown || metadata.ClusterRouteDatabase != request.Database || metadata.ClusterRouteCatalog != request.Catalog || metadata.ClusterRouteCollection != request.Collection {
		return raftplacement.ErrCatalogMetaRouteMismatch
	}
	return nil
}

type fixedPeerRemoteSubmitterV1 struct {
	runtime *FixedPeerTCPRuntimeV1
	group   FixedPeerTCPGroupV1
}

func (s fixedPeerRemoteSubmitterV1) CurrentCatalogVersion(ctx context.Context) (uint64, bool, error) {
	if s.runtime == nil {
		return 0, false, nil
	}
	local := s.runtime.localDataV1(s.group.ID)
	if local == nil || local.startErr != nil {
		return 0, false, nil
	}
	if provider, ok := local.submitter.(raftcluster.CatalogVersionProvider); ok {
		return provider.CurrentCatalogVersion(ctx)
	}
	if local.fsm != nil {
		return local.fsm.CurrentCatalogVersion(ctx)
	}
	return 0, false, nil
}

func (s fixedPeerRemoteSubmitterV1) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata raftentry.RequestMetadataV1) (raftcluster.SubmitResultV1, error) {
	// The dispatcher has already fenced these exact route members. Reuse that
	// bounded identity set; a second catalog RPC on every write is unnecessary.
	if !metadata.ClusterRouteKnown || metadata.ClusterRouteGroupID != string(s.group.ID) || len(metadata.ClusterRouteMembers) == 0 || len(metadata.ClusterRouteMembers) > fixedPeerMaxPeersV1 {
		return raftcluster.SubmitResultV1{}, raftplacement.ErrCatalogMetaRouteMismatch
	}
	group := s.group
	group.Peers = make([]raftcluster.Peer, 0, len(metadata.ClusterRouteMembers))
	for _, id := range metadata.ClusterRouteMembers {
		node := raftcluster.NodeID(id)
		if s.runtime.client.addresses[node] == "" || slices.ContainsFunc(group.Peers, func(p raftcluster.Peer) bool { return p.ID == node }) {
			return raftcluster.SubmitResultV1{}, raftplacement.ErrCatalogMetaRouteMismatch
		}
		group.Peers = append(group.Peers, raftcluster.Peer{ID: node})
	}
	leader, err := s.runtime.client.leader(ctx, group)
	if err != nil {
		return raftcluster.SubmitResultV1{}, err
	}
	// Exactly one forwarding attempt. Once a mutation request is sent, a lost
	// response is commit-ambiguous and must never trigger an automatic retry.
	reply, err := s.runtime.client.call(ctx, leader, "forward", fixedPeerRequestV1{Entry: entry, Metadata: metadata}, true)
	return reply.Submit, err
}

type fixedPeerRequestV1 struct {
	ColocatedAudit           *ColocatedAuditPlanV1 `json:",omitempty"`
	Entry                    []byte
	Metadata                 raftentry.RequestMetadataV1
	Route                    ClusterRouteRequest
	VectorMutationVisibility []byte                             `json:",omitempty"`
	VectorMutation           *VectorPartitionRoutedMutationV1   `json:",omitempty"`
	VectorInsert             *VectorPartitionRoutedInsertV1     `json:",omitempty"`
	VectorSearch             *public.SearchRequestV1            `json:",omitempty"`
	VectorLifecycle          *fixedPeerVectorLifecycleRequestV1 `json:",omitempty"`
}
type fixedPeerReplyV1 struct {
	ReplacementTail      *raftcluster.ReplacementTailV1            `json:",omitempty"`
	ReplacementState     *raftplacement.ReplicaReplacementStateV1  `json:",omitempty"`
	ReplacementSeed      *raftcluster.ReplacementSnapshotSeedV1    `json:",omitempty"`
	ReplacementPending   bool                                      `json:",omitempty"`
	CurrentGroup         *FixedPeerTCPGroupV1                      `json:",omitempty"`
	ReplacementInstalled bool                                      `json:",omitempty"`
	Replacement          *raftplacement.ReplicaReplacementBeginV1  `json:",omitempty"`
	Membership           *raftcluster.CommittedRaftConfigurationV1 `json:",omitempty"`
	Diagnostics          *FixedPeerDiagnosticsV1                   `json:",omitempty"`
	Readiness            *FixedPeerReadinessV1                     `json:",omitempty"`
	ReadProof            *raftcluster.ReadIndexProof               `json:",omitempty"`
	NodeID               raftcluster.NodeID
	ConfigDigest         string
	Error                string
	ErrorCode            string
	RouteError           *raftcluster.RouteErrorMetadata
	Status               FixedPeerTCPStatusV1
	Catalog              raftplacement.CatalogMetaStatusV1
	Submit               raftcluster.SubmitResultV1
	Route                ClusterRouteTarget
	VectorMutation       *public.MutationResponseV1                          `json:",omitempty"`
	VectorInsert         *public.InsertResponseV1                            `json:",omitempty"`
	VectorSearch         *public.SearchResponseV1                            `json:",omitempty"`
	VectorReady          *raftplacement.VectorPartitionLifecycleGroupReadyV1 `json:",omitempty"`
	VectorCatalog        *raftplacement.VectorPartitionLifecycleRecordV1     `json:",omitempty"`
	VectorSource         *fixedPeerVectorSourceAttestationV1                 `json:",omitempty"`
	VectorPreparation    *fixedPeerVectorPrepareStatusV1                     `json:",omitempty"`
}

func (r *FixedPeerTCPRuntimeV1) serve(w http.ResponseWriter, request *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	reply := fixedPeerReplyV1{NodeID: r.config.NodeID, ConfigDigest: r.client.digest}
	var err error
	var nodeWork peerWorkLeaseV1
	defer nodeWork.release()
	defer func() {
		if err != nil {
			reply.Error = err.Error()
			reply.ErrorCode = fixedPeerErrorCodeV1(err)
			if m, ok := raftcluster.RouteErrorMetadataOf(err); ok {
				reply.RouteError = &m
			}
		}
		_ = json.NewEncoder(w).Encode(reply)
	}()
	var caller raftcluster.NodeID
	var ownerTailCaller bool
	if r.client.security != nil {
		if request.TLS == nil || len(request.TLS.VerifiedChains) == 0 || len(request.TLS.PeerCertificates) == 0 {
			err = errPeerAuthenticationV1
			return
		}
		caller, err = r.client.security.identity(request.TLS.PeerCertificates[0])
		if err != nil {
			return
		}
		if request.URL.Path == "/v1/catalog-publish" || strings.HasPrefix(request.URL.Path, "/v1/replacement-") && request.URL.Path != "/v1/replacement-read" && request.URL.Path != "/v1/replacement-cutoff" && request.URL.Path != "/v1/replacement-tail-check" {
			allowed := false
			for _, member := range r.config.Catalog.Peers {
				allowed = allowed || member.ID == caller
			}
			if !allowed {
				if request.URL.Path != "/v1/replacement-tail" {
					err = errPeerAuthenticationV1
					return
				}
				// Defer only this pure read until its marked BEGIN can bind caller.
				ownerTailCaller = true
			}
		}
	}
	// Vector control forwards have no authenticated continuation token in the
	// fixed-peer vector mode. A cross-node forward arriving after owner drain
	// must fail closed even if its public ingress began before the drain.
	if r.draining.Load() && (request.URL.Path == "/v1/submit" || request.URL.Path == "/v1/forward" || request.URL.Path == "/v1/catalog-publish" || request.URL.Path == "/v1/vector-forward" || request.URL.Path == "/v1/vector-split-project" || request.URL.Path == "/v1/vector-lifecycle" || strings.HasPrefix(request.URL.Path, "/v1/replacement-") && request.URL.Path != "/v1/replacement-read" && request.URL.Path != "/v1/replacement-cutoff" && request.URL.Path != "/v1/replacement-tail-check") {
		err = raftcluster.ErrAdmissionUnavailable
		return
	}
	if r.client.peerTransport != nil {
		if request.ContentLength < 0 || request.ContentLength > fixedPeerMaxRPCBytesV1 {
			err = raftcluster.ErrRouteTargetUnsupported
			return
		}
		nodeWork, err = r.client.peerTransport.admission.request(request.Context(), peerControlScopeV1(request.URL.Path), peerControlBytesV1(request.ContentLength), peerControlRequestModeV1(request.URL.Path, peerRequestIngressV1))
		if err != nil {
			return
		}
	}
	// The dependency order is ingress -> forward -> proof -> status/catalog-read. Give
	// each stage bounded capacity so callers cannot starve their own callees.
	requests := r.requests
	switch request.URL.Path {
	case "/v1/forward", "/v1/vector-forward", "/v1/vector-split-project", "/v1/vector-lifecycle":
		requests = r.forwards
	case "/v1/vector-mutation-visibility", "/v1/vector-split-source-proof", "/v1/vector-split-receipt":
		requests = r.proofs
	case "/v1/status", "/v1/replacement-read", "/v1/replacement-cutoff", "/v1/replacement-tail-check", "/v1/catalog-read", "/v1/vector-catalog-read", "/v1/vector-prepare-status", "/v1/catalog-route", "/v1/catalog-validate", "/v1/group-read-proof":
		requests = r.reads
	case "/v1/readiness", "/v1/diagnostics":
		requests = r.diagnostics
	}
	select {
	case requests <- struct{}{}:
		defer func() { <-requests }()
	default:
		err = raftcluster.ErrAdmissionUnavailable
		return
	}
	if request.Method != "POST" || request.Header.Get("X-TreeDB-Node") != string(r.config.NodeID) || request.Header.Get("X-TreeDB-Config") != r.client.digest {
		err = raftcluster.ErrInvalidConfig
		return
	}
	requestCtx := request.Context()
	if nodeWork.ctx != nil {
		requestCtx = nodeWork.ctx
	}
	ctx, cancel := context.WithTimeout(requestCtx, r.config.RequestTimeout)
	defer cancel()
	var body fixedPeerRequestV1
	decoder := json.NewDecoder(http.MaxBytesReader(w, request.Body, fixedPeerMaxRPCBytesV1))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&body); err != nil {
		return
	}
	var trailing any
	if e := decoder.Decode(&trailing); e != io.EOF {
		err = fmt.Errorf("invalid trailing RPC payload")
		return
	}
	if body.ColocatedAudit != nil && request.URL.Path != "/v1/diagnostics" {
		err = errors.New("colocated audit attachment requires diagnostics")
		return
	}
	if ownerTailCaller {
		command, decodeErr := raftplacement.DecodeReplicaReplacementBeginV1(body.Entry)
		if decodeErr != nil || command.OwnerPreparation == nil || command.NewPeer.ID != caller {
			err = errPeerAuthenticationV1
			return
		}
		if err = r.validateImmutableOwnerPreparationV1(command); err != nil {
			return
		}
		state, authorityErr := r.replacementStateAuthorityV1(ctx, command)
		if authorityErr != nil {
			err = authorityErr
			return
		}
		if state.Phase != raftplacement.ReplicaReplacementAddIntentV1 || state.Seed == nil {
			err = raftcluster.ErrAdmissionUnavailable
			return
		}
	}
	switch request.URL.Path {
	case "/v1/replacement-owner-qualification-commit":
		err = r.commitReplacementOwnerQualificationV1(ctx, body.Entry, &reply)
	case "/v1/replacement-owner-endpoint", "/v1/replacement-owner-warm", "/v1/replacement-begin", "/v1/replacement-read", "/v1/replacement-prepare", "/v1/replacement-enroll", "/v1/replacement-seed", "/v1/replacement-install", "/v1/replacement-receiver", "/v1/replacement-advance", "/v1/replacement-allow", "/v1/replacement-cutoff", "/v1/replacement-tail-check", "/v1/replacement-tail", "/v1/replacement-promotion-intent", "/v1/replacement-promote", "/v1/replacement-complete-promotion", "/v1/replacement-removal-proof", "/v1/replacement-removal-intent", "/v1/replacement-remove", "/v1/replacement-complete", "/v1/replacement-reconcile":
		err = r.handleReplacementV1(ctx, request.URL.Path, body.Entry, &reply)
	case "/v1/status":
		reply.Status, err = r.Status(ctx)
	case "/v1/diagnostics":
		var report FixedPeerDiagnosticsV1
		report, err = r.diagnosticsV1(ctx)
		if err == nil && body.ColocatedAudit != nil {
			var audit ColocatedAuditReceiptV1
			audit, err = r.colocatedAuditV1(ctx, *body.ColocatedAudit)
			if err == nil {
				report.ColocatedAudit = &audit
			}
		}
		reply.Diagnostics = &report
	case "/v1/readiness":
		var report FixedPeerReadinessV1
		report, err = r.readinessV1(ctx)
		reply.Readiness = &report
	case "/v1/group-read-proof":
		group := raftcluster.GroupID(body.Metadata.ClusterRouteGroupID)
		local := r.localDataV1(group)
		if local == nil || local.startErr != nil {
			err = raftcluster.ErrRouteTargetUnknown
			return
		}
		if body.Metadata.ClusterRouteKnown || body.Metadata.CatalogMetaEpoch != 0 || body.Metadata.CatalogMetaDigest != "" {
			if err = r.ValidateCatalogRouteMetadata(ctx, body.Metadata); err != nil {
				return
			}
		}
		if body.Metadata.HasExpectedCatalogVersion {
			var curVer uint64
			var ok bool
			curVer, ok, err = local.fsm.CurrentCatalogVersion(ctx)
			if err != nil {
				err = errors.Join(raftcluster.ErrMissingCatalogVersion, err)
				return
			}
			if !ok {
				err = raftcluster.ErrMissingCatalogVersion
				return
			}
			if curVer != body.Metadata.ExpectedCatalogVersion {
				err = errors.Join(raftcluster.ErrCatalogVersionMismatch, fmt.Errorf("group %q catalog version %d does not match expected %d", group, curVer, body.Metadata.ExpectedCatalogVersion))
				return
			}
		}
		var proof raftcluster.ReadIndexProof
		proof, err = local.provider.ReadIndex(ctx, raftcluster.ReadIndexBarrier{NodeID: r.config.NodeID, GroupID: group})
		if err == nil && body.Metadata.HasExpectedCatalogVersion {
			barrier := proof.AppliedIndexBarrier()
			var progress raftcluster.AppliedProgress
			progress, err = local.fsm.WaitAppliedIndex(ctx, barrier)
			if err != nil {
				return
			}
			if err = barrier.Check(progress); err != nil {
				return
			}
			var postVer uint64
			var postOK bool
			postVer, postOK, err = local.fsm.CurrentCatalogVersion(ctx)
			if err != nil {
				err = errors.Join(raftcluster.ErrMissingCatalogVersion, err)
				return
			}
			if !postOK {
				err = raftcluster.ErrMissingCatalogVersion
				return
			}
			if postVer != body.Metadata.ExpectedCatalogVersion {
				err = errors.Join(raftcluster.ErrCatalogVersionMismatch, fmt.Errorf("group %q post-apply catalog version %d does not match expected %d", group, postVer, body.Metadata.ExpectedCatalogVersion))
				return
			}
		}
		if err == nil {
			reply.ReadProof = &proof
		}
	case "/v1/vector-catalog-read":
		if body.VectorLifecycle == nil {
			err = ErrFixedPeerVectorUnavailableV1
			return
		}
		var record raftplacement.VectorPartitionLifecycleRecordV1
		reply.Catalog, record, err = r.localImmutableVectorCatalogV1(ctx, body.VectorLifecycle.Action)
		if err == nil {
			reply.VectorCatalog = &record
		}
	case "/v1/catalog-read":
		reply.Catalog, err = r.localCatalogFence(ctx)
		if err == nil && body.Metadata.ClusterRouteGroupID != "" {
			err = r.currentReplicaGroupReplyV1(raftcluster.GroupID(body.Metadata.ClusterRouteGroupID), &reply)
		}
	case "/v1/catalog-route", "/v1/catalog-validate":
		_, err = r.localCatalogFence(ctx)
		if err != nil {
			return
		}
		if request.URL.Path == "/v1/catalog-validate" {
			err = r.authority.ValidateCatalogRouteMetadata(ctx, body.Metadata)
			return
		}
		var provider CatalogMetaClusterRouteProvider
		provider, err = NewCatalogMetaClusterRouteProvider(r.authority, r.authority.CurrentCatalogProof, r.meta)
		if err == nil {
			reply.Route, err = provider.ClusterRoute(ctx, body.Route)
		}
	case "/v1/catalog-publish":
		if r.meta == nil {
			err = raftplacement.ErrCatalogMetaUnavailable
			return
		}
		var command raftplacement.CatalogMetaCommandV1
		command, err = raftplacement.DecodeCatalogMetaCommandV1(body.Entry)
		if err != nil {
			return
		}
		if r.config.VectorInitialization != nil && command.Record.Epoch != r.config.VectorInitialization.CatalogEpoch {
			err = raftplacement.ErrCatalogMetaStaleEpoch
			return
		}
		if err = r.validateCatalog(command.Record.Catalog); err != nil {
			return
		}
		err = r.submitCatalogCommandV1(ctx, body.Entry)
		if err == nil {
			reply.Catalog, _ = r.authority.Status()
		}
	case "/v1/vector-split-project", "/v1/vector-split-source-proof", "/v1/vector-split-receipt":
		err = r.handleSplitVectorControlV1(ctx, strings.TrimPrefix(request.URL.Path, "/v1/"), caller, body.Entry, &reply)
	case "/v1/vector-mutation-visibility":
		if r.vector == nil {
			err = ErrFixedPeerVectorUnavailableV1
			return
		}
		if err = r.vector.lockSearchAdmissionV1(ctx); err != nil {
			return
		}
		defer r.vector.mutationMu.RUnlock()
		vector := r.servingVectorConfigV1()
		if vector == nil {
			err = ErrFixedPeerVectorUnavailableV1
			return
		}
		var token colocatedVectorVisibilityV1
		token, err = decodeColocatedVectorVisibilityV1(body.VectorMutationVisibility)
		if err == nil {
			err = r.proveColocatedVectorVisibilityV1(ctx, token)
		}
	case "/v1/vector-forward":
		if body.VectorMutation != nil {
			if body.VectorInsert != nil {
				err = ErrFixedPeerVectorProofMissingV1
				return
			}
			response, applyErr := r.applyVectorColocatedMutationV1(ctx, *body.VectorMutation)
			reply.VectorMutation, err = &response, applyErr
			break
		}
		if body.VectorInsert == nil {
			err = ErrFixedPeerVectorProofMissingV1
			return
		}
		response, applyErr := r.applyVectorInsertV1(ctx, *body.VectorInsert)
		reply.VectorInsert, err = &response, applyErr
	case "/v1/vector-prepare-status":
		reply.VectorPreparation, err = r.vectorPrepareStatusV1(ctx)
	case "/v1/vector-lifecycle":
		switch {
		case body.VectorLifecycle == nil:
			// The empty-body singleton operation retains its D1 behavior.
			if r.servingVectorConfigV1() == nil || r.servingVectorConfigV1().Identity.Immutable != (raftplacement.VectorPartitionLifecycleImmutableAuthorityV1{}) {
				err = ErrFixedPeerVectorUnavailableV1
				return
			}
			reply.Catalog, err = r.ensureVectorLifecycleLeaderV1(ctx)
		case body.VectorLifecycle.Action == fixedPeerVectorLifecycleEnsureImmutableV1:
			reply.Catalog, err = r.ensureImmutableVectorLifecycleLeaderV1(ctx)
		case body.VectorLifecycle.Action == fixedPeerVectorLifecycleStageImmutableV1:
			reply.VectorReady, err = r.stageImmutableVectorLocalV1(ctx)
		case body.VectorLifecycle.Action == fixedPeerVectorLifecycleWarmImmutableV1:
			err = r.warmImmutableVectorLocalV1(ctx)
		case body.VectorLifecycle.Action == fixedPeerVectorLifecycleCaptureSourceV1:
			reply.VectorSource, err = r.captureImmutableVectorSourceForMetaLeaderV1(ctx, caller)
		default:
			err = raftcluster.ErrRouteTargetUnsupported
		}
	case "/v1/vector-search":
		if body.VectorSearch == nil {
			err = ErrFixedPeerVectorProofMissingV1
			return
		}
		response, searchErr := r.searchVectorPartitionStrictV1(ctx, *body.VectorSearch)
		reply.VectorSearch, err = &response, searchErr
	case "/v1/route":
		reply.Route, err = r.route(ctx, body.Route)
	case "/v1/submit", "/v1/forward":
		if err = validateFixedPeerEntryRouteV1(body.Entry, body.Metadata); err != nil {
			return
		}
		if r.localDataV1(raftcluster.GroupID(body.Metadata.ClusterRouteGroupID)) != nil && !slices.Contains(body.Metadata.ClusterRouteMembers, string(r.config.NodeID)) {
			err = raftcluster.ErrRouteTargetUnknown
			return
		}
		submitter := r.routed
		if request.URL.Path == "/v1/forward" {
			if !slices.Contains(body.Metadata.ClusterRouteMembers, string(r.config.NodeID)) {
				err = raftcluster.ErrRouteTargetUnknown
				return
			}
			r.groupsMu.RLock()
			submitter = r.local
			r.groupsMu.RUnlock()
		}
		if submitter == nil {
			err = raftcluster.ErrRouteTargetUnknown
			return
		}
		body.Entry, err = r.vectorPrepareResumeEntryV1(ctx, body.Entry, body.Metadata)
		if err != nil {
			return
		}
		reply.Submit, err = submitter.SubmitCommandEntryV1(ctx, body.Entry, body.Metadata)
	default:
		err = raftcluster.ErrRouteTargetUnsupported
	}
}

func (r *FixedPeerTCPRuntimeV1) validateCatalog(c raftplacement.CatalogV1) error {
	return validateFixedPeerCatalogWithAuthorityV1(r.config, c, r.authority)
}

func validateFixedPeerCatalogV1(config FixedPeerTCPConfigV1, c raftplacement.CatalogV1) error {
	return validateFixedPeerCatalogWithAuthorityV1(config, c, nil)
}

func validateFixedPeerCatalogWithAuthorityV1(config FixedPeerTCPConfigV1, c raftplacement.CatalogV1, authority *raftplacement.CatalogMetaAuthorityV1) error {
	if config.VectorInitialization != nil {
		expected, err := raftplacement.NewCatalogMetaRecordV1(config.VectorInitialization.CatalogEpoch, fixedPeerVectorInitializationCatalogV1(config))
		if err != nil {
			return err
		}
		candidate, err := raftplacement.NewCatalogMetaRecordV1(config.VectorInitialization.CatalogEpoch, c)
		if err != nil {
			return err
		}
		if candidate.Digest != expected.Digest {
			return fmt.Errorf("%w: initialization catalog differs from fixed intent", raftcluster.ErrInvalidConfig)
		}
	}

	if raftcluster.FeatureSetRequiresV1(c.Features, raftcluster.FeatureVectorPartitionLifecycle) != (config.Vector != nil || config.VectorInitialization != nil) {
		return raftcluster.ErrUnsupportedFeature
	}
	for _, g := range c.Groups {
		var expected []raftcluster.NodeID
		for _, fixed := range config.Groups {
			if fixed.ID == g.ID {
				for _, p := range fixed.Peers {
					expected = append(expected, p.ID)
				}
			}
		}
		if authority != nil {
			if current, state, _, err := authority.CurrentReplicaGroupV1(g.ID); err == nil && state != nil && len(state.Peers) > 0 {
				expected = slices.Clone(current.Members)
			}
		}
		members := slices.Clone(g.Members)
		slices.Sort(members)
		slices.Sort(expected)
		if len(expected) == 0 || !slices.Equal(members, expected) {
			return fmt.Errorf("%w: catalog group differs from fixed membership", raftcluster.ErrInvalidConfig)
		}
	}
	return nil
}

func (c *FixedPeerTCPClientV1) call(ctx context.Context, node raftcluster.NodeID, operation string, body fixedPeerRequestV1, mutation bool) (fixedPeerReplyV1, error) {
	var reply fixedPeerReplyV1
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return reply, err
	}
	address := c.addresses[node]
	if address == "" {
		return reply, raftcluster.ErrRouteTargetUnknown
	}
	// Read and mutation admission are independent, globally bounded per
	// client, and have no unbounded waiter queue. Refusal precedes any send.
	// Split proofs use ordinary outbound capacity: the vector runtime hosts
	// exactly one data group, so source/project cross distinct clients, and
	// proof handlers only issue leaf reads on readHTTP.
	httpClient, calls := c.http, c.calls
	if operation == "status" || operation == "replacement-read" || operation == "replacement-cutoff" || operation == "replacement-tail-check" || operation == "catalog-read" || operation == "vector-catalog-read" || operation == "vector-prepare-status" || operation == "catalog-route" || operation == "catalog-validate" || operation == "readiness" || operation == "diagnostics" || operation == "group-read-proof" {
		httpClient, calls = c.readHTTP, c.readCalls
	}
	if operation == "diagnostics" && body.ColocatedAudit != nil {
		// The caller budget includes transfer plus the server's audit timeout.
		// Reuse the bounded transport without shortening that budget or changing
		// ordinary RPC timeouts and the shared configuration identity.
		if _, bounded := ctx.Deadline(); !bounded {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, 2*c.config.RequestTimeout)
			defer cancel()
		}
		auditClient := *httpClient
		auditClient.Timeout = 0
		httpClient = &auditClient
	}
	select {
	case calls <- struct{}{}:
		defer func() { <-calls }()
	default:
		return reply, raftcluster.ErrAdmissionUnavailable
	}
	if c.peerTransport != nil {
		bound, err := preflightPeerRequestBytesV1(body)
		if err != nil {
			return reply, err
		}
		work, err := c.peerTransport.admission.request(ctx, peerControlScopeV1(operation), peerControlBytesV1(bound), peerControlRequestModeV1(operation, peerRequestDescendantV1))
		if err != nil {
			return reply, err
		}
		defer work.release()
		ctx = work.ctx
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return reply, err
	}
	if len(raw) > fixedPeerMaxRPCBytesV1 {
		return reply, raftcluster.ErrRouteTargetUnsupported
	}
	var sent atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { sent.Store(true) }})
	scheme := "http://"
	if c.security != nil {
		scheme = "https://"
	}
	req, err := http.NewRequestWithContext(ctx, "POST", scheme+address+"/v1/"+operation, bytes.NewReader(raw))
	if err != nil {
		return reply, err
	}
	req.Header.Set("X-TreeDB-Node", string(node))
	req.Header.Set("X-TreeDB-Config", c.digest)
	response, err := httpClient.Do(req)
	if err == nil {
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			err = fmt.Errorf("unexpected RPC HTTP status %d", response.StatusCode)
		}
		data, e := io.ReadAll(io.LimitReader(response.Body, fixedPeerMaxRPCBytesV1+1))
		err = errors.Join(err, e)
		if err == nil && len(data) > fixedPeerMaxRPCBytesV1 {
			err = errors.New("oversized RPC reply")
		}
		if err == nil {
			err = json.Unmarshal(data, &reply)
		}
		if err == nil && (reply.NodeID != node || reply.ConfigDigest != c.digest) {
			err = raftcluster.ErrInvalidConfig
		}
	}
	if err != nil {
		if mutation && sent.Load() {
			return reply, errors.Join(raftcluster.ErrCommitAmbiguous, err)
		}
		return reply, err
	}
	if reply.Error != "" {
		remoteErr := fixedPeerRemoteErrorV1{message: reply.Error, code: reply.ErrorCode}
		if reply.RouteError != nil {
			return reply, &fixedPeerRemoteRouteErrorV1{fixedPeerRemoteErrorV1: remoteErr, route: *reply.RouteError}
		}
		return reply, &remoteErr
	}
	return reply, nil
}

func (c *FixedPeerTCPClientV1) leader(ctx context.Context, group FixedPeerTCPGroupV1) (raftcluster.NodeID, error) {
	ctx, cancel := context.WithTimeout(ctx, c.config.RequestTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	for i, p := range group.Peers {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		// Reserve a fair share for each remaining peer. A healthy first peer
		// still costs one status request; a silent peer cannot use the whole
		// discovery deadline (which also honors an earlier caller deadline).
		probeCtx, cancelProbe := context.WithTimeout(ctx, time.Until(deadline)/time.Duration(len(group.Peers)-i))
		s, err := c.Status(probeCtx, p.ID)
		cancelProbe()
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			continue
		}
		var leader raftcluster.NodeID
		if s.CatalogRaft.GroupID == group.ID {
			leader = s.CatalogRaft.LeaderID
		} else {
			for _, status := range s.Groups {
				if status.GroupID == group.ID {
					leader = status.LeaderID
					break
				}
			}
		}
		if leader != "" {
			for _, member := range group.Peers {
				if member.ID == leader {
					return leader, nil
				}
			}
		}
	}
	return "", raftcluster.ErrAdmissionUnavailable
}

func (c *FixedPeerTCPClientV1) Status(ctx context.Context, node raftcluster.NodeID) (FixedPeerTCPStatusV1, error) {
	r, e := c.call(ctx, node, "status", fixedPeerRequestV1{}, false)
	return r.Status, e
}
func (c *FixedPeerTCPClientV1) Route(ctx context.Context, node raftcluster.NodeID, request ClusterRouteRequest) (ClusterRouteTarget, error) {
	r, e := c.call(ctx, node, "route", fixedPeerRequestV1{Route: request}, false)
	return r.Route, e
}
func (c *FixedPeerTCPClientV1) PublishCatalog(ctx context.Context, node raftcluster.NodeID, command []byte) (raftplacement.CatalogMetaStatusV1, error) {
	r, e := c.call(ctx, node, "catalog-publish", fixedPeerRequestV1{Entry: command}, true)
	return r.Catalog, e
}
func (c *FixedPeerTCPClientV1) Submit(ctx context.Context, node raftcluster.NodeID, entry []byte, metadata ClusterRequestMetadata) (raftcluster.SubmitResultV1, error) {
	r, e := c.call(ctx, node, "submit", fixedPeerRequestV1{Entry: entry, Metadata: metadata}, true)
	return r.Submit, e
}

func (c *FixedPeerTCPClientV1) Close() {
	if c != nil {
		c.http.CloseIdleConnections()
		c.readHTTP.CloseIdleConnections()
		if c.peerTransport != nil && c.ownPeerTransport {
			_ = c.peerTransport.Close()
		}
	}
}

// Preserve retry/admission-relevant sentinels; unclassified validation failures
// remain definite rejections with their diagnostic message, not retriable codes.
var fixedPeerErrorsV1 = []error{
	errPeerAuthenticationV1,
	raftcluster.ErrCommitAmbiguous,
	raftcluster.ErrReplacementInstallNotSentV1,
	ErrFixedPeerVectorProofMissingV1, ErrFixedPeerVectorProofStaleV1, ErrFixedPeerVectorWrongOwnerV1, ErrFixedPeerVectorUnavailableV1, ErrFixedPeerVectorDocumentV1,
	raftcluster.ErrNotLeader, raftcluster.ErrAdmissionUnavailable, raftcluster.ErrHashicorpRaftUnavailable,
	raftcluster.ErrReadBarrierNotSatisfied, raftcluster.ErrCommitNotProven, raftcluster.ErrLocalApplyNotRecoverable, raftcluster.ErrUnsupportedSubmitAck,
	raftcluster.ErrMissingCatalogVersion, raftcluster.ErrCatalogVersionMismatch,
	raftcluster.ErrRouteTargetMissing, raftcluster.ErrRouteTargetUnknown, raftcluster.ErrRouteTargetUnsupported, raftcluster.ErrRouteGroupMismatch, raftcluster.ErrRouteFanoutRequired,
	raftcluster.ErrInvalidConfig, raftcluster.ErrUnsupportedFeature,
	raftplacement.ErrCatalogMetaUnavailable, raftplacement.ErrCatalogMetaStaleEpoch, raftplacement.ErrCatalogMetaSkippedEpoch, raftplacement.ErrCatalogMetaConflict,
	raftplacement.ErrCatalogMetaTopologyChange, raftplacement.ErrCatalogMetaDigestMismatch, raftplacement.ErrCatalogMetaProofMissing, raftplacement.ErrCatalogMetaRouteMismatch,
	context.Canceled, context.DeadlineExceeded,
}

func fixedPeerErrorCodeV1(err error) string {
	var publicErr *public.ErrorV1
	if errors.As(err, &publicErr) {
		return string(publicErr.Code)
	}
	for _, known := range fixedPeerErrorsV1 {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	return "rejected"
}

type fixedPeerRemoteErrorV1 struct {
	message, code string
}

func (e *fixedPeerRemoteErrorV1) Error() string { return e.message }
func (e *fixedPeerRemoteErrorV1) Is(target error) bool {
	return target != nil && target.Error() == e.code
}

type fixedPeerRemoteRouteErrorV1 struct {
	fixedPeerRemoteErrorV1
	route raftcluster.RouteErrorMetadata
}

func (e *fixedPeerRemoteRouteErrorV1) RouteErrorMetadata() raftcluster.RouteErrorMetadata {
	return e.route
}

// submitCatalogCommandV1 gives every runtime catalog mutation the same existing
// node/group proposal and copied-payload admission, including replacement phases.
func (r *FixedPeerTCPRuntimeV1) submitCatalogCommandV1(ctx context.Context, raw []byte) error {
	if r.meta == nil {
		return raftplacement.ErrCatalogMetaUnavailable
	}
	if r.client.peerTransport != nil {
		work, err := r.client.peerTransport.admission.work("raft:"+string(r.config.Catalog.ID), peerProposalsV1, int64(len(raw))*4)
		if err != nil {
			return err
		}
		defer work.release()
	}
	_, _, err := r.meta.SubmitCatalogMetaCommandV1(ctx, raw)
	return err
}
