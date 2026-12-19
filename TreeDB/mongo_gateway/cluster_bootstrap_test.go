package mongogateway

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func sendMongoTCPCommand(t *testing.T, conn net.Conn, requestID int32, doc bson.D) wire.Document {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal BSON command: %v", err)
	}
	req, err := wire.AppendMsgMessage(nil, requestID, 0, 0, wire.Document(raw))
	if err != nil {
		t.Fatalf("AppendMsgMessage: %v", err)
	}
	if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	if _, err := conn.Write(req); err != nil {
		t.Fatalf("write Mongo wire request: %v", err)
	}
	h, body, err := wire.ReadMessage(conn, 0)
	if err != nil {
		t.Fatalf("ReadMessage response: %v", err)
	}
	if h.OpCode != wire.OpMsg || h.ResponseTo != requestID {
		t.Fatalf("unexpected Mongo response header %+v (want OP_MSG responseTo=%d)", h, requestID)
	}
	msg, err := wire.ParseMsg(body)
	if err != nil {
		t.Fatalf("ParseMsg: %v", err)
	}
	return msg.Body
}

func httpGetJSON(t *testing.T, url string, wantCode int, dst any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s body: %v", url, err)
	}
	if resp.StatusCode != wantCode {
		t.Fatalf("GET %s status=%d want=%d body=%s", url, resp.StatusCode, wantCode, string(body))
	}
	if dst != nil {
		if err := json.Unmarshal(body, dst); err != nil {
			t.Fatalf("decode JSON from %s: %v (body=%s)", url, err, string(body))
		}
	}
}

func TestClusterBootstrap_ConfigValidation(t *testing.T) {
	valid := ClusterBootstrapConfig{
		DataDir: t.TempDir(),
		Shards: []ClusterShardConfig{
			{
				GroupID:  "shard-a",
				Replicas: []ClusterReplicaConfig{{NodeID: "shard-a-n1"}},
			},
		},
		Routes: map[string]string{
			"bank.accounts": "shard-a",
		},
		DatabaseGroups: map[string][]string{
			"bank": {"shard-a"},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid config to pass Validate(), got: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(cfg *ClusterBootstrapConfig)
	}{
		{
			name: "empty DataDir",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.DataDir = "   "
			},
		},
		{
			name: "invalid Profile",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Profile = treedb.Profile("not-a-real-profile")
			},
		},
		{
			name: "empty Shards",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards = nil
			},
		},
		{
			name: "duplicate GroupID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards = append(cfg.Shards, ClusterShardConfig{
					GroupID:  "shard-a",
					Replicas: []ClusterReplicaConfig{{NodeID: "shard-a-n2"}},
				})
			},
		},
		{
			name: "empty Replicas",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = nil
			},
		},
		{
			name: "duplicate NodeID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "n1"},
					{NodeID: "n1"},
				}
			},
		},
		{
			name: "path traversal GroupID dotdot",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].GroupID = "../escape"
				cfg.Routes = nil
				cfg.DatabaseGroups = nil
			},
		},
		{
			name: "path traversal GroupID slash",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].GroupID = "a/b"
				cfg.Routes = nil
				cfg.DatabaseGroups = nil
			},
		},
		{
			name: "path traversal NodeID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas[0].NodeID = "..\\bad"
			},
		},
		{
			name: "unknown route target group",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Routes = map[string]string{
					"bank.accounts": "shard-missing",
				}
			},
		},
		{
			name: "unknown database_groups target",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.DatabaseGroups = map[string][]string{
					"bank": {"shard-a", "shard-missing"},
				}
			},
		},
		{
			name: "negative ReaperInterval",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.ReaperInterval = -time.Millisecond
			},
		},
		{
			name: "negative OrphanAbortAge",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.OrphanAbortAge = -time.Second
			},
		},
		{
			name: "negative LeaderElectionTimeout",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.LeaderElectionTimeout = -time.Second
			},
		},
		{
			name: "windows reserved char colon in GroupID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].GroupID = "shard:1"
				cfg.Routes = nil
				cfg.DatabaseGroups = nil
			},
		},
		{
			name: "windows reserved char pipe in NodeID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas[0].NodeID = "node|1"
			},
		},
		{
			name: "control char in GroupID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].GroupID = "shard\x07a"
				cfg.Routes = nil
				cfg.DatabaseGroups = nil
			},
		},
		{
			name: "trailing dot in NodeID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas[0].NodeID = "node-1."
			},
		},
		{
			name: "windows reserved device name CON in GroupID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].GroupID = "con"
				cfg.Routes = nil
				cfg.DatabaseGroups = nil
			},
		},
		{
			name: "windows reserved device name LPT1.txt in NodeID",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas[0].NodeID = "LPT1.txt"
			},
		},
		{
			name: "mismatched TLS cert without key",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSCertFile = "/tmp/cert.pem"
			},
		},
		{
			name: "mismatched TLS key without cert",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSKeyFile = "/tmp/key.pem"
			},
		},
		{
			name: "RequireClientCert without CA",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSCertFile = "/tmp/cert.pem"
				cfg.TLSKeyFile = "/tmp/key.pem"
				cfg.RequireClientCert = true
			},
		},
		{
			name: "RequireClientCert without cert and key",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSCAFile = "/tmp/ca.pem"
				cfg.RequireClientCert = true
			},
		},
		{
			name: "invalid TLSMinVersion",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSMinVersion = tls.VersionTLS11
			},
		},
		{
			name: "negative TLSHandshakeTimeout",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSHandshakeTimeout = -time.Second
			},
		},
		{
			name: "non-loopback plaintext MongoAddr without AllowInsecureRemote",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.MongoAddr = "0.0.0.0:27017"
			},
		},
		{
			name: "wildcard plaintext MongoAddr without AllowInsecureRemote",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.MongoAddr = ":27017"
			},
		},
		{
			name: "non-loopback plaintext MongoAddr with auth refused even with AllowInsecureRemote",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.MongoAddr = "0.0.0.0:27017"
				cfg.AllowInsecureRemote = true
				cfg.AuthenticationEnabled = true
			},
		},
		{
			name: "bootstrap user empty username",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.BootstrapUsers = []ClusterBootstrapUserConfig{{Username: " ", Password: "secret"}}
			},
		},
		{
			name: "bootstrap user empty password",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.BootstrapUsers = []ClusterBootstrapUserConfig{{Username: "alice", Password: ""}}
			},
		},
		{
			name: "multi-replica TCP shard without static RaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1"},
					{NodeID: "shard-a-n2"},
				}
			},
		},
		{
			name: "multi-replica TCP shard with ephemeral port 0 RaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1", RaftAddr: "127.0.0.1:24001"},
					{NodeID: "shard-a-n2", RaftAddr: "127.0.0.1:0"},
				}
			},
		},
		{
			name: "multi-replica TCP shard with missing host RaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1", RaftAddr: ":24001"},
					{NodeID: "shard-a-n2", RaftAddr: "127.0.0.1:24002"},
				}
			},
		},
		{
			name: "multi-replica TCP shard with non-numeric port RaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1", RaftAddr: "127.0.0.1:notaport"},
					{NodeID: "shard-a-n2", RaftAddr: "127.0.0.1:24002"},
				}
			},
		},
		{
			name: "multi-replica TCP shard with overflowing port RaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1", RaftAddr: "127.0.0.1:99999999999999999999999"},
					{NodeID: "shard-a-n2", RaftAddr: "127.0.0.1:24002"},
				}
			},
		},
		{
			name: "whitespace-only TLSCertFile treated as missing",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSCertFile = "   "
				cfg.TLSKeyFile = "/tmp/key.pem"
			},
		},
		{
			name: "whitespace-only TLSCAFile with RequireClientCert",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.TLSCertFile = "/tmp/cert.pem"
				cfg.TLSKeyFile = "/tmp/key.pem"
				cfg.TLSCAFile = " 	 "
				cfg.RequireClientCert = true
			},
		},
		{
			name: "whitespace-only TLS cert and key cannot bypass non-loopback plaintext policy",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.MongoAddr = "0.0.0.0:27017"
				cfg.TLSCertFile = "   "
				cfg.TLSKeyFile = "   "
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			cfg.Shards = append([]ClusterShardConfig(nil), valid.Shards...)
			cfg.Shards[0].Replicas = append([]ClusterReplicaConfig(nil), valid.Shards[0].Replicas...)
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected Validate() error for %s, got nil", tc.name)
			}
		})
	}

	allowedCases := []struct {
		name   string
		mutate func(cfg *ClusterBootstrapConfig)
	}{
		{
			name: "multi-replica TCP with AllowEphemeralMultiReplicaRaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.AllowEphemeralMultiReplicaRaftAddr = true
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1"},
					{NodeID: "shard-a-n2"},
				}
			},
		},
		{
			name: "multi-replica TCP with static RaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1", RaftAddr: "127.0.0.1:24101"},
					{NodeID: "shard-a-n2", RaftAddr: "127.0.0.1:24102"},
				}
			},
		},
		{
			name: "multi-replica InMemoryTransport without RaftAddr",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.InMemoryTransport = true
				cfg.Shards[0].Replicas = []ClusterReplicaConfig{
					{NodeID: "shard-a-n1"},
					{NodeID: "shard-a-n2"},
				}
			},
		},
		{
			name: "non-loopback plaintext with AllowInsecureRemote",
			mutate: func(cfg *ClusterBootstrapConfig) {
				cfg.MongoAddr = "0.0.0.0:27017"
				cfg.AllowInsecureRemote = true
			},
		},
	}
	for _, tc := range allowedCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			cfg.Shards = append([]ClusterShardConfig(nil), valid.Shards...)
			cfg.Shards[0].Replicas = append([]ClusterReplicaConfig(nil), valid.Shards[0].Replicas...)
			tc.mutate(&cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("expected Validate() to allow %s, got: %v", tc.name, err)
			}
		})
	}
}

func TestClusterBootstrap_MongoAndNativeWire2PCAndMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cluster, err := OpenClusterBootstrap(ctx, ClusterBootstrapConfig{
		DataDir:        t.TempDir(),
		Profile:        treedb.ProfileCommandWALDurable,
		MongoAddr:      "127.0.0.1:0",
		NativeAddr:     "127.0.0.1:0",
		MetricsAddr:    "127.0.0.1:0",
		ReaperInterval: 25 * time.Millisecond,
		Shards: []ClusterShardConfig{
			{GroupID: "shard-a", Replicas: []ClusterReplicaConfig{{NodeID: "shard-a-n1"}}},
			{GroupID: "shard-b", Replicas: []ClusterReplicaConfig{{NodeID: "shard-b-n1"}}},
		},
		Routes: map[string]string{
			"bank.accounts": "shard-a",
			"bank.ledger":   "shard-b",
		},
		DatabaseGroups: map[string][]string{
			"bank": {"shard-a", "shard-b"},
		},
	})
	if err != nil {
		t.Fatalf("OpenClusterBootstrap: %v", err)
	}
	defer func() {
		if cerr := cluster.Close(); cerr != nil {
			t.Errorf("cluster.Close: %v", cerr)
		}
	}()

	if cluster.MongoAddr() == "" || cluster.NativeAddr() == "" || cluster.MetricsAddr() == "" {
		t.Fatalf("expected non-empty bound addresses, got mongo=%q native=%q metrics=%q",
			cluster.MongoAddr(), cluster.NativeAddr(), cluster.MetricsAddr())
	}

	baseURL := "http://" + cluster.MetricsAddr()

	// 1. /healthz
	var health map[string]bool
	httpGetJSON(t, baseURL+"/healthz", http.StatusOK, &health)
	if !health["ok"] {
		t.Fatalf("/healthz ok=%v want true", health["ok"])
	}

	// 2. /readyz
	var readyStatus ClusterBootstrapStatus
	httpGetJSON(t, baseURL+"/readyz", http.StatusOK, &readyStatus)
	if !readyStatus.Ready {
		t.Fatalf("/readyz ready=false want true: %+v", readyStatus)
	}
	if len(readyStatus.Shards) != 2 {
		t.Fatalf("/readyz shards=%d want 2", len(readyStatus.Shards))
	}
	for _, sh := range readyStatus.Shards {
		if !sh.HasLeader || sh.LeaderNodeID == "" || sh.ReplicaCount != 1 {
			t.Fatalf("unexpected shard status: %+v", sh)
		}
	}

	// 3. TDB1 nativewire client over real TCP NativeAddr.
	nativeClient, err := treenativewire.DialContext(ctx, "tcp", cluster.NativeAddr())
	if err != nil {
		t.Fatalf("treenativewire.DialContext %s: %v", cluster.NativeAddr(), err)
	}
	defer func() { _ = nativeClient.Close() }()

	if err := nativeClient.Ping(ctx); err != nil {
		t.Fatalf("nativeClient.Ping: %v", err)
	}
	if _, err := nativeClient.Stats(ctx); err != nil {
		t.Fatalf("nativeClient.Stats: %v", err)
	}

	// 4. Cross-shard 2PC transaction over real TCP Mongo wire listener.
	mongoConn, err := net.DialTimeout("tcp", cluster.MongoAddr(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial MongoAddr %s: %v", cluster.MongoAddr(), err)
	}
	defer func() { _ = mongoConn.Close() }()

	lsid := testSessionDoc(0xB1)
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-1"}, {Key: "bal", Value: int32(500)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 2, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ledg-1"}, {Key: "delta", Value: int32(-100)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Verify both shards committed via routed cross-shard Mongo wire read transaction.
	acctFind := sendMongoTCPCommand(t, mongoConn, 4, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-1"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, acctFind)
	if !strings.Contains(bson.Raw(acctFind).String(), "acct-1") {
		t.Fatalf("expected acct-1 in accounts find response, got %s", bson.Raw(acctFind).String())
	}
	ledgFind := sendMongoTCPCommand(t, mongoConn, 5, bson.D{
		{Key: "find", Value: "ledger"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "ledg-1"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, ledgFind)
	if !strings.Contains(bson.Raw(ledgFind).String(), "ledg-1") {
		t.Fatalf("expected ledg-1 in ledger find response, got %s", bson.Raw(ledgFind).String())
	}
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 6, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
	}))

	// 5. Verify /metrics/twopc reflects live coordinator, participant, and reaper stats.
	var twopcMetrics TwoPCClusterMetrics
	deadline := time.Now().Add(5 * time.Second)
	for {
		httpGetJSON(t, baseURL+"/metrics/twopc", http.StatusOK, &twopcMetrics)
		if twopcMetrics.Reaper.SweepsTotal >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for reaper sweep: %+v", twopcMetrics)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if twopcMetrics.Coordinator.DecisionsRecorded < 1 || twopcMetrics.Coordinator.CommitDecisions < 1 || twopcMetrics.Coordinator.ResolvedDecisions < 1 {
		t.Fatalf("unexpected coordinator metrics after 2PC commit: %+v", twopcMetrics.Coordinator)
	}
	if twopcMetrics.Coordinator.Fenced {
		t.Fatalf("expected unfenced coordinator, got %+v", twopcMetrics.Coordinator)
	}
	if !twopcMetrics.ReaperEnabled || !twopcMetrics.Reaper.Running {
		t.Fatalf("expected reaper enabled and running: %+v", twopcMetrics)
	}
	if len(twopcMetrics.Participants) != 2 {
		t.Fatalf("participants=%d want 2", len(twopcMetrics.Participants))
	}
	for _, p := range twopcMetrics.Participants {
		if p.CommittedCount < 1 || p.Fenced {
			t.Fatalf("unexpected participant stats for %s: %+v", p.GroupID, p)
		}
	}

	// 6. Verify /metrics Prometheus exposition.
	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	promBodyBytes, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("unexpected /metrics Content-Type %q", ct)
	}
	promBody := string(promBodyBytes)
	wantLines := []string{
		"treedb_twopc_coordinator_decisions_recorded",
		"treedb_twopc_coordinator_commit_decisions",
		`treedb_twopc_participant_committed_count{group="shard-a"}`,
		`treedb_twopc_participant_committed_count{group="shard-b"}`,
		"treedb_twopc_reaper_sweeps_total",
		`treedb_cluster_shard_has_leader{group="shard-a"} 1`,
		`treedb_cluster_shard_has_leader{group="shard-b"} 1`,
	}
	for _, want := range wantLines {
		if !strings.Contains(promBody, want) {
			t.Fatalf("expected /metrics to contain %q, got:\n%s", want, promBody)
		}
	}

	// Verify Close is idempotent.
	if err := cluster.Close(); err != nil {
		t.Fatalf("first cluster.Close: %v", err)
	}
	if err := cluster.Close(); err != nil {
		t.Fatalf("second cluster.Close: %v", err)
	}
}

func TestClusterBootstrap_RestartDurabilityAndReaperReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	dataDir := t.TempDir()
	baseCfg := ClusterBootstrapConfig{
		DataDir:           dataDir,
		Profile:           treedb.ProfileCommandWALDurable,
		MongoAddr:         "127.0.0.1:0",
		NativeAddr:        "127.0.0.1:0",
		MetricsAddr:       "127.0.0.1:0",
		InMemoryTransport: true,
		ReaperInterval:    25 * time.Millisecond,
		Shards: []ClusterShardConfig{
			{GroupID: "shard-a", Replicas: []ClusterReplicaConfig{{NodeID: "shard-a-n1"}}},
			{GroupID: "shard-b", Replicas: []ClusterReplicaConfig{{NodeID: "shard-b-n1"}}},
		},
		Routes: map[string]string{
			"bank.accounts": "shard-a",
			"bank.ledger":   "shard-b",
		},
		DatabaseGroups: map[string][]string{
			"bank": {"shard-a", "shard-b"},
		},
	}

	// First boot: commit cross-shard 2PC transaction and close cleanly.
	cluster1, err := OpenClusterBootstrap(ctx, baseCfg)
	if err != nil {
		t.Fatalf("first OpenClusterBootstrap: %v", err)
	}
	conn1, err := net.DialTimeout("tcp", cluster1.MongoAddr(), 5*time.Second)
	if err != nil {
		_ = cluster1.Close()
		t.Fatalf("dial cluster1 MongoAddr: %v", err)
	}
	lsid := testSessionDoc(0xC2)
	assertOK(t, sendMongoTCPCommand(t, conn1, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-persist"}, {Key: "bal", Value: int32(777)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, sendMongoTCPCommand(t, conn1, 2, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ledg-persist"}, {Key: "delta", Value: int32(77)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, sendMongoTCPCommand(t, conn1, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))
	_ = conn1.Close()

	if err := cluster1.Close(); err != nil {
		t.Fatalf("cluster1.Close: %v", err)
	}

	// Second boot: reopen from the exact same DataDir.
	cluster2, err := OpenClusterBootstrap(ctx, baseCfg)
	if err != nil {
		t.Fatalf("second OpenClusterBootstrap: %v", err)
	}
	defer func() {
		if cerr := cluster2.Close(); cerr != nil {
			t.Errorf("cluster2.Close: %v", cerr)
		}
	}()

	baseURL := fmt.Sprintf("http://%s", cluster2.MetricsAddr())
	var readyStatus ClusterBootstrapStatus
	httpGetJSON(t, baseURL+"/readyz", http.StatusOK, &readyStatus)
	if !readyStatus.Ready {
		t.Fatalf("expected restarted cluster to be ready: %+v", readyStatus)
	}

	// Verify committed data persisted across restart on both shards via routed read transaction.
	conn2, err := net.DialTimeout("tcp", cluster2.MongoAddr(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial cluster2 MongoAddr: %v", err)
	}
	defer func() { _ = conn2.Close() }()

	readLSID := testSessionDoc(0xC3)
	acctFind := sendMongoTCPCommand(t, conn2, 10, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-persist"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: readLSID},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, acctFind)
	if !strings.Contains(bson.Raw(acctFind).String(), "acct-persist") {
		t.Fatalf("expected acct-persist after restart, got %s", bson.Raw(acctFind).String())
	}
	ledgFind := sendMongoTCPCommand(t, conn2, 11, bson.D{
		{Key: "find", Value: "ledger"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "ledg-persist"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: readLSID},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, ledgFind)
	if !strings.Contains(bson.Raw(ledgFind).String(), "ledg-persist") {
		t.Fatalf("expected ledg-persist after restart, got %s", bson.Raw(ledgFind).String())
	}
	assertOK(t, sendMongoTCPCommand(t, conn2, 12, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: readLSID},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Verify TDB1 nativewire InsertBatch routes through RaftMultiShardClusterSubmitter on the reopened cluster.
	nativeClient2, err := treenativewire.DialContext(ctx, "tcp", cluster2.NativeAddr())
	if err != nil {
		t.Fatalf("treenativewire.DialContext cluster2: %v", err)
	}
	defer func() { _ = nativeClient2.Close() }()
	nativeKey := encodeTestStringID(t, "native-acct-after-restart")
	nativeDocRaw, err := bson.Marshal(bson.D{{Key: "_id", Value: "native-acct-after-restart"}, {Key: "bal", Value: int32(901)}})
	if err != nil {
		t.Fatalf("marshal native doc: %v", err)
	}
	insertedIDs, err := nativeClient2.InsertBatch(
		ctx,
		"bank.accounts",
		collections.DocumentFormatBSON,
		[][]byte{nativeKey},
		[][]byte{nativeDocRaw},
		treenativewire.AckRaftCommitted,
	)
	if err != nil {
		t.Fatalf("nativeClient2.InsertBatch: %v", err)
	}
	if len(insertedIDs) != 1 || string(insertedIDs[0]) != string(nativeKey) {
		t.Fatalf("unexpected nativeClient2 inserted IDs: %q", insertedIDs)
	}

	// Verify durable coordinator & participant WAL replay and active reaper.
	var metrics TwoPCClusterMetrics
	deadline := time.Now().Add(5 * time.Second)
	for {
		httpGetJSON(t, baseURL+"/metrics/twopc", http.StatusOK, &metrics)
		if metrics.Reaper.SweepsTotal >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for restarted reaper sweep: %+v", metrics)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if metrics.Coordinator.CommitDecisions < 1 || metrics.Coordinator.ResolvedDecisions < 1 {
		t.Fatalf("expected replayed coordinator WAL decisions after restart, got %+v", metrics.Coordinator)
	}
	if len(metrics.Participants) != 2 {
		t.Fatalf("expected 2 participants after restart, got %d", len(metrics.Participants))
	}
	for _, p := range metrics.Participants {
		if p.CommittedCount < 1 {
			t.Fatalf("expected replayed participant %s WAL committed count >= 1, got %+v", p.GroupID, p)
		}
	}
}

func TestClusterBootstrap_CloseForceClosesMetricsServerOnShutdownTimeout(t *testing.T) {
	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	defer close(releaseHandler)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(inHandler)
			select {
			case <-r.Context().Done():
			case <-releaseHandler:
			}
			w.WriteHeader(http.StatusOK)
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(ln)
	}()

	reqDone := make(chan error, 1)
	go func() {
		resp, reqErr := http.Get("http://" + ln.Addr().String() + "/slow")
		if resp != nil {
			_ = resp.Body.Close()
		}
		reqDone <- reqErr
	}()

	select {
	case <-inHandler:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for in-flight HTTP metrics request")
	}

	cluster := &ClusterBootstrapServer{
		metricsListener:     ln,
		metricsServer:       srv,
		metricsShutdownWait: 25 * time.Millisecond,
	}
	closeErr := cluster.Close()
	if !errors.Is(closeErr, context.DeadlineExceeded) {
		t.Fatalf("Close() err = %v, want context.DeadlineExceeded", closeErr)
	}

	// Verify Close() force-closed the stuck connection rather than leaving the client hung.
	select {
	case reqErr := <-reqDone:
		if reqErr == nil {
			t.Fatal("expected in-flight HTTP request to fail after force-close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight HTTP request did not unblock after metricsServer force-close")
	}
	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("metricsServer.Serve did not exit after Close()")
	}
}

func writeClusterTestSelfSignedCert(t *testing.T) (certPath, keyPath string, rootPool *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ecdsa key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create self-signed certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal ecdsa key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	dir := t.TempDir()
	certPath = filepath.Join(dir, "server.crt")
	keyPath = filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("failed to add self-signed cert to pool")
	}
	return certPath, keyPath, pool
}

func TestClusterBootstrap_TLSAndSCRAMAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	certPath, keyPath, rootPool := writeClusterTestSelfSignedCert(t)
	const secretPassword = "correct horse battery staple"

	cluster, err := OpenClusterBootstrap(ctx, ClusterBootstrapConfig{
		DataDir:               t.TempDir(),
		Profile:               treedb.ProfileCommandWALDurable,
		MongoAddr:             "127.0.0.1:0",
		MetricsAddr:           "127.0.0.1:0",
		InMemoryTransport:     true,
		TLSCertFile:           certPath,
		TLSKeyFile:            keyPath,
		TLSMinVersion:         tls.VersionTLS12,
		TLSHandshakeTimeout:   5 * time.Second,
		AuthenticationEnabled: true,
		BootstrapUsers: []ClusterBootstrapUserConfig{
			{
				Username: "reader",
				Password: "reader-secret-password",
				Roles:    []string{"read"},
			},
			{
				Username: "alice",
				Password: secretPassword,
				Roles:    []string{"serverAdmin"},
			},
		},
		Shards: []ClusterShardConfig{
			{GroupID: "shard-1", Replicas: []ClusterReplicaConfig{{NodeID: "shard-1-n1"}}},
		},
		Routes: map[string]string{
			"app.items": "shard-1",
		},
		DatabaseGroups: map[string][]string{
			"app": {"shard-1"},
		},
	})
	if err != nil {
		t.Fatalf("OpenClusterBootstrap: %v", err)
	}
	defer func() {
		if cerr := cluster.Close(); cerr != nil {
			t.Errorf("cluster.Close: %v", cerr)
		}
	}()

	// Check /readyz reports TLS + Auth status and never leaks password/key material.
	resp, err := http.Get("http://" + cluster.MetricsAddr() + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	readyBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read /readyz body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz status=%d want 200 body=%s", resp.StatusCode, string(readyBody))
	}
	if strings.Contains(string(readyBody), secretPassword) || strings.Contains(string(readyBody), "PRIVATE KEY") {
		t.Fatalf("/readyz leaked sensitive material: %s", string(readyBody))
	}
	var readyStatus ClusterBootstrapStatus
	if err := json.Unmarshal(readyBody, &readyStatus); err != nil {
		t.Fatalf("decode /readyz JSON: %v", err)
	}
	if !readyStatus.Ready || !readyStatus.TLSEnabled || !readyStatus.AuthEnabled {
		t.Fatalf("unexpected /readyz TLS/Auth status: %+v", readyStatus)
	}
	if readyStatus.Transport == nil || readyStatus.Transport.Mode != "tls" || readyStatus.Transport.TLSCertificateNotAfter.IsZero() {
		t.Fatalf("unexpected /readyz transport status: %+v", readyStatus.Transport)
	}

	// 1. Unauthenticated TLS client must fail protected command.
	unauthClient, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + cluster.MongoAddr()).
		SetDirect(true).
		SetTLSConfig(&tls.Config{RootCAs: rootPool, ServerName: "localhost"}).
		SetServerSelectionTimeout(3 * time.Second))
	if err != nil {
		t.Fatalf("mongo.Connect (unauth): %v", err)
	}
	defer func() { _ = unauthClient.Disconnect(context.Background()) }()

	opCtx, opCancel := context.WithTimeout(ctx, 5*time.Second)
	_, unauthErr := unauthClient.Database("app").Collection("items").InsertOne(opCtx, bson.D{{Key: "_id", Value: "unauth-1"}})
	opCancel()
	if unauthErr == nil {
		t.Fatal("expected unauthenticated insert to fail, got nil")
	}

	// 2. TLS + SCRAM-SHA-256 client with wrong password must fail authentication.
	badAuthClient, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + cluster.MongoAddr()).
		SetDirect(true).
		SetTLSConfig(&tls.Config{RootCAs: rootPool, ServerName: "localhost"}).
		SetAuth(options.Credential{
			Username:      "alice",
			Password:      "wrong-password",
			AuthSource:    "admin",
			AuthMechanism: "SCRAM-SHA-256",
		}).
		SetServerSelectionTimeout(2 * time.Second))
	if err != nil {
		t.Fatalf("mongo.Connect (bad auth): %v", err)
	}
	defer func() { _ = badAuthClient.Disconnect(context.Background()) }()

	badPingCtx, badPingCancel := context.WithTimeout(ctx, 3*time.Second)
	badPingErr := badAuthClient.Ping(badPingCtx, nil)
	badPingCancel()
	if badPingErr == nil {
		t.Fatal("expected wrong-password SCRAM-SHA-256 Ping to fail, got nil")
	}

	// 3. Authenticated TLS + SCRAM-SHA-256 client with valid bootstrap credentials succeeds.
	authClient, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + cluster.MongoAddr()).
		SetDirect(true).
		SetTLSConfig(&tls.Config{RootCAs: rootPool, ServerName: "localhost"}).
		SetAuth(options.Credential{
			Username:      "alice",
			Password:      secretPassword,
			AuthSource:    "admin",
			AuthMechanism: "SCRAM-SHA-256",
		}).
		SetServerSelectionTimeout(3 * time.Second))
	if err != nil {
		t.Fatalf("mongo.Connect (auth): %v", err)
	}
	defer func() { _ = authClient.Disconnect(context.Background()) }()

	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	err = authClient.Ping(pingCtx, nil)
	pingCancel()
	if err != nil {
		t.Fatalf("authenticated TLS SCRAM-SHA-256 Ping failed: %v", err)
	}

	// 4. Authorized serverAdmin (alice) executes a real transactional insert + find over TLS + SCRAM-SHA-256.
	writeCtx, writeCancel := context.WithTimeout(ctx, 10*time.Second)
	defer writeCancel()
	sess, err := authClient.StartSession()
	if err != nil {
		t.Fatalf("authClient.StartSession: %v", err)
	}
	defer sess.EndSession(context.Background())

	_, err = sess.WithTransaction(writeCtx, func(sc context.Context) (any, error) {
		_, err := authClient.Database("app").Collection("items").InsertOne(sc, bson.D{{Key: "_id", Value: "auth-1"}, {Key: "v", Value: int32(42)}})
		return nil, err
	})
	if err != nil {
		t.Fatalf("authenticated TLS SCRAM-SHA-256 WithTransaction InsertOne failed: %v", err)
	}

	var got bson.M
	_, err = sess.WithTransaction(writeCtx, func(sc context.Context) (any, error) {
		return nil, authClient.Database("app").Collection("items").FindOne(sc, bson.D{{Key: "_id", Value: "auth-1"}}).Decode(&got)
	})
	if err != nil {
		t.Fatalf("authenticated TLS SCRAM-SHA-256 WithTransaction FindOne failed: %v", err)
	}
	if got["_id"] != "auth-1" {
		t.Fatalf("WithTransaction FindOne got %+v, want _id=auth-1", got)
	}

	// 5. Low-privilege read-only user (reader) can read via WithTransaction, but is rejected with Unauthorized on write.
	readerClient, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + cluster.MongoAddr()).
		SetDirect(true).
		SetTLSConfig(&tls.Config{RootCAs: rootPool, ServerName: "localhost"}).
		SetAuth(options.Credential{
			Username:      "reader",
			Password:      "reader-secret-password",
			AuthSource:    "admin",
			AuthMechanism: "SCRAM-SHA-256",
		}).
		SetServerSelectionTimeout(3 * time.Second))
	if err != nil {
		t.Fatalf("mongo.Connect (reader): %v", err)
	}
	defer func() { _ = readerClient.Disconnect(context.Background()) }()

	readerSess, err := readerClient.StartSession()
	if err != nil {
		t.Fatalf("readerClient.StartSession: %v", err)
	}
	defer readerSess.EndSession(context.Background())

	var readerGot bson.M
	_, err = readerSess.WithTransaction(writeCtx, func(sc context.Context) (any, error) {
		return nil, readerClient.Database("app").Collection("items").FindOne(sc, bson.D{{Key: "_id", Value: "auth-1"}}).Decode(&readerGot)
	})
	if err != nil {
		t.Fatalf("reader TLS SCRAM-SHA-256 FindOne failed: %v", err)
	}
	if readerGot["_id"] != "auth-1" {
		t.Fatalf("reader FindOne got %+v, want _id=auth-1", readerGot)
	}

	_, readerWriteErr := readerSess.WithTransaction(writeCtx, func(sc context.Context) (any, error) {
		_, err := readerClient.Database("app").Collection("items").InsertOne(sc, bson.D{{Key: "_id", Value: "reader-denied"}})
		return nil, err
	})
	if readerWriteErr == nil || !strings.Contains(readerWriteErr.Error(), "Unauthorized") {
		t.Fatalf("expected reader write to fail with Unauthorized, got: %v", readerWriteErr)
	}
}

func TestClusterBootstrap_ThreeNodeMultiShardRaftFailoverAnd2PCRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Give the in-memory Raft replicas time to tolerate brief scheduler stalls
	// while committing on CI. The test still requires failover within 15 seconds.
	cluster, err := openClusterBootstrap(ctx, ClusterBootstrapConfig{
		DataDir:           t.TempDir(),
		Profile:           treedb.ProfileCommandWALDurable,
		MongoAddr:         "127.0.0.1:0",
		MetricsAddr:       "127.0.0.1:0",
		InMemoryTransport: true,
		ReaperInterval:    25 * time.Millisecond,
		Shards: []ClusterShardConfig{
			{
				GroupID: "shard-1",
				Replicas: []ClusterReplicaConfig{
					{NodeID: "shard-1-n1"},
					{NodeID: "shard-1-n2"},
					{NodeID: "shard-1-n3"},
				},
			},
			{
				GroupID: "shard-2",
				Replicas: []ClusterReplicaConfig{
					{NodeID: "shard-2-n1"},
					{NodeID: "shard-2-n2"},
					{NodeID: "shard-2-n3"},
				},
			},
		},
		Routes: map[string]string{
			"bank.accounts": "shard-1",
			"bank.ledger":   "shard-2",
		},
		DatabaseGroups: map[string][]string{
			"bank": {"shard-1", "shard-2"},
		},
	}, clusterBootstrapRaftTiming{
		heartbeatTimeout:   1500 * time.Millisecond,
		electionTimeout:    1500 * time.Millisecond,
		leaderLeaseTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("openClusterBootstrap: %v", err)
	}
	defer func() {
		if cerr := cluster.Close(); cerr != nil {
			t.Errorf("cluster.Close: %v", cerr)
		}
	}()

	baseURL := "http://" + cluster.MetricsAddr()

	findShardStatus := func(st ClusterBootstrapStatus, groupID string) (ClusterShardStatus, bool) {
		for _, sh := range st.Shards {
			if sh.GroupID == groupID {
				return sh, true
			}
		}
		return ClusterShardStatus{}, false
	}

	var initialStatus ClusterBootstrapStatus
	httpGetJSON(t, baseURL+"/readyz", http.StatusOK, &initialStatus)
	if !initialStatus.Ready {
		t.Fatalf("initial /readyz not ready: %+v", initialStatus)
	}
	s1Initial, ok := findShardStatus(initialStatus, "shard-1")
	if !ok || !s1Initial.HasLeader || s1Initial.LeaderNodeID == "" || s1Initial.ReplicaCount != 3 {
		t.Fatalf("unexpected initial shard-1 status: %+v", s1Initial)
	}
	s2Initial, ok := findShardStatus(initialStatus, "shard-2")
	if !ok || !s2Initial.HasLeader || s2Initial.LeaderNodeID == "" || s2Initial.ReplicaCount != 3 {
		t.Fatalf("unexpected initial shard-2 status: %+v", s2Initial)
	}

	shard1, err := cluster.submitter.group("shard-1")
	if err != nil {
		t.Fatal(err)
	}
	shard2, err := cluster.submitter.group("shard-2")
	if err != nil {
		t.Fatal(err)
	}
	requireReadIndexes := func(readCtx context.Context, phase string) {
		t.Helper()
		for _, shard := range []*RaftShardGroup{shard1, shard2} {
			leader, term, err := shard.ResolveLeader(readCtx)
			if err != nil {
				t.Fatalf("%s: resolve %s leader: %v", phase, shard.GroupID, err)
			}
			if err := waitLeaderReadIndex(readCtx, shard.GroupID, leader, term); err != nil {
				t.Fatalf("%s: %s ReadIndex for leader %q term %d: %v", phase, shard.GroupID, leader.NodeID, term, err)
			}
		}
	}
	// /readyz observes elected leaders. The ReadIndex barrier confirms quorum
	// and a current-term commit even before a shard has applied a TreeDB command.
	requireReadIndexes(ctx, "before failover")

	mongoConn, err := net.DialTimeout("tcp", cluster.MongoAddr(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial MongoAddr %s: %v", cluster.MongoAddr(), err)
	}
	defer func() { _ = mongoConn.Close() }()

	lsid := testSessionDoc(0xF1)
	commitTransaction := func(requestID int32, txnNumber int64) {
		t.Helper()
		reply := bson.Raw(sendMongoTCPCommand(t, mongoConn, requestID, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNumber},
			{Key: "autocommit", Value: false},
		}))
		if ok, okType := reply.Lookup("ok").DoubleOK(); !okType || ok != 1.0 {
			t.Fatalf("commitTransaction txnNumber=%d: ok=%v typeOK=%v want 1.0, reply=%s", txnNumber, ok, okType, reply.String())
		}
	}

	// 1. Commit cross-shard 2PC txn #1 before failover.
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-pre"}, {Key: "bal", Value: int32(1000)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 2, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ledg-pre"}, {Key: "delta", Value: int32(-100)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))
	commitTransaction(3, 1)

	// 2. Shut down the current Raft leader replica of shard-1 to trigger failover.
	leader, leaderTerm, err := shard1.ResolveLeader(ctx)
	if err != nil {
		t.Fatalf("resolve shard-1 leader before shutdown: %v", err)
	}
	leaderID := string(leader.NodeID)
	if err := leader.Provider.Close(); err != nil {
		t.Fatalf("close shard-1 leader %q term %d: %v", leaderID, leaderTerm, err)
	}

	// 3. Wait for /readyz to recover to HTTP 200 with a new shard-1 leader and higher term.
	var recoveredStatus ClusterBootstrapStatus
	failoverDeadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := http.Get(baseURL + "/readyz")
		if err == nil {
			body, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rerr == nil && resp.StatusCode == http.StatusOK {
				var st ClusterBootstrapStatus
				if jerr := json.Unmarshal(body, &st); jerr == nil && st.Ready {
					s1Now, ok := findShardStatus(st, "shard-1")
					if ok && s1Now.HasLeader && s1Now.LeaderNodeID != "" && s1Now.LeaderNodeID != leaderID && s1Now.Term > leaderTerm {
						recoveredStatus = st
						break
					}
				}
			}
		}
		if time.Now().After(failoverDeadline) {
			t.Fatalf("timed out waiting for shard-1 failover from leader=%q term=%d (latest status=%+v)",
				leaderID, leaderTerm, cluster.Status(ctx))
		}
		time.Sleep(25 * time.Millisecond)
	}
	s1After, _ := findShardStatus(recoveredStatus, "shard-1")
	if s1After.LeaderNodeID == leaderID || s1After.Term <= leaderTerm {
		t.Fatalf("expected new shard-1 leader and higher term: before leader=%q term=%d after=%+v", leaderID, leaderTerm, s1After)
	}
	failoverCtx, cancelFailover := context.WithDeadline(ctx, failoverDeadline)
	defer cancelFailover()
	requireReadIndexes(failoverCtx, "after failover")

	// 4. Commit cross-shard 2PC txn #2 after leader failover.
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 4, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-post"}, {Key: "bal", Value: int32(2000)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, sendMongoTCPCommand(t, mongoConn, 5, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ledg-post"}, {Key: "delta", Value: int32(-250)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
	}))
	commitTransaction(6, 2)

	// 5. Verify both pre-failover and post-failover 2PC txns are durably readable.
	acctPreFind := sendMongoTCPCommand(t, mongoConn, 7, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-pre"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, acctPreFind)
	if !strings.Contains(bson.Raw(acctPreFind).String(), "acct-pre") {
		t.Fatalf("expected acct-pre in accounts find response, got %s", bson.Raw(acctPreFind).String())
	}

	acctPostFind := sendMongoTCPCommand(t, mongoConn, 8, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-post"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, acctPostFind)
	if !strings.Contains(bson.Raw(acctPostFind).String(), "acct-post") {
		t.Fatalf("expected acct-post in accounts find response, got %s", bson.Raw(acctPostFind).String())
	}

	ledgPreFind := sendMongoTCPCommand(t, mongoConn, 9, bson.D{
		{Key: "find", Value: "ledger"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "ledg-pre"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, ledgPreFind)
	if !strings.Contains(bson.Raw(ledgPreFind).String(), "ledg-pre") {
		t.Fatalf("expected ledg-pre in ledger find response, got %s", bson.Raw(ledgPreFind).String())
	}

	ledgPostFind := sendMongoTCPCommand(t, mongoConn, 10, bson.D{
		{Key: "find", Value: "ledger"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "ledg-post"}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, ledgPostFind)
	if !strings.Contains(bson.Raw(ledgPostFind).String(), "ledg-post") {
		t.Fatalf("expected ledg-post in ledger find response, got %s", bson.Raw(ledgPostFind).String())
	}

	commitTransaction(11, 3)
}
