package mongogateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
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
