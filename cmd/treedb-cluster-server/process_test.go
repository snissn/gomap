package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	mongogateway "github.com/snissn/gomap/TreeDB/mongo_gateway"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type runningClusterProcess struct {
	cmd      *exec.Cmd
	ready    readyEvent
	stderr   *syncBuffer
	waitCh   chan error
	stopped  bool
	stopOnce sync.Once
}

func buildClusterServerBinary(t *testing.T) string {
	t.Helper()
	binName := binaryName
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), binName)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", binPath, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build %s failed: %v\n%s", binaryName, err, string(out))
	}
	return binPath
}

func startClusterServerProcess(t *testing.T, binPath, dataDir string) *runningClusterProcess {
	t.Helper()

	args := []string{
		"-data-dir", dataDir,
		"-mongo-addr", "127.0.0.1:0",
		"-native-addr", "127.0.0.1:0",
		"-metrics-addr", "127.0.0.1:0",
		"-shards", "2",
		"-replicas", "1",
		"-routes", "app.accounts=shard-1,app.ledger=shard-2",
		"-reaper-interval", "50ms",
	}

	cmd := exec.Command(binPath, args...)
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	stderrBuf := &syncBuffer{}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", binaryName, err)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	proc := &runningClusterProcess{
		cmd:    cmd,
		stderr: stderrBuf,
		waitCh: waitCh,
	}
	t.Cleanup(func() {
		proc.forceKillIfRunning()
	})

	type lineResult struct {
		line string
		err  error
	}
	lineCh := make(chan lineResult, 1)
	go func() {
		reader := bufio.NewReader(stdoutPipe)
		line, rerr := reader.ReadString('\n')
		lineCh <- lineResult{line: line, err: rerr}
		_, _ = io.Copy(io.Discard, reader)
	}()

	select {
	case res := <-lineCh:
		if res.err != nil {
			proc.forceKillIfRunning()
			t.Fatalf("read ready line from %s: %v (stderr=%s)", binaryName, res.err, stderrBuf.String())
		}
		var ev readyEvent
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.line)), &ev); err != nil {
			proc.forceKillIfRunning()
			t.Fatalf("decode ready line %q: %v (stderr=%s)", res.line, err, stderrBuf.String())
		}
		if ev.Event != "ready" || ev.MongoAddr == "" || ev.NativeAddr == "" || ev.MetricsAddr == "" {
			proc.forceKillIfRunning()
			t.Fatalf("unexpected ready event: %+v (stderr=%s)", ev, stderrBuf.String())
		}
		proc.ready = ev
	case err := <-waitCh:
		proc.stopped = true
		t.Fatalf("%s exited before emitting ready line: %v (stderr=%s)", binaryName, err, stderrBuf.String())
	case <-time.After(30 * time.Second):
		proc.forceKillIfRunning()
		t.Fatalf("timed out waiting for ready line from %s (stderr=%s)", binaryName, stderrBuf.String())
	}

	return proc
}

func (p *runningClusterProcess) forceKillIfRunning() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	p.stopOnce.Do(func() {
		if p.stopped {
			return
		}
		_ = p.cmd.Process.Kill()
		select {
		case <-p.waitCh:
		case <-time.After(5 * time.Second):
		}
		p.stopped = true
	})
}

func (p *runningClusterProcess) stopGracefully(t *testing.T) {
	t.Helper()
	var waitErr error
	var timedOut bool
	p.stopOnce.Do(func() {
		if p.stopped {
			return
		}
		sig := os.Signal(syscall.SIGTERM)
		if runtime.GOOS == "windows" {
			sig = os.Interrupt
		}
		if err := p.cmd.Process.Signal(sig); err != nil {
			waitErr = err
			_ = p.cmd.Process.Kill()
			select {
			case <-p.waitCh:
			case <-time.After(5 * time.Second):
			}
			p.stopped = true
			return
		}
		select {
		case waitErr = <-p.waitCh:
			p.stopped = true
		case <-time.After(15 * time.Second):
			timedOut = true
			_ = p.cmd.Process.Kill()
			<-p.waitCh
			p.stopped = true
		}
	})
	if timedOut {
		t.Fatalf("%s did not exit within 15s after SIGTERM (stderr=%s)", binaryName, p.stderr.String())
	}
	if waitErr != nil {
		t.Fatalf("%s exited with non-zero status on SIGTERM: %v (stderr=%s)", binaryName, waitErr, p.stderr.String())
	}
}

func waitForReadyz(t *testing.T, metricsAddr string) mongogateway.ClusterBootstrapStatus {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + metricsAddr + "/readyz"
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err != nil {
			lastErr = err
			time.Sleep(50 * time.Millisecond)
			continue
		}
		body, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil {
			lastErr = rerr
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if resp.StatusCode == http.StatusOK {
			var st mongogateway.ClusterBootstrapStatus
			if err := json.Unmarshal(body, &st); err != nil {
				t.Fatalf("decode /readyz JSON: %v (body=%s)", err, string(body))
			}
			if st.Ready {
				return st
			}
			lastErr = errors.New("readyz returned ready=false")
		} else {
			lastErr = errors.New(string(body))
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s: %v", url, lastErr)
	return mongogateway.ClusterBootstrapStatus{}
}

func scrapeTwoPCMetrics(t *testing.T, metricsAddr string) mongogateway.TwoPCClusterMetrics {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + metricsAddr + "/metrics/twopc"
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status=%d want 200 (body=%s)", url, resp.StatusCode, string(body))
	}
	var m mongogateway.TwoPCClusterMetrics
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("decode %s JSON: %v (body=%s)", url, err, string(body))
	}
	return m
}

func connectMongoClient(t *testing.T, mongoAddr string) *mongo.Client {
	t.Helper()
	client, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + mongoAddr).
		SetDirect(true).
		SetServerSelectionTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("mongo.Connect(%s): %v", mongoAddr, err)
	}
	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		t.Fatalf("mongo.Ping(%s): %v", mongoAddr, err)
	}
	return client
}

func TestClusterServerProcess_CrossShardTxnAndRestart(t *testing.T) {
	binPath := buildClusterServerBinary(t)
	dataDir := t.TempDir()

	// 1. Start cluster binary on ephemeral listeners.
	proc1 := startClusterServerProcess(t, binPath, dataDir)
	status1 := waitForReadyz(t, proc1.ready.MetricsAddr)
	if len(status1.Shards) != 2 {
		t.Fatalf("readyz shards=%d want 2", len(status1.Shards))
	}

	// Verify /healthz returns 200 OK.
	healthResp, err := http.Get("http://" + proc1.ready.MetricsAddr + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status=%d want 200", healthResp.StatusCode)
	}

	// 2. Connect with official Go MongoDB driver and commit a cross-shard 2PC transaction.
	mongoClient1 := connectMongoClient(t, proc1.ready.MongoAddr)
	txnCtx, txnCancel := context.WithTimeout(context.Background(), 15*time.Second)
	sess, err := mongoClient1.StartSession()
	if err != nil {
		txnCancel()
		_ = mongoClient1.Disconnect(context.Background())
		t.Fatalf("StartSession: %v", err)
	}
	_, err = sess.WithTransaction(txnCtx, func(sessCtx context.Context) (any, error) {
		if _, err := mongoClient1.Database("app").Collection("accounts").InsertOne(sessCtx, bson.D{
			{Key: "_id", Value: "acct-1"},
			{Key: "balance", Value: int32(900)},
		}); err != nil {
			return nil, err
		}
		if _, err := mongoClient1.Database("app").Collection("ledger").InsertOne(sessCtx, bson.D{
			{Key: "_id", Value: "ledger-1"},
			{Key: "account", Value: "acct-1"},
			{Key: "delta", Value: int32(-100)},
		}); err != nil {
			return nil, err
		}
		return "committed", nil
	})
	sess.EndSession(txnCtx)
	txnCancel()
	if err != nil {
		_ = mongoClient1.Disconnect(context.Background())
		t.Fatalf("cross-shard WithTransaction failed: %v (stderr=%s)", err, proc1.stderr.String())
	}

	// Verify documents are immediately readable.
	verifyCrossShardDocs(t, mongoClient1)
	if err := mongoClient1.Disconnect(context.Background()); err != nil {
		t.Fatalf("mongoClient1.Disconnect: %v", err)
	}

	// 3. Connect with nativewire.Client and verify Ping.
	nativeCtx, nativeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	nativeClient, err := treenativewire.DialContext(nativeCtx, "tcp", proc1.ready.NativeAddr)
	if err != nil {
		nativeCancel()
		t.Fatalf("nativewire.DialContext(%s): %v", proc1.ready.NativeAddr, err)
	}
	if err := nativeClient.Ping(nativeCtx); err != nil {
		_ = nativeClient.Close()
		nativeCancel()
		t.Fatalf("nativewire.Ping: %v", err)
	}
	_ = nativeClient.Close()
	nativeCancel()

	// 4. Scrape /metrics/twopc and wait for at least 1 reaper sweep.
	var twopc1 mongogateway.TwoPCClusterMetrics
	deadline := time.Now().Add(5 * time.Second)
	for {
		twopc1 = scrapeTwoPCMetrics(t, proc1.ready.MetricsAddr)
		if twopc1.Reaper.SweepsTotal >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for reaper sweep: %+v", twopc1)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if twopc1.Coordinator.DecisionsRecorded < 1 {
		t.Fatalf("coordinator.decisions_recorded=%d want >= 1", twopc1.Coordinator.DecisionsRecorded)
	}
	if twopc1.Coordinator.CommitDecisions < 1 {
		t.Fatalf("coordinator.commit_decisions=%d want >= 1", twopc1.Coordinator.CommitDecisions)
	}
	if !twopc1.ReaperEnabled || !twopc1.Reaper.Running {
		t.Fatalf("expected reaper enabled and running: %+v", twopc1)
	}

	// 5. Scrape Prometheus /metrics exposition.
	promResp, err := http.Get("http://" + proc1.ready.MetricsAddr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	promBytes, err := io.ReadAll(promResp.Body)
	_ = promResp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if promResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d want 200", promResp.StatusCode)
	}
	promBody := string(promBytes)
	if !strings.Contains(promBody, "treedb_twopc_coordinator_decisions_recorded ") {
		t.Fatalf("/metrics missing treedb_twopc_coordinator_decisions_recorded:\n%s", promBody)
	}
	if !strings.Contains(promBody, "treedb_twopc_reaper_sweeps_total ") {
		t.Fatalf("/metrics missing treedb_twopc_reaper_sweeps_total:\n%s", promBody)
	}

	// 6. Gracefully stop subprocess #1 with SIGTERM and verify exit code 0.
	proc1.stopGracefully(t)

	// 7. Restart subprocess #2 on the SAME dataDir and verify durability + WAL replay.
	proc2 := startClusterServerProcess(t, binPath, dataDir)
	waitForReadyz(t, proc2.ready.MetricsAddr)

	mongoClient2 := connectMongoClient(t, proc2.ready.MongoAddr)
	verifyCrossShardDocs(t, mongoClient2)
	if err := mongoClient2.Disconnect(context.Background()); err != nil {
		t.Fatalf("mongoClient2.Disconnect: %v", err)
	}

	twopc2 := scrapeTwoPCMetrics(t, proc2.ready.MetricsAddr)
	if twopc2.Coordinator.DecisionsRecorded < 1 || twopc2.Coordinator.CommitDecisions < 1 {
		t.Fatalf("expected replayed durable coordinator WAL records after restart, got: %+v", twopc2.Coordinator)
	}

	// 8. Gracefully stop subprocess #2 with SIGTERM and verify exit code 0.
	proc2.stopGracefully(t)
}

func verifyCrossShardDocs(t *testing.T, client *mongo.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sess, err := client.StartSession()
	if err != nil {
		t.Fatalf("StartSession for cross-shard read: %v", err)
	}
	defer sess.EndSession(ctx)

	var acct struct {
		ID      string `bson:"_id"`
		Balance int32  `bson:"balance"`
	}
	var ledger struct {
		ID      string `bson:"_id"`
		Account string `bson:"account"`
		Delta   int32  `bson:"delta"`
	}

	_, err = sess.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
		if err := client.Database("app").Collection("accounts").FindOne(sessCtx, bson.D{{Key: "_id", Value: "acct-1"}}).Decode(&acct); err != nil {
			return nil, err
		}
		if err := client.Database("app").Collection("ledger").FindOne(sessCtx, bson.D{{Key: "_id", Value: "ledger-1"}}).Decode(&ledger); err != nil {
			return nil, err
		}
		return nil, nil
	})
	if err != nil {
		t.Fatalf("cross-shard read transaction failed: %v", err)
	}
	if acct.ID != "acct-1" || acct.Balance != 900 {
		t.Fatalf("unexpected accounts doc: %+v", acct)
	}
	if ledger.ID != "ledger-1" || ledger.Account != "acct-1" || ledger.Delta != -100 {
		t.Fatalf("unexpected ledger doc: %+v", ledger)
	}
}
