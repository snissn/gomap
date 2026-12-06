package main

import (
	"context"
	"io/fs"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/objstore"
)

func assertNoLocalRemoteFiles(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasSuffix(name, ".log") || strings.HasSuffix(name, ".tca") {
			t.Fatalf("unexpected local .log/.tca file in remote index dir: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
}

func TestLakehouse_LedgerIdempotency(t *testing.T) {
	baseDir := t.TempDir()
	lh, err := OpenLakehouse(baseDir, true)
	if err != nil {
		t.Fatalf("OpenLakehouse: %v", err)
	}

	bal1, applied1, err := lh.ApplyLedgerDelta("seed-100k", "Initial seed", 100000.00)
	if err != nil {
		_ = lh.Close()
		t.Fatalf("ApplyLedgerDelta #1: %v", err)
	}
	if !applied1 || bal1 != 100000.00 {
		_ = lh.Close()
		t.Fatalf("ApplyLedgerDelta #1 = (%.2f, %v), want (100000.00, true)", bal1, applied1)
	}

	// Duplicate seed with same idempotency key must be a no-op.
	bal2, applied2, err := lh.ApplyLedgerDelta("seed-100k", "Duplicate seed retry", 100000.00)
	if err != nil {
		_ = lh.Close()
		t.Fatalf("ApplyLedgerDelta #2: %v", err)
	}
	if applied2 || bal2 != 100000.00 {
		_ = lh.Close()
		t.Fatalf("ApplyLedgerDelta #2 = (%.2f, %v), want (100000.00, false)", bal2, applied2)
	}

	// Distinct trade key applies cleanly.
	bal3, applied3, err := lh.ApplyLedgerDelta("trade-001", "Buy 0.01 BTC", -850.50)
	if err != nil {
		_ = lh.Close()
		t.Fatalf("ApplyLedgerDelta trade: %v", err)
	}
	if !applied3 || bal3 != 99149.50 {
		_ = lh.Close()
		t.Fatalf("ApplyLedgerDelta trade = (%.2f, %v), want (99149.50, true)", bal3, applied3)
	}

	if err := lh.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify strict durability + continued idempotency.
	lh2, err := OpenLakehouse(baseDir, true)
	if err != nil {
		t.Fatalf("reopen Lakehouse: %v", err)
	}
	defer func() { _ = lh2.Close() }()

	balAfter, appliedAfter, err := lh2.ApplyLedgerDelta("seed-100k", "Post-restart duplicate", 100000.00)
	if err != nil {
		t.Fatalf("post-restart ApplyLedgerDelta: %v", err)
	}
	if appliedAfter || balAfter != 99149.50 {
		t.Fatalf("post-restart = (%.2f, %v), want (99149.50, false)", balAfter, appliedAfter)
	}
}

func TestLakehouse_CollectionsInsertBatchAndVectorSearch(t *testing.T) {
	lh, err := OpenLakehouse(t.TempDir(), true)
	if err != nil {
		t.Fatalf("OpenLakehouse: %v", err)
	}
	defer func() { _ = lh.Close() }()

	// Generate 10 minutes of ticks (600 ticks @ 1s) so we get >= 10 candles and >= 6 4-bar patterns.
	start := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ticks := generateSimulatedTicks("BTC-USD", 600, start, 84000.00, 7)

	candles, err := lh.IngestTickBatch(ticks)
	if err != nil {
		t.Fatalf("IngestTickBatch: %v", err)
	}
	if len(candles) < 10 {
		t.Fatalf("expected >=10 candles, got %d", len(candles))
	}

	vecCount, err := lh.BuildPatternVectorsBatch("BTC-USD", 4)
	if err != nil {
		t.Fatalf("BuildPatternVectorsBatch: %v", err)
	}
	if vecCount < 6 {
		t.Fatalf("expected >=6 pattern vectors, got %d", vecCount)
	}

	// Query via real TreeDB/collections SearchVectorsExact.
	matches, err := lh.FindSimilarPatterns("BTC-USD", []float32{0.001, -0.0005, 0.002, 0.0015}, 3)
	if err != nil {
		t.Fatalf("FindSimilarPatterns: %v", err)
	}
	if len(matches) != 3 {
		t.Fatalf("expected 3 pattern matches, got %d", len(matches))
	}
	if matches[0].Distance > matches[1].Distance || matches[1].Distance > matches[2].Distance {
		t.Fatalf("expected ascending distance order, got %+v", matches)
	}
}

func TestLakehouse_PublishIncrementalAndRemoteReplay(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	lh, err := OpenLakehouse(t.TempDir(), true)
	if err != nil {
		t.Fatalf("OpenLakehouse: %v", err)
	}
	defer func() { _ = lh.Close() }()

	backend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// Wave 1 ingest + initial PublishSnapshot.
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	wave1 := generateSimulatedTicks("BTC-USD", 200, t0, 84000.00, 101)
	if _, err := lh.IngestTickBatch(wave1); err != nil {
		t.Fatalf("IngestTickBatch wave1: %v", err)
	}
	m1, err := lh.PublishToObjstore(ctx, backend, "btc-stream", nil, objstore.PublishOptions{
		SnapshotID: "wave-1",
		BlockSize:  16 << 10,
	})
	if err != nil {
		t.Fatalf("PublishToObjstore wave1: %v", err)
	}
	if len(m1.RemoteSegments) == 0 {
		t.Fatalf("expected >=1 remote segment in wave-1 manifest")
	}

	// Wave 2 ingest + PublishIncrementalSnapshot.
	wave2 := generateSimulatedTicks("BTC-USD", 200, t0.Add(200*time.Second), 84500.00, 202)
	if _, err := lh.IngestTickBatch(wave2); err != nil {
		t.Fatalf("IngestTickBatch wave2: %v", err)
	}
	m2, err := lh.PublishToObjstore(ctx, backend, "btc-stream", m1, objstore.PublishOptions{
		SnapshotID: "wave-2",
		BlockSize:  16 << 10,
	})
	if err != nil {
		t.Fatalf("PublishToObjstore wave2: %v", err)
	}
	if m2.SnapshotID != "wave-2" {
		t.Fatalf("unexpected snapshot_id %q", m2.SnapshotID)
	}

	// Open published wave-2 snapshot in a clean index-only directory (zero local .log/.tca files)
	// and replay ALL 400 ticks over remote Range reads.
	remoteIdxDir := t.TempDir()
	handle, err := objstore.OpenRemoteSnapshot(ctx, remoteIdxDir, backend, "btc-stream", objstore.OpenOptions{
		PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot: %v", err)
	}
	defer func() { _ = handle.Close() }()
	assertNoLocalRemoteFiles(t, remoteIdxDir)

	var replayed []Tick
	n, err := ReplayRawTicksFromDB(handle.DB, "BTC-USD", 0, func(tk Tick) {
		replayed = append(replayed, tk)
	})
	if err != nil {
		t.Fatalf("ReplayRawTicksFromDB: %v", err)
	}
	if n != len(wave1)+len(wave2) {
		t.Fatalf("replayed %d ticks, want %d", n, len(wave1)+len(wave2))
	}
	if replayed[0].TimeNS != wave1[0].TimeNS || replayed[len(replayed)-1].TimeNS != wave2[len(wave2)-1].TimeNS {
		t.Fatalf("replayed tick timestamp boundaries mismatch")
	}
	if st := handle.Stats(); st.RangeCalls == 0 || st.BytesRead == 0 {
		t.Fatalf("expected non-zero remote range stats during replay, got %+v", st)
	}
}
