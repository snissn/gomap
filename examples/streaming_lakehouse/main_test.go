package main

import (
	"context"
	"fmt"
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

func TestLakehouse_IdempotentRerunPreTopKFilterAndStableCandleUpsert(t *testing.T) {
	baseDir := t.TempDir()
	lh, err := OpenLakehouse(baseDir, true)
	if err != nil {
		t.Fatalf("OpenLakehouse #1: %v", err)
	}

	// (c) Split ticks within the exact same minute across two IngestTickBatch calls
	// and verify candles_1m stores exactly 1 document matching ListCandles.
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	part1 := generateSimulatedTicks("BTC-USD", 20, t0, 84000.00, 11)
	part2 := generateSimulatedTicks("BTC-USD", 20, t0.Add(20*time.Second), 84050.00, 12)
	if _, err := lh.IngestTickBatch(part1); err != nil {
		_ = lh.Close()
		t.Fatalf("IngestTickBatch part1: %v", err)
	}
	if _, err := lh.IngestTickBatch(part2); err != nil {
		_ = lh.Close()
		t.Fatalf("IngestTickBatch part2: %v", err)
	}

	listCandles, err := lh.ListCandles("BTC-USD")
	if err != nil {
		_ = lh.Close()
		t.Fatalf("ListCandles: %v", err)
	}
	if len(listCandles) != 1 || listCandles[0].Ticks != 40 {
		_ = lh.Close()
		t.Fatalf("expected 1 merged candle with 40 ticks, got %+v", listCandles)
	}
	candleDocs, _, err := lh.candlesCol.ScanDocuments(10)
	if err != nil {
		_ = lh.Close()
		t.Fatalf("candlesCol.ScanDocuments: %v", err)
	}
	if len(candleDocs) != len(listCandles) {
		_ = lh.Close()
		t.Fatalf("candles_1m doc count=%d, want %d (no duplicate rows for split-minute ingest)", len(candleDocs), len(listCandles))
	}

	// Ingest 10 full minutes of BOTH BTC-USD and ETH-USD so we can test:
	// (a) re-running ingest + BuildPatternVectorsBatch against the same --db dir
	// (b) multi-product pre-TopK filtering in FindSimilarPatterns.
	btcTicks := generateSimulatedTicks("BTC-USD", 600, t0.Add(time.Minute), 84100.00, 21)
	ethTicks := generateSimulatedTicks("ETH-USD", 600, t0.Add(time.Minute), 3200.00, 22)
	if _, err := lh.IngestTickBatch(btcTicks); err != nil {
		_ = lh.Close()
		t.Fatalf("IngestTickBatch BTC: %v", err)
	}
	if _, err := lh.IngestTickBatch(ethTicks); err != nil {
		_ = lh.Close()
		t.Fatalf("IngestTickBatch ETH: %v", err)
	}
	nBTC1, err := lh.BuildPatternVectorsBatch("BTC-USD", 4)
	if err != nil || nBTC1 < 6 {
		_ = lh.Close()
		t.Fatalf("BuildPatternVectorsBatch BTC #1 = (%d, %v), want >=6", nBTC1, err)
	}
	nETH1, err := lh.BuildPatternVectorsBatch("ETH-USD", 4)
	if err != nil || nETH1 < 6 {
		_ = lh.Close()
		t.Fatalf("BuildPatternVectorsBatch ETH #1 = (%d, %v), want >=6", nETH1, err)
	}

	candlesBeforeRerun, err := lh.ListCandles("BTC-USD")
	if err != nil {
		_ = lh.Close()
		t.Fatalf("ListCandles before re-run: %v", err)
	}

	// Close and reopen the same --db directory, then re-run ingest + pattern rebuild.
	if err := lh.Close(); err != nil {
		t.Fatalf("Close #1: %v", err)
	}
	lh2, err := OpenLakehouse(baseDir, true)
	if err != nil {
		t.Fatalf("OpenLakehouse #2: %v", err)
	}
	defer func() { _ = lh2.Close() }()

	// Simulate a prior partial failure after streamBatch.Write() by removing
	// the hot-ledger entry and one candle collection doc, then re-ingesting
	// the already-archived btcTicks batch. Downstream stores must reconcile
	// without double-counting candle Ticks/Volume.
	if err := lh2.ledgerDB.Delete(hotKey("BTC-USD")); err != nil {
		t.Fatalf("Delete hotKey: %v", err)
	}
	firstBTCMinute := (btcTicks[0].TimeNS / int64(time.Minute)) * int64(time.Minute)
	firstCandleID := []byte(fmt.Sprintf("%s-%020d", "BTC-USD", firstBTCMinute))
	if err := lh2.candlesCol.Delete(firstCandleID); err != nil {
		t.Fatalf("Delete candle doc: %v", err)
	}

	if _, err := lh2.IngestTickBatch(btcTicks); err != nil {
		t.Fatalf("IngestTickBatch BTC re-run: %v", err)
	}
	if hotVal, err := lh2.ledgerDB.Get(hotKey("BTC-USD")); err != nil || len(hotVal) == 0 {
		t.Fatalf("expected hotKey(BTC-USD) reconciled on retry, got len=%d err=%v", len(hotVal), err)
	}
	latestBeforeOlderRetry, err := lh2.GetLatestTick("BTC-USD")
	if err != nil {
		t.Fatalf("GetLatestTick before older retry: %v", err)
	}
	// Re-ingesting an older batch (part1) after newer btcTicks must preserve the newer hot tick.
	if _, err := lh2.IngestTickBatch(part1); err != nil {
		t.Fatalf("IngestTickBatch older batch retry: %v", err)
	}
	latestAfterOlderRetry, err := lh2.GetLatestTick("BTC-USD")
	if err != nil {
		t.Fatalf("GetLatestTick after older retry: %v", err)
	}
	if latestAfterOlderRetry.TimeNS != latestBeforeOlderRetry.TimeNS {
		t.Fatalf("older batch retry regressed GetLatestTick: got %d, want %d", latestAfterOlderRetry.TimeNS, latestBeforeOlderRetry.TimeNS)
	}
	if doc, err := lh2.candlesCol.Get(firstCandleID); err != nil || len(doc) == 0 {
		t.Fatalf("expected candles_1m doc %q reconciled on retry, got len=%d err=%v", string(firstCandleID), len(doc), err)
	}
	candlesAfterRerun, err := lh2.ListCandles("BTC-USD")
	if err != nil {
		t.Fatalf("ListCandles after re-run: %v", err)
	}
	if len(candlesAfterRerun) != len(candlesBeforeRerun) {
		t.Fatalf("candle count after re-run=%d, want %d", len(candlesAfterRerun), len(candlesBeforeRerun))
	}
	for i := range candlesBeforeRerun {
		if candlesAfterRerun[i].Ticks != candlesBeforeRerun[i].Ticks || candlesAfterRerun[i].Volume != candlesBeforeRerun[i].Volume {
			t.Fatalf("candle[%d] drifted on duplicate re-ingest: got %+v, want %+v", i, candlesAfterRerun[i], candlesBeforeRerun[i])
		}
	}
	nBTC2, err := lh2.BuildPatternVectorsBatch("BTC-USD", 4)
	if err != nil || nBTC2 != nBTC1 {
		t.Fatalf("BuildPatternVectorsBatch BTC re-run = (%d, %v), want (%d, nil)", nBTC2, err, nBTC1)
	}

	// (b) Query with a vector matching an ETH-USD pattern, but filter for BTC-USD:
	// pre-TopK filtering must still return full topK=3 BTC-USD matches.
	query := []float32{0.001, -0.001, 0.002, -0.0005}
	btcMatches, err := lh2.FindSimilarPatterns("BTC-USD", query, 3)
	if err != nil {
		t.Fatalf("FindSimilarPatterns BTC-USD: %v", err)
	}
	if len(btcMatches) != 3 {
		t.Fatalf("expected full topK=3 BTC-USD matches with pre-TopK filter, got %d (%+v)", len(btcMatches), btcMatches)
	}
	for _, m := range btcMatches {
		if m.ProductID != "BTC-USD" {
			t.Fatalf("expected only BTC-USD matches, got %+v", m)
		}
	}
	ethMatches, err := lh2.FindSimilarPatterns("ETH-USD", query, 3)
	if err != nil {
		t.Fatalf("FindSimilarPatterns ETH-USD: %v", err)
	}
	if len(ethMatches) != 3 {
		t.Fatalf("expected full topK=3 ETH-USD matches with pre-TopK filter, got %d (%+v)", len(ethMatches), ethMatches)
	}
	for _, m := range ethMatches {
		if m.ProductID != "ETH-USD" {
			t.Fatalf("expected only ETH-USD matches, got %+v", m)
		}
	}

	// (d) Out-of-order / late ticks in the same minute must preserve chronological Open/Close.
	lateMinute := t0.Add(20 * time.Minute)
	laterTick := Tick{ProductID: "SOL-USD", Price: 155.0, Size: 2.0, TimeNS: lateMinute.Add(50 * time.Second).UnixNano()}
	earlierTick := Tick{ProductID: "SOL-USD", Price: 145.0, Size: 3.0, TimeNS: lateMinute.Add(10 * time.Second).UnixNano()}
	middleTick := Tick{ProductID: "SOL-USD", Price: 160.0, Size: 1.0, TimeNS: lateMinute.Add(30 * time.Second).UnixNano()}
	if _, err := lh2.IngestTickBatch([]Tick{laterTick}); err != nil {
		t.Fatalf("IngestTickBatch laterTick: %v", err)
	}
	if _, err := lh2.IngestTickBatch([]Tick{earlierTick, middleTick}); err != nil {
		t.Fatalf("IngestTickBatch earlier+middle ticks: %v", err)
	}
	solCandles, err := lh2.ListCandles("SOL-USD")
	if err != nil {
		t.Fatalf("ListCandles SOL-USD: %v", err)
	}
	if len(solCandles) != 1 {
		t.Fatalf("expected 1 SOL-USD candle, got %d", len(solCandles))
	}
	sc := solCandles[0]
	if sc.Open != 145.0 || sc.Close != 155.0 || sc.High != 160.0 || sc.Low != 145.0 || sc.Ticks != 3 || sc.Volume != 6.0 {
		t.Fatalf("out-of-order candle OHLCV mismatch: got %+v, want Open=145 Close=155 High=160 Low=145 Ticks=3 Volume=6", sc)
	}

	// (e) Flat (zero-magnitude) return windows must not cause FindSimilarPatterns to error.
	flatTicks := make([]Tick, 6)
	for i := 0; i < 6; i++ {
		flatTicks[i] = Tick{
			ProductID: "FLAT-USD",
			Price:     100.0,
			Size:      1.0,
			TimeNS:    t0.Add(time.Duration(30+i) * time.Minute).UnixNano(),
		}
	}
	if _, err := lh2.IngestTickBatch(flatTicks); err != nil {
		t.Fatalf("IngestTickBatch flatTicks: %v", err)
	}
	if _, err := lh2.BuildPatternVectorsBatch("FLAT-USD", 4); err != nil {
		t.Fatalf("BuildPatternVectorsBatch FLAT-USD: %v", err)
	}
	if _, err := lh2.FindSimilarPatterns("FLAT-USD", query, 3); err != nil {
		t.Fatalf("FindSimilarPatterns FLAT-USD with zero-magnitude vectors must not fail: %v", err)
	}
}

func TestLakehouse_OpenHybridIngestQueryAndDeltaPublish(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	backend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const prefix = "btc-hybrid"

	// 1. Seed cold wave-1 (6 minutes = 360 ticks) and publish initial cold snapshot.
	seedLH, err := OpenLakehouse(t.TempDir(), true)
	if err != nil {
		t.Fatalf("OpenLakehouse seed: %v", err)
	}
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	coldTicks := generateSimulatedTicks("BTC-USD", 360, t0, 84000.00, 101)
	if _, err := seedLH.IngestTickBatch(coldTicks); err != nil {
		_ = seedLH.Close()
		t.Fatalf("IngestTickBatch coldTicks: %v", err)
	}
	coldManifest, err := seedLH.PublishToObjstore(ctx, backend, prefix, nil, objstore.PublishOptions{
		SnapshotID: "cold-wave-1",
		BlockSize:  16 << 10,
	})
	if err != nil {
		_ = seedLH.Close()
		t.Fatalf("PublishToObjstore cold-wave-1: %v", err)
	}
	if err := seedLH.Close(); err != nil {
		t.Fatalf("Close seedLH: %v", err)
	}
	if len(coldManifest.RemoteSegments) == 0 {
		t.Fatal("expected >=1 remote segment in cold-wave-1")
	}

	// 2. Open cold snapshot in hybrid mode (--open-hybrid) into a fresh baseDir.
	hybridBase := t.TempDir()
	hybridLH, err := OpenHybridLakehouse(ctx, hybridBase, true, backend, prefix, objstore.OpenOptions{
		PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatalf("OpenHybridLakehouse: %v", err)
	}
	defer func() {
		if hybridLH != nil {
			_ = hybridLH.Close()
		}
	}()

	// Before any hot writes, streamDir must contain 0 local .log/.tca files and
	// cold candles must stream from object storage.
	assertNoLocalRemoteFiles(t, hybridLH.streamDir)
	coldCandles, err := hybridLH.ListCandles("BTC-USD")
	if err != nil {
		t.Fatalf("hybrid ListCandles (cold only): %v", err)
	}
	if len(coldCandles) != 6 {
		t.Fatalf("expected 6 cold candles, got %d", len(coldCandles))
	}
	if st := hybridLH.hybridHandle.Stats(); st.RangeCalls == 0 || st.BytesRead == 0 {
		t.Fatalf("expected non-zero remote range stats reading cold candles, got %+v", st)
	}

	// 3. Ingest live hot tick micro-batch (6 more minutes = 360 ticks) locally.
	hotTicks := generateSimulatedTicks("BTC-USD", 360, t0.Add(6*time.Minute), coldCandles[len(coldCandles)-1].Close, 202)
	if _, err := hybridLH.IngestTickBatch(hotTicks); err != nil {
		t.Fatalf("hybrid IngestTickBatch hotTicks: %v", err)
	}

	// Query seamlessly across cold+hot candles and cosine patterns.
	allCandles, err := hybridLH.ListCandles("BTC-USD")
	if err != nil {
		t.Fatalf("hybrid ListCandles (cold+hot): %v", err)
	}
	if len(allCandles) != 12 {
		t.Fatalf("expected 12 combined cold+hot candles, got %d", len(allCandles))
	}
	vecCount, err := hybridLH.BuildPatternVectorsBatch("BTC-USD", 4)
	if err != nil {
		t.Fatalf("hybrid BuildPatternVectorsBatch: %v", err)
	}
	if vecCount != 8 {
		t.Fatalf("expected 8 cold+hot 4-bar pattern vectors (12-4), got %d", vecCount)
	}
	matches, err := hybridLH.FindSimilarPatterns("BTC-USD", []float32{0.001, -0.0005, 0.002, 0.0015}, 3)
	if err != nil {
		t.Fatalf("hybrid FindSimilarPatterns: %v", err)
	}
	if len(matches) != 3 {
		t.Fatalf("expected 3 cosine pattern matches across cold+hot windows, got %d", len(matches))
	}

	// 4. Publish incremental delta snapshot from the hybrid lakehouse.
	deltaManifest, err := hybridLH.PublishToObjstore(ctx, backend, prefix, hybridLH.hybridHandle.Manifest, objstore.PublishOptions{
		SnapshotID: "hybrid-delta-2",
		BlockSize:  16 << 10,
	})
	if err != nil {
		t.Fatalf("hybrid PublishToObjstore delta: %v", err)
	}
	if len(deltaManifest.RemoteSegments) <= len(coldManifest.RemoteSegments) {
		t.Fatalf("expected delta snapshot to include cold (%d) + new hot segments, got %d",
			len(coldManifest.RemoteSegments), len(deltaManifest.RemoteSegments))
	}
	if err := hybridLH.Close(); err != nil {
		t.Fatalf("Close hybridLH: %v", err)
	}
	hybridLH = nil

	// 5. Verify a downstream zero-local-log OpenRemoteSnapshot replays ALL 720
	// cold + hot ticks seamlessly from the published incremental delta snapshot.
	remoteIdxDir := t.TempDir()
	roHandle, err := objstore.OpenRemoteSnapshot(ctx, remoteIdxDir, backend, prefix, objstore.OpenOptions{
		PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot hybrid-delta-2: %v", err)
	}
	defer func() { _ = roHandle.Close() }()
	assertNoLocalRemoteFiles(t, remoteIdxDir)

	var replayed []Tick
	n, err := ReplayRawTicksFromDB(roHandle.DB, "BTC-USD", 0, func(tk Tick) {
		replayed = append(replayed, tk)
	})
	if err != nil {
		t.Fatalf("ReplayRawTicksFromDB delta: %v", err)
	}
	if n != len(coldTicks)+len(hotTicks) {
		t.Fatalf("replayed %d ticks from hybrid delta snapshot, want %d", n, len(coldTicks)+len(hotTicks))
	}
	if replayed[0].TimeNS != coldTicks[0].TimeNS || replayed[len(replayed)-1].TimeNS != hotTicks[len(hotTicks)-1].TimeNS {
		t.Fatalf("replayed tick boundaries mismatch: got [%d..%d], want [%d..%d]",
			replayed[0].TimeNS, replayed[len(replayed)-1].TimeNS, coldTicks[0].TimeNS, hotTicks[len(hotTicks)-1].TimeNS)
	}

	// 6. Second consecutive --open-hybrid run against the SAME hybridBase dir and
	// prefix (with empty ManifestKey, after Run 1 advanced manifest.json to
	// hybrid-delta-2) MUST resume cleanly via the pinned base manifest!
	hybridLH2, err := OpenHybridLakehouse(ctx, hybridBase, true, backend, prefix, objstore.OpenOptions{
		PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatalf("OpenHybridLakehouse resume #2: %v", err)
	}
	defer func() {
		if hybridLH2 != nil {
			_ = hybridLH2.Close()
		}
	}()

	// Ingest wave 3 (6 more minutes = 360 ticks) locally on top of cold + wave 2.
	wave3Ticks := generateSimulatedTicks("BTC-USD", 360, t0.Add(12*time.Minute), allCandles[len(allCandles)-1].Close, 303)
	if _, err := hybridLH2.IngestTickBatch(wave3Ticks); err != nil {
		t.Fatalf("hybrid #2 IngestTickBatch wave3: %v", err)
	}
	allCandles3, err := hybridLH2.ListCandles("BTC-USD")
	if err != nil {
		t.Fatalf("hybrid #2 ListCandles: %v", err)
	}
	if len(allCandles3) != 18 {
		t.Fatalf("expected 18 combined candles across cold+wave2+wave3, got %d", len(allCandles3))
	}
	// Publish second incremental delta using deltaManifest (descendant of cold-wave-1)
	// as prevManifest to verify both carried cold identity validation and O(delta) reuse.
	deltaManifest3, err := hybridLH2.PublishToObjstore(ctx, backend, prefix, deltaManifest, objstore.PublishOptions{
		SnapshotID: "hybrid-delta-3",
		BlockSize:  16 << 10,
	})
	if err != nil {
		t.Fatalf("hybrid #2 PublishToObjstore delta-3: %v", err)
	}
	if deltaManifest3.SnapshotID != "hybrid-delta-3" {
		t.Fatalf("unexpected delta-3 snapshot_id %q", deltaManifest3.SnapshotID)
	}
	if err := hybridLH2.Close(); err != nil {
		t.Fatalf("Close hybridLH2: %v", err)
	}
	hybridLH2 = nil

	// Explicit mismatched ManifestKey or mismatched prefix MUST still fail closed.
	if _, err := OpenHybridLakehouse(ctx, hybridBase, true, backend, prefix, objstore.OpenOptions{
		ManifestKey: "snapshots/hybrid-delta-3/manifest.json",
	}); err == nil {
		t.Fatal("expected OpenHybridLakehouse with mismatched explicit ManifestKey to fail closed")
	}
	if _, err := OpenHybridLakehouse(ctx, hybridBase, true, backend, "other-prefix", objstore.OpenOptions{}); err == nil {
		t.Fatal("expected OpenHybridLakehouse with mismatched prefix to fail closed")
	}

	// Verify downstream OpenRemoteSnapshot on hybrid-delta-3 replays ALL 1080 ticks.
	remoteIdxDir3 := t.TempDir()
	roHandle3, err := objstore.OpenRemoteSnapshot(ctx, remoteIdxDir3, backend, prefix, objstore.OpenOptions{
		PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot hybrid-delta-3: %v", err)
	}
	defer func() { _ = roHandle3.Close() }()
	assertNoLocalRemoteFiles(t, remoteIdxDir3)

	n3, err := ReplayRawTicksFromDB(roHandle3.DB, "BTC-USD", 0, nil)
	if err != nil {
		t.Fatalf("ReplayRawTicksFromDB delta-3: %v", err)
	}
	if n3 != len(coldTicks)+len(hotTicks)+len(wave3Ticks) {
		t.Fatalf("replayed %d ticks from hybrid-delta-3, want %d", n3, len(coldTicks)+len(hotTicks)+len(wave3Ticks))
	}
}
