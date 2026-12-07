package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/objstore"
)

// Tick represents a single market price update (live or simulated).
type Tick struct {
	ProductID string  `json:"product_id"`
	Price     float64 `json:"price"`
	Size      float64 `json:"size"`
	TimeNS    int64   `json:"time_ns"`
}

// Candle represents a 1-minute OHLCV bar.
type Candle struct {
	ProductID   string  `json:"product_id"`
	MinuteStart int64   `json:"minute_start"`
	Open        float64 `json:"open"`
	High        float64 `json:"high"`
	Low         float64 `json:"low"`
	Close       float64 `json:"close"`
	Volume      float64 `json:"volume"`
	Ticks       int64   `json:"ticks"`
	OpenTimeNS  int64   `json:"open_time_ns,omitempty"`
	CloseTimeNS int64   `json:"close_time_ns,omitempty"`
}

// LedgerEntry records an idempotent balance change.
type LedgerEntry struct {
	ID       string  `json:"id"`
	Reason   string  `json:"reason"`
	DeltaUSD float64 `json:"delta_usd"`
	TimeNS   int64   `json:"time_ns"`
}

// PatternDoc stores a normalized return vector for similarity search.
type PatternDoc struct {
	ProductID   string    `json:"product_id"`
	MinuteStart int64     `json:"minute_start"`
	Returns     []float32 `json:"returns"`
}

// PatternMatch is one nearest-neighbor price-pattern match.
type PatternMatch struct {
	ProductID   string
	MinuteStart int64
	Distance    float32
	Similarity  float32
}

// TicksColumnStoreConfig returns the TreeDB ColumnStoreConfig for raw ticks.
func TicksColumnStoreConfig() *collections.ColumnStoreConfig {
	return &collections.ColumnStoreConfig{
		Enabled: true,
		Columns: []collections.ColumnStoreColumn{
			{Name: "product_id", Path: "product_id", ValueType: collections.ColumnStoreValueString, Dictionary: true},
			{Name: "time_ns", Path: "time_ns", ValueType: collections.ColumnStoreValueInt64},
			{Name: "price", Path: "price", ValueType: collections.ColumnStoreValueDouble},
			{Name: "size", Path: "size", ValueType: collections.ColumnStoreValueDouble},
		},
		SortKey: []collections.ColumnSortKey{
			{Column: "product_id"},
			{Column: "time_ns"},
		},
	}
}

// CandlesColumnStoreConfig returns the TreeDB ColumnStoreConfig for 1-minute candles.
func CandlesColumnStoreConfig() *collections.ColumnStoreConfig {
	return &collections.ColumnStoreConfig{
		Enabled: true,
		Columns: []collections.ColumnStoreColumn{
			{Name: "product_id", Path: "product_id", ValueType: collections.ColumnStoreValueString, Dictionary: true},
			{Name: "minute_start", Path: "minute_start", ValueType: collections.ColumnStoreValueInt64},
			{Name: "open", Path: "open", ValueType: collections.ColumnStoreValueDouble},
			{Name: "high", Path: "high", ValueType: collections.ColumnStoreValueDouble},
			{Name: "low", Path: "low", ValueType: collections.ColumnStoreValueDouble},
			{Name: "close", Path: "close", ValueType: collections.ColumnStoreValueDouble},
			{Name: "volume", Path: "volume", ValueType: collections.ColumnStoreValueDouble},
			{Name: "ticks", Path: "ticks", ValueType: collections.ColumnStoreValueInt64},
		},
		SortKey: []collections.ColumnSortKey{
			{Column: "product_id"},
			{Column: "minute_start"},
		},
	}
}

// PatternsColumnStoreConfig returns the TreeDB ColumnStoreConfig for return-vector patterns.
func PatternsColumnStoreConfig(dims int) *collections.ColumnStoreConfig {
	return &collections.ColumnStoreConfig{
		Enabled: true,
		Columns: []collections.ColumnStoreColumn{
			{Name: "product_id", Path: "product_id", ValueType: collections.ColumnStoreValueString, Dictionary: true},
			{Name: "minute_start", Path: "minute_start", ValueType: collections.ColumnStoreValueInt64},
			{
				Name:       "returns",
				Path:       "returns",
				ValueType:  collections.ColumnStoreValueFloat32Vector,
				VectorDims: dims,
			},
		},
		SortKey: []collections.ColumnSortKey{
			{Column: "product_id"},
			{Column: "minute_start"},
		},
	}
}

// Lakehouse demonstrates a single-binary streaming lakehouse built on TreeDB:
//
//  1. ledgerDB (ProfileCommandWALDurable): strict ACID WAL + WriteSync for
//     idempotent balance updates and hot latest-tick state.
//  2. ingestDB (ProfileNoWALFast / ProfileCommandWALRelaxed +
//     IndexOuterLeavesInValueLog + ValueLog.PointerThreshold=64): micro-batched
//     stream archive sealed via Checkpoint() and published incrementally via
//     TreeDB/objstore for zero-local-log replay.
//  3. analyticsDB (TreeDB/collections ColumnStoreConfig): typed columnar
//     collections ("ticks", "candles_1m", "patterns") populated via InsertBatch
//     and queried via SearchVectorsExact.
type Lakehouse struct {
	baseDir        string
	streamDir      string
	ledgerMu       sync.Mutex
	ledgerDB       *treedb.DB
	ingestDB       *treedb.DB
	hybridHandle   *objstore.RemoteHandle
	analyticsDB    *db.DB
	analyticsClose func() error
	colMgr         *collections.CollectionManager
	ticksCol       *collections.Collection
	candlesCol     *collections.Collection
	patternsCol    *collections.Collection
}

// OpenLakehouse initializes all three TreeDB stores under baseDir.
func OpenLakehouse(baseDir string, fastIngest bool) (*Lakehouse, error) {
	streamDir := filepath.Join(baseDir, "stream")
	profile := treedb.ProfileCommandWALRelaxed
	if fastIngest {
		profile = treedb.ProfileNoWALFast
	}
	ingestOpts := treedb.OptionsFor(profile, streamDir)
	ingestOpts.IndexOuterLeavesInValueLog = true
	ingestOpts.ValueLog.PointerThreshold = 64

	ingestDB, err := treedb.Open(ingestOpts)
	if err != nil {
		return nil, fmt.Errorf("open ingest db: %w", err)
	}
	lh, err := initLakehouseStores(baseDir, streamDir, ingestDB, nil)
	if err != nil {
		_ = ingestDB.Close()
		return nil, err
	}
	return lh, nil
}

const hybridBasePinFileName = ".hybrid_base_manifest.json"

type hybridBasePin struct {
	Prefix      string `json:"prefix"`
	SnapshotID  string `json:"snapshot_id"`
	ManifestKey string `json:"manifest_key"`
}

func readHybridBasePin(baseDir string) (hybridBasePin, bool, error) {
	raw, err := os.ReadFile(filepath.Join(baseDir, hybridBasePinFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return hybridBasePin{}, false, nil
		}
		return hybridBasePin{}, false, err
	}
	var pin hybridBasePin
	if err := json.Unmarshal(raw, &pin); err != nil {
		return hybridBasePin{}, false, fmt.Errorf("decode hybrid base pin: %w", err)
	}
	return pin, true, nil
}

func writeHybridBasePin(baseDir string, pin hybridBasePin) error {
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(pin, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(baseDir, ".hybrid-base-pin-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(baseDir, hybridBasePinFileName)); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// OpenHybridLakehouse mounts a cold remote lakehouse snapshot read-only via
// objstore.OpenHybridSnapshot into baseDir/stream while directing live hot tick
// micro-batches, local ledger updates, and analytics collections to local
// storage under baseDir. On first open, the immutable versioned base manifest
// key (snapshots/<snapshot_id>/manifest.json) is pinned under baseDir so
// subsequent --open-hybrid runs against the same baseDir and prefix resume
// cleanly even after incremental delta publishes advance the moving
// manifest.json pointer; explicit openOpts.ManifestKey overrides or mismatched
// prefixes still fail closed.
func OpenHybridLakehouse(ctx context.Context, baseDir string, fastIngest bool, backend objstore.Backend, prefix string, openOpts objstore.OpenOptions) (*Lakehouse, error) {
	if backend == nil {
		return nil, errors.New("open hybrid lakehouse: backend is nil")
	}
	cleanPrefix := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	pin, hasPin, err := readHybridBasePin(baseDir)
	if err != nil {
		return nil, err
	}
	if hasPin {
		if pin.Prefix != cleanPrefix {
			return nil, fmt.Errorf("open hybrid lakehouse: baseDir %q is pinned to prefix %q (cannot reopen with prefix %q)", baseDir, pin.Prefix, cleanPrefix)
		}
		if strings.TrimSpace(openOpts.ManifestKey) == "" && strings.TrimSpace(pin.ManifestKey) != "" {
			openOpts.ManifestKey = pin.ManifestKey
		}
	}

	streamDir := filepath.Join(baseDir, "stream")
	profile := treedb.ProfileCommandWALRelaxed
	if fastIngest {
		profile = treedb.ProfileNoWALFast
	}
	ingestOpts := treedb.OptionsFor(profile, streamDir)
	ingestOpts.IndexOuterLeavesInValueLog = true
	ingestOpts.ValueLog.PointerThreshold = 64
	if openOpts.DBOptions == nil {
		openOpts.DBOptions = &ingestOpts
	}

	handle, err := objstore.OpenHybridSnapshot(ctx, streamDir, backend, prefix, openOpts)
	if err != nil {
		return nil, fmt.Errorf("open hybrid stream snapshot: %w", err)
	}
	if !hasPin && handle.Manifest != nil && strings.TrimSpace(handle.Manifest.SnapshotID) != "" {
		pinnedKey := fmt.Sprintf("snapshots/%s/%s", handle.Manifest.SnapshotID, objstore.DefaultManifestFileName)
		if err := writeHybridBasePin(baseDir, hybridBasePin{
			Prefix:      cleanPrefix,
			SnapshotID:  handle.Manifest.SnapshotID,
			ManifestKey: pinnedKey,
		}); err != nil {
			_ = handle.Close()
			return nil, fmt.Errorf("persist hybrid base manifest pin: %w", err)
		}
	}
	lh, err := initLakehouseStores(baseDir, handle.LocalDir, handle.DB, handle)
	if err != nil {
		_ = handle.Close()
		return nil, err
	}
	return lh, nil
}

func initLakehouseStores(baseDir, streamDir string, ingestDB *treedb.DB, hybridHandle *objstore.RemoteHandle) (*Lakehouse, error) {
	// 1. Strict durable DB for ACID ledger + hot state.
	ledgerOpts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, filepath.Join(baseDir, "ledger"))
	ledgerDB, err := treedb.Open(ledgerOpts)
	if err != nil {
		return nil, fmt.Errorf("open ledger db: %w", err)
	}

	// 2. TreeDB/collections typed storage backend for ticks, candles_1m, and float32 pattern vectors.
	analyticsOpts := treedb.OptionsFor(treedb.ProfileDurable, filepath.Join(baseDir, "analytics"))
	analyticsDB, analyticsClose, err := treedb.OpenBackend(analyticsOpts)
	if err != nil {
		_ = ledgerDB.Close()
		return nil, fmt.Errorf("open analytics backend: %w", err)
	}

	colMgr := collections.NewCollectionManager(analyticsDB)
	ensureCol := func(name string, cfg *collections.ColumnStoreConfig) (*collections.Collection, error) {
		col, err := colMgr.OpenCollection(name)
		if err == nil {
			return col, nil
		}
		if !errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, err
		}
		if _, err := colMgr.CreateCollection(&collections.CollectionMeta{
			Name: name,
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
				ColumnStore:    cfg,
			},
		}); err != nil {
			return nil, err
		}
		return colMgr.OpenCollection(name)
	}

	ticksCol, err := ensureCol("ticks", TicksColumnStoreConfig())
	if err != nil {
		_ = colMgr.Close()
		_ = analyticsClose()
		_ = ledgerDB.Close()
		return nil, fmt.Errorf("init ticks collection: %w", err)
	}
	candlesCol, err := ensureCol("candles_1m", CandlesColumnStoreConfig())
	if err != nil {
		_ = colMgr.Close()
		_ = analyticsClose()
		_ = ledgerDB.Close()
		return nil, fmt.Errorf("init candles_1m collection: %w", err)
	}
	patternsCol, err := ensureCol("patterns", PatternsColumnStoreConfig(4))
	if err != nil {
		_ = colMgr.Close()
		_ = analyticsClose()
		_ = ledgerDB.Close()
		return nil, fmt.Errorf("init patterns collection: %w", err)
	}

	return &Lakehouse{
		baseDir:        baseDir,
		streamDir:      streamDir,
		ledgerDB:       ledgerDB,
		ingestDB:       ingestDB,
		hybridHandle:   hybridHandle,
		analyticsDB:    analyticsDB,
		analyticsClose: analyticsClose,
		colMgr:         colMgr,
		ticksCol:       ticksCol,
		candlesCol:     candlesCol,
		patternsCol:    patternsCol,
	}, nil
}

// Close checkpoints ingestDB and closes all stores cleanly.
func (l *Lakehouse) Close() error {
	if l == nil {
		return nil
	}
	var errs error
	if l.hybridHandle != nil {
		if l.ingestDB != nil {
			errs = errors.Join(errs, l.ingestDB.Checkpoint())
			l.ingestDB = nil
		}
		errs = errors.Join(errs, l.hybridHandle.Close())
		l.hybridHandle = nil
	} else if l.ingestDB != nil {
		errs = errors.Join(errs, l.ingestDB.Checkpoint(), l.ingestDB.Close())
		l.ingestDB = nil
	}
	if l.colMgr != nil {
		errs = errors.Join(errs, l.colMgr.Close())
		l.colMgr = nil
	}
	if l.analyticsClose != nil {
		errs = errors.Join(errs, l.analyticsClose())
		l.analyticsClose = nil
	}
	if l.ledgerDB != nil {
		errs = errors.Join(errs, l.ledgerDB.Close())
		l.ledgerDB = nil
	}
	return errs
}

func hotKey(product string) []byte { return []byte("hot/latest/" + product) }
func rawKey(product string, timeNS int64) []byte {
	return []byte(fmt.Sprintf("raw/%s/%020d", product, timeNS))
}
func candleKey(product string, minuteNS int64) []byte {
	return []byte(fmt.Sprintf("candle/1m/%s/%020d", product, minuteNS))
}
func patternKey(product string, minuteNS int64) []byte {
	return []byte(fmt.Sprintf("pattern/%s/%020d", product, minuteNS))
}
func ledgerEntryKey(id string) []byte    { return []byte("ledger/entry/" + id) }
func ledgerBalanceKey(ccy string) []byte { return []byte("ledger/balance/" + ccy) }

// IngestTickBatch folds 1-minute OHLCV candles in memory, writes raw ticks and
// candles in a pre-sized ingestDB batch, updates hot state in ledgerDB, and
// bulk-inserts into TreeDB/collections ColumnStore via InsertBatch.
func (l *Lakehouse) IngestTickBatch(ticks []Tick) ([]Candle, error) {
	if len(ticks) == 0 {
		return nil, nil
	}

	type candleBucketKey struct {
		product     string
		minuteStart int64
	}
	candlesByBucket := make(map[candleBucketKey]Candle)
	latestByProduct := make(map[string]Tick)

	streamBatch := l.ingestDB.NewBatchWithSize(len(ticks) * 2)
	defer func() { _ = streamBatch.Close() }()

	tickIDs := make([][]byte, 0, len(ticks))
	tickDocs := make([][]byte, 0, len(ticks))
	seenRawKeys := make(map[string]struct{}, len(ticks))

	for _, t := range ticks {
		rk := rawKey(t.ProductID, t.TimeNS)
		rkStr := string(rk)
		if _, dup := seenRawKeys[rkStr]; dup {
			continue
		}
		seenRawKeys[rkStr] = struct{}{}
		existingRaw, err := l.ingestDB.Get(rk)
		if err != nil {
			return nil, fmt.Errorf("check raw tick %s: %w", rkStr, err)
		}
		alreadyArchived := len(existingRaw) > 0

		var tickBytes []byte
		if alreadyArchived {
			// Reconcile retries from the authoritative archived tick bytes so a
			// conflicting retry payload cannot diverge from the raw stream.
			var archived Tick
			if err := json.Unmarshal(existingRaw, &archived); err != nil {
				return nil, fmt.Errorf("decode archived tick %s: %w", rkStr, err)
			}
			t = archived
			tickBytes = existingRaw
		} else {
			tickBytes, err = json.Marshal(t)
			if err != nil {
				return nil, err
			}
			if err := streamBatch.Set(rk, tickBytes); err != nil {
				return nil, err
			}
		}
		tickIDs = append(tickIDs, []byte(fmt.Sprintf("%s-%020d", t.ProductID, t.TimeNS)))
		tickDocs = append(tickDocs, tickBytes)
		if prev, ok := latestByProduct[t.ProductID]; !ok || t.TimeNS >= prev.TimeNS {
			latestByProduct[t.ProductID] = t
		}

		minuteStart := (t.TimeNS / int64(time.Minute)) * int64(time.Minute)
		bk := candleBucketKey{product: t.ProductID, minuteStart: minuteStart}
		c, ok := candlesByBucket[bk]
		if !ok {
			existing, err := l.ingestDB.Get(candleKey(t.ProductID, minuteStart))
			if err != nil {
				return nil, fmt.Errorf("read candle %s/%d: %w", t.ProductID, minuteStart, err)
			}
			if len(existing) > 0 {
				if err := json.Unmarshal(existing, &c); err != nil {
					return nil, err
				}
				ok = true
			}
		}
		if !ok {
			c = Candle{
				ProductID:   t.ProductID,
				MinuteStart: minuteStart,
				Open:        t.Price,
				High:        t.Price,
				Low:         t.Price,
				Close:       t.Price,
				Volume:      t.Size,
				Ticks:       1,
				OpenTimeNS:  t.TimeNS,
				CloseTimeNS: t.TimeNS,
			}
		} else if !alreadyArchived {
			if c.OpenTimeNS == 0 || t.TimeNS < c.OpenTimeNS {
				c.Open = t.Price
				c.OpenTimeNS = t.TimeNS
			}
			if c.CloseTimeNS == 0 || t.TimeNS >= c.CloseTimeNS {
				c.Close = t.Price
				c.CloseTimeNS = t.TimeNS
			}
			if t.Price > c.High {
				c.High = t.Price
			}
			if t.Price < c.Low {
				c.Low = t.Price
			}
			c.Volume += t.Size
			c.Ticks++
		}
		candlesByBucket[bk] = c
	}

	if len(tickIDs) == 0 {
		return nil, nil
	}

	updatedCandles := make([]Candle, 0, len(candlesByBucket))
	candleIDs := make([][]byte, 0, len(candlesByBucket))
	candleDocs := make([][]byte, 0, len(candlesByBucket))
	for _, c := range candlesByBucket {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		if err := streamBatch.Set(candleKey(c.ProductID, c.MinuteStart), b); err != nil {
			return nil, err
		}
		updatedCandles = append(updatedCandles, c)
		candleIDs = append(candleIDs, []byte(fmt.Sprintf("%s-%020d", c.ProductID, c.MinuteStart)))
		candleDocs = append(candleDocs, b)
	}

	if err := streamBatch.Write(); err != nil {
		return nil, fmt.Errorf("write stream batch: %w", err)
	}

	hotBatch := l.ledgerDB.NewBatchWithSize(len(latestByProduct))
	defer func() { _ = hotBatch.Close() }()
	hotUpdates := 0
	for product, t := range latestByProduct {
		existingRaw, err := l.ledgerDB.Get(hotKey(product))
		if err != nil {
			return nil, fmt.Errorf("read hot tick %s: %w", product, err)
		}
		if len(existingRaw) > 0 {
			var existing Tick
			if err := json.Unmarshal(existingRaw, &existing); err != nil {
				return nil, fmt.Errorf("decode hot tick %s: %w", product, err)
			}
			if existing.TimeNS > t.TimeNS {
				continue
			}
		}
		b, err := json.Marshal(t)
		if err != nil {
			return nil, err
		}
		if err := hotBatch.Set(hotKey(product), b); err != nil {
			return nil, err
		}
		hotUpdates++
	}
	if hotUpdates > 0 {
		if err := hotBatch.Write(); err != nil {
			return nil, fmt.Errorf("write hot batch: %w", err)
		}
	}

	if err := upsertCollectionDocs(l.ticksCol, tickIDs, tickDocs); err != nil {
		return nil, fmt.Errorf("ticks upsert: %w", err)
	}
	if err := upsertCollectionDocs(l.candlesCol, candleIDs, candleDocs); err != nil {
		return nil, fmt.Errorf("candles_1m upsert: %w", err)
	}

	return updatedCandles, nil
}

// upsertCollectionDocs updates existing documents in place via Replace and
// bulk-inserts any unseen document IDs via InsertBatch so repeated runs and
// incremental candle/pattern refreshes are idempotent.
func upsertCollectionDocs(col *collections.Collection, ids, docs [][]byte) error {
	if len(ids) == 0 {
		return nil
	}
	var newIDs, newDocs [][]byte
	for i := range ids {
		matched, err := col.Replace(ids[i], docs[i])
		if err != nil {
			return err
		}
		if !matched {
			newIDs = append(newIDs, ids[i])
			newDocs = append(newDocs, docs[i])
		}
	}
	if len(newIDs) > 0 {
		if _, err := col.InsertBatch(newIDs, newDocs); err != nil {
			return err
		}
	}
	return nil
}

// SealForObjectStore runs an explicit Checkpoint on ingestDB so all buffered
// writes become immutable value_vlog / leaf_vlog segments.
func (l *Lakehouse) SealForObjectStore() error {
	return l.ingestDB.Checkpoint()
}

// PublishToObjstore publishes the stream archive snapshot to backend using
// objstore.PublishIncrementalSnapshot (non-blocking O(delta) post-Checkpoint).
func (l *Lakehouse) PublishToObjstore(ctx context.Context, backend objstore.Backend, prefix string, prev *objstore.SnapshotManifest, opts objstore.PublishOptions) (*objstore.SnapshotManifest, error) {
	return objstore.PublishIncrementalSnapshot(ctx, l.ingestDB, l.streamDir, backend, prefix, prev, opts)
}

// ApplyLedgerDelta applies a balance delta exactly once using a deterministic
// idempotency key on ledgerDB (ProfileCommandWALDurable + WriteSync).
func (l *Lakehouse) ApplyLedgerDelta(idempotencyKey, reason string, deltaUSD float64) (float64, bool, error) {
	l.ledgerMu.Lock()
	defer l.ledgerMu.Unlock()

	eKey := ledgerEntryKey(idempotencyKey)
	existing, err := l.ledgerDB.Get(eKey)
	if err != nil {
		return 0, false, fmt.Errorf("check ledger entry %q: %w", idempotencyKey, err)
	}
	if len(existing) > 0 {
		bal, err := l.GetBalanceUSD()
		return bal, false, err
	}

	currentBal, err := l.GetBalanceUSD()
	if err != nil {
		return 0, false, err
	}
	newBal := currentBal + deltaUSD

	entryBytes, err := json.Marshal(LedgerEntry{
		ID:       idempotencyKey,
		Reason:   reason,
		DeltaUSD: deltaUSD,
		TimeNS:   time.Now().UnixNano(),
	})
	if err != nil {
		return 0, false, err
	}

	batch := l.ledgerDB.NewBatchWithSize(2)
	defer func() { _ = batch.Close() }()
	if err := batch.Set(eKey, entryBytes); err != nil {
		return 0, false, err
	}
	if err := batch.Set(ledgerBalanceKey("USD"), []byte(strconv.FormatFloat(newBal, 'f', 2, 64))); err != nil {
		return 0, false, err
	}
	if err := batch.WriteSync(); err != nil {
		return 0, false, err
	}
	return newBal, true, nil
}

// GetBalanceUSD returns the authoritative USD balance from ledgerDB.
func (l *Lakehouse) GetBalanceUSD() (float64, error) {
	b, err := l.ledgerDB.Get(ledgerBalanceKey("USD"))
	if err != nil {
		return 0, fmt.Errorf("read ledger balance: %w", err)
	}
	if len(b) == 0 {
		return 0, nil
	}
	return strconv.ParseFloat(string(b), 64)
}

// GetLatestTick returns the latest hot tick for product from ledgerDB.
func (l *Lakehouse) GetLatestTick(product string) (Tick, error) {
	b, err := l.ledgerDB.Get(hotKey(product))
	if err != nil {
		return Tick{}, err
	}
	var t Tick
	if err := json.Unmarshal(b, &t); err != nil {
		return Tick{}, err
	}
	return t, nil
}

// ListCandles scans all 1-minute OHLCV candles for product from ingestDB.
func (l *Lakehouse) ListCandles(product string) ([]Candle, error) {
	it, err := l.ingestDB.Iterator([]byte("candle/1m/"+product+"/"), []byte("candle/1m/"+product+"/\xff"))
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()

	var out []Candle
	for ; it.Valid(); it.Next() {
		var c Candle
		if err := json.Unmarshal(it.Value(), &c); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, it.Error()
}

// BuildPatternVectorsBatch computes window-bar normalized float32 return
// vectors for all candles and bulk-inserts them into both ingestDB and the
// TreeDB/collections "patterns" ColumnStore collection.
func (l *Lakehouse) BuildPatternVectorsBatch(product string, window int) (int, error) {
	candles, err := l.ListCandles(product)
	if err != nil || len(candles) < window+1 {
		return 0, err
	}

	count := len(candles) - window
	batch := l.ingestDB.NewBatchWithSize(count)
	defer func() { _ = batch.Close() }()

	ids := make([][]byte, 0, count)
	docs := make([][]byte, 0, count)
	for end := window; end < len(candles); end++ {
		returns := make([]float32, window)
		for i := 0; i < window; i++ {
			prev := candles[end-window+i].Close
			curr := candles[end-window+i+1].Close
			if prev > 0 {
				returns[i] = float32((curr - prev) / prev)
			}
		}
		doc := PatternDoc{
			ProductID:   product,
			MinuteStart: candles[end].MinuteStart,
			Returns:     returns,
		}
		b, err := json.Marshal(doc)
		if err != nil {
			return 0, err
		}
		if err := batch.Set(patternKey(product, doc.MinuteStart), b); err != nil {
			return 0, err
		}
		ids = append(ids, []byte(fmt.Sprintf("%s-%020d", product, doc.MinuteStart)))
		docs = append(docs, b)
	}
	if err := batch.Write(); err != nil {
		return 0, err
	}
	if len(docs) > 0 {
		if err := upsertCollectionDocs(l.patternsCol, ids, docs); err != nil {
			return 0, fmt.Errorf("patterns upsert: %w", err)
		}
	}
	return count, nil
}

func isNonZeroVector(v []float32) bool {
	for _, x := range v {
		if x != 0 {
			return true
		}
	}
	return false
}

// FindSimilarPatterns queries the "patterns" collection using
// TreeDB/collections SearchVectorsExact with cosine distance and a pre-TopK
// product + non-zero-magnitude filter.
func (l *Lakehouse) FindSimilarPatterns(product string, query []float32, topK int) ([]PatternMatch, error) {
	opts := collections.VectorSearchOptions{
		Field:  "returns",
		Metric: collections.VectorMetricCosine,
		TopK:   topK,
		Filter: func(rec collections.DocumentRecord) (bool, error) {
			var doc PatternDoc
			if err := json.Unmarshal(rec.Document, &doc); err != nil {
				return false, err
			}
			if !isNonZeroVector(doc.Returns) {
				return false, nil
			}
			if product != "" && doc.ProductID != product {
				return false, nil
			}
			return true, nil
		},
	}
	res, err := l.patternsCol.SearchVectorsExact(query, opts)
	if err != nil {
		return nil, err
	}
	out := make([]PatternMatch, 0, len(res))
	for _, r := range res {
		var doc PatternDoc
		if err := json.Unmarshal(r.Document, &doc); err != nil {
			return nil, err
		}
		out = append(out, PatternMatch{
			ProductID:   doc.ProductID,
			MinuteStart: doc.MinuteStart,
			Distance:    r.Distance,
			Similarity:  1 - r.Distance,
		})
	}
	return out, nil
}

// ReplayRawTicksFromDB streams archived raw ticks chronologically from any
// *treedb.DB (local ingestDB or zero-local-log objstore.OpenRemoteSnapshot).
func ReplayRawTicksFromDB(d *treedb.DB, product string, speed float64, onTick func(Tick)) (int, error) {
	it, err := d.Iterator([]byte("raw/"+product+"/"), []byte("raw/"+product+"/\xff"))
	if err != nil {
		return 0, err
	}
	defer func() { _ = it.Close() }()

	count := 0
	var prevNS int64
	for ; it.Valid(); it.Next() {
		var t Tick
		if err := json.Unmarshal(it.Value(), &t); err != nil {
			return count, err
		}
		if prevNS > 0 && speed > 0 {
			delta := time.Duration(float64(t.TimeNS-prevNS) / speed)
			if delta > 0 {
				if delta > 100*time.Millisecond {
					delta = 100 * time.Millisecond
				}
				time.Sleep(delta)
			}
		}
		prevNS = t.TimeNS
		if onTick != nil {
			onTick(t)
		}
		count++
	}
	return count, it.Error()
}

// ReplayRawTicks streams archived raw ticks from the local ingestDB.
func (l *Lakehouse) ReplayRawTicks(product string, speed float64, onTick func(Tick)) (int, error) {
	return ReplayRawTicksFromDB(l.ingestDB, product, speed, onTick)
}

func fetchCoinbaseTick(client *http.Client, product string) (Tick, error) {
	resp, err := client.Get(fmt.Sprintf("https://api.exchange.coinbase.com/products/%s/ticker", product))
	if err != nil {
		return Tick{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var p struct {
		Price string `json:"price"`
		Size  string `json:"size"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return Tick{}, err
	}
	price, err := strconv.ParseFloat(p.Price, 64)
	if err != nil {
		return Tick{}, err
	}
	size, _ := strconv.ParseFloat(p.Size, 64)
	return Tick{ProductID: product, Price: price, Size: size, TimeNS: time.Now().UnixNano()}, nil
}

func generateSimulatedTicks(product string, count int, start time.Time, startPrice float64, seed int64) []Tick {
	rng := rand.New(rand.NewSource(seed))
	price := startPrice
	out := make([]Tick, 0, count)
	for i := 0; i < count; i++ {
		price += (rng.Float64() - 0.49) * 45.0
		out = append(out, Tick{
			ProductID: product,
			Price:     math.Round(price*100) / 100,
			Size:      math.Round((0.01+rng.Float64()*0.5)*10000) / 10000,
			TimeNS:    start.Add(time.Duration(i) * time.Second).UnixNano(),
		})
	}
	return out
}

func main() {
	dbDir := flag.String("db", "./treedb-lakehouse-data", "Base TreeDB storage directory")
	product := flag.String("product", "BTC-USD", "Trading pair")
	live := flag.Bool("live", false, "Poll live Coinbase Exchange ticker")
	ticks := flag.Int("ticks", 2000, "Total ticks to ingest")
	batchSize := flag.Int("batch-size", 500, "Micro-batch size for fast ingestion")
	fastIngest := flag.Bool("fast-ingest", true, "Use ProfileNoWALFast + explicit Checkpoint for stream ingest")
	replay := flag.Bool("replay", false, "Replay archived raw ticks after ingestion")
	speed := flag.Float64("speed", 60.0, "Replay speed multiplier")
	publishDir := flag.String("publish-dir", "", "Local FSBackend directory to publish objstore snapshot")
	publishURL := flag.String("publish-url", "", "Remote HTTPBackend base URL to publish objstore snapshot")
	publishPrefix := flag.String("publish-prefix", "lakehouse", "Object-store key prefix")
	manifestKey := flag.String("manifest-key", "", "Optional manifest key relative to --publish-prefix (e.g. snapshots/<id>/manifest.json)")
	openRemote := flag.Bool("open-remote", false, "Open published snapshot via objstore.OpenRemoteSnapshot (zero local .log/.tca) and replay ticks")
	openHybrid := flag.Bool("open-hybrid", false, "Mount cold remote snapshot via objstore.OpenHybridSnapshot, ingest hot ticks locally, query cold+hot candles/patterns, and publish incremental delta")
	flag.Parse()

	ctx := context.Background()

	var backend objstore.Backend
	switch {
	case strings.TrimSpace(*publishDir) != "":
		b, err := objstore.NewFSBackend(*publishDir)
		if err != nil {
			log.Fatalf("init FSBackend: %v", err)
		}
		backend = b
	case strings.TrimSpace(*publishURL) != "":
		backend = objstore.NewHTTPBackend(*publishURL, nil, nil)
	}

	if *openRemote && *ticks == 0 && !*openHybrid {
		if backend == nil {
			log.Fatal("--open-remote requires --publish-dir or --publish-url")
		}
		runRemoteReplay(ctx, backend, *publishPrefix, *product, *speed)
		return
	}

	var (
		lh  *Lakehouse
		err error
	)
	if *openHybrid {
		if backend == nil {
			log.Fatal("--open-hybrid requires --publish-dir or --publish-url")
		}
		lh, err = OpenHybridLakehouse(ctx, *dbDir, *fastIngest, backend, *publishPrefix, objstore.OpenOptions{
			ManifestKey:    *manifestKey,
			PrefetchBlocks: 1,
		})
	} else {
		lh, err = OpenLakehouse(*dbDir, *fastIngest)
	}
	if err != nil {
		log.Fatalf("open lakehouse: %v", err)
	}
	defer func() {
		if err := lh.Close(); err != nil {
			log.Printf("close lakehouse: %v", err)
		}
	}()

	// 1. Idempotent seed on strict ProfileCommandWALDurable ledgerDB.
	bal, applied, err := lh.ApplyLedgerDelta("seed-initial-100k", "Initial paper trading seed", 100000.00)
	if err != nil {
		log.Fatalf("seed ledger: %v", err)
	}
	fmt.Printf("[Ledger] Seed #1: applied=%v  balance=$%.2f\n", applied, bal)
	bal, applied, err = lh.ApplyLedgerDelta("seed-initial-100k", "Duplicate seed retry", 100000.00)
	if err != nil {
		log.Fatalf("seed ledger retry: %v", err)
	}
	fmt.Printf("[Ledger] Seed #2: applied=%v  balance=$%.2f\n", applied, bal)

	// 2. Micro-batched tick ingestion.
	start := time.Now()
	httpClient := &http.Client{Timeout: 5 * time.Second}
	var allTicks []Tick
	if !*live {
		simStart := time.Now().Add(-30 * time.Minute)
		simStartPrice := 84250.00
		simSeed := int64(42)
		if *openHybrid {
			if existingCandles, err := lh.ListCandles(*product); err == nil && len(existingCandles) > 0 {
				last := existingCandles[len(existingCandles)-1]
				simStart = time.Unix(0, last.MinuteStart).Add(time.Minute)
				simStartPrice = last.Close
				simSeed = 99
			}
		}
		allTicks = generateSimulatedTicks(*product, *ticks, simStart, simStartPrice, simSeed)
	}

	buf := make([]Tick, 0, *batchSize)
	flushBuf := func() {
		if len(buf) == 0 {
			return
		}
		if _, err := lh.IngestTickBatch(buf); err != nil {
			log.Fatalf("ingest batch: %v", err)
		}
		last := buf[len(buf)-1]
		tradeID := fmt.Sprintf("trade-%s-%d", *product, last.TimeNS)
		if _, _, err := lh.ApplyLedgerDelta(tradeID, "Batch paper buy", -100.00); err != nil {
			log.Fatalf("trade ledger: %v", err)
		}
		buf = buf[:0]
	}
	for i := 0; i < *ticks; i++ {
		var t Tick
		if *live {
			t, err = fetchCoinbaseTick(httpClient, *product)
			if err != nil {
				log.Printf("coinbase fetch error: %v", err)
				continue
			}
			time.Sleep(time.Second)
		} else {
			t = allTicks[i]
		}
		buf = append(buf, t)

		if len(buf) >= *batchSize {
			flushBuf()
		}
	}
	flushBuf()

	// 3. Build float32 pattern vectors and seal immutable segments via Checkpoint.
	vecCount, err := lh.BuildPatternVectorsBatch(*product, 4)
	if err != nil {
		log.Fatalf("build patterns: %v", err)
	}
	if err := lh.SealForObjectStore(); err != nil {
		log.Fatalf("seal checkpoint: %v", err)
	}
	elapsed := time.Since(start)

	latest, _ := lh.GetLatestTick(*product)
	candles, _ := lh.ListCandles(*product)
	finalBal, _ := lh.GetBalanceUSD()

	fmt.Printf("\n[Ingest]  %d ticks in %s (%.0f ticks/sec, batch=%d, fast=%v)\n",
		*ticks, elapsed.Round(time.Millisecond), float64(*ticks)/elapsed.Seconds(), *batchSize, *fastIngest)
	fmt.Printf("[Hot]     Latest %s: $%.2f\n", latest.ProductID, latest.Price)
	fmt.Printf("[Candles] %d 1-minute OHLCV bars | %d float32 pattern vectors\n", len(candles), vecCount)
	fmt.Printf("[Ledger]  Authoritative balance: $%.2f\n", finalBal)

	matches, err := lh.FindSimilarPatterns(*product, []float32{0.001, -0.0005, 0.002, 0.0015}, 3)
	if err != nil {
		log.Fatalf("pattern search: %v", err)
	}
	fmt.Printf("[Pattern] Top %d similar windows (SearchVectorsExact):\n", len(matches))
	for _, m := range matches {
		fmt.Printf("          %s  cosine=%.4f\n", time.Unix(0, m.MinuteStart).UTC().Format(time.RFC3339), m.Similarity)
	}

	if backend != nil {
		var prevManifest *objstore.SnapshotManifest
		pointerKey := objstore.DefaultManifestFileName
		if cleanPrefix := strings.Trim(*publishPrefix, "/"); cleanPrefix != "" {
			pointerKey = cleanPrefix + "/" + objstore.DefaultManifestFileName
		}
		rawPrev, err := backend.Get(ctx, pointerKey)
		if err == nil {
			var pm objstore.SnapshotManifest
			if unmarshalErr := json.Unmarshal(rawPrev, &pm); unmarshalErr != nil {
				log.Fatalf("decode prior manifest %q: %v", pointerKey, unmarshalErr)
			}
			prevManifest = &pm
		} else if !errors.Is(err, objstore.ErrNotFound) {
			log.Fatalf("load prior manifest %q: %v", pointerKey, err)
		}
		if prevManifest == nil && lh.hybridHandle != nil {
			prevManifest = lh.hybridHandle.Manifest
		}

		manifest, err := lh.PublishToObjstore(ctx, backend, *publishPrefix, prevManifest, objstore.PublishOptions{})
		if err != nil {
			log.Fatalf("publish snapshot: %v", err)
		}
		if lh.hybridHandle != nil {
			st := lh.hybridHandle.Stats()
			fmt.Printf("\n[Hybrid]  Cold remote stats: range_calls=%d ram_hits=%d bytes_read=%d\n",
				st.RangeCalls, st.RAMHits, st.BytesRead)
		}
		fmt.Printf("\n[Publish] snapshot=%s  meta=%d B  remote_segments=%d\n",
			manifest.SnapshotID, manifest.MetaBytes, len(manifest.RemoteSegments))
	}

	if *openRemote {
		if backend == nil {
			log.Fatal("--open-remote requires --publish-dir or --publish-url")
		}
		runRemoteReplay(ctx, backend, *publishPrefix, *product, *speed)
	} else if *replay {
		fmt.Printf("\n[Replay]  Replaying raw %s ticks at %.0fx...\n", *product, *speed)
		var minP, maxP float64
		n, err := lh.ReplayRawTicks(*product, *speed, func(t Tick) {
			if minP == 0 || t.Price < minP {
				minP = t.Price
			}
			if t.Price > maxP {
				maxP = t.Price
			}
		})
		if err != nil {
			log.Fatalf("replay: %v", err)
		}
		fmt.Printf("[Replay]  Replayed %d ticks ($%.2f – $%.2f)\n", n, minP, maxP)
	}
}

func runRemoteReplay(ctx context.Context, backend objstore.Backend, prefix, product string, speed float64) {
	remoteIdxDir, err := os.MkdirTemp("", "treedb-lakehouse-remote-*")
	if err != nil {
		log.Fatalf("create remote index dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(remoteIdxDir) }()

	handle, err := objstore.OpenRemoteSnapshot(ctx, remoteIdxDir, backend, prefix, objstore.OpenOptions{
		PrefetchBlocks: 1,
	})
	if err != nil {
		log.Fatalf("open remote snapshot: %v", err)
	}
	defer func() { _ = handle.Close() }()

	var minP, maxP float64
	n, err := ReplayRawTicksFromDB(handle.DB, product, speed, func(t Tick) {
		if minP == 0 || t.Price < minP {
			minP = t.Price
		}
		if t.Price > maxP {
			maxP = t.Price
		}
	})
	if err != nil {
		log.Fatalf("remote replay: %v", err)
	}
	st := handle.Stats()
	fmt.Printf("\n[Remote]  Replayed %d %s ticks ($%.2f – $%.2f) with 0 local .log/.tca files (range_calls=%d, ram_hits=%d, bytes_read=%d)\n",
		n, product, minP, maxP, st.RangeCalls, st.RAMHits, st.BytesRead)
}
