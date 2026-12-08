package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commandwalbarrier"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

const (
	// DefaultL0CompactThresholdParts is the default number of uncompacted L0
	// column generations that triggers an asynchronous L0->L1 compaction cycle.
	DefaultL0CompactThresholdParts = 4
	// DefaultBackgroundColumnCompactionPollInterval is the default poll interval
	// for the background L0->L1 compaction worker when idle.
	DefaultBackgroundColumnCompactionPollInterval = 250 * time.Millisecond

	autoAggregateMetadataGroupPrefix = "auto_count_by_"
)

// appendColumnStoreAutoAggregateMetadata idempotently appends deterministic
// auto_aggregate_metadata summaries (dictionary-column grouped counts) onto
// cfg.AggregateMetadata without colliding with user-declared names. Unfiltered
// global COUNT/SUM/MIN/MAX aggregates are served directly from persisted
// typed_column_part ColumnStats (HasMinMax + Sum + ValueCount).
func appendColumnStoreAutoAggregateMetadata(cfg *ColumnStoreConfig) {
	if cfg == nil {
		return
	}
	existing := make(map[string]struct{}, len(cfg.AggregateMetadata))
	for _, agg := range cfg.AggregateMetadata {
		existing[agg.Name] = struct{}{}
	}
	for _, col := range cfg.Columns {
		if col.ValueType != ColumnStoreValueString || !col.Dictionary {
			continue
		}
		groupName := autoAggregateMetadataGroupPrefix + col.Name
		if _, ok := existing[groupName]; ok {
			continue
		}
		if err := ValidateIndexName(groupName); err != nil {
			continue
		}
		cfg.AggregateMetadata = append(cfg.AggregateMetadata, ColumnAggregateMetadata{
			Name:        groupName,
			GroupColumn: col.Name,
			Kind:        ColumnAggregateCount,
		})
		existing[groupName] = struct{}{}
	}
}

// ColumnStoreAutoAggregateMetadataSpecs returns the auto_aggregate_metadata
// definitions derived for a collection's column store configuration.
func ColumnStoreAutoAggregateMetadataSpecs(cfg ColumnStoreConfig) []ColumnAggregateMetadata {
	cloned := cfg.copy()
	cloned.AggregateMetadata = nil
	appendColumnStoreAutoAggregateMetadata(&cloned)
	return cloned.AggregateMetadata
}

// CompactedPartMetadataSummary describes the on-disk codec, zone-map stats,
// and persisted aggregate metadata for one active column-store generation.
type CompactedPartMetadataSummary struct {
	Generation             uint64
	Rows                   int
	FileID                 uint32
	TypedPartBytes         int64
	ColumnCodecs           map[string]typedcolumn.Compression
	HasColumnStats         bool
	HasFullMinMax          bool
	AggregateMetadataNames []string
}

// InspectColumnStorePartMetadata inspects all active column-store generations
// on disk and reports each part's per-column compression codec, HasMinMax zone
// map coverage, and persisted aggregate metadata summaries.
func (c *Collection) InspectColumnStorePartMetadata(ctx context.Context) ([]CompactedPartMetadataSummary, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := c.FlushColumnarBuffer(); err != nil {
		return nil, err
	}
	state, closeState, err := c.loadColumnStoreCompactionState(ctx)
	if closeState != nil {
		defer closeState()
	}
	if err != nil {
		return nil, err
	}

	genRows := make(map[uint64]int)
	typedPartRefByGen := make(map[uint64]ColumnAssetRef)
	aggNamesByGen := make(map[uint64][]string)
	for _, rec := range state.records {
		switch {
		case bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes):
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, err
			}
			if part.PartRole == ColumnManifestPartRoleTombstone {
				continue
			}
			if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
				genRows[part.AssetRef.Generation] += part.Rows
			} else if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
				typedPartRefByGen[part.AssetRef.Generation] = part.AssetRef
			}
		case bytes.HasPrefix(rec.key, columnManifestAggregateMetadataRecordPrefixBytes):
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, err
			}
			if part.Reason != "" {
				aggNamesByGen[part.AssetRef.Generation] = append(aggNamesByGen[part.AssetRef.Generation], part.Reason)
			}
		}
	}

	gens := make([]uint64, 0, len(genRows))
	for gen := range genRows {
		gens = append(gens, gen)
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })

	int64TypedCols := make([]string, 0)
	for _, col := range state.cfg.Columns {
		if col.ValueType == ColumnStoreValueInt64 && columnStoreColumnIsTypedColumnPart(col) {
			int64TypedCols = append(int64TypedCols, col.Name)
		}
	}

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		return nil, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	summaries := make([]CompactedPartMetadataSummary, 0, len(gens))
	var rawScratch []byte
	for _, gen := range gens {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		aggNames := aggNamesByGen[gen]
		sort.Strings(aggNames)
		summary := CompactedPartMetadataSummary{
			Generation:             gen,
			Rows:                   genRows[gen],
			ColumnCodecs:           make(map[string]typedcolumn.Compression),
			AggregateMetadataNames: aggNames,
		}
		if ref, ok := typedPartRefByGen[gen]; ok {
			summary.FileID = ref.FileID
			summary.TypedPartBytes = ref.Length
			raw, err := readCache.read(ref, rawScratch)
			if err != nil {
				return nil, err
			}
			rawScratch = raw

			logicalLen := len(raw)
			if logicalLen >= typedcolumn.ColumnPartImageManifestHeaderBytes {
				manifestBytes, err := typedcolumn.ColumnPartImageManifestLength(raw[:typedcolumn.ColumnPartImageManifestHeaderBytes])
				if err != nil {
					return nil, err
				}
				if manifestBytes <= logicalLen {
					image, err := typedcolumn.ParseColumnPartImageManifest(raw[:manifestBytes], logicalLen)
					if err != nil {
						return nil, err
					}
					for _, section := range image.Sections {
						if section.Kind == typedcolumn.ColumnPartImageSectionColumnData {
							summary.ColumnCodecs[section.Column] = section.Compression
						}
					}
				}
			}

			partStats, _, hasStats, err := typedColumnAdapterParseStatsOnly(raw)
			if err != nil {
				return nil, err
			}
			summary.HasColumnStats = hasStats
			if hasStats && len(int64TypedCols) > 0 {
				allMinMax := true
				for _, colName := range int64TypedCols {
					st, ok := partStats.Int64Column(colName)
					if !ok || (st.ValueCount > 0 && !st.HasMinMax) {
						allMinMax = false
						break
					}
				}
				summary.HasFullMinMax = allMinMax
			} else if hasStats {
				summary.HasFullMinMax = true
			}
		}
		summaries = append(summaries, summary)
	}
	return summaries, nil
}

// ColumnStoreL0BufferStats reports current and cumulative statistics for a
// collection's opt-in multi-batch L0 columnar write buffer.
type ColumnStoreL0BufferStats struct {
	Enabled           bool
	WriteBufferRows   int
	WriteBufferBytes  int64
	BufferedRows      int
	BufferedBytes     int64
	TotalFlushes      uint64
	TotalRowsFlushed  uint64
	TotalBytesFlushed uint64
}

// ColumnStoreL0BufferFlushStats reports the outcome of a single L0 columnar
// write buffer insert or flush operation.
type ColumnStoreL0BufferFlushStats struct {
	Flushed       bool
	FlushedRows   int
	FlushedBytes  int64
	BufferedRows  int
	BufferedBytes int64
	InsertedIDs   [][]byte
}

type columnStoreL0BufferState struct {
	collection *Collection

	mu            sync.Mutex
	flushMu       sync.Mutex
	ids           [][]byte
	docs          [][]byte
	bufferedBytes int64
	pendingRows   atomic.Int64

	totalFlushes      atomic.Uint64
	totalRowsFlushed  atomic.Uint64
	totalBytesFlushed atomic.Uint64

	hooksOnce         sync.Once
	unregisterBarrier func()
	unregisterClose   func()
	closed            atomic.Bool
}

var (
	columnStoreL0Buffers sync.Map // map[*Collection]*columnStoreL0BufferState
	columnStoreBgWorkers sync.Map // map[*Collection]*BackgroundColumnCompactionController
)

func getColumnStoreL0BufferState(c *Collection, create bool) *columnStoreL0BufferState {
	if c == nil {
		return nil
	}
	if existing, ok := columnStoreL0Buffers.Load(c); ok {
		return existing.(*columnStoreL0BufferState)
	}
	if !create {
		return nil
	}
	created := &columnStoreL0BufferState{collection: c}
	actual, _ := columnStoreL0Buffers.LoadOrStore(c, created)
	state := actual.(*columnStoreL0BufferState)
	state.ensureHooks()
	return state
}

func (s *columnStoreL0BufferState) ensureHooks() {
	if s == nil || s.collection == nil || s.collection.db == nil {
		return
	}
	s.hooksOnce.Do(func() {
		db := s.collection.db
		s.unregisterBarrier = db.RegisterCommandWALRawPublishBarrier(func() error {
			if s.closed.Load() || s.pendingRows.Load() <= 0 {
				return nil
			}
			return &commandwalbarrier.PendingDrain{
				Drain: func() error {
					_, err := s.collection.FlushColumnarBuffer()
					return err
				},
			}
		})
		s.unregisterClose = db.RegisterCloseHookBefore(func() error {
			return s.closeAndFlush()
		})
	})
}

func (s *columnStoreL0BufferState) closeAndFlush() error {
	if s == nil {
		return nil
	}
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if rawCtrl, ok := columnStoreBgWorkers.Load(s.collection); ok {
		rawCtrl.(*BackgroundColumnCompactionController).Stop()
	}
	_, flushErr := s.collection.FlushColumnarBuffer()
	if s.unregisterBarrier != nil {
		s.unregisterBarrier()
	}
	if s.unregisterClose != nil {
		s.unregisterClose()
	}
	columnStoreL0Buffers.Delete(s.collection)
	return flushErr
}

func (m *CollectionManager) flushAllColumnarBuffersForClose() error {
	if m == nil {
		return nil
	}
	var workers []*BackgroundColumnCompactionController
	columnStoreBgWorkers.Range(func(key, value any) bool {
		col, _ := key.(*Collection)
		ctrl, _ := value.(*BackgroundColumnCompactionController)
		if col != nil && ctrl != nil && (col.manager == m || (m.db != nil && col.db == m.db)) {
			workers = append(workers, ctrl)
		}
		return true
	})
	for _, ctrl := range workers {
		ctrl.Stop()
	}

	var states []*columnStoreL0BufferState
	columnStoreL0Buffers.Range(func(key, value any) bool {
		col, _ := key.(*Collection)
		st, _ := value.(*columnStoreL0BufferState)
		if col != nil && st != nil && (col.manager == m || (m.db != nil && col.db == m.db)) {
			states = append(states, st)
		}
		return true
	})

	var errs []error
	for _, st := range states {
		if err := st.closeAndFlush(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func columnStoreL0BufferConfigFor(c *Collection) (ColumnStoreL0BufferConfig, bool) {
	if c == nil {
		return ColumnStoreL0BufferConfig{}, false
	}
	meta := c.currentMeta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.ColumnStore.L0Buffer == nil || !meta.Options.ColumnStore.L0Buffer.Enabled {
		return ColumnStoreL0BufferConfig{}, false
	}
	return *meta.Options.ColumnStore.L0Buffer, true
}

// InsertBatchColumnarBuffered appends a batch of documents into the
// collection's opt-in multi-batch L0 columnar write buffer. When the buffer
// reaches WriteBufferRows or WriteBufferBytes, it seals all accumulated rows
// into a single L0 .tca part via InsertBatch (preserving full CommandWAL +
// value_vlog durability). When L0Buffer is not enabled on the collection, this
// delegates directly to InsertBatch.
func (c *Collection) InsertBatchColumnarBuffered(ids, documents [][]byte) (ColumnStoreL0BufferFlushStats, error) {
	if c == nil {
		return ColumnStoreL0BufferFlushStats{}, errCollectionNil
	}
	if len(ids) != len(documents) {
		return ColumnStoreL0BufferFlushStats{}, fmt.Errorf("collections: ids length=%d does not match documents length=%d", len(ids), len(documents))
	}
	if len(documents) == 0 {
		return ColumnStoreL0BufferFlushStats{}, nil
	}
	cfg, enabled := columnStoreL0BufferConfigFor(c)
	if !enabled {
		insertedIDs, err := c.InsertBatch(ids, documents)
		if err != nil {
			return ColumnStoreL0BufferFlushStats{}, err
		}
		var totalBytes int64
		for i := range documents {
			totalBytes += int64(len(ids[i]) + len(documents[i]))
		}
		return ColumnStoreL0BufferFlushStats{
			Flushed:      true,
			FlushedRows:  len(documents),
			FlushedBytes: totalBytes,
			InsertedIDs:  insertedIDs,
		}, nil
	}

	state := getColumnStoreL0BufferState(c, true)
	var batchBytes int64
	clonedIDs := make([][]byte, len(ids))
	clonedDocs := make([][]byte, len(documents))
	for i := range documents {
		clonedIDs[i] = bytes.Clone(ids[i])
		clonedDocs[i] = bytes.Clone(documents[i])
		batchBytes += int64(len(clonedIDs[i]) + len(clonedDocs[i]))
	}

	state.mu.Lock()
	state.ids = append(state.ids, clonedIDs...)
	state.docs = append(state.docs, clonedDocs...)
	state.bufferedBytes += batchBytes
	curRows := len(state.docs)
	curBytes := state.bufferedBytes
	state.pendingRows.Store(int64(curRows))
	shouldFlush := (cfg.WriteBufferRows > 0 && curRows >= cfg.WriteBufferRows) ||
		(cfg.WriteBufferBytes > 0 && curBytes >= cfg.WriteBufferBytes)
	state.mu.Unlock()

	if shouldFlush {
		return c.FlushColumnarBuffer()
	}
	return ColumnStoreL0BufferFlushStats{
		Flushed:       false,
		BufferedRows:  curRows,
		BufferedBytes: curBytes,
	}, nil
}

// FlushColumnarBuffer seals all rows currently buffered in the collection's
// multi-batch L0 columnar write buffer into a single durable L0 .tca part via
// InsertBatch (full CommandWAL + value_vlog durability).
func (c *Collection) FlushColumnarBuffer() (ColumnStoreL0BufferFlushStats, error) {
	if c == nil {
		return ColumnStoreL0BufferFlushStats{}, errCollectionNil
	}
	state := getColumnStoreL0BufferState(c, false)
	if state == nil {
		return ColumnStoreL0BufferFlushStats{}, nil
	}
	state.flushMu.Lock()
	defer state.flushMu.Unlock()

	state.mu.Lock()
	if len(state.docs) == 0 {
		state.mu.Unlock()
		return ColumnStoreL0BufferFlushStats{}, nil
	}
	batchIDs := state.ids
	batchDocs := state.docs
	batchBytes := state.bufferedBytes
	state.ids = nil
	state.docs = nil
	state.bufferedBytes = 0
	state.pendingRows.Store(0)
	state.mu.Unlock()

	insertedIDs, err := c.InsertBatch(batchIDs, batchDocs)
	if err != nil {
		state.mu.Lock()
		state.ids = append(batchIDs, state.ids...)
		state.docs = append(batchDocs, state.docs...)
		state.bufferedBytes += batchBytes
		state.pendingRows.Store(int64(len(state.docs)))
		state.mu.Unlock()
		return ColumnStoreL0BufferFlushStats{}, err
	}

	state.totalFlushes.Add(1)
	state.totalRowsFlushed.Add(uint64(len(batchDocs)))
	state.totalBytesFlushed.Add(uint64(batchBytes))

	if rawCtrl, ok := columnStoreBgWorkers.Load(c); ok {
		rawCtrl.(*BackgroundColumnCompactionController).Trigger()
	}

	return ColumnStoreL0BufferFlushStats{
		Flushed:      true,
		FlushedRows:  len(batchDocs),
		FlushedBytes: batchBytes,
		InsertedIDs:  insertedIDs,
	}, nil
}

// WithColumnarReadSnapshot flushes any buffered L0 columnar rows before
// invoking fn so read-snapshot callers observe all previously buffered writes.
func (c *Collection) WithColumnarReadSnapshot(ctx context.Context, fn func() error) error {
	if c == nil {
		return errCollectionNil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if _, err := c.FlushColumnarBuffer(); err != nil {
		return err
	}
	if fn == nil {
		return nil
	}
	return fn()
}

// ColumnarBufferStats returns a point-in-time snapshot of the collection's L0
// columnar write buffer configuration and counters.
func (c *Collection) ColumnarBufferStats() ColumnStoreL0BufferStats {
	cfg, enabled := columnStoreL0BufferConfigFor(c)
	out := ColumnStoreL0BufferStats{
		Enabled:          enabled,
		WriteBufferRows:  cfg.WriteBufferRows,
		WriteBufferBytes: cfg.WriteBufferBytes,
	}
	state := getColumnStoreL0BufferState(c, false)
	if state == nil {
		return out
	}
	state.mu.Lock()
	out.BufferedRows = len(state.docs)
	out.BufferedBytes = state.bufferedBytes
	state.mu.Unlock()
	out.TotalFlushes = state.totalFlushes.Load()
	out.TotalRowsFlushed = state.totalRowsFlushed.Load()
	out.TotalBytesFlushed = state.totalBytesFlushed.Load()
	return out
}

// BackgroundColumnCompactionConfig configures continuous background L0->L1
// compaction and eager ColumnAssetGC.
type BackgroundColumnCompactionConfig struct {
	// L0CompactThresholdParts triggers compaction when the number of uncompacted
	// L0 generations reaches or exceeds this threshold. Zero defaults to
	// DefaultL0CompactThresholdParts (4).
	L0CompactThresholdParts int
	// TargetMergedPartRows bounds the target row count per merged L1 part. Zero
	// defaults to DefaultTargetMergedPartRows.
	TargetMergedPartRows int
	// MaxWindowsPerCommit bounds how many merge windows are committed per wave.
	// Zero defaults to DefaultMaxInsertOnlyMergeWindowsPerCommit.
	MaxWindowsPerCommit int
	// PollInterval sets how frequently the background worker polls when idle.
	// Zero defaults to DefaultBackgroundColumnCompactionPollInterval (250ms).
	PollInterval time.Duration
	// ReadIntegrity controls asset read validation during compaction.
	ReadIntegrity ColumnAssetReadIntegrity
	// TypedColumnCompression optionally overrides the L1 target compression.
	// When empty and the collection uses ColumnStoreTieredCompression, defaults
	// to ColumnStoreTypedColumnCompressionZSTD.
	TypedColumnCompression ColumnStoreTypedColumnCompression
	// DisableEagerGC disables automatic eager ColumnAssetGC after each
	// compaction cycle. Default false (eager GC enabled).
	DisableEagerGC bool
	// OnCycleComplete is an optional callback invoked after each compaction or
	// eager-GC cycle.
	OnCycleComplete func(BackgroundColumnCompactionCycleStats)
}

// BackgroundColumnCompactionCycleStats summarizes one background compaction
// and eager-GC cycle.
type BackgroundColumnCompactionCycleStats struct {
	UncompactedPartsBefore int
	CompactStats           ColumnStoreCompactStats
	GCStats                ColumnAssetGCStats
	Err                    error
}

// BackgroundColumnCompactionStats reports cumulative background compaction and
// eager-GC telemetry.
type BackgroundColumnCompactionStats struct {
	Running               bool
	Cycles                uint64
	CompactionsPerformed  uint64
	RowsCompacted         uint64
	GCRuns                uint64
	SegmentsDeleted       uint64
	BytesReclaimed        uint64
	PendingSupersededRefs int
	LastError             error
}

// BackgroundColumnCompactionController manages a cancellable background L0->L1
// compaction and eager ColumnAssetGC worker attached to a Collection.
type BackgroundColumnCompactionController struct {
	collection *Collection
	cfg        BackgroundColumnCompactionConfig

	ctx    context.Context
	cancel context.CancelFunc
	wakeCh chan struct{}
	doneCh chan struct{}

	stopOnce        sync.Once
	unregisterClose func()

	mu                    sync.Mutex
	running               bool
	cycles                uint64
	compactionsPerformed  uint64
	rowsCompacted         uint64
	gcRuns                uint64
	segmentsDeleted       uint64
	bytesReclaimed        uint64
	pendingSupersededRefs []ColumnAssetRef
	lastErr               error
}

// StartBackgroundColumnCompaction launches a clean, cancellable background
// worker that monitors uncompacted L0 column parts, merges them into L1 parts
// (recompressing MinLZ -> ZSTD under TieredMinLZToZSTD) once count >=
// L0CompactThresholdParts, and immediately runs eager ColumnAssetGC to reclaim
// superseded .tca segments once unpinned by active snapshots.
func (c *Collection) StartBackgroundColumnCompaction(
	ctx context.Context,
	cfg BackgroundColumnCompactionConfig,
) (*BackgroundColumnCompactionController, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	meta := c.currentMeta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
		return nil, errors.New("collections: background column compaction requires enabled column_store")
	}
	if cfg.L0CompactThresholdParts <= 0 {
		cfg.L0CompactThresholdParts = DefaultL0CompactThresholdParts
	}
	if cfg.TargetMergedPartRows <= 0 {
		cfg.TargetMergedPartRows = DefaultTargetMergedPartRows
	}
	if cfg.MaxWindowsPerCommit <= 0 {
		cfg.MaxWindowsPerCommit = DefaultMaxInsertOnlyMergeWindowsPerCommit
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultBackgroundColumnCompactionPollInterval
	}
	if cfg.TypedColumnCompression == "" && meta.Options.ColumnStore.CompressionPolicy == ColumnStoreTieredCompression {
		cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionZSTD
	}
	if ctx == nil {
		ctx = context.Background()
	}

	workerCtx, cancel := context.WithCancel(ctx)
	ctrl := &BackgroundColumnCompactionController{
		collection: c,
		cfg:        cfg,
		ctx:        workerCtx,
		cancel:     cancel,
		wakeCh:     make(chan struct{}, 1),
		doneCh:     make(chan struct{}),
		running:    true,
	}
	if prev, loaded := columnStoreBgWorkers.Swap(c, ctrl); loaded && prev != nil {
		prev.(*BackgroundColumnCompactionController).Stop()
	}
	ctrl.unregisterClose = c.db.RegisterCloseHookBefore(func() error {
		ctrl.Stop()
		return nil
	})

	go ctrl.run()
	return ctrl, nil
}

// Trigger wakes the background compaction worker immediately without blocking.
func (ctrl *BackgroundColumnCompactionController) Trigger() {
	if ctrl == nil {
		return
	}
	select {
	case ctrl.wakeCh <- struct{}{}:
	default:
	}
}

// Stop cancels the background compaction worker and waits for it to exit.
// Stop is idempotent and safe to call multiple times.
func (ctrl *BackgroundColumnCompactionController) Stop() {
	if ctrl == nil {
		return
	}
	ctrl.stopOnce.Do(func() {
		ctrl.cancel()
		<-ctrl.doneCh
		if ctrl.unregisterClose != nil {
			ctrl.unregisterClose()
		}
		columnStoreBgWorkers.CompareAndDelete(ctrl.collection, ctrl)
	})
}

// Stats returns a thread-safe snapshot of background compaction telemetry.
func (ctrl *BackgroundColumnCompactionController) Stats() BackgroundColumnCompactionStats {
	if ctrl == nil {
		return BackgroundColumnCompactionStats{}
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	return BackgroundColumnCompactionStats{
		Running:               ctrl.running,
		Cycles:                ctrl.cycles,
		CompactionsPerformed:  ctrl.compactionsPerformed,
		RowsCompacted:         ctrl.rowsCompacted,
		GCRuns:                ctrl.gcRuns,
		SegmentsDeleted:       ctrl.segmentsDeleted,
		BytesReclaimed:        ctrl.bytesReclaimed,
		PendingSupersededRefs: len(ctrl.pendingSupersededRefs),
		LastError:             ctrl.lastErr,
	}
}

func (ctrl *BackgroundColumnCompactionController) run() {
	defer func() {
		ctrl.mu.Lock()
		ctrl.running = false
		ctrl.mu.Unlock()
		close(ctrl.doneCh)
	}()

	ticker := time.NewTicker(ctrl.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctrl.ctx.Done():
			return
		case <-ctrl.wakeCh:
		case <-ticker.C:
		}
		if ctrl.ctx.Err() != nil {
			return
		}
		ctrl.runCycle()
	}
}

func (ctrl *BackgroundColumnCompactionController) runCycle() {
	c := ctrl.collection
	if c == nil || c.db == nil || c.db.IsClosing() {
		return
	}

	uncompacted, hasMutations, err := c.countUncompactedL0Generations(ctrl.ctx, ctrl.cfg.TargetMergedPartRows, ctrl.cfg.TypedColumnCompression)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, backenddb.ErrClosed) {
			return
		}
		// Manifest may not exist yet before the first insert.
		return
	}

	ctrl.mu.Lock()
	pendingCount := len(ctrl.pendingSupersededRefs)
	ctrl.mu.Unlock()

	shouldCompact := hasMutations || uncompacted >= ctrl.cfg.L0CompactThresholdParts
	if !shouldCompact && (ctrl.cfg.DisableEagerGC || pendingCount == 0) {
		return
	}

	cycle := BackgroundColumnCompactionCycleStats{
		UncompactedPartsBefore: uncompacted,
	}

	if shouldCompact {
		compactStats, err := c.ColumnStoreCompact(ctrl.ctx, ColumnStoreCompactOptions{
			ReadIntegrity:          ctrl.cfg.ReadIntegrity,
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   ctrl.cfg.TargetMergedPartRows,
			MaxWindowsPerCommit:    ctrl.cfg.MaxWindowsPerCommit,
			TypedColumnCompression: ctrl.cfg.TypedColumnCompression,
		})
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, backenddb.ErrClosed) {
				return
			}
			cycle.Err = err
			ctrl.recordCycle(cycle, nil)
			return
		}
		cycle.CompactStats = compactStats
		if compactStats.Compacted && len(compactStats.SupersededRefs) > 0 {
			ctrl.appendPendingSupersededRefs(compactStats.SupersededRefs)
		}
	}

	if !ctrl.cfg.DisableEagerGC {
		candidates := ctrl.snapshotPendingSupersededRefs()
		if len(candidates) > 0 {
			gcStats, remaining, gcErr := c.reclaimSupersededColumnAssetsEager(ctrl.ctx, candidates)
			cycle.GCStats = gcStats
			if gcErr != nil && !errors.Is(gcErr, context.Canceled) && !errors.Is(gcErr, context.DeadlineExceeded) && !errors.Is(gcErr, backenddb.ErrClosed) {
				cycle.Err = gcErr
			}
			ctrl.replacePendingSupersededRefs(candidates, remaining)
		}
	}

	ctrl.recordCycle(cycle, nil)
	if ctrl.cfg.OnCycleComplete != nil {
		ctrl.cfg.OnCycleComplete(cycle)
	}
}

func (ctrl *BackgroundColumnCompactionController) appendPendingSupersededRefs(refs []ColumnAssetRef) {
	if len(refs) == 0 {
		return
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	seen := make(map[ColumnAssetRef]struct{}, len(ctrl.pendingSupersededRefs)+len(refs))
	for _, r := range ctrl.pendingSupersededRefs {
		seen[r] = struct{}{}
	}
	for _, r := range refs {
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		ctrl.pendingSupersededRefs = append(ctrl.pendingSupersededRefs, r)
	}
}

func (ctrl *BackgroundColumnCompactionController) snapshotPendingSupersededRefs() []ColumnAssetRef {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if len(ctrl.pendingSupersededRefs) == 0 {
		return nil
	}
	out := make([]ColumnAssetRef, len(ctrl.pendingSupersededRefs))
	copy(out, ctrl.pendingSupersededRefs)
	return out
}

func (ctrl *BackgroundColumnCompactionController) replacePendingSupersededRefs(attempted, remaining []ColumnAssetRef) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	attemptedSet := make(map[ColumnAssetRef]struct{}, len(attempted))
	for _, r := range attempted {
		attemptedSet[r] = struct{}{}
	}
	next := make([]ColumnAssetRef, 0, len(remaining))
	seen := make(map[ColumnAssetRef]struct{}, len(remaining))
	for _, r := range remaining {
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		next = append(next, r)
	}
	// Preserve any newer refs appended concurrently while GC was running.
	for _, r := range ctrl.pendingSupersededRefs {
		if _, wasAttempted := attemptedSet[r]; wasAttempted {
			continue
		}
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		next = append(next, r)
	}
	ctrl.pendingSupersededRefs = next
}

func (ctrl *BackgroundColumnCompactionController) recordCycle(cycle BackgroundColumnCompactionCycleStats, _ []ColumnAssetRef) {
	ctrl.mu.Lock()
	ctrl.cycles++
	if cycle.CompactStats.Compacted {
		ctrl.compactionsPerformed++
		ctrl.rowsCompacted += uint64(cycle.CompactStats.RowsCompacted)
	}
	if cycle.GCStats.SegmentsDeleted > 0 || cycle.GCStats.SegmentsEligible > 0 || cycle.GCStats.SegmentsRetained > 0 {
		ctrl.gcRuns++
		ctrl.segmentsDeleted += uint64(cycle.GCStats.SegmentsDeleted)
		ctrl.bytesReclaimed += uint64(cycle.GCStats.BytesDeleted)
	}
	if cycle.Err != nil {
		ctrl.lastErr = cycle.Err
	}
	ctrl.mu.Unlock()
}

func (c *Collection) countUncompactedL0Generations(ctx context.Context, targetRows int, targetCodec ColumnStoreTypedColumnCompression) (int, bool, error) {
	state, closeState, err := c.loadColumnStoreCompactionState(ctx)
	if closeState != nil {
		defer closeState()
	}
	if err != nil {
		return 0, false, err
	}
	if state.cfg.PhysicalMutationParts > 0 {
		return 0, true, nil
	}
	if targetRows <= 0 {
		targetRows = DefaultTargetMergedPartRows
	}
	var wantComp typedcolumn.Compression
	checkCodec := false
	if targetCodec != "" && columnStoreHasTypedColumnPartOwners(state.cfg) {
		if targetCodec == ColumnStoreTypedColumnCompressionZSTD {
			wantComp = typedcolumn.CompressionZSTD
			checkCodec = true
		} else if parsed, parseErr := parseColumnStoreTypedColumnCompression("typed_column_compression", targetCodec); parseErr == nil {
			wantComp = parsed
			checkCodec = true
		}
	}

	genRows := make(map[uint64]int)
	typedRefByGen := make(map[uint64]ColumnAssetRef)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return 0, false, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			return 0, true, nil
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
			genRows[part.AssetRef.Generation] += part.Rows
		} else if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
			typedRefByGen[part.AssetRef.Generation] = part.AssetRef
		}
	}

	var readCache columnPhysicalAssetReadCache
	var readCacheOpen bool
	defer func() {
		if readCacheOpen {
			_ = readCache.close()
		}
	}()

	uncompacted := 0
	for gen, rows := range genRows {
		if rows <= 0 {
			continue
		}
		if rows < targetRows {
			uncompacted++
			continue
		}
		if checkCodec {
			ref, ok := typedRefByGen[gen]
			if !ok {
				continue
			}
			if !readCacheOpen {
				readCache, err = newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
				if err != nil {
					return 0, false, err
				}
				readCache.operationLocal = c.nativeOperationLocalReads
				readCacheOpen = true
			}
			needsRecomp, err := typedColumnPartNeedsCodecRecompress(&readCache, ref, wantComp)
			if err != nil {
				return 0, false, err
			}
			if needsRecomp {
				uncompacted++
			}
		}
	}
	return uncompacted, false, nil
}

func typedColumnPartNeedsCodecRecompress(readCache *columnPhysicalAssetReadCache, ref ColumnAssetRef, want typedcolumn.Compression) (bool, error) {
	header, err := readCache.readRange(ref, 0, typedcolumn.ColumnPartImageManifestHeaderBytes)
	if err != nil {
		return false, err
	}
	manifestBytes, err := typedcolumn.ColumnPartImageManifestLength(header)
	if err != nil {
		return false, err
	}
	logicalLen := int(ref.Length)
	if columnAssetIsEncryptedOnDisk(readCache.rootDir, ref) {
		logicalLen = int(ref.Length - columnAssetEncryptedOverhead)
	}
	if manifestBytes > logicalLen {
		return false, fmt.Errorf("collections: typed-column part manifest bytes=%d exceed ref length=%d", manifestBytes, logicalLen)
	}
	manifest := header
	if manifestBytes > len(header) {
		manifest, err = readCache.readRange(ref, 0, int64(manifestBytes))
		if err != nil {
			return false, err
		}
	}
	image, err := typedcolumn.ParseColumnPartImageManifest(manifest, logicalLen)
	if err != nil {
		return false, err
	}
	for _, section := range image.Sections {
		if section.Kind == typedcolumn.ColumnPartImageSectionColumnData && section.Compression != want {
			return true, nil
		}
	}
	return false, nil
}

func (c *Collection) reclaimSupersededColumnAssetsEager(ctx context.Context, candidates []ColumnAssetRef) (ColumnAssetGCStats, []ColumnAssetRef, error) {
	if len(candidates) == 0 {
		return ColumnAssetGCStats{}, nil, nil
	}
	allCandidates := append([]ColumnAssetRef(nil), candidates...)

	// Evacuate any mixed segments holding both live and superseded refs so
	// superseded .tca segments become wholly reclaimable.
	rwStats, rwErr := c.ColumnAssetRewrite(ctx, ColumnAssetRewriteOptions{
		CandidateRefs: allCandidates,
	})
	if rwErr == nil && len(rwStats.SupersededRefs) > 0 {
		allCandidates = append(allCandidates, rwStats.SupersededRefs...)
	}

	// Converge the fallback durable root slot so unpinned superseded segments
	// are eligible for immediate reclamation rather than waiting on a future write.
	if c.db != nil && c.db.CommandWALEnabled() {
		_ = c.db.CheckpointAndConvergeCommandWAL()
	}

	if !rootpublication.StableRelativeNamespaceSupported() {
		dryStats, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			DryRun:        true,
			CandidateRefs: allCandidates,
		})
		return dryStats, nil, err
	}

	gcStats, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		SegmentDetails: true,
		CandidateRefs:  allCandidates,
	})
	if err != nil {
		if errors.Is(err, ErrColumnAssetGCPlanStale) || errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
			// Concurrent writer or reader changed the frontier; retry next cycle.
			return gcStats, allCandidates, nil
		}
		if errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			return gcStats, nil, nil
		}
		return gcStats, allCandidates, err
	}

	// Retain only candidates whose segment was still protected/mixed on disk
	// (e.g. pinned by an active reader snapshot) so they are reclaimed as soon
	// as the snapshot closes, without retrying already-deleted segments.
	retainedFileIDs := make(map[uint32]struct{})
	for _, seg := range gcStats.Plan.SegmentEntries {
		if seg.Status == ColumnAssetReachabilitySegmentReclaimable && gcStats.SegmentsDeleted >= gcStats.SegmentsEligible {
			continue
		}
		retainedFileIDs[seg.FileID] = struct{}{}
	}
	var remaining []ColumnAssetRef
	for _, ref := range allCandidates {
		if _, stillOnDisk := retainedFileIDs[ref.FileID]; stillOnDisk {
			remaining = append(remaining, ref)
		}
	}
	return gcStats, remaining, nil
}
