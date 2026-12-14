package main

import (
	"bytes"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/kvstore"
)

type mockRecordingDB struct {
	name string

	mu   sync.RWMutex
	data map[string][]byte

	// Phase tracking
	writesTotal  atomic.Int64
	overwrites   atomic.Int64
	getHits      atomic.Int64
	getMisses    atomic.Int64
	iterKeyCalls atomic.Int64
	iterValCalls atomic.Int64

	// Batch API tracking
	batchNewCount         atomic.Int64
	batchNewWithSizeCount atomic.Int64
	batchSetCount         atomic.Int64
	batchSetViewCount     atomic.Int64
	batchResetCount       atomic.Int64
	batchCommitCount      atomic.Int64
	batchCloseCount       atomic.Int64
}

func newMockRecordingDB(name string) *mockRecordingDB {
	return &mockRecordingDB{
		name: name,
		data: make(map[string][]byte),
	}
}

func (m *mockRecordingDB) Name() string { return m.name }
func (m *mockRecordingDB) Close() error { return nil }

func (m *mockRecordingDB) Get(key []byte) ([]byte, error) {
	m.mu.RLock()
	v, ok := m.data[string(key)]
	m.mu.RUnlock()
	if !ok {
		m.getMisses.Add(1)
		return nil, nil
	}
	m.getHits.Add(1)
	return append([]byte(nil), v...), nil
}

func (m *mockRecordingDB) GetAppend(key, dst []byte) ([]byte, error) {
	m.mu.RLock()
	v, ok := m.data[string(key)]
	m.mu.RUnlock()
	if !ok {
		m.getMisses.Add(1)
		return nil, nil
	}
	m.getHits.Add(1)
	return append(dst, v...), nil
}

func (m *mockRecordingDB) Set(key, value []byte) error {
	m.mu.Lock()
	if _, exists := m.data[string(key)]; exists {
		m.overwrites.Add(1)
	}
	m.data[string(key)] = append([]byte(nil), value...)
	m.mu.Unlock()
	m.writesTotal.Add(1)
	return nil
}

func (m *mockRecordingDB) Delete(key []byte) error {
	m.mu.Lock()
	delete(m.data, string(key))
	m.mu.Unlock()
	return nil
}

func (m *mockRecordingDB) GetManyView(keys [][]byte, fn kvstore.MultiGetViewFunc) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i, k := range keys {
		v, ok := m.data[string(k)]
		if ok {
			m.getHits.Add(1)
			if err := fn(i, k, v, true); err != nil {
				return err
			}
		} else {
			m.getMisses.Add(1)
			if err := fn(i, k, nil, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *mockRecordingDB) AcquireReadSnapshot() (kvstore.ReadSnapshot, error) {
	return &mockReadSnapshot{db: m}, nil
}

type mockReadSnapshot struct {
	db *mockRecordingDB
}

func (s *mockReadSnapshot) Get(key []byte) ([]byte, error) { return s.db.Get(key) }
func (s *mockReadSnapshot) GetAppend(key, dst []byte) ([]byte, error) {
	return s.db.GetAppend(key, dst)
}
func (s *mockReadSnapshot) Close() error { return nil }

func (m *mockRecordingDB) NewBatch() (kvstore.Batch, error) {
	m.batchNewCount.Add(1)
	return &mockRecordingBatch{db: m}, nil
}

func (m *mockRecordingDB) NewBatchWithSize(size int) (kvstore.Batch, error) {
	m.batchNewWithSizeCount.Add(1)
	return &mockRecordingBatch{db: m, ops: make([]mockBatchOp, 0, size)}, nil
}

type mockBatchOp struct {
	key []byte
	val []byte
	del bool
}

type mockRecordingBatch struct {
	db  *mockRecordingDB
	ops []mockBatchOp
}

func (b *mockRecordingBatch) Set(key, value []byte) error {
	b.db.batchSetCount.Add(1)
	b.ops = append(b.ops, mockBatchOp{
		key: append([]byte(nil), key...),
		val: append([]byte(nil), value...),
	})
	return nil
}

func (b *mockRecordingBatch) SetView(key, value []byte) error {
	b.db.batchSetViewCount.Add(1)
	b.ops = append(b.ops, mockBatchOp{
		key: append([]byte(nil), key...),
		val: append([]byte(nil), value...),
	})
	return nil
}

func (b *mockRecordingBatch) Delete(key []byte) error {
	b.ops = append(b.ops, mockBatchOp{
		key: append([]byte(nil), key...),
		del: true,
	})
	return nil
}

func (b *mockRecordingBatch) Reset() {
	b.db.batchResetCount.Add(1)
	b.ops = b.ops[:0]
}

func (b *mockRecordingBatch) Commit() error {
	b.db.batchCommitCount.Add(1)
	b.db.mu.Lock()
	for _, op := range b.ops {
		if op.del {
			delete(b.db.data, string(op.key))
		} else {
			if _, exists := b.db.data[string(op.key)]; exists {
				b.db.overwrites.Add(1)
			}
			b.db.data[string(op.key)] = op.val
			b.db.writesTotal.Add(1)
		}
	}
	b.db.mu.Unlock()
	return nil
}

func (b *mockRecordingBatch) CommitSync() error { return b.Commit() }
func (b *mockRecordingBatch) Close() error {
	b.db.batchCloseCount.Add(1)
	return nil
}

type mockKV struct {
	k []byte
	v []byte
}

type mockIterator struct {
	db    *mockRecordingDB
	items []mockKV
	idx   int
}

func (it *mockIterator) Valid() bool { return it.idx >= 0 && it.idx < len(it.items) }
func (it *mockIterator) Next()       { it.idx++ }
func (it *mockIterator) Key() []byte {
	it.db.iterKeyCalls.Add(1)
	return it.items[it.idx].k
}
func (it *mockIterator) Value() []byte {
	it.db.iterValCalls.Add(1)
	return it.items[it.idx].v
}
func (it *mockIterator) KeyCopy(dst []byte) []byte {
	return append(dst, it.Key()...)
}
func (it *mockIterator) ValueCopy(dst []byte) []byte {
	return append(dst, it.Value()...)
}
func (it *mockIterator) Error() error { return nil }
func (it *mockIterator) Close() error { return nil }

func (m *mockRecordingDB) Iterator(start, end []byte) (kvstore.Iterator, error) {
	m.mu.RLock()
	items := make([]mockKV, 0, len(m.data))
	for k, v := range m.data {
		kb := []byte(k)
		if start != nil && bytes.Compare(kb, start) < 0 {
			continue
		}
		if end != nil && bytes.Compare(kb, end) >= 0 {
			continue
		}
		items = append(items, mockKV{k: kb, v: v})
	}
	m.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool {
		return bytes.Compare(items[i].k, items[j].k) < 0
	})
	return &mockIterator{db: m, items: items}, nil
}

func (m *mockRecordingDB) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	it, err := m.Iterator(start, end)
	if err != nil {
		return nil, err
	}
	mi := it.(*mockIterator)
	for i, j := 0, len(mi.items)-1; i < j; i, j = i+1, j-1 {
		mi.items[i], mi.items[j] = mi.items[j], mi.items[i]
	}
	return mi, nil
}

func registerMockDBForTest(t *testing.T, name string) *mockRecordingDB {
	t.Helper()
	mock := newMockRecordingDB(name)
	orig := dbFactories
	copied := make(map[string]DBFactory, len(orig)+1)
	for k, v := range orig {
		copied[k] = v
	}
	copied[name] = func(string) (kvstore.DB, error) {
		return mock, nil
	}
	dbFactories = copied
	t.Cleanup(func() {
		dbFactories = orig
	})
	return mock
}

func TestReadKeyOracle_FourRegimesAndOverride(t *testing.T) {
	const dbName = "mock_oracle_regimes"
	registerMockDBForTest(t, dbName)

	run, err := runBenchmark(BenchConfig{
		Keys:         1000,
		ValueSize:    64,
		BatchSize:    200,
		RangeQueries: 10,
		RangeSpan:    10,
		DBsArg:       dbName,
		TestsArg:     "batch_random,batch_write,random_read,random_read_mixed,random_read_low_hit,random_read_miss",
		SeedUsed:     42,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	checkRegime := func(testName string, wantTarget float64, tol float64) {
		t.Helper()
		rep, ok := run.ReadHitReports[testName][dbName]
		if !ok {
			t.Fatalf("missing ReadHitReports[%q][%q]", testName, dbName)
		}
		if math.Abs(rep.TargetHitRate-wantTarget) > 1e-9 {
			t.Fatalf("%s target=%v, want %v", testName, rep.TargetHitRate, wantTarget)
		}
		if rep.Hits+rep.Misses != 1000 {
			t.Fatalf("%s hits+misses=%d, want 1000", testName, rep.Hits+rep.Misses)
		}
		if wantTarget == 1.0 && rep.Misses != 0 {
			t.Fatalf("%s had %d misses, want 0", testName, rep.Misses)
		}
		if wantTarget == 0.0 && rep.Hits != 0 {
			t.Fatalf("%s had %d hits, want 0", testName, rep.Hits)
		}
		if math.Abs(rep.HitRate-wantTarget) > tol {
			t.Fatalf("%s hit_rate=%.4f (hits=%d misses=%d), want %.4f±%.4f", testName, rep.HitRate, rep.Hits, rep.Misses, wantTarget, tol)
		}
	}

	checkRegime("random_read", 1.0, 0.0)
	checkRegime("random_read_mixed", 0.50, 0.06)
	checkRegime("random_read_low_hit", 0.10, 0.05)
	checkRegime("random_read_miss", 0.0, 0.0)

	// Override with -read-hit-rate=0.25 across random_read, parallel, snapshot, batch.
	const dbOverride = "mock_oracle_override"
	registerMockDBForTest(t, dbOverride)
	run2, err := runBenchmark(BenchConfig{
		Keys:           1000,
		ValueSize:      64,
		BatchSize:      200,
		ReadWorkers:    2,
		ReadHitRate:    0.25,
		ReadHitRateSet: true,
		DBsArg:         dbOverride,
		TestsArg:       "batch_write,random_read,random_read_parallel,random_read_parallel_acquire_snapshot,random_read_batch",
		SeedUsed:       99,
	})
	if err != nil {
		t.Fatalf("runBenchmark override: %v", err)
	}
	for _, tn := range []string{"random_read", "random_read_parallel", "random_read_parallel_acquire_snapshot", "random_read_batch"} {
		rep, ok := run2.ReadHitReports[tn][dbOverride]
		if !ok {
			t.Fatalf("missing ReadHitReports[%q][%q]", tn, dbOverride)
		}
		if math.Abs(rep.HitRate-0.25) > 0.06 {
			t.Fatalf("%s override hit_rate=%.4f, want 0.25±0.06", tn, rep.HitRate)
		}
	}
}

func TestReadKeyOracle_MissKeyInDistributionAllShapes(t *testing.T) {
	shapes := []string{"varlen_mixed", "varlen_wide", "hex32", "be8", "be8_prefix4"}
	for _, shapeName := range shapes {
		shape, err := parseBenchKeyShape(shapeName)
		if err != nil {
			t.Fatalf("parseBenchKeyShape(%q): %v", shapeName, err)
		}

		// 1. Dense sequential interval only: [0, 1000)
		denseOracle := newReadKeyOracle(shape, 1000, 123)
		denseOracle.addInterval(0, 1000)
		liveSet := make(map[string]struct{}, 1000)
		var minLive, maxLive []byte
		for id := uint64(0); id < 1000; id++ {
			k := string(shape.appendEncode(nil, id))
			liveSet[k] = struct{}{}
			if minLive == nil || bytes.Compare([]byte(k), minLive) < 0 {
				minLive = []byte(k)
			}
			if maxLive == nil || bytes.Compare([]byte(k), maxLive) > 0 {
				maxLive = []byte(k)
			}
		}
		rng := rand.New(rand.NewSource(7))
		distinctMisses := make(map[string]struct{})
		for i := 0; i < 200; i++ {
			mk := denseOracle.missKey(nil, rng)
			if _, isLive := liveSet[string(mk)]; isLive {
				t.Fatalf("shape=%s dense missKey collided with live key %q", shapeName, mk)
			}
			distinctMisses[string(mk)] = struct{}{}
			if shape == benchKeyShapeVarlenMixed || shape == benchKeyShapeVarlenWide || shape == benchKeyShapeHex32 {
				if mk[len(mk)-1] != '!' {
					t.Fatalf("shape=%s dense missKey %q does not end with '!'", shapeName, mk)
				}
				if bytes.Compare(mk, minLive) <= 0 {
					t.Fatalf("shape=%s dense missKey %q not > minLive %q", shapeName, mk, minLive)
				}
			}
		}
		if len(distinctMisses) < 50 {
			t.Fatalf("shape=%s dense missKey collapsed to %d distinct keys", shapeName, len(distinctMisses))
		}

		// 2. Sparse random domain: [2000, 12000)
		sparseOracle := newReadKeyOracle(shape, 1000, 123)
		sparseOracle.addSparseRandom("batch_random", 2000, 10000, 1000)
		distinctSparse := make(map[string]struct{})
		for i := 0; i < 200; i++ {
			mk := sparseOracle.missKey(nil, rng)
			distinctSparse[string(mk)] = struct{}{}
		}
		if len(distinctSparse) < 50 {
			t.Fatalf("shape=%s sparse missKey collapsed to %d distinct keys", shapeName, len(distinctSparse))
		}
	}
}

func TestKeyspaceDisjoint_BatchRandomAndBatchWrite(t *testing.T) {
	const dbDisjoint = "mock_disjoint"
	mockDisjoint := registerMockDBForTest(t, dbDisjoint)

	// Measure unique keys from batch_random alone first.
	const dbRandOnly = "mock_rand_only"
	mockRandOnly := registerMockDBForTest(t, dbRandOnly)
	if _, err := runBenchmark(BenchConfig{
		Keys:      500,
		ValueSize: 32,
		BatchSize: 100,
		DBsArg:    dbRandOnly,
		TestsArg:  "batch_random",
		SeedUsed:  7,
	}); err != nil {
		t.Fatalf("batch_random only: %v", err)
	}
	randUnique := len(mockRandOnly.data)

	// Now run batch_random + batch_write with default disjoint keyspaces.
	if _, err := runBenchmark(BenchConfig{
		Keys:      500,
		ValueSize: 32,
		BatchSize: 100,
		DBsArg:    dbDisjoint,
		TestsArg:  "batch_random,batch_write",
		SeedUsed:  7,
	}); err != nil {
		t.Fatalf("disjoint batch_random,batch_write: %v", err)
	}
	if got, want := len(mockDisjoint.data), randUnique+500; got != want {
		t.Fatalf("disjoint total unique keys = %d, want %d (batch_random=%d + batch_write=500)", got, want, randUnique)
	}
}

func TestPrefixScan_ReadsValuesAndKeysOnlySkipsValues(t *testing.T) {
	const dbVal = "mock_prefix_val"
	mockVal := registerMockDBForTest(t, dbVal)
	if _, err := runBenchmark(BenchConfig{
		Keys:         200,
		ValueSize:    32,
		BatchSize:    50,
		RangeQueries: 10,
		RangeSpan:    10,
		DBsArg:       dbVal,
		TestsArg:     "batch_write,prefix_scan",
		SeedUsed:     1,
	}); err != nil {
		t.Fatalf("prefix_scan: %v", err)
	}
	if mockVal.iterKeyCalls.Load() == 0 {
		t.Fatalf("prefix_scan: expected iter.Key() calls > 0")
	}
	if mockVal.iterValCalls.Load() != mockVal.iterKeyCalls.Load() {
		t.Fatalf("prefix_scan: iter.Value() calls=%d != iter.Key() calls=%d", mockVal.iterValCalls.Load(), mockVal.iterKeyCalls.Load())
	}

	const dbKeysOnly = "mock_prefix_keys_only"
	mockKeysOnly := registerMockDBForTest(t, dbKeysOnly)
	if _, err := runBenchmark(BenchConfig{
		Keys:         200,
		ValueSize:    32,
		BatchSize:    50,
		RangeQueries: 10,
		RangeSpan:    10,
		DBsArg:       dbKeysOnly,
		TestsArg:     "batch_write,prefix_scan_keys_only",
		SeedUsed:     1,
	}); err != nil {
		t.Fatalf("prefix_scan_keys_only: %v", err)
	}
	if mockKeysOnly.iterKeyCalls.Load() == 0 {
		t.Fatalf("prefix_scan_keys_only: expected iter.Key() calls > 0")
	}
	if mockKeysOnly.iterValCalls.Load() != 0 {
		t.Fatalf("prefix_scan_keys_only: expected iter.Value() calls=0, got %d", mockKeysOnly.iterValCalls.Load())
	}

	// Verify >=200ms / >=2000 query floor when -range-queries is unset and -keys >= 100_000.
	minQ, minDur := effectivePrefixScanFloor(BenchConfig{
		Keys:                 100_000,
		RangeQueries:         200,
		RangeQueriesExplicit: false,
	})
	if minQ < 2000 || minDur < 200*time.Millisecond {
		t.Fatalf("effectivePrefixScanFloor(unset, 100k) = (%d, %v), want (>=2000, >=200ms)", minQ, minDur)
	}
	expQ, expDur := effectivePrefixScanFloor(BenchConfig{
		Keys:                 100_000,
		RangeQueries:         200,
		RangeQueriesExplicit: true,
	})
	if expQ != 200 || expDur != 0 {
		t.Fatalf("effectivePrefixScanFloor(explicit, 100k) = (%d, %v), want (200, 0)", expQ, expDur)
	}
}

func TestBatchRandom_UsesNewBatchWithSizeSetViewReset(t *testing.T) {
	const dbName = "mock_batch_random_api"
	mock := registerMockDBForTest(t, dbName)
	if _, err := runBenchmark(BenchConfig{
		Keys:      500,
		ValueSize: 32,
		BatchSize: 100,
		DBsArg:    dbName,
		TestsArg:  "batch_random",
		SeedUsed:  1,
	}); err != nil {
		t.Fatalf("batch_random: %v", err)
	}
	if got := mock.batchNewWithSizeCount.Load(); got != 1 {
		t.Fatalf("batch_random NewBatchWithSize calls=%d, want 1", got)
	}
	if got := mock.batchNewCount.Load(); got != 0 {
		t.Fatalf("batch_random NewBatch calls=%d, want 0", got)
	}
	if got := mock.batchSetViewCount.Load(); got != 500 {
		t.Fatalf("batch_random SetView calls=%d, want 500", got)
	}
	if got := mock.batchSetCount.Load(); got != 0 {
		t.Fatalf("batch_random Set calls=%d, want 0", got)
	}
	if got := mock.batchResetCount.Load(); got != 4 {
		t.Fatalf("batch_random Reset calls=%d, want 4", got)
	}
	if got := mock.batchCloseCount.Load(); got != 1 {
		t.Fatalf("batch_random Close calls=%d, want 1", got)
	}
}

func TestValuePattern_UniqueAndDefaultPoolSizePreserved(t *testing.T) {
	pool, err := makeWriteValuePool(1, "repeat_tail64", 256, 0)
	if err != nil {
		t.Fatalf("makeWriteValuePool: %v", err)
	}
	if len(pool) != defaultWriteValuePoolSize {
		t.Fatalf("poolSize=0 resolved to %d, want %d", len(pool), defaultWriteValuePoolSize)
	}

	src, err := newWriteValueSource(1, "repeat_tail64", 256, 0, true)
	if err != nil {
		t.Fatalf("newWriteValueSource(unique=true): %v", err)
	}
	seenTails := make(map[string]struct{}, 2500)
	for i := 0; i < 2500; i++ {
		v := src.valueFor(uint64(i), nil)
		if len(v) != 256 {
			t.Fatalf("valueFor(%d) len=%d, want 256", i, len(v))
		}
		seenTails[string(v[len(v)-64:])] = struct{}{}
	}
	if len(seenTails) != 2500 {
		t.Fatalf("val-unique generated only %d distinct tails out of 2500", len(seenTails))
	}

	banner := formatValuePoolBanner("repeat_tail64", 256, 0, false, benchKeyShapeVarlenMixed)
	if !strings.Contains(banner, "2048") || !strings.Contains(banner, "32 KiB") || !strings.Contains(banner, "entropy") {
		t.Fatalf("unexpected value pool banner: %q", banner)
	}
}

type mockNoBatchDB struct {
	name string
	mu   sync.RWMutex
	data map[string][]byte
}

func (m *mockNoBatchDB) Name() string { return m.name }
func (m *mockNoBatchDB) Close() error { return nil }
func (m *mockNoBatchDB) Get(key []byte) ([]byte, error) {
	m.mu.RLock()
	v, ok := m.data[string(key)]
	m.mu.RUnlock()
	if !ok {
		return nil, nil
	}
	if v == nil {
		return []byte{}, nil
	}
	return append([]byte(nil), v...), nil
}
func (m *mockNoBatchDB) Set(key, value []byte) error {
	m.mu.Lock()
	m.data[string(key)] = append([]byte(nil), value...)
	m.mu.Unlock()
	return nil
}
func (m *mockNoBatchDB) Delete(key []byte) error {
	m.mu.Lock()
	delete(m.data, string(key))
	m.mu.Unlock()
	return nil
}

type mockNilEmptyGetWithHasDB struct {
	name string
	mu   sync.RWMutex
	data map[string][]byte
}

func (m *mockNilEmptyGetWithHasDB) Name() string { return m.name }
func (m *mockNilEmptyGetWithHasDB) Close() error { return nil }
func (m *mockNilEmptyGetWithHasDB) Get(key []byte) ([]byte, error) {
	m.mu.RLock()
	v, ok := m.data[string(key)]
	m.mu.RUnlock()
	if !ok {
		return nil, nil
	}
	// Deliberately mimics append([]byte(nil), v...) returning nil for empty values.
	return append([]byte(nil), v...), nil
}
func (m *mockNilEmptyGetWithHasDB) Has(key []byte) (bool, error) {
	m.mu.RLock()
	_, ok := m.data[string(key)]
	m.mu.RUnlock()
	return ok, nil
}
func (m *mockNilEmptyGetWithHasDB) Set(key, value []byte) error {
	m.mu.Lock()
	m.data[string(key)] = append([]byte(nil), value...)
	m.mu.Unlock()
	return nil
}
func (m *mockNilEmptyGetWithHasDB) Delete(key []byte) error {
	m.mu.Lock()
	delete(m.data, string(key))
	m.mu.Unlock()
	return nil
}

func TestReadKeyOracle_PerDBIsolationOnSkippedWritePhase(t *testing.T) {
	const dbNoBatch = "mock_no_batch_oracle"
	const dbWithBatch = "mock_with_batch_oracle"
	orig := dbFactories
	copied := make(map[string]DBFactory, len(orig)+2)
	for k, v := range orig {
		copied[k] = v
	}
	copied[dbNoBatch] = func(string) (kvstore.DB, error) {
		return &mockNoBatchDB{name: dbNoBatch, data: make(map[string][]byte)}, nil
	}
	copied[dbWithBatch] = func(string) (kvstore.DB, error) {
		return newMockRecordingDB(dbWithBatch), nil
	}
	dbFactories = copied
	t.Cleanup(func() { dbFactories = orig })

	run, err := runBenchmark(BenchConfig{
		Keys:      200,
		ValueSize: 32,
		BatchSize: 50,
		DBsArg:    dbNoBatch + "," + dbWithBatch,
		TestsArg:  "sequential_write,batch_write,batch_random,random_read,random_read_miss",
		SeedUsed:  17,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if !math.IsNaN(run.Results["batch_write"][dbNoBatch]) {
		t.Fatalf("expected batch_write NaN for non-batch DB, got %v", run.Results["batch_write"][dbNoBatch])
	}
	if !math.IsNaN(run.Results["batch_random"][dbNoBatch]) {
		t.Fatalf("expected batch_random NaN for non-batch DB, got %v", run.Results["batch_random"][dbNoBatch])
	}
	for _, dbName := range []string{dbNoBatch, dbWithBatch} {
		repHit := run.ReadHitReports["random_read"][dbName]
		if repHit.Hits != 200 || repHit.Misses != 0 {
			t.Fatalf("%s random_read = %+v, want 200 hits / 0 misses", dbName, repHit)
		}
		repMiss := run.ReadHitReports["random_read_miss"][dbName]
		if repMiss.Hits != 0 || repMiss.Misses != 200 {
			t.Fatalf("%s random_read_miss = %+v, want 0 hits / 200 misses", dbName, repMiss)
		}
	}
}

func TestReadKeyOracle_ZeroValueSizeHitsAndMisses(t *testing.T) {
	// 1. Real Pebble adapter with -valsize 0.
	runPebble, err := runBenchmark(BenchConfig{
		Keys:      20,
		ValueSize: 0,
		BatchSize: 10,
		DBsArg:    "pebble",
		TestsArg:  "random_read,random_read_miss",
		SeedUsed:  5,
	})
	if err != nil {
		t.Fatalf("pebble -valsize 0: %v", err)
	}
	if rep := runPebble.ReadHitReports["random_read"]["Pebble"]; rep.Hits != 20 || rep.Misses != 0 {
		t.Fatalf("pebble random_read (-valsize 0) = %+v, want 20 hits / 0 misses", rep)
	}
	if rep := runPebble.ReadHitReports["random_read_miss"]["Pebble"]; rep.Hits != 0 || rep.Misses != 20 {
		t.Fatalf("pebble random_read_miss (-valsize 0) = %+v, want 0 hits / 20 misses", rep)
	}

	// 2. Adapter returning (nil, nil) on empty value with kvstore.Haser fallback.
	const dbHas = "mock_nil_empty_has"
	orig := dbFactories
	copied := make(map[string]DBFactory, len(orig)+1)
	for k, v := range orig {
		copied[k] = v
	}
	copied[dbHas] = func(string) (kvstore.DB, error) {
		return &mockNilEmptyGetWithHasDB{name: dbHas, data: make(map[string][]byte)}, nil
	}
	dbFactories = copied
	t.Cleanup(func() { dbFactories = orig })

	runHas, err := runBenchmark(BenchConfig{
		Keys:      20,
		ValueSize: 0,
		BatchSize: 10,
		DBsArg:    dbHas,
		TestsArg:  "random_read,random_read_mixed,random_read_miss",
		SeedUsed:  11,
	})
	if err != nil {
		t.Fatalf("mock Has fallback -valsize 0: %v", err)
	}
	if rep := runHas.ReadHitReports["random_read"][dbHas]; rep.Hits != 20 || rep.Misses != 0 {
		t.Fatalf("mock Has random_read (-valsize 0) = %+v, want 20 hits / 0 misses", rep)
	}
	if rep := runHas.ReadHitReports["random_read_miss"][dbHas]; rep.Hits != 0 || rep.Misses != 20 {
		t.Fatalf("mock Has random_read_miss (-valsize 0) = %+v, want 0 hits / 20 misses", rep)
	}
}

func TestResolveReadHitRate_ExplicitMinusOneSentinel(t *testing.T) {
	cfg := BenchConfig{ReadHitRate: -1, ReadHitRateSet: true}
	for _, testName := range []string{"random_read", "random_read_parallel", "random_read_parallel_acquire_snapshot", "random_read_batch"} {
		got, err := resolveReadHitRate(cfg, testName)
		if err != nil {
			t.Fatalf("resolveReadHitRate(-1, %q) returned error: %v", testName, err)
		}
		if got != 1.0 {
			t.Fatalf("resolveReadHitRate(-1, %q) = %v, want 1.0", testName, got)
		}
	}
	if _, err := resolveReadHitRate(BenchConfig{ReadHitRate: -0.5, ReadHitRateSet: true}, "random_read"); err == nil {
		t.Fatalf("expected error for -read-hit-rate=-0.5")
	}
	if _, err := resolveReadHitRate(BenchConfig{ReadHitRate: 1.5, ReadHitRateSet: true}, "random_read"); err == nil {
		t.Fatalf("expected error for -read-hit-rate=1.5")
	}
}

func TestPrefixScan_RetargetsRelocatedBatchRandom(t *testing.T) {
	const dbVal = "mock_batch_random_prefix_val"
	mockVal := registerMockDBForTest(t, dbVal)
	runVal, err := runBenchmark(BenchConfig{
		Keys:         500,
		ValueSize:    32,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    100,
		DBsArg:       dbVal,
		TestsArg:     "batch_random,prefix_scan",
		SeedUsed:     13,
	})
	if err != nil {
		t.Fatalf("batch_random,prefix_scan: %v", err)
	}
	if ops := runVal.Results["prefix_scan"][dbVal]; math.IsNaN(ops) || ops <= 0 {
		t.Fatalf("expected prefix_scan ops/s > 0 after batch_random, got %v", ops)
	}
	if mockVal.iterKeyCalls.Load() == 0 || mockVal.iterValCalls.Load() != mockVal.iterKeyCalls.Load() {
		t.Fatalf("batch_random,prefix_scan: keyCalls=%d valCalls=%d, expected equal and > 0",
			mockVal.iterKeyCalls.Load(), mockVal.iterValCalls.Load())
	}

	const dbKeysOnly = "mock_batch_random_prefix_keys_only"
	mockKeysOnly := registerMockDBForTest(t, dbKeysOnly)
	runKeysOnly, err := runBenchmark(BenchConfig{
		Keys:         500,
		ValueSize:    32,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    100,
		DBsArg:       dbKeysOnly,
		TestsArg:     "batch_random,prefix_scan_keys_only",
		SeedUsed:     13,
	})
	if err != nil {
		t.Fatalf("batch_random,prefix_scan_keys_only: %v", err)
	}
	if ops := runKeysOnly.Results["prefix_scan_keys_only"][dbKeysOnly]; math.IsNaN(ops) || ops <= 0 {
		t.Fatalf("expected prefix_scan_keys_only ops/s > 0 after batch_random, got %v", ops)
	}
	if mockKeysOnly.iterKeyCalls.Load() == 0 || mockKeysOnly.iterValCalls.Load() != 0 {
		t.Fatalf("batch_random,prefix_scan_keys_only: keyCalls=%d valCalls=%d, expected keyCalls>0 and valCalls=0",
			mockKeysOnly.iterKeyCalls.Load(), mockKeysOnly.iterValCalls.Load())
	}
}

func TestWriteValueSource_ReusesPrewarmedPool(t *testing.T) {
	pool, err := makeWriteValuePool(7, "repeat_tail64", 128, 16)
	if err != nil {
		t.Fatalf("makeWriteValuePool: %v", err)
	}
	src, err := newWriteValueSourceFromPool(7, "repeat_tail64", 128, 16, pool, false)
	if err != nil {
		t.Fatalf("newWriteValueSourceFromPool: %v", err)
	}
	got := src.valueFor(0, nil)
	if len(got) != 128 || &got[0] != &pool[0][0] {
		t.Fatalf("expected writeValueSource to reuse prewarmed pool backing slice without duplicate allocation")
	}
}

func TestReadKeyOracle_WarmupWritesAvoidedByMissKey(t *testing.T) {
	for _, shapeName := range []string{"varlen_mixed", "varlen_wide", "hex32", "be8", "be8_prefix4"} {
		shape, err := parseBenchKeyShape(shapeName)
		if err != nil {
			t.Fatalf("parseBenchKeyShape(%q): %v", shapeName, err)
		}
		const n = 200
		plan := planBenchKeyspaces(n, true) // WarmupBase = 2*N (adjacent to BatchWriteEnd = 2*N)
		oracle := newReadKeyOracle(shape, n, 1)
		oracle.addInterval(plan.BatchWriteBase, plan.BatchWriteEnd)
		oracle.addInterval(plan.WarmupBase, plan.WarmupBase+50)

		live := make(map[string]struct{}, n+50)
		for id := plan.BatchWriteBase; id < plan.BatchWriteEnd; id++ {
			live[string(shape.appendEncode(nil, id))] = struct{}{}
		}
		for id := plan.WarmupBase; id < plan.WarmupBase+50; id++ {
			live[string(shape.appendEncode(nil, id))] = struct{}{}
		}

		rng := rand.New(rand.NewSource(99))
		for i := 0; i < 300; i++ {
			mk := oracle.missKey(nil, rng)
			if _, hit := live[string(mk)]; hit {
				t.Fatalf("shape=%s missKey collided with live/warmup key %q", shapeName, mk)
			}
		}
	}
}

func TestValueUnique_AllWriteWorkloads(t *testing.T) {
	workloads := []string{"random_write_parallel", "update_fork_choice", "dataset_update_fork_choice"}
	for _, wl := range workloads {
		t.Run(wl, func(t *testing.T) {
			dbName := "mock_val_unique_" + wl
			mock := registerMockDBForTest(t, dbName)
			_, err := runBenchmark(BenchConfig{
				Keys:          200,
				ValueSize:     128,
				BatchSize:     50,
				WriteWorkers:  2,
				ValuePattern:  "repeat_tail64",
				ValuePoolSize: 2, // Small pool would repeat heavily if -val-unique were ignored
				ValueUnique:   true,
				DBsArg:        dbName,
				TestsArg:      wl,
				SeedUsed:      7,
			})
			if err != nil {
				t.Fatalf("runBenchmark(%s): %v", wl, err)
			}
			tails := make(map[string]struct{}, len(mock.data))
			for _, v := range mock.data {
				if len(v) != 128 {
					t.Fatalf("%s wrote value len=%d, want 128", wl, len(v))
				}
				tails[string(v[len(v)-64:])] = struct{}{}
			}
			if len(tails) != len(mock.data) || len(tails) < 50 {
				t.Fatalf("%s with -val-unique wrote %d distinct tails across %d keys (expected unique per key)",
					wl, len(tails), len(mock.data))
			}
		})
	}
}

func TestReadKeyOracle_DatasetWritesWithEncodedRandomRead(t *testing.T) {
	for _, testsArg := range []string{"dataset_write_random,random_read", "dataset_write_sorted,random_read,random_read_miss"} {
		t.Run(testsArg, func(t *testing.T) {
			dbName := "mock_dataset_plus_read_" + strings.ReplaceAll(testsArg, ",", "_")
			registerMockDBForTest(t, dbName)
			run, err := runBenchmark(BenchConfig{
				Keys:      100,
				ValueSize: 32,
				BatchSize: 50,
				DBsArg:    dbName,
				TestsArg:  testsArg,
				SeedUsed:  5,
			})
			if err != nil {
				t.Fatalf("runBenchmark(%s): %v", testsArg, err)
			}
			rep := run.ReadHitReports["random_read"][dbName]
			if rep.Hits != 100 || rep.Misses != 0 {
				t.Fatalf("%s random_read = %+v, want 100 hits / 0 misses", testsArg, rep)
			}
		})
	}
}

type deferredCopyBatchDB struct {
	name string
	mu   sync.RWMutex
	data map[string][]byte
}

func (d *deferredCopyBatchDB) Name() string { return d.name }
func (d *deferredCopyBatchDB) Close() error { return nil }
func (d *deferredCopyBatchDB) Get(key []byte) ([]byte, error) {
	d.mu.RLock()
	v, ok := d.data[string(key)]
	d.mu.RUnlock()
	if !ok {
		return nil, nil
	}
	return append([]byte(nil), v...), nil
}
func (d *deferredCopyBatchDB) Set(key, value []byte) error {
	d.mu.Lock()
	d.data[string(key)] = append([]byte(nil), value...)
	d.mu.Unlock()
	return nil
}
func (d *deferredCopyBatchDB) Delete(key []byte) error {
	d.mu.Lock()
	delete(d.data, string(key))
	d.mu.Unlock()
	return nil
}
func (d *deferredCopyBatchDB) NewBatch() (kvstore.Batch, error) {
	return &deferredCopyBatch{db: d}, nil
}

type deferredCopyBatch struct {
	db  *deferredCopyBatchDB
	ops []mockBatchOp
}

// Set intentionally retains the caller's value slice by reference until Commit
// (matching BboltBatch / Bucket.Put semantics) to catch aliasing bugs.
func (b *deferredCopyBatch) Set(key, value []byte) error {
	b.ops = append(b.ops, mockBatchOp{
		key: append([]byte(nil), key...),
		val: value,
	})
	return nil
}
func (b *deferredCopyBatch) Delete(key []byte) error {
	b.ops = append(b.ops, mockBatchOp{key: append([]byte(nil), key...), del: true})
	return nil
}
func (b *deferredCopyBatch) Commit() error {
	b.db.mu.Lock()
	for _, op := range b.ops {
		if op.del {
			delete(b.db.data, string(op.key))
		} else {
			b.db.data[string(op.key)] = append([]byte(nil), op.val...)
		}
	}
	b.db.mu.Unlock()
	b.ops = b.ops[:0]
	return nil
}
func (b *deferredCopyBatch) CommitSync() error { return b.Commit() }
func (b *deferredCopyBatch) Close() error      { return nil }

func TestValueUnique_BatchValuesImmutableUntilCommit(t *testing.T) {
	for _, wl := range []string{"batch_write", "batch_random", "batch_small_seq", "update_fork_choice"} {
		t.Run(wl, func(t *testing.T) {
			dbName := "mock_deferred_batch_" + wl
			db := &deferredCopyBatchDB{name: dbName, data: make(map[string][]byte)}
			orig := dbFactories
			copied := make(map[string]DBFactory, len(orig)+1)
			for k, v := range orig {
				copied[k] = v
			}
			copied[dbName] = func(string) (kvstore.DB, error) { return db, nil }
			dbFactories = copied
			t.Cleanup(func() { dbFactories = orig })

			_, err := runBenchmark(BenchConfig{
				Keys:         120,
				ValueSize:    64,
				BatchSize:    40,
				ValuePattern: "random",
				ValueUnique:  true,
				DBsArg:       dbName,
				TestsArg:     wl,
				SeedUsed:     3,
			})
			if err != nil {
				t.Fatalf("runBenchmark(%s): %v", wl, err)
			}
			seen := make(map[string]struct{}, len(db.data))
			for _, v := range db.data {
				seen[string(v)] = struct{}{}
			}
			if len(seen) != len(db.data) || len(seen) < 50 {
				t.Fatalf("%s deferred-copy batch saw only %d distinct values across %d keys (aliased value buffer before Commit)",
					wl, len(seen), len(db.data))
			}
		})
	}
}
