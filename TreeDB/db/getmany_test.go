package db

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func TestGetMany_OrderMissingEmptyAndDefensiveCopy(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	if err := d.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set(k1): %v", err)
	}
	if err := d.Set([]byte("k2"), []byte{}); err != nil {
		t.Fatalf("Set(k2): %v", err)
	}
	if err := d.Set([]byte("k3"), []byte("v3")); err != nil {
		t.Fatalf("Set(k3): %v", err)
	}

	keys := [][]byte{
		[]byte("k1"),
		[]byte("missing"),
		[]byte("k2"),
		[]byte("k1"),
		[]byte("k3"),
	}
	got, err := d.GetMany(keys)
	if err != nil {
		t.Fatalf("GetMany: %v", err)
	}
	if len(got) != len(keys) {
		t.Fatalf("len(GetMany)=%d want %d", len(got), len(keys))
	}
	if !bytes.Equal(got[0], []byte("v1")) {
		t.Fatalf("got[0]=%q want %q", got[0], []byte("v1"))
	}
	if got[1] != nil {
		t.Fatalf("got[1]=%q want nil for missing key", got[1])
	}
	if got[2] == nil || len(got[2]) != 0 {
		t.Fatalf("got[2]=%q want empty (non-nil) value", got[2])
	}
	if !bytes.Equal(got[3], []byte("v1")) {
		t.Fatalf("got[3]=%q want %q", got[3], []byte("v1"))
	}
	if !bytes.Equal(got[4], []byte("v3")) {
		t.Fatalf("got[4]=%q want %q", got[4], []byte("v3"))
	}

	got[0][0] = 'x'
	if !bytes.Equal(got[3], []byte("v1")) {
		t.Fatalf("duplicate value aliased after mutation: got[3]=%q", got[3])
	}
	latest, err := d.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("Get(k1): %v", err)
	}
	if !bytes.Equal(latest, []byte("v1")) {
		t.Fatalf("db value changed after caller mutation: got=%q want %q", latest, []byte("v1"))
	}
}

func TestGetMany_ValueSlicesAreCapacityCapped(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	if err := d.Set([]byte("k1"), []byte("ABCD")); err != nil {
		t.Fatalf("Set(k1): %v", err)
	}
	if err := d.Set([]byte("k2"), []byte("WXYZ")); err != nil {
		t.Fatalf("Set(k2): %v", err)
	}

	got, err := d.GetMany([][]byte{[]byte("k1"), []byte("k2")})
	if err != nil {
		t.Fatalf("GetMany: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(GetMany)=%d want 2", len(got))
	}
	beforeSecond := append([]byte(nil), got[1]...)
	_ = append(got[0], []byte("ZZZZ")...)
	if !bytes.Equal(got[1], beforeSecond) {
		t.Fatalf("append to first value corrupted second value: got=%q want=%q", got[1], beforeSecond)
	}

	first, err := d.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("Get(k1): %v", err)
	}
	second, err := d.Get([]byte("k2"))
	if err != nil {
		t.Fatalf("Get(k2): %v", err)
	}
	if !bytes.Equal(first, []byte("ABCD")) {
		t.Fatalf("db k1 changed: got=%q want=%q", first, []byte("ABCD"))
	}
	if !bytes.Equal(second, []byte("WXYZ")) {
		t.Fatalf("db k2 changed: got=%q want=%q", second, []byte("WXYZ"))
	}
}

func TestGetMany_ParallelPath_OrderMissingEmptyAndDefensiveCopy(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	const (
		storedKeys = 256
		batchKeys  = 512
	)
	workers := getManyWorkerCount(batchKeys)
	if !getManyCanParallelize(batchKeys, workers) {
		t.Skipf("parallel GetMany not enabled for this runtime (workers=%d)", workers)
	}

	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	for i := 0; i < storedKeys; i++ {
		key := []byte(fmt.Sprintf("k%03d", i))
		value := []byte(fmt.Sprintf("v%03d", i))
		if err := d.Set(key, value); err != nil {
			t.Fatalf("Set(%q): %v", key, err)
		}
	}
	if err := d.Set([]byte("dup"), []byte("dup-value")); err != nil {
		t.Fatalf("Set(dup): %v", err)
	}
	if err := d.Set([]byte("empty"), []byte{}); err != nil {
		t.Fatalf("Set(empty): %v", err)
	}

	keys := make([][]byte, batchKeys)
	want := make([][]byte, batchKeys)
	dupIdx := make([]int, 0, 8)
	for i := 0; i < batchKeys; i++ {
		switch {
		case i%97 == 0:
			keys[i] = []byte("dup")
			want[i] = []byte("dup-value")
			dupIdx = append(dupIdx, i)
		case i%89 == 0:
			keys[i] = []byte("empty")
			want[i] = []byte{}
		case i%53 == 0:
			keys[i] = []byte(fmt.Sprintf("missing-%03d", i))
			want[i] = nil
		default:
			idx := i % storedKeys
			keys[i] = []byte(fmt.Sprintf("k%03d", idx))
			want[i] = []byte(fmt.Sprintf("v%03d", idx))
		}
	}

	got, err := d.GetMany(keys)
	if err != nil {
		t.Fatalf("GetMany: %v", err)
	}
	if len(got) != len(keys) {
		t.Fatalf("len(GetMany)=%d want %d", len(got), len(keys))
	}
	for i := range keys {
		if want[i] == nil {
			if got[i] != nil {
				t.Fatalf("got[%d]=%q want nil for missing key", i, got[i])
			}
			continue
		}
		if len(want[i]) == 0 {
			if got[i] == nil || len(got[i]) != 0 {
				t.Fatalf("got[%d]=%q want empty (non-nil) value", i, got[i])
			}
			continue
		}
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("got[%d]=%q want %q", i, got[i], want[i])
		}
	}

	if len(dupIdx) < 2 {
		t.Fatalf("expected at least 2 duplicate entries, got %d", len(dupIdx))
	}
	firstDup := dupIdx[0]
	secondDup := dupIdx[1]
	if firstDup == secondDup || got[firstDup] == nil || got[secondDup] == nil {
		t.Fatalf("invalid duplicate slots: first=%d second=%d", firstDup, secondDup)
	}
	got[firstDup][0] = 'X'
	if !bytes.Equal(got[secondDup], []byte("dup-value")) {
		t.Fatalf("duplicate value aliased after mutation: got[%d]=%q", secondDup, got[secondDup])
	}
	latest, err := d.Get([]byte("dup"))
	if err != nil {
		t.Fatalf("Get(dup): %v", err)
	}
	if !bytes.Equal(latest, []byte("dup-value")) {
		t.Fatalf("db value changed after caller mutation: got=%q want %q", latest, []byte("dup-value"))
	}
}

func TestGetManyView_ParallelCorrectnessAndErrorEarlyStop(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	const (
		storedKeys = 256
		batchKeys  = 512
	)
	workers := getManyWorkerCount(batchKeys)
	if !getManyCanParallelize(batchKeys, workers) {
		t.Skipf("parallel GetManyView not enabled for this runtime (workers=%d)", workers)
	}

	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	for i := 0; i < storedKeys; i++ {
		key := []byte(fmt.Sprintf("k%03d", i))
		value := []byte(fmt.Sprintf("v%03d", i))
		if err := d.Set(key, value); err != nil {
			t.Fatalf("Set(%q): %v", key, err)
		}
	}
	if err := d.Set([]byte("empty"), []byte{}); err != nil {
		t.Fatalf("Set(empty): %v", err)
	}

	keys := make([][]byte, batchKeys)
	want := make([][]byte, batchKeys)
	wantFound := make([]bool, batchKeys)
	for i := 0; i < batchKeys; i++ {
		switch {
		case i%89 == 0:
			keys[i] = []byte("empty")
			want[i] = []byte{}
			wantFound[i] = true
		case i%53 == 0:
			keys[i] = []byte(fmt.Sprintf("missing-%03d", i))
			want[i] = nil
			wantFound[i] = false
		default:
			idx := i % storedKeys
			keys[i] = []byte(fmt.Sprintf("k%03d", idx))
			want[i] = []byte(fmt.Sprintf("v%03d", idx))
			wantFound[i] = true
		}
	}

	// Verify parallel GetManyView visits every index exactly once with exact values.
	seen := make([]atomic.Int32, batchKeys)
	gotVals := make([][]byte, batchKeys)
	gotFound := make([]bool, batchKeys)
	err = d.GetManyView(keys, func(index int, key []byte, value []byte, found bool) error {
		if index < 0 || index >= batchKeys {
			return fmt.Errorf("index out of range: %d", index)
		}
		if !bytes.Equal(key, keys[index]) {
			return fmt.Errorf("key[%d]=%q want %q", index, key, keys[index])
		}
		seen[index].Add(1)
		gotFound[index] = found
		if found {
			gotVals[index] = append([]byte(nil), value...)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("GetManyView(parallel): %v", err)
	}
	for i := range keys {
		if c := seen[i].Load(); c != 1 {
			t.Fatalf("index %d visited %d times, want 1", i, c)
		}
		if gotFound[i] != wantFound[i] {
			t.Fatalf("found[%d]=%v want %v", i, gotFound[i], wantFound[i])
		}
		if wantFound[i] && !bytes.Equal(gotVals[i], want[i]) {
			t.Fatalf("val[%d]=%q want %q", i, gotVals[i], want[i])
		}
	}

	// Verify error early-stop in parallel path.
	sentinel := errors.New("stop-parallel-getmanyview")
	var callbacks atomic.Int64
	err = d.GetManyView(keys, func(index int, key []byte, value []byte, found bool) error {
		if callbacks.Add(1) >= 8 {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("GetManyView(parallel error) = %v, want %v", err, sentinel)
	}

	// Verify sequential path correctness and error stop.
	seqKeys := keys[:16]
	seqCalls := 0
	err = d.GetManyView(seqKeys, func(index int, key []byte, value []byte, found bool) error {
		seqCalls++
		if index == 5 {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("GetManyView(sequential error) = %v, want %v", err, sentinel)
	}
	if seqCalls != 6 {
		t.Fatalf("sequential callbacks=%d want 6", seqCalls)
	}
}

func TestGetManyView_ErrFileNotFoundRetrySemantics(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	inlineKey := []byte("inline-key")
	inlineVal := []byte("inline-val")
	if err := d.Set(inlineKey, inlineVal); err != nil {
		t.Fatalf("Set(inline): %v", err)
	}

	ptrKey := []byte("vlog-ptr-key")
	ptrVal := bytes.Repeat([]byte("P"), 256)
	walDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	vlogPath := filepath.Join(walDir, "value-l0-000001.log")
	w, err := valuelog.NewWriter(vlogPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	ptr, err := w.Append(0, nil, 1, ptrVal)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	registerTestValueLogProducer(t, dir, vlogPath, fileID)

	b := d.NewBatch().(*Batch)
	if err := b.SetPointer(ptrKey, ptr); err != nil {
		_ = b.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	// Warm baseline read.
	if got, err := d.Get(ptrKey); err != nil || !bytes.Equal(got, ptrVal) {
		t.Fatalf("baseline Get(ptrKey): err=%v match=%v", err, bytes.Equal(got, ptrVal))
	}

	// Case 1 (sequential): ErrFileNotFound before any callback -> MUST refresh & retry.
	forceStalePublishedValueLogSetForReadRetryTest(t, d)
	beforeLeaders := d.readRetryRefreshLeaderCount.Load()
	var calls int
	err = d.GetManyView([][]byte{ptrKey}, func(index int, key, value []byte, found bool) error {
		calls++
		if !found || !bytes.Equal(value, ptrVal) {
			return fmt.Errorf("unexpected value: found=%v len=%d", found, len(value))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Case 1 (seq retry when called==false): err=%v", err)
	}
	if calls != 1 {
		t.Fatalf("Case 1 calls=%d want 1", calls)
	}
	if d.readRetryRefreshLeaderCount.Load() != beforeLeaders+1 {
		t.Fatalf("Case 1 expected refresh leader count to increment: before=%d after=%d", beforeLeaders, d.readRetryRefreshLeaderCount.Load())
	}

	// Case 2 (parallel): ErrFileNotFound before any callback -> MUST refresh & retry.
	const parallelBatch = 256
	allPtrKeys := make([][]byte, parallelBatch)
	for i := range allPtrKeys {
		allPtrKeys[i] = ptrKey
	}
	forceStalePublishedValueLogSetForReadRetryTest(t, d)
	beforeLeaders = d.readRetryRefreshLeaderCount.Load()
	var parallelCalls atomic.Int64
	err = d.GetManyView(allPtrKeys, func(index int, key, value []byte, found bool) error {
		parallelCalls.Add(1)
		if !found || !bytes.Equal(value, ptrVal) {
			return fmt.Errorf("unexpected value at %d: found=%v", index, found)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Case 2 (parallel retry when called==false): err=%v", err)
	}
	if parallelCalls.Load() != parallelBatch {
		t.Fatalf("Case 2 calls=%d want %d", parallelCalls.Load(), parallelBatch)
	}
	if d.readRetryRefreshLeaderCount.Load() != beforeLeaders+1 {
		t.Fatalf("Case 2 expected refresh leader count to increment: before=%d after=%d", beforeLeaders, d.readRetryRefreshLeaderCount.Load())
	}

	// Case 3 (sequential): callback already invoked (called==true) before ErrFileNotFound -> MUST NOT retry.
	forceStalePublishedValueLogSetForReadRetryTest(t, d)
	beforeLeaders = d.readRetryRefreshLeaderCount.Load()
	calls = 0
	err = d.GetManyView([][]byte{inlineKey, ptrKey}, func(index int, key, value []byte, found bool) error {
		calls++
		return nil
	})
	if !errors.Is(err, valuelog.ErrFileNotFound) {
		t.Fatalf("Case 3 (seq no-retry when called==true): err=%v want ErrFileNotFound", err)
	}
	if calls != 1 {
		t.Fatalf("Case 3 calls=%d want 1 (no duplicate callback)", calls)
	}
	if d.readRetryRefreshLeaderCount.Load() != beforeLeaders {
		t.Fatalf("Case 3 must NOT refresh when called==true: before=%d after=%d", beforeLeaders, d.readRetryRefreshLeaderCount.Load())
	}

	// Case 4 (parallel): inline keys in first chunk invoke callback -> MUST NOT retry on ErrFileNotFound.
	mixedKeys := make([][]byte, parallelBatch)
	for i := range mixedKeys {
		mixedKeys[i] = inlineKey
	}
	// Put ptrKey at the very end so earlier inline keys invoke callback first.
	mixedKeys[parallelBatch-1] = ptrKey
	forceStalePublishedValueLogSetForReadRetryTest(t, d)
	beforeLeaders = d.readRetryRefreshLeaderCount.Load()
	var mixedCalls atomic.Int64
	err = d.GetManyView(mixedKeys, func(index int, key, value []byte, found bool) error {
		mixedCalls.Add(1)
		return nil
	})
	if !errors.Is(err, valuelog.ErrFileNotFound) {
		t.Fatalf("Case 4 (parallel no-retry when called==true): err=%v want ErrFileNotFound", err)
	}
	if mixedCalls.Load() == 0 {
		t.Fatalf("Case 4 expected at least one callback before ErrFileNotFound")
	}
	if d.readRetryRefreshLeaderCount.Load() != beforeLeaders {
		t.Fatalf("Case 4 must NOT refresh when called==true: before=%d after=%d", beforeLeaders, d.readRetryRefreshLeaderCount.Load())
	}
}

func BenchmarkDBGetManyViewParallel(b *testing.B) {
	dir := b.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer d.Close()

	const (
		totalKeys = 4096
		batchKeys = 1024
	)
	val := bytes.Repeat([]byte("v"), 64)
	batch := d.NewBatch()
	allKeys := make([][]byte, totalKeys)
	for i := 0; i < totalKeys; i++ {
		k := []byte(fmt.Sprintf("bench-key-%06d", i))
		allKeys[i] = k
		if err := batch.Set(k, val); err != nil {
			b.Fatalf("Set: %v", err)
		}
	}
	if err := batch.Write(); err != nil {
		b.Fatalf("Write: %v", err)
	}
	_ = batch.Close()

	queryKeys := make([][]byte, batchKeys)
	for i := 0; i < batchKeys; i++ {
		queryKeys[i] = allKeys[(i*37)%totalKeys]
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := d.GetManyView(queryKeys, func(index int, key, value []byte, found bool) error {
			if !found || len(value) != 64 {
				return fmt.Errorf("unexpected lookup at %d", index)
			}
			return nil
		}); err != nil {
			b.Fatalf("GetManyView: %v", err)
		}
	}
}

func BenchmarkDBGetManyParallel(b *testing.B) {
	dir := b.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer d.Close()

	const (
		totalKeys = 4096
		batchKeys = 1024
	)
	val := bytes.Repeat([]byte("v"), 64)
	batch := d.NewBatch()
	allKeys := make([][]byte, totalKeys)
	for i := 0; i < totalKeys; i++ {
		k := []byte(fmt.Sprintf("bench-key-%06d", i))
		allKeys[i] = k
		if err := batch.Set(k, val); err != nil {
			b.Fatalf("Set: %v", err)
		}
	}
	if err := batch.Write(); err != nil {
		b.Fatalf("Write: %v", err)
	}
	_ = batch.Close()

	queryKeys := make([][]byte, batchKeys)
	for i := 0; i < batchKeys; i++ {
		queryKeys[i] = allKeys[(i*37)%totalKeys]
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := d.GetMany(queryKeys)
		if err != nil {
			b.Fatalf("GetMany: %v", err)
		}
		if len(got) != batchKeys {
			b.Fatalf("len=%d want %d", len(got), batchKeys)
		}
	}
}
