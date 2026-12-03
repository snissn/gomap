package ops

import (
	"bytes"
	"math"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestSyncRoundTripAndBufferContract(t *testing.T) {
	dir := t.TempDir()
	d, e := Open(dir)
	if e != nil {
		t.Fatal(e)
	}
	k, v := FixtureBuffers(64, 0, true)
	expected := bytes.Clone(v)
	if rc := IO(d, 1, 64, KeyBytes, ValueBytes, k, v); rc != 0 {
		d.Close()
		t.Fatalf("batch write: %d", rc)
	}
	clear(v) // A caller may reuse memory immediately after an acknowledgement.
	if e := d.Close(); e != nil {
		t.Fatal(e)
	}
	d, e = Open(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	if rc := IO(d, 0, 64, KeyBytes, ValueBytes, k, v); rc != int32(len(v)) || !bytes.Equal(v, expected) {
		t.Fatalf("read batch after reopen: %d", rc)
	}
	if rc := IO(d, 0, 1, KeyBytes, 1, k[:KeyBytes], v[:1]); rc != StatusShortBuffer {
		t.Fatalf("short output: %d", rc)
	}
	if rc := IO(d, 0, 1, 3, ValueBytes, []byte("abs"), v[:ValueBytes]); rc != StatusMissing {
		t.Fatalf("missing key: %d", rc)
	}
}

func TestCloseExcludesInflightHandleUse(t *testing.T) {
	d, e := Open(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	handle := Register(d)
	entered, release := make(chan struct{}), make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	used := make(chan int32, 1)
	go func() { used <- Use(handle, func(_ *DB) int32 { close(entered); <-release; return 11 }) }()
	<-entered
	closed := make(chan int32, 1)
	go func() { closed <- Close(handle) }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if !IsActive(handle) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("close failed to retire handle")
		}
		runtime.Gosched()
	}
	if rc := Use(handle, func(_ *DB) int32 { return 11 }); rc != StatusInvalid {
		t.Fatalf("retired handle: %d", rc)
	}
	select {
	case rc := <-closed:
		t.Fatalf("closed during handle use: %d", rc)
	default:
	}
	close(release)
	released = true
	if rc := <-used; rc != 11 {
		t.Fatalf("first use: %d", rc)
	}
	if rc := <-closed; rc != 0 {
		t.Fatalf("close: %d", rc)
	}
	if rc := Close(handle); rc != StatusInvalid {
		t.Fatalf("double close: %d", rc)
	}
}

func TestNoopContract(t *testing.T) {
	k, v := FixtureBuffers(64, 0, true)
	orig := bytes.Clone(v)
	if rc := IO(nil, OpNoop, 64, KeyBytes, ValueBytes, k, v); rc != int32(64*ValueBytes) {
		t.Fatalf("noop 64: got %d want %d", rc, 64*ValueBytes)
	}
	if !bytes.Equal(v, orig) {
		t.Fatal("noop mutated values buffer")
	}
	if rc := IO(nil, OpNoop, 1, KeyBytes, ValueBytes, k[:KeyBytes], v[:ValueBytes]); rc != int32(ValueBytes) {
		t.Fatalf("noop 1: got %d want %d", rc, ValueBytes)
	}
	if rc := IO(nil, OpNoop, 0, KeyBytes, ValueBytes, nil, nil); rc != StatusInvalid {
		t.Fatalf("noop invalid n=0: got %d want %d", rc, StatusInvalid)
	}
	if rc := IO(nil, OpNoop, 1, KeyBytes, ValueBytes, k[:KeyBytes-1], v[:ValueBytes]); rc != StatusInvalid {
		t.Fatalf("noop bad key len: got %d want %d", rc, StatusInvalid)
	}
}

func TestForeignBufferMutationAfterWritePreAndPostReopen(t *testing.T) {
	for _, batchSize := range []int{1, 64} {
		dir := t.TempDir()
		d, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		k, v := FixtureBuffers(batchSize, 0, true)
		expK := bytes.Clone(k)
		expV := bytes.Clone(v)
		if rc := IO(d, OpWrite, batchSize, KeyBytes, ValueBytes, k, v); rc != 0 {
			d.Close()
			t.Fatalf("write batchSize=%d: %d", batchSize, rc)
		}
		// Immediately clobber BOTH caller key and value buffers (simulating foreign buffer reuse).
		for i := range k {
			k[i] ^= 0xff
		}
		for i := range v {
			v[i] ^= 0xff
		}
		// Verify BEFORE reopen (dirty memtable path).
		out := make([]byte, batchSize*ValueBytes)
		if rc := IO(d, OpRead, batchSize, KeyBytes, ValueBytes, expK, out); rc != int32(len(out)) || !bytes.Equal(out, expV) {
			d.Close()
			t.Fatalf("dirty read batchSize=%d: rc=%d match=%v", batchSize, rc, bytes.Equal(out, expV))
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		// Verify AFTER reopen (clean backend path).
		d, err = Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		clear(out)
		if rc := IO(d, OpRead, batchSize, KeyBytes, ValueBytes, expK, out); rc != int32(len(out)) || !bytes.Equal(out, expV) {
			d.Close()
			t.Fatalf("reopen read batchSize=%d: rc=%d match=%v", batchSize, rc, bytes.Equal(out, expV))
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMultiReadParityCleanAndDirtyMemtable(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Seed 256 keys (> TreeDB getManyParallelMinKeys = 128) + 1 present-empty + 1 short-value key.
	k256, v256 := FixtureBuffers(256, 0, true)
	if rc := IO(d, OpWrite, 256, KeyBytes, ValueBytes, k256, v256); rc != 0 {
		d.Close()
		t.Fatalf("write 256: %d", rc)
	}
	emptyKey := []byte("emptykey")
	if rc := IO(d, OpWrite, 1, KeyBytes, 0, emptyKey, nil); rc != 0 {
		d.Close()
		t.Fatalf("write empty: %d", rc)
	}
	shortValKey := []byte("shortval")
	shortVal := []byte("tiny")
	if rc := IO(d, OpWrite, 1, KeyBytes, len(shortVal), shortValKey, shortVal); rc != 0 {
		d.Close()
		t.Fatalf("write shortval: %d", rc)
	}

	check := func(phase string, db *DB) {
		t.Helper()
		// 1. Success n=256 (parallel GetManyView threshold) and n=64.
		for _, n := range []int{1, 64, 256} {
			out := make([]byte, n*ValueBytes)
			rc := IO(db, OpRead, n, KeyBytes, ValueBytes, k256[:n*KeyBytes], out)
			if rc != int32(n*ValueBytes) {
				t.Fatalf("%s read n=%d: rc=%d want %d", phase, n, rc, n*ValueBytes)
			}
			if !bytes.Equal(out, v256[:n*ValueBytes]) {
				t.Fatalf("%s read n=%d: value bytes mismatch", phase, n)
			}
		}
		// 2. Single-key present-empty vs missing vs short.
		var buf [ValueBytes]byte
		if rc := IO(db, OpRead, 1, KeyBytes, ValueBytes, emptyKey, buf[:]); rc != 0 {
			t.Fatalf("%s present-empty n=1: rc=%d want 0", phase, rc)
		}
		if rc := IO(db, OpRead, 1, KeyBytes, ValueBytes, []byte("missing!"), buf[:]); rc != StatusMissing {
			t.Fatalf("%s missing n=1: rc=%d want %d", phase, rc, StatusMissing)
		}
		if rc := IO(db, OpRead, 1, KeyBytes, 4, k256[:KeyBytes], buf[:4]); rc != StatusShortBuffer {
			t.Fatalf("%s short n=1: rc=%d want %d", phase, rc, StatusShortBuffer)
		}
		// 3. Multi-key error classes at n=256 (one error class per batch).
		kMissing := bytes.Clone(k256)
		copy(kMissing[200*KeyBytes:201*KeyBytes], []byte("missing!"))
		out256 := make([]byte, 256*ValueBytes)
		if rc := IO(db, OpRead, 256, KeyBytes, ValueBytes, kMissing, out256); rc != StatusMissing {
			t.Fatalf("%s missing n=256: rc=%d want %d", phase, rc, StatusMissing)
		}
		kWrongLen := bytes.Clone(k256)
		copy(kWrongLen[150*KeyBytes:151*KeyBytes], shortValKey)
		if rc := IO(db, OpRead, 256, KeyBytes, ValueBytes, kWrongLen, out256); rc != StatusWrongLength {
			t.Fatalf("%s wronglen n=256: rc=%d want %d", phase, rc, StatusWrongLength)
		}
		outShort := make([]byte, 256*4)
		if rc := IO(db, OpRead, 256, KeyBytes, 4, k256, outShort); rc != StatusShortBuffer {
			t.Fatalf("%s short n=256: rc=%d want %d", phase, rc, StatusShortBuffer)
		}
	}

	check("dirty", d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	check("clean", d)
}

func TestHandleIDsAbove256AndConcurrentClose(t *testing.T) {
	// Ensure sentinel invalid handles are rejected.
	if rc := Use(0, func(_ *DB) int32 { return 1 }); rc != StatusInvalid {
		t.Fatalf("handle 0: %d", rc)
	}
	if rc := Use(math.MaxUint64, func(_ *DB) int32 { return 1 }); rc != StatusInvalid {
		t.Fatalf("handle MaxUint64: %d", rc)
	}
	if rc := Close(0); rc != StatusInvalid {
		t.Fatalf("close 0: %d", rc)
	}
	if rc := Close(math.MaxUint64); rc != StatusInvalid {
		t.Fatalf("close MaxUint64: %d", rc)
	}

	// Register and verify handle IDs > 256, slot recycling after Close, and concurrent Acquire/Close.
	d, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	last := Register(d)
	if last <= 256 {
		t.Fatalf("expected handle > 256, got %d", last)
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				l, ok := Acquire(last)
				if !ok {
					continue
				}
				if l.DB() == nil {
					l.Release()
					t.Errorf("acquired nil DB")
					return
				}
				l.Release()
			}
		}()
	}
	runtime.Gosched()
	if rc := Close(last); rc != 0 {
		t.Fatalf("close handle %d: %d", last, rc)
	}
	wg.Wait()
	if _, ok := Acquire(last); ok {
		t.Fatalf("acquire succeeded after close for %d", last)
	}
	// Open a fresh DB; recycled slot must receive a distinct generation so stale handle stays invalid.
	d2, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h2 := Register(d2)
	if h2 == last || h2 <= 256 {
		Close(h2)
		t.Fatalf("expected fresh distinct handle > 256, got %d (old=%d)", h2, last)
	}
	if _, ok := Acquire(last); ok {
		Close(h2)
		t.Fatalf("stale handle %d reactivated after slot reuse by %d", last, h2)
	}
	if rc := Close(h2); rc != 0 {
		t.Fatalf("close h2: %d", rc)
	}
}

func TestLargeValueLogPointerReadCopiesIntoCallerBuffer(t *testing.T) {
	// Exercise values well above TreeDB's inline pointer threshold (64 KiB compressible)
	// plus Checkpoint so GetAppend traverses the value-log decode path where returned
	// slices may not alias a zero-length dst buffer.
	const largeV = 65536
	const count = 4
	dir := t.TempDir()
	d, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]byte, count*KeyBytes)
	vals := make([]byte, count*largeV)
	for i := 0; i < count; i++ {
		Key(keys[i*KeyBytes:], 1000+i)
		for j := 0; j < largeV; j++ {
			vals[i*largeV+j] = byte((i*31 + (j / 64)) & 0xff)
		}
	}
	if rc := IO(d, OpWrite, count, KeyBytes, largeV, keys, vals); rc != 0 {
		d.Close()
		t.Fatalf("write large values: %d", rc)
	}
	if err := d.Checkpoint(); err != nil {
		d.Close()
		t.Fatalf("checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Pre-poison output buffers so a discarded non-aliasing GetAppend slice is caught immediately.
	out1 := bytes.Repeat([]byte{0xAA}, largeV)
	if rc := IO(d, OpRead, 1, KeyBytes, largeV, keys[:KeyBytes], out1); rc != largeV {
		t.Fatalf("read large n=1: rc=%d want %d", rc, largeV)
	}
	if !bytes.Equal(out1, vals[:largeV]) {
		t.Fatal("read large n=1: caller buffer did not receive value-log bytes")
	}

	outN := bytes.Repeat([]byte{0xBB}, count*largeV)
	if rc := IO(d, OpRead, count, KeyBytes, largeV, keys, outN); rc != count*largeV {
		t.Fatalf("read large n=%d: rc=%d want %d", count, rc, count*largeV)
	}
	if !bytes.Equal(outN, vals) {
		t.Fatalf("read large n=%d: caller buffer did not receive value-log bytes", count)
	}
}

func TestIONilAndClosedDBReturnErrorWithoutPanic(t *testing.T) {
	k, v := FixtureBuffers(4, 0, true)
	out := make([]byte, 4*ValueBytes)
	for _, tc := range []struct {
		name string
		op   int
		n    int
	}{
		{"nil_read_1", OpRead, 1},
		{"nil_read_4", OpRead, 4},
		{"nil_write_1", OpWrite, 1},
		{"nil_write_4", OpWrite, 4},
	} {
		if rc := IO(nil, tc.op, tc.n, KeyBytes, ValueBytes, k[:tc.n*KeyBytes], out[:tc.n*ValueBytes]); rc != StatusFailure && rc != StatusInvalid {
			t.Fatalf("%s: got rc=%d want StatusFailure/StatusInvalid", tc.name, rc)
		}
	}

	d, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		op   int
		n    int
	}{
		{"closed_read_1", OpRead, 1},
		{"closed_read_4", OpRead, 4},
		{"closed_write_1", OpWrite, 1},
		{"closed_write_4", OpWrite, 4},
	} {
		buf := out[:tc.n*ValueBytes]
		if tc.op == OpWrite {
			buf = v[:tc.n*ValueBytes]
		}
		if rc := IO(d, tc.op, tc.n, KeyBytes, ValueBytes, k[:tc.n*KeyBytes], buf); rc != StatusFailure {
			t.Fatalf("%s: got rc=%d want %d", tc.name, rc, StatusFailure)
		}
	}
}

func TestRegisterNilRejected(t *testing.T) {
	if h := Register(nil); h != 0 {
		t.Fatalf("Register(nil) returned %d, want 0", h)
	}
}
