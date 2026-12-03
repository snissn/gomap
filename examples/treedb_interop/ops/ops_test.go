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
	k, v := Buffer(64, 0, true)
	expected := bytes.Clone(v)
	if rc := IO(d, 1, 64, K, V, k, v); rc != 0 {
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
	if rc := IO(d, 0, 64, K, V, k, v); rc != int32(len(v)) || !bytes.Equal(v, expected) {
		t.Fatalf("read batch after reopen: %d", rc)
	}
	if rc := IO(d, 0, 1, K, 1, k[:K], v[:1]); rc != Short {
		t.Fatalf("short output: %d", rc)
	}
	if rc := IO(d, 0, 1, 3, V, []byte("abs"), v[:V]); rc != Missing {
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
	if rc := Use(handle, func(_ *DB) int32 { return 11 }); rc != Invalid {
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
	if rc := Close(handle); rc != Invalid {
		t.Fatalf("double close: %d", rc)
	}
}

func TestNoopContract(t *testing.T) {
	k, v := Buffer(64, 0, true)
	orig := bytes.Clone(v)
	if rc := IO(nil, OpNoop, 64, K, V, k, v); rc != int32(64*V) {
		t.Fatalf("noop 64: got %d want %d", rc, 64*V)
	}
	if !bytes.Equal(v, orig) {
		t.Fatal("noop mutated values buffer")
	}
	if rc := IO(nil, OpNoop, 1, K, V, k[:K], v[:V]); rc != int32(V) {
		t.Fatalf("noop 1: got %d want %d", rc, V)
	}
	if rc := IO(nil, OpNoop, 0, K, V, nil, nil); rc != Invalid {
		t.Fatalf("noop invalid n=0: got %d want %d", rc, Invalid)
	}
	if rc := IO(nil, OpNoop, 1, K, V, k[:K-1], v[:V]); rc != Invalid {
		t.Fatalf("noop bad key len: got %d want %d", rc, Invalid)
	}
}

func TestForeignBufferMutationAfterWritePreAndPostReopen(t *testing.T) {
	for _, width := range []int{1, 64} {
		dir := t.TempDir()
		d, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		k, v := Buffer(width, 0, true)
		expK := bytes.Clone(k)
		expV := bytes.Clone(v)
		if rc := IO(d, OpWrite, width, K, V, k, v); rc != 0 {
			d.Close()
			t.Fatalf("write width=%d: %d", width, rc)
		}
		// Immediately clobber BOTH caller key and value buffers (simulating foreign buffer reuse).
		for i := range k {
			k[i] ^= 0xff
		}
		for i := range v {
			v[i] ^= 0xff
		}
		// Verify BEFORE reopen (dirty memtable path).
		out := make([]byte, width*V)
		if rc := IO(d, OpRead, width, K, V, expK, out); rc != int32(len(out)) || !bytes.Equal(out, expV) {
			d.Close()
			t.Fatalf("dirty read width=%d: rc=%d match=%v", width, rc, bytes.Equal(out, expV))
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
		if rc := IO(d, OpRead, width, K, V, expK, out); rc != int32(len(out)) || !bytes.Equal(out, expV) {
			d.Close()
			t.Fatalf("reopen read width=%d: rc=%d match=%v", width, rc, bytes.Equal(out, expV))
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
	k256, v256 := Buffer(256, 0, true)
	if rc := IO(d, OpWrite, 256, K, V, k256, v256); rc != 0 {
		d.Close()
		t.Fatalf("write 256: %d", rc)
	}
	emptyKey := []byte("emptykey")
	if rc := IO(d, OpWrite, 1, K, 0, emptyKey, nil); rc != 0 {
		d.Close()
		t.Fatalf("write empty: %d", rc)
	}
	shortValKey := []byte("shortval")
	shortVal := []byte("tiny")
	if rc := IO(d, OpWrite, 1, K, len(shortVal), shortValKey, shortVal); rc != 0 {
		d.Close()
		t.Fatalf("write shortval: %d", rc)
	}

	check := func(phase string, db *DB) {
		t.Helper()
		// 1. Success n=256 (parallel GetManyView threshold) and n=64.
		for _, n := range []int{1, 64, 256} {
			out := make([]byte, n*V)
			rc := IO(db, OpRead, n, K, V, k256[:n*K], out)
			if rc != int32(n*V) {
				t.Fatalf("%s read n=%d: rc=%d want %d", phase, n, rc, n*V)
			}
			if !bytes.Equal(out, v256[:n*V]) {
				t.Fatalf("%s read n=%d: value bytes mismatch", phase, n)
			}
		}
		// 2. Single-key present-empty vs missing vs short.
		var buf [V]byte
		if rc := IO(db, OpRead, 1, K, V, emptyKey, buf[:]); rc != 0 {
			t.Fatalf("%s present-empty n=1: rc=%d want 0", phase, rc)
		}
		if rc := IO(db, OpRead, 1, K, V, []byte("missing!"), buf[:]); rc != Missing {
			t.Fatalf("%s missing n=1: rc=%d want %d", phase, rc, Missing)
		}
		if rc := IO(db, OpRead, 1, K, 4, k256[:K], buf[:4]); rc != Short {
			t.Fatalf("%s short n=1: rc=%d want %d", phase, rc, Short)
		}
		// 3. Multi-key error classes at n=256 (one error class per batch).
		kMissing := bytes.Clone(k256)
		copy(kMissing[200*K:201*K], []byte("missing!"))
		out256 := make([]byte, 256*V)
		if rc := IO(db, OpRead, 256, K, V, kMissing, out256); rc != Missing {
			t.Fatalf("%s missing n=256: rc=%d want %d", phase, rc, Missing)
		}
		kWrongLen := bytes.Clone(k256)
		copy(kWrongLen[150*K:151*K], shortValKey)
		if rc := IO(db, OpRead, 256, K, V, kWrongLen, out256); rc != WrongLength {
			t.Fatalf("%s wronglen n=256: rc=%d want %d", phase, rc, WrongLength)
		}
		outShort := make([]byte, 256*4)
		if rc := IO(db, OpRead, 256, K, 4, k256, outShort); rc != Short {
			t.Fatalf("%s short n=256: rc=%d want %d", phase, rc, Short)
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
	if rc := Use(0, func(_ *DB) int32 { return 1 }); rc != Invalid {
		t.Fatalf("handle 0: %d", rc)
	}
	if rc := Use(math.MaxUint64, func(_ *DB) int32 { return 1 }); rc != Invalid {
		t.Fatalf("handle MaxUint64: %d", rc)
	}
	if rc := Close(0); rc != Invalid {
		t.Fatalf("close 0: %d", rc)
	}
	if rc := Close(math.MaxUint64); rc != Invalid {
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
	keys := make([]byte, count*K)
	vals := make([]byte, count*largeV)
	for i := 0; i < count; i++ {
		Key(keys[i*K:], 1000+i)
		for j := 0; j < largeV; j++ {
			vals[i*largeV+j] = byte((i*31 + (j / 64)) & 0xff)
		}
	}
	if rc := IO(d, OpWrite, count, K, largeV, keys, vals); rc != 0 {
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
	if rc := IO(d, OpRead, 1, K, largeV, keys[:K], out1); rc != largeV {
		t.Fatalf("read large n=1: rc=%d want %d", rc, largeV)
	}
	if !bytes.Equal(out1, vals[:largeV]) {
		t.Fatal("read large n=1: caller buffer did not receive value-log bytes")
	}

	outN := bytes.Repeat([]byte{0xBB}, count*largeV)
	if rc := IO(d, OpRead, count, K, largeV, keys, outN); rc != count*largeV {
		t.Fatalf("read large n=%d: rc=%d want %d", count, rc, count*largeV)
	}
	if !bytes.Equal(outN, vals) {
		t.Fatalf("read large n=%d: caller buffer did not receive value-log bytes", count)
	}
}

func TestIONilAndClosedDBReturnErrorWithoutPanic(t *testing.T) {
	k, v := Buffer(4, 0, true)
	out := make([]byte, 4*V)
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
		if rc := IO(nil, tc.op, tc.n, K, V, k[:tc.n*K], out[:tc.n*V]); rc != Failure && rc != Invalid {
			t.Fatalf("%s: got rc=%d want Failure/Invalid", tc.name, rc)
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
		buf := out[:tc.n*V]
		if tc.op == OpWrite {
			buf = v[:tc.n*V]
		}
		if rc := IO(d, tc.op, tc.n, K, V, k[:tc.n*K], buf); rc != Failure {
			t.Fatalf("%s: got rc=%d want %d", tc.name, rc, Failure)
		}
	}
}

func TestRegisterNilRejected(t *testing.T) {
	if h := Register(nil); h != 0 {
		t.Fatalf("Register(nil) returned %d, want 0", h)
	}
}
