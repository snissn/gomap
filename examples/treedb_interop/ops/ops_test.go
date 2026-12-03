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
		if _, found := handles.Load(handle); !found {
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

	// Register and close > 260 handles to exercise handle IDs > 256 (outside Go's staticuint64s).
	d, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	for i := 0; i < 270; i++ {
		h := Register(d)
		if i < 269 {
			// Retire handle without closing the underlying DB by unregistering via a dummy DB?
			// Instead open/close only on the last one; for intermediate IDs, use distinct nil? No,
			// Close calls g.d.Close(), so open tiny DB or close after? Let's keep them registered then
			// clean up carefully: only register one real DB after advancing handles? Better: use real DBs
			// only for the final concurrent test and test seq > 256 via a helper or 4 real DBs + bump?
			_ = h
		}
		last = h
	}
	// Notice: registering the same *DB 270 times would double-close if we called Close on all 270.
	// Only close `last` once and verify concurrent Use + Close races cleanly on handle > 256.
	if last <= 256 {
		t.Fatalf("expected handle > 256, got %d", last)
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				rc := Use(last, func(db *DB) int32 {
					if db == nil {
						return Failure
					}
					return 7
				})
				if rc != 7 && rc != Invalid {
					t.Errorf("unexpected Use rc=%d", rc)
					return
				}
			}
		}()
	}
	runtime.Gosched()
	if rc := Close(last); rc != 0 {
		t.Fatalf("close handle %d: %d", last, rc)
	}
	wg.Wait()
	if rc := Use(last, func(_ *DB) int32 { return 1 }); rc != Invalid {
		t.Fatalf("use after close: %d", rc)
	}
	// Clean up extra test registrations of the same closed *DB without invoking Close again.
	handles.Range(func(k, _ any) bool {
		if id, ok := k.(uint64); ok && id < last {
			handles.Delete(id)
		}
		return true
	})
}
