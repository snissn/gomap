package ops

import (
	"bytes"
	"runtime"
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
