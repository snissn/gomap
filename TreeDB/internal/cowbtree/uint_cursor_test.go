package cowbtree

import (
	"fmt"
	"testing"
)

type uintCursorTestWork struct{ records, bytes, recordLimit, byteLimit uint64 }

func (w *uintCursorTestWork) Reserve(records, bytes uint64) bool {
	if w.records > w.recordLimit || records > w.recordLimit-w.records || w.bytes > w.byteLimit || bytes > w.byteLimit-w.bytes {
		return false
	}
	w.records += records
	w.bytes += bytes
	return true
}
func uintCursorTestRequest(t *testing.T, c *UintCursor[int], op Operation, key uint64) (uint64, int, bool) {
	t.Helper()
	w := uintCursorTestWork{recordLimit: 1, byteLimit: 2048}
	if err := c.Begin(op, key, &w); err != nil {
		t.Fatal(err)
	}
	for rounds := 0; rounds < 10000; rounds++ {
		done, err := c.Step(&w)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			return c.Current()
		}
		if c.Ready() {
			t.Fatal("partial numeric cursor result escaped")
		}
		w = uintCursorTestWork{recordLimit: 1, byteLimit: 2048}
	}
	t.Fatal("numeric cursor made no progress")
	return 0, 0, false
}
func TestUintCursorResumableMultiLevelAndRebind(t *testing.T) {
	private := NewMap[uint64, int](32)
	for i := 0; i < 1280; i++ {
		private.Load(uint64(3*i+1), i)
	}
	tree := private.ImmutableCopy()
	w := uintCursorTestWork{recordLimit: 10, byteLimit: 1 << 20}
	c, ok := NewUintCursor(tree, 8, &w)
	if !ok {
		t.Fatal("constructor refused")
	}
	for _, pivot := range []uint64{0, 1, 2, 3, 4, 63, 64, 65, 1000, 3838, 3839, 3840, ^uint64(0)} {
		want := (pivot + 1) / 3
		if pivot == ^uint64(0) {
			want = 1280
		}
		key, value, found := uintCursorTestRequest(t, &c, SeekGE, pivot)
		if found != (want < 1280) || (found && (key != 3*want+1 || value != int(want))) {
			t.Fatal("GE", pivot, key, value, found, want)
		}
		var previous uint64
		valid := pivot >= 1
		if valid {
			previous = (pivot - 1) / 3
			if previous >= 1280 {
				previous = 1279
			}
		}
		key, value, found = uintCursorTestRequest(t, &c, SeekLE, pivot)
		if found != valid || (found && (key != 3*previous+1 || value != int(previous))) {
			t.Fatal("LE", pivot, key, value, found, previous)
		}
	}
	key, value, valid := uintCursorTestRequest(t, &c, First, 0)
	for i := 0; i < 1280; i++ {
		if !valid || key != uint64(3*i+1) || value != i {
			t.Fatal("forward", i, key, value, valid)
		}
		key, value, valid = uintCursorTestRequest(t, &c, Next, 0)
	}
	if valid {
		t.Fatal("forward escaped end")
	}
	key, value, valid = uintCursorTestRequest(t, &c, Last, 0)
	for i := 1279; i >= 0; i-- {
		if !valid || key != uint64(3*i+1) || value != i {
			t.Fatal("reverse", i, key, value, valid)
		}
		key, value, valid = uintCursorTestRequest(t, &c, Prev, 0)
	}
	if valid {
		t.Fatal("reverse escaped start")
	}
	other := NewMap[uint64, int](32)
	other.Set(7, 42)
	w = uintCursorTestWork{recordLimit: 1, byteLimit: 2048}
	if err := c.BeginAt(other.ImmutableCopy(), First, 0, &w); err != nil {
		t.Fatal(err)
	}
	for {
		w = uintCursorTestWork{recordLimit: 1, byteLimit: 2048}
		done, err := c.Step(&w)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	key, value, valid = c.Current()
	if !valid || key != 7 || value != 42 {
		t.Fatal("rebound", key, value, valid)
	}
	uintCursorTestRequest(t, &c, Close, 0)
	if !c.Closed() || c.Ready() {
		t.Fatal("close retained result")
	}
}

func TestStringAndUintCursorMultiLevelDirectionReversal(t *testing.T) {
	const n = 500
	sm := NewMap[string, int](32)
	um := NewMap[uint64, int](32)
	for i := 0; i < n; i++ {
		sm.Load(fmt.Sprintf("k/%05d", i), i)
		um.Load(uint64(i), i)
	}
	stree := sm.ImmutableCopy()
	utree := um.ImmutableCopy()
	if stree.Height() < 2 || utree.Height() < 2 {
		t.Fatalf("expected multi-level trees, got heights %d and %d", stree.Height(), utree.Height())
	}

	w := uintCursorTestWork{recordLimit: 10, byteLimit: 1 << 20}
	sc, ok := NewStringCursor(stree, 8, &w)
	if !ok {
		t.Fatal("NewStringCursor refused")
	}
	strReq := func(op Operation, key string) (string, int, bool) {
		t.Helper()
		rw := uintCursorTestWork{recordLimit: 4, byteLimit: 4096}
		if err := sc.Begin(op, key, &rw); err != nil {
			t.Fatal(err)
		}
		for range 10000 {
			done, err := sc.Step(&rw)
			if err != nil {
				t.Fatal(err)
			}
			if done {
				return sc.Current()
			}
			rw = uintCursorTestWork{recordLimit: 4, byteLimit: 4096}
		}
		t.Fatal("string cursor made no progress")
		return "", 0, false
	}

	// Forward walk reversing Prev -> Next at every single item (including every leaf/internal boundary).
	k, v, ok := strReq(First, "")
	if !ok || v != 0 {
		t.Fatalf("First=(%q,%d,%v)", k, v, ok)
	}
	for i := 1; i < n; i++ {
		k, v, ok = strReq(Next, "")
		if !ok || v != i {
			t.Fatalf("Next[%d]=(%q,%d,%v)", i, k, v, ok)
		}
		pk, pv, pok := strReq(Prev, "")
		if !pok || pv != i-1 {
			t.Fatalf("Prev[%d]=(%q,%d,%v) want %d", i, pk, pv, pok, i-1)
		}
		fk, fv, fok := strReq(Next, "")
		if !fok || fv != i {
			t.Fatalf("ReNext[%d]=(%q,%d,%v) want %d", i, fk, fv, fok, i)
		}
	}
	// Reverse walk reversing Next -> Prev at every single item.
	k, v, ok = strReq(Last, "")
	if !ok || v != n-1 {
		t.Fatalf("Last=(%q,%d,%v)", k, v, ok)
	}
	for i := n - 2; i >= 0; i-- {
		k, v, ok = strReq(Prev, "")
		if !ok || v != i {
			t.Fatalf("RevPrev[%d]=(%q,%d,%v)", i, k, v, ok)
		}
		nk, nv, nok := strReq(Next, "")
		if !nok || nv != i+1 {
			t.Fatalf("RevNext[%d]=(%q,%d,%v) want %d", i, nk, nv, nok, i+1)
		}
		bk, bv, bok := strReq(Prev, "")
		if !bok || bv != i {
			t.Fatalf("RePrev[%d]=(%q,%d,%v) want %d", i, bk, bv, bok, i)
		}
	}
	strReq(Close, "")

	w = uintCursorTestWork{recordLimit: 10, byteLimit: 1 << 20}
	uc, ok := NewUintCursor(utree, 8, &w)
	if !ok {
		t.Fatal("NewUintCursor refused")
	}
	_, uv, uok := uintCursorTestRequest(t, &uc, First, 0)
	if !uok || uv != 0 {
		t.Fatalf("Uint First=(%d,%v)", uv, uok)
	}
	for i := 1; i < n; i++ {
		_, uv, uok = uintCursorTestRequest(t, &uc, Next, 0)
		if !uok || uv != i {
			t.Fatalf("Uint Next[%d]=(%d,%v)", i, uv, uok)
		}
		_, pv, pok := uintCursorTestRequest(t, &uc, Prev, 0)
		if !pok || pv != i-1 {
			t.Fatalf("Uint Prev[%d]=(%d,%v) want %d", i, pv, pok, i-1)
		}
		_, fv, fok := uintCursorTestRequest(t, &uc, Next, 0)
		if !fok || fv != i {
			t.Fatalf("Uint ReNext[%d]=(%d,%v) want %d", i, fv, fok, i)
		}
	}
	uintCursorTestRequest(t, &uc, Close, 0)
}
