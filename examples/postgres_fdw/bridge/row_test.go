//go:build postgres_fdw && cgo

package main

import (
	"bytes"
	"encoding/binary"
	"testing"
)

type memoryTable map[string][]byte

func (m memoryTable) Get(k []byte) ([]byte, error) { return m[string(k)], nil }
func (m memoryTable) Set(k, v []byte) error        { m[string(k)] = bytes.Clone(v); return nil }
func (m memoryTable) Delete(k []byte) error        { delete(m, string(k)); return nil }

func TestNativeOverflowLayout(t *testing.T) {
	m := memoryTable{}
	id := int64(-7)
	old := 0
	for _, n := range []int{0, 1, 487, 488, 987, 988, firstBytes - 1, firstBytes, firstBytes + 1, inlineValue, firstBytes + inlineValue, firstBytes + inlineValue + 1, 4096, 1024, 48, 0} {
		want := bytes.Repeat([]byte{byte(n), 0, 127, 255}, (n+3)/4)[:n]
		if e := writeData(m, id, -3, want, old); e != nil {
			t.Fatal(e)
		}
		head := m[string(key(primary, id))]
		r, e := parseRow(head)
		if e != nil || r.bucket != -3 || r.n != n {
			t.Fatalf("row %d: %+v %v", n, r, e)
		}
		got, e := readData(m, id, r)
		if e != nil || !bytes.Equal(got, want) {
			t.Fatalf("round trip %d: %v", n, e)
		}
		if len(m) != 1+chunkCount(n) {
			t.Fatalf("stale chunks after resize %d: %d", n, len(m))
		}
		for _, v := range m {
			if len(v) > inlineValue {
				t.Fatalf("physical value %d > inline bound", len(v))
			}
		}
		old = n
	}
	for _, id := range []int64{-1, 0, 1} {
		if e := writeData(m, id, id, make([]byte, 2100), 0); e != nil {
			t.Fatal(e)
		}
	}
	before := len(m)
	if e := removeChunks(m, 0, 0, chunkCount(2100)); e != nil {
		t.Fatal(e)
	}
	if len(m) != before-chunkCount(2100) {
		t.Fatal("removed another row's chunks")
	}
	other, _ := parseRow(m[string(key(primary, -1))])
	if _, e := readData(m, -1, other); e != nil {
		t.Fatal(e)
	}
	dead, _ := parseRow(m[string(key(primary, 0))])
	if _, e := readData(m, 0, dead); e == nil {
		t.Fatal("missing native chunk was silently accepted")
	}
}
func TestBadRows(t *testing.T) {
	for _, b := range [][]byte{nil, {99}, make([]byte, headerLen)} {
		if _, e := parseRow(b); e == nil {
			t.Fatal("bad header accepted")
		}
	}
	h := make([]byte, headerLen)
	h[0] = version
	binary.BigEndian.PutUint32(h[9:], maxPayload+1)
	if _, e := parseRow(h); e == nil {
		t.Fatal("corrupt length accepted")
	}
	if e := writeData(memoryTable{}, 0, 0, make([]byte, maxPayload+1), 0); e == nil {
		t.Fatal("oversize input accepted")
	}
}
