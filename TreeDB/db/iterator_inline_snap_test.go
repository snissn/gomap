package db

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestDBIterator_InlineSnapshot_DoubleCloseAndPostCloseSafety(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const n = 32
	wantKeys := make([][]byte, n)
	wantVals := make([][]byte, n)
	for i := 0; i < n; i++ {
		wantKeys[i] = []byte(fmt.Sprintf("prefix/%03d", i))
		wantVals[i] = []byte(fmt.Sprintf("value-%03d", i))
		if err := d.Set(wantKeys[i], wantVals[i]); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}

	// Forward iteration parity + sequential double-Close + post-Close safety.
	fwd, err := d.IteratorWithOptions([]byte("prefix/"), []byte("prefix0"), IteratorOptions{})
	if err != nil {
		t.Fatalf("IteratorWithOptions: %v", err)
	}
	var gotFwdKeys, gotFwdVals [][]byte
	for fwd.Valid() {
		gotFwdKeys = append(gotFwdKeys, fwd.KeyCopy(nil))
		gotFwdVals = append(gotFwdVals, fwd.ValueCopy(nil))
		fwd.Next()
	}
	if err := fwd.Error(); err != nil {
		t.Fatalf("fwd.Error: %v", err)
	}
	if len(gotFwdKeys) != n {
		t.Fatalf("fwd count=%d want %d", len(gotFwdKeys), n)
	}
	for i := 0; i < n; i++ {
		if !bytes.Equal(gotFwdKeys[i], wantKeys[i]) || !bytes.Equal(gotFwdVals[i], wantVals[i]) {
			t.Fatalf("fwd[%d]=(%q,%q) want (%q,%q)", i, gotFwdKeys[i], gotFwdVals[i], wantKeys[i], wantVals[i])
		}
	}
	if err := fwd.Close(); err != nil {
		t.Fatalf("fwd.Close #1: %v", err)
	}
	if err := fwd.Close(); err != nil {
		t.Fatalf("fwd.Close #2: %v", err)
	}
	if fwd.Valid() {
		t.Fatal("fwd.Valid() after Close = true, want false")
	}
	if err := fwd.Error(); err != nil {
		t.Fatalf("fwd.Error() after Close = %v, want nil", err)
	}
	fwd.Next()
	fwd.Seek([]byte("prefix/000"))

	// Reverse iteration parity + concurrent double-Close under -race.
	rev, err := d.ReverseIteratorWithOptions([]byte("prefix/"), []byte("prefix0"), IteratorOptions{})
	if err != nil {
		t.Fatalf("ReverseIteratorWithOptions: %v", err)
	}
	var gotRevKeys, gotRevVals [][]byte
	for rev.Valid() {
		gotRevKeys = append(gotRevKeys, rev.KeyCopy(nil))
		gotRevVals = append(gotRevVals, rev.ValueCopy(nil))
		rev.Next()
	}
	if err := rev.Error(); err != nil {
		t.Fatalf("rev.Error: %v", err)
	}
	if len(gotRevKeys) != n {
		t.Fatalf("rev count=%d want %d", len(gotRevKeys), n)
	}
	for i := 0; i < n; i++ {
		wantIdx := n - 1 - i
		if !bytes.Equal(gotRevKeys[i], wantKeys[wantIdx]) || !bytes.Equal(gotRevVals[i], wantVals[wantIdx]) {
			t.Fatalf("rev[%d]=(%q,%q) want (%q,%q)", i, gotRevKeys[i], gotRevVals[i], wantKeys[wantIdx], wantVals[wantIdx])
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := rev.Close(); err != nil {
				t.Errorf("concurrent rev.Close: %v", err)
			}
		}()
	}
	wg.Wait()
	if rev.Valid() {
		t.Fatal("rev.Valid() after Close = true, want false")
	}
	if err := rev.Error(); err != nil {
		t.Fatalf("rev.Error() after Close = %v, want nil", err)
	}

	// Direct &DBIterator{snap: snap, iter: iter} construction remains compatible.
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	direct := &DBIterator{
		snap: snap,
		iter: snap.tree.IteratorWithOptions([]byte("prefix/"), []byte("prefix0"), IteratorOptions{}),
	}
	if !direct.Valid() {
		t.Fatal("direct DBIterator expected valid")
	}
	if !bytes.Equal(direct.Key(), wantKeys[0]) {
		t.Fatalf("direct Key()=%q want %q", direct.Key(), wantKeys[0])
	}
	if err := direct.Close(); err != nil {
		t.Fatalf("direct.Close #1: %v", err)
	}
	if err := direct.Close(); err != nil {
		t.Fatalf("direct.Close #2: %v", err)
	}
	if direct.Valid() {
		t.Fatal("direct.Valid() after Close = true, want false")
	}
	if err := direct.Error(); err != nil {
		t.Fatalf("direct.Error() after Close = %v, want nil", err)
	}

	// Closed DB returns ErrClosed for both forward and reverse iterators.
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	if it, err := d.IteratorWithOptions(nil, nil, IteratorOptions{}); !errors.Is(err, ErrClosed) || it != nil {
		t.Fatalf("closed IteratorWithOptions=(%v, %v), want (nil, ErrClosed)", it, err)
	}
	if it, err := d.ReverseIteratorWithOptions(nil, nil, IteratorOptions{}); !errors.Is(err, ErrClosed) || it != nil {
		t.Fatalf("closed ReverseIteratorWithOptions=(%v, %v), want (nil, ErrClosed)", it, err)
	}
}

func BenchmarkDBIteratorPrefixScan(b *testing.B) {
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
		prefixes   = 512
		keysPerPfx = 8
	)
	val := bytes.Repeat([]byte("x"), 64)
	batch := d.NewBatch()
	starts := make([][]byte, prefixes)
	ends := make([][]byte, prefixes)
	for p := 0; p < prefixes; p++ {
		starts[p] = []byte(fmt.Sprintf("p%04d/", p))
		ends[p] = []byte(fmt.Sprintf("p%04d0", p))
		for j := 0; j < keysPerPfx; j++ {
			k := []byte(fmt.Sprintf("p%04d/%02d", p, j))
			if err := batch.Set(k, val); err != nil {
				b.Fatalf("Set: %v", err)
			}
		}
	}
	if err := batch.Write(); err != nil {
		b.Fatalf("Write: %v", err)
	}
	_ = batch.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := i % prefixes
		it, err := d.Iterator(starts[p], ends[p])
		if err != nil {
			b.Fatalf("Iterator: %v", err)
		}
		count := 0
		for it.Valid() {
			_ = it.Key()
			_ = it.Value()
			count++
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			b.Fatalf("it.Error: %v", err)
		}
		if err := it.Close(); err != nil {
			b.Fatalf("it.Close: %v", err)
		}
		if count != keysPerPfx {
			b.Fatalf("count=%d want %d", count, keysPerPfx)
		}
	}
}
