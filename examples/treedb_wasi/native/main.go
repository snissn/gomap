//go:build !wasm

// Native public-API control for the identically parameterized Rust/WASI benchmark.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
)

const batchSize = 64
const valueBytes = 128

type item struct {
	key [8]byte
	val [valueBytes]byte
}

type phase struct {
	Operations int             `json:"operations"`
	Requests   int             `json:"requests"`
	ElapsedMS  float64         `json:"elapsed_ms"`
	OpsPerSec  float64         `json:"ops_per_second"`
	P50US      float64         `json:"p50_us"`
	P95US      float64         `json:"p95_us"`
	P99US      float64         `json:"p99_us"`
	CallNS     []time.Duration `json:"call_ns"`
}

type receipt struct {
	Records   int     `json:"records"`
	BatchSize int     `json:"batch_size"`
	StartupMS float64 `json:"startup_ms"`
	OpenMS    float64 `json:"open_ms"`
	Set       phase   `json:"set_sync"`
	Batch     phase   `json:"write_sync_batch"`
	Get       phase   `json:"get"`
	GetBatch  phase   `json:"get_batch"`
	Scan      phase   `json:"scan64"`
	ReopenMS  float64 `json:"reopen_ms"`
	CloseMS   float64 `json:"close_ms"`
}

func millis(t time.Duration) float64 { return float64(t) / float64(time.Millisecond) }

func measure(requests, rows int, call func(int) error) (phase, error) {
	times := make([]time.Duration, requests)
	start := time.Now()
	for i := range requests {
		begin := time.Now()
		if err := call(i); err != nil {
			return phase{}, err
		}
		times[i] = time.Since(begin)
	}
	total := time.Since(start)
	sorted := slices.Clone(times)
	slices.Sort(sorted)
	q := func(percent int) float64 {
		i := (len(sorted)*percent+99)/100 - 1
		return float64(sorted[i]) / float64(time.Microsecond)
	}
	return phase{
		Operations: requests * rows, Requests: requests, ElapsedMS: millis(total),
		OpsPerSec: float64(requests*rows) / total.Seconds(),
		P50US:     q(50), P95US: q(95), P99US: q(99), CallNS: times,
	}, nil
}

func run(root string, n int) (r receipt, err error) {
	info, err := os.Stat(root)
	if err != nil {
		return r, err
	}
	if !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return r, errors.New("expected a disposable private benchmark root")
	}
	path := filepath.Join(root, "db")
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return r, errors.New("expected no existing db in benchmark root")
	}
	items := make([]item, n*2)
	for i := range items {
		binary.BigEndian.PutUint64(items[i].key[:], uint64(i))
		for j := range items[i].val {
			items[i].val[j] = byte(i*17 + j*29 + 7)
		}
	}
	r.Records, r.BatchSize = n, batchSize
	start := time.Now()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, path)
	d, err := treedb.Open(opts)
	if err != nil {
		return r, err
	}
	r.OpenMS = millis(time.Since(start))
	defer func() {
		if d != nil {
			start := time.Now()
			err = errors.Join(err, d.Close())
			r.CloseMS = millis(time.Since(start))
		}
	}()
	if d.DurabilityMode() != "wal_on_sync" || d.ResolvedProfile() != treedb.ProfileCommandWALDurable {
		return r, errors.New("unexpected durability profile")
	}

	r.Set, err = measure(n, 1, func(i int) error {
		return d.SetSync(items[i].key[:], items[i].val[:])
	})
	if err != nil {
		return r, err
	}
	r.Batch, err = measure(n/batchSize, batchSize, func(i int) (err error) {
		b := d.NewBatchWithSize(batchSize)
		defer func() { err = errors.Join(err, b.Close()) }()
		off := n + i*batchSize
		for j := off; j < off+batchSize; j++ {
			if err := b.Set(items[j].key[:], items[j].val[:]); err != nil {
				return err
			}
		}
		return b.WriteSync()
	})
	if err != nil {
		return r, err
	}
	// The actual C ABI has no checkpoint. Use the common boundary.
	start = time.Now()
	err = d.Close()
	d = nil
	if err != nil {
		return r, err
	}
	d, err = treedb.Open(opts)
	r.ReopenMS = millis(time.Since(start))
	if err != nil {
		return r, err
	}
	index := func(i int) int { return (i*405 + 131) & (n - 1) }
	var out [valueBytes]byte
	get := func(i int) error {
		k := index(i)
		v, e := d.GetAppend(items[k].key[:], out[:0])
		if e != nil {
			return e
		}
		if !bytes.Equal(items[k].val[:], v) {
			return fmt.Errorf("get %d returned wrong bytes", k)
		}
		return nil
	}
	for i := range n {
		if err = get(i); err != nil {
			return r, err
		}
	}
	r.Get, err = measure(n, 1, get)
	if err != nil {
		return r, err
	}
	var batchOut [batchSize * valueBytes]byte
	readBatch := func(i int) error {
		snap := d.AcquireSnapshot()
		if snap == nil {
			return errors.New("could not acquire snapshot")
		}
		defer snap.Close()
		for j := range batchSize {
			k := index(i*batchSize + j)
			pos := j * valueBytes
			got, err := snap.GetAppend(items[k].key[:], batchOut[pos:pos:pos+valueBytes])
			if err != nil {
				return err
			}
			if !bytes.Equal(items[k].val[:], got) {
				return fmt.Errorf("batch get %d row %d returned wrong bytes", i, j)
			}
		}
		return nil
	}
	for i := range n / batchSize {
		if err = readBatch(i); err != nil {
			return r, err
		}
	}
	r.GetBatch, err = measure(n/batchSize, batchSize, readBatch)
	if err != nil {
		return r, err
	}
	r.Scan, err = measure(n/batchSize, batchSize, func(i int) (err error) {
		lo := n + i*batchSize
		hi := lo + batchSize
		it, e := d.Iterator(items[lo].key[:], nil)
		if e != nil {
			return e
		}
		defer func() { err = errors.Join(err, it.Close()) }()
		j := lo
		var k []byte
		for ; j < hi && it.Valid(); it.Next() {
			k = it.KeyCopy(k[:0])
			if !bytes.Equal(k, items[j].key[:]) || !bytes.Equal(it.Value(), items[j].val[:]) {
				return fmt.Errorf("scan request %d row %d returned wrong bytes or count", i, j-lo)
			}
			j++
		}
		if j != hi {
			return errors.Join(it.Error(), fmt.Errorf("scan request %d got %d rows", i, j-lo))
		}
		return it.Error()
	})
	if err != nil {
		return r, err
	}
	return r, nil
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: treedb-native-bench <private-root-dir> <power-of-two-count>")
		os.Exit(2)
	}
	n, err := strconv.Atoi(os.Args[2])
	if err != nil || n < batchSize || n > 65536 || n&(n-1) != 0 {
		fmt.Fprintln(os.Stderr, "record count must be a power of two from 64 to 65536")
		os.Exit(2)
	}
	r, err := run(os.Args[1], n)
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(r)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
