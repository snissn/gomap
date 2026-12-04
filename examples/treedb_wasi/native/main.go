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

type item struct {
	key [8]byte
	val [128]byte
}

func key(i int) (out [8]byte) { binary.BigEndian.PutUint64(out[:], uint64(i)); return out }

type phase struct {
	Operations int     `json:"operations"`
	Requests   int     `json:"requests"`
	ElapsedMS  float64 `json:"elapsed_ms"`
	OpsPerSec  float64 `json:"ops_per_second"`
	P50US      float64 `json:"p50_us"`
	P95US      float64 `json:"p95_us"`
	P99US      float64 `json:"p99_us"`
}

type receipt struct {
	Records      int     `json:"records"`
	BatchSize    int     `json:"batch_size"`
	StartupMS    float64 `json:"startup_ms"`
	OpenMS       float64 `json:"open_ms"`
	Set          phase   `json:"set_sync"`
	Batch        phase   `json:"write_sync_batch"`
	Get          phase   `json:"get"`
	Scan         phase   `json:"scan64"`
	CheckpointMS float64 `json:"checkpoint_ms"`
	CloseMS      float64 `json:"close_ms"`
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
	slices.Sort(times)
	q := func(percent int) float64 {
		i := (len(times)*percent+99)/100 - 1
		return float64(times[i]) / float64(time.Microsecond)
	}
	return phase{
		Operations: requests * rows, Requests: requests, ElapsedMS: millis(total),
		OpsPerSec: float64(requests*rows) / total.Seconds(),
		P50US:     q(50), P95US: q(95), P99US: q(99),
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
	opts.CommandWALSegmentTargetBytes = 1 << 20
	d, err := treedb.Open(opts)
	if err != nil {
		return r, err
	}
	r.OpenMS = millis(time.Since(start))
	defer func() {
		start := time.Now()
		err = errors.Join(err, d.Close())
		r.CloseMS = millis(time.Since(start))
	}()
	if d.DurabilityMode() != "wal_on_sync" {
		return r, errors.New("unexpected durability profile")
	}

	r.Set, err = measure(n, 1, func(i int) error {
		return d.SetSync(items[i].key[:], items[i].val[:])
	})
	if err != nil {
		return r, err
	}
	r.Batch, err = measure(n/batchSize, batchSize, func(i int) (err error) {
		b := d.NewBatch()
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
	start = time.Now()
	err = d.Checkpoint()
	r.CheckpointMS = millis(time.Since(start))
	if err != nil {
		return r, err
	}
	get := func(i int) error {
		k := (i*405 + 131) & (n - 1)
		v, e := d.Get(items[k].key[:])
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
	r.Scan, err = measure(n/batchSize, batchSize, func(i int) (err error) {
		lo := n + i*batchSize
		hi := lo + batchSize
		end := key(hi)
		it, e := d.Iterator(items[lo].key[:], end[:])
		if e != nil {
			return e
		}
		defer func() { err = errors.Join(err, it.Close()) }()
		j := lo
		var k []byte
		for ; it.Valid(); it.Next() {
			k = it.KeyCopy(k[:0])
			if j == hi || !bytes.Equal(k, items[j].key[:]) || !bytes.Equal(it.Value(), items[j].val[:]) {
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
	if err != nil || n < batchSize || n > 1<<20 || n&(n-1) != 0 {
		fmt.Fprintln(os.Stderr, "record count must be a power of two from 64 to 1048576")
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
