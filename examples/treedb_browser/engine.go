package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
)

func openEngine(dir string) (*treedb.DB, error) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.CommandWALSegmentTargetBytes = 1 << 20
	return treedb.Open(opts)
}

type point struct {
	p50, p95, p99 float64
}

func percentileMicros(values []time.Duration) point {
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	q := func(p int) float64 {
		return float64(values[(len(values)*p+99)/100-1]) / float64(time.Microsecond)
	}
	return point{q(50), q(95), q(99)}
}

type measurement struct {
	Operations  int     `json:"operations"`
	OpsPerSec   float64 `json:"ops_per_second"`
	P50US       float64 `json:"p50_us"`
	P95US       float64 `json:"p95_us"`
	P99US       float64 `json:"p99_us"`
	BytesPerOp  float64 `json:"go_bytes_per_op"`
	AllocsPerOp float64 `json:"go_allocs_per_op"`
}

type results struct {
	Profile    string      `json:"profile"`
	WALMode    string      `json:"wal_enabled"`
	ValueBytes int         `json:"value_bytes"`
	BatchSize  int         `json:"batch_size"`
	Write      measurement `json:"set_sync"`
	Batch      measurement `json:"write_sync_batch"`
	Read       measurement `json:"get"`
	Scan       measurement `json:"scan64"`
}

func measure(opsPerCall, calls int, fn func(int) error) (measurement, error) {
	samples := make([]time.Duration, calls)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	total := time.Now()
	for i := range samples {
		t := time.Now()
		if err := fn(i); err != nil {
			return measurement{}, err
		}
		samples[i] = time.Since(t)
	}
	elapsed := time.Since(total)
	runtime.ReadMemStats(&after)
	p := percentileMicros(samples)
	count := opsPerCall * calls
	return measurement{count, float64(count) / elapsed.Seconds(), p.p50, p.p95, p.p99,
		float64(after.TotalAlloc-before.TotalAlloc) / float64(count),
		float64(after.Mallocs-before.Mallocs) / float64(count)}, nil
}

func keyOf(n int) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(n))
}

// Run the same public Go API workload inside native Go and browser Go/Wasm.
// Timing excludes opening the DB, Worker message transport, and checkpoint,
// but includes the selected synchronous ACK in the write lanes.
func benchmark(db *treedb.DB, n, valueBytes int) (results, error) {
	const batchSize, window = 64, 64
	if n < 128 || n > 100_000 || n%batchSize != 0 || valueBytes < 16 || valueBytes > 4096 {
		return results{}, fmt.Errorf("invalid benchmark shape")
	}
	r := results{Profile: db.DurabilityMode(), ValueBytes: valueBytes, BatchSize: batchSize}
	values := make([][]byte, 64)
	for i := range values {
		v := make([]byte, valueBytes)
		x := uint32(i+1) * 0x9e3779b9
		for j := range v {
			x ^= x << 13
			x ^= x >> 17
			x ^= x << 5
			v[j] = byte(x)
		}
		values[i] = v
	}
	valueFor := func(i int) []byte { return values[i%len(values)] }
	var err error
	r.Write, err = measure(1, n, func(i int) error { return db.SetSync(keyOf(i), valueFor(i)) })
	if err != nil {
		return r, fmt.Errorf("point: %w", err)
	}
	r.Batch, err = measure(batchSize, n/batchSize, func(i int) error {
		b := db.NewBatch()
		for j := 0; j < batchSize; j++ {
			k := n + i*batchSize + j
			if err := b.Set(keyOf(k), valueFor(k)); err != nil {
				return errors.Join(err, b.Close())
			}
		}
		return errors.Join(b.WriteSync(), b.Close())
	})
	if err != nil {
		return r, fmt.Errorf("batch: %w", err)
	}
	if err := db.Checkpoint(); err != nil {
		return r, fmt.Errorf("checkpoint: %w", err)
	}
	// Deterministic shuffled point reads; verify each byte inside both lanes.
	r.Read, err = measure(1, n*4, func(i int) error {
		key := (i*3989 + 17) % (2 * n)
		got, err := db.Get(keyOf(key))
		if err != nil {
			return err
		}
		if !bytes.Equal(got, valueFor(key)) {
			return fmt.Errorf("read mismatch at %d", i)
		}
		return nil
	})
	if err != nil {
		return r, err
	}
	r.Scan, err = measure(window, n/window, func(i int) error {
		start := (i * 1061) % (2*n - window)
		iter, err := db.Iterator(keyOf(start), keyOf(start+window))
		if err != nil {
			return err
		}
		k := 0
		for ; iter.Valid(); iter.Next() {
			if !bytes.Equal(iter.Key(), keyOf(start+k)) || !bytes.Equal(iter.Value(), valueFor(start+k)) {
				return errors.Join(fmt.Errorf("scan mismatch at %d", start+k), iter.Close())
			}
			k++
		}
		if k != window {
			err = fmt.Errorf("scan count %d, expected %d", k, window)
		}
		return errors.Join(err, iter.Error(), iter.Close())
	})
	r.WALMode = db.Stats()["treedb.command_wal.enabled"]
	return r, err
}
