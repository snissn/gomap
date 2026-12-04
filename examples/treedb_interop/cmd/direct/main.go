package main

import (
	"fmt"
	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"os"
	"strconv"
	"time"
)

func main() {
	if len(os.Args) < 3 {
		panic("usage: direct <dir> info|seed|verify|verify-change|run")
	}
	db, err := ops.Open(os.Args[1])
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			panic(err)
		}
	}()
	switch os.Args[2] {
	case "info":
		fmt.Printf("profile=%s durability=%s\n", db.ResolvedProfile(), db.DurabilityMode())
		return
	case "seed":
		if err := ops.Seed(db); err != nil {
			panic(err)
		}
		return
	case "verify-change":
		if len(os.Args) != 5 {
			panic("usage: direct <dir> verify-change <changed_count> <rev>")
		}
		changedCount, err := strconv.Atoi(os.Args[3])
		if err != nil {
			panic(err)
		}
		rev, err := strconv.Atoi(os.Args[4])
		if err != nil {
			panic(err)
		}
		if got := ops.VerifyChanges(db, changedCount, byte(rev)); got != ops.KeyCount {
			panic(fmt.Errorf("verify-change=%d", got))
		}
		return
	case "verify":
		if got := ops.Verify(db); got != ops.KeyCount {
			panic(fmt.Errorf("verify=%d", got))
		}
		return
	}
	if len(os.Args) != 6 || os.Args[2] != "run" {
		panic("usage: direct <dir> run <op> <batch_size> <total_keys>")
	}
	op, err := strconv.Atoi(os.Args[3])
	if err != nil {
		panic(err)
	}
	batchSize, err := strconv.Atoi(os.Args[4])
	if err != nil {
		panic(err)
	}
	totalKeys, err := strconv.Atoi(os.Args[5])
	if err != nil || (op != ops.OpRead && op != ops.OpWrite && op != ops.OpNoop) ||
		batchSize < 1 || batchSize > 1024 || ops.KeyCount%batchSize != 0 || totalKeys < 1 || totalKeys%batchSize != 0 {
		panic("invalid run dimensions")
	}
	// Prepare the identical application-owned key/value buffers outside the timed region.
	keys, vals := ops.FixtureBuffers(ops.KeyCount, 0, true)
	out := make([]byte, batchSize*ops.ValueBytes)
	run := func(count int) uint64 {
		var checksum uint64
		if op == ops.OpNoop {
			clear(out)
		}
		for i := 0; i < count; i += batchSize {
			startIdx := i & (ops.KeyCount - 1)
			valBuf := out
			if op == ops.OpWrite {
				valBuf = vals[startIdx*ops.ValueBytes : (startIdx+batchSize)*ops.ValueBytes]
			}
			rc := ops.IO(db, op, batchSize, ops.KeyBytes, ops.ValueBytes, keys[startIdx*ops.KeyBytes:(startIdx+batchSize)*ops.KeyBytes], valBuf)
			if op == ops.OpRead || op == ops.OpNoop {
				if rc != int32(len(out)) {
					panic(rc)
				}
				for j := 0; j < batchSize; j++ {
					checksum += uint64(out[j*ops.ValueBytes]) + uint64(out[(j+1)*ops.ValueBytes-1])
				}
			} else if rc != 0 {
				panic(rc)
			}
		}
		return checksum
	}
	if op == ops.OpWrite && os.Getenv("WARMUP_WRITES") == "1" && os.Getenv("EXIT_WITHOUT_CLOSE") != "1" {
		// Warm up WAL/memtable buffers using baseline (rev=0) bytes on 0..batchSize-1 so the
		// timed pass genuinely writes rev-XORed bytes and VerifyChanges stays exact.
		run(batchSize)
	}
	if op == ops.OpWrite {
		rev, _ := strconv.Atoi(os.Getenv("REV"))
		for i := 0; i < ops.KeyCount; i++ {
			vals[i*ops.ValueBytes] ^= byte(rev)
		}
	}
	if op == ops.OpRead || op == ops.OpNoop {
		run(ops.KeyCount)
	}
	bytesBefore, objectsBefore := ops.HeapTotals()
	start := time.Now()
	checksum := run(totalKeys)
	elapsedNs := time.Since(start).Nanoseconds()
	bytesAfter, objectsAfter := ops.HeapTotals()
	fmt.Printf("%d,%d,%d,%d\n", elapsedNs, checksum, bytesAfter-bytesBefore, objectsAfter-objectsBefore)
}
