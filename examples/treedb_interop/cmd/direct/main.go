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
		panic("direct directory seed|verify|run")
	}
	d, e := ops.Open(os.Args[1])
	if e != nil {
		panic(e)
	}
	defer func() {
		if e := d.Close(); e != nil {
			panic(e)
		}
	}()
	switch os.Args[2] {
	case "info":
		fmt.Printf("profile=%s durability=%s\n", d.ResolvedProfile(), d.DurabilityMode())
		return
	case "seed":
		if e := ops.Seed(d); e != nil {
			panic(e)
		}
		return
	case "verify-change":
		n, _ := strconv.Atoi(os.Args[3])
		v, _ := strconv.Atoi(os.Args[4])
		if got := ops.VerifyChanges(d, n, byte(v)); got != ops.N {
			panic(fmt.Errorf("verify-change=%d", got))
		}
		return
	case "verify":
		if got := ops.Verify(d); got != ops.N {
			panic(fmt.Errorf("verify=%d", got))
		}
		return
	}
	if len(os.Args) != 6 || os.Args[2] != "run" {
		panic("direct directory run op width total")
	}
	op, err := strconv.Atoi(os.Args[3])
	if err != nil {
		panic(err)
	}
	b, _ := strconv.Atoi(os.Args[4])
	total, e := strconv.Atoi(os.Args[5])
	if e != nil || (op != ops.OpRead && op != ops.OpWrite && op != ops.OpNoop) || b < 1 || b > 1024 || ops.N%b != 0 || total < 1 || total%b != 0 {
		panic("invalid run dimensions")
	}
	// Prepare the identical application-owned key/value strings outside the timed region.
	k, v := ops.Buffer(ops.N, 0, true)
	out := make([]byte, b*ops.V)
	run := func(t int) uint64 {
		var sum uint64
		if op == ops.OpNoop {
			clear(out)
		}
		for i := 0; i < t; i += b {
			s := i & (ops.N - 1)
			vals := out
			if op == ops.OpWrite {
				vals = v[s*ops.V : (s+b)*ops.V]
			}
			rc := ops.IO(d, op, b, ops.K, ops.V, k[s*ops.K:(s+b)*ops.K], vals)
			if op == ops.OpRead || op == ops.OpNoop {
				if rc != int32(len(out)) {
					panic(rc)
				}
				for j := 0; j < b; j++ {
					sum += uint64(out[j*ops.V]) + uint64(out[(j+1)*ops.V-1])
				}
			} else if rc != 0 {
				panic(rc)
			}
		}
		return sum
	}
	if op == ops.OpWrite && os.Getenv("WARMUP_WRITES") == "1" && os.Getenv("EXIT_WITHOUT_CLOSE") != "1" {
		// Warm up WAL/memtable buffers using baseline (rev=0) bytes on 0..b-1 so the timed
		// pass genuinely writes rev-XORed bytes and VerifyChanges stays exact.
		run(b)
	}
	if op == ops.OpWrite {
		rv, _ := strconv.Atoi(os.Getenv("REV"))
		for i := 0; i < ops.N; i++ {
			v[i*ops.V] ^= byte(rv)
		}
	}
	if op == ops.OpRead || op == ops.OpNoop {
		run(ops.N)
	}
	bytes0, objects0 := ops.HeapTotals()
	t := time.Now()
	c := run(total)
	ns := time.Since(t).Nanoseconds()
	bytes1, objects1 := ops.HeapTotals()
	fmt.Printf("%d,%d,%d,%d\n", ns, c, bytes1-bytes0, objects1-objects0)
}
