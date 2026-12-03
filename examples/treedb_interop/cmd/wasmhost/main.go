package main

import (
	"context"
	"fmt"
	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

func main() {
	ctx := context.Background()
	if len(os.Args) != 7 || os.Args[2] != "run" {
		panic("wasmhost directory run op width total guest.wasm")
	}
	p := os.Args[1]
	op, err := strconv.Atoi(os.Args[3])
	if err != nil {
		panic(err)
	}
	b, _ := strconv.Atoi(os.Args[4])
	total, e := strconv.Atoi(os.Args[5])
	if e != nil || (op != ops.OpRead && op != ops.OpWrite && op != ops.OpNoop) || b < 1 || b > 1024 || ops.N%b != 0 || total < 1 || total%b != 0 {
		panic("invalid run dimensions")
	}
	d, e := ops.Open(p)
	if e != nil {
		panic(e)
	}
	defer func() {
		if e := d.Close(); e != nil {
			panic(e)
		}
	}()
	// The guest gets only this store. No file/path import or WASI access.
	r := wazero.NewRuntime(ctx)
	defer r.Close(ctx)
	if e := installStorageImport(ctx, r, d); e != nil {
		panic(e)
	}
	wasm, e := os.ReadFile(os.Args[6])
	if e != nil {
		panic(e)
	}
	m, e := r.Instantiate(ctx, wasm)
	if e != nil {
		panic(e)
	}
	rev := 0
	if op == ops.OpWrite {
		rev, _ = strconv.Atoi(os.Getenv("REV"))
	}
	setupFn := m.ExportedFunction("setup")
	runFn := m.ExportedFunction("run")
	var stack [4]uint64
	run := func(t int) uint64 {
		stack[0] = 1
		stack[1] = uint64(op)
		stack[2] = uint64(b)
		stack[3] = uint64(t)
		if e := runFn.CallWithStack(ctx, stack[:]); e != nil {
			panic(e)
		}
		if int64(stack[0]) < 0 {
			panic(int64(stack[0]))
		}
		return stack[0]
	}
	exitWithoutClose := os.Getenv("EXIT_WITHOUT_CLOSE") == "1"
	if op == ops.OpWrite && os.Getenv("WARMUP_WRITES") == "1" && !exitWithoutClose {
		if _, e = setupFn.Call(ctx, 0); e != nil {
			panic(e)
		}
		run(b)
	}
	_, e = setupFn.Call(ctx, uint64(rev))
	if e != nil {
		panic(e)
	}
	rtest, err := m.ExportedFunction("boundary_smoke").Call(ctx)
	if err != nil || len(rtest) != 1 || rtest[0] != 0 {
		panic(fmt.Errorf("Wasm boundary smoke: %v %v", rtest, err))
	}
	if op == ops.OpRead || op == ops.OpNoop {
		run(ops.N)
	}
	bytes0, objects0 := ops.HeapTotals()
	t := time.Now()
	sum := run(total)
	ns := time.Since(t).Nanoseconds()
	bytes1, objects1 := ops.HeapTotals()
	fmt.Printf("%d,%d,%d,%d\n", ns, sum, bytes1-bytes0, objects1-objects0)
	if exitWithoutClose {
		os.Exit(23)
	}
}

type cachedGuestMemory struct {
	mod api.Module
	mem api.Memory
}

// installStorageImport hosts one TreeDB capability; only synchronous returned values cross back.
func installStorageImport(ctx context.Context, r wazero.Runtime, d *ops.DB) error {
	var memCache atomic.Pointer[cachedGuestMemory]
	// Use the low-level operand stack rather than reflecting on a Go function for each key.
	// Offsets and i32 arguments are validated before any byte is borrowed.
	args := []api.ValueType{api.ValueTypeI64, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32}
	result := []api.ValueType{api.ValueTypeI32}
	invalidResult := api.EncodeI32(ops.Invalid)
	_, err := r.NewHostModuleBuilder("treedb").NewFunctionBuilder().WithGoModuleFunction(api.GoModuleFunc(
		func(_ context.Context, m api.Module, s []uint64) {
			h := s[0]
			op := uint32(s[1])
			n := uint32(s[2])
			kw := uint32(s[3])
			vw := uint32(s[4])
			k := uint32(s[5])
			v := uint32(s[6])
			if h != 1 || !ops.ValidShape(int(n), int(kw), int(vw)) {
				s[0] = invalidResult
				return
			}
			var mem api.Memory
			if c := memCache.Load(); c != nil && c.mod == m {
				mem = c.mem
			} else {
				mem = m.ExportedMemory("memory")
				if mem == nil {
					s[0] = invalidResult
					return
				}
				memCache.Store(&cachedGuestMemory{mod: m, mem: mem})
			}
			kLen := n * kw
			vLen := n * vw
			if vw != 0 && uint64(k) < uint64(v)+uint64(vLen) && uint64(v) < uint64(k)+uint64(kLen) {
				s[0] = invalidResult
				return
			}
			kb, ok := mem.Read(k, kLen)
			if !ok {
				s[0] = invalidResult
				return
			}
			vb, ok := mem.Read(v, vLen)
			if !ok {
				s[0] = invalidResult
				return
			}
			s[0] = api.EncodeI32(ops.IO(d, int(op), int(n), int(kw), int(vw), kb, vb))
		}), args, result).Export("tdb_io").Instantiate(ctx)
	return err
}
