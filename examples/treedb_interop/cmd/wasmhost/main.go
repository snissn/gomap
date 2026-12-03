package main

import (
	"context"
	"fmt"
	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"os"
	"strconv"
	"time"
)

func main() {
	ctx := context.Background()
	p := os.Args[1]
	op, _ := strconv.Atoi(os.Args[3])
	b, _ := strconv.Atoi(os.Args[4])
	total, _ := strconv.Atoi(os.Args[5])
	d, e := ops.Open(p)
	if e != nil {
		panic(e)
	}
	defer func() {
		if e := d.Close(); e != nil {
			panic(e)
		}
	}()
	// The guest gets only this store. No file/path import or WASI access. Host bounds checks both buffers.
	r := wazero.NewRuntime(ctx)
	defer r.Close(ctx)
	invoke := func(m api.Module, h uint64, op, n, kw, vw, k, v uint32) int32 {
		if h != 1 || !ops.ValidShape(int(n), int(kw), int(vw)) {
			return ops.Invalid
		}
		kb, ok := m.Memory().Read(k, n*kw)
		if !ok {
			return ops.Invalid
		}
		if vw != 0 && uint64(k) < uint64(v)+uint64(n*vw) && uint64(v) < uint64(k)+uint64(n*kw) {
			return ops.Invalid
		}
		vb, ok := m.Memory().Read(v, n*vw)
		if !ok {
			return ops.Invalid
		}
		return ops.IO(d, int(op), int(n), int(kw), int(vw), kb, vb)
	}
	// Use the low-level operand stack rather than reflecting on a Go function for each key.
	// Offsets and i32 arguments are validated in invoke above before any byte is borrowed.
	args := []api.ValueType{api.ValueTypeI64, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32}
	result := []api.ValueType{api.ValueTypeI32}
	_, e = r.NewHostModuleBuilder("treedb").NewFunctionBuilder().WithGoModuleFunction(api.GoModuleFunc(
		func(_ context.Context, m api.Module, s []uint64) {
			s[0] = uint64(uint32(invoke(m, s[0], uint32(s[1]), uint32(s[2]), uint32(s[3]), uint32(s[4]), uint32(s[5]), uint32(s[6]))))
		}), args, result).Export("tdb_io").Instantiate(ctx)
	if e != nil {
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
	if op == 1 {
		rev, _ = strconv.Atoi(os.Getenv("REV"))
	}
	_, e = m.ExportedFunction("setup").Call(ctx, uint64(rev))
	if e != nil {
		panic(e)
	}
	rtest, err := m.ExportedFunction("boundary_smoke").Call(ctx)
	if err != nil || len(rtest) != 1 || rtest[0] != 0 {
		panic(fmt.Errorf("Wasm boundary smoke: %v %v", rtest, err))
	}
	run := func(t int) uint64 {
		res, e := m.ExportedFunction("run").Call(ctx, 1, uint64(op), uint64(b), uint64(t))
		if e != nil {
			panic(e)
		}
		if int64(res[0]) < 0 {
			panic(int64(res[0]))
		}
		return res[0]
	}
	if op == 0 {
		run(ops.N)
	}
	bytes0, objects0 := ops.HeapTotals()
	t := time.Now()
	sum := run(total)
	ns := time.Since(t).Nanoseconds()
	bytes1, objects1 := ops.HeapTotals()
	fmt.Printf("%d,%d,%d,%d\n", ns, sum, bytes1-bytes0, objects1-objects0)
	if os.Getenv("EXIT_WITHOUT_CLOSE") == "1" {
		os.Exit(23)
	}
}
