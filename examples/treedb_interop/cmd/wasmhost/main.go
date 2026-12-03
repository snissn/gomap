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
		panic("usage: wasmhost <dir> run <op> <batch_size> <total_keys> <guest.wasm>")
	}
	dbDir := os.Args[1]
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
	db, err := ops.Open(dbDir)
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			panic(err)
		}
	}()
	// The guest gets only this store. No file/path import or WASI access.
	rt := wazero.NewRuntime(ctx)
	defer rt.Close(ctx)
	if err := installStorageImport(ctx, rt, db); err != nil {
		panic(err)
	}
	wasmBytes, err := os.ReadFile(os.Args[6])
	if err != nil {
		panic(err)
	}
	mod, err := rt.Instantiate(ctx, wasmBytes)
	if err != nil {
		panic(err)
	}
	rev := 0
	if op == ops.OpWrite {
		rev, _ = strconv.Atoi(os.Getenv("REV"))
	}
	setupFn := mod.ExportedFunction("setup")
	runFn := mod.ExportedFunction("run")
	var stack [4]uint64
	run := func(count int) uint64 {
		stack[0] = 1
		stack[1] = uint64(op)
		stack[2] = uint64(batchSize)
		stack[3] = uint64(count)
		if err := runFn.CallWithStack(ctx, stack[:]); err != nil {
			panic(err)
		}
		if int64(stack[0]) < 0 {
			panic(int64(stack[0]))
		}
		return stack[0]
	}
	exitWithoutClose := os.Getenv("EXIT_WITHOUT_CLOSE") == "1"
	if op == ops.OpWrite && os.Getenv("WARMUP_WRITES") == "1" && !exitWithoutClose {
		if _, err = setupFn.Call(ctx, 0); err != nil {
			panic(err)
		}
		run(batchSize)
	}
	if _, err = setupFn.Call(ctx, uint64(rev)); err != nil {
		panic(err)
	}
	smokeRes, err := mod.ExportedFunction("boundary_smoke").Call(ctx)
	if err != nil || len(smokeRes) != 1 || smokeRes[0] != 0 {
		panic(fmt.Errorf("Wasm boundary smoke: %v %v", smokeRes, err))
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
	if exitWithoutClose {
		os.Exit(23)
	}
}

type cachedGuestMemory struct {
	mod api.Module
	mem api.Memory
}

// installStorageImport hosts one TreeDB capability; only synchronous returned values cross back.
func installStorageImport(ctx context.Context, rt wazero.Runtime, db *ops.DB) error {
	var memCache atomic.Pointer[cachedGuestMemory]
	// Use the low-level operand stack rather than reflecting on a Go function for each key.
	// Offsets and i32 arguments are validated before any byte is borrowed.
	args := []api.ValueType{api.ValueTypeI64, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32}
	result := []api.ValueType{api.ValueTypeI32}
	invalidResult := api.EncodeI32(ops.StatusInvalid)
	_, err := rt.NewHostModuleBuilder("treedb").NewFunctionBuilder().WithGoModuleFunction(api.GoModuleFunc(
		func(_ context.Context, mod api.Module, stack []uint64) {
			handle := stack[0]
			op := uint32(stack[1])
			batchSize := uint32(stack[2])
			keyBytes := uint32(stack[3])
			valueBytes := uint32(stack[4])
			keyPtr := uint32(stack[5])
			valPtr := uint32(stack[6])
			if handle != 1 || !ops.ValidShape(int(batchSize), int(keyBytes), int(valueBytes)) {
				stack[0] = invalidResult
				return
			}
			var mem api.Memory
			if cached := memCache.Load(); cached != nil && cached.mod == mod {
				mem = cached.mem
			} else {
				mem = mod.ExportedMemory("memory")
				if mem == nil {
					stack[0] = invalidResult
					return
				}
				memCache.Store(&cachedGuestMemory{mod: mod, mem: mem})
			}
			keyTotalBytes := batchSize * keyBytes
			valTotalBytes := batchSize * valueBytes
			if valueBytes != 0 && uint64(keyPtr) < uint64(valPtr)+uint64(valTotalBytes) && uint64(valPtr) < uint64(keyPtr)+uint64(keyTotalBytes) {
				stack[0] = invalidResult
				return
			}
			keySlice, ok := mem.Read(keyPtr, keyTotalBytes)
			if !ok {
				stack[0] = invalidResult
				return
			}
			valSlice, ok := mem.Read(valPtr, valTotalBytes)
			if !ok {
				stack[0] = invalidResult
				return
			}
			stack[0] = api.EncodeI32(ops.IO(db, int(op), int(batchSize), int(keyBytes), int(valueBytes), keySlice, valSlice))
		}), args, result).Export("tdb_io").Instantiate(ctx)
	return err
}
