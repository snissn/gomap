package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

func loadGuestWasmBench(b *testing.B) []byte {
	b.Helper()
	binPath := filepath.Join("..", "..", "bin", "guest.wasm")
	if data, err := os.ReadFile(binPath); err == nil {
		return data
	}
	if _, err := exec.LookPath("rustc"); err != nil {
		b.Skip("bin/guest.wasm missing and rustc not on PATH")
	}
	out := filepath.Join(b.TempDir(), "guest.wasm")
	cmd := exec.Command("rustc", "-C", "opt-level=3", "--target=wasm32-unknown-unknown", "--crate-type=cdylib", filepath.Join("..", "..", "guest.rs"), "-o", out)
	if msg, err := cmd.CombinedOutput(); err != nil {
		b.Fatalf("build guest.wasm: %v: %s", err, msg)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		b.Fatal(err)
	}
	return data
}

func setupWasmBench(b *testing.B, rev uint64) (context.Context, *ops.DB, api.Module) {
	b.Helper()
	ctx := context.Background()
	dir := b.TempDir()
	d, err := ops.Open(dir)
	if err != nil {
		b.Fatal(err)
	}
	if err := ops.Seed(d); err != nil {
		d.Close()
		b.Fatal(err)
	}
	if err := d.Close(); err != nil {
		b.Fatal(err)
	}
	d, err = ops.Open(dir)
	if err != nil {
		b.Fatal(err)
	}
	r := wazero.NewRuntime(ctx)
	b.Cleanup(func() {
		_ = r.Close(ctx)
		_ = d.Close()
	})
	if err := installStorageImport(ctx, r, d); err != nil {
		b.Fatal(err)
	}
	m, err := r.Instantiate(ctx, loadGuestWasmBench(b))
	if err != nil {
		b.Fatal(err)
	}
	if _, err := m.ExportedFunction("setup").Call(ctx, rev); err != nil {
		b.Fatal(err)
	}
	return ctx, d, m
}

func benchmarkWasmHost(b *testing.B, op, batchSize, batchTotal uint64) {
	ctx, _, m := setupWasmBench(b, op)
	runFn := m.ExportedFunction("run")
	var stack [4]uint64
	callRun := func() uint64 {
		stack[0] = 1
		stack[1] = op
		stack[2] = batchSize
		stack[3] = batchTotal
		if err := runFn.CallWithStack(ctx, stack[:]); err != nil {
			b.Fatal(err)
		}
		if int64(stack[0]) < 0 {
			b.Fatalf("run op=%d batchSize=%d: rc=%d", op, batchSize, int64(stack[0]))
		}
		return stack[0]
	}
	// Warmup
	_ = callRun()
	b.ReportAllocs()
	b.ResetTimer()
	var sink uint64
	for i := 0; i < b.N; i++ {
		sink += callRun()
	}
	b.StopTimer()
	_ = sink
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(uint64(b.N)*batchTotal), "ns/key")
}

func BenchmarkWasmHost_Noop_1(b *testing.B)        { benchmarkWasmHost(b, ops.OpNoop, 1, 1024) }
func BenchmarkWasmHost_Noop_64(b *testing.B)       { benchmarkWasmHost(b, ops.OpNoop, 64, 1024) }
func BenchmarkWasmHost_WarmGet_1(b *testing.B)     { benchmarkWasmHost(b, ops.OpRead, 1, 1024) }
func BenchmarkWasmHost_WarmGet_64(b *testing.B)    { benchmarkWasmHost(b, ops.OpRead, 64, 1024) }
func BenchmarkWasmHost_SyncUpdate_64(b *testing.B) { benchmarkWasmHost(b, ops.OpWrite, 64, 64) }
