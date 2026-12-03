package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"github.com/tetratelabs/wazero"
)

func loadOrBuildGuestWasm(t *testing.T) []byte {
	t.Helper()
	binPath := filepath.Join("..", "..", "bin", "guest.wasm")
	if b, err := os.ReadFile(binPath); err == nil {
		return b
	}
	if _, err := exec.LookPath("rustc"); err != nil {
		t.Skip("bin/guest.wasm missing and rustc not on PATH")
	}
	out := filepath.Join(t.TempDir(), "guest.wasm")
	cmd := exec.Command("rustc", "-C", "opt-level=3", "--target=wasm32-unknown-unknown", "--crate-type=cdylib", filepath.Join("..", "..", "guest.rs"), "-o", out)
	if msg, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build guest.wasm: %v: %s", err, msg)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestGuestRejectsCallsBeforeSetup(t *testing.T) {
	ctx := context.Background()
	d, err := ops.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	r := wazero.NewRuntime(ctx)
	defer r.Close(ctx)
	if err := installStorageImport(ctx, r, d); err != nil {
		t.Fatal(err)
	}
	guest, err := r.Instantiate(ctx, loadOrBuildGuestWasm(t))
	if err != nil {
		t.Fatal(err)
	}
	ret, err := guest.ExportedFunction("run").Call(ctx, 1, 0, 1, 1)
	if err != nil {
		t.Fatalf("run before setup trapped: %v", err)
	}
	if len(ret) != 1 || int64(ret[0]) != -101 {
		t.Fatalf("run before setup returned %d, want -101 (uninitialized)", int64(ret[0]))
	}
	ret, err = guest.ExportedFunction("boundary_smoke").Call(ctx)
	if err != nil {
		t.Fatalf("boundary_smoke before setup trapped: %v", err)
	}
	if len(ret) != 1 || int32(ret[0]) >= 0 {
		t.Fatalf("boundary_smoke before setup returned %d, want negative error", int32(ret[0]))
	}
	ret, err = guest.ExportedFunction("keys_at").Call(ctx, 0)
	if err != nil || len(ret) != 1 || uint32(ret[0]) != 0 {
		t.Fatalf("keys_at before setup: ret=%v err=%v, want null (0)", ret, err)
	}
	ret, err = guest.ExportedFunction("result_ptr").Call(ctx)
	if err != nil || len(ret) != 1 || uint32(ret[0]) != 0 {
		t.Fatalf("result_ptr before setup: ret=%v err=%v, want null (0)", ret, err)
	}
	ret, err = guest.ExportedFunction("check_rows").Call(ctx, 0, 1)
	if err != nil || len(ret) != 1 || int32(ret[0]) != -1 {
		t.Fatalf("check_rows before setup: ret=%v err=%v, want -1", ret, err)
	}
}

func TestImportRejectsGuestWithoutMemory(t *testing.T) {
	ctx := context.Background()
	r := wazero.NewRuntime(ctx)
	defer r.Close(ctx)
	// The DoS check must not need a store: reject before dereferencing the DB.
	if err := installStorageImport(ctx, r, nil); err != nil {
		t.Fatal(err)
	}
	// A real wasm32 module with no memory. It imports the exact tdb_io type,
	// and exports probe, a guest function forwarding all arguments unchanged.
	wasm := []byte{
		0x00, 0x61, 0x73, 0x6d, 0x01, 0, 0, 0,
		0x01, 0x0c, 0x01, 0x60, 0x07, 0x7e, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x01, 0x7f,
		0x02, 0x11, 0x01, 0x06, 't', 'r', 'e', 'e', 'd', 'b', 0x06, 't', 'd', 'b', '_', 'i', 'o', 0x00, 0x00,
		0x03, 0x02, 0x01, 0x00,
		0x07, 0x09, 0x01, 0x05, 'p', 'r', 'o', 'b', 'e', 0x00, 0x01,
		0x0a, 0x14, 0x01, 0x12, 0x00, 0x20, 0x00, 0x20, 0x01, 0x20, 0x02, 0x20, 0x03, 0x20, 0x04, 0x20, 0x05, 0x20, 0x06, 0x10, 0x00, 0x0b,
	}
	guest, err := r.Instantiate(ctx, wasm)
	if err != nil {
		t.Fatal(err)
	}
	ret, err := guest.ExportedFunction("probe").Call(ctx, 1, 0, 1, 8, 128, 0, 8)
	if err != nil || len(ret) != 1 || int32(ret[0]) != ops.StatusInvalid {
		t.Fatalf("missing linear memory: %v %v", ret, err)
	}
}

// Minimal wasm32 module with 1 exported memory page (64 KiB) that imports treedb.tdb_io,
// exports probe (forwarding args to tdb_io), and exports grow (calling memory.grow).
var wasmWithMemoryAndGrow = []byte{
	0x00, 0x61, 0x73, 0x6d, 0x01, 0, 0, 0,
	// Type section: type 0 = (i64,i32*6)->i32, type 1 = (i32)->i32
	0x01, 0x11, 0x02,
	0x60, 0x07, 0x7e, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x01, 0x7f,
	0x60, 0x01, 0x7f, 0x01, 0x7f,
	// Import section: treedb.tdb_io : func type 0
	0x02, 0x11, 0x01, 0x06, 't', 'r', 'e', 'e', 'd', 'b', 0x06, 't', 'd', 'b', '_', 'i', 'o', 0x00, 0x00,
	// Function section: func 1 (probe) type 0, func 2 (grow) type 1
	0x03, 0x03, 0x02, 0x00, 0x01,
	// Memory section: 1 page min
	0x05, 0x03, 0x01, 0x00, 0x01,
	// Export section: "memory" mem 0, "probe" func 1, "grow" func 2
	0x07, 0x19, 0x03,
	0x06, 'm', 'e', 'm', 'o', 'r', 'y', 0x02, 0x00,
	0x05, 'p', 'r', 'o', 'b', 'e', 0x00, 0x01,
	0x04, 'g', 'r', 'o', 'w', 0x00, 0x02,
	// Code section: probe forwards args to call 0; grow calls memory.grow(local 0)
	0x0a, 0x1b, 0x02,
	0x12, 0x00, 0x20, 0x00, 0x20, 0x01, 0x20, 0x02, 0x20, 0x03, 0x20, 0x04, 0x20, 0x05, 0x20, 0x06, 0x10, 0x00, 0x0b,
	0x06, 0x00, 0x20, 0x00, 0x40, 0x00, 0x0b,
}

func TestImportMemoryCacheMultiModuleIsolation(t *testing.T) {
	ctx := context.Background()
	d, err := ops.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	r := wazero.NewRuntime(ctx)
	defer r.Close(ctx)
	if err := installStorageImport(ctx, r, d); err != nil {
		t.Fatal(err)
	}

	// 1. Prime cache with a valid-memory guest.
	guestA, err := r.InstantiateWithConfig(ctx, wasmWithMemoryAndGrow, wazero.NewModuleConfig().WithName("guestA"))
	if err != nil {
		t.Fatal(err)
	}
	ret, err := guestA.ExportedFunction("probe").Call(ctx, 1, ops.OpNoop, 1, 8, 128, 0, 16)
	if err != nil || int32(ret[0]) != 128 {
		t.Fatalf("guestA noop: ret=%v err=%v", ret, err)
	}

	// 2. Call from a no-memory guest on the SAME runtime: must NOT reuse guestA's cached memory.
	noMemWasm := []byte{
		0x00, 0x61, 0x73, 0x6d, 0x01, 0, 0, 0,
		0x01, 0x0c, 0x01, 0x60, 0x07, 0x7e, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x01, 0x7f,
		0x02, 0x11, 0x01, 0x06, 't', 'r', 'e', 'e', 'd', 'b', 0x06, 't', 'd', 'b', '_', 'i', 'o', 0x00, 0x00,
		0x03, 0x02, 0x01, 0x00,
		0x07, 0x09, 0x01, 0x05, 'p', 'r', 'o', 'b', 'e', 0x00, 0x01,
		0x0a, 0x14, 0x01, 0x12, 0x00, 0x20, 0x00, 0x20, 0x01, 0x20, 0x02, 0x20, 0x03, 0x20, 0x04, 0x20, 0x05, 0x20, 0x06, 0x10, 0x00, 0x0b,
	}
	noMemGuest, err := r.InstantiateWithConfig(ctx, noMemWasm, wazero.NewModuleConfig().WithName("nomem"))
	if err != nil {
		t.Fatal(err)
	}
	ret, err = noMemGuest.ExportedFunction("probe").Call(ctx, 1, ops.OpNoop, 1, 8, 128, 0, 16)
	if err != nil || int32(ret[0]) != ops.StatusInvalid {
		t.Fatalf("noMemGuest after valid guest: ret=%v err=%v want %d", ret, err, ops.StatusInvalid)
	}

	// 3. Call from a second distinct valid-memory guest writing/reading its own linear memory.
	guestB, err := r.InstantiateWithConfig(ctx, wasmWithMemoryAndGrow, wazero.NewModuleConfig().WithName("guestB"))
	if err != nil {
		t.Fatal(err)
	}
	guestB.Memory().Write(0, []byte("keyB1234"))
	guestB.Memory().Write(16, []byte("valB-hello"))
	ret, err = guestB.ExportedFunction("probe").Call(ctx, 1, ops.OpWrite, 1, 8, 10, 0, 16)
	if err != nil || int32(ret[0]) != 0 {
		t.Fatalf("guestB write: ret=%v err=%v", ret, err)
	}
	ret, err = guestB.ExportedFunction("probe").Call(ctx, 1, ops.OpRead, 1, 8, 10, 0, 64)
	if err != nil || int32(ret[0]) != 10 {
		t.Fatalf("guestB read: ret=%v err=%v", ret, err)
	}
	got, ok := guestB.Memory().Read(64, 10)
	if !ok || string(got) != "valB-hello" {
		t.Fatalf("guestB read bytes=%q ok=%v", got, ok)
	}
}

func TestImportMemoryCacheSurvivesMemoryGrow(t *testing.T) {
	ctx := context.Background()
	d, err := ops.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	r := wazero.NewRuntime(ctx)
	defer r.Close(ctx)
	if err := installStorageImport(ctx, r, d); err != nil {
		t.Fatal(err)
	}
	guest, err := r.Instantiate(ctx, wasmWithMemoryAndGrow)
	if err != nil {
		t.Fatal(err)
	}
	// Prime memory cache on page 0 (0..65535).
	ret, err := guest.ExportedFunction("probe").Call(ctx, 1, ops.OpNoop, 1, 8, 128, 0, 16)
	if err != nil || int32(ret[0]) != 128 {
		t.Fatalf("pre-grow noop: ret=%v err=%v", ret, err)
	}
	// Address in page 1 (65536) must be rejected before grow.
	ret, err = guest.ExportedFunction("probe").Call(ctx, 1, ops.OpNoop, 1, 8, 128, 65536, 65552)
	if err != nil || int32(ret[0]) != ops.StatusInvalid {
		t.Fatalf("pre-grow OOB: ret=%v err=%v want %d", ret, err, ops.StatusInvalid)
	}
	// Grow by 1 page; cached api.Memory must observe the grown backing buffer.
	ret, err = guest.ExportedFunction("grow").Call(ctx, 1)
	if err != nil || int32(ret[0]) != 1 {
		t.Fatalf("memory.grow: ret=%v err=%v", ret, err)
	}
	guest.Memory().Write(65536, []byte("growkey!"))
	guest.Memory().Write(65552, []byte("grown-page-value"))
	ret, err = guest.ExportedFunction("probe").Call(ctx, 1, ops.OpWrite, 1, 8, 16, 65536, 65552)
	if err != nil || int32(ret[0]) != 0 {
		t.Fatalf("post-grow write: ret=%v err=%v", ret, err)
	}
	ret, err = guest.ExportedFunction("probe").Call(ctx, 1, ops.OpRead, 1, 8, 16, 65536, 65600)
	if err != nil || int32(ret[0]) != 16 {
		t.Fatalf("post-grow read: ret=%v err=%v", ret, err)
	}
	got, ok := guest.Memory().Read(65600, 16)
	if !ok || string(got) != "grown-page-value" {
		t.Fatalf("post-grow bytes=%q ok=%v", got, ok)
	}
}
