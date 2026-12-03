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
	if err != nil || len(ret) != 1 || int32(ret[0]) != ops.Invalid {
		t.Fatalf("missing linear memory: %v %v", ret, err)
	}
}
