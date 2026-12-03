package main

import (
	"context"
	"testing"

	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"github.com/tetratelabs/wazero"
)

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
