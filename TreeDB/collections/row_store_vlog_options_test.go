package collections

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestRowStoreStorageOptions_ModesAndValidation(t *testing.T) {
	if err := ConfigureRowStoreStorage(nil, RowStoreCompressionDefaultLZ4, 0); err == nil {
		t.Fatal("expected error for nil options")
	}
	if err := ConfigureRowStoreStorage(&backenddb.Options{}, RowStoreCompressionDefaultLZ4, -1); err == nil {
		t.Fatal("expected error for negative targetBlockBytes")
	}
	if err := ConfigureRowStoreStorage(&backenddb.Options{}, RowStoreCompressionMode("bogus"), 0); err == nil {
		t.Fatal("expected error for unknown mode")
	}

	t.Run("default_and_empty", func(t *testing.T) {
		for _, mode := range []RowStoreCompressionMode{"", RowStoreCompressionDefaultLZ4} {
			var opts backenddb.Options
			opts.ValueLog.ForcePointers = true
			opts.ValueLog.AllowOuterLeafZSTD = true
			if err := ConfigureRowStoreStorage(&opts, mode, 0); err != nil {
				t.Fatalf("ConfigureRowStoreStorage(%q): %v", mode, err)
			}
			if opts.ValueLog.ForcePointers || opts.ValueLog.AllowOuterLeafZSTD {
				t.Fatalf("expected ForcePointers=false and AllowOuterLeafZSTD=false, got %+v", opts.ValueLog)
			}
			if opts.ValueLog.Compression != backenddb.ValueLogCompressionBlock || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockLZ4 {
				t.Fatalf("expected block/lz4, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
			}
		}
	})

	t.Run("outer_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionOuterLeafZSTD, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.IndexOuterLeavesInValueLog || opts.ValueLog.ForcePointers || !opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("unexpected outer-zstd flags: outer=%v force=%v allowZSTD=%v",
				opts.IndexOuterLeavesInValueLog, opts.ValueLog.ForcePointers, opts.ValueLog.AllowOuterLeafZSTD)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionBlock || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected block/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
	})

	t.Run("outer_dict_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionOuterLeafDictZSTD, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.IndexOuterLeavesInValueLog || opts.ValueLog.ForcePointers || !opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("unexpected outer-dict-zstd flags: outer=%v force=%v allowZSTD=%v",
				opts.IndexOuterLeavesInValueLog, opts.ValueLog.ForcePointers, opts.ValueLog.AllowOuterLeafZSTD)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionDict || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected dict/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
	})

	t.Run("microblock_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockZSTD, 64<<10); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 1 {
			t.Fatalf("expected ForcePointers=true PointerThreshold=1, got %+v", opts.ValueLog)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionBlock || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected block/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
		if opts.ValueLog.BlockTargetCompressedBytes != 64<<10 {
			t.Fatalf("BlockTargetCompressedBytes=%d want %d", opts.ValueLog.BlockTargetCompressedBytes, 64<<10)
		}
	})

	t.Run("microblock_dict_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockDictZSTD, 32<<10); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 1 {
			t.Fatalf("expected ForcePointers=true PointerThreshold=1, got %+v", opts.ValueLog)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionDict || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected dict/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
		if opts.ValueLog.BlockTargetCompressedBytes != 32<<10 {
			t.Fatalf("BlockTargetCompressedBytes=%d want %d", opts.ValueLog.BlockTargetCompressedBytes, 32<<10)
		}
	})

	t.Run("switch_microblock_to_outer_clears_pointer_threshold", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockZSTD, 32<<10); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(microblock-zstd): %v", err)
		}
		if !opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 1 {
			t.Fatalf("expected ForcePointers=true PointerThreshold=1, got %+v", opts.ValueLog)
		}
		for _, targetMode := range []RowStoreCompressionMode{
			RowStoreCompressionOuterLeafZSTD,
			RowStoreCompressionOuterLeafDictZSTD,
			RowStoreCompressionDefaultLZ4,
		} {
			if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockZSTD, 32<<10); err != nil {
				t.Fatalf("reset microblock-zstd: %v", err)
			}
			if err := ConfigureRowStoreStorage(&opts, targetMode, 0); err != nil {
				t.Fatalf("ConfigureRowStoreStorage(%q): %v", targetMode, err)
			}
			if opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 0 {
				t.Fatalf("after switch to %q: ForcePointers=%v PointerThreshold=%d want (false, 0)",
					targetMode, opts.ValueLog.ForcePointers, opts.ValueLog.PointerThreshold)
			}
		}
	})
}

func dirFilesSizeBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	err := filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Walk(%q): %v", dir, err)
	}
	return total
}

func TestRowStoreStorageOptions_FormatConfigReopenAndZSTDDiskReduction(t *testing.T) {
	const numDocs = 2000
	docs := make([][]byte, numDocs)
	for i := 0; i < numDocs; i++ {
		docs[i] = []byte(fmt.Sprintf(
			`{"id":%d,"tenant":"acme-analytics","region":"us-west-2","service":"event-ingestor","status":"processed","tags":["clickstream","v2","jsonbench","rowstore"],"metrics":{"latency_ms":%d,"bytes_in":%d,"bytes_out":%d},"payload":"repetitive-structured-json-body-segment-%04d-common-schema-fields"}`,
			i, 10+(i%50), 1024+(i%256), 512+(i%128), i%32,
		))
	}

	writeAndMeasure := func(mode RowStoreCompressionMode, targetBlockBytes int) (string, int64) {
		dir := t.TempDir()
		opts := treedb.Options{
			Dir:                        dir,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
		}
		if err := ConfigureRowStoreStorage(&opts, mode, targetBlockBytes); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(%q): %v", mode, err)
		}
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(%q): %v", mode, err)
		}
		b := db.NewBatch()
		for i, doc := range docs {
			key := []byte(fmt.Sprintf("doc/%06d", i))
			if err := b.Set(key, doc); err != nil {
				_ = b.Close()
				_ = db.Close()
				t.Fatalf("Set(%d): %v", i, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = db.Close()
			t.Fatalf("WriteSync(%q): %v", mode, err)
		}
		if err := b.Close(); err != nil {
			_ = db.Close()
			t.Fatalf("Batch.Close(%q): %v", mode, err)
		}
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("Checkpoint(%q): %v", mode, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close(%q): %v", mode, err)
		}

		// Verify FormatConfig round-trip on reopen.
		cfgDir := dir
		if _, statErr := os.Stat(filepath.Join(dir, "maindb")); statErr == nil {
			cfgDir = filepath.Join(dir, "maindb")
		}
		cfg, ok, err := backenddb.LoadFormatConfig(cfgDir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig(%q): ok=%v err=%v", mode, ok, err)
		}
		var loadedOpts backenddb.Options
		cfg.ApplyToOptions(&loadedOpts)
		if mode == RowStoreCompressionOuterLeafZSTD && !loadedOpts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("reopened FormatConfig lost AllowOuterLeafZSTD for %q", mode)
		}

		reopen, err := treedb.Open(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen(%q): %v", mode, err)
		}
		for _, idx := range []int{0, numDocs / 2, numDocs - 1} {
			got, err := reopen.Get([]byte(fmt.Sprintf("doc/%06d", idx)))
			if err != nil {
				_ = reopen.Close()
				t.Fatalf("Get(%q, %d): %v", mode, idx, err)
			}
			if !bytes.Equal(got, docs[idx]) {
				_ = reopen.Close()
				t.Fatalf("Get(%q, %d) mismatch", mode, idx)
			}
		}
		if err := reopen.Close(); err != nil {
			t.Fatalf("reopen.Close(%q): %v", mode, err)
		}

		vlogBytes := dirFilesSizeBytes(t, backenddb.LeafLogDirPath(cfgDir)) + dirFilesSizeBytes(t, backenddb.ValueLogDirPath(cfgDir))
		return dir, vlogBytes
	}

	_, lz4Bytes := writeAndMeasure(RowStoreCompressionDefaultLZ4, 0)
	_, outerZSTDBytes := writeAndMeasure(RowStoreCompressionOuterLeafZSTD, 0)
	_, microZSTDBytes := writeAndMeasure(RowStoreCompressionMicroblockZSTD, 32<<10)

	t.Logf("JSON doc vlog+leaf_vlog bytes: default-lz4=%d outer-zstd=%d microblock-zstd=%d", lz4Bytes, outerZSTDBytes, microZSTDBytes)
	if outerZSTDBytes == 0 || microZSTDBytes == 0 {
		t.Fatalf("expected non-zero stored bytes: outer-zstd=%d microblock-zstd=%d", outerZSTDBytes, microZSTDBytes)
	}
	if outerZSTDBytes >= lz4Bytes {
		t.Fatalf("expected outer-zstd (%d bytes) to be smaller than default-lz4 (%d bytes)", outerZSTDBytes, lz4Bytes)
	}
	if microZSTDBytes >= lz4Bytes {
		t.Fatalf("expected microblock-zstd (%d bytes) to be smaller than default-lz4 (%d bytes)", microZSTDBytes, lz4Bytes)
	}
}
