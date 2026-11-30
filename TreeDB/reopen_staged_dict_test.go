package treedb

import (
	"bytes"
	"fmt"
	"testing"
	"time"
)

func TestNativeCOWStagedBootstrapDictCheckpointReopen(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileCommandWALRelaxed, dir)
	opts.ValueLog.Compression = ValueLogCompressionDict
	opts.ValueLog.PointerThreshold = 64
	opts.FlushThreshold = 256 << 10
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const count = 4000
	makeVal := func(i int) []byte {
		return []byte(fmt.Sprintf(`{"_id":"doc-%06d","tenant":"acme-corp","region":"us-west-2","status":"active","email":"user-%06d@example.com","payload":"%s"}`,
			i, i, bytes.Repeat([]byte("abcdefghij"), 16)))
	}

	// Feed bootstrap samples and write compressible records across multiple
	// flushes so the staged bootstrap dictionary is trained and published
	// atomically with the referencing COW roots.
	for start := 0; start < count; start += 200 {
		end := min(start+200, count)
		vals := make([][]byte, 0, end-start)
		b := db.NewBatch()
		for i := start; i < end; i++ {
			k := []byte(fmt.Sprintf("doc-%06d", i))
			v := makeVal(i)
			vals = append(vals, v)
			if err := b.Set(k, v); err != nil {
				t.Fatalf("Set(%d): %v", i, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write(%d..%d): %v", start, end, err)
		}
		_ = b.Close()
		// Give background dictionary trainer a brief moment after initial samples.
		if start == 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("Reopened Close: %v", err)
		}
	}()

	for i := 0; i < count; i += 37 {
		k := []byte(fmt.Sprintf("doc-%06d", i))
		got, err := reopened.Get(k)
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		want := makeVal(i)
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: got %d bytes, want %d bytes", k, len(got), len(want))
		}
	}
}

func TestNativeCOWStagedBootstrapDictInterruptedBeforeRootCommitReopen(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileNoWALFast, dir)
	opts.ValueLog.Compression = ValueLogCompressionDict
	opts.ValueLog.PointerThreshold = 64
	opts.FlushThreshold = 256 << 10
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	committedKey := []byte("committed-0001")
	committedVal := bytes.Repeat([]byte("committed-payload-"), 16)
	if err := db.Set(committedKey, committedVal); err != nil {
		t.Fatalf("Set committed: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint committed: %v", err)
	}

	// Write additional compressible records without checkpointing and close
	// cleanly; any uncommitted staged dictionary or unreferenced tail frames
	// must not prevent reopen or corrupt previously checkpointed keys.
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("uncheckpointed-%04d", i))
		v := []byte(fmt.Sprintf(`{"_id":"u-%04d","body":"%s"}`, i, bytes.Repeat([]byte("zstd-dict-sample-"), 12)))
		if err := db.Set(k, v); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("Reopened Close: %v", err)
		}
	}()

	got, err := reopened.Get(committedKey)
	if err != nil {
		t.Fatalf("Get(committed): %v", err)
	}
	if !bytes.Equal(got, committedVal) {
		t.Fatalf("committed value mismatch: got %q, want %q", got, committedVal)
	}
}
