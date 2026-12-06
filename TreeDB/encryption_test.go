package treedb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

func testEncryptionKeyBytes(seed byte) []byte {
	k := make([]byte, 32)
	for i := range k {
		k[i] = seed + byte(i)
	}
	return k
}

func findValueLogSegments(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			if matched, _ := filepath.Match("value-*.log", d.Name()); matched {
				if info, statErr := d.Info(); statErr == nil && info.Size() > 0 {
					out = append(out, path)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", root, err)
	}
	return out
}

func TestEncryptionReopenVerifyAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	ring1, err := NewSingleKeyRing(1, testEncryptionKeyBytes(0x11))
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}

	opts := Options{
		Dir:               dir,
		EncryptionKeyRing: ring1,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockZSTD,
		},
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	want := make(map[string][]byte, 32)
	for i := 0; i < 32; i++ {
		k := fmt.Sprintf("enc-key-%03d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf("top-secret-payload-%03d-", i)), 64)
		want[k] = v
		if err := d.Set([]byte(k), v); err != nil {
			_ = d.Close()
			t.Fatalf("Set(%s): %v", k, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify no plaintext secret exists in any value_vlog segment file.
	vlogFiles := findValueLogSegments(t, dir)
	if len(vlogFiles) == 0 {
		t.Fatalf("expected at least one value_vlog segment file")
	}
	for _, f := range vlogFiles {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", f, err)
		}
		if bytes.Contains(raw, []byte("top-secret-payload")) {
			t.Fatalf("plaintext secret leaked in %s", f)
		}
	}

	// (a) Reopen with correct key ring -> all keys read back cleanly.
	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen(valid key): %v", err)
	}
	for k, v := range want {
		got, err := d2.Get([]byte(k))
		if err != nil {
			_ = d2.Close()
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, v) {
			_ = d2.Close()
			t.Fatalf("Get(%s) value mismatch", k)
		}
	}
	if err := d2.Close(); err != nil {
		t.Fatalf("Close(d2): %v", err)
	}

	// (c1) Reopen without key ring -> fail closed with ErrMissingKeyRing.
	optsNoKey := opts
	optsNoKey.EncryptionKeyRing = nil
	dNoKey, err := Open(optsNoKey)
	if err == nil {
		_, getErr := dNoKey.Get([]byte("enc-key-000"))
		_ = dNoKey.Close()
		if !errors.Is(getErr, ErrMissingKeyRing) {
			t.Fatalf("Get(no key) err=%v want ErrMissingKeyRing", getErr)
		}
	} else if !errors.Is(err, ErrMissingKeyRing) {
		t.Fatalf("Open(no key) err=%v want ErrMissingKeyRing", err)
	}

	// (c2) Reopen with wrong key -> fail closed with ErrAuthFailed.
	wrongRing, err := NewSingleKeyRing(1, testEncryptionKeyBytes(0x99))
	if err != nil {
		t.Fatalf("NewSingleKeyRing(wrong): %v", err)
	}
	optsWrong := opts
	optsWrong.EncryptionKeyRing = wrongRing
	dWrong, err := Open(optsWrong)
	if err == nil {
		_, getErr := dWrong.Get([]byte("enc-key-000"))
		_ = dWrong.Close()
		if !errors.Is(getErr, ErrAuthFailed) {
			t.Fatalf("Get(wrong key) err=%v want ErrAuthFailed", getErr)
		}
	} else if !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("Open(wrong key) err=%v want ErrAuthFailed", err)
	}
}

func TestEncryptionBitFlipTamperingFailsAuthentication(t *testing.T) {
	dir := t.TempDir()
	ring1, err := NewSingleKeyRing(1, testEncryptionKeyBytes(0x22))
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	opts := Options{
		Dir:               dir,
		EncryptionKeyRing: ring1,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
		},
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := d.Set([]byte("tamper-key"), bytes.Repeat([]byte("tamper-target-"), 32)); err != nil {
		_ = d.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	vlogFiles := findValueLogSegments(t, dir)
	if len(vlogFiles) == 0 {
		t.Fatalf("expected value_vlog file")
	}
	// Flip last byte of first record and recompute its CRC32 so AEAD must reject it.
	raw, err := os.ReadFile(vlogFiles[0])
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(raw) < 24 {
		t.Fatalf("unexpectedly small value_vlog file: %d", len(raw))
	}
	bodyLen := int(binary.LittleEndian.Uint32(raw[16:20]))
	recEnd := 20 + bodyLen
	if recEnd > len(raw) {
		t.Fatalf("invalid recEnd %d > %d", recEnd, len(raw))
	}
	raw[recEnd-1] ^= 0x01
	binary.LittleEndian.PutUint32(raw[0:4], crc.Checksum(raw[4:recEnd]))
	if err := os.WriteFile(vlogFiles[0], raw, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer d2.Close()
	if _, err := d2.Get([]byte("tamper-key")); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("Get(tampered) err=%v want ErrAuthFailed", err)
	}
}

func TestEncryptionKeyRotationRewriteAndGC(t *testing.T) {
	dir := t.TempDir()
	k1 := testEncryptionKeyBytes(0x31)
	k2 := testEncryptionKeyBytes(0x32)

	ring1, err := NewSingleKeyRing(1, k1)
	if err != nil {
		t.Fatalf("ring1: %v", err)
	}
	ring12, err := NewStaticKeyRing(2, map[uint32][]byte{1: k1, 2: k2})
	if err != nil {
		t.Fatalf("ring12: %v", err)
	}
	ring2, err := NewSingleKeyRing(2, k2)
	if err != nil {
		t.Fatalf("ring2: %v", err)
	}

	baseOpts := Options{
		Dir: dir,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockSnappy,
		},
	}

	// Phase 1: Write initial dataset under key_id=1.
	opts1 := baseOpts
	opts1.EncryptionKeyRing = ring1
	d1, err := Open(opts1)
	if err != nil {
		t.Fatalf("Open(k1): %v", err)
	}
	want := make(map[string][]byte, 20)
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("rot-k-%02d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf("v1-data-%02d-", i)), 64)
		want[k] = v
		if err := d1.Set([]byte(k), v); err != nil {
			_ = d1.Close()
			t.Fatalf("Set(k1): %v", err)
		}
	}
	if err := d1.Checkpoint(); err != nil {
		_ = d1.Close()
		t.Fatalf("Checkpoint(k1): %v", err)
	}
	if err := d1.Close(); err != nil {
		t.Fatalf("Close(k1): %v", err)
	}

	// Phase 2: Reopen with dual ring {1, 2} (active=2), rewrite value log + GC to evacuate key_id=1 segments.
	opts12 := baseOpts
	opts12.EncryptionKeyRing = ring12
	d12, err := Open(opts12)
	if err != nil {
		t.Fatalf("Open(k12): %v", err)
	}
	ctx := context.Background()
	if _, err := d12.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{}); err != nil {
		_ = d12.Close()
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if err := d12.Checkpoint(); err != nil {
		_ = d12.Close()
		t.Fatalf("Checkpoint(k12): %v", err)
	}
	if _, err := d12.ValueLogGC(ctx, ValueLogGCOptions{}); err != nil {
		_ = d12.Close()
		t.Fatalf("ValueLogGC: %v", err)
	}
	if err := d12.Close(); err != nil {
		t.Fatalf("Close(k12): %v", err)
	}

	// Phase 3: Reopen with key_id=2 ONLY (key_id=1 retired!) -> all keys must read cleanly!
	opts2 := baseOpts
	opts2.EncryptionKeyRing = ring2
	d2, err := Open(opts2)
	if err != nil {
		t.Fatalf("Open(k2-only): %v", err)
	}
	defer d2.Close()
	for k, v := range want {
		got, err := d2.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) after rotation: %v", k, err)
		}
		if !bytes.Equal(got, v) {
			t.Fatalf("Get(%s) mismatch after rotation", k)
		}
	}
}
