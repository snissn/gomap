package db

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func newTestEncryptionKeyRing(t *testing.T, keyID uint32, fill byte) *crypto.StaticKeyRing {
	t.Helper()
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = fill ^ byte(i)
	}
	kr, err := crypto.NewSingleKeyRing(keyID, key[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	return kr
}

func TestEncryption_ReadOnlyReopen(t *testing.T) {
	dir := t.TempDir()
	ring := newTestEncryptionKeyRing(t, 1, 0x31)

	opts := Options{
		Dir:               dir,
		EncryptionKeyRing: ring,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(rw): %v", err)
	}

	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(vlogDir): %v", err)
	}
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	segPath := valuelog.SegmentPath(vlogDir, fileID)
	vw, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	vw.SetCipher(d.frameCipher)

	const n = 24
	vals := make([][]byte, n)
	b := d.NewBatch()
	ptrBatch, ok := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	if !ok {
		t.Fatalf("batch does not implement SetPointer")
	}
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("ro-key-%03d", i))
		v := bytes.Repeat([]byte(fmt.Sprintf("ro-secret-val-%03d-", i)), 16)
		vals[i] = v
		ptr, err := vw.Append(0, nil, uint64(i+1), v)
		if err != nil {
			t.Fatalf("vw.Append(%d): %v", i, err)
		}
		if err := ptrBatch.SetPointer(k, ptr); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := vw.Close(); err != nil {
		t.Fatalf("vw.Close: %v", err)
	}
	if err := d.RegisterValueLogSegment(segPath, fileID); err != nil {
		t.Fatalf("RegisterValueLogSegment: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Close(); err != nil {
		t.Fatalf("Close(rw): %v", err)
	}

	// Reopen read-only with matching key ring: all values must read cleanly.
	roOpts := Options{
		Dir:               dir,
		ReadOnly:          true,
		EncryptionKeyRing: ring,
	}
	ro, err := Open(roOpts)
	if err != nil {
		t.Fatalf("Open(ro, with key): %v", err)
	}
	if crypto.DirCipher(dir) == nil {
		t.Fatalf("expected DirCipher(%q) to be registered while read-only DB is open", dir)
	}
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("ro-key-%03d", i))
		got, err := ro.Get(k)
		if err != nil {
			t.Fatalf("ro.Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("ro.Get(%d) mismatch: got len=%d want len=%d", i, len(got), len(vals[i]))
		}
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("Close(ro): %v", err)
	}
	if crypto.DirCipher(dir) != nil {
		t.Fatalf("expected DirCipher(%q) to be unregistered after read-only DB Close", dir)
	}

	// Also verify openReadOnlyNoLockWithRegistryV6 initializes frameCipher and reads cleanly.
	roNoLock, err := openReadOnlyNoLockWithRegistryV6(roOpts, nil, nil)
	if err != nil {
		t.Fatalf("openReadOnlyNoLockWithRegistryV6(with key): %v", err)
	}
	if crypto.DirCipher(dir) == nil {
		t.Fatalf("expected DirCipher(%q) to be registered while openReadOnlyNoLockWithRegistryV6 DB is open", dir)
	}
	got0, err := roNoLock.Get([]byte("ro-key-000"))
	if err != nil || !bytes.Equal(got0, vals[0]) {
		t.Fatalf("roNoLock.Get(0) mismatch: err=%v len=%d want=%d", err, len(got0), len(vals[0]))
	}
	if err := roNoLock.Close(); err != nil {
		t.Fatalf("Close(roNoLock): %v", err)
	}
	if crypto.DirCipher(dir) != nil {
		t.Fatalf("expected DirCipher(%q) to be unregistered after openReadOnlyNoLockWithRegistryV6 Close", dir)
	}

	// Reopen read-only WITHOUT key ring: must fail closed.
	roNoKey, err := Open(Options{
		Dir:      dir,
		ReadOnly: true,
	})
	if err != nil {
		if !errors.Is(err, crypto.ErrMissingKeyRing) {
			t.Fatalf("Open(ro, no key) err=%v want ErrMissingKeyRing", err)
		}
		return
	}
	defer func() { _ = roNoKey.Close() }()
	_, err = roNoKey.Get([]byte("ro-key-000"))
	if !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("roNoKey.Get err=%v want ErrMissingKeyRing", err)
	}
}

func TestEncryption_PITRExport(t *testing.T) {
	dir := t.TempDir()
	archiveDir := filepath.Join(t.TempDir(), "pitr-archive")
	ring := newTestEncryptionKeyRing(t, 1, 0x57)

	d, err := Open(Options{
		Dir:               dir,
		CommandWAL:        true,
		EncryptionKeyRing: ring,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	for i := 0; i < 8; i++ {
		k := []byte(fmt.Sprintf("pitr-enc-key-%02d", i))
		v := bytes.Repeat([]byte(fmt.Sprintf("pitr-enc-secret-%02d-", i)), 4)
		if err := d.SetSync(k, v); err != nil {
			t.Fatalf("SetSync(%d): %v", i, err)
		}
	}

	manifest, err := ExportPITRBackup(d, archiveDir)
	if err != nil {
		t.Fatalf("ExportPITRBackup(encrypted): %v", err)
	}
	if manifest.MaxLSN == 0 {
		t.Fatalf("expected manifest.MaxLSN > 0, got 0")
	}
	hasWAL := false
	for _, f := range manifest.Files {
		if f.Kind == "wal" {
			hasWAL = true
			break
		}
	}
	if !hasWAL {
		t.Fatalf("expected exported PITR manifest to contain at least one wal entry")
	}
}
