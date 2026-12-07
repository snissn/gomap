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

func TestEncryption_CommandWALAppendValueLogValues(t *testing.T) {
	dir := t.TempDir()
	ring := newTestEncryptionKeyRing(t, 1, 0x63)

	opts := Options{
		Dir:               dir,
		CommandWAL:        true,
		EncryptionKeyRing: ring,
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionOff,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const needle = "command-wal-vlog-secret-payload-99887766"
	want := bytes.Repeat([]byte(needle+"-"), 16)
	ptrs, err := d.AppendValueLogValues([][]byte{want})
	if err != nil {
		_ = d.Close()
		t.Fatalf("AppendValueLogValues: %v", err)
	}
	if len(ptrs) != 1 || ptrs[0].FileID == 0 {
		_ = d.Close()
		t.Fatalf("AppendValueLogValues ptrs=%+v want 1 non-zero ptr", ptrs)
	}

	b := d.NewBatch()
	ptrBatch, ok := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	if !ok {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("batch does not implement SetPointer")
	}
	key := []byte("cmd-vlog-enc-key")
	if err := ptrBatch.SetPointer(key, ptrs[0]); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()

	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	got, err := d.Get(key)
	if err != nil {
		_ = d.Close()
		t.Fatalf("Get before reopen: %v", err)
	}
	if !bytes.Equal(got, want) {
		_ = d.Close()
		t.Fatalf("Get before reopen mismatch: got len=%d want len=%d", len(got), len(want))
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify value_vlog segments exist and contain zero plaintext.
	entries, err := os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(value_vlog): %v", err)
	}
	var checked int
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(ValueLogDirPath(dir), entry.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", entry.Name(), err)
		}
		if len(raw) == 0 {
			continue
		}
		checked++
		if bytes.Contains(raw, []byte(needle)) {
			t.Fatalf("plaintext %q leaked in value_vlog segment %s", needle, entry.Name())
		}
	}
	if checked == 0 {
		t.Fatalf("expected at least one non-empty value_vlog segment")
	}

	// Reopen with matching key ring and verify clean readback.
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(reopen): %v", err)
	}
	got, err = reopened.Get(key)
	if err != nil {
		_ = reopened.Close()
		t.Fatalf("Get after reopen: %v", err)
	}
	if !bytes.Equal(got, want) {
		_ = reopened.Close()
		t.Fatalf("Get after reopen mismatch: got len=%d want len=%d", len(got), len(want))
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close(reopen): %v", err)
	}
}

func TestEncryption_CommandWALReopenUncheckpointedV2(t *testing.T) {
	for _, tc := range []struct {
		name         string
		journalLanes int
	}{
		{name: "lane0", journalLanes: 1},
		{name: "pooled", journalLanes: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ring := newTestEncryptionKeyRing(t, 1, 0x71)
			opts := Options{
				Dir:               dir,
				CommandWAL:        true,
				JournalLanes:      tc.journalLanes,
				EncryptionKeyRing: ring,
			}
			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open(initial): %v", err)
			}

			const n = 12
			want := make(map[string][]byte, n)
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("reopen-cmdwal-key-%02d", i)
				v := bytes.Repeat([]byte(fmt.Sprintf("reopen-cmdwal-secret-%02d-", i)), 4)
				want[k] = v
				if err := d.SetSync([]byte(k), v); err != nil {
					_ = d.Close()
					t.Fatalf("SetSync(%d): %v", i, err)
				}
			}
			// Close without Checkpoint so the active encrypted V2 WAL segment
			// remains on disk and is probed on reopen.
			if err := d.Close(); err != nil {
				t.Fatalf("Close(initial): %v", err)
			}

			walEntries, err := os.ReadDir(WALDirPath(dir))
			if err != nil {
				t.Fatalf("ReadDir(wal): %v", err)
			}
			var walNonEmpty int
			for _, entry := range walEntries {
				if entry.IsDir() {
					continue
				}
				raw, err := os.ReadFile(filepath.Join(WALDirPath(dir), entry.Name()))
				if err != nil {
					t.Fatalf("ReadFile(wal/%s): %v", entry.Name(), err)
				}
				if len(raw) == 0 {
					continue
				}
				walNonEmpty++
				if bytes.Contains(raw, []byte("reopen-cmdwal-secret-")) {
					t.Fatalf("plaintext leaked in WAL segment %s", entry.Name())
				}
			}
			if walNonEmpty == 0 {
				t.Fatalf("expected non-empty encrypted WAL segment before reopen")
			}

			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("Open(reopen encrypted command WAL): %v", err)
			}
			defer func() { _ = reopened.Close() }()

			for k, wantVal := range want {
				got, err := reopened.Get([]byte(k))
				if err != nil {
					t.Fatalf("reopened.Get(%q): %v", k, err)
				}
				if !bytes.Equal(got, wantVal) {
					t.Fatalf("reopened.Get(%q) mismatch: got len=%d want len=%d", k, len(got), len(wantVal))
				}
			}
		})
	}
}

func TestEncryption_ValueLogRewriteOffline_IncompressibleSingleton(t *testing.T) {
	for _, comp := range []struct {
		name string
		mode ValueLogCompressionMode
	}{
		{name: "compression_off", mode: ValueLogCompressionOff},
		{name: "compression_auto", mode: ValueLogCompressionAuto},
	} {
		t.Run(comp.name, func(t *testing.T) {
			dir := t.TempDir()
			ring, err := crypto.NewSingleKeyRing(1, bytes.Repeat([]byte{0x77}, crypto.AES256KeySize))
			if err != nil {
				t.Fatalf("NewSingleKeyRing: %v", err)
			}
			opts := Options{
				Dir:               dir,
				EncryptionKeyRing: ring,
				ValueLog: ValueLogOptions{
					PointerThreshold: 1,
					Compression:      comp.mode,
				},
			}
			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			// Deterministic incompressible payload so it stays uncompressed even under Auto.
			incompressible := make([]byte, 2048)
			var state uint64 = 0x9e3779b97f4a7c15
			for i := range incompressible {
				state ^= state << 13
				state ^= state >> 7
				state ^= state << 17
				incompressible[i] = byte(state)
			}
			fc, err := crypto.NewFrameCipher(ring)
			if err != nil {
				t.Fatalf("NewFrameCipher: %v", err)
			}
			fileID, err := valuelog.EncodeFileID(0, 1)
			if err != nil {
				t.Fatalf("EncodeFileID: %v", err)
			}
			segPath := filepath.Join(resolveStorageLayout(dir).valueVLogDir, "value-l0-000001.log")
			vw, err := valuelog.NewWriter(segPath, fileID)
			if err != nil {
				t.Fatalf("valuelog.NewWriter: %v", err)
			}
			vw.SetCipher(fc)
			ptr, err := vw.Append(0, nil, 1, incompressible)
			if err != nil {
				t.Fatalf("vw.Append: %v", err)
			}
			if err := vw.Close(); err != nil {
				t.Fatalf("vw.Close: %v", err)
			}
			if err := d.RegisterValueLogSegment(segPath, fileID); err != nil {
				t.Fatalf("RegisterValueLogSegment: %v", err)
			}
			b := d.NewBatch()
			if err := b.(*Batch).SetPointer([]byte("singleton-key"), ptr); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
			if err := b.WriteSync(); err != nil {
				t.Fatalf("WriteSync: %v", err)
			}
			_ = b.Close()
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if _, err := ValueLogRewriteOffline(opts); err != nil {
				t.Fatalf("ValueLogRewriteOffline(%s): %v", comp.name, err)
			}
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("Open(reopen after offline rewrite): %v", err)
			}
			defer func() { _ = reopened.Close() }()
			got, err := reopened.Get([]byte("singleton-key"))
			if err != nil {
				t.Fatalf("reopened.Get: %v", err)
			}
			if !bytes.Equal(got, incompressible) {
				t.Fatalf("reopened value mismatch after offline rewrite: got len=%d want len=%d", len(got), len(incompressible))
			}
		})
	}
}

func TestEncryption_CommandWALReadOnlyReopenWithSegments(t *testing.T) {
	dir := t.TempDir()
	ring := newTestEncryptionKeyRing(t, 1, 0x73)

	opts := Options{
		Dir:                    dir,
		CommandWAL:             true,
		DisableBackgroundPrune: true,
		EncryptionKeyRing:      ring,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(rw, CommandWAL): %v", err)
	}
	for i := 0; i < 8; i++ {
		k := []byte(fmt.Sprintf("cmdwal-ro-key-%02d", i))
		v := []byte(fmt.Sprintf("cmdwal-ro-val-%02d", i))
		if err := d.SetSync(k, v); err != nil {
			t.Fatalf("SetSync(%d): %v", i, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	// Copy the live DB directory (excluding LOCK) into a snapshot directory,
	// mirroring Raft snapshot capture (materializeCapturedRaftSnapshotV1) while
	// non-empty encrypted Command WAL segments remain in wal/.
	snapDir := t.TempDir()
	if err := copyDirExcludingLock(dir, snapDir); err != nil {
		t.Fatalf("copyDirExcludingLock: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close(rw): %v", err)
	}

	walDir := WALDirPath(snapDir)
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir(walDir): %v", err)
	}
	nonEmptyCommitSegs := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, statErr := entry.Info()
		if statErr == nil && info.Size() > 0 {
			nonEmptyCommitSegs++
		}
	}
	if nonEmptyCommitSegs == 0 {
		t.Fatalf("expected non-empty encrypted Command WAL segment in %s", walDir)
	}

	// Open snapshot copy read-only with matching keyring: must succeed even with
	// non-empty encrypted Command WAL segments present in wal/.
	roOpts := Options{
		Dir:               snapDir,
		ReadOnly:          true,
		CommandWAL:        true,
		EncryptionKeyRing: ring,
	}
	ro, err := Open(roOpts)
	if err != nil {
		t.Fatalf("Open(ro, CommandWAL, snapshot copy): %v", err)
	}
	for i := 0; i < 8; i++ {
		k := []byte(fmt.Sprintf("cmdwal-ro-key-%02d", i))
		want := []byte(fmt.Sprintf("cmdwal-ro-val-%02d", i))
		got, err := ro.Get(k)
		if err != nil {
			t.Fatalf("ro.Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("ro.Get(%d) = %q, want %q", i, got, want)
		}
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("Close(ro, snapshot copy): %v", err)
	}

	// Verify read-only open without keyring fails closed with ErrMissingKeyRing.
	roNoKey := roOpts
	roNoKey.EncryptionKeyRing = nil
	if bad, err := Open(roNoKey); err == nil {
		_ = bad.Close()
		t.Fatalf("expected Open(ro, CommandWAL, nil keyring) to fail closed")
	} else if !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("Open(ro, CommandWAL, nil keyring) err = %v, want %v", err, crypto.ErrMissingKeyRing)
	}

	// Reopen the closed original DB read-only as well.
	roClosedOpts := roOpts
	roClosedOpts.Dir = dir
	roAfterClose, err := Open(roClosedOpts)
	if err != nil {
		t.Fatalf("Open(ro, CommandWAL, after close): %v", err)
	}
	defer func() { _ = roAfterClose.Close() }()
	got, err := roAfterClose.Get([]byte("cmdwal-ro-key-07"))
	if err != nil {
		t.Fatalf("roAfterClose.Get: %v", err)
	}
	if !bytes.Equal(got, []byte("cmdwal-ro-val-07")) {
		t.Fatalf("roAfterClose.Get = %q, want %q", got, "cmdwal-ro-val-07")
	}
}

func copyDirExcludingLock(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		base := filepath.Base(path)
		if base == "LOCK" || filepath.Ext(base) == ".lock" {
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
}
