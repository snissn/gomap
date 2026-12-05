package collections

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crypto"
)

func testTCAFrameCipher(t *testing.T, keyID uint32, seed byte) *crypto.FrameCipher {
	t.Helper()
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed + byte(i)
	}
	ring, err := crypto.NewSingleKeyRing(keyID, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func TestColumnAssetEncryptionBlockAndManager(t *testing.T) {
	fc := testTCAFrameCipher(t, 1, 0x61)
	plain := []byte("sensitive-column-asset-block-payload-987654321")

	// Zero-overhead nil cipher path.
	same, err := SealColumnAssetBlock(nil, 1, 0, plain)
	if err != nil || !bytes.Equal(same, plain) {
		t.Fatalf("SealColumnAssetBlock(nil) = %q, %v", same, err)
	}

	// Sealed block round-trip + AAD binding.
	sealed, err := SealColumnAssetBlock(fc, 7, 4096, plain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	if bytes.Contains(sealed, []byte("sensitive-column-asset")) {
		t.Fatalf("plaintext leaked in sealed .tca block")
	}
	got, err := OpenColumnAssetBlock(fc, 7, 4096, sealed)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("OpenColumnAssetBlock = %q, %v", got, err)
	}
	if _, err := OpenColumnAssetBlock(nil, 7, 4096, sealed); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("OpenColumnAssetBlock(nil) err=%v want ErrMissingKeyRing", err)
	}
	if _, err := OpenColumnAssetBlock(fc, 7, 8192, sealed); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("OpenColumnAssetBlock(wrong offset) err=%v want ErrAuthFailed", err)
	}
	if _, err := OpenColumnAssetBlock(fc, 8, 4096, sealed); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("OpenColumnAssetBlock(wrong fileID) err=%v want ErrAuthFailed", err)
	}

	// Manager round-trip via RegisterColumnAssetCipher.
	rootDir := t.TempDir()
	RegisterColumnAssetCipher(rootDir, fc)
	defer UnregisterColumnAssetCipher(rootDir)

	cfg := ColumnStoreConfig{
		AssetManager: &ColumnAssetManagerConfig{
			Kind:              ColumnAssetManagerValueLogShaped,
			IsolatedNamespace: true,
			Namespace:         "enc_test_ns",
		},
	}
	ref, err := writeColumnPhysicalAssetToManager(rootDir, cfg, plain, 1, 1)
	if err != nil {
		t.Fatalf("writeColumnPhysicalAssetToManager: %v", err)
	}
	assetPath, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	onDisk, err := os.ReadFile(assetPath)
	if err != nil {
		t.Fatalf("ReadFile(.tca): %v", err)
	}
	if bytes.Contains(onDisk, []byte("sensitive-column-asset")) {
		t.Fatalf("plaintext leaked in .tca segment file on disk")
	}

	readBack, err := readColumnPhysicalAssetFromManager(rootDir, ref)
	if err != nil {
		t.Fatalf("readColumnPhysicalAssetFromManager: %v", err)
	}
	if !bytes.Equal(readBack, plain) {
		t.Fatalf("readBack=%q want %q", readBack, plain)
	}

	// Unregister cipher -> fail closed with ErrMissingKeyRing.
	UnregisterColumnAssetCipher(rootDir)
	if _, err := readColumnPhysicalAssetFromManager(rootDir, ref); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("read without cipher err=%v want ErrMissingKeyRing", err)
	}
}
