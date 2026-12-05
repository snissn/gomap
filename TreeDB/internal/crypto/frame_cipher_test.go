package crypto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func testKey(seed byte) []byte {
	k := make([]byte, AES256KeySize)
	for i := range k {
		k[i] = seed + byte(i)
	}
	return k
}

func TestFrameCipherRoundTripAndTampering(t *testing.T) {
	ring, err := NewSingleKeyRing(1, testKey(0x10))
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}

	plaintext := []byte("hello compressed treedb frame payload")
	aad := AppendValueLogAAD(nil, 42, 1024)

	sealed, err := fc.SealFrame(nil, plaintext, aad)
	if err != nil {
		t.Fatalf("SealFrame: %v", err)
	}
	if len(sealed) != len(plaintext)+FrameOverhead {
		t.Fatalf("sealed len=%d want %d", len(sealed), len(plaintext)+FrameOverhead)
	}
	if gotID := binary.LittleEndian.Uint32(sealed[:4]); gotID != 1 {
		t.Fatalf("key_id=%d want 1", gotID)
	}

	opened, err := fc.OpenFrame(nil, sealed, aad)
	if err != nil {
		t.Fatalf("OpenFrame: %v", err)
	}
	if !bytes.Equal(opened, plaintext) {
		t.Fatalf("opened=%q want %q", opened, plaintext)
	}

	// Bit flip in ciphertext must fail with ErrAuthFailed.
	flipped := append([]byte(nil), sealed...)
	flipped[len(flipped)-1] ^= 0x01
	if _, err := fc.OpenFrame(nil, flipped, aad); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("flipped ciphertext err=%v want ErrAuthFailed", err)
	}

	// Bit flip in key_id must fail (either ErrKeyNotFound or ErrAuthFailed).
	flippedID := append([]byte(nil), sealed...)
	flippedID[0] ^= 0x01
	if _, err := fc.OpenFrame(nil, flippedID, aad); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("flipped key_id err=%v want ErrKeyNotFound", err)
	}

	// Swapped frame offset in AAD must fail with ErrAuthFailed.
	wrongOffsetAAD := AppendValueLogAAD(nil, 42, 2048)
	if _, err := fc.OpenFrame(nil, sealed, wrongOffsetAAD); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("wrong offset AAD err=%v want ErrAuthFailed", err)
	}

	// Swapped file_id in AAD must fail with ErrAuthFailed.
	wrongFileAAD := AppendValueLogAAD(nil, 43, 1024)
	if _, err := fc.OpenFrame(nil, sealed, wrongFileAAD); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("wrong file_id AAD err=%v want ErrAuthFailed", err)
	}

	// Wrong key under same key_id must fail with ErrAuthFailed.
	wrongRing, err := NewSingleKeyRing(1, testKey(0x99))
	if err != nil {
		t.Fatalf("NewSingleKeyRing(wrong): %v", err)
	}
	wrongFC, err := NewFrameCipher(wrongRing)
	if err != nil {
		t.Fatalf("NewFrameCipher(wrong): %v", err)
	}
	if _, err := wrongFC.OpenFrame(nil, sealed, aad); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("wrong key err=%v want ErrAuthFailed", err)
	}

	// Nil FrameCipher must fail closed with ErrMissingKeyRing.
	var nilFC *FrameCipher
	if _, err := nilFC.OpenFrame(nil, sealed, aad); !errors.Is(err, ErrMissingKeyRing) {
		t.Fatalf("nil cipher OpenFrame err=%v want ErrMissingKeyRing", err)
	}
}

func TestFrameCipherKeyRotation(t *testing.T) {
	k1 := testKey(0x11)
	k2 := testKey(0x22)
	ring1, err := NewSingleKeyRing(1, k1)
	if err != nil {
		t.Fatalf("ring1: %v", err)
	}
	fc1, _ := NewFrameCipher(ring1)

	aad1 := AppendWALAAD(nil, 1, 2, 100)
	ct1, err := fc1.SealFrame(nil, []byte("old-key-frame"), aad1)
	if err != nil {
		t.Fatalf("SealFrame(k1): %v", err)
	}

	// Dual-key ring: active=2, historical=1.
	ring12, err := NewStaticKeyRing(2, map[uint32][]byte{1: k1, 2: k2})
	if err != nil {
		t.Fatalf("ring12: %v", err)
	}
	fc12, _ := NewFrameCipher(ring12)

	// Can still open old key_id=1 frame.
	got1, err := fc12.OpenFrame(nil, ct1, aad1)
	if err != nil || string(got1) != "old-key-frame" {
		t.Fatalf("OpenFrame(k1 via ring12) = %q, %v", got1, err)
	}

	// New frame is sealed under key_id=2.
	aad2 := AppendTCAAAD(nil, 7, 4096)
	ct2, err := fc12.SealFrame(nil, []byte("new-key-frame"), aad2)
	if err != nil {
		t.Fatalf("SealFrame(k2): %v", err)
	}
	if gotID := binary.LittleEndian.Uint32(ct2[:4]); gotID != 2 {
		t.Fatalf("new frame key_id=%d want 2", gotID)
	}

	// Key-2-only ring opens ct2, fails on ct1 with ErrKeyNotFound.
	ring2, err := NewSingleKeyRing(2, k2)
	if err != nil {
		t.Fatalf("ring2: %v", err)
	}
	fc2, _ := NewFrameCipher(ring2)
	if got2, err := fc2.OpenFrame(nil, ct2, aad2); err != nil || string(got2) != "new-key-frame" {
		t.Fatalf("OpenFrame(k2 via ring2) = %q, %v", got2, err)
	}
	if _, err := fc2.OpenFrame(nil, ct1, aad1); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("OpenFrame(k1 via ring2) err=%v want ErrKeyNotFound", err)
	}
}

func BenchmarkFrameCipherSealOpen4096(b *testing.B) {
	ring, err := NewSingleKeyRing(1, testKey(0x55))
	if err != nil {
		b.Fatal(err)
	}
	fc, err := NewFrameCipher(ring)
	if err != nil {
		b.Fatal(err)
	}
	plain := bytes.Repeat([]byte("a"), 4096)
	var aadBuf [16]byte
	aad := AppendValueLogAAD(aadBuf[:0], 7, 4096)
	ctBuf := make([]byte, 0, len(plain)+FrameOverhead)
	ptBuf := make([]byte, 0, len(plain))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ct, err := fc.SealFrame(ctBuf[:0], plain, aad)
		if err != nil {
			b.Fatal(err)
		}
		pt, err := fc.OpenFrame(ptBuf[:0], ct, aad)
		if err != nil {
			b.Fatal(err)
		}
		if len(pt) != len(plain) {
			b.Fatal("length mismatch")
		}
	}
}
