package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
)

const (
	// KeyIDSize is the byte length of the little-endian uint32 key_id prefix.
	KeyIDSize = 4
	// NonceSize is the standard 96-bit AES-GCM nonce length.
	NonceSize = 12
	// TagSize is the standard 128-bit AES-GCM authentication tag length.
	TagSize = 16
	// FrameOverhead is the fixed per-frame byte overhead: key_id + nonce + tag.
	FrameOverhead = KeyIDSize + NonceSize + TagSize
	// AES256KeySize is the required key length in bytes for StaticKeyRing.
	AES256KeySize = 32

	maxPooledScratchCap = 4 << 20 // 4 MiB
)

var (
	// ErrMissingKeyRing indicates an encrypted frame or operation requires a
	// KeyRing / FrameCipher, but none was configured.
	ErrMissingKeyRing = errors.New("crypto: missing encryption key ring")
	// ErrKeyNotFound indicates a frame referenced a key_id not present in the
	// configured KeyRing.
	ErrKeyNotFound = errors.New("crypto: encryption key not found")
	// ErrAuthFailed indicates AEAD authentication failed (corrupted ciphertext,
	// wrong key, or mismatched AAD such as a swapped/replayed frame).
	ErrAuthFailed = errors.New("crypto: frame authentication failed")
	// ErrInvalidKey indicates a supplied key material slice is invalid.
	ErrInvalidKey = errors.New("crypto: invalid encryption key")
)

// KeyRing supplies AEAD ciphers keyed by a 32-bit key identifier.
// Implementations must be safe for concurrent use by multiple goroutines.
type KeyRing interface {
	// ActiveKey returns the key ID and AEAD used for sealing new frames.
	ActiveKey() (keyID uint32, aead cipher.AEAD)
	// KeyByID returns the AEAD for opening a frame tagged with keyID.
	// Unknown key IDs should return ErrKeyNotFound.
	KeyByID(keyID uint32) (cipher.AEAD, error)
}

// StaticKeyRing is an immutable, lock-free AES-256-GCM KeyRing implementation
// suitable for callers and tests.
type StaticKeyRing struct {
	activeKeyID uint32
	activeAEAD  cipher.AEAD
	keys        map[uint32]cipher.AEAD
}

// NewStaticKeyRing constructs an immutable AES-256-GCM KeyRing from raw 32-byte
// keys. activeKeyID must exist in keys.
func NewStaticKeyRing(activeKeyID uint32, keys map[uint32][]byte) (*StaticKeyRing, error) {
	if len(keys) == 0 {
		return nil, ErrMissingKeyRing
	}
	aeads := make(map[uint32]cipher.AEAD, len(keys))
	for id, raw := range keys {
		if len(raw) != AES256KeySize {
			return nil, fmt.Errorf("%w: key_id=%d length=%d want %d", ErrInvalidKey, id, len(raw), AES256KeySize)
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: key_id=%d: %v", ErrInvalidKey, id, err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("%w: key_id=%d: %v", ErrInvalidKey, id, err)
		}
		aeads[id] = aead
	}
	active, ok := aeads[activeKeyID]
	if !ok {
		return nil, fmt.Errorf("%w: active key_id=%d", ErrKeyNotFound, activeKeyID)
	}
	return &StaticKeyRing{
		activeKeyID: activeKeyID,
		activeAEAD:  active,
		keys:        aeads,
	}, nil
}

// NewSingleKeyRing constructs a StaticKeyRing containing a single AES-256 key.
func NewSingleKeyRing(keyID uint32, key []byte) (*StaticKeyRing, error) {
	return NewStaticKeyRing(keyID, map[uint32][]byte{keyID: key})
}

// ActiveKey returns the active key ID and AEAD without locking.
func (r *StaticKeyRing) ActiveKey() (uint32, cipher.AEAD) {
	if r == nil {
		return 0, nil
	}
	return r.activeKeyID, r.activeAEAD
}

// KeyByID returns the AEAD for keyID or ErrKeyNotFound.
func (r *StaticKeyRing) KeyByID(keyID uint32) (cipher.AEAD, error) {
	if r == nil {
		return nil, ErrMissingKeyRing
	}
	if keyID == r.activeKeyID && r.activeAEAD != nil {
		return r.activeAEAD, nil
	}
	aead, ok := r.keys[keyID]
	if !ok {
		return nil, fmt.Errorf("%w: key_id=%d", ErrKeyNotFound, keyID)
	}
	return aead, nil
}

type cipherScratch struct {
	nonce  [NonceSize]byte
	aadBuf [64]byte
}

type bufScratch struct {
	buf []byte
}

// FrameCipher seals and opens storage frames using a KeyRing and pooled scratch
// buffers. A nil *FrameCipher represents disabled encryption.
type FrameCipher struct {
	ring        KeyRing
	scratchPool sync.Pool
	bufPool     sync.Pool
}

// NewFrameCipher creates a FrameCipher backed by ring.
func NewFrameCipher(ring KeyRing) (*FrameCipher, error) {
	if ring == nil {
		return nil, ErrMissingKeyRing
	}
	_, aead := ring.ActiveKey()
	if aead == nil {
		return nil, ErrMissingKeyRing
	}
	c := &FrameCipher{ring: ring}
	c.scratchPool.New = func() any { return &cipherScratch{} }
	return c, nil
}

// Ring returns the underlying KeyRing.
func (c *FrameCipher) Ring() KeyRing {
	if c == nil {
		return nil
	}
	return c.ring
}

// Overhead returns the per-frame ciphertext overhead in bytes.
func (c *FrameCipher) Overhead() int {
	if c == nil {
		return 0
	}
	_, aead := c.ring.ActiveKey()
	if aead == nil {
		return FrameOverhead
	}
	return KeyIDSize + aead.NonceSize() + aead.Overhead()
}

// GetScratch borrows a pooled byte slice with at least minCap capacity.
func (c *FrameCipher) GetScratch(minCap int) []byte {
	if minCap <= 0 {
		return nil
	}
	if c != nil {
		if v := c.bufPool.Get(); v != nil {
			s := v.(*bufScratch)
			if cap(s.buf) >= minCap {
				buf := s.buf[:0]
				s.buf = nil
				return buf
			}
		}
	}
	return make([]byte, 0, minCap)
}

// PutScratch returns a borrowed scratch buffer to the pool if within size cap.
func (c *FrameCipher) PutScratch(buf []byte) {
	if c == nil || cap(buf) == 0 || cap(buf) > maxPooledScratchCap {
		return
	}
	c.bufPool.Put(&bufScratch{buf: buf[:0]})
}

// SealFrame encrypts plaintext and appends [key_id(4B LE) || nonce || ciphertext+tag]
// to dst, binding key_id and aad into the AEAD additional authenticated data.
func (c *FrameCipher) SealFrame(dst, plaintext, aad []byte) ([]byte, error) {
	if c == nil || c.ring == nil {
		return nil, ErrMissingKeyRing
	}
	keyID, aead := c.ring.ActiveKey()
	if aead == nil {
		return nil, ErrMissingKeyRing
	}
	nonceSize := aead.NonceSize()
	overhead := aead.Overhead()
	need := len(dst) + KeyIDSize + nonceSize + len(plaintext) + overhead
	if cap(dst) < need {
		grown := make([]byte, len(dst), need)
		copy(grown, dst)
		dst = grown
	}

	sc := c.scratchPool.Get().(*cipherScratch)
	defer c.scratchPool.Put(sc)

	var nonce []byte
	if nonceSize == NonceSize {
		nonce = sc.nonce[:]
	} else {
		nonce = make([]byte, nonceSize)
	}
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}

	fullAAD := buildFullAAD(sc, keyID, aad)

	base := len(dst)
	dst = dst[:base+KeyIDSize+nonceSize]
	binary.LittleEndian.PutUint32(dst[base:base+KeyIDSize], keyID)
	copy(dst[base+KeyIDSize:base+KeyIDSize+nonceSize], nonce)

	return aead.Seal(dst, nonce, plaintext, fullAAD), nil
}

// OpenFrame authenticates and decrypts a frame produced by SealFrame, appending
// the plaintext to dst.
func (c *FrameCipher) OpenFrame(dst, ciphertext, aad []byte) ([]byte, error) {
	if c == nil || c.ring == nil {
		return nil, ErrMissingKeyRing
	}
	if len(ciphertext) < KeyIDSize {
		return nil, fmt.Errorf("%w: frame truncated (%d bytes)", ErrAuthFailed, len(ciphertext))
	}
	keyID := binary.LittleEndian.Uint32(ciphertext[:KeyIDSize])
	aead, err := c.ring.KeyByID(keyID)
	if err != nil {
		return nil, err
	}
	if aead == nil {
		return nil, fmt.Errorf("%w: key_id=%d", ErrKeyNotFound, keyID)
	}
	nonceSize := aead.NonceSize()
	minLen := KeyIDSize + nonceSize + aead.Overhead()
	if len(ciphertext) < minLen {
		return nil, fmt.Errorf("%w: frame truncated (%d < %d)", ErrAuthFailed, len(ciphertext), minLen)
	}

	sc := c.scratchPool.Get().(*cipherScratch)
	defer c.scratchPool.Put(sc)

	fullAAD := buildFullAAD(sc, keyID, aad)
	nonce := ciphertext[KeyIDSize : KeyIDSize+nonceSize]
	sealed := ciphertext[KeyIDSize+nonceSize:]

	plainLen := len(sealed) - aead.Overhead()
	if need := len(dst) + plainLen; cap(dst) < need {
		grown := make([]byte, len(dst), need)
		copy(grown, dst)
		dst = grown
	}

	out, err := aead.Open(dst, nonce, sealed, fullAAD)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrAuthFailed, err)
	}
	return out, nil
}

func buildFullAAD(sc *cipherScratch, keyID uint32, aad []byte) []byte {
	total := KeyIDSize + len(aad)
	var fullAAD []byte
	if total <= len(sc.aadBuf) {
		fullAAD = sc.aadBuf[:total]
	} else {
		fullAAD = make([]byte, total)
	}
	binary.LittleEndian.PutUint32(fullAAD[:KeyIDSize], keyID)
	copy(fullAAD[KeyIDSize:], aad)
	return fullAAD
}

// AppendValueLogAAD appends canonical value-log AAD: ("vlog", file_id, frame_offset).
func AppendValueLogAAD(dst []byte, fileID uint32, frameOffset uint64) []byte {
	base := len(dst)
	if cap(dst) < base+16 {
		grown := make([]byte, base, base+16)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:base+16]
	dst[base+0] = 'v'
	dst[base+1] = 'l'
	dst[base+2] = 'o'
	dst[base+3] = 'g'
	binary.LittleEndian.PutUint32(dst[base+4:base+8], fileID)
	binary.LittleEndian.PutUint64(dst[base+8:base+16], frameOffset)
	return dst
}

// AppendWALAAD appends canonical commitlog WAL AAD: ("wal\x00", lane_id, segment_id, offset).
func AppendWALAAD(dst []byte, laneID, segmentID uint32, offset uint64) []byte {
	base := len(dst)
	if cap(dst) < base+20 {
		grown := make([]byte, base, base+20)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:base+20]
	dst[base+0] = 'w'
	dst[base+1] = 'a'
	dst[base+2] = 'l'
	dst[base+3] = 0
	binary.LittleEndian.PutUint32(dst[base+4:base+8], laneID)
	binary.LittleEndian.PutUint32(dst[base+8:base+12], segmentID)
	binary.LittleEndian.PutUint64(dst[base+12:base+20], offset)
	return dst
}

// AppendTCAAAD appends canonical column-asset (.tca) AAD: ("tca\x00", asset_id, block_offset).
func AppendTCAAAD(dst []byte, assetID, blockOffset uint64) []byte {
	base := len(dst)
	if cap(dst) < base+20 {
		grown := make([]byte, base, base+20)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:base+20]
	dst[base+0] = 't'
	dst[base+1] = 'c'
	dst[base+2] = 'a'
	dst[base+3] = 0
	binary.LittleEndian.PutUint64(dst[base+4:base+12], assetID)
	binary.LittleEndian.PutUint64(dst[base+12:base+20], blockOffset)
	return dst
}

type multiKeyRing struct {
	rings []KeyRing
}

func (m *multiKeyRing) ActiveKey() (uint32, cipher.AEAD) {
	for i := len(m.rings) - 1; i >= 0; i-- {
		if m.rings[i] != nil {
			if id, aead := m.rings[i].ActiveKey(); aead != nil {
				return id, aead
			}
		}
	}
	return 0, nil
}

func (m *multiKeyRing) KeyByID(keyID uint32) (cipher.AEAD, error) {
	for i := len(m.rings) - 1; i >= 0; i-- {
		if m.rings[i] == nil {
			continue
		}
		aead, err := m.rings[i].KeyByID(keyID)
		if err == nil {
			return aead, nil
		}
		if !errors.Is(err, ErrKeyNotFound) {
			return nil, err
		}
	}
	return nil, ErrKeyNotFound
}

type dirCipherEntry struct {
	fc      *FrameCipher
	ciphers []*FrameCipher
}

func pickBestDirCipher(ciphers []*FrameCipher) *FrameCipher {
	if len(ciphers) == 0 {
		return nil
	}
	if len(ciphers) == 1 {
		return ciphers[0]
	}
	rings := make([]KeyRing, 0, len(ciphers))
	for _, c := range ciphers {
		if c != nil && c.ring != nil {
			rings = append(rings, c.ring)
		}
	}
	if len(rings) == 0 {
		return ciphers[len(ciphers)-1]
	}
	fc, err := NewFrameCipher(&multiKeyRing{rings: rings})
	if err != nil {
		return ciphers[len(ciphers)-1]
	}
	return fc
}

var (
	activeDirCiphers atomic.Int32
	dirCipherMu      sync.RWMutex
	dirCiphers       = make(map[string]dirCipherEntry)
)

// RegisterDirCipher associates an optional FrameCipher with a database root
// directory so auxiliary segment layers (such as .tca column assets) can
// resolve the active cipher without widening persisted authority structs.
// Registrations are tracked per handle so closing one read-only handle on a
// shared directory restores the surviving handle's cipher and never strips key
// coverage. Passing nil pops one registration and removes the entry when empty.
func RegisterDirCipher(dir string, fc *FrameCipher) {
	if dir == "" {
		return
	}
	clean := filepath.Clean(dir)
	dirCipherMu.Lock()
	defer dirCipherMu.Unlock()
	if fc == nil {
		if entry, ok := dirCiphers[clean]; ok {
			if len(entry.ciphers) > 0 {
				entry.ciphers = entry.ciphers[:len(entry.ciphers)-1]
			}
			if len(entry.ciphers) == 0 {
				delete(dirCiphers, clean)
				activeDirCiphers.Add(-1)
			} else {
				entry.fc = pickBestDirCipher(entry.ciphers)
				dirCiphers[clean] = entry
			}
		}
		return
	}
	entry, ok := dirCiphers[clean]
	if !ok {
		activeDirCiphers.Add(1)
	}
	entry.ciphers = append(entry.ciphers, fc)
	entry.fc = pickBestDirCipher(entry.ciphers)
	dirCiphers[clean] = entry
}

// UnregisterDirCipher decrements the reference count for dir and removes the
// FrameCipher association once all registered handles have closed.
func UnregisterDirCipher(dir string) {
	RegisterDirCipher(dir, nil)
}

// DirCipher looks up the registered FrameCipher for dir (or its immediate
// parent directory). When no encrypted DB is open, this is a single atomic
// load returning nil.
func DirCipher(dir string) *FrameCipher {
	if activeDirCiphers.Load() == 0 || dir == "" {
		return nil
	}
	clean := filepath.Clean(dir)
	dirCipherMu.RLock()
	entry := dirCiphers[clean]
	if entry.fc == nil {
		if parent := filepath.Dir(clean); parent != clean {
			entry = dirCiphers[parent]
		}
	}
	dirCipherMu.RUnlock()
	return entry.fc
}
