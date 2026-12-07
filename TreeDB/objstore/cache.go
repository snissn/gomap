package objstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

const (
	// DefaultRAMCacheBytes is the default capacity of SharedRangeBlockCache (64 MiB).
	DefaultRAMCacheBytes int64 = 64 << 20

	diskBlockMagic0 = 'T'
	diskBlockMagic1 = 'D'
	diskBlockMagic2 = 'B'
	diskBlockMagic3 = '1'
	diskBlockHeader = 8 // 4-byte magic + 4-byte little-endian CRC32C
)

// BlockKey uniquely identifies a cached range block strictly by the immutable
// content hash of its segment, the block alignment size, and the block index.
// It NEVER keys by relative path so cross-rebuild segments with reused
// filenames cannot poison each other, and including BlockSize prevents readers
// with different block sizes from aliasing different byte ranges.
type BlockKey struct {
	SegmentSHA256 string
	BlockSize     int64
	BlockIdx      int64
}

type lruBlockEntry struct {
	key  BlockKey
	data []byte
	prev *lruBlockEntry
	next *lruBlockEntry
}

// SharedRangeBlockCache is a concurrency-safe, bounded in-memory LRU cache of
// immutable range blocks keyed by (SegmentSHA256, BlockIdx).
type SharedRangeBlockCache struct {
	mu       sync.Mutex
	maxBytes int64
	curBytes int64
	entries  map[BlockKey]*lruBlockEntry
	head     *lruBlockEntry // most recently used
	tail     *lruBlockEntry // least recently used
}

// NewSharedRangeBlockCache creates a bounded in-memory LRU cache. If maxBytes
// is <= 0, DefaultRAMCacheBytes is used.
func NewSharedRangeBlockCache(maxBytes int64) *SharedRangeBlockCache {
	if maxBytes <= 0 {
		maxBytes = DefaultRAMCacheBytes
	}
	return &SharedRangeBlockCache{
		maxBytes: maxBytes,
		entries:  make(map[BlockKey]*lruBlockEntry),
	}
}

// Get returns the immutable cached block bytes for key if present. Callers must
// treat the returned slice as read-only.
func (c *SharedRangeBlockCache) Get(key BlockKey) ([]byte, bool) {
	if c == nil || key.SegmentSHA256 == "" || key.BlockSize <= 0 || key.BlockIdx < 0 {
		return nil, false
	}
	c.mu.Lock()
	e, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		return nil, false
	}
	c.moveToFrontLocked(e)
	data := e.data
	c.mu.Unlock()
	return data, true
}

// Has reports whether key is currently resident in the RAM cache without
// mutating LRU recency or allocating.
func (c *SharedRangeBlockCache) Has(key BlockKey) bool {
	if c == nil || key.SegmentSHA256 == "" || key.BlockSize <= 0 || key.BlockIdx < 0 {
		return false
	}
	c.mu.Lock()
	_, ok := c.entries[key]
	c.mu.Unlock()
	return ok
}

// MaxBytes returns the configured capacity in bytes of the RAM cache.
func (c *SharedRangeBlockCache) MaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.maxBytes
}

// Put inserts a copy of data under key, evicting least-recently-used entries as
// needed to remain within maxBytes. Blocks larger than maxBytes are not cached.
func (c *SharedRangeBlockCache) Put(key BlockKey, data []byte) {
	if c == nil || key.SegmentSHA256 == "" || key.BlockSize <= 0 || key.BlockIdx < 0 || len(data) == 0 {
		return
	}
	size := int64(len(data))
	if size > c.maxBytes {
		return
	}
	cloned := bytes.Clone(data)

	c.mu.Lock()
	defer c.mu.Unlock()

	if existing, ok := c.entries[key]; ok {
		c.curBytes -= int64(len(existing.data))
		existing.data = cloned
		c.curBytes += size
		c.moveToFrontLocked(existing)
		c.evictLocked()
		return
	}

	e := &lruBlockEntry{
		key:  key,
		data: cloned,
	}
	c.entries[key] = e
	c.pushFrontLocked(e)
	c.curBytes += size
	c.evictLocked()
}

// Len returns the number of cached blocks.
func (c *SharedRangeBlockCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	n := len(c.entries)
	c.mu.Unlock()
	return n
}

// Bytes returns the total cached payload bytes currently retained.
func (c *SharedRangeBlockCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	b := c.curBytes
	c.mu.Unlock()
	return b
}

// Clear removes all cached blocks.
func (c *SharedRangeBlockCache) Clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries)
	c.head = nil
	c.tail = nil
	c.curBytes = 0
	c.mu.Unlock()
}

func (c *SharedRangeBlockCache) pushFrontLocked(e *lruBlockEntry) {
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	} else {
		c.tail = e
	}
	c.head = e
}

func (c *SharedRangeBlockCache) removeLocked(e *lruBlockEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (c *SharedRangeBlockCache) moveToFrontLocked(e *lruBlockEntry) {
	if c.head == e {
		return
	}
	c.removeLocked(e)
	c.pushFrontLocked(e)
}

func (c *SharedRangeBlockCache) evictLocked() {
	for c.curBytes > c.maxBytes && c.tail != nil {
		victim := c.tail
		c.removeLocked(victim)
		delete(c.entries, victim.key)
		c.curBytes -= int64(len(victim.data))
	}
}

// DiskRangeBlockCache is an optional persistent local-disk block cache keyed
// strictly by (SegmentSHA256, BlockIdx) with CRC32C (Castagnoli) verification
// via TreeDB/internal/crc. Corrupt or truncated entries are ignored and deleted
// so callers cleanly fall back to remote fetches.
type DiskRangeBlockCache struct {
	dir string
}

// NewDiskRangeBlockCache initializes a persistent disk block cache under dir.
func NewDiskRangeBlockCache(dir string) (*DiskRangeBlockCache, error) {
	cleaned := filepath.Clean(strings.TrimSpace(dir))
	if cleaned == "" || cleaned == "." {
		return nil, errors.New("objstore: DiskRangeBlockCache directory is empty")
	}
	if err := os.MkdirAll(cleaned, 0o755); err != nil {
		return nil, err
	}
	return &DiskRangeBlockCache{dir: cleaned}, nil
}

// Dir returns the root directory of the disk cache.
func (d *DiskRangeBlockCache) Dir() string {
	if d == nil {
		return ""
	}
	return d.dir
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func normalizeSHA256Hex(s string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(s))
	if !isValidSHA256Hex(trimmed) {
		return "", fmt.Errorf("objstore: invalid sha256 hex %q", s)
	}
	return trimmed, nil
}

func (d *DiskRangeBlockCache) blockPath(key BlockKey) (string, error) {
	if d == nil || d.dir == "" {
		return "", errors.New("objstore: disk cache is nil")
	}
	if key.BlockSize <= 0 {
		return "", fmt.Errorf("objstore: non-positive block size %d", key.BlockSize)
	}
	if key.BlockIdx < 0 {
		return "", fmt.Errorf("objstore: negative block index %d", key.BlockIdx)
	}
	sha, err := normalizeSHA256Hex(key.SegmentSHA256)
	if err != nil {
		return "", err
	}
	return filepath.Join(d.dir, sha[:2], sha, "b"+strconv.FormatInt(key.BlockSize, 10), "blk-"+strconv.FormatInt(key.BlockIdx, 10)+".bin"), nil
}

// BlockPathForTest returns the on-disk path for key (useful for verifying
// corruption handling or cache isolation).
func (d *DiskRangeBlockCache) BlockPath(key BlockKey) (string, error) {
	return d.blockPath(key)
}

// Get reads and CRC32C-verifies a cached block from disk. If the file is
// missing, truncated, or fails CRC32C verification, Get returns (nil, false)
// (removing corrupt entries best-effort).
func (d *DiskRangeBlockCache) Get(key BlockKey) ([]byte, bool) {
	if d == nil {
		return nil, false
	}
	p, err := d.blockPath(key)
	if err != nil {
		return nil, false
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil, false
	}
	if len(raw) < diskBlockHeader ||
		raw[0] != diskBlockMagic0 ||
		raw[1] != diskBlockMagic1 ||
		raw[2] != diskBlockMagic2 ||
		raw[3] != diskBlockMagic3 {
		_ = os.Remove(p)
		return nil, false
	}
	wantCRC := binary.LittleEndian.Uint32(raw[4:8])
	payload := raw[diskBlockHeader:]
	if crc.ChecksumCastagnoli(payload) != wantCRC {
		_ = os.Remove(p)
		return nil, false
	}
	return payload, true
}

// Put writes data to the persistent disk cache with a CRC32C header using an
// atomic temporary-file rename.
func (d *DiskRangeBlockCache) Put(key BlockKey, data []byte) error {
	if d == nil || len(data) == 0 {
		return nil
	}
	p, err := d.blockPath(key)
	if err != nil {
		return err
	}
	parent := filepath.Dir(p)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	buf := make([]byte, diskBlockHeader+len(data))
	buf[0] = diskBlockMagic0
	buf[1] = diskBlockMagic1
	buf[2] = diskBlockMagic2
	buf[3] = diskBlockMagic3
	binary.LittleEndian.PutUint32(buf[4:8], crc.ChecksumCastagnoli(data))
	copy(buf[diskBlockHeader:], data)

	tmp, err := os.CreateTemp(parent, ".blk-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(buf); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, p); err != nil {
		return err
	}
	cleanup = false
	return nil
}
