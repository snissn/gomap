package valuelog

import (
	"container/list"
	"sync"
	"sync/atomic"

	"github.com/snissn/compress/zstd"
)

type dictCodecKey struct {
	dictID    uint64
	level     zstd.EncoderLevel
	noEntropy bool
}

type dictCodecEntry struct {
	key      dictCodecKey
	dictCopy []byte
	encPool  *sync.Pool
	decPool  *sync.Pool
}

type dictCodecCache struct {
	mu    sync.Mutex
	cap   int
	ll    *list.List
	items map[dictCodecKey]*list.Element
}

const defaultDictCodecCacheSize = 64

var dictCodecs = newDictCodecCache(defaultDictCodecCacheSize)

type dictCodecsSnapshot struct {
	byKey map[dictCodecKey]*dictCodecEntry
	byID  map[uint64]*dictCodecEntry
}

var dictCodecsSnap atomic.Pointer[dictCodecsSnapshot]

func (c *dictCodecCache) publishSnapshotLocked() {
	if c != dictCodecs {
		return
	}
	if len(c.items) == 0 {
		dictCodecsSnap.Store(nil)
		return
	}
	byKey := make(map[dictCodecKey]*dictCodecEntry, len(c.items))
	byID := make(map[uint64]*dictCodecEntry, len(c.items))
	for k, elem := range c.items {
		entry := elem.Value.(*dictCodecEntry)
		byKey[k] = entry
		if entry != nil && entry.decPool != nil {
			byID[k.dictID] = entry
		}
	}
	dictCodecsSnap.Store(&dictCodecsSnapshot{byKey: byKey, byID: byID})
}

func newDictCodecCache(capacity int) *dictCodecCache {
	if capacity < 0 {
		capacity = 0
	}
	return &dictCodecCache{
		cap:   capacity,
		ll:    list.New(),
		items: make(map[dictCodecKey]*list.Element),
	}
}

func (c *dictCodecCache) getOrAdd(dictID uint64, dict []byte, level zstd.EncoderLevel, noEntropy bool) *dictCodecEntry {
	if c == nil || c.cap == 0 || dictID == 0 || len(dict) == 0 {
		return nil
	}
	level = normalizeDictFrameEncodeLevel(level)
	key := dictCodecKey{dictID: dictID, level: level, noEntropy: noEntropy}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		c.ll.MoveToFront(elem)
		entry := elem.Value.(*dictCodecEntry)
		return entry
	}
	// Copy dict bytes so pooled encoders/decoders never reference an ephemeral slice.
	dictCopy := append([]byte(nil), dict...)
	entry := &dictCodecEntry{
		key:      key,
		dictCopy: dictCopy,
	}
	enc0, err := zstd.NewWriter(nil,
		zstd.WithEncoderDict(dictCopy),
		zstd.WithEncoderLevel(level),
		zstd.WithWindowSize(1<<20),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
		// Trade ratio for throughput: dict-compressed payload streams tend to be
		// match-heavy, so literal entropy coding can be an expensive marginal win.
		zstd.WithNoEntropyCompression(noEntropy),
		zstd.WithDictFastDecode(true),
	)
	if err != nil {
		return nil
	}
	dec0, err := zstd.NewReader(nil,
		zstd.WithDecoderDicts(dictCopy),
		zstd.WithDecodeAllCapLimit(true),
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(512<<20),
		zstd.WithDecoderMaxMemory(1<<30),
	)
	if err != nil {
		enc0.Close()
		return nil
	}
	entry.encPool = &sync.Pool{
		New: func() any {
			enc, _ := zstd.NewWriter(nil,
				zstd.WithEncoderDict(dictCopy),
				zstd.WithEncoderLevel(level),
				zstd.WithWindowSize(1<<20),
				zstd.WithEncoderConcurrency(1),
				zstd.WithEncoderCRC(false),
				zstd.WithNoEntropyCompression(noEntropy),
				zstd.WithDictFastDecode(true),
			)
			return enc
		},
	}
	entry.decPool = &sync.Pool{
		New: func() any {
			dec, _ := zstd.NewReader(nil,
				zstd.WithDecoderDicts(dictCopy),
				zstd.WithDecodeAllCapLimit(true),
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxWindow(512<<20),
				zstd.WithDecoderMaxMemory(1<<30),
			)
			return dec
		},
	}
	entry.encPool.Put(enc0)
	entry.decPool.Put(dec0)
	elem := c.ll.PushFront(entry)
	c.items[key] = elem
	if c.ll.Len() > c.cap {
		tail := c.ll.Back()
		if tail != nil {
			c.ll.Remove(tail)
			old := tail.Value.(*dictCodecEntry)
			delete(c.items, old.key)
		}
	}
	c.publishSnapshotLocked()
	return entry
}

func (c *dictCodecCache) getCachedByID(dictID uint64) *dictCodecEntry {
	if c == nil || c.cap == 0 || dictID == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, elem := range c.items {
		if k.dictID == dictID {
			c.ll.MoveToFront(elem)
			entry := elem.Value.(*dictCodecEntry)
			return entry
		}
	}
	return nil
}

// getCachedDictDecoder returns any cached dictCodecEntry for dictID regardless
// of encoder level/entropy options, since ZSTD decoders depend only on dictID.
func getCachedDictDecoder(dictID uint64) *dictCodecEntry {
	if dictID == 0 {
		return nil
	}
	if snap := dictCodecsSnap.Load(); snap != nil {
		if entry := snap.byID[dictID]; entry != nil && entry.decPool != nil {
			return entry
		}
	}
	return dictCodecs.getCachedByID(dictID)
}

func getDictCodecs(dictID uint64, dict []byte) *dictCodecEntry {
	return getDictCodecsWithOpts(dictID, dict, zstd.SpeedFastest, true)
}

func getDictCodecsWithOpts(dictID uint64, dict []byte, level zstd.EncoderLevel, noEntropy bool) *dictCodecEntry {
	if dictID == 0 {
		return nil
	}
	level = normalizeDictFrameEncodeLevel(level)
	key := dictCodecKey{dictID: dictID, level: level, noEntropy: noEntropy}
	if snap := dictCodecsSnap.Load(); snap != nil {
		if entry := snap.byKey[key]; entry != nil {
			return entry
		}
	}
	return dictCodecs.getOrAdd(dictID, dict, level, noEntropy)
}

// EvictDictCodecs removes cached zstd encoder/decoder entries for the given
// dictionary IDs from the global dict codec cache and lock-free snapshot.
func EvictDictCodecs(dictIDs []uint64) {
	if len(dictIDs) == 0 || dictCodecs == nil {
		return
	}
	idSet := make(map[uint64]struct{}, len(dictIDs))
	for _, id := range dictIDs {
		if id != 0 {
			idSet[id] = struct{}{}
		}
	}
	if len(idSet) == 0 {
		return
	}
	dictCodecs.mu.Lock()
	removed := false
	for k, elem := range dictCodecs.items {
		if _, ok := idSet[k.dictID]; ok {
			dictCodecs.ll.Remove(elem)
			delete(dictCodecs.items, k)
			removed = true
		}
	}
	if removed {
		dictCodecs.publishSnapshotLocked()
	}
	dictCodecs.mu.Unlock()
}
