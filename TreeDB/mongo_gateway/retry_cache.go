package mongogateway

import (
	"bytes"
	"encoding/binary"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	retryWriteCacheShards      = 64
	retryWriteCacheCapPerShard = 256
	retryWriteCacheTTL         = 30 * time.Minute
)

// retryWriteKey is a zero-allocation value-type key for single-statement
// retryable writes.
type retryWriteKey struct {
	sessionUUID [16]byte
	txnNumber   int64
	stmtID      int32
}

type retryWriteEntry struct {
	reply     wire.Document
	createdAt int64 // unix nanos
}

type retryWriteShard struct {
	mu      sync.Mutex
	entries map[retryWriteKey]retryWriteEntry
	order   []retryWriteKey
}

type retryWriteCache struct {
	shards [retryWriteCacheShards]retryWriteShard
}

func newRetryWriteCache() *retryWriteCache {
	c := &retryWriteCache{}
	for i := range c.shards {
		c.shards[i].entries = make(map[retryWriteKey]retryWriteEntry, 16)
	}
	return c
}

func (c *retryWriteCache) shardIndex(key retryWriteKey) uint64 {
	h := binary.LittleEndian.Uint64(key.sessionUUID[0:8]) ^ binary.LittleEndian.Uint64(key.sessionUUID[8:16]) ^ uint64(key.txnNumber) ^ uint64(key.stmtID)
	return h & (retryWriteCacheShards - 1)
}

func (c *retryWriteCache) Get(key retryWriteKey) (wire.Document, bool) {
	if c == nil {
		return nil, false
	}
	shard := &c.shards[c.shardIndex(key)]
	now := time.Now().UnixNano()
	shard.mu.Lock()
	entry, ok := shard.entries[key]
	if ok && now-entry.createdAt > int64(retryWriteCacheTTL) {
		delete(shard.entries, key)
		ok = false
	}
	shard.mu.Unlock()
	if !ok {
		return nil, false
	}
	return entry.reply, true
}

func (c *retryWriteCache) Put(key retryWriteKey, reply wire.Document) {
	if c == nil || len(reply) == 0 {
		return
	}
	stored := wire.Document(bytes.Clone(reply))
	now := time.Now().UnixNano()
	shard := &c.shards[c.shardIndex(key)]
	shard.mu.Lock()
	if _, exists := shard.entries[key]; !exists {
		if len(shard.entries) >= retryWriteCacheCapPerShard && len(shard.order) > 0 {
			evict := shard.order[0]
			shard.order = shard.order[1:]
			delete(shard.entries, evict)
		}
		shard.order = append(shard.order, key)
	}
	shard.entries[key] = retryWriteEntry{
		reply:     stored,
		createdAt: now,
	}
	shard.mu.Unlock()
}

func (c *retryWriteCache) DropSession(sessionUUID [16]byte) {
	if c == nil {
		return
	}
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		if len(shard.entries) > 0 {
			for k := range shard.entries {
				if k.sessionUUID == sessionUUID {
					delete(shard.entries, k)
				}
			}
		}
		shard.mu.Unlock()
	}
}

func isRetryableWriteCommand(name string) bool {
	switch name {
	case "insert", "update", "delete", "findAndModify":
		return true
	default:
		return false
	}
}

// extractRetryWriteKey parses (lsid.id, txnNumber, stmtId) from a raw BSON
// command with zero string allocations. Returns ok=false when txnNumber is absent.
func extractRetryWriteKey(command wire.Document) (retryWriteKey, bool) {
	raw := bson.Raw(command)
	txnVal := raw.Lookup("txnNumber")
	if txnVal.IsZero() {
		return retryWriteKey{}, false
	}
	var txnNum int64
	switch txnVal.Type {
	case bson.TypeInt64:
		txnNum, _ = txnVal.Int64OK()
	case bson.TypeInt32:
		v, _ := txnVal.Int32OK()
		txnNum = int64(v)
	default:
		return retryWriteKey{}, false
	}
	lsidDoc, ok := raw.Lookup("lsid").DocumentOK()
	if !ok {
		return retryWriteKey{}, false
	}
	_, data, ok := lsidDoc.Lookup("id").BinaryOK()
	if !ok || len(data) != 16 {
		return retryWriteKey{}, false
	}
	var key retryWriteKey
	copy(key.sessionUUID[:], data)
	key.txnNumber = txnNum
	if stmtVal := raw.Lookup("stmtId"); !stmtVal.IsZero() {
		if v, ok := stmtVal.Int32OK(); ok {
			key.stmtID = v
		}
	} else if stmtArr, ok := raw.Lookup("stmtIds").ArrayOK(); ok {
		if first, err := stmtArr.IndexErr(0); err == nil {
			if v, ok := first.Int32OK(); ok {
				key.stmtID = v
			}
		}
	}
	return key, true
}

func (s *Server) retryWriteCacheForServer() *retryWriteCache {
	if s == nil {
		return nil
	}
	s.retryCacheOnce.Do(func() {
		s.retryCache = newRetryWriteCache()
	})
	return s.retryCache
}

func (s *Server) dropRetrySessionsFromEndSessions(command wire.Document) {
	if s == nil || s.retryCache == nil {
		return
	}
	arr, ok := bson.Raw(command).Lookup("endSessions").ArrayOK()
	if !ok {
		return
	}
	vals, err := arr.Values()
	if err != nil {
		return
	}
	for _, v := range vals {
		lsidDoc, ok := v.DocumentOK()
		if !ok {
			continue
		}
		_, data, ok := lsidDoc.Lookup("id").BinaryOK()
		if !ok || len(data) != 16 {
			continue
		}
		var uuid [16]byte
		copy(uuid[:], data)
		s.retryCache.DropSession(uuid)
	}
}
