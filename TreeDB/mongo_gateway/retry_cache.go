package mongogateway

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const (
	retryWriteCacheShards           = 64
	retryWriteCacheCapPerShard      = 256
	retryWriteCacheMaxBytesPerShard = 1 << 20   // 1 MiB per shard (64 MiB total)
	retryWriteCacheMaxReplyBytes    = 256 << 10 // 256 KiB max cached reply per retryable write
	retryWriteCacheTTL              = 30 * time.Minute
)

// retryWriteKey is a zero-allocation value-type key for single-statement
// retryable writes.
type retryWriteKey struct {
	sessionUUID [16]byte
	txnNumber   int64
	stmtID      int32
}

type retryWriteSlot struct {
	done      chan struct{}
	reply     wire.Document
	createdAt int64 // unix nanos
	seq       uint64
	inFlight  bool
}

type retryOrderItem struct {
	key retryWriteKey
	seq uint64
}

type retryWriteShard struct {
	mu         sync.Mutex
	entries    map[retryWriteKey]*retryWriteSlot
	order      []retryOrderItem
	nextSeq    uint64
	totalBytes int64
}

type retryWriteCache struct {
	shards [retryWriteShards]retryWriteShard
}

const retryWriteShards = retryWriteCacheShards

func newRetryWriteCache() *retryWriteCache {
	c := &retryWriteCache{}
	for i := range c.shards {
		c.shards[i].entries = make(map[retryWriteKey]*retryWriteSlot, 16)
	}
	return c
}

func (c *retryWriteCache) shardIndex(key retryWriteKey) uint64 {
	h := binary.LittleEndian.Uint64(key.sessionUUID[0:8]) ^ binary.LittleEndian.Uint64(key.sessionUUID[8:16]) ^ uint64(key.txnNumber) ^ uint64(key.stmtID)
	return h & (retryWriteCacheShards - 1)
}

func (s *retryWriteShard) deleteEntryLocked(key retryWriteKey) {
	if slot, ok := s.entries[key]; ok {
		s.totalBytes -= int64(len(slot.reply))
		if s.totalBytes < 0 {
			s.totalBytes = 0
		}
		delete(s.entries, key)
	}
}

func (s *retryWriteShard) compactOrderLocked() {
	dst := s.order[:0]
	for _, item := range s.order {
		if slot, ok := s.entries[item.key]; ok && slot.seq == item.seq {
			dst = append(dst, item)
		}
	}
	clear(s.order[len(dst):])
	s.order = dst
}

// evictCompletedToCapLocked evicts oldest completed entries until both
// len(s.entries) <= maxEntries and s.totalBytes <= maxBytes (or only in-flight
// entries remain).
func (s *retryWriteShard) evictCompletedToCapLocked(maxEntries int, maxBytes int64) {
	if (len(s.entries) <= maxEntries && s.totalBytes <= maxBytes) || len(s.order) == 0 {
		return
	}
	scanned := 0
	limit := len(s.order)
	for (len(s.entries) > maxEntries || s.totalBytes > maxBytes) && len(s.order) > 0 && scanned < limit {
		item := s.order[0]
		s.order = s.order[1:]
		scanned++
		evictSlot, present := s.entries[item.key]
		if !present || evictSlot.seq != item.seq {
			continue
		}
		if evictSlot.inFlight {
			s.order = append(s.order, item)
			continue
		}
		s.deleteEntryLocked(item.key)
	}
}

// Reserve atomically checks for a completed cached reply, waits on any
// in-flight execution of the same retry key, or reserves the key for the caller
// before mutation executes.
//
// When hit is true, cached contains the immutable cached reply and slot is nil
// (zero allocations on steady-state completed replay). When hit is false, the
// caller owns slot and MUST call Complete(key, slot, reply) (passing nil reply
// on failure/abort to release waiting callers).
func (c *retryWriteCache) Reserve(key retryWriteKey) (slot *retryWriteSlot, cached wire.Document, hit bool) {
	if c == nil {
		return nil, nil, false
	}
	shard := &c.shards[c.shardIndex(key)]
	for {
		now := time.Now().UnixNano()
		shard.mu.Lock()
		existing, ok := shard.entries[key]
		if ok {
			if existing.inFlight {
				done := existing.done
				shard.mu.Unlock()
				<-done
				// Re-check once the original owner settles.
				shard.mu.Lock()
				if !existing.inFlight && len(existing.reply) > 0 {
					reply := existing.reply
					shard.mu.Unlock()
					return nil, reply, true
				}
				shard.mu.Unlock()
				continue
			}
			if now-existing.createdAt <= int64(retryWriteCacheTTL) {
				reply := existing.reply
				shard.mu.Unlock()
				return nil, reply, true
			}
			shard.deleteEntryLocked(key)
		}

		// Evict oldest completed entries if shard is at entry or byte capacity.
		shard.evictCompletedToCapLocked(retryWriteCacheCapPerShard-1, retryWriteCacheMaxBytesPerShard)
		if len(shard.order) >= retryWriteCacheCapPerShard*2 {
			shard.compactOrderLocked()
		}

		shard.nextSeq++
		owned := &retryWriteSlot{
			done:      make(chan struct{}),
			createdAt: now,
			seq:       shard.nextSeq,
			inFlight:  true,
		}
		shard.entries[key] = owned
		shard.order = append(shard.order, retryOrderItem{key: key, seq: owned.seq})
		shard.mu.Unlock()
		return owned, nil, false
	}
}

// Complete finalizes an owned retryWriteSlot. Passing a non-empty reply caches
// it for subsequent replays and wakes any concurrent waiters with that reply;
// passing nil/empty aborts the reservation so waiters can retry execution.
func (c *retryWriteCache) Complete(key retryWriteKey, slot *retryWriteSlot, reply wire.Document) {
	if c == nil || slot == nil {
		return
	}
	var stored wire.Document
	if len(reply) > 0 && len(reply) <= retryWriteCacheMaxReplyBytes {
		stored = wire.Document(bytes.Clone(reply))
	}
	now := time.Now().UnixNano()
	shard := &c.shards[c.shardIndex(key)]
	shard.mu.Lock()
	if slot.inFlight {
		if len(stored) > 0 {
			slot.reply = stored
			slot.createdAt = now
			if shard.entries[key] == slot {
				shard.totalBytes += int64(len(stored))
			}
		} else if shard.entries[key] == slot {
			shard.deleteEntryLocked(key)
			if len(shard.order) > retryWriteCacheCapPerShard {
				shard.compactOrderLocked()
			}
		}
		slot.inFlight = false
		if slot.done != nil {
			close(slot.done)
			slot.done = nil
		}
		// Enforce entry and byte capacity once in-flight owners complete so
		// transient bursts never leave the shard above budget.
		shard.evictCompletedToCapLocked(retryWriteCacheCapPerShard, retryWriteCacheMaxBytesPerShard)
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
		if len(shard.entries) > 0 || len(shard.order) > 0 {
			removed := false
			for k := range shard.entries {
				if k.sessionUUID == sessionUUID {
					shard.deleteEntryLocked(k)
					removed = true
				}
			}
			if removed || len(shard.order) > len(shard.entries) {
				shard.compactOrderLocked()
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

func countRawBSONArrayElements(arr bson.RawArray) int {
	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeArray, Value: arr})
	if !ok {
		return 0
	}
	count := 0
	for len(contents) != 0 {
		_, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return count
		}
		count++
		contents = next
	}
	return count
}

// validateSingleStatementRetryableWrite enforces the advertised single-statement
// retryable-write subset before reserving a retry slot or mutating storage.
func validateSingleStatementRetryableWrite(name string, command wire.Document, sequences []wire.DocumentSequence) error {
	raw := bson.Raw(command)
	if stmtArrVal := raw.Lookup("stmtIds"); !stmtArrVal.IsZero() {
		stmtArr, ok := stmtArrVal.ArrayOK()
		if !ok {
			return fmt.Errorf("Mongo gateway retryable %s field \"stmtIds\" must be an array", name)
		}
		if countRawBSONArrayElements(stmtArr) > 1 {
			return fmt.Errorf("Mongo gateway retryable %s supports single-statement writes only", name)
		}
	}
	var fieldName string
	switch name {
	case "insert":
		fieldName = "documents"
	case "update":
		fieldName = "updates"
	case "delete":
		fieldName = "deletes"
	case "findAndModify":
		return nil
	default:
		return nil
	}
	total := 0
	if arr, ok := raw.Lookup(fieldName).ArrayOK(); ok {
		total += countRawBSONArrayElements(arr)
	}
	for _, seq := range sequences {
		if seq.Identifier == fieldName {
			total += len(seq.Documents)
		}
	}
	if total > 1 {
		return fmt.Errorf("Mongo gateway retryable %s supports single-statement writes only (got %d)", name, total)
	}
	return nil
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
