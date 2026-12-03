package nativewire

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

const (
	retryWriteKeyEncodedLen      = 28 // 16-byte sessionUUID + 8-byte txnNumber + 4-byte stmtID
	retryCacheShardCount         = 64
	retryCacheMaxSessionsShard   = 256
	retryCacheMaxBytesShard      = 1 << 20   // 1 MiB per shard (64 MiB total max)
	retryCacheMaxBytesPerSession = 512 << 10 // 512 KiB per session max
	retryCacheMaxStmtsPerSession = 256       // bounded stmt count per session/txn
	retryCacheMaxSingleReply     = 256 << 10 // 256 KiB max cached reply
	retryCacheMaxErrorBytes      = 256       // bounded retained error message length
	retryUncachedEntryOverhead   = 64
)

type cachedRetryError struct {
	code      iwire.ErrorCode
	retryable bool
	message   string
}

func (e *cachedRetryError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.message != "" {
		return e.message
	}
	return fmt.Sprintf("nativewire: cached retry error code %d", e.code)
}

func truncateUTF8Clone(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) == 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return strings.Clone(s)
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.Clone(s[:cut])
}

func boundRetryError(err error) *cachedRetryError {
	code := errorCodeFor(err)
	if code == 0 {
		code = iwire.ErrInternal
	}
	retryable := retryableError(err, code)
	message := truncateUTF8Clone(wireErrorMessage(code, err), retryCacheMaxErrorBytes)
	return &cachedRetryError{
		code:      code,
		retryable: retryable,
		message:   message,
	}
}

// RetryWriteKey identifies one retryable write attempt within a logical session.
type RetryWriteKey struct {
	SessionUUID [16]byte
	TxnNumber   int64
	StmtID      int32
}

type retryWriteKeyCtxKey struct{}

// WithRetryWriteKey attaches a RetryWriteKey to ctx so subsequent nativewire
// write calls emit SectionRetryWriteKey (154) and participate in single-flight
// server-side idempotent replay. Calls without WithRetryWriteKey incur zero
// retry-cache overhead.
func WithRetryWriteKey(ctx context.Context, sessionUUID [16]byte, txnNumber int64, stmtID int32) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, retryWriteKeyCtxKey{}, RetryWriteKey{
		SessionUUID: sessionUUID,
		TxnNumber:   txnNumber,
		StmtID:      stmtID,
	})
}

func retryWriteKeyFromContext(ctx context.Context) (RetryWriteKey, bool) {
	if ctx == nil {
		return RetryWriteKey{}, false
	}
	k, ok := ctx.Value(retryWriteKeyCtxKey{}).(RetryWriteKey)
	return k, ok
}

func appendRetryWriteKey(dst []byte, k RetryWriteKey) []byte {
	var buf [retryWriteKeyEncodedLen]byte
	copy(buf[0:16], k.SessionUUID[:])
	binary.LittleEndian.PutUint64(buf[16:24], uint64(k.TxnNumber))
	binary.LittleEndian.PutUint32(buf[24:28], uint32(k.StmtID))
	return append(dst, buf[:]...)
}

func decodeRetryWriteKey(raw []byte) (RetryWriteKey, error) {
	if len(raw) != retryWriteKeyEncodedLen {
		return RetryWriteKey{}, protocolError(iwire.ErrMalformedFrame, "retry_write_key length %d != %d", len(raw), retryWriteKeyEncodedLen)
	}
	var k RetryWriteKey
	copy(k.SessionUUID[:], raw[0:16])
	k.TxnNumber = int64(binary.LittleEndian.Uint64(raw[16:24]))
	k.StmtID = int32(binary.LittleEndian.Uint32(raw[24:28]))
	if k.TxnNumber <= 0 {
		return RetryWriteKey{}, protocolError(iwire.ErrInvalidCommand, "retry_write_key txnNumber must be positive")
	}
	return k, nil
}

type retryStmtEntry struct {
	commandID     iwire.CommandID
	commandFlags  uint64
	reply         []byte
	replyErr      *cachedRetryError
	replyUncached bool
	ackLevel      iwire.AckPolicy
}

func (e retryStmtEntry) accountedBytes() int {
	if e.replyErr != nil {
		return retryUncachedEntryOverhead + len(e.replyErr.message)
	}
	if e.replyUncached {
		return retryUncachedEntryOverhead
	}
	return len(e.reply)
}

type retrySessionEntry struct {
	txnNumber      int64
	stmts          map[int32]retryStmtEntry
	bytes          int
	lruIndex       int
	inFlight       map[int32]*retryInFlight
	activeInFlight int
}

type retryInFlight struct {
	commandID     iwire.CommandID
	commandFlags  uint64
	done          chan struct{}
	reply         []byte
	replyUncached bool
	ackLevel      iwire.AckPolicy
	err           error
	completed     bool
}

type retryCacheShard struct {
	mu       sync.Mutex
	sessions map[[16]byte]*retrySessionEntry
	order    [][16]byte // simple FIFO/LRU eviction ring
	bytes    int
}

type nativeRetryWriteCache struct {
	shards [retryCacheShardCount]retryCacheShard
}

func (c *nativeRetryWriteCache) shardFor(uuid [16]byte) *retryCacheShard {
	h := uint32(uuid[0]) ^ (uint32(uuid[1]) << 8) ^ (uint32(uuid[15]) << 1)
	return &c.shards[h&(retryCacheShardCount-1)]
}

type retryReserveOutcome uint8

const (
	retryOutcomeExecute retryReserveOutcome = iota
	retryOutcomeReplay
	retryOutcomeStaleTxn
)

type retryReservation struct {
	shard    *retryCacheShard
	key      RetryWriteKey
	inFlight *retryInFlight
}

// Reserve checks the sharded retry cache for key.
//   - On hit (same txnNumber + stmtID already completed): copies the cached
//     response body directly into dst (0 allocs when cap(dst) >= len(reply))
//     and returns (retryOutcomeReplay, out, synced, nil, nil).
//   - On concurrent in-flight duplicate: waits for the leader to finish and
//     returns its outcome.
//   - On stale txnNumber (< cached txnNumber for session): returns
//     retryOutcomeStaleTxn.
//   - On miss: installs a single-flight reservation and returns
//     retryOutcomeExecute. Caller MUST call Complete(res, reply, synced, err).
func (c *nativeRetryWriteCache) Reserve(key RetryWriteKey, commandID iwire.CommandID, commandFlags uint64, dst []byte) (retryReserveOutcome, []byte, iwire.AckPolicy, *retryReservation, error) {
	sh := c.shardFor(key.SessionUUID)
	for {
		sh.mu.Lock()
		if sh.sessions == nil {
			sh.sessions = make(map[[16]byte]*retrySessionEntry, 16)
		}
		sess, exists := sh.sessions[key.SessionUUID]
		if exists {
			if key.TxnNumber < sess.txnNumber {
				sh.mu.Unlock()
				return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrIdempotencyConflict, "stale retryable write txnNumber %d < %d", key.TxnNumber, sess.txnNumber)
			}
			if key.TxnNumber == sess.txnNumber {
				if entry, ok := sess.stmts[key.StmtID]; ok {
					if entry.commandID != commandID || entry.commandFlags != commandFlags {
						sh.mu.Unlock()
						return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrIdempotencyConflict, "retryable write command/flags mismatch for txnNumber %d stmt %d", key.TxnNumber, key.StmtID)
					}
					if entry.replyErr != nil {
						errReplay := entry.replyErr
						sh.mu.Unlock()
						return retryOutcomeReplay, nil, 0, nil, errReplay
					}
					if entry.replyUncached {
						sh.mu.Unlock()
						return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrIdempotencyConflict, "retryable write txnNumber %d stmt %d already committed; reply exceeded retry cache limit", key.TxnNumber, key.StmtID)
					}
					out := append(dst[:0], entry.reply...)
					ackLevel := entry.ackLevel
					sh.mu.Unlock()
					return retryOutcomeReplay, out, ackLevel, nil, nil
				}
				if inflight, ok := sess.inFlight[key.StmtID]; ok {
					if inflight.commandID != commandID || inflight.commandFlags != commandFlags {
						sh.mu.Unlock()
						return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrIdempotencyConflict, "in-flight retryable write command/flags mismatch for txnNumber %d stmt %d", key.TxnNumber, key.StmtID)
					}
					sh.mu.Unlock()
					<-inflight.done
					if inflight.err != nil {
						return retryOutcomeReplay, nil, 0, nil, inflight.err
					}
					if inflight.replyUncached {
						return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrIdempotencyConflict, "retryable write txnNumber %d stmt %d already committed; reply exceeded retry cache limit", key.TxnNumber, key.StmtID)
					}
					if inflight.reply != nil {
						out := append(dst[:0], inflight.reply...)
						return retryOutcomeReplay, out, inflight.ackLevel, nil, nil
					}
					continue
				}
			} else {
				// Newer txnNumber supersedes previous txnNumber for this session.
				sh.bytes -= sess.bytes
				clear(sess.stmts)
				clear(sess.inFlight)
				sess.bytes = 0
				sess.txnNumber = key.TxnNumber
			}
		} else {
			if len(sh.sessions) >= retryCacheMaxSessionsShard {
				if !sh.evictOldestLocked() {
					sh.mu.Unlock()
					return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrResourceExhausted, "retryable write shard session limit (%d) exhausted by in-flight mutations", retryCacheMaxSessionsShard)
				}
			}
			sess = &retrySessionEntry{
				txnNumber: key.TxnNumber,
				stmts:     make(map[int32]retryStmtEntry, 2),
				inFlight:  make(map[int32]*retryInFlight, 1),
			}
			sh.sessions[key.SessionUUID] = sess
			sh.order = append(sh.order, key.SessionUUID)
		}

		if sess.inFlight == nil {
			sess.inFlight = make(map[int32]*retryInFlight, 1)
		}
		if len(sess.stmts)+sess.activeInFlight >= retryCacheMaxStmtsPerSession {
			sh.mu.Unlock()
			return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrResourceExhausted, "retryable write session stmt limit (%d) exceeded for txnNumber %d", retryCacheMaxStmtsPerSession, key.TxnNumber)
		}
		if sess.bytes >= retryCacheMaxBytesPerSession {
			sh.mu.Unlock()
			return retryOutcomeStaleTxn, nil, 0, nil, protocolError(iwire.ErrResourceExhausted, "retryable write session cache budget exceeded for txnNumber %d", key.TxnNumber)
		}
		inf := &retryInFlight{commandID: commandID, commandFlags: commandFlags, done: make(chan struct{})}
		sess.inFlight[key.StmtID] = inf
		sess.activeInFlight++
		sh.mu.Unlock()
		return retryOutcomeExecute, nil, 0, &retryReservation{
			shard:    sh,
			key:      key,
			inFlight: inf,
		}, nil
	}
}

// Complete finishes a single-flight reservation, caching reply if err == nil and
// len(reply) <= retryCacheMaxSingleReply, or retaining an uncached-reply tombstone
// when len(reply) > retryCacheMaxSingleReply so retries cannot re-execute the
// already-committed mutation.
func (c *nativeRetryWriteCache) Complete(res *retryReservation, reply []byte, ackLevel iwire.AckPolicy, err error) {
	if res == nil || res.shard == nil || res.inFlight == nil {
		return
	}
	sh := res.shard
	sh.mu.Lock()
	if res.inFlight.completed {
		sh.mu.Unlock()
		return
	}
	res.inFlight.completed = true
	var (
		owned         []byte
		replyUncached bool
		inFlightErr   error
	)
	if err != nil {
		// Retain a bounded failure representation for this (session, txnNumber, stmtID)
		// so a retry after a potentially partially applied multi-batch mutation replays
		// the failure instead of re-executing already-applied batches, without retaining
		// unbounded caller error payloads.
		bounded := boundRetryError(err)
		if sess, ok := sh.sessions[res.key.SessionUUID]; ok && sess.txnNumber == res.key.TxnNumber {
			prevBytes := 0
			if prev, exists := sess.stmts[res.key.StmtID]; exists {
				prevBytes = prev.accountedBytes()
			}
			if sess.bytes-prevBytes+retryUncachedEntryOverhead+len(bounded.message) > retryCacheMaxBytesPerSession {
				bounded.message = ""
			}
			entry := retryStmtEntry{
				commandID:    res.inFlight.commandID,
				commandFlags: res.inFlight.commandFlags,
				replyErr:     bounded,
			}
			sess.bytes -= prevBytes
			sh.bytes -= prevBytes
			sess.stmts[res.key.StmtID] = entry
			entryBytes := entry.accountedBytes()
			sess.bytes += entryBytes
			sh.bytes += entryBytes
			for sh.bytes > retryCacheMaxBytesShard && len(sh.sessions) > 1 {
				if !sh.evictOldestLocked() {
					break
				}
			}
		}
		inFlightErr = bounded
	} else {
		if sess, ok := sh.sessions[res.key.SessionUUID]; ok && sess.txnNumber == res.key.TxnNumber {
			prevBytes := 0
			if prev, exists := sess.stmts[res.key.StmtID]; exists {
				prevBytes = prev.accountedBytes()
			}
			var entry retryStmtEntry
			if len(reply) <= retryCacheMaxSingleReply && sess.bytes-prevBytes+len(reply) <= retryCacheMaxBytesPerSession {
				owned = make([]byte, len(reply))
				copy(owned, reply)
				entry = retryStmtEntry{
					commandID:    res.inFlight.commandID,
					commandFlags: res.inFlight.commandFlags,
					reply:        owned,
					ackLevel:     ackLevel,
				}
			} else {
				replyUncached = true
				entry = retryStmtEntry{
					commandID:     res.inFlight.commandID,
					commandFlags:  res.inFlight.commandFlags,
					replyUncached: true,
					ackLevel:      ackLevel,
				}
			}
			sess.bytes -= prevBytes
			sh.bytes -= prevBytes
			sess.stmts[res.key.StmtID] = entry
			entryBytes := entry.accountedBytes()
			sess.bytes += entryBytes
			sh.bytes += entryBytes
			for sh.bytes > retryCacheMaxBytesShard && len(sh.sessions) > 1 {
				if !sh.evictOldestLocked() {
					break
				}
			}
		} else if len(reply) > retryCacheMaxSingleReply {
			replyUncached = true
		} else {
			owned = make([]byte, len(reply))
			copy(owned, reply)
		}
	}
	if sess, ok := sh.sessions[res.key.SessionUUID]; ok {
		if sess.txnNumber == res.key.TxnNumber {
			if cur, exists := sess.inFlight[res.key.StmtID]; exists && cur == res.inFlight {
				delete(sess.inFlight, res.key.StmtID)
			}
		}
		if sess.activeInFlight > 0 {
			sess.activeInFlight--
		}
	}
	res.inFlight.reply = owned
	res.inFlight.replyUncached = replyUncached
	res.inFlight.ackLevel = ackLevel
	res.inFlight.err = inFlightErr
	close(res.inFlight.done)
	sh.mu.Unlock()
}

// MarkAckLevel raises a cached reply's achieved ack level after a replay
// satisfied a stronger durability barrier (e.g. AckVisible -> AckFlushed/AckSynced).
func (c *nativeRetryWriteCache) MarkAckLevel(key RetryWriteKey, ack iwire.AckPolicy) {
	sh := c.shardFor(key.SessionUUID)
	sh.mu.Lock()
	if sess, ok := sh.sessions[key.SessionUUID]; ok && sess.txnNumber == key.TxnNumber {
		if entry, ok := sess.stmts[key.StmtID]; ok && ack > entry.ackLevel {
			entry.ackLevel = ack
			sess.stmts[key.StmtID] = entry
		}
	}
	sh.mu.Unlock()
}

// EndSessions removes cached state for the given session UUIDs. Sessions with
// active in-flight mutations stay pinned until their in-flight reservations
// complete so single-flight deduplication cannot be bypassed.
func (c *nativeRetryWriteCache) EndSessions(uuids [][16]byte) int {
	removed := 0
	for _, uuid := range uuids {
		sh := c.shardFor(uuid)
		sh.mu.Lock()
		if sess, ok := sh.sessions[uuid]; ok {
			sh.bytes -= sess.bytes
			clear(sess.stmts)
			sess.bytes = 0
			if sess.activeInFlight == 0 {
				delete(sh.sessions, uuid)
				sh.removeFromOrderLocked(uuid)
			}
			removed++
		}
		sh.mu.Unlock()
	}
	return removed
}

func (sh *retryCacheShard) removeFromOrderLocked(uuid [16]byte) {
	for i, u := range sh.order {
		if u == uuid {
			sh.order = append(sh.order[:i], sh.order[i+1:]...)
			return
		}
	}
}

func (sh *retryCacheShard) evictOldestLocked() bool {
	for i := 0; i < len(sh.order); {
		cand := sh.order[i]
		sess, ok := sh.sessions[cand]
		if !ok {
			sh.order = append(sh.order[:i], sh.order[i+1:]...)
			continue
		}
		if sess.activeInFlight > 0 {
			i++
			continue
		}
		sh.order = append(sh.order[:i], sh.order[i+1:]...)
		sh.bytes -= sess.bytes
		delete(sh.sessions, cand)
		return true
	}
	return false
}
