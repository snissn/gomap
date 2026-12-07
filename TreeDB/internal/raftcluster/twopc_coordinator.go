package raftcluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var (
	// ErrTwoPCStoreClosed is returned when operating on a closed TwoPCCoordinatorStore
	// or a Shard2PCParticipant whose durable prepare log has been closed.
	ErrTwoPCStoreClosed = errors.New("raftcluster: 2pc coordinator store closed")
	// ErrTwoPCConflictingDecision is returned when attempting to record a
	// decision that conflicts with an already durable decision for the same txnID.
	ErrTwoPCConflictingDecision = errors.New("raftcluster: 2pc conflicting decision for transaction")
	// ErrTwoPCInvalidTxnID is returned when a 2PC operation receives an empty txnID.
	ErrTwoPCInvalidTxnID = errors.New("raftcluster: 2pc transaction id is required")
	// ErrTwoPCInvalidDecision is returned when a 2PC decision value is unknown.
	ErrTwoPCInvalidDecision = errors.New("raftcluster: 2pc invalid decision")
	// ErrTwoPCCommitTokenMismatch is returned when Commit is invoked with a
	// commit token that does not match the prepared receipt.
	ErrTwoPCCommitTokenMismatch = errors.New("raftcluster: 2pc commit token mismatch")
	// ErrTwoPCNotPrepared is returned when Commit is invoked for an unknown or
	// unprepared transaction.
	ErrTwoPCNotPrepared = errors.New("raftcluster: 2pc transaction not prepared")
	// ErrTwoPCAlreadyAborted is returned when Prepare or Commit is invoked for a
	// transaction that has already been aborted.
	ErrTwoPCAlreadyAborted = errors.New("raftcluster: 2pc transaction already aborted")
	// ErrTwoPCAlreadyCommitted is returned when Abort is invoked for a
	// transaction that has already been committed.
	ErrTwoPCAlreadyCommitted = errors.New("raftcluster: 2pc transaction already committed")
	// ErrTwoPCStaleTerm is returned when Prepare observes a leadership term that
	// does not match the caller's expected term.
	ErrTwoPCStaleTerm = errors.New("raftcluster: 2pc stale leadership term")
	// ErrTwoPCCorruptLog is returned when a non-tail entry in a coordinator
	// decision log or participant prepare log fails CRC32 or JSON validation.
	ErrTwoPCCorruptLog = errors.New("raftcluster: 2pc coordinator log corrupted")
)

// CurrentTerm returns the live HashiCorp Raft term for p, or 0 when unavailable.
func (p *HashicorpRaftProvider) CurrentTerm() uint64 {
	if p == nil || p.raft == nil {
		return 0
	}
	return p.raft.CurrentTerm()
}

// TwoPCDecision identifies the durable coordinator decision for a cross-shard
// 2PC transaction.
type TwoPCDecision uint8

const (
	// DecisionAbort indicates the coordinator decided to abort the transaction.
	DecisionAbort TwoPCDecision = 1
	// DecisionCommit indicates the coordinator durably decided to commit the
	// transaction; Phase-2 commits must be driven to convergence.
	DecisionCommit TwoPCDecision = 2
)

// String returns a human-readable representation of d.
func (d TwoPCDecision) String() string {
	switch d {
	case DecisionAbort:
		return "abort"
	case DecisionCommit:
		return "commit"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(d))
	}
}

func validTwoPCDecision(d TwoPCDecision) bool {
	return d == DecisionAbort || d == DecisionCommit
}

// TwoPCParticipant identifies one participating Raft group in a coordinator
// decision record.
type TwoPCParticipant struct {
	GroupID     string `json:"group_id"`
	Term        uint64 `json:"term"`
	PrepareLSN  uint64 `json:"prepare_lsn"`
	CommitToken uint64 `json:"commit_token"`
}

// TwoPCRecord is the durable state of one cross-shard 2PC transaction in
// TwoPCCoordinatorStore.
type TwoPCRecord struct {
	TxnID        string             `json:"txn_id"`
	Decision     TwoPCDecision      `json:"decision"`
	Participants []TwoPCParticipant `json:"participants"`
	Resolved     bool               `json:"resolved"`
	CreatedAt    time.Time          `json:"created_at"`
	UpdatedAt    time.Time          `json:"updated_at"`
}

// Clone returns an independent copy of r.
func (r TwoPCRecord) Clone() TwoPCRecord {
	if len(r.Participants) > 0 {
		cp := make([]TwoPCParticipant, len(r.Participants))
		copy(cp, r.Participants)
		r.Participants = cp
	}
	return r
}

type twoPCLogEnvelope struct {
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload"`
	CRC32   uint32          `json:"crc32"`
}

type twoPCResolvePayload struct {
	TxnID     string    `json:"txn_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

const (
	twoPCLogOpDecision = "decision"
	twoPCLogOpResolve  = "resolve"

	twoPCPrepareLogOpPrepare = "prepare"
	twoPCPrepareLogOpCommit  = "commit"
	twoPCPrepareLogOpAbort   = "abort"
)

func openAndReplayChecksummedJSONL(path string, handle func(env twoPCLogEnvelope, offset int64) error) (*os.File, error) {
	if path == "" {
		return nil, errors.New("raftcluster: 2pc log path is required")
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("raftcluster: mkdir 2pc log dir: %w", err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("raftcluster: open 2pc log %q: %w", path, err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("raftcluster: seek 2pc log: %w", err)
	}

	reader := bufio.NewReader(f)
	var validOffset int64
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			_ = f.Close()
			return nil, fmt.Errorf("raftcluster: read 2pc log: %w", err)
		}
		if len(line) == 0 && errors.Is(err, io.EOF) {
			break
		}
		atEOF := errors.Is(err, io.EOF)
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			validOffset += int64(len(line))
			if atEOF {
				break
			}
			continue
		}

		// A line without a trailing newline at EOF may be a torn write.
		if atEOF && line[len(line)-1] != '\n' {
			if truncErr := f.Truncate(validOffset); truncErr != nil {
				_ = f.Close()
				return nil, fmt.Errorf("raftcluster: truncate torn 2pc tail: %w", truncErr)
			}
			break
		}

		var env twoPCLogEnvelope
		if unmarshalErr := json.Unmarshal(trimmed, &env); unmarshalErr != nil {
			if atEOF {
				if truncErr := f.Truncate(validOffset); truncErr != nil {
					_ = f.Close()
					return nil, fmt.Errorf("raftcluster: truncate corrupt 2pc tail: %w", truncErr)
				}
				break
			}
			_ = f.Close()
			return nil, fmt.Errorf("%w: invalid envelope at offset %d: %v", ErrTwoPCCorruptLog, validOffset, unmarshalErr)
		}
		if crc32.ChecksumIEEE(env.Payload) != env.CRC32 {
			if atEOF {
				if truncErr := f.Truncate(validOffset); truncErr != nil {
					_ = f.Close()
					return nil, fmt.Errorf("raftcluster: truncate bad-crc 2pc tail: %w", truncErr)
				}
				break
			}
			_ = f.Close()
			return nil, fmt.Errorf("%w: crc32 mismatch at offset %d", ErrTwoPCCorruptLog, validOffset)
		}

		if err := handle(env, validOffset); err != nil {
			_ = f.Close()
			return nil, err
		}

		validOffset += int64(len(line))
		if atEOF {
			break
		}
	}
	if _, err := f.Seek(validOffset, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("raftcluster: seek 2pc log end: %w", err)
	}
	return f, nil
}

func appendChecksummedJSONL(f *os.File, op string, payload any) error {
	_, err := appendChecksummedJSONLWithSync(f, nil, op, payload)
	return err
}

func appendChecksummedJSONLWithSync(f *os.File, syncFn func(*os.File) error, op string, payload any) (bool, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return false, fmt.Errorf("raftcluster: marshal 2pc payload: %w", err)
	}
	env := twoPCLogEnvelope{
		Op:      op,
		Payload: payloadBytes,
		CRC32:   crc32.ChecksumIEEE(payloadBytes),
	}
	line, err := json.Marshal(env)
	if err != nil {
		return false, fmt.Errorf("raftcluster: marshal 2pc envelope: %w", err)
	}
	line = append(line, '\n')
	n, err := f.Write(line)
	written := n > 0
	if err != nil {
		if written {
			return true, fmt.Errorf("%w: write 2pc log: %v", collections.ErrCommitAmbiguous, err)
		}
		return false, fmt.Errorf("raftcluster: write 2pc log: %w", err)
	}
	if syncFn == nil {
		syncFn = func(file *os.File) error { return file.Sync() }
	}
	if err := syncFn(f); err != nil {
		return true, fmt.Errorf("%w: sync coordinator decision log: %v", collections.ErrCommitAmbiguous, err)
	}
	return true, nil
}

// TwoPCCoordinatorStore is a durable, append-only checksummed JSONL decision
// log for cross-shard 2PC transactions. Each RecordDecision and MarkResolved
// fsyncs to disk so unresolved decisions survive coordinator restarts.
type TwoPCCoordinatorStore struct {
	mu      sync.Mutex
	path    string
	file    *os.File
	closed  bool
	records map[string]TwoPCRecord
	now     func() time.Time
	syncFn  func(*os.File) error
}

// OpenTwoPCCoordinatorStore opens or creates a durable 2PC decision log at path
// and replays all valid checksummed records into memory. A truncated/torn final
// line at EOF is safely truncated back to the last valid offset.
func OpenTwoPCCoordinatorStore(path string) (*TwoPCCoordinatorStore, error) {
	if path == "" {
		return nil, errors.New("raftcluster: 2pc coordinator store path is required")
	}
	s := &TwoPCCoordinatorStore{
		path:    path,
		records: make(map[string]TwoPCRecord),
		now:     time.Now,
	}
	f, err := openAndReplayChecksummedJSONL(path, func(env twoPCLogEnvelope, offset int64) error {
		switch env.Op {
		case twoPCLogOpDecision:
			var rec TwoPCRecord
			if uErr := json.Unmarshal(env.Payload, &rec); uErr != nil {
				return fmt.Errorf("%w: decode decision at offset %d: %v", ErrTwoPCCorruptLog, offset, uErr)
			}
			if rec.TxnID == "" || !validTwoPCDecision(rec.Decision) {
				return fmt.Errorf("%w: invalid decision record at offset %d", ErrTwoPCCorruptLog, offset)
			}
			if existing, exists := s.records[rec.TxnID]; exists {
				// Preserve the first durable decision if a duplicate was logged.
				if existing.Decision == rec.Decision && rec.Resolved {
					existing.Resolved = true
					existing.UpdatedAt = rec.UpdatedAt
					s.records[rec.TxnID] = existing
				}
			} else {
				s.records[rec.TxnID] = rec.Clone()
			}
		case twoPCLogOpResolve:
			var res twoPCResolvePayload
			if uErr := json.Unmarshal(env.Payload, &res); uErr != nil {
				return fmt.Errorf("%w: decode resolve at offset %d: %v", ErrTwoPCCorruptLog, offset, uErr)
			}
			if rec, exists := s.records[res.TxnID]; exists {
				rec.Resolved = true
				if !res.UpdatedAt.IsZero() {
					rec.UpdatedAt = res.UpdatedAt
				}
				s.records[res.TxnID] = rec
			}
		default:
			return fmt.Errorf("%w: unknown log op %q at offset %d", ErrTwoPCCorruptLog, env.Op, offset)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.file = f
	return s, nil
}

// RecordDecision durably persists the coordinator decision for txnID.
// Recording the same decision again is idempotent. Recording a conflicting
// decision for an existing txnID fails with ErrTwoPCConflictingDecision.
func (s *TwoPCCoordinatorStore) RecordDecision(ctx context.Context, txnID string, decision TwoPCDecision, participants []TwoPCParticipant) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == "" {
		return ErrTwoPCInvalidTxnID
	}
	if !validTwoPCDecision(decision) {
		return ErrTwoPCInvalidDecision
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.file == nil {
		return ErrTwoPCStoreClosed
	}
	if existing, ok := s.records[txnID]; ok {
		if existing.Decision != decision {
			return fmt.Errorf("%w: txn %q already recorded %s, cannot record %s",
				ErrTwoPCConflictingDecision, txnID, existing.Decision, decision)
		}
		return nil
	}

	now := s.now().UTC()
	parts := make([]TwoPCParticipant, len(participants))
	copy(parts, participants)
	rec := TwoPCRecord{
		TxnID:        txnID,
		Decision:     decision,
		Participants: parts,
		Resolved:     false,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	written, err := appendChecksummedJSONLWithSync(s.file, s.syncFn, twoPCLogOpDecision, rec)
	if written {
		// Retain the decision in memory whenever bytes were written to the log
		// file (even if Sync failed) so conflicting decisions are fenced and
		// match what disk replay will recover.
		s.records[txnID] = rec
	}
	if err != nil {
		return err
	}
	return nil
}

// MarkResolved durably marks txnID as converged across all participants so it
// will no longer be returned by PendingRecoveries. Idempotent.
func (s *TwoPCCoordinatorStore) MarkResolved(ctx context.Context, txnID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == "" {
		return ErrTwoPCInvalidTxnID
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.file == nil {
		return ErrTwoPCStoreClosed
	}
	rec, ok := s.records[txnID]
	if !ok || rec.Resolved {
		return nil
	}
	now := s.now().UTC()
	if _, err := appendChecksummedJSONLWithSync(s.file, s.syncFn, twoPCLogOpResolve, twoPCResolvePayload{
		TxnID:     txnID,
		UpdatedAt: now,
	}); err != nil {
		return err
	}
	rec.Resolved = true
	rec.UpdatedAt = now
	s.records[txnID] = rec
	return nil
}

// Get returns the current durable record for txnID, if present.
func (s *TwoPCCoordinatorStore) Get(txnID string) (TwoPCRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[txnID]
	if !ok {
		return TwoPCRecord{}, false
	}
	return rec.Clone(), true
}

// LookupDecision returns the durable coordinator decision record for txnID, if
// recorded. Alias for Get with decision-lookup semantics for recovery reapers.
func (s *TwoPCCoordinatorStore) LookupDecision(txnID string) (TwoPCRecord, bool) {
	return s.Get(txnID)
}

// PendingRecoveries returns all unresolved 2PC decision records sorted
// deterministically by (CreatedAt, TxnID).
func (s *TwoPCCoordinatorStore) PendingRecoveries() []TwoPCRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]TwoPCRecord, 0, len(s.records))
	for _, rec := range s.records {
		if !rec.Resolved {
			out = append(out, rec.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].TxnID < out[j].TxnID
	})
	return out
}

// Close flushes and closes the underlying log file. Idempotent.
func (s *TwoPCCoordinatorStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

// --- Per-shard 2PC Participant ---

// Shard2PCWriteOp identifies the mutation kind for a prepared write on a shard.
type Shard2PCWriteOp uint8

const (
	// Shard2PCWritePut inserts or replaces a document.
	Shard2PCWritePut Shard2PCWriteOp = iota + 1
	// Shard2PCWriteDelete removes a document.
	Shard2PCWriteDelete
	// Shard2PCWriteUpdate replaces an existing document with update semantics.
	Shard2PCWriteUpdate
	// Shard2PCWriteInsert inserts a new document with strict duplicate-key checks.
	Shard2PCWriteInsert
)

// Shard2PCWrite describes one document mutation in a shard's 2PC prepare batch.
type Shard2PCWrite struct {
	Collection string          `json:"collection"`
	DocumentID []byte          `json:"document_id"`
	Document   []byte          `json:"document,omitempty"`
	Op         Shard2PCWriteOp `json:"op"`
	// ResolvedOp captures the deterministic Phase-2 Raft command kind resolved
	// once during Prepare (for example resolving Shard2PCWritePut to either
	// Shard2PCWriteInsert or Shard2PCWriteUpdate based on live existence at
	// Prepare time). Reusing ResolvedOp guarantees identical Raft command
	// digests across Phase-2 retries.
	ResolvedOp           Shard2PCWriteOp `json:"resolved_op,omitempty"`
	HasExpectedPrev      bool            `json:"has_expected_prev,omitempty"`
	ExpectedPrevFound    bool            `json:"expected_prev_found,omitempty"`
	ExpectedPrevDocument []byte          `json:"expected_prev_document,omitempty"`
}

func cloneShard2PCWrite(w Shard2PCWrite) Shard2PCWrite {
	w.DocumentID = bytes.Clone(w.DocumentID)
	w.Document = bytes.Clone(w.Document)
	w.ExpectedPrevDocument = bytes.Clone(w.ExpectedPrevDocument)
	return w
}

// Shard2PCPrepareReceipt is returned by Shard2PCParticipant.Prepare upon
// acquiring per-key prepare locks, validating OCC preconditions and unique
// secondary indexes, and durably persisting the prepare record (when
// PrepareLogPath is configured).
type Shard2PCPrepareReceipt struct {
	GroupID     string `json:"group_id"`
	Term        uint64 `json:"term"`
	PrepareLSN  uint64 `json:"prepare_lsn"`
	CommitToken uint64 `json:"commit_token"`
}

// TwoPCPreparedMeta describes one currently prepared (in-doubt) transaction on
// a participant shard for decision-aware orphan-prepare recovery.
type TwoPCPreparedMeta struct {
	TxnID      string
	GroupID    string
	PreparedAt time.Time
}

type shard2PCPrepareLogRecord struct {
	TxnID          string                 `json:"txn_id"`
	Receipt        Shard2PCPrepareReceipt `json:"receipt"`
	Writes         []Shard2PCWrite        `json:"writes"`
	UniqueLockKeys [][]byte               `json:"unique_lock_keys,omitempty"`
	PreparedAt     time.Time              `json:"prepared_at"`
}

type shard2PCCommitLogRecord struct {
	TxnID       string    `json:"txn_id"`
	CommitToken uint64    `json:"commit_token"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type shard2PCAbortLogRecord struct {
	TxnID     string    `json:"txn_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

type twoPCTxnIDCtxKey struct{}

// WithTwoPCTxnID attaches txnID to ctx so CommitFn implementations can derive
// deterministic Raft idempotency keys.
func WithTwoPCTxnID(ctx context.Context, txnID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, twoPCTxnIDCtxKey{}, txnID)
}

// TwoPCTxnIDFromContext extracts the 2PC txnID attached by Shard2PCParticipant.
func TwoPCTxnIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(twoPCTxnIDCtxKey{}).(string)
	return v
}

// Shard2PCParticipantOptions configures a per-shard Shard2PCParticipant.
type Shard2PCParticipantOptions struct {
	GroupID string
	// PrepareLogPath optionally enables durable checksummed JSONL persistence of
	// prepared writes, locks, commit tokens, and resolved commit/abort outcomes.
	// When non-empty, use OpenShard2PCParticipant so Prepare fsyncs before
	// acknowledging Phase 1 and restarts reload prepared state from disk.
	PrepareLogPath string
	// Manager is the shard's live CollectionManager used for OCC precondition
	// and unique-index verification during Prepare and as the default atomic
	// commit target when CommitFn is nil.
	Manager *collections.CollectionManager
	// ManagerFn optionally resolves the current leader's CollectionManager
	// dynamically across Raft failovers. When non-nil, it takes precedence over
	// Manager.
	ManagerFn func() *collections.CollectionManager
	// CommitFn optionally replicates and applies prepared writes through Raft.
	// When nil, Commit applies writes atomically via Manager.BeginTransaction.
	CommitFn func(ctx context.Context, writes []Shard2PCWrite) error
	// TermFn optionally returns the shard's live Raft leadership term.
	TermFn func() uint64
	// IsLeaderFn optionally checks whether this shard currently has an active
	// writable leader.
	IsLeaderFn func() bool
	// Now optionally overrides wall-clock time for deterministic TTL tests.
	Now func() time.Time
}

type shardPreparedTxn struct {
	receipt        Shard2PCPrepareReceipt
	writes         []Shard2PCWrite
	lockKeys       []string
	lockCols       []string // parallel to lockKeys for O(1) preparedColCount updates
	uniqueLockKeys []string
	preparedAt     time.Time
	committingCh   chan struct{}
}

// Shard2PCParticipant implements the per-shard 2PC state machine with per-key
// prepare locking, unique-index constraint validation & locking, ordinary
// mutation coordination, OCC read-precondition validation, optional durable
// prepare WAL persistence, idempotent Prepare/Commit/Abort, and stale
// prepared-lock expiration.
type Shard2PCParticipant struct {
	mu         sync.Mutex
	groupID    string
	manager    *collections.CollectionManager
	managerFn  func() *collections.CollectionManager
	commitFn   func(ctx context.Context, writes []Shard2PCWrite) error
	termFn     func() uint64
	isLeaderFn func() bool
	now        func() time.Time

	logPath string
	logFile *os.File
	closed  bool

	nextLSN                uint64
	nextToken              uint64
	locks                  map[string]string
	preparedColCount       map[string]int
	uniqueLocks            map[string]string
	preparedUniqueColCount map[string]int
	ordinaryKeyLocks       map[string]int
	ordinaryColLocks       map[string]int
	ordinaryColInFlight    map[string]int
	prepared               map[string]*shardPreparedTxn
	committed              map[string]uint64
	aborted                map[string]struct{}
}

// NewShard2PCParticipant constructs a new in-memory per-shard 2PC participant.
// For crash-safe persistence of prepared state across restarts, set
// opts.PrepareLogPath and call OpenShard2PCParticipant.
func NewShard2PCParticipant(opts Shard2PCParticipantOptions) *Shard2PCParticipant {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Shard2PCParticipant{
		groupID:                opts.GroupID,
		manager:                opts.Manager,
		managerFn:              opts.ManagerFn,
		commitFn:               opts.CommitFn,
		termFn:                 opts.TermFn,
		isLeaderFn:             opts.IsLeaderFn,
		now:                    nowFn,
		logPath:                opts.PrepareLogPath,
		locks:                  make(map[string]string),
		preparedColCount:       make(map[string]int),
		uniqueLocks:            make(map[string]string),
		preparedUniqueColCount: make(map[string]int),
		ordinaryKeyLocks:       make(map[string]int),
		ordinaryColLocks:       make(map[string]int),
		ordinaryColInFlight:    make(map[string]int),
		prepared:               make(map[string]*shardPreparedTxn),
		committed:              make(map[string]uint64),
		aborted:                make(map[string]struct{}),
	}
}

func buildLockKeysFromWrites(writes []Shard2PCWrite) (keys []string, cols []string) {
	seen := make(map[string]struct{}, len(writes))
	keys = make([]string, 0, len(writes))
	cols = make([]string, 0, len(writes))
	for _, w := range writes {
		k := shard2PCLockKey(w.Collection, w.DocumentID)
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			keys = append(keys, k)
			cols = append(cols, w.Collection)
		}
	}
	return keys, cols
}

func (p *Shard2PCParticipant) releasePreparedLocksLocked(txnID string, prep *shardPreparedTxn) {
	for i, key := range prep.lockKeys {
		if p.locks[key] == txnID {
			delete(p.locks, key)
			if i < len(prep.lockCols) {
				col := prep.lockCols[i]
				if p.preparedColCount[col] <= 1 {
					delete(p.preparedColCount, col)
				} else {
					p.preparedColCount[col]--
				}
			}
		}
	}
	for _, ukey := range prep.uniqueLockKeys {
		if p.uniqueLocks[ukey] == txnID {
			delete(p.uniqueLocks, ukey)
			col := uniqueLockKeyCollection(ukey)
			if p.preparedUniqueColCount[col] <= 1 {
				delete(p.preparedUniqueColCount, col)
			} else {
				p.preparedUniqueColCount[col]--
			}
		}
	}
}

// OpenShard2PCParticipant constructs a per-shard 2PC participant and, when
// opts.PrepareLogPath is non-empty, opens and replays its durable checksummed
// JSONL prepare WAL so in-doubt prepared transactions, exact binary per-key
// locks, unique-index locks, commit tokens, and resolved commit/abort outcomes
// survive process restarts.
func OpenShard2PCParticipant(opts Shard2PCParticipantOptions) (*Shard2PCParticipant, error) {
	p := NewShard2PCParticipant(opts)
	if opts.PrepareLogPath == "" {
		return p, nil
	}
	f, err := openAndReplayChecksummedJSONL(opts.PrepareLogPath, func(env twoPCLogEnvelope, offset int64) error {
		switch env.Op {
		case twoPCPrepareLogOpPrepare:
			var rec shard2PCPrepareLogRecord
			if uErr := json.Unmarshal(env.Payload, &rec); uErr != nil {
				return fmt.Errorf("%w: decode prepare at offset %d: %v", ErrTwoPCCorruptLog, offset, uErr)
			}
			if rec.TxnID == "" {
				return fmt.Errorf("%w: empty txn_id in prepare at offset %d", ErrTwoPCCorruptLog, offset)
			}
			if rec.Receipt.PrepareLSN > p.nextLSN {
				p.nextLSN = rec.Receipt.PrepareLSN
			}
			if rec.Receipt.CommitToken > p.nextToken {
				p.nextToken = rec.Receipt.CommitToken
			}
			if _, done := p.committed[rec.TxnID]; done {
				return nil
			}
			if _, done := p.aborted[rec.TxnID]; done {
				return nil
			}
			writes := make([]Shard2PCWrite, len(rec.Writes))
			for i, w := range rec.Writes {
				writes[i] = cloneShard2PCWrite(w)
			}
			// Always reconstruct lockKeys directly from rec.Writes (where DocumentID
			// is []byte base64-encoded in JSON) so arbitrary non-UTF-8 binary keys
			// such as BSON ObjectIDs are preserved losslessly without U+FFFD corruption.
			lockKeys, lockCols := buildLockKeysFromWrites(writes)
			for i, k := range lockKeys {
				p.locks[k] = rec.TxnID
				p.preparedColCount[lockCols[i]]++
			}
			uniqueLockKeys := make([]string, 0, len(rec.UniqueLockKeys))
			for _, ukBytes := range rec.UniqueLockKeys {
				uk := string(ukBytes)
				uniqueLockKeys = append(uniqueLockKeys, uk)
				p.uniqueLocks[uk] = rec.TxnID
				p.preparedUniqueColCount[uniqueLockKeyCollection(uk)]++
			}
			p.prepared[rec.TxnID] = &shardPreparedTxn{
				receipt:        rec.Receipt,
				writes:         writes,
				lockKeys:       lockKeys,
				lockCols:       lockCols,
				uniqueLockKeys: uniqueLockKeys,
				preparedAt:     rec.PreparedAt,
			}
		case twoPCPrepareLogOpCommit:
			var rec shard2PCCommitLogRecord
			if uErr := json.Unmarshal(env.Payload, &rec); uErr != nil {
				return fmt.Errorf("%w: decode commit at offset %d: %v", ErrTwoPCCorruptLog, offset, uErr)
			}
			if rec.CommitToken > p.nextToken {
				p.nextToken = rec.CommitToken
			}
			if prep, ok := p.prepared[rec.TxnID]; ok {
				p.releasePreparedLocksLocked(rec.TxnID, prep)
				delete(p.prepared, rec.TxnID)
			}
			p.committed[rec.TxnID] = rec.CommitToken
		case twoPCPrepareLogOpAbort:
			var rec shard2PCAbortLogRecord
			if uErr := json.Unmarshal(env.Payload, &rec); uErr != nil {
				return fmt.Errorf("%w: decode abort at offset %d: %v", ErrTwoPCCorruptLog, offset, uErr)
			}
			if prep, ok := p.prepared[rec.TxnID]; ok {
				p.releasePreparedLocksLocked(rec.TxnID, prep)
				delete(p.prepared, rec.TxnID)
			}
			p.aborted[rec.TxnID] = struct{}{}
		default:
			return fmt.Errorf("%w: unknown prepare log op %q at offset %d", ErrTwoPCCorruptLog, env.Op, offset)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	p.logFile = f
	return p, nil
}

// Close closes the participant's durable prepare log file, if open. Idempotent.
func (p *Shard2PCParticipant) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if p.logFile == nil {
		return nil
	}
	err := p.logFile.Close()
	p.logFile = nil
	return err
}

func shard2PCLockKey(collection string, docID []byte) string {
	return collection + "\x00" + string(docID)
}

func (p *Shard2PCParticipant) liveManager() *collections.CollectionManager {
	if p.managerFn != nil {
		if mgr := p.managerFn(); mgr != nil {
			return mgr
		}
	}
	return p.manager
}

// AcquireOrdinaryMutationGuard coordinates non-transactional mutations against
// active 2PC prepare locks. It fails with collections.ErrTxnConflict if any
// target key (or the entire collection when docIDs is empty) is currently
// locked by a prepared transaction, and holds an in-flight ordinary-mutation
// guard until the returned release func is called so concurrent Prepare calls
// cannot race between OCC validation and lock acquisition.
func (p *Shard2PCParticipant) AcquireOrdinaryMutationGuard(collection string, docIDs [][]byte) (func(), error) {
	if p == nil || collection == "" {
		return func() {}, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrTwoPCStoreClosed
	}

	// If any prepared transaction holds unique-key reservations on collection,
	// conservatively reject ordinary mutations on collection until the prepared
	// transaction commits or aborts so an ordinary write with a different _id
	// cannot violate a prepared unique-index reservation.
	if p.preparedUniqueColCount[collection] > 0 {
		return nil, fmt.Errorf("%w: collection %q has active prepared unique-index reservations", collections.ErrTxnConflict, collection)
	}

	if len(docIDs) == 0 {
		if p.preparedColCount[collection] > 0 {
			return nil, fmt.Errorf("%w: collection %q has active prepared 2PC locks", collections.ErrTxnConflict, collection)
		}
		p.ordinaryColLocks[collection]++
		p.ordinaryColInFlight[collection]++
		var once sync.Once
		return func() {
			once.Do(func() {
				p.mu.Lock()
				if p.ordinaryColLocks[collection] <= 1 {
					delete(p.ordinaryColLocks, collection)
				} else {
					p.ordinaryColLocks[collection]--
				}
				if p.ordinaryColInFlight[collection] <= 1 {
					delete(p.ordinaryColInFlight, collection)
				} else {
					p.ordinaryColInFlight[collection]--
				}
				p.mu.Unlock()
			})
		}, nil
	}

	uniqueKeys := make([]string, 0, len(docIDs))
	seen := make(map[string]struct{}, len(docIDs))
	for _, id := range docIDs {
		k := shard2PCLockKey(collection, id)
		if owner, locked := p.locks[k]; locked {
			return nil, fmt.Errorf("%w: key %s/%x locked by prepared txn %s", collections.ErrTxnConflict, collection, id, owner)
		}
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			uniqueKeys = append(uniqueKeys, k)
		}
	}
	for _, k := range uniqueKeys {
		p.ordinaryKeyLocks[k]++
	}
	p.ordinaryColInFlight[collection]++
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			for _, k := range uniqueKeys {
				if p.ordinaryKeyLocks[k] <= 1 {
					delete(p.ordinaryKeyLocks, k)
				} else {
					p.ordinaryKeyLocks[k]--
				}
			}
			if p.ordinaryColInFlight[collection] <= 1 {
				delete(p.ordinaryColInFlight, collection)
			} else {
				p.ordinaryColInFlight[collection]--
			}
			p.mu.Unlock()
		})
	}, nil
}

// ListPrepared returns metadata for all currently prepared (non-committing)
// transactions on this participant, sorted deterministically by (PreparedAt, TxnID).
func (p *Shard2PCParticipant) ListPrepared() []TwoPCPreparedMeta {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]TwoPCPreparedMeta, 0, len(p.prepared))
	for txnID, prep := range p.prepared {
		if prep.committingCh != nil {
			continue
		}
		out = append(out, TwoPCPreparedMeta{
			TxnID:      txnID,
			GroupID:    p.groupID,
			PreparedAt: prep.preparedAt,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].PreparedAt.Equal(out[j].PreparedAt) {
			return out[i].PreparedAt.Before(out[j].PreparedAt)
		}
		return out[i].TxnID < out[j].TxnID
	})
	return out
}

// Prepare validates leadership, term, per-key prepare locks, ordinary-mutation
// guards, OCC read preconditions, Insert duplicate-key checks, and unique
// secondary index constraints, resolves deterministic Phase-2 command kinds,
// durably fsyncs the prepare record (when configured), and locks all touched
// primary and unique keys for txnID. Repeated Prepare calls for the same txnID
// are idempotent.
func (p *Shard2PCParticipant) Prepare(ctx context.Context, txnID string, expectedTerm uint64, writes []Shard2PCWrite) (Shard2PCPrepareReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Shard2PCPrepareReceipt{}, err
	}
	if txnID == "" {
		return Shard2PCPrepareReceipt{}, ErrTwoPCInvalidTxnID
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return Shard2PCPrepareReceipt{}, ErrTwoPCStoreClosed
	}

	if p.isLeaderFn != nil && !p.isLeaderFn() {
		return Shard2PCPrepareReceipt{}, ErrNotLeader
	}
	var curTerm uint64
	if p.termFn != nil {
		curTerm = p.termFn()
		if expectedTerm != 0 && curTerm != 0 && curTerm != expectedTerm {
			return Shard2PCPrepareReceipt{}, fmt.Errorf("%w: expected term %d, current term %d", ErrTwoPCStaleTerm, expectedTerm, curTerm)
		}
	}
	if curTerm == 0 {
		curTerm = expectedTerm
	}

	// Idempotent replay checks.
	if existing, ok := p.prepared[txnID]; ok {
		return existing.receipt, nil
	}
	if _, ok := p.aborted[txnID]; ok {
		return Shard2PCPrepareReceipt{}, ErrTwoPCAlreadyAborted
	}
	if tok, ok := p.committed[txnID]; ok {
		return Shard2PCPrepareReceipt{
			GroupID:     p.groupID,
			Term:        curTerm,
			CommitToken: tok,
		}, nil
	}

	// Collect unique lock keys and check for prepare-lock or in-flight ordinary-mutation conflicts.
	lockKeys, lockCols := buildLockKeysFromWrites(writes)
	for i, key := range lockKeys {
		col := lockCols[i]
		if owner, locked := p.locks[key]; locked && owner != txnID {
			return Shard2PCPrepareReceipt{}, fmt.Errorf("%w: key %s locked by txn %s", collections.ErrTxnConflict, col, owner)
		}
		if p.ordinaryKeyLocks[key] > 0 || p.ordinaryColLocks[col] > 0 {
			return Shard2PCPrepareReceipt{}, fmt.Errorf("%w: key in collection %q has in-flight ordinary mutation", collections.ErrTxnConflict, col)
		}
	}

	clonedWrites := make([]Shard2PCWrite, len(writes))
	for i, w := range writes {
		clonedWrites[i] = cloneShard2PCWrite(w)
	}

	// Validate OCC preconditions, Insert duplicate-key checks, and resolve
	// deterministic Phase-2 write kinds against the live CollectionManager.
	mgr := p.liveManager()
	type keyBaseline struct {
		committedFound bool
		committedDoc   []byte
		logicalExists  bool
	}
	baselines := make(map[string]*keyBaseline, len(lockKeys))
	for i := range clonedWrites {
		w := &clonedWrites[i]
		key := shard2PCLockKey(w.Collection, w.DocumentID)
		b, loaded := baselines[key]
		if !loaded {
			var liveDoc []byte
			var liveFound bool
			if mgr != nil {
				var err error
				liveDoc, liveFound, err = readLiveCollectionDoc(mgr, w.Collection, w.DocumentID)
				if err != nil {
					return Shard2PCPrepareReceipt{}, err
				}
			}
			b = &keyBaseline{
				committedFound: liveFound,
				committedDoc:   liveDoc,
				logicalExists:  liveFound,
			}
			baselines[key] = b
		}
		if mgr != nil && w.HasExpectedPrev {
			if b.committedFound != w.ExpectedPrevFound {
				return Shard2PCPrepareReceipt{}, collections.ErrTxnConflict
			}
			if b.committedFound && !bytes.Equal(b.committedDoc, w.ExpectedPrevDocument) {
				return Shard2PCPrepareReceipt{}, collections.ErrTxnConflict
			}
		}
		switch w.Op {
		case Shard2PCWriteInsert:
			if mgr != nil && b.logicalExists {
				return Shard2PCPrepareReceipt{}, collections.ErrDocumentExists
			}
			w.ResolvedOp = Shard2PCWriteInsert
			b.logicalExists = true
		case Shard2PCWritePut, Shard2PCWriteUpdate:
			if b.logicalExists {
				w.ResolvedOp = Shard2PCWriteUpdate
			} else {
				w.ResolvedOp = Shard2PCWriteInsert
			}
			b.logicalExists = true
		case Shard2PCWriteDelete:
			w.ResolvedOp = Shard2PCWriteDelete
			b.logicalExists = false
		}
	}

	// Validate all declared unique secondary indexes against live committed
	// documents, within-batch writes, and concurrent prepared transactions.
	uniqueLockKeys, err := p.validateAndCollectUniqueLocksLocked(txnID, mgr, clonedWrites)
	if err != nil {
		return Shard2PCPrepareReceipt{}, err
	}

	nextLSN := p.nextLSN + 1
	nextToken := p.nextToken + 1
	receipt := Shard2PCPrepareReceipt{
		GroupID:     p.groupID,
		Term:        curTerm,
		PrepareLSN:  nextLSN,
		CommitToken: nextToken,
	}
	preparedAt := p.now().UTC()

	// Persist prepare record durably BEFORE acknowledging Phase 1.
	if p.logFile != nil {
		ukBytes := make([][]byte, len(uniqueLockKeys))
		for i, uk := range uniqueLockKeys {
			ukBytes[i] = []byte(uk)
		}
		if err := appendChecksummedJSONL(p.logFile, twoPCPrepareLogOpPrepare, shard2PCPrepareLogRecord{
			TxnID:          txnID,
			Receipt:        receipt,
			Writes:         clonedWrites,
			UniqueLockKeys: ukBytes,
			PreparedAt:     preparedAt,
		}); err != nil {
			return Shard2PCPrepareReceipt{}, err
		}
	}

	p.nextLSN = nextLSN
	p.nextToken = nextToken
	for i, key := range lockKeys {
		p.locks[key] = txnID
		p.preparedColCount[lockCols[i]]++
	}
	for _, ukey := range uniqueLockKeys {
		p.uniqueLocks[ukey] = txnID
		p.preparedUniqueColCount[uniqueLockKeyCollection(ukey)]++
	}
	p.prepared[txnID] = &shardPreparedTxn{
		receipt:        receipt,
		writes:         clonedWrites,
		lockKeys:       lockKeys,
		lockCols:       lockCols,
		uniqueLockKeys: uniqueLockKeys,
		preparedAt:     preparedAt,
	}
	return receipt, nil
}

func uniqueLockKeyCollection(ukey string) string {
	if idx := strings.IndexByte(ukey, 0); idx >= 0 {
		return ukey[:idx]
	}
	return ukey
}

func (p *Shard2PCParticipant) validateAndCollectUniqueLocksLocked(txnID string, mgr *collections.CollectionManager, writes []Shard2PCWrite) ([]string, error) {
	if mgr == nil || len(writes) == 0 {
		return nil, nil
	}

	touchedCols := make(map[string]struct{}, 4)
	for _, w := range writes {
		touchedCols[w.Collection] = struct{}{}
	}

	// Load unique index definitions for touched collections.
	type colUniqueMeta struct {
		col    *collections.Collection
		format collections.DocumentFormat
		unique []collections.IndexDefinition
	}
	colMetas := make(map[string]*colUniqueMeta, len(touchedCols))
	for colName := range touchedCols {
		col, err := mgr.OpenCollection(colName)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				continue
			}
			return nil, err
		}
		meta := col.MetaView()
		var uniqueIdxs []collections.IndexDefinition
		for _, idx := range meta.Indexes {
			if idx.Unique {
				uniqueIdxs = append(uniqueIdxs, idx)
			}
		}
		if len(uniqueIdxs) > 0 {
			// Reject Prepare while any ordinary mutation is in-flight on a
			// unique-indexed collection so unique-key validation cannot race
			// with an uncommitted ordinary write.
			if p.ordinaryColInFlight[colName] > 0 {
				return nil, fmt.Errorf("%w: collection %q has in-flight ordinary mutation", collections.ErrTxnConflict, colName)
			}
			colMetas[colName] = &colUniqueMeta{
				col:    col,
				format: meta.Options.DocumentFormat,
				unique: uniqueIdxs,
			}
		}
	}
	if len(colMetas) == 0 {
		return nil, nil
	}

	// Validate sequentially in EXACT Phase-2 execution order (step 0 .. len-1)
	// so Phase-1 never accepts an operation sequence (such as an in-place
	// unique value swap without an intermediate delete/rename) that sequential
	// Phase-2 Raft apply would reject with ErrUniqueIndexConflict.
	type seqDocState struct {
		exists     bool
		doc        []byte
		heldUnique []string
	}
	docStates := make(map[string]*seqDocState, len(writes))
	activeClaims := make(map[string][]byte) // ukey -> current docID holding it from steps 0..i-1
	reservedSet := make(map[string]struct{}, len(writes))
	uniqueLockKeys := make([]string, 0, len(writes))

	for _, w := range writes {
		cm := colMetas[w.Collection]
		if cm == nil {
			continue
		}
		k := shard2PCLockKey(w.Collection, w.DocumentID)
		st := docStates[k]

		// Clear prior in-batch unique claims held by this docID before applying step i.
		if st != nil {
			for _, oldUK := range st.heldUnique {
				if holder, ok := activeClaims[oldUK]; ok && bytes.Equal(holder, w.DocumentID) {
					delete(activeClaims, oldUK)
				}
			}
			st.heldUnique = nil
		}

		if w.Op == Shard2PCWriteDelete {
			if st == nil {
				st = &seqDocState{}
				docStates[k] = st
			}
			st.exists = false
			st.doc = nil
			continue
		}

		newHeld := make([]string, 0, len(cm.unique))
		for _, idx := range cm.unique {
			fields := uniqueIndexFieldNames(idx)
			if len(fields) == 0 {
				continue
			}
			tuples, err := extractDocumentIndexTuples(cm.format, w.Document, idx, fields)
			if err != nil {
				return nil, err
			}
			if len(tuples) == 0 {
				continue
			}

			for _, vals := range tuples {
				ukey := formatUniqueIndexLockKey(w.Collection, idx.Name, idx.ValueType, vals)

				// 1. Conflict against another docID currently holding ukey from steps 0..i-1.
				if prevID, dup := activeClaims[ukey]; dup && !bytes.Equal(prevID, w.DocumentID) {
					return nil, fmt.Errorf("%w: duplicate unique index %q in batch", collections.ErrUniqueIndexConflict, idx.Name)
				}

				// 2. Conflict against a concurrent prepared transaction's unique-key reservation.
				if owner, locked := p.uniqueLocks[ukey]; locked && owner != txnID {
					return nil, fmt.Errorf("%w: unique index %q locked by prepared txn %s", collections.ErrUniqueIndexConflict, idx.Name, owner)
				}

				// 3. Conflict against live committed documents/secondary index (accounting
				//    ONLY for deletes/updates that ALREADY executed in steps 0..i-1).
				if len(fields) == 1 && vals[0] != nil {
					lookupVal := canonicalIndexLookupValue(idx.ValueType, vals[0])
					existingIDs, _, lookupErr := cm.col.FindByIndexValueLimit(idx.Name, lookupVal, 2)
					if lookupErr != nil {
						return nil, lookupErr
					}
					for _, eid := range existingIDs {
						if bytes.Equal(eid, w.DocumentID) {
							continue
						}
						if prior, alreadyTouched := docStates[shard2PCLockKey(w.Collection, eid)]; alreadyTouched {
							if !prior.exists {
								continue
							}
							priorTuples, pErr := extractDocumentIndexTuples(cm.format, prior.doc, idx, fields)
							if pErr != nil {
								return nil, pErr
							}
							if !tuplesContainUniqueKey(w.Collection, idx, priorTuples, ukey) {
								continue
							}
						}
						return nil, fmt.Errorf("%w: unique index %q conflicts with existing document", collections.ErrUniqueIndexConflict, idx.Name)
					}
				} else {
					// Compound unique indexes (len(fields) > 1) and non-sparse BSONOrderedV2
					// null/missing unique values must also be validated against live committed docs.
					var conflictErr error
					_, scanErr := cm.col.ScanBorrowedDocumentsFunc(math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
						if bytes.Equal(rec.ID, w.DocumentID) {
							return true, nil
						}
						if prior, alreadyTouched := docStates[shard2PCLockKey(w.Collection, rec.ID)]; alreadyTouched {
							if !prior.exists {
								return true, nil
							}
							priorTuples, pErr := extractDocumentIndexTuples(cm.format, prior.doc, idx, fields)
							if pErr != nil {
								return false, pErr
							}
							if tuplesContainUniqueKey(w.Collection, idx, priorTuples, ukey) {
								conflictErr = fmt.Errorf("%w: compound unique index %q conflicts with existing document", collections.ErrUniqueIndexConflict, idx.Name)
								return false, nil
							}
							return true, nil
						}
						recTuples, rErr := extractDocumentIndexTuples(cm.format, rec.Document, idx, fields)
						if rErr != nil {
							return false, rErr
						}
						if tuplesContainUniqueKey(w.Collection, idx, recTuples, ukey) {
							conflictErr = fmt.Errorf("%w: compound unique index %q conflicts with existing document", collections.ErrUniqueIndexConflict, idx.Name)
							return false, nil
						}
						return true, nil
					})
					if scanErr != nil {
						return nil, scanErr
					}
					if conflictErr != nil {
						return nil, conflictErr
					}
				}

				newHeld = append(newHeld, ukey)
				if _, seen := reservedSet[ukey]; !seen {
					reservedSet[ukey] = struct{}{}
					uniqueLockKeys = append(uniqueLockKeys, ukey)
				}
			}
		}

		for _, ukey := range newHeld {
			activeClaims[ukey] = w.DocumentID
		}
		if st == nil {
			st = &seqDocState{}
			docStates[k] = st
		}
		st.exists = true
		st.doc = w.Document
		st.heldUnique = newHeld
	}
	return uniqueLockKeys, nil
}

func uniqueIndexFieldNames(idx collections.IndexDefinition) []string {
	if len(idx.Components) > 0 {
		out := make([]string, 0, len(idx.Components))
		for _, c := range idx.Components {
			if c.Field != "" {
				out = append(out, c.Field)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	if idx.Field != "" {
		return []string{idx.Field}
	}
	return nil
}

func indexSkipsNullOrMissing(idx collections.IndexDefinition) bool {
	if idx.Sparse {
		return true
	}
	// Typed indexes (string, int64, double, bool, etc.) skip null/missing values
	// even when !idx.Sparse; only IndexValueBSONOrderedV2 (or empty default)
	// indexes null/missing values when non-sparse.
	return idx.ValueType != "" && idx.ValueType != collections.IndexValueBSONOrderedV2
}

func tuplesContainUniqueKey(colName string, idx collections.IndexDefinition, tuples [][]any, targetKey string) bool {
	for _, vals := range tuples {
		if formatUniqueIndexLockKey(colName, idx.Name, idx.ValueType, vals) == targetKey {
			return true
		}
	}
	return false
}

func extractDocumentIndexTuples(format collections.DocumentFormat, doc []byte, idx collections.IndexDefinition, fields []string) ([][]any, error) {
	skipNull := indexSkipsNullOrMissing(idx)
	fieldCandidates := make([][]any, len(fields))
	arrayFields := 0

	switch format {
	case collections.DocumentFormatBSON:
		raw := bson.Raw(doc)
		for i, field := range fields {
			rv := raw.Lookup(strings.Split(field, ".")...)
			if rv.IsZero() || rv.Type == bson.TypeNull || rv.Type == bson.TypeUndefined {
				if skipNull {
					return nil, nil
				}
				fieldCandidates[i] = []any{nil}
				continue
			}
			if rv.Type == bson.TypeArray {
				arrayFields++
				if arrayFields > 1 {
					return nil, fmt.Errorf("raftcluster: cannot index parallel arrays in compound unique index %q", idx.Name)
				}
				arr, ok := rv.ArrayOK()
				if !ok {
					if skipNull {
						return nil, nil
					}
					fieldCandidates[i] = []any{nil}
					continue
				}
				elems, err := arr.Values()
				if err != nil {
					return nil, err
				}
				cands := make([]any, 0, len(elems))
				for _, elem := range elems {
					if elem.IsZero() || elem.Type == bson.TypeNull || elem.Type == bson.TypeUndefined {
						if skipNull {
							continue
						}
						cands = append(cands, nil)
						continue
					}
					if v, ok := decodeBSONScalarIndexValue(elem); ok {
						cands = append(cands, v)
					}
				}
				if len(cands) == 0 {
					if skipNull {
						return nil, nil
					}
					fieldCandidates[i] = []any{nil}
				} else {
					fieldCandidates[i] = cands
				}
				continue
			}
			v, ok := decodeBSONScalarIndexValue(rv)
			if !ok {
				if skipNull {
					return nil, nil
				}
				fieldCandidates[i] = []any{nil}
				continue
			}
			fieldCandidates[i] = []any{v}
		}
	default:
		var m map[string]any
		if err := json.Unmarshal(doc, &m); err != nil {
			return nil, err
		}
		for i, field := range fields {
			v, ok := lookupJSONFieldPath(m, strings.Split(field, "."))
			if !ok || v == nil {
				if skipNull {
					return nil, nil
				}
				fieldCandidates[i] = []any{nil}
				continue
			}
			if arr, isArr := v.([]any); isArr {
				arrayFields++
				if arrayFields > 1 {
					return nil, fmt.Errorf("raftcluster: cannot index parallel arrays in compound unique index %q", idx.Name)
				}
				cands := make([]any, 0, len(arr))
				for _, elem := range arr {
					if elem == nil {
						if skipNull {
							continue
						}
						cands = append(cands, nil)
						continue
					}
					cands = append(cands, normalizeJSONScalarIndexValue(elem))
				}
				if len(cands) == 0 {
					if skipNull {
						return nil, nil
					}
					fieldCandidates[i] = []any{nil}
				} else {
					fieldCandidates[i] = cands
				}
				continue
			}
			fieldCandidates[i] = []any{normalizeJSONScalarIndexValue(v)}
		}
	}

	// Build deduplicated Cartesian product across fields.
	tuples := [][]any{{}}
	for _, cands := range fieldCandidates {
		next := make([][]any, 0, len(tuples)*len(cands))
		for _, prefix := range tuples {
			for _, c := range cands {
				row := make([]any, len(prefix)+1)
				copy(row, prefix)
				row[len(prefix)] = c
				next = append(next, row)
			}
		}
		tuples = next
	}

	if len(tuples) <= 1 {
		return tuples, nil
	}
	seen := make(map[string]struct{}, len(tuples))
	dedup := make([][]any, 0, len(tuples))
	for _, row := range tuples {
		k := formatUniqueIndexLockKey("", idx.Name, idx.ValueType, row)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		dedup = append(dedup, row)
	}
	return dedup, nil
}

func decodeBSONScalarIndexValue(rv bson.RawValue) (any, bool) {
	switch rv.Type {
	case bson.TypeString:
		return rv.StringValue(), true
	case bson.TypeInt32:
		return int64(rv.Int32()), true
	case bson.TypeInt64:
		return rv.Int64(), true
	case bson.TypeDouble:
		return rv.Double(), true
	case bson.TypeBoolean:
		return rv.Boolean(), true
	case bson.TypeObjectID:
		return rv.ObjectID().Hex(), true
	default:
		return rv.String(), true
	}
}

func lookupJSONFieldPath(m map[string]any, parts []string) (any, bool) {
	var cur any = m
	for _, p := range parts {
		obj, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, exists := obj[p]
		if !exists {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

func normalizeJSONScalarIndexValue(v any) any {
	switch n := v.(type) {
	case float64:
		if math.Trunc(n) == n && n >= math.MinInt64 && n <= math.MaxInt64 {
			return int64(n)
		}
		return n
	default:
		return v
	}
}

func canonicalNumericAsFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		if x == 0 {
			x = 0 // normalize -0.0 to +0.0
		}
		return x, true
	case float32:
		f := float64(x)
		if f == 0 {
			f = 0
		}
		return f, true
	case int:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	default:
		return 0, false
	}
}

func canonicalNumericAsInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int:
		return int64(x), true
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) && math.Trunc(x) == x && x >= math.MinInt64 && x <= math.MaxInt64 {
			return int64(x), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func canonicalIndexLookupValue(valueType collections.IndexValueType, v any) any {
	switch valueType {
	case collections.IndexValueDouble:
		if f, ok := canonicalNumericAsFloat64(v); ok {
			return f
		}
	case collections.IndexValueInt64:
		if i, ok := canonicalNumericAsInt64(v); ok {
			return i
		}
	}
	return v
}

func formatUniqueIndexLockKey(colName, indexName string, valueType collections.IndexValueType, vals []any) string {
	var b strings.Builder
	b.WriteString(colName)
	b.WriteByte(0)
	b.WriteString(indexName)
	for _, v := range vals {
		b.WriteByte(0)
		if v == nil {
			b.WriteString("N:")
			continue
		}
		switch valueType {
		case collections.IndexValueDouble:
			if f, ok := canonicalNumericAsFloat64(v); ok {
				b.WriteString("D:")
				b.WriteString(strconv.FormatUint(math.Float64bits(f), 16))
				continue
			}
		case collections.IndexValueInt64:
			if i, ok := canonicalNumericAsInt64(v); ok {
				b.WriteString("I:")
				b.WriteString(strconv.FormatInt(i, 10))
				continue
			}
		case collections.IndexValueBSONOrderedV2, "":
			// BSON numeric types (int32, int64, double) compare numerically equal;
			// canonicalize exact integers to I:<int64> and non-integral floats to D:<bits>.
			if i, ok := canonicalNumericAsInt64(v); ok {
				b.WriteString("I:")
				b.WriteString(strconv.FormatInt(i, 10))
				continue
			}
			if f, ok := canonicalNumericAsFloat64(v); ok {
				b.WriteString("D:")
				b.WriteString(strconv.FormatUint(math.Float64bits(f), 16))
				continue
			}
		}
		switch x := v.(type) {
		case string:
			b.WriteString("S:")
			b.WriteString(x)
		case int64:
			b.WriteString("I:")
			b.WriteString(strconv.FormatInt(x, 10))
		case float64:
			if x == 0 {
				x = 0
			}
			b.WriteString("D:")
			b.WriteString(strconv.FormatUint(math.Float64bits(x), 16))
		case bool:
			b.WriteString("B:")
			b.WriteString(strconv.FormatBool(x))
		default:
			b.WriteString("V:")
			b.WriteString(fmt.Sprint(x))
		}
	}
	return b.String()
}

func readLiveCollectionDoc(mgr *collections.CollectionManager, colName string, docID []byte) ([]byte, bool, error) {
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	doc, found, err := col.GetInto(docID, nil)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	return doc, true, nil
}

// Commit validates commitToken, applies the prepared writes via CommitFn (or
// CollectionManager atomic Transaction when CommitFn is nil), releases prepare
// and unique locks, and records txnID as committed (durably when PrepareLogPath
// is set). Safe for concurrent idempotent retries.
func (p *Shard2PCParticipant) Commit(ctx context.Context, txnID string, commitToken uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == "" {
		return ErrTwoPCInvalidTxnID
	}

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return ErrTwoPCStoreClosed
		}
		if tok, ok := p.committed[txnID]; ok {
			p.mu.Unlock()
			if commitToken != 0 && tok != 0 && commitToken != tok {
				return fmt.Errorf("%w: txn %q token %d != %d", ErrTwoPCCommitTokenMismatch, txnID, commitToken, tok)
			}
			return nil
		}
		if _, ok := p.aborted[txnID]; ok {
			p.mu.Unlock()
			return ErrTwoPCAlreadyAborted
		}
		prep, ok := p.prepared[txnID]
		if !ok {
			p.mu.Unlock()
			return fmt.Errorf("%w: txn %q on group %q", ErrTwoPCNotPrepared, txnID, p.groupID)
		}
		if commitToken != 0 && prep.receipt.CommitToken != 0 && commitToken != prep.receipt.CommitToken {
			p.mu.Unlock()
			return fmt.Errorf("%w: txn %q token %d != %d", ErrTwoPCCommitTokenMismatch, txnID, commitToken, prep.receipt.CommitToken)
		}
		if prep.committingCh != nil {
			waitCh := prep.committingCh
			p.mu.Unlock()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if p.isLeaderFn != nil && !p.isLeaderFn() {
			p.mu.Unlock()
			return ErrNotLeader
		}

		ch := make(chan struct{})
		prep.committingCh = ch
		writes := make([]Shard2PCWrite, len(prep.writes))
		for i, w := range prep.writes {
			writes[i] = cloneShard2PCWrite(w)
		}
		commitFn := p.commitFn
		mgr := p.liveManager()
		p.mu.Unlock()

		var applyErr error
		if commitFn != nil {
			applyErr = commitFn(WithTwoPCTxnID(ctx, txnID), writes)
		} else if mgr != nil {
			applyErr = applyShard2PCWritesToManager(ctx, mgr, writes)
		}

		p.mu.Lock()
		prep.committingCh = nil
		close(ch)
		if applyErr != nil {
			// Retain prepared state and locks so Commit can be retried to convergence.
			p.mu.Unlock()
			return applyErr
		}
		if p.logFile != nil {
			if logErr := appendChecksummedJSONL(p.logFile, twoPCPrepareLogOpCommit, shard2PCCommitLogRecord{
				TxnID:       txnID,
				CommitToken: prep.receipt.CommitToken,
				UpdatedAt:   p.now().UTC(),
			}); logErr != nil {
				p.mu.Unlock()
				return logErr
			}
		}
		p.releasePreparedLocksLocked(txnID, prep)
		delete(p.prepared, txnID)
		p.committed[txnID] = prep.receipt.CommitToken
		p.mu.Unlock()
		return nil
	}
}

func applyShard2PCWritesToManager(ctx context.Context, mgr *collections.CollectionManager, writes []Shard2PCWrite) error {
	if len(writes) == 0 {
		return nil
	}
	// Ensure collections exist before starting the transaction.
	ensured := make(map[string]struct{}, len(writes))
	for _, w := range writes {
		if _, ok := ensured[w.Collection]; ok {
			continue
		}
		ensured[w.Collection] = struct{}{}
		if _, err := mgr.OpenCollection(w.Collection); errors.Is(err, collections.ErrCollectionNotFound) {
			if _, createErr := mgr.CreateCollection(&collections.CollectionMeta{
				Name: w.Collection,
				Options: collections.CollectionOptions{
					DocumentFormat: collections.DocumentFormatBSON,
				},
			}); createErr != nil && !errors.Is(createErr, collections.ErrCollectionExists) {
				return createErr
			}
		}
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		return err
	}
	for _, w := range writes {
		switch w.Op {
		case Shard2PCWriteInsert:
			if _, err := tx.Insert(w.Collection, w.DocumentID, w.Document); err != nil {
				_ = tx.Abort()
				return err
			}
		case Shard2PCWritePut, Shard2PCWriteUpdate:
			replaced, err := tx.Replace(w.Collection, w.DocumentID, w.Document)
			if err != nil {
				_ = tx.Abort()
				return err
			}
			if !replaced {
				if _, err := tx.Insert(w.Collection, w.DocumentID, w.Document); err != nil {
					_ = tx.Abort()
					return err
				}
			}
		case Shard2PCWriteDelete:
			if _, err := tx.Delete(w.Collection, w.DocumentID); err != nil {
				_ = tx.Abort()
				return err
			}
		default:
			_ = tx.Abort()
			return fmt.Errorf("raftcluster: unsupported 2pc write op %d", w.Op)
		}
	}
	return tx.Commit(ctx)
}

// Abort releases all prepare and unique locks held by txnID and discards its
// prepared writes. Idempotent; returns ErrTwoPCAlreadyCommitted if txnID
// already committed.
func (p *Shard2PCParticipant) Abort(ctx context.Context, txnID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == "" {
		return ErrTwoPCInvalidTxnID
	}

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return ErrTwoPCStoreClosed
		}
		if _, ok := p.aborted[txnID]; ok {
			p.mu.Unlock()
			return nil
		}
		if _, ok := p.committed[txnID]; ok {
			p.mu.Unlock()
			return ErrTwoPCAlreadyCommitted
		}
		if prep, ok := p.prepared[txnID]; ok {
			if prep.committingCh != nil {
				waitCh := prep.committingCh
				p.mu.Unlock()
				select {
				case <-waitCh:
					continue
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if p.logFile != nil {
				if logErr := appendChecksummedJSONL(p.logFile, twoPCPrepareLogOpAbort, shard2PCAbortLogRecord{
					TxnID:     txnID,
					UpdatedAt: p.now().UTC(),
				}); logErr != nil {
					p.mu.Unlock()
					return logErr
				}
			}
			p.releasePreparedLocksLocked(txnID, prep)
			delete(p.prepared, txnID)
		} else if p.logFile != nil {
			if logErr := appendChecksummedJSONL(p.logFile, twoPCPrepareLogOpAbort, shard2PCAbortLogRecord{
				TxnID:     txnID,
				UpdatedAt: p.now().UTC(),
			}); logErr != nil {
				p.mu.Unlock()
				return logErr
			}
		}
		p.aborted[txnID] = struct{}{}
		p.mu.Unlock()
		return nil
	}
}

// AbortStalePrepared aborts all prepared transactions whose age is >= maxAge
// and that are not currently mid-commit, releasing their prepare and unique locks.
func (p *Shard2PCParticipant) AbortStalePrepared(maxAge time.Duration) []string {
	if maxAge < 0 {
		maxAge = 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	now := p.now()
	var aborted []string
	for txnID, prep := range p.prepared {
		if prep.committingCh != nil {
			continue
		}
		if now.Sub(prep.preparedAt) >= maxAge {
			if p.logFile != nil {
				if err := appendChecksummedJSONL(p.logFile, twoPCPrepareLogOpAbort, shard2PCAbortLogRecord{
					TxnID:     txnID,
					UpdatedAt: now.UTC(),
				}); err != nil {
					continue
				}
			}
			p.releasePreparedLocksLocked(txnID, prep)
			delete(p.prepared, txnID)
			p.aborted[txnID] = struct{}{}
			aborted = append(aborted, txnID)
		}
	}
	sort.Strings(aborted)
	return aborted
}

// PreparedCount returns the number of currently prepared (in-doubt) transactions.
func (p *Shard2PCParticipant) PreparedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.prepared)
}

// LockedKeyCount returns the number of keys currently holding prepare locks.
func (p *Shard2PCParticipant) LockedKeyCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.locks)
}

// --- Background Recovery Reaper ---

// TwoPCParticipantDriver abstracts Phase-2 Commit/Abort delivery to shard
// participants for TwoPCRecoveryReaper.
type TwoPCParticipantDriver interface {
	CommitShard(ctx context.Context, txnID, groupID string, commitToken uint64) error
	AbortShard(ctx context.Context, txnID, groupID string) error
}

// TwoPCPreparedLister optionally enumerates in-doubt prepared transactions
// across all registered shard participants so TwoPCRecoveryReaper can perform
// decision-aware orphan-prepare recovery when a coordinator crashes between
// Phase-1 prepare and RecordDecision.
type TwoPCPreparedLister interface {
	ListPreparedShards() []TwoPCPreparedMeta
}

// TwoPCRecoveryReaperOptions configures a TwoPCRecoveryReaper.
type TwoPCRecoveryReaperOptions struct {
	Store  *TwoPCCoordinatorStore
	Driver TwoPCParticipantDriver
	// PreparedLister optionally lists currently prepared transactions across
	// participants for orphan-prepare recovery. When nil, the reaper uses
	// Driver if it implements TwoPCPreparedLister.
	PreparedLister TwoPCPreparedLister
	Interval       time.Duration
	StepTimeout    time.Duration
	// OrphanAbortAge is the minimum age before an undecided prepared transaction
	// (no record in Store) is fenced with a durable DecisionAbort and aborted.
	// Defaults to 30s when <= 0.
	OrphanAbortAge time.Duration
	// Now optionally overrides wall-clock time for deterministic orphan tests.
	Now     func() time.Time
	OnError func(txnID, groupID string, err error)
}

const (
	defaultTwoPCReaperInterval       = 100 * time.Millisecond
	defaultTwoPCReaperStepTimeout    = 5 * time.Second
	defaultTwoPCReaperOrphanAbortAge = 30 * time.Second
)

// TwoPCRecoveryReaper periodically scans TwoPCCoordinatorStore.PendingRecoveries
// and asynchronously drives unresolved DecisionCommit / DecisionAbort records to
// convergence across all participants, calling MarkResolved once converged.
// When a TwoPCPreparedLister is available, it also performs decision-aware
// orphan-prepare recovery for prepared transactions older than OrphanAbortAge
// that lack any coordinator decision (fencing with durable DecisionAbort first).
type TwoPCRecoveryReaper struct {
	store          *TwoPCCoordinatorStore
	driver         TwoPCParticipantDriver
	preparedLister TwoPCPreparedLister
	interval       time.Duration
	stepTimeout    time.Duration
	orphanAbortAge time.Duration
	now            func() time.Time
	onError        func(txnID, groupID string, err error)

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewTwoPCRecoveryReaper creates a new background recovery reaper.
func NewTwoPCRecoveryReaper(opts TwoPCRecoveryReaperOptions) (*TwoPCRecoveryReaper, error) {
	if opts.Store == nil {
		return nil, errors.New("raftcluster: 2pc recovery reaper requires a non-nil Store")
	}
	if opts.Driver == nil {
		return nil, errors.New("raftcluster: 2pc recovery reaper requires a non-nil Driver")
	}
	interval := opts.Interval
	if interval <= 0 {
		interval = defaultTwoPCReaperInterval
	}
	stepTimeout := opts.StepTimeout
	if stepTimeout <= 0 {
		stepTimeout = defaultTwoPCReaperStepTimeout
	}
	orphanAge := opts.OrphanAbortAge
	if orphanAge <= 0 {
		orphanAge = defaultTwoPCReaperOrphanAbortAge
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	lister := opts.PreparedLister
	if lister == nil {
		if dl, ok := opts.Driver.(TwoPCPreparedLister); ok {
			lister = dl
		}
	}
	return &TwoPCRecoveryReaper{
		store:          opts.Store,
		driver:         opts.Driver,
		preparedLister: lister,
		interval:       interval,
		stepTimeout:    stepTimeout,
		orphanAbortAge: orphanAge,
		now:            nowFn,
		onError:        opts.OnError,
	}, nil
}

// Start launches the background recovery loop. Calling Start more than once or
// after Close is a no-op.
func (r *TwoPCRecoveryReaper) Start(ctx context.Context) {
	if r == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.started || r.closed {
		r.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	r.started = true
	r.wg.Add(1)
	r.mu.Unlock()

	go r.loop(runCtx)
}

func (r *TwoPCRecoveryReaper) loop(ctx context.Context) {
	defer r.wg.Done()
	// Run an immediate sweep on startup so reloaded pending decisions converge promptly.
	r.RunOnce(ctx)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.RunOnce(ctx)
		}
	}
}

// RunOnce executes a single recovery sweep across all pending decisions in the
// store plus decision-aware orphan-prepare recovery for undecided stale
// prepared transactions, returning the number of transactions resolved.
func (r *TwoPCRecoveryReaper) RunOnce(ctx context.Context) int {
	if r == nil || r.store == nil || r.driver == nil {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	resolved := 0

	// 1. Drive all durably recorded pending decisions to convergence.
	pending := r.store.PendingRecoveries()
	for _, rec := range pending {
		if ctx.Err() != nil {
			break
		}
		stepCtx, cancel := context.WithTimeout(ctx, r.stepTimeout)
		allOK := true
		for _, p := range rec.Participants {
			var err error
			switch rec.Decision {
			case DecisionCommit:
				err = r.driver.CommitShard(stepCtx, rec.TxnID, p.GroupID, p.CommitToken)
			case DecisionAbort:
				err = r.driver.AbortShard(stepCtx, rec.TxnID, p.GroupID)
				if errors.Is(err, ErrTwoPCNotPrepared) {
					err = nil
				}
			default:
				err = ErrTwoPCInvalidDecision
			}
			if err != nil {
				allOK = false
				if r.onError != nil {
					r.onError(rec.TxnID, p.GroupID, err)
				}
			}
		}
		if allOK {
			if err := r.store.MarkResolved(stepCtx, rec.TxnID); err == nil {
				resolved++
			} else if r.onError != nil {
				r.onError(rec.TxnID, "", err)
			}
		}
		cancel()
	}

	// 2. Decision-aware orphan-prepare recovery: fence stale prepared
	// transactions that have NO coordinator decision with a durable DecisionAbort
	// before aborting participants. Never abort a txn with an existing decision.
	if r.preparedLister != nil && ctx.Err() == nil {
		type orphanGroup struct {
			txnID      string
			earliestAt time.Time
			groups     map[string]struct{}
		}
		byTxn := make(map[string]*orphanGroup)
		for _, meta := range r.preparedLister.ListPreparedShards() {
			if meta.TxnID == "" || meta.GroupID == "" {
				continue
			}
			og, ok := byTxn[meta.TxnID]
			if !ok {
				og = &orphanGroup{
					txnID:      meta.TxnID,
					earliestAt: meta.PreparedAt,
					groups:     make(map[string]struct{}),
				}
				byTxn[meta.TxnID] = og
			} else if meta.PreparedAt.Before(og.earliestAt) {
				og.earliestAt = meta.PreparedAt
			}
			og.groups[meta.GroupID] = struct{}{}
		}

		now := r.now()
		txnIDs := make([]string, 0, len(byTxn))
		for id := range byTxn {
			txnIDs = append(txnIDs, id)
		}
		sort.Strings(txnIDs)

		for _, txnID := range txnIDs {
			if ctx.Err() != nil {
				break
			}
			og := byTxn[txnID]
			groupIDs := make([]string, 0, len(og.groups))
			for gid := range og.groups {
				groupIDs = append(groupIDs, gid)
			}
			sort.Strings(groupIDs)

			// Check coordinator store FIRST:
			// - If a durable DecisionAbort already exists (even if already
			//   marked Resolved!), immediately drive AbortShard on any
			//   late-prepared participant so it cannot remain locked forever.
			// - If a durable DecisionCommit exists, NEVER abort it.
			if rec, exists := r.store.LookupDecision(txnID); exists {
				if rec.Decision == DecisionAbort {
					stepCtx, cancel := context.WithTimeout(ctx, r.stepTimeout)
					allOK := true
					for _, gid := range groupIDs {
						if err := r.driver.AbortShard(stepCtx, txnID, gid); err != nil && !errors.Is(err, ErrTwoPCNotPrepared) {
							allOK = false
							if r.onError != nil {
								r.onError(txnID, gid, err)
							}
						}
					}
					if allOK {
						if !rec.Resolved {
							_ = r.store.MarkResolved(stepCtx, txnID)
						}
						resolved++
					}
					cancel()
				}
				continue
			}

			if now.Sub(og.earliestAt) < r.orphanAbortAge {
				continue
			}

			parts := make([]TwoPCParticipant, len(groupIDs))
			for i, gid := range groupIDs {
				parts[i] = TwoPCParticipant{GroupID: gid}
			}

			stepCtx, cancel := context.WithTimeout(ctx, r.stepTimeout)
			// Fence any late DecisionCommit by persisting DecisionAbort FIRST.
			if err := r.store.RecordDecision(stepCtx, txnID, DecisionAbort, parts); err != nil {
				if !errors.Is(err, ErrTwoPCConflictingDecision) && r.onError != nil {
					r.onError(txnID, "", err)
				}
				cancel()
				continue
			}
			allOK := true
			for _, gid := range groupIDs {
				if err := r.driver.AbortShard(stepCtx, txnID, gid); err != nil && !errors.Is(err, ErrTwoPCNotPrepared) {
					allOK = false
					if r.onError != nil {
						r.onError(txnID, gid, err)
					}
				}
			}
			if allOK {
				if err := r.store.MarkResolved(stepCtx, txnID); err == nil {
					resolved++
				} else if r.onError != nil {
					r.onError(txnID, "", err)
				}
			}
			cancel()
		}
	}

	return resolved
}

// Close stops the background recovery loop and waits for it to exit cleanly.
func (r *TwoPCRecoveryReaper) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	cancel := r.cancel
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	r.wg.Wait()
	return nil
}
