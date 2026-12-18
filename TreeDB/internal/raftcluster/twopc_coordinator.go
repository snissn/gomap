package raftcluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/internal/crc"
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
	SyncPending  bool               `json:"-"`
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
	var createdDirs []string
	if dir != "" && dir != "." {
		// Record non-existent ancestor directories so we can fsync each newly
		// created directory and its parent after MkdirAll.
		for cur := filepath.Clean(dir); cur != "" && cur != "." && cur != string(filepath.Separator); {
			if _, statErr := os.Stat(cur); statErr == nil {
				break
			}
			createdDirs = append(createdDirs, cur)
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("raftcluster: mkdir 2pc log dir: %w", err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("raftcluster: open 2pc log %q: %w", path, err)
	}
	// Always sync the log's parent directory plus any newly created or
	// previously failed-to-sync ancestor directories before returning, so a
	// failed namespace sync on initial open is retried until durable.
	if err := syncTwoPCLogDirs(dir, createdDirs); err != nil {
		_ = f.Close()
		return nil, err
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
		if crc.Checksum(env.Payload) != env.CRC32 {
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
	// Unconditionally fsync the replayed log file (including any torn-tail
	// truncation or OS page-cache-buffered records from a prior failed-sync
	// write) before exposing replayed state to recovery.
	if err := twoPCSyncFileFn(f); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("raftcluster: sync replayed 2pc log: %w", err)
	}
	return f, nil
}

var twoPCSyncFileFn = func(f *os.File) error { return f.Sync() }

var twoPCSyncDirFn = syncDirDefault

func syncTwoPCLogDirs(dir string, createdDirs []string) error {
	if dir == "" {
		dir = "."
	}
	cleanDir := filepath.Clean(dir)

	required := make(map[string]struct{}, len(createdDirs)*2+1)
	required[cleanDir] = struct{}{}
	for _, cd := range createdDirs {
		cleanCD := filepath.Clean(cd)
		required[cleanCD] = struct{}{}
		if parent := filepath.Dir(cleanCD); parent != cleanCD {
			required[filepath.Clean(parent)] = struct{}{}
		}
	}

	// Statelessly walk and fsync the entire ancestor directory chain from
	// cleanDir up to root/"." on every open/reopen so pending namespace syncs
	// are always completed even across process restarts.
	for cur := cleanDir; cur != ""; {
		if err := twoPCSyncDirFn(cur); err != nil {
			_, mustSync := required[cur]
			if !mustSync && (errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EROFS)) {
				// Read-only or unprivileged system ancestor (e.g. "/" in a
				// restricted container) cannot be fsynced; continue walking.
			} else {
				return fmt.Errorf("raftcluster: sync 2pc log dir %q: %w", cur, err)
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return nil
}

func syncDirDefault(dir string) error {
	if dir == "" {
		dir = "."
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	// Windows cannot flush a read-only directory handle. Keep directory
	// open/stat/close errors visible and rely on the mandatory log file
	// Sync after replay. Directory fsync is a POSIX-only guarantee.
	if runtime.GOOS == "windows" {
		info, statErr := d.Stat()
		if statErr == nil && !info.IsDir() {
			statErr = syscall.ENOTDIR
		}
		return errors.Join(statErr, d.Close())
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		// Some platforms/filesystems (e.g. virtual filesystems) do
		// not support fsync on directory descriptors and return EINVAL/ENOSYS/ENOTSUP/EBADF.
		if errors.Is(syncErr, syscall.EINVAL) || errors.Is(syncErr, syscall.ENOSYS) || errors.Is(syncErr, syscall.ENOTSUP) || errors.Is(syncErr, syscall.EBADF) {
			return closeErr
		}
		return syncErr
	}
	return closeErr
}

func appendChecksummedJSONLWithSync(
	f *os.File,
	writeFn func(*os.File, []byte) (int, error),
	syncFn func(*os.File) error,
	op string,
	payload any,
) (fullWritten bool, fenceErr error, err error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return false, nil, fmt.Errorf("raftcluster: marshal 2pc payload: %w", err)
	}
	env := twoPCLogEnvelope{
		Op:      op,
		Payload: payloadBytes,
		CRC32:   crc.Checksum(payloadBytes),
	}
	line, err := json.Marshal(env)
	if err != nil {
		return false, nil, fmt.Errorf("raftcluster: marshal 2pc envelope: %w", err)
	}
	line = append(line, '\n')

	startOffset, seekErr := f.Seek(0, io.SeekEnd)
	if seekErr != nil {
		return false, nil, fmt.Errorf("raftcluster: seek 2pc log end before write: %w", seekErr)
	}
	if writeFn == nil {
		writeFn = func(file *os.File, b []byte) (int, error) { return file.Write(b) }
	}
	if syncFn == nil {
		syncFn = func(file *os.File) error { return file.Sync() }
	}

	n, writeErr := writeFn(f, line)
	if writeErr != nil || n != len(line) {
		if writeErr == nil {
			writeErr = io.ErrShortWrite
		}
		// Partial or failed write: roll back the uncommitted tail so future
		// appends never follow a torn line and SyncPending is NOT set.
		truncErr := f.Truncate(startOffset)
		_, resetErr := f.Seek(startOffset, io.SeekStart)
		rollbackSyncErr := syncFn(f)
		if truncErr != nil || resetErr != nil || rollbackSyncErr != nil {
			fErr := fmt.Errorf("raftcluster: 2pc log fenced after partial-write rollback failure: %w", errors.Join(truncErr, resetErr, rollbackSyncErr))
			return false, fErr, fmt.Errorf("%w: partial write rollback failed (write=%v): %v", collections.ErrCommitAmbiguous, writeErr, fErr)
		}
		return false, nil, fmt.Errorf("raftcluster: write 2pc log (rolled back): %w", writeErr)
	}
	if syncErr := syncFn(f); syncErr != nil {
		return true, nil, fmt.Errorf("%w: sync coordinator decision log: %v", collections.ErrCommitAmbiguous, syncErr)
	}
	return true, nil, nil
}

// TwoPCCoordinatorStore is a durable, append-only checksummed JSONL decision
// log for cross-shard 2PC transactions. Each RecordDecision and MarkResolved
// fsyncs to disk so unresolved decisions survive coordinator restarts.
type TwoPCCoordinatorStore struct {
	mu        sync.Mutex
	path      string
	file      *os.File
	closed    bool
	fencedErr error
	records   map[string]TwoPCRecord
	now       func() time.Time
	writeFn   func(*os.File, []byte) (int, error)
	syncFn    func(*os.File) error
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
	if s.fencedErr != nil {
		return s.fencedErr
	}
	if existing, ok := s.records[txnID]; ok {
		if existing.Decision != decision {
			return fmt.Errorf("%w: txn %q already recorded %s, cannot record %s",
				ErrTwoPCConflictingDecision, txnID, existing.Decision, decision)
		}
		if existing.SyncPending {
			if err := s.syncLogLocked(); err != nil {
				return err
			}
			s.clearSyncPendingLocked()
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
	written, fenceErr, err := appendChecksummedJSONLWithSync(s.file, s.writeFn, s.syncFn, twoPCLogOpDecision, rec)
	if fenceErr != nil {
		s.fencedErr = fenceErr
	}
	if written {
		// Retain the decision in memory whenever bytes were written to the log
		// file (even if Sync failed) so conflicting decisions are fenced and
		// match what disk replay will recover. Mark SyncPending until a
		// subsequent Sync() succeeds so Phase 2 is never driven before durability.
		if err != nil {
			rec.SyncPending = true
		} else {
			s.clearSyncPendingLocked()
		}
		s.records[txnID] = rec
	}
	if err != nil {
		return err
	}
	return nil
}

func (s *TwoPCCoordinatorStore) syncLogLocked() error {
	if s.closed || s.file == nil {
		return ErrTwoPCStoreClosed
	}
	syncFn := s.syncFn
	if syncFn == nil {
		syncFn = func(f *os.File) error { return f.Sync() }
	}
	if err := syncFn(s.file); err != nil {
		return fmt.Errorf("%w: sync 2pc log: %v", collections.ErrCommitAmbiguous, err)
	}
	return nil
}

func (s *TwoPCCoordinatorStore) clearSyncPendingLocked() {
	for id, r := range s.records {
		if r.SyncPending {
			r.SyncPending = false
			s.records[id] = r
		}
	}
}

// EnsureSynced verifies that txnID's written decision record has been durably
// fsynced to disk. If the record is currently SyncPending (because an earlier
// Sync failed after writing bytes), EnsureSynced re-runs fsync and clears
// SyncPending on success.
func (s *TwoPCCoordinatorStore) EnsureSynced(ctx context.Context, txnID string) error {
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
	if s.fencedErr != nil {
		return s.fencedErr
	}
	rec, ok := s.records[txnID]
	if !ok || !rec.SyncPending {
		return nil
	}
	if err := s.syncLogLocked(); err != nil {
		return err
	}
	s.clearSyncPendingLocked()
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
	if s.fencedErr != nil {
		return s.fencedErr
	}
	rec, ok := s.records[txnID]
	if !ok || rec.Resolved {
		return nil
	}
	now := s.now().UTC()
	if _, fenceErr, err := appendChecksummedJSONLWithSync(s.file, s.writeFn, s.syncFn, twoPCLogOpResolve, twoPCResolvePayload{
		TxnID:     txnID,
		UpdatedAt: now,
	}); err != nil {
		if fenceErr != nil {
			s.fencedErr = fenceErr
		}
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

// TwoPCCoordinatorStats is a point-in-time telemetry snapshot of a
// TwoPCCoordinatorStore.
type TwoPCCoordinatorStats struct {
	// DecisionsRecorded is the total number of durable 2PC transaction decision
	// records tracked in the store (including replayed records).
	DecisionsRecorded uint64 `json:"decisions_recorded"`
	CommitDecisions   int    `json:"commit_decisions"`
	AbortDecisions    int    `json:"abort_decisions"`
	ResolvedDecisions int    `json:"resolved_decisions"`
	PendingRecoveries int    `json:"pending_recoveries"`
	PendingCommits    int    `json:"pending_commits"`
	PendingAborts     int    `json:"pending_aborts"`
	SyncPendingCount  int    `json:"sync_pending_count"`
	Fenced            bool   `json:"fenced"`
	FencedError       string `json:"fenced_error,omitempty"`
}

// Stats returns a thread-safe point-in-time telemetry snapshot of s.
// Safe to call on a nil receiver.
func (s *TwoPCCoordinatorStore) Stats() TwoPCCoordinatorStats {
	if s == nil {
		return TwoPCCoordinatorStats{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	stats := TwoPCCoordinatorStats{
		DecisionsRecorded: uint64(len(s.records)),
	}
	for _, rec := range s.records {
		switch rec.Decision {
		case DecisionCommit:
			stats.CommitDecisions++
		case DecisionAbort:
			stats.AbortDecisions++
		}
		if rec.Resolved {
			stats.ResolvedDecisions++
		} else {
			stats.PendingRecoveries++
			switch rec.Decision {
			case DecisionCommit:
				stats.PendingCommits++
			case DecisionAbort:
				stats.PendingAborts++
			}
		}
		if rec.SyncPending {
			stats.SyncPendingCount++
		}
	}
	if s.fencedErr != nil {
		stats.Fenced = true
		stats.FencedError = s.fencedErr.Error()
	}
	return stats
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
	ResolvedOp                Shard2PCWriteOp `json:"resolved_op,omitempty"`
	HasExpectedPrev           bool            `json:"has_expected_prev,omitempty"`
	ExpectedPrevFound         bool            `json:"expected_prev_found,omitempty"`
	ExpectedPrevDocument      []byte          `json:"expected_prev_document,omitempty"`
	ExpectedCatalogVersion    uint64          `json:"expected_catalog_version,omitempty"`
	HasExpectedCatalogVersion bool            `json:"has_expected_catalog_version,omitempty"`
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
	UniqueLockCols []string               `json:"unique_lock_cols,omitempty"`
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
	uniqueLockCols []string
	preparedAt     time.Time
	syncPending    bool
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

	logPath   string
	logFile   *os.File
	closed    bool
	fencedErr error
	writeFn   func(*os.File, []byte) (int, error)
	syncFn    func(*os.File) error

	nextLSN             uint64
	nextToken           uint64
	locks               map[string]string
	preparedColCount    map[string]int
	uniqueColLocks      map[string]string
	ordinaryKeyLocks    map[string]int
	ordinaryColLocks    map[string]int
	ordinaryColInFlight map[string]int
	prepared            map[string]*shardPreparedTxn
	committed           map[string]uint64
	aborted             map[string]struct{}
	staleAbortedTotal   uint64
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
		groupID:             opts.GroupID,
		manager:             opts.Manager,
		managerFn:           opts.ManagerFn,
		commitFn:            opts.CommitFn,
		termFn:              opts.TermFn,
		isLeaderFn:          opts.IsLeaderFn,
		now:                 nowFn,
		logPath:             opts.PrepareLogPath,
		locks:               make(map[string]string),
		preparedColCount:    make(map[string]int),
		uniqueColLocks:      make(map[string]string),
		ordinaryKeyLocks:    make(map[string]int),
		ordinaryColLocks:    make(map[string]int),
		ordinaryColInFlight: make(map[string]int),
		prepared:            make(map[string]*shardPreparedTxn),
		committed:           make(map[string]uint64),
		aborted:             make(map[string]struct{}),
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
	for _, col := range prep.uniqueLockCols {
		if p.uniqueColLocks[col] == txnID {
			delete(p.uniqueColLocks, col)
		}
	}
}

func (p *Shard2PCParticipant) appendLogLocked(op string, payload any) (bool, error) {
	if p.logFile == nil {
		return true, nil
	}
	if p.fencedErr != nil {
		return false, p.fencedErr
	}
	fullWritten, fenceErr, err := appendChecksummedJSONLWithSync(p.logFile, p.writeFn, p.syncFn, op, payload)
	if fenceErr != nil {
		p.fencedErr = fenceErr
	}
	if fullWritten && err == nil {
		p.clearSyncPendingLocked()
	}
	return fullWritten, err
}

func (p *Shard2PCParticipant) syncLogLocked() error {
	if p.logFile == nil {
		return nil
	}
	if p.fencedErr != nil {
		return p.fencedErr
	}
	syncFn := p.syncFn
	if syncFn == nil {
		syncFn = func(f *os.File) error { return f.Sync() }
	}
	if err := syncFn(p.logFile); err != nil {
		return fmt.Errorf("%w: sync participant prepare log: %v", collections.ErrCommitAmbiguous, err)
	}
	return nil
}

func (p *Shard2PCParticipant) clearSyncPendingLocked() {
	for _, prep := range p.prepared {
		if prep != nil && prep.syncPending {
			prep.syncPending = false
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
			if prev, exists := p.prepared[rec.TxnID]; exists {
				p.releasePreparedLocksLocked(rec.TxnID, prev)
			}
			// Always reconstruct lockKeys directly from rec.Writes (where DocumentID
			// is []byte base64-encoded in JSON) so arbitrary non-UTF-8 binary keys
			// such as BSON ObjectIDs are preserved losslessly without U+FFFD corruption.
			lockKeys, lockCols := buildLockKeysFromWrites(writes)
			for i, k := range lockKeys {
				p.locks[k] = rec.TxnID
				p.preparedColCount[lockCols[i]]++
			}
			uniqueLockCols := make([]string, 0, len(rec.UniqueLockCols))
			for _, col := range rec.UniqueLockCols {
				if col == "" {
					continue
				}
				uniqueLockCols = append(uniqueLockCols, col)
				p.uniqueColLocks[col] = rec.TxnID
			}
			p.prepared[rec.TxnID] = &shardPreparedTxn{
				receipt:        rec.Receipt,
				writes:         writes,
				lockKeys:       lockKeys,
				lockCols:       lockCols,
				uniqueLockCols: uniqueLockCols,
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
	if p.uniqueColLocks[collection] != "" {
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
	if p.fencedErr != nil {
		return Shard2PCPrepareReceipt{}, p.fencedErr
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
		if existing.syncPending {
			if err := p.syncLogLocked(); err != nil {
				return Shard2PCPrepareReceipt{}, err
			}
			p.clearSyncPendingLocked()
		}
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

	// Validate all declared unique secondary indexes using a side-effect-free
	// collections.Transaction dry-run (step-by-step in exact Phase-2 order) and
	// acquire per-collection unique-prepare reservations.
	uniqueLockCols, err := p.validateAndCollectUniqueColLocksLocked(ctx, txnID, mgr, clonedWrites)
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
	fullWritten, logErr := p.appendLogLocked(twoPCPrepareLogOpPrepare, shard2PCPrepareLogRecord{
		TxnID:          txnID,
		Receipt:        receipt,
		Writes:         clonedWrites,
		UniqueLockCols: uniqueLockCols,
		PreparedAt:     preparedAt,
	})
	if fullWritten {
		// Retain prepared state and locks whenever the full prepare record was
		// written to the log (even if Sync failed) so a retry re-syncs instead
		// of appending a duplicate record and matches disk replay on restart.
		p.nextLSN = nextLSN
		p.nextToken = nextToken
		for i, key := range lockKeys {
			p.locks[key] = txnID
			p.preparedColCount[lockCols[i]]++
		}
		for _, col := range uniqueLockCols {
			p.uniqueColLocks[col] = txnID
		}
		p.prepared[txnID] = &shardPreparedTxn{
			receipt:        receipt,
			writes:         clonedWrites,
			lockKeys:       lockKeys,
			lockCols:       lockCols,
			uniqueLockCols: uniqueLockCols,
			preparedAt:     preparedAt,
			syncPending:    logErr != nil,
		}
	}
	if logErr != nil {
		return Shard2PCPrepareReceipt{}, logErr
	}
	return receipt, nil
}

func (p *Shard2PCParticipant) validateAndCollectUniqueColLocksLocked(ctx context.Context, txnID string, mgr *collections.CollectionManager, writes []Shard2PCWrite) ([]string, error) {
	if mgr == nil || len(writes) == 0 {
		return nil, nil
	}

	seenCols := make(map[string]struct{}, 4)
	existingColSet := make(map[string]struct{}, 4)
	uniqueColSet := make(map[string]struct{}, 4)
	for _, w := range writes {
		if _, seen := seenCols[w.Collection]; seen {
			continue
		}
		seenCols[w.Collection] = struct{}{}
		col, err := mgr.OpenCollection(w.Collection)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				continue
			}
			return nil, err
		}
		existingColSet[w.Collection] = struct{}{}
		meta := col.Meta()
		for _, idx := range meta.Indexes {
			if idx.Unique {
				uniqueColSet[w.Collection] = struct{}{}
				break
			}
		}
	}
	if len(existingColSet) == 0 {
		return nil, nil
	}

	var uniqueCols []string
	if len(uniqueColSet) > 0 {
		uniqueCols = make([]string, 0, len(uniqueColSet))
		for colName := range uniqueColSet {
			if p.ordinaryColInFlight[colName] > 0 {
				return nil, fmt.Errorf("%w: collection %q has an in-flight ordinary mutation", collections.ErrTxnConflict, colName)
			}
			if owner, locked := p.uniqueColLocks[colName]; locked && owner != txnID {
				return nil, fmt.Errorf("%w: collection %q has an active prepared unique-index transaction %q", collections.ErrTxnConflict, colName, owner)
			}
			uniqueCols = append(uniqueCols, colName)
		}
		sort.Strings(uniqueCols)
	}

	// Dry-run every write touching an existing collection through a real
	// collections.Transaction in exact Phase-2 sequential order, calling
	// tx.Validate(ctx) after each step so unique constraints, non-unique typed
	// index value types, malformed docs, and schema rules are all validated
	// with 100% fidelity to TreeDB/collections before acknowledging Prepare.
	tx, err := mgr.BeginTransaction(collections.TransactionOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Abort() }()

	for _, w := range writes {
		if _, exists := existingColSet[w.Collection]; !exists {
			continue
		}
		op := w.ResolvedOp
		if op == 0 {
			op = w.Op
		}
		switch op {
		case Shard2PCWriteInsert:
			if _, err := tx.Insert(w.Collection, w.DocumentID, w.Document); err != nil {
				return nil, err
			}
		case Shard2PCWritePut, Shard2PCWriteUpdate:
			if _, err := tx.Replace(w.Collection, w.DocumentID, w.Document); err != nil {
				return nil, err
			}
		case Shard2PCWriteDelete:
			if _, err := tx.Delete(w.Collection, w.DocumentID); err != nil {
				return nil, err
			}
		}
		if err := tx.Validate(ctx); err != nil {
			return nil, err
		}
	}
	return uniqueCols, nil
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
		if p.fencedErr != nil {
			err := p.fencedErr
			p.mu.Unlock()
			return err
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
		durable := p.logFile != nil
		p.mu.Unlock()

		var applyErr error
		if commitFn != nil {
			applyErr = commitFn(WithTwoPCTxnID(ctx, txnID), writes)
		} else if mgr != nil {
			applyErr = applyShard2PCWritesToManager(ctx, mgr, txnID, writes, durable)
		}

		p.mu.Lock()
		prep.committingCh = nil
		close(ch)
		if applyErr != nil {
			// Retain prepared state and locks so Commit can be retried to convergence.
			p.mu.Unlock()
			return applyErr
		}
		if _, logErr := p.appendLogLocked(twoPCPrepareLogOpCommit, shard2PCCommitLogRecord{
			TxnID:       txnID,
			CommitToken: prep.receipt.CommitToken,
			UpdatedAt:   p.now().UTC(),
		}); logErr != nil {
			p.mu.Unlock()
			return logErr
		}
		p.releasePreparedLocksLocked(txnID, prep)
		delete(p.prepared, txnID)
		p.committed[txnID] = prep.receipt.CommitToken
		p.mu.Unlock()
		return nil
	}
}

const twoPCAppliedMarkerCollection = "_treedb_twopc_applied"

func applyShard2PCWritesToManager(ctx context.Context, mgr *collections.CollectionManager, txnID string, writes []Shard2PCWrite, durable bool) error {
	if len(writes) == 0 {
		return nil
	}
	// Lazily ensure the internal applied-txn marker collection exists so
	// replay-safe deduplication commits atomically in the same Transaction.
	if txnID != "" {
		if _, err := mgr.OpenCollection(twoPCAppliedMarkerCollection); errors.Is(err, collections.ErrCollectionNotFound) {
			if _, createErr := mgr.CreateCollection(&collections.CollectionMeta{
				Name: twoPCAppliedMarkerCollection,
				Options: collections.CollectionOptions{
					DocumentFormat: collections.DocumentFormatJSON,
				},
			}); createErr != nil && !errors.Is(createErr, collections.ErrCollectionExists) {
				return createErr
			}
		} else if err != nil {
			return err
		}
	}

	// Ensure target collections exist before starting the transaction.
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
	if txnID != "" {
		if _, found, err := tx.GetInto(twoPCAppliedMarkerCollection, []byte(txnID), nil); err != nil {
			_ = tx.Abort()
			return err
		} else if found {
			// Already committed atomically before a crash or prepare-log append failure.
			_ = tx.Abort()
			if durable {
				if _, syncErr := mgr.SyncForStandaloneWriteConcern(); syncErr != nil {
					return syncErr
				}
			}
			return nil
		}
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
	if txnID != "" {
		if _, err := tx.Insert(twoPCAppliedMarkerCollection, []byte(txnID), []byte(`{"applied":true}`)); err != nil {
			_ = tx.Abort()
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	if durable {
		if _, err := mgr.SyncForStandaloneWriteConcern(); err != nil {
			return err
		}
	}
	return nil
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
		if p.fencedErr != nil {
			err := p.fencedErr
			p.mu.Unlock()
			return err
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
			if _, logErr := p.appendLogLocked(twoPCPrepareLogOpAbort, shard2PCAbortLogRecord{
				TxnID:     txnID,
				UpdatedAt: p.now().UTC(),
			}); logErr != nil {
				p.mu.Unlock()
				return logErr
			}
			p.releasePreparedLocksLocked(txnID, prep)
			delete(p.prepared, txnID)
		} else {
			if _, logErr := p.appendLogLocked(twoPCPrepareLogOpAbort, shard2PCAbortLogRecord{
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
	if p.closed || p.fencedErr != nil {
		return nil
	}
	now := p.now()
	var aborted []string
	for txnID, prep := range p.prepared {
		if prep.committingCh != nil {
			continue
		}
		if now.Sub(prep.preparedAt) >= maxAge {
			if _, err := p.appendLogLocked(twoPCPrepareLogOpAbort, shard2PCAbortLogRecord{
				TxnID:     txnID,
				UpdatedAt: now.UTC(),
			}); err != nil {
				if p.fencedErr != nil {
					break
				}
				continue
			}
			p.releasePreparedLocksLocked(txnID, prep)
			delete(p.prepared, txnID)
			p.aborted[txnID] = struct{}{}
			p.staleAbortedTotal++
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

// Shard2PCParticipantStats is a point-in-time telemetry snapshot of a
// Shard2PCParticipant.
type Shard2PCParticipantStats struct {
	GroupID           string `json:"group_id"`
	PreparedCount     int    `json:"prepared_count"`
	LockedKeyCount    int    `json:"locked_key_count"`
	CommittedCount    int    `json:"committed_count"`
	AbortedCount      int    `json:"aborted_count"`
	StaleAbortedTotal uint64 `json:"stale_aborted_total"`
	Fenced            bool   `json:"fenced"`
	FencedError       string `json:"fenced_error,omitempty"`
}

// Stats returns a thread-safe point-in-time telemetry snapshot of p.
// Safe to call on a nil receiver.
func (p *Shard2PCParticipant) Stats() Shard2PCParticipantStats {
	if p == nil {
		return Shard2PCParticipantStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	stats := Shard2PCParticipantStats{
		GroupID:           p.groupID,
		PreparedCount:     len(p.prepared),
		LockedKeyCount:    len(p.locks),
		CommittedCount:    len(p.committed),
		AbortedCount:      len(p.aborted),
		StaleAbortedTotal: p.staleAbortedTotal,
	}
	if p.fencedErr != nil {
		stats.Fenced = true
		stats.FencedError = p.fencedErr.Error()
	}
	return stats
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
	running bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	sweepsTotal            uint64
	resolvedTotal          uint64
	orphanAbortedTotal     uint64
	errorsTotal            uint64
	lastSweepUnixNano      int64
	lastSweepDurationNanos int64
	lastError              string
	orphanTxns             map[string]struct{}
}

// TwoPCRecoveryReaperStats is a point-in-time telemetry snapshot of a
// TwoPCRecoveryReaper.
type TwoPCRecoveryReaperStats struct {
	Running                bool   `json:"running"`
	SweepsTotal            uint64 `json:"sweeps_total"`
	ResolvedTotal          uint64 `json:"resolved_total"`
	OrphanAbortedTotal     uint64 `json:"orphan_aborted_total"`
	ErrorsTotal            uint64 `json:"errors_total"`
	LastSweepUnixNano      int64  `json:"last_sweep_unix_nano"`
	LastSweepDurationNanos int64  `json:"last_sweep_duration_nanos"`
	LastError              string `json:"last_error,omitempty"`
}

// Stats returns a thread-safe point-in-time telemetry snapshot of r.
// Safe to call on a nil receiver.
func (r *TwoPCRecoveryReaper) Stats() TwoPCRecoveryReaperStats {
	if r == nil {
		return TwoPCRecoveryReaperStats{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return TwoPCRecoveryReaperStats{
		Running:                r.running,
		SweepsTotal:            r.sweepsTotal,
		ResolvedTotal:          r.resolvedTotal,
		OrphanAbortedTotal:     r.orphanAbortedTotal,
		ErrorsTotal:            r.errorsTotal,
		LastSweepUnixNano:      r.lastSweepUnixNano,
		LastSweepDurationNanos: r.lastSweepDurationNanos,
		LastError:              r.lastError,
	}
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
		orphanTxns:     make(map[string]struct{}),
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
	r.running = true
	r.wg.Add(1)
	r.mu.Unlock()

	go r.loop(runCtx)
}

func (r *TwoPCRecoveryReaper) loop(ctx context.Context) {
	defer func() {
		r.mu.Lock()
		r.running = false
		r.mu.Unlock()
		r.wg.Done()
	}()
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
	sweepStart := time.Now()
	resolved := 0
	var orphanAborted uint64
	var sweepErrors uint64
	var lastErr string
	recordErr := func(txnID, groupID string, err error) {
		if err == nil {
			return
		}
		sweepErrors++
		lastErr = err.Error()
		if r.onError != nil {
			r.onError(txnID, groupID, err)
		}
	}

	// 1. Drive all durably recorded pending decisions to convergence.
	pending := r.store.PendingRecoveries()
	for _, rec := range pending {
		if ctx.Err() != nil {
			break
		}
		stepCtx, cancel := context.WithTimeout(ctx, r.stepTimeout)
		if rec.SyncPending {
			if err := r.store.EnsureSynced(stepCtx, rec.TxnID); err != nil {
				recordErr(rec.TxnID, "", err)
				cancel()
				continue
			}
		}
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
				recordErr(rec.TxnID, p.GroupID, err)
			}
		}
		if allOK {
			if err := r.store.MarkResolved(stepCtx, rec.TxnID); err == nil {
				resolved++
				if r.takeOrphanTxn(rec.TxnID) {
					orphanAborted++
				}
			} else {
				recordErr(rec.TxnID, "", err)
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
					if rec.SyncPending {
						if err := r.store.EnsureSynced(stepCtx, txnID); err != nil {
							recordErr(txnID, "", err)
							cancel()
							continue
						}
					}
					allOK := true
					for _, gid := range groupIDs {
						if err := r.driver.AbortShard(stepCtx, txnID, gid); err != nil && !errors.Is(err, ErrTwoPCNotPrepared) {
							allOK = false
							recordErr(txnID, gid, err)
						}
					}
					if allOK {
						if !rec.Resolved {
							if err := r.store.MarkResolved(stepCtx, txnID); err != nil {
								recordErr(txnID, "", err)
							} else {
								resolved++
								if r.takeOrphanTxn(txnID) {
									orphanAborted++
								}
							}
						} else {
							resolved++
							if r.takeOrphanTxn(txnID) {
								orphanAborted++
							}
						}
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
				if errors.Is(err, collections.ErrCommitAmbiguous) {
					r.markOrphanTxn(txnID)
				} else if existing, ok := r.store.LookupDecision(txnID); ok && existing.Decision == DecisionAbort {
					r.markOrphanTxn(txnID)
				}
				if !errors.Is(err, ErrTwoPCConflictingDecision) {
					recordErr(txnID, "", err)
				}
				cancel()
				continue
			}
			r.markOrphanTxn(txnID)
			allOK := true
			for _, gid := range groupIDs {
				if err := r.driver.AbortShard(stepCtx, txnID, gid); err != nil && !errors.Is(err, ErrTwoPCNotPrepared) {
					allOK = false
					recordErr(txnID, gid, err)
				}
			}
			if allOK {
				if err := r.store.MarkResolved(stepCtx, txnID); err == nil {
					resolved++
					if r.takeOrphanTxn(txnID) {
						orphanAborted++
					}
				} else {
					recordErr(txnID, "", err)
				}
			}
			cancel()
		}
	}

	r.pruneOrphanTxns()

	sweepEnd := r.now().UnixNano()
	dur := time.Since(sweepStart).Nanoseconds()
	if dur < 0 {
		dur = 0
	}
	r.mu.Lock()
	r.sweepsTotal++
	r.resolvedTotal += uint64(resolved)
	r.orphanAbortedTotal += orphanAborted
	r.errorsTotal += sweepErrors
	r.lastSweepUnixNano = sweepEnd
	r.lastSweepDurationNanos = dur
	if lastErr != "" {
		r.lastError = lastErr
	}
	r.mu.Unlock()

	return resolved
}

func (r *TwoPCRecoveryReaper) markOrphanTxn(txnID string) {
	r.mu.Lock()
	if r.orphanTxns == nil {
		r.orphanTxns = make(map[string]struct{})
	}
	r.orphanTxns[txnID] = struct{}{}
	r.mu.Unlock()
}

func (r *TwoPCRecoveryReaper) takeOrphanTxn(txnID string) bool {
	r.mu.Lock()
	_, ok := r.orphanTxns[txnID]
	if ok {
		delete(r.orphanTxns, txnID)
	}
	r.mu.Unlock()
	return ok
}

func (r *TwoPCRecoveryReaper) pruneOrphanTxns() {
	r.mu.Lock()
	if len(r.orphanTxns) == 0 {
		r.mu.Unlock()
		return
	}
	ids := make([]string, 0, len(r.orphanTxns))
	for id := range r.orphanTxns {
		ids = append(ids, id)
	}
	r.mu.Unlock()

	var prune []string
	for _, id := range ids {
		rec, exists := r.store.LookupDecision(id)
		if !exists || rec.Resolved {
			prune = append(prune, id)
		}
	}
	if len(prune) == 0 {
		return
	}
	r.mu.Lock()
	for _, id := range prune {
		delete(r.orphanTxns, id)
	}
	r.mu.Unlock()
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
	r.mu.Lock()
	clear(r.orphanTxns)
	r.mu.Unlock()
	return nil
}
