package treedb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/caching"
	"github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/mvccadmission"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
	"github.com/snissn/gomap/TreeDB/page"
)

func (tdb *DB) commandWALOrdinaryWriteRequiresSync() bool {
	return tdb != nil && tdb.commandWALCached && tdb.resolvedProfile == ProfileCommandWALDurable
}

func publicRawKVCommandWALAppendMode(durable, capturedDurable bool) db.RawKVCommandWALAppendMode {
	if capturedDurable {
		return db.RawKVCommandWALAppendCapturedDurable
	}
	if durable {
		return db.RawKVCommandWALAppendDurablePrefixParticipant
	}
	return db.RawKVCommandWALAppendRelaxed
}

func (tdb *DB) appendPublicRawKVPointCommandForCached(isDelete bool, key, value []byte, sync bool, assignRevision func() page.EntryRevision) (page.EntryRevision, uint64, error) {
	op := commitlog.RawKVOpSet
	if isDelete {
		op = commitlog.RawKVOpDelete
		value = nil
	}
	return tdb.appendPublicRawKVPointCommandReturningRevision(op, key, value, assignRevision, sync)
}

func (tdb *DB) appendPublicRawKVPointCommandReturningRevision(op commitlog.RawKVOp, key, value []byte, assignRevision func() page.EntryRevision, sync bool) (page.EntryRevision, uint64, error) {
	if tdb == nil || !tdb.commandWALCached {
		return page.LegacyEntryRevision, 0, nil
	}
	if tdb.backend == nil {
		return page.LegacyEntryRevision, 0, ErrClosed
	}
	if assignRevision == nil {
		return page.LegacyEntryRevision, 0, fmt.Errorf("treedb: missing command wal revision allocator")
	}
	if !sync && testAfterPublicCommandWALPointAppend == nil && tdb.beginFastRelaxedPublicCommandWALPublication() {
		ticket := publicCommandWALFastRelaxedTicket
		leasePending := true
		defer func() {
			if leasePending {
				tdb.commandWALPublicOperationGate.RUnlock()
			}
		}()
		lsn, revision, err := tdb.backend.AppendRawKVPointCommandWALTrustedReturningRevision(op, key, value, assignRevision, db.RawKVCommandWALAppendRelaxed)
		if lsn != 0 {
			ticket = publicCommandWALFastRelaxedAppendedTicket
			tdb.recordPublicCommandWALPendingLSN(lsn)
		}
		leasePending = false
		return revision, ticket, err
	}
	var revision page.EntryRevision
	result, err := tdb.appendAndRegisterPublicCommandWAL(len(key)+len(value), nil, sync, nil, nil, nil, func(capturedDurable bool) (uint64, error) {
		lsn, rev, appendErr := tdb.backend.AppendRawKVPointCommandWALTrustedReturningRevision(op, key, value, assignRevision, publicRawKVCommandWALAppendMode(sync, capturedDurable))
		revision = rev
		return lsn, appendErr
	})
	if err == nil && testAfterPublicCommandWALPointAppend != nil {
		testAfterPublicCommandWALPointAppend(commitlog.RawKVOperation{Op: op, Key: key, Value: value, Revision: uint64(revision)})
	}
	return revision, result.ticket, err
}

func (tdb *DB) appendPublicRawKVPointCommand(op commitlog.RawKVOp, key, value []byte, assignRevision func() page.EntryRevision, sync bool, publication *publicCommandWALPublication) error {
	_, ticket, err := tdb.appendPublicRawKVPointCommandReturningRevision(op, key, value, assignRevision, sync)
	if publication != nil {
		publication.ticket = ticket
	}
	return err
}

func (tdb *DB) appendPublicRawKVCommandPayload(payload []byte, sync bool, publication *publicCommandWALPublication) error {
	if len(payload) == 0 {
		return nil
	}
	var ticket uint64
	err := tdb.appendPublicRawKVCommandPayloadPrepared(func() ([]byte, error) { return payload, nil }, sync, &ticket)
	if publication != nil {
		publication.ticket = ticket
	}
	return err
}

func (tdb *DB) appendPublicRawKVCommandPayloadMeasured(payload []byte, sync bool, publication *publicCommandWALPublication) (db.CommandWALRequestTiming, error) {
	if len(payload) == 0 {
		return db.CommandWALRequestTiming{}, nil
	}
	var ticket uint64
	timing, err := tdb.appendPublicRawKVCommandPayloadPreparedMeasured(func() ([]byte, error) { return payload, nil }, sync, &ticket)
	if publication != nil {
		publication.ticket = ticket
	}
	return timing, err
}

func (tdb *DB) appendPublicRawKVCommandPayloadPrepared(prepare func() ([]byte, error), sync bool, publicationTicket *uint64) error {
	_, err := tdb.appendPublicRawKVCommandPayloadPreparedRequest(prepare, sync, false, publicationTicket)
	return err
}

func (tdb *DB) appendPublicRawKVCommandPayloadPreparedMeasured(prepare func() ([]byte, error), sync bool, publicationTicket *uint64) (db.CommandWALRequestTiming, error) {
	return tdb.appendPublicRawKVCommandPayloadPreparedRequest(prepare, sync, true, publicationTicket)
}

// All ordinary payload callers share the same preparation and continuation;
// entry scans, point commands and COW keep their existing admission paths.
func (tdb *DB) appendPublicRawKVCommandPayloadPreparedRequest(prepare func() ([]byte, error), sync, measured bool, publicationTicket *uint64) (db.CommandWALRequestTiming, error) {
	var timing db.CommandWALRequestTiming
	if tdb == nil || !tdb.commandWALCached || prepare == nil {
		return timing, nil
	}
	if tdb.backend == nil {
		return timing, ErrClosed
	}
	timing.PostAppendPendingLSNBookkeepingObserved = measured
	preparedBytes := 0
	preparePayload := func() ([]byte, error) {
		payload, prepareErr := prepare()
		preparedBytes = len(payload)
		return payload, prepareErr
	}
	var pendingBookkeeping, groupWait *time.Duration
	var groupWaitObserved *bool
	var timingPointer *db.CommandWALRequestTiming
	if measured {
		pendingBookkeeping, groupWait = &timing.PostAppendPendingLSNBookkeeping, &timing.GroupCommitWait
		groupWaitObserved, timingPointer = &timing.GroupCommitWaitObserved, &timing
	}
	result, err := tdb.appendAndRegisterPublicCommandWALCapture(0, &preparedBytes, sync, pendingBookkeeping, groupWait, groupWaitObserved, func(capturedDurable bool) (uint64, error) {
		if !measured {
			return tdb.backend.AppendRawKVBatchPayloadCommandWALTrustedNoRIDsPreparedWithMode(preparePayload, publicRawKVCommandWALAppendMode(sync, capturedDurable))
		}
		lsn, requestTiming, appendErr := tdb.backend.AppendRawKVBatchPayloadCommandWALTrustedNoRIDsPreparedMeasuredWithMode(preparePayload, publicRawKVCommandWALAppendMode(sync, capturedDurable))
		requestTiming.PostAppendPendingLSNBookkeepingObserved = true
		timing = requestTiming
		return lsn, appendErr
	}, preparePayload, timingPointer)
	if publicationTicket != nil {
		*publicationTicket = result.ticket
	}
	timing.Sync = sync
	return timing, err
}

func (tdb *DB) appendPublicRawKVCommandEntries(entries []batch.Entry, sync bool, publication *publicCommandWALPublication) error {
	if tdb == nil || !tdb.commandWALCached || len(entries) == 0 {
		return nil
	}
	if tdb.backend == nil {
		return ErrClosed
	}
	result, err := tdb.appendAndRegisterPublicCommandWAL(len(entries)*64, nil, sync, nil, nil, nil, func(capturedDurable bool) (uint64, error) {
		return tdb.backend.AppendRawKVCommandWALOrderedEntriesWithMode(entries, publicRawKVCommandWALAppendMode(sync, capturedDurable))
	})
	if publication != nil {
		*publication = result
	}
	return err
}

func (tdb *DB) appendPublicRawKVCommandEntryScan(scanEntries func(func(batch.Entry) error) error, opHint int, sync bool, publication *publicCommandWALPublication) error {
	if tdb == nil || !tdb.commandWALCached || scanEntries == nil {
		return nil
	}
	if tdb.backend == nil {
		return ErrClosed
	}
	result, err := tdb.appendAndRegisterPublicCommandWAL(opHint*64, nil, sync, nil, nil, nil, func(capturedDurable bool) (uint64, error) {
		return tdb.backend.AppendRawKVCommandWALOrderedEntryScanWithHintAndMode(scanEntries, opHint, publicRawKVCommandWALAppendMode(sync, capturedDurable))
	})
	if publication != nil {
		*publication = result
	}
	return err
}

func (tdb *DB) appendPublicRawKVCommandEntryScanMeasured(scanEntries func(func(batch.Entry) error) error, opHint int, sync bool, publication *publicCommandWALPublication) (db.CommandWALRequestTiming, error) {
	var timing db.CommandWALRequestTiming
	if tdb == nil || !tdb.commandWALCached || scanEntries == nil {
		return timing, nil
	}
	if tdb.backend == nil {
		return timing, ErrClosed
	}
	timing.PostAppendPendingLSNBookkeepingObserved = true
	result, err := tdb.appendAndRegisterPublicCommandWAL(opHint*64, nil, sync, &timing.PostAppendPendingLSNBookkeeping, &timing.GroupCommitWait, &timing.GroupCommitWaitObserved, func(capturedDurable bool) (uint64, error) {
		var appendErr error
		var lsn uint64
		lsn, timing, appendErr = tdb.backend.AppendRawKVCommandWALOrderedEntryScanWithHintAndModeMeasured(scanEntries, opHint, publicRawKVCommandWALAppendMode(sync, capturedDurable))
		return lsn, appendErr
	})
	if publication != nil {
		*publication = result
	}
	timing.Sync = sync
	return timing, err
}

func (tdb *DB) appendPublicRawKVCommandEntryScanPrepared(prepare func() error, finalize db.RawKVCommandWALFinalize, scanEntries func(func(batch.Entry) error) error, opHint int, sync bool, publicationTicket *uint64) error {
	if tdb == nil || !tdb.commandWALCached || prepare == nil || scanEntries == nil {
		return nil
	}
	if tdb.backend == nil {
		return ErrClosed
	}
	result, err := tdb.appendAndRegisterPublicCommandWAL(opHint*64, nil, sync, nil, nil, nil, func(capturedDurable bool) (uint64, error) {
		return tdb.backend.AppendRawKVCommandWALOrderedEntryScanWithHintPreparedFinalizedAndMode(prepare, finalize, scanEntries, opHint, publicRawKVCommandWALAppendMode(sync, capturedDurable))
	})
	if publicationTicket != nil {
		*publicationTicket = result.ticket
	}
	return err
}

func (tdb *DB) appendPublicRawKVCommandEntryScanPreparedMeasured(prepare func() error, finalize db.RawKVCommandWALFinalize, scanEntries func(func(batch.Entry) error) error, opHint int, sync bool, publicationTicket *uint64) (db.CommandWALRequestTiming, error) {
	var timing db.CommandWALRequestTiming
	if tdb == nil || !tdb.commandWALCached || prepare == nil || scanEntries == nil {
		return timing, nil
	}
	if tdb.backend == nil {
		return timing, ErrClosed
	}
	timing.PostAppendPendingLSNBookkeepingObserved = true
	result, err := tdb.appendAndRegisterPublicCommandWAL(opHint*64, nil, sync, &timing.PostAppendPendingLSNBookkeeping, &timing.GroupCommitWait, &timing.GroupCommitWaitObserved, func(capturedDurable bool) (uint64, error) {
		var appendErr error
		var lsn uint64
		lsn, timing, appendErr = tdb.backend.AppendRawKVCommandWALOrderedEntryScanWithHintPreparedFinalizedAndModeMeasured(prepare, finalize, scanEntries, opHint, publicRawKVCommandWALAppendMode(sync, capturedDurable))
		return lsn, appendErr
	})
	if publicationTicket != nil {
		*publicationTicket = result.ticket
	}
	timing.Sync = sync
	return timing, err
}

func (tdb *DB) commandWALPayloadShouldBypassForValue(key, value []byte) bool {
	return tdb != nil && tdb.cached != nil && tdb.cached.CommandWALPayloadShouldBypassForValue(key, value)
}

func (tdb *DB) appendPublicRawKVDeleteRangeCommand(start, end []byte, sync bool, publication *publicCommandWALPublication) error {
	if tdb == nil || !tdb.commandWALCached || batch.IsDeleteRangeNoop(start, end) {
		return nil
	}
	return tdb.appendPublicRawKVCommandEntries([]batch.Entry{{
		Type:  batch.OpDeleteRange,
		Key:   start,
		Value: end,
	}}, sync, publication)
}

func (tdb *DB) recordPublicCommandWALPendingLSN(lsn uint64) {
	if tdb == nil || lsn == 0 {
		return
	}
	tdb.commandWALPendingMu.Lock()
	defer tdb.commandWALPendingMu.Unlock()
	tdb.commandWALLiveFrames.Add(1)
	first := tdb.commandWALFirst.Load()
	if first == 0 || lsn < first {
		tdb.commandWALFirst.Store(lsn)
	}
	if last := tdb.commandWALLast.Load(); lsn > last {
		tdb.commandWALLast.Store(lsn)
	}
}

func (tdb *DB) publicCommandWALLiveStatsInto(stats map[string]string) {
	if tdb == nil || stats == nil || !tdb.commandWALCached {
		return
	}
	frames := tdb.commandWALLiveFrames.Load()
	maxLSN := tdb.commandWALLast.Load()
	acceptedMaxLSN := maxLSN
	if current, err := strconv.ParseUint(stats["treedb.command_wal.live_accepted_max_lsn"], 10, 64); err == nil && current > acceptedMaxLSN {
		acceptedMaxLSN = current
	}
	stats["treedb.command_wal.live_frames"] = fmt.Sprintf("%d", frames)
	stats["treedb.command_wal.live_max_lsn"] = fmt.Sprintf("%d", maxLSN)
	publicCommandWALMaxStat(stats, "treedb.command_wal.live_accepted_frames", frames)
	publicCommandWALMaxStat(stats, "treedb.command_wal.live_accepted_max_lsn", maxLSN)
	publicCommandWALMaxStat(stats, "treedb.command_wal.frames", frames)
	publicCommandWALMaxStat(stats, "treedb.command_wal.max_lsn", acceptedMaxLSN)
}

func (tdb *DB) publicCommandWALBatchStatsInto(stats map[string]string) {
	if tdb == nil || stats == nil || !tdb.commandWALCached {
		return
	}
	stats["treedb.command_wal.public_batch.set.calls_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchSetCalls.Load())
	stats["treedb.command_wal.public_batch.set.bytes_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchSetBytes.Load())
	stats["treedb.command_wal.public_batch.set_view.calls_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchSetViewCalls.Load())
	stats["treedb.command_wal.public_batch.set_view.bytes_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchSetViewBytes.Load())
	stats["treedb.command_wal.public_batch.delete.calls_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchDeleteCalls.Load())
	stats["treedb.command_wal.public_batch.delete.bytes_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchDeleteBytes.Load())
	stats["treedb.command_wal.public_batch.delete_view.calls_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchDeleteViewCalls.Load())
	stats["treedb.command_wal.public_batch.delete_view.bytes_total"] = fmt.Sprintf("%d", tdb.commandWALPublicBatchDeleteViewBytes.Load())
}

func publicCommandWALMaxStat(stats map[string]string, key string, value uint64) {
	if value == 0 {
		return
	}
	current, err := strconv.ParseUint(stats[key], 10, 64)
	if err == nil && current >= value {
		return
	}
	stats[key] = fmt.Sprintf("%d", value)
}

func (tdb *DB) publicCommandWALPendingRange() (first, last uint64) {
	if tdb == nil {
		return 0, 0
	}
	tdb.commandWALPendingMu.Lock()
	defer tdb.commandWALPendingMu.Unlock()
	return tdb.commandWALFirst.Load(), tdb.commandWALLast.Load()
}

func (tdb *DB) clearPublicCommandWALPendingThrough(lsn uint64) {
	if tdb == nil || lsn == 0 {
		return
	}
	tdb.commandWALPendingMu.Lock()
	defer tdb.commandWALPendingMu.Unlock()
	first := tdb.commandWALFirst.Load()
	last := tdb.commandWALLast.Load()
	if first == 0 || last == 0 {
		return
	}
	if last <= lsn {
		tdb.commandWALFirst.Store(0)
		tdb.commandWALLast.Store(0)
		return
	}
	if first <= lsn {
		tdb.commandWALFirst.Store(lsn + 1)
	}
}

func (tdb *DB) clearPublishedPublicCommandWALPending() {
	if tdb == nil || !tdb.commandWALCached || tdb.backend == nil {
		return
	}
	state, ok := tdb.backend.StateToken()
	if !ok {
		return
	}
	tdb.clearPublicCommandWALPendingThrough(state.AppliedCommandLSN)
}

func (tdb *DB) snapshotPublicCommandWALCheckpointCutover() {
	if tdb == nil || !tdb.commandWALCached {
		return
	}
	// Drain relaxed publication leases before fixing the cached/checkpoint
	// frontier. Release the gate after the cutover so post-frontier writes can
	// enter the fresh generation while the old one drains.
	tdb.commandWALPublicOperationGate.Lock()
	defer tdb.commandWALPublicOperationGate.Unlock()
	tdb.commandWALPendingMu.Lock()
	defer tdb.commandWALPendingMu.Unlock()
	last := tdb.commandWALLast.Load()
	tdb.commandWALCheckpointCutoverLast.Store(last)
	tdb.commandWALCheckpointCutoverErr = nil
	// A COW cache rotates at its complete raw+semantic cut. These counters
	// remain public raw notification bookkeeping, never COW coverage authority.
	if last == 0 || (tdb.cached != nil && tdb.cached.COWMode()) {
		return
	}
	if tdb.backend == nil {
		tdb.commandWALCheckpointCutoverErr = ErrClosed
		return
	}
	if tdb.backend.CommandWALActiveBytes() > 0 {
		tdb.commandWALCheckpointCutoverErr = tdb.backend.RotateCommandWALActiveSegment(true)
	}
}

func (tdb *DB) preparePublicCommandWALPendingPublish(sync bool) (uint64, []db.CommandWALLSNRange, error) {
	if tdb == nil || !tdb.commandWALCached {
		return 0, nil, nil
	}
	if tdb.backend == nil {
		return 0, nil, ErrClosed
	}
	first, last := tdb.publicCommandWALPendingRange()
	tdb.commandWALPendingMu.Lock()
	cutoverErr := tdb.commandWALCheckpointCutoverErr
	tdb.commandWALPendingMu.Unlock()
	if cutoverErr != nil {
		return 0, nil, cutoverErr
	}
	if first == 0 || last == 0 {
		return 0, nil, nil
	}
	cutoverLast := tdb.commandWALCheckpointCutoverLast.Load()
	if cutoverLast == 0 || first > cutoverLast {
		return 0, nil, nil
	}
	if last > cutoverLast {
		last = cutoverLast
	}
	state, ok := tdb.backend.StateToken()
	if !ok {
		return 0, nil, ErrClosed
	}
	current := state.AppliedCommandLSN
	if last <= current {
		tdb.clearPublicCommandWALPendingThrough(current)
		return 0, nil, nil
	}
	if first > current+1 {
		return 0, nil, fmt.Errorf("%w: pending public command WAL starts at %d after applied %d", db.ErrCommandWALAppliedLSNNonContig, first, current)
	}
	if sync {
		if err := tdb.backend.FlushCommandWAL(true); err != nil {
			return 0, nil, err
		}
	} else if err := tdb.backend.CheckCommandWALPublishReady(); err != nil {
		return 0, nil, err
	}
	return last, []db.CommandWALLSNRange{{First: current + 1, Last: last}}, nil
}

func (tdb *DB) publicCommandWALAutoCheckpointBytes() int64 {
	if tdb == nil || !tdb.commandWALCached || tdb.backend == nil {
		return 0
	}
	return tdb.backend.CommandWALBytes()
}

func (tdb *DB) cleanupPublicCommandWALCheckpoint(sync bool) error {
	if tdb == nil || !tdb.commandWALCached || tdb.backend == nil {
		return nil
	}
	// Root coverage has already completed; retire public raw notices through
	// that actual applied state even when this was a native-only checkpoint.
	tdb.clearPublishedPublicCommandWALPending()
	return tdb.backend.CleanupCommandWALCoveredSegmentsAtCheckpoint(sync)
}

func (tdb *DB) refreshPublicCommandWALCheckpointFallback() error {
	if tdb == nil || !tdb.commandWALCached || tdb.backend == nil {
		return nil
	}
	if tdb.cached != nil && tdb.cached.COWMode() {
		// The cache admission/flush fence excludes its canonical owner. Do not
		// hold the public operation gate while waiting for admitted writers.
		return tdb.cached.RefreshCOWCommandWALCheckpointFallback()
	}
	tdb.commandWALPublicOperationGate.Lock()
	defer tdb.commandWALPublicOperationGate.Unlock()
	first, last := tdb.publicCommandWALPendingRange()
	if first != 0 || last != 0 {
		return nil
	}
	return tdb.backend.RefreshCommandWALCheckpointFallback()
}

func (tdb *DB) syncPublicCommandWAL() error {
	return tdb.forcePublicCommandWALGroupCommit()
}

// SyncNativeCommandWALPrefix completes the original public owner's journal
// boundary. Hold its lifetime through the physical group result and release the
// publication gates through the group's existing capture protocol.
func (tdb *DB) SyncNativeCommandWALPrefix() (selected bool, err error) {
	if err := tdb.beginPublicOperation(); err != nil {
		return false, err
	}
	defer tdb.lifecycleMu.RUnlock()
	if tdb.cached == nil || !tdb.cached.COWMode() || tdb.backend == nil {
		return false, db.ErrNativeSemanticUnsupported
	}
	eligible, err := tdb.backend.NativeCommandWALPrefixEligible(tdb.txnOwner)
	if err != nil || !eligible {
		return false, err
	}
	return true, tdb.syncPublicCommandWAL()
}

// Refused constructors return an immutable carrier rather than allocating an
// uncharged public wrapper. Every mutable entry point checks batchError first.
var cowDeniedPublicBatch = commandWALPublicBatch{cowState: &commandWALPublicCOWState{batchError: memtable.ErrCOWCapacity}}
var cowClosedPublicBatch = commandWALPublicBatch{cowState: &commandWALPublicCOWState{batchError: ErrClosed}}

type commandWALPublicCOWState struct {
	registration     publicCommandWALRegistration
	commandSync      bool
	collectionSealed bool
	lease            *memtable.COWExternalLease
	batchError       error
	cow              bool
}

// The COW wrapper and state share one admitted allocation. Its interior
// pointers retain the whole owner through the wrapper's existing Close boundary.
type commandWALPublicCOWOwner struct {
	batch commandWALPublicBatch
	state commandWALPublicCOWState
}

// Only ordinary command-WAL batches build a second payload. Keep its large
// inline revision-offset storage outside the admitted COW wrapper, whose inner
// batch already owns the canonical operands scanned during append.
type commandWALPublicOrdinaryState struct {
	payload commitlog.RawKVBatchPayloadBuilder
}

// Ordinary batches retain their wrapper and payload in one allocation, just as
// before the payload was separated. Interior pointers retain the whole owner.
type commandWALPublicOrdinaryOwner struct {
	batch commandWALPublicBatch
	state commandWALPublicOrdinaryState
}

func (b *commandWALPublicBatch) isCOW() bool { return b.cowState != nil && b.cowState.cow }

type commandWALPublicBatch struct {
	*commandWALPublicOrdinaryState
	cowState                 *commandWALPublicCOWState
	db                       *DB
	inner                    Batch
	innerSetViewValidated    commandWALPublicInnerSetViewValidated
	innerSetViewer           commandWALPublicInnerSetViewer
	innerDeleteViewValidated commandWALPublicInnerDeleteViewValidated
	innerDeleteViewer        commandWALPublicInnerDeleteViewer
	payloadOpHint            int
	payloadByteHint          int
	payloadSoftCapBytes      int
	payloadLeasedBufferMask  commitlog.RawKVBatchPayloadBufferMask
	payloadLeaseAttachedMask commitlog.RawKVBatchPayloadBufferMask
	knownZeroValueRef        []byte
	knownZeroValueLen        uint64
	opCount                  int
	setCalls                 int
	setBytes                 int
	setViewCalls             int
	setViewBytes             int
	deleteCalls              int
	deleteBytes              int
	deleteViewCalls          int
	deleteViewBytes          int
	payloadBypass            bool
	payloadLeasedToMemtable  bool
	knownZeroValueValid      bool
	hasDeleteRange           bool
	dirty                    bool
	// retainPayloadAfterWrite is set by adapter-only replay-view helpers. It
	// keeps payload-owned key/value views valid after a successful Write until
	// Reset/Close or the next mutation. Ordinary public Batch callers do not use
	// those helpers and keep the previous reset-after-write behavior.
	retainPayloadAfterWrite bool
	closed                  bool
}

// Seed command payload capacity for moderately sized values. The op hint is
// bounded, so this avoids repeated grow/copy churn without unbounded retention.
const commandWALPublicBatchEstimatedKeyValueBytes = 192

// Keep the public command-WAL batch payload builder below the Celestia-observed
// large-batch peak while preserving the compact fast path for ordinary batches.
const commandWALPublicBatchPayloadSoftCapBytes = 128 << 20

// Pool ordinary payload buffers up to 4 MiB (matching command_buffer.retain_limit_bytes)
// so standard 8k x 256B batches (~2.5 MiB) reuse pooled buffers across NewBatch/Close.
// Reusing the public batch wrapper itself is unsafe because callers may still hold a
// closed batch value.
const commandWALPublicBatchPayloadPoolRetainMaxBytes = 4 << 20

const commandWALRawKVBatchHeaderSize = 2 + 4

type commandWALPublicRevisionEntries interface {
	PointRevisionStats() (page.EntryRevision, bool)
	OrderedEntries() []batch.Entry
}

type commandWALPublicRevisionAssigner interface {
	AssignExternalCommandWALPointRevisions() page.EntryRevision
}

type commandWALPublicEntryScanSelector interface {
	ExternalCommandWALRequiresEntryScan() bool
}

type commandWALPublicInnerSetViewValidated interface {
	SetViewValidated(key, value []byte) error
}

type commandWALPublicInnerSetViewer interface {
	SetView(key, value []byte) error
}

type commandWALPublicInnerDeleteViewValidated interface {
	DeleteViewValidated(key []byte) error
}

type commandWALPublicInnerDeleteViewer interface {
	DeleteView(key []byte) error
}

type commandWALPublicInnerStableViewValueLease interface {
	AttachStableViewValueLease(chunks [][]byte)
	StableViewValueLeaseConsumed() bool
}

func newCommandWALPublicBatch(tdb *DB, inner Batch, opHint int) *commandWALPublicBatch {
	return newCommandWALPublicBatchWithCustody(tdb, inner, opHint, true)
}
func newCommandWALPublicBatchWithCustody(tdb *DB, inner Batch, opHint int, owned bool) *commandWALPublicBatch {
	if tdb != nil && tdb.cached != nil && tdb.cached.COWMode() {
		lease, err := tdb.cached.AcquireCOWAllocation(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(commandWALPublicCOWOwner{}))) + memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0)))))
		if err != nil {
			if inner != nil {
				if owned {
					_ = inner.Close()
				}
			}
			if errors.Is(err, memtable.ErrCOWCapacity) {
				return &cowDeniedPublicBatch
			}
			return &cowClosedPublicBatch
		}
		// Canonical preparation scans the inner immutable staged entries. A
		// second payload builder would duplicate their bytes and retention.
		owner := &commandWALPublicCOWOwner{batch: commandWALPublicBatch{db: tdb, inner: inner, payloadBypass: true}, state: commandWALPublicCOWState{cow: true, lease: lease}}
		b := &owner.batch
		b.cowState = &owner.state
		if authorizer, ok := inner.(interface {
			AuthorizeCOWAppend(*transactionowner.Owner) error
		}); ok {
			if err := authorizer.AuthorizeCOWAppend(tdb.txnOwner); err != nil {
				b.cowState.batchError = err
			}
		}
		b.disableInnerStreamingBypass()
		b.rebindInnerViewers()
		return b
	}
	var payload commitlog.RawKVBatchPayloadBuilder
	if tdb != nil {
		if pooled := tdb.commandWALPublicPayloadPool.Get(); pooled != nil {
			if p, ok := pooled.(commitlog.RawKVBatchPayloadBuilder); ok {
				payload = p
			}
		}
	}
	owner := &commandWALPublicOrdinaryOwner{
		batch: commandWALPublicBatch{db: tdb, inner: inner},
		state: commandWALPublicOrdinaryState{payload: payload},
	}
	b := &owner.batch
	b.commandWALPublicOrdinaryState = &owner.state
	b.disableInnerStreamingBypass()
	b.rebindInnerViewers()
	opHint = db.NormalizePublicBatchReserveHint(opHint)
	byteHint := 0
	if opHint > 0 && opHint <= int(^uint(0)>>1)/commandWALPublicBatchEstimatedKeyValueBytes {
		byteHint = opHint * commandWALPublicBatchEstimatedKeyValueBytes
	}
	b.payloadOpHint = opHint
	b.payloadByteHint = byteHint
	b.payloadSoftCapBytes = commandWALPublicBatchPayloadSoftCapBytes
	b.resetPayloadWithHint()
	return b
}

func (b *commandWALPublicBatch) resetPayloadWithHint() {
	if b == nil {
		return
	}
	if b.isCOW() {
		b.payloadBypass = true
		b.hasDeleteRange = false
		return
	}
	b.ensureOrdinaryPayload()
	_ = b.payload.ResetWithHint(b.payloadOpHint, b.payloadByteHint)
	if b.payloadShouldCarryEntryRevisions() {
		_ = b.payload.EnableEntryRevisions()
	}
	b.payloadBypass = false
	b.hasDeleteRange = false
	b.knownZeroValueRef = nil
	b.knownZeroValueLen = 0
	b.knownZeroValueValid = false
}

func (b *commandWALPublicBatch) resetPayloadForReuse() {
	if b == nil {
		return
	}
	if b.payloadLeasedToMemtable {
		if b.commandWALPublicOrdinaryState != nil {
			b.payload.DetachRetainedValueByteBuffers(b.payloadLeasedBufferMask)
		}
		b.payloadLeasedToMemtable = false
		b.payloadLeasedBufferMask = 0
	}
	b.payloadLeaseAttachedMask = 0
	b.resetPayloadWithHint()
}

func (b *commandWALPublicBatch) payloadShouldCarryEntryRevisions() bool {
	if b == nil || b.db == nil || b.inner == nil {
		return false
	}
	_, ok := b.inner.(commandWALPublicRevisionEntries)
	return ok
}

// Constructors provide the coallocated ordinary state. Preserve method use by
// hand-built ordinary wrappers as well, without creating a payload for COW.
func (b *commandWALPublicBatch) ensureOrdinaryPayload() {
	if b.commandWALPublicOrdinaryState == nil && !b.isCOW() {
		b.commandWALPublicOrdinaryState = &commandWALPublicOrdinaryState{}
	}
}

func (b *commandWALPublicBatch) preparePayloadForAppend() {
	if b == nil {
		return
	}
	b.ensureOrdinaryPayload()
	if !b.retainPayloadAfterWrite || b.dirty {
		return
	}
	// A previous adapter replay-view Write kept payload bytes alive for external
	// Replay/rebuild semantics. If the inner batch is reused directly without an
	// explicit Reset, drop those retained bytes before appending a fresh command
	// payload. The geth adapter detaches borrowed replay views before taking this
	// path after Write.
	b.resetPayloadForReuse()
	b.opCount = 0
	b.hasDeleteRange = false
	b.retainPayloadAfterWrite = false
}

func (b *commandWALPublicBatch) attachStableViewValueLease() bool {
	if b == nil || b.inner == nil || b.payloadBypass || b.commandWALPublicOrdinaryState == nil || b.payload.Count() == 0 || b.payload.Count() != b.opCount {
		return false
	}
	leaser, ok := b.inner.(commandWALPublicInnerStableViewValueLease)
	if !ok {
		return false
	}
	if b.setCalls+b.setViewCalls == 0 {
		return false
	}
	chunks, mask := b.payload.RetainedValueByteBuffers()
	if len(chunks) == 0 {
		return false
	}
	leaser.AttachStableViewValueLease(chunks)
	b.payloadLeaseAttachedMask = mask
	return true
}

func (b *commandWALPublicBatch) noteStableViewValueLeaseConsumed() {
	if b == nil || b.inner == nil {
		return
	}
	leaser, ok := b.inner.(commandWALPublicInnerStableViewValueLease)
	if ok && leaser.StableViewValueLeaseConsumed() && b.payloadLeaseAttachedMask != 0 {
		b.payloadLeasedToMemtable = true
		b.payloadLeasedBufferMask |= b.payloadLeaseAttachedMask
	}
}

func (b *commandWALPublicBatch) rebindInnerViewers() {
	if b == nil {
		return
	}
	b.innerSetViewValidated = nil
	b.innerSetViewer = nil
	b.innerDeleteViewValidated = nil
	b.innerDeleteViewer = nil
	if b.inner == nil {
		return
	}
	if setter, ok := b.inner.(commandWALPublicInnerSetViewValidated); ok {
		b.innerSetViewValidated = setter
	} else if setter, ok := b.inner.(commandWALPublicInnerSetViewer); ok {
		b.innerSetViewer = setter
	}
	if deleter, ok := b.inner.(commandWALPublicInnerDeleteViewValidated); ok {
		b.innerDeleteViewValidated = deleter
	} else if deleter, ok := b.inner.(commandWALPublicInnerDeleteViewer); ok {
		b.innerDeleteViewer = deleter
	}
}

func (b *commandWALPublicBatch) disableInnerStreamingBypass() {
	if b == nil || b.inner == nil {
		return
	}
	if disabler, ok := b.inner.(interface{ DisableStreamingBypass() }); ok {
		disabler.DisableStreamingBypass()
	}
}

func (b *commandWALPublicBatch) Set(key, value []byte) error {
	_, _, err := b.setView(key, value, false, false)
	return err
}

func (b *commandWALPublicBatch) SetView(key, value []byte) error {
	_, _, err := b.setView(key, value, false, true)
	return err
}

// SetViewWithReplayBytes records a Put and returns payload-owned immutable
// key/value views for higher-level adapters that must preserve replay order
// without making their own hot-path byte clone. The returned views remain valid
// until this batch is Reset or Closed, or until a subsequent mutation after
// Write reuses the payload. If the adapter needs to rebuild/reuse the batch
// after Write, it must copy the views before causing Reset or append reuse on
// the inner batch.
//
// This method is intentionally not part of the public Batch interface.
func (b *commandWALPublicBatch) SetViewWithReplayBytes(key, value []byte) (keyView, valueView []byte, err error) {
	return b.setView(key, value, true, true)
}

func (b *commandWALPublicBatch) setView(key, value []byte, retainReplayViews, useInnerView bool) (keyView, valueView []byte, err error) {
	return b.setViewWithMVCCInput(key, value, retainReplayViews, useInnerView, mvccadmission.Input{})
}
func (b *commandWALPublicBatch) SetWithMVCCInput(key, value []byte, input mvccadmission.Input) error {
	_, _, err := b.setViewWithMVCCInput(key, value, false, false, input)
	return err
}

// StageLogicalMVCC preserves this wrapper's ingress and payload-bypass state
// while the existing native batch owns the canonical encoded operands.
func (b *commandWALPublicBatch) StageLogicalMVCC(mutations []mvccadmission.LogicalMutation, input mvccadmission.LogicalInput) (int, error) {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return 0, b.cowState.batchError
	}
	if b == nil || b.inner == nil {
		return 0, ErrClosed
	}
	if !b.isCOW() {
		return 0, caching.ErrCOWUnsupported
	}
	b.preparePayloadForAppend()
	producer, ok := b.inner.(interface {
		StageLogicalMVCC([]mvccadmission.LogicalMutation, mvccadmission.LogicalInput) (int, error)
	})
	if !ok {
		return 0, caching.ErrCOWUnsupported
	}
	bytes, err := producer.StageLogicalMVCC(mutations, input)
	if err != nil || len(mutations) == 0 {
		return bytes, err
	}
	b.payloadBypass = true
	b.opCount += len(mutations)
	b.setCalls += len(mutations)
	b.setBytes += bytes
	b.dirty = true
	return bytes, nil
}

func (b *commandWALPublicBatch) setViewWithMVCCInput(key, value []byte, retainReplayViews, useInnerView bool, input mvccadmission.Input) (keyView, valueView []byte, err error) {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return nil, nil, b.cowState.batchError
	}
	if b == nil || b.inner == nil {
		return nil, nil, ErrClosed
	}
	if b.isCOW() && retainReplayViews {
		return nil, nil, caching.ErrCOWUnsupported
	}
	b.preparePayloadForAppend()
	key = normalizeRawKVPointKey(key)
	value = normalizeRawKVValue(value)
	if !retainReplayViews && useInnerView {
		err = b.innerSetViewWithMVCCInput(key, value, input)
		if err != nil {
			return nil, nil, err
		}
		b.payloadBypass = true
		b.opCount++
		b.recordPointIngress(commitlog.RawKVOpSet, len(key)+len(value), true)
		b.dirty = true
		return nil, nil, nil
	}
	if b.isCOW() || b.shouldBypassPayloadAppendSet(key, value, retainReplayViews) {
		if useInnerView {
			err = b.innerSetViewWithMVCCInput(key, value, input)
		} else {
			if input.Present() {
				if qualified, ok := b.inner.(interface {
					SetWithMVCCInput([]byte, []byte, mvccadmission.Input) error
				}); ok {
					err = qualified.SetWithMVCCInput(key, value, input)
				} else {
					err = b.inner.Set(key, value)
				}
			} else {
				err = b.inner.Set(key, value)
			}
		}
		if err != nil {
			return nil, nil, err
		}
		b.payloadBypass = true
		b.opCount++
		b.recordPointIngress(commitlog.RawKVOpSet, len(key)+len(value), useInnerView)
		b.dirty = true
		return nil, nil, nil
	}
	if !b.payload.EntryRevisionsEnabled() && commandWALPublicAllZeroBytes(value) {
		if !useInnerView {
			// AppendSet compact-zero tracking keys off the first zero value
			// backing array. Plain Set callers may reuse and mutate their input
			// buffer, so pin compact-zero identity to an immutable batch-owned copy.
			value = append([]byte(nil), value...)
		} else if retainReplayViews {
			// Adapter replay-byte callers may also reuse and mutate their value
			// buffer between Put calls, so keep that compact-zero identity
			// immutable.
			value = append([]byte(nil), value...)
		}
	}
	oldLen, oldCount := b.payload.Len(), b.payload.Count()
	if b.payload.EntryRevisionsEnabled() && len(value) > 0 && value[0] == 0 && b.knownZeroValue(value) {
		keyView, valueView, err = b.payload.AppendSetKnownZeroValue(key, value)
	} else {
		keyView, valueView, err = b.payload.AppendSet(key, value)
	}
	if err != nil {
		return nil, nil, err
	}
	if err := b.innerSetViewWithMVCCInput(keyView, valueView, input); err != nil {
		b.payload.Truncate(oldLen, oldCount)
		return nil, nil, err
	}
	b.opCount++
	b.recordPointIngress(commitlog.RawKVOpSet, len(key)+len(value), useInnerView)
	b.dirty = true
	if retainReplayViews {
		b.retainPayloadAfterWrite = true
	}
	return keyView, valueView, nil
}

func (b *commandWALPublicBatch) Delete(key []byte) error {
	_, err := b.deleteView(key, false, false)
	return err
}

func (b *commandWALPublicBatch) DeleteView(key []byte) error {
	_, err := b.deleteView(key, false, true)
	return err
}

// DeleteViewWithReplayBytes records a Delete and returns a payload-owned key
// view for adapter replay logs. See SetViewWithReplayBytes for lifetime rules.
//
// This method is intentionally not part of the public Batch interface.
func (b *commandWALPublicBatch) DeleteViewWithReplayBytes(key []byte) (keyView []byte, err error) {
	return b.deleteView(key, true, true)
}

func (b *commandWALPublicBatch) deleteView(key []byte, retainReplayViews, useInnerView bool) (keyView []byte, err error) {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return nil, b.cowState.batchError
	}
	if b == nil || b.inner == nil {
		return nil, ErrClosed
	}
	if b.isCOW() && retainReplayViews {
		return nil, caching.ErrCOWUnsupported
	}
	b.preparePayloadForAppend()
	key = normalizeRawKVPointKey(key)
	if !retainReplayViews && useInnerView {
		err = b.innerDeleteView(key)
		if err != nil {
			return nil, err
		}
		b.payloadBypass = true
		b.opCount++
		b.recordPointIngress(commitlog.RawKVOpDelete, len(key), true)
		b.dirty = true
		return nil, nil
	}
	if b.isCOW() || b.shouldBypassPayloadAppendDelete(key, retainReplayViews) {
		if useInnerView {
			err = b.innerDeleteView(key)
		} else {
			err = b.inner.Delete(key)
		}
		if err != nil {
			return nil, err
		}
		b.payloadBypass = true
		b.opCount++
		b.recordPointIngress(commitlog.RawKVOpDelete, len(key), useInnerView)
		b.dirty = true
		return nil, nil
	}
	oldLen, oldCount := b.payload.Len(), b.payload.Count()
	keyView, err = b.payload.AppendDelete(key)
	if err != nil {
		return nil, err
	}
	if err := b.innerDeleteView(keyView); err != nil {
		b.payload.Truncate(oldLen, oldCount)
		return nil, err
	}
	b.opCount++
	b.recordPointIngress(commitlog.RawKVOpDelete, len(key), useInnerView)
	b.dirty = true
	if retainReplayViews {
		b.retainPayloadAfterWrite = true
	}
	return keyView, nil
}

func (b *commandWALPublicBatch) DeleteRange(start, end []byte) error {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return b.cowState.batchError
	}
	if b == nil || b.inner == nil {
		return ErrClosed
	}
	if batch.IsDeleteRangeNoop(start, end) {
		return nil
	}
	b.preparePayloadForAppend()
	if err := b.inner.DeleteRange(start, end); err != nil {
		return err
	}
	b.payloadBypass = true
	b.opCount++
	b.hasDeleteRange = true
	b.dirty = true
	return nil
}

func (b *commandWALPublicBatch) recordPointIngress(op commitlog.RawKVOp, bytes int, view bool) {
	if b == nil {
		return
	}
	switch op {
	case commitlog.RawKVOpSet:
		if view {
			b.setViewCalls++
			b.setViewBytes += bytes
			return
		}
		b.setCalls++
		b.setBytes += bytes
	case commitlog.RawKVOpDelete:
		if view {
			b.deleteViewCalls++
			b.deleteViewBytes += bytes
			return
		}
		b.deleteCalls++
		b.deleteBytes += bytes
	}
}

func (b *commandWALPublicBatch) publishPointIngressStats() {
	if b == nil || b.db == nil {
		return
	}
	if b.setCalls != 0 {
		b.db.commandWALPublicBatchSetCalls.Add(uint64(b.setCalls))
	}
	if b.setBytes != 0 {
		b.db.commandWALPublicBatchSetBytes.Add(uint64(b.setBytes))
	}
	if b.setViewCalls != 0 {
		b.db.commandWALPublicBatchSetViewCalls.Add(uint64(b.setViewCalls))
	}
	if b.setViewBytes != 0 {
		b.db.commandWALPublicBatchSetViewBytes.Add(uint64(b.setViewBytes))
	}
	if b.deleteCalls != 0 {
		b.db.commandWALPublicBatchDeleteCalls.Add(uint64(b.deleteCalls))
	}
	if b.deleteBytes != 0 {
		b.db.commandWALPublicBatchDeleteBytes.Add(uint64(b.deleteBytes))
	}
	if b.deleteViewCalls != 0 {
		b.db.commandWALPublicBatchDeleteViewCalls.Add(uint64(b.deleteViewCalls))
	}
	if b.deleteViewBytes != 0 {
		b.db.commandWALPublicBatchDeleteViewBytes.Add(uint64(b.deleteViewBytes))
	}
}

func (b *commandWALPublicBatch) resetPointIngressStats() {
	if b == nil {
		return
	}
	b.setCalls = 0
	b.setBytes = 0
	b.setViewCalls = 0
	b.setViewBytes = 0
	b.deleteCalls = 0
	b.deleteBytes = 0
	b.deleteViewCalls = 0
	b.deleteViewBytes = 0
}

func (b *commandWALPublicBatch) innerSetView(key, value []byte) error {
	if b.innerSetViewValidated != nil {
		return b.innerSetViewValidated.SetViewValidated(key, value)
	}
	if b.innerSetViewer != nil {
		return b.innerSetViewer.SetView(key, value)
	}
	return b.inner.Set(key, value)
}

func (b *commandWALPublicBatch) innerDeleteView(key []byte) error {
	if b.innerDeleteViewValidated != nil {
		return b.innerDeleteViewValidated.DeleteViewValidated(key)
	}
	if b.innerDeleteViewer != nil {
		return b.innerDeleteViewer.DeleteView(key)
	}
	return b.inner.Delete(key)
}

func (b *commandWALPublicBatch) shouldBypassPayloadAppendSet(key, value []byte, retainReplayViews bool) bool {
	if !retainReplayViews && b != nil && b.db != nil && b.db.commandWALPayloadShouldBypassForValue(key, value) {
		return true
	}
	retainedCap, err := b.payload.RetainedCapAfterAppendSet(key, value)
	return b.shouldBypassPayloadAppendRetainedCap(retainedCap, err, retainReplayViews)
}

func (b *commandWALPublicBatch) shouldBypassPayloadAppendDelete(key []byte, retainReplayViews bool) bool {
	retainedCap, err := b.payload.RetainedCapAfterAppendDelete(key)
	return b.shouldBypassPayloadAppendRetainedCap(retainedCap, err, retainReplayViews)
}

func (b *commandWALPublicBatch) shouldBypassPayloadAppendDeleteRange(start, end []byte) bool {
	retainedCap, err := b.payload.RetainedCapAfterAppendDeleteRange(start, end)
	return b.shouldBypassPayloadAppendRetainedCap(retainedCap, err, false)
}

func (b *commandWALPublicBatch) shouldBypassPayloadAppendRetainedCap(retainedCap int, predictionErr error, retainReplayViews bool) bool {
	if b == nil || retainReplayViews || b.payloadSoftCapBytes <= 0 {
		return false
	}
	if b.payloadBypass {
		return true
	}
	if predictionErr != nil {
		return true
	}
	return retainedCap > b.payloadSoftCapBytes
}

func (b *commandWALPublicBatch) Write() error {
	commandSync := b != nil && b.db != nil && b.db.commandWALOrdinaryWriteRequiresSync()
	return b.write(false, commandSync)
}

func (b *commandWALPublicBatch) WriteSync() error {
	return b.write(true, true)
}

func (b *commandWALPublicBatch) write(explicitSync, commandSync bool) (err error) {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return b.cowState.batchError
	}
	if b == nil || b.inner == nil {
		return ErrClosed
	}
	start := time.Now()
	if b.db != nil {
		defer func() {
			b.db.observePublicBatchWrite(explicitSync, start, err)
		}()
	}
	phaseEnabled := explicitSync && b.db != nil && b.db.publicBatchWriteSyncPhaseEnabled
	var phaseSample publicBatchWriteSyncPhaseSample
	if phaseEnabled {
		defer func() {
			b.db.publicBatchWriteSyncPhase.observe(start, err, phaseSample)
		}()
	}
	if b.db != nil {
		if err := b.db.beginPublicOperation(); err != nil {
			return err
		}
		defer b.db.lifecycleMu.RUnlock()
	}
	if b.isCOW() {
		return b.writeCOW(explicitSync, commandSync)
	}
	if b.dirty {
		leaseAttached := false
		var writeErr error
		var publication publicCommandWALPublication
		if phaseEnabled {
			writer, ok := b.inner.(interface {
				WriteAfterCommandWALAppendWithPreparedRevisionMeasured(sync bool, appendCommand func() error) (caching.CommandWALBatchWriteTiming, error)
			})
			if !ok {
				return fmt.Errorf("treedb: command wal batch requires measured cached command append hook")
			}
			leaseAttached = b.attachStableViewValueLease()
			savedScratch := b.beginGroupPublicationTicketHandoff()
			var commandTiming db.CommandWALRequestTiming
			cachedTiming, measuredErr := writer.WriteAfterCommandWALAppendWithPreparedRevisionMeasured(commandSync, func() error {
				var appendErr error
				commandTiming, appendErr = b.appendCommandWALMeasured(commandSync)
				return appendErr
			})
			publication = b.finishGroupPublicationTicketHandoff(savedScratch)
			phaseSample.checkpointGate = cachedTiming.CheckpointGate
			phaseSample.preflightMaterialization = cachedTiming.PreflightMaterialization
			phaseSample.commandCallback = cachedTiming.CommandCallback
			phaseSample.memtablePublicationReset = cachedTiming.MemtablePublicationReset
			phaseSample.commandPublicPayloadEntryScanPreparation = commandTiming.PublicPayloadEntryScanPreparation
			phaseSample.commandPublicPreparationObserved = commandTiming.PublicPreparationObserved
			phaseSample.commandPublishLockBarrierWait = commandTiming.PublishLockBarrierWait
			phaseSample.commandPublishLockBarrierWaitObserved = commandTiming.PublishLockBarrierWaitObserved
			phaseSample.commandBackendIntentPlanningSerialization = commandTiming.BackendIntentPlanningSerialization
			phaseSample.commandBackendIntentPlanningObserved = commandTiming.BackendIntentPlanningSerializationObserved
			phaseSample.commandExternalRefOrdering = commandTiming.ExternalRefOrdering
			phaseSample.commandExternalRefOrderingObserved = commandTiming.ExternalRefOrderingObserved
			phaseSample.commandAppend = commandTiming.Append
			phaseSample.commandAppendObserved = commandTiming.AppendObserved
			if commandTiming.FlushSync {
				phaseSample.commandSync = commandTiming.Flush
				phaseSample.commandSyncObserved = commandTiming.FlushObserved
			} else {
				phaseSample.commandFlush = commandTiming.Flush
				phaseSample.commandFlushObserved = commandTiming.FlushObserved
			}
			phaseSample.commandGroupCommitWait = commandTiming.GroupCommitWait
			phaseSample.commandGroupCommitWaitObserved = commandTiming.GroupCommitWaitObserved
			phaseSample.commandPostAppendPendingLSNBookkeeping = commandTiming.PostAppendPendingLSNBookkeeping
			phaseSample.commandPostAppendPendingLSNBookkeepingObserved = commandTiming.PostAppendPendingLSNBookkeepingObserved
			writeErr = measuredErr
		} else {
			writer, ok := b.inner.(interface {
				WriteAfterCommandWALAppendWithPreparedRevision(sync bool, appendCommand func() error) error
			})
			if !ok {
				return fmt.Errorf("treedb: command wal batch requires cached command append hook")
			}
			leaseAttached = b.attachStableViewValueLease()
			savedScratch := b.beginGroupPublicationTicketHandoff()
			writeErr = writer.WriteAfterCommandWALAppendWithPreparedRevision(commandSync, func() error {
				return b.appendCommandWAL(commandSync)
			})
			publication = b.finishGroupPublicationTicketHandoff(savedScratch)
		}
		b.db.finishPublicCommandWALGroupPublication(publication, writeErr)
		if writeErr != nil {
			if leaseAttached {
				b.noteStableViewValueLeaseConsumed()
			}
			return writeErr
		}
		if leaseAttached {
			b.noteStableViewValueLeaseConsumed()
		}
		b.publishPointIngressStats()
		b.disableInnerStreamingBypass()
		if !b.retainPayloadAfterWrite {
			b.resetPayloadForReuse()
		}
		b.opCount = 0
		b.hasDeleteRange = false
		b.resetPointIngressStats()
		b.dirty = false
		return nil
	}
	if explicitSync {
		if phaseEnabled {
			commandStart := time.Now()
			syncErr := b.db.syncPublicCommandWAL()
			phaseSample.commandCallback = time.Since(commandStart)
			phaseSample.commandEmptyBarrier = phaseSample.commandCallback
			phaseSample.commandEmptyBarrierObserved = true
			if syncErr != nil {
				return syncErr
			}
		} else if err := b.db.syncPublicCommandWAL(); err != nil {
			return err
		}
	} else {
		if err := b.inner.Write(); err != nil {
			return err
		}
	}
	b.disableInnerStreamingBypass()
	if !b.retainPayloadAfterWrite {
		b.resetPayloadForReuse()
	}
	b.opCount = 0
	b.hasDeleteRange = false
	b.dirty = false
	return nil
}

func (b *commandWALPublicBatch) Close() error {
	if b == nil || b.inner == nil {
		return nil
	}
	owner := b.db
	// Closing an uncommitted batch intentionally discards staged command-WAL
	// payload bytes, matching ordinary batch semantics: only Write/WriteSync
	// appends and publishes a RawKVBatch command frame.
	err := b.inner.Close()
	var payload commitlog.RawKVBatchPayloadBuilder
	keepPayload := false
	if b.commandWALPublicOrdinaryState != nil {
		payload = b.payload
		if b.payloadLeasedToMemtable {
			payload.DetachRetainedValueByteBuffers(b.payloadLeasedBufferMask)
		}
		if !b.isCOW() {
			keepPayload = payload.PrepareForReuse(commandWALPublicBatchPayloadPoolRetainMaxBytes)
		}
		b.payload = commitlog.RawKVBatchPayloadBuilder{}
	}
	b.inner = nil
	b.innerSetViewValidated = nil
	b.innerSetViewer = nil
	b.innerDeleteViewValidated = nil
	b.innerDeleteViewer = nil
	b.payloadBypass = false
	b.payloadOpHint = 0
	b.payloadByteHint = 0
	b.payloadSoftCapBytes = 0
	b.opCount = 0
	b.hasDeleteRange = false
	b.payloadLeasedToMemtable = false
	b.payloadLeasedBufferMask = 0
	b.payloadLeaseAttachedMask = 0
	b.resetPointIngressStats()
	b.dirty = false
	b.retainPayloadAfterWrite = false
	b.closed = true
	if b.cowState != nil && b.cowState.lease != nil {
		b.cowState.lease.Close()
	}
	if owner != nil && keepPayload {
		owner.commandWALPublicPayloadPool.Put(payload)
	}
	return err
}

func (b *commandWALPublicBatch) Reset() {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return
	}
	if b == nil || b.inner == nil {
		return
	}
	resetter, ok := b.inner.(interface{ Reset() })
	if !ok {
		b.disableInnerStreamingBypass()
		b.resetPayloadForReuse()
		b.opCount = 0
		b.hasDeleteRange = false
		b.resetPointIngressStats()
		b.dirty = false
		b.retainPayloadAfterWrite = false
		b.closed = false
		return
	}
	resetter.Reset()
	b.rebindInnerViewers()
	b.disableInnerStreamingBypass()
	b.resetPayloadForReuse()
	b.opCount = 0
	b.hasDeleteRange = false
	b.resetPointIngressStats()
	b.dirty = false
	b.retainPayloadAfterWrite = false
	b.closed = false
}

func commandWALPublicAllZeroBytes(p []byte) bool {
	for _, b := range p {
		if b != 0 {
			return false
		}
	}
	return len(p) > 0
}

func commandWALPublicSameNonEmptyBytesData(a, b []byte) bool {
	return len(a) > 0 && len(b) > 0 && &a[0] == &b[0]
}

func (b *commandWALPublicBatch) knownZeroValue(value []byte) bool {
	if b == nil || len(value) == 0 {
		return false
	}
	if b.knownZeroValueValid &&
		b.knownZeroValueLen == uint64(len(value)) &&
		commandWALPublicSameNonEmptyBytesData(value, b.knownZeroValueRef) {
		return true
	}
	if !commandWALPublicAllZeroBytes(value) {
		return false
	}
	b.knownZeroValueRef = value
	b.knownZeroValueLen = uint64(len(value))
	b.knownZeroValueValid = true
	return true
}

func (b *commandWALPublicBatch) commandWALPayload() ([]byte, error) {
	// COW production always uses canonical prepared entry scan, never a second
	// independently allocated payload encoder.
	if b != nil && b.isCOW() {
		return nil, caching.ErrCOWUnsupported
	}
	if b == nil || b.inner == nil {
		return nil, ErrClosed
	}
	if !b.payloadBypass && b.commandWALPublicOrdinaryState != nil && b.payload.Count() == b.opCount && b.payload.Count() > 0 {
		if b.payload.EntryRevisionsEnabled() {
			if err := b.stampPayloadEntryRevisions(); err != nil {
				return nil, err
			}
			return b.payload.Payload(), nil
		}
		return b.payload.Payload(), nil
	}
	byteHint, _ := b.inner.GetByteSize()
	sawEntryRevision := false
	scan := func(emit func(commitlog.RawKVOperation) error) error {
		return b.inner.Replay(func(entry batch.Entry) error {
			switch entry.Type {
			case batch.OpDeleteRange:
				if batch.IsDeleteRangeNoop(entry.Key, entry.Value) {
					return nil
				}
				return emit(commitlog.RawKVOperation{Op: commitlog.RawKVOpDeleteRange, Key: entry.Key, Value: entry.Value})
			case batch.OpDelete:
				if entry.Revision != page.LegacyEntryRevision {
					sawEntryRevision = true
				}
				return emit(commitlog.RawKVOperation{Op: commitlog.RawKVOpDelete, Key: entry.Key, Revision: uint64(entry.Revision)})
			case batch.OpPut:
				if entry.Revision != page.LegacyEntryRevision {
					sawEntryRevision = true
				}
				return emit(commitlog.RawKVOperation{Op: commitlog.RawKVOpSet, Key: entry.Key, Value: entry.Value, Revision: uint64(entry.Revision)})
			}
			return nil
		})
	}
	payload, err := commitlog.EncodeRawKVBatchPayloadScanWithHint(scan, b.opCount, byteHint)
	if err == nil {
		return payload, nil
	}
	if !sawEntryRevision || !errors.Is(err, commitlog.ErrCommandWALUnsupportedVersion) {
		return nil, err
	}
	plan, err := commitlog.PlanRawKVBatchPayloadScan(scan)
	if err != nil {
		return nil, err
	}
	return commitlog.EncodeRawKVBatchPayloadPlanned(plan, scan)
}

func (b *commandWALPublicBatch) stampPayloadEntryRevisions() error {
	if b == nil || b.inner == nil {
		return ErrClosed
	}
	if entries, ok := b.inner.(interface{ OrderedEntries() []batch.Entry }); ok {
		return b.stampPayloadEntryRevisionsFromEntries(entries.OrderedEntries())
	}
	return b.payload.StampEntryRevisions(func(emit func(uint64) error) error {
		return b.inner.Replay(func(entry batch.Entry) error {
			switch entry.Type {
			case batch.OpDelete, batch.OpPut:
				if entry.Revision != page.LegacyEntryRevision {
					return emit(uint64(entry.Revision))
				}
				return emit(0)
			case batch.OpDeleteRange:
				return emit(0)
			default:
				return nil
			}
		})
	})
}

func (b *commandWALPublicBatch) stampPayloadEntryRevisionsFromEntries(entries []batch.Entry) error {
	if b == nil {
		return ErrClosed
	}
	payload := b.payload.Payload()
	offsets := b.payload.RevisionSlotOffsets()
	if len(offsets) > 0 {
		seen := 0
		for i := range entries {
			entry := &entries[i]
			revision := uint64(0)
			switch entry.Type {
			case batch.OpDelete, batch.OpPut:
				if entry.Revision != page.LegacyEntryRevision {
					revision = uint64(entry.Revision)
				}
			case batch.OpDeleteRange:
			default:
				continue
			}
			if seen >= len(offsets) {
				return commitlog.ErrCorrupt
			}
			off := int(offsets[seen])
			if off < commandWALRawKVBatchHeaderSize || off+8 > len(payload) {
				return commitlog.ErrCorrupt
			}
			binary.LittleEndian.PutUint64(payload[off:off+8], revision)
			seen++
		}
		if seen != len(offsets) {
			return commitlog.ErrCorrupt
		}
		return nil
	}
	return b.payload.StampEntryRevisions(func(emit func(uint64) error) error {
		for i := range entries {
			entry := &entries[i]
			switch entry.Type {
			case batch.OpDelete, batch.OpPut:
				if entry.Revision != page.LegacyEntryRevision {
					if err := emit(uint64(entry.Revision)); err != nil {
						return err
					}
					continue
				}
				if err := emit(0); err != nil {
					return err
				}
			case batch.OpDeleteRange:
				if err := emit(0); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (b *commandWALPublicBatch) assignCommandWALPointRevisions() error {
	if b == nil || b.inner == nil {
		return ErrClosed
	}
	assigner, ok := b.inner.(commandWALPublicRevisionAssigner)
	if !ok {
		return fmt.Errorf("treedb: command wal batch requires cached revision assignment")
	}
	assigner.AssignExternalCommandWALPointRevisions()
	if preparer, ok := b.inner.(interface{ PrepareExternalCommandWALPublication() error }); ok {
		return preparer.PrepareExternalCommandWALPublication()
	}
	return nil
}

func (b *commandWALPublicBatch) beginGroupPublicationTicketHandoff() uint64 {
	saved := b.knownZeroValueLen
	b.knownZeroValueLen = 0
	return saved
}

func (b *commandWALPublicBatch) finishGroupPublicationTicketHandoff(saved uint64) publicCommandWALPublication {
	publication := publicCommandWALPublication{ticket: b.knownZeroValueLen}
	b.knownZeroValueLen = saved
	return publication
}

func (b *commandWALPublicBatch) commandWALFinalizer() db.RawKVCommandWALFinalize {
	if provider, ok := b.inner.(interface {
		ExternalCommandWALFinalizer() db.RawKVCommandWALFinalize
	}); ok {
		return provider.ExternalCommandWALFinalizer()
	}
	return nil
}

func (b *commandWALPublicBatch) appendCommandWAL(sync bool) error {
	if b == nil || b.inner == nil {
		return ErrClosed
	}
	entryScanRequired := false
	if selector, ok := b.inner.(commandWALPublicEntryScanSelector); ok {
		entryScanRequired = selector.ExternalCommandWALRequiresEntryScan()
	}
	if !entryScanRequired && !b.payloadBypass && b.commandWALPublicOrdinaryState != nil && b.payload.Count() == b.opCount && b.payload.Count() > 0 {
		return b.db.appendPublicRawKVCommandPayloadPrepared(func() ([]byte, error) {
			if err := b.assignCommandWALPointRevisions(); err != nil {
				return nil, err
			}
			return b.commandWALPayload()
		}, sync, &b.knownZeroValueLen)
	}
	return b.db.appendPublicRawKVCommandEntryScanPrepared(func() error {
		return b.assignCommandWALPointRevisions()
	}, b.commandWALFinalizer(), b.inner.Replay, b.opCount, sync, &b.knownZeroValueLen)
}

func (b *commandWALPublicBatch) appendCommandWALMeasured(sync bool) (db.CommandWALRequestTiming, error) {
	var timing db.CommandWALRequestTiming
	if b == nil || b.inner == nil || b.db == nil {
		return timing, ErrClosed
	}
	entryScanRequired := false
	if selector, ok := b.inner.(commandWALPublicEntryScanSelector); ok {
		entryScanRequired = selector.ExternalCommandWALRequiresEntryScan()
	}
	if !entryScanRequired && !b.payloadBypass && b.commandWALPublicOrdinaryState != nil && b.payload.Count() == b.opCount && b.payload.Count() > 0 {
		var preparation time.Duration
		timing, err := b.db.appendPublicRawKVCommandPayloadPreparedMeasured(func() ([]byte, error) {
			preparationStart := time.Now()
			if prepareErr := b.assignCommandWALPointRevisions(); prepareErr != nil {
				preparation += time.Since(preparationStart)
				return nil, prepareErr
			}
			payload, prepareErr := b.commandWALPayload()
			preparation += time.Since(preparationStart)
			return payload, prepareErr
		}, sync, &b.knownZeroValueLen)
		timing.PublicPayloadEntryScanPreparation += preparation
		timing.PublicPreparationObserved = true
		return timing, err
	}
	var preparation time.Duration
	timing, err := b.db.appendPublicRawKVCommandEntryScanPreparedMeasured(func() error {
		preparationStart := time.Now()
		prepareErr := b.assignCommandWALPointRevisions()
		preparation += time.Since(preparationStart)
		return prepareErr
	}, b.commandWALFinalizer(), b.inner.Replay, b.opCount, sync, &b.knownZeroValueLen)
	timing.PublicPayloadEntryScanPreparation += preparation
	timing.PublicPreparationObserved = true
	return timing, err
}

func (b *commandWALPublicBatch) Replay(fn func(batch.Entry) error) error {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return b.cowState.batchError
	}
	if b == nil || b.inner == nil {
		return nil
	}
	return b.inner.Replay(fn)
}

func (b *commandWALPublicBatch) GetByteSize() (int, error) {
	if b != nil && b.cowState != nil && b.cowState.batchError != nil {
		return 0, b.cowState.batchError
	}
	if b == nil || b.inner == nil {
		return 0, nil
	}
	return b.inner.GetByteSize()
}

// The ordinary payload construction remains authoritative. Qualified inputs
// follow its owned byte views into the same inner logical publication.
func (b *commandWALPublicBatch) innerSetViewWithMVCCInput(key, value []byte, input mvccadmission.Input) error {
	if input.Present() {
		if qualified, ok := b.inner.(interface {
			SetViewWithMVCCInput([]byte, []byte, mvccadmission.Input) error
		}); ok {
			return qualified.SetViewWithMVCCInput(key, value, input)
		}
		if qualified, ok := b.inner.(interface {
			SetWithMVCCInput([]byte, []byte, mvccadmission.Input) error
		}); ok {
			return qualified.SetWithMVCCInput(key, value, input)
		}
	}
	return b.innerSetView(key, value)
}

// writeCOW enters cache admission before group registration. The canonical
// append borrows the final no-drain guard until cut installation, then request
// durability/publication waits happen after all cache and raw leases release.
func (b *commandWALPublicBatch) writeCOW(explicitSync, commandSync bool) error {
	if !b.dirty {
		if explicitSync {
			return b.db.syncPublicCommandWAL()
		}
		return b.inner.Write()
	}
	if _, ok := b.inner.(*caching.Batch); !ok {
		return caching.ErrCOWUnsupported
	}
	err := b.submitCOWWrite(commandSync)
	return b.completeCOWWrite(commandSync, err)
}

// submitCOWWrite stops at the existing installed-cut boundary. Its caller owns
// the batch and public lifecycle lease until completeCOWWrite returns.
func (b *commandWALPublicBatch) submitCOWWrite(commandSync bool) error {
	inner, ok := b.inner.(*caching.Batch)
	if !ok {
		return caching.ErrCOWUnsupported
	}
	b.cowState.commandSync = commandSync
	if commandSync {
		b.db.commandWALGroupCommit.durableIntents.Add(1)
		defer b.db.commandWALGroupCommit.releaseDurableIntent()
	}
	returned := false
	defer func() {
		if returned {
			return
		}
		registration := b.cowState.registration
		b.cowState.registration = publicCommandWALRegistration{}
		if registration.awaiting {
			b.db.commandWALGroupCommit.failPanickedCompletion(b.db)
		} else if registration.ticket == publicCommandWALFastRelaxedTicket || registration.ticket == publicCommandWALFastRelaxedAppendedTicket {
			// Registration transferred the public operation lease, but
			// the caller will not reach completeCOWWrite.
			b.db.finishPublicCommandWALGroupPublication(registration.publicCommandWALPublication, db.ErrRecoveryRequired)
		}
	}()
	err := inner.WriteAfterCommandWALAppendWithPreparedRevision(commandSync, b.registerCOWAppend)
	returned = true
	return err
}

func (b *commandWALPublicBatch) completeCOWWrite(commandSync bool, err error) error {
	inner := b.inner.(*caching.Batch)
	registration := b.cowState.registration
	returned := false
	defer func() {
		b.cowState.registration = publicCommandWALRegistration{}
		if !returned && registration.awaiting {
			b.db.commandWALGroupCommit.failPanickedCompletion(b.db)
		}
	}()
	publication := registration.publicCommandWALPublication
	if err == nil {
		publication, err = b.db.awaitPublicCommandWAL(registration, nil, nil)
	}
	b.db.finishPublicCommandWALGroupPublication(publication, err)
	inner.CompleteCOWAcknowledgement(b.db.txnOwner, commandSync, err)
	returned = true
	if err != nil {
		return err
	}
	b.publishPointIngressStats()
	b.opCount = 0
	b.hasDeleteRange = false
	b.dirty = false
	b.resetPointIngressStats()
	return nil
}

// The existing COW wrapper owns registration scratch through ACK. Named
// callbacks avoid an escaping per-write registration cell and nested captures.
func (b *commandWALPublicBatch) registerCOWAppend() error {
	inner := b.inner.(*caching.Batch)
	spare, err := inner.TakeRawTxnBarrierSpare(b.db.txnOwner)
	if err != nil {
		return err
	}
	registration, err := b.db.registerPublicCommandWALCollectedWithSpare(b.opCount*64, nil, b.cowState.commandSync, b.cowState.commandSync, b.cowState.collectionSealed, false, nil, b.appendCOWFrame, spare)
	b.cowState.registration = registration
	return err
}
func (b *commandWALPublicBatch) appendCOWFrame(capturedDurable bool) (uint64, error) {
	inner := b.inner.(*caching.Batch)
	if err := inner.AcquireCOWAppendGuard(b.db.txnOwner); err != nil {
		return 0, err
	}
	lsn, err := b.db.backend.AppendPreparedRawKVUnderGuard(inner.COWAppendGuard(), b.assignCommandWALPointRevisions, b.commandWALFinalizer(), inner.Replay, b.opCount, publicRawKVCommandWALAppendMode(b.cowState.commandSync, capturedDurable))
	// A durable-class frame still awaits the physical captured prefix. Recording
	// its assignment must not advance the accepted owner's stable WAL frontier.
	if receiptErr := inner.RecordCOWAppend(b.db.txnOwner, lsn, err, false); err == nil {
		err = receiptErr
	}
	return lsn, err
}

// A transaction owns the inner batch through final acknowledgement. Releasing
// its temporary public adapter must not release read/write arena aliases early.
func (b *commandWALPublicBatch) closeCOWAdapter() {
	if b == nil || b.cowState == nil || b == &cowDeniedPublicBatch || b == &cowClosedPublicBatch {
		return
	}
	b.inner = nil
	b.innerSetViewValidated = nil
	b.innerSetViewer = nil
	b.innerDeleteViewValidated = nil
	b.innerDeleteViewer = nil
	if b.cowState.lease != nil {
		b.cowState.lease.Close()
	}
	b.closed = true
}

// The native request admits this concrete adapter before registration, retaining
// it through the same group's ACK. It is never another command/custody ledger.
type nativePublicCommandWALCompletion struct {
	db           *DB
	registration publicCommandWALRegistration
	bytes        int
	durable      bool
	announced    bool
	registered   bool
}

// NativeCommandWALCompletionBytes reports transient adapter storage for the
// native publisher's existing admission receipt.
func (tdb *DB) NativeCommandWALCompletionBytes() uint64 {
	return uint64(unsafe.Sizeof(nativePublicCommandWALCompletion{}))
}

// PrepareNativeCommandWAL joins the owning public DB's completion policy. The
// authenticated native publisher calls it while retaining its owner lifetime;
// callers must release or complete the returned request on every exit.
func (tdb *DB) PrepareNativeCommandWAL(bytes int, durable bool) (db.NativeCommandWALCompletion, error) {
	if tdb == nil || !tdb.commandWALCached || tdb.backend == nil {
		return nil, ErrClosed
	}
	completion := &nativePublicCommandWALCompletion{db: tdb, bytes: bytes, durable: durable, announced: durable}
	if durable {
		// Announce before native producer serialization, without holding a public
		// gate. The existing coordinator can now distinguish queued producers
		// from an uncontended request using the same counter as ordinary writes.
		tdb.commandWALGroupCommit.durableIntents.Add(1)
	}
	return completion, nil
}
func (c *nativePublicCommandWALCompletion) withdrawIntent() {
	if c.announced {
		c.announced = false
		c.db.commandWALGroupCommit.releaseDurableIntent()
	}
}
func (c *nativePublicCommandWALCompletion) ReleaseNativeCommandWAL() {
	c.withdrawIntent()
	if c.registration.awaiting {
		c.registration = publicCommandWALRegistration{}
		c.db.commandWALGroupCommit.failPanickedCompletion(c.db)
	}
}
func (c *nativePublicCommandWALCompletion) RegisterNativeCommandWAL(appendFrame func(bool) (uint64, error)) error {
	if c.db == nil || c.registered {
		return ErrClosed
	}
	c.registered = true
	defer c.withdrawIntent()
	registration, err := c.db.registerPublicCommandWALPolicy(c.bytes, nil, c.durable, nil, appendFrame, c.announced)
	c.registration = registration
	return err
}
func (c *nativePublicCommandWALCompletion) RegisterNativeCommandWALWithSpare(appendFrame func(bool) (uint64, error), spare rootpublication.AcceptedTicket) error {
	if c.db == nil || c.registered {
		if spare.Valid() {
			return errors.Join(ErrClosed, spare.CancelAccepted())
		}
		return ErrClosed
	}
	c.registered = true
	defer c.withdrawIntent()
	registration, err := c.db.registerPublicCommandWALCollectedWithSpare(c.bytes, nil, c.durable, c.announced, false, true, nil, appendFrame, spare)
	c.registration = registration
	return err
}
func (c *nativePublicCommandWALCompletion) CompleteNativeCommandWAL(installErr error) (result db.NativeCommandWALCompletionResult, err error) {
	c.withdrawIntent()
	tdb, registration := c.db, c.registration
	c.db, c.registration = nil, publicCommandWALRegistration{}
	if tdb == nil {
		return result, ErrClosed
	}
	returned := false
	defer func() {
		if !returned && registration.awaiting {
			tdb.commandWALGroupCommit.failPanickedCompletion(tdb)
		}
	}()
	if hook := tdb.commandWALGroupCommit.testBeforeNativeComplete; hook != nil {
		hook()
	}
	publication := registration.publicCommandWALPublication
	result.AssignedLSN = registration.assignedLSN
	err = installErr
	if err == nil {
		result.WaitAttempted = registration.awaiting && registration.durable && registration.assignedLSN != 0
		var wait time.Duration
		publication, err = tdb.awaitPublicCommandWAL(registration, &wait, nil)
		result.WaitNanos = uint64(wait)
		result.PhysicalCompleted = result.WaitAttempted && err == nil && publication.ticket == registration.ticket
	}
	tdb.finishPublicCommandWALGroupPublication(publication, err)
	returned = true
	// The original COW receipt poisons assigned failures, including failures
	// before registration. A preassignment refusal leaves the handle usable.
	return result, err
}

// CanShareNativeJournalCompletion reads current scheduling eligibility under a
// short lifecycle lease. Real mutation admission also checks the active writer.
func (tdb *DB) CanShareNativeJournalCompletion(backend *db.DB, owner *transactionowner.Owner) bool {
	if tdb == nil || backend == nil || owner == nil || !tdb.lifecycleMu.TryRLock() {
		return false
	}
	defer tdb.lifecycleMu.RUnlock()
	return tdb.ownsNativeJournalCompletion(backend, owner) && tdb.cached.CheckNativeSemanticOwnerOpen() == nil &&
		backend.CanShareNativeCommandWALPrefixForOwner(owner)
}

// TryBeginNativeJournalCompletion authenticates the original public receiver
// and keeps its lifecycle stable. TryRLock cannot stall behind Close while an
// admitted native producer still holds its opening cut.
func (tdb *DB) TryBeginNativeJournalCompletion(backend *db.DB, owner *transactionowner.Owner) (bool, error) {
	if tdb == nil || backend == nil || owner == nil || !tdb.lifecycleMu.TryRLock() {
		return false, nil
	}
	var err error
	if tdb.ownsNativeJournalCompletion(backend, owner) {
		if err = tdb.cached.CheckNativeSemanticOwnerOpen(); err == nil {
			var eligible bool
			eligible, err = backend.NativeCommandWALPrefixEligible(owner)
			if eligible && err == nil {
				return true, nil
			}
		}
	}
	tdb.lifecycleMu.RUnlock()
	return false, err
}

func (tdb *DB) ownsNativeJournalCompletion(backend *db.DB, owner *transactionowner.Owner) bool {
	return tdb.backend == backend && tdb.txnOwner == owner && tdb.commandWALCached &&
		tdb.cached != nil && tdb.cached.COWMode()
}

func (tdb *DB) EndNativeJournalCompletion() { tdb.lifecycleMu.RUnlock() }
