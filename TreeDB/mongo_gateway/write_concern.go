package mongogateway

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

var (
	standaloneWriteConcernKey          = []byte("writeConcern")
	standaloneWriteConcernWKey         = []byte("w")
	standaloneWriteConcernJournalKey   = []byte("j")
	standaloneWriteConcernTimeoutKey   = []byte("wtimeout")
	standaloneWriteConcernTimeoutMSKey = []byte("wtimeoutMS")
)

type standaloneWriteConcernPolicy uint8

const (
	standaloneWriteConcernVisible standaloneWriteConcernPolicy = iota
	standaloneWriteConcernJournal
)

type standaloneWriteConcern struct {
	policy    standaloneWriteConcernPolicy
	timeoutMS int64
}

type standaloneWriteConcernParseError struct {
	code     int32
	codeName string
	message  string
	timeout  bool
}

func (e standaloneWriteConcernParseError) Error() string { return e.message }

// StandaloneWriteConcernStats is a monotonic snapshot of standalone write
// concern requests and acknowledgement boundaries for this Server.
type StandaloneWriteConcernStats struct {
	Requests                      uint64
	VisibleRequests               uint64
	JournalRequests               uint64
	LogicalWrites                 uint64
	VisibleAcknowledgements       uint64
	JournalAcknowledgements       uint64
	SyncAttempts                  uint64
	PhysicalSyncBoundaries        uint64
	PreMutationRejections         uint64
	MalformedRejections           uint64
	UnsupportedRejections         uint64
	TimeoutRejections             uint64
	SyncFailures                  uint64
	DurabilityUnavailableFailures uint64
	SyncBoundaryFailures          uint64
	UncertainOutcomes             uint64
	AcknowledgementNanos          uint64
	JournalSyncNanos              uint64
}

const standaloneWriteConcernStatStripes = 16

type standaloneWriteConcernStatStripe struct {
	requests                atomic.Uint64
	visibleRequests         atomic.Uint64
	journalRequests         atomic.Uint64
	logicalWrites           atomic.Uint64
	visibleAcknowledgements atomic.Uint64
	journalAcknowledgements atomic.Uint64
	syncAttempts            atomic.Uint64
	physicalSyncBoundaries  atomic.Uint64
	acknowledgementNanos    atomic.Uint64
	journalSyncNanos        atomic.Uint64
	_                       [48]byte // pad to 128 bytes (2 cache lines)
}

type standaloneWriteConcernStats struct {
	stripes                       [standaloneWriteConcernStatStripes]standaloneWriteConcernStatStripe
	preMutationRejections         atomic.Uint64
	malformedRejections           atomic.Uint64
	unsupportedRejections         atomic.Uint64
	timeoutRejections             atomic.Uint64
	syncFailures                  atomic.Uint64
	durabilityUnavailableFailures atomic.Uint64
	syncBoundaryFailures          atomic.Uint64
	uncertainOutcomes             atomic.Uint64
	journalRoutes                 atomic.Pointer[standaloneJournalRoutes]
}

type standaloneJournalRoutes struct {
	insert, modifiedUpdate, unmodifiedUpdate, otherUpdate standaloneJournalRouteCounts
}

type standaloneJournalRouteCounts struct {
	receiptSettled, receiptFailed, receiptWaitAttempted, receiptInstalled atomic.Uint64
	sharedFreshFence, sharedFreshFenceFailed                              atomic.Uint64
	exclusiveFreshFence, exclusiveFreshFenceFailed                        atomic.Uint64
	logicalErrors                                                         atomic.Uint64
}

// EnableStandaloneJournalRouteStats enables per-command observation for the
// standalone journaled INSERT and UPDATE paths. Call before serving a workload.
func (s *Server) EnableStandaloneJournalRouteStats() {
	s.writeConcernStats.journalRoutes.CompareAndSwap(nil, &standaloneJournalRoutes{})
}

// StandaloneJournalRouteStats returns cumulative request-level route counts if
// enabled. Sample at a quiescent phase boundary for across-counter comparisons.
// Physical WAL groups are counted separately by the storage owner.
func (s *Server) StandaloneJournalRouteStats() map[string]uint64 {
	if s == nil {
		return nil
	}
	routes := s.writeConcernStats.journalRoutes.Load()
	if routes == nil {
		return nil
	}
	stats := make(map[string]uint64)
	routes.insert.snapshot(stats, "Insert.")
	routes.modifiedUpdate.snapshot(stats, "UpdateModified.")
	routes.unmodifiedUpdate.snapshot(stats, "UpdateUnmodified.")
	routes.otherUpdate.snapshot(stats, "UpdateOther.")
	return stats
}

func (c *standaloneJournalRouteCounts) snapshot(stats map[string]uint64, prefix string) {
	stats[prefix+"ReceiptSettled"] = c.receiptSettled.Load()
	stats[prefix+"ReceiptFailed"] = c.receiptFailed.Load()
	stats[prefix+"ReceiptWaitAttempted"] = c.receiptWaitAttempted.Load()
	stats[prefix+"ReceiptInstalled"] = c.receiptInstalled.Load()
	stats[prefix+"SharedFreshFence"] = c.sharedFreshFence.Load()
	stats[prefix+"SharedFreshFenceFailed"] = c.sharedFreshFenceFailed.Load()
	stats[prefix+"ExclusiveFreshFence"] = c.exclusiveFreshFence.Load()
	stats[prefix+"ExclusiveFreshFenceFailed"] = c.exclusiveFreshFenceFailed.Load()
	stats[prefix+"LogicalErrors"] = c.logicalErrors.Load()
}

func (r *standaloneJournalRoutes) record(name string, response wire.Document, commandOK, shared, syncOK bool, outcome *standaloneOperationJournalOutcome) {
	if name != "insert" && name != "update" {
		return
	}
	raw := bson.Raw(response)
	logicalError := !commandOK || raw.Lookup("writeErrors").Type != 0
	counts := &r.insert
	positiveCount := false
	if name == "update" {
		counts = &r.otherUpdate
		if commandOK {
			modified, known := raw.Lookup("nModified").Int32OK()
			positiveCount = known && modified > 0
			switch {
			case positiveCount:
				counts = &r.modifiedUpdate
			case known && modified == 0 && !logicalError && raw.Lookup("upserted").Type == 0:
				counts = &r.unmodifiedUpdate
			}
		}
	}
	if logicalError {
		counts.logicalErrors.Add(1)
	}
	if outcome != nil && outcome.completion.Selected() {
		if name == "insert" && commandOK {
			inserted, known := raw.Lookup("n").Int32OK()
			positiveCount = known && inserted > 0
		}
		if outcome.completion.Attempted() {
			counts.receiptWaitAttempted.Add(1)
		}
		// A failed coalescer membership check can preserve aggregate install
		// evidence. The command's checked count establishes this member's effect.
		if positiveCount && outcome.completion.Installed() {
			counts.receiptInstalled.Add(1)
		}
		if syncOK {
			counts.receiptSettled.Add(1)
		} else {
			counts.receiptFailed.Add(1)
		}
		return
	}
	if shared {
		counts.sharedFreshFence.Add(1)
		if !syncOK {
			counts.sharedFreshFenceFailed.Add(1)
		}
	} else {
		counts.exclusiveFreshFence.Add(1)
		if !syncOK {
			counts.exclusiveFreshFenceFailed.Add(1)
		}
	}
}

// StandaloneWriteConcernStats returns the current standalone acknowledgement
// diagnostics. Cluster acknowledgement diagnostics remain authoritative in
// the cluster submitter path and are intentionally not mixed into this view.
func (s *Server) StandaloneWriteConcernStats() StandaloneWriteConcernStats {
	if s == nil {
		return StandaloneWriteConcernStats{}
	}
	stats := &s.writeConcernStats
	out := StandaloneWriteConcernStats{
		PreMutationRejections:         stats.preMutationRejections.Load(),
		MalformedRejections:           stats.malformedRejections.Load(),
		UnsupportedRejections:         stats.unsupportedRejections.Load(),
		TimeoutRejections:             stats.timeoutRejections.Load(),
		SyncFailures:                  stats.syncFailures.Load(),
		DurabilityUnavailableFailures: stats.durabilityUnavailableFailures.Load(),
		SyncBoundaryFailures:          stats.syncBoundaryFailures.Load(),
		UncertainOutcomes:             stats.uncertainOutcomes.Load(),
	}
	for i := range stats.stripes {
		st := &stats.stripes[i]
		out.Requests += st.requests.Load()
		out.VisibleRequests += st.visibleRequests.Load()
		out.JournalRequests += st.journalRequests.Load()
		out.LogicalWrites += st.logicalWrites.Load()
		out.VisibleAcknowledgements += st.visibleAcknowledgements.Load()
		out.JournalAcknowledgements += st.journalAcknowledgements.Load()
		out.SyncAttempts += st.syncAttempts.Load()
		out.PhysicalSyncBoundaries += st.physicalSyncBoundaries.Load()
		out.AcknowledgementNanos += st.acknowledgementNanos.Load()
		out.JournalSyncNanos += st.journalSyncNanos.Load()
	}
	return out
}

func standaloneWriteCommand(name string) bool {
	switch name {
	case "commitTransaction", "create", "createIndexes", "createUser", "delete", "drop", "dropDatabase", "dropIndexes", "dropUser", "findAndModify", "insert", "renameCollection", "update", "updateUser":
		return true
	default:
		return false
	}
}

// Only collection commands can authenticate their actual completion owner via
// Collections. AuthCatalog may use an unrelated store, so auth remains exclusive.
func (s *Server) canShareStandaloneJournalBoundary(name string) bool {
	if s == nil || s.standaloneWriteConcernSync != nil || s.Collections == nil {
		return false
	}
	switch name {
	case "create", "createIndexes", "delete", "dropIndexes", "findAndModify", "insert", "update":
		return s.Collections.CanShareStandaloneJournalBoundary()
	default:
		return false
	}
}

func (s *Server) recordStandaloneMoreToComeRejection() {
	stats := &s.writeConcernStats
	stats.stripes[0].requests.Add(1)
	stats.preMutationRejections.Add(1)
	stats.unsupportedRejections.Add(1)
}

func (s *Server) standaloneWriteCommandResponse(ctx context.Context, name string, command wire.Document, sequences []wire.DocumentSequence, cursorOwner int64) (wire.Document, error) {
	response, _, err := s.standaloneWriteCommandResponseWithLogical(ctx, name, command, sequences, cursorOwner)
	return response, err
}

func (s *Server) standaloneWriteCommandResponseWithLogical(ctx context.Context, name string, command wire.Document, sequences []wire.DocumentSequence, cursorOwner int64) (wire.Document, wire.Document, error) {
	return s.standaloneWriteCommandResponseWithLogicalOwned(ctx, name, command, sequences, cursorOwner, 0, nil)
}

func (s *Server) standaloneWriteCommandResponseWithLogicalOwned(ctx context.Context, name string, command wire.Document, sequences []wire.DocumentSequence, cursorOwner int64, ownedBackingBytes uint64, consumedBody *bool) (wire.Document, wire.Document, error) {
	var start time.Time
	if valuelog.HotPathStatsCompiledIn {
		start = time.Now()
	}
	stats := &s.writeConcernStats
	stripe := &stats.stripes[int(uint64(cursorOwner)&(standaloneWriteConcernStatStripes-1))]
	stripe.requests.Add(1)
	concern, err := parseStandaloneWriteConcernForCommand(name, command)
	if err != nil {
		doc, errDoc := s.standaloneWriteConcernRejectionResponse(err)
		return doc, nil, errDoc
	}
	if concern.timeoutMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(concern.timeoutMS)*time.Millisecond)
		defer cancel()
	}
	sharedJournal := false
	if concern.policy == standaloneWriteConcernJournal {
		stripe.journalRequests.Add(1)
		sharedJournal = s.canShareStandaloneJournalBoundary(name)
		if sharedJournal {
			s.standaloneWriteBoundaryMu.RLock()
			defer s.standaloneWriteBoundaryMu.RUnlock()
		} else {
			s.standaloneWriteBoundaryMu.Lock()
			defer s.standaloneWriteBoundaryMu.Unlock()
		}
	} else {
		stripe.visibleRequests.Add(1)
		s.standaloneWriteBoundaryMu.RLock()
		defer s.standaloneWriteBoundaryMu.RUnlock()
	}

	var operationJournal *standaloneOperationJournalOutcome
	var response wire.Document
	var dispatchErr error
	if sharedJournal && (name == "insert" || name == "update") {
		operationJournal = &standaloneOperationJournalOutcome{}
		if name == "insert" {
			response, dispatchErr = s.insertResponseWithJournalOwned(ctx, command, sequences, operationJournal, ownedBackingBytes, consumedBody)
		} else {
			response, dispatchErr = s.updateResponseWithJournal(ctx, command, sequences, operationJournal)
		}
	} else if name == "insert" && consumedBody != nil {
		response, dispatchErr = s.insertResponseWithJournalOwned(ctx, command, sequences, nil, ownedBackingBytes, consumedBody)
	} else {
		response, dispatchErr = s.dispatchCommandResponse(ctx, name, command, sequences, cursorOwner)
	}
	commandOK := dispatchErr == nil && mongoCommandResponseOK(response)
	if commandOK {
		stripe.logicalWrites.Add(1)
	}
	if concern.policy == standaloneWriteConcernVisible {
		if commandOK {
			stripe.visibleAcknowledgements.Add(1)
		}
		if valuelog.HotPathStatsCompiledIn {
			stripe.acknowledgementNanos.Add(uint64(time.Since(start)))
		}
		return response, response, dispatchErr
	}

	// A handler can return ok:0 after partially applying a multi-definition DDL
	// command. An authenticated operation receipt covers only its own checked
	// publication. All uncovered requests conservatively close a fresh boundary
	// before returning, including command-error responses.
	var physicalSync bool
	var syncErr error
	if operationJournal != nil && operationJournal.completion.Selected() {
		completion := operationJournal.completion
		// The same original owner's assigned publication already performed the
		// actual native durability wait. Never replay or issue a masking force.
		if completion.Attempted() {
			stripe.syncAttempts.Add(1)
		}
		if valuelog.HotPathStatsCompiledIn {
			stripe.journalSyncNanos.Add(completion.WaitNanos())
		}
		physicalSync = completion.Completed()
		syncErr = operationJournal.err
		if syncErr == nil && !physicalSync {
			syncErr = errors.New("native operation journal completion did not complete")
		}
	} else {
		stripe.syncAttempts.Add(1)
		var syncStart time.Time
		if valuelog.HotPathStatsCompiledIn {
			syncStart = time.Now()
		}
		physicalSync, syncErr = s.syncStandaloneWriteConcern()
		if valuelog.HotPathStatsCompiledIn {
			stripe.journalSyncNanos.Add(uint64(time.Since(syncStart)))
		}
	}
	if valuelog.HotPathStatsCompiledIn {
		stripe.acknowledgementNanos.Add(uint64(time.Since(start)))
	}
	if physicalSync {
		stripe.physicalSyncBoundaries.Add(1)
	}
	if routes := stats.journalRoutes.Load(); routes != nil {
		routes.record(name, response, commandOK, sharedJournal, syncErr == nil, operationJournal)
	}
	if syncErr == nil {
		stripe.journalAcknowledgements.Add(1)
		return response, response, dispatchErr
	}
	stats.syncFailures.Add(1)
	if errors.Is(syncErr, backenddb.ErrClosed) {
		stats.durabilityUnavailableFailures.Add(1)
	} else {
		stats.syncBoundaryFailures.Add(1)
	}
	stats.uncertainOutcomes.Add(1)
	enriched, enrichErr := appendStandaloneWriteConcernError(response, syncErr)
	return enriched, response, errors.Join(dispatchErr, enrichErr)
}

func (s *Server) standaloneWriteConcernRejectionResponse(err error) (wire.Document, error) {
	stats := &s.writeConcernStats
	stats.preMutationRejections.Add(1)
	var parseErr standaloneWriteConcernParseError
	if errors.As(err, &parseErr) {
		switch {
		case parseErr.timeout:
			stats.timeoutRejections.Add(1)
		case parseErr.code == commandCodeFailedToParse || parseErr.code == commandCodeBadValue:
			stats.malformedRejections.Add(1)
		default:
			stats.unsupportedRejections.Add(1)
		}
		return commandError(parseErr.code, parseErr.codeName, parseErr.message)
	}
	return commandError(commandCodeBadValue, "BadValue", err.Error())
}

// satisfyStandaloneWriteConcernForCachedReply applies the current request's
// writeConcern durability boundary before acknowledging a cached retry reply.
func (s *Server) satisfyStandaloneWriteConcernForCachedReply(name string, concern standaloneWriteConcern, cached wire.Document, cursorOwner int64) (wire.Document, error) {
	if concern.policy == standaloneWriteConcernVisible {
		return cached, nil
	}
	var start time.Time
	if valuelog.HotPathStatsCompiledIn {
		start = time.Now()
	}
	stats := &s.writeConcernStats
	stripe := &stats.stripes[int(uint64(cursorOwner)&(standaloneWriteConcernStatStripes-1))]
	stripe.requests.Add(1)
	stripe.journalRequests.Add(1)
	if s.canShareStandaloneJournalBoundary(name) {
		s.standaloneWriteBoundaryMu.RLock()
		defer s.standaloneWriteBoundaryMu.RUnlock()
	} else {
		s.standaloneWriteBoundaryMu.Lock()
		defer s.standaloneWriteBoundaryMu.Unlock()
	}
	stripe.syncAttempts.Add(1)
	var syncStart time.Time
	if valuelog.HotPathStatsCompiledIn {
		syncStart = time.Now()
	}
	physicalSync, syncErr := s.syncStandaloneWriteConcern()
	if valuelog.HotPathStatsCompiledIn {
		stripe.journalSyncNanos.Add(uint64(time.Since(syncStart)))
		stripe.acknowledgementNanos.Add(uint64(time.Since(start)))
	}
	if physicalSync {
		stripe.physicalSyncBoundaries.Add(1)
	}
	if syncErr == nil {
		stripe.journalAcknowledgements.Add(1)
		return cached, nil
	}
	stats.syncFailures.Add(1)
	if errors.Is(syncErr, backenddb.ErrClosed) {
		stats.durabilityUnavailableFailures.Add(1)
	} else {
		stats.syncBoundaryFailures.Add(1)
	}
	stats.uncertainOutcomes.Add(1)
	return appendStandaloneWriteConcernError(cached, syncErr)
}

func (s *Server) syncStandaloneWriteConcern() (physicalSync bool, err error) {
	if s == nil {
		return false, errors.New("Mongo gateway standalone writeConcern sync is unavailable")
	}
	if s.standaloneWriteConcernSync != nil {
		return s.standaloneWriteConcernSync()
	}
	if s.Collections == nil {
		return false, errors.New("Mongo gateway standalone writeConcern sync has no collection manager")
	}
	return s.Collections.SyncForStandaloneWriteConcern()
}

func parseStandaloneWriteConcern(command wire.Document) (standaloneWriteConcern, error) {
	return parseStandaloneWriteConcernForCommand("", command)
}

func parseStandaloneWriteConcernForCommand(commandName string, command wire.Document) (standaloneWriteConcern, error) {
	concern := standaloneWriteConcern{policy: standaloneWriteConcernVisible}
	allowCommitTxnMajority := commandName == "commitTransaction"
	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: command})
	if !ok {
		return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command document is malformed"}
	}
	var value bson.RawValue
	for len(contents) != 0 {
		element, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command document is malformed"}
		}
		if err := element.Validate(); err != nil {
			return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("Mongo command document is malformed: %v", err)}
		}
		contents = next
		if !element.CompareKey(standaloneWriteConcernKey) {
			continue
		}
		if !value.IsZero() {
			return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command field \"writeConcern\" is duplicated"}
		}
		rawValue, err := element.ValueErr()
		if err != nil {
			return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("Mongo command document is malformed: %v", err)}
		}
		value = bson.RawValue{Type: bson.Type(rawValue.Type), Value: rawValue.Data}
	}
	if value.IsZero() {
		return concern, nil
	}
	if value.Type != bson.TypeEmbeddedDocument {
		return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command field \"writeConcern\" must be a document"}
	}
	contents, ok = rawBSONContainerContents(value)
	if !ok {
		return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command field \"writeConcern\" must be a document"}
	}
	var seenW, seenJournal, seenTimeout, seenTimeoutMS bool
	for len(contents) != 0 {
		element, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command field \"writeConcern\" is malformed"}
		}
		if err := element.Validate(); err != nil {
			return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("Mongo command field \"writeConcern\" is malformed: %v", err)}
		}
		contents = next
		switch {
		case element.CompareKey(standaloneWriteConcernWKey):
			if seenW {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo writeConcern field \"w\" is duplicated"}
			}
			seenW = true
			rawValue, err := element.ValueErr()
			if err != nil {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("Mongo command field \"writeConcern\" is malformed: %v", err)}
			}
			majority, err := parseStandaloneWriteConcernW(bson.RawValue{Type: bson.Type(rawValue.Type), Value: rawValue.Data}, allowCommitTxnMajority)
			if err != nil {
				return concern, err
			}
			if majority {
				concern.policy = standaloneWriteConcernJournal
			}
		case element.CompareKey(standaloneWriteConcernJournalKey):
			if seenJournal {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo writeConcern field \"j\" is duplicated"}
			}
			seenJournal = true
			rawValue, err := element.ValueErr()
			if err != nil {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("Mongo command field \"writeConcern\" is malformed: %v", err)}
			}
			journal, ok := (bson.RawValue{Type: bson.Type(rawValue.Type), Value: rawValue.Data}).BooleanOK()
			if !ok {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command field \"writeConcern.j\" must be a boolean"}
			}
			if journal {
				concern.policy = standaloneWriteConcernJournal
			}
		case element.CompareKey(standaloneWriteConcernTimeoutKey):
			if seenTimeout {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo writeConcern field \"wtimeout\" is duplicated"}
			}
			seenTimeout = true
			rawValue, err := element.ValueErr()
			if err != nil {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("Mongo command field \"writeConcern\" is malformed: %v", err)}
			}
			timeout, ok := strictBSONInt64(bson.RawValue{Type: bson.Type(rawValue.Type), Value: rawValue.Data})
			if !ok {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command field \"writeConcern.wtimeout\" must be an integer"}
			}
			if timeout < 0 {
				return concern, standaloneWriteConcernParseError{code: commandCodeBadValue, codeName: "BadValue", message: "Mongo gateway standalone writeConcern wtimeout must be non-negative"}
			}
			if timeout > 0 {
				if allowCommitTxnMajority {
					concern.timeoutMS = timeout
				} else {
					return concern, standaloneWriteConcernParseError{code: commandCodeWriteConcernFailed, codeName: "WriteConcernFailed", message: "Mongo gateway standalone does not support positive wtimeout because the TreeDB sync boundary is not interruptible", timeout: true}
				}
			}
		case element.CompareKey(standaloneWriteConcernTimeoutMSKey):
			if seenTimeoutMS {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo writeConcern field \"wtimeoutMS\" is duplicated"}
			}
			seenTimeoutMS = true
			return concern, standaloneWriteConcernParseError{code: commandCodeWriteConcernFailed, codeName: "WriteConcernFailed", message: "Mongo gateway standalone does not support deprecated writeConcern field \"wtimeoutMS\""}
		default:
			key, err := element.KeyErr()
			if err != nil {
				return concern, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("Mongo command field \"writeConcern\" is malformed: %v", err)}
			}
			return concern, standaloneWriteConcernParseError{code: commandCodeWriteConcernFailed, codeName: "WriteConcernFailed", message: fmt.Sprintf("Mongo gateway standalone writeConcern does not support %q", key)}
		}
	}
	return concern, nil
}

func parseStandaloneWriteConcernW(value bson.RawValue, allowMajority bool) (bool, error) {
	if w, ok := strictBSONInt64(value); ok {
		switch {
		case w == 1:
			return false, nil
		case w == 0:
			return false, standaloneWriteConcernParseError{code: commandCodeWriteConcernFailed, codeName: "WriteConcernFailed", message: "Mongo gateway standalone does not support unacknowledged w:0 writes"}
		case w > 1:
			return false, standaloneWriteConcernParseError{code: commandCodeWriteConcernFailed, codeName: "WriteConcernFailed", message: "Mongo gateway standalone does not provide replica acknowledgement for numeric w greater than 1"}
		default:
			return false, standaloneWriteConcernParseError{code: commandCodeBadValue, codeName: "BadValue", message: "Mongo gateway standalone writeConcern w must be non-negative"}
		}
	}
	if w, ok := value.StringValueOK(); ok {
		if w == "majority" {
			if allowMajority {
				return true, nil
			}
			return false, standaloneWriteConcernParseError{code: commandCodeWriteConcernFailed, codeName: "WriteConcernFailed", message: "Mongo gateway standalone cannot satisfy writeConcern majority without replica commit proof"}
		}
		return false, standaloneWriteConcernParseError{code: commandCodeWriteConcernFailed, codeName: "WriteConcernFailed", message: fmt.Sprintf("Mongo gateway standalone does not support writeConcern tag %q", w)}
	}
	return false, standaloneWriteConcernParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: "Mongo command field \"writeConcern.w\" must be integer 1"}
}

func mongoCommandResponseOK(response wire.Document) bool {
	if len(response) == 0 {
		return false
	}
	value := bson.Raw(response).Lookup("ok")
	if number, ok := value.DoubleOK(); ok {
		return number == 1
	}
	if number, ok := value.Int32OK(); ok {
		return number == 1
	}
	if number, ok := value.Int64OK(); ok {
		return number == 1
	}
	return false
}

func appendStandaloneWriteConcernError(response wire.Document, syncErr error) (wire.Document, error) {
	reason := "sync_boundary_failed"
	if errors.Is(syncErr, backenddb.ErrClosed) {
		reason = "durability_unavailable"
	}
	var document bson.D
	if err := bson.Unmarshal(response, &document); err != nil {
		return commandError(commandCodeWriteConcernFailed, "WriteConcernFailed", "Mongo gateway standalone mutation may have occurred but the requested TreeDB sync boundary failed: "+syncErr.Error())
	}
	document = append(document,
		bson.E{Key: "writeConcernError", Value: bson.D{
			{Key: "code", Value: commandCodeWriteConcernFailed},
			{Key: "codeName", Value: "WriteConcernFailed"},
			{Key: "errmsg", Value: "Mongo gateway standalone mutation may have occurred but the requested TreeDB sync boundary failed: " + syncErr.Error()},
			{Key: "errInfo", Value: bson.D{{Key: "treedbMutationMayHaveOccurred", Value: true}, {Key: "treedbDurabilityUncertain", Value: true}, {Key: "treedbFailureReason", Value: reason}}},
		}},
		bson.E{Key: "errorLabels", Value: bson.A{"TreeDBWriteConcernUncertain"}},
	)
	return marshalDocument(document)
}
