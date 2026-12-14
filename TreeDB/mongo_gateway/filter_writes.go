package mongogateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	mongoFilterWriteMaxAttempts    = 4
	mongoFilterUpdateManyChunkSize = 32768
)

// mongoFilterUpdateManyChunkHook is an optional test-only observer/injector
// invoked before each batch chunk attempt in runMongoFilterUpdateMany.
// Returning a non-nil error short-circuits the batch call with that error
// (used to deterministically test ErrCOWCapacity chunk-halving fallback).
var mongoFilterUpdateManyChunkHook func(chunkLen int, bsonSetBatch bool) error

type mongoFilterUpdateManyBatchScratch struct {
	state        mongoFilterUpdateManyState
	chunkItems   []collections.UpdateBatchItem
	bsonSetItems []collections.BSONSetUpdateBatchItem
}

var mongoFilterUpdateManyScratchPool = sync.Pool{
	New: func() any {
		return &mongoFilterUpdateManyBatchScratch{}
	},
}

func (sc *mongoFilterUpdateManyBatchScratch) ensureCap(n int) {
	if len(sc.state.predicateMatched) < n {
		sc.state.predicateMatched = make([]bool, n)
	}
	oldLen := len(sc.chunkItems)
	if oldLen < n {
		next := make([]collections.UpdateBatchItem, n)
		copy(next, sc.chunkItems)
		for i := oldLen; i < n; i++ {
			idx := i
			next[idx].Update = func(stored []byte) ([]byte, bool, error) {
				return sc.state.updateDoc(sc.state.chunk[idx], stored, &sc.state.predicateMatched[idx])
			}
		}
		sc.chunkItems = next
	}
}

func (sc *mongoFilterUpdateManyBatchScratch) ensureBSONSetCap(n int) {
	if len(sc.bsonSetItems) < n {
		sc.bsonSetItems = make([]collections.BSONSetUpdateBatchItem, n)
	}
}

func (sc *mongoFilterUpdateManyBatchScratch) resetForPool(used, usedBSONSet int) {
	sc.state.col = nil
	sc.state.materializer = nil
	sc.state.update = mongoUpdateItem{}
	sc.state.fastPlan = rawBSONSetIncPlan{}
	sc.state.hasFastPlan = false
	sc.state.chunk = nil
	for i := 0; i < used && i < len(sc.chunkItems); i++ {
		sc.chunkItems[i].DocumentID = nil
	}
	for i := 0; i < usedBSONSet && i < len(sc.bsonSetItems); i++ {
		sc.bsonSetItems[i] = collections.BSONSetUpdateBatchItem{}
	}
}

func resetMongoFilterWriteAttempt(predicateMatched *bool) {
	*predicateMatched = false
}

func reconcileMongoFilterWriteOutcome(predicateMatched *bool, matched bool) {
	if !matched {
		resetMongoFilterWriteAttempt(predicateMatched)
	}
}

func resetMongoFindAndModifyAttempt(predicateMatched *bool, before, after *wire.Document) {
	*predicateMatched = false
	*before = nil
	*after = nil
}

func reconcileMongoFindAndModifyOutcome(predicateMatched *bool, before, after *wire.Document, matched bool) {
	if !matched {
		resetMongoFindAndModifyAttempt(predicateMatched, before, after)
	}
}

func validateMongoWritePlan(plan findPlan) error {
	branches := append([][]findPredicate{plan.predicates}, plan.orBranches...)
	branches = append(branches, plan.norBranches...)
	for _, predicates := range branches {
		for _, predicate := range predicates {
			for _, value := range predicate.values {
				if value.Type == bson.TypeRegex {
					return errors.New("Mongo gateway filter writes require an indexed _id equality predicate or supported scalar predicate")
				}
			}
		}
	}
	return nil
}

func (s *Server) selectMongoFilterWriteKey(col *collections.Collection, plan findPlan) ([]byte, bool, error) {
	return s.selectMongoFilterWriteKeyWithBudget(col, plan, nil)
}

// mongoWriteScanLookahead asks the collection scan for one additional record
// so a command can distinguish its own work cap from a naturally truncated
// scan. Saturate at maxInt: MaxFindScanDocuments=maxInt is a supported way to
// make the scan cap effectively unlimited.
func mongoWriteScanLookahead(remaining int) int {
	if remaining >= maxInt {
		return maxInt
	}
	return remaining + 1
}

func (s *Server) selectMongoFilterWriteKeyWithBudget(col *collections.Collection, plan findPlan, budget *mongoWriteBudget) ([]byte, bool, error) {
	format := col.MetaView().Options.DocumentFormat
	decoder, err := newFindDocumentDecoder(col, format)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = decoder.Close() }()
	activeDecoder := decoder
	var refreshedDecoder *findDocumentDecoder
	defer func() {
		if refreshedDecoder != nil {
			_ = refreshedDecoder.Close()
		}
	}()
	var savedBudget mongoWriteBudget
	if budget != nil {
		savedBudget = *budget
	}
	limit := s.maxFindScanDocuments()
	if budget != nil && mongoWriteScanLookahead(budget.examinedRemaining) < limit {
		limit = mongoWriteScanLookahead(budget.examinedRemaining)
	}
	hasBoolBranches := len(plan.orBranches) > 0 || len(plan.norBranches) > 0
	for attempt := 0; ; attempt++ {
		if attempt > 0 && budget != nil {
			*budget = savedBudget
		}
		var key []byte
		decodeFailed := false
		truncated, scanErr := col.ScanBorrowedDocumentsFunc(limit, func(record collections.BorrowedDocumentRecord) (bool, error) {
			if err := budget.charge(); err != nil {
				return false, err
			}
			var (
				doc   wire.Document
				match bool
				ok    bool
				err   error
			)
			if !hasBoolBranches {
				match, ok, err = storedDocumentMatchesPredicatesForFormat(format, record.Document, plan.predicates)
				if err != nil {
					return false, err
				}
				if ok && !match {
					return true, nil
				}
			}
			if !ok || hasBoolBranches {
				doc, err = activeDecoder.decodeBorrowed(record.Document)
				if err != nil {
					decodeFailed = true
					return false, err
				}
				match, err = documentMatchesPlan(doc, plan)
				if err != nil || !match {
					return err == nil, err
				}
			} else {
				doc, err = activeDecoder.decodeBorrowed(record.Document)
				if err != nil {
					decodeFailed = true
					return false, err
				}
			}
			id := bson.Raw(doc).Lookup("_id")
			if id.IsZero() {
				return false, errors.New("Mongo gateway selected document has no _id")
			}
			if len(record.ID) != 0 {
				key = bytes.Clone(record.ID)
			} else {
				key, err = encodePrimaryKey(id)
				if err != nil {
					return false, err
				}
			}
			err = budget.reserveTargetKey(len(key))
			return false, err
		})
		if scanErr != nil {
			if decodeFailed && activeDecoder.materializer != nil && attempt < maxBorrowedScanMaterializerRetries {
				fresh, freshErr := newFindDocumentDecoder(col, format)
				if freshErr == nil {
					if refreshedDecoder != nil {
						_ = refreshedDecoder.Close()
					}
					refreshedDecoder = &fresh
					activeDecoder = fresh
					continue
				}
			}
			return nil, false, scanErr
		}
		if truncated {
			return nil, false, fmt.Errorf("Mongo gateway filter write requires a bounded scan and exceeded %d documents", s.maxFindScanDocuments())
		}
		return key, len(key) != 0, nil
	}
}

func mongoStoredDocumentMatchesPlan(col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer, stored []byte, plan findPlan) (bool, error) {
	raw, err := storedDocumentToBSON(col, materializer, stored)
	if err != nil {
		return false, err
	}
	return documentMatchesPlan(raw, plan)
}

func (s *Server) runMongoFilterUpdateOne(col *collections.Collection, update mongoUpdateItem) (bool, bool, error) {
	for attempt := 0; attempt < mongoFilterWriteMaxAttempts; attempt++ {
		key, found, err := s.selectMongoFilterWriteKeyWithBudget(col, update.plan, update.budget)
		if err != nil || !found {
			return false, false, err
		}
		if s.filterWriteSelectedHook != nil {
			s.filterWriteSelectedHook()
		}
		// Selection can block in a hook or concurrent writer. Check again at
		// the boundary immediately before the atomic mutation.
		if err := update.budget.checkDeadline(); err != nil {
			return false, false, err
		}
		materializer, err := storedDocumentMaterializerForCollection(col)
		if err != nil {
			return false, false, err
		}
		if s.filterWriteAfterMaterializerHook != nil {
			s.filterWriteAfterMaterializerHook()
		}
		// Template materializer setup can acquire or refresh a snapshot. Recheck
		// after that work and immediately before the atomic conditional update.
		if err := update.budget.checkDeadline(); err != nil {
			_ = materializer.Close()
			return false, false, err
		}
		predicateMatched := false
		matched, modified, err := col.Update(key, func(stored []byte) ([]byte, bool, error) {
			resetMongoFilterWriteAttempt(&predicateMatched)
			match, err := mongoStoredDocumentMatchesPlan(col, materializer, stored, update.plan)
			if err != nil || !match {
				return nil, false, err
			}
			predicateMatched = true
			update.key = key
			return applyMongoUpdateToStoredDocument(col, materializer, update, stored)
		})
		_ = materializer.Close()
		reconcileMongoFilterWriteOutcome(&predicateMatched, matched)
		if err != nil || predicateMatched {
			return matched, modified, err
		}
	}
	return false, false, fmt.Errorf("Mongo gateway filter write exceeded %d predicate-drift retries", mongoFilterWriteMaxAttempts)
}

// selectMongoFilterWriteKeysIndexed attempts to collect matching document keys
// via a usable secondary index (equality/$in or range). When no usable index
// applies, it returns usedIndex=false so the caller falls back to a borrowed
// collection scan.
func (s *Server) selectMongoFilterWriteKeysIndexed(col *collections.Collection, meta collections.CollectionMeta, plan findPlan, budget *mongoWriteBudget, limit int) ([][]byte, bool, bool, error) {
	if len(plan.orBranches) != 0 || len(plan.predicates) == 0 || len(meta.Indexes) == 0 {
		return nil, false, false, nil
	}

	var (
		eqIdx      collections.IndexDefinition
		eqPred     findPredicate
		hasEq      bool
		rangeIdx   collections.IndexDefinition
		rangeOpts  collections.IndexRangeOptions
		rangeEmpty bool
		hasRange   bool
	)
	for _, idx := range meta.Indexes {
		if !legacyFindPlannerIndexUsable(idx) {
			continue
		}
		if !hasEq {
			for _, pred := range plan.predicates {
				if pred.field != idx.Field || pred.negate || predicateContainsNull(pred) || (pred.op != findPredicateEq && pred.op != findPredicateIn) {
					continue
				}
				allScalarsOK := true
				for _, value := range pred.values {
					if _, ok := indexScalarForBSONValue(value, idx.ValueType); !ok {
						allScalarsOK = false
						break
					}
				}
				if !allScalarsOK {
					continue
				}
				eqIdx = idx
				eqPred = pred
				hasEq = true
				break
			}
			if hasEq {
				break
			}
		}
		if !hasRange {
			arrayCapable := idx.MultiKey || meta.Options.AllowArrayValuesInIndex
			if arrayCapable {
				// Array-capable (multikey) indexes evaluate each predicate
				// independently across array elements: a document like
				// {score: [2, 9]} satisfies {$gt: 5, $lt: 3} even though no
				// single element lies in the intersected interval. Probe a
				// single individual range predicate and verify the remaining
				// predicates against the fetched document.
				for i := range plan.predicates {
					pred := plan.predicates[i]
					if pred.field != idx.Field || pred.negate || !isRangePredicate(pred.op) {
						continue
					}
					opts, ok, empty, err := indexRangeOptionsForPredicates(plan.predicates[i:i+1], idx)
					if err == nil && ok {
						rangeIdx = idx
						rangeOpts = opts
						rangeEmpty = empty
						hasRange = true
						break
					}
				}
			} else {
				opts, ok, empty, err := indexRangeOptionsForPredicates(plan.predicates, idx)
				if err == nil && ok {
					rangeIdx = idx
					rangeOpts = opts
					rangeEmpty = empty
					hasRange = true
				}
			}
		}
	}
	if !hasEq && !hasRange {
		return nil, false, false, nil
	}

	var (
		idx        collections.IndexDefinition
		needVerify bool
		needDedupe bool
	)
	if hasEq {
		idx = eqIdx
		needVerify = len(plan.predicates) > 1 || len(plan.norBranches) > 0
		needDedupe = len(eqPred.values) > 1 || idx.MultiKey || meta.Options.AllowArrayValuesInIndex
	} else {
		idx = rangeIdx
		if rangeEmpty {
			return nil, true, false, nil
		}
		needVerify = len(plan.norBranches) > 0 || idx.ValueType == collections.IndexValueBSONOrderedV2 || idx.MultiKey || meta.Options.AllowArrayValuesInIndex
		if !needVerify {
			for _, pred := range plan.predicates {
				if pred.field != idx.Field || pred.negate || !isRangePredicate(pred.op) {
					needVerify = true
					break
				}
			}
		}
		needDedupe = idx.MultiKey || meta.Options.AllowArrayValuesInIndex
	}

	var (
		keys           [][]byte
		seen           map[string]struct{}
		seenBytes      int
		dedupeExceeded bool
		keySlab        []byte
		docScratch     []byte
		examined       int
		truncated      bool
		savedBudget    mongoWriteBudget
		view           *collections.CollectionReadView
		decoder        findDocumentDecoder
	)
	if budget != nil {
		savedBudget = *budget
	}
	dedupeByteCap := mongoWriteCommandMaxRetainedKeyBytes
	if budget != nil && budget.retainedKeyBytesRemaining < dedupeByteCap {
		dedupeByteCap = budget.retainedKeyBytesRemaining
	}
	if needVerify {
		var err error
		view, err = col.OpenCollectionReadView()
		if err != nil {
			return nil, true, false, err
		}
		defer func() { _ = view.Close() }()
		decoder, err = newFindDocumentDecoder(col, meta.Options.DocumentFormat)
		if err != nil {
			return nil, true, false, err
		}
		defer func() { _ = decoder.Close() }()
	}

	clonePackedID := func(id []byte) []byte {
		n := len(id)
		if n == 0 {
			return []byte{}
		}
		if n > 2048 {
			return bytes.Clone(id)
		}
		if cap(keySlab)-len(keySlab) < n {
			slabCap := cap(keySlab) * 2
			if slabCap < 4096 {
				slabCap = 4096
			} else if slabCap > 65536 {
				slabCap = 65536
			}
			if n > slabCap {
				slabCap = n
			}
			keySlab = make([]byte, 0, slabCap)
		}
		start := len(keySlab)
		keySlab = append(keySlab, id...)
		return keySlab[start : start+n : start+n]
	}

	visitID := func(id []byte) (bool, error) {
		if needDedupe {
			if seen == nil {
				seen = make(map[string]struct{}, 32)
			}
			if _, dup := seen[string(id)]; dup {
				return true, nil
			}
		}
		if examined >= limit {
			truncated = true
			return false, nil
		}
		if needVerify && examined&63 == 0 {
			if err := budget.checkDeadline(); err != nil {
				return false, err
			}
		}
		if err := budget.charge(); err != nil {
			return false, err
		}
		examined++
		if needDedupe {
			if needVerify {
				if len(id) > dedupeByteCap-seenBytes {
					dedupeExceeded = true
					return false, nil
				}
				seenBytes += len(id)
			}
			seen[string(id)] = struct{}{}
		}
		if needVerify {
			docBytes, _, found, getErr := view.GetIntoWithFormat(id, docScratch[:0])
			if cap(docBytes) > 0 {
				docScratch = docBytes
			}
			if getErr != nil {
				return false, getErr
			}
			if !found || len(docBytes) == 0 {
				return true, nil
			}
			doc, decErr := decoder.decode(docBytes)
			if decErr != nil {
				return false, decErr
			}
			match, matchErr := documentMatchesPlan(doc, plan)
			if matchErr != nil {
				return false, matchErr
			}
			if !match {
				return true, nil
			}
			docID := bson.Raw(doc).Lookup("_id")
			if docID.IsZero() {
				return false, errors.New("Mongo gateway selected document has no _id")
			}
		}
		if err := budget.reserveTargetKey(len(id)); err != nil {
			return false, err
		}
		keys = append(keys, clonePackedID(id))
		return true, nil
	}

	scanRange := func(opts collections.IndexRangeOptions) (bool, error) {
		if view != nil {
			return view.VisitIndexRangeIDs(idx.Name, opts, visitID)
		}
		return col.ScanIndexRange(idx.Name, opts, visitID)
	}

	if hasEq {
		for _, value := range eqPred.values {
			scalar, ok := indexScalarForBSONValue(value, idx.ValueType)
			if !ok {
				if budget != nil {
					*budget = savedBudget
				}
				return nil, false, false, nil
			}
			opts := collections.IndexRangeOptions{
				Lower: collections.IndexRangeBound{Value: scalar, Inclusive: true},
				Upper: collections.IndexRangeBound{Value: scalar, Inclusive: true},
			}
			if !needDedupe && len(eqPred.values) == 1 && limit > 0 {
				opts.Limit = limit
			}
			scanTrunc, err := scanRange(opts)
			if dedupeExceeded {
				if budget != nil {
					*budget = savedBudget
				}
				return nil, false, false, nil
			}
			if err != nil {
				if errors.Is(err, collections.ErrIndexNotFound) || (view != nil && isMissingIndexLookupError(view, idx.Name, err)) {
					if budget != nil {
						*budget = savedBudget
					}
					return nil, false, false, nil
				}
				return nil, true, false, err
			}
			if scanTrunc || truncated {
				return nil, true, true, nil
			}
		}
	} else {
		opts := rangeOpts
		if !needDedupe && limit > 0 {
			opts.Limit = limit
		}
		scanTrunc, err := scanRange(opts)
		if dedupeExceeded {
			if budget != nil {
				*budget = savedBudget
			}
			return nil, false, false, nil
		}
		if err != nil {
			if errors.Is(err, collections.ErrIndexNotFound) || (view != nil && isMissingIndexLookupError(view, idx.Name, err)) {
				if budget != nil {
					*budget = savedBudget
				}
				return nil, false, false, nil
			}
			return nil, true, false, err
		}
		if scanTrunc || truncated {
			return nil, true, true, nil
		}
	}

	return keys, true, false, nil
}

func (s *Server) selectMongoFilterWriteKeysBorrowedScan(col *collections.Collection, format collections.DocumentFormat, plan findPlan, budget *mongoWriteBudget, limit int) ([][]byte, bool, error) {
	decoder, err := newFindDocumentDecoder(col, format)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = decoder.Close() }()
	activeDecoder := decoder
	var refreshedDecoder *findDocumentDecoder
	defer func() {
		if refreshedDecoder != nil {
			_ = refreshedDecoder.Close()
		}
	}()
	var savedBudget mongoWriteBudget
	if budget != nil {
		savedBudget = *budget
	}
	keys := make([][]byte, 0)
	hasBoolBranches := len(plan.orBranches) > 0 || len(plan.norBranches) > 0
	for attempt := 0; ; attempt++ {
		if attempt > 0 && budget != nil {
			*budget = savedBudget
		}
		keys = keys[:0]
		var keySlab []byte
		decodeFailed := false
		truncated, scanErr := col.ScanBorrowedDocumentsFunc(limit, func(record collections.BorrowedDocumentRecord) (bool, error) {
			if err := budget.charge(); err != nil {
				return false, err
			}
			var (
				doc   wire.Document
				match bool
				ok    bool
				err   error
			)
			if !hasBoolBranches {
				match, ok, err = storedDocumentMatchesPredicatesForFormat(format, record.Document, plan.predicates)
				if err != nil {
					return false, err
				}
				if ok && !match {
					return true, nil
				}
			}
			if !ok || hasBoolBranches {
				doc, err = activeDecoder.decodeBorrowed(record.Document)
				if err != nil {
					decodeFailed = true
					return false, err
				}
				match, err = documentMatchesPlan(doc, plan)
				if err != nil || !match {
					return err == nil, err
				}
			} else {
				doc, err = activeDecoder.decodeBorrowed(record.Document)
				if err != nil {
					decodeFailed = true
					return false, err
				}
			}
			id := bson.Raw(doc).Lookup("_id")
			if id.IsZero() {
				return false, errors.New("Mongo gateway selected document has no _id")
			}
			var key []byte
			if len(record.ID) != 0 {
				n := len(record.ID)
				if n <= 2048 {
					if cap(keySlab)-len(keySlab) < n {
						keySlab = make([]byte, 0, 4096)
					}
					start := len(keySlab)
					keySlab = append(keySlab, record.ID...)
					key = keySlab[start : start+n : start+n]
				} else {
					key = bytes.Clone(record.ID)
				}
			} else {
				key, err = encodePrimaryKey(id)
				if err != nil {
					return false, err
				}
			}
			if err := budget.reserveTargetKey(len(key)); err != nil {
				return false, err
			}
			keys = append(keys, key)
			return true, nil
		})
		if scanErr != nil {
			if decodeFailed && activeDecoder.materializer != nil && attempt < maxBorrowedScanMaterializerRetries {
				fresh, freshErr := newFindDocumentDecoder(col, format)
				if freshErr == nil {
					if refreshedDecoder != nil {
						_ = refreshedDecoder.Close()
					}
					refreshedDecoder = &fresh
					activeDecoder = fresh
					continue
				}
			}
			return nil, false, scanErr
		}
		return keys, truncated, nil
	}
}

type rawBSONSetIncOpKind uint8

const (
	rawBSONOpSet rawBSONSetIncOpKind = iota
	rawBSONOpInc
	rawBSONOpMin
	rawBSONOpMax
	rawBSONOpCurrentDate
	rawBSONOpUnset
)

type rawBSONSetIncField struct {
	key        string
	op         rawBSONSetIncOpKind
	value      bson.RawValue
	incInt64   int64
	incFloat64 float64
	timestamp  bool
}

type rawBSONSetIncPlan struct {
	fields         []rawBSONSetIncField
	fieldIndex     map[string]int
	appendSlack    int
	hasCurrentDate bool
}

type rawBSONSameShapePatch struct {
	offset   int
	fieldIdx int
	valLen   uint8
	valBuf   [8]byte
}

var rawBSONMutatorBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

func getRawBSONMutatorBuf() *[]byte {
	return rawBSONMutatorBufPool.Get().(*[]byte)
}

func putRawBSONMutatorBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > 64*1024 {
		return
	}
	*bp = (*bp)[:0]
	rawBSONMutatorBufPool.Put(bp)
}

func rawBSONMinMaxOperandOK(v bson.RawValue) bool {
	switch v.Type {
	case bson.TypeNull:
		return len(v.Value) == 0
	case bson.TypeBoolean:
		return len(v.Value) == 1
	case bson.TypeInt32:
		return len(v.Value) == 4
	case bson.TypeInt64, bson.TypeDateTime, bson.TypeTimestamp:
		return len(v.Value) == 8
	case bson.TypeDouble:
		if len(v.Value) != 8 {
			return false
		}
		return !math.IsNaN(math.Float64frombits(binary.LittleEndian.Uint64(v.Value[:8])))
	case bson.TypeString:
		_, ok := rawValueStringBytes(v)
		return ok
	case bson.TypeObjectID:
		return len(v.Value) == 12
	default:
		return false
	}
}

func rawBSONIsFastNumber(t bson.Type) bool {
	return t == bson.TypeInt32 || t == bson.TypeInt64 || t == bson.TypeDouble
}

func rawBSONCompareInt64Float64(i int64, f float64, iRaw, fRaw bson.RawValue) int {
	if math.IsInf(f, 1) {
		return -1
	}
	if math.IsInf(f, -1) {
		return 1
	}
	const maxExactInt = int64(1) << 53
	if i >= -maxExactInt && i <= maxExactInt {
		fi := float64(i)
		if fi < f {
			return -1
		}
		if fi > f {
			return 1
		}
		return 0
	}
	return compareRawNumbers(iRaw, fRaw)
}

// rawBSONMinMaxCompare compares opVal against an existing BSON value (curType, curVal)
// using MongoDB BSON comparison order. Returns ok=false for exotic or unsupported
// types (e.g. Decimal128, NaN, arrays, embedded documents) so callers fall back to
// the generic mutation path.
func rawBSONMinMaxCompare(opVal bson.RawValue, curType bson.Type, curVal []byte) (int, bool) {
	switch curType {
	case bson.TypeNull, bson.TypeBoolean, bson.TypeInt32, bson.TypeInt64, bson.TypeDouble,
		bson.TypeString, bson.TypeObjectID, bson.TypeDateTime, bson.TypeTimestamp:
	default:
		return 0, false
	}
	if curType == bson.TypeDouble {
		if len(curVal) != 8 || math.IsNaN(math.Float64frombits(binary.LittleEndian.Uint64(curVal[:8]))) {
			return 0, false
		}
	}
	if rawBSONIsFastNumber(opVal.Type) && rawBSONIsFastNumber(curType) {
		if opVal.Type != bson.TypeDouble && curType != bson.TypeDouble {
			var a, b int64
			if opVal.Type == bson.TypeInt64 {
				a = int64(binary.LittleEndian.Uint64(opVal.Value[:8]))
			} else {
				a = int64(int32(binary.LittleEndian.Uint32(opVal.Value[:4])))
			}
			if curType == bson.TypeInt64 {
				if len(curVal) != 8 {
					return 0, false
				}
				b = int64(binary.LittleEndian.Uint64(curVal[:8]))
			} else {
				if len(curVal) != 4 {
					return 0, false
				}
				b = int64(int32(binary.LittleEndian.Uint32(curVal[:4])))
			}
			return compareInt64(a, b), true
		}
		if opVal.Type == bson.TypeDouble && curType == bson.TypeDouble {
			a := math.Float64frombits(binary.LittleEndian.Uint64(opVal.Value[:8]))
			b := math.Float64frombits(binary.LittleEndian.Uint64(curVal[:8]))
			if a < b {
				return -1, true
			}
			if a > b {
				return 1, true
			}
			return 0, true
		}
		curRaw := bson.RawValue{Type: curType, Value: curVal}
		if opVal.Type == bson.TypeDouble {
			a := math.Float64frombits(binary.LittleEndian.Uint64(opVal.Value[:8]))
			var b int64
			if curType == bson.TypeInt64 {
				if len(curVal) != 8 {
					return 0, false
				}
				b = int64(binary.LittleEndian.Uint64(curVal[:8]))
			} else {
				if len(curVal) != 4 {
					return 0, false
				}
				b = int64(int32(binary.LittleEndian.Uint32(curVal[:4])))
			}
			return -rawBSONCompareInt64Float64(b, a, curRaw, opVal), true
		}
		var a int64
		if opVal.Type == bson.TypeInt64 {
			a = int64(binary.LittleEndian.Uint64(opVal.Value[:8]))
		} else {
			a = int64(int32(binary.LittleEndian.Uint32(opVal.Value[:4])))
		}
		b := math.Float64frombits(binary.LittleEndian.Uint64(curVal[:8]))
		return rawBSONCompareInt64Float64(a, b, opVal, curRaw), true
	}
	if opVal.Type != curType {
		return compareInt(bsonTypeSortRank(opVal.Type), bsonTypeSortRank(curType)), true
	}
	switch curType {
	case bson.TypeNull:
		return 0, true
	case bson.TypeBoolean:
		if len(curVal) != 1 {
			return 0, false
		}
		a := opVal.Value[0] != 0
		b := curVal[0] != 0
		if a == b {
			return 0, true
		}
		if !a {
			return -1, true
		}
		return 1, true
	case bson.TypeString:
		lb, lok := rawValueStringBytes(opVal)
		rb, rok := rawValueStringBytes(bson.RawValue{Type: curType, Value: curVal})
		if !lok || !rok {
			return 0, false
		}
		return bytes.Compare(lb, rb), true
	case bson.TypeObjectID:
		if len(curVal) != 12 {
			return 0, false
		}
		return bytes.Compare(opVal.Value[:12], curVal[:12]), true
	case bson.TypeDateTime:
		if len(curVal) != 8 {
			return 0, false
		}
		a := int64(binary.LittleEndian.Uint64(opVal.Value[:8]))
		b := int64(binary.LittleEndian.Uint64(curVal[:8]))
		return compareInt64(a, b), true
	case bson.TypeTimestamp:
		if len(curVal) != 8 {
			return 0, false
		}
		aT := binary.LittleEndian.Uint32(opVal.Value[4:8])
		bT := binary.LittleEndian.Uint32(curVal[4:8])
		if c := compareUint32(aT, bT); c != 0 {
			return c, true
		}
		aI := binary.LittleEndian.Uint32(opVal.Value[0:4])
		bI := binary.LittleEndian.Uint32(curVal[0:4])
		return compareUint32(aI, bI), true
	default:
		return 0, false
	}
}

func encodeRawBSONCurrentDate(now time.Time, timestamp bool, buf *[8]byte) (bson.Type, []byte) {
	if timestamp {
		binary.LittleEndian.PutUint32(buf[0:4], 1)
		binary.LittleEndian.PutUint32(buf[4:8], uint32(now.Unix()))
		return bson.TypeTimestamp, buf[:8]
	}
	binary.LittleEndian.PutUint64(buf[:8], uint64(bson.NewDateTimeFromTime(now)))
	return bson.TypeDateTime, buf[:8]
}

func isUnconditionalFindPlan(plan findPlan) bool {
	return len(plan.predicates) == 0 && len(plan.orBranches) == 0 && len(plan.norBranches) == 0
}

func mongoFilterUpdateManyCanUseBSONSetBatch(format collections.DocumentFormat, update mongoUpdateItem) bool {
	return format == collections.DocumentFormatBSON &&
		len(update.elemMatchPreds) == 0 &&
		update.pureSet &&
		update.bsonSetFieldsOK &&
		len(update.bsonSetFields) > 0 &&
		!mongoUpdateItemNeedsNestingValidation(update)
}

func bsonTypeSupportsExactByteEquality(t bson.Type) bool {
	switch t {
	case bson.TypeInt32, bson.TypeInt64, bson.TypeString, bson.TypeBoolean,
		bson.TypeObjectID, bson.TypeDateTime, bson.TypeTimestamp:
		return true
	default:
		return false
	}
}

func buildMongoFilterBSONMatchFunc(plan findPlan) func([]byte) (bool, error) {
	if isUnconditionalFindPlan(plan) {
		return nil
	}
	if len(plan.predicates) == 1 && len(plan.orBranches) == 0 && len(plan.norBranches) == 0 {
		pred := plan.predicates[0]
		if !pred.negate && pred.op == findPredicateEq && len(pred.values) == 1 &&
			pred.field != "" && strings.IndexByte(pred.field, '.') < 0 &&
			bsonTypeSupportsExactByteEquality(pred.values[0].Type) {
			field := pred.field
			targetType := pred.values[0].Type
			targetValue := pred.values[0].Value
			return func(stored []byte) (bool, error) {
				if err := validateStoredBSONFrame(stored); err != nil {
					return false, err
				}
				val, ok := lookupTopLevelRawValue(bson.Raw(stored), field)
				if !ok {
					return false, nil
				}
				if val.Type == targetType {
					return bytes.Equal(val.Value, targetValue), nil
				}
				return documentMatchesPlan(wire.Document(stored), plan)
			}
		}
	}
	return func(stored []byte) (bool, error) {
		if err := validateStoredBSONFrame(stored); err != nil {
			return false, err
		}
		return documentMatchesPlan(wire.Document(stored), plan)
	}
}

func buildRawBSONSetIncPlan(update mongoUpdateItem) (rawBSONSetIncPlan, bool) {
	if len(update.elemMatchPreds) != 0 {
		return rawBSONSetIncPlan{}, false
	}
	var fields []rawBSONSetIncField
	appendSlack := 0
	hasCurrentDate := false
	if update.pureSet {
		if !update.bsonSetFieldsOK || len(update.bsonSetFields) == 0 || mongoUpdateItemNeedsNestingValidation(update) {
			return rawBSONSetIncPlan{}, false
		}
		fields = make([]rawBSONSetIncField, 0, len(update.bsonSetFields))
		for _, f := range update.bsonSetFields {
			if f.Key == "" || f.Key == "_id" || strings.Contains(f.Key, ".") {
				return rawBSONSetIncPlan{}, false
			}
			appendSlack += 1 + len(f.Key) + 1 + len(f.Value.Value)
			fields = append(fields, rawBSONSetIncField{
				key:   f.Key,
				op:    rawBSONOpSet,
				value: f.Value,
			})
		}
	} else {
		m := update.mutation
		if len(m.replace) != 0 || len(m.positional) != 0 ||
			len(m.setOnInsert) != 0 ||
			len(m.push) != 0 || len(m.addToSet) != 0 ||
			len(m.mul) != 0 || len(m.rename) != 0 ||
			len(m.pop) != 0 || len(m.pull) != 0 || len(m.pullAll) != 0 {
			return rawBSONSetIncPlan{}, false
		}
		total := len(m.set) + len(m.inc) + len(m.min) + len(m.max) + len(m.currentDate) + len(m.unset)
		if total == 0 {
			return rawBSONSetIncPlan{}, false
		}
		fields = make([]rawBSONSetIncField, 0, total)
		for _, f := range m.set {
			if f.name == "" || f.name == "_id" || strings.Contains(f.name, ".") || !mongoBSONSetFieldFitsResultNesting(f.value) {
				return rawBSONSetIncPlan{}, false
			}
			appendSlack += 1 + len(f.name) + 1 + len(f.value.Value)
			fields = append(fields, rawBSONSetIncField{
				key:   f.name,
				op:    rawBSONOpSet,
				value: f.value,
			})
		}
		for _, f := range m.inc {
			if f.name == "" || f.name == "_id" || strings.Contains(f.name, ".") {
				return rawBSONSetIncPlan{}, false
			}
			var incI64 int64
			var incF64 float64
			switch f.value.Type {
			case bson.TypeInt32:
				n, ok := f.value.Int32OK()
				if !ok {
					return rawBSONSetIncPlan{}, false
				}
				incI64 = int64(n)
				incF64 = float64(n)
			case bson.TypeInt64:
				n, ok := f.value.Int64OK()
				if !ok {
					return rawBSONSetIncPlan{}, false
				}
				incI64 = n
				incF64 = float64(n)
			case bson.TypeDouble:
				d, ok := f.value.DoubleOK()
				if !ok {
					return rawBSONSetIncPlan{}, false
				}
				incF64 = d
			default:
				return rawBSONSetIncPlan{}, false
			}
			appendSlack += 1 + len(f.name) + 1 + 8
			fields = append(fields, rawBSONSetIncField{
				key:        f.name,
				op:         rawBSONOpInc,
				value:      f.value,
				incInt64:   incI64,
				incFloat64: incF64,
			})
		}
		for _, f := range m.min {
			if f.name == "" || f.name == "_id" || strings.Contains(f.name, ".") || !rawBSONMinMaxOperandOK(f.value) {
				return rawBSONSetIncPlan{}, false
			}
			appendSlack += 1 + len(f.name) + 1 + len(f.value.Value)
			fields = append(fields, rawBSONSetIncField{
				key:   f.name,
				op:    rawBSONOpMin,
				value: f.value,
			})
		}
		for _, f := range m.max {
			if f.name == "" || f.name == "_id" || strings.Contains(f.name, ".") || !rawBSONMinMaxOperandOK(f.value) {
				return rawBSONSetIncPlan{}, false
			}
			appendSlack += 1 + len(f.name) + 1 + len(f.value.Value)
			fields = append(fields, rawBSONSetIncField{
				key:   f.name,
				op:    rawBSONOpMax,
				value: f.value,
			})
		}
		for _, f := range m.currentDate {
			if f.name == "" || f.name == "_id" || strings.Contains(f.name, ".") {
				return rawBSONSetIncPlan{}, false
			}
			hasCurrentDate = true
			appendSlack += 1 + len(f.name) + 1 + 8
			fields = append(fields, rawBSONSetIncField{
				key:       f.name,
				op:        rawBSONOpCurrentDate,
				timestamp: f.timestamp,
			})
		}
		for _, name := range m.unset {
			if name == "" || name == "_id" || strings.Contains(name, ".") {
				return rawBSONSetIncPlan{}, false
			}
			fields = append(fields, rawBSONSetIncField{
				key: name,
				op:  rawBSONOpUnset,
			})
		}
	}
	var fieldIndex map[string]int
	if len(fields) > 8 {
		fieldIndex = make(map[string]int, len(fields))
		for i := range fields {
			fieldIndex[fields[i].key] = i
		}
	}
	return rawBSONSetIncPlan{
		fields:         fields,
		fieldIndex:     fieldIndex,
		appendSlack:    appendSlack,
		hasCurrentDate: hasCurrentDate,
	}, true
}

func (p *rawBSONSetIncPlan) lookup(key []byte) int {
	if p.fieldIndex != nil {
		if idx, ok := p.fieldIndex[string(key)]; ok {
			return idx
		}
		return -1
	}
	for i := range p.fields {
		if string(key) == p.fields[i].key {
			return i
		}
	}
	return -1
}

func rawBSONIncrement(curType bson.Type, curVal []byte, f *rawBSONSetIncField, buf *[8]byte) (bson.Type, []byte, bool, error) {
	if curType != bson.TypeInt32 && curType != bson.TypeInt64 && curType != bson.TypeDouble {
		return 0, nil, false, errors.New("Mongo gateway $inc target must be numeric and not null")
	}
	if curType == bson.TypeDouble || f.value.Type == bson.TypeDouble {
		var a float64
		switch curType {
		case bson.TypeDouble:
			a = math.Float64frombits(binary.LittleEndian.Uint64(curVal))
		case bson.TypeInt64:
			a = float64(int64(binary.LittleEndian.Uint64(curVal)))
		default:
			a = float64(int32(binary.LittleEndian.Uint32(curVal)))
		}
		binary.LittleEndian.PutUint64(buf[:8], math.Float64bits(a+f.incFloat64))
		changed := curType != bson.TypeDouble || !bytes.Equal(curVal, buf[:8])
		return bson.TypeDouble, buf[:8], changed, nil
	}
	var a int64
	if curType == bson.TypeInt64 {
		a = int64(binary.LittleEndian.Uint64(curVal))
	} else {
		a = int64(int32(binary.LittleEndian.Uint32(curVal)))
	}
	b := f.incInt64
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, nil, false, errors.New("Mongo gateway $inc overflow")
	}
	sum := a + b
	if curType == bson.TypeInt32 && f.value.Type == bson.TypeInt32 && sum >= math.MinInt32 && sum <= math.MaxInt32 {
		binary.LittleEndian.PutUint32(buf[:4], uint32(int32(sum)))
		changed := !bytes.Equal(curVal, buf[:4])
		return bson.TypeInt32, buf[:4], changed, nil
	}
	binary.LittleEndian.PutUint64(buf[:8], uint64(sum))
	changed := curType != bson.TypeInt64 || !bytes.Equal(curVal, buf[:8])
	return bson.TypeInt64, buf[:8], changed, nil
}

// applyRawBSONSetInc applies a top-level $set/$inc/$min/$max/$currentDate/$unset
// plan directly to a validated raw BSON document without generic bson.D
// decode/marshal overhead. When all modified fields retain their BSON type and
// byte length, it copies stored once and patches the updated value bytes in place.
func applyRawBSONSetInc(stored []byte, plan *rawBSONSetIncPlan) ([]byte, bool, bool, error) {
	return applyRawBSONSetIncInto(nil, stored, plan)
}

func applyRawBSONSetIncInto(dst []byte, stored []byte, plan *rawBSONSetIncPlan) ([]byte, bool, bool, error) {
	size := len(stored)
	var usedInline [8]bool
	var replaceInline [8]bool
	used := usedInline[:]
	replace := replaceInline[:]
	if len(plan.fields) > len(usedInline) {
		used = make([]bool, len(plan.fields))
		replace = make([]bool, len(plan.fields))
	} else {
		used = used[:len(plan.fields)]
		replace = replace[:len(plan.fields)]
	}
	var patchesInline [8]rawBSONSameShapePatch
	patchCount := 0
	sameShape := true
	changed := false
	sawID := false

	var now time.Time
	if plan.hasCurrentDate {
		now = time.Now().UTC()
	}

	rem := stored[4 : size-1]
	for len(rem) > 0 {
		elemStart := size - 1 - len(rem)
		elemType := bson.Type(rem[0])
		afterType := rem[1:]
		nul := bytes.IndexByte(afterType, 0)
		if nul < 0 {
			return nil, false, true, nil
		}
		elemKey := afterType[:nul]
		valRem := afterType[nul+1:]
		vlen, ok := rawBSONValueLenFast(elemType, valRem)
		if !ok {
			return nil, false, true, nil
		}
		valData := valRem[:vlen]
		rem = valRem[vlen:]

		if !sawID && len(elemKey) == 3 && elemKey[0] == '_' && elemKey[1] == 'i' && elemKey[2] == 'd' {
			sawID = true
		}
		fieldIdx := plan.lookup(elemKey)
		if fieldIdx < 0 {
			continue
		}
		used[fieldIdx] = true
		f := &plan.fields[fieldIdx]
		var (
			nextType     bson.Type
			nextVal      []byte
			fieldChanged bool
			valBuf       [8]byte
			useInlineBuf bool
		)
		switch f.op {
		case rawBSONOpSet:
			nextType = f.value.Type
			nextVal = f.value.Value
			fieldChanged = elemType != nextType || !bytes.Equal(valData, nextVal)
			replace[fieldIdx] = fieldChanged
		case rawBSONOpInc:
			var incErr error
			nextType, nextVal, fieldChanged, incErr = rawBSONIncrement(elemType, valData, f, &valBuf)
			if incErr != nil {
				return nil, false, false, incErr
			}
			useInlineBuf = true
			replace[fieldIdx] = fieldChanged
		case rawBSONOpMin, rawBSONOpMax:
			cmp, cmpOK := rawBSONMinMaxCompare(f.value, elemType, valData)
			if !cmpOK {
				return nil, false, true, nil
			}
			shouldReplace := (f.op == rawBSONOpMin && cmp < 0) || (f.op == rawBSONOpMax && cmp > 0)
			if !shouldReplace {
				continue
			}
			nextType = f.value.Type
			nextVal = f.value.Value
			fieldChanged = true
			replace[fieldIdx] = true
		case rawBSONOpCurrentDate:
			nextType, nextVal = encodeRawBSONCurrentDate(now, f.timestamp, &valBuf)
			fieldChanged = elemType != nextType || !bytes.Equal(valData, nextVal)
			useInlineBuf = true
			replace[fieldIdx] = fieldChanged
		case rawBSONOpUnset:
			changed = true
			sameShape = false
			continue
		}
		if !fieldChanged {
			continue
		}
		changed = true
		if sameShape && nextType == elemType && len(nextVal) == len(valData) && patchCount < len(patchesInline) {
			p := rawBSONSameShapePatch{
				offset:   elemStart + 1 + nul + 1,
				fieldIdx: fieldIdx,
			}
			if useInlineBuf {
				p.valLen = uint8(len(nextVal))
				copy(p.valBuf[:], nextVal)
			}
			patchesInline[patchCount] = p
			patchCount++
		} else {
			sameShape = false
		}
	}
	if !sawID {
		return nil, false, true, nil
	}
	hasAppends := false
	for i, u := range used {
		if !u && plan.fields[i].op != rawBSONOpUnset {
			hasAppends = true
			changed = true
			sameShape = false
			break
		}
	}
	if !changed {
		return nil, false, false, nil
	}
	if sameShape {
		var out []byte
		if cap(dst) >= size {
			out = dst[:size]
		} else {
			out = make([]byte, size)
		}
		copy(out, stored)
		for i := 0; i < patchCount; i++ {
			p := &patchesInline[i]
			if p.valLen != 0 {
				copy(out[p.offset:p.offset+int(p.valLen)], p.valBuf[:p.valLen])
			} else {
				v := plan.fields[p.fieldIdx].value.Value
				copy(out[p.offset:p.offset+len(v)], v)
			}
		}
		return out, true, false, nil
	}
	needCap := size + plan.appendSlack
	var out []byte
	if cap(dst) >= needCap {
		out = dst[:4]
	} else {
		out = make([]byte, 4, needCap)
	}
	rem = stored[4 : size-1]
	for len(rem) > 0 {
		elemType := bson.Type(rem[0])
		afterType := rem[1:]
		nul := bytes.IndexByte(afterType, 0)
		elemKey := afterType[:nul]
		valRem := afterType[nul+1:]
		vlen, _ := rawBSONValueLenFast(elemType, valRem)
		elemTotalLen := 1 + nul + 1 + vlen
		elemBytes := rem[:elemTotalLen]
		valData := valRem[:vlen]
		rem = rem[elemTotalLen:]

		fieldIdx := plan.lookup(elemKey)
		if fieldIdx < 0 {
			out = append(out, elemBytes...)
			continue
		}
		f := &plan.fields[fieldIdx]
		switch f.op {
		case rawBSONOpUnset:
			continue
		case rawBSONOpSet:
			out = append(out, byte(f.value.Type))
			out = append(out, elemKey...)
			out = append(out, 0)
			out = append(out, f.value.Value...)
		case rawBSONOpInc:
			var incBuf [8]byte
			nextType, nextVal, _, _ := rawBSONIncrement(elemType, valData, f, &incBuf)
			out = append(out, byte(nextType))
			out = append(out, elemKey...)
			out = append(out, 0)
			out = append(out, nextVal...)
		case rawBSONOpMin, rawBSONOpMax:
			if !replace[fieldIdx] {
				out = append(out, elemBytes...)
				continue
			}
			out = append(out, byte(f.value.Type))
			out = append(out, elemKey...)
			out = append(out, 0)
			out = append(out, f.value.Value...)
		case rawBSONOpCurrentDate:
			var cdBuf [8]byte
			nextType, nextVal := encodeRawBSONCurrentDate(now, f.timestamp, &cdBuf)
			out = append(out, byte(nextType))
			out = append(out, elemKey...)
			out = append(out, 0)
			out = append(out, nextVal...)
		}
	}
	if hasAppends {
		for i := range plan.fields {
			if used[i] {
				continue
			}
			f := &plan.fields[i]
			switch f.op {
			case rawBSONOpUnset:
				continue
			case rawBSONOpCurrentDate:
				var cdBuf [8]byte
				nextType, nextVal := encodeRawBSONCurrentDate(now, f.timestamp, &cdBuf)
				out = append(out, byte(nextType))
				out = append(out, f.key...)
				out = append(out, 0)
				out = append(out, nextVal...)
			default:
				out = append(out, byte(f.value.Type))
				out = append(out, f.key...)
				out = append(out, 0)
				out = append(out, f.value.Value...)
			}
		}
	}
	out = append(out, 0)
	binary.LittleEndian.PutUint32(out[:4], uint32(len(out)))
	return out, true, false, nil
}

type mongoFilterUpdateManyState struct {
	col              *collections.Collection
	format           collections.DocumentFormat
	materializer     *collections.StoredDocumentJSONMaterializer
	update           mongoUpdateItem
	unconditional    bool
	fastPlan         rawBSONSetIncPlan
	hasFastPlan      bool
	chunk            [][]byte
	predicateMatched []bool
}

func (st *mongoFilterUpdateManyState) updateDoc(key []byte, stored []byte, predMatched *bool) ([]byte, bool, error) {
	resetMongoFilterWriteAttempt(predMatched)
	var raw wire.Document
	if st.format == collections.DocumentFormatBSON {
		if err := validateStoredBSONFrame(stored); err != nil {
			return nil, false, err
		}
		raw = wire.Document(stored)
	} else {
		var matchErr error
		raw, matchErr = storedDocumentToBSONWithFormat(st.col, st.format, st.materializer, stored)
		if matchErr != nil {
			return nil, false, matchErr
		}
	}
	if !st.unconditional {
		match, matchErr := documentMatchesPlan(raw, st.update.plan)
		if matchErr != nil || !match {
			return nil, false, matchErr
		}
	}
	*predMatched = true
	if st.hasFastPlan {
		updated, changed, fallback, err := applyRawBSONSetInc(stored, &st.fastPlan)
		if err != nil {
			return nil, false, fmt.Errorf("updates[%d]: %w", st.update.index, err)
		}
		if !fallback {
			return updated, changed, nil
		}
	}
	item := st.update
	item.multi, item.exactID, item.key = false, false, key
	return applyMongoUpdateToStoredDocument(st.col, st.materializer, item, stored)
}

// runMongoFilterUpdateMany selects matching document keys (using a secondary
// index when eligible, or a borrowed collection scan otherwise), then applies
// bounded batched updates that recheck the original predicate inside each
// item's atomic callback. This keeps concurrent predicate drift from mutating a
// document that no longer matches while amortizing commit overhead across
// matched documents.
func (s *Server) runMongoFilterUpdateMany(col *collections.Collection, update mongoUpdateItem) (int32, int32, bool, error) {
	meta := col.MetaView()
	format := meta.Options.DocumentFormat
	limit := s.maxFindScanDocuments()
	if update.budget != nil && mongoWriteScanLookahead(update.budget.examinedRemaining) < limit {
		limit = mongoWriteScanLookahead(update.budget.examinedRemaining)
	}
	keys, usedIndex, truncated, err := s.selectMongoFilterWriteKeysIndexed(col, meta, update.plan, update.budget, limit)
	if err != nil {
		return 0, 0, false, err
	}
	if !usedIndex {
		keys, truncated, err = s.selectMongoFilterWriteKeysBorrowedScan(col, format, update.plan, update.budget, limit)
		if err != nil {
			return 0, 0, false, err
		}
	}
	if truncated {
		return 0, 0, false, fmt.Errorf("Mongo gateway multi update requires a bounded scan and exceeded %d documents", s.maxFindScanDocuments())
	}
	if len(keys) == 0 {
		return 0, 0, false, nil
	}
	// Sort selected primary keys in ascending byte order before chunking so
	// grouped-frame value-log reads and B-tree leaf lookups execute sequentially
	// instead of scattering across primary-key space (common after secondary
	// index range/$in scans).
	if len(keys) > 1 && !slices.IsSortedFunc(keys, bytes.Compare) {
		slices.SortFunc(keys, bytes.Compare)
	}
	if s.filterWriteSelectedHook != nil {
		s.filterWriteSelectedHook()
	}
	var (
		materializer     *collections.StoredDocumentJSONMaterializer
		materializerInit bool
	)
	ensureMaterializer := func() error {
		if materializerInit {
			return nil
		}
		var matErr error
		materializer, matErr = storedDocumentMaterializerForCollection(col)
		if matErr != nil {
			return matErr
		}
		materializerInit = true
		return nil
	}
	defer func() {
		if materializer != nil {
			_ = materializer.Close()
		}
	}()

	var fastPlan rawBSONSetIncPlan
	hasFastPlan := false
	if format == collections.DocumentFormatBSON {
		fastPlan, hasFastPlan = buildRawBSONSetIncPlan(update)
	}
	chunkCap := min(len(keys), mongoFilterUpdateManyChunkSize)
	scratch := mongoFilterUpdateManyScratchPool.Get().(*mongoFilterUpdateManyBatchScratch)
	usedChunkItems := 0
	usedBSONSetItems := 0
	defer func() {
		scratch.resetForPool(usedChunkItems, usedBSONSetItems)
		mongoFilterUpdateManyScratchPool.Put(scratch)
	}()
	state := &scratch.state
	state.col = col
	state.format = format
	state.materializer = nil
	state.update = update
	state.unconditional = isUnconditionalFindPlan(update.plan)
	state.fastPlan = fastPlan
	state.hasFastPlan = hasFastPlan

	var matched, modified int32
	runSequentialChunk := func(chunk [][]byte) error {
		if matErr := ensureMaterializer(); matErr != nil {
			return matErr
		}
		state.materializer = materializer
		for _, key := range chunk {
			if deadlineErr := update.budget.checkDeadline(); deadlineErr != nil {
				return deadlineErr
			}
			predMatched := false
			matchedOne, modifiedOne, seqErr := col.Update(key, func(stored []byte) ([]byte, bool, error) {
				return state.updateDoc(key, stored, &predMatched)
			})
			if seqErr != nil {
				return seqErr
			}
			reconcileMongoFilterWriteOutcome(&predMatched, matchedOne)
			if predMatched {
				matched++
			}
			if modifiedOne {
				modified++
			}
		}
		return nil
	}

	chunkSize := chunkCap
	if chunkSize < 1 {
		chunkSize = 1
	}

	if mongoFilterUpdateManyCanUseBSONSetBatch(format, update) {
		if bsonSetSpec, specErr := collections.PrepareBSONSetUpdateSpec(update.bsonSetFields); specErr == nil {
			matchFn := buildMongoFilterBSONMatchFunc(update.plan)
			scratch.ensureBSONSetCap(chunkCap)
			bsonSetItems := scratch.bsonSetItems
			for offset := 0; offset < len(keys); {
				if err := update.budget.checkDeadline(); err != nil {
					return matched, modified, false, err
				}
				n := min(chunkSize, len(keys)-offset)
				chunk := keys[offset : offset+n]
				if n > usedBSONSetItems {
					usedBSONSetItems = n
				}
				for i, key := range chunk {
					bsonSetItems[i] = collections.BSONSetUpdateBatchItem{
						DocumentID: key,
						Fields:     update.bsonSetFields,
						Spec:       bsonSetSpec,
						Match:      matchFn,
					}
				}
				var (
					results  []collections.UpdateBatchResult
					batched  bool
					batchErr error
				)
				if mongoFilterUpdateManyChunkHook != nil {
					batchErr = mongoFilterUpdateManyChunkHook(n, true)
				}
				if batchErr == nil {
					results, batched, batchErr = col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(bsonSetItems[:n])
				}
				if !batched && batchErr == nil {
					if seqErr := runSequentialChunk(chunk); seqErr != nil {
						return matched, modified, false, seqErr
					}
					offset += n
					continue
				}
				if batchErr != nil {
					journalCompleted := update.budget != nil && update.budget.journal != nil && update.budget.journal.completion.Selected()
					preCommit := !journalCompleted && !errors.Is(batchErr, collections.ErrCommitAmbiguous) && !backenddb.CommitPublicationAccepted(batchErr)
					if n > 1 && preCommit && errors.Is(batchErr, memtable.ErrCOWCapacity) {
						// COW memory budget rejected this chunk size pre-commit.
						// Halve the active chunk size and retry from the same
						// offset so large batches adapt cleanly without dropping
						// straight to 1-doc-per-fsync sequential fallback.
						chunkSize = max(n/2, 1)
						continue
					}
					if n > 1 && preCommit {
						if seqErr := runSequentialChunk(chunk); seqErr != nil {
							return matched, modified, false, seqErr
						}
						offset += n
						continue
					}
					return matched, modified, false, batchErr
				}
				for _, res := range results {
					if res.Matched {
						matched++
					}
					if res.Modified {
						modified++
					}
				}
				offset += n
			}
			return matched, modified, false, nil
		}
	}

	if err := ensureMaterializer(); err != nil {
		return matched, modified, false, err
	}
	state.materializer = materializer
	scratch.ensureCap(chunkCap)
	chunkItems := scratch.chunkItems
	for offset := 0; offset < len(keys); {
		if err := update.budget.checkDeadline(); err != nil {
			return matched, modified, false, err
		}
		n := min(chunkSize, len(keys)-offset)
		chunk := keys[offset : offset+n]
		if n > usedChunkItems {
			usedChunkItems = n
		}
		state.chunk = chunk
		clear(state.predicateMatched[:n])
		for i, key := range chunk {
			chunkItems[i].DocumentID = key
		}

		var (
			results []collections.UpdateBatchResult
			batched bool
		)
		if mongoFilterUpdateManyChunkHook != nil {
			err = mongoFilterUpdateManyChunkHook(n, false)
		} else {
			err = nil
		}
		if err == nil {
			results, batched, err = col.UpdateBatchIfNoSecondaryUniqueIndexChanges(chunkItems[:n])
		}
		if !batched && err == nil {
			// Secondary unique index values changed in this chunk. Use
			// sequential conditional updates rather than UpdateBatch so a
			// unique key shift (e.g. doc1 x:1->2 while doc2 still holds x:2)
			// preserves sequential duplicate-key semantics.
			if seqErr := runSequentialChunk(chunk); seqErr != nil {
				return matched, modified, false, seqErr
			}
			offset += n
			continue
		}
		if err != nil {
			// The batch API aborts the entire chunk pre-commit on a callback or
			// constraint error. When the error is known to be pre-commit and
			// the chunk has multiple keys:
			//  - On memtable.ErrCOWCapacity, halve chunkSize and retry from the
			//    same offset so tight COW budgets degrade gracefully.
			//  - On other pre-commit errors, fall back to sequential conditional
			//    updates so earlier matching documents in the chunk still apply
			//    and matched/modified counts match sequential semantics.
			journalCompleted := update.budget != nil && update.budget.journal != nil && update.budget.journal.completion.Selected()
			preCommit := !journalCompleted && !errors.Is(err, collections.ErrCommitAmbiguous) && !backenddb.CommitPublicationAccepted(err)
			if n > 1 && preCommit && errors.Is(err, memtable.ErrCOWCapacity) {
				chunkSize = max(n/2, 1)
				continue
			}
			if n > 1 && preCommit {
				if seqErr := runSequentialChunk(chunk); seqErr != nil {
					return matched, modified, false, seqErr
				}
				offset += n
				continue
			}
			return matched, modified, false, err
		}
		for i, res := range results {
			reconcileMongoFilterWriteOutcome(&state.predicateMatched[i], res.Matched)
			if state.predicateMatched[i] {
				matched++
			}
			if res.Modified {
				modified++
			}
		}
		offset += n
	}
	return matched, modified, false, nil
}

func (s *Server) deleteMongoFilterMany(col *collections.Collection, plan findPlan, budget *mongoWriteBudget) (int32, error) {
	materializer, err := storedDocumentMaterializerForCollection(col)
	if err != nil {
		return 0, err
	}
	defer materializer.Close()
	keys := make([][]byte, 0)
	limit := s.maxFindScanDocuments()
	if budget != nil && mongoWriteScanLookahead(budget.examinedRemaining) < limit {
		limit = mongoWriteScanLookahead(budget.examinedRemaining)
	}
	truncated, err := col.ScanDocumentsFunc(limit, func(record collections.DocumentRecord) (bool, error) {
		if err := budget.charge(); err != nil {
			return false, err
		}
		doc, err := storedDocumentToBSON(col, materializer, record.Document)
		if err != nil {
			return false, err
		}
		match, err := documentMatchesPlan(doc, plan)
		if err != nil || !match {
			return err == nil, err
		}
		id := bson.Raw(doc).Lookup("_id")
		if id.IsZero() {
			return false, errors.New("Mongo gateway selected document has no _id")
		}
		key, err := encodePrimaryKey(id)
		if err != nil {
			return false, err
		}
		if err := budget.reserveTargetKey(len(key)); err != nil {
			return false, err
		}
		keys = append(keys, key)
		return true, nil
	})
	if err != nil {
		return 0, err
	}
	if truncated {
		return 0, fmt.Errorf("Mongo gateway multi delete requires a bounded scan and exceeded %d documents", s.maxFindScanDocuments())
	}
	var deleted int32
	if s.filterWriteSelectedHook != nil && len(keys) != 0 {
		s.filterWriteSelectedHook()
	}
	for _, key := range keys {
		if err := budget.checkDeadline(); err != nil {
			return deleted, err
		}
		matched, err := col.DeleteDocumentIf(key, func(stored []byte) (bool, error) {
			return mongoStoredDocumentMatchesPlan(col, materializer, stored, plan)
		})
		if err != nil {
			return deleted, err
		}
		if matched {
			deleted++
		}
	}
	return deleted, nil
}

func (s *Server) deleteMongoFilterOne(col *collections.Collection, plan findPlan) (bool, error) {
	return s.deleteMongoFilterOneWithBudget(col, plan, nil)
}

func (s *Server) deleteMongoFilterOneWithBudget(col *collections.Collection, plan findPlan, budget *mongoWriteBudget) (bool, error) {
	for attempt := 0; attempt < mongoFilterWriteMaxAttempts; attempt++ {
		key, found, err := s.selectMongoFilterWriteKeyWithBudget(col, plan, budget)
		if err != nil || !found {
			return false, err
		}
		if s.filterWriteSelectedHook != nil {
			s.filterWriteSelectedHook()
		}
		// Do not let a selected-key retry mutate after the command deadline.
		if err := budget.checkDeadline(); err != nil {
			return false, err
		}
		materializer, err := storedDocumentMaterializerForCollection(col)
		if err != nil {
			return false, err
		}
		if s.filterWriteAfterMaterializerHook != nil {
			s.filterWriteAfterMaterializerHook()
		}
		// See update-one: snapshot/materializer setup itself is interruptible
		// work and must not let the following DeleteDocumentIf enter expired.
		if err := budget.checkDeadline(); err != nil {
			_ = materializer.Close()
			return false, err
		}
		predicateMatched := false
		deleted, err := col.DeleteDocumentIf(key, func(stored []byte) (bool, error) {
			resetMongoFilterWriteAttempt(&predicateMatched)
			match, err := mongoStoredDocumentMatchesPlan(col, materializer, stored, plan)
			predicateMatched = match
			return match, err
		})
		_ = materializer.Close()
		reconcileMongoFilterWriteOutcome(&predicateMatched, deleted)
		if err != nil || predicateMatched {
			return deleted, err
		}
	}
	return false, fmt.Errorf("Mongo gateway filter delete exceeded %d predicate-drift retries", mongoFilterWriteMaxAttempts)
}

func sortHasDottedTerm(sortSpec findSort) bool {
	for _, term := range findSortTerms(sortSpec) {
		if strings.Contains(term.field, ".") {
			return true
		}
	}
	return false
}

func validateFindSortDocument(doc wire.Document, sortSpec findSort) error {
	for _, term := range findSortTerms(sortSpec) {
		if !strings.Contains(term.field, ".") {
			continue
		}
		if documentPathContainsArray(doc, term.field) {
			return fmt.Errorf("Mongo gateway dotted sort does not support array path %q", term.field)
		}
	}
	return nil
}

type simpleSortCandidate struct {
	typ      bson.Type
	inline   bool
	intVal   int64
	floatVal float64
	bytesVal []byte
}

func (c *simpleSortCandidate) set(v bson.RawValue) {
	c.typ = v.Type
	switch v.Type {
	case bson.TypeInt32:
		if len(v.Value) == 4 {
			c.inline = true
			c.intVal = int64(int32(binary.LittleEndian.Uint32(v.Value)))
			return
		}
	case bson.TypeInt64, bson.TypeDateTime:
		if len(v.Value) == 8 {
			c.inline = true
			c.intVal = int64(binary.LittleEndian.Uint64(v.Value))
			return
		}
	case bson.TypeDouble:
		if len(v.Value) == 8 {
			c.inline = true
			c.floatVal = math.Float64frombits(binary.LittleEndian.Uint64(v.Value))
			return
		}
	case bson.TypeBoolean:
		if len(v.Value) == 1 {
			c.inline = true
			c.intVal = int64(v.Value[0])
			return
		}
	case bson.TypeNull:
		c.inline = true
		return
	}
	c.inline = false
	c.bytesVal = append(c.bytesVal[:0], v.Value...)
}

func (c *simpleSortCandidate) rawValue(scratch *[8]byte) bson.RawValue {
	if c.inline {
		switch c.typ {
		case bson.TypeInt32:
			binary.LittleEndian.PutUint32(scratch[:4], uint32(int32(c.intVal)))
			return bson.RawValue{Type: bson.TypeInt32, Value: scratch[:4]}
		case bson.TypeInt64, bson.TypeDateTime:
			binary.LittleEndian.PutUint64(scratch[:8], uint64(c.intVal))
			return bson.RawValue{Type: c.typ, Value: scratch[:8]}
		case bson.TypeDouble:
			binary.LittleEndian.PutUint64(scratch[:8], math.Float64bits(c.floatVal))
			return bson.RawValue{Type: bson.TypeDouble, Value: scratch[:8]}
		case bson.TypeBoolean:
			scratch[0] = byte(c.intVal)
			return bson.RawValue{Type: bson.TypeBoolean, Value: scratch[:1]}
		case bson.TypeNull:
			return bson.RawValue{Type: bson.TypeNull}
		}
	}
	return bson.RawValue{Type: c.typ, Value: c.bytesVal}
}

func compareSimpleSortValue(v bson.RawValue, best *simpleSortCandidate) int {
	vt := v.Type
	bt := best.typ
	if (vt == bson.TypeInt32 || vt == bson.TypeInt64) && (bt == bson.TypeInt32 || bt == bson.TypeInt64) && best.inline {
		var lv int64
		if vt == bson.TypeInt32 {
			if len(v.Value) != 4 {
				goto slow
			}
			lv = int64(int32(binary.LittleEndian.Uint32(v.Value)))
		} else {
			if len(v.Value) != 8 {
				goto slow
			}
			lv = int64(binary.LittleEndian.Uint64(v.Value))
		}
		if lv < best.intVal {
			return -1
		}
		if lv > best.intVal {
			return 1
		}
		return 0
	}
	if vt == bson.TypeDouble && bt == bson.TypeDouble && best.inline && len(v.Value) == 8 {
		lf := math.Float64frombits(binary.LittleEndian.Uint64(v.Value))
		rf := best.floatVal
		if !math.IsNaN(lf) && !math.IsNaN(rf) {
			if lf < rf {
				return -1
			}
			if lf > rf {
				return 1
			}
			return 0
		}
	}
	if (vt == bson.TypeInt32 || vt == bson.TypeInt64) && bt == bson.TypeDouble && best.inline {
		var lv int64
		if vt == bson.TypeInt32 {
			if len(v.Value) != 4 {
				goto slow
			}
			lv = int64(int32(binary.LittleEndian.Uint32(v.Value)))
		} else {
			if len(v.Value) != 8 {
				goto slow
			}
			lv = int64(binary.LittleEndian.Uint64(v.Value))
		}
		if !math.IsNaN(best.floatVal) {
			var scratch [8]byte
			return rawBSONCompareInt64Float64(lv, best.floatVal, v, best.rawValue(&scratch))
		}
	}
	if vt == bson.TypeDouble && (bt == bson.TypeInt32 || bt == bson.TypeInt64) && best.inline && len(v.Value) == 8 {
		lf := math.Float64frombits(binary.LittleEndian.Uint64(v.Value))
		if !math.IsNaN(lf) {
			var scratch [8]byte
			return -rawBSONCompareInt64Float64(best.intVal, lf, best.rawValue(&scratch), v)
		}
	}
	if vt == bson.TypeString && bt == bson.TypeString {
		if lb, lok := rawValueStringBytes(v); lok {
			if rb, rok := rawValueStringBytes(bson.RawValue{Type: bson.TypeString, Value: best.bytesVal}); rok {
				return bytes.Compare(lb, rb)
			}
		}
	}
	if vt == bson.TypeDateTime && bt == bson.TypeDateTime && best.inline && len(v.Value) == 8 {
		lv := int64(binary.LittleEndian.Uint64(v.Value))
		if lv < best.intVal {
			return -1
		}
		if lv > best.intVal {
			return 1
		}
		return 0
	}
	if vt == bson.TypeBoolean && bt == bson.TypeBoolean && best.inline && len(v.Value) == 1 {
		lv := int64(v.Value[0])
		if lv < best.intVal {
			return -1
		}
		if lv > best.intVal {
			return 1
		}
		return 0
	}
	if vt == bson.TypeNull && bt == bson.TypeNull {
		return 0
	}
slow:
	var scratch [8]byte
	return compareRawValues(v, best.rawValue(&scratch))
}

func compareCandidateRecordID(recordID, doc, bestID []byte, bestIDVal bson.RawValue) int {
	var leftID, rightID bson.RawValue
	if len(recordID) >= 2 && recordID[0] == primaryKeyPrefixBSONValue {
		leftID = bson.RawValue{Type: bson.Type(recordID[1]), Value: recordID[2:]}
	} else if v, ok := lookupTopLevelRawValue(doc, "_id"); ok {
		leftID = v
	} else {
		leftID = bson.RawValue{Type: bson.TypeNull}
	}
	if len(bestID) >= 2 && bestID[0] == primaryKeyPrefixBSONValue {
		rightID = bson.RawValue{Type: bson.Type(bestID[1]), Value: bestID[2:]}
	} else if !bestIDVal.IsZero() {
		rightID = bestIDVal
	} else {
		rightID = bson.RawValue{Type: bson.TypeNull}
	}
	return compareRawValues(leftID, rightID)
}

// selectFindAndModifyCandidateKey returns the primary key of the single winning
// document for findAndModify (update or remove), avoiding full-collection slice
// allocation and sorting when no secondary filter index forces a fallback.
func (s *Server) selectFindAndModifyCandidateKey(col *collections.Collection, plan findPlan) ([]byte, bool, error) {
	plan.limit = 1
	meta := col.MetaView()
	format := meta.Options.DocumentFormat
	hasSort := plan.sort.field != "" || len(plan.sort.terms) > 0

	// Fast path for single exact _id equality predicate (sorted or unsorted).
	if len(plan.orBranches) == 0 && len(plan.norBranches) == 0 {
		if pred, ok := primaryCandidatePredicate(plan.predicates); ok && pred.op == findPredicateEq && len(pred.values) == 1 {
			key, err := encodePrimaryKey(pred.values[0])
			if err != nil {
				return nil, false, err
			}
			stored, err := col.Get(key)
			if err != nil || len(stored) == 0 {
				return nil, false, err
			}
			decoder, err := newFindDocumentDecoder(col, format)
			if err != nil {
				return nil, false, err
			}
			doc, err := decoder.decode(stored)
			_ = decoder.Close()
			if err != nil {
				return nil, false, err
			}
			match, err := documentMatchesPlan(doc, plan)
			if err != nil || !match {
				return nil, false, err
			}
			if hasSort && sortHasDottedTerm(plan.sort) {
				if err := validateFindSortDocument(doc, plan.sort); err != nil {
					return nil, false, err
				}
			}
			return key, true, nil
		}
	}

	// Indexed fast path: when a compound or single-field BSON-v2 index
	// satisfies the filter (and sort order, when sorted) with no residual
	// filters, fetch only the single winning primary key directly from the
	// index.
	if len(plan.orBranches) == 0 && len(plan.norBranches) == 0 && len(meta.Indexes) > 0 {
		if candidate, ok := compoundIndexPlanFor(meta, plan); ok && compoundPlanPaginationSafe(candidate, plan) && len(candidate.prefixChoices) <= 1 {
			ids, _, used, err := s.compoundIndexPlanIDsForCandidate(col, plan, candidate)
			if err != nil {
				return nil, false, err
			}
			if used {
				if len(ids) == 0 {
					return nil, false, nil
				}
				if hasSort && sortHasDottedTerm(plan.sort) {
					stored, getErr := col.Get(ids[0])
					if getErr != nil {
						return nil, false, getErr
					}
					if len(stored) > 0 {
						decoder, decErr := newFindDocumentDecoder(col, format)
						if decErr != nil {
							return nil, false, decErr
						}
						doc, decErr := decoder.decode(stored)
						_ = decoder.Close()
						if decErr != nil {
							return nil, false, decErr
						}
						if err := validateFindSortDocument(doc, plan.sort); err != nil {
							return nil, false, err
						}
					}
				}
				return ids[0], true, nil
			}
		}
	}

	// If a secondary filter index or $or index union applies, delegate to
	// executeFind(limit: 1) so selective indexes are preserved for both sorted
	// and unsorted findAndModify commands (including when the matching document
	// lies beyond MaxFindScanDocuments in collection order).
	useIndexedExecuteFind := len(plan.predicates) > 0 && findPlanHasDirectCandidate(meta, plan.predicates)
	if !useIndexedExecuteFind && len(plan.orBranches) > 0 {
		if _, ok, err := planOrUnion(meta, plan); err == nil && ok {
			useIndexedExecuteFind = true
		}
	}
	if useIndexedExecuteFind {
		res, err := s.executeFind(col, plan)
		if err != nil {
			return nil, false, err
		}
		if len(res.docs) == 0 {
			return nil, false, nil
		}
		id := bson.Raw(res.docs[0]).Lookup("_id")
		if id.IsZero() {
			return nil, false, errors.New("Mongo gateway selected document has no _id")
		}
		key, err := encodePrimaryKey(id)
		if err != nil {
			return nil, false, err
		}
		return key, true, nil
	}

	if !hasSort {
		return s.selectMongoFilterWriteKey(col, plan)
	}

	// Unindexed streaming top-1 borrowed scan: avoids cloning all documents into
	// a slice and avoids O(N log N) sorting.
	maxDocuments := s.maxFindScanDocuments()
	unconditional := isUnconditionalFindPlan(plan)
	isBSON := format == collections.DocumentFormatBSON
	hasBoolBranches := len(plan.orBranches) > 0 || len(plan.norBranches) > 0
	hasDottedSort := sortHasDottedTerm(plan.sort)
	simpleSingleSort := !hasDottedSort && len(plan.sort.terms) <= 1 && plan.sort.field != ""
	simpleSortField := plan.sort.field
	simpleSortDesc := plan.sort.desc

	if isBSON && unconditional && simpleSingleSort {
		var (
			bestIDArr [32]byte
			bestID    = bestIDArr[:0]
			bestIDVal bson.RawValue
			bestIDBuf []byte
			bestSort  simpleSortCandidate
			hasBest   bool
		)
		truncated, scanErr := col.ScanBorrowedDocumentsFunc(maxDocuments, func(record collections.BorrowedDocumentRecord) (bool, error) {
			v, ok := lookupTopLevelRawValue(record.Document, simpleSortField)
			if !ok {
				v = bson.RawValue{Type: bson.TypeNull}
			}
			if !hasBest {
				bestID = append(bestID[:0], record.ID...)
				if len(record.ID) < 2 || record.ID[0] != primaryKeyPrefixBSONValue {
					if idVal, idOK := lookupTopLevelRawValue(record.Document, "_id"); idOK {
						bestIDBuf = append(bestIDBuf[:0], idVal.Value...)
						bestIDVal = bson.RawValue{Type: idVal.Type, Value: bestIDBuf}
					} else {
						bestIDVal = bson.RawValue{}
					}
				}
				bestSort.set(v)
				hasBest = true
				return true, nil
			}
			cmp := compareSimpleSortValue(v, &bestSort)
			if simpleSortDesc {
				cmp = -cmp
			}
			if cmp == 0 {
				cmp = compareCandidateRecordID(record.ID, record.Document, bestID, bestIDVal)
			}
			if cmp < 0 {
				bestID = append(bestID[:0], record.ID...)
				if len(record.ID) < 2 || record.ID[0] != primaryKeyPrefixBSONValue {
					if idVal, idOK := lookupTopLevelRawValue(record.Document, "_id"); idOK {
						bestIDBuf = append(bestIDBuf[:0], idVal.Value...)
						bestIDVal = bson.RawValue{Type: idVal.Type, Value: bestIDBuf}
					} else {
						bestIDVal = bson.RawValue{}
					}
				}
				bestSort.set(v)
			}
			return true, nil
		})
		if scanErr != nil {
			return nil, false, scanErr
		}
		if truncated {
			return nil, false, fmt.Errorf("%w: Mongo gateway find requires a bounded scan and exceeded %d documents", errMongoFindScanCapExceeded, maxDocuments)
		}
		if !hasBest {
			return nil, false, nil
		}
		if len(bestID) == 0 {
			if bestIDVal.IsZero() {
				return nil, false, errors.New("Mongo gateway selected document has no _id")
			}
			key, err := encodePrimaryKey(bestIDVal)
			if err != nil {
				return nil, false, err
			}
			return key, true, nil
		}
		return bytes.Clone(bestID), true, nil
	}

	var (
		activeDecoder    findDocumentDecoder
		refreshedDecoder *findDocumentDecoder
	)
	if !isBSON {
		decoder, err := newFindDocumentDecoder(col, format)
		if err != nil {
			return nil, false, err
		}
		defer func() { _ = decoder.Close() }()
		activeDecoder = decoder
		defer func() {
			if refreshedDecoder != nil {
				_ = refreshedDecoder.Close()
			}
		}()
	}

	var (
		bestID    []byte
		bestIDVal bson.RawValue
		bestIDBuf []byte
		bestDoc   wire.Document
		bestSort  simpleSortCandidate
		hasBest   bool
	)
	for attempt := 0; ; attempt++ {
		bestID = bestID[:0]
		bestIDVal = bson.RawValue{}
		bestIDBuf = bestIDBuf[:0]
		bestDoc = bestDoc[:0]
		bestSort = simpleSortCandidate{}
		hasBest = false
		decodeFailed := false
		truncated, scanErr := col.ScanBorrowedDocumentsFunc(maxDocuments, func(record collections.BorrowedDocumentRecord) (bool, error) {
			var (
				doc   wire.Document
				match bool
				ok    bool
				err   error
			)
			if unconditional {
				if isBSON {
					doc = wire.Document(record.Document)
				} else {
					doc, err = activeDecoder.decodeBorrowed(record.Document)
					if err != nil {
						decodeFailed = true
						return false, err
					}
				}
			} else {
				if !hasBoolBranches {
					match, ok, err = storedDocumentMatchesPredicatesForFormat(format, record.Document, plan.predicates)
					if err != nil {
						return false, err
					}
					if ok && !match {
						return true, nil
					}
				}
				if !ok || hasBoolBranches {
					if isBSON {
						doc = wire.Document(record.Document)
					} else {
						doc, err = activeDecoder.decodeBorrowed(record.Document)
						if err != nil {
							decodeFailed = true
							return false, err
						}
					}
					match, err = documentMatchesPlan(doc, plan)
					if err != nil || !match {
						return err == nil, err
					}
				} else if isBSON {
					doc = wire.Document(record.Document)
				} else {
					doc, err = activeDecoder.decodeBorrowed(record.Document)
					if err != nil {
						decodeFailed = true
						return false, err
					}
				}
			}
			if hasDottedSort {
				if err := validateFindSortDocument(doc, plan.sort); err != nil {
					return false, err
				}
			}
			if simpleSingleSort {
				v, vOK := lookupTopLevelRawValue(doc, simpleSortField)
				if !vOK {
					v = bson.RawValue{Type: bson.TypeNull}
				}
				if !hasBest {
					bestID = append(bestID[:0], record.ID...)
					if len(record.ID) < 2 || record.ID[0] != primaryKeyPrefixBSONValue {
						if idVal, idOK := lookupTopLevelRawValue(doc, "_id"); idOK {
							bestIDBuf = append(bestIDBuf[:0], idVal.Value...)
							bestIDVal = bson.RawValue{Type: idVal.Type, Value: bestIDBuf}
						} else {
							bestIDVal = bson.RawValue{}
						}
					}
					bestSort.set(v)
					hasBest = true
					return true, nil
				}
				cmp := compareSimpleSortValue(v, &bestSort)
				if simpleSortDesc {
					cmp = -cmp
				}
				if cmp == 0 {
					cmp = compareCandidateRecordID(record.ID, doc, bestID, bestIDVal)
				}
				if cmp < 0 {
					bestID = append(bestID[:0], record.ID...)
					if len(record.ID) < 2 || record.ID[0] != primaryKeyPrefixBSONValue {
						if idVal, idOK := lookupTopLevelRawValue(doc, "_id"); idOK {
							bestIDBuf = append(bestIDBuf[:0], idVal.Value...)
							bestIDVal = bson.RawValue{Type: idVal.Type, Value: bestIDBuf}
						} else {
							bestIDVal = bson.RawValue{}
						}
					}
					bestSort.set(v)
				}
				return true, nil
			}
			if !hasBest {
				bestDoc = append(bestDoc[:0], doc...)
				bestID = append(bestID[:0], record.ID...)
				hasBest = true
				return true, nil
			}
			if compareDocumentsForFindSort(doc, bestDoc, plan.sort) < 0 {
				bestDoc = append(bestDoc[:0], doc...)
				bestID = append(bestID[:0], record.ID...)
			}
			return true, nil
		})
		if scanErr != nil {
			if decodeFailed && activeDecoder.materializer != nil && attempt < maxBorrowedScanMaterializerRetries {
				fresh, freshErr := newFindDocumentDecoder(col, format)
				if freshErr == nil {
					if refreshedDecoder != nil {
						_ = refreshedDecoder.Close()
					}
					refreshedDecoder = &fresh
					activeDecoder = fresh
					continue
				}
			}
			return nil, false, scanErr
		}
		if truncated {
			return nil, false, fmt.Errorf("%w: Mongo gateway find requires a bounded scan and exceeded %d documents", errMongoFindScanCapExceeded, maxDocuments)
		}
		if !hasBest {
			return nil, false, nil
		}
		if len(bestID) == 0 {
			var id bson.RawValue
			if simpleSingleSort {
				id = bestIDVal
			} else {
				id = bson.Raw(bestDoc).Lookup("_id")
			}
			if id.IsZero() {
				return nil, false, errors.New("Mongo gateway selected document has no _id")
			}
			key, err := encodePrimaryKey(id)
			if err != nil {
				return nil, false, err
			}
			return key, true, nil
		}
		return bestID, true, nil
	}
}

func (s *Server) findAndModifyFilterExisting(col *collections.Collection, item mongoUpdateItem, newImage bool, projection compiledProjection, maxResponseLen int32) (before, after wire.Document, matched bool, err error) {
	hasSort := item.plan.sort.field != "" || len(item.plan.sort.terms) > 0
	var sortPlan findPlan
	if hasSort {
		sortPlan = finalizeFindPlan(findPlan{
			predicates:  item.plan.predicates,
			orBranches:  item.plan.orBranches,
			norBranches: item.plan.norBranches,
			sort:        item.plan.sort,
			limit:       1,
		})
	}
	format := col.MetaView().Options.DocumentFormat
	for attempt := 0; attempt < mongoFilterWriteMaxAttempts; attempt++ {
		var (
			key   []byte
			found bool
		)
		if hasSort {
			key, found, err = s.selectFindAndModifyCandidateKey(col, sortPlan)
		} else {
			key, found, err = s.selectMongoFilterWriteKey(col, item.plan)
		}
		if err != nil || !found {
			return nil, nil, false, err
		}
		if s.filterWriteSelectedHook != nil {
			s.filterWriteSelectedHook()
		}
		item.key = key
		decoder, err := newFindDocumentDecoder(col, format)
		if err != nil {
			return nil, nil, false, err
		}
		predicateMatched := false
		matched, _, err = col.Update(key, func(stored []byte) ([]byte, bool, error) {
			resetMongoFindAndModifyAttempt(&predicateMatched, &before, &after)
			raw, err := decoder.decode(stored)
			if err != nil {
				return nil, false, err
			}
			match, err := documentMatchesPlan(raw, item.plan)
			if err != nil || !match {
				return nil, false, err
			}
			predicateMatched, before = true, append(before[:0], raw...)
			var updated wire.Document
			var changed bool
			if item.pureSet && normalizedMongoUpdateDocumentFormat(col) == collections.DocumentFormatBSON && item.bsonSetFieldsOK {
				updated, changed, err = applyBSONSetUpdate(raw, item.bsonSetFields)
			} else if item.pureSet {
				updated, changed, err = applySetUpdate(raw, item.updateDoc)
			} else {
				updated, changed, err = applyMongoMutationWithContext(raw, item.mutation, false, item.plan, item.elemMatchPreds)
			}
			if err != nil {
				return nil, false, err
			}
			updatedKey, encoded, err := prepareInsertDocument(updated, format)
			if err != nil {
				return nil, false, err
			}
			if !bytes.Equal(updatedKey, key) {
				return nil, false, errors.New("Mongo gateway update cannot modify _id")
			}
			after = append(after[:0], updated...)
			value := before
			if newImage {
				value = after
			}
			// Keep response admission in this conditional callback. In particular,
			// dotted projection can reject array traversal only after inspecting the
			// selected document, and that rejection must precede publication.
			if err := validateFindAndModifyResponse(value, true, false, bson.RawValue{}, projection, maxResponseLen); err != nil {
				return nil, false, err
			}
			if !changed {
				return nil, false, nil
			}
			return encoded, true, nil
		})
		_ = decoder.Close()
		reconcileMongoFindAndModifyOutcome(&predicateMatched, &before, &after, matched)
		if err != nil || predicateMatched {
			return finalizeFindAndModifyImages(before, after, matched && predicateMatched, err)
		}
	}
	return nil, nil, false, fmt.Errorf("Mongo gateway findAndModify exceeded %d predicate-drift retries", mongoFilterWriteMaxAttempts)
}
