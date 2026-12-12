package mongogateway

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	mongoFilterWriteMaxAttempts    = 4
	mongoFilterUpdateManyChunkSize = 2048
)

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
			slabCap := 4096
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
	if s.filterWriteSelectedHook != nil {
		s.filterWriteSelectedHook()
	}
	materializer, err := storedDocumentMaterializerForCollection(col)
	if err != nil {
		return 0, 0, false, err
	}
	if materializer != nil {
		defer func() { _ = materializer.Close() }()
	}
	var matched, modified int32
	chunkCap := min(len(keys), mongoFilterUpdateManyChunkSize)
	chunkItems := make([]collections.UpdateBatchItem, chunkCap)
	predicateMatched := make([]bool, chunkCap)
	for offset := 0; offset < len(keys); offset += mongoFilterUpdateManyChunkSize {
		if err := update.budget.checkDeadline(); err != nil {
			return matched, modified, false, err
		}
		end := min(offset+mongoFilterUpdateManyChunkSize, len(keys))
		chunk := keys[offset:end]
		n := len(chunk)
		clear(predicateMatched[:n])
		for i, key := range chunk {
			idx := i
			item := update
			item.multi, item.exactID, item.key = false, false, key
			chunkItems[idx] = collections.UpdateBatchItem{
				DocumentID: key,
				Update: func(stored []byte) ([]byte, bool, error) {
					resetMongoFilterWriteAttempt(&predicateMatched[idx])
					raw, matchErr := storedDocumentToBSONWithFormat(col, format, materializer, stored)
					if matchErr != nil {
						return nil, false, matchErr
					}
					match, matchErr := documentMatchesPlan(raw, update.plan)
					if matchErr != nil || !match {
						return nil, false, matchErr
					}
					predicateMatched[idx] = true
					return applyMongoUpdateToStoredDocument(col, materializer, item, stored)
				},
			}
		}
		runSequentialChunk := func() error {
			for _, key := range chunk {
				if deadlineErr := update.budget.checkDeadline(); deadlineErr != nil {
					return deadlineErr
				}
				item := update
				item.multi, item.exactID, item.key = false, false, key
				predMatched := false
				matchedOne, modifiedOne, seqErr := col.Update(key, func(stored []byte) ([]byte, bool, error) {
					resetMongoFilterWriteAttempt(&predMatched)
					raw, matchErr := storedDocumentToBSONWithFormat(col, format, materializer, stored)
					if matchErr != nil {
						return nil, false, matchErr
					}
					match, matchErr := documentMatchesPlan(raw, update.plan)
					if matchErr != nil || !match {
						return nil, false, matchErr
					}
					predMatched = true
					return applyMongoUpdateToStoredDocument(col, materializer, item, stored)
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

		results, batched, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges(chunkItems[:n])
		if !batched && err == nil {
			// Secondary unique index values changed in this chunk. Use
			// sequential conditional updates rather than UpdateBatch so a
			// unique key shift (e.g. doc1 x:1->2 while doc2 still holds x:2)
			// preserves sequential duplicate-key semantics.
			if seqErr := runSequentialChunk(); seqErr != nil {
				return matched, modified, false, seqErr
			}
			continue
		}
		if err != nil {
			// The batch API aborts the entire chunk pre-commit on a callback or
			// constraint error. When the error is known to be pre-commit and
			// the chunk has multiple keys, fall back to sequential conditional
			// updates so earlier matching documents in the chunk still apply
			// and matched/modified counts match sequential semantics.
			journalCompleted := update.budget != nil && update.budget.journal != nil && update.budget.journal.completion.Selected()
			if n > 1 && !journalCompleted && !errors.Is(err, collections.ErrCommitAmbiguous) && !backenddb.CommitPublicationAccepted(err) {
				if seqErr := runSequentialChunk(); seqErr != nil {
					return matched, modified, false, seqErr
				}
				continue
			}
			return matched, modified, false, err
		}
		for i, res := range results {
			reconcileMongoFilterWriteOutcome(&predicateMatched[i], res.Matched)
			if predicateMatched[i] {
				matched++
			}
			if res.Modified {
				modified++
			}
		}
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
	if len(plan.orBranches) == 0 && len(plan.norBranches) == 0 {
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
	useIndexedExecuteFind := findPlanHasDirectCandidate(meta, plan.predicates)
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
	hasBoolBranches := len(plan.orBranches) > 0 || len(plan.norBranches) > 0
	hasDottedSort := sortHasDottedTerm(plan.sort)
	simpleSingleSort := !hasDottedSort && len(plan.sort.terms) <= 1 && plan.sort.field != ""
	simpleSortField := plan.sort.field
	simpleSortDesc := plan.sort.desc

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

	var (
		bestID      []byte
		bestDoc     wire.Document
		bestSortVal bson.RawValue
		hasBest     bool
	)
	for attempt := 0; ; attempt++ {
		bestID = bestID[:0]
		bestDoc = bestDoc[:0]
		bestSortVal = bson.RawValue{}
		hasBest = false
		decodeFailed := false
		truncated, scanErr := col.ScanBorrowedDocumentsFunc(maxDocuments, func(record collections.BorrowedDocumentRecord) (bool, error) {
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
			if hasDottedSort {
				if err := validateFindSortDocument(doc, plan.sort); err != nil {
					return false, err
				}
			}
			if !hasBest {
				bestDoc = append(bestDoc[:0], doc...)
				bestID = append(bestID[:0], record.ID...)
				if simpleSingleSort {
					v := bson.Raw(bestDoc).Lookup(simpleSortField)
					if v.IsZero() {
						v = bson.RawValue{Type: bson.TypeNull}
					}
					bestSortVal = v
				}
				hasBest = true
				return true, nil
			}
			better := false
			if simpleSingleSort {
				v := bson.Raw(doc).Lookup(simpleSortField)
				if v.IsZero() {
					v = bson.RawValue{Type: bson.TypeNull}
				}
				cmp := compareRawValues(v, bestSortVal)
				if simpleSortDesc {
					cmp = -cmp
				}
				if cmp == 0 {
					cmp = compareDocumentField(doc, bestDoc, "_id")
				}
				better = cmp < 0
			} else {
				better = compareDocumentsForFindSort(doc, bestDoc, plan.sort) < 0
			}
			if better {
				bestDoc = append(bestDoc[:0], doc...)
				bestID = append(bestID[:0], record.ID...)
				if simpleSingleSort {
					v := bson.Raw(bestDoc).Lookup(simpleSortField)
					if v.IsZero() {
						v = bson.RawValue{Type: bson.TypeNull}
					}
					bestSortVal = v
				}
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
			id := bson.Raw(bestDoc).Lookup("_id")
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
