package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/buger/jsonparser"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// FindAndModifySort specifies a single-field sort order for FindAndModify.
type FindAndModifySort struct {
	Field      string
	Descending bool
}

// FindAndModifyRequest configures Collection.FindAndModify across template-v1,
// BSON, and JSON collections.
type FindAndModifyRequest struct {
	// DocumentID optionally targets a single document directly by its
	// collection primary key, bypassing index and collection scans. When
	// non-empty, FindAndModify still enforces Filter (if non-empty) atomically
	// before applying the remove, replacement, or mutation.
	DocumentID       []byte
	Filter           DocumentFilter
	Sort             *FindAndModifySort
	Remove           bool
	Replacement      []byte
	Mutation         *DocumentMutation
	ReturnNew        bool
	Upsert           bool
	UpsertID         []byte
	UpsertIDValue    *FieldValue
	Fields           []string
	MaxScanDocuments int
	MaxResponseBytes int
}

// FindAndModifyResult is returned by Collection.FindAndModify.
type FindAndModifyResult struct {
	Found      bool
	Upserted   bool
	UpsertedID []byte
	Document   []byte
}

// ErrResponseTooLarge is returned when FindAndModify's response document would
// exceed MaxResponseBytes (checked prior to committing any mutation).
var ErrResponseTooLarge = errors.New("collections: response document exceeds max response bytes")

const findAndModifyMaxDriftRetries = 8

// FindAndModify atomically finds and removes, replaces, or mutates a single
// document matching req.Filter (optionally ordered by req.Sort) across
// template-v1, BSON, and JSON collections in both legacy and standalone COW modes.
func (c *Collection) FindAndModify(ctx context.Context, req FindAndModifyRequest) (FindAndModifyResult, error) {
	if c == nil {
		return FindAndModifyResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return FindAndModifyResult{}, err
	}
	_, policy, bypassRLS, rlsErr := c.ResolveRLSPrincipal(ctx)
	if rlsErr != nil {
		return FindAndModifyResult{}, rlsErr
	}
	if policy.Enabled && !bypassRLS {
		return FindAndModifyResult{}, ErrRLSDenied
	}
	actionCount := 0
	if req.Remove {
		actionCount++
	}
	if len(req.Replacement) > 0 {
		actionCount++
	}
	if req.Mutation != nil {
		actionCount++
	}
	if actionCount != 1 {
		return FindAndModifyResult{}, errors.New("collections: findAndModify requires exactly one of remove, replacement, or mutation")
	}
	if req.Remove && (req.ReturnNew || req.Upsert) {
		return FindAndModifyResult{}, errors.New("collections: findAndModify remove cannot be combined with returnNew or upsert")
	}
	if req.Mutation != nil {
		if err := req.Mutation.Validate(); err != nil {
			return FindAndModifyResult{}, err
		}
	}
	var compiledFilter *compiledDocumentFilter
	if !req.Filter.IsEmpty() {
		var err error
		compiledFilter, err = compileDocumentFilter(req.Filter)
		if err != nil {
			return FindAndModifyResult{}, err
		}
	}
	if req.Mutation != nil && mutationHasPositionalOps(*req.Mutation) {
		if err := validatePositionalMutationAgainstFilter(*req.Mutation, &req.Filter, req.Upsert); err != nil {
			return FindAndModifyResult{}, err
		}
	}
	if req.Sort != nil && req.Sort.Field != "" {
		if err := validateMutationPath(req.Sort.Field); err != nil {
			return FindAndModifyResult{}, fmt.Errorf("collections: invalid sort field %q: %w", req.Sort.Field, err)
		}
	}

	meta := c.currentMeta()
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	maxScan := req.MaxScanDocuments
	if maxScan <= 0 {
		maxScan = req.Filter.MaxScanDocuments
	}

	// Fast path: direct primary-key lookup when the caller specifies the exact
	// collection DocumentID. Sort is a no-op over at most one candidate.
	if len(req.DocumentID) > 0 {
		var mat *StoredDocumentJSONMaterializer
		var err error
		if format == DocumentFormatTemplateV1 {
			mat, err = c.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return FindAndModifyResult{}, err
			}
			defer func() { _ = mat.Close() }()
		}
		var jsonScratch []byte
		res, matched, err := c.tryApplyFindAndModifyToID(req.DocumentID, format, req, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return FindAndModifyResult{}, err
		}
		if matched {
			return res, nil
		}
		if req.Upsert {
			upsertReq := req
			if len(upsertReq.UpsertID) == 0 {
				upsertReq.UpsertID = req.DocumentID
			}
			return c.findAndModifyUpsert(format, upsertReq, compiledFilter, mat, &jsonScratch)
		}
		return FindAndModifyResult{}, nil
	}

	// Fast path: index-ordered ascending sort scan when a single-field
	// non-multikey index has complete coverage over all candidate documents.
	if req.Sort != nil && req.Sort.Field != "" {
		if !req.Sort.Descending {
			if sortIdx, ok := findSortIndex(meta, req.Sort.Field, req.Filter); ok {
				return c.findAndModifyBySortIndex(ctx, format, sortIdx.Name, req, compiledFilter, maxScan)
			}
		}
		return c.findAndModifyByTop1Scan(ctx, format, req, compiledFilter, maxScan)
	}

	// Unsorted path: select candidates via index or scan with continued
	// selection on concurrent drift, then atomically apply to the first match.
	var mat *StoredDocumentJSONMaterializer
	var err error
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return FindAndModifyResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	var famRes FindAndModifyResult
	applied, err := c.applyFirstMatchingCandidate(ctx, req.Filter, maxScan, "findAndModify", func(id []byte) (bool, error) {
		res, matched, err := c.tryApplyFindAndModifyToID(id, format, req, compiledFilter, mat, &jsonScratch)
		if err != nil || !matched {
			return false, err
		}
		famRes = res
		return true, nil
	})
	if err != nil {
		return FindAndModifyResult{}, err
	}
	if applied {
		return famRes, nil
	}
	if req.Upsert {
		return c.findAndModifyUpsert(format, req, compiledFilter, mat, &jsonScratch)
	}
	return FindAndModifyResult{}, nil
}

func findSortIndex(meta CollectionMeta, field string, filter DocumentFilter) (IndexDefinition, bool) {
	for _, idx := range meta.Indexes {
		if shouldDedupeIndexDocumentIDs(idx, meta.Options) || !isAscendingSingleFieldIndex(idx, field) {
			continue
		}
		// BSONOrderedV2 non-sparse indexes cover all documents (including missing/null).
		if idx.ValueType == IndexValueBSONOrderedV2 {
			return idx, true
		}
		// Legacy typed indexes omit missing/null/other-type values; only safe
		// when the filter requires an equality match of the exact indexed type.
		for _, p := range filter.Predicates {
			if p.Field == field && p.Op == FilterOpEq && p.Value.Kind != FieldValueNull && indexValueTypeMatchesFieldValue(idx.ValueType, p.Value) {
				return idx, true
			}
		}
	}
	return IndexDefinition{}, false
}

func (c *Collection) findAndModifyBySortIndex(ctx context.Context, format DocumentFormat, indexName string, req FindAndModifyRequest, compiledFilter *compiledDocumentFilter, maxScan int) (FindAndModifyResult, error) {
	var mat *StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	var jsonScratch []byte
	for attempt := 0; attempt < findAndModifyMaxDriftRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return FindAndModifyResult{}, err
		}
		if format == DocumentFormatTemplateV1 {
			if mat != nil {
				_ = mat.Close()
				mat = nil
			}
			var err error
			mat, err = c.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return FindAndModifyResult{}, err
			}
		}

		var (
			candidateID []byte
			found       bool
			truncated   bool
			err         error
		)
		if req.Filter.IsEmpty() {
			// Empty filter: only the top-1 entry in sort order is needed.
			opts := IndexRangeOptions{
				Lower: IndexRangeBound{Unbounded: true},
				Upper: IndexRangeBound{Unbounded: true},
				Desc:  req.Sort.Descending,
				Limit: 1,
			}
			truncated, _, err = c.scanIndexRange(indexName, opts, func(id []byte) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				candidateID = bytes.Clone(id)
				found = true
				return false, nil
			})
		} else {
			scanLimit := math.MaxInt
			if maxScan > 0 {
				scanLimit = maxScan
			}
			opts := IndexRangeOptions{
				Lower: IndexRangeBound{Unbounded: true},
				Upper: IndexRangeBound{Unbounded: true},
				Desc:  req.Sort.Descending,
				Limit: scanLimit,
			}
			truncated, _, err = c.scanDocumentsByIndexRange(indexName, opts, func(rec BorrowedDocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				ok, matchErr := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
				if matchErr != nil {
					return false, matchErr
				}
				if ok {
					candidateID = bytes.Clone(rec.ID)
					found = true
					return false, nil
				}
				return true, nil
			})
		}
		if err != nil {
			return FindAndModifyResult{}, err
		}
		if !found {
			if truncated && maxScan > 0 {
				return FindAndModifyResult{}, fmt.Errorf("collections: findAndModify exceeded max scan limit %d", maxScan)
			}
			if req.Upsert {
				return c.findAndModifyUpsert(format, req, compiledFilter, mat, &jsonScratch)
			}
			return FindAndModifyResult{}, nil
		}
		res, matched, err := c.tryApplyFindAndModifyToID(candidateID, format, req, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return FindAndModifyResult{}, err
		}
		if matched {
			return res, nil
		}
		// Candidate drifted concurrently; retry top-1 selection on fresh snapshot.
	}
	return FindAndModifyResult{}, errors.New("collections: findAndModify exceeded concurrent drift retry limit")
}

func (c *Collection) findAndModifyByTop1Scan(ctx context.Context, format DocumentFormat, req FindAndModifyRequest, compiledFilter *compiledDocumentFilter, maxScan int) (FindAndModifyResult, error) {
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return FindAndModifyResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	for attempt := 0; attempt < findAndModifyMaxDriftRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return FindAndModifyResult{}, err
		}
		bestID, found, err := c.findBestSortedCandidate(ctx, format, compiledFilter, *req.Sort, maxScan, mat, &jsonScratch)
		if err != nil {
			return FindAndModifyResult{}, err
		}
		if !found {
			if req.Upsert {
				return c.findAndModifyUpsert(format, req, compiledFilter, mat, &jsonScratch)
			}
			return FindAndModifyResult{}, nil
		}
		res, matched, err := c.tryApplyFindAndModifyToID(bestID, format, req, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return FindAndModifyResult{}, err
		}
		if matched {
			return res, nil
		}
		// Candidate drifted concurrently; retry top-1 selection.
	}
	return FindAndModifyResult{}, errors.New("collections: findAndModify exceeded concurrent drift retry limit")
}

func splitSortFieldPath(field string, buf *[4]string) []string {
	if strings.IndexByte(field, '.') < 0 {
		buf[0] = field
		return buf[:1]
	}
	n := 0
	rem := field
	for {
		dot := strings.IndexByte(rem, '.')
		if dot < 0 {
			if n < len(buf) {
				buf[n] = rem
				return buf[:n+1]
			}
			return strings.Split(field, ".")
		}
		if n < len(buf) {
			buf[n] = rem[:dot]
			n++
			rem = rem[dot+1:]
		} else {
			return strings.Split(field, ".")
		}
	}
}

func cloneFieldValueOwned(v FieldValue) FieldValue {
	if len(v.Bytes) > 0 {
		v.Bytes = bytes.Clone(v.Bytes)
	}
	return v
}

func extractStoredSortFieldSegs(format DocumentFormat, current []byte, sortSegs []string, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) (FieldValue, bool) {
	switch format {
	case DocumentFormatBSON:
		val, found := lookupBSONPathSegs(bsoncore.Document(current), sortSegs)
		if !found {
			return FieldValue{}, false
		}
		return bsonCoreValueToFieldValue(val)
	case DocumentFormatTemplateV1:
		if mat == nil {
			return FieldValue{}, false
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return FieldValue{}, false
		}
		*jsonScratch = raw
		val, dt, _, err := jsonparser.Get(raw, sortSegs...)
		if err != nil {
			return FieldValue{}, false
		}
		return jsonRawToFieldValue(val, dt)
	default:
		val, dt, _, err := jsonparser.Get(current, sortSegs...)
		if err != nil {
			return FieldValue{}, false
		}
		return jsonRawToFieldValue(val, dt)
	}
}

func (c *Collection) findBestSortedCandidate(ctx context.Context, format DocumentFormat, compiledFilter *compiledDocumentFilter, sortSpec FindAndModifySort, maxScan int, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) ([]byte, bool, error) {
	var (
		bestID      []byte
		bestVal     FieldValue
		hasBest     bool
		scanned     int
		sortSegsBuf [4]string
	)
	sortSegs := splitSortFieldPath(sortSpec.Field, &sortSegsBuf)
	limit := math.MaxInt
	if maxScan > 0 {
		limit = maxScan + 1
	}
	_, err := c.scanBorrowedDocumentsSkipFlushOnBufferedDeletes(limit, func(rec BorrowedDocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		scanned++
		if maxScan > 0 && scanned > maxScan {
			return false, fmt.Errorf("collections: findAndModify exceeded max scan limit %d", maxScan)
		}
		ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, jsonScratch)
		if err != nil {
			return false, err
		}
		if !ok {
			return true, nil
		}
		val, exists := extractStoredSortFieldSegs(format, rec.Document, sortSegs, mat, jsonScratch)
		if !exists {
			val = FieldNull()
		}
		if !hasBest {
			bestID = append(bestID[:0], rec.ID...)
			bestVal = cloneFieldValueOwned(val)
			hasBest = true
			return true, nil
		}
		cmp := compareFieldValues(val, bestVal)
		better := false
		if sortSpec.Descending {
			better = cmp > 0 || (cmp == 0 && bytes.Compare(rec.ID, bestID) < 0)
		} else {
			better = cmp < 0 || (cmp == 0 && bytes.Compare(rec.ID, bestID) < 0)
		}
		if better {
			bestID = append(bestID[:0], rec.ID...)
			bestVal = cloneFieldValueOwned(val)
		}
		return true, nil
	})
	if err != nil {
		return nil, false, err
	}
	return bestID, hasBest, nil
}

func (c *Collection) tryApplyFindAndModifyToID(id []byte, format DocumentFormat, req FindAndModifyRequest, compiledFilter *compiledDocumentFilter, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) (FindAndModifyResult, bool, error) {
	if req.Remove {
		var returned []byte
		deleted, err := c.deleteDocumentIfUnchecked(id, func(current []byte) (bool, error) {
			ok, err := matchCompiledStoredDocumentFilter(format, current, compiledFilter, mat, jsonScratch)
			if err != nil || !ok {
				return false, err
			}
			proj, err := projectStoredDocument(format, current, req.Fields, mat, jsonScratch)
			if err != nil {
				return false, err
			}
			if req.MaxResponseBytes > 0 && len(proj) > req.MaxResponseBytes {
				return false, ErrResponseTooLarge
			}
			returned = proj
			return true, nil
		})
		if err != nil {
			return FindAndModifyResult{}, false, err
		}
		if !deleted {
			return FindAndModifyResult{}, false, nil
		}
		return FindAndModifyResult{
			Found:    true,
			Document: returned,
		}, true, nil
	}

	var err error
	if compiledFilter == nil && !req.Filter.IsEmpty() {
		compiledFilter, err = compileDocumentFilter(req.Filter)
		if err != nil {
			return FindAndModifyResult{}, false, err
		}
	}
	var (
		matched  bool
		returned []byte
	)
	_, _, err = c.updateWithChangeOpUnchecked(id, func(current []byte) ([]byte, bool, error) {
		ok, err := matchCompiledStoredDocumentFilter(format, current, compiledFilter, mat, jsonScratch)
		if err != nil || !ok {
			matched = false
			return nil, false, err
		}
		var (
			next        []byte
			nextJSON    []byte
			hasNextJSON bool
			changed     bool
		)
		if len(req.Replacement) > 0 {
			next = bytes.Clone(req.Replacement)
			changed = !bytes.Equal(current, next)
		} else if format == DocumentFormatTemplateV1 {
			raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
			if err != nil {
				return nil, false, err
			}
			*jsonScratch = raw
			updatedJSON, ch, err := applyDocumentMutationJSONWithFilter(raw, compiledFilter, *req.Mutation)
			if err != nil {
				return nil, false, err
			}
			changed = ch
			if changed {
				nextJSON = updatedJSON
				hasNextJSON = true
				next, err = EncodeTemplateV1DocumentJSON(updatedJSON)
				if err != nil {
					return nil, false, err
				}
			}
		} else {
			next, changed, err = applyStoredDocumentMutationWithFilter(format, current, compiledFilter, *req.Mutation, mat, jsonScratch)
			if err != nil {
				return nil, false, err
			}
		}
		var proj []byte
		if format == DocumentFormatTemplateV1 && req.ReturnNew && hasNextJSON {
			proj, err = projectMutationJSONDocument(nextJSON, req.Fields)
		} else {
			target := current
			if req.ReturnNew && changed {
				target = next
			}
			proj, err = projectStoredDocument(format, target, req.Fields, mat, jsonScratch)
		}
		if err != nil {
			return nil, false, err
		}
		if req.MaxResponseBytes > 0 && len(proj) > req.MaxResponseBytes {
			return nil, false, ErrResponseTooLarge
		}
		matched = true
		returned = proj
		if !changed {
			return nil, false, nil
		}
		return next, true, nil
	}, ChangeOpUpdate, nil)
	if err != nil {
		return FindAndModifyResult{}, false, err
	}
	if !matched {
		return FindAndModifyResult{}, false, nil
	}
	return FindAndModifyResult{
		Found:    true,
		Document: returned,
	}, true, nil
}

func (c *Collection) findAndModifyUpsert(format DocumentFormat, req FindAndModifyRequest, compiledFilter *compiledDocumentFilter, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) (FindAndModifyResult, error) {
	if len(req.UpsertID) == 0 {
		return FindAndModifyResult{}, errors.New("collections: findAndModify upsert requires non-empty UpsertID")
	}
	var (
		doc []byte
		err error
	)
	if len(req.Replacement) > 0 {
		doc = bytes.Clone(req.Replacement)
	} else {
		doc, err = buildUpsertDocument(format, req.UpsertID, *req.Mutation, MutateOptions{
			Upsert:             true,
			UpsertIDValue:      req.UpsertIDValue,
			UpsertFilterFields: req.Filter.Predicates,
		})
		if err != nil {
			return FindAndModifyResult{}, err
		}
	}
	var returned []byte
	if req.ReturnNew {
		returned, err = projectStoredDocument(format, doc, req.Fields, mat, jsonScratch)
		if err != nil {
			return FindAndModifyResult{}, err
		}
		if req.MaxResponseBytes > 0 && len(returned) > req.MaxResponseBytes {
			return FindAndModifyResult{}, ErrResponseTooLarge
		}
	}
	insertedID, err := c.insertUnchecked(req.UpsertID, doc)
	if err == nil {
		return FindAndModifyResult{
			Found:      false,
			Upserted:   true,
			UpsertedID: bytes.Clone(insertedID),
			Document:   returned,
		}, nil
	}
	if !errors.Is(err, ErrDocumentExists) {
		return FindAndModifyResult{}, err
	}
	// Concurrent insert won the race: retry as a non-upsert update on UpsertID.
	retryReq := req
	retryReq.Upsert = false
	res, matched, err := c.tryApplyFindAndModifyToID(req.UpsertID, format, retryReq, compiledFilter, mat, jsonScratch)
	if err != nil {
		return FindAndModifyResult{}, err
	}
	if matched {
		return res, nil
	}
	return FindAndModifyResult{}, ErrDocumentExists
}

func extractStoredSortField(format DocumentFormat, current []byte, field string, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) (FieldValue, bool) {
	switch format {
	case DocumentFormatBSON:
		return extractBSONSortField(current, field)
	case DocumentFormatTemplateV1:
		if mat == nil {
			return FieldValue{}, false
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return FieldValue{}, false
		}
		*jsonScratch = raw
		return extractJSONSortField(raw, field)
	default:
		return extractJSONSortField(current, field)
	}
}

func projectStoredDocument(format DocumentFormat, current []byte, fields []string, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) ([]byte, error) {
	switch format {
	case DocumentFormatBSON:
		if len(fields) == 0 {
			return bytes.Clone(current), nil
		}
		return projectBSONDocument(current, fields)
	case DocumentFormatTemplateV1:
		if len(current) > 0 && current[0] == '{' {
			return projectMutationJSONDocument(current, fields)
		}
		if hasTemplateV1Magic(current, templateV1InputMagic) || hasTemplateV1Magic(current, templateV1InsertDocumentMagic) {
			prepared, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{current}, nil, false, false)
			if err != nil {
				return nil, err
			}
			raw, err := templateV1StoredDocumentJSON(prepared[0], resolver)
			if err != nil {
				return nil, err
			}
			return projectMutationJSONDocument(raw, fields)
		}
		if mat == nil {
			return nil, errors.New("collections: missing template-v1 materializer")
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return nil, err
		}
		*jsonScratch = raw
		return projectMutationJSONDocument(raw, fields)
	default:
		if len(fields) == 0 {
			return bytes.Clone(current), nil
		}
		return projectMutationJSONDocument(current, fields)
	}
}
