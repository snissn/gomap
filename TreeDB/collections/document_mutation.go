package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// FieldValueKind identifies the concrete value type stored in FieldValue.
type FieldValueKind uint8

const (
	FieldValueNull FieldValueKind = iota
	FieldValueBool
	FieldValueInt32
	FieldValueInt64
	FieldValueFloat64
	FieldValueString
	FieldValueBytes
	FieldValueDateTime  // UTC milliseconds since Unix epoch
	FieldValueTimestamp // BSON Timestamp (T seconds, I increment)
	FieldValueObjectID  // 12-byte BSON ObjectID
	FieldValueRawJSON
	FieldValueRawBSON
)

// FieldValue is a compact, value-typed scalar or raw payload with zero
// interface boxing on hot paths.
type FieldValue struct {
	Kind       FieldValueKind
	Bool       bool
	Int64      int64
	Float64    float64
	TimestampT uint32
	TimestampI uint32
	ObjectID   [12]byte
	BSONType   byte
	Str        string
	Bytes      []byte
}

func FieldNull() FieldValue                { return FieldValue{Kind: FieldValueNull} }
func FieldBool(v bool) FieldValue          { return FieldValue{Kind: FieldValueBool, Bool: v} }
func FieldInt32(v int32) FieldValue        { return FieldValue{Kind: FieldValueInt32, Int64: int64(v)} }
func FieldInt64(v int64) FieldValue        { return FieldValue{Kind: FieldValueInt64, Int64: v} }
func FieldFloat64(v float64) FieldValue    { return FieldValue{Kind: FieldValueFloat64, Float64: v} }
func FieldString(v string) FieldValue      { return FieldValue{Kind: FieldValueString, Str: v} }
func FieldBinary(v []byte) FieldValue      { return FieldValue{Kind: FieldValueBytes, Bytes: v} }
func FieldDateTime(ms int64) FieldValue    { return FieldValue{Kind: FieldValueDateTime, Int64: ms} }
func FieldRawJSON(raw []byte) FieldValue   { return FieldValue{Kind: FieldValueRawJSON, Bytes: raw} }
func FieldObjectID(id [12]byte) FieldValue { return FieldValue{Kind: FieldValueObjectID, ObjectID: id} }
func FieldTimestamp(t, i uint32) FieldValue {
	return FieldValue{Kind: FieldValueTimestamp, TimestampT: t, TimestampI: i}
}
func FieldRawBSON(typ byte, raw []byte) FieldValue {
	return FieldValue{Kind: FieldValueRawBSON, BSONType: typ, Bytes: raw}
}

// Any converts a FieldValue into a Go scalar suitable for secondary index lookups.
func (v FieldValue) Any() any {
	norm, ok := normalizeScalarFieldValue(v)
	if !ok {
		return nil
	}
	v = norm
	switch v.Kind {
	case FieldValueNull:
		return nil
	case FieldValueBool:
		return v.Bool
	case FieldValueInt32:
		return int32(v.Int64)
	case FieldValueInt64:
		return v.Int64
	case FieldValueFloat64:
		return v.Float64
	case FieldValueString:
		return v.Str
	case FieldValueBytes:
		if v.Bytes == nil {
			return []byte{}
		}
		return v.Bytes
	case FieldValueDateTime:
		return time.UnixMilli(v.Int64).UTC()
	case FieldValueObjectID:
		return bson.ObjectID(v.ObjectID)
	case FieldValueTimestamp:
		return bson.Timestamp{T: v.TimestampT, I: v.TimestampI}
	case FieldValueRawBSON:
		if bsoncore.Type(v.BSONType) == bsoncore.TypeDecimal128 && len(v.Bytes) == 16 {
			return bson.RawValue{Type: bson.TypeDecimal128, Value: v.Bytes}
		}
		return nil
	default:
		return nil
	}
}

// FieldMutationOp identifies a single document mutation operator.
type FieldMutationOp uint8

const (
	FieldOpSet FieldMutationOp = iota + 1
	FieldOpUnset
	FieldOpInc
	FieldOpMin
	FieldOpMax
	FieldOpMul
	FieldOpCurrentDate
	FieldOpRename
	FieldOpSetOnInsert
	FieldOpPush
	FieldOpAddToSet
	FieldOpPop
	FieldOpPull
	FieldOpPullAll
)

// FieldMutation describes one field-level mutation operator.
type FieldMutation struct {
	Op                   FieldMutationOp
	Path                 string
	TargetPath           string // used by FieldOpRename
	Value                FieldValue
	Values               []FieldValue // used by $each ($push/$addToSet) and $pullAll
	HasEach              bool
	Slice                *int // optional $slice for $push
	Position             *int // optional $position for $push
	PopDirection         int8 // -1 (first) or 1 (last) for $pop
	CurrentDateTimestamp bool // true => BSON timestamp / unix-sec; false => DateTime / RFC3339Nano
}

const (
	documentMutationMaxOps             = 256
	documentMutationMaxEachItems       = 256
	documentMutationMaxPathDepth       = 32
	documentMutationMaxComparisonWork  = 65536
	documentMutationMaxComparisonBytes = 4 << 20
	defaultMutateByFilterBatchSize     = 2048
)

// DocumentMutation is a validated list of field mutation operations applicable
// across template-v1, BSON, and JSON collections.
type DocumentMutation struct {
	Ops []FieldMutation
	Now time.Time // optional deterministic timestamp for $currentDate (defaults to time.Now().UTC())
}

func (m DocumentMutation) nowUTC() time.Time {
	if !m.Now.IsZero() {
		return m.Now.UTC()
	}
	return time.Now().UTC()
}

// Validate checks operator well-formedness and enforces safety budgets before
// any document read or storage mutation.
func (m DocumentMutation) Validate() error {
	if len(m.Ops) == 0 {
		return errors.New("collections: document mutation requires at least one operation")
	}
	if len(m.Ops) > documentMutationMaxOps {
		return fmt.Errorf("collections: document mutation exceeds max %d operations", documentMutationMaxOps)
	}
	for i := range m.Ops {
		op := &m.Ops[i]
		if err := validateMutationOpPath(op.Op, op.Path); err != nil {
			return fmt.Errorf("collections: mutation op[%d] path %q: %w", i, op.Path, err)
		}
		if op.Path == "_id" || strings.HasPrefix(op.Path, "_id.") {
			if op.Op != FieldOpSetOnInsert {
				return errors.New("collections: cannot mutate immutable _id field")
			}
		}
		switch op.Op {
		case FieldOpSet, FieldOpSetOnInsert:
			if op.Value.Kind == FieldValueFloat64 && (math.IsNaN(op.Value.Float64) || math.IsInf(op.Value.Float64, 0)) {
				return fmt.Errorf("collections: mutation op[%d] float64 cannot be NaN or Inf", i)
			}
		case FieldOpUnset:
		case FieldOpInc, FieldOpMul:
			switch op.Value.Kind {
			case FieldValueInt32, FieldValueInt64:
			case FieldValueFloat64:
				if math.IsNaN(op.Value.Float64) || math.IsInf(op.Value.Float64, 0) {
					return fmt.Errorf("collections: mutation op[%d] numeric float64 cannot be NaN or Inf", i)
				}
			default:
				return fmt.Errorf("collections: mutation op[%d] requires numeric operand", i)
			}
		case FieldOpMin, FieldOpMax:
			switch op.Value.Kind {
			case FieldValueNull, FieldValueBool, FieldValueInt32, FieldValueInt64, FieldValueString, FieldValueDateTime, FieldValueTimestamp, FieldValueObjectID:
			case FieldValueFloat64:
				if math.IsNaN(op.Value.Float64) || math.IsInf(op.Value.Float64, 0) {
					return fmt.Errorf("collections: mutation op[%d] $min/$max float64 cannot be NaN or Inf", i)
				}
			default:
				return fmt.Errorf("collections: mutation op[%d] $min/$max requires comparable scalar operand", i)
			}
		case FieldOpCurrentDate:
		case FieldOpRename:
			if err := validateMutationPath(op.TargetPath); err != nil {
				return fmt.Errorf("collections: mutation op[%d] target path %q: %w", i, op.TargetPath, err)
			}
			if op.TargetPath == "_id" || strings.HasPrefix(op.TargetPath, "_id.") {
				return errors.New("collections: cannot $rename onto immutable _id field")
			}
			if op.Path == op.TargetPath {
				return fmt.Errorf("collections: $rename source and target path %q must differ", op.Path)
			}
		case FieldOpPush:
			if op.HasEach && len(op.Values) > documentMutationMaxEachItems {
				return fmt.Errorf("collections: $push $each exceeds max %d items", documentMutationMaxEachItems)
			}
			if op.Position != nil && *op.Position < 0 {
				return fmt.Errorf("collections: $push $position must be non-negative")
			}
		case FieldOpAddToSet:
			if op.HasEach && len(op.Values) > documentMutationMaxEachItems {
				return fmt.Errorf("collections: $addToSet $each exceeds max %d items", documentMutationMaxEachItems)
			}
		case FieldOpPop:
			if op.PopDirection != -1 && op.PopDirection != 1 {
				return fmt.Errorf("collections: $pop direction must be -1 or 1, got %d", op.PopDirection)
			}
		case FieldOpPull:
			if op.Value.Kind == FieldValueRawJSON {
				trimmed := bytes.TrimSpace(op.Value.Bytes)
				if len(trimmed) > 0 && trimmed[0] == '{' {
					return errors.New("collections: $pull predicate document operands are unsupported")
				}
			}
		case FieldOpPullAll:
			if len(op.Values) > documentMutationMaxEachItems {
				return fmt.Errorf("collections: $pullAll exceeds max %d targets", documentMutationMaxEachItems)
			}
		default:
			return fmt.Errorf("collections: unsupported mutation op %d", op.Op)
		}
	}
	return nil
}

func validateMutationPath(path string) error {
	if path == "" {
		return errors.New("path cannot be empty")
	}
	depth := 1
	start := 0
	for i := 0; i < len(path); i++ {
		if path[i] == '.' {
			if i == start {
				return errors.New("empty path segment")
			}
			if path[start] == '$' {
				return errors.New("path segment cannot start with '$'")
			}
			depth++
			if depth > documentMutationMaxPathDepth {
				return fmt.Errorf("path exceeds max depth %d", documentMutationMaxPathDepth)
			}
			start = i + 1
		}
	}
	if start >= len(path) {
		return errors.New("trailing dot in path")
	}
	if path[start] == '$' {
		return errors.New("path segment cannot start with '$'")
	}
	return nil
}

// FilterOp selects the comparison predicate for FieldPredicate.
type FilterOp uint8

const (
	FilterOpEq FilterOp = iota + 1
	FilterOpGt
	FilterOpGte
	FilterOpLt
	FilterOpLte
	FilterOpIn
	FilterOpNe
	FilterOpNin
	FilterOpExists
	FilterOpRegex
	FilterOpElemMatch
	FilterOpSize
	FilterOpType
	FilterOpAll
	FilterOpMod
)

// FieldPredicate matches a single field against a scalar value, set of values,
// regex, array predicate, type mask, or modulo constraint.
type FieldPredicate struct {
	Field        string
	Op           FilterOp
	Value        FieldValue
	Values       []FieldValue    // used by FilterOpIn, FilterOpNin, FilterOpAll, FilterOpType
	RegexOptions string          // used by FilterOpRegex ("i", "m", "s")
	ElemMatch    *DocumentFilter // used by FilterOpElemMatch
	ModDivisor   int64           // used by FilterOpMod (must be != 0)
	ModRemainder int64           // used by FilterOpMod
}

// DocumentFilter is an AND-conjunction of FieldPredicates and optional logical
// combinators ($or, $nor, $not) with an optional scan cap.
type DocumentFilter struct {
	Predicates       []FieldPredicate
	Or               []DocumentFilter
	Nor              []DocumentFilter
	Not              *DocumentFilter
	MaxScanDocuments int
}

// MutateOptions configures Collection.MutateDocument.
type MutateOptions struct {
	Upsert             bool
	UpsertIDValue      *FieldValue
	UpsertFilterFields []FieldPredicate
}

// MutateResult reports counts and upsert identity from MutateDocument / MutateByFilter.
type MutateResult struct {
	MatchedCount  int64
	ModifiedCount int64
	Upserted      bool
	UpsertedID    []byte
}

// MutateByFilterOptions configures Collection.MutateByFilter.
type MutateByFilterOptions struct {
	Multi            bool
	Upsert           bool
	UpsertID         []byte
	UpsertIDValue    *FieldValue
	MaxScanDocuments int
	BatchSize        int
}

// DeleteByFilterOptions configures Collection.DeleteByFilter.
type DeleteByFilterOptions struct {
	Multi            bool
	MaxScanDocuments int
	BatchSize        int
}

// MutateDocument applies a format-native DocumentMutation to the document
// identified by id across template-v1, BSON, and JSON collections (both legacy
// CollectionManager and standalone COW NativeJSONManager).
func (c *Collection) MutateDocument(id []byte, mut DocumentMutation, opts MutateOptions) (MutateResult, error) {
	if c == nil {
		return MutateResult{}, errCollectionNil
	}
	if c.RLSEnabled() {
		return MutateResult{}, ErrRLSMissingPrincipal
	}
	return c.mutateDocumentUnchecked(id, mut, opts)
}

func (c *Collection) mutateDocumentUnchecked(id []byte, mut DocumentMutation, opts MutateOptions) (MutateResult, error) {
	if c == nil {
		return MutateResult{}, errCollectionNil
	}
	if len(id) == 0 {
		return MutateResult{}, errors.New("collections: document id cannot be empty")
	}
	if err := mut.Validate(); err != nil {
		return MutateResult{}, err
	}
	meta := c.currentMeta()
	if meta.Options.RowSchema != nil {
		if err := validateDocumentMutationAgainstRowSchema(mut, meta.Options.RowSchema); err != nil {
			return MutateResult{}, err
		}
	}
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)

	if mutationHasPositionalOps(mut) {
		if err := validatePositionalMutationAgainstFilter(mut, nil, opts.Upsert); err != nil {
			return MutateResult{}, err
		}
		return c.mutatePositionalDocument(id, format, mut)
	}

	// Fast path 1: template-v1 slotted TD1D byte-splice patching (zero JSON materialization).
	if format == DocumentFormatTemplateV1 {
		if patches, ok := documentMutationToTemplateV1Patches(mut); ok {
			matched, modified, _, err := c.updateTemplateV1PatchValidated(id, patches, false)
			if err != nil {
				return MutateResult{}, err
			}
			if matched {
				res := MutateResult{MatchedCount: 1}
				if modified {
					res.ModifiedCount = 1
				}
				return res, nil
			}
			if !opts.Upsert {
				return MutateResult{}, nil
			}
			return c.upsertMutatedDocument(id, format, nil, mut, opts)
		}
		return c.mutateTemplateV1GeneralDocument(id, mut, opts)
	}

	// Fast path 2: BSON pure top-level $set -> UpdateBSONSet.
	if format == DocumentFormatBSON {
		if bsonFields, ok := documentMutationToBSONSetFields(mut); ok {
			matched, modified, err := c.updateBSONSetUnchecked(id, bsonFields)
			if err != nil {
				return MutateResult{}, err
			}
			if matched {
				res := MutateResult{MatchedCount: 1}
				if modified {
					res.ModifiedCount = 1
				}
				return res, nil
			}
			if !opts.Upsert {
				return MutateResult{}, nil
			}
			return c.upsertMutatedDocument(id, format, nil, mut, opts)
		}
		matched, modified, err := c.updateWithChangeOpUnchecked(id, func(current []byte) ([]byte, bool, error) {
			return applyDocumentMutationBSON(current, mut)
		}, ChangeOpUpdate, nil)
		if err != nil {
			return MutateResult{}, err
		}
		if matched {
			res := MutateResult{MatchedCount: 1}
			if modified {
				res.ModifiedCount = 1
			}
			return res, nil
		}
		if !opts.Upsert {
			return MutateResult{}, nil
		}
		return c.upsertMutatedDocument(id, format, nil, mut, opts)
	}

	// Fast path 3: JSON raw byte-splice / structural patcher.
	var (
		matched, modified bool
		err               error
	)
	if c.nativeJSON != nil {
		matched, modified, err = c.nativeUpdateJSONMutation(id, mut)
	} else {
		matched, modified, err = c.updateWithChangeOpUnchecked(id, func(current []byte) ([]byte, bool, error) {
			return applyDocumentMutationJSON(current, mut)
		}, ChangeOpUpdate, nil)
	}
	if err != nil {
		return MutateResult{}, err
	}
	if matched {
		res := MutateResult{MatchedCount: 1}
		if modified {
			res.ModifiedCount = 1
		}
		return res, nil
	}
	if !opts.Upsert {
		return MutateResult{}, nil
	}
	return c.upsertMutatedDocument(id, format, nil, mut, opts)
}

func (c *Collection) upsertMutatedDocument(id []byte, format DocumentFormat, filter *DocumentFilter, mut DocumentMutation, opts MutateOptions) (MutateResult, error) {
	doc, err := buildUpsertDocument(format, id, mut, opts)
	if err != nil {
		return MutateResult{}, err
	}
	insertedID, err := c.insertUnchecked(id, doc)
	if err == nil {
		return MutateResult{
			MatchedCount: 0,
			Upserted:     true,
			UpsertedID:   bytes.Clone(insertedID),
		}, nil
	}
	if !errors.Is(err, ErrDocumentExists) {
		return MutateResult{}, err
	}
	// If this upsert came from a filtered mutation, atomically recheck the filter
	// against the existing document rather than modifying a non-matching doc.
	if filter != nil && !filter.IsEmpty() {
		matched, modified, mErr := c.mutateIfFilterMatches(id, format, *filter, mut)
		if mErr != nil {
			return MutateResult{}, mErr
		}
		if !matched {
			return MutateResult{}, ErrDocumentExists
		}
		res := MutateResult{MatchedCount: 1}
		if modified {
			res.ModifiedCount = 1
		}
		return res, nil
	}
	// Concurrent insert won the race on an unfiltered by-ID upsert: retry once as an update.
	retryOpts := opts
	retryOpts.Upsert = false
	return c.mutateDocumentUnchecked(id, mut, retryOpts)
}

func buildUpsertDocument(format DocumentFormat, id []byte, mut DocumentMutation, opts MutateOptions) ([]byte, error) {
	switch format {
	case DocumentFormatBSON:
		return buildBSONUpsertDocument(id, mut, opts)
	case DocumentFormatTemplateV1:
		rawJSON, err := buildJSONUpsertDocument(id, mut, opts)
		if err != nil {
			return nil, err
		}
		return EncodeTemplateV1DocumentJSON(rawJSON)
	default:
		return buildJSONUpsertDocument(id, mut, opts)
	}
}

// MutateByFilter updates one (Multi=false) or all matching documents
// (Multi=true) satisfying filter across template-v1, BSON, and JSON.
func (c *Collection) MutateByFilter(ctx context.Context, filter DocumentFilter, mut DocumentMutation, opts MutateByFilterOptions) (MutateResult, error) {
	if c == nil {
		return MutateResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MutateResult{}, err
	}
	_, policy, bypassRLS, rlsErr := c.ResolveRLSPrincipal(ctx)
	if rlsErr != nil {
		return MutateResult{}, rlsErr
	}
	if policy.Enabled && !bypassRLS {
		return MutateResult{}, ErrRLSDenied
	}
	if err := mut.Validate(); err != nil {
		return MutateResult{}, err
	}
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return MutateResult{}, err
	}
	if mutationHasPositionalOps(mut) {
		if err := validatePositionalMutationAgainstFilter(mut, &filter, opts.Upsert); err != nil {
			return MutateResult{}, err
		}
	}
	maxScan := opts.MaxScanDocuments
	if maxScan <= 0 {
		maxScan = filter.MaxScanDocuments
	}
	meta := c.currentMeta()
	if meta.Options.RowSchema != nil {
		if err := validateDocumentMutationAgainstRowSchema(mut, meta.Options.RowSchema); err != nil {
			return MutateResult{}, err
		}
	}
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)

	// Single-document filter update with atomic predicate recheck and continued
	// candidate selection on concurrent drift.
	if !opts.Multi {
		var res MutateResult
		applied, err := c.applyFirstMatchingCandidate(ctx, filter, maxScan, "filter", func(candID []byte) (bool, error) {
			matched, modified, err := c.mutateIfFilterMatches(candID, format, filter, mut)
			if err != nil || !matched {
				return false, err
			}
			res = MutateResult{MatchedCount: 1}
			if modified {
				res.ModifiedCount = 1
			}
			return true, nil
		})
		if err != nil {
			return MutateResult{}, err
		}
		if applied {
			return res, nil
		}
		if opts.Upsert && len(opts.UpsertID) > 0 {
			return c.upsertMutatedDocument(opts.UpsertID, format, &filter, mut, MutateOptions{
				Upsert:             true,
				UpsertIDValue:      opts.UpsertIDValue,
				UpsertFilterFields: filter.Predicates,
			})
		}
		return MutateResult{}, nil
	}

	candidateIDs, err := c.selectCandidateIDsForMultiFilter(ctx, filter, maxScan)
	if err != nil {
		return MutateResult{}, err
	}
	if len(candidateIDs) == 0 {
		if opts.Upsert && len(opts.UpsertID) > 0 {
			return c.upsertMutatedDocument(opts.UpsertID, format, &filter, mut, MutateOptions{
				Upsert:             true,
				UpsertIDValue:      opts.UpsertIDValue,
				UpsertFilterFields: filter.Predicates,
			})
		}
		return MutateResult{}, nil
	}

	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = defaultMutateByFilterBatchSize
	}

	// Multi-document filter update: chunked batch execution for high throughput.
	var total MatchedModifiedAccumulator
	if format == DocumentFormatTemplateV1 && filter.IsEmpty() && !mutationHasPositionalOps(mut) {
		if patches, ok := documentMutationToTemplateV1Patches(mut); ok {
			items := make([]TemplateV1PatchBatchItem, 0, min(batchSize, len(candidateIDs)))
			for start := 0; start < len(candidateIDs); start += batchSize {
				if err := ctx.Err(); err != nil {
					return total.result(), err
				}
				end := min(start+batchSize, len(candidateIDs))
				items = items[:0]
				for _, id := range candidateIDs[start:end] {
					items = append(items, TemplateV1PatchBatchItem{DocumentID: id, Patches: patches})
				}
				results, _, err := c.updateTemplateV1PatchBatchValidated(items, false, false)
				if err != nil {
					return total.result(), err
				}
				for _, r := range results {
					if r.Matched {
						total.matched++
					}
					if r.Modified {
						total.modified++
					}
				}
			}
			if total.matched == 0 && opts.Upsert && len(opts.UpsertID) > 0 {
				return c.upsertMutatedDocument(opts.UpsertID, format, &filter, mut, MutateOptions{
					Upsert:             true,
					UpsertIDValue:      opts.UpsertIDValue,
					UpsertFilterFields: filter.Predicates,
				})
			}
			return total.result(), nil
		}
	}

	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return MutateResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}

	var jsonScratch []byte
	chunkCap := min(batchSize, len(candidateIDs))
	items := make([]UpdateBatchItem, 0, chunkCap)
	matchedFlags := make([]bool, 0, chunkCap)
	for start := 0; start < len(candidateIDs); start += batchSize {
		if err := ctx.Err(); err != nil {
			return total.result(), err
		}
		end := min(start+batchSize, len(candidateIDs))
		chunk := candidateIDs[start:end]
		items = items[:0]
		matchedFlags = matchedFlags[:len(chunk)]
		clear(matchedFlags)
		for idx, id := range chunk {
			docID := id
			slot := idx
			items = append(items, UpdateBatchItem{
				DocumentID: docID,
				Update: func(current []byte) ([]byte, bool, error) {
					matchedFlags[slot] = false
					ok, err := matchCompiledStoredDocumentFilter(format, current, compiledFilter, mat, &jsonScratch)
					if err != nil || !ok {
						return nil, false, err
					}
					matchedFlags[slot] = true
					return applyStoredDocumentMutationWithFilter(format, current, compiledFilter, mut, mat, &jsonScratch)
				},
			})
		}
		results, batched, err := c.updateBatchIfNoSecondaryUniqueIndexChangesUnchecked(items)
		if err != nil {
			return total.result(), err
		}
		if !batched {
			clear(matchedFlags)
			results, err = c.updateBatchUnchecked(items)
			if err != nil {
				return total.result(), err
			}
		}
		for i, r := range results {
			if r.Matched && matchedFlags[i] {
				total.matched++
			}
			if r.Modified {
				total.modified++
			}
		}
	}
	if total.matched == 0 && opts.Upsert && len(opts.UpsertID) > 0 {
		return c.upsertMutatedDocument(opts.UpsertID, format, &filter, mut, MutateOptions{
			Upsert:             true,
			UpsertIDValue:      opts.UpsertIDValue,
			UpsertFilterFields: filter.Predicates,
		})
	}
	return total.result(), nil
}

type MatchedModifiedAccumulator struct {
	matched  int64
	modified int64
}

func (a MatchedModifiedAccumulator) result() MutateResult {
	return MutateResult{MatchedCount: a.matched, ModifiedCount: a.modified}
}

func (c *Collection) mutateIfFilterMatches(id []byte, format DocumentFormat, filter DocumentFilter, mut DocumentMutation) (bool, bool, error) {
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return false, false, err
	}
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	filterMatched := false
	_, modified, err := c.updateWithChangeOpUnchecked(id, func(current []byte) ([]byte, bool, error) {
		ok, err := matchCompiledStoredDocumentFilter(format, current, compiledFilter, mat, &jsonScratch)
		if err != nil || !ok {
			filterMatched = false
			return nil, false, err
		}
		filterMatched = true
		return applyStoredDocumentMutationWithFilter(format, current, compiledFilter, mut, mat, &jsonScratch)
	}, ChangeOpUpdate, nil)
	if err != nil {
		return false, false, err
	}
	return filterMatched, modified, nil
}

// DeleteByFilter removes one (Multi=false) or all matching documents
// (Multi=true) satisfying filter across template-v1, BSON, and JSON.
func (c *Collection) DeleteByFilter(ctx context.Context, filter DocumentFilter, opts DeleteByFilterOptions) (int64, error) {
	if c == nil {
		return 0, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	_, policy, bypassRLS, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return 0, err
	}
	if policy.Enabled && !bypassRLS {
		return 0, ErrRLSDenied
	}
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return 0, err
	}
	maxScan := opts.MaxScanDocuments
	if maxScan <= 0 {
		maxScan = filter.MaxScanDocuments
	}
	format := normalizedDocumentFormat(c.currentMeta().Options.DocumentFormat)
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return 0, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	if !opts.Multi {
		applied, err := c.applyFirstMatchingCandidate(ctx, filter, maxScan, "filter", func(id []byte) (bool, error) {
			return c.deleteDocumentIfUnchecked(id, func(current []byte) (bool, error) {
				return matchCompiledStoredDocumentFilter(format, current, compiledFilter, mat, &jsonScratch)
			})
		})
		if err != nil {
			return 0, err
		}
		if applied {
			return 1, nil
		}
		return 0, nil
	}

	candidateIDs, err := c.selectCandidateIDsForMultiFilter(ctx, filter, maxScan)
	if err != nil {
		return 0, err
	}
	if len(candidateIDs) == 0 {
		return 0, nil
	}

	// Unconditional empty-filter delete can safely delete directly in batches.
	// Filtered deletes must atomically recheck predicates via DeleteDocumentIf
	// so concurrent mutations cannot cause non-matching documents to be deleted.
	if filter.IsEmpty() {
		batchSize := opts.BatchSize
		if batchSize <= 0 {
			batchSize = defaultMutateByFilterBatchSize
		}
		var deletedTotal int64
		for start := 0; start < len(candidateIDs); start += batchSize {
			if err := ctx.Err(); err != nil {
				return deletedTotal, err
			}
			end := min(start+batchSize, len(candidateIDs))
			n, err := c.DeleteBatchContext(ctx, candidateIDs[start:end])
			if err != nil {
				return deletedTotal, err
			}
			deletedTotal += int64(n)
		}
		return deletedTotal, nil
	}

	var deletedTotal int64
	for _, id := range candidateIDs {
		if err := ctx.Err(); err != nil {
			return deletedTotal, err
		}
		deleted, err := c.deleteDocumentIfUnchecked(id, func(current []byte) (bool, error) {
			return matchCompiledStoredDocumentFilter(format, current, compiledFilter, mat, &jsonScratch)
		})
		if err != nil {
			return deletedTotal, err
		}
		if deleted {
			deletedTotal++
		}
	}
	return deletedTotal, nil
}

func indexValueTypeMatchesFieldValue(vt IndexValueType, v FieldValue) bool {
	norm, ok := normalizeScalarFieldValue(v)
	if !ok {
		return false
	}
	v = norm
	switch vt {
	case IndexValueString:
		return v.Kind == FieldValueString
	case IndexValueInt64:
		return v.Kind == FieldValueInt32 || v.Kind == FieldValueInt64
	case IndexValueDouble:
		return v.Kind == FieldValueFloat64
	case IndexValueBool:
		return v.Kind == FieldValueBool
	case IndexValueBSONOrderedV2:
		// BSONOrderedV2 retains exact unsigned integers in [2^63, 2^64] while
		// FieldValue evaluates JSON/TemplateV1 numbers in that range as float64.
		// Decline pushdown for float64 bounds overlapping that rounding range.
		if v.Kind == FieldValueFloat64 && v.Float64 >= 9223372036854775808.0 && v.Float64 <= 18446744073709551616.0 {
			return false
		}
		_, rankOK := fieldValueBSONRankOf(v)
		return rankOK && v.Kind != FieldValueNull
	default:
		return false
	}
}

func (c *Collection) runBeforeSingleCandidateRecheckHook(id []byte) {
	if hook := c.testBeforeSingleCandidateRecheckHook.Load(); hook != nil && *hook != nil {
		(*hook)(id)
	}
}

// applyFirstMatchingCandidate selects candidates for a single-document filtered
// operation (MutateByFilter !Multi, DeleteByFilter !Multi, unsorted FindAndModify)
// and invokes tryApply on each candidate. If a concurrent write causes tryApply's
// atomic predicate recheck to reject the candidate, unindexed scans resume strictly
// after that ID while enforcing the cumulative maxScan budget across continuations.
func (c *Collection) applyFirstMatchingCandidate(ctx context.Context, filter DocumentFilter, maxScan int, scanErrVerb string, tryApply func(id []byte) (bool, error)) (bool, error) {
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return false, err
	}
	meta := c.currentMeta()
	if idx, opts, empty, ok := c.planIndexRangeForFilter(meta, filter, maxScan); ok {
		if empty {
			return false, nil
		}
		ids, truncated, err := c.findByIndexRange(idx.Name, opts)
		if err != nil {
			return false, err
		}
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			c.runBeforeSingleCandidateRecheckHook(id)
			applied, err := tryApply(id)
			if err != nil {
				return false, err
			}
			if applied {
				return true, nil
			}
		}
		if truncated && maxScan > 0 {
			return false, fmt.Errorf("collections: %s exceeded max scan limit %d", scanErrVerb, maxScan)
		}
		return false, nil
	}

	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	var mat *StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	var jsonScratch []byte
	var afterID []byte
	scanned := 0

	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if format == DocumentFormatTemplateV1 && !filter.IsEmpty() {
			if mat != nil {
				_ = mat.Close()
				mat = nil
			}
			var err error
			mat, err = c.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return false, err
			}
		}
		stepLimit := math.MaxInt
		if maxScan > 0 {
			stepLimit = (maxScan - scanned) + 1
		}
		var selectedID []byte
		var err error
		if filter.IsEmpty() && afterID == nil {
			_, err = c.scanDocumentIDsFuncUnchecked(stepLimit, func(id []byte) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				scanned++
				if maxScan > 0 && scanned > maxScan {
					return false, fmt.Errorf("collections: %s exceeded max scan limit %d", scanErrVerb, maxScan)
				}
				selectedID = bytes.Clone(id)
				return false, nil
			})
		} else {
			_, err = c.scanDocumentsFunc(afterID, stepLimit, func(rec DocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				scanned++
				if maxScan > 0 && scanned > maxScan {
					return false, fmt.Errorf("collections: %s exceeded max scan limit %d", scanErrVerb, maxScan)
				}
				if !filter.IsEmpty() {
					ok, matchErr := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
					if matchErr != nil {
						return false, matchErr
					}
					if !ok {
						return true, nil
					}
				}
				selectedID = bytes.Clone(rec.ID)
				return false, nil
			}, false)
		}
		if err != nil {
			return false, err
		}
		if selectedID == nil {
			return false, nil
		}
		c.runBeforeSingleCandidateRecheckHook(selectedID)
		applied, err := tryApply(selectedID)
		if err != nil {
			return false, err
		}
		if applied {
			return true, nil
		}
		afterID = selectedID
	}
}

func (c *Collection) selectCandidateIDsForMultiFilter(ctx context.Context, filter DocumentFilter, maxScan int) ([][]byte, error) {
	compiledFilter, err := compileDocumentFilter(filter)
	if err != nil {
		return nil, err
	}
	meta := c.currentMeta()
	// Check if a secondary index can narrow the candidate set (or prove an empty intersection).
	if idx, opts, empty, ok := c.planIndexRangeForFilter(meta, filter, maxScan); ok {
		if empty {
			return nil, nil
		}
		ids, truncated, err := c.findByIndexRange(idx.Name, opts)
		if err != nil {
			return nil, err
		}
		if truncated && maxScan > 0 {
			return nil, fmt.Errorf("collections: filter exceeded max scan limit %d", maxScan)
		}
		return ids, nil
	}
	// Fallback: bounded primary scan.
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 && !filter.IsEmpty() {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	var ids [][]byte
	scanned := 0
	if filter.IsEmpty() {
		limit := math.MaxInt
		if maxScan > 0 {
			limit = maxScan + 1
		}
		_, err := c.scanDocumentIDsFuncUnchecked(limit, func(id []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			scanned++
			if maxScan > 0 && scanned > maxScan {
				return false, fmt.Errorf("collections: filter exceeded max scan limit %d", maxScan)
			}
			ids = append(ids, bytes.Clone(id))
			return true, nil
		})
		return ids, err
	}
	limit := math.MaxInt
	if maxScan > 0 {
		limit = maxScan + 1
	}
	_, err = c.scanDocumentsFunc(nil, limit, func(rec DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		scanned++
		if maxScan > 0 && scanned > maxScan {
			return false, fmt.Errorf("collections: filter exceeded max scan limit %d", maxScan)
		}
		ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if ok {
			ids = append(ids, bytes.Clone(rec.ID))
		}
		return true, nil
	}, false)
	return ids, err
}

func (c *Collection) planIndexRangeForFilter(meta CollectionMeta, filter DocumentFilter, maxScan int) (IndexDefinition, IndexRangeOptions, bool, bool) {
	return planFilterIndexScan(meta, filter, maxScan)
}

func planFilterIndexScan(meta CollectionMeta, filter DocumentFilter, maxScan int) (IndexDefinition, IndexRangeOptions, bool, bool) {
	if len(filter.Predicates) == 0 {
		return IndexDefinition{}, IndexRangeOptions{}, false, false
	}
	// Group predicates by field and intersect lower/upper bounds on the same field.
	for _, idx := range meta.Indexes {
		if !isAscendingSingleFieldIndex(idx, "") {
			continue
		}
		preds := filter.Predicates
		if shouldDedupeIndexDocumentIDs(idx, meta.Options) {
			// On a multikey (array) index, different predicates on the same field
			// can be satisfied by different array elements, so do not intersect
			// across predicates on the indexed field; narrow using only the first
			// matching predicate and let callers recheck matchStoredDocumentFilter.
			idxField := singleFieldIndexTarget(idx)
			var single [1]FieldPredicate
			found := false
			for _, p := range filter.Predicates {
				if p.Field == idxField {
					single[0] = p
					found = true
					break
				}
			}
			if !found {
				continue
			}
			preds = single[:]
		}
		lower, upper, empty, ok := intersectSingleFieldIndexPredicates(idx, preds, false)
		if !ok {
			continue
		}
		if empty {
			return idx, IndexRangeOptions{}, true, true
		}
		opts := IndexRangeOptions{
			Lower: lower,
			Upper: upper,
			Limit: maxScan,
		}
		return idx, opts, false, true
	}
	return IndexDefinition{}, IndexRangeOptions{}, false, false
}

func applyStoredDocumentMutation(format DocumentFormat, current []byte, mut DocumentMutation, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) ([]byte, bool, error) {
	switch format {
	case DocumentFormatBSON:
		return applyDocumentMutationBSON(current, mut)
	case DocumentFormatTemplateV1:
		if mat == nil {
			return nil, false, errors.New("collections: missing template-v1 materializer")
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return nil, false, err
		}
		*jsonScratch = raw
		updatedJSON, changed, err := applyDocumentMutationJSON(raw, mut)
		if err != nil || !changed {
			return nil, false, err
		}
		encoded, err := EncodeTemplateV1DocumentJSON(updatedJSON)
		if err != nil {
			return nil, false, err
		}
		return encoded, true, nil
	default:
		return applyDocumentMutationJSON(current, mut)
	}
}

func matchStoredDocumentFilter(format DocumentFormat, current []byte, filter DocumentFilter, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) (bool, error) {
	if filter.IsEmpty() {
		return true, nil
	}
	compiled, err := compileDocumentFilter(filter)
	if err != nil {
		return false, err
	}
	return matchCompiledStoredDocumentFilter(format, current, compiled, mat, jsonScratch)
}
