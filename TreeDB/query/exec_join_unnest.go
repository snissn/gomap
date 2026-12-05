package query

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const lookupIndexBatchSize = 512

// streamUnnestDocument extracts array elements at spec.Path natively for JSON,
// BSON, or template-v1 (via MaterializeJSONInto) and invokes emit(elem, idx)
// for each element (or emit(NullValue(), -1) when PreserveEmpty is true and
// the array is missing, null, or empty).
func streamUnnestDocument(
	format collections.DocumentFormat,
	doc []byte,
	pathParts []string,
	preserveEmpty bool,
	preserveScalar bool,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	emit func(elem Value, idx int64) error,
) error {
	switch format {
	case collections.DocumentFormatBSON:
		return streamUnnestBSON(doc, pathParts, preserveEmpty, preserveScalar, &scratch.RowArena, emit)
	case collections.DocumentFormatTemplateV1:
		if mat == nil {
			return fmt.Errorf("%w: template-v1 unnest requires JSON materializer", ErrUnsupportedPlan)
		}
		var err error
		scratch.JSONBuf, err = mat.MaterializeJSONInto(scratch.JSONBuf[:0], doc)
		if err != nil {
			return err
		}
		return streamUnnestJSON(scratch.JSONBuf, pathParts, preserveEmpty, preserveScalar, &scratch.RowArena, emit)
	default:
		return streamUnnestJSON(doc, pathParts, preserveEmpty, preserveScalar, &scratch.RowArena, emit)
	}
}

func streamUnnestJSON(
	doc []byte,
	pathParts []string,
	preserveEmpty bool,
	preserveScalar bool,
	arena *ByteArena,
	emit func(elem Value, idx int64) error,
) error {
	raw, dt, _, err := jsonparser.Get(doc, pathParts...)
	if err != nil {
		if preserveEmpty {
			if preserveScalar {
				return emit(MissingValue(), -1)
			}
			return emit(NullValue(), -1)
		}
		return nil
	}
	if dt != jsonparser.Array {
		if preserveScalar && dt != jsonparser.Null && dt != jsonparser.NotExist {
			v, perr := parseJSONParserValueOpts(raw, dt, arena, preserveScalar)
			if perr != nil {
				return perr
			}
			return emit(v, -1)
		}
		if preserveEmpty {
			return emit(NullValue(), -1)
		}
		return nil
	}
	var idx int64
	var emitErr error
	_, parseErr := jsonparser.ArrayEach(raw, func(val []byte, vdt jsonparser.ValueType, _ int, err error) {
		if emitErr != nil {
			return
		}
		if err != nil {
			emitErr = err
			return
		}
		v, perr := parseJSONParserValueOpts(val, vdt, arena, preserveScalar)
		if perr != nil {
			emitErr = perr
			return
		}
		if e := emit(v, idx); e != nil {
			emitErr = e
			return
		}
		idx++
	})
	if emitErr != nil {
		return emitErr
	}
	if parseErr != nil {
		return parseErr
	}
	if idx == 0 && preserveEmpty {
		if preserveScalar {
			return emit(MissingValue(), -1)
		}
		return emit(NullValue(), -1)
	}
	return nil
}

func streamUnnestBSON(
	doc []byte,
	pathParts []string,
	preserveEmpty bool,
	preserveScalar bool,
	arena *ByteArena,
	emit func(elem Value, idx int64) error,
) error {
	rv, err := bsoncore.Document(doc).LookupErr(pathParts...)
	if err != nil {
		if preserveEmpty {
			if preserveScalar {
				return emit(MissingValue(), -1)
			}
			return emit(NullValue(), -1)
		}
		return nil
	}
	if rv.Type != bsoncore.TypeArray {
		if preserveScalar && rv.Type != bsoncore.TypeNull && rv.Type != bsoncore.TypeUndefined {
			v, verr := bsonCoreValueToQueryValueOpts(rv, arena, preserveScalar)
			if verr != nil {
				return verr
			}
			return emit(v, -1)
		}
		if preserveEmpty {
			return emit(NullValue(), -1)
		}
		return nil
	}
	arr, ok := rv.ArrayOK()
	if !ok {
		if preserveEmpty {
			return emit(NullValue(), -1)
		}
		return nil
	}
	vals, err := arr.Values()
	if err != nil {
		return err
	}
	if len(vals) == 0 {
		if preserveEmpty {
			if preserveScalar {
				return emit(MissingValue(), -1)
			}
			return emit(NullValue(), -1)
		}
		return nil
	}
	for i, bv := range vals {
		v, err := bsonCoreValueToQueryValueOpts(bv, arena, preserveScalar)
		if err != nil {
			return err
		}
		if err := emit(v, int64(i)); err != nil {
			return err
		}
	}
	return nil
}

func bsonCoreValueToQueryValue(rv bsoncore.Value, arena *ByteArena) (Value, error) {
	return bsonCoreValueToQueryValueOpts(rv, arena, true)
}

func bsonCoreValueToQueryValueOpts(rv bsoncore.Value, arena *ByteArena, mongoMode bool) (Value, error) {
	switch rv.Type {
	case bsoncore.TypeNull, bsoncore.TypeUndefined:
		return NullValue(), nil
	case bsoncore.TypeBoolean:
		b, _ := rv.BooleanOK()
		return BoolValue(b), nil
	case bsoncore.TypeInt32:
		n, _ := rv.Int32OK()
		return Int64Value(int64(n)), nil
	case bsoncore.TypeInt64:
		n, _ := rv.Int64OK()
		return Int64Value(n), nil
	case bsoncore.TypeDouble:
		f, _ := rv.DoubleOK()
		return Float64Value(f), nil
	case bsoncore.TypeDecimal128:
		if h, l, ok := rv.Decimal128OK(); ok {
			d := bson.NewDecimal128(h, l)
			if u, err := strconv.ParseUint(d.String(), 10, 64); err == nil && u > math.MaxInt64 {
				return Uint64Value(u), nil
			}
		}
		return Value{}, fmt.Errorf("%w: unsupported BSON type %s", ErrUnsupportedPlan, rv.Type)
	case bsoncore.TypeDateTime:
		dt, _ := rv.DateTimeOK()
		if !mongoMode {
			return Int64Value(dt), nil
		}
		return DateTimeValue(dt), nil
	case bsoncore.TypeObjectID:
		oid, _ := rv.ObjectIDOK()
		return ObjectIDValue(oid), nil
	case bsoncore.TypeString:
		s, _ := rv.StringValueOK()
		if arena != nil {
			cp, err := arena.CopyString(s)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		}
		return StringValue(s), nil
	case bsoncore.TypeBinary:
		subtype, b, _ := rv.BinaryOK()
		if arena != nil {
			cp, err := arena.CopyBytes(b)
			if err != nil {
				return Value{}, err
			}
			return BytesWithSubtypeValue(cp, subtype), nil
		}
		return BytesWithSubtypeValue(bytes.Clone(b), subtype), nil
	case bsoncore.TypeArray:
		arr, _ := rv.ArrayOK()
		vals, err := arr.Values()
		if err != nil {
			return NullValue(), err
		}
		elems := make([]Value, len(vals))
		for i, ev := range vals {
			qv, err := bsonCoreValueToQueryValueOpts(ev, arena, mongoMode)
			if err != nil {
				return Value{}, err
			}
			elems[i] = qv
		}
		return ArrayValue(elems), nil
	case bsoncore.TypeEmbeddedDocument:
		sub, _ := rv.DocumentOK()
		elems, err := sub.Elements()
		if err != nil {
			return NullValue(), err
		}
		kv := make([]Value, 0, len(elems)*2)
		for _, el := range elems {
			k := el.Key()
			qv, err := bsonCoreValueToQueryValueOpts(el.Value(), arena, mongoMode)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(k), qv)
		}
		return ObjectValue(kv), nil
	default:
		return Value{}, fmt.Errorf("%w: unsupported BSON type %s", ErrUnsupportedPlan, rv.Type)
	}
}

// decodeDocumentAsObject decodes a stored document into a KindObject Value.
func decodeDocumentAsObject(
	format collections.DocumentFormat,
	id []byte,
	doc []byte,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
) (Value, error) {
	switch format {
	case collections.DocumentFormatBSON:
		elems, err := bsoncore.Document(doc).Elements()
		if err != nil {
			return NullValue(), err
		}
		kv := make([]Value, 0, (len(elems)+1)*2)
		hasID := false
		for _, el := range elems {
			k := el.Key()
			if k == "_id" {
				hasID = true
			}
			qv, err := bsonCoreValueToQueryValueOpts(el.Value(), nil, decodeExtJSON)
			if err != nil {
				return Value{}, err
			}
			kv = append(kv, StringValue(k), qv)
		}
		if !hasID && len(id) > 0 {
			kv = append(kv, StringValue("_id"), StringValue(string(id)))
		}
		return ObjectValue(kv), nil

	case collections.DocumentFormatTemplateV1:
		if mat == nil {
			return NullValue(), fmt.Errorf("%w: template-v1 object decode requires JSON materializer", ErrUnsupportedPlan)
		}
		var err error
		scratch.JSONBuf, err = mat.MaterializeJSONInto(scratch.JSONBuf[:0], doc)
		if err != nil {
			return NullValue(), err
		}
		return decodeJSONBytesAsObject(id, scratch.JSONBuf, decodeExtJSON)

	default:
		return decodeJSONBytesAsObject(id, doc, decodeExtJSON)
	}
}

func decodeJSONBytesAsObject(id, jsonDoc []byte, decodeExtJSON bool) (Value, error) {
	var kv []Value
	hasID := false
	err := jsonparser.ObjectEach(jsonDoc, func(key, val []byte, dt jsonparser.ValueType, _ int) error {
		if string(key) == "_id" {
			hasID = true
		}
		qv, err := parseJSONParserValueOpts(val, dt, nil, decodeExtJSON)
		if err != nil {
			return err
		}
		kv = append(kv, StringValue(string(key)), CloneValueOwned(qv))
		return nil
	})
	if err != nil {
		return NullValue(), err
	}
	if !hasID && len(id) > 0 {
		kv = append(kv, StringValue("_id"), StringValue(string(id)))
	}
	return ObjectValue(kv), nil
}

// --- Indexed Same-DB Lookup ---

type stagedRow struct {
	id       []byte
	tuple    []Value
	doc      []byte
	score    float64
	hasScore bool
}

func (cp *CompiledPlan) applyLookup(
	ctx context.Context,
	rows []stagedRow,
	stats *ExecutionStats,
) ([]stagedRow, error) {
	spec := cp.plan.Lookup
	if spec == nil || len(rows) == 0 {
		return rows, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	foreignCol, err := cp.resolver.OpenCollection(spec.ForeignCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) && spec.JoinKind == JoinLeftArray {
			for i := range rows {
				rows[i].tuple[cp.lookupAsIdx] = ArrayValue([]Value{})
			}
			return rows, nil
		}
		return nil, fmt.Errorf("%w: open foreign collection %q: %v", ErrUnsupportedPlan, spec.ForeignCollection, err)
	}
	if foreignCol == nil {
		return nil, fmt.Errorf("%w: foreign collection %q is nil", ErrUnsupportedPlan, spec.ForeignCollection)
	}

	var (
		foreignRLSEnforced bool
		foreignRLSPrinc    collections.Principal
		foreignRLSPolicy   collections.RLSPolicy
	)
	if foreignCol.RLSEnabled() {
		fp, fpol, fbypass, rlsErr := foreignCol.ResolveRLSPrincipal(ctx)
		if rlsErr != nil {
			return nil, rlsErr
		}
		if !fbypass {
			foreignRLSEnforced = true
			foreignRLSPrinc = fp
			foreignRLSPolicy = fpol
		}
	}

	maxMem := cp.opts.effectiveMaxMemoryBytes()
	foreignView, err := foreignCol.OpenCollectionReadViewContext(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = foreignView.Close() }()
	foreignMeta, err := foreignView.Meta()
	if err != nil {
		return nil, err
	}
	foreignFmt := foreignMeta.Options.DocumentFormat

	// Collect unique non-null local join keys.
	uniqueKeys := make([]Value, 0, min(len(rows), 256))
	seenHashes := make(map[uint64][]int, min(len(rows), 256))
	for i := range rows {
		var lv Value
		if cp.lookupLocalIdx == specialSlotID {
			lv = StringBytesValue(rows[i].id)
		} else if cp.lookupLocalIdx >= 0 && cp.lookupLocalIdx < len(rows[i].tuple) {
			lv = rows[i].tuple[cp.lookupLocalIdx]
			if len(cp.lookupLocalSubPath) > 0 {
				lv = traverseObjectPath(lv, cp.lookupLocalSubPath)
			}
		}
		if cp.opts.NullSemantics == NullSemanticsSQL && lv.IsNullOrMissing() {
			continue
		}
		addUniqueKey := func(k Value) {
			h := HashValue(k)
			for _, idx := range seenHashes[h] {
				if ValuesEqualForGroup(uniqueKeys[idx], k, cp.opts.NullSemantics) {
					return
				}
			}
			seenHashes[h] = append(seenHashes[h], len(uniqueKeys))
			uniqueKeys = append(uniqueKeys, k)
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray && len(lv.Elems) == 0 {
			lv = NullValue()
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray {
			for _, elem := range lv.Elems {
				addUniqueKey(elem)
			}
		} else {
			addUniqueKey(lv)
		}
	}

	// Build join match index: hash -> list of (foreignKey, foreignObject).
	type foreignMatch struct {
		docSeq int
		key    Value
		obj    Value
	}
	foreignMap := make(map[uint64][]foreignMatch, len(uniqueKeys))
	nextForeignSeq := 0
	var memUsed int64
	for i := range rows {
		memUsed += int64(len(rows[i].id)) + int64(len(rows[i].doc)) + int64(len(rows[i].tuple))*valueElemSize
		for _, tv := range rows[i].tuple {
			memUsed += ValueApproxBytes(tv)
		}
	}

	addForeignMatch := func(k, obj Value) error {
		nextForeignSeq++
		seq := nextForeignSeq
		if cp.opts.NullSemantics == NullSemanticsMongo && k.Kind == KindArray {
			var seenForeignKeys map[uint64][]Value
			if len(k.Elems) > 8 {
				seenForeignKeys = make(map[uint64][]Value, len(k.Elems))
			}
			for ei, elem := range k.Elems {
				h := HashValue(elem)
				dup := false
				if seenForeignKeys != nil {
					for _, prev := range seenForeignKeys[h] {
						if ValuesEqualForGroup(prev, elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
					if !dup {
						seenForeignKeys[h] = append(seenForeignKeys[h], elem)
					}
				} else {
					for pi := 0; pi < ei; pi++ {
						if ValuesEqualForGroup(k.Elems[pi], elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
				}
				if dup {
					continue
				}
				memUsed += ValueApproxBytes(elem) + 32
				if maxMem > 0 && memUsed > maxMem {
					return ErrMemoryLimitExceeded
				}
				foreignMap[h] = append(foreignMap[h], foreignMatch{docSeq: seq, key: elem, obj: obj})
			}
		}
		memUsed += ValueApproxBytes(k) + ValueApproxBytes(obj) + 32
		if maxMem > 0 && memUsed > maxMem {
			return ErrMemoryLimitExceeded
		}
		h := HashValue(k)
		foreignMap[h] = append(foreignMap[h], foreignMatch{docSeq: seq, key: k, obj: obj})
		return nil
	}

	// Check which lookup strategy applies.
	foreignIdxName, foreignIdxVT := findSingleOrPrefixIndex(foreignMeta, spec.ForeignField)
	if foreignRLSEnforced {
		// Force Strategy 1 or Strategy 3 where full foreign documents are available for RLS checks.
		foreignIdxName = ""
	}
	if foreignIdxName != "" {
		for _, k := range uniqueKeys {
			if !valueCompatibleForIndexEquality(foreignIdxVT, foreignFmt, k) {
				foreignIdxName = ""
				break
			}
		}
	}

	switch {
	case spec.ForeignField == "_id" && foreignFmt != collections.DocumentFormatBSON && cp.opts.NullSemantics != NullSemanticsMongo:
		// Strategy 1: direct _id point lookups.
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		var mat *collections.StoredDocumentJSONMaterializer
		if foreignFmt == collections.DocumentFormatTemplateV1 {
			mat, err = foreignCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			defer mat.Close()
		}
		var proj *collections.RowFieldProjector
		if len(spec.ForeignFields) > 0 {
			proj, err = foreignCol.NewRowFieldProjector(spec.ForeignFields, collections.RowFieldProjectorOptions{})
			if err != nil {
				return nil, err
			}
			defer proj.Close()
			scratch.EnsureTuple(len(spec.ForeignFields))
		}
		for i, k := range uniqueKeys {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			// Foreign document IDs on JSON/TemplateV1 collections are KindString;
			// non-string local keys (e.g. int64, float64, bytes, bool) never match.
			if k.Kind != KindString {
				continue
			}
			keyBytes := k.Bytes
			var found bool
			var docFmt collections.DocumentFormat
			scratch.DocBuf, docFmt, found, err = foreignView.GetIntoWithFormat(keyBytes, scratch.DocBuf[:0])
			if err != nil {
				return nil, err
			}
			stats.PrimaryDocsRead++
			if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead > cp.opts.MaxScanDocs {
				return nil, ErrScanLimitExceeded
			}
			if !found {
				scratch.RowArena.Reset()
				continue
			}
			if foreignRLSEnforced {
				checkDoc := scratch.DocBuf
				if docFmt == collections.DocumentFormatTemplateV1 && mat != nil && len(checkDoc) > 0 {
					var matErr error
					checkDoc, matErr = mat.StoredDocumentJSON(checkDoc)
					if matErr != nil {
						return nil, matErr
					}
				}
				allowed, rlsErr := foreignCol.CheckRLSRead(ctx, foreignRLSPrinc, foreignRLSPolicy, checkDoc)
				if rlsErr != nil {
					return nil, rlsErr
				}
				if !allowed {
					scratch.RowArena.Reset()
					continue
				}
			}
			var obj Value
			if proj != nil {
				_, err = proj.Extract(scratch.DocBuf, scratch.Projected)
				if err != nil {
					return nil, err
				}
				fVals := make([]Value, len(spec.ForeignFields))
				for fi, fn := range spec.ForeignFields {
					var fv Value
					if scratch.Projected[fi].Kind == collections.ProjectedScalarOther {
						fv, err = extractStructuredFieldValue(docFmt, scratch.DocBuf, fn, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
						if err != nil {
							return nil, err
						}
					} else {
						fv = ValueFromProjectedScalar(scratch.Projected[fi])
					}
					fVals[fi] = CloneValueOwned(fv)
				}
				obj = buildProjectedForeignObject(spec.ForeignFields, fVals)
			} else {
				obj, err = decodeDocumentAsObject(docFmt, keyBytes, scratch.DocBuf, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
				if err != nil {
					return nil, err
				}
			}
			stats.FullDocsMaterialized++
			if err := addForeignMatch(CloneValueOwned(k), obj); err != nil {
				return nil, err
			}
			scratch.RowArena.Reset()
		}

	case foreignIdxName != "":
		// Strategy 2: chunked IndexedPredicateIn (512 keys/batch) via QueryRowsWithIndexes.
		projFields := spec.ForeignFields
		needFullObj := len(projFields) == 0
		var reqFields []string
		if !needFullObj {
			reqFields = append([]string{spec.ForeignField}, projFields...)
		} else {
			reqFields = []string{spec.ForeignField}
		}

		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		var mat *collections.StoredDocumentJSONMaterializer
		if foreignFmt == collections.DocumentFormatTemplateV1 {
			mat, err = foreignCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			defer mat.Close()
		}

		for start := 0; start < len(uniqueKeys); start += lookupIndexBatchSize {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			end := start + lookupIndexBatchSize
			if end > len(uniqueKeys) {
				end = len(uniqueKeys)
			}
			batchVals := make([]any, end-start)
			for i := start; i < end; i++ {
				batchVals[i-start] = ValueToAny(uniqueKeys[i])
			}
			res, err := foreignView.QueryRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
				Predicates: []collections.IndexedScalarPredicate{
					{
						IndexName: foreignIdxName,
						Op:        collections.IndexedPredicateIn,
						Values:    batchVals,
					},
				},
				ProjectFields: reqFields,
			})
			if err != nil {
				return nil, err
			}
			stats.IndexCandidates += res.Diagnostics.IndexCandidates
			stats.PrimaryDocsRead += res.Diagnostics.RowsFetched
			if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead > cp.opts.MaxScanDocs {
				return nil, ErrScanLimitExceeded
			}
			for _, r := range res.Rows {
				fk := CloneValueOwned(ValueFromProjectedScalar(r.Values[0]))
				var obj Value
				if !needFullObj {
					fVals := make([]Value, len(projFields))
					var docLoaded, docFound bool
					var rowFmt collections.DocumentFormat
					for fi, fn := range projFields {
						var fv Value
						if r.Values[fi+1].Kind == collections.ProjectedScalarOther {
							if !docLoaded {
								scratch.DocBuf, rowFmt, docFound, err = foreignView.GetIntoWithFormat(r.ID, scratch.DocBuf[:0])
								if err != nil {
									return nil, err
								}
								stats.PrimaryDocsRead++
								if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead > cp.opts.MaxScanDocs {
									return nil, ErrScanLimitExceeded
								}
								docLoaded = true
							}
							if docFound && len(scratch.DocBuf) > 0 {
								fv, err = extractStructuredFieldValue(rowFmt, scratch.DocBuf, fn, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
								if err != nil {
									return nil, err
								}
							} else {
								fv = NullValue()
							}
						} else {
							fv = ValueFromProjectedScalar(r.Values[fi+1])
						}
						fVals[fi] = CloneValueOwned(fv)
					}
					obj = buildProjectedForeignObject(projFields, fVals)
				} else {
					if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead >= cp.opts.MaxScanDocs {
						return nil, ErrScanLimitExceeded
					}
					var found bool
					var docFmt collections.DocumentFormat
					scratch.DocBuf, docFmt, found, err = foreignView.GetIntoWithFormat(r.ID, scratch.DocBuf[:0])
					if err != nil {
						return nil, err
					}
					stats.PrimaryDocsRead++
					if !found {
						continue
					}
					obj, err = decodeDocumentAsObject(docFmt, r.ID, scratch.DocBuf, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
					if err != nil {
						return nil, err
					}
					stats.FullDocsMaterialized++
				}
				if err := addForeignMatch(fk, obj); err != nil {
					return nil, err
				}
				scratch.RowArena.Reset()
			}
		}

	default:
		// Strategy 3: bounded MaxMemoryBytes arena hash table fallback via scan.
		projFields := append([]string{spec.ForeignField}, spec.ForeignFields...)
		needFullObj := len(spec.ForeignFields) == 0
		baseProj, err := foreignCol.NewRowFieldProjector(projFields, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer baseProj.Close()

		var mat *collections.StoredDocumentJSONMaterializer
		if foreignFmt == collections.DocumentFormatTemplateV1 {
			mat, err = foreignCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			defer mat.Close()
		}

		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		scratch.EnsureTuple(len(projFields))

		err = foreignCol.ScanBorrowedDocumentsParallel(ctx, collections.ParallelRowScanOptions{Workers: 1}, func(_ int, next func() (collections.BorrowedDocumentRecord, bool, error)) error {
			var n int64
			for {
				if n&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
				if foreignRLSEnforced {
					checkDoc := rec.Document
					if foreignFmt == collections.DocumentFormatTemplateV1 && mat != nil && len(checkDoc) > 0 {
						var matErr error
						checkDoc, matErr = mat.StoredDocumentJSON(checkDoc)
						if matErr != nil {
							return matErr
						}
					}
					allowed, rlsErr := foreignCol.CheckRLSRead(ctx, foreignRLSPrinc, foreignRLSPolicy, checkDoc)
					if rlsErr != nil {
						return rlsErr
					}
					if !allowed {
						continue
					}
				}
				n++
				stats.PrimaryDocsRead++
				if cp.opts.MaxScanDocs > 0 && (n > cp.opts.MaxScanDocs || stats.PrimaryDocsRead > cp.opts.MaxScanDocs) {
					return ErrScanLimitExceeded
				}
				_, err = baseProj.Extract(rec.Document, scratch.Projected)
				if err != nil {
					return err
				}
				var fk Value
				if scratch.Projected[0].Kind == collections.ProjectedScalarOther {
					fk, err = extractStructuredFieldValue(foreignFmt, rec.Document, spec.ForeignField, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
					if err != nil {
						return err
					}
				} else {
					fk = ValueFromProjectedScalar(scratch.Projected[0])
				}
				if cp.opts.NullSemantics == NullSemanticsSQL && fk.IsNullOrMissing() {
					scratch.RowArena.Reset()
					continue
				}
				// Only retain foreign rows whose join key is needed by at least one local row!
				needed := false
				checkKeyNeeded := func(cand Value) bool {
					fh := HashValue(cand)
					for _, idx := range seenHashes[fh] {
						if ValuesEqualForGroup(uniqueKeys[idx], cand, cp.opts.NullSemantics) {
							return true
						}
					}
					return false
				}
				needed = checkKeyNeeded(fk)
				if !needed && cp.opts.NullSemantics == NullSemanticsMongo && fk.Kind == KindArray {
					for _, elem := range fk.Elems {
						if checkKeyNeeded(elem) {
							needed = true
							break
						}
					}
				}
				if !needed {
					scratch.RowArena.Reset()
					continue
				}
				var obj Value
				if !needFullObj {
					fVals := make([]Value, len(spec.ForeignFields))
					for fi, fn := range spec.ForeignFields {
						var fv Value
						if scratch.Projected[fi+1].Kind == collections.ProjectedScalarOther {
							fv, err = extractStructuredFieldValue(foreignFmt, rec.Document, fn, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
							if err != nil {
								return err
							}
						} else {
							fv = ValueFromProjectedScalar(scratch.Projected[fi+1])
						}
						fVals[fi] = CloneValueOwned(fv)
					}
					obj = buildProjectedForeignObject(spec.ForeignFields, fVals)
				} else {
					obj, err = decodeDocumentAsObject(foreignFmt, rec.ID, rec.Document, mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
					if err != nil {
						return err
					}
					stats.FullDocsMaterialized++
				}
				if err := addForeignMatch(CloneValueOwned(fk), obj); err != nil {
					return err
				}
				scratch.RowArena.Reset()
			}
		})
		if err != nil {
			return nil, err
		}
	}

	if memUsed > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = memUsed
	}

	// Probe foreignMap for each local row and emit joined rows according to JoinKind.
	out := make([]stagedRow, 0, len(rows))
	var matchScratch []Value
	outMem := memUsed
	for i := range rows {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		r := rows[i]
		var lv Value
		if cp.lookupLocalIdx == specialSlotID {
			lv = StringBytesValue(r.id)
		} else if cp.lookupLocalIdx >= 0 && cp.lookupLocalIdx < len(r.tuple) {
			lv = r.tuple[cp.lookupLocalIdx]
			if len(cp.lookupLocalSubPath) > 0 {
				lv = traverseObjectPath(lv, cp.lookupLocalSubPath)
			}
		}
		matchScratch = matchScratch[:0]
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray && len(lv.Elems) == 0 {
			lv = NullValue()
		}
		if cp.opts.NullSemantics == NullSemanticsMongo && lv.Kind == KindArray {
			var seenSeqs []int
			var seenSeqSet map[int]struct{}
			var seenLocalKeys map[uint64][]Value
			if len(lv.Elems) > 8 {
				seenLocalKeys = make(map[uint64][]Value, len(lv.Elems))
			}
			for ei, elem := range lv.Elems {
				h := HashValue(elem)
				dup := false
				if seenLocalKeys != nil {
					for _, prev := range seenLocalKeys[h] {
						if ValuesEqualForGroup(prev, elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
					if !dup {
						seenLocalKeys[h] = append(seenLocalKeys[h], elem)
					}
				} else {
					for pi := 0; pi < ei; pi++ {
						if ValuesEqualForGroup(lv.Elems[pi], elem, cp.opts.NullSemantics) {
							dup = true
							break
						}
					}
				}
				if dup {
					continue
				}
				for _, m := range foreignMap[h] {
					if ValuesEqualForGroup(m.key, elem, cp.opts.NullSemantics) {
						if seenSeqSet != nil {
							if _, ok := seenSeqSet[m.docSeq]; !ok {
								seenSeqSet[m.docSeq] = struct{}{}
								matchScratch = append(matchScratch, m.obj)
							}
						} else {
							already := false
							for _, s := range seenSeqs {
								if s == m.docSeq {
									already = true
									break
								}
							}
							if !already {
								seenSeqs = append(seenSeqs, m.docSeq)
								if len(seenSeqs) > 8 {
									seenSeqSet = make(map[int]struct{}, len(seenSeqs)*2)
									for _, s := range seenSeqs {
										seenSeqSet[s] = struct{}{}
									}
								}
								matchScratch = append(matchScratch, m.obj)
							}
						}
					}
				}
			}
		} else if cp.opts.NullSemantics != NullSemanticsSQL || !lv.IsNullOrMissing() {
			h := HashValue(lv)
			for _, m := range foreignMap[h] {
				if ValuesEqualForGroup(m.key, lv, cp.opts.NullSemantics) {
					matchScratch = append(matchScratch, m.obj)
				}
			}
		}

		switch spec.JoinKind {
		case JoinLeftArray:
			if len(matchScratch) > 0 {
				outMem += int64(len(matchScratch)) * valueElemSize
				if maxMem > 0 && outMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
			}
			arr := make([]Value, len(matchScratch))
			copy(arr, matchScratch)
			r.tuple[cp.lookupAsIdx] = ArrayValue(arr)
			out = append(out, r)

		case JoinInner:
			for mi, m := range matchScratch {
				if mi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				outMem += int64(len(r.tuple))*valueElemSize + int64(len(r.id)) + 64
				if maxMem > 0 && outMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				tup := make([]Value, len(r.tuple))
				copy(tup, r.tuple)
				tup[cp.lookupAsIdx] = m
				out = append(out, stagedRow{
					id:       r.id,
					tuple:    tup,
					doc:      r.doc,
					score:    r.score,
					hasScore: r.hasScore,
				})
			}

		case JoinLeft:
			if len(matchScratch) == 0 {
				r.tuple[cp.lookupAsIdx] = NullValue()
				out = append(out, r)
			} else {
				for mi, m := range matchScratch {
					if mi&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return nil, err
						}
					}
					outMem += int64(len(r.tuple))*valueElemSize + int64(len(r.id)) + 64
					if maxMem > 0 && outMem > maxMem {
						return nil, ErrMemoryLimitExceeded
					}
					tup := make([]Value, len(r.tuple))
					copy(tup, r.tuple)
					tup[cp.lookupAsIdx] = m
					out = append(out, stagedRow{
						id:       r.id,
						tuple:    tup,
						doc:      r.doc,
						score:    r.score,
						hasScore: r.hasScore,
					})
				}
			}
		}
	}
	if outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}
	return out, nil
}

func buildProjectedForeignObject(fields []string, vals []Value) Value {
	hasNested := false
	for _, fn := range fields {
		if strings.Contains(fn, ".") {
			hasNested = true
			break
		}
	}
	if !hasNested {
		kv := make([]Value, 0, len(fields)*2)
		for i, fn := range fields {
			kv = append(kv, StringValue(fn), vals[i])
		}
		return ObjectValue(kv)
	}
	var root []Value
	for i, fn := range fields {
		parts := strings.Split(fn, ".")
		root = setNestedObjectField(root, parts, vals[i])
	}
	return ObjectValue(root)
}

func setNestedObjectField(kv []Value, parts []string, val Value) []Value {
	if len(parts) == 0 {
		return kv
	}
	key := parts[0]
	if len(parts) == 1 {
		for i := 0; i+1 < len(kv); i += 2 {
			if kv[i].Kind == KindString && string(kv[i].Bytes) == key {
				kv[i+1] = val
				return kv
			}
		}
		return append(kv, StringValue(key), val)
	}
	for i := 0; i+1 < len(kv); i += 2 {
		if kv[i].Kind == KindString && string(kv[i].Bytes) == key {
			if kv[i+1].Kind != KindObject {
				if val.Kind == KindMissing {
					return kv
				}
				kv[i+1] = ObjectValue(setNestedObjectField(nil, parts[1:], val))
				return kv
			}
			kv[i+1] = ObjectValue(setNestedObjectField(kv[i+1].Elems, parts[1:], val))
			return kv
		}
	}
	child := setNestedObjectField(nil, parts[1:], val)
	return append(kv, StringValue(key), ObjectValue(child))
}

func findSingleOrPrefixIndex(meta collections.CollectionMeta, field string) (string, collections.IndexValueType) {
	for _, idx := range meta.Indexes {
		if idx.Sparse || idx.PartialFilter != nil || idx.MultiKey || meta.Options.AllowArrayValuesInIndex {
			continue
		}
		comps := indexComponentFields(idx)
		if len(comps) > 0 && comps[0] == field {
			return idx.Name, idx.ValueType
		}
	}
	return "", ""
}

func splitUnnestPath(path string) []string {
	p := strings.TrimSpace(path)
	p = strings.TrimPrefix(p, "$.")
	p = strings.TrimPrefix(p, "$")
	if p == "" {
		return nil
	}
	return strings.Split(p, ".")
}

// extractStructuredFieldValue decodes a non-scalar (array or object) field from
// rawDoc into a typed KindArray/KindObject Value when RowFieldProjector emits
// ProjectedScalarOther. Scalar fields never invoke this helper.
func extractStructuredFieldValue(
	format collections.DocumentFormat,
	rawDoc []byte,
	fieldPath string,
	mat *collections.StoredDocumentJSONMaterializer,
	scratch *ExecutorScratch,
	decodeExtJSON bool,
) (Value, error) {
	if len(rawDoc) == 0 {
		return MissingValue(), nil
	}
	parts := splitUnnestPath(fieldPath)
	if len(parts) == 0 {
		return MissingValue(), nil
	}
	if format == collections.DocumentFormatBSON {
		rv, err := bsoncore.Document(rawDoc).LookupErr(parts...)
		if err != nil {
			return MissingValue(), nil
		}
		if rv.Type == bsoncore.TypeDecimal128 {
			h, l, ok := rv.Decimal128OK()
			if !ok {
				return Value{}, fmt.Errorf("%w: invalid BSON Decimal128", ErrUnsupportedPlan)
			}
			ds := bson.NewDecimal128(h, l).String()
			if r, rok := new(big.Rat).SetString(ds); rok && r.IsInt() {
				if num := r.Num(); num.IsInt64() {
					return Int64Value(num.Int64()), nil
				}
			}
			return Value{}, fmt.Errorf("%w: BSON Decimal128 %s is not an exact int64", ErrUnsupportedPlan, ds)
		}
		return bsonCoreValueToQueryValueOpts(rv, &scratch.RowArena, decodeExtJSON)
	}
	jsonDoc := rawDoc
	if format == collections.DocumentFormatTemplateV1 {
		if mat == nil {
			return NullValue(), nil
		}
		var err error
		scratch.JSONBuf, err = mat.MaterializeJSONInto(scratch.JSONBuf[:0], rawDoc)
		jsonDoc = scratch.JSONBuf
		if err != nil {
			return Value{}, err
		}
		scratch.JSONBuf = jsonDoc[:0]
	}
	val, dt, _, err := jsonparser.Get(jsonDoc, parts...)
	if err != nil {
		if err == jsonparser.KeyPathNotFoundError {
			return MissingValue(), nil
		}
		return Value{}, err
	}
	return parseJSONParserValueOpts(val, dt, &scratch.RowArena, decodeExtJSON)
}
