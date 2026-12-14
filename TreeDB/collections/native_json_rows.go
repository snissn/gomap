package collections

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

// A row owns its first captured document, latest staged document and optional
// scalar state for that latest document. Nil documents denote absence. This
// same finite reduction is used by foreground and replay; it owns no engine/root,
// publication authority or callback.
type nativeJSONRow struct {
	id, opening, current []byte
	// This immutable encoded scalar state belongs to current, under this row's
	// captured schema and original stage receipt. Replay/array rows leave it nil.
	currentState orderedDocumentIndexState
	// currentExclusive reports that current is backed by a freshly allocated
	// buffer exclusively owned by this transaction (never borrowed from an
	// immutable memtable entry or already aliased by a staged WAL member).
	currentExclusive bool
	// modified reports that this row was mutated in-place by a primary-only
	// BSON $set update in this transaction, allowing commit finalization to
	// skip missing, unmatched, and unchanged rows.
	modified bool
}
type nativeJSONRows struct {
	rows       []nativeJSONRow
	inlineRows [8]nativeJSONRow
}

func (p *nativeJSONRows) find(id []byte) *nativeJSONRow {
	i := sort.Search(len(p.rows), func(i int) bool { return bytes.Compare(p.rows[i].id, id) >= 0 })
	if i < len(p.rows) && bytes.Equal(p.rows[i].id, id) {
		return &p.rows[i]
	}
	return nil
}
func (p *nativeJSONRows) touch(id []byte, read func([]byte) ([]byte, error), admit func(uint64) error) (*nativeJSONRow, error) {
	if row := p.find(id); row != nil {
		return row, nil
	}
	value, err := read(id)
	if errors.Is(err, tree.ErrKeyNotFound) {
		value = nil
	} else if err != nil {
		return nil, err
	}
	return p.insertTouched(id, value, admit)
}

func (p *nativeJSONRows) insertTouched(id, value []byte, admit func(uint64) error) (*nativeJSONRow, error) {
	return p.insertTouchedOwnedValue(id, value, false, admit)
}

func (p *nativeJSONRows) insertTouchedOwnedValue(id, value []byte, valueOwnedAndAdmitted bool, admit func(uint64) error) (*nativeJSONRow, error) {
	return p.insertTouchedOwned(id, value, false, valueOwnedAndAdmitted, admit)
}

func (p *nativeJSONRows) insertTouchedOwned(id, value []byte, idOwnedAndAdmitted, valueOwnedAndAdmitted bool, admit func(uint64) error) (*nativeJSONRow, error) {
	return p.insertTouchedOwnedCore(id, value, idOwnedAndAdmitted, valueOwnedAndAdmitted, admit, nil, nil)
}

func (p *nativeJSONRows) insertTouchedOwnedWithTxn(t *NativeJSONTxn, g *nativeJSONTxnBinding, id, value []byte, idOwnedAndAdmitted, valueOwnedAndAdmitted bool) (*nativeJSONRow, error) {
	return p.insertTouchedOwnedCore(id, value, idOwnedAndAdmitted, valueOwnedAndAdmitted, nil, t, g)
}

func (p *nativeJSONRows) insertTouchedOwnedCore(id, value []byte, idOwnedAndAdmitted, valueOwnedAndAdmitted bool, admit func(uint64) error, txn *NativeJSONTxn, g *nativeJSONTxnBinding) (*nativeJSONRow, error) {
	var charge uint64
	if !idOwnedAndAdmitted {
		charge = memtable.COWAllocationCharge(uint64(len(id)))
	}
	if !(valueOwnedAndAdmitted && value != nil) {
		valCharge := memtable.COWAllocationCharge(uint64(len(value)))
		if valCharge > ^uint64(0)-charge {
			return nil, memtable.ErrCOWCapacity
		}
		charge += valCharge
	}
	growCapacity := 0
	useInline := false
	if len(p.rows) == cap(p.rows) {
		if cap(p.rows) == 0 {
			useInline = true
		} else {
			growCapacity = 2 * cap(p.rows)
			if growCapacity < 0 || uint64(growCapacity) > ^uint64(0)/uint64(unsafe.Sizeof(nativeJSONRow{})) {
				return nil, memtable.ErrCOWCapacity
			}
			growCharge := memtable.COWAllocationCharge(uint64(growCapacity) * uint64(unsafe.Sizeof(nativeJSONRow{})))
			if growCharge > ^uint64(0)-charge {
				return nil, memtable.ErrCOWCapacity
			}
			charge += growCharge
		}
	}
	if charge != 0 {
		var err error
		if txn != nil {
			err = txn.admitStage(g, charge)
		} else {
			err = admit(charge)
		}
		if err != nil {
			return nil, err
		}
	}
	if useInline {
		p.rows = p.inlineRows[:0]
	} else if growCapacity != 0 {
		next := make([]nativeJSONRow, len(p.rows), growCapacity)
		copy(next, p.rows)
		p.rows = next
	}
	i := sort.Search(len(p.rows), func(i int) bool { return bytes.Compare(p.rows[i].id, id) >= 0 })
	p.rows = append(p.rows, nativeJSONRow{})
	copy(p.rows[i+1:], p.rows[i:])
	var owned []byte
	var exclusive bool
	if valueOwnedAndAdmitted && value != nil {
		owned = value
	} else {
		owned = bytes.Clone(value)
		exclusive = owned != nil
	}
	ownedID := id
	if !idOwnedAndAdmitted {
		ownedID = bytes.Clone(id)
	}
	p.rows[i] = nativeJSONRow{id: ownedID, opening: owned, current: owned, currentExclusive: exclusive}
	return &p.rows[i], nil
}

// nativeJSONFinalRows is the maintained pure old/new-effect boundary. It is
// independent of command kind: inserts have no old state, deletes no new state.
func nativeJSONFinalRows(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	return nativeJSONFinalRowsWithMode(name, meta, rows, admit, prepareScratch, updateBatchModeAny)
}

func nativeJSONFinalRowsWithMode(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	return nativeJSONFinalRowsResolved(name, meta, rows, admit, prepareScratch, mode, nil)
}

type nativeJSONResolvedFinalRows struct {
	valid    bool
	options  collectionOptions
	changed  []preparedBatchUpdate
	runtimes []indexRuntime
}

func nativeJSONFinalRowsResolved(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	return nativeJSONFinalRowsResolvedWithSchema(name, nil, meta, rows, admit, prepareScratch, mode, resolver)
}

func nativeJSONFinalRowsResolvedWithSchema(name string, schema *nativeSchemaState, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	opts, changed, runtimes, err := resolveNativeJSONFinalRowsWithSchema(name, schema, meta, rows, admit, prepareScratch, mode, resolver)
	if err != nil {
		return nil, nil, nil, err
	}
	if mode == updateBatchModeNoSecondaryUniqueIndexChanges {
		return nil, changed, runtimes, nil
	}
	plan, err := finishNativeJSONFinalRowsPlanWithSchema(name, schema, opts, runtimes, changed, admit)
	return plan, changed, runtimes, err
}

func resolveNativeJSONFinalRows(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (collectionOptions, []preparedBatchUpdate, []indexRuntime, error) {
	return resolveNativeJSONFinalRowsWithSchema(name, nil, meta, rows, admit, prepareScratch, mode, resolver)
}

func resolveNativeJSONFinalRowsWithSchema(name string, schema *nativeSchemaState, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (collectionOptions, []preparedBatchUpdate, []indexRuntime, error) {
	// Runtime descriptors are allocated before per-row parsing unless reused
	// from the immutable schema state; admit them first when allocating.
	headerCharge, err := nativeJSONIndexedPlanCharge(meta, nil, nil)
	if err != nil {
		return collectionOptions{}, nil, nil, err
	}
	cachedPlanner := schema != nil && schema.plannerOK && schema.meta != nil && schema.meta.Name == meta.Name
	if !cachedPlanner {
		if err = admit(headerCharge); err != nil {
			return collectionOptions{}, nil, nil, err
		}
	}
	planner, err := nativeJSONInsertPlannerForSchema(schema, meta)
	if err != nil {
		return collectionOptions{}, nil, nil, err
	}
	planner.options.templateResolver = resolver
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		return collectionOptions{}, nil, nil, err
	}
	// One maintained arena owns every retained old/new state. Multi-value
	// extraction keeps its own normalized reference slices; reserve those
	// retained slices before the original parser allocates them.
	var (
		totalCharge uint64
		bytesCap    int
		stateCount  int
		maxDocument int
	)
	if cachedPlanner {
		totalCharge = headerCharge
	}
	addArrayCharge := func(count int, size uint64) bool {
		if count < 0 || size == 0 || uint64(count) > ^uint64(0)/size {
			return false
		}
		n := memtable.COWAllocationCharge(uint64(count) * size)
		if n > ^uint64(0)-totalCharge {
			return false
		}
		totalCharge += n
		return true
	}
	if !addArrayCharge(len(rows.rows), uint64(unsafe.Sizeof(preparedBatchUpdate{}))) {
		return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
	}
	for _, row := range rows.rows {
		for position, doc := range [2][]byte{row.opening, row.current} {
			if doc == nil || (position == 1 && row.currentState != nil) {
				continue
			}
			capacity, err := nativeJSONDocumentEncodedCapacity(doc, meta)
			if err != nil || capacity > int(^uint(0)>>1)-bytesCap || len(runtimes) > int(^uint(0)>>1)-stateCount {
				return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
			}
			bytesCap += capacity
			stateCount += len(runtimes)
			source, scalar := nativeJSONIndexedDocumentSource(doc, meta)
			for _, index := range meta.Indexes {
				if !scalar && (index.MultiKey || meta.Options.AllowArrayValuesInIndex) {
					// Every array value occupies at least one source byte.
					// The maintained parser allocates a reference for every
					// input element before sorting/deduplicating it.
					if !addArrayCharge(len(doc), uint64(unsafe.Sizeof([]byte{}))) {
						return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
					}
				}
			}
			if len(runtimes) != 0 {
				maxDocument = max(maxDocument, source)
			}
		}
	}
	if maxDocument > int(^uint(0)>>1)-bytesCap {
		return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
	}
	byteArenaCap := bytesCap + maxDocument
	// Admit each actual backing once. Source-sized scalar/value bounds cover
	// encoded images before parsing; decoder scratch has its separate high-water
	// receipt. The final arena never grows while old/new states borrow it.
	if !addArrayCharge(byteArenaCap, 1) ||
		!addArrayCharge(stateCount, uint64(unsafe.Sizeof([][]byte{}))) ||
		!addArrayCharge(stateCount, uint64(unsafe.Sizeof([]byte{}))) {
		return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
	}
	if totalCharge != 0 {
		if err = admit(totalCharge); err != nil {
			return collectionOptions{}, nil, nil, err
		}
	}
	var byteBuf []byte
	if byteArenaCap > 0 {
		byteBuf = make([]byte, 0, byteArenaCap)
	}
	encoder := indexEncodeArena{
		buf:       byteBuf[:0:bytesCap],
		scratch:   byteBuf[bytesCap:bytesCap:byteArenaCap],
		states:    make([][][]byte, 0, stateCount),
		valueRefs: make([][]byte, 0, stateCount),
	}
	changed := make([]preparedBatchUpdate, 0, len(rows.rows))
	stats := CollectionUpdateStats{}
	for i, row := range rows.rows {
		item := preparedBatchUpdate{itemIndex: i, documentID: row.id, document: row.current}
		if row.opening != nil {
			if prepareScratch != nil {
				if err = prepareScratch(row.opening); err != nil {
					return collectionOptions{}, nil, nil, err
				}
			}
			item.oldState, err = orderedIndexStateForDocumentWithArena(row.opening, runtimes, planner.options, &encoder)
			if err != nil {
				return collectionOptions{}, nil, nil, err
			}
		}
		if row.current == nil {
			markBatchUpdateIndexEffects(&item, runtimes, &stats)
		} else if row.currentState != nil {
			// Staging used this same captured schema and maintained parser. Its
			// compact state owns its bytes independently of validation scratch.
			item.newState = row.currentState
			markBatchUpdateIndexEffects(&item, runtimes, &stats)
		} else {
			if prepareScratch != nil {
				if err = prepareScratch(row.current); err != nil {
					return collectionOptions{}, nil, nil, err
				}
			}
			if err = prepareBatchUpdateIndexEffects(&item, runtimes, planner.options, &encoder, &stats, false); err != nil {
				return collectionOptions{}, nil, nil, err
			}
		}
		changed = append(changed, item)
	}
	if mode == updateBatchModeNoSecondaryUniqueIndexChanges {
		if updateBatchChangesSecondaryUniqueIndex(runtimes, changed) {
			return collectionOptions{}, nil, nil, errUpdateBatchChangesSecondaryUniqueIndex
		}
		// Conditional eligibility is decided before final uniqueness or publication.
		return planner.options, changed, runtimes, nil
	}
	return planner.options, changed, runtimes, nil
}

func finishNativeJSONFinalRowsPlan(name string, opts collectionOptions, runtimes []indexRuntime, changed []preparedBatchUpdate, admit func(uint64) error) (*directBufferedInsertPlan, error) {
	return finishNativeJSONFinalRowsPlanWithSchema(name, nil, opts, runtimes, changed, admit)
}

func finishNativeJSONFinalRowsPlanWithSchema(name string, schema *nativeSchemaState, opts collectionOptions, runtimes []indexRuntime, changed []preparedBatchUpdate, admit func(uint64) error) (*directBufferedInsertPlan, error) {
	charge, stateEntries, roots, err := nativeJSONFinalPlanCharge(name, opts, runtimes, changed)
	if err != nil {
		return nil, err
	}
	if err = admit(charge); err != nil {
		return nil, err
	}
	if err = rejectBatchUniqueConflicts(runtimes, changed); err != nil {
		return nil, err
	}
	primaryRoot, indexStateRoot := nativeSchemaRootNames(schema, name)
	return buildNativeCRUDFinalPlanWithRootNames(name, primaryRoot, indexStateRoot, opts, runtimes, changed, stateEntries, roots)
}

func (t *NativeJSONTxn) admitStage(g *nativeJSONTxnBinding, n uint64) error {
	index := 0
	for &t.bindings[index] != g {
		index++
	}
	if n > ^uint64(0)-g.stageCharge {
		return memtable.ErrCOWCapacity
	}
	next := g.stageCharge + n
	if t.stageLeases[index] == nil {
		lease, err := t.core.NativeAllocator().AdmitNativeBytes(next)
		if err != nil {
			return err
		}
		t.stageLeases[index] = lease
	} else if err := t.stageLeases[index].Resize(next); err != nil {
		return err
	}
	g.stageCharge = next
	return nil
}

// Staging retains actual ID/document copies, not a fresh publication/planner
// envelope per document. touch accounts opening copies independently; canonical
// member images are admitted from their complete lengths immediately below.
func (t *NativeJSONTxn) admitRowDocument(g *nativeJSONTxnBinding, id, doc []byte) error {
	ids := memtable.COWAllocationCharge(uint64(len(id)))
	document := memtable.COWAllocationCharge(uint64(len(doc)))
	if ids > (^uint64(0)-document)/2 {
		return memtable.ErrCOWCapacity
	}
	return t.admitStage(g, 2*ids+document)
}

// Scalar queries and scalar-only schemas use bounded string escaping or the
// maintained V2 numeric digit cap. Array documents add their per-value bound below.
func nativeJSONEncodedCapacity(document int, indexes []IndexDefinition) (int, error) {
	limit := int(^uint(0) >> 1)
	if document < 0 || document > (limit-16)/2 {
		return 0, memtable.ErrCOWCapacity
	}
	var total int
	for _, index := range indexes {
		capacity := 2*document + 16
		if index.ValueType == IndexValueBSONOrderedV2 {
			// V2 numbers have a marker, numeric tag/class, two-byte exponent,
			// packed decimal digits and a terminator. Exact float expansion can
			// exceed its eight-byte source; use the maintained codec's digit cap.
			capacity = max(capacity, 6+(bsonIndexKeyNumericV2MaxDigits+1)/2)
		}
		// Each compound component owns an encoded image in the SAME tuple.
		// Repeated paths still encode independently; numeric caps apply to each.
		components := max(1, len(index.Components))
		if capacity > (limit-total)/components {
			return 0, memtable.ErrCOWCapacity
		}
		total += capacity * components
	}
	return total, nil
}

// nativeJSONDocumentEncodedCapacity extends the original scalar bound only
// for array-capable schemas. At most len(document) values can be present per
// indexed path. Each fixed scalar/tag/terminator fits 16 bytes; escaped source
// strings fit twice their source. BSON V2 additionally has the maintained exact
// numeric digit cap: each numeric element has its BSON type byte somewhere in
// the source. Counting every such byte (including false positives inside values)
// is a conservative allocation-free bound, not an alternate document parser.
// Repeated/dotted indexed paths each receive their independent full allowance.
func nativeJSONDocumentEncodedCapacity(document []byte, meta CollectionMeta) (int, error) {
	limit := int(^uint(0) >> 1)
	indexes, allowArrays := meta.Indexes, meta.Options.AllowArrayValuesInIndex
	source, scalar := nativeJSONIndexedDocumentSource(document, meta)
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	var total, numericBytes, templateArrayBound int
	for _, index := range indexes {
		if scalar || index.ValueType != IndexValueBSONOrderedV2 || (!index.MultiKey && !allowArrays) {
			continue
		}
		switch format {
		case DocumentFormatBSON:
			for _, b := range document {
				switch b {
				case 0x01, 0x10, 0x12, 0x13:
					numericBytes++
				} // double, int32, int64, decimal128
			}
		case DocumentFormatTemplateV1:
			numericBytes, templateArrayBound = nativeTemplateV1MultiKeyBounds(document)
		default:
			// Upper bound on array elements in JSON payloads.
			numericBytes = bytes.Count(document, []byte{44}) + 1
		}
		break
	}
	for _, index := range indexes {
		capacity, err := nativeJSONEncodedCapacity(source, []IndexDefinition{index})
		if err != nil {
			return 0, err
		}
		if !scalar && (index.MultiKey || allowArrays) {
			// For compound multikey indexes, each array element combines with the
			// fixed components, multiplying the fixed-component encoded footprint
			// by the upper bound on array elements.
			if len(index.Components) > 1 {
				elemBound := max(1, numericBytes)
				switch format {
				case DocumentFormatBSON:
					elemBound = nativeBSONCompoundMultiKeyElemBound(document, index)
				case DocumentFormatTemplateV1:
					elemBound = max(1, templateArrayBound)
				}
				if capacity > limit/elemBound {
					return 0, memtable.ErrCOWCapacity
				}
				capacity *= elemBound
			}
			if len(document) > (limit-capacity)/16 {
				return 0, memtable.ErrCOWCapacity
			}
			capacity += len(document) * 16
			if index.ValueType == IndexValueBSONOrderedV2 {
				const numeric = 6 + (bsonIndexKeyNumericV2MaxDigits+1)/2
				if numericBytes > (limit-capacity)/numeric {
					return 0, memtable.ErrCOWCapacity
				}
				capacity += numericBytes * numeric
			}
		}
		if capacity > limit-total {
			return 0, memtable.ErrCOWCapacity
		}
		total += capacity
	}
	return total, nil
}

// One original transaction-local scratch receipt owns the maintained arena and
// the decoder fallback envelope. Only its maximum document demand is retained.
// No validation-arena alias escapes; eligible rows copy the encoded scalar state
// to their original stage receipt. Growth admits old+new before replacement.
func (t *NativeJSONTxn) prepareValidation(g *nativeJSONTxnBinding, doc []byte) error {
	if len(g.probe.meta.Indexes) == 0 {
		return nil
	}
	// Fast path: once validation scratch is admitted, check an O(1) upper bound
	// derived from len(doc) for scalar-only BSON schemas before re-parsing BSON.
	if g.validationCharge != 0 && nativeBSONValidationFitsWithoutParse(g, len(doc)) {
		return nil
	}
	n, err := nativeJSONIndexedPlanCharge(g.probe.meta, [][]byte{nil}, [][]byte{doc})
	if err != nil {
		return err
	}
	capacity, err := nativeJSONDocumentEncodedCapacity(doc, g.probe.meta)
	if err != nil {
		return err
	}
	source, _ := nativeJSONIndexedDocumentSource(doc, g.probe.meta)
	if source > int(^uint(0)>>1)-capacity {
		return memtable.ErrCOWCapacity
	}
	byteCap := capacity + source
	if byteCharge := memtable.COWAllocationCharge(uint64(byteCap)); byteCharge > n {
		n = byteCharge
	}
	if n <= g.validationCharge && capacity <= cap(g.validation.buf) && source <= cap(g.validation.scratch) {
		return nil
	}
	n = max(n, g.validationCharge)
	if n > ^uint64(0)-g.validationCharge {
		return memtable.ErrCOWCapacity
	}
	hadLease := g.validationLease != nil
	if !hadLease {
		g.validationLease, err = t.core.NativeAllocator().AdmitNativeBytes(n)
	} else {
		err = g.validationLease.Resize(g.validationCharge + n)
	}
	if err != nil {
		return err
	}
	var byteBuf []byte
	if byteCap > 0 {
		byteBuf = make([]byte, 0, byteCap)
	}
	var (
		states    [][][]byte
		valueRefs [][]byte
	)
	if len(g.probe.meta.Indexes) <= len(g.inlineValStates) {
		states = g.inlineValStates[:0]
		valueRefs = g.inlineValRefs[:0]
	} else {
		states = make([][][]byte, 0, len(g.probe.meta.Indexes))
		valueRefs = make([][]byte, 0, len(g.probe.meta.Indexes))
	}
	g.validation = indexEncodeArena{
		buf:       byteBuf[:0:capacity],
		scratch:   byteBuf[capacity:capacity:byteCap],
		states:    states,
		valueRefs: valueRefs,
	}
	if hadLease {
		// Replacement detached every old arena alias before the original charge shrinks.
		if err = g.validationLease.Resize(n); err != nil {
			return err
		}
	}
	g.validationCharge = n
	return nil
}

func nativeBSONValidationFitsWithoutParse(g *nativeJSONTxnBinding, docLen int) bool {
	meta := g.probe.meta
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatBSON || meta.Options.AllowArrayValuesInIndex {
		return false
	}
	for _, index := range meta.Indexes {
		if index.MultiKey || len(index.Components) > 0 {
			return false
		}
	}
	// Each scalar field's value is at most docLen bytes; source per index is at
	// most max(docLen+16, bsonIndexKeyNumericV2MaxDigits).
	perIdx := max(docLen+16, bsonIndexKeyNumericV2MaxDigits)
	maxSource := max(64, len(meta.Indexes)*perIdx)
	if maxSource > cap(g.validation.scratch) {
		return false
	}
	maxCap, err := nativeJSONEncodedCapacity(maxSource, meta.Indexes)
	if err != nil || maxCap > cap(g.validation.buf) {
		return false
	}
	// Conservative upper bound matching nativeJSONIndexedCharge for scalar-only single-doc validation.
	perIndex := uint64(unsafe.Sizeof(indexDefinition{})) + uint64(unsafe.Sizeof(indexRuntime{})) + uint64(unsafe.Sizeof(directBufferedSecondaryRootPlan{})) + uint64(unsafe.Sizeof(directBufferedUniqueValueRootPlan{})) + uint64(unsafe.Sizeof(collectionUniqueProbeRun{})) + uint64(unsafe.Sizeof(CollectionSecondaryRunStats{}))
	upper := memtable.COWAllocationCharge(uint64(len(meta.Indexes)) * perIndex)
	upper += memtable.COWAllocationCharge((uint64(maxSource) + uint64(len(meta.Name)) + 64) * 16 * uint64(len(meta.Indexes)))
	upper += memtable.COWAllocationCharge(uint64(maxSource) * 128)
	headers := uint64(unsafe.Sizeof(uniqueProbeCandidate{})) + uint64(unsafe.Sizeof(directBufferedSecondaryRootEntry{})) + uint64(unsafe.Sizeof(directBufferedRootEntry{})) + 8*uint64(unsafe.Sizeof([]byte{}))
	upper += memtable.COWAllocationCharge(uint64(len(meta.Indexes)) * headers)
	upper += memtable.COWAllocationCharge(uint64(estimateIndexEncodeArenaBytesForCount(1, len(meta.Indexes))) * 2)
	for _, index := range meta.Indexes {
		upper += memtable.COWAllocationCharge(uint64(len(index.Name)+len(index.Field)+len(meta.Name)) * 8)
	}
	return upper <= g.validationCharge
}

// A binding keeps the active chunk of each backing. Staged rows keep their
// slices into older chunks, so refill never copies or refunds those chunks.
// The stage lease outlives all of these aliases.
func (t *NativeJSONTxn) retainNativeJSONScalarState(g *nativeJSONTxnBinding, state orderedDocumentIndexState, rowsRemaining int) (orderedDocumentIndexState, error) {
	if len(state) == 0 {
		return nil, nil
	}
	var valueCount, bytesCount int
	limit := int(^uint(0) >> 1)
	for _, values := range state {
		if len(values) > 1 {
			return nil, nil
		}
		if len(values) == 0 {
			continue
		}
		if len(values[0]) > limit-bytesCount {
			return nil, memtable.ErrCOWCapacity
		}
		bytesCount += len(values[0])
		valueCount++
	}
	arena := &g.retainedScalar
	if rowsRemaining <= 1 && arena.buf == nil && arena.states == nil && arena.valueRefs == nil &&
		bytesCount <= len(g.inlineScalarBuf) && len(state) <= len(g.inlineScalarStates) && valueCount <= len(g.inlineScalarRefs) {
		arena.buf = g.inlineScalarBuf[:0:bytesCount]
		arena.states = g.inlineScalarStates[:0:len(state)]
		arena.valueRefs = g.inlineScalarRefs[:0:valueCount]
	}
	if bytesCount > cap(arena.buf)-len(arena.buf) ||
		len(state) > cap(arena.states)-len(arena.states) ||
		valueCount > cap(arena.valueRefs)-len(arena.valueRefs) {
		if err := t.refillNativeJSONScalarArena(g, bytesCount, len(state), valueCount, rowsRemaining); err != nil {
			return nil, err
		}
	}
	owned := arena.appendState(len(state))
	for i, values := range state {
		if len(values) == 0 {
			continue
		}
		start := len(arena.buf)
		arena.buf = append(arena.buf, values[0]...)
		owned[i] = arena.appendSingleValueRef(arena.buf[start:len(arena.buf):len(arena.buf)])
	}
	return owned, nil
}

func (t *NativeJSONTxn) refillNativeJSONScalarArena(g *nativeJSONTxnBinding, bytesCount, stateCount, valueCount, rowsRemaining int) error {
	const (
		stateSize = int(unsafe.Sizeof([][]byte{}))
		valueSize = int(unsafe.Sizeof([]byte{}))
	)
	arena := &g.retainedScalar
	capacities := func(rows int) [3]int {
		return [3]int{
			nativeJSONScalarRefillCapacity(bytesCount, cap(arena.buf)-len(arena.buf), rows, 1),
			nativeJSONScalarRefillCapacity(stateCount, cap(arena.states)-len(arena.states), rows, stateSize),
			nativeJSONScalarRefillCapacity(valueCount, cap(arena.valueRefs)-len(arena.valueRefs), rows, valueSize),
		}
	}
	admit := func(caps [3]int) error {
		charge := memtable.COWAllocationCharge(uint64(caps[0]))
		for i, unit := range [...]int{stateSize, valueSize} {
			n := memtable.COWAllocationCharge(uint64(caps[i+1]) * uint64(unit))
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			charge += n
		}
		return t.admitStage(g, charge)
	}
	caps := capacities(min(rowsRemaining, 64))
	if err := admit(caps); err != nil {
		// Spare capacity is optional. A failed resize leaves the original
		// receipt and all arena backings intact.
		exact := capacities(1)
		if caps == exact || !errors.Is(err, memtable.ErrCOWCapacity) {
			return err
		}
		caps = exact
		if err = admit(caps); err != nil {
			return err
		}
	}
	if caps[0] != 0 {
		arena.buf = make([]byte, 0, caps[0])
	}
	if caps[1] != 0 {
		arena.states = make([][][]byte, 0, caps[1])
	}
	if caps[2] != 0 {
		arena.valueRefs = make([][]byte, 0, caps[2])
	}
	return nil
}

// Limit optional capacity both by remaining rows and by raw backing bytes.
// A large single value still gets the full space it requires.
func nativeJSONScalarRefillCapacity(needed, available, rows, unit int) int {
	if needed <= available {
		return 0
	}
	limit := int(^uint(0)>>1) / unit
	spare := min((64<<10)/unit, limit-needed)
	return needed + min(rows-1, spare/needed)*needed
}

func (t *NativeJSONTxn) validateDocument(g *nativeJSONTxnBinding, doc []byte, runtimes []indexRuntime, opts collectionOptions, rowsRemaining int) (orderedDocumentIndexState, error) {
	if err := t.prepareValidation(g, doc); err != nil {
		return nil, err
	}
	state, err := orderedIndexStateForDocumentWithArena(doc, runtimes, opts, &g.validation)
	var retained orderedDocumentIndexState
	if err == nil && len(state) != 0 && !opts.allowArrayValuesInIndex && opts.typedProjection == nil {
		scalar := true
		for _, runtime := range runtimes {
			if runtime.def.multiKey {
				scalar = false
				break
			}
		}
		if scalar {
			retained, err = t.retainNativeJSONScalarState(g, state, rowsRemaining)
		}
	}
	clear(g.validation.states)
	clear(g.validation.valueRefs)
	g.validation.buf = g.validation.buf[:0]
	g.validation.scratch = g.validation.scratch[:0]
	g.validation.states = g.validation.states[:0]
	g.validation.valueRefs = g.validation.valueRefs[:0]
	return retained, err
}

func (t *NativeJSONTxn) admitMemberPayload(g *nativeJSONTxnBinding, docs []commitlog.CollectionDocument, ids [][]byte) error {
	// v1 header=10+name; canonical encoders copy one header array before sort.
	n := uint64(10 + len(g.name))
	for _, doc := range docs {
		extra := uint64(8) + uint64(len(doc.ID)) + uint64(len(doc.Document))
		if extra > ^uint64(0)-n {
			return memtable.ErrCOWCapacity
		}
		n += extra
	}
	for _, id := range ids {
		extra := uint64(4) + uint64(len(id))
		if extra > ^uint64(0)-n {
			return memtable.ErrCOWCapacity
		}
		n += extra
	}
	docSize, idSize := uint64(unsafe.Sizeof(commitlog.CollectionDocument{})), uint64(unsafe.Sizeof([]byte{}))
	if uint64(len(docs)) > ^uint64(0)/docSize || uint64(len(ids)) > ^uint64(0)/idSize {
		return memtable.ErrCOWCapacity
	}
	docHeaders := memtable.COWAllocationCharge(uint64(len(docs)) * docSize)
	idHeaders := memtable.COWAllocationCharge(uint64(len(ids)) * idSize)
	charge := memtable.COWAllocationCharge(n)
	if docHeaders > ^uint64(0)-charge || idHeaders > ^uint64(0)-charge-docHeaders {
		return memtable.ErrCOWCapacity
	}
	return t.admitStage(g, charge+docHeaders+idHeaders)
}

// Admit aggregate staging headers before the maintained planner/callback adapter.
// Old grown backings coexist until the original transaction receipt terminates.
func (t *NativeJSONTxn) admitRowControls(g *nativeJSONTxnBinding, count int) error {
	return t.admitRowControlsAndExtra(g, count, 0)
}

func (t *NativeJSONTxn) admitRowControlsAndExtra(g *nativeJSONTxnBinding, count int, extra uint64) error {
	perItem := uint64(unsafe.Sizeof(insertBatchItem{})) + uint64(unsafe.Sizeof(int(0))) + uint64(unsafe.Sizeof(preparedBatchUpdate{})) + uint64(unsafe.Sizeof(updateBatchItem{})) + uint64(unsafe.Sizeof(UpdateBatchResult{})) + uint64(unsafe.Sizeof(commitlog.CollectionDocument{})) + 8*uint64(unsafe.Sizeof([]byte{})) + 256
	if uint64(count) > ^uint64(0)/perItem {
		return memtable.ErrCOWCapacity
	}
	// Fixed publication/planner/read headers occur once per member scope, rather
	// than once per row. Keep the original conservative header formula.
	fixed, err := nativeJSONInsertCharge(g.name, nil, nil)
	if err != nil {
		return err
	}
	indexed, err := nativeJSONIndexedPlanCharge(g.probe.meta, nil, nil)
	if err != nil || indexed > ^uint64(0)-fixed {
		return memtable.ErrCOWCapacity
	}
	rows := memtable.COWAllocationCharge(uint64(count) * perItem)
	if rows > ^uint64(0)-fixed-indexed {
		return memtable.ErrCOWCapacity
	}
	total := fixed + indexed + rows
	if extra > ^uint64(0)-total {
		return memtable.ErrCOWCapacity
	}
	return t.admitStage(g, total+extra)
}
func (t *NativeJSONTxn) touchNativeRow(g *nativeJSONTxnBinding, id []byte) (*nativeJSONRow, error) {
	return t.touchNativeRowWithInsertProbe(g, id, false)
}

func (t *NativeJSONTxn) touchNativeInsertRow(g *nativeJSONTxnBinding, id []byte) (*nativeJSONRow, error) {
	return t.touchNativeRowWithInsertProbe(g, id, true)
}

type nativePhysicalAdmittedEntryReader interface {
	NativeEntryAtRootAdmitted(root uint64, key []byte, admitOutput func(uint64) error) (node.LeafEntry, error)
}

type nativePhysicalAdmittedBatchEntryReader interface {
	NativeEntriesAtRootAdmitted(root uint64, keys [][]byte, dst []node.LeafEntry, found []bool, admitOutput func(uint64) error) error
}

func (t *NativeJSONTxn) prefetchNativeUpdateBatchRows(g *nativeJSONTxnBinding, items []UpdateBatchItem) (bool, bool, error) {
	return t.prefetchNativeBatchRows(g, len(items), func(i int) []byte { return items[i].DocumentID })
}

func (t *NativeJSONTxn) prefetchNativeOwnedUpdateBatchRows(g *nativeJSONTxnBinding, items []updateBatchItem) (bool, bool, error) {
	return t.prefetchNativeBatchRows(g, len(items), func(i int) []byte { return items[i].DocumentID })
}

var nonNilEmptyOpeningSentinel = []byte{}

const nativePrefetchWorkerIdleTTL = 100 * time.Millisecond

type nativePrefetchJob struct {
	fn func()
	wg *sync.WaitGroup
}

// Unbuffered dispatch channel guarantees a non-blocking send only succeeds
// when a live idle worker actively receives the job, eliminating any chance
// of a buffered job being orphaned if workers exit on idle timeout.
var nativePrefetchJobs = make(chan nativePrefetchJob)

func dispatchNativePrefetchWorkers(extraWorkers int, fn func(), wg *sync.WaitGroup) {
	job := nativePrefetchJob{fn: fn, wg: wg}
	for i := 0; i < extraWorkers; i++ {
		select {
		case nativePrefetchJobs <- job:
		default:
			go runNativePrefetchWorker(job)
		}
	}
}

func runNativePrefetchWorker(first nativePrefetchJob) {
	first.fn()
	first.wg.Done()
	timer := time.NewTimer(nativePrefetchWorkerIdleTTL)
	defer timer.Stop()
	for {
		select {
		case job := <-nativePrefetchJobs:
			job.fn()
			job.wg.Done()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nativePrefetchWorkerIdleTTL)
		case <-timer.C:
			return
		}
	}
}

func (t *NativeJSONTxn) prefetchNativeBSONSetBatchRows(g *nativeJSONTxnBinding, items []BSONSetUpdateBatchItem) (bool, bool, error) {
	return t.prefetchNativeBatchRows(g, len(items), func(i int) []byte { return items[i].DocumentID })
}

type nativePtrReadTask struct {
	itemIdx int
	rowIdx  int
	ptr     page.ValuePtr
}

func sortNativePtrReadTasksByFrame(tasks []nativePtrReadTask) {
	slices.SortFunc(tasks, func(a, b nativePtrReadTask) int {
		if c := cmp.Compare(a.ptr.FileID, b.ptr.FileID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ptr.Offset, b.ptr.Offset); c != 0 {
			return c
		}
		return cmp.Compare(page.ValuePtrSubIndex(a.ptr), page.ValuePtrSubIndex(b.ptr))
	})
}

func (t *NativeJSONTxn) prefetchNativeBatchRows(g *nativeJSONTxnBinding, n int, docIDAt func(int) []byte) (bool, bool, error) {
	if n <= 1 || len(g.rows.rows) != 0 || g.probe.domain.domain == nil {
		return false, false, nil
	}
	hasBaseRoot := g.probe.domain.domain.baseRoot != 0
	var batchReader nativePhysicalAdmittedBatchEntryReader
	if hasBaseRoot {
		var ok bool
		batchReader, ok = g.probe.capture.(nativePhysicalAdmittedBatchEntryReader)
		if !ok {
			return false, false, nil
		}
	}
	var totalIDBytes uint64
	for i := 0; i < n; i++ {
		id := docIDAt(i)
		if len(id) == 0 {
			return false, false, nil
		}
		if uint64(len(id)) > ^uint64(0)-totalIDBytes {
			return false, false, memtable.ErrCOWCapacity
		}
		totalIDBytes += uint64(len(id))
	}
	depSize := uint64(unsafe.Sizeof(txnhistory.Dependency{}))
	needCap := len(t.dependencies) + n
	var depBacking uint64
	if needCap > cap(t.dependencies) {
		if uint64(needCap) > ^uint64(0)/depSize {
			return false, false, memtable.ErrCOWCapacity
		}
		depBacking = memtable.COWAllocationCharge(uint64(needCap) * depSize)
	}
	idArenaCharge := memtable.COWAllocationCharge(totalIDBytes)
	if idArenaCharge > ^uint64(0)-depBacking || depBacking+idArenaCharge > ^uint64(0)-t.charge {
		return false, false, memtable.ErrCOWCapacity
	}
	if err := t.lease.Resize(t.charge + depBacking + idArenaCharge); err != nil {
		return false, false, err
	}
	t.charge += depBacking + idArenaCharge
	if needCap > cap(t.dependencies) {
		next := make([]txnhistory.Dependency, len(t.dependencies), needCap)
		copy(next, t.dependencies)
		t.dependencies = next
	}
	var idArena []byte
	if avail := len(t.inlinePrefetchIDs) - t.inlinePrefetchIDsUsed; avail >= 0 && totalIDBytes <= uint64(avail) {
		start := t.inlinePrefetchIDsUsed
		end := start + int(totalIDBytes)
		idArena = t.inlinePrefetchIDs[start:end:end]
		t.inlinePrefetchIDsUsed = end
	} else {
		idArena = make([]byte, totalIDBytes)
	}
	ns := g.namespace()
	idOff := 0
	var inlineOwnedIDs [32][]byte
	var ownedIDs [][]byte
	if n <= len(inlineOwnedIDs) {
		ownedIDs = inlineOwnedIDs[:n]
	} else {
		ownedIDs = make([][]byte, n)
	}
	strictlySorted := true
	for i := 0; i < n; i++ {
		id := docIDAt(i)
		dstID := idArena[idOff : idOff+len(id) : idOff+len(id)]
		copy(dstID, id)
		idOff += len(id)
		ownedIDs[i] = dstID
		if strictlySorted && i > 0 && bytes.Compare(ownedIDs[i-1], dstID) >= 0 {
			strictlySorted = false
		}
		t.dependencies = append(t.dependencies, txnhistory.Dependency{
			Namespace: ns,
			Kind:      txnhistory.PointEffect,
			Key:       dstID,
		})
	}

	// Build a strictly sorted unique ID order up front so g.rows.rows is
	// populated directly by row index in O(N) (or O(N log N) if unsorted)
	// rather than O(N^2) sorted-slice insertions after frame-order value-log
	// pointer reads.
	var (
		inlineUniqueOrder [32]int
		uniqueOrder       []int
		uniqueN           int
	)
	if strictlySorted {
		uniqueN = n
	} else {
		if n <= len(inlineUniqueOrder) {
			uniqueOrder = inlineUniqueOrder[:n]
		} else {
			uniqueOrder = make([]int, n)
		}
		for i := 0; i < n; i++ {
			uniqueOrder[i] = i
		}
		slices.SortFunc(uniqueOrder, func(a, b int) int {
			if c := bytes.Compare(ownedIDs[a], ownedIDs[b]); c != 0 {
				return c
			}
			return cmp.Compare(a, b)
		})
		uniqueN = 0
		for i := 0; i < n; i++ {
			idx := uniqueOrder[i]
			if uniqueN > 0 && bytes.Equal(ownedIDs[uniqueOrder[uniqueN-1]], ownedIDs[idx]) {
				continue
			}
			uniqueOrder[uniqueN] = idx
			uniqueN++
		}
		uniqueOrder = uniqueOrder[:uniqueN]
	}

	admitStage := t.stageAdmitFunc(g)
	if cap(g.rows.rows) == 0 && uniqueN <= len(g.rows.inlineRows) {
		g.rows.rows = g.rows.inlineRows[:uniqueN]
	} else if cap(g.rows.rows) < uniqueN {
		rowSize := uint64(unsafe.Sizeof(nativeJSONRow{}))
		if uint64(uniqueN) > ^uint64(0)/rowSize {
			return true, false, memtable.ErrCOWCapacity
		}
		if err := t.admitStage(g, memtable.COWAllocationCharge(uint64(uniqueN)*rowSize)); err != nil {
			return true, false, err
		}
		g.rows.rows = make([]nativeJSONRow, uniqueN)
	} else {
		g.rows.rows = g.rows.rows[:uniqueN]
	}
	clear(g.rows.rows)
	if strictlySorted {
		for r := 0; r < uniqueN; r++ {
			g.rows.rows[r].id = ownedIDs[r]
		}
	} else {
		for r := 0; r < uniqueN; r++ {
			g.rows.rows[r].id = ownedIDs[uniqueOrder[r]]
		}
	}

	var inlineMissRow [32]int
	var inlineMissKeys [32][]byte
	var inlineMissEntries [32]node.LeafEntry
	var inlineMissFound [32]bool
	var inlinePtrTasks [32]nativePtrReadTask
	var inlinePtrVals [32][]byte
	var inlinePtrErrs [32]error
	var missRows []int
	var missKeys [][]byte
	var ptrTasks []nativePtrReadTask
	if uniqueN <= len(inlineMissRow) {
		missRows = inlineMissRow[:0]
		missKeys = inlineMissKeys[:0]
		ptrTasks = inlinePtrTasks[:0]
	} else {
		missRows = make([]int, 0, uniqueN)
		missKeys = make([][]byte, 0, uniqueN)
		ptrTasks = make([]nativePtrReadTask, 0, uniqueN)
	}
	for r := 0; r < uniqueN; r++ {
		id := g.rows.rows[r].id
		itemIdx := r
		if !strictlySorted {
			itemIdx = uniqueOrder[r]
		}
		entry, resolved, memErr := g.probe.domain.memoryEntry(id)
		if errors.Is(memErr, tree.ErrKeyNotFound) {
			continue
		}
		if memErr != nil {
			g.rows.rows = g.rows.rows[:0]
			return true, false, memErr
		}
		if resolved {
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			if entry.Flags&node.FlagPointer != 0 {
				ptrTasks = append(ptrTasks, nativePtrReadTask{itemIdx: itemIdx, rowIdx: r, ptr: entry.ValuePtr})
			} else if entry.Value != nil {
				if charge := memtable.COWAllocationCharge(uint64(len(entry.Value))); charge != 0 {
					if err := t.admitStage(g, charge); err != nil {
						g.rows.rows = g.rows.rows[:0]
						return true, false, err
					}
				}
				owned := bytes.Clone(entry.Value)
				g.rows.rows[r].opening = owned
				g.rows.rows[r].current = owned
				g.rows.rows[r].currentExclusive = true
			}
			continue
		}
		if !hasBaseRoot {
			continue
		}
		missRows = append(missRows, r)
		missKeys = append(missKeys, id)
	}
	if len(missKeys) > 0 {
		var missEntries []node.LeafEntry
		var missFound []bool
		if len(missKeys) <= len(inlineMissEntries) {
			missEntries = inlineMissEntries[:len(missKeys)]
			missFound = inlineMissFound[:len(missKeys)]
		} else {
			missEntries = make([]node.LeafEntry, len(missKeys))
			missFound = make([]bool, len(missKeys))
		}
		if err := batchReader.NativeEntriesAtRootAdmitted(g.probe.domain.domain.baseRoot, missKeys, missEntries, missFound, admitStage); err != nil {
			g.rows.rows = g.rows.rows[:0]
			return true, false, err
		}
		for m, r := range missRows {
			if !missFound[m] {
				continue
			}
			entry := missEntries[m]
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			if entry.Flags&node.FlagPointer != 0 {
				itemIdx := r
				if !strictlySorted {
					itemIdx = uniqueOrder[r]
				}
				ptrTasks = append(ptrTasks, nativePtrReadTask{itemIdx: itemIdx, rowIdx: r, ptr: entry.ValuePtr})
			} else if entry.Value != nil {
				g.rows.rows[r].opening = entry.Value
				g.rows.rows[r].current = entry.Value
				g.rows.rows[r].currentExclusive = true
			}
		}
	}
	if len(ptrTasks) > 0 {
		// Sort pointer reads by (FileID, Offset, SubIndex) so all records
		// sharing a grouped value-log frame are processed back-to-back by one
		// worker, avoiding duplicate frame decodes and grouped-frame cache thrashing.
		if len(ptrTasks) >= 4 {
			sortNativePtrReadTasksByFrame(ptrTasks)
		}
		var ptrVals [][]byte
		var ptrErrs []error
		if len(ptrTasks) <= len(inlinePtrVals) {
			ptrVals = inlinePtrVals[:len(ptrTasks)]
			ptrErrs = inlinePtrErrs[:len(ptrTasks)]
		} else {
			ptrVals = make([][]byte, len(ptrTasks))
			ptrErrs = make([]error, len(ptrTasks))
		}
		physical, canParallel := g.probe.capture.(backenddb.NativePhysicalValueReader)
		if canParallel && len(ptrTasks) >= 2 {
			// Partition into contiguous (FileID, Offset) frame runs so each
			// grouped frame is owned by a single worker.
			var inlineFrameStarts [33]int
			var frameStarts []int
			if len(ptrTasks) < len(inlineFrameStarts) {
				frameStarts = inlineFrameStarts[:0]
			} else {
				frameStarts = make([]int, 0, min(len(ptrTasks)+1, 64))
			}
			frameStarts = append(frameStarts, 0)
			for k := 1; k < len(ptrTasks); k++ {
				prev := ptrTasks[k-1].ptr
				cur := ptrTasks[k].ptr
				if cur.FileID != prev.FileID || cur.Offset != prev.Offset {
					frameStarts = append(frameStarts, k)
				}
			}
			numFrames := len(frameStarts)
			frameStarts = append(frameStarts, len(ptrTasks))
			workers := min(numFrames, runtime.GOMAXPROCS(0))
			if workers > 16 {
				workers = 16
			}
			if workers < 2 {
				for k, task := range ptrTasks {
					ptrVals[k], ptrErrs[k] = physical.NativeValueAtPointer(task.ptr, admitStage)
				}
			} else {
				var admitMu sync.Mutex
				admitLocked := func(bytes uint64) error {
					admitMu.Lock()
					err := t.admitStage(g, bytes)
					admitMu.Unlock()
					return err
				}
				var nextFrame atomic.Int64
				runWorker := func() {
					for {
						f := int(nextFrame.Add(1) - 1)
						if f >= numFrames {
							return
						}
						start, end := frameStarts[f], frameStarts[f+1]
						for k := start; k < end; k++ {
							ptrVals[k], ptrErrs[k] = physical.NativeValueAtPointer(ptrTasks[k].ptr, admitLocked)
						}
					}
				}
				var wg sync.WaitGroup
				wg.Add(workers - 1)
				dispatchNativePrefetchWorkers(workers-1, runWorker, &wg)
				runWorker()
				wg.Wait()
			}
		} else {
			for k, task := range ptrTasks {
				ptrVals[k], ptrErrs[k] = g.probe.readValue(task.ptr, admitStage)
			}
		}
		for k, task := range ptrTasks {
			if ptrErrs[k] != nil {
				g.rows.rows = g.rows.rows[:0]
				return true, false, ptrErrs[k]
			}
			val := ptrVals[k]
			row := &g.rows.rows[task.rowIdx]
			row.opening = val
			row.current = val
			row.currentExclusive = val != nil
		}
	}
	return true, strictlySorted, nil
}

func (t *NativeJSONTxn) updatePrimaryOnlyBSONSetBatchInto(name string, input []BSONSetUpdateBatchItem) (result []UpdateBatchResult, resultErr error) {
	return t.updatePrimaryOnlyBSONSetBatchIntoDst(name, input, nil)
}

func (t *NativeJSONTxn) updatePrimaryOnlyBSONSetBatchIntoDst(name string, input []BSONSetUpdateBatchItem, resultDst []UpdateBatchResult) (result []UpdateBatchResult, resultErr error) {
	return t.updatePrimaryOnlyBSONSetBatchIntoDstWithOptions(name, input, resultDst, false)
}

func (t *NativeJSONTxn) updatePrimaryOnlyBSONSetBatchIntoDstWithOptions(name string, input []BSONSetUpdateBatchItem, resultDst []UpdateBatchResult, allowSkipOpeningClone bool) (result []UpdateBatchResult, resultErr error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g == nil || !nativeBSONSetMeta(&g.probe.meta) {
		return nil, errBSONSetRequiresBSONFormat
	}
	if len(input) == 0 {
		return nil, nil
	}
	controls, err := nativeTypedCheckedMul(uint64(len(input)), 2*preparedSemanticStreamMapEntryReserveBytes)
	if err != nil {
		return nil, err
	}
	var docIDCharge uint64
	for _, item := range input {
		n, err := nativeTypedCheckedMul(uint64(item.fieldCount()), uint64(unsafe.Sizeof(BSONSetField{}))+preparedSemanticStreamMapEntryReserveBytes+2)
		if err != nil {
			return nil, err
		}
		if err = nativeTypedCheckedAdd(&controls, n); err != nil {
			return nil, err
		}
		ids := memtable.COWAllocationCharge(uint64(len(item.DocumentID)))
		if ids > (^uint64(0)-docIDCharge)/2 {
			return nil, memtable.ErrCOWCapacity
		}
		docIDCharge += 2 * ids
	}
	extraCharge := memtable.COWAllocationCharge(controls)
	if docIDCharge > ^uint64(0)-extraCharge {
		return nil, memtable.ErrCOWCapacity
	}
	extraCharge += docIDCharge
	if err := t.admitRowControlsAndExtra(g, len(input), extraCharge); err != nil {
		return nil, err
	}
	var specsBuf [64]bsonSetUpdate
	var specs []bsonSetUpdate
	if len(input) <= len(specsBuf) {
		specs = specsBuf[:0]
	} else {
		specs = make([]bsonSetUpdate, 0, len(input))
	}
	specs, err = prepareBSONSetUpdateSpecsInto(input, specs)
	if err != nil {
		return nil, err
	}

	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false

	if cap(resultDst) >= len(input) {
		result = resultDst[:len(input)]
		clear(result)
	} else {
		result = make([]UpdateBatchResult, len(input))
	}
	var inlineDocs [64]commitlog.CollectionDocument
	var docs []commitlog.CollectionDocument
	if len(input) <= len(inlineDocs) {
		docs = inlineDocs[:0]
	} else {
		docs = make([]commitlog.CollectionDocument, 0, len(input))
	}
	hadPriorRowsOrMembers := len(g.rows.rows) != 0 || len(t.members) != 0
	var prefetched, directRowOrder bool
	if len(input) > 1 {
		prefetched, directRowOrder, err = t.prefetchNativeBSONSetBatchRows(g, input)
		if err != nil {
			return nil, err
		}
	}
	// On pooled multi-doc primary-only BSON updates with no text/vector
	// indexes, no typed/columnar storage, no active change streams, and no
	// RLS, the caller has already proven no mutated field touches any secondary
	// index and canFinalizePrimaryOnlyBSONSet handles missing/unmodified rows
	// without falling back to secondary-index diffing. row.opening bytes are
	// never read — only row.opening != nil is checked — so preserve existence
	// with a static sentinel instead of cloning the full document before
	// in-place BSON patching.
	skipOpeningClone := allowSkipOpeningClone && t.pooled && !hadPriorRowsOrMembers && len(input) > 1 &&
		len(g.probe.meta.TextIndexes) == 0 &&
		len(g.probe.meta.VectorIndexes) == 0 &&
		g.probe.meta.Options.ColumnSidecars == nil &&
		g.probe.meta.Options.RowSchema == nil &&
		nativeBSONSetMeta(&g.probe.meta)
	for i := range input {
		var row *nativeJSONRow
		if prefetched {
			if directRowOrder {
				row = &g.rows.rows[i]
			} else {
				row = g.rows.find(input[i].DocumentID)
			}
		} else {
			row, err = t.touchNativeRowWithOptions(g, input[i].DocumentID, false, true)
			if err != nil {
				return nil, err
			}
		}
		if row == nil || row.current == nil {
			continue
		}
		if input[i].Match != nil {
			matched, matchErr := callBSONSetMatchCallback(input[i].Match, row.current)
			if matchErr != nil {
				return nil, updateBatchItemError(i, matchErr)
			}
			if !matched {
				continue
			}
		}
		result[i].Matched = true
		spec := specs[i]
		triedSameShape := false
		pureAppend := false
		if row.currentExclusive && len(row.current) >= 4 && int(binary.LittleEndian.Uint32(row.current[:4])) == len(row.current) {
			if len(row.opening) > 0 && &row.opening[0] == &row.current[0] {
				if skipOpeningClone {
					row.opening = nonNilEmptyOpeningSentinel
				} else {
					row.opening = bytes.Clone(row.opening)
				}
			}
			triedSameShape = true
			modified, sameShape, isPureAppend, patchErr := callBSONSetUpdatePatchInPlaceOrPureAppend(spec, row.current)
			if patchErr != nil {
				return nil, updateBatchItemError(i, patchErr)
			}
			if sameShape {
				if !modified {
					continue
				}
				// Once appended to docs, row.current is aliased by the staged
				// WAL member; clear currentExclusive so any duplicate key later
				// in the same batch allocates a fresh buffer instead of mutating
				// the earlier staged doc bytes.
				row.currentExclusive = false
				row.currentState = nil
				row.modified = true
				result[i].Modified = true
				docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
				continue
			}
			pureAppend = isPureAppend
		}
		n := uint64(len(row.current)) + uint64(bsonSetReplacementSlackBytes)
		for _, field := range spec.fields {
			for _, size := range [...]uint64{2, uint64(len(field.Key)), uint64(len(field.Value.Value))} {
				if err := nativeTypedCheckedAdd(&n, size); err != nil {
					return nil, updateBatchItemError(i, err)
				}
			}
		}
		if n > uint64(int(^uint(0)>>1)) {
			return nil, updateBatchItemError(i, memtable.ErrCOWCapacity)
		}
		if err := t.admitStage(g, memtable.COWAllocationCharge(n)); err != nil {
			return nil, updateBatchItemError(i, err)
		}
		var document []byte
		var modified bool
		if pureAppend {
			document = spec.appendPureAppendReplacementWithCapHint(row.current, int(n))
			modified = true
		} else if triedSameShape {
			document, modified, err = callBSONSetUpdateAppendReplacementNoSameShapeWithCapHint(spec, row.current, int(n))
		} else {
			document, modified, err = callBSONSetUpdateAppendReplacementWithCapHint(spec, row.current, int(n))
		}
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		if !modified {
			continue
		}
		if len(document) == 0 {
			return nil, updateBatchItemError(i, errors.New("changed replacement document cannot be empty"))
		}
		if len(row.current) < 4 || int(binary.LittleEndian.Uint32(row.current[:4])) != len(row.current) {
			if err := validateBSONReplacementPreservesID(row.current, document, collectionOptions{documentFormat: DocumentFormatBSON}); err != nil {
				return nil, updateBatchItemError(i, err)
			}
		}
		row.current = document
		row.currentExclusive = false
		row.currentState = nil
		row.modified = true
		result[i].Modified = true
		docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
	}
	if len(docs) == 0 {
		return result, nil
	}
	var payload []byte
	// Skip encoding the Command WAL payload only on private single-member pooled
	// transactions when Command WAL is disabled. Non-pooled transactions may add
	// additional members and run PlanCompositeMutationPayload at Commit.
	if t.db == nil || t.db.CommandWALEnabled() || !t.pooled || t.rawStaged || len(t.members) != 0 {
		if err = t.admitMemberPayload(g, docs, nil); err != nil {
			return nil, err
		}
		if t.pooled && !t.rawStaged && len(t.members) == 0 {
			payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(t.updatePayloadBuf[:0], g.name, docs)
			if err != nil {
				return nil, err
			}
			t.updatePayloadBuf = payload
			if len(payload) >= 4096 {
				t.precomputedPayloadCRC = commitlog.ChecksumCommandPayload(payload)
				t.hasPrecomputedPayloadCRC = true
			}
		} else {
			payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayload(g.name, docs)
			if err != nil {
				return nil, err
			}
		}
	}
	if err = t.appendNativeMember(g, commitlog.CommandKindCollectionUpdateBatchByID, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, payload); err != nil {
		return nil, err
	}
	allInPlace := !hadPriorRowsOrMembers && len(g.rows.rows) > 0
	modifiedCount := 0
	if allInPlace {
		for i := range g.rows.rows {
			row := &g.rows.rows[i]
			if row.opening == nil && row.current == nil {
				continue
			}
			if row.opening == nil || row.current == nil {
				allInPlace = false
				break
			}
			if row.modified {
				modifiedCount++
			}
		}
	}
	g.primaryOnlyBSONSet = allInPlace && modifiedCount > 0
	return result, nil
}

func (t *NativeJSONTxn) touchNativeRowWithInsertProbe(g *nativeJSONTxnBinding, id []byte, insert bool) (*nativeJSONRow, error) {
	return t.touchNativeRowWithOptions(g, id, insert, false)
}

func (t *NativeJSONTxn) touchNativeRowWithOptions(g *nativeJSONTxnBinding, id []byte, insert, borrowInlineOpening bool) (*nativeJSONRow, error) {
	if len(id) == 0 {
		return nil, errors.New("collections: document id cannot be empty")
	}
	if err := t.trackRead(g, id); err != nil {
		return nil, err
	}
	ownedID := t.dependencies[len(t.dependencies)-1].Key
	if row := g.rows.find(ownedID); row != nil {
		return row, nil
	}
	var (
		value                 []byte
		valueOwnedAndAdmitted bool
		valueExclusive        bool
		err                   error
	)
	// The transaction mutex excludes every use of this private probe. Borrow the
	// exact captured domain/scratch until touch copies it; public Get's output is
	// caller-owned and must not become an unadmitted internal temporary.
	if g.probe.domain.domain == nil {
		err = tree.ErrKeyNotFound
	} else {
		entry, resolved, memErr := g.probe.domain.memoryEntry(ownedID)
		err = memErr
		usedAdmittedPhysical := false
		if !resolved {
			if insert {
				if physical, ok := g.probe.capture.(backenddb.NativePhysicalReader); ok {
					// Reuse the original cut's admitted physical workspace for a
					// negative INSERT probe. A hit returns no inline bytes: retain
					// the full read below, including pointer errors and ownership.
					if _, probeErr := physical.NativeEntryAtRoot(g.probe.domain.domain.baseRoot, ownedID, false); probeErr != nil {
						err = probeErr
					}
				}
			} else if physicalAdmitted, ok := g.probe.capture.(nativePhysicalAdmittedEntryReader); ok {
				entry, err = physicalAdmitted.NativeEntryAtRootAdmitted(g.probe.domain.domain.baseRoot, ownedID, t.stageAdmitFunc(g))
				usedAdmittedPhysical = true
			}
			if !usedAdmittedPhysical && err == nil {
				scratch, scratchErr := g.probe.physicalScratch()
				if scratchErr != nil {
					err = scratchErr
				} else {
					entry, err = g.probe.domain.baseEntry(ownedID, scratch, g.probe.readLeaf)
				}
			}
		}
		if err == nil {
			if entry.Flags&node.FlagTombstone != 0 {
				err = tree.ErrKeyNotFound
			} else if entry.Flags&node.FlagPointer != 0 {
				value, err = g.probe.readValue(entry.ValuePtr, t.stageAdmitFunc(g))
				if !insert && err == nil && value != nil {
					valueOwnedAndAdmitted = true
					valueExclusive = true
				}
			} else {
				value = entry.Value
				if (usedAdmittedPhysical || (borrowInlineOpening && resolved)) && value != nil {
					valueOwnedAndAdmitted = true
					valueExclusive = usedAdmittedPhysical
				}
			}
		}
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		value = nil
		valueOwnedAndAdmitted = false
		valueExclusive = false
	} else if err != nil {
		return nil, err
	}
	row, err := g.rows.insertTouchedOwnedWithTxn(t, g, ownedID, value, true, valueOwnedAndAdmitted)
	if err != nil {
		return nil, err
	}
	if row != nil && valueExclusive {
		row.currentExclusive = true
	}
	return row, nil
}
func (t *NativeJSONTxn) appendNativeMember(g *nativeJSONTxnBinding, kind commitlog.CommandKind, format commitlog.PayloadFormat, payload []byte) error {
	limit := commitlog.MaxCompositeMutationMembersV1
	if t.rawStaged {
		limit--
	}
	if len(t.members) >= limit {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if len(t.members) == cap(t.members) {
		capacity := cap(t.members) * 2
		if capacity == 0 {
			capacity = 1
		}
		if capacity > limit {
			capacity = limit
		}
		n := memtable.COWAllocationCharge(uint64(capacity) * uint64(unsafe.Sizeof(commitlog.CompositeMutationMember{})))
		if n > ^uint64(0)-t.charge {
			return memtable.ErrCOWCapacity
		}
		if err := t.lease.Resize(t.charge + n); err != nil {
			return err
		}
		t.charge += n
		next := make([]commitlog.CompositeMutationMember, len(t.members), capacity)
		copy(next, t.members)
		t.members = next
	}
	t.members = append(t.members, commitlog.CompositeMutationMember{Kind: kind, PayloadFormat: format, Incarnation: g.incarnation, Payload: payload})
	if len(t.members) > 1 {
		t.precomputedPayloadCRC = 0
		t.hasPrecomputedPayloadCRC = false
	}
	return nil
}
func (t *NativeJSONTxn) stageNativeInsert(g *nativeJSONTxnBinding, ids, documents [][]byte) error {
	if len(ids) == 0 || len(ids) != len(documents) {
		return backenddb.ErrNativeSemanticUnsupported
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false
	if err := t.admitRowControls(g, len(ids)); err != nil {
		return err
	}
	for i := range ids {
		if err := t.admitRowDocument(g, ids[i], documents[i]); err != nil {
			return err
		}
	}
	planner, err := nativeJSONInsertPlannerForSchema(g.probe.collection.schema, g.probe.meta)
	if err != nil {
		return err
	}
	if g.trustedBSON && normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatBSON {
		planner.options.trustedBSONDocuments = true
	}
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		return err
	}
	// Reuse maintained normalization, scalar validation and ID rules here. Full
	// primary/secondary effects and uniqueness are computed once from opening
	// to final rows at Commit; a transient unique value may disappear later.
	ownedIDs, err := cloneBatchDocumentIDs(ids)
	if err != nil {
		return err
	}
	normalized, options, err := t.prepareTemplateDocuments(g, documents, planner.options)
	planner.options = options
	if err != nil {
		return err
	}
	items := make([]insertBatchItem, len(ids))
	for i := range ids {
		items[i] = insertBatchItem{id: ownedIDs[i], document: normalized[i]}
	}
	order := sortedItemOrderByKey(items, func(item *insertBatchItem) []byte { return item.id })
	if err = rejectDuplicateDocumentIDs(items, order); err != nil {
		return err
	}
	docs := make([]commitlog.CollectionDocument, len(items))
	for i := range items {
		item := items[orderedItemIndex(order, i)]
		if item.document == nil {
			return backenddb.ErrNativeSemanticUnsupported
		}
		state, err := t.validateDocument(g, item.document, runtimes, planner.options, len(items)-i)
		if err != nil {
			return err
		}
		row, err := t.touchNativeInsertRow(g, item.id)
		if err != nil {
			return err
		}
		if row.current != nil {
			return ErrDocumentExists
		}
		row.current = bytes.Clone(item.document)
		row.currentState = state
		canonical := row.current
		if normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatTemplateV1 {
			canonical = documents[orderedItemIndex(order, i)]
		}
		docs[i] = commitlog.CollectionDocument{ID: row.id, Document: canonical}
	}
	if err = t.admitMemberPayload(g, docs, nil); err != nil {
		return err
	}
	payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload(g.name, docs)
	if err != nil {
		return err
	}
	return t.appendNativeMember(g, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, payload)
}

// UpdateBatch/DeleteBatch share the same staged row source as Insert/Get. Only
// immutable final documents or IDs enter canonical members, never callbacks.
func (t *NativeJSONTxn) UpdateBatch(items []UpdateBatchItem) ([]UpdateBatchResult, error) {
	return t.UpdateBatchInto("", items)
}
func (t *NativeJSONTxn) UpdateBatchInto(name string, items []UpdateBatchItem) (result []UpdateBatchResult, resultErr error) {
	return t.updateBatchInto(name, items, false)
}

func (t *NativeJSONTxn) updateBatchInto(name string, items []UpdateBatchItem, primaryOnlyBSONSet bool) (result []UpdateBatchResult, resultErr error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if columnStoreOmitPrimaryKeyIndex(g.probe.meta) {
		return nil, ErrPrimaryKeyIndexOmitted
	}
	if g.probe.meta.Options.ColumnStore != nil && !nativeOrdinaryColumnGraphMeta(g.probe.meta) {
		g.primaryOnlyBSONSet = false
		return t.stageNativeTypedUpdate(g, items)
	}
	if len(items) == 0 {
		return nil, nil
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false
	primaryOnlyBSONSet = primaryOnlyBSONSet &&
		len(g.rows.rows) == 0 &&
		len(t.members) == 0 &&
		nativeBSONSetMeta(&g.probe.meta) &&
		len(g.probe.meta.TextIndexes) == 0 &&
		len(g.probe.meta.VectorIndexes) == 0 &&
		g.typed == nil &&
		g.projection == nil &&
		len(g.templateRecords) == 0
	var docIDCharge uint64
	for _, item := range items {
		ids := memtable.COWAllocationCharge(uint64(len(item.DocumentID)))
		if ids > (^uint64(0)-docIDCharge)/2 {
			return nil, memtable.ErrCOWCapacity
		}
		docIDCharge += 2 * ids
	}
	if err := t.admitRowControlsAndExtra(g, len(items), docIDCharge); err != nil {
		return nil, err
	}
	var (
		owned []updateBatchItem
		err   error
	)
	if !primaryOnlyBSONSet {
		owned, err = prepareUpdateBatchItems(items)
		if err != nil {
			return nil, err
		}
	}
	result = make([]UpdateBatchResult, len(items))
	var singleDoc [1]commitlog.CollectionDocument
	var docs []commitlog.CollectionDocument
	if len(items) <= len(singleDoc) {
		docs = singleDoc[:0]
	} else {
		docs = make([]commitlog.CollectionDocument, 0, len(items))
	}
	var (
		planner  insertBatchPlanner
		runtimes []indexRuntime
	)
	if primaryOnlyBSONSet {
		planner.options = collectionOptions{documentFormat: DocumentFormatBSON}
	} else {
		planner, err = nativeJSONInsertPlannerForSchema(g.probe.collection.schema, g.probe.meta)
		if err != nil {
			return nil, err
		}
		runtimes, err = planner.indexRuntimes()
		if err != nil {
			return nil, err
		}
	}
	templateBatch := !primaryOnlyBSONSet && normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatTemplateV1
	var changedIndices []int
	if templateBatch {
		for _, size := range [2]uint64{uint64(unsafe.Sizeof(int(0))), uint64(unsafe.Sizeof([]byte{}))} {
			if err = admitNativeInsertArray(len(items), size, func(n uint64) error { return t.admitStage(g, n) }); err != nil {
				return nil, err
			}
		}
		changedIndices = make([]int, 0, len(items))
	}
	var prefetched, directRowOrder bool
	if len(items) > 1 {
		if primaryOnlyBSONSet {
			prefetched, directRowOrder, err = t.prefetchNativeUpdateBatchRows(g, items)
		} else {
			prefetched, directRowOrder, err = t.prefetchNativeOwnedUpdateBatchRows(g, owned)
		}
		if err != nil {
			return nil, err
		}
	}
	for i := range items {
		var item UpdateBatchItem
		if primaryOnlyBSONSet {
			item = items[i]
		} else {
			item = owned[i].UpdateBatchItem
		}
		var row *nativeJSONRow
		if prefetched {
			if directRowOrder {
				row = &g.rows.rows[i]
			} else {
				row = g.rows.find(item.DocumentID)
			}
		} else {
			row, err = t.touchNativeRow(g, item.DocumentID)
			if err != nil {
				return nil, err
			}
		}
		if row.current == nil {
			continue
		}
		result[i].Matched = true
		var (
			document []byte
			modified bool
		)
		if primaryOnlyBSONSet {
			// prepareNativeBSONSetItems callbacks only read current and write into
			// a freshly admitted replacement slice, so no defensive clone is needed.
			document, modified, err = callCollectionUpdateCallback(item.Update, row.current)
		} else {
			// A callback may mutate its input. It never receives the retained overlay.
			if err = t.admitRowDocument(g, row.id, row.current); err != nil {
				return nil, err
			}
			document, modified, err = callCollectionUpdateCallback(item.Update, bytes.Clone(row.current))
		}
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		if !modified {
			continue
		}
		if len(document) == 0 {
			return nil, updateBatchItemError(i, errors.New("changed replacement document cannot be empty"))
		}
		if err := validateBSONReplacementPreservesID(row.current, document, planner.options); err != nil {
			return nil, updateBatchItemError(i, err)
		}
		if primaryOnlyBSONSet {
			row.current = document
			row.currentState = nil
			row.modified = true
			result[i].Modified = true
			docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
			continue
		}
		if err = t.admitRowDocument(g, row.id, document); err != nil {
			return nil, err
		}
		// Copy callback-owned bytes before invoking another callback. Template
		// envelopes must be prepared together: a TD1H replacement may precede
		// its defining TD1I envelope later in this same UpdateBatch member.
		ownedDocument := bytes.Clone(document)
		if templateBatch {
			docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: ownedDocument})
			changedIndices = append(changedIndices, i)
			continue
		}
		normalized, options, err := t.prepareTemplateDocuments(g, [][]byte{ownedDocument}, planner.options)
		planner.options = options
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		state, err := t.validateDocument(g, normalized[0], runtimes, planner.options, len(owned)-i)
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		row.current = normalized[0]
		row.currentState = state
		result[i].Modified = true
		docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
	}
	if len(docs) == 0 {
		return result, nil
	}
	if templateBatch {
		// The input header backing was admitted with the item indices above;
		// the original envelope copies stay owned through canonical encoding.
		inputs := make([][]byte, len(docs))
		for i := range docs {
			inputs[i] = docs[i].Document
		}
		normalized, options, err := t.prepareTemplateDocuments(g, inputs, planner.options)
		if err != nil {
			return nil, fmt.Errorf("collections: update batch replacement prepare: %w", err)
		}
		planner.options = options
		for i, document := range normalized {
			state, err := t.validateDocument(g, document, runtimes, planner.options, len(docs)-i)
			if err != nil {
				return nil, updateBatchItemError(changedIndices[i], err)
			}
			// Later touches may grow or shift the sorted row slice. Only the
			// separately owned ID survives that movement, never a saved row pointer.
			row := g.rows.find(docs[i].ID)
			if row == nil {
				return nil, backenddb.ErrNativeSemanticUnsupported
			}
			row.current = document
			row.currentState = state
			result[changedIndices[i]].Modified = true
		}
	}
	if err = t.admitMemberPayload(g, docs, nil); err != nil {
		return nil, err
	}
	payload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload(g.name, docs)
	if err != nil {
		return nil, err
	}
	if err = t.appendNativeMember(g, commitlog.CommandKindCollectionUpdateBatchByID, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, payload); err != nil {
		return nil, err
	}
	if primaryOnlyBSONSet {
		allInPlace := len(g.rows.rows) > 0
		modifiedCount := 0
		for i := range g.rows.rows {
			row := &g.rows.rows[i]
			if row.opening == nil && row.current == nil {
				continue
			}
			if row.opening == nil || row.current == nil {
				allInPlace = false
				break
			}
			if row.modified {
				modifiedCount++
			}
		}
		g.primaryOnlyBSONSet = allInPlace && modifiedCount > 0
	}
	return result, nil
}
func (t *NativeJSONTxn) DeleteBatch(ids [][]byte) (int, error) { return t.DeleteBatchFrom("", ids) }
func (t *NativeJSONTxn) DeleteBatchFrom(name string, ids [][]byte) (count int, resultErr error) {
	if t == nil {
		return 0, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return 0, backenddb.ErrClosed
	}
	if t.failure != nil {
		return 0, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g != nil && g.probe.meta.Options.ColumnStore != nil && !nativeOrdinaryColumnGraphMeta(g.probe.meta) {
		_, count, err := t.stageNativeTypedBatch(g, nil, nil, nil, ids, commitlog.CommandKindCollectionDeleteBatchByID, false)
		return count, err
	}
	if g == nil {
		return 0, backenddb.ErrNativeSemanticUnsupported
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false
	if err := t.admitRowControls(g, len(ids)); err != nil {
		return 0, err
	}
	removed := make([][]byte, 0, len(ids))
	for i, id := range ids {
		for _, prior := range ids[:i] {
			if bytes.Equal(id, prior) {
				return 0, ErrDuplicateDocumentID
			}
		}
		if err := t.admitRowDocument(g, id, nil); err != nil {
			return 0, err
		}
		row, err := t.touchNativeRow(g, id)
		if err != nil {
			return 0, err
		}
		if row.current == nil {
			continue
		}
		row.current = nil
		row.currentState = nil
		removed = append(removed, row.id)
	}
	if len(removed) == 0 {
		return 0, nil
	}
	if err := t.admitMemberPayload(g, nil, removed); err != nil {
		return 0, err
	}
	payload, err := commitlog.EncodeCollectionDeleteBatchByIDPayload(g.name, removed)
	if err != nil {
		return 0, err
	}
	return len(removed), t.appendNativeMember(g, commitlog.CommandKindCollectionDeleteBatchByID, commitlog.PayloadFormatCollectionDeleteBatchByIDV1, payload)
}

func (g *nativeJSONTxnBinding) canFinalizePrimaryOnlyBSONSet() bool {
	if !g.primaryOnlyBSONSet || g.resolvedFinal.valid || g.typed != nil || g.projection != nil || len(g.templateRecords) != 0 {
		return false
	}
	meta := &g.probe.meta
	if !nativeBSONSetMeta(meta) || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 {
		return false
	}
	modified := 0
	for i := range g.rows.rows {
		row := &g.rows.rows[i]
		if row.opening == nil && row.current == nil {
			continue
		}
		if row.opening == nil || row.current == nil {
			return false
		}
		if row.modified {
			modified++
		}
	}
	return modified > 0
}

func (t *NativeJSONTxn) finalizeNativeRows(graphSingleton bool) error {
	return t.finalizeNativeRowsWithStats(graphSingleton, nil)
}

func (t *NativeJSONTxn) finalizeNativeRowsWithStats(graphSingleton bool, stats *CollectionInsertStats) error {
	for i := range t.bindings {
		g := &t.bindings[i]
		if g.plan != nil {
			continue
		}
		if g.typed != nil {
			if err := t.finalizeNativeTyped(g); err != nil {
				return err
			}
			continue
		}
		if len(g.rows.rows) == 0 {
			continue
		}
		if g.canFinalizePrimaryOnlyBSONSet() {
			opts, err := collectionPlannerOptions(g.probe.meta)
			if err != nil {
				return err
			}
			n := 0
			for j := range g.rows.rows {
				if g.rows.rows[j].modified {
					n++
				}
			}
			mutSize := uint64(unsafe.Sizeof(memtable.COWMutation{}))
			effSize := uint64(unsafe.Sizeof(txnhistory.Effect{}))
			if uint64(n) > ^uint64(0)/mutSize || uint64(n) > ^uint64(0)/effSize {
				return memtable.ErrCOWCapacity
			}
			charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeJSONLogicalInsert{})))
			mutCharge := memtable.COWAllocationCharge(uint64(n) * mutSize)
			effCharge := memtable.COWAllocationCharge(uint64(n) * effSize)
			if mutCharge > ^uint64(0)-charge || effCharge > ^uint64(0)-charge-mutCharge {
				return memtable.ErrCOWCapacity
			}
			if err = t.admitStage(g, charge+mutCharge+effCharge); err != nil {
				return err
			}
			var (
				mutations []memtable.COWMutation
				effects   []txnhistory.Effect
				plan      *nativeJSONLogicalInsert
			)
			plan = &g.singlePlan
			if n == 1 {
				mutations = g.singleMutation[:1]
				effects = g.singleEffect[:1]
			} else {
				mutations = t.allocBatchMutations(n)
				effects = t.allocBatchEffects(n)
			}
			primaryNS := g.namespace()
			outIdx := 0
			for j := range g.rows.rows {
				row := &g.rows.rows[j]
				if !row.modified {
					continue
				}
				mutations[outIdx] = memtable.COWMutation{Key: row.id, Value: row.current, Flags: node.FlagInline}
				effects[outIdx] = txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: row.id}
				outIdx++
			}
			*plan = nativeJSONLogicalInsert{
				name:          g.name,
				incarnation:   g.incarnation,
				bootstrap:     t.imported,
				custody:       t.custody,
				primaryPolicy: opts.dataStoragePolicy,
				mutations:     mutations,
			}
			g.plan = plan
			g.effects = effects
			if stats != nil {
				var emptyDirect directBufferedInsertPlan
				if err = t.collectNativeInsertStats(g, &emptyDirect, stats); err != nil {
					return err
				}
			}
			continue
		}
		admit := func(n uint64) error { return t.admitStage(g, n) }
		var docCountDelta int64
		for j := range g.rows.rows {
			row := &g.rows.rows[j]
			if row.opening == nil && row.current != nil {
				docCountDelta++
			} else if row.opening != nil && row.current == nil {
				docCountDelta--
			}
		}
		g.docCountDelta = docCountDelta
		var opts collectionOptions
		if normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			var err error
			opts, err = collectionPlannerOptions(g.probe.meta)
			if err != nil {
				return err
			}
			opts, err = t.templateOptions(g, opts)
			if err != nil {
				return err
			}
		}
		var (
			direct   *directBufferedInsertPlan
			changed  []preparedBatchUpdate
			runtimes []indexRuntime
			err      error
		)
		if g.resolvedFinal.valid {
			resolved := g.resolvedFinal
			g.resolvedFinal = nativeJSONResolvedFinalRows{}
			changed, runtimes = resolved.changed, resolved.runtimes
			direct, err = finishNativeJSONFinalRowsPlanWithSchema(g.name, g.probe.collection.schema, resolved.options, runtimes, changed, admit)
		} else {
			direct, changed, runtimes, err = nativeJSONFinalRowsResolvedWithSchema(g.name, g.probe.collection.schema, g.probe.meta, &g.rows, admit, func(doc []byte) error { return t.prepareValidation(g, doc) }, updateBatchModeAny, g.templates)
		}
		if err != nil {
			return err
		}
		if err = nativeTemplatePlanEntries(direct, g.name, g.templateRecords, opts, admit); err != nil {
			return err
		}
		hasUnique := false
		for _, runtime := range runtimes {
			if runtime.def.unique {
				hasUnique = true
				break
			}
		}
		if hasUnique {
			// Reserve the maintained nested unique-owner maps and copied string keys
			// before construction. Charge every actual old value independently, including
			// multikey values, map headers
			// and small-map backing. The final-plan inventory already owns its arenas.
			uniqueCharge := memtable.COWAllocationCharge(256)
			for runtimeIdx, runtime := range runtimes {
				if !runtime.def.unique {
					continue
				}
				for _, item := range changed {
					if !preparedBatchUpdateIndexChanged(item, runtimeIdx) {
						continue
					}
					for _, value := range item.oldState.valuesAt(runtimeIdx) {
						if documentIndexStateContainsValue(item.newState.valuesAt(runtimeIdx), value) {
							continue
						}
						n := memtable.COWAllocationCharge(uint64(len(value))) + memtable.COWAllocationCharge(uint64(len(item.documentID))) + memtable.COWAllocationCharge(uint64(len(runtime.def.name))) + memtable.COWAllocationCharge(768)
						if n > ^uint64(0)-uniqueCharge {
							return memtable.ErrCOWCapacity
						}
						uniqueCharge += n
					}
				}
			}
			if err = admit(uniqueCharge); err != nil {
				return err
			}
			if err = t.checkNativeUpdateUnique(g, runtimes, changed, batchUniqueReplacementOwners(runtimes, changed)); err != nil {
				return err
			}
		}
		if err = admit(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeJSONLogicalInsert{}))) + memtable.COWAllocationCharge(uint64(len(direct.primaryEntries))*uint64(unsafe.Sizeof(memtable.COWMutation{})))); err != nil {
			return err
		}
		var (
			plan      *nativeJSONLogicalInsert
			mutations []memtable.COWMutation
		)
		plan = &g.singlePlan
		if len(direct.primaryEntries) == 1 {
			mutations = g.singleMutation[:1]
		} else {
			mutations = t.allocBatchMutations(len(direct.primaryEntries))
		}
		*plan = nativeJSONLogicalInsert{name: g.name, incarnation: g.incarnation, bootstrap: t.imported, custody: t.custody, primaryPolicy: nativeInsertRootPolicy(direct, direct.primaryRootName), mutations: mutations}
		g.plan = plan
		text, err := t.prepareNativeText(g)
		if err != nil {
			return err
		}
		g.plan.additional, g.effects, err = extractNativeInsertEffectsAndTextPtr(g.name, g.incarnation, direct, g.plan.mutations, admit, text, &g.probe.meta)
		if err != nil {
			return err
		}
		if nativeOrdinaryColumnGraphMeta(g.probe.meta) {
			if err = t.attachNativeOrdinaryColumnGraph(g); err != nil {
				return fmt.Errorf("native ordinary ColumnGraph attachment: %w", err)
			}
		}
		if stats != nil {
			if err = t.collectNativeInsertStats(g, direct, stats); err != nil {
				return err
			}
		}
	}
	// Graph rebuild finalizes a catalog effect and a typed recipe without CRUD
	// members. Ordinary empty transactions still have no publishable mutation.
	if len(t.members) == 0 && !graphSingleton {
		return fmt.Errorf("%w: no staged row mutations", backenddb.ErrNativeSemanticUnsupported)
	}
	return nil
}

// nativeBSONCompoundMultiKeyElemBound returns an exact upper bound on the
// number of keys emitted by one BSON compound multikey index for document
// (at most one component may be array-valued) without multiplying by unrelated
// document payload size.
func nativeBSONCompoundMultiKeyElemBound(document []byte, index IndexDefinition) int {
	raw := bson.Raw(document)
	maxElems := 1
	for _, comp := range index.Components {
		count, fromArray := bsonCountPathValues(raw, comp.Field)
		if fromArray && count > maxElems {
			maxElems = count
		}
	}
	return maxElems
}

func bsonCountPathValues(raw bson.Raw, fieldPath string) (int, bool) {
	if fieldPath == "" {
		return 0, false
	}
	head, rest, hasDot := strings.Cut(fieldPath, ".")
	v := raw.Lookup(head)
	if v.IsZero() {
		return 0, false
	}
	if !hasDot {
		return bsonCountLeafValue(v)
	}
	return bsonCountDescendantValues(v, rest)
}

func bsonCountLeafValue(v bson.RawValue) (int, bool) {
	if v.Type != bson.TypeArray {
		return 1, false
	}
	arr, ok := v.ArrayOK()
	if !ok {
		return 1, true
	}
	count := 0
	rem := []byte(arr)
	if len(rem) < 5 {
		return 0, true
	}
	rem = rem[4 : len(rem)-1]
	for len(rem) > 0 {
		_, _, _, nextRem, ok := readBSONElementFast(rem)
		if !ok {
			return max(count, 1), true
		}
		count++
		rem = nextRem
	}
	return count, true
}

func bsonCountDescendantValues(v bson.RawValue, rest string) (int, bool) {
	if doc, ok := v.DocumentOK(); ok {
		return bsonCountPathValues(doc, rest)
	}
	if v.Type != bson.TypeArray {
		return 0, false
	}
	arr, ok := v.ArrayOK()
	if !ok {
		return 0, true
	}
	rem := []byte(arr)
	if len(rem) < 5 {
		return 0, true
	}
	rem = rem[4 : len(rem)-1]
	total := 0
	for len(rem) > 0 {
		elemType, _, valBytes, nextRem, ok := readBSONElementFast(rem)
		if !ok {
			return max(total, 1), true
		}
		c, _ := bsonCountDescendantValues(bson.RawValue{Type: bson.Type(elemType), Value: valBytes}, rest)
		total += c
		rem = nextRem
	}
	return total, true
}

// nativeTemplateV1MultiKeyBounds computes conservative, allocation-free upper
// bounds on numeric elements and total array elements inside a binary
// template-v1 document (or pre-encoded JSON input) without requiring a template
// resolver.
func nativeTemplateV1MultiKeyBounds(document []byte) (numericElems, arrayElems int) {
	commaBound := bytes.Count(document, []byte{44}) + 1
	var numCount, arrSum int
	for i := 0; i < len(document); i++ {
		switch document[i] {
		case templateV1KindFloat64, templateV1KindJSONNumber, templateV1KindInt64, templateV1KindUint64:
			numCount++
		case templateV1KindArray:
			pos := i + 1
			if pos < len(document) {
				if count, err := readTemplateV1Uvarint(document, &pos); err == nil && count <= uint64(len(document)-pos) {
					if int(count) > len(document)-arrSum {
						arrSum = len(document)
					} else {
						arrSum += int(count)
					}
				}
			}
		}
	}
	return max(numCount, commaBound), max(arrSum, commaBound)
}
