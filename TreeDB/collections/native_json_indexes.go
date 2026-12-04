package collections

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Domain numbers are derived only from the captured schema, exactly like the
// maintained planner's runtimeIdx. Physical roots never determine identity.
func nativeJSONDomainNumber(meta CollectionMeta, name string) uint64 {
	if number := nativeTextDomainNumber(meta, name); number != 0 {
		return number
	}
	switch name {
	case "primary":
		return 1
	case "templates":
		return 2
	case "index-state":
		return 3
	case "column/manifest":
		if nativeTypedMeta(meta) {
			return 4
		}
	case "column/row-locator":
		if nativeTypedMeta(meta) {
			return 5
		}
	case "retained/semantic-stream-v1":
		if nativeTypedMeta(meta) && columnStoreRetainedPayloadUsesSemanticStreamV1(meta.Options.ColumnStore) {
			return 6
		}
	}
	for i, index := range meta.Indexes {
		if name == "index/"+index.Name {
			return nativeJSONSecondaryDomainNumber(meta, i)
		}
	}
	// Source-only ColumnGraph declarations retain their original empty root
	// descriptors. They are catalog identities, not live ANN publication.
	if nativeSourceImportMetaV2(meta) {
		for i, index := range meta.VectorIndexes {
			if name == "vector-index/"+index.Name {
				return uint64(len(meta.Indexes)+i) + 7
			}
		}
	}
	return 0
}

// Typed physical domains retain 4..6; ordinary JSON/BSON numbering is unchanged.
func nativeJSONSecondaryDomainNumber(meta CollectionMeta, index int) uint64 {
	if nativeTypedMeta(meta) {
		return uint64(index) + 7
	}
	return uint64(index) + 4
}

func nativeJSONInsertPlanner(meta CollectionMeta) (insertBatchPlanner, error) {
	options, err := collectionPlannerOptions(meta)
	if err != nil {
		return insertBatchPlanner{}, err
	}
	return insertBatchPlanner{collection: meta.Name, primaryRoot: collectionPrimaryRootName(meta.Name), templateRoot: collectionTemplateRootName(meta.Name), indexStateRoot: collectionIndexStateRootName(meta.Name), indexes: plannerIndexes(meta.Indexes), directBufferedRuns: true, options: options}, nil
}

// Reserve original planner scratch before parsing/encoding. Array-capable
// schemas additionally admit every source-bounded value reference and encoded
// image, including per-element BSON V2 numeric expansion. Compound scalar components
// use independent source/path and encoding allowances. The input-sized allowance covers
// JSON decoder nodes and coexisting growable encode/secondary/state arenas;
// fixed per-row headers cover planner items, unique probes and state refs.
// Existing whole-plan callers retain this allowance. Ordered native staging
// uses it only for reusable validation scratch; final output omits decoder debt.
func nativeJSONIndexedPlanCharge(meta CollectionMeta, ids, documents [][]byte) (uint64, error) {
	return nativeJSONIndexedCharge(meta, ids, documents, true, true)
}

// The final plan keeps encoded states/keys/entries, but never the decoder's
// temporary object graph. Fixed runtime/plan descriptors are admitted once.
func nativeJSONIndexedCharge(meta CollectionMeta, ids, documents [][]byte, headers, decoder bool) (uint64, error) {
	if len(meta.Indexes) == 0 {
		return 0, nil
	}
	var total uint64
	add := func(n uint64) bool {
		n = memtable.COWAllocationCharge(n)
		if n > ^uint64(0)-total {
			return false
		}
		total += n
		return true
	}
	mul := func(a, b uint64) (uint64, bool) {
		if b != 0 && a > ^uint64(0)/b {
			return 0, false
		}
		return a * b, true
	}
	perIndex := uint64(unsafe.Sizeof(indexDefinition{})) + uint64(unsafe.Sizeof(indexRuntime{})) + uint64(unsafe.Sizeof(directBufferedSecondaryRootPlan{})) + uint64(unsafe.Sizeof(directBufferedUniqueValueRootPlan{})) + uint64(unsafe.Sizeof(collectionUniqueProbeRun{})) + uint64(unsafe.Sizeof(CollectionSecondaryRunStats{}))
	n, ok := mul(uint64(len(meta.Indexes)), perIndex)
	if !ok || (headers && !add(n)) {
		return 0, memtable.ErrCOWCapacity
	}
	for i, doc := range documents {
		sourceBytes, _ := nativeJSONIndexedDocumentSource(doc, meta)
		for _, index := range meta.Indexes {
			if len(index.Components) == 0 && !index.MultiKey && !meta.Options.AllowArrayValuesInIndex {
				continue
			}
			indexMeta := meta
			indexMeta.Indexes = []IndexDefinition{index}
			capacity, err := nativeJSONDocumentEncodedCapacity(doc, indexMeta)
			if err != nil {
				return 0, err
			}
			// The encoder may coexist with its growing predecessor. Extraction
			// additionally owns normalized encoded refs and BSON path/value refs.
			if !add(uint64(capacity)) || !add(uint64(capacity)) {
				return 0, memtable.ErrCOWCapacity
			}
			// Every value consumes source bytes. At each dotted path level,
			// BSON Values and descendant flattening can each keep old+new
			// growable RawValue backings. Ancestor output slices remain live
			// during descent, so include the complete path depth. The encoded
			// reference slice has its own separately admitted growth pair.
			if normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatBSON {
				// Compound extraction rejects arrays AFTER the maintained path
				// extractor has allocated its transient ancestor/value slices.
				// Charge every component, even repeated dotted paths.
				paths := uint64(strings.Count(index.Field, ".")) + 1
				if len(index.Components) > 0 {
					paths = 0
					for _, component := range index.Components {
						depth := uint64(strings.Count(component.Field, ".")) + 1
						if depth > ^uint64(0)-paths {
							return 0, memtable.ErrCOWCapacity
						}
						paths += depth
					}
				}
				refs, ok := mul(uint64(sourceBytes), paths)
				if !ok {
					return 0, memtable.ErrCOWCapacity
				}
				refs, ok = mul(refs, 4*uint64(unsafe.Sizeof(bson.RawValue{})))
				if !ok || !add(refs) {
					return 0, memtable.ErrCOWCapacity
				}
			}
			refs, ok := mul(uint64(sourceBytes), 2*uint64(unsafe.Sizeof([]byte{})))
			if !ok || !add(refs) {
				return 0, memtable.ErrCOWCapacity
			}
		}
		// Encoding strings can double escaped bytes; each of the value, secondary,
		// unique and index-state arenas may coexist with its growing predecessor.
		n, ok = mul(uint64(sourceBytes)+uint64(len(ids[i]))+uint64(len(meta.Name))+64, 16*uint64(len(meta.Indexes)))
		if !ok || !add(n) {
			return 0, memtable.ErrCOWCapacity
		}
		if decoder {
			source := uint64(sourceBytes)
			for _, index := range meta.Indexes {
				if index.ValueType == IndexValueBSONOrderedV2 && (len(index.Components) > 0 || index.MultiKey || meta.Options.AllowArrayValuesInIndex) {
					// Values encode sequentially. One exact numeric expansion
					// may reach the same digit cap as the scalar query codec,
					// even when its raw BSON source is only eight bytes.
					source = max(source, uint64(bsonIndexKeyNumericV2MaxDigits))
					break
				}
			}
			n, ok = mul(source, 128)
			if !ok || !add(n) {
				return 0, memtable.ErrCOWCapacity
			}
		}
		headers := uint64(unsafe.Sizeof(uniqueProbeCandidate{})) + uint64(unsafe.Sizeof(directBufferedSecondaryRootEntry{})) + uint64(unsafe.Sizeof(directBufferedRootEntry{})) + 8*uint64(unsafe.Sizeof([]byte{}))
		n, ok = mul(uint64(len(meta.Indexes)), headers)
		if !ok || !add(n) {
			return 0, memtable.ErrCOWCapacity
		}
	}
	if !add(uint64(estimateIndexEncodeArenaBytesForCount(len(ids), len(meta.Indexes))) * 2) {
		return 0, memtable.ErrCOWCapacity
	}
	for _, index := range meta.Indexes {
		if !add(uint64(len(index.Name)+len(index.Field)+len(meta.Name)) * 8) {
			return 0, memtable.ErrCOWCapacity
		}
		// plannerIndexes and indexRuntimes own component descriptors, path
		// slice headers and split string headers before any document parse.
		for _, component := range index.Components {
			depth := uint64(strings.Count(component.Field, ".")) + 1
			size := 2*uint64(unsafe.Sizeof(IndexComponent{})) + 2*uint64(unsafe.Sizeof([]string{}))
			path, ok := mul(depth, 2*uint64(unsafe.Sizeof("")))
			if !ok || path > ^uint64(0)-size || !add(size+path) || !add(uint64(len(component.Field))*8) {
				return 0, memtable.ErrCOWCapacity
			}
		}
	}
	return total, nil
}

// Query encoding uses the same scalar limits as document extraction. BSON V2
// additionally decodes its self-delimiting component while extracting IDs; keep
// the original parser working allowance alive through that last borrowed key.
func nativeIndexQueryCharge(index IndexDefinition, value any) (uint64, error) {
	bytesNeeded := uint64(32)
	var scratch uint64
	if index.ValueType == IndexValueBSONOrderedV2 {
		sourceLen := 0
		switch v := value.(type) {
		case bson.RawValue:
			sourceLen = len(v.Value)
		case string:
			sourceLen = len(v)
		}
		capacity, err := nativeJSONEncodedCapacity(sourceLen, []IndexDefinition{index})
		if err != nil {
			return 0, err
		}
		bytesNeeded = max(bytesNeeded, uint64(capacity))
		source := max(uint64(sourceLen), uint64(bsonIndexKeyNumericV2MaxDigits))
		if source > ^uint64(0)/128 {
			return 0, memtable.ErrCOWCapacity
		}
		scratch = memtable.COWAllocationCharge(source * 128)
	} else if text, ok := value.(string); ok {
		if uint64(len(text)) > (^uint64(0)-bytesNeeded)/2 {
			return 0, memtable.ErrCOWCapacity
		}
		bytesNeeded += uint64(len(text)) * 2
	}
	bytesNeeded = memtable.COWAllocationCharge(bytesNeeded)
	if bytesNeeded > (^uint64(0)-scratch)/3 {
		return 0, memtable.ErrCOWCapacity
	}
	return 3*bytesNeeded + scratch, nil
}

// seekLive visits only one exact domain and borrows caller-admitted scratch.
// It skips newer tombstones without exposing an older shadowed entry.
func nativeJSONSeekLive(read *nativeDomainRead, probe *NativeJSONRead, start, end []byte, cursor []byte) (node.LeafEntry, bool, error) {
	scratch, err := probe.physicalScratch()
	if err != nil {
		return node.LeafEntry{}, false, err
	}
	for {
		entry, found, err := read.seekGE(start, end, scratch, probe.readLeaf)
		if err != nil || !found {
			return entry, found, err
		}
		if entry.Flags&node.FlagTombstone == 0 {
			return entry, true, nil
		}
		if len(entry.Key) >= len(cursor) {
			return node.LeafEntry{}, false, memtable.ErrCOWCapacity
		}
		n := copy(cursor, entry.Key)
		cursor[n] = 0
		start = cursor[:n+1]
	}
}

var errNativeIndexVisitComplete = errors.New("collections: native index visit complete")

type nativePhysicalSeekLiveKeyReader interface {
	NativeSeekLiveKeyAtRoot(root uint64, start, end []byte) ([]byte, bool, error)
}

func (r *NativeJSONRead) visitUniqueIndexValueIDsWarm(
	seekPhys nativePhysicalSeekLiveKeyReader,
	domain *nativeDomainState,
	valueType IndexValueType,
	value any,
	lease *memtable.COWExternalLease,
	charge uint64,
	cursorCharge uint64,
	visit func([]byte) error,
) error {
	encoded, err := encodeIndexScalar(valueType, value)
	if err != nil {
		return err
	}
	if domain == nil || domain.refs.Load() <= 0 {
		return backenddb.ErrNativeSemanticUnsupported
	}
	end := prefixEnd(encoded)
	curStart := encoded
	var cursor []byte
	for {
		if r.capture == nil || r.failure != nil || r.closing {
			return backenddb.ErrClosed
		}
		if end != nil && bytes.Compare(curStart, end) >= 0 {
			return nil
		}
		memEntry, memFound := domain.seekMemoryGE(curStart, end)

		var physKey []byte
		var physFound bool
		if domain.baseRoot != 0 && (!memFound || bytes.Compare(curStart, memEntry.Key) < 0) {
			physEnd := end
			if memFound {
				physEnd = memEntry.Key
			}
			physKey, physFound, err = seekPhys.NativeSeekLiveKeyAtRoot(domain.baseRoot, curStart, physEnd)
			if err != nil {
				memEntry = node.LeafEntry{}
				return err
			}
		}

		if physFound {
			memEntry = node.LeafEntry{}
			if !bytes.HasPrefix(physKey, encoded) {
				return nil
			}
			id, err := indexKeyDocumentID(valueType, physKey)
			if err != nil {
				return err
			}
			// The callback receives an independent caller-owned ID. End every
			// borrowed domain/page alias before allowing reentrant Get or Close.
			id = bytes.Clone(id)
			physKey = nil
			err = func() error {
				r.mu.Unlock()
				defer r.mu.Lock()
				return visit(id)
			}()
			id = nil
			return err
		}

		if !memFound {
			return nil
		}

		if !bytes.HasPrefix(memEntry.Key, encoded) {
			memEntry = node.LeafEntry{}
			return nil
		}

		if memEntry.Flags&node.FlagTombstone != 0 {
			if cursor == nil {
				if cursorCharge > ^uint64(0)-charge {
					memEntry = node.LeafEntry{}
					return memtable.ErrCOWCapacity
				}
				if err := lease.Resize(charge + cursorCharge); err != nil {
					memEntry = node.LeafEntry{}
					return err
				}
				charge += cursorCharge
				cursor = make([]byte, page.PageSize+1)
			}
			if len(memEntry.Key) >= len(cursor) {
				memEntry = node.LeafEntry{}
				return memtable.ErrCOWCapacity
			}
			n := copy(cursor, memEntry.Key)
			cursor[n] = 0
			curStart = cursor[:n+1]
			memEntry = node.LeafEntry{}
			continue
		}

		id, err := indexKeyDocumentID(valueType, memEntry.Key)
		if err != nil {
			memEntry = node.LeafEntry{}
			return err
		}
		// The callback receives an independent caller-owned ID. End every
		// borrowed domain/page alias before allowing reentrant Get or Close.
		id = bytes.Clone(id)
		memEntry = node.LeafEntry{}
		err = func() error {
			r.mu.Unlock()
			defer r.mu.Lock()
			return visit(id)
		}()
		id = nil
		return err
	}
}

func (r *NativeJSONRead) visitIndexValueIDs(name string, value any, visit func([]byte) error) (resultErr error) {
	if r == nil {
		return backenddb.ErrClosed
	}
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return backenddb.ErrClosed
	}
	r.visits++
	defer func() {
		r.visits--
		closeRequested := r.closing && r.visits == 0
		r.mu.Unlock()
		if closeRequested {
			resultErr = errors.Join(resultErr, r.Close())
		}
	}()
	if r.capture == nil || r.failure != nil {
		return backenddb.ErrClosed
	}
	if err := ValidateIndexName(name); err != nil {
		return err
	}
	index, found := findIndex(r.meta.Indexes, name)
	if !found {
		return fmt.Errorf("%w: hybrid scalar filter index %q is unavailable: %w", ErrHybridSearchIndexUnavailable, name, ErrIndexNotFound)
	}
	if visit == nil {
		return errors.New("collections: nil index ID visitor")
	}
	if r.collection == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	// Public query buffers are caller-scoped; admit original temporary backing
	// before encoding and release it after all key/cursor aliases end.
	queryCharge, err := nativeIndexQueryCharge(index, value)
	if err != nil {
		return err
	}
	// Restrict single-match early exit to complete single-component unique
	// keys. Compound unique indexes encode only a leading scalar prefix here,
	// so multiple documents may share that prefix and must all be visited.
	unique := index.Unique && len(index.Components) <= 1 && !orderedBSONIndexRequiresCompoundRangeAPI(index)
	domain, hasDomain := r.collection.domains.Get("index/" + name)
	cursorCharge := memtable.COWAllocationCharge(page.PageSize + 1)
	if unique && hasDomain && domain != nil {
		if seekPhys, ok := r.capture.(nativePhysicalSeekLiveKeyReader); ok {
			lease, err := r.capture.NativeAllocator().AdmitNativeBytes(queryCharge)
			if err != nil {
				return err
			}
			err = r.visitUniqueIndexValueIDsWarm(seekPhys, domain, index.ValueType, value, lease, queryCharge, cursorCharge, visit)
			lease.Close()
			return err
		}
	}
	charge := queryCharge
	addCharge := func(n uint64) bool {
		if n > ^uint64(0)-charge {
			return false
		}
		charge += n
		return true
	}
	if !unique {
		if !addCharge(cursorCharge) {
			return memtable.ErrCOWCapacity
		}
	}
	if !addCharge(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{})))) ||
		!addCharge(memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))) {
		return memtable.ErrCOWCapacity
	}
	var preAdmitted uint64
	if hasDomain && domain != nil && domain.baseRoot != 0 {
		projCharge := memtable.COWAllocationCharge(tree.OwnedPointerProjectionAllocationSize())
		if !addCharge(projCharge) {
			return memtable.ErrCOWCapacity
		}
		preAdmitted = projCharge
	}
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return err
	}
	operation := func() (operationErr error) {
		encoded, err := encodeIndexScalar(index.ValueType, value)
		if err != nil {
			return err
		}
		end := prefixEnd(encoded)
		valueType := index.ValueType
		index = IndexDefinition{}
		if !hasDomain {
			return nil
		}
		read, err := newNativeDomainRead(domain, r.capture.Snapshot())
		domain = nil
		if err != nil {
			return err
		}
		physical := nativeDomainCursor{read: read, start: encoded, end: end}
		read = nativeDomainRead{}
		var cursor []byte
		if !unique {
			cursor = make([]byte, page.PageSize+1)
		}
		curStart := encoded
		defer func() {
			operationErr = errors.Join(operationErr, physical.close())
			cursor, curStart, encoded, end = nil, nil, nil, nil
		}()
		admit := func(n uint64) error {
			if n <= preAdmitted {
				preAdmitted -= n
				return nil
			}
			extra := n - preAdmitted
			preAdmitted = 0
			if extra > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + extra); err != nil {
				return err
			}
			charge += extra
			return nil
		}
		readLeaf := r.cursorReadLeaf()
		forward := false
		for {
			if r.capture == nil || r.failure != nil || r.closing {
				return backenddb.ErrClosed
			}
			entry, found, err := physical.read.seekWithCursor(curStart, end, nil, readLeaf, false, nil, &physical, forward, admit)
			if err != nil || !found {
				return err
			}
			if !bytes.HasPrefix(entry.Key, encoded) {
				entry = node.LeafEntry{}
				return nil
			}
			if entry.Flags&node.FlagTombstone != 0 {
				if cursor == nil {
					if err := admit(cursorCharge); err != nil {
						entry = node.LeafEntry{}
						return err
					}
					cursor = make([]byte, page.PageSize+1)
				}
				if len(entry.Key) >= len(cursor) {
					entry = node.LeafEntry{}
					return memtable.ErrCOWCapacity
				}
				n := copy(cursor, entry.Key)
				cursor[n] = 0
				curStart = cursor[:n+1]
				forward = true
				entry = node.LeafEntry{}
				continue
			}
			id, err := indexKeyDocumentID(valueType, entry.Key)
			if err != nil {
				entry = node.LeafEntry{}
				return err
			}
			if !unique {
				if len(entry.Key) >= len(cursor) {
					entry = node.LeafEntry{}
					return memtable.ErrCOWCapacity
				}
				n := copy(cursor, entry.Key)
				cursor[n] = 0
				curStart = cursor[:n+1]
				forward = true
			}
			// The callback receives an independent caller-owned ID. End every
			// borrowed domain/page alias before allowing reentrant Get or Close.
			id = bytes.Clone(id)
			entry = node.LeafEntry{}
			err = func() error {
				r.mu.Unlock()
				defer r.mu.Lock()
				return visit(id)
			}()
			id = nil
			if err != nil {
				return err
			}
			if unique {
				return nil
			}
		}
	}
	err = operation()
	operation = nil
	lease.Close()
	return err
}

func (r *NativeJSONRead) visitIndexRangeIDs(name string, opts IndexRangeOptions, visit func([]byte) (bool, error)) (truncated bool, resultErr error) {
	if r == nil {
		return false, backenddb.ErrClosed
	}
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return false, backenddb.ErrClosed
	}
	r.visits++
	defer func() {
		r.visits--
		closeRequested := r.closing && r.visits == 0
		r.mu.Unlock()
		if closeRequested {
			resultErr = errors.Join(resultErr, r.Close())
		}
	}()
	if r.capture == nil || r.failure != nil {
		return false, backenddb.ErrClosed
	}
	if visit == nil {
		return false, errors.New("collections: nil index range callback")
	}
	if err := ValidateIndexName(name); err != nil {
		return false, err
	}
	if opts.Limit < 0 {
		return false, errors.New("collections: index range limit cannot be negative")
	}
	if opts.Desc {
		return false, errors.New("collections: descending index range scans are not supported")
	}
	index, found := findIndex(r.meta.Indexes, name)
	if !found {
		return false, fmt.Errorf("%w: index %q not found", ErrIndexNotFound, name)
	}
	if orderedBSONIndexRequiresCompoundRangeAPI(index) {
		return false, errors.New("collections: compound or descending BSON v2 indexes require FindByCompoundIndexRange")
	}
	if r.collection == nil {
		return false, backenddb.ErrNativeSemanticUnsupported
	}
	var startBuf [128]byte
	var endBuf [128]byte
	start, end, _, _, empty, err := indexRangeScanBoundsInto(index.ValueType, opts, startBuf[:0], endBuf[:0])
	if err != nil {
		return false, err
	}
	if empty {
		return false, nil
	}
	domain, hasDomain := r.collection.domains.Get("index/" + name)
	if !hasDomain || domain == nil {
		return false, nil
	}
	cursorCharge := memtable.COWAllocationCharge(page.PageSize + 1)
	charge := cursorCharge
	addCharge := func(n uint64) bool {
		if n > ^uint64(0)-charge {
			return false
		}
		charge += n
		return true
	}
	if !addCharge(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{})))) ||
		!addCharge(memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))) {
		return false, memtable.ErrCOWCapacity
	}
	var preAdmitted uint64
	if domain.baseRoot != 0 {
		projCharge := memtable.COWAllocationCharge(tree.OwnedPointerProjectionAllocationSize())
		if !addCharge(projCharge) {
			return false, memtable.ErrCOWCapacity
		}
		preAdmitted = projCharge
	}
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return false, err
	}
	valueType := index.ValueType
	dedupe := shouldDedupeIndexDocumentIDs(index, r.meta.Options)
	operation := func() (operationErr error) {
		read, err := newNativeDomainRead(domain, r.capture.Snapshot())
		domain = nil
		if err != nil {
			return err
		}
		physical := nativeDomainCursor{read: read, start: start, end: end}
		read = nativeDomainRead{}
		cursor := make([]byte, page.PageSize+1)
		curStart := start
		var seen map[string]struct{}
		defer func() {
			operationErr = errors.Join(operationErr, physical.close())
			cursor, curStart, seen = nil, nil, nil
		}()
		admit := func(n uint64) error {
			if n <= preAdmitted {
				preAdmitted -= n
				return nil
			}
			extra := n - preAdmitted
			preAdmitted = 0
			if extra > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + extra); err != nil {
				return err
			}
			charge += extra
			return nil
		}
		readLeaf := r.cursorReadLeaf()
		forward := false
		emitted := 0
		for {
			if r.capture == nil || r.failure != nil || r.closing {
				return backenddb.ErrClosed
			}
			entry, found, err := physical.read.seekWithCursor(curStart, end, nil, readLeaf, false, nil, &physical, forward, admit)
			if err != nil || !found {
				return err
			}
			if entry.Flags&node.FlagTombstone != 0 {
				if len(entry.Key) >= len(cursor) {
					entry = node.LeafEntry{}
					return memtable.ErrCOWCapacity
				}
				n := copy(cursor, entry.Key)
				cursor[n] = 0
				curStart = cursor[:n+1]
				forward = true
				entry = node.LeafEntry{}
				continue
			}
			id, err := indexKeyDocumentID(valueType, entry.Key)
			if err != nil {
				entry = node.LeafEntry{}
				return err
			}
			if len(entry.Key) >= len(cursor) {
				entry = node.LeafEntry{}
				return memtable.ErrCOWCapacity
			}
			n := copy(cursor, entry.Key)
			cursor[n] = 0
			curStart = cursor[:n+1]
			forward = true
			if dedupe {
				if _, dup := seen[string(id)]; dup {
					entry = node.LeafEntry{}
					continue
				}
				// Lookahead certifies truncation without retaining a new key.
				if opts.Limit == 0 || emitted < opts.Limit {
					idCharge := memtable.COWAllocationCharge(uint64(len(id)))
					mapCharge := memtable.COWAllocationCharge(768)
					if idCharge > ^uint64(0)-mapCharge {
						entry = node.LeafEntry{}
						return memtable.ErrCOWCapacity
					}
					if err := admit(mapCharge + idCharge); err != nil {
						entry = node.LeafEntry{}
						return err
					}
					if seen == nil {
						seen = make(map[string]struct{})
					}
					seen[string(id)] = struct{}{}
				}
			}
			if opts.Limit > 0 && emitted >= opts.Limit {
				truncated = true
				entry = node.LeafEntry{}
				return nil
			}
			// The callback receives an independent caller-owned ID. End every
			// borrowed domain/page alias before allowing reentrant Get or Close.
			id = bytes.Clone(id)
			entry = node.LeafEntry{}
			cont, cbErr := func() (bool, error) {
				r.mu.Unlock()
				defer r.mu.Lock()
				return visit(id)
			}()
			id = nil
			if cbErr != nil {
				return cbErr
			}
			emitted++
			if !cont {
				return nil
			}
		}
	}
	err = operation()
	operation = nil
	lease.Close()
	return truncated, err
}

// Every unique absence is a range read in the same captured index namespace.
// Exact point writes from the maintained plan conflict with these ranges under
// the original history validation, before latest-state composition/assignment.
func checkNativeInsertUnique(c *nativeCollectionState, probe *NativeJSONRead, plan *directBufferedInsertPlan, track func(uint64, []byte, []byte) error) error {
	if len(plan.uniqueValueRootPlans) == 0 {
		return nil
	}
	var cursor [page.PageSize + 1]byte
	for _, run := range plan.uniqueValueRootPlans {
		domainNumber := nativeJSONDomainNumber(*c.schema.meta, "index/"+run.indexName)
		if domainNumber == 0 {
			return backenddb.ErrNativeSemanticUnsupported
		}
		domain, hasDomain := c.domains.Get("index/" + run.indexName)
		for _, prefix := range run.prefixes {
			end := prefixEnd(prefix)
			if track != nil {
				if err := track(domainNumber, prefix, end); err != nil {
					return err
				}
			}
			if !hasDomain {
				continue
			}
			read, err := newNativeDomainRead(domain, probe.capture.Snapshot())
			if err != nil {
				return err
			}
			_, found, err := nativeJSONSeekLive(&read, probe, prefix, end, cursor[:])
			if err != nil {
				return err
			}
			if found {
				return fmt.Errorf("%w %q", ErrUniqueIndexConflict, run.indexName)
			}
		}
	}
	return nil
}
