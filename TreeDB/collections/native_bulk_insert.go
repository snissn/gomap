package collections

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"
	"weak"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type nativeBulkUniqueCheck struct {
	domainName string
	indexName  string
	valueType  IndexValueType
	startDep   int
	depCount   int
	// entries holds the sorted secondary keys (encodedValue || docID) so
	// conflict checks can compare owners without retaining changed/runtimes.
	entries []directBufferedSecondaryRootEntry
}

// nativeBulkInsertPreimage holds strictly COW-admitted, schema-validated insert
// artifacts computed outside the per-collection bulk commit gate so concurrent
// bulk producers overlap CPU work (validation, sorting, index extraction,
// canonical WAL encoding) across cores while opening against the latest cut
// immediately before CommitNative.
const nativeBulkWALPayloadPoolMaxCap = 8 << 20

var nativeBulkWALPayloadPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0)
		return &buf
	},
}

type nativeBulkInsertPreimage struct {
	name            string
	incarnation     uint64
	schema          weak.Pointer[nativeSchemaState]
	lease           *memtable.COWExternalLease
	charge          uint64
	primaryPolicy   backenddb.OrderedRootStoragePolicy
	primary         []memtable.COWMutation
	prebuiltPrimary *memtable.COWPrebuiltBulk
	additional      []nativeJSONDomainChange
	effects         []txnhistory.Effect
	prebuiltEffects *txnhistory.PrebuiltEffects
	dependencies    []txnhistory.Dependency
	payload         []byte
	payloadPooled   *[]byte
	payloadCRC      uint32
	hasPayloadCRC   bool
	direct          *directBufferedInsertPlan
	uniqueChecks    []nativeBulkUniqueCheck
	consumedOwned   bool
}

func (p *nativeBulkInsertPreimage) Close() {
	if p == nil {
		return
	}
	lease := p.lease
	pooled := p.payloadPooled
	prebuiltEffects := p.prebuiltEffects
	*p = nativeBulkInsertPreimage{}
	if prebuiltEffects != nil {
		prebuiltEffects.Release()
	}
	if lease != nil {
		lease.Close()
	}
	if pooled != nil && cap(*pooled) <= nativeBulkWALPayloadPoolMaxCap {
		*pooled = (*pooled)[:0]
		nativeBulkWALPayloadPool.Put(pooled)
	}
}

func (p *nativeBulkInsertPreimage) admit(n uint64) error {
	if n == 0 {
		return nil
	}
	if n > ^uint64(0)-p.charge {
		return memtable.ErrCOWCapacity
	}
	next := p.charge + n
	if err := p.lease.Resize(next); err != nil {
		return err
	}
	p.charge = next
	return nil
}

var errNativeBulkTemplateNeedsLearn = errors.New("collections: native bulk insert template requires learning")

// nativeBulkTemplateResolver resolves already-committed immutable template-v1
// definitions from a captured read view outside coord.nativeBulkInsertMu,
// caching resolved templates locally and recording Domain=2 PointEffect keys.
// Any unseen template requiring ID assignment returns errNativeBulkTemplateNeedsLearn
// so prepareNativeBulkInsertPreimage falls back cleanly before publication.
type nativeBulkTemplateResolver struct {
	scope   *nativeCatalogScope
	admit   func(uint64) error
	byID    map[uint64]*templateV1Template
	byHash  map[[32]byte]*templateV1Template
	depKeys [][]byte
}

func (r *nativeBulkTemplateResolver) readTemplateValue(key []byte) ([]byte, error) {
	if r.scope == nil || r.scope.collection == nil {
		return nil, errTemplateV1TemplateNotFound
	}
	domain, ok := r.scope.collection.domains.Get("templates")
	if !ok {
		return nil, tree.ErrKeyNotFound
	}
	domRead, err := newNativeDomainRead(domain, r.scope.capture.Snapshot())
	if err != nil {
		return nil, err
	}
	entry, resolved, err := domRead.memoryEntry(key)
	if !resolved {
		if domain.baseRoot == 0 {
			return nil, tree.ErrKeyNotFound
		}
		physical, ok := r.scope.capture.(interface {
			NativeEntryAtRoot(uint64, []byte, bool) (node.LeafEntry, error)
		})
		if !ok {
			return nil, errNativeBulkTemplateNeedsLearn
		}
		entry, err = physical.NativeEntryAtRoot(domain.baseRoot, key, true)
	}
	if err != nil {
		return nil, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, tree.ErrKeyNotFound
	}
	if entry.Flags&node.FlagPointer != 0 {
		physicalVal, ok := r.scope.capture.(interface {
			NativeValueAtPointer(page.ValuePtr, func(uint64) error) ([]byte, error)
		})
		if !ok {
			return nil, errNativeBulkTemplateNeedsLearn
		}
		return physicalVal.NativeValueAtPointer(entry.ValuePtr, r.admit)
	}
	if err := r.admit(memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
		return nil, err
	}
	return bytes.Clone(entry.Value), nil
}

func (r *nativeBulkTemplateResolver) recordDepKey(key []byte) error {
	if err := r.admit(memtable.COWAllocationCharge(uint64(len(key)) + uint64(unsafe.Sizeof([]byte{})))); err != nil {
		return err
	}
	r.depKeys = append(r.depKeys, key)
	return nil
}

func (r *nativeBulkTemplateResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if tpl, ok := r.byID[id]; ok {
		return tpl, nil
	}
	if r.scope == nil {
		return nil, errTemplateV1TemplateNotFound
	}
	key := templateV1RecordKey(id)
	if err := r.recordDepKey(key); err != nil {
		return nil, err
	}
	raw, err := r.readTemplateValue(key)
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil, errTemplateV1TemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	amount, err := nativeTemplateRecordParseCharge(len(raw))
	if err != nil {
		return nil, err
	}
	if err := r.admit(amount); err != nil {
		return nil, err
	}
	record, err := parseTemplateV1RecordWithID(id, raw)
	if err != nil {
		return nil, err
	}
	if r.byID == nil {
		r.byID = make(map[uint64]*templateV1Template, 4)
		r.byHash = make(map[[32]byte]*templateV1Template, 4)
	}
	r.byID[id] = record.tpl
	r.byHash[record.tpl.hash] = record.tpl
	return record.tpl, nil
}

func (r *nativeBulkTemplateResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if tpl, ok := r.byHash[hash]; ok {
		return tpl, nil
	}
	if r.scope == nil {
		return nil, errTemplateV1TemplateNotFound
	}
	hashKey := templateV1HashKey(hash)
	if err := r.recordDepKey(hashKey); err != nil {
		return nil, err
	}
	raw, err := r.readTemplateValue(hashKey)
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil, errTemplateV1TemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	id, err := decodeTemplateV1ID(raw)
	if err != nil {
		return nil, err
	}
	tpl, err := r.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	if tpl.hash != hash {
		return nil, errors.New("collections: template-v1 template hash mismatch")
	}
	return tpl, nil
}

func (r *nativeBulkTemplateResolver) nextTemplateV1ID() (uint64, error) {
	return 0, errNativeBulkTemplateNeedsLearn
}

func nativeBulkInsertEligibleMeta(db *backenddb.DB, meta CollectionMeta) bool {
	if nativeTypedMeta(meta) || len(meta.VectorIndexes) != 0 || len(meta.TextIndexes) != 0 {
		return false
	}
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	// Indexed JSON documents are eligible when all secondary indexes are simple
	// flat non-dotted scalar paths extractable via the strict/jsonparser fast
	// path; complex/dotted/multikey JSON schemas stay on the standard
	// validateDocument/prepareValidation staging path.
	if format == DocumentFormatJSON && len(meta.Indexes) != 0 && !isSimpleScalarJSONMeta(meta) {
		return false
	}
	if err := nativeTypedProfile(db, meta); err != nil {
		return false
	}
	if _, err := nativeJSONMeta(meta); err != nil {
		return false
	}
	return true
}

func isSimpleScalarBSONMeta(meta CollectionMeta) bool {
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatBSON || meta.Options.AllowArrayValuesInIndex {
		return false
	}
	for _, idx := range meta.Indexes {
		if idx.MultiKey || len(idx.Components) > 0 {
			return false
		}
	}
	return true
}

func isSimpleScalarJSONMeta(meta CollectionMeta) bool {
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatJSON || meta.Options.AllowArrayValuesInIndex {
		return false
	}
	for _, idx := range meta.Indexes {
		if idx.MultiKey || idx.Sparse || idx.PartialFilter != nil || len(idx.Components) > 0 || idx.ValueType == IndexValueBSONOrderedV2 {
			return false
		}
		if idx.Field == "" || strings.ContainsRune(idx.Field, '.') {
			return false
		}
	}
	return true
}

func isSimpleScalarTemplateV1Meta(meta CollectionMeta) bool {
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 || meta.Options.AllowArrayValuesInIndex {
		return false
	}
	for _, idx := range meta.Indexes {
		if idx.MultiKey || idx.Sparse || idx.PartialFilter != nil || len(idx.Components) > 0 || idx.ValueType == IndexValueBSONOrderedV2 {
			return false
		}
		if idx.Field == "" || strings.ContainsRune(idx.Field, '.') {
			return false
		}
	}
	return true
}

// prepareNativeBulkInsertPreimage prepares an immutable, strictly COW-admitted
// bulk insert plan outside coord.nativeBulkInsertMu. Returns (nil, nil) when
// the collection is ineligible or requires fallback to the standard transaction
// path inside the gate.
func prepareNativeBulkInsertPreimage(m *NativeJSONManager, name string, ids, documents [][]byte, wantStats, trustedBSON bool) (*nativeBulkInsertPreimage, error) {
	return prepareNativeBulkInsertPreimageOwned(m, name, ids, documents, wantStats, trustedBSON, false, 0)
}

func prepareNativeBulkInsertPreimageOwned(m *NativeJSONManager, name string, ids, documents [][]byte, wantStats, trustedBSON, ownedValues bool, ownedBackingBytes uint64) (pre *nativeBulkInsertPreimage, resultErr error) {
	if m == nil || m.db == nil || len(ids) <= 1 || len(ids) != len(documents) {
		return nil, nil
	}
	read, err := m.captureCatalog(name)
	if err != nil {
		// Fall back to the standard path inside the gate so closed/missing/capacity
		// errors preserve exact transaction semantics.
		return nil, nil
	}
	if read.collection == nil || read.collection.schema == nil || read.collection.schema.meta == nil {
		_ = read.Close()
		return nil, nil
	}
	schema := read.collection.schema
	meta := *schema.meta
	incarnation := read.collection.incarnation
	schemaWeak := weak.Make(schema)
	allocator := read.capture.NativeAllocator()
	schema.retain()
	defer func() {
		schema.release().Complete()
	}()
	readOpen := true
	closeRead := func() error {
		if !readOpen {
			return nil
		}
		readOpen = false
		return read.Close()
	}
	defer func() {
		if readOpen {
			_ = closeRead()
		}
	}()
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	isBSON := format == DocumentFormatBSON
	isTemplateV1 := format == DocumentFormatTemplateV1
	if !isTemplateV1 {
		if closeErr := closeRead(); closeErr != nil {
			return nil, closeErr
		}
	}
	if allocator == nil || !nativeBulkInsertEligibleMeta(m.db, meta) {
		return nil, nil
	}
	if coord := collectionSchemaCoordinatorForDBCollection(m.db, name); coord != nil {
		coord.secondaryIndexCount.Store(int32(len(meta.Indexes)))
	}
	m.db.CollectValueLogDictSamples(documents)

	// Validate inputs before admitting buffers.
	var totalIDBytes, totalDocBytes uint64
	for i := range ids {
		if len(ids[i]) == 0 {
			return nil, errors.New("collections: document id cannot be empty")
		}
		if documents[i] == nil {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		if uint64(len(ids[i])) > ^uint64(0)-totalIDBytes {
			return nil, memtable.ErrCOWCapacity
		}
		totalIDBytes += uint64(len(ids[i]))
		if isTemplateV1 {
			if uint64(len(documents[i])) > ^uint64(0)-totalDocBytes {
				return nil, memtable.ErrCOWCapacity
			}
			totalDocBytes += uint64(len(documents[i]))
		}
	}

	lease, err := allocator.AdmitNativeBytes(0)
	if err != nil {
		return nil, err
	}
	p := &nativeBulkInsertPreimage{
		name:        name,
		incarnation: incarnation,
		schema:      schemaWeak,
		lease:       lease,
	}
	defer func() {
		if pre == nil {
			p.Close()
		}
	}()

	// Batch-admit initial arenas, planner headers, sort buffers, and WAL member descriptors.
	n := len(ids)
	fixedHeaderCharge, err := nativeJSONIndexedPlanCharge(meta, nil, nil)
	if err != nil {
		return nil, err
	}
	primaryOnlyFast := len(meta.Indexes) == 0 && !wantStats
	tempPerRow := uint64(unsafe.Sizeof(insertBatchItem{})) +
		uint64(unsafe.Sizeof(int(0)))
	if !primaryOnlyFast {
		tempPerRow += uint64(unsafe.Sizeof(preparedBatchUpdate{}))
	}
	if m.db.CommandWALEnabled() {
		tempPerRow += uint64(unsafe.Sizeof(commitlog.CollectionDocument{}))
	}
	retainedPerRow := uint64(unsafe.Sizeof(memtable.COWMutation{})) +
		uint64(unsafe.Sizeof(txnhistory.Effect{})) +
		uint64(unsafe.Sizeof(txnhistory.Dependency{}))
	if uint64(n) > ^uint64(0)/tempPerRow || uint64(n) > ^uint64(0)/retainedPerRow {
		return nil, memtable.ErrCOWCapacity
	}
	tempRowCharge := memtable.COWAllocationCharge(uint64(n) * tempPerRow)
	retainedRowCharge := memtable.COWAllocationCharge(uint64(n) * retainedPerRow)
	if tempRowCharge > ^uint64(0)-retainedRowCharge {
		return nil, memtable.ErrCOWCapacity
	}
	initialCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeBulkInsertPreimage{}))) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeJSONLogicalInsert{}))) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(txnhistory.Dependency{}))+uint64(len(name))) +
		fixedHeaderCharge +
		tempRowCharge + retainedRowCharge +
		memtable.COWAllocationCharge(totalIDBytes) +
		memtable.COWAllocationCharge(totalDocBytes)
	if err = p.admit(initialCharge); err != nil {
		return nil, err
	}
	tempCharge := tempRowCharge
	var (
		asyncPrimaryDone     chan struct{}
		asyncPrebuiltPrimary *memtable.COWPrebuiltBulk
		asyncPrimaryJoined   bool
		asyncPrimaryAdmitted uint64
	)
	releaseOptionalAsyncPrimary := func() bool {
		if asyncPrimaryAdmitted == 0 {
			return false
		}
		if asyncPrimaryDone != nil && !asyncPrimaryJoined {
			<-asyncPrimaryDone
			asyncPrimaryJoined = true
		}
		asyncPrebuiltPrimary = nil
		if asyncPrimaryAdmitted <= p.charge {
			nextCharge := p.charge - asyncPrimaryAdmitted
			if resizeErr := p.lease.Resize(nextCharge); resizeErr == nil {
				p.charge = nextCharge
			}
		}
		asyncPrimaryAdmitted = 0
		return true
	}
	admitMandatory := func(bytes uint64) error {
		err := p.admit(bytes)
		if err != nil && errors.Is(err, memtable.ErrCOWCapacity) && releaseOptionalAsyncPrimary() {
			err = p.admit(bytes)
		}
		return err
	}
	admitTemp := func(bytes uint64) error {
		if err := admitMandatory(bytes); err != nil {
			return err
		}
		tempCharge += bytes
		return nil
	}

	planner, err := nativeJSONInsertPlannerForSchema(schema, meta)
	if err != nil {
		return nil, err
	}
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		return nil, err
	}
	plannerOpts := planner.options
	if trustedBSON && isBSON {
		plannerOpts.trustedBSONDocuments = true
	}
	var tplResolver *nativeBulkTemplateResolver
	var tplParseCharge uint64
	if isTemplateV1 {
		var convCharge uint64
		var chargeErr error
		tplParseCharge, convCharge, chargeErr = nativeTemplateBatchParseAndConversionCharge(documents)
		if chargeErr != nil {
			return nil, chargeErr
		}
		if tplParseCharge > 0 {
			if err = admitTemp(tplParseCharge); err != nil {
				return nil, err
			}
		}
		baseDocCharge := memtable.COWAllocationCharge(totalDocBytes)
		if convCharge > baseDocCharge {
			// Retain conversion-arena capacity on p.lease until pre.Close()
			// because normalized/primary slices borrow those backing arrays.
			if err = p.admit(convCharge - baseDocCharge); err != nil {
				return nil, err
			}
		}
		if err = admitNativeInsertArray(n, uint64(unsafe.Sizeof(int(0)))+uint64(unsafe.Sizeof([]byte{})), admitTemp); err != nil {
			return nil, err
		}
		tplResolver = &nativeBulkTemplateResolver{
			scope: read,
			admit: admitTemp,
		}
		plannerOpts.templateResolver = tplResolver
	}
	normalized, tplRecords, _, preparedResolver, err := prepareInsertDocuments(documents, plannerOpts)
	if err != nil {
		if isTemplateV1 && (errors.Is(err, errNativeBulkTemplateNeedsLearn) || errors.Is(err, errTemplateV1TemplateNotFound)) {
			// Batch introduces an unseen template or references one not yet
			// visible in our pre-gate snapshot; fall back cleanly to the
			// standard transaction path inside coord.nativeBulkInsertMu.
			return nil, nil
		}
		return nil, err
	}
	if isTemplateV1 {
		if len(tplRecords) > 0 {
			return nil, nil
		}
		if preparedResolver != nil {
			plannerOpts.templateResolver = preparedResolver
		}
		var storedDocBytes uint64
		for i := range normalized {
			if uint64(len(normalized[i])) > ^uint64(0)-storedDocBytes {
				return nil, memtable.ErrCOWCapacity
			}
			storedDocBytes += uint64(len(normalized[i]))
		}
		if storedDocBytes > totalDocBytes {
			if err = p.admit(memtable.COWAllocationCharge(storedDocBytes - totalDocBytes)); err != nil {
				return nil, err
			}
		}
		if tplParseCharge > 0 && tplParseCharge <= tempCharge && tplParseCharge <= p.charge {
			nextCharge := p.charge - tplParseCharge
			if resizeErr := p.lease.Resize(nextCharge); resizeErr == nil {
				p.charge = nextCharge
				tempCharge -= tplParseCharge
			}
		}
	}

	// Copy all IDs into one contiguous batch arena (1 allocation instead of N).
	// Documents are borrowed read-only during this synchronous one-shot insert
	// and copied once into the WAL payload and once into COWWriter.Prepare.
	idArena := make([]byte, totalIDBytes)
	items := make([]insertBatchItem, n)
	idOff := 0
	for i := range ids {
		idLen := len(ids[i])
		idCopy := idArena[idOff : idOff+idLen : idOff+idLen]
		copy(idCopy, ids[i])
		idOff += idLen

		docSrc := normalized[i]
		if docSrc == nil {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		items[i] = insertBatchItem{id: idCopy, document: docSrc}
	}

	order := sortedItemOrderByKey(items, func(item *insertBatchItem) []byte { return item.id })
	if err = rejectDuplicateDocumentIDs(items, order); err != nil {
		return nil, err
	}

	walEnabled := m.db.CommandWALEnabled()
	var (
		docs             []commitlog.CollectionDocument
		asyncWALDone     chan struct{}
		asyncWALPayload  []byte
		asyncWALPooled   *[]byte
		asyncWALCRC      uint32
		asyncWALHasCRC   bool
		asyncWALErr      error
		asyncWALAdmitted uint64
		asyncWALJoined   bool
	)
	if walEnabled {
		docs = make([]commitlog.CollectionDocument, n)
		payloadSize := uint64(10 + len(name))
		payloadOverflow := false
		for i := 0; i < n; i++ {
			origIdx := orderedItemIndex(order, i)
			item := items[origIdx]
			docs[i] = commitlog.CollectionDocument{ID: item.id, Document: item.document}
			extra := uint64(8) + uint64(len(item.id)) + uint64(len(item.document))
			if extra > ^uint64(0)-payloadSize {
				payloadOverflow = true
			} else {
				payloadSize += extra
			}
		}
		// Overlap compressed Command WAL encoding + CRC with the
		// data-independent COW/index preimage construction on multi-core CPUs
		// for both durable and relaxed modes (BSON-columnar MinLZ SIMD shrinks
		// WAL writes ~19x while encoding asynchronously in <0.6 ms/batch).
		if !payloadOverflow && n >= 256 && runtime.GOMAXPROCS(0) > 1 && (m.db.DurabilityMode() == backenddb.DurabilityDurable || m.db.DurabilityMode() == backenddb.DurabilityWALOnRelaxed) {
			payloadCharge := memtable.COWAllocationCharge(payloadSize)
			workspaceBytes := commitlog.CollectionInsertBatchByIDCompressionWorkspaceBytes(len(docs), payloadSize)
			if workspaceBytes > 0 {
				wsCharge := memtable.COWAllocationCharge(workspaceBytes)
				if wsCharge <= ^uint64(0)-payloadCharge {
					peakCharge := payloadCharge + wsCharge
					if admitErr := p.admit(peakCharge); admitErr == nil {
						asyncWALAdmitted = peakCharge
						asyncWALDone = make(chan struct{})
						bufPtr := nativeBulkWALPayloadPool.Get().(*[]byte)
						go func(name string, docs []commitlog.CollectionDocument, bufPtr *[]byte) {
							defer close(asyncWALDone)
							buf := (*bufPtr)[:0]
							enc, encErr := commitlog.EncodeCollectionInsertBatchByIDPayloadCompressedTo(buf, name, docs)
							if encErr != nil {
								*bufPtr = buf[:0]
								nativeBulkWALPayloadPool.Put(bufPtr)
								asyncWALErr = encErr
								return
							}
							if cap(enc) <= nativeBulkWALPayloadPoolMaxCap {
								*bufPtr = enc
								asyncWALPooled = bufPtr
							} else {
								*bufPtr = buf[:0]
								nativeBulkWALPayloadPool.Put(bufPtr)
							}
							asyncWALPayload = enc
							if len(enc) >= 4096 {
								asyncWALCRC = commitlog.ChecksumCommandPayload(enc)
								asyncWALHasCRC = true
							}
						}(name, docs, bufPtr)
					}
				}
			}
		}
	}
	defer func() {
		if asyncWALDone != nil && !asyncWALJoined {
			<-asyncWALDone
			if asyncWALPooled != nil {
				*asyncWALPooled = (*asyncWALPooled)[:0]
				nativeBulkWALPayloadPool.Put(asyncWALPooled)
				asyncWALPooled = nil
			}
		}
	}()

	var (
		direct        *directBufferedInsertPlan
		primary       []memtable.COWMutation
		additional    []nativeJSONDomainChange
		effects       []txnhistory.Effect
		dependencies  []txnhistory.Dependency
		uniqueChecks  []nativeBulkUniqueCheck
		primaryPolicy backenddb.OrderedRootStoragePolicy
		changed       []preparedBatchUpdate
	)
	primaryNS := txnhistory.Namespace{
		Kind:           txnhistory.CollectionNamespace,
		Collection:     incarnation,
		Domain:         1,
		Interpretation: 1,
	}

	if primaryOnlyFast {
		if isTemplateV1 {
			tplResolver.scope = nil
			if closeErr := closeRead(); closeErr != nil {
				return nil, closeErr
			}
		}
		tplDepCount := 0
		if tplResolver != nil {
			tplDepCount = len(tplResolver.depKeys)
		}
		if tplDepCount > 0 {
			if err = admitNativeInsertArray(tplDepCount, uint64(unsafe.Sizeof(txnhistory.Dependency{})), p.admit); err != nil {
				return nil, err
			}
		}
		primary = make([]memtable.COWMutation, n)
		effects = make([]txnhistory.Effect, n)
		dependencies = make([]txnhistory.Dependency, 1+n+tplDepCount)
		dependencies[0] = txnhistory.Dependency{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace},
			Kind:      txnhistory.PointEffect,
			Key:       []byte(name),
		}
		for i := 0; i < n; i++ {
			origIdx := orderedItemIndex(order, i)
			item := items[origIdx]
			primary[i] = memtable.COWMutation{
				Key:   item.id,
				Value: item.document,
				Flags: node.FlagInline,
			}
			effects[i] = txnhistory.Effect{
				Namespace: primaryNS,
				Kind:      txnhistory.PointEffect,
				Key:       item.id,
			}
			dependencies[1+i] = txnhistory.Dependency{
				Namespace: primaryNS,
				Kind:      txnhistory.PointEffect,
				Key:       item.id,
			}
		}
		if tplDepCount > 0 {
			tplNS := txnhistory.Namespace{
				Kind:           txnhistory.CollectionNamespace,
				Collection:     incarnation,
				Domain:         2,
				Interpretation: 1,
			}
			for i, key := range tplResolver.depKeys {
				dependencies[1+n+i] = txnhistory.Dependency{
					Namespace: tplNS,
					Kind:      txnhistory.PointEffect,
					Key:       key,
				}
			}
		}
		primaryPolicy = planner.options.dataStoragePolicy
	} else {
		changed = make([]preparedBatchUpdate, n)
		if !isTemplateV1 && n >= 256 && (ownedValues || runtime.GOMAXPROCS(0) > 1) {
			primary = make([]memtable.COWMutation, n)
			for i := 0; i < n; i++ {
				origIdx := orderedItemIndex(order, i)
				item := items[origIdx]
				c := &changed[i]
				c.itemIndex = i
				c.documentID = item.id
				c.document = item.document
				pm := &primary[i]
				pm.Key = item.id
				pm.Value = item.document
				pm.Flags = node.FlagInline
			}
			if payloadCharge, sliceCharge, ok := memtable.MeasureCOWPrebuiltBulk(primary); ok {
				extraCharge := payloadCharge + sliceCharge
				if extraCharge >= payloadCharge && p.admit(extraCharge) == nil {
					asyncPrimaryAdmitted = extraCharge
					if ownedValues {
						// Zero-copy rawInline bulk run takes ~30us inline when
						// ownedBackingBytes fits within payloadCharge; oversized
						// backing buffers fall back to right-sized valArena copy.
						asyncPrebuiltPrimary = memtable.BuildCOWPrebuiltBulkOwnedValues(primary, payloadCharge, ownedBackingBytes)
						asyncPrimaryJoined = true
					} else {
						asyncPrimaryDone = make(chan struct{})
						go func(entries []memtable.COWMutation, charge uint64) {
							defer close(asyncPrimaryDone)
							asyncPrebuiltPrimary = memtable.BuildCOWPrebuiltBulk(entries, charge)
						}(primary, payloadCharge)
					}
				}
			}
		} else {
			for i := 0; i < n; i++ {
				origIdx := orderedItemIndex(order, i)
				item := items[origIdx]
				c := &changed[i]
				c.itemIndex = i
				c.documentID = item.id
				c.document = item.document
			}
		}
		defer func() {
			if asyncPrimaryDone != nil && !asyncPrimaryJoined {
				<-asyncPrimaryDone
				asyncPrimaryJoined = true
			}
		}()

		// Extract secondary index states with strict pre-admission and zero per-row
		// COWBudget.mu churn.
		if len(runtimes) > 0 {
			simpleBSON := isSimpleScalarBSONMeta(meta)
			simpleJSON := isSimpleScalarJSONMeta(meta)
			simpleTemplateV1 := isSimpleScalarTemplateV1Meta(meta)
			stateCount := n * len(runtimes)
			var scratchCap int
			var initialBufCap int
			var parserScratchCharge uint64
			if simpleBSON {
				maxDocLen := 0
				for i := 0; i < n; i++ {
					if l := len(changed[i].document); l > maxDocLen {
						maxDocLen = l
					}
				}
				perIdx := max(maxDocLen+16, bsonIndexKeyNumericV2MaxDigits)
				scratchCap = max(64, len(runtimes)*perIdx)
				initialBufCap = min(n*len(runtimes)*24, 256<<10)
				if initialBufCap < 4096 {
					initialBufCap = 4096
				}
				// Admit one-document parser/extraction work scratch (matching
				// prepareValidation) so dotted-path or malformed/array BSON
				// traversal cannot allocate beyond COW capacity.
				maxDepth := uint64(1)
				for _, rt := range runtimes {
					if uint64(len(rt.path)) > maxDepth {
						maxDepth = uint64(len(rt.path))
					}
				}
				sourceUpper := uint64(max(maxDocLen, scratchCap))
				if sourceUpper > ^uint64(0)/128 {
					return nil, memtable.ErrCOWCapacity
				}
				decoderAllowance := memtable.COWAllocationCharge(sourceUpper * 128)
				refUnit := 4 * uint64(unsafe.Sizeof(bson.RawValue{}))
				if uint64(maxDocLen) > ^uint64(0)/maxDepth || uint64(maxDocLen)*maxDepth > ^uint64(0)/refUnit {
					return nil, memtable.ErrCOWCapacity
				}
				refAllowance := memtable.COWAllocationCharge(uint64(maxDocLen) * maxDepth * refUnit)
				if refAllowance > ^uint64(0)-decoderAllowance {
					return nil, memtable.ErrCOWCapacity
				}
				parserScratchCharge = decoderAllowance + refAllowance
			} else if simpleJSON || simpleTemplateV1 {
				maxDocLen := 0
				for i := 0; i < n; i++ {
					doc := changed[i].document
					if len(doc) > maxDocLen {
						maxDocLen = len(doc)
					}
				}
				initialBufCap = min(n*len(runtimes)*24, 256<<10)
				if initialBufCap < 4096 {
					initialBufCap = 4096
				}
				scratchCap = max(64, maxDocLen)
				if simpleJSON && len(runtimes) > 8 {
					parserScratchCharge = memtable.COWAllocationCharge(uint64(len(runtimes)) * uint64(unsafe.Sizeof(jsonParserIndexValue{})))
				} else if simpleTemplateV1 {
					parserScratchCharge = memtable.COWAllocationCharge(uint64(unsafe.Sizeof(templateV1RootIndexPlan{})) + uint64(len(runtimes))*uint64(unsafe.Sizeof(templateV1RootRuntimeSig{})))
				}
			} else {
				for i := 0; i < n; i++ {
					doc := changed[i].document
					capDoc, capErr := nativeJSONDocumentEncodedCapacity(doc, meta)
					if capErr != nil || capDoc > int(^uint(0)>>1)-initialBufCap {
						return nil, memtable.ErrCOWCapacity
					}
					initialBufCap += capDoc
					source, scalar := nativeJSONIndexedDocumentSource(doc, meta)
					if source > scratchCap {
						scratchCap = source
					}
					docCharge, chargeErr := nativeJSONIndexedCharge(meta, [][]byte{nil}, [][]byte{doc}, false, true)
					if chargeErr != nil {
						return nil, chargeErr
					}
					if docCharge > parserScratchCharge {
						parserScratchCharge = docCharge
					}
					for _, index := range meta.Indexes {
						if !scalar && (index.MultiKey || meta.Options.AllowArrayValuesInIndex) {
							if err = admitNativeInsertArray(len(doc), uint64(unsafe.Sizeof([]byte{})), admitMandatory); err != nil {
								return nil, err
							}
						}
					}
				}
			}
			if err = admitMandatory(parserScratchCharge); err != nil {
				if simpleBSON && errors.Is(err, memtable.ErrCOWCapacity) {
					// Conservative O(1) upper bound exceeded available capacity; fall
					// back to the standard per-document prepareValidation path so
					// large scalar-field documents with small indexed values still
					// succeed while oversized non-scalar arrays are rejected before
					// allocation.
					return nil, nil
				}
				return nil, err
			}
			tempCharge += parserScratchCharge
			for _, alloc := range []struct {
				count int
				size  uint64
			}{
				{initialBufCap, 1},
				{scratchCap, 1},
				{stateCount, uint64(unsafe.Sizeof([][]byte{}))},
				{stateCount, uint64(unsafe.Sizeof([]byte{}))},
			} {
				if err = admitNativeInsertArray(alloc.count, alloc.size, admitTemp); err != nil {
					return nil, err
				}
			}
			encoder := indexEncodeArena{
				buf:       make([]byte, 0, initialBufCap),
				scratch:   make([]byte, 0, scratchCap),
				states:    make([][][]byte, 0, stateCount),
				valueRefs: make([][]byte, 0, stateCount),
			}
			if simpleBSON || simpleJSON || simpleTemplateV1 {
				encoder.admitBuf = func(minNeed int) error {
					if minNeed <= cap(encoder.buf)-len(encoder.buf) {
						return nil
					}
					chunkCap := max(minNeed*16, 256<<10)
					if minNeed > int(^uint(0)>>1)/16 {
						chunkCap = minNeed
					}
					if err := admitTemp(memtable.COWAllocationCharge(uint64(chunkCap))); err != nil {
						return err
					}
					encoder.buf = make([]byte, 0, chunkCap)
					return nil
				}
			}
			var dummyStats CollectionUpdateStats
			if simpleJSON {
				for i := 0; i < n; i++ {
					doc := changed[i].document
					state, handled, err := orderedJSONRootIndexStateForDocumentFastPath(doc, runtimes, plannerOpts, &encoder)
					if err != nil {
						return nil, err
					}
					if !handled {
						return nil, nil
					}
					changed[i].newState = state
					markBatchUpdateIndexEffects(&changed[i], runtimes, &dummyStats)
				}
			} else {
				for i := 0; i < n; i++ {
					doc := changed[i].document
					state, err := orderedIndexStateForDocumentWithArena(doc, runtimes, plannerOpts, &encoder)
					if err != nil {
						if isTemplateV1 && errors.Is(err, errTemplateV1TemplateNotFound) {
							return nil, nil
						}
						return nil, err
					}
					changed[i].newState = state
					markBatchUpdateIndexEffects(&changed[i], runtimes, &dummyStats)
				}
			}
		}

		if isTemplateV1 {
			tplResolver.scope = nil
			if closeErr := closeRead(); closeErr != nil {
				return nil, closeErr
			}
		}

		planCharge, stateEntries, roots, err := nativeJSONFinalPlanChargeWithUniqueMapPolicy(name, plannerOpts, runtimes, changed, false)
		if err != nil {
			return nil, err
		}
		if err = admitMandatory(planCharge); err != nil {
			return nil, err
		}
		direct, err = buildNativeCRUDFinalPlanWithRootNames(name, planner.primaryRoot, planner.indexStateRoot, plannerOpts, runtimes, changed, stateEntries, roots)
		if err != nil {
			return nil, err
		}

		// Validate intra-batch unique conflicts directly over the already-sorted
		// secondary runs (zero map allocations) and compute the off-gate unique
		// range dependency backing, caching per-row prefix/end lengths so the
		// dependency-building loop avoids a second indexKeyValuePrefixAndDocumentID pass.
		var (
			uniqueDepCount int
			uniqueEndBytes uint64
			uniqueRuns     int
			totalUniqueCap int
		)
		for _, run := range direct.secondaryRootPlans {
			rt := runtimes[run.runtimeIdx]
			if rt.def.unique && len(run.entries) > 0 {
				uniqueRuns++
				if len(run.entries) > int(^uint(0)>>1)-totalUniqueCap {
					return nil, memtable.ErrCOWCapacity
				}
				totalUniqueCap += len(run.entries)
			}
		}
		var uniquePrefixLens, uniqueEndLens []uint16
		if totalUniqueCap > 0 {
			if err = admitNativeInsertArray(totalUniqueCap, 2*uint64(unsafe.Sizeof(uint16(0))), admitTemp); err != nil {
				return nil, err
			}
			uniquePrefixLens = make([]uint16, 0, totalUniqueCap)
			uniqueEndLens = make([]uint16, 0, totalUniqueCap)
			for _, run := range direct.secondaryRootPlans {
				rt := runtimes[run.runtimeIdx]
				if !rt.def.unique || len(run.entries) == 0 {
					continue
				}
				var prevPrefix, prevRowKey []byte
				for i, row := range run.entries {
					var pLen int
					var keyErr error
					if rt.def.valueType == IndexValueBSONOrderedV2 {
						pLen, keyErr = bsonIndexKeyValuePrefixLengthV2(row.key)
					} else {
						pLen, keyErr = indexComponentLength(rt.def.valueType, row.key)
					}
					if keyErr != nil {
						return nil, keyErr
					}
					if len(row.key) == pLen {
						return nil, errors.New("collections: malformed secondary index key: missing document id")
					}
					if pLen > 65535 {
						return nil, errors.New("collections: index key too large")
					}
					prefix := row.key[:pLen:pLen]
					if i > 0 && bytes.Equal(prefix, prevPrefix) && !bytes.Equal(row.key[pLen:], prevRowKey[len(prevPrefix):]) {
						prevDocID, err := indexKeyDocumentID(rt.def.valueType, prevRowKey)
						if err != nil {
							return nil, err
						}
						docID, err := indexKeyDocumentID(rt.def.valueType, row.key)
						if err != nil {
							return nil, err
						}
						if !bytes.Equal(docID, prevDocID) {
							return nil, fmt.Errorf("%w %q: document ids %q and %q", ErrUniqueIndexConflict, rt.def.name, prevDocID, docID)
						}
					}
					prevPrefix, prevRowKey = prefix, row.key
					if uniqueDepCount == int(^uint(0)>>1) {
						return nil, memtable.ErrCOWCapacity
					}
					uniqueDepCount++
					endLen := uniquePrefixEndLen(prefix)
					if uint64(endLen) > ^uint64(0)-uniqueEndBytes {
						return nil, memtable.ErrCOWCapacity
					}
					uniqueEndBytes += uint64(endLen)
					uniquePrefixLens = append(uniquePrefixLens, uint16(pLen))
					uniqueEndLens = append(uniqueEndLens, uint16(endLen))
				}
			}
		}

		if asyncPrimaryDone != nil && !asyncPrimaryJoined {
			<-asyncPrimaryDone
			asyncPrimaryJoined = true
		}
		if len(primary) != len(direct.primaryEntries) {
			releaseOptionalAsyncPrimary()
			primary = make([]memtable.COWMutation, len(direct.primaryEntries))
		}
		additional, effects, err = extractNativeInsertEffects(name, incarnation, direct, primary, admitMandatory, meta)
		if err != nil {
			return nil, err
		}

		tplDepCount := 0
		if tplResolver != nil {
			tplDepCount = len(tplResolver.depKeys)
		}
		if uniqueDepCount+tplDepCount > 0 {
			if err = admitNativeInsertArray(uniqueDepCount+tplDepCount, uint64(unsafe.Sizeof(txnhistory.Dependency{})), admitMandatory); err != nil {
				return nil, err
			}
		}
		if uniqueDepCount > 0 {
			if err = admitNativeInsertArray(uniqueRuns, uint64(unsafe.Sizeof(nativeBulkUniqueCheck{})), admitMandatory); err != nil {
				return nil, err
			}
			if uniqueEndBytes > 0 {
				if err = admitMandatory(memtable.COWAllocationCharge(uniqueEndBytes)); err != nil {
					return nil, err
				}
			}
		}

		dependencies = make([]txnhistory.Dependency, 1+len(primary)+uniqueDepCount+tplDepCount)
		dependencies[0] = txnhistory.Dependency{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace},
			Kind:      txnhistory.PointEffect,
			Key:       []byte(name),
		}
		for i := range primary {
			dep := &dependencies[1+i]
			dep.Namespace = primaryNS
			dep.Kind = txnhistory.PointEffect
			dep.Key = primary[i].Key
		}
		depOff := 1 + len(primary)
		if uniqueDepCount > 0 {
			uniqueChecks = make([]nativeBulkUniqueCheck, 0, uniqueRuns)
			uniqueEndArena := make([]byte, 0, uniqueEndBytes)
			uIdx := 0
			for _, run := range direct.secondaryRootPlans {
				rt := runtimes[run.runtimeIdx]
				if !rt.def.unique || len(run.entries) == 0 {
					continue
				}
				ns := txnhistory.Namespace{
					Kind:           txnhistory.CollectionNamespace,
					Collection:     incarnation,
					Domain:         nativeJSONSecondaryDomainNumber(meta, run.runtimeIdx),
					Interpretation: 1,
				}
				startDep := depOff
				for _, row := range run.entries {
					pLen := int(uniquePrefixLens[uIdx])
					endLen := int(uniqueEndLens[uIdx])
					uIdx++
					prefix := row.key[:pLen:pLen]
					var end []byte
					if endLen > 0 {
						eStart := len(uniqueEndArena)
						uniqueEndArena = append(uniqueEndArena, prefix[:endLen]...)
						uniqueEndArena[len(uniqueEndArena)-1]++
						end = uniqueEndArena[eStart:len(uniqueEndArena):len(uniqueEndArena)]
					}
					dependencies[depOff] = txnhistory.Dependency{
						Namespace: ns,
						Kind:      txnhistory.RangeEffect,
						Key:       prefix,
						End:       end,
					}
					depOff++
				}
				uniqueChecks = append(uniqueChecks, nativeBulkUniqueCheck{
					domainName: "index/" + rt.def.name,
					indexName:  rt.def.name,
					valueType:  rt.def.valueType,
					startDep:   startDep,
					depCount:   len(run.entries),
					entries:    run.entries,
				})
			}
			uniquePrefixLens = nil
			uniqueEndLens = nil
		}
		if tplDepCount > 0 {
			tplNS := txnhistory.Namespace{
				Kind:           txnhistory.CollectionNamespace,
				Collection:     incarnation,
				Domain:         2,
				Interpretation: 1,
			}
			for _, key := range tplResolver.depKeys {
				dependencies[depOff] = txnhistory.Dependency{
					Namespace: tplNS,
					Kind:      txnhistory.PointEffect,
					Key:       key,
				}
				depOff++
			}
		}
		primaryPolicy = nativeInsertRootPolicy(direct, direct.primaryRootName)
	}

	// Admit and encode the canonical Command WAL payload only when the Command
	// WAL is active. In WAL-off profiles (e.g. no_wal_fast), NewCommandWALIntent
	// discards the payload immediately, so encoding it here would only burn CPU
	// and COW admission headroom. When enabled, precompute the payload CRC
	// off-lock here so serialized WAL append skips hashing under lock.
	var payload []byte
	var payloadPooled *[]byte
	var payloadCRC uint32
	var hasPayloadCRC bool
	// Pre-encode primary and secondary COW bulk runs off-gate so serialized
	// COWWriter.prepare adopts them in O(1) without allocating arenas or
	// copying payloads under lock. When asyncWALDone is running concurrently,
	// running BuildCOWPrebuiltBulk first keeps both CPU streams overlapped.
	joinAsyncWAL := func() error {
		if asyncWALDone == nil || asyncWALJoined {
			return nil
		}
		<-asyncWALDone
		asyncWALJoined = true
		if asyncWALErr != nil {
			return asyncWALErr
		}
		payload = asyncWALPayload
		payloadPooled = asyncWALPooled
		asyncWALPooled = nil
		p.payloadPooled = payloadPooled
		payloadCRC = asyncWALCRC
		hasPayloadCRC = asyncWALHasCRC
		if actualCharge := memtable.COWAllocationCharge(uint64(len(payload))); actualCharge < asyncWALAdmitted {
			delta := asyncWALAdmitted - actualCharge
			if delta <= p.charge {
				nextCharge := p.charge - delta
				if resizeErr := p.lease.Resize(nextCharge); resizeErr == nil {
					p.charge = nextCharge
				}
			}
		}
		return nil
	}
	if asyncWALDone == nil && walEnabled {
		payloadSize := uint64(10 + len(name))
		for _, doc := range docs {
			extra := uint64(8) + uint64(len(doc.ID)) + uint64(len(doc.Document))
			if extra > ^uint64(0)-payloadSize {
				return nil, memtable.ErrCOWCapacity
			}
			payloadSize += extra
		}
		payloadCharge := memtable.COWAllocationCharge(payloadSize)
		var workspaceBytes uint64
		// Compressed Command WAL (BSON-columnar MinLZ SIMD v7 / Zstd v4-v6)
		// shrinks WAL bandwidth ~19x in durable mode and also avoids writing
		// hundreds of MiB of raw relaxed WAL on large batches (>=256 docs).
		if m.db.DurabilityMode() == backenddb.DurabilityDurable || (m.db.DurabilityMode() == backenddb.DurabilityWALOnRelaxed && n >= 256) {
			workspaceBytes = commitlog.CollectionInsertBatchByIDCompressionWorkspaceBytes(len(docs), payloadSize)
		}
		useCompressed := false
		admittedCharge := payloadCharge
		if workspaceBytes > 0 {
			wsCharge := memtable.COWAllocationCharge(workspaceBytes)
			if wsCharge <= ^uint64(0)-payloadCharge {
				peakCharge := payloadCharge + wsCharge
				if admitErr := p.admit(peakCharge); admitErr == nil {
					useCompressed = true
					admittedCharge = peakCharge
				} else if !errors.Is(admitErr, memtable.ErrCOWCapacity) {
					return nil, admitErr
				}
			}
		}
		if !useCompressed {
			if err = admitMandatory(payloadCharge); err != nil {
				return nil, err
			}
			if payloadSize <= nativeBulkWALPayloadPoolMaxCap {
				bufPtr := nativeBulkWALPayloadPool.Get().(*[]byte)
				buf := *bufPtr
				if cap(buf) < int(payloadSize) {
					buf = make([]byte, 0, int(payloadSize))
				} else {
					buf = buf[:0]
				}
				payload, err = commitlog.EncodeCollectionInsertBatchByIDPayloadTo(buf, name, docs)
				if err != nil {
					*bufPtr = buf[:0]
					nativeBulkWALPayloadPool.Put(bufPtr)
					return nil, err
				}
				*bufPtr = payload
				payloadPooled = bufPtr
				p.payloadPooled = payloadPooled
			} else {
				payload, err = commitlog.EncodeCollectionInsertBatchByIDPayload(name, docs)
			}
		} else {
			bufPtr := nativeBulkWALPayloadPool.Get().(*[]byte)
			buf := (*bufPtr)[:0]
			payload, err = commitlog.EncodeCollectionInsertBatchByIDPayloadCompressedTo(buf, name, docs)
			if err != nil {
				*bufPtr = buf[:0]
				nativeBulkWALPayloadPool.Put(bufPtr)
				return nil, err
			}
			if cap(payload) <= nativeBulkWALPayloadPoolMaxCap {
				*bufPtr = payload
				payloadPooled = bufPtr
				p.payloadPooled = payloadPooled
			} else {
				*bufPtr = buf[:0]
				nativeBulkWALPayloadPool.Put(bufPtr)
			}
		}
		if err != nil {
			return nil, err
		}
		if actualCharge := memtable.COWAllocationCharge(uint64(len(payload))); actualCharge < admittedCharge {
			delta := admittedCharge - actualCharge
			if delta <= p.charge {
				nextCharge := p.charge - delta
				if resizeErr := p.lease.Resize(nextCharge); resizeErr == nil {
					p.charge = nextCharge
				}
			}
		}
		if len(payload) >= 4096 {
			payloadCRC = commitlog.ChecksumCommandPayload(payload)
			hasPayloadCRC = true
		}
	}

	// Release dead temporary scratch (items, order, changed, docs, parser
	// scratch, encoder arena) before returning so concurrent bulk preimages
	// retain only live admitted bytes while waiting on coord.nativeBulkInsertMu.
	items = nil
	order = nil
	changed = nil
	docs = nil
	if tempCharge > 0 && tempCharge <= p.charge {
		nextCharge := p.charge - tempCharge
		if resizeErr := p.lease.Resize(nextCharge); resizeErr == nil {
			p.charge = nextCharge
		}
	}

	prebuiltPrimary := asyncPrebuiltPrimary
	if prebuiltPrimary == nil {
		if payloadCharge, sliceCharge, ok := memtable.MeasureCOWPrebuiltBulk(primary); ok {
			extraCharge := payloadCharge + sliceCharge
			if extraCharge >= payloadCharge {
				admitErr := p.admit(extraCharge)
				if admitErr != nil && asyncWALDone != nil && !asyncWALJoined {
					if err = joinAsyncWAL(); err != nil {
						return nil, err
					}
					admitErr = p.admit(extraCharge)
				}
				if admitErr == nil {
					prebuiltPrimary = memtable.BuildCOWPrebuiltBulk(primary, payloadCharge)
				}
			}
		}
	}
	if len(additional) > 0 {
		var payloadChargesInline [32]uint64
		payloadCharges := payloadChargesInline[:0]
		if len(additional) > len(payloadChargesInline) {
			payloadCharges = make([]uint64, len(additional))
		} else {
			payloadCharges = payloadChargesInline[:len(additional)]
		}
		var totalExtraCharge uint64
		allMeasured := true
		for i := range additional {
			if len(additional[i].entries) == 0 {
				continue
			}
			if payloadCharge, sliceCharge, ok := memtable.MeasureCOWPrebuiltBulk(additional[i].entries); ok {
				extraCharge := payloadCharge + sliceCharge
				if extraCharge >= payloadCharge && extraCharge <= ^uint64(0)-totalExtraCharge {
					payloadCharges[i] = payloadCharge
					totalExtraCharge += extraCharge
					continue
				}
			}
			allMeasured = false
		}
		batchAdmitted := false
		if allMeasured && totalExtraCharge > 0 {
			admitErr := p.admit(totalExtraCharge)
			if admitErr != nil && asyncWALDone != nil && !asyncWALJoined {
				if err = joinAsyncWAL(); err != nil {
					return nil, err
				}
				admitErr = p.admit(totalExtraCharge)
			}
			batchAdmitted = admitErr == nil
		}
		if batchAdmitted {
			for i := range additional {
				if len(additional[i].entries) == 0 || payloadCharges[i] == 0 {
					continue
				}
				additional[i].prebuilt = memtable.BuildCOWPrebuiltBulk(additional[i].entries, payloadCharges[i])
			}
		} else {
			for i := range additional {
				if len(additional[i].entries) == 0 {
					continue
				}
				if payloadCharge, sliceCharge, ok := memtable.MeasureCOWPrebuiltBulk(additional[i].entries); ok {
					extraCharge := payloadCharge + sliceCharge
					if extraCharge >= payloadCharge {
						admitErr := p.admit(extraCharge)
						if admitErr != nil && asyncWALDone != nil && !asyncWALJoined {
							if err = joinAsyncWAL(); err != nil {
								return nil, err
							}
							admitErr = p.admit(extraCharge)
						}
						if admitErr == nil {
							additional[i].prebuilt = memtable.BuildCOWPrebuiltBulk(additional[i].entries, payloadCharge)
						}
					}
				}
			}
		}
	}
	var prebuiltEffects *txnhistory.PrebuiltEffects
	// When extractNativeInsertEffects pre-collapses (>MaxJournalCapacity), it
	// emits at most 1 CapacityBarrierEffect per domain (<= 1+len(additional)).
	// Otherwise len(effects) > 1+len(additional) and contains no barriers.
	hasBarrier := len(effects) <= 1+len(additional) && hasCapacityBarrierEffects(effects)
	if len(effects) >= 64 && len(effects) <= txnhistory.MaxJournalCapacity && !hasBarrier && (m.db.DurabilityMode() == backenddb.DurabilityDurable || len(effects) >= 8192) {
		if pbSizes, ok := txnhistory.MeasurePrebuiltEffects(effects); ok {
			var pbCharge uint64
			chargeOK := true
			for _, sz := range pbSizes {
				if sz == 0 {
					continue
				}
				c := memtable.COWAllocationCharge(sz)
				if c > ^uint64(0)-pbCharge {
					chargeOK = false
					break
				}
				pbCharge += c
			}
			if !chargeOK {
				pbCharge = 0
			}
			admitErr := memtable.ErrCOWCapacity
			if chargeOK {
				admitErr = p.admit(pbCharge)
			}
			if admitErr != nil && asyncWALDone != nil && !asyncWALJoined {
				if err = joinAsyncWAL(); err != nil {
					return nil, err
				}
				admitErr = p.admit(pbCharge)
			}
			if admitErr == nil {
				if pb, pbErr := txnhistory.BuildPrebuiltEffects(effects); pbErr == nil {
					prebuiltEffects = pb
				}
			}
		}
	}
	if err = joinAsyncWAL(); err != nil {
		return nil, err
	}

	p.primaryPolicy = primaryPolicy
	p.primary = primary
	p.prebuiltPrimary = prebuiltPrimary
	p.consumedOwned = ownedValues && prebuiltPrimary.RawInline()
	p.additional = additional
	p.effects = effects
	p.prebuiltEffects = prebuiltEffects
	p.dependencies = dependencies[:len(dependencies):len(dependencies)]
	p.payload = payload
	p.payloadCRC = payloadCRC
	p.hasPayloadCRC = hasPayloadCRC
	p.uniqueChecks = uniqueChecks
	if wantStats {
		p.direct = direct
	}
	return p, nil
}

// attachNativeBulkInsertPreimage binds a precomputed bulk insert plan to a
// freshly opened transaction under the per-collection bulk commit gate, running
// primary/unique existence checks against the transaction's fresh opening cut.
// Returns attached=false if the collection schema/incarnation changed since
// preimage construction so the caller can fall back to standard staging.
func (t *NativeJSONTxn) attachNativeBulkInsertPreimage(pre *nativeBulkInsertPreimage, stats *CollectionInsertStats) (attached bool, resultErr error) {
	if t == nil || pre == nil {
		return false, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return false, backenddb.ErrClosed
	}
	if t.failure != nil {
		return false, t.failure
	}
	g := &t.bindings[0]
	if g.incarnation != pre.incarnation || g.probe.collection.schema != pre.schema.Value() {
		return false, nil
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()

	n := len(pre.primary)
	// Check primary key existence against the fresh opening cut.
	if g.probe.domain.domain != nil && n > 0 {
		pending := g.probe.domain.domain.pending
		captured := g.probe.domain.domain.captured
		hasBase := g.probe.domain.hasBase
		var pendingMin, pendingMax string
		var hasPendingMin, hasPendingMax bool
		if pending != nil && pending.Len() > 0 {
			pendingMax, hasPendingMax = pending.MaxKey()
			pendingMin, hasPendingMin = pending.MinKey()
		}
		allDisjointPending := pending == nil || pending.Len() == 0 ||
			(hasPendingMax && bytes.Compare(pre.primary[0].Key, nativeBorrowedStringBytes(pendingMax)) > 0) ||
			(hasPendingMin && bytes.Compare(pre.primary[n-1].Key, nativeBorrowedStringBytes(pendingMin)) < 0)
		if !hasBase && captured == nil && allDisjointPending {
			// Fast path: all sorted batch IDs lie strictly outside [pendingMin, pendingMax]
			// and there are no captured or base physical layers.
		} else if !hasBase && captured == nil && pending != nil && pending.Len() > 0 {
			// Gap-jumping sorted SeekGE over pending: disjoint contiguous ranges
			// (common under multi-producer bulk insert) complete in O(log N) seeks
			// instead of N root-to-leaf Get calls.
			lastKey := pre.primary[n-1].Key
			for i := 0; i < n; {
				row, ok := pending.SeekGE(pre.primary[i].Key, nil)
				if !ok {
					break
				}
				rowKey := nativeBorrowedStringBytes(row.Key)
				cmp := bytes.Compare(rowKey, pre.primary[i].Key)
				if cmp == 0 {
					if row.Flags&node.FlagTombstone == 0 {
						return true, ErrDocumentExists
					}
					i++
					continue
				}
				if bytes.Compare(rowKey, lastKey) > 0 {
					break
				}
				// Advance i to the first batch key >= rowKey.
				lo, hi := i+1, n
				for lo < hi {
					mid := lo + (hi-lo)/2
					if bytes.Compare(pre.primary[mid].Key, rowKey) < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				i = lo
			}
		} else {
			// Gap-jumping sorted live seek across pending, captured, and base:
			// disjoint contiguous batches (common under multi-producer bulk
			// insert after background checkpoints) complete in O(log N) seeks
			// instead of N root-to-leaf lookups inside coord.nativeBulkInsertMu.
			var cursor [page.PageSize + 1]byte
			var endBuf [page.PageSize + 1]byte
			lastKey := pre.primary[n-1].Key
			var lastEnd []byte
			if len(lastKey) < len(endBuf) {
				m := copy(endBuf[:], lastKey)
				endBuf[m] = 0
				lastEnd = endBuf[:m+1]
			}
			for i := 0; i < n; {
				entry, found, err := nativeJSONSeekLive(&g.probe.domain, &g.probe, pre.primary[i].Key, lastEnd, cursor[:])
				if err != nil {
					return true, err
				}
				if !found {
					break
				}
				if bytes.Equal(entry.Key, pre.primary[i].Key) {
					return true, ErrDocumentExists
				}
				if lastEnd == nil && bytes.Compare(entry.Key, lastKey) > 0 {
					break
				}
				// Advance i to the first batch key >= entry.Key.
				lo, hi := i+1, n
				for lo < hi {
					mid := lo + (hi-lo)/2
					if bytes.Compare(pre.primary[mid].Key, entry.Key) < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				if lo < n && bytes.Equal(pre.primary[lo].Key, entry.Key) {
					return true, ErrDocumentExists
				}
				i = lo
			}
		}
	}

	// Reuse off-gate prebuilt primary + unique dependencies when the transaction
	// holds only the initial catalog dependency (avoiding COWBudget.mu and slice
	// allocation inside coord.nativeBulkInsertMu). pre.Close runs after tx.Close.
	if len(pre.dependencies) >= 1+n &&
		len(t.dependencies) == 1 &&
		t.dependencies[0].Namespace.Kind == txnhistory.CatalogNamespace &&
		t.dependencies[0].Kind == txnhistory.PointEffect &&
		bytes.Equal(t.dependencies[0].Key, pre.dependencies[0].Key) {
		t.dependencies = pre.dependencies
	} else {
		// Batch-admit all primary + unique dependencies in one Resize instead of N calls.
		extraDeps := pre.dependencies[1:]
		depSize := uint64(unsafe.Sizeof(txnhistory.Dependency{}))
		needCap := len(t.dependencies) + len(extraDeps)
		if needCap > cap(t.dependencies) {
			if uint64(needCap) > ^uint64(0)/depSize {
				return true, memtable.ErrCOWCapacity
			}
			backing := memtable.COWAllocationCharge(uint64(needCap) * depSize)
			if backing > ^uint64(0)-t.charge {
				return true, memtable.ErrCOWCapacity
			}
			if err := t.lease.Resize(t.charge + backing); err != nil {
				return true, err
			}
			t.charge += backing
			next := make([]txnhistory.Dependency, len(t.dependencies), needCap)
			copy(next, t.dependencies)
			t.dependencies = next
		}
		t.dependencies = append(t.dependencies, extraDeps...)
	}

	if len(pre.uniqueChecks) > 0 {
		if err := t.checkNativeBulkUniquePrechecks(g, pre.uniqueChecks, pre.dependencies); err != nil {
			return true, err
		}
	}

	g.plan = &nativeJSONLogicalInsert{
		name:              g.name,
		knownBrandNewKeys: true,
		incarnation:       g.incarnation,
		bootstrap:         t.imported,
		custody:           t.custody,
		primaryPolicy:     pre.primaryPolicy,
		mutations:         pre.primary,
		prebuiltPrimary:   pre.prebuiltPrimary,
		additional:        pre.additional,
	}
	g.docCountDelta = int64(len(pre.primary))
	g.effects = pre.effects
	g.prebuiltEffects = pre.prebuiltEffects
	if err := t.appendNativeMember(g, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, pre.payload); err != nil {
		return true, err
	}
	if pre.hasPayloadCRC && len(t.members) == 1 && !t.rawStaged {
		t.precomputedPayloadCRC = pre.payloadCRC
		t.hasPrecomputedPayloadCRC = true
	}
	if stats != nil && pre.direct != nil {
		if err := t.collectNativeInsertStats(g, pre.direct, stats); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (t *NativeJSONTxn) checkNativeBulkUniquePrechecks(g *nativeJSONTxnBinding, checks []nativeBulkUniqueCheck, deps []txnhistory.Dependency) error {
	var cursor [page.PageSize + 1]byte
	for _, u := range checks {
		domain, hasDomain := g.probe.collection.domains.Get(u.domainName)
		if !hasDomain || (domain.baseRoot == 0 && domain.captured == nil && (domain.pending == nil || domain.pending.Len() == 0)) {
			continue
		}
		onlyPending := domain.baseRoot == 0 && domain.captured == nil && domain.pending != nil
		if onlyPending {
			pending := domain.pending
			if maxStr, hasPendingMax := pending.MaxKey(); hasPendingMax {
				if bytes.Compare(deps[u.startDep].Key, nativeBorrowedStringBytes(maxStr)) > 0 {
					continue
				}
			}
			lastDep := deps[u.startDep+u.depCount-1]
			if minStr, hasPendingMin := pending.MinKey(); hasPendingMin && lastDep.End != nil {
				if bytes.Compare(lastDep.End, nativeBorrowedStringBytes(minStr)) <= 0 {
					continue
				}
			}
			// Gap-jumping sorted SeekGE over pending: because unique prefixes
			// are self-delimiting and strictly increasing, [dep.Key, dep.End)
			// intervals are strictly disjoint and ordered. When pending.SeekGE
			// lands at rowKey >= dep.End, every batch dep with End <= rowKey is
			// provably empty in O(log N) seeks instead of N seeks.
			for i := 0; i < u.depCount; {
				dep := deps[u.startDep+i]
				row, ok := pending.SeekGE(dep.Key, nil)
				if !ok {
					break
				}
				rowKey := nativeBorrowedStringBytes(row.Key)
				if dep.End == nil || bytes.Compare(rowKey, dep.End) < 0 {
					var docID []byte
					start := dep.Key
					for {
						if row.Flags&node.FlagTombstone == 0 {
							if docID == nil {
								var err error
								docID, err = indexKeyDocumentID(u.valueType, u.entries[i].key)
								if err != nil {
									return err
								}
							}
							owner, err := indexKeyDocumentID(u.valueType, rowKey)
							if err != nil {
								return err
							}
							if !bytes.Equal(owner, docID) {
								return fmt.Errorf("%w %q", ErrUniqueIndexConflict, u.indexName)
							}
						}
						if len(rowKey) >= len(cursor) {
							return memtable.ErrCOWCapacity
						}
						n := copy(cursor[:], rowKey)
						cursor[n] = 0
						start = cursor[:n+1]
						row, ok = pending.SeekGE(start, dep.End)
						if !ok {
							break
						}
						rowKey = nativeBorrowedStringBytes(row.Key)
					}
					i++
					continue
				}
				if lastDep.End != nil && bytes.Compare(rowKey, lastDep.End) >= 0 {
					break
				}
				lo, hi := i+1, u.depCount
				for lo < hi {
					mid := lo + (hi-lo)/2
					midEnd := deps[u.startDep+mid].End
					if midEnd != nil && bytes.Compare(midEnd, rowKey) <= 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				i = lo
			}
			continue
		}
		read, err := newNativeDomainRead(domain, t.core.Snapshot())
		if err != nil {
			return err
		}
		lastDep := deps[u.startDep+u.depCount-1]
		for i := 0; i < u.depCount; {
			dep := deps[u.startDep+i]
			entry, found, err := nativeJSONSeekLive(&read, &g.probe, dep.Key, lastDep.End, cursor[:])
			if err != nil {
				return err
			}
			if !found {
				break
			}
			if dep.End != nil && bytes.Compare(entry.Key, dep.End) >= 0 {
				if lastDep.End != nil && bytes.Compare(entry.Key, lastDep.End) >= 0 {
					break
				}
				lo, hi := i+1, u.depCount
				for lo < hi {
					mid := lo + (hi-lo)/2
					midEnd := deps[u.startDep+mid].End
					if midEnd != nil && bytes.Compare(midEnd, entry.Key) <= 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				if lo >= u.depCount {
					break
				}
				i = lo
				dep = deps[u.startDep+i]
				if bytes.Compare(entry.Key, dep.Key) < 0 {
					continue
				}
			}
			docID, err := indexKeyDocumentID(u.valueType, u.entries[i].key)
			if err != nil {
				return err
			}
			for {
				owner, err := indexKeyDocumentID(u.valueType, entry.Key)
				if err != nil {
					return err
				}
				if !bytes.Equal(owner, docID) {
					return fmt.Errorf("%w %q", ErrUniqueIndexConflict, u.indexName)
				}
				if len(entry.Key) >= len(cursor) {
					return memtable.ErrCOWCapacity
				}
				m := copy(cursor[:], entry.Key)
				cursor[m] = 0
				entry, found, err = nativeJSONSeekLive(&read, &g.probe, cursor[:m+1], dep.End, cursor[:])
				if err != nil {
					return err
				}
				if !found {
					break
				}
			}
			i++
		}
	}
	return nil
}

func (m *NativeJSONManager) insertBulkBatch(name string, ids, documents [][]byte) error {
	coord := collectionSchemaCoordinatorForDBCollection(m.db, name)
	capacityRetried := false
	allowBulkPreimage := true
	for attempt := 0; ; {
		retry, capacityRetry, err := m.insertBulkBatchOnce(coord, name, ids, documents, allowBulkPreimage)
		if capacityRetry && !capacityRetried {
			if reliefErr := m.db.PrepareNativeProducer(); reliefErr != nil {
				return errors.Join(err, reliefErr)
			}
			capacityRetried = true
			allowBulkPreimage = false
			continue
		}
		if retry && attempt+1 < nativeInsertAttempts {
			attempt++
			continue
		}
		return err
	}
}

func (m *NativeJSONManager) insertBulkBatchOnce(coord *collectionSchemaCoordinator, name string, ids, documents [][]byte, allowBulkPreimage bool) (retry, capacityRetry bool, err error) {
	releaseSlot := coord.acquireBulkPreimageSlotForCount(coord.bulkPreimageWorkCount(len(ids)))
	defer releaseSlot()
	var releasePrepWaiter func()
	if coord != nil && m.db != nil && m.db.NativeCommandWALGroupCommitActive() {
		if coord.activeDurablePrepCount.Add(1) >= 2 {
			releasePrepWaiter = m.db.AnnounceNativeDurableWaiter()
		}
		defer func() {
			if releasePrepWaiter != nil {
				releasePrepWaiter()
			}
			coord.activeDurablePrepCount.Add(-1)
		}()
	}
	if err := m.db.PrepareNativeProducer(); err != nil {
		return false, false, err
	}
	var pre *nativeBulkInsertPreimage
	if allowBulkPreimage {
		var preErr error
		pre, preErr = prepareNativeBulkInsertPreimage(m, name, ids, documents, false, false)
		if preErr != nil {
			preErr = mutationNotAcceptedError(preErr)
			return false, isRetryableBulkCapacityRefusal(preErr, nil), preErr
		}
	}
	_, retry, err = m.commitBulkInsertAttempt(coord, name, 0, ids, documents, pre, 0, nil, false, nil, nil, nil, false, &releasePrepWaiter)
	if err != nil && !retry && isRetryableBulkCapacityRefusal(err, nil) {
		capacityRetry = true
	}
	return retry, capacityRetry, err
}

func (m *NativeJSONManager) commitBulkInsertAttempt(
	coord *collectionSchemaCoordinator,
	name string,
	expectedIncarnation uint64,
	ids, documents [][]byte,
	pre *nativeBulkInsertPreimage,
	preElapsed time.Duration,
	stats *CollectionInsertStats,
	ordinaryOnly bool,
	projection *trustedFloat32Projection,
	projected **nativeInsertProjectedRefusal,
	journal *nativeOperationJournal,
	trustedBSON bool,
	releasePrepWaiter *func(),
) (bool, bool, error) {
	// Register pre.Close BEFORE acquiring coord.nativeBulkInsertMu so LIFO
	// defer order releases nativeBulkInsertMu first, then releases pre's
	// admitted COW lease, and only after commitBulkInsertAttempt returns does
	// the caller's deferred releaseSlot() return the bulk preimage concurrency
	// token.
	if pre != nil {
		defer pre.Close()
	}
	if coord == nil {
		coord = collectionSchemaCoordinatorForDBCollection(m.db, name)
	}
	if coord != nil {
		var releaseWaiter func()
		if !coord.nativeBulkInsertMu.TryLock() {
			// Announce durable intent while queued behind an active bulk
			// producer so the group-commit leader sees peer demand instead of
			// treating the active commit as an uncontended singleton. Solo
			// producers take the uncontended TryLock fast path with zero cost.
			if (releasePrepWaiter == nil || *releasePrepWaiter == nil) && m.db != nil && m.db.NativeCommandWALGroupCommitActive() {
				releaseWaiter = m.db.AnnounceNativeDurableWaiter()
			}
			coord.nativeBulkInsertMu.Lock()
		}
		releaseWaiterIfHeld := func() {
			if releaseWaiter != nil {
				fn := releaseWaiter
				releaseWaiter = nil
				fn()
			}
			if releasePrepWaiter != nil && *releasePrepWaiter != nil {
				fn := *releasePrepWaiter
				*releasePrepWaiter = nil
				fn()
			}
		}
		locked := true
		unlockMu := func() {
			releaseWaiterIfHeld()
			if locked {
				locked = false
				coord.nativeBulkInsertMu.Unlock()
			}
		}
		defer unlockMu()
		tx, err := m.beginPreparedPooled(name)
		if err == nil && tx != nil {
			tx.beforeDurableWait = unlockMu
		}
		return finishNativeJSONInsertWithPreimage(tx, err, expectedIncarnation, ids, documents, pre, preElapsed, stats, ordinaryOnly, projection, projected, journal, trustedBSON)
	}
	tx, err := m.beginPreparedPooled(name)
	return finishNativeJSONInsertWithPreimage(tx, err, expectedIncarnation, ids, documents, pre, preElapsed, stats, ordinaryOnly, projection, projected, journal, trustedBSON)
}
