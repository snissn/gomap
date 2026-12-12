package collections

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/tree"
)

const (
	templateV1InputMagic          = "TD1I"
	templateV1InsertDocumentMagic = "TD1H"
	templateV1StoredMagic         = "TD1D"
	templateV1RecordMagic         = "TD1T"

	templateV1KindNull byte = iota
	templateV1KindFalse
	templateV1KindTrue
	templateV1KindFloat64
	templateV1KindString
	templateV1KindObject
	templateV1KindArray
	templateV1KindJSONNumber
	templateV1KindSlottedObject
	templateV1KindInt64
	templateV1KindUint64
	templateV1KindBytes

	templateV1MaxArrayElements uint64 = 1 << 20
	templateV1ArrayPreallocCap        = 4096
)

var (
	errTemplateV1MissingResolver     = errors.New("collections: missing template-v1 resolver")
	errTemplateV1MissingTemplateRoot = errors.New("collections: missing template-v1 template root")
	errTemplateV1TemplateNotFound    = errors.New("collections: template-v1 template not found")
)

type templateV1Record struct {
	hash       [32]byte
	id         uint64
	raw        []byte
	tpl        *templateV1Template
	fieldCount int
}

type templateV1LearnedTemplate struct {
	hash [32]byte
	id   uint64
}

type templateV1Template struct {
	hash               [32]byte
	id                 uint64
	fields             []string
	jsonFieldPrefixBuf []byte
	jsonFieldPrefixes  [][]byte
	jsonNameBytes      uint64
}

func initTemplateV1JSONMeta(tpl *templateV1Template) {
	if tpl == nil || len(tpl.fields) == 0 {
		return
	}
	var nameBytes uint64
	est := 0
	for _, field := range tpl.fields {
		nameBytes += uint64(len(field)) + 1
		est += len(field) + 4
	}
	buf := make([]byte, 0, est)
	ends := make([]int, len(tpl.fields))
	for i, field := range tpl.fields {
		if i == 0 {
			buf = append(buf, '{')
		} else {
			buf = append(buf, ',')
		}
		buf = appendJSONQuotedString(buf, field)
		buf = append(buf, ':')
		ends[i] = len(buf)
	}
	prefixes := make([][]byte, len(tpl.fields))
	start := 0
	for i, end := range ends {
		prefixes[i] = buf[start:end:end]
		start = end
	}
	tpl.jsonFieldPrefixBuf = buf
	tpl.jsonFieldPrefixes = prefixes
	tpl.jsonNameBytes = nameBytes
}

type templateV1Resolver interface {
	lookupTemplateV1(id uint64) (*templateV1Template, error)
	lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error)
	nextTemplateV1ID() (uint64, error)
}

type templateV1MemoryResolver struct {
	templatesByID   map[uint64]*templateV1Template
	templatesByHash map[[32]byte]*templateV1Template
}

type templateV1CompositeResolver struct {
	memory   *templateV1MemoryResolver
	fallback templateV1Resolver
}

type templateV1SnapshotResolver struct {
	snap   *backenddb.Snapshot
	rootID uint64
	byID   map[uint64]*templateV1Template
	byHash map[[32]byte]*templateV1Template
}

type templateV1BufferedRunsResolver struct {
	runs     []memtable.Table
	fallback templateV1Resolver
	byID     map[uint64]*templateV1Template
	byHash   map[[32]byte]*templateV1Template
}

type templateV1ObjectRef struct {
	templateID uint64
	values     []byte
	slotted    bool
	wide       bool
}

type templateV1HashObjectRef struct {
	templateHash [32]byte
	values       []byte
}

func normalizedDocumentFormat(format DocumentFormat) DocumentFormat {
	switch format {
	case DocumentFormatDefault:
		return DocumentFormatJSON
	default:
		return format
	}
}

func normalizeDocumentFormat(format DocumentFormat) (DocumentFormat, error) {
	switch DocumentFormat(strings.ToLower(strings.TrimSpace(string(format)))) {
	case DocumentFormatDefault, DocumentFormatJSON:
		return DocumentFormatJSON, nil
	case DocumentFormatBSON:
		return DocumentFormatBSON, nil
	case DocumentFormatTemplateV1:
		return DocumentFormatTemplateV1, nil
	default:
		return DocumentFormatDefault, fmt.Errorf("collections: unsupported document format %q", format)
	}
}

func canonicalCollectionOptionDocumentFormat(format DocumentFormat) DocumentFormat {
	normalized, err := normalizeDocumentFormat(format)
	if err != nil || normalized == DocumentFormatJSON {
		return DocumentFormatDefault
	}
	return normalized
}

func prepareInsertDocuments(documents [][]byte, opts collectionOptions) ([][]byte, []templateV1Record, []templateV1LearnedTemplate, templateV1Resolver, error) {
	return prepareInsertDocumentsWithScratch(documents, opts, nil)
}

func prepareInsertDocumentsWithScratch(documents [][]byte, opts collectionOptions, scratch *insertBatchPlanScratch) ([][]byte, []templateV1Record, []templateV1LearnedTemplate, templateV1Resolver, error) {
	switch normalizedDocumentFormat(opts.documentFormat) {
	case DocumentFormatJSON:
		return documents, nil, nil, nil, nil
	case DocumentFormatBSON:
		if opts.trustedBSONDocuments {
			return documents, nil, nil, nil, nil
		}
		return prepareBSONInsertDocuments(documents)
	case DocumentFormatTemplateV1:
		prepared, records, learned, resolver, err := prepareTemplateV1InsertDocumentsWithOptions(documents, opts.templateResolver, opts.learnTemplateIDs, opts.allowTemplateV1Stored, opts.rowSchema != nil, scratch)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		if opts.rowSchema != nil && !opts.trustedRowSchema {
			if err := validateTemplateV1DocumentsAgainstRowSchema(prepared, opts.rowSchema, opts.compiledRowSchema, resolver); err != nil {
				return nil, nil, nil, nil, err
			}
		}
		return prepared, records, learned, resolver, nil
	default:
		return nil, nil, nil, nil, fmt.Errorf("collections: unsupported document format %q", opts.documentFormat)
	}
}

func collectionOptionsWithTemplateV1Resolver(opts collectionOptions, snap *backenddb.Snapshot, catalog *collectionCatalog) collectionOptions {
	if normalizedDocumentFormat(opts.documentFormat) != DocumentFormatTemplateV1 || snap == nil || catalog == nil {
		return opts
	}
	opts.templateResolver = &templateV1SnapshotResolver{
		snap:   snap,
		rootID: catalog.rootID(collectionTemplateRootName(catalog.meta.Name)),
		byID:   make(map[uint64]*templateV1Template),
		byHash: make(map[[32]byte]*templateV1Template),
	}
	return opts
}

func collectionOptionsWithBufferedTemplateV1RunsResolver(opts collectionOptions, runs []memtable.Table) collectionOptions {
	if normalizedDocumentFormat(opts.documentFormat) != DocumentFormatTemplateV1 || len(runs) == 0 {
		return opts
	}
	opts.templateResolver = &templateV1BufferedRunsResolver{
		runs:     runs,
		fallback: opts.templateResolver,
		byID:     make(map[uint64]*templateV1Template),
		byHash:   make(map[[32]byte]*templateV1Template),
	}
	return opts
}

type templateV1ParsedInsertDocument struct {
	hashDocumentOffset int
	records            []templateV1Record
}

const (
	templateV1StoredDocumentOffset = -1
	parallelTemplateV1PrepareMin   = 2048
)

type lockedTemplateV1Resolver struct {
	mu       sync.Mutex
	delegate templateV1Resolver
}

func (r *lockedTemplateV1Resolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	r.mu.Lock()
	tpl, err := r.delegate.lookupTemplateV1(id)
	r.mu.Unlock()
	return tpl, err
}

func (r *lockedTemplateV1Resolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	r.mu.Lock()
	tpl, err := r.delegate.lookupTemplateV1ByHash(hash)
	r.mu.Unlock()
	return tpl, err
}

func (r *lockedTemplateV1Resolver) nextTemplateV1ID() (uint64, error) {
	r.mu.Lock()
	id, err := r.delegate.nextTemplateV1ID()
	r.mu.Unlock()
	return id, err
}

func prepareTemplateV1InsertDocuments(documents [][]byte, fallback templateV1Resolver, collectLearned bool, allowStored bool) ([][]byte, []templateV1Record, []templateV1LearnedTemplate, templateV1Resolver, error) {
	return prepareTemplateV1InsertDocumentsWithScratch(documents, fallback, collectLearned, allowStored, nil)
}

func prepareTemplateV1InsertDocumentsWithScratch(documents [][]byte, fallback templateV1Resolver, collectLearned bool, allowStored bool, scratch *insertBatchPlanScratch) ([][]byte, []templateV1Record, []templateV1LearnedTemplate, templateV1Resolver, error) {
	return prepareTemplateV1InsertDocumentsWithOptions(documents, fallback, collectLearned, allowStored, false, scratch)
}

func validateTemplateV1AllStoredChunk(documents [][]byte, resolver templateV1Resolver) (allStored bool, err error) {
	var lastID uint64
	var lastTpl *templateV1Template
	for _, document := range documents {
		if len(document) < 4 || document[0] != 'T' || document[1] != 'D' || document[2] != '1' || document[3] != 'D' {
			return false, nil
		}
		root, err := parseTemplateV1StoredDocument(document)
		if err != nil {
			return true, err
		}
		tpl := lastTpl
		if tpl == nil || root.templateID != lastID {
			tpl, err = resolver.lookupTemplateV1(root.templateID)
			if err != nil {
				return true, err
			}
			lastID = root.templateID
			lastTpl = tpl
		}
		var table []byte
		raw := root.values
		if root.slotted {
			var splitErr error
			table, raw, splitErr = td1sSplitSlottedBody(root.values, root.wide, len(tpl.fields))
			if splitErr != nil {
				return true, splitErr
			}
			if err := td1sValidateOffsets(table, raw, root.wide, len(tpl.fields)); err != nil {
				return true, err
			}
		}
		pos := 0
		nRaw := len(raw)
		for fieldIdx := range tpl.fields {
			if root.slotted && fieldIdx > 0 && pos != td1sReadOffset(table, root.wide, fieldIdx-1) {
				return true, errors.New("collections: malformed slotted template-v1 offset table")
			}
			if pos >= nRaw {
				return true, errors.New("collections: malformed template-v1 value")
			}
			kind := raw[pos]
			switch kind {
			case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
				pos++
			case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
				if nRaw-pos < 9 {
					return true, errors.New("collections: malformed template-v1 number")
				}
				pos += 9
			case templateV1KindString, templateV1KindBytes:
				if pos+1 < nRaw && raw[pos+1] < 0x80 {
					n := int(raw[pos+1])
					next := pos + 2 + n
					if next > nRaw {
						return true, errors.New("collections: malformed template-v1 string")
					}
					pos = next
				} else if err := skipTemplateV1Value(raw, &pos, resolver); err != nil {
					return true, err
				}
			default:
				if err := skipTemplateV1Value(raw, &pos, resolver); err != nil {
					return true, err
				}
			}
		}
		if pos != nRaw {
			return true, errors.New("collections: trailing template-v1 object values")
		}
	}
	return true, nil
}

func prepareTemplateV1InsertDocumentsWithOptions(documents [][]byte, fallback templateV1Resolver, collectLearned bool, allowStored bool, forceSlotted bool, scratch *insertBatchPlanScratch) ([][]byte, []templateV1Record, []templateV1LearnedTemplate, templateV1Resolver, error) {
	// Fast single-pass path when all documents are already learned stored TD1D
	// records: fuse magic check + structural validation into one pass without
	// allocating hashDocumentOffsets or copying the documents slice.
	if allowStored && len(documents) > 0 && fallback != nil {
		d0 := documents[0]
		if len(d0) >= 4 && d0[0] == 'T' && d0[1] == 'D' && d0[2] == '1' && d0[3] == 'D' {
			if len(documents) >= parallelTemplateV1PrepareMin && runtime.GOMAXPROCS(0) > 1 {
				workers := runtime.GOMAXPROCS(0)
				if maxWorkers := len(documents) / 1024; workers > maxWorkers {
					workers = maxWorkers
				}
				if workers > 1 {
					lockedRes := &lockedTemplateV1Resolver{delegate: fallback}
					chunkSize := (len(documents) + workers - 1) / workers
					errs := make([]error, workers)
					allStoredFlags := make([]bool, workers)
					var wg sync.WaitGroup
					for w := 1; w < workers; w++ {
						lo := w * chunkSize
						if lo >= len(documents) {
							allStoredFlags[w] = true
							continue
						}
						hi := lo + chunkSize
						if hi > len(documents) {
							hi = len(documents)
						}
						wg.Add(1)
						go func(workerIdx, start, end int) {
							defer wg.Done()
							allStoredFlags[workerIdx], errs[workerIdx] = validateTemplateV1AllStoredChunk(documents[start:end], lockedRes)
						}(w, lo, hi)
					}
					firstEnd := chunkSize
					if firstEnd > len(documents) {
						firstEnd = len(documents)
					}
					allStoredFlags[0], errs[0] = validateTemplateV1AllStoredChunk(documents[0:firstEnd], lockedRes)
					wg.Wait()
					allStoredOK := true
					for w := 0; w < workers; w++ {
						if !allStoredFlags[w] {
							allStoredOK = false
							break
						}
					}
					if allStoredOK {
						for w := 0; w < workers; w++ {
							if errs[w] != nil {
								return nil, nil, nil, nil, errs[w]
							}
						}
						return documents, nil, nil, fallback, nil
					}
				}
			} else {
				allStoredOK, err := validateTemplateV1AllStoredChunk(documents, fallback)
				if allStoredOK {
					if err != nil {
						return nil, nil, nil, nil, err
					}
					return documents, nil, nil, fallback, nil
				}
			}
		}
	}
	var hashDocumentOffsets []int
	if scratch != nil && cap(scratch.templateHashOffsets) >= len(documents) {
		hashDocumentOffsets = scratch.templateHashOffsets[:len(documents)]
	} else {
		hashDocumentOffsets = make([]int, len(documents))
		if scratch != nil {
			scratch.templateHashOffsets = hashDocumentOffsets
		}
	}
	var pendingRecords []templateV1Record
	var seenRaw templateV1SeenRawRecords
	allStored := len(documents) > 0
	allHash := len(documents) > 0
	for i, document := range documents {
		next, err := parseTemplateV1InsertDocumentDedup(document, allowStored, &seenRaw)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		if len(next.records) > 0 {
			pendingRecords = append(pendingRecords, next.records...)
		}
		hashDocumentOffsets[i] = next.hashDocumentOffset
		if next.hashDocumentOffset == templateV1StoredDocumentOffset {
			allHash = false
		} else {
			allStored = false
		}
	}

	memory, publishRecords, learnedTemplates, err := assignTemplateV1RecordIDs(pendingRecords, fallback, collectLearned)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	resolver := templateV1PreparedResolver(memory, fallback)
	var prepared [][]byte
	if scratch != nil && cap(scratch.templatePrepared) >= len(documents) {
		prepared = scratch.templatePrepared[:len(documents)]
	} else {
		prepared = make([][]byte, len(documents))
		if scratch != nil {
			scratch.templatePrepared = prepared
		}
	}

	// Parallel conversion/validation path for large batches once template IDs
	// have been assigned into resolver. Each worker caches its last resolved
	// template locally so the shared locked resolver is touched at most once
	// per distinct template.
	if len(documents) >= parallelTemplateV1PrepareMin && resolver != nil && (allStored || allHash) {
		workers := runtime.GOMAXPROCS(0)
		if maxWorkers := len(documents) / 1024; workers > maxWorkers {
			workers = maxWorkers
		}
		if workers > 1 {
			lockedRes := &lockedTemplateV1Resolver{delegate: resolver}
			chunkSize := (len(documents) + workers - 1) / workers
			if allStored {
				copy(prepared, documents)
				errs := make([]error, workers)
				var wg sync.WaitGroup
				for w := 0; w < workers; w++ {
					lo := w * chunkSize
					if lo >= len(documents) {
						break
					}
					hi := lo + chunkSize
					if hi > len(documents) {
						hi = len(documents)
					}
					wg.Add(1)
					go func(workerIdx, start, end int) {
						defer wg.Done()
						errs[workerIdx] = validateTemplateV1PreparedDocuments(documents[start:end], lockedRes)
					}(w, lo, hi)
				}
				wg.Wait()
				for _, werr := range errs {
					if werr != nil {
						return nil, nil, nil, nil, werr
					}
				}
				return prepared, publishRecords, learnedTemplates, resolver, nil
			}
			// allHash == true: partition a single reusable conversionArena into
			// disjoint 3-index sub-slices sized by each chunk's conservative
			// upper bound so workers write lock-free with zero extra allocations.
			chunkStarts := make([]int, workers)
			chunkEnds := make([]int, workers)
			chunkByteStart := make([]int, workers)
			chunkByteEnd := make([]int, workers)
			totalArena := 0
			activeWorkers := 0
			for w := 0; w < workers; w++ {
				lo := w * chunkSize
				if lo >= len(documents) {
					break
				}
				hi := lo + chunkSize
				if hi > len(documents) {
					hi = len(documents)
				}
				chunkStarts[w] = lo
				chunkEnds[w] = hi
				chunkByteStart[w] = totalArena
				chunkNeed := estimateTemplateV1ConversionArenaSize(documents[lo:hi], hashDocumentOffsets[lo:hi])
				totalArena += chunkNeed
				chunkByteEnd[w] = totalArena
				activeWorkers++
			}
			var conversionArena []byte
			if scratch != nil && cap(scratch.templateConversionArena) >= totalArena {
				conversionArena = scratch.templateConversionArena[:totalArena]
			} else {
				conversionArena = make([]byte, totalArena)
			}
			errs := make([]error, activeWorkers)
			workerLearned := make([][]templateV1LearnedTemplate, activeWorkers)
			var wg sync.WaitGroup
			for w := 0; w < activeWorkers; w++ {
				wg.Add(1)
				go func(workerIdx int) {
					defer wg.Done()
					lo := chunkStarts[workerIdx]
					hi := chunkEnds[workerIdx]
					bLo := chunkByteStart[workerIdx]
					bHi := chunkByteEnd[workerIdx]
					localArena := conversionArena[bLo:bLo:bHi]
					var localLearned []templateV1LearnedTemplate
					var localLearnedSet map[templateV1LearnedTemplate]struct{}
					if collectLearned {
						localLearnedSet = make(map[templateV1LearnedTemplate]struct{}, 4)
					}
					var lastHash [32]byte
					var lastTpl *templateV1Template
					for i := lo; i < hi; i++ {
						nextArena, stored, nextLearned, tpl, convErr := appendTemplateV1InsertDocumentToStoredCachedWithSlotted(
							localArena,
							documents[i][hashDocumentOffsets[i]:],
							lockedRes,
							localLearned,
							localLearnedSet,
							collectLearned,
							lastHash,
							lastTpl,
							forceSlotted,
						)
						if convErr != nil {
							errs[workerIdx] = convErr
							return
						}
						if tpl != nil {
							lastHash = tpl.hash
							lastTpl = tpl
						}
						localArena = nextArena
						localLearned = nextLearned
						prepared[i] = stored
					}
					workerLearned[workerIdx] = localLearned
				}(w)
			}
			wg.Wait()
			if scratch != nil {
				scratch.templateConversionArena = conversionArena[:0]
			}
			for _, werr := range errs {
				if werr != nil {
					return nil, nil, nil, nil, werr
				}
			}
			if collectLearned {
				seen := make(map[templateV1LearnedTemplate]struct{}, len(learnedTemplates)+activeWorkers)
				for _, l := range learnedTemplates {
					seen[l] = struct{}{}
				}
				for _, wl := range workerLearned {
					for _, l := range wl {
						if _, ok := seen[l]; !ok {
							seen[l] = struct{}{}
							learnedTemplates = append(learnedTemplates, l)
						}
					}
				}
			}
			return prepared, publishRecords, learnedTemplates, resolver, nil
		}
	}

	validatePrepared := make([][]byte, 0)
	arenaNeed := estimateTemplateV1ConversionArenaSize(documents, hashDocumentOffsets)
	var conversionArena []byte
	if scratch != nil && cap(scratch.templateConversionArena) >= arenaNeed {
		conversionArena = scratch.templateConversionArena[:0]
	} else {
		conversionArena = make([]byte, 0, arenaNeed)
	}
	var learnedSet map[templateV1LearnedTemplate]struct{}
	if collectLearned {
		learnedSet = make(map[templateV1LearnedTemplate]struct{}, len(learnedTemplates))
		for _, learned := range learnedTemplates {
			learnedSet[learned] = struct{}{}
		}
	}
	var lastHash [32]byte
	var lastTpl *templateV1Template
	for i, document := range documents {
		hashDocumentOffset := hashDocumentOffsets[i]
		if hashDocumentOffset == templateV1StoredDocumentOffset {
			prepared[i] = document
			validatePrepared = append(validatePrepared, document)
			continue
		}
		nextArena, stored, nextLearned, tpl, err := appendTemplateV1InsertDocumentToStoredCachedWithSlotted(conversionArena, document[hashDocumentOffset:], resolver, learnedTemplates, learnedSet, collectLearned, lastHash, lastTpl, forceSlotted)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		if tpl != nil {
			lastHash = tpl.hash
			lastTpl = tpl
		}
		// Keep compact stored bytes borrowed or freshly prepared like JSON
		// documents; publish consumes the prepared batch synchronously.
		conversionArena = nextArena
		learnedTemplates = nextLearned
		prepared[i] = stored
	}
	if scratch != nil {
		scratch.templateConversionArena = conversionArena
	}
	if len(validatePrepared) > 0 {
		if err := validateTemplateV1PreparedDocuments(validatePrepared, resolver); err != nil {
			return nil, nil, nil, nil, err
		}
	}
	return prepared, publishRecords, learnedTemplates, resolver, nil
}

// templateV1SeenRawRecords deduplicates up to 8 bit-for-bit identical inline
// TD1T records across a batch using fixed stack storage (zero heap allocations).
type templateV1SeenRawRecords struct {
	inline      [8]templateV1SeenRawEntry
	inlineCount int
}

type templateV1SeenRawEntry struct {
	hash [32]byte
	raw  []byte
}

func (s *templateV1SeenRawRecords) matches(hash [32]byte, raw []byte) bool {
	if s == nil {
		return false
	}
	for i := 0; i < s.inlineCount; i++ {
		if s.inline[i].hash == hash {
			return bytes.Equal(s.inline[i].raw, raw)
		}
	}
	return false
}

func (s *templateV1SeenRawRecords) add(hash [32]byte, raw []byte) {
	if s == nil {
		return
	}
	for i := 0; i < s.inlineCount; i++ {
		if s.inline[i].hash == hash {
			return
		}
	}
	if s.inlineCount < len(s.inline) {
		s.inline[s.inlineCount] = templateV1SeenRawEntry{hash: hash, raw: raw}
		s.inlineCount++
	}
}

func parseTemplateV1InsertDocument(raw []byte, allowStored bool) (templateV1ParsedInsertDocument, error) {
	return parseTemplateV1InsertDocumentDedup(raw, allowStored, nil)
}

func parseTemplateV1InsertDocumentDedup(raw []byte, allowStored bool, seen *templateV1SeenRawRecords) (templateV1ParsedInsertDocument, error) {
	if len(raw) >= 4 && raw[0] == 'T' && raw[1] == 'D' && raw[2] == '1' {
		switch raw[3] {
		case 'H':
			if len(raw) < len(templateV1InsertDocumentMagic)+32 {
				return templateV1ParsedInsertDocument{}, errors.New("collections: malformed template-v1 insert document")
			}
			return templateV1ParsedInsertDocument{hashDocumentOffset: 0}, nil
		case 'D':
			if !allowStored {
				return templateV1ParsedInsertDocument{}, errors.New("collections: template-v1 stored documents require InsertBatchWithTemplateV1Encoder")
			}
			return templateV1ParsedInsertDocument{hashDocumentOffset: templateV1StoredDocumentOffset}, nil
		}
	}
	return parseTemplateV1InsertEnvelopeWithRootMagicDedup(raw, templateV1InsertDocumentMagic, seen)
}

func parseTemplateV1InsertEnvelope(raw []byte) (templateV1ParsedInsertDocument, error) {
	return parseTemplateV1InsertEnvelopeWithRootMagic(raw, templateV1InsertDocumentMagic)
}

func parseTemplateV1InsertEnvelopeWithRootMagic(raw []byte, rootMagic string) (templateV1ParsedInsertDocument, error) {
	return parseTemplateV1InsertEnvelopeWithRootMagicDedup(raw, rootMagic, nil)
}

func parseTemplateV1InsertEnvelopeWithRootMagicDedup(raw []byte, rootMagic string, seen *templateV1SeenRawRecords) (templateV1ParsedInsertDocument, error) {
	pos := 0
	if !consumeMagic(raw, &pos, templateV1InputMagic) {
		return templateV1ParsedInsertDocument{}, errors.New("collections: template-v1 insert requires template input envelope")
	}
	templateCount, err := readTemplateV1Uvarint(raw, &pos)
	if err != nil {
		return templateV1ParsedInsertDocument{}, err
	}
	// A record requires its 32-byte hash, a length byte, TD1T and a field
	// count byte. Reject impossible counts before allocating record headers.
	if templateCount > uint64((len(raw)-pos)/38) {
		return templateV1ParsedInsertDocument{}, errors.New("collections: malformed template-v1 template count")
	}
	var records []templateV1Record
	for i := uint64(0); i < templateCount; i++ {
		var hash [32]byte
		if len(raw)-pos < len(hash) {
			return templateV1ParsedInsertDocument{}, errors.New("collections: malformed template-v1 template hash")
		}
		copy(hash[:], raw[pos:pos+len(hash)])
		pos += len(hash)
		recordLen, err := readTemplateV1Uvarint(raw, &pos)
		if err != nil {
			return templateV1ParsedInsertDocument{}, err
		}
		if recordLen > uint64(len(raw)-pos) {
			return templateV1ParsedInsertDocument{}, errors.New("collections: malformed template-v1 template record length")
		}
		recordRaw := raw[pos : pos+int(recordLen)]
		pos += int(recordLen)
		if seen != nil && seen.matches(hash, recordRaw) {
			continue
		}
		record, err := parseTemplateV1Record(recordRaw)
		if err != nil {
			return templateV1ParsedInsertDocument{}, err
		}
		if record.hash != hash {
			return templateV1ParsedInsertDocument{}, errors.New("collections: template-v1 template hash does not match record")
		}
		if seen != nil {
			seen.add(hash, recordRaw)
		}
		records = append(records, record)
	}
	hashDocument := raw[pos:]
	// External hash input also accepts the current public encoder's TD1H root.
	// Ordinary input still requires TD1H; numeric stored TD1D never enters here.
	if !hasTemplateV1Magic(hashDocument, rootMagic) &&
		!(rootMagic == templateV1StoredMagic && hasTemplateV1Magic(hashDocument, templateV1InsertDocumentMagic)) {
		return templateV1ParsedInsertDocument{}, errors.New("collections: malformed template-v1 insert document")
	}
	if len(hashDocument) < len(templateV1InsertDocumentMagic)+32 {
		return templateV1ParsedInsertDocument{}, errors.New("collections: malformed template-v1 insert document")
	}
	return templateV1ParsedInsertDocument{hashDocumentOffset: pos, records: records}, nil
}

func estimateTemplateV1ConversionArenaSize(documents [][]byte, hashDocumentOffsets []int) int {
	total := 0
	for i, document := range documents {
		if i >= len(hashDocumentOffsets) {
			break
		}
		offset := hashDocumentOffsets[i]
		if offset == templateV1StoredDocumentOffset || offset > len(document) {
			continue
		}
		// Root hash references shrink from 32 bytes to a uvarint ID. Nested
		// object references shrink too, so root replacement with max varint is
		// a conservative upper bound for each converted document.
		total += len(document[offset:]) - 32 + binary.MaxVarintLen64
	}
	return total
}

func assignTemplateV1RecordIDs(records []templateV1Record, fallback templateV1Resolver, collectLearned bool) (*templateV1MemoryResolver, []templateV1Record, []templateV1LearnedTemplate, error) {
	memory := &templateV1MemoryResolver{}
	if len(records) == 0 {
		return memory, nil, nil, nil
	}
	sortTemplateV1Records(records)
	var err error
	records, err = dedupeTemplateV1Records(records)
	if err != nil {
		return nil, nil, nil, err
	}
	memory = &templateV1MemoryResolver{
		templatesByID:   make(map[uint64]*templateV1Template, len(records)),
		templatesByHash: make(map[[32]byte]*templateV1Template, len(records)),
	}

	var nextID uint64
	nextIDReady := false
	publish := make([]templateV1Record, 0, len(records))
	var learned []templateV1LearnedTemplate
	if collectLearned {
		learned = make([]templateV1LearnedTemplate, 0, len(records))
	}
	for _, record := range records {
		if fallback != nil {
			existing, err := fallback.lookupTemplateV1ByHash(record.hash)
			if err == nil {
				if !equalStringSlices(existing.fields, record.tpl.fields) {
					return nil, nil, nil, errors.New("collections: template-v1 template hash collision")
				}
				if err := memory.addTemplate(existing); err != nil {
					return nil, nil, nil, err
				}
				if collectLearned {
					learned = append(learned, templateV1LearnedTemplate{hash: existing.hash, id: existing.id})
				}
				continue
			}
			if !isMissingTemplateV1Lookup(err) {
				return nil, nil, nil, err
			}
		}
		if !nextIDReady {
			var err error
			nextID, err = nextAssignableTemplateV1ID(fallback)
			if err != nil {
				return nil, nil, nil, err
			}
			nextIDReady = true
		}
		record.id = nextID
		nextID++
		record.tpl = &templateV1Template{
			hash:   record.hash,
			id:     record.id,
			fields: record.tpl.fields,
		}
		if err := memory.addRecord(record); err != nil {
			return nil, nil, nil, err
		}
		publish = append(publish, record)
		if collectLearned {
			learned = append(learned, templateV1LearnedTemplate{hash: record.hash, id: record.id})
		}
	}
	return memory, publish, learned, nil
}

func nextAssignableTemplateV1ID(fallback templateV1Resolver) (uint64, error) {
	if fallback == nil {
		return 1, nil
	}
	nextID, err := fallback.nextTemplateV1ID()
	if err == nil {
		if nextID == 0 {
			return 1, nil
		}
		return nextID, nil
	}
	if isMissingTemplateV1Lookup(err) {
		return 1, nil
	}
	return 0, err
}

func templateV1PreparedResolver(memory *templateV1MemoryResolver, fallback templateV1Resolver) templateV1Resolver {
	if memory == nil || memory.empty() {
		return fallback
	}
	if fallback == nil {
		return memory
	}
	return &templateV1CompositeResolver{memory: memory, fallback: fallback}
}

func isMissingTemplateV1Lookup(err error) bool {
	return errors.Is(err, errTemplateV1TemplateNotFound) || errors.Is(err, errTemplateV1MissingTemplateRoot)
}

func validateTemplateV1PreparedDocuments(documents [][]byte, resolver templateV1Resolver) error {
	if resolver == nil {
		if len(documents) == 0 {
			return nil
		}
		return errTemplateV1MissingResolver
	}
	var lastID uint64
	var lastTpl *templateV1Template
	for _, document := range documents {
		root, err := parseTemplateV1StoredDocument(document)
		if err != nil {
			return err
		}
		tpl := lastTpl
		if tpl == nil || root.templateID != lastID {
			tpl, err = resolver.lookupTemplateV1(root.templateID)
			if err != nil {
				return err
			}
			lastID = root.templateID
			lastTpl = tpl
		}
		var table []byte
		raw := root.values
		if root.slotted {
			var splitErr error
			table, raw, splitErr = td1sSplitSlottedBody(root.values, root.wide, len(tpl.fields))
			if splitErr != nil {
				return splitErr
			}
			if err := td1sValidateOffsets(table, raw, root.wide, len(tpl.fields)); err != nil {
				return err
			}
		}
		pos := 0
		nRaw := len(raw)
		for fieldIdx := range tpl.fields {
			if root.slotted && fieldIdx > 0 && pos != td1sReadOffset(table, root.wide, fieldIdx-1) {
				return errors.New("collections: malformed slotted template-v1 offset table")
			}
			if pos >= nRaw {
				return errors.New("collections: malformed template-v1 value")
			}
			kind := raw[pos]
			switch kind {
			case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
				pos++
			case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
				if nRaw-pos < 9 {
					return errors.New("collections: malformed template-v1 number")
				}
				pos += 9
			case templateV1KindString, templateV1KindBytes:
				if pos+1 < nRaw && raw[pos+1] < 0x80 {
					n := int(raw[pos+1])
					next := pos + 2 + n
					if next > nRaw {
						return errors.New("collections: malformed template-v1 string")
					}
					pos = next
				} else if err := skipTemplateV1Value(raw, &pos, resolver); err != nil {
					return err
				}
			default:
				if err := skipTemplateV1Value(raw, &pos, resolver); err != nil {
					return err
				}
			}
		}
		if pos != nRaw {
			return errors.New("collections: trailing template-v1 object values")
		}
	}
	return nil
}

func validateTemplateV1StoredDocumentTemplates(document []byte, resolver templateV1Resolver) error {
	if resolver == nil {
		return errTemplateV1MissingResolver
	}
	root, err := parseTemplateV1StoredDocument(document)
	if err != nil {
		return err
	}
	if root.slotted {
		return td1sValidateSlottedObjectValues(root.templateID, root.values, root.wide, resolver)
	}
	tpl, err := resolver.lookupTemplateV1(root.templateID)
	if err != nil {
		return err
	}
	pos := 0
	for range tpl.fields {
		if err := skipTemplateV1Value(root.values, &pos, resolver); err != nil {
			return err
		}
	}
	if pos != len(root.values) {
		return errors.New("collections: trailing template-v1 object values")
	}
	return nil
}

func templateV1NextIDKey() []byte {
	return []byte{0x00, 'n'}
}

func templateV1HashKey(hash [32]byte) []byte {
	out := make([]byte, 1+len(hash))
	out[0] = 0x01
	copy(out[1:], hash[:])
	return out
}

func templateV1RecordKey(id uint64) []byte {
	out := []byte{0x02}
	return binary.AppendUvarint(out, id)
}

func encodeTemplateV1ID(id uint64) []byte {
	return appendTemplateV1Uvarint(nil, id)
}

func decodeTemplateV1ID(raw []byte) (uint64, error) {
	id, n := binary.Uvarint(raw)
	if n <= 0 {
		return 0, errors.New("collections: malformed template-v1 template id")
	}
	if n != len(raw) {
		return 0, errors.New("collections: trailing template-v1 template id bytes")
	}
	if id == 0 {
		return 0, errors.New("collections: template-v1 template id must be non-zero")
	}
	return id, nil
}

func readTemplateV1TemplateID(raw []byte, pos *int) (uint64, error) {
	id, err := readTemplateV1Uvarint(raw, pos)
	if err != nil {
		return 0, err
	}
	if id == 0 {
		return 0, errors.New("collections: template-v1 template id must be non-zero")
	}
	return id, nil
}

func (r *templateV1MemoryResolver) empty() bool {
	return r == nil || (len(r.templatesByID) == 0 && len(r.templatesByHash) == 0)
}

func (r *templateV1MemoryResolver) addRecord(record templateV1Record) error {
	if record.tpl == nil {
		return errors.New("collections: template-v1 record missing template")
	}
	if record.id == 0 {
		return errors.New("collections: template-v1 record missing numeric template id")
	}
	return r.addTemplate(record.tpl)
}

func (r *templateV1MemoryResolver) addTemplate(tpl *templateV1Template) error {
	if r == nil {
		return errTemplateV1MissingResolver
	}
	if tpl == nil {
		return errors.New("collections: template-v1 template is nil")
	}
	if tpl.id == 0 {
		return errors.New("collections: template-v1 template id must be non-zero")
	}
	if r.templatesByID == nil {
		r.templatesByID = make(map[uint64]*templateV1Template)
	}
	if r.templatesByHash == nil {
		r.templatesByHash = make(map[[32]byte]*templateV1Template)
	}
	if existing := r.templatesByID[tpl.id]; existing != nil {
		if existing.hash != tpl.hash || !equalStringSlices(existing.fields, tpl.fields) {
			return errors.New("collections: template-v1 template id collision")
		}
	}
	if existing := r.templatesByHash[tpl.hash]; existing != nil {
		if existing.id != tpl.id || !equalStringSlices(existing.fields, tpl.fields) {
			return errors.New("collections: template-v1 template hash collision")
		}
	}
	r.templatesByID[tpl.id] = tpl
	r.templatesByHash[tpl.hash] = tpl
	return nil
}

func (r *templateV1MemoryResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if r == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl := r.templatesByID[id]
	if tpl == nil {
		return nil, errTemplateV1TemplateNotFound
	}
	return tpl, nil
}

func (r *templateV1MemoryResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if r == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl := r.templatesByHash[hash]
	if tpl == nil {
		return nil, errTemplateV1TemplateNotFound
	}
	return tpl, nil
}

func (r *templateV1MemoryResolver) nextTemplateV1ID() (uint64, error) {
	if r == nil {
		return 0, errTemplateV1MissingResolver
	}
	var maxID uint64
	for id := range r.templatesByID {
		if id > maxID {
			maxID = id
		}
	}
	return maxID + 1, nil
}

func (r *templateV1CompositeResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if r == nil {
		return nil, errTemplateV1MissingResolver
	}
	if r.memory != nil {
		if tpl, err := r.memory.lookupTemplateV1(id); err == nil {
			return tpl, nil
		} else if !errors.Is(err, errTemplateV1TemplateNotFound) {
			return nil, err
		}
	}
	if r.fallback != nil {
		return r.fallback.lookupTemplateV1(id)
	}
	return nil, errTemplateV1TemplateNotFound
}

func (r *templateV1CompositeResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if r == nil {
		return nil, errTemplateV1MissingResolver
	}
	if r.memory != nil {
		if tpl, err := r.memory.lookupTemplateV1ByHash(hash); err == nil {
			return tpl, nil
		} else if !errors.Is(err, errTemplateV1TemplateNotFound) {
			return nil, err
		}
	}
	if r.fallback != nil {
		return r.fallback.lookupTemplateV1ByHash(hash)
	}
	return nil, errTemplateV1TemplateNotFound
}

func (r *templateV1CompositeResolver) nextTemplateV1ID() (uint64, error) {
	if r == nil {
		return 0, errTemplateV1MissingResolver
	}
	nextID := uint64(1)
	if r.fallback != nil {
		fallbackNext, err := r.fallback.nextTemplateV1ID()
		if err != nil && !isMissingTemplateV1Lookup(err) {
			return 0, err
		}
		if err == nil && fallbackNext > nextID {
			nextID = fallbackNext
		}
	}
	if r.memory != nil && !r.memory.empty() {
		memoryNext, err := r.memory.nextTemplateV1ID()
		if err != nil {
			return 0, err
		}
		if memoryNext > nextID {
			nextID = memoryNext
		}
	}
	return nextID, nil
}

func (r *templateV1SnapshotResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if r == nil || r.snap == nil || r.rootID == 0 {
		return nil, errTemplateV1MissingTemplateRoot
	}
	if tpl := r.byID[id]; tpl != nil {
		return tpl, nil
	}
	raw, err := r.snap.GetAppendAtRoot(r.rootID, templateV1RecordKey(id), nil)
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil, errTemplateV1TemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	record, err := parseTemplateV1RecordWithID(id, raw)
	if err != nil {
		return nil, err
	}
	r.cacheTemplate(record.tpl)
	return record.tpl, nil
}

func (r *templateV1SnapshotResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if r == nil || r.snap == nil || r.rootID == 0 {
		return nil, errTemplateV1MissingTemplateRoot
	}
	if tpl := r.byHash[hash]; tpl != nil {
		return tpl, nil
	}
	raw, err := r.snap.GetAppendAtRoot(r.rootID, templateV1HashKey(hash), nil)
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
		return nil, fmt.Errorf("collections: template-v1 template hash mismatch snapshot id=%d want=%x got=%x", id, hash, tpl.hash)
	}
	return tpl, nil
}

func (r *templateV1SnapshotResolver) nextTemplateV1ID() (uint64, error) {
	if r == nil || r.snap == nil || r.rootID == 0 {
		return 0, errTemplateV1MissingTemplateRoot
	}
	raw, err := r.snap.GetAppendAtRoot(r.rootID, templateV1NextIDKey(), nil)
	if errors.Is(err, tree.ErrKeyNotFound) {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	return decodeTemplateV1ID(raw)
}

func (r *templateV1SnapshotResolver) cacheTemplate(tpl *templateV1Template) {
	if r.byID == nil {
		r.byID = make(map[uint64]*templateV1Template)
	}
	if r.byHash == nil {
		r.byHash = make(map[[32]byte]*templateV1Template)
	}
	r.byID[tpl.id] = tpl
	r.byHash[tpl.hash] = tpl
}

func (r *templateV1BufferedRunsResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if r == nil {
		return nil, errTemplateV1MissingResolver
	}
	if tpl := r.byID[id]; tpl != nil {
		return tpl, nil
	}
	key := templateV1RecordKey(id)
	for i := len(r.runs) - 1; i >= 0; i-- {
		run := r.runs[i]
		if run == nil {
			continue
		}
		value, _, flags, found := run.GetEntry(key)
		if !found || flags&node.FlagTombstone != 0 {
			continue
		}
		record, err := parseTemplateV1RecordWithID(id, value)
		if err != nil {
			return nil, err
		}
		r.cacheTemplate(record.tpl)
		return record.tpl, nil
	}
	if r.fallback != nil {
		return r.fallback.lookupTemplateV1(id)
	}
	return nil, errTemplateV1TemplateNotFound
}

func (r *templateV1BufferedRunsResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if r == nil {
		return nil, errTemplateV1MissingResolver
	}
	if tpl := r.byHash[hash]; tpl != nil {
		return tpl, nil
	}
	key := templateV1HashKey(hash)
	for i := len(r.runs) - 1; i >= 0; i-- {
		run := r.runs[i]
		if run == nil {
			continue
		}
		value, _, flags, found := run.GetEntry(key)
		if !found || flags&node.FlagTombstone != 0 {
			continue
		}
		id, err := decodeTemplateV1ID(value)
		if err != nil {
			return nil, err
		}
		tpl, err := r.lookupTemplateV1(id)
		if err != nil {
			return nil, err
		}
		if tpl.hash != hash {
			return nil, fmt.Errorf("collections: template-v1 template hash mismatch buffered id=%d want=%x got=%x", id, hash, tpl.hash)
		}
		return tpl, nil
	}
	if r.fallback != nil {
		return r.fallback.lookupTemplateV1ByHash(hash)
	}
	return nil, errTemplateV1TemplateNotFound
}

func (r *templateV1BufferedRunsResolver) nextTemplateV1ID() (uint64, error) {
	if r == nil {
		return 0, errTemplateV1MissingResolver
	}
	key := templateV1NextIDKey()
	for i := len(r.runs) - 1; i >= 0; i-- {
		run := r.runs[i]
		if run == nil {
			continue
		}
		value, _, flags, found := run.GetEntry(key)
		if !found || flags&node.FlagTombstone != 0 {
			continue
		}
		return decodeTemplateV1ID(value)
	}
	if r.fallback != nil {
		return r.fallback.nextTemplateV1ID()
	}
	return 1, nil
}

func (r *templateV1BufferedRunsResolver) cacheTemplate(tpl *templateV1Template) {
	if r.byID == nil {
		r.byID = make(map[uint64]*templateV1Template)
	}
	if r.byHash == nil {
		r.byHash = make(map[[32]byte]*templateV1Template)
	}
	r.byID[tpl.id] = tpl
	r.byHash[tpl.hash] = tpl
}

func sortTemplateV1Records(records []templateV1Record) {
	slices.SortFunc(records, func(a, b templateV1Record) int {
		return bytes.Compare(a.hash[:], b.hash[:])
	})
}

func dedupeTemplateV1Records(records []templateV1Record) ([]templateV1Record, error) {
	if len(records) <= 1 {
		return records, nil
	}
	out := records[:1]
	for _, record := range records[1:] {
		last := &out[len(out)-1]
		if record.hash != last.hash {
			out = append(out, record)
			continue
		}
		if record.id != last.id || record.fieldCount != last.fieldCount || !bytes.Equal(record.raw, last.raw) {
			return nil, errors.New("collections: template-v1 template hash collision")
		}
	}
	return out, nil
}

func EncodeTemplateV1Document(fields []string, values []any) ([]byte, error) {
	return encodeTemplateV1FieldsWithRecordFilter(fields, values, nil)
}

type TemplateV1Encoder struct {
	emitted         map[[32]byte]struct{}
	ids             map[[32]byte]uint64
	scope           templateV1EncoderScope
	hasScope        bool
	shapeCache      *templateV1EncoderShapeCache
	lastFieldsInput []string
	lastFieldOrder  []int
	lastFieldsHash  [32]byte
}

type templateV1EncoderScope struct {
	db         *backenddb.DB
	collection string
}

func (e *TemplateV1Encoder) Reset() {
	e.emitted = nil
	e.ids = nil
	e.scope = templateV1EncoderScope{}
	e.hasScope = false
	e.shapeCache = nil
	e.lastFieldsInput = nil
	e.lastFieldOrder = nil
	e.lastFieldsHash = [32]byte{}
}

// EncodeDocumentJSON parses a JSON object document and encodes it directly to
// template-v1 wire format using pooled streaming scratch. When all object
// shapes in the document have learned template IDs, it emits TD1D directly in
// one pass without TD1H conversion; otherwise it falls back to TD1I/TD1H.
func (e *TemplateV1Encoder) EncodeDocumentJSON(raw []byte) ([]byte, error) {
	s := getTemplateV1JSONStreamEncoder()
	out, err := s.encodeDocument(raw, e)
	putTemplateV1JSONStreamEncoder(s)
	return out, err
}

func (e *TemplateV1Encoder) matchesLastFields(fields []string) bool {
	if len(fields) == 0 || len(fields) != len(e.lastFieldsInput) {
		return false
	}
	for i := range fields {
		if fields[i] != e.lastFieldsInput[i] {
			return false
		}
	}
	return true
}

func appendTemplateV1FastScalar(dst []byte, value any) ([]byte, bool, error) {
	switch v := value.(type) {
	case nil:
		return append(dst, templateV1KindNull), true, nil
	case string:
		dst = append(dst, templateV1KindString)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v)))
		return append(dst, v...), true, nil
	case []byte:
		dst = append(dst, templateV1KindBytes)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v)))
		return append(dst, v...), true, nil
	case bool:
		if v {
			return append(dst, templateV1KindTrue), true, nil
		}
		return append(dst, templateV1KindFalse), true, nil
	case float64:
		dst = append(dst, templateV1KindFloat64)
		var scratch [8]byte
		binary.BigEndian.PutUint64(scratch[:], math.Float64bits(v))
		return append(dst, scratch[:]...), true, nil
	case int:
		var numBuf [24]byte
		b := strconv.AppendInt(numBuf[:0], int64(v), 10)
		dst = append(dst, templateV1KindJSONNumber, byte(len(b)))
		return append(dst, b...), true, nil
	case int64:
		var numBuf [24]byte
		b := strconv.AppendInt(numBuf[:0], v, 10)
		dst = append(dst, templateV1KindJSONNumber, byte(len(b)))
		return append(dst, b...), true, nil
	case uint64:
		var numBuf [24]byte
		b := strconv.AppendUint(numBuf[:0], v, 10)
		dst = append(dst, templateV1KindJSONNumber, byte(len(b)))
		return append(dst, b...), true, nil
	case json.Number:
		out, err := appendTemplateV1JSONNumber(dst, v)
		return out, true, err
	default:
		return dst, false, nil
	}
}

func (e *TemplateV1Encoder) tryEncodeFlatLearnedDocument(fields []string, values []any) ([]byte, bool, error) {
	if e == nil || len(e.ids) == 0 || !e.matchesLastFields(fields) {
		return nil, false, nil
	}
	rootID := e.ids[e.lastFieldsHash]
	if rootID == 0 {
		return nil, false, nil
	}
	order := e.lastFieldOrder
	fieldCount := len(order)
	// Estimate exact payload size so we allocate the final buffer once.
	estVals := fieldCount * 2
	for _, srcPos := range order {
		switch v := values[srcPos].(type) {
		case nil, bool:
		case string:
			estVals += len(v) + 2
		case []byte:
			estVals += len(v) + 2
		case float64:
			estVals += 8
		case int, int64, uint64:
			estVals += 21
		case json.Number:
			estVals += len(v) + 2
		default:
			return nil, false, nil
		}
	}
	if fieldCount < td1sSlottedMinFields {
		out := make([]byte, 0, len(templateV1StoredMagic)+binary.MaxVarintLen64+estVals)
		out = append(out, templateV1StoredMagic...)
		out = appendTemplateV1Uvarint(out, rootID)
		for _, srcPos := range order {
			var ok bool
			var err error
			out, ok, err = appendTemplateV1FastScalar(out, values[srcPos])
			if err != nil {
				return nil, true, fmt.Errorf("collections: template-v1 field %q: %w", fields[srcPos], err)
			}
			if !ok {
				return nil, false, nil
			}
		}
		return out, true, nil
	}
	var stackOffsets [64]int
	var offsets []int
	if fieldCount-1 <= len(stackOffsets) {
		offsets = stackOffsets[:fieldCount-1]
	} else {
		offsets = make([]int, fieldCount-1)
	}
	valBuf := make([]byte, 0, estVals)
	for i, srcPos := range order {
		if i > 0 {
			offsets[i-1] = len(valBuf)
		}
		var ok bool
		var err error
		valBuf, ok, err = appendTemplateV1FastScalar(valBuf, values[srcPos])
		if err != nil {
			return nil, true, fmt.Errorf("collections: template-v1 field %q: %w", fields[srcPos], err)
		}
		if !ok {
			return nil, false, nil
		}
	}
	_, _, tableLen := td1sMeta(fieldCount, len(valBuf))
	out := make([]byte, 0, len(templateV1StoredMagic)+1+2*binary.MaxVarintLen64+tableLen+len(valBuf))
	out = append(out, templateV1StoredMagic...)
	out = append(out, td1sSlottedRootSentinel)
	out = appendTemplateV1Uvarint(out, rootID)
	out = td1sAppendSlottedPayload(out, fieldCount, offsets, valBuf)
	return out, true, nil
}

func (e *TemplateV1Encoder) EncodeDocument(fields []string, values []any) ([]byte, error) {
	if len(fields) != len(values) {
		return nil, errors.New("collections: template-v1 field/value length mismatch")
	}
	if fastOut, ok, err := e.tryEncodeFlatLearnedDocument(fields, values); ok || err != nil {
		return fastOut, err
	}
	var state templateV1BuildState
	root, order, err := state.encodeFieldsWithOrder(fields, values)
	if err != nil {
		return nil, err
	}
	if e != nil && state.hasRecord && len(fields) > 0 && !e.matchesLastFields(fields) {
		e.lastFieldsInput = append(e.lastFieldsInput[:0], fields...)
		e.lastFieldOrder = append(e.lastFieldOrder[:0], order...)
		e.lastFieldsHash = state.firstRecord.hash
	}
	if stored, ok, err := e.encodeStoredDocumentWithLearnedTemplates(root, &state); ok || err != nil {
		return stored, err
	}
	return encodeTemplateV1RootWithRecords(root, &state, e.includeTemplateV1Record)
}

func (e *TemplateV1Encoder) includeTemplateV1Record(record templateV1Record) bool {
	if e == nil {
		return true
	}
	if id := e.ids[record.hash]; id != 0 {
		return false
	}
	if e.emitted == nil {
		e.emitted = make(map[[32]byte]struct{})
	}
	if _, exists := e.emitted[record.hash]; exists {
		return false
	}
	e.emitted[record.hash] = struct{}{}
	return true
}

func (e *TemplateV1Encoder) learnedTemplateV1ScopeMismatch(collection *Collection) bool {
	return e != nil && len(e.ids) > 0 && e.hasScope && e.scope != templateV1EncoderScopeForCollection(collection)
}

func (e *TemplateV1Encoder) allowsTemplateV1StoredDocuments(collection *Collection) bool {
	return e != nil && len(e.ids) > 0 && e.hasScope && e.scope == templateV1EncoderScopeForCollection(collection)
}

func (e *TemplateV1Encoder) learnTemplateV1Templates(collection *Collection, templates []templateV1LearnedTemplate) {
	if e == nil || len(templates) == 0 {
		return
	}
	scope := templateV1EncoderScopeForCollection(collection)
	if e.hasScope && e.scope != scope {
		e.emitted = nil
		e.ids = nil
		e.shapeCache = nil
	}
	e.scope = scope
	e.hasScope = true
	if e.ids == nil {
		e.ids = make(map[[32]byte]uint64, len(templates))
	}
	for _, tpl := range templates {
		if tpl.id == 0 {
			continue
		}
		e.ids[tpl.hash] = tpl.id
	}
}

func templateV1EncoderScopeForCollection(collection *Collection) templateV1EncoderScope {
	if collection == nil {
		return templateV1EncoderScope{}
	}
	database := collection.db
	if collection.nativeJSON != nil {
		database = collection.nativeJSON.db
	}
	return templateV1EncoderScope{db: database, collection: collection.collectionName()}
}

func (e *TemplateV1Encoder) encodeStoredDocumentWithLearnedTemplates(root []byte, state *templateV1BuildState) ([]byte, bool, error) {
	if e == nil || state == nil || !state.hasRecord || len(e.ids) == 0 {
		return nil, false, nil
	}
	rootID := e.ids[state.firstRecord.hash]
	if rootID == 0 || !state.allRecordsHaveKnownIDs(e.ids) {
		return nil, false, nil
	}
	if !hasTemplateV1Magic(root, templateV1InsertDocumentMagic) || len(root) < len(templateV1InsertDocumentMagic)+32 {
		return nil, false, errors.New("collections: malformed template-v1 insert document")
	}
	values := root[len(templateV1InsertDocumentMagic)+32:]
	fieldCount := state.firstRecord.fieldCount
	if fieldCount >= td1sSlottedMinFields {
		var stackOffsets [64]int
		needsConversion, offsets, err := td1sScanValuesAndOffsets(values, fieldCount, stackOffsets[:0])
		if err != nil {
			return nil, false, err
		}
		var valBytes []byte
		if !needsConversion {
			valBytes = values
		} else {
			valBytes = make([]byte, 0, len(values))
			pos := 0
			for i := 0; i < fieldCount; i++ {
				if i > 0 {
					offsets[i-1] = len(valBytes)
				}
				valBytes, err = state.appendKnownIDValue(valBytes, values, &pos, e.ids)
				if err != nil {
					return nil, false, err
				}
			}
			if pos != len(values) {
				return nil, false, errors.New("collections: trailing template-v1 object values")
			}
		}
		_, _, tableLen := td1sMeta(fieldCount, len(valBytes))
		out := make([]byte, 0, len(templateV1StoredMagic)+1+2*binary.MaxVarintLen64+tableLen+len(valBytes))
		out = append(out, templateV1StoredMagic...)
		out = append(out, td1sSlottedRootSentinel)
		out = appendTemplateV1Uvarint(out, rootID)
		out = td1sAppendSlottedPayload(out, fieldCount, offsets, valBytes)
		return out, true, nil
	}
	needsConversion, err := templateV1ValuesNeedHashConversion(values, fieldCount)
	if err != nil {
		return nil, false, err
	}
	out := make([]byte, 0, len(root)-32+binary.MaxVarintLen64)
	out = append(out, templateV1StoredMagic...)
	out = appendTemplateV1Uvarint(out, rootID)
	if !needsConversion {
		out = append(out, values...)
		return out, true, nil
	}
	pos := 0
	for i := 0; i < fieldCount; i++ {
		out, err = state.appendKnownIDValue(out, values, &pos, e.ids)
		if err != nil {
			return nil, false, err
		}
	}
	if pos != len(values) {
		return nil, false, errors.New("collections: trailing template-v1 object values")
	}
	return out, true, nil
}

func EncodeTemplateV1DocumentJSON(raw []byte) ([]byte, error) {
	s := getTemplateV1JSONStreamEncoder()
	out, err := s.encodeDocument(raw, nil)
	putTemplateV1JSONStreamEncoder(s)
	return out, err
}

const templateV1JSONHexDigits = "0123456789abcdef"

// templateV1JSONHTMLSafeSet mirrors Go's encoding/json htmlSafeSet for ASCII bytes.
var templateV1JSONHTMLSafeSet = [utf8.RuneSelf]bool{
	' ':      true,
	'!':      true,
	'"':      false,
	'#':      true,
	'$':      true,
	'%':      true,
	'&':      false,
	'\'':     true,
	'(':      true,
	')':      true,
	'*':      true,
	'+':      true,
	',':      true,
	'-':      true,
	'.':      true,
	'/':      true,
	'0':      true,
	'1':      true,
	'2':      true,
	'3':      true,
	'4':      true,
	'5':      true,
	'6':      true,
	'7':      true,
	'8':      true,
	'9':      true,
	':':      true,
	';':      true,
	'<':      false,
	'=':      true,
	'>':      false,
	'?':      true,
	'@':      true,
	'A':      true,
	'B':      true,
	'C':      true,
	'D':      true,
	'E':      true,
	'F':      true,
	'G':      true,
	'H':      true,
	'I':      true,
	'J':      true,
	'K':      true,
	'L':      true,
	'M':      true,
	'N':      true,
	'O':      true,
	'P':      true,
	'Q':      true,
	'R':      true,
	'S':      true,
	'T':      true,
	'U':      true,
	'V':      true,
	'W':      true,
	'X':      true,
	'Y':      true,
	'Z':      true,
	'[':      true,
	'\\':     false,
	']':      true,
	'^':      true,
	'_':      true,
	'`':      true,
	'a':      true,
	'b':      true,
	'c':      true,
	'd':      true,
	'e':      true,
	'f':      true,
	'g':      true,
	'h':      true,
	'i':      true,
	'j':      true,
	'k':      true,
	'l':      true,
	'm':      true,
	'n':      true,
	'o':      true,
	'p':      true,
	'q':      true,
	'r':      true,
	's':      true,
	't':      true,
	'u':      true,
	'v':      true,
	'w':      true,
	'x':      true,
	'y':      true,
	'z':      true,
	'{':      true,
	'|':      true,
	'}':      true,
	'~':      true,
	'\u007f': true,
}

func appendJSONQuotedString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if templateV1JSONHTMLSafeSet[b] {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '\\', '"':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', templateV1JSONHexDigits[b>>4], templateV1JSONHexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, templateV1JSONHexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}

func appendJSONQuotedBytes(dst []byte, s []byte) []byte {
	dst = append(dst, '"')
	n := len(s)
	i := 0
	for i+4 <= n {
		b0, b1, b2, b3 := s[i], s[i+1], s[i+2], s[i+3]
		if (b0|b1|b2|b3) < utf8.RuneSelf &&
			templateV1JSONHTMLSafeSet[b0] &&
			templateV1JSONHTMLSafeSet[b1] &&
			templateV1JSONHTMLSafeSet[b2] &&
			templateV1JSONHTMLSafeSet[b3] {
			i += 4
			continue
		}
		break
	}
	for i < n {
		b := s[i]
		if b < utf8.RuneSelf && templateV1JSONHTMLSafeSet[b] {
			i++
			continue
		}
		break
	}
	if i == n {
		dst = append(dst, s...)
		return append(dst, '"')
	}
	start := 0
	for i < n {
		if b := s[i]; b < utf8.RuneSelf {
			if templateV1JSONHTMLSafeSet[b] {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '\\', '"':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', templateV1JSONHexDigits[b>>4], templateV1JSONHexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRune(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, templateV1JSONHexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < n {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}

// isValidTemplateV1JSONNumber validates a JSON number token without
// allocating, matching Go's encoding/json.isValidNumber grammar.
func isValidTemplateV1JSONNumber[T ~[]byte | ~string](b T) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[i] == '-' {
		i++
		if i == len(b) {
			return false
		}
	}
	switch {
	case b[i] == '0':
		i++
	case b[i] >= '1' && b[i] <= '9':
		i++
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	default:
		return false
	}
	if i < len(b) && b[i] == '.' {
		i++
		if i == len(b) || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i == len(b) || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == len(b)
}

func appendTemplateV1Float64JSON(dst []byte, v float64) ([]byte, error) {
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return nil, fmt.Errorf("collections: unsupported template-v1 float64 value %v", v)
	}
	abs := math.Abs(v)
	fmtByte := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		fmtByte = 'e'
	}
	start := len(dst)
	dst = strconv.AppendFloat(dst, v, fmtByte, -1, 64)
	if fmtByte == 'e' {
		// Match encoding/json floatEncoder: clean up e-09 to e-9.
		n := len(dst) - start
		if n >= 4 && dst[len(dst)-4] == 'e' && dst[len(dst)-3] == '-' && dst[len(dst)-2] == '0' {
			dst[len(dst)-2] = dst[len(dst)-1]
			dst = dst[:len(dst)-1]
		}
	}
	return dst, nil
}

// appendTemplateV1StoredDocumentJSON streams a stored TD1D (slotted or
// unslotted) template-v1 document directly into dst as canonical JSON bytes,
// avoiding intermediate map[string]any allocations and reflection.
func appendTemplateV1StoredDocumentJSON(dst []byte, raw []byte, resolver templateV1Resolver) ([]byte, error) {
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		return nil, err
	}
	if root.slotted {
		return appendTemplateV1SlottedObjectFieldsJSON(dst, root.templateID, root.values, root.wide, resolver)
	}
	pos := 0
	dst, err = appendTemplateV1ObjectFieldsJSON(dst, root.templateID, root.values, &pos, resolver)
	if err != nil {
		return nil, err
	}
	if pos != len(root.values) {
		return nil, errors.New("collections: trailing template-v1 object values")
	}
	return dst, nil
}

func appendTemplateV1RootWithTemplateJSON(dst []byte, root templateV1ObjectRef, tpl *templateV1Template, resolver templateV1Resolver) ([]byte, error) {
	if root.slotted {
		return appendTemplateV1SlottedObjectWithTemplateJSON(dst, tpl, root.values, root.wide, resolver)
	}
	pos := 0
	var err error
	dst, err = appendTemplateV1ObjectWithTemplateJSON(dst, tpl, root.values, &pos, resolver)
	if err != nil {
		return nil, err
	}
	if pos != len(root.values) {
		return nil, errors.New("collections: trailing template-v1 object values")
	}
	return dst, nil
}

func appendTemplateV1ObjectFieldsJSON(dst []byte, id uint64, raw []byte, pos *int, resolver templateV1Resolver) ([]byte, error) {
	if resolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	return appendTemplateV1ObjectWithTemplateJSON(dst, tpl, raw, pos, resolver)
}

func appendTemplateV1ObjectWithTemplateJSON(dst []byte, tpl *templateV1Template, raw []byte, pos *int, resolver templateV1Resolver) ([]byte, error) {
	if len(tpl.fields) == 0 {
		return append(dst, '{', '}'), nil
	}
	var err error
	if len(tpl.jsonFieldPrefixes) == len(tpl.fields) {
		for i, prefix := range tpl.jsonFieldPrefixes {
			dst = append(dst, prefix...)
			dst, err = appendTemplateV1ValueJSON(dst, raw, pos, resolver)
			if err != nil {
				return nil, fmt.Errorf("collections: template-v1 field %q: %w", tpl.fields[i], err)
			}
		}
		return append(dst, '}'), nil
	}
	dst = append(dst, '{')
	for i, field := range tpl.fields {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONQuotedString(dst, field)
		dst = append(dst, ':')
		dst, err = appendTemplateV1ValueJSON(dst, raw, pos, resolver)
		if err != nil {
			return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
		}
	}
	return append(dst, '}'), nil
}

func appendTemplateV1SlottedObjectFieldsJSON(dst []byte, id uint64, body []byte, wide bool, resolver templateV1Resolver) ([]byte, error) {
	if resolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	return appendTemplateV1SlottedObjectWithTemplateJSON(dst, tpl, body, wide, resolver)
}

func appendTemplateV1SlottedObjectWithTemplateJSON(dst []byte, tpl *templateV1Template, body []byte, wide bool, resolver templateV1Resolver) ([]byte, error) {
	table, fieldValues, err := td1sSplitSlottedBody(body, wide, len(tpl.fields))
	if err != nil {
		return nil, err
	}
	if err := td1sValidateOffsets(table, fieldValues, wide, len(tpl.fields)); err != nil {
		return nil, err
	}
	if len(tpl.fields) == 0 {
		if len(fieldValues) != 0 {
			return nil, errors.New("collections: trailing template-v1 object values")
		}
		return append(dst, '{', '}'), nil
	}
	pos := 0
	if len(tpl.jsonFieldPrefixes) == len(tpl.fields) {
		for i, prefix := range tpl.jsonFieldPrefixes {
			if i > 0 && pos != td1sReadOffset(table, wide, i-1) {
				return nil, errors.New("collections: malformed slotted template-v1 offset table")
			}
			dst = append(dst, prefix...)
			dst, err = appendTemplateV1ValueJSON(dst, fieldValues, &pos, resolver)
			if err != nil {
				return nil, fmt.Errorf("collections: template-v1 field %q: %w", tpl.fields[i], err)
			}
		}
	} else {
		dst = append(dst, '{')
		for i, field := range tpl.fields {
			if i > 0 {
				if pos != td1sReadOffset(table, wide, i-1) {
					return nil, errors.New("collections: malformed slotted template-v1 offset table")
				}
				dst = append(dst, ',')
			}
			dst = appendJSONQuotedString(dst, field)
			dst = append(dst, ':')
			dst, err = appendTemplateV1ValueJSON(dst, fieldValues, &pos, resolver)
			if err != nil {
				return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
			}
		}
	}
	if pos != len(fieldValues) {
		return nil, errors.New("collections: trailing template-v1 object values")
	}
	return append(dst, '}'), nil
}

func appendTemplateV1ValueJSON(dst []byte, raw []byte, pos *int, resolver templateV1Resolver) ([]byte, error) {
	if pos == nil || *pos >= len(raw) {
		return nil, errors.New("collections: malformed template-v1 value")
	}
	p := *pos
	kind := raw[p]
	p++
	*pos = p
	switch kind {
	case templateV1KindNull:
		return append(dst, "null"...), nil
	case templateV1KindFalse:
		return append(dst, "false"...), nil
	case templateV1KindTrue:
		return append(dst, "true"...), nil
	case templateV1KindFloat64:
		if len(raw)-p < 8 {
			return nil, errors.New("collections: malformed template-v1 number")
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(raw[p:]))
		*pos = p + 8
		return appendTemplateV1Float64JSON(dst, v)
	case templateV1KindInt64:
		if len(raw)-p < 8 {
			return nil, errors.New("collections: malformed template-v1 int64")
		}
		v := int64(binary.LittleEndian.Uint64(raw[p:]))
		*pos = p + 8
		return strconv.AppendInt(dst, v, 10), nil
	case templateV1KindUint64:
		if len(raw)-p < 8 {
			return nil, errors.New("collections: malformed template-v1 uint64")
		}
		v := binary.LittleEndian.Uint64(raw[p:])
		*pos = p + 8
		return strconv.AppendUint(dst, v, 10), nil
	case templateV1KindBytes:
		var n uint64
		if p < len(raw) && raw[p] < 0x80 {
			n = uint64(raw[p])
			p++
			*pos = p
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return nil, err
			}
			p = *pos
		}
		if n > uint64(len(raw)-p) {
			return nil, errors.New("collections: malformed template-v1 bytes")
		}
		valueEnd := p + int(n)
		*pos = valueEnd
		dst = append(dst, '"')
		dst = base64.StdEncoding.AppendEncode(dst, raw[p:valueEnd])
		return append(dst, '"'), nil
	case templateV1KindJSONNumber:
		var n uint64
		if p < len(raw) && raw[p] < 0x80 {
			n = uint64(raw[p])
			p++
			*pos = p
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return nil, err
			}
			p = *pos
		}
		if n > uint64(len(raw)-p) {
			return nil, errors.New("collections: malformed template-v1 JSON number")
		}
		valueEnd := p + int(n)
		numBytes := raw[p:valueEnd]
		*pos = valueEnd
		if len(numBytes) == 0 {
			return nil, errors.New("collections: empty template-v1 JSON number")
		}
		if !isValidTemplateV1JSONNumber(numBytes) {
			return nil, fmt.Errorf("collections: invalid template-v1 JSON number %q", string(numBytes))
		}
		return append(dst, numBytes...), nil
	case templateV1KindString:
		var n uint64
		if p < len(raw) && raw[p] < 0x80 {
			n = uint64(raw[p])
			p++
			*pos = p
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return nil, err
			}
			p = *pos
		}
		if n > uint64(len(raw)-p) {
			return nil, errors.New("collections: malformed template-v1 string")
		}
		valueEnd := p + int(n)
		strBytes := raw[p:valueEnd]
		*pos = valueEnd
		return appendJSONQuotedBytes(dst, strBytes), nil
	case templateV1KindArray:
		var count uint64
		if p < len(raw) && raw[p] < 0x80 {
			count = uint64(raw[p])
			p++
			*pos = p
		} else {
			var err error
			count, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return nil, err
			}
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return nil, err
		}
		dst = append(dst, '[')
		var err error
		for i := uint64(0); i < count; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst, err = appendTemplateV1ValueJSON(dst, raw, pos, resolver)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case templateV1KindObject:
		var id uint64
		if p < len(raw) && raw[p] > 0 && raw[p] < 0x80 {
			id = uint64(raw[p])
			*pos = p + 1
		} else {
			var err error
			id, err = readTemplateV1TemplateID(raw, pos)
			if err != nil {
				return nil, fmt.Errorf("collections: malformed template-v1 object: %w", err)
			}
		}
		return appendTemplateV1ObjectFieldsJSON(dst, id, raw, pos, resolver)
	case templateV1KindSlottedObject:
		ref, err := td1sReadStoredSlottedObject(raw, pos)
		if err != nil {
			return nil, err
		}
		return appendTemplateV1SlottedObjectFieldsJSON(dst, ref.templateID, ref.values, ref.wide, resolver)
	default:
		return nil, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func templateV1StoredDocumentJSON(raw []byte, resolver templateV1Resolver) ([]byte, error) {
	dst := make([]byte, 0, len(raw)*2+32)
	return appendTemplateV1StoredDocumentJSON(dst, raw, resolver)
}

func templateV1StoredDocumentObject(raw []byte, resolver templateV1Resolver) (map[string]any, error) {
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		return nil, err
	}
	if root.slotted {
		return td1sDecodeSlottedObjectFields(root.templateID, root.values, root.wide, resolver)
	}
	pos := 0
	obj, err := decodeTemplateV1ObjectFields(root.templateID, root.values, &pos, resolver)
	if err != nil {
		return nil, err
	}
	if pos != len(root.values) {
		return nil, errors.New("collections: trailing template-v1 object values")
	}
	return obj, nil
}

func decodeTemplateV1ObjectFields(id uint64, raw []byte, pos *int, resolver templateV1Resolver) (map[string]any, error) {
	if resolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(tpl.fields))
	for _, field := range tpl.fields {
		value, err := decodeTemplateV1Value(raw, pos, resolver)
		if err != nil {
			return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
		}
		out[field] = value
	}
	return out, nil
}

func decodeTemplateV1Value(raw []byte, pos *int, resolver templateV1Resolver) (any, error) {
	if pos == nil || *pos >= len(raw) {
		return nil, errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos = *pos + 1
	switch kind {
	case templateV1KindNull:
		return nil, nil
	case templateV1KindFalse:
		return false, nil
	case templateV1KindTrue:
		return true, nil
	case templateV1KindFloat64:
		if len(raw)-*pos < 8 {
			return nil, errors.New("collections: malformed template-v1 number")
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(raw[*pos:]))
		*pos += 8
		return v, nil
	case templateV1KindInt64:
		if len(raw)-*pos < 8 {
			return nil, errors.New("collections: malformed template-v1 int64")
		}
		v := int64(binary.LittleEndian.Uint64(raw[*pos:]))
		*pos += 8
		return v, nil
	case templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return nil, errors.New("collections: malformed template-v1 uint64")
		}
		v := binary.LittleEndian.Uint64(raw[*pos:])
		*pos += 8
		return v, nil
	case templateV1KindBytes:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, err
		}
		if n > uint64(len(raw)-*pos) {
			return nil, errors.New("collections: malformed template-v1 bytes")
		}
		valueEnd := *pos + int(n)
		value := bytes.Clone(raw[*pos:valueEnd])
		*pos = valueEnd
		return value, nil
	case templateV1KindJSONNumber:
		return readTemplateV1JSONNumber(raw, pos)
	case templateV1KindString:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, err
		}
		if n > uint64(len(raw)-*pos) {
			return nil, errors.New("collections: malformed template-v1 string")
		}
		valueEnd := *pos + int(n)
		value := string(raw[*pos:valueEnd])
		*pos = valueEnd
		return value, nil
	case templateV1KindArray:
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return nil, err
		}
		values := make([]any, 0, templateV1ArrayInitialCap(count))
		for i := uint64(0); i < count; i++ {
			value, err := decodeTemplateV1Value(raw, pos, resolver)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
		return values, nil
	case templateV1KindObject:
		id, err := readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return nil, fmt.Errorf("collections: malformed template-v1 object: %w", err)
		}
		return decodeTemplateV1ObjectFields(id, raw, pos, resolver)
	case templateV1KindSlottedObject:
		ref, err := td1sReadStoredSlottedObject(raw, pos)
		if err != nil {
			return nil, err
		}
		return td1sDecodeSlottedObjectFields(ref.templateID, ref.values, ref.wide, resolver)
	default:
		return nil, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func encodeTemplateV1ObjectMap(obj map[string]any) ([]byte, error) {
	return encodeTemplateV1ObjectMapWithRecordFilter(obj, nil)
}

func encodeTemplateV1ObjectMapWithRecordFilter(obj map[string]any, includeRecord func(templateV1Record) bool) ([]byte, error) {
	var state templateV1BuildState
	root, err := state.encodeObject(obj)
	if err != nil {
		return nil, err
	}
	return encodeTemplateV1RootWithRecords(root, &state, includeRecord)
}

func encodeTemplateV1FieldsWithRecordFilter(fields []string, values []any, includeRecord func(templateV1Record) bool) ([]byte, error) {
	if len(fields) != len(values) {
		return nil, errors.New("collections: template-v1 field/value length mismatch")
	}
	var state templateV1BuildState
	root, err := state.encodeFields(fields, values)
	if err != nil {
		return nil, err
	}
	return encodeTemplateV1RootWithRecords(root, &state, includeRecord)
}

func encodeTemplateV1RootWithRecords(root []byte, state *templateV1BuildState, includeRecord func(templateV1Record) bool) ([]byte, error) {
	if state == nil || !state.hasRecord {
		return root, nil
	}
	if len(state.records) == 0 {
		record := state.firstRecord
		if includeRecord != nil && !includeRecord(record) {
			return root, nil
		}
		return encodeTemplateV1RootWithSingleRecord(root, record), nil
	}

	var stackRecords [4]templateV1Record
	records := stackRecords[:0]
	records = append(records, state.firstRecord)
	records = append(records, state.records...)
	if includeRecord != nil {
		selected := records[:0]
		for _, record := range records {
			if includeRecord(record) {
				selected = append(selected, record)
			}
		}
		records = selected
	}
	sortTemplateV1Records(records)
	if len(records) == 0 {
		return root, nil
	}
	return encodeTemplateV1RootWithRecordSlice(root, records), nil
}

func encodeTemplateV1RootWithSingleRecord(root []byte, record templateV1Record) []byte {
	out := make([]byte, 0, len(templateV1InputMagic)+binary.MaxVarintLen64+32+binary.MaxVarintLen64+len(record.raw)+len(root))
	out = append(out, templateV1InputMagic...)
	out = appendTemplateV1Uvarint(out, 1)
	out = append(out, record.hash[:]...)
	out = appendTemplateV1Uvarint(out, uint64(len(record.raw)))
	out = append(out, record.raw...)
	out = append(out, root...)
	return out
}

func encodeTemplateV1RootWithRecordSlice(root []byte, records []templateV1Record) []byte {
	out := make([]byte, 0, len(templateV1InputMagic)+len(root)+len(records)*48)
	out = append(out, templateV1InputMagic...)
	out = appendTemplateV1Uvarint(out, uint64(len(records)))
	for _, record := range records {
		out = append(out, record.hash[:]...)
		out = appendTemplateV1Uvarint(out, uint64(len(record.raw)))
		out = append(out, record.raw...)
	}
	out = append(out, root...)
	return out
}

type templateV1BuildState struct {
	firstRecord templateV1Record
	hasRecord   bool
	records     []templateV1Record
}

func (s *templateV1BuildState) addRecord(record templateV1Record) {
	if !s.hasRecord {
		s.firstRecord = record
		s.hasRecord = true
		return
	}
	if s.firstRecord.hash == record.hash {
		return
	}
	for _, existing := range s.records {
		if existing.hash == record.hash {
			return
		}
	}
	s.records = append(s.records, record)
}

func (s *templateV1BuildState) allRecordsHaveKnownIDs(ids map[[32]byte]uint64) bool {
	if s == nil || !s.hasRecord || ids[s.firstRecord.hash] == 0 {
		return false
	}
	for _, record := range s.records {
		if ids[record.hash] == 0 {
			return false
		}
	}
	return true
}

func (s *templateV1BuildState) recordByHash(hash [32]byte) (templateV1Record, bool) {
	if s == nil || !s.hasRecord {
		return templateV1Record{}, false
	}
	if s.firstRecord.hash == hash {
		return s.firstRecord, true
	}
	for _, record := range s.records {
		if record.hash == hash {
			return record, true
		}
	}
	return templateV1Record{}, false
}

func (s *templateV1BuildState) appendKnownIDValue(dst []byte, raw []byte, pos *int, ids map[[32]byte]uint64) ([]byte, error) {
	if pos == nil || *pos >= len(raw) {
		return nil, errors.New("collections: malformed template-v1 value")
	}
	start := *pos
	kind := raw[*pos]
	*pos = *pos + 1
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		return append(dst, raw[start:*pos]...), nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return nil, errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return append(dst, raw[start:*pos]...), nil
	case templateV1KindJSONNumber:
		if _, err := readTemplateV1JSONNumberBytes(raw, pos); err != nil {
			return nil, err
		}
		return append(dst, raw[start:*pos]...), nil
	case templateV1KindString, templateV1KindBytes:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, err
		}
		if n > uint64(len(raw)-*pos) {
			return nil, errors.New("collections: malformed template-v1 string")
		}
		*pos += int(n)
		return append(dst, raw[start:*pos]...), nil
	case templateV1KindArray:
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return nil, err
		}
		dst = append(dst, raw[start:*pos]...)
		for i := uint64(0); i < count; i++ {
			dst, err = s.appendKnownIDValue(dst, raw, pos, ids)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case templateV1KindObject:
		var hash [32]byte
		if len(raw)-*pos < len(hash) {
			return nil, errors.New("collections: malformed template-v1 object")
		}
		copy(hash[:], raw[*pos:*pos+len(hash)])
		*pos += len(hash)
		id := ids[hash]
		if id == 0 {
			return nil, errTemplateV1TemplateNotFound
		}
		record, ok := s.recordByHash(hash)
		if !ok {
			return nil, errTemplateV1TemplateNotFound
		}
		dst = append(dst, kind)
		dst = appendTemplateV1Uvarint(dst, id)
		for i := 0; i < record.fieldCount; i++ {
			var err error
			dst, err = s.appendKnownIDValue(dst, raw, pos, ids)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case templateV1KindSlottedObject:
		hash, body, wide, err := td1sReadHashSlottedObject(raw, pos)
		if err != nil {
			return nil, err
		}
		id := ids[hash]
		if id == 0 {
			return nil, errTemplateV1TemplateNotFound
		}
		record, ok := s.recordByHash(hash)
		if !ok {
			return nil, errTemplateV1TemplateNotFound
		}
		table, fieldValues, err := td1sSplitSlottedBody(body, wide, record.fieldCount)
		if err != nil {
			return nil, err
		}
		if err := td1sValidateOffsets(table, fieldValues, wide, record.fieldCount); err != nil {
			return nil, err
		}
		var stackOffsets [16]int
		var offsets []int
		if record.fieldCount-1 <= len(stackOffsets) {
			offsets = stackOffsets[:record.fieldCount-1]
		} else {
			offsets = make([]int, record.fieldCount-1)
		}
		valBuf := make([]byte, 0, len(fieldValues))
		subPos := 0
		for i := 0; i < record.fieldCount; i++ {
			if i > 0 {
				offsets[i-1] = len(valBuf)
			}
			valBuf, err = s.appendKnownIDValue(valBuf, fieldValues, &subPos, ids)
			if err != nil {
				return nil, err
			}
		}
		if subPos != len(fieldValues) {
			return nil, errors.New("collections: trailing template-v1 object values")
		}
		dst = append(dst, templateV1KindSlottedObject)
		dst = appendTemplateV1Uvarint(dst, id)
		return td1sAppendSlottedPayload(dst, record.fieldCount, offsets, valBuf), nil
	default:
		return nil, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func (s *templateV1BuildState) encodeFields(fields []string, values []any) ([]byte, error) {
	out, _, err := s.encodeFieldsWithOrder(fields, values)
	return out, err
}

func (s *templateV1BuildState) encodeFieldsWithOrder(fields []string, values []any) ([]byte, []int, error) {
	var stackOrder [16]int
	order := stackOrder[:0]
	if len(fields) <= len(stackOrder) {
		order = stackOrder[:len(fields)]
	} else {
		order = make([]int, len(fields))
	}
	for i := range order {
		order[i] = i
	}
	if len(order) <= 32 {
		for i := 1; i < len(order); i++ {
			cur := order[i]
			curKey := fields[cur]
			j := i - 1
			for j >= 0 && fields[order[j]] > curKey {
				order[j+1] = order[j]
				j--
			}
			order[j+1] = cur
		}
	} else {
		slices.SortFunc(order, func(a, b int) int {
			return strings.Compare(fields[a], fields[b])
		})
	}

	var stackFields [16]string
	sortedFields := stackFields[:0]
	if len(fields) <= len(stackFields) {
		sortedFields = stackFields[:len(fields)]
	} else {
		sortedFields = make([]string, len(fields))
	}
	for sortedPos, sourcePos := range order {
		field := fields[sourcePos]
		if err := validateTemplateV1FieldName(field); err != nil {
			return nil, nil, err
		}
		if sortedPos > 0 && sortedFields[sortedPos-1] == field {
			return nil, nil, fmt.Errorf("collections: duplicate template-v1 field %q", field)
		}
		sortedFields[sortedPos] = field
	}

	record, err := buildTemplateV1Record(sortedFields)
	if err != nil {
		return nil, nil, err
	}
	s.addRecord(record)
	out := make([]byte, 0, len(templateV1InsertDocumentMagic)+32+len(fields)*8)
	out = append(out, templateV1InsertDocumentMagic...)
	out = append(out, record.hash[:]...)
	for _, sourcePos := range order {
		field := fields[sourcePos]
		out, err = s.appendValue(out, values[sourcePos])
		if err != nil {
			return nil, nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
		}
	}
	return out, order, nil
}

func (s *templateV1BuildState) encodeObject(obj map[string]any) ([]byte, error) {
	fields := make([]string, 0, len(obj))
	for field := range obj {
		if err := validateTemplateV1FieldName(field); err != nil {
			return nil, err
		}
		fields = append(fields, field)
	}
	sort.Strings(fields)
	record, err := buildTemplateV1Record(fields)
	if err != nil {
		return nil, err
	}
	s.addRecord(record)
	out := make([]byte, 0, len(templateV1InsertDocumentMagic)+32+len(fields)*8)
	out = append(out, templateV1InsertDocumentMagic...)
	out = append(out, record.hash[:]...)
	for _, field := range fields {
		out, err = s.appendValue(out, obj[field])
		if err != nil {
			return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
		}
	}
	return out, nil
}

func (s *templateV1BuildState) appendObjectValue(dst []byte, obj map[string]any) ([]byte, error) {
	fields := make([]string, 0, len(obj))
	for field := range obj {
		if err := validateTemplateV1FieldName(field); err != nil {
			return nil, err
		}
		fields = append(fields, field)
	}
	sort.Strings(fields)
	record, err := buildTemplateV1Record(fields)
	if err != nil {
		return nil, err
	}
	s.addRecord(record)
	if len(fields) >= td1sSlottedMinFields {
		var stackOffsets [16]int
		var offsets []int
		if len(fields)-1 <= len(stackOffsets) {
			offsets = stackOffsets[:len(fields)-1]
		} else {
			offsets = make([]int, len(fields)-1)
		}
		valBuf := make([]byte, 0, len(fields)*8)
		for i, field := range fields {
			if i > 0 {
				offsets[i-1] = len(valBuf)
			}
			valBuf, err = s.appendValue(valBuf, obj[field])
			if err != nil {
				return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
			}
		}
		dst = append(dst, templateV1KindSlottedObject)
		dst = append(dst, record.hash[:]...)
		return td1sAppendSlottedPayload(dst, len(fields), offsets, valBuf), nil
	}
	dst = append(dst, templateV1KindObject)
	dst = append(dst, record.hash[:]...)
	for _, field := range fields {
		dst, err = s.appendValue(dst, obj[field])
		if err != nil {
			return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
		}
	}
	return dst, nil
}

func appendTemplateV1JSONNumber(dst []byte, n json.Number) ([]byte, error) {
	if err := validateTemplateV1JSONNumber(n); err != nil {
		return nil, err
	}
	literal := n.String()
	dst = append(dst, templateV1KindJSONNumber)
	dst = appendTemplateV1Uvarint(dst, uint64(len(literal)))
	return append(dst, literal...), nil
}

func validateTemplateV1JSONNumber(n json.Number) error {
	s := n.String()
	if s == "" {
		return errors.New("collections: empty template-v1 JSON number")
	}
	if !isValidTemplateV1JSONNumber(s) {
		return fmt.Errorf("collections: invalid template-v1 JSON number %q", s)
	}
	return nil
}

func readTemplateV1JSONNumberBytes(raw []byte, pos *int) ([]byte, error) {
	n, err := readTemplateV1Uvarint(raw, pos)
	if err != nil {
		return nil, err
	}
	if n > uint64(len(raw)-*pos) {
		return nil, errors.New("collections: malformed template-v1 JSON number")
	}
	valueEnd := *pos + int(n)
	numBytes := raw[*pos:valueEnd]
	*pos = valueEnd
	if len(numBytes) == 0 {
		return nil, errors.New("collections: empty template-v1 JSON number")
	}
	if !isValidTemplateV1JSONNumber(numBytes) {
		return nil, fmt.Errorf("collections: invalid template-v1 JSON number %q", string(numBytes))
	}
	return numBytes, nil
}

func readTemplateV1JSONNumber(raw []byte, pos *int) (json.Number, error) {
	numBytes, err := readTemplateV1JSONNumberBytes(raw, pos)
	if err != nil {
		return "", err
	}
	return json.Number(string(numBytes)), nil
}

func templateV1JSONNumberString(raw []byte) (string, bool, error) {
	if len(raw) == 0 || raw[0] != templateV1KindJSONNumber {
		return "", false, nil
	}
	pos := 1
	n, err := readTemplateV1JSONNumber(raw, &pos)
	if err != nil {
		return "", true, err
	}
	if pos != len(raw) {
		return "", true, errors.New("collections: trailing template-v1 JSON number bytes")
	}
	return n.String(), true, nil
}

func (s *templateV1BuildState) appendValue(dst []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(dst, templateV1KindNull), nil
	case string:
		dst = append(dst, templateV1KindString)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v)))
		return append(dst, v...), nil
	case []byte:
		dst = append(dst, templateV1KindBytes)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v)))
		return append(dst, v...), nil
	case bool:
		if v {
			return append(dst, templateV1KindTrue), nil
		}
		return append(dst, templateV1KindFalse), nil
	case float64:
		dst = append(dst, templateV1KindFloat64)
		var scratch [8]byte
		binary.BigEndian.PutUint64(scratch[:], math.Float64bits(v))
		return append(dst, scratch[:]...), nil
	case int:
		var numBuf [24]byte
		b := strconv.AppendInt(numBuf[:0], int64(v), 10)
		dst = append(dst, templateV1KindJSONNumber, byte(len(b)))
		return append(dst, b...), nil
	case int64:
		var numBuf [24]byte
		b := strconv.AppendInt(numBuf[:0], v, 10)
		dst = append(dst, templateV1KindJSONNumber, byte(len(b)))
		return append(dst, b...), nil
	case uint64:
		var numBuf [24]byte
		b := strconv.AppendUint(numBuf[:0], v, 10)
		dst = append(dst, templateV1KindJSONNumber, byte(len(b)))
		return append(dst, b...), nil
	case json.Number:
		return appendTemplateV1JSONNumber(dst, v)
	case []any:
		dst = append(dst, templateV1KindArray)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v)))
		var err error
		for _, item := range v {
			dst, err = s.appendValue(dst, item)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case []string:
		dst = append(dst, templateV1KindArray)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v)))
		var err error
		for _, item := range v {
			dst, err = s.appendValue(dst, item)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case map[string]any:
		return s.appendObjectValue(dst, v)
	default:
		return nil, fmt.Errorf("unsupported template-v1 value type %T", value)
	}
}

func buildTemplateV1Record(fields []string) (templateV1Record, error) {
	raw := make([]byte, 0, len(templateV1RecordMagic)+len(fields)*8)
	raw = append(raw, templateV1RecordMagic...)
	raw = appendTemplateV1Uvarint(raw, uint64(len(fields)))
	for _, field := range fields {
		if err := validateTemplateV1FieldName(field); err != nil {
			return templateV1Record{}, err
		}
		raw = appendTemplateV1Uvarint(raw, uint64(len(field)))
		raw = append(raw, field...)
	}
	hash := sha256.Sum256(raw)
	return templateV1Record{
		hash:       hash,
		raw:        raw,
		fieldCount: len(fields),
	}, nil
}

func parseTemplateV1Record(raw []byte) (templateV1Record, error) {
	pos := 0
	if !consumeMagic(raw, &pos, templateV1RecordMagic) {
		return templateV1Record{}, errors.New("collections: malformed template-v1 template record")
	}
	fieldCount, err := readTemplateV1Uvarint(raw, &pos)
	if err != nil {
		return templateV1Record{}, err
	}
	if fieldCount > uint64(len(raw)) {
		return templateV1Record{}, errors.New("collections: malformed template-v1 field count")
	}
	fields := make([]string, 0, int(fieldCount))
	for i := uint64(0); i < fieldCount; i++ {
		fieldLen, err := readTemplateV1Uvarint(raw, &pos)
		if err != nil {
			return templateV1Record{}, err
		}
		if fieldLen > uint64(len(raw)-pos) {
			return templateV1Record{}, errors.New("collections: malformed template-v1 field length")
		}
		field := string(raw[pos : pos+int(fieldLen)])
		pos += int(fieldLen)
		if err := validateTemplateV1FieldName(field); err != nil {
			return templateV1Record{}, err
		}
		if len(fields) > 0 && fields[len(fields)-1] >= field {
			return templateV1Record{}, errors.New("collections: template-v1 fields are not strictly sorted")
		}
		fields = append(fields, field)
	}
	if pos != len(raw) {
		return templateV1Record{}, errors.New("collections: trailing template-v1 template bytes")
	}
	hash := sha256.Sum256(raw)
	return templateV1Record{
		hash:       hash,
		raw:        bytes.Clone(raw),
		tpl:        &templateV1Template{hash: hash, fields: fields},
		fieldCount: len(fields),
	}, nil
}

func parseTemplateV1RecordWithID(id uint64, raw []byte) (templateV1Record, error) {
	record, err := parseTemplateV1Record(raw)
	if err != nil {
		return templateV1Record{}, err
	}
	if id == 0 {
		return templateV1Record{}, errors.New("collections: template-v1 template id must be non-zero")
	}
	record.id = id
	record.tpl = &templateV1Template{
		hash:   record.hash,
		id:     id,
		fields: record.tpl.fields,
	}
	initTemplateV1JSONMeta(record.tpl)
	return record, nil
}

func parseTemplateV1InsertHashDocument(raw []byte) (templateV1HashObjectRef, error) {
	pos := 0
	if !consumeMagic(raw, &pos, templateV1InsertDocumentMagic) {
		return templateV1HashObjectRef{}, errors.New("collections: malformed template-v1 insert document")
	}
	var hash [32]byte
	if len(raw)-pos < len(hash) {
		return templateV1HashObjectRef{}, errors.New("collections: malformed template-v1 root template hash")
	}
	copy(hash[:], raw[pos:pos+len(hash)])
	pos += len(hash)
	return templateV1HashObjectRef{templateHash: hash, values: raw[pos:]}, nil
}

func convertTemplateV1InsertDocumentToStored(raw []byte, resolver templateV1Resolver) ([]byte, error) {
	_, stored, _, err := appendTemplateV1InsertDocumentToStored(nil, raw, resolver, nil, nil, false)
	return stored, err
}

func appendTemplateV1InsertDocumentToStored(dst []byte, raw []byte, resolver templateV1Resolver, learned []templateV1LearnedTemplate, learnedSet map[templateV1LearnedTemplate]struct{}, collectLearned bool) ([]byte, []byte, []templateV1LearnedTemplate, error) {
	dst, stored, learned, _, err := appendTemplateV1InsertDocumentToStoredCached(dst, raw, resolver, learned, learnedSet, collectLearned, [32]byte{}, nil)
	return dst, stored, learned, err
}

func appendTemplateV1InsertDocumentToStoredCached(dst []byte, raw []byte, resolver templateV1Resolver, learned []templateV1LearnedTemplate, learnedSet map[templateV1LearnedTemplate]struct{}, collectLearned bool, cachedHash [32]byte, cachedTpl *templateV1Template) ([]byte, []byte, []templateV1LearnedTemplate, *templateV1Template, error) {
	return appendTemplateV1InsertDocumentToStoredCachedWithSlotted(dst, raw, resolver, learned, learnedSet, collectLearned, cachedHash, cachedTpl, false)
}

func appendTemplateV1InsertDocumentToStoredCachedWithSlotted(dst []byte, raw []byte, resolver templateV1Resolver, learned []templateV1LearnedTemplate, learnedSet map[templateV1LearnedTemplate]struct{}, collectLearned bool, cachedHash [32]byte, cachedTpl *templateV1Template, forceSlotted bool) ([]byte, []byte, []templateV1LearnedTemplate, *templateV1Template, error) {
	if resolver == nil {
		return dst, nil, learned, nil, errTemplateV1MissingResolver
	}
	root, err := parseTemplateV1InsertHashDocument(raw)
	if err != nil {
		return dst, nil, learned, nil, err
	}
	tpl := cachedTpl
	if tpl == nil || root.templateHash != cachedHash {
		tpl, err = resolver.lookupTemplateV1ByHash(root.templateHash)
		if err != nil {
			return dst, nil, learned, nil, err
		}
	}
	if collectLearned {
		learned = appendTemplateV1LearnedTemplate(learned, learnedSet, tpl)
	}
	start := len(dst)
	fieldCount := len(tpl.fields)
	if fieldCount >= td1sSlottedMinFields || (forceSlotted && fieldCount >= 1) {
		var stackOffsets [64]int
		needsConversion, offsets, err := td1sScanValuesAndOffsets(root.values, fieldCount, stackOffsets[:0])
		if err != nil {
			return dst, nil, learned, nil, err
		}
		var valBytes []byte
		if !needsConversion {
			valBytes = root.values
		} else {
			valBytes = make([]byte, 0, len(root.values))
			pos := 0
			for i := 0; i < fieldCount; i++ {
				if i > 0 {
					offsets[i-1] = len(valBytes)
				}
				valBytes, learned, err = appendTemplateV1ConvertedValue(valBytes, root.values, &pos, resolver, learned, learnedSet, collectLearned)
				if err != nil {
					return dst, nil, learned, nil, err
				}
			}
			if pos != len(root.values) {
				return dst, nil, learned, nil, errors.New("collections: trailing template-v1 object values")
			}
		}
		dst = append(dst, templateV1StoredMagic...)
		dst = append(dst, td1sSlottedRootSentinel)
		dst = appendTemplateV1Uvarint(dst, tpl.id)
		dst = td1sAppendSlottedPayload(dst, fieldCount, offsets, valBytes)
		return dst, dst[start:len(dst):len(dst)], learned, tpl, nil
	}
	needsConversion, err := templateV1ValuesNeedHashConversion(root.values, fieldCount)
	if err != nil {
		return dst, nil, learned, nil, err
	}
	dst = append(dst, templateV1StoredMagic...)
	dst = appendTemplateV1Uvarint(dst, tpl.id)
	if !needsConversion {
		dst = append(dst, root.values...)
		return dst, dst[start:len(dst):len(dst)], learned, tpl, nil
	}
	pos := 0
	for range tpl.fields {
		dst, learned, err = appendTemplateV1ConvertedValue(dst, root.values, &pos, resolver, learned, learnedSet, collectLearned)
		if err != nil {
			return dst, nil, learned, nil, err
		}
	}
	if pos != len(root.values) {
		return dst, nil, learned, nil, errors.New("collections: trailing template-v1 object values")
	}
	return dst, dst[start:len(dst):len(dst)], learned, tpl, nil
}

func appendTemplateV1LearnedTemplate(dst []templateV1LearnedTemplate, seen map[templateV1LearnedTemplate]struct{}, tpl *templateV1Template) []templateV1LearnedTemplate {
	if tpl == nil || tpl.id == 0 {
		return dst
	}
	next := templateV1LearnedTemplate{hash: tpl.hash, id: tpl.id}
	if seen != nil {
		if _, exists := seen[next]; exists {
			return dst
		}
		seen[next] = struct{}{}
		return append(dst, next)
	}
	for _, existing := range dst {
		if existing == next {
			return dst
		}
	}
	return append(dst, next)
}

func templateV1ValuesNeedHashConversion(raw []byte, fieldCount int) (bool, error) {
	pos := 0
	nRaw := len(raw)
	for i := 0; i < fieldCount; i++ {
		if pos >= nRaw {
			return false, errors.New("collections: malformed template-v1 value")
		}
		kind := raw[pos]
		switch kind {
		case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
			pos++
			continue
		case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
			if nRaw-pos < 9 {
				return false, errors.New("collections: malformed template-v1 number")
			}
			pos += 9
			continue
		case templateV1KindString, templateV1KindBytes:
			if pos+1 < nRaw && raw[pos+1] < 0x80 {
				n := int(raw[pos+1])
				next := pos + 2 + n
				if next > nRaw {
					return false, errors.New("collections: malformed template-v1 string")
				}
				pos = next
				continue
			}
		}
		needsConversion, err := templateV1ValueNeedsHashConversion(raw, &pos)
		if err != nil || needsConversion {
			return needsConversion, err
		}
	}
	if pos != nRaw {
		return false, errors.New("collections: trailing template-v1 object values")
	}
	return false, nil
}

func templateV1ValueNeedsHashConversion(raw []byte, pos *int) (bool, error) {
	if pos == nil || *pos >= len(raw) {
		return false, errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos = *pos + 1
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		return false, nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return false, errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return false, nil
	case templateV1KindJSONNumber:
		if _, err := readTemplateV1JSONNumberBytes(raw, pos); err != nil {
			return false, err
		}
		return false, nil
	case templateV1KindString, templateV1KindBytes:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return false, err
		}
		if n > uint64(len(raw)-*pos) {
			return false, errors.New("collections: malformed template-v1 string")
		}
		*pos += int(n)
		return false, nil
	case templateV1KindArray:
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return false, err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return false, err
		}
		for i := uint64(0); i < count; i++ {
			needsConversion, err := templateV1ValueNeedsHashConversion(raw, pos)
			if err != nil || needsConversion {
				return needsConversion, err
			}
		}
		return false, nil
	case templateV1KindObject, templateV1KindSlottedObject:
		return true, nil
	default:
		return false, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func appendTemplateV1ConvertedValue(dst []byte, raw []byte, pos *int, resolver templateV1Resolver, learned []templateV1LearnedTemplate, learnedSet map[templateV1LearnedTemplate]struct{}, collectLearned bool) ([]byte, []templateV1LearnedTemplate, error) {
	if pos == nil || *pos >= len(raw) {
		return nil, learned, errors.New("collections: malformed template-v1 value")
	}
	start := *pos
	kind := raw[*pos]
	*pos = *pos + 1
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		return append(dst, raw[start:*pos]...), learned, nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return nil, learned, errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return append(dst, raw[start:*pos]...), learned, nil
	case templateV1KindJSONNumber:
		if _, err := readTemplateV1JSONNumberBytes(raw, pos); err != nil {
			return nil, learned, err
		}
		return append(dst, raw[start:*pos]...), learned, nil
	case templateV1KindString, templateV1KindBytes:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, learned, err
		}
		if n > uint64(len(raw)-*pos) {
			return nil, learned, errors.New("collections: malformed template-v1 string")
		}
		*pos += int(n)
		return append(dst, raw[start:*pos]...), learned, nil
	case templateV1KindArray:
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, learned, err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return nil, learned, err
		}
		dst = append(dst, raw[start:*pos]...)
		for i := uint64(0); i < count; i++ {
			dst, learned, err = appendTemplateV1ConvertedValue(dst, raw, pos, resolver, learned, learnedSet, collectLearned)
			if err != nil {
				return nil, learned, err
			}
		}
		return dst, learned, nil
	case templateV1KindObject:
		var hash [32]byte
		if len(raw)-*pos < len(hash) {
			return nil, learned, errors.New("collections: malformed template-v1 object")
		}
		copy(hash[:], raw[*pos:*pos+len(hash)])
		*pos += len(hash)
		tpl, err := resolver.lookupTemplateV1ByHash(hash)
		if err != nil {
			return nil, learned, err
		}
		if collectLearned {
			learned = appendTemplateV1LearnedTemplate(learned, learnedSet, tpl)
		}
		dst = append(dst, kind)
		dst = appendTemplateV1Uvarint(dst, tpl.id)
		for range tpl.fields {
			dst, learned, err = appendTemplateV1ConvertedValue(dst, raw, pos, resolver, learned, learnedSet, collectLearned)
			if err != nil {
				return nil, learned, err
			}
		}
		return dst, learned, nil
	case templateV1KindSlottedObject:
		hash, body, wide, err := td1sReadHashSlottedObject(raw, pos)
		if err != nil {
			return nil, learned, err
		}
		tpl, err := resolver.lookupTemplateV1ByHash(hash)
		if err != nil {
			return nil, learned, err
		}
		if collectLearned {
			learned = appendTemplateV1LearnedTemplate(learned, learnedSet, tpl)
		}
		fieldCount := len(tpl.fields)
		table, fieldValues, err := td1sSplitSlottedBody(body, wide, fieldCount)
		if err != nil {
			return nil, learned, err
		}
		if err := td1sValidateOffsets(table, fieldValues, wide, fieldCount); err != nil {
			return nil, learned, err
		}
		var stackOffsets [16]int
		var offsets []int
		if fieldCount-1 <= len(stackOffsets) {
			offsets = stackOffsets[:fieldCount-1]
		} else {
			offsets = make([]int, fieldCount-1)
		}
		valBuf := make([]byte, 0, len(fieldValues))
		subPos := 0
		for i := 0; i < fieldCount; i++ {
			if i > 0 {
				offsets[i-1] = len(valBuf)
			}
			valBuf, learned, err = appendTemplateV1ConvertedValue(valBuf, fieldValues, &subPos, resolver, learned, learnedSet, collectLearned)
			if err != nil {
				return nil, learned, err
			}
		}
		if subPos != len(fieldValues) {
			return nil, learned, errors.New("collections: trailing template-v1 object values")
		}
		dst = append(dst, templateV1KindSlottedObject)
		dst = appendTemplateV1Uvarint(dst, tpl.id)
		return td1sAppendSlottedPayload(dst, fieldCount, offsets, valBuf), learned, nil
	default:
		return nil, learned, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func parseTemplateV1StoredDocument(raw []byte) (templateV1ObjectRef, error) {
	pos := 0
	if !consumeMagic(raw, &pos, templateV1StoredMagic) {
		return templateV1ObjectRef{}, errors.New("collections: malformed template-v1 stored document")
	}
	if pos < len(raw) && raw[pos] == td1sSlottedRootSentinel {
		pos++
		id, err := readTemplateV1TemplateID(raw, &pos)
		if err != nil {
			return templateV1ObjectRef{}, fmt.Errorf("collections: malformed template-v1 root template id: %w", err)
		}
		meta, err := readTemplateV1Uvarint(raw, &pos)
		if err != nil {
			return templateV1ObjectRef{}, fmt.Errorf("collections: malformed template-v1 slotted root meta: %w", err)
		}
		wide := (meta & 1) != 0
		bodyLen := meta >> 1
		if bodyLen > uint64(len(raw)-pos) || pos+int(bodyLen) != len(raw) {
			return templateV1ObjectRef{}, errors.New("collections: malformed template-v1 slotted root length")
		}
		return templateV1ObjectRef{templateID: id, values: raw[pos:], slotted: true, wide: wide}, nil
	}
	id, err := readTemplateV1TemplateID(raw, &pos)
	if err != nil {
		return templateV1ObjectRef{}, fmt.Errorf("collections: malformed template-v1 root template id: %w", err)
	}
	return templateV1ObjectRef{templateID: id, values: raw[pos:]}, nil
}

func templateV1OrderedIndexStateForDocumentWithArena(document []byte, runtimes []indexRuntime, opts collectionOptions, encoder *indexEncodeArena) (orderedDocumentIndexState, error) {
	if opts.templateResolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	root, err := parseTemplateV1StoredDocument(document)
	if err != nil {
		return nil, err
	}
	if state, ok, err := templateV1RootIndexStateForDocumentWithArena(root, runtimes, opts, encoder); ok || err != nil {
		return state, err
	}
	if encoder.admitBuf != nil {
		const maxInt = int(^uint(0) >> 1)
		if len(document) > (maxInt-32)/2 {
			return nil, memtable.ErrCOWCapacity
		}
		perIdx := 2*len(document) + 32
		if len(runtimes) > maxInt/perIdx {
			return nil, memtable.ErrCOWCapacity
		}
		if err := encoder.admitBuf(len(runtimes) * perIdx); err != nil {
			return nil, err
		}
	}
	state := encoder.appendState(len(runtimes))
	for runtimeIdx, runtime := range runtimes {
		if runtime.compiledPartial != nil {
			matched, err := runtime.compiledPartial.matchesTemplateV1(root, opts.templateResolver)
			if err != nil {
				return nil, err
			}
			if !matched {
				continue
			}
		}
		if runtime.def.valueType == IndexValueBSONOrderedV2 {
			if err := appendTemplateV1CompoundIndexRuntimeState(root, state, runtimeIdx, runtime, opts, encoder); err != nil {
				return nil, err
			}
			continue
		}
		value, found, err := templateV1ExtractPathValue(root, runtime.path, opts.templateResolver)
		if err != nil {
			return nil, err
		}
		if !found || len(value) == 0 {
			continue
		}
		if err := appendTemplateV1IndexValueToState(state, runtimeIdx, runtime, value, opts, encoder); err != nil {
			return nil, err
		}
	}
	return state, nil
}

type templateV1RootFieldPlan struct {
	runtimeIdx   int16
	multiRuntime bool
	valueType    IndexValueType
}

type templateV1RootRuntimeSig struct {
	field     string
	valueType IndexValueType
}

type templateV1RootIndexPlan struct {
	templateID uint64
	resolver   templateV1Resolver
	tpl        *templateV1Template
	fields     []templateV1RootFieldPlan
	runtimeSig []templateV1RootRuntimeSig
}

func (p *templateV1RootIndexPlan) reset(release bool) {
	p.templateID = 0
	p.resolver = nil
	p.tpl = nil
	if release && cap(p.fields) > 256 {
		p.fields = nil
	} else {
		p.fields = p.fields[:0]
	}
	clear(p.runtimeSig)
	if release && cap(p.runtimeSig) > 64 {
		p.runtimeSig = nil
	} else {
		p.runtimeSig = p.runtimeSig[:0]
	}
}

func (p *templateV1RootIndexPlan) matches(templateID uint64, runtimes []indexRuntime, resolver templateV1Resolver) bool {
	if p.tpl == nil || p.templateID != templateID || p.resolver != resolver || len(p.runtimeSig) != len(runtimes) {
		return false
	}
	for i := range runtimes {
		if len(runtimes[i].path) != 1 || runtimes[i].path[0] != p.runtimeSig[i].field || runtimes[i].def.valueType != p.runtimeSig[i].valueType {
			return false
		}
	}
	return true
}

func (p *templateV1RootIndexPlan) prepare(templateID uint64, runtimes []indexRuntime, resolver templateV1Resolver) (bool, error) {
	if p.matches(templateID, runtimes, resolver) {
		return true, nil
	}
	for _, runtime := range runtimes {
		if len(runtime.path) != 1 || runtime.def.valueType == IndexValueBSONOrderedV2 || len(runtime.def.components) > 0 || runtime.def.sparse || runtime.def.partialFilter != nil {
			p.reset(false)
			return false, nil
		}
	}
	tpl, err := resolver.lookupTemplateV1(templateID)
	if err != nil {
		p.reset(false)
		return true, err
	}
	nFields := len(tpl.fields)
	if cap(p.fields) < nFields {
		p.fields = make([]templateV1RootFieldPlan, nFields)
	} else {
		p.fields = p.fields[:nFields]
	}
	for i, field := range tpl.fields {
		first := templateV1RootFieldFirstRuntime(field, runtimes)
		if first < 0 {
			p.fields[i] = templateV1RootFieldPlan{runtimeIdx: -1}
			continue
		}
		multi := false
		for j := first + 1; j < len(runtimes); j++ {
			if runtimes[j].path[0] == field {
				multi = true
				break
			}
		}
		p.fields[i] = templateV1RootFieldPlan{
			runtimeIdx:   int16(first),
			multiRuntime: multi,
			valueType:    runtimes[first].def.valueType,
		}
	}
	nRuntimes := len(runtimes)
	if cap(p.runtimeSig) < nRuntimes {
		p.runtimeSig = make([]templateV1RootRuntimeSig, nRuntimes)
	} else {
		p.runtimeSig = p.runtimeSig[:nRuntimes]
	}
	for i := range runtimes {
		p.runtimeSig[i] = templateV1RootRuntimeSig{
			field:     runtimes[i].path[0],
			valueType: runtimes[i].def.valueType,
		}
	}
	p.templateID = templateID
	p.resolver = resolver
	p.tpl = tpl
	return true, nil
}

func templateV1RootIndexStateForDocumentWithArena(root templateV1ObjectRef, runtimes []indexRuntime, opts collectionOptions, encoder *indexEncodeArena) (orderedDocumentIndexState, bool, error) {
	allRoot, err := encoder.tplRootPlan.prepare(root.templateID, runtimes, opts.templateResolver)
	if err != nil {
		return nil, true, err
	}
	if !allRoot {
		return nil, false, nil
	}
	tpl := encoder.tplRootPlan.tpl
	fieldPlans := encoder.tplRootPlan.fields
	raw := root.values
	if root.slotted {
		table, fieldValues, splitErr := td1sSplitSlottedBody(root.values, root.wide, len(tpl.fields))
		if splitErr != nil {
			return nil, true, splitErr
		}
		if err := td1sValidateOffsets(table, fieldValues, root.wide, len(tpl.fields)); err != nil {
			return nil, true, err
		}
		raw = fieldValues
	}
	if encoder.admitBuf != nil {
		const maxInt = int(^uint(0) >> 1)
		hasMultiRuntime := false
		for i := range fieldPlans {
			if fieldPlans[i].multiRuntime {
				hasMultiRuntime = true
				break
			}
		}
		var need int
		if !hasMultiRuntime {
			if len(runtimes) > maxInt/32 {
				return nil, true, memtable.ErrCOWCapacity
			}
			perDoc := len(runtimes) * 32
			if len(raw) > (maxInt-perDoc)/2 {
				return nil, true, memtable.ErrCOWCapacity
			}
			need = 2*len(raw) + perDoc
		} else {
			if len(raw) > (maxInt-32)/2 {
				return nil, true, memtable.ErrCOWCapacity
			}
			perIdx := 2*len(raw) + 32
			if len(runtimes) > maxInt/perIdx {
				return nil, true, memtable.ErrCOWCapacity
			}
			need = len(runtimes) * perIdx
		}
		if err := encoder.admitBuf(need); err != nil {
			return nil, true, err
		}
	}
	state := encoder.appendState(len(runtimes))
	nRaw := len(raw)
	pos := 0
	for i := range fieldPlans {
		fp := fieldPlans[i]
		if pos >= nRaw {
			return nil, true, errors.New("collections: malformed template-v1 value")
		}
		kind := raw[pos]
		if fp.runtimeIdx < 0 {
			switch kind {
			case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
				pos++
			case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
				if nRaw-pos < 9 {
					return nil, true, errors.New("collections: malformed template-v1 number")
				}
				pos += 9
			case templateV1KindString, templateV1KindBytes:
				if pos+1 < nRaw && raw[pos+1] < 0x80 {
					next := pos + 2 + int(raw[pos+1])
					if next > nRaw {
						return nil, true, errors.New("collections: malformed template-v1 string")
					}
					pos = next
				} else if err := skipTemplateV1Value(raw, &pos, opts.templateResolver); err != nil {
					return nil, true, err
				}
			default:
				if err := skipTemplateV1Value(raw, &pos, opts.templateResolver); err != nil {
					return nil, true, err
				}
			}
			continue
		}
		if kind == templateV1KindNull {
			pos++
			continue
		}
		if !fp.multiRuntime {
			switch fp.valueType {
			case IndexValueString:
				if kind == templateV1KindString && pos+1 < nRaw && raw[pos+1] < 0x80 {
					strLen := int(raw[pos+1])
					strStart := pos + 2
					strEnd := strStart + strLen
					if strEnd > nRaw {
						return nil, true, errors.New("collections: malformed template-v1 string")
					}
					pos = strEnd
					start := len(encoder.buf)
					encoder.buf = appendIndexStringComponent(encoder.buf, raw[strStart:strEnd])
					state[fp.runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:len(encoder.buf):len(encoder.buf)])
					continue
				}
			case IndexValueBool:
				if kind == templateV1KindFalse || kind == templateV1KindTrue {
					pos++
					start := len(encoder.buf)
					encoder.buf = appendIndexBoolComponent(encoder.buf, kind == templateV1KindTrue)
					state[fp.runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:len(encoder.buf):len(encoder.buf)])
					continue
				}
			case IndexValueDouble:
				if kind == templateV1KindFloat64 {
					if nRaw-pos < 9 {
						return nil, true, errors.New("collections: malformed template-v1 number")
					}
					bits := binary.BigEndian.Uint64(raw[pos+1 : pos+9])
					pos += 9
					start := len(encoder.buf)
					encoder.buf = appendIndexDoubleComponent(encoder.buf, math.Float64frombits(bits))
					state[fp.runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:len(encoder.buf):len(encoder.buf)])
					continue
				}
			case IndexValueInt64:
				if kind == templateV1KindInt64 {
					if nRaw-pos < 9 {
						return nil, true, errors.New("collections: malformed template-v1 int64")
					}
					v := int64(binary.LittleEndian.Uint64(raw[pos+1 : pos+9]))
					pos += 9
					start := len(encoder.buf)
					encoder.buf = appendIndexInt64Component(encoder.buf, v)
					state[fp.runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:len(encoder.buf):len(encoder.buf)])
					continue
				}
				if kind == templateV1KindFloat64 {
					if nRaw-pos < 9 {
						return nil, true, errors.New("collections: malformed template-v1 number")
					}
					bits := binary.BigEndian.Uint64(raw[pos+1 : pos+9])
					pos += 9
					v, err := exactFloat64AsInt64(math.Float64frombits(bits))
					if err != nil {
						return nil, true, err
					}
					start := len(encoder.buf)
					encoder.buf = appendIndexInt64Component(encoder.buf, v)
					state[fp.runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:len(encoder.buf):len(encoder.buf)])
					continue
				}
			}
		}
		if err := appendTemplateV1RootFieldIndexValues(state, tpl.fields[i], int(fp.runtimeIdx), raw, &pos, runtimes, opts, encoder); err != nil {
			return nil, true, err
		}
	}
	if pos != nRaw {
		return nil, true, errors.New("collections: trailing template-v1 object values")
	}
	return state, true, nil
}

func templateV1RootFieldFirstRuntime(field string, runtimes []indexRuntime) int {
	for runtimeIdx, runtime := range runtimes {
		if runtime.path[0] == field {
			return runtimeIdx
		}
	}
	return -1
}

func appendTemplateV1RootFieldIndexValues(state orderedDocumentIndexState, field string, firstRuntimeIdx int, raw []byte, pos *int, runtimes []indexRuntime, opts collectionOptions, encoder *indexEncodeArena) error {
	if pos == nil || *pos >= len(raw) {
		return errors.New("collections: malformed template-v1 value")
	}
	valueStart := *pos
	kind := raw[*pos]
	*pos = *pos + 1
	switch kind {
	case templateV1KindNull:
		return nil
	case templateV1KindFalse:
		return appendTemplateV1RawIndexValueToRootStates(state, field, firstRuntimeIdx, runtimes, raw[valueStart:*pos], opts, encoder)
	case templateV1KindTrue:
		return appendTemplateV1RawIndexValueToRootStates(state, field, firstRuntimeIdx, runtimes, raw[valueStart:*pos], opts, encoder)
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return appendTemplateV1RawIndexValueToRootStates(state, field, firstRuntimeIdx, runtimes, raw[valueStart:*pos], opts, encoder)
	case templateV1KindJSONNumber:
		if _, err := readTemplateV1JSONNumberBytes(raw, pos); err != nil {
			return err
		}
		return appendTemplateV1RawIndexValueToRootStates(state, field, firstRuntimeIdx, runtimes, raw[valueStart:*pos], opts, encoder)
	case templateV1KindString, templateV1KindBytes:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 string")
		}
		valueEnd := *pos + int(n)
		*pos = valueEnd
		return appendTemplateV1RawIndexValueToRootStates(state, field, firstRuntimeIdx, runtimes, raw[valueStart:*pos], opts, encoder)
	default:
		*pos = valueStart
		if err := skipTemplateV1Value(raw, pos, opts.templateResolver); err != nil {
			return err
		}
		value := raw[valueStart:*pos:*pos]
		for runtimeIdx := firstRuntimeIdx; runtimeIdx < len(runtimes); runtimeIdx++ {
			runtime := runtimes[runtimeIdx]
			if runtimeIdx != firstRuntimeIdx && runtime.path[0] != field {
				continue
			}
			if err := appendTemplateV1IndexValueToState(state, runtimeIdx, runtime, value, opts, encoder); err != nil {
				return err
			}
		}
		return nil
	}
}

func appendTemplateV1RawIndexValueToRootStates(state orderedDocumentIndexState, field string, firstRuntimeIdx int, runtimes []indexRuntime, raw []byte, opts collectionOptions, encoder *indexEncodeArena) error {
	for runtimeIdx := firstRuntimeIdx; runtimeIdx < len(runtimes); runtimeIdx++ {
		if runtimeIdx != firstRuntimeIdx && runtimes[runtimeIdx].path[0] != field {
			continue
		}
		if err := appendTemplateV1IndexValueToState(state, runtimeIdx, runtimes[runtimeIdx], raw, opts, encoder); err != nil {
			return err
		}
	}
	return nil
}

func appendTemplateV1IndexValueToState(state orderedDocumentIndexState, runtimeIdx int, runtime indexRuntime, value []byte, opts collectionOptions, encoder *indexEncodeArena) error {
	if len(value) == 0 || value[0] == templateV1KindNull {
		return nil
	}
	if value[0] == templateV1KindArray {
		if !runtime.def.multiKey && !opts.allowArrayValuesInIndex {
			return errors.New("collections: array value not allowed for index")
		}
		encoded, err := templateV1AppendArrayIndexValues(value, runtime.def.valueType, encoder)
		if err != nil {
			return err
		}
		if len(encoded) == 1 {
			state[runtimeIdx] = encoder.appendSingleValueRef(encoded[0])
		} else if len(encoded) > 1 {
			state[runtimeIdx] = normalizeOwnedEncodedIndexValues(encoded)
		}
		return nil
	}
	if nextBuf, next, ok, err := appendTemplateV1ExtendedJSONIndexScalar(encoder.buf, runtime.def.valueType, value, opts.templateResolver); ok || err != nil {
		if err != nil {
			return err
		}
		encoder.buf = nextBuf
		state[runtimeIdx] = encoder.appendSingleValueRef(next)
		return nil
	}
	var next []byte
	var err error
	encoder.buf, next, err = appendTemplateV1IndexScalar(encoder.buf, runtime.def.valueType, value)
	if err != nil {
		return err
	}
	state[runtimeIdx] = encoder.appendSingleValueRef(next)
	return nil
}

func templateV1ExtractPathValue(root templateV1ObjectRef, path []string, resolver templateV1Resolver) ([]byte, bool, error) {
	if len(path) == 0 {
		return nil, false, nil
	}
	current := root
	for i, segment := range path {
		value, found, err := templateV1ObjectFieldValue(current, segment, resolver)
		if err != nil || !found {
			return nil, found, err
		}
		if i == len(path)-1 {
			return value, true, nil
		}
		next, err := templateV1ObjectValue(value)
		if err != nil {
			return nil, false, nil
		}
		current = next
	}
	return nil, false, nil
}

func templateV1ObjectFieldValue(obj templateV1ObjectRef, field string, resolver templateV1Resolver) ([]byte, bool, error) {
	tpl, err := resolver.lookupTemplateV1(obj.templateID)
	if err != nil {
		return nil, false, err
	}
	ord := sort.SearchStrings(tpl.fields, field)
	if ord >= len(tpl.fields) || tpl.fields[ord] != field {
		return nil, false, nil
	}
	if obj.slotted {
		table, fieldValues, err := td1sSplitSlottedBody(obj.values, obj.wide, len(tpl.fields))
		if err != nil {
			return nil, false, err
		}
		start, end, err := td1sSlotRange(table, fieldValues, obj.wide, len(tpl.fields), ord)
		if err != nil {
			return nil, false, err
		}
		return fieldValues[start:end:end], true, nil
	}
	pos := 0
	for i := range tpl.fields {
		start := pos
		if err := skipTemplateV1Value(obj.values, &pos, resolver); err != nil {
			return nil, false, err
		}
		if i == ord {
			return obj.values[start:pos:pos], true, nil
		}
	}
	if pos != len(obj.values) {
		return nil, false, errors.New("collections: trailing template-v1 object values")
	}
	return nil, false, nil
}

func templateV1ObjectValue(raw []byte) (templateV1ObjectRef, error) {
	if len(raw) == 0 {
		return templateV1ObjectRef{}, errors.New("collections: template-v1 value is not an object")
	}
	switch raw[0] {
	case templateV1KindObject:
		pos := 1
		id, err := readTemplateV1TemplateID(raw, &pos)
		if err != nil {
			return templateV1ObjectRef{}, fmt.Errorf("collections: malformed template-v1 object value: %w", err)
		}
		return templateV1ObjectRef{templateID: id, values: raw[pos:]}, nil
	case templateV1KindSlottedObject:
		pos := 1
		ref, err := td1sReadStoredSlottedObject(raw, &pos)
		if err != nil {
			return templateV1ObjectRef{}, err
		}
		if pos != len(raw) {
			return templateV1ObjectRef{}, errors.New("collections: trailing template-v1 slotted object bytes")
		}
		return ref, nil
	default:
		return templateV1ObjectRef{}, errors.New("collections: template-v1 value is not an object")
	}
}

func templateV1AppendArrayIndexValues(raw []byte, valueType IndexValueType, encoder *indexEncodeArena) ([][]byte, error) {
	pos := 1
	count, err := readTemplateV1Uvarint(raw, &pos)
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, nil
	}
	if err := validateTemplateV1ArrayCount(raw, &pos, count); err != nil {
		return nil, err
	}
	values := make([][]byte, 0, templateV1ArrayInitialCap(count))
	for i := uint64(0); i < count; i++ {
		start := pos
		if err := skipTemplateV1Value(raw, &pos, nil); err != nil {
			return nil, err
		}
		if len(raw[start:pos]) == 0 || raw[start] == templateV1KindNull {
			continue
		}
		var next []byte
		encoder.buf, next, err = appendTemplateV1IndexScalar(encoder.buf, valueType, raw[start:pos])
		if err != nil {
			return nil, err
		}
		values = append(values, next)
	}
	if pos != len(raw) {
		return nil, errors.New("collections: trailing template-v1 array bytes")
	}
	return values, nil
}

func appendTemplateV1ExtendedJSONIndexScalar(dst []byte, valueType IndexValueType, raw []byte, resolver templateV1Resolver) ([]byte, []byte, bool, error) {
	field, value, ok, err := templateV1ExtendedJSONNumberString(raw, resolver)
	if err != nil || !ok {
		return dst, nil, ok, err
	}
	start := len(dst)
	switch valueType {
	case IndexValueInt64:
		switch field {
		case "$numberInt", "$numberLong":
			v, err := parseJSONInt64IndexValue(value)
			if err != nil {
				return dst, nil, true, err
			}
			dst = appendIndexInt64Component(dst, v)
		default:
			return dst, nil, true, fmt.Errorf("collections: indexed extended JSON value for type %q must be $numberInt or $numberLong, got %s", valueType, field)
		}
	case IndexValueDouble:
		switch field {
		case "$numberInt", "$numberLong", "$numberDouble":
			v, err := parseJSONDoubleIndexValue(value)
			if err != nil {
				return dst, nil, true, err
			}
			dst = appendIndexDoubleComponent(dst, v)
		default:
			return dst, nil, true, fmt.Errorf("collections: indexed extended JSON value for type %q must be numeric, got %s", valueType, field)
		}
	default:
		return dst, nil, false, nil
	}
	return dst, dst[start:len(dst):len(dst)], true, nil
}

func templateV1ExtendedJSONNumberString(raw []byte, resolver templateV1Resolver) (string, string, bool, error) {
	if len(raw) == 0 || (raw[0] != templateV1KindObject && raw[0] != templateV1KindSlottedObject) {
		return "", "", false, nil
	}
	obj, err := templateV1ObjectValue(raw)
	if err != nil {
		return "", "", false, err
	}
	tpl, err := resolver.lookupTemplateV1(obj.templateID)
	if err != nil {
		return "", "", false, err
	}
	if len(tpl.fields) != 1 || !isExtendedJSONNumberField(tpl.fields[0]) {
		return "", "", false, nil
	}
	value, found, err := templateV1ObjectFieldValue(obj, tpl.fields[0], resolver)
	if err != nil || !found {
		return "", "", found, err
	}
	text, ok, err := templateV1StringValue(value)
	if err != nil || !ok {
		return "", "", true, err
	}
	return tpl.fields[0], text, true, nil
}

func templateV1StringValue(raw []byte) (string, bool, error) {
	if len(raw) == 0 || raw[0] != templateV1KindString {
		return "", false, errors.New("collections: extended JSON numeric wrapper must contain a string")
	}
	pos := 1
	n, err := readTemplateV1Uvarint(raw, &pos)
	if err != nil {
		return "", false, err
	}
	if n > uint64(len(raw)-pos) || int(n) != len(raw)-pos {
		return "", false, errors.New("collections: malformed template-v1 string")
	}
	return string(raw[pos:]), true, nil
}

func appendTemplateV1IndexScalar(dst []byte, valueType IndexValueType, raw []byte) ([]byte, []byte, error) {
	if len(raw) == 0 {
		return dst, nil, errors.New("collections: empty template-v1 value")
	}
	start := len(dst)
	switch valueType {
	case IndexValueString:
		if raw[0] != templateV1KindString && raw[0] != templateV1KindBytes {
			return dst, nil, fmt.Errorf("collections: indexed template-v1 value for type %q must be string or bytes, got kind %d", valueType, raw[0])
		}
		pos := 1
		n, err := readTemplateV1Uvarint(raw, &pos)
		if err != nil {
			return dst, nil, err
		}
		if n > uint64(len(raw)-pos) || int(n) != len(raw)-pos {
			return dst, nil, errors.New("collections: malformed template-v1 string")
		}
		dst = appendIndexStringComponent(dst, raw[pos:])
	case IndexValueBool:
		switch raw[0] {
		case templateV1KindFalse:
			dst = appendIndexBoolComponent(dst, false)
		case templateV1KindTrue:
			dst = appendIndexBoolComponent(dst, true)
		default:
			return dst, nil, fmt.Errorf("collections: indexed template-v1 value for type %q must be bool, got kind %d", valueType, raw[0])
		}
	case IndexValueInt64:
		switch raw[0] {
		case templateV1KindInt64:
			if len(raw) != 1+8 {
				return dst, nil, errors.New("collections: malformed template-v1 int64")
			}
			dst = appendIndexInt64Component(dst, int64(binary.LittleEndian.Uint64(raw[1:])))
		case templateV1KindUint64:
			if len(raw) != 1+8 {
				return dst, nil, errors.New("collections: malformed template-v1 uint64")
			}
			u := binary.LittleEndian.Uint64(raw[1:])
			if u > math.MaxInt64 {
				return dst, nil, fmt.Errorf("collections: indexed template-v1 uint64 %d overflows int64 index", u)
			}
			dst = appendIndexInt64Component(dst, int64(u))
		case templateV1KindFloat64:
			if len(raw) != 1+8 {
				return dst, nil, errors.New("collections: malformed template-v1 number")
			}
			i, err := exactFloat64AsInt64(math.Float64frombits(binary.BigEndian.Uint64(raw[1:])))
			if err != nil {
				return dst, nil, err
			}
			dst = appendIndexInt64Component(dst, i)
		case templateV1KindJSONNumber:
			literal, ok, err := templateV1JSONNumberString(raw)
			if err != nil || !ok {
				return dst, nil, err
			}
			i, err := parseJSONInt64IndexValue(literal)
			if err != nil {
				return dst, nil, err
			}
			dst = appendIndexInt64Component(dst, i)
		default:
			return dst, nil, fmt.Errorf("collections: indexed template-v1 value for type %q must be number, got kind %d", valueType, raw[0])
		}
	case IndexValueDouble:
		switch raw[0] {
		case templateV1KindInt64:
			if len(raw) != 1+8 {
				return dst, nil, errors.New("collections: malformed template-v1 int64")
			}
			dst = appendIndexDoubleComponent(dst, float64(int64(binary.LittleEndian.Uint64(raw[1:]))))
		case templateV1KindUint64:
			if len(raw) != 1+8 {
				return dst, nil, errors.New("collections: malformed template-v1 uint64")
			}
			dst = appendIndexDoubleComponent(dst, float64(binary.LittleEndian.Uint64(raw[1:])))
		case templateV1KindFloat64:
			if len(raw) != 1+8 {
				return dst, nil, errors.New("collections: malformed template-v1 number")
			}
			dst = appendIndexDoubleComponent(dst, math.Float64frombits(binary.BigEndian.Uint64(raw[1:])))
		case templateV1KindJSONNumber:
			literal, ok, err := templateV1JSONNumberString(raw)
			if err != nil || !ok {
				return dst, nil, err
			}
			d, err := parseJSONDoubleIndexValue(literal)
			if err != nil {
				return dst, nil, err
			}
			dst = appendIndexDoubleComponent(dst, d)
		default:
			return dst, nil, fmt.Errorf("collections: indexed template-v1 value for type %q must be number, got kind %d", valueType, raw[0])
		}
	default:
		return dst, nil, fmt.Errorf("collections: unsupported index value type %q", valueType)
	}
	return dst, dst[start:len(dst):len(dst)], nil
}

func skipTemplateV1Value(raw []byte, pos *int, resolver templateV1Resolver) error {
	if pos == nil || *pos >= len(raw) {
		return errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos = *pos + 1
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		return nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return nil
	case templateV1KindJSONNumber:
		_, err := readTemplateV1JSONNumberBytes(raw, pos)
		return err
	case templateV1KindString, templateV1KindBytes:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 string")
		}
		*pos += int(n)
		return nil
	case templateV1KindArray:
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			if err := skipTemplateV1Value(raw, pos, resolver); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindObject:
		id, err := readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return fmt.Errorf("collections: malformed template-v1 object: %w", err)
		}
		if resolver == nil {
			return errors.New("collections: cannot skip template-v1 object without resolver")
		}
		tpl, err := resolver.lookupTemplateV1(id)
		if err != nil {
			return err
		}
		for range tpl.fields {
			if err := skipTemplateV1Value(raw, pos, resolver); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindSlottedObject:
		ref, err := td1sReadStoredSlottedObject(raw, pos)
		if err != nil {
			return err
		}
		if resolver == nil {
			return nil
		}
		return td1sValidateSlottedObjectValues(ref.templateID, ref.values, ref.wide, resolver)
	default:
		return fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func consumeMagic(raw []byte, pos *int, magic string) bool {
	if pos == nil || !hasTemplateV1MagicAt(raw, *pos, magic) {
		return false
	}
	*pos += len(magic)
	return true
}

func hasTemplateV1Magic(raw []byte, magic string) bool {
	return hasTemplateV1MagicAt(raw, 0, magic)
}

func hasTemplateV1MagicAt(raw []byte, pos int, magic string) bool {
	if pos < 0 || len(raw)-pos < len(magic) {
		return false
	}
	for i := 0; i < len(magic); i++ {
		if raw[pos+i] != magic[i] {
			return false
		}
	}
	return true
}

func appendTemplateV1Uvarint(dst []byte, v uint64) []byte {
	if v < 0x80 {
		return append(dst, byte(v))
	}
	return binary.AppendUvarint(dst, v)
}

func readTemplateV1Uvarint(raw []byte, pos *int) (uint64, error) {
	if pos == nil || *pos > len(raw) {
		return 0, errors.New("collections: malformed template-v1 varint")
	}
	if *pos < len(raw) {
		if b := raw[*pos]; b < 0x80 {
			*pos = *pos + 1
			return uint64(b), nil
		}
	}
	v, n := binary.Uvarint(raw[*pos:])
	if n <= 0 {
		return 0, errors.New("collections: malformed template-v1 varint")
	}
	*pos += n
	return v, nil
}

func validateTemplateV1ArrayCount(raw []byte, pos *int, count uint64) error {
	if pos == nil || *pos > len(raw) {
		return errors.New("collections: malformed template-v1 array length")
	}
	if count > uint64(len(raw)-*pos) {
		return errors.New("collections: malformed template-v1 array length")
	}
	if count > templateV1MaxArrayElements {
		return fmt.Errorf("collections: template-v1 array length exceeds maximum %d", templateV1MaxArrayElements)
	}
	return nil
}

func templateV1ArrayInitialCap(count uint64) int {
	if count > uint64(templateV1ArrayPreallocCap) {
		return templateV1ArrayPreallocCap
	}
	return int(count)
}

func validateTemplateV1FieldName(field string) error {
	if field == "" {
		return errors.New("collections: template-v1 field name cannot be empty")
	}
	if strings.IndexByte(field, 0) >= 0 {
		return fmt.Errorf("collections: template-v1 field %q contains NUL byte", field)
	}
	return nil
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func appendTemplateV1StoredDocumentJSONProjected(dst []byte, raw []byte, resolver templateV1Resolver, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	if !projection.active() {
		return appendTemplateV1StoredDocumentJSON(dst, raw, resolver)
	}
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		return nil, err
	}
	if resolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(root.templateID)
	if err != nil {
		return nil, err
	}
	dst = append(dst, '{')
	written := uint64(0)
	if root.slotted {
		table, fieldValues, err := td1sSplitSlottedBody(root.values, root.wide, len(tpl.fields))
		if err != nil {
			return nil, err
		}
		if err := td1sValidateOffsets(table, fieldValues, root.wide, len(tpl.fields)); err != nil {
			return nil, err
		}
		pos := 0
		for i, field := range tpl.fields {
			if i > 0 && pos != td1sReadOffset(table, root.wide, i-1) {
				return nil, errors.New("collections: malformed slotted template-v1 offset table")
			}
			if !projection.wantsPath(field) {
				if stats != nil {
					stats.FieldsSkipped++
				}
				if i+1 < len(tpl.fields) {
					pos = td1sReadOffset(table, root.wide, i)
				} else {
					pos = len(fieldValues)
				}
				continue
			}
			if written > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONQuotedString(dst, field)
			dst = append(dst, ':')
			dst, err = appendTemplateV1ValueJSON(dst, fieldValues, &pos, resolver)
			if err != nil {
				return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
			}
			written++
		}
		if pos != len(fieldValues) {
			return nil, errors.New("collections: trailing template-v1 object values")
		}
	} else {
		pos := 0
		for _, field := range tpl.fields {
			if !projection.wantsPath(field) {
				if err := skipTemplateV1Value(root.values, &pos, resolver); err != nil {
					return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
				}
				if stats != nil {
					stats.FieldsSkipped++
				}
				continue
			}
			if written > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONQuotedString(dst, field)
			dst = append(dst, ':')
			dst, err = appendTemplateV1ValueJSON(dst, root.values, &pos, resolver)
			if err != nil {
				return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
			}
			written++
		}
		if pos != len(root.values) {
			return nil, errors.New("collections: trailing template-v1 object values")
		}
	}
	if stats != nil {
		stats.FieldsReconstructed += written
	}
	return append(dst, '}'), nil
}

func projectTemplateV1StoredDocumentJSON(raw []byte, resolver templateV1Resolver, projection *documentProjection, stats *DocumentMaterializationStats) ([]byte, error) {
	dst := make([]byte, 0, len(raw)*2+32)
	return appendTemplateV1StoredDocumentJSONProjected(dst, raw, resolver, projection, stats)
}

func vectorFromTemplateV1Field(document []byte, fieldPath []string, resolver templateV1Resolver) ([]float32, bool, error) {
	if len(document) == 0 {
		return nil, false, errors.New("collections: malformed template-v1 document")
	}
	var root templateV1ObjectRef
	activeResolver := resolver
	switch {
	case hasTemplateV1Magic(document, templateV1StoredMagic):
		if activeResolver == nil {
			return nil, false, errTemplateV1MissingResolver
		}
		var err error
		root, err = parseTemplateV1StoredDocument(document)
		if err != nil {
			return nil, false, err
		}
	case hasTemplateV1Magic(document, templateV1InputMagic), hasTemplateV1Magic(document, templateV1InsertDocumentMagic):
		prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments([][]byte{document}, resolver, false, false)
		if err != nil {
			return nil, false, err
		}
		if len(prepared) != 1 {
			return nil, false, errors.New("collections: template-v1 vector extract prepared unexpected document count")
		}
		activeResolver = nextResolver
		root, err = parseTemplateV1StoredDocument(prepared[0])
		if err != nil {
			return nil, false, err
		}
	default:
		return nil, false, errors.New("collections: malformed template-v1 document")
	}

	rawVal, found, err := templateV1ExtractPathValue(root, fieldPath, activeResolver)
	if err != nil {
		return nil, false, err
	}
	if !found || len(rawVal) == 0 || rawVal[0] == templateV1KindNull {
		return nil, false, nil
	}
	if rawVal[0] != templateV1KindArray {
		return nil, false, errors.New("not a numeric array")
	}
	pos := 1
	count, err := readTemplateV1Uvarint(rawVal, &pos)
	if err != nil {
		return nil, false, err
	}
	if err := validateTemplateV1ArrayCount(rawVal, &pos, count); err != nil {
		return nil, false, err
	}
	if count == 0 {
		return nil, false, errors.New("empty vector")
	}
	out := make([]float32, 0, templateV1ArrayInitialCap(count))
	for i := uint64(0); i < count; i++ {
		if pos >= len(rawVal) {
			return nil, false, errors.New("collections: malformed template-v1 array element")
		}
		kind := rawVal[pos]
		pos++
		switch kind {
		case templateV1KindFloat64:
			if len(rawVal)-pos < 8 {
				return nil, false, errors.New("collections: malformed template-v1 number")
			}
			f := math.Float64frombits(binary.BigEndian.Uint64(rawVal[pos : pos+8]))
			pos += 8
			if math.IsNaN(f) || math.IsInf(f, 0) || f > math.MaxFloat32 || f < -math.MaxFloat32 {
				return nil, false, fmt.Errorf("element %d is not a finite float32", i)
			}
			out = append(out, float32(f))
		case templateV1KindInt64:
			if len(rawVal)-pos < 8 {
				return nil, false, errors.New("collections: malformed template-v1 int64")
			}
			v := int64(binary.LittleEndian.Uint64(rawVal[pos : pos+8]))
			pos += 8
			out = append(out, float32(v))
		case templateV1KindUint64:
			if len(rawVal)-pos < 8 {
				return nil, false, errors.New("collections: malformed template-v1 uint64")
			}
			v := binary.LittleEndian.Uint64(rawVal[pos : pos+8])
			pos += 8
			out = append(out, float32(v))
		case templateV1KindJSONNumber:
			numBytes, err := readTemplateV1JSONNumberBytes(rawVal, &pos)
			if err != nil {
				return nil, false, fmt.Errorf("element %d is not numeric", i)
			}
			f, err := strconv.ParseFloat(string(numBytes), 32)
			if err != nil {
				return nil, false, fmt.Errorf("element %d is not numeric", i)
			}
			if math.IsNaN(f) || math.IsInf(f, 0) || f > math.MaxFloat32 || f < -math.MaxFloat32 {
				return nil, false, fmt.Errorf("element %d is not a finite float32", i)
			}
			out = append(out, float32(f))
		default:
			return nil, false, fmt.Errorf("element %d is not numeric", i)
		}
	}
	if pos != len(rawVal) {
		return nil, false, errors.New("collections: trailing template-v1 array bytes")
	}
	return out, true, nil
}

func templateV1RawValueHasNestedObject(raw []byte) (bool, error) {
	pos := 0
	return templateV1ValueContainsObject(raw, &pos)
}

func templateV1ValueContainsObject(raw []byte, pos *int) (bool, error) {
	if pos == nil || *pos >= len(raw) {
		return false, errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos = *pos + 1
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		return false, nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return false, errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return false, nil
	case templateV1KindJSONNumber:
		_, err := readTemplateV1JSONNumberBytes(raw, pos)
		return false, err
	case templateV1KindString, templateV1KindBytes:
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return false, err
		}
		if n > uint64(len(raw)-*pos) {
			return false, errors.New("collections: malformed template-v1 string")
		}
		*pos += int(n)
		return false, nil
	case templateV1KindArray:
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return false, err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return false, err
		}
		for i := uint64(0); i < count; i++ {
			hasObj, err := templateV1ValueContainsObject(raw, pos)
			if err != nil || hasObj {
				return hasObj, err
			}
		}
		return false, nil
	case templateV1KindObject, templateV1KindSlottedObject:
		return true, nil
	default:
		return false, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

// templateV1StoredDocumentToRetainedInput strips declared columns from a stored
// TD1D document and emits a self-contained TD1I input document. For top-level
// declared columns and flat kept field values, it copies kept template-v1 value
// bytes verbatim without formatting or parsing stripped float arrays.
func templateV1StoredDocumentToRetainedInput(cfg ColumnStoreConfig, raw []byte, resolver templateV1Resolver) ([]byte, error) {
	if cfg.RetainedPayload == ColumnRetainedPayloadNone {
		return EncodeTemplateV1DocumentJSON([]byte("{}"))
	}
	topLevelOnly := true
	strip := make(map[string]struct{}, len(cfg.Columns))
	for _, col := range cfg.Columns {
		if col.Path == "" || strings.Contains(col.Path, ".") {
			topLevelOnly = false
			break
		}
		strip[col.Path] = struct{}{}
	}
	if topLevelOnly && hasTemplateV1Magic(raw, templateV1StoredMagic) && resolver != nil {
		if fast, ok, err := stripTopLevelFieldsFromTemplateV1StoredToInput(raw, strip, resolver); err != nil {
			return nil, err
		} else if ok {
			return fast, nil
		}
	}
	// Fallback for nested column paths or kept fields containing nested objects.
	var jsonBytes []byte
	var err error
	switch {
	case hasTemplateV1Magic(raw, templateV1StoredMagic):
		jsonBytes, err = templateV1StoredDocumentJSON(raw, resolver)
	case hasTemplateV1Magic(raw, templateV1InputMagic), hasTemplateV1Magic(raw, templateV1InsertDocumentMagic):
		prepared, _, _, nextResolver, prepErr := prepareTemplateV1InsertDocuments([][]byte{raw}, resolver, false, false)
		if prepErr != nil {
			return nil, prepErr
		}
		jsonBytes, err = templateV1StoredDocumentJSON(prepared[0], nextResolver)
	default:
		jsonBytes = raw
	}
	if err != nil {
		return nil, err
	}
	retainedJSON, err := columnRetainedPayloadJSONFromJSONDocument(cfg, jsonBytes)
	if err != nil {
		return nil, err
	}
	return EncodeTemplateV1DocumentJSON(retainedJSON)
}

func stripTopLevelFieldsFromTemplateV1StoredToInput(raw []byte, strip map[string]struct{}, resolver templateV1Resolver) ([]byte, bool, error) {
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		return nil, false, err
	}
	tpl, err := resolver.lookupTemplateV1(root.templateID)
	if err != nil {
		return nil, false, err
	}
	keptFields := make([]string, 0, len(tpl.fields))
	var keptValues []byte
	if root.slotted {
		table, fieldValues, err := td1sSplitSlottedBody(root.values, root.wide, len(tpl.fields))
		if err != nil {
			return nil, false, err
		}
		if err := td1sValidateOffsets(table, fieldValues, root.wide, len(tpl.fields)); err != nil {
			return nil, false, err
		}
		keptValues = make([]byte, 0, len(fieldValues))
		for i, field := range tpl.fields {
			if _, drop := strip[field]; drop {
				continue
			}
			start, end, err := td1sSlotRange(table, fieldValues, root.wide, len(tpl.fields), i)
			if err != nil {
				return nil, false, err
			}
			val := fieldValues[start:end]
			hasObj, err := templateV1RawValueHasNestedObject(val)
			if err != nil {
				return nil, false, err
			}
			if hasObj {
				return nil, false, nil
			}
			keptFields = append(keptFields, field)
			keptValues = append(keptValues, val...)
		}
	} else {
		keptValues = make([]byte, 0, len(root.values))
		pos := 0
		for _, field := range tpl.fields {
			start := pos
			if err := skipTemplateV1Value(root.values, &pos, resolver); err != nil {
				return nil, false, err
			}
			if _, drop := strip[field]; drop {
				continue
			}
			val := root.values[start:pos]
			hasObj, err := templateV1RawValueHasNestedObject(val)
			if err != nil {
				return nil, false, err
			}
			if hasObj {
				return nil, false, nil
			}
			keptFields = append(keptFields, field)
			keptValues = append(keptValues, val...)
		}
		if pos != len(root.values) {
			return nil, false, errors.New("collections: trailing template-v1 object values")
		}
	}
	rec, err := buildTemplateV1Record(keptFields)
	if err != nil {
		return nil, false, err
	}
	rootBody := make([]byte, 0, len(templateV1InsertDocumentMagic)+32+len(keptValues))
	rootBody = append(rootBody, templateV1InsertDocumentMagic...)
	rootBody = append(rootBody, rec.hash[:]...)
	rootBody = append(rootBody, keptValues...)
	return encodeTemplateV1RootWithSingleRecord(rootBody, rec), true, nil
}
