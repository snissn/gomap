package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/jsonsimd"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// ProjectedScalarKind classifies a scalar value extracted by RowFieldProjector.
type ProjectedScalarKind uint8

const (
	ProjectedScalarMissing ProjectedScalarKind = iota
	ProjectedScalarNull
	ProjectedScalarBool
	ProjectedScalarInt64
	ProjectedScalarFloat64
	ProjectedScalarString
	ProjectedScalarOther
	ProjectedScalarBytes
	ProjectedScalarUint64
)

// ProjectedScalar holds one field value projected from a stored document.
// For ProjectedScalarString, Bytes is a borrowed slice valid only until the
// next Extract or Close call on the projector and while the input doc slice
// remains valid.
type ProjectedScalar struct {
	Kind    ProjectedScalarKind
	Bool    bool
	Int64   int64
	Uint64  uint64
	Float64 float64
	Bytes   []byte
}

// RowFieldProjectorOptions configures NewRowFieldProjector.
type RowFieldProjectorOptions struct {
	// RequiredRawJSONSubstrings specifies optional raw byte substrings that
	// must all appear in a JSON document for Extract to parse it. Empty needles
	// are ignored. On non-JSON formats (template-v1, bson) this option is a
	// no-op. For printable ASCII needles without '"', '\', or '/', fast
	// rejection only falls back when the document contains "\\u"; for other
	// needles it falls back when the document contains any '\' byte.
	RequiredRawJSONSubstrings [][]byte

	// RequiredAnyRawJSONSubstrings specifies optional raw byte substrings of
	// which at least one non-empty needle must appear in a JSON document for
	// Extract to parse it (disjunctive prefilter). Empty needles are ignored;
	// if no non-empty needles remain, this option is a no-op.
	RequiredAnyRawJSONSubstrings [][]byte

	// NormalizeExtendedJSONNumbers normalizes single-key Extended JSON numeric
	// wrapper objects ({"$numberInt":...}, {"$numberLong":...}, {"$numberDouble":...})
	// into ProjectedScalarInt64 / ProjectedScalarFloat64 on JSON and template-v1
	// documents, matching secondary index numeric extraction semantics.
	NormalizeExtendedJSONNumbers bool
}

type projNeedle struct {
	bytes                 []byte
	safeFromSimpleEscapes bool
}

var projUnicodeEscapeSeq = []byte(`\u`)

func projNeedleSafeFromSimpleEscapes(needle []byte) bool {
	for _, b := range needle {
		if b < 0x20 || b > 0x7E || b == '"' || b == '\\' || b == '/' {
			return false
		}
	}
	return true
}

type projectorPathEdge struct {
	key      string
	keyBytes []byte
	child    *projectorPathNode
}

type projectorPathNode struct {
	slotIndices []int
	totalSlots  int
	children    []projectorPathEdge
}

type templateV1PlanKey struct {
	templateID uint64
	node       *projectorPathNode
}

type templateV1PlanStep struct {
	child *projectorPathNode // nil means skip this field
}

type projSlottedStep struct {
	slotIdx int
	child   *projectorPathNode
}

type templateV1NodePlan struct {
	fieldCount int
	// steps has length lastRelevantSlot+1 (or 0 if no fields match node).
	steps []templateV1PlanStep
	// slottedSteps holds only the non-nil projected slots for O(k) jumps.
	slottedSteps []projSlottedStep
}

// RowFieldProjector extracts a fixed set of dotted field paths directly from
// stored collection documents (JSON, template-v1, or BSON) into caller-owned
// ProjectedScalar slices without materializing intermediate maps or JSON.
type sharedProjectorTemplateState struct {
	refs                atomic.Int32
	mu                  sync.RWMutex
	templates           map[uint64]*templateV1Template
	nativeRead          *NativeJSONRead
	templateResolver    templateV1Resolver
	beginForegroundRead func() func()
	closeFn             func() error
}

func (st *sharedProjectorTemplateState) retain() bool {
	for {
		cur := st.refs.Load()
		if cur <= 0 {
			return false
		}
		if st.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (st *sharedProjectorTemplateState) release() error {
	if st.refs.Add(-1) == 0 {
		if st.closeFn != nil {
			return st.closeFn()
		}
	}
	return nil
}

// RowFieldProjector is single-goroutine owned; concurrent workers should each
// create their own projector or call Clone on a shared parent projector. Close
// must be called on the parent and each clone when finished to release any
// retained snapshot or native capture.
type RowFieldProjector struct {
	format                       DocumentFormat
	numPaths                     int
	root                         *projectorPathNode
	requiredNeedles              []projNeedle
	requiredAnyNeedles           []projNeedle
	normalizeExtendedJSONNumbers bool
	unescapeBuf                  []byte
	keyBuf                       []byte
	shared                       *sharedProjectorTemplateState
	templateByID                 map[uint64]*templateV1Template
	templatePlans                map[templateV1PlanKey]*templateV1NodePlan
	lastRootID                   uint64
	lastRootPlan                 *templateV1NodePlan
	lazyCol                      *Collection
	rowSchemaFastID              uint64
	rowSchemaFastPlan            *templateV1NodePlan
	closed                       bool
}

func (c *Collection) tryBuildRowSchemaFastPlan(root *projectorPathNode, opts RowFieldProjectorOptions) (uint64, *templateV1NodePlan, bool) {
	if opts.NormalizeExtendedJSONNumbers {
		return 0, nil, false
	}
	rowTplID := c.rowTemplateID.Load()
	if rowTplID == 0 {
		return 0, nil, false
	}
	compiled, err := c.compiledRowSchema()
	if err != nil || compiled == nil {
		return 0, nil, false
	}
	for i := range root.children {
		edge := &root.children[i]
		if len(edge.child.children) > 0 {
			return 0, nil, false
		}
		if colIdx, ok := compiled.colByName[edge.key]; ok {
			if compiled.schema.Columns[colIdx].Type == RowColJSON {
				return 0, nil, false
			}
		}
	}
	slottedSteps := make([]projSlottedStep, 0, len(root.children))
	for i := range root.children {
		edge := &root.children[i]
		colIdx, ok := compiled.colByName[edge.key]
		if !ok {
			continue
		}
		slottedSteps = append(slottedSteps, projSlottedStep{
			slotIdx: compiled.colToSorted[colIdx],
			child:   edge.child,
		})
	}
	return rowTplID, &templateV1NodePlan{
		fieldCount:   len(compiled.sortedFields),
		slottedSteps: slottedSteps,
	}, true
}

func projSplitEscapedFieldPath(rawPath string) ([]string, error) {
	if rawPath == "" {
		return nil, errors.New("collections: invalid empty field path")
	}
	if strings.IndexByte(rawPath, '\\') < 0 {
		segs := strings.Split(rawPath, ".")
		for _, seg := range segs {
			if seg == "" {
				return nil, fmt.Errorf("collections: invalid field path %q", rawPath)
			}
		}
		return segs, nil
	}
	var segs []string
	var buf strings.Builder
	buf.Grow(len(rawPath))
	for i := 0; i < len(rawPath); i++ {
		c := rawPath[i]
		switch c {
		case '.':
			if buf.Len() == 0 {
				return nil, fmt.Errorf("collections: invalid field path %q", rawPath)
			}
			segs = append(segs, buf.String())
			buf.Reset()
		case '\\':
			i++
			if i >= len(rawPath) {
				return nil, fmt.Errorf("collections: invalid field path %q: trailing escape", rawPath)
			}
			switch rawPath[i] {
			case '.', '\\':
				buf.WriteByte(rawPath[i])
			default:
				return nil, fmt.Errorf("collections: invalid field path %q: unknown escape \\%c", rawPath, rawPath[i])
			}
		default:
			buf.WriteByte(c)
		}
	}
	if buf.Len() == 0 {
		return nil, fmt.Errorf("collections: invalid field path %q", rawPath)
	}
	segs = append(segs, buf.String())
	return segs, nil
}

func buildProjectorTrie(paths []string) (*projectorPathNode, error) {
	root := &projectorPathNode{}
	for slotIdx, rawPath := range paths {
		if rawPath == "" {
			return nil, fmt.Errorf("collections: invalid empty field path at index %d", slotIdx)
		}
		segs, err := projSplitEscapedFieldPath(rawPath)
		if err != nil {
			return nil, err
		}
		cur := root
		cur.totalSlots++
		for _, seg := range segs {
			var next *projectorPathNode
			for i := range cur.children {
				if cur.children[i].key == seg {
					next = cur.children[i].child
					break
				}
			}
			if next == nil {
				next = &projectorPathNode{}
				cur.children = append(cur.children, projectorPathEdge{
					key:      seg,
					keyBytes: []byte(seg),
					child:    next,
				})
			}
			cur = next
			cur.totalSlots++
		}
		cur.slotIndices = append(cur.slotIndices, slotIdx)
	}
	return root, nil
}

// NewRowFieldProjector constructs a reusable single-goroutine field projector
// for the collection's document format.
func (c *Collection) NewRowFieldProjector(paths []string, opts RowFieldProjectorOptions) (*RowFieldProjector, error) {
	return c.newRowFieldProjectorWithSnapshot(paths, opts, nil, nil)
}

func (c *Collection) newRowFieldProjectorWithNativeRead(paths []string, opts RowFieldProjectorOptions, externalNativeRead *NativeJSONRead) (*RowFieldProjector, error) {
	return c.newRowFieldProjectorWithBounds(paths, opts, externalNativeRead, nil, nil)
}

func (c *Collection) newRowFieldProjectorWithSnapshot(paths []string, opts RowFieldProjectorOptions, externalSnap *backenddb.Snapshot, externalCatalog *collectionCatalog) (*RowFieldProjector, error) {
	return c.newRowFieldProjectorWithBounds(paths, opts, nil, externalSnap, externalCatalog)
}

func (c *Collection) newRowFieldProjectorWithBounds(paths []string, opts RowFieldProjectorOptions, externalNativeRead *NativeJSONRead, externalSnap *backenddb.Snapshot, externalCatalog *collectionCatalog) (*RowFieldProjector, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	root, err := buildProjectorTrie(paths)
	if err != nil {
		return nil, err
	}
	if c.nativeJSON == nil && c.db == nil {
		return nil, errCollectionDBNil
	}

	// Fast path for warm RowSchema (ENGINE = row) collections: when the row
	// template ID is already known and all requested paths are top-level
	// non-JSON RowSchema columns, precompute the slotted-TD1D jump plan
	// directly from the compiled RowSchema and defer snapshot/NativeJSONRead
	// capture lazily (only acquired if a non-matching template ID is ever seen).
	if externalNativeRead == nil && externalSnap == nil {
		meta := c.currentMeta()
		if meta.Options.RowSchema != nil && normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			if rowFastID, rowFastPlan, ok := c.tryBuildRowSchemaFastPlan(root, opts); ok {
				return &RowFieldProjector{
					format:            DocumentFormatTemplateV1,
					numPaths:          len(paths),
					root:              root,
					lazyCol:           c,
					rowSchemaFastID:   rowFastID,
					rowSchemaFastPlan: rowFastPlan,
				}, nil
			}
		}
	}

	format, shared, err := c.acquireProjectorTemplateState(externalNativeRead, externalSnap, externalCatalog)
	if err != nil {
		return nil, err
	}

	var needles []projNeedle
	var anyNeedles []projNeedle
	if format == DocumentFormatJSON {
		for _, needle := range opts.RequiredRawJSONSubstrings {
			if len(needle) == 0 {
				continue
			}
			cloned := bytes.Clone(needle)
			needles = append(needles, projNeedle{
				bytes:                 cloned,
				safeFromSimpleEscapes: projNeedleSafeFromSimpleEscapes(cloned),
			})
		}
		for _, needle := range opts.RequiredAnyRawJSONSubstrings {
			if len(needle) == 0 {
				continue
			}
			cloned := bytes.Clone(needle)
			anyNeedles = append(anyNeedles, projNeedle{
				bytes:                 cloned,
				safeFromSimpleEscapes: projNeedleSafeFromSimpleEscapes(cloned),
			})
		}
	}

	proj := &RowFieldProjector{
		format:                       format,
		numPaths:                     len(paths),
		root:                         root,
		requiredNeedles:              needles,
		requiredAnyNeedles:           anyNeedles,
		normalizeExtendedJSONNumbers: opts.NormalizeExtendedJSONNumbers,
	}
	if format == DocumentFormatTemplateV1 {
		proj.shared = shared
		proj.lazyCol = c
		proj.templateByID = make(map[uint64]*templateV1Template, 16)
		proj.templatePlans = make(map[templateV1PlanKey]*templateV1NodePlan, 16)
		if rowFastID, rowFastPlan, ok := c.tryBuildRowSchemaFastPlan(root, opts); ok {
			proj.rowSchemaFastID = rowFastID
			proj.rowSchemaFastPlan = rowFastPlan
		}
	}
	return proj, nil
}

func (c *Collection) acquireProjectorTemplateState(externalNativeRead *NativeJSONRead, externalSnap *backenddb.Snapshot, externalCatalog *collectionCatalog) (DocumentFormat, *sharedProjectorTemplateState, error) {
	var format DocumentFormat
	var nativeRead *NativeJSONRead
	var templateResolver templateV1Resolver
	var beginForegroundRead func() func()
	var closeFn func() error
	var err error

	if c.nativeJSON != nil {
		read := externalNativeRead
		ownsRead := read == nil
		if ownsRead {
			read, err = c.nativeJSON.Capture(c.name)
			if err != nil {
				return "", nil, err
			}
		}
		format = normalizedDocumentFormat(read.meta.Options.DocumentFormat)
		if format == DocumentFormatTemplateV1 {
			nativeRead = read
			if ownsRead {
				closeFn = read.Close
			}
		} else {
			if ownsRead {
				if err := read.Close(); err != nil {
					return "", nil, err
				}
			}
			if format != DocumentFormatJSON && format != DocumentFormatBSON {
				return "", nil, backenddb.ErrNativeSemanticUnsupported
			}
		}
	} else {
		if c.db == nil {
			return "", nil, errCollectionDBNil
		}
		meta := c.currentMeta()
		format, err = normalizeDocumentFormat(meta.Options.DocumentFormat)
		if err != nil {
			return "", nil, err
		}
		switch format {
		case DocumentFormatJSON, DocumentFormatBSON:
		case DocumentFormatTemplateV1:
			ownsSnap := externalSnap == nil
			snap := externalSnap
			if ownsSnap {
				snap = c.db.AcquireSnapshot()
				if snap == nil {
					return "", nil, backenddb.ErrClosed
				}
			}
			closeOnErr := true
			var bufferedTemplateRuns []memtable.Table
			defer func() {
				if closeOnErr {
					resetCollectionTables(bufferedTemplateRuns)
					if ownsSnap {
						_ = snap.Close()
					}
				}
			}()
			catalog := externalCatalog
			if catalog == nil {
				var err error
				catalog, err = c.catalogForSnapshot(snap)
				if err != nil {
					return "", nil, err
				}
				if catalog == nil {
					return "", nil, errCollectionNotFound
				}
			}
			plannerOptions, err := collectionPlannerOptionsForDB(c.db, meta)
			if err != nil {
				return "", nil, err
			}
			plannerOptions = collectionOptionsWithTemplateV1Resolver(plannerOptions, snap, catalog)
			bufferedTemplateRuns, err = cloneBufferedTemplateV1Runs(c.writeDomain, meta.Name)
			if err != nil {
				return "", nil, err
			}
			if ownsSnap && templateV1PlanningSnapshotNeedsRefresh(c.writeDomain, snap, bufferedTemplateRuns) {
				_, _, plannerOptions, err = c.refreshTemplateV1PlanningSnapshot(&snap, false, bufferedTemplateRuns, false)
				if err != nil {
					return "", nil, err
				}
			}
			if ownsSnap {
				snap.DetachForegroundRead()
			}
			closeOnErr = false
			templateResolver = plannerOptions.templateResolver
			beginForegroundRead = c.db.BeginForegroundRead
			closeFn = func() error {
				resetCollectionTables(bufferedTemplateRuns)
				if ownsSnap {
					return snap.Close()
				}
				return nil
			}
		default:
			return "", nil, fmt.Errorf("collections: unsupported document format %q", meta.Options.DocumentFormat)
		}
	}

	if format != DocumentFormatTemplateV1 {
		return format, nil, nil
	}
	shared := &sharedProjectorTemplateState{
		templates:           make(map[uint64]*templateV1Template, 16),
		nativeRead:          nativeRead,
		templateResolver:    templateResolver,
		beginForegroundRead: beginForegroundRead,
		closeFn:             closeFn,
	}
	shared.refs.Store(1)
	return format, shared, nil
}

func (p *RowFieldProjector) ensureTemplateState() error {
	if p.shared != nil {
		return nil
	}
	if p.lazyCol == nil {
		return errTemplateV1MissingResolver
	}
	_, shared, err := p.lazyCol.acquireProjectorTemplateState(nil, nil, nil)
	if err != nil {
		return err
	}
	p.shared = shared
	p.templateByID = make(map[uint64]*templateV1Template, 16)
	p.templatePlans = make(map[templateV1PlanKey]*templateV1NodePlan, 16)
	return nil
}

// Clone returns an independent single-goroutine RowFieldProjector sharing the
// immutable path trie and (for template-v1 collections) a thread-safe shared
// template cache and reference-counted snapshot/native-read lifetime. Each
// clone owns its own zero-lock plan cache and scratch buffers. Clone is safe
// to call concurrently from multiple worker goroutines on an open parent
// projector that is not being closed or concurrently used for Extract.
func (p *RowFieldProjector) Clone() (*RowFieldProjector, error) {
	if p == nil {
		return nil, errors.New("collections: row field projector is nil")
	}
	if p.closed {
		return nil, backenddb.ErrClosed
	}
	clone := &RowFieldProjector{
		format:                       p.format,
		numPaths:                     p.numPaths,
		root:                         p.root,
		requiredNeedles:              p.requiredNeedles,
		requiredAnyNeedles:           p.requiredAnyNeedles,
		normalizeExtendedJSONNumbers: p.normalizeExtendedJSONNumbers,
		lazyCol:                      p.lazyCol,
		rowSchemaFastID:              p.rowSchemaFastID,
		rowSchemaFastPlan:            p.rowSchemaFastPlan,
	}
	if p.shared != nil {
		if !p.shared.retain() {
			return nil, backenddb.ErrClosed
		}
		clone.shared = p.shared
		p.shared.mu.RLock()
		localTpls := make(map[uint64]*templateV1Template, max(16, len(p.shared.templates)))
		for id, tpl := range p.shared.templates {
			localTpls[id] = tpl
		}
		p.shared.mu.RUnlock()
		clone.templateByID = localTpls
		clone.templatePlans = make(map[templateV1PlanKey]*templateV1NodePlan, 16)
	}
	return clone, nil
}

// Close releases any snapshot or native capture held by the projector.
// Close is idempotent.
func (p *RowFieldProjector) Close() error {
	if p == nil || p.closed {
		return nil
	}
	p.closed = true
	p.unescapeBuf = nil
	p.keyBuf = nil
	p.templateByID = nil
	p.templatePlans = nil
	p.lastRootID = 0
	p.lastRootPlan = nil
	p.lazyCol = nil
	p.rowSchemaFastID = 0
	p.rowSchemaFastPlan = nil
	shared := p.shared
	p.shared = nil
	if shared != nil {
		return shared.release()
	}
	return nil
}

// Extract projects the configured paths from doc into out[:len(paths)].
// When RequiredRawJSONSubstrings fast-rejects a JSON document, Extract returns
// (false, nil). Otherwise it populates out and returns (true, nil).
func (p *RowFieldProjector) Extract(doc []byte, out []ProjectedScalar) (bool, error) {
	if p == nil {
		return false, errors.New("collections: row field projector is nil")
	}
	if p.closed {
		return false, backenddb.ErrClosed
	}
	if len(out) < p.numPaths {
		return false, fmt.Errorf("collections: projector output slice length %d < %d", len(out), p.numPaths)
	}
	if p.numPaths > 0 {
		clear(out[:p.numPaths])
	}
	switch p.format {
	case DocumentFormatJSON:
		return p.extractJSON(doc, out)
	case DocumentFormatTemplateV1:
		return p.extractTemplateV1(doc, out)
	case DocumentFormatBSON:
		return p.extractBSON(doc, out)
	default:
		return false, fmt.Errorf("collections: unsupported document format %q", p.format)
	}
}

// --- Number parsing (zero-alloc) ---

func parseProjectedNumberBytes(b []byte) (ProjectedScalar, error) {
	if len(b) == 0 {
		return ProjectedScalar{}, errors.New("collections: malformed number")
	}
	if v, ok := parseASCIIInt64(b); ok {
		return ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}, nil
	}
	if u, ok := parseASCIIUint64(b); ok {
		return ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: u}, nil
	}
	s := unsafe.String(unsafe.SliceData(b), len(b))
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return ProjectedScalar{}, fmt.Errorf("collections: malformed number: %w", err)
	}
	return ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: f}, nil
}

func parseASCIIUint64(b []byte) (uint64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	var acc uint64
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (math.MaxUint64-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	return acc, true
}

func parseASCIIInt64(b []byte) (int64, bool) {
	i := 0
	neg := false
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, false
		}
	}
	var limit uint64 = math.MaxInt64
	if neg {
		limit = math.MaxInt64 + 1
	}
	var acc uint64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (limit-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == math.MaxInt64+1 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

// --- JSON projector ---

func (p *RowFieldProjector) extractJSON(doc []byte, out []ProjectedScalar) (bool, error) {
	if len(p.requiredNeedles) > 0 || len(p.requiredAnyNeedles) > 0 {
		hasBackslash := -1
		hasUnicodeEscape := -1
		for _, needle := range p.requiredNeedles {
			if bytes.Index(doc, needle.bytes) < 0 {
				if needle.safeFromSimpleEscapes {
					if hasUnicodeEscape < 0 {
						if bytes.Index(doc, projUnicodeEscapeSeq) < 0 {
							hasUnicodeEscape = 0
						} else {
							hasUnicodeEscape = 1
						}
					}
					if hasUnicodeEscape == 0 {
						return false, nil
					}
				} else {
					if hasBackslash < 0 {
						if bytes.IndexByte(doc, '\\') < 0 {
							hasBackslash = 0
						} else {
							hasBackslash = 1
						}
					}
					if hasBackslash == 0 {
						return false, nil
					}
				}
			}
		}
		if len(p.requiredAnyNeedles) > 0 {
			matched := false
			anyUnsafe := false
			for _, needle := range p.requiredAnyNeedles {
				if bytes.Index(doc, needle.bytes) >= 0 {
					matched = true
					break
				}
				if !needle.safeFromSimpleEscapes {
					anyUnsafe = true
				}
			}
			if !matched {
				if anyUnsafe {
					if hasBackslash < 0 {
						if bytes.IndexByte(doc, '\\') < 0 {
							hasBackslash = 0
						} else {
							hasBackslash = 1
						}
					}
					if hasBackslash == 0 {
						return false, nil
					}
				} else {
					if hasUnicodeEscape < 0 {
						if bytes.Index(doc, projUnicodeEscapeSeq) < 0 {
							hasUnicodeEscape = 0
						} else {
							hasUnicodeEscape = 1
						}
					}
					if hasUnicodeEscape == 0 {
						return false, nil
					}
				}
			}
		}
	}
	if p.numPaths == 0 {
		return true, nil
	}
	p.unescapeBuf = p.unescapeBuf[:0]
	pos := skipJSONWhitespace(doc, 0)
	if pos >= len(doc) || doc[pos] != '{' {
		return false, errors.New("collections: malformed JSON document")
	}
	if _, err := p.scanJSONObject(doc, &pos, p.root, out, false); err != nil {
		return false, err
	}
	return true, nil
}

func skipJSONWhitespace(doc []byte, pos int) int {
	for pos < len(doc) {
		switch doc[pos] {
		case ' ', '\t', '\n', '\r':
			pos++
		default:
			return pos
		}
	}
	return pos
}

func (p *RowFieldProjector) scanJSONObject(doc []byte, pos *int, node *projectorPathNode, out []ProjectedScalar, needAdvance bool) (int, error) {
	n := len(doc)
	i := *pos
	if i >= n || doc[i] != '{' {
		return 0, errors.New("collections: expected JSON object")
	}
	i++
	i = skipJSONWhitespace(doc, i)
	if i >= n {
		return 0, errors.New("collections: truncated JSON object")
	}
	if doc[i] == '}' {
		*pos = i + 1
		return 0, nil
	}

	remaining := node.totalSlots
	foundTotal := 0

	for {
		if i >= n || doc[i] != '"' {
			return foundTotal, errors.New("collections: expected JSON object key")
		}
		keyBytes, nextPos, err := p.scanJSONKey(doc, i)
		if err != nil {
			return foundTotal, err
		}
		i = skipJSONWhitespace(doc, nextPos)
		if i >= n || doc[i] != ':' {
			return foundTotal, errors.New("collections: expected ':' after JSON object key")
		}
		i = skipJSONWhitespace(doc, i+1)
		if i >= n {
			return foundTotal, errors.New("collections: truncated JSON value")
		}

		var child *projectorPathNode
		for idx := range node.children {
			edge := &node.children[idx]
			if len(edge.keyBytes) == len(keyBytes) && bytes.Equal(edge.keyBytes, keyBytes) {
				child = edge.child
				break
			}
		}

		if child == nil {
			next, err := skipJSONValue(doc, i)
			if err != nil {
				return foundTotal, err
			}
			i = next
		} else {
			ch := doc[i]
			if ch == '{' {
				valScalar := ProjectedScalar{Kind: ProjectedScalarOther}
				extEnd := -1
				if p.normalizeExtendedJSONNumbers && len(child.slotIndices) > 0 {
					if sc, endPos, ok := p.tryParseJSONExtendedNumericObject(doc, i); ok {
						valScalar = sc
						extEnd = endPos
					}
				}
				for _, slot := range child.slotIndices {
					if out[slot].Kind == ProjectedScalarMissing {
						foundTotal++
						remaining--
					}
					out[slot] = valScalar
				}
				if len(child.children) > 0 {
					subSlots := child.totalSlots - len(child.slotIndices)
					subAdvance := needAdvance || remaining > subSlots
					subFound, err := p.scanJSONObject(doc, &i, child, out, subAdvance)
					if err != nil {
						return foundTotal, err
					}
					foundTotal += subFound
					remaining -= subFound
					if !subAdvance {
						// No more targets exist outside child and caller does not
						// require *pos to advance past this object; return now so
						// we never inspect a mid-object position left by child.
						*pos = i
						return foundTotal, nil
					}
				} else if needAdvance || remaining > 0 {
					if extEnd >= 0 {
						i = extEnd
					} else {
						next, err := skipJSONValue(doc, i)
						if err != nil {
							return foundTotal, err
						}
						i = next
					}
				}
			} else if len(child.slotIndices) > 0 {
				descSlots := child.totalSlots - len(child.slotIndices)
				val, next, err := p.parseJSONScalar(doc, i, needAdvance || remaining > child.totalSlots)
				if err != nil {
					return foundTotal, err
				}
				i = next
				for _, slot := range child.slotIndices {
					if out[slot].Kind == ProjectedScalarMissing {
						foundTotal++
						remaining--
					}
					out[slot] = val
				}
				if descSlots > 0 {
					foundTotal += descSlots
					remaining -= descSlots
				}
			} else {
				// Target expected nested object fields, but value is not an object.
				// Descendant slots under child are resolved as Missing.
				foundTotal += child.totalSlots
				remaining -= child.totalSlots
				if needAdvance || remaining > 0 {
					next, err := skipJSONValue(doc, i)
					if err != nil {
						return foundTotal, err
					}
					i = next
				}
			}
		}

		if !needAdvance && remaining <= 0 {
			*pos = i
			return foundTotal, nil
		}

		i = skipJSONWhitespace(doc, i)
		if i >= n {
			return foundTotal, errors.New("collections: truncated JSON object")
		}
		if doc[i] == ',' {
			i = skipJSONWhitespace(doc, i+1)
			continue
		}
		if doc[i] == '}' {
			*pos = i + 1
			return foundTotal, nil
		}
		return foundTotal, errors.New("collections: expected ',' or '}' in JSON object")
	}
}

func (p *RowFieldProjector) scanJSONKey(doc []byte, pos int) ([]byte, int, error) {
	// doc[pos] == '"'
	start := pos + 1
	i := jsonsimd.ScanStringEnd(doc, start)
	if i >= len(doc) {
		return nil, 0, errors.New("collections: unterminated JSON string")
	}
	c := doc[i]
	if c == '"' {
		return doc[start:i], i + 1, nil
	}
	if c == '\\' {
		p.keyBuf = p.keyBuf[:0]
		var err error
		p.keyBuf, i, err = appendUnescapedJSONString(p.keyBuf, doc, start, i)
		if err != nil {
			return nil, 0, err
		}
		return p.keyBuf, i, nil
	}
	return nil, 0, errors.New("collections: invalid control character in JSON string")
}

func (p *RowFieldProjector) parseJSONScalar(doc []byte, pos int, needSkipComplex bool) (ProjectedScalar, int, error) {
	n := len(doc)
	switch doc[pos] {
	case '"':
		start := pos + 1
		i := jsonsimd.ScanStringEnd(doc, start)
		if i >= n {
			return ProjectedScalar{}, 0, errors.New("collections: unterminated JSON string")
		}
		c := doc[i]
		if c == '"' {
			return ProjectedScalar{Kind: ProjectedScalarString, Bytes: doc[start:i]}, i + 1, nil
		}
		if c == '\\' {
			bufStart := len(p.unescapeBuf)
			var err error
			p.unescapeBuf, i, err = appendUnescapedJSONString(p.unescapeBuf, doc, start, i)
			if err != nil {
				return ProjectedScalar{}, 0, err
			}
			return ProjectedScalar{Kind: ProjectedScalarString, Bytes: p.unescapeBuf[bufStart:]}, i, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: invalid control character in JSON string")
	case 't':
		if pos+4 <= n && doc[pos+1] == 'r' && doc[pos+2] == 'u' && doc[pos+3] == 'e' {
			return ProjectedScalar{Kind: ProjectedScalarBool, Bool: true}, pos + 4, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: malformed JSON true literal")
	case 'f':
		if pos+5 <= n && doc[pos+1] == 'a' && doc[pos+2] == 'l' && doc[pos+3] == 's' && doc[pos+4] == 'e' {
			return ProjectedScalar{Kind: ProjectedScalarBool, Bool: false}, pos + 5, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: malformed JSON false literal")
	case 'n':
		if pos+4 <= n && doc[pos+1] == 'u' && doc[pos+2] == 'l' && doc[pos+3] == 'l' {
			return ProjectedScalar{Kind: ProjectedScalarNull}, pos + 4, nil
		}
		return ProjectedScalar{}, 0, errors.New("collections: malformed JSON null literal")
	case '[':
		next := pos
		if needSkipComplex {
			var err error
			next, err = skipJSONValue(doc, pos)
			if err != nil {
				return ProjectedScalar{}, 0, err
			}
		}
		return ProjectedScalar{Kind: ProjectedScalarOther}, next, nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		end := scanJSONNumberEnd(doc, pos)
		if end <= pos {
			return ProjectedScalar{}, 0, errors.New("collections: malformed JSON number")
		}
		sc, err := parseProjectedNumberBytes(doc[pos:end])
		if err != nil {
			return ProjectedScalar{}, 0, err
		}
		return sc, end, nil
	default:
		return ProjectedScalar{}, 0, errors.New("collections: unexpected JSON token")
	}
}

func scanJSONNumberEnd(doc []byte, pos int) int {
	n := len(doc)
	i := pos
	for i < n {
		switch doc[i] {
		case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '-', '+', '.', 'e', 'E':
			i++
		default:
			return i
		}
	}
	return i
}

func skipJSONValue(doc []byte, pos int) (int, error) {
	n := len(doc)
	if pos >= n {
		return 0, errors.New("collections: truncated JSON value")
	}
	switch doc[pos] {
	case '"':
		return skipJSONString(doc, pos)
	case '{', '[':
		depth := 0
		i := pos
		for i < n {
			switch doc[i] {
			case '"':
				next, err := skipJSONString(doc, i)
				if err != nil {
					return 0, err
				}
				i = next
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, nil
				}
			}
			i++
		}
		return 0, errors.New("collections: unterminated JSON container")
	case 't':
		if pos+4 <= n && doc[pos+1] == 'r' && doc[pos+2] == 'u' && doc[pos+3] == 'e' {
			return pos + 4, nil
		}
		return 0, errors.New("collections: malformed JSON true literal")
	case 'f':
		if pos+5 <= n && doc[pos+1] == 'a' && doc[pos+2] == 'l' && doc[pos+3] == 's' && doc[pos+4] == 'e' {
			return pos + 5, nil
		}
		return 0, errors.New("collections: malformed JSON false literal")
	case 'n':
		if pos+4 <= n && doc[pos+1] == 'u' && doc[pos+2] == 'l' && doc[pos+3] == 'l' {
			return pos + 4, nil
		}
		return 0, errors.New("collections: malformed JSON null literal")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return scanJSONNumberEnd(doc, pos), nil
	default:
		return 0, errors.New("collections: unexpected JSON token")
	}
}

func skipJSONString(doc []byte, pos int) (int, error) {
	i := pos + 1
	n := len(doc)
	for i < n {
		i = jsonsimd.ScanStringEnd(doc, i)
		if i >= n {
			break
		}
		c := doc[i]
		if c == '"' {
			return i + 1, nil
		}
		if c == '\\' {
			i += 2
			continue
		}
		i++
	}
	return 0, errors.New("collections: unterminated JSON string")
}

func appendUnescapedJSONString(dst, doc []byte, start, escPos int) ([]byte, int, error) {
	dst = append(dst, doc[start:escPos]...)
	i := escPos
	n := len(doc)
	for i < n {
		c := doc[i]
		if c == '"' {
			return dst, i + 1, nil
		}
		if c != '\\' {
			if c < 0x20 {
				return nil, 0, errors.New("collections: invalid control character in JSON string")
			}
			dst = append(dst, c)
			i++
			continue
		}
		i++
		if i >= n {
			return nil, 0, errors.New("collections: truncated JSON escape")
		}
		switch doc[i] {
		case '"', '\\', '/':
			dst = append(dst, doc[i])
			i++
		case 'b':
			dst = append(dst, '\b')
			i++
		case 'f':
			dst = append(dst, '\f')
			i++
		case 'n':
			dst = append(dst, '\n')
			i++
		case 'r':
			dst = append(dst, '\r')
			i++
		case 't':
			dst = append(dst, '\t')
			i++
		case 'u':
			if i+5 > n {
				return nil, 0, errors.New("collections: truncated JSON unicode escape")
			}
			r1, ok := parseHex4(doc[i+1 : i+5])
			if !ok {
				return nil, 0, errors.New("collections: invalid JSON unicode escape")
			}
			i += 5
			if utf16.IsSurrogate(r1) && i+6 <= n && doc[i] == '\\' && doc[i+1] == 'u' {
				if r2, ok2 := parseHex4(doc[i+2 : i+6]); ok2 {
					combined := utf16.DecodeRune(r1, r2)
					if combined != utf8.RuneError {
						dst = utf8.AppendRune(dst, combined)
						i += 6
						continue
					}
				}
			}
			dst = utf8.AppendRune(dst, r1)
		default:
			return nil, 0, errors.New("collections: invalid JSON escape sequence")
		}
	}
	return nil, 0, errors.New("collections: unterminated JSON string")
}

func parseHex4(b []byte) (rune, bool) {
	var v rune
	for i := 0; i < 4; i++ {
		c := b[i]
		var d rune
		switch {
		case c >= '0' && c <= '9':
			d = rune(c - '0')
		case c >= 'a' && c <= 'f':
			d = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = rune(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

// --- Template-V1 projector ---

func (p *RowFieldProjector) lookupTemplate(id uint64) (*templateV1Template, error) {
	if tpl, ok := p.templateByID[id]; ok {
		return tpl, nil
	}
	shared := p.shared
	if shared == nil {
		return nil, errTemplateV1MissingResolver
	}
	shared.mu.RLock()
	if tpl, ok := shared.templates[id]; ok {
		shared.mu.RUnlock()
		p.templateByID[id] = tpl
		return tpl, nil
	}
	shared.mu.RUnlock()

	shared.mu.Lock()
	if tpl, ok := shared.templates[id]; ok {
		shared.mu.Unlock()
		p.templateByID[id] = tpl
		return tpl, nil
	}
	var tpl *templateV1Template
	var err error
	if shared.nativeRead != nil {
		tpl, err = shared.nativeRead.lookupTemplateV1(id)
	} else if shared.templateResolver != nil {
		if shared.beginForegroundRead != nil {
			endRead := shared.beginForegroundRead()
			defer endRead()
		}
		tpl, err = shared.templateResolver.lookupTemplateV1(id)
	} else {
		shared.mu.Unlock()
		return nil, errTemplateV1MissingResolver
	}
	if err != nil {
		shared.mu.Unlock()
		return nil, err
	}
	shared.templates[id] = tpl
	shared.mu.Unlock()
	p.templateByID[id] = tpl
	if p.lazyCol != nil && p.lazyCol.rowTemplateID.Load() == 0 {
		if compiled, cerr := p.lazyCol.compiledRowSchema(); cerr == nil && compiled != nil && len(tpl.fields) == len(compiled.sortedFields) {
			match := true
			for i, f := range compiled.sortedFields {
				if tpl.fields[i] != f {
					match = false
					break
				}
			}
			if match {
				p.lazyCol.storeRowTemplateID(id)
			}
		}
	}
	return tpl, nil
}

func (p *RowFieldProjector) planForTemplate(templateID uint64, node *projectorPathNode) (*templateV1NodePlan, error) {
	if node == p.root && templateID == p.lastRootID && p.lastRootPlan != nil {
		return p.lastRootPlan, nil
	}
	key := templateV1PlanKey{templateID: templateID, node: node}
	if plan, ok := p.templatePlans[key]; ok {
		if node == p.root {
			p.lastRootID = templateID
			p.lastRootPlan = plan
		}
		return plan, nil
	}
	tpl, err := p.lookupTemplate(templateID)
	if err != nil {
		return nil, err
	}
	lastRelevant := -1
	var steps []templateV1PlanStep
	var slottedSteps []projSlottedStep
	for i, fieldName := range tpl.fields {
		var matchedChild *projectorPathNode
		for j := range node.children {
			if node.children[j].key == fieldName {
				matchedChild = node.children[j].child
				break
			}
		}
		if matchedChild != nil {
			if steps == nil {
				steps = make([]templateV1PlanStep, len(tpl.fields))
			}
			steps[i].child = matchedChild
			slottedSteps = append(slottedSteps, projSlottedStep{slotIdx: i, child: matchedChild})
			lastRelevant = i
		}
	}
	if lastRelevant >= 0 {
		steps = steps[:lastRelevant+1]
	}
	plan := &templateV1NodePlan{
		fieldCount:   len(tpl.fields),
		steps:        steps,
		slottedSteps: slottedSteps,
	}
	p.templatePlans[key] = plan
	if node == p.root {
		p.lastRootID = templateID
		p.lastRootPlan = plan
	}
	return plan, nil
}

func (p *RowFieldProjector) extractTemplateV1(doc []byte, out []ProjectedScalar) (bool, error) {
	if p.numPaths == 0 {
		return true, nil
	}
	if hasTemplateV1Magic(doc, templateV1InputMagic) || hasTemplateV1Magic(doc, templateV1InsertDocumentMagic) {
		prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments([][]byte{doc}, nil, false, false)
		if err != nil {
			return false, err
		}
		tmp := &RowFieldProjector{
			format:                       p.format,
			numPaths:                     p.numPaths,
			root:                         p.root,
			normalizeExtendedJSONNumbers: p.normalizeExtendedJSONNumbers,
			shared: &sharedProjectorTemplateState{
				templates:        make(map[uint64]*templateV1Template, 4),
				templateResolver: nextResolver,
			},
			templateByID:  make(map[uint64]*templateV1Template, 4),
			templatePlans: make(map[templateV1PlanKey]*templateV1NodePlan, 4),
		}
		return tmp.extractTemplateV1(prepared[0], out)
	}
	rootRef, err := parseTemplateV1StoredDocument(doc)
	if err != nil {
		return false, err
	}
	if rootRef.slotted && p.rowSchemaFastID != 0 && rootRef.templateID == p.rowSchemaFastID {
		if err := p.projExtractSlottedPlan(p.rowSchemaFastPlan, rootRef.values, rootRef.wide, out); err != nil {
			return false, err
		}
		return true, nil
	}
	if p.shared == nil {
		if err := p.ensureTemplateState(); err != nil {
			return false, err
		}
	}
	if rootRef.slotted {
		if err := p.projExtractSlottedObject(rootRef.templateID, rootRef.values, rootRef.wide, p.root, out); err != nil {
			return false, err
		}
		return true, nil
	}
	pos := 0
	if err := p.extractTemplateV1Object(rootRef.templateID, rootRef.values, &pos, p.root, out, false); err != nil {
		return false, err
	}
	return true, nil
}

func (p *RowFieldProjector) projExtractSlottedObject(templateID uint64, body []byte, wide bool, node *projectorPathNode, out []ProjectedScalar) error {
	plan, err := p.planForTemplate(templateID, node)
	if err != nil {
		return err
	}
	return p.projExtractSlottedPlan(plan, body, wide, out)
}

func (p *RowFieldProjector) projExtractSlottedPlan(plan *templateV1NodePlan, body []byte, wide bool, out []ProjectedScalar) error {
	if len(plan.slottedSteps) == 0 {
		return nil
	}
	nFields := plan.fieldCount
	table, fieldValues, err := td1sSplitSlottedBody(body, wide, nFields)
	if err != nil {
		return err
	}
	vLen := len(fieldValues)
	lastSlot := nFields - 1
	if !wide {
		for i := range plan.slottedSteps {
			step := plan.slottedSteps[i]
			slot := step.slotIdx
			start := 0
			if slot > 0 {
				off := (slot - 1) * 2
				start = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			end := vLen
			if slot < lastSlot {
				off := slot * 2
				end = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			if start > end || end > vLen {
				return errors.New("collections: malformed slotted template-v1 offset table")
			}
			pos := start
			if err := p.extractTemplateV1Value(fieldValues[:end], &pos, step.child, out, false); err != nil {
				return err
			}
		}
		return nil
	}
	for i := range plan.slottedSteps {
		step := plan.slottedSteps[i]
		start, end, err := td1sSlotRange(table, fieldValues, true, nFields, step.slotIdx)
		if err != nil {
			return err
		}
		pos := start
		if err := p.extractTemplateV1Value(fieldValues[:end], &pos, step.child, out, false); err != nil {
			return err
		}
	}
	return nil
}

func (p *RowFieldProjector) extractTemplateV1Object(templateID uint64, raw []byte, pos *int, node *projectorPathNode, out []ProjectedScalar, needAdvance bool) error {
	plan, err := p.planForTemplate(templateID, node)
	if err != nil {
		return err
	}
	nSteps := len(plan.steps)
	for i := 0; i < nSteps; i++ {
		child := plan.steps[i].child
		if child == nil {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
			continue
		}
		moreFields := needAdvance || i+1 < nSteps
		if err := p.extractTemplateV1Value(raw, pos, child, out, moreFields); err != nil {
			return err
		}
	}
	if needAdvance {
		for i := nSteps; i < plan.fieldCount; i++ {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *RowFieldProjector) extractTemplateV1Value(raw []byte, pos *int, child *projectorPathNode, out []ProjectedScalar, needAdvance bool) error {
	if *pos >= len(raw) {
		return errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos++
	switch kind {
	case templateV1KindNull:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarNull}
		}
		return nil
	case templateV1KindFalse:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarBool, Bool: false}
		}
		return nil
	case templateV1KindTrue:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarBool, Bool: true}
		}
		return nil
	case templateV1KindFloat64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 number")
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(raw[*pos:]))
		*pos += 8
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: v}
		}
		return nil
	case templateV1KindInt64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 int64")
		}
		v := int64(binary.LittleEndian.Uint64(raw[*pos:]))
		*pos += 8
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}
		}
		return nil
	case templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 uint64")
		}
		u := binary.LittleEndian.Uint64(raw[*pos:])
		*pos += 8
		// Project exact int64 up to math.MaxInt64 and lossless ProjectedScalarUint64
		// above math.MaxInt64 so comparisons, grouping, and BSONOrderedV2 index
		// pushdown preserve full 64-bit unsigned precision without float64 rounding.
		var sc ProjectedScalar
		if u <= math.MaxInt64 {
			sc = ProjectedScalar{Kind: ProjectedScalarInt64, Int64: int64(u)}
		} else {
			sc = ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: u}
		}
		for _, slot := range child.slotIndices {
			out[slot] = sc
		}
		return nil
	case templateV1KindBytes:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 bytes")
		}
		binBytes := raw[*pos : *pos+int(n)]
		*pos += int(n)
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarBytes, Bytes: binBytes}
		}
		return nil
	case templateV1KindJSONNumber:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 JSON number")
		}
		numBytes := raw[*pos : *pos+int(n)]
		*pos += int(n)
		if len(child.slotIndices) > 0 {
			sc, err := parseProjectedNumberBytes(numBytes)
			if err != nil {
				return err
			}
			for _, slot := range child.slotIndices {
				out[slot] = sc
			}
		}
		return nil
	case templateV1KindString:
		var n uint64
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n = uint64(raw[*pos])
			*pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, pos)
			if err != nil {
				return err
			}
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 string")
		}
		strBytes := raw[*pos : *pos+int(n)]
		*pos += int(n)
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarString, Bytes: strBytes}
		}
		return nil
	case templateV1KindArray:
		for _, slot := range child.slotIndices {
			out[slot] = ProjectedScalar{Kind: ProjectedScalarOther}
		}
		if !needAdvance {
			return nil
		}
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindObject:
		id, err := readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return fmt.Errorf("collections: malformed template-v1 object: %w", err)
		}
		valScalar := ProjectedScalar{Kind: ProjectedScalarOther}
		if p.normalizeExtendedJSONNumbers && len(child.slotIndices) > 0 {
			tpl, tplErr := p.lookupTemplate(id)
			if tplErr != nil {
				return tplErr
			}
			if len(tpl.fields) == 1 && isExtendedJSONNumberField(tpl.fields[0]) {
				if sc, ok := parseTemplateV1ExtendedNumericField(tpl.fields[0], raw[*pos:]); ok {
					valScalar = sc
				}
			}
		}
		for _, slot := range child.slotIndices {
			out[slot] = valScalar
		}
		if len(child.children) > 0 {
			return p.extractTemplateV1Object(id, raw, pos, child, out, needAdvance)
		}
		if !needAdvance {
			return nil
		}
		tpl, err := p.lookupTemplate(id)
		if err != nil {
			return err
		}
		for range tpl.fields {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindSlottedObject:
		ref, err := td1sReadStoredSlottedObject(raw, pos)
		if err != nil {
			return err
		}
		valScalar := ProjectedScalar{Kind: ProjectedScalarOther}
		if p.normalizeExtendedJSONNumbers && len(child.slotIndices) > 0 {
			tpl, tplErr := p.lookupTemplate(ref.templateID)
			if tplErr != nil {
				return tplErr
			}
			if len(tpl.fields) == 1 && isExtendedJSONNumberField(tpl.fields[0]) {
				_, fieldValues, splitErr := td1sSplitSlottedBody(ref.values, ref.wide, 1)
				if splitErr != nil {
					return splitErr
				}
				if sc, ok := parseTemplateV1ExtendedNumericField(tpl.fields[0], fieldValues); ok {
					valScalar = sc
				}
			}
		}
		for _, slot := range child.slotIndices {
			out[slot] = valScalar
		}
		if len(child.children) > 0 {
			return p.projExtractSlottedObject(ref.templateID, ref.values, ref.wide, child, out)
		}
		return nil
	default:
		return fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func (p *RowFieldProjector) skipTemplateV1ValueFast(raw []byte, pos *int) error {
	if *pos >= len(raw) {
		return errors.New("collections: malformed template-v1 value")
	}
	kind := raw[*pos]
	*pos++
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		return nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-*pos < 8 {
			return errors.New("collections: malformed template-v1 number")
		}
		*pos += 8
		return nil
	case templateV1KindString, templateV1KindJSONNumber, templateV1KindBytes:
		if *pos < len(raw) && raw[*pos] < 0x80 {
			n := int(raw[*pos])
			next := *pos + 1 + n
			if next > len(raw) {
				return errors.New("collections: malformed template-v1 value")
			}
			*pos = next
			return nil
		}
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return err
		}
		if n > uint64(len(raw)-*pos) {
			return errors.New("collections: malformed template-v1 value")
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
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindObject:
		id, err := readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return fmt.Errorf("collections: malformed template-v1 object: %w", err)
		}
		tpl, err := p.lookupTemplate(id)
		if err != nil {
			return err
		}
		for range tpl.fields {
			if err := p.skipTemplateV1ValueFast(raw, pos); err != nil {
				return err
			}
		}
		return nil
	case templateV1KindSlottedObject:
		if _, err := td1sReadStoredSlottedObject(raw, pos); err != nil {
			return err
		}
		return nil
	default:
		return fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

// --- BSON projector ---

func (p *RowFieldProjector) extractBSON(doc []byte, out []ProjectedScalar) (bool, error) {
	if p.numPaths == 0 {
		return true, nil
	}
	if err := p.scanBSONObject(doc, p.root, out); err != nil {
		return false, err
	}
	return true, nil
}

func (p *RowFieldProjector) scanBSONObject(doc []byte, node *projectorPathNode, out []ProjectedScalar) error {
	if len(doc) < 5 {
		return errors.New("collections: malformed BSON document")
	}
	docLen := int(int32(binary.LittleEndian.Uint32(doc[:4])))
	if docLen < 5 || docLen > len(doc) || doc[docLen-1] != 0 {
		return errors.New("collections: malformed BSON document")
	}
	rem := doc[4 : docLen-1]
	remaining := node.totalSlots
	for len(rem) > 0 && remaining > 0 {
		elemType, key, val, next, ok := readBSONElementFast(rem)
		if !ok {
			return errors.New("collections: malformed BSON element")
		}
		rem = next
		var child *projectorPathNode
		for i := range node.children {
			edge := &node.children[i]
			if len(edge.keyBytes) == len(key) && bytes.Equal(edge.keyBytes, key) {
				child = edge.child
				break
			}
		}
		if child == nil {
			continue
		}
		switch bson.Type(elemType) {
		case bson.TypeEmbeddedDocument:
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = ProjectedScalar{Kind: ProjectedScalarOther}
			}
			if len(child.children) > 0 {
				if err := p.scanBSONObject(val, child, out); err != nil {
					return err
				}
				remaining -= child.totalSlots - len(child.slotIndices)
			}
		case bson.TypeString:
			if len(val) < 5 || val[len(val)-1] != 0 {
				return errors.New("collections: malformed BSON string")
			}
			sc := ProjectedScalar{Kind: ProjectedScalarString, Bytes: val[4 : len(val)-1]}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		case bson.TypeInt32:
			sc := ProjectedScalar{Kind: ProjectedScalarInt64, Int64: int64(int32(binary.LittleEndian.Uint32(val)))}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		case bson.TypeInt64:
			sc := ProjectedScalar{Kind: ProjectedScalarInt64, Int64: int64(binary.LittleEndian.Uint64(val))}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		case bson.TypeDouble:
			sc := ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: math.Float64frombits(binary.LittleEndian.Uint64(val))}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		case bson.TypeDecimal128:
			sc := ProjectedScalar{Kind: ProjectedScalarOther}
			if len(val) == 16 {
				l := binary.LittleEndian.Uint64(val[:8])
				h := binary.LittleEndian.Uint64(val[8:16])
				d := bson.NewDecimal128(h, l)
				if u, err := strconv.ParseUint(d.String(), 10, 64); err == nil && u > math.MaxInt64 {
					sc = ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: u}
				}
			}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		case bson.TypeBoolean:
			sc := ProjectedScalar{Kind: ProjectedScalarBool, Bool: val[0] != 0}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		case bson.TypeNull:
			sc := ProjectedScalar{Kind: ProjectedScalarNull}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		default:
			sc := ProjectedScalar{Kind: ProjectedScalarOther}
			for _, slot := range child.slotIndices {
				if out[slot].Kind == ProjectedScalarMissing {
					remaining--
				}
				out[slot] = sc
			}
		}
	}
	return nil
}

func parseExtendedJSONNumericScalar(field, raw string) (ProjectedScalar, bool) {
	switch field {
	case "$numberInt", "$numberLong":
		v, err := parseJSONInt64IndexValue(raw)
		if err != nil {
			return ProjectedScalar{}, false
		}
		return ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}, true
	case "$numberDouble":
		f, err := parseJSONDoubleIndexValue(raw)
		if err != nil {
			return ProjectedScalar{}, false
		}
		if f == 0 {
			f = 0
		}
		return ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: f}, true
	default:
		return ProjectedScalar{}, false
	}
}

func (p *RowFieldProjector) tryParseJSONExtendedNumericObject(doc []byte, pos int) (ProjectedScalar, int, bool) {
	n := len(doc)
	if pos >= n || doc[pos] != '{' {
		return ProjectedScalar{}, 0, false
	}
	i := skipJSONWhitespace(doc, pos+1)
	if i >= n || doc[i] != '"' {
		return ProjectedScalar{}, 0, false
	}
	keyBytes, next, err := p.scanJSONKey(doc, i)
	if err != nil {
		return ProjectedScalar{}, 0, false
	}
	var field string
	switch {
	case bytes.Equal(keyBytes, []byte("$numberInt")):
		field = "$numberInt"
	case bytes.Equal(keyBytes, []byte("$numberLong")):
		field = "$numberLong"
	case bytes.Equal(keyBytes, []byte("$numberDouble")):
		field = "$numberDouble"
	default:
		return ProjectedScalar{}, 0, false
	}
	i = skipJSONWhitespace(doc, next)
	if i >= n || doc[i] != ':' {
		return ProjectedScalar{}, 0, false
	}
	i = skipJSONWhitespace(doc, i+1)
	if i >= n || doc[i] != '"' {
		return ProjectedScalar{}, 0, false
	}
	strVal, valNext, err := p.parseJSONScalar(doc, i, false)
	if err != nil || strVal.Kind != ProjectedScalarString {
		return ProjectedScalar{}, 0, false
	}
	i = skipJSONWhitespace(doc, valNext)
	if i >= n || doc[i] != '}' {
		return ProjectedScalar{}, 0, false
	}
	sc, ok := parseExtendedJSONNumericScalar(field, string(strVal.Bytes))
	if !ok {
		return ProjectedScalar{}, 0, false
	}
	return sc, i + 1, true
}

func parseTemplateV1ExtendedNumericField(field string, raw []byte) (ProjectedScalar, bool) {
	if len(raw) == 0 || raw[0] != templateV1KindString {
		return ProjectedScalar{}, false
	}
	pos := 1
	n, err := readTemplateV1Uvarint(raw, &pos)
	if err != nil || n > uint64(len(raw)-pos) {
		return ProjectedScalar{}, false
	}
	return parseExtendedJSONNumericScalar(field, string(raw[pos:pos+int(n)]))
}

// RowSchemaFastProjection is a stateless, goroutine-safe projection over a
// warm ENGINE = row collection's canonical slotted TD1S records.
type RowSchemaFastProjection struct {
	RowTemplateID uint64
	FieldCount    int
	SlotIndices   []int
	Schema        *RowSchema
}

// BuildRowSchemaFastProjectionWithPK compiles a zero-allocation stateless fast
// projection for top-level non-JSON RowSchema columns when the collection's
// canonical rowTemplateID is warm and OrderedPrimaryKeyIDs is enabled.
// slotBuf is used as backing storage for SlotIndices when cap(slotBuf) >= len(colNames).
func (c *Collection) BuildRowSchemaFastProjectionWithPK(colNames []string, slotBuf []int) (RowSchemaFastProjection, RowColumnDef, bool) {
	if c == nil || len(colNames) == 0 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	rowTplID := c.rowTemplateID.Load()
	if rowTplID == 0 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	meta := c.currentMeta()
	schema := meta.Options.RowSchema
	if schema == nil || !schema.OrderedPrimaryKeyIDs || normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	compiled, err := c.compiledRowSchema()
	if err != nil || compiled == nil {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	var pkCol RowColumnDef
	hasPK := false
	for i := range schema.Columns {
		col := schema.Columns[i]
		if col.PrimaryKey && col.Name != "" && col.Name != "_id" {
			pkCol = col
			hasPK = true
			break
		}
	}
	if !hasPK {
		return RowSchemaFastProjection{}, RowColumnDef{}, false
	}
	var slots []int
	if cap(slotBuf) >= len(colNames) {
		slots = slotBuf[:len(colNames)]
	} else {
		slots = make([]int, len(colNames))
	}
	for i, name := range colNames {
		colIdx, ok := compiled.colByName[name]
		if !ok {
			return RowSchemaFastProjection{}, RowColumnDef{}, false
		}
		switch schema.Columns[colIdx].Type {
		case RowColInt64, RowColUint64, RowColFloat64, RowColBool, RowColString, RowColBytes:
		default:
			return RowSchemaFastProjection{}, RowColumnDef{}, false
		}
		slots[i] = compiled.colToSorted[colIdx]
	}
	return RowSchemaFastProjection{
		RowTemplateID: rowTplID,
		FieldCount:    len(compiled.sortedFields),
		SlotIndices:   slots,
		Schema:        schema,
	}, pkCol, true
}

// Extract decodes the projected TD1S slots from doc directly into
// out[:len(p.SlotIndices)] without clearing out or mutating p.
// Returns (true, nil) on canonical template hit, (false, nil) when doc uses a
// different template or non-scalar value (caller should fall back to
// RowFieldProjector), or (false, err) on malformed record.
func (p *RowSchemaFastProjection) Extract(doc []byte, out []ProjectedScalar) (bool, error) {
	if len(out) < len(p.SlotIndices) {
		return false, fmt.Errorf("collections: fast projection output slice length %d < %d", len(out), len(p.SlotIndices))
	}
	rootRef, err := parseTemplateV1StoredDocument(doc)
	if err != nil {
		return false, err
	}
	if !rootRef.slotted || rootRef.templateID != p.RowTemplateID {
		return false, nil
	}
	nFields := p.FieldCount
	table, fieldValues, err := td1sSplitSlottedBody(rootRef.values, rootRef.wide, nFields)
	if err != nil {
		return false, err
	}
	vLen := len(fieldValues)
	lastSlot := nFields - 1
	if !rootRef.wide {
		for i, slot := range p.SlotIndices {
			start := 0
			if slot > 0 {
				off := (slot - 1) * 2
				start = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			end := vLen
			if slot < lastSlot {
				off := slot * 2
				end = int(binary.LittleEndian.Uint16(table[off : off+2]))
			}
			if start > end || end > vLen {
				return false, errors.New("collections: malformed slotted template-v1 offset table")
			}
			ok, derr := decodeTD1SScalarLeaf(fieldValues[start:end], &out[i])
			if derr != nil {
				return false, derr
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	}
	for i, slot := range p.SlotIndices {
		start, end, serr := td1sSlotRange(table, fieldValues, true, nFields, slot)
		if serr != nil {
			return false, serr
		}
		ok, derr := decodeTD1SScalarLeaf(fieldValues[start:end], &out[i])
		if derr != nil {
			return false, derr
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func decodeTD1SScalarLeaf(raw []byte, dst *ProjectedScalar) (bool, error) {
	if len(raw) == 0 {
		return false, errors.New("collections: malformed template-v1 value")
	}
	switch raw[0] {
	case templateV1KindNull:
		dst.Kind = ProjectedScalarNull
		return true, nil
	case templateV1KindFalse:
		dst.Kind = ProjectedScalarBool
		dst.Bool = false
		return true, nil
	case templateV1KindTrue:
		dst.Kind = ProjectedScalarBool
		dst.Bool = true
		return true, nil
	case templateV1KindInt64:
		if len(raw) < 9 {
			return false, errors.New("collections: malformed template-v1 int64")
		}
		dst.Kind = ProjectedScalarInt64
		dst.Int64 = int64(binary.LittleEndian.Uint64(raw[1:9]))
		return true, nil
	case templateV1KindUint64:
		if len(raw) < 9 {
			return false, errors.New("collections: malformed template-v1 uint64")
		}
		u := binary.LittleEndian.Uint64(raw[1:9])
		if u <= math.MaxInt64 {
			dst.Kind = ProjectedScalarInt64
			dst.Int64 = int64(u)
		} else {
			dst.Kind = ProjectedScalarUint64
			dst.Uint64 = u
		}
		return true, nil
	case templateV1KindFloat64:
		if len(raw) < 9 {
			return false, errors.New("collections: malformed template-v1 number")
		}
		dst.Kind = ProjectedScalarFloat64
		dst.Float64 = math.Float64frombits(binary.BigEndian.Uint64(raw[1:9]))
		return true, nil
	case templateV1KindString:
		var n uint64
		pos := 1
		if pos < len(raw) && raw[pos] < 0x80 {
			n = uint64(raw[pos])
			pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, &pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-pos) {
			return false, errors.New("collections: malformed template-v1 string")
		}
		dst.Kind = ProjectedScalarString
		dst.Bytes = raw[pos : pos+int(n)]
		return true, nil
	case templateV1KindBytes:
		var n uint64
		pos := 1
		if pos < len(raw) && raw[pos] < 0x80 {
			n = uint64(raw[pos])
			pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, &pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-pos) {
			return false, errors.New("collections: malformed template-v1 bytes")
		}
		dst.Kind = ProjectedScalarBytes
		dst.Bytes = raw[pos : pos+int(n)]
		return true, nil
	case templateV1KindJSONNumber:
		var n uint64
		pos := 1
		if pos < len(raw) && raw[pos] < 0x80 {
			n = uint64(raw[pos])
			pos++
		} else {
			var err error
			n, err = readTemplateV1Uvarint(raw, &pos)
			if err != nil {
				return false, err
			}
		}
		if n > uint64(len(raw)-pos) {
			return false, errors.New("collections: malformed template-v1 JSON number")
		}
		sc, err := parseProjectedNumberBytes(raw[pos : pos+int(n)])
		if err != nil {
			return false, err
		}
		*dst = sc
		return true, nil
	default:
		return false, nil
	}
}
