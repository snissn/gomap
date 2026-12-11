package collections

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/format"
)

const (
	ingestParquetMaxOpenFiles        = 64
	ingestParquetReadBatchRows       = 256
	ingestParquetDocArenaSize        = 2 << 20 // 2 MiB contiguous JSON slab per worker
	ingestParquetIDArenaSize         = 64 << 10
	ingestParquetStringArenaMinChunk = 64 << 10
	ingestParquetStringArenaMaxChunk = 256 << 10
	ingestParquetRowArenaElems       = 8192
	maxParquetDecimalPrecision       = 76 // DECIMAL256 max precision (bounds formatted decimal width)
)

type ingestTask struct {
	path        string
	parquetFile *ingestParquetFileState
	rowGroupIdx int
}

type ingestParquetOpenRegistry struct {
	mu     sync.Mutex
	active map[*ingestParquetFileState]struct{}
	peak   int
}

func newIngestParquetOpenRegistry() *ingestParquetOpenRegistry {
	return &ingestParquetOpenRegistry{
		active: make(map[*ingestParquetFileState]struct{}),
	}
}

func (r *ingestParquetOpenRegistry) add(fs *ingestParquetFileState) {
	if r == nil || fs == nil {
		return
	}
	r.mu.Lock()
	if r.active == nil {
		r.active = make(map[*ingestParquetFileState]struct{})
	}
	r.active[fs] = struct{}{}
	if len(r.active) > r.peak {
		r.peak = len(r.active)
	}
	r.mu.Unlock()
}

func (r *ingestParquetOpenRegistry) remove(fs *ingestParquetFileState) {
	if r == nil || fs == nil {
		return
	}
	r.mu.Lock()
	delete(r.active, fs)
	r.mu.Unlock()
}

func (r *ingestParquetOpenRegistry) stats() (active, peak int) {
	if r == nil {
		return 0, 0
	}
	r.mu.Lock()
	active = len(r.active)
	peak = r.peak
	r.mu.Unlock()
	return active, peak
}

func (r *ingestParquetOpenRegistry) closeAll() {
	if r == nil {
		return
	}
	r.mu.Lock()
	all := make([]*ingestParquetFileState, 0, len(r.active))
	for fs := range r.active {
		all = append(all, fs)
	}
	clear(r.active)
	r.mu.Unlock()
	for _, fs := range all {
		fs.closeFile()
	}
}

// ingestParquetTestRegistryHook is an optional test-only observer invoked at the
// end of IngestFiles with the active count before final cleanup, the active
// count after final cleanup, and the peak active count of the Parquet open-file
// registry.
var ingestParquetTestRegistryHook func(activeBeforeClose, activeAfterClose, peak int)

type ingestParquetFileState struct {
	path               string
	osFile             *os.File
	fileSize           int64
	pqFile             *parquet.File
	rowGroups          []parquet.RowGroup
	plan               *ingestParquetPlan
	remainingRowGroups atomic.Int32
	partialRead        atomic.Bool
	skipFile           bool
	skippedRows        int64
	openSem            chan struct{}
	registry           *ingestParquetOpenRegistry
	closeOnce          sync.Once
}

func (fs *ingestParquetFileState) closeFile() {
	if fs == nil {
		return
	}
	fs.closeOnce.Do(func() {
		if fs.registry != nil {
			fs.registry.remove(fs)
			fs.registry = nil
		}
		if fs.osFile != nil {
			_ = fs.osFile.Close()
			fs.osFile = nil
		}
		fs.pqFile = nil
		fs.rowGroups = nil
		fs.plan = nil
		if fs.openSem != nil {
			<-fs.openSem
		}
	})
}

type parquetNodeKind uint8

const (
	pqNodeLeaf parquetNodeKind = iota
	pqNodeGroup
	pqNodeList
	pqNodeMap
)

type parquetLeafLogical uint8

const (
	pqLogNone parquetLeafLogical = iota
	pqLogString
	pqLogJSON
	pqLogUUID
	pqLogDate
	pqLogTimestamp
	pqLogTime
	pqLogDecimal
	pqLogSignedInt
	pqLogUnsignedInt
	pqLogFloat16
	pqLogNull
)

type parquetTSUnit uint8

const (
	pqTSMillis parquetTSUnit = iota
	pqTSMicros
	pqTSNanos
)

type parquetNode struct {
	name      string
	quotedKey []byte
	kind      parquetNodeKind

	// Dremel definition/repetition thresholds.
	defLevel int // minimum defLevel for this node to be non-null
	repLevel int

	// Contiguous descendant leaf slot range [firstSlot, lastSlot] (inclusive).
	// firstSlot < 0 if node has zero leaf descendants.
	firstSlot int
	lastSlot  int

	// Leaf fields (valid when kind == pqNodeLeaf).
	fullPath         string
	leafIdx          int
	slotIdx          int
	physKind         parquet.Kind
	logical          parquetLeafLogical
	tsUnit           parquetTSUnit
	decScale         int32
	decPrecision     int32
	intBitWidth      int8
	colStoreType     ColumnStoreValueType
	colStoreNullable bool
	requiresNonNull  bool
	declaredColIdx   int
	declaredDict     bool
	parentDefLevel   int

	// Group fields (valid when kind == pqNodeGroup).
	children []*parquetNode

	// List fields (valid when kind == pqNodeList).
	elemRepLevel    int // repetition level delimiting consecutive elements
	elemRepDefLevel int // minimum defLevel for list to be non-empty
	elem            *parquetNode

	// Map fields (valid when kind == pqNodeMap).
	entryRepLevel    int // repetition level delimiting consecutive map entries
	entryRepDefLevel int // minimum defLevel for map to be non-empty
	mapKey           *parquetNode
	mapVal           *parquetNode
}

type ingestParquetPlan struct {
	topNodes                []*parquetNode
	leafNodes               []*parquetNode
	projectedLeafIndices    []int
	leafIndexToSlot         []int
	totalFileLeaves         int
	isProjectedSubset       bool
	isFlatNonRepeated       bool
	hasRepeatedOrCollection bool
	idTopIdx                int   // index into topNodes for "_id", or -1
	rowSchemaSlots          []int // parallel to topNodes when schema != nil (-1 for synthetic "_id")
	numSchemaCols           int
	declaredCfg             ColumnStoreConfig
	declaredSchemaHash      uint64
	canDirectDecodeDeclared bool
	allProjectedDeclared    bool
	declaredColBound        []bool
	hasUnboundDeclared      bool
	unboundRequiredCol      string
}

type projectedParquetRowGroup struct {
	base    parquet.RowGroup
	columns []parquet.ColumnChunk
}

func (g *projectedParquetRowGroup) NumRows() int64                      { return g.base.NumRows() }
func (g *projectedParquetRowGroup) ColumnChunks() []parquet.ColumnChunk { return g.columns }
func (g *projectedParquetRowGroup) Schema() *parquet.Schema             { return g.base.Schema() }
func (g *projectedParquetRowGroup) SortingColumns() []parquet.SortingColumn {
	return g.base.SortingColumns()
}
func (g *projectedParquetRowGroup) Rows() parquet.Rows {
	return parquet.NewRowGroupRowReader(g)
}

type ingestParquetDeclaredCol struct {
	colIdx     int
	name       string
	path       string
	valueType  ColumnStoreValueType
	nullable   bool
	dictionary bool
}

type ingestParquetDeclaredSchema struct {
	cfg             ColumnStoreConfig
	byPath          map[string]ingestParquetDeclaredCol
	nameToPath      map[string]string
	hasDupPaths     bool
	allScalarDirect bool
}

func parquetDeclaredScalarSupported(vt ColumnStoreValueType) bool {
	switch vt {
	case ColumnStoreValueBool,
		ColumnStoreValueInt8, ColumnStoreValueInt16, ColumnStoreValueInt32, ColumnStoreValueInt64,
		ColumnStoreValueUint8, ColumnStoreValueUint16, ColumnStoreValueUint32, ColumnStoreValueUint64,
		ColumnStoreValueFloat32, ColumnStoreValueDouble,
		ColumnStoreValueString, ColumnStoreValueBytes:
		return true
	default:
		return false
	}
}

func buildIngestParquetDeclaredSchema(meta CollectionMeta) *ingestParquetDeclaredSchema {
	if meta.Options.RowSchema != nil || meta.Options.ColumnStore == nil || len(meta.Options.ColumnStore.Columns) == 0 {
		return nil
	}
	cfg := meta.Options.ColumnStore.copy()
	cols := cfg.Columns
	ds := &ingestParquetDeclaredSchema{
		cfg:             cfg,
		byPath:          make(map[string]ingestParquetDeclaredCol, len(cols)),
		nameToPath:      make(map[string]string, len(cols)),
		allScalarDirect: true,
	}
	for colIdx, c := range cols {
		if !parquetDeclaredScalarSupported(c.ValueType) {
			ds.allScalarDirect = false
		}
		srcPath := c.Path
		if srcPath == "" {
			srcPath = c.Name
		}
		if srcPath == "" {
			ds.allScalarDirect = false
			continue
		}
		if _, dup := ds.byPath[srcPath]; dup {
			ds.hasDupPaths = true
		}
		ds.byPath[srcPath] = ingestParquetDeclaredCol{
			colIdx:     colIdx,
			name:       c.Name,
			path:       srcPath,
			valueType:  c.ValueType,
			nullable:   c.Nullable,
			dictionary: c.Dictionary,
		}
		if c.Name != "" {
			ds.nameToPath[c.Name] = srcPath
		}
	}
	return ds
}

type parquetProjectionNode struct {
	all      bool
	children map[string]*parquetProjectionNode
}

func addParquetProjectionPath(root *parquetProjectionNode, parts []string) {
	cur := root
	for i, seg := range parts {
		if cur.all {
			return
		}
		if cur.children == nil {
			cur.children = make(map[string]*parquetProjectionNode)
		}
		next, ok := cur.children[seg]
		if !ok {
			next = &parquetProjectionNode{}
			cur.children[seg] = next
		}
		if i == len(parts)-1 {
			next.all = true
			next.children = nil
			return
		}
		cur = next
	}
}

func validateParquetRowSchemaColumns(schema *RowSchema, cols []string) error {
	if schema == nil || len(cols) == 0 {
		return nil
	}
	colByName := make(map[string]int, len(schema.Columns))
	for i, sc := range schema.Columns {
		colByName[sc.Name] = i
	}
	seenRaw := make(map[string]struct{}, len(cols))
	provided := make([]bool, len(schema.Columns))
	for _, colName := range cols {
		if _, dup := seenRaw[colName]; dup {
			return fmt.Errorf("collections: duplicate column %q in parquet column list", colName)
		}
		seenRaw[colName] = struct{}{}
		if si, ok := colByName[colName]; ok {
			provided[si] = true
			continue
		}
		if colName == "_id" {
			continue
		}
		if dot := strings.IndexByte(colName, '.'); dot > 0 {
			top := colName[:dot]
			if si, ok := colByName[top]; ok {
				provided[si] = true
				continue
			}
		}
		return fmt.Errorf("collections: unknown column %q in row schema", colName)
	}
	for si, sc := range schema.Columns {
		if !provided[si] && !sc.Nullable {
			return fmt.Errorf("collections: missing required NOT NULL column %q in parquet column list", sc.Name)
		}
	}
	return nil
}

func lookupParquetColumnPath(root *parquet.Column, parts []string) *parquet.Column {
	cur := root
	for _, seg := range parts {
		if cur == nil || cur.Leaf() {
			return nil
		}
		var found *parquet.Column
		for _, ch := range cur.Columns() {
			if ch.Name() == seg {
				found = ch
				break
			}
		}
		if found == nil {
			return nil
		}
		cur = found
	}
	return cur
}

func openIngestParquetFile(
	path string,
	meta CollectionMeta,
	schema *RowSchema,
	rowMapping *ingestRowSchemaMapping,
	opts IngestFilesOptions,
	openSem chan struct{},
) (*ingestParquetFileState, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("collections: open parquet %q: %w", path, err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("collections: stat parquet %q: %w", path, err)
	}
	size := fi.Size()
	// Use ReadModeSync so parquet-go does not spawn per-column background
	// prefetch goroutines on top of our row-group worker pool, and skip unused
	// page indexes and bloom filters since full row-group scans do not consult them.
	pf, err := parquet.OpenFile(
		f,
		size,
		parquet.FileReadMode(parquet.ReadModeSync),
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
	)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("collections: open parquet %q: %w", path, err)
	}

	declared := buildIngestParquetDeclaredSchema(meta)
	plan, skipAll, err := buildIngestParquetPlan(path, pf, schema, rowMapping, declared, opts)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if skipAll {
		fs := &ingestParquetFileState{
			path:        path,
			osFile:      f,
			fileSize:    size,
			skipFile:    true,
			skippedRows: pf.NumRows(),
			openSem:     openSem,
		}
		return fs, nil
	}

	rgs := pf.RowGroups()
	fs := &ingestParquetFileState{
		path:      path,
		osFile:    f,
		fileSize:  size,
		pqFile:    pf,
		rowGroups: rgs,
		plan:      plan,
		openSem:   openSem,
	}
	fs.remainingRowGroups.Store(int32(len(rgs)))
	return fs, nil
}

func buildIngestParquetPlan(
	path string,
	pf *parquet.File,
	schema *RowSchema,
	rowMapping *ingestRowSchemaMapping,
	declared *ingestParquetDeclaredSchema,
	opts IngestFilesOptions,
) (*ingestParquetPlan, bool, error) {
	root := pf.Root()
	if root == nil {
		return nil, false, fmt.Errorf("collections: parquet %q has nil root schema", path)
	}
	topCols := root.Columns()
	totalLeaves := countParquetLeaves(root)

	topByName := make(map[string]*parquet.Column, len(topCols))
	for _, tc := range topCols {
		topByName[tc.Name()] = tc
	}

	var (
		selected []*parquet.Column
		projRoot *parquetProjectionNode
	)
	if len(opts.ParquetColumns) > 0 {
		projRoot = &parquetProjectionNode{}
		seenReq := make(map[string]struct{}, len(opts.ParquetColumns))
		seenTop := make(map[string]struct{}, len(opts.ParquetColumns))
		selected = make([]*parquet.Column, 0, len(opts.ParquetColumns))
		for _, rawColName := range opts.ParquetColumns {
			if _, dup := seenReq[rawColName]; dup {
				return nil, false, fmt.Errorf("collections: duplicate column %q in parquet column list", rawColName)
			}
			seenReq[rawColName] = struct{}{}

			// Resolve declared column name -> source path at most once (never
			// re-mapping an already-resolved path).
			resolvedPath := rawColName
			if declared != nil {
				if mapped, hasMap := declared.nameToPath[rawColName]; hasMap {
					resolvedPath = mapped
				}
			}
			// Prefer exact top-level column names (including names containing dots)
			// before interpreting '.' as a nested group path separator.
			var (
				parts     []string
				targetCol *parquet.Column
			)
			if tc, ok := topByName[resolvedPath]; ok {
				targetCol = tc
				parts = []string{resolvedPath}
			} else {
				parts = strings.Split(resolvedPath, ".")
				targetCol = lookupParquetColumnPath(root, parts)
			}
			if targetCol == nil {
				if opts.OnError == IngestFilesOnErrorIgnore {
					if schema != nil && rowMapping != nil {
						destName := rawColName
						if _, inSchema := rowMapping.colByName[destName]; !inSchema {
							if dot := strings.IndexByte(destName, '.'); dot > 0 {
								destName = destName[:dot]
							}
						}
						if si, inSchema := rowMapping.colByName[destName]; inSchema && !schema.Columns[si].Nullable {
							return nil, true, nil
						}
					}
					if declared != nil {
						if dc, inDecl := declared.byPath[resolvedPath]; inDecl && !dc.nullable {
							return nil, true, nil
						}
					}
					continue
				}
				return nil, false, fmt.Errorf("collections: %s: parquet column %q not found in file schema", path, rawColName)
			}
			addParquetProjectionPath(projRoot, parts)
			topName := parts[0]
			if _, added := seenTop[topName]; !added {
				seenTop[topName] = struct{}{}
				selected = append(selected, topByName[topName])
			}
		}
		if len(selected) == 0 && pf.NumRows() > 0 {
			if opts.OnError == IngestFilesOnErrorIgnore {
				return nil, true, nil
			}
			return nil, false, fmt.Errorf("collections: %s: none of the requested parquet columns exist in file schema", path)
		}
	} else {
		selected = make([]*parquet.Column, 0, len(topCols))
		for _, tc := range topCols {
			if schema != nil && rowMapping != nil {
				name := tc.Name()
				if _, ok := rowMapping.colByName[name]; !ok && name != "_id" {
					if opts.OnError == IngestFilesOnErrorIgnore {
						continue
					}
					return nil, false, fmt.Errorf("collections: %s: unknown column %q in row schema", path, name)
				}
			}
			selected = append(selected, tc)
		}
		if declared != nil {
			for _, dc := range declared.byPath {
				if dc.nullable {
					continue
				}
				if _, ok := topByName[dc.path]; ok {
					continue
				}
				if lookupParquetColumnPath(root, strings.Split(dc.path, ".")) != nil {
					continue
				}
				if opts.OnError == IngestFilesOnErrorIgnore {
					return nil, true, nil
				}
				return nil, false, fmt.Errorf("collections: %s: missing required NOT NULL column %q", path, dc.path)
			}
		}
	}

	// Verify required NOT NULL RowSchema columns are present in the selected Parquet columns.
	if schema != nil && rowMapping != nil {
		present := make([]bool, len(schema.Columns))
		for _, tc := range selected {
			if si, ok := rowMapping.colByName[tc.Name()]; ok {
				present[si] = true
			}
		}
		for si, sc := range schema.Columns {
			if !present[si] && !sc.Nullable {
				if opts.OnError == IngestFilesOnErrorIgnore {
					return nil, true, nil
				}
				return nil, false, fmt.Errorf("collections: %s: missing required NOT NULL column %q", path, sc.Name)
			}
		}
	}

	// Sort selected columns in file leaf order so leaf indices are strictly ascending,
	// matching parquet.RowGroup.ColumnChunks() order for zero-overhead projection.
	sort.Slice(selected, func(i, j int) bool {
		return firstParquetLeafIndex(selected[i]) < firstParquetLeafIndex(selected[j])
	})

	plan := &ingestParquetPlan{
		topNodes:        make([]*parquetNode, 0, len(selected)),
		leafIndexToSlot: make([]int, totalLeaves),
		totalFileLeaves: totalLeaves,
		idTopIdx:        -1,
	}
	for i := range plan.leafIndexToSlot {
		plan.leafIndexToSlot[i] = -1
	}
	if schema != nil {
		plan.numSchemaCols = len(schema.Columns)
		plan.rowSchemaSlots = make([]int, 0, len(selected))
	} else if declared != nil && len(declared.cfg.Columns) > 0 {
		plan.declaredCfg = declared.cfg
		plan.declaredSchemaHash = declared.cfg.SchemaHash
		plan.canDirectDecodeDeclared = declared.allScalarDirect && !declared.hasDupPaths
		plan.declaredColBound = make([]bool, len(declared.cfg.Columns))
	}

	for _, tc := range selected {
		var childProj *parquetProjectionNode
		if projRoot != nil {
			childProj = projRoot.children[tc.Name()]
		}
		node, compErr := compileParquetNode(tc, true, "", 0, declared, childProj, plan)
		if compErr != nil {
			if opts.OnError == IngestFilesOnErrorIgnore {
				return nil, true, nil
			}
			return nil, false, fmt.Errorf("collections: %s: %w", path, compErr)
		}
		idx := len(plan.topNodes)
		plan.topNodes = append(plan.topNodes, node)
		if tc.Name() == "_id" {
			plan.idTopIdx = idx
		}
		if schema != nil && rowMapping != nil {
			if si, ok := rowMapping.colByName[tc.Name()]; ok {
				plan.rowSchemaSlots = append(plan.rowSchemaSlots, si)
			} else {
				plan.rowSchemaSlots = append(plan.rowSchemaSlots, -1)
			}
		}
	}

	plan.isProjectedSubset = len(plan.projectedLeafIndices) < totalLeaves
	plan.isFlatNonRepeated = len(plan.leafNodes) > 0 && !plan.hasRepeatedOrCollection
	if plan.isFlatNonRepeated {
		for _, ln := range plan.leafNodes {
			if ln.repLevel != 0 {
				plan.isFlatNonRepeated = false
				break
			}
		}
	}
	if plan.canDirectDecodeDeclared {
		for colIdx, col := range plan.declaredCfg.Columns {
			if !plan.declaredColBound[colIdx] {
				plan.hasUnboundDeclared = true
				if !col.Nullable && plan.unboundRequiredCol == "" {
					plan.unboundRequiredCol = col.Path
					if plan.unboundRequiredCol == "" {
						plan.unboundRequiredCol = col.Name
					}
				}
			}
		}
		allDecl := len(plan.topNodes) > 0 && plan.unboundRequiredCol == ""
		for _, n := range plan.topNodes {
			if n.kind != pqNodeLeaf || n.declaredColIdx < 0 || strings.Contains(n.name, ".") {
				allDecl = false
				break
			}
		}
		plan.allProjectedDeclared = allDecl
	}
	return plan, false, nil
}

func countParquetLeaves(col *parquet.Column) int {
	if col.Leaf() {
		return 1
	}
	n := 0
	for _, ch := range col.Columns() {
		n += countParquetLeaves(ch)
	}
	return n
}

func firstParquetLeafIndex(col *parquet.Column) int {
	if col.Leaf() {
		return col.Index()
	}
	for _, ch := range col.Columns() {
		if idx := firstParquetLeafIndex(ch); idx >= 0 {
			return idx
		}
	}
	return math.MaxInt
}

func makeQuotedJSONKey(name string) []byte {
	b := appendIngestJSONString(make([]byte, 0, len(name)+3), name)
	return append(b, ':')
}

func compileParquetNode(
	col *parquet.Column,
	allowRepeatedWrap bool,
	pathPrefix string,
	parentDefLevel int,
	declared *ingestParquetDeclaredSchema,
	proj *parquetProjectionNode,
	plan *ingestParquetPlan,
) (*parquetNode, error) {
	// Handle bare repeated field (not wrapped in a LIST logical type).
	if allowRepeatedWrap && col.Repeated() {
		plan.hasRepeatedOrCollection = true
		fullPath := col.Name()
		if pathPrefix != "" {
			fullPath = pathPrefix + "." + col.Name()
		}
		if declared != nil {
			if _, ok := declared.byPath[fullPath]; ok {
				plan.canDirectDecodeDeclared = false
			}
		}
		elem, err := compileParquetNode(col, false, pathPrefix, col.MaxDefinitionLevel(), nil, proj, plan)
		if err != nil {
			return nil, err
		}
		if proj != nil && !proj.all && elem.firstSlot < 0 {
			return nil, fmt.Errorf("parquet projection on repeated field %q matched no leaf columns", col.Name())
		}
		n := &parquetNode{
			name:            col.Name(),
			quotedKey:       makeQuotedJSONKey(col.Name()),
			kind:            pqNodeList,
			defLevel:        col.MaxDefinitionLevel() - 1,
			repLevel:        col.MaxRepetitionLevel() - 1,
			firstSlot:       elem.firstSlot,
			lastSlot:        elem.lastSlot,
			declaredColIdx:  -1,
			parentDefLevel:  parentDefLevel,
			elemRepLevel:    col.MaxRepetitionLevel(),
			elemRepDefLevel: col.MaxDefinitionLevel(),
			elem:            elem,
		}
		return n, nil
	}

	fullPath := col.Name()
	if pathPrefix != "" {
		fullPath = pathPrefix + "." + col.Name()
	}

	if col.Leaf() {
		slot := len(plan.projectedLeafIndices)
		leafIdx := col.Index()
		plan.projectedLeafIndices = append(plan.projectedLeafIndices, leafIdx)
		if leafIdx >= 0 && leafIdx < len(plan.leafIndexToSlot) {
			plan.leafIndexToSlot[leafIdx] = slot
		}
		var (
			declaredType   ColumnStoreValueType
			nullable       bool
			reqNonNull     bool
			declaredColIdx = -1
			declaredDict   bool
		)
		if declared != nil {
			if dc, ok := declared.byPath[fullPath]; ok {
				declaredType = dc.valueType
				nullable = dc.nullable
				reqNonNull = !dc.nullable
				if plan.canDirectDecodeDeclared {
					if strings.Contains(col.Name(), ".") || col.MaxRepetitionLevel() != 0 {
						plan.canDirectDecodeDeclared = false
					} else {
						declaredColIdx = dc.colIdx
						declaredDict = dc.dictionary
						plan.declaredColBound[dc.colIdx] = true
					}
				}
			}
		}
		n := &parquetNode{
			name:             col.Name(),
			quotedKey:        makeQuotedJSONKey(col.Name()),
			kind:             pqNodeLeaf,
			defLevel:         col.MaxDefinitionLevel(),
			repLevel:         col.MaxRepetitionLevel(),
			firstSlot:        slot,
			lastSlot:         slot,
			fullPath:         fullPath,
			leafIdx:          leafIdx,
			slotIdx:          slot,
			physKind:         col.Type().Kind(),
			colStoreType:     declaredType,
			colStoreNullable: nullable,
			requiresNonNull:  reqNonNull,
			declaredColIdx:   declaredColIdx,
			declaredDict:     declaredDict,
			parentDefLevel:   parentDefLevel,
		}
		if err := classifyParquetLeafType(col.Type(), n); err != nil {
			return nil, err
		}
		plan.leafNodes = append(plan.leafNodes, n)
		return n, nil
	}

	if declared != nil {
		if _, ok := declared.byPath[fullPath]; ok {
			plan.canDirectDecodeDeclared = false
		}
	}

	// Non-leaf node: check MAP, LIST, or general GROUP.
	var lt format.LogicalTypeValue
	if t := col.Type(); t != nil {
		if l := t.LogicalType(); l != nil {
			lt = l.Value
		}
	}

	switch lt.(type) {
	case *format.MapType:
		if children := col.Columns(); len(children) == 1 && children[0].Repeated() {
			plan.hasRepeatedOrCollection = true
			kv := children[0]
			kvChildren := kv.Columns()
			if len(kvChildren) >= 1 {
				var valProj *parquetProjectionNode
				if proj != nil && !proj.all {
					kvProj, ok := proj.children[kv.Name()]
					if !ok {
						return nil, fmt.Errorf("parquet projection on map %q did not match map entries", fullPath)
					}
					if !kvProj.all {
						if len(kvChildren) < 2 {
							if _, okKey := kvProj.children[kvChildren[0].Name()]; !okKey {
								return nil, fmt.Errorf("parquet projection on map %q did not match key", fullPath)
							}
						} else {
							vp, okVal := kvProj.children[kvChildren[1].Name()]
							if okVal {
								valProj = vp
							} else if _, okKey := kvProj.children[kvChildren[0].Name()]; okKey {
								return nil, fmt.Errorf("parquet key-only projection on map %q is not supported", fullPath)
							} else {
								return nil, fmt.Errorf("parquet projection on map %q did not match value", fullPath)
							}
						}
					}
				}
				keyNode, err := compileParquetNode(kvChildren[0], true, "", kv.MaxDefinitionLevel(), nil, nil, plan)
				if err != nil {
					return nil, err
				}
				var valNode *parquetNode
				if len(kvChildren) >= 2 {
					valNode, err = compileParquetNode(kvChildren[1], true, "", kv.MaxDefinitionLevel(), nil, valProj, plan)
					if err != nil {
						return nil, err
					}
					if valProj != nil && !valProj.all && valNode.firstSlot < 0 {
						return nil, fmt.Errorf("parquet projection on map %q matched no value leaf columns", fullPath)
					}
				}
				firstSlot, lastSlot := keyNode.firstSlot, keyNode.lastSlot
				if valNode != nil && valNode.firstSlot >= 0 {
					if firstSlot < 0 || valNode.firstSlot < firstSlot {
						firstSlot = valNode.firstSlot
					}
					if valNode.lastSlot > lastSlot {
						lastSlot = valNode.lastSlot
					}
				}
				return &parquetNode{
					name:             col.Name(),
					quotedKey:        makeQuotedJSONKey(col.Name()),
					kind:             pqNodeMap,
					defLevel:         col.MaxDefinitionLevel(),
					repLevel:         col.MaxRepetitionLevel(),
					firstSlot:        firstSlot,
					lastSlot:         lastSlot,
					fullPath:         fullPath,
					declaredColIdx:   -1,
					parentDefLevel:   parentDefLevel,
					entryRepLevel:    kv.MaxRepetitionLevel(),
					entryRepDefLevel: kv.MaxDefinitionLevel(),
					mapKey:           keyNode,
					mapVal:           valNode,
				}, nil
			}
		}

	case *format.ListType:
		if children := col.Columns(); len(children) == 1 && children[0].Repeated() {
			plan.hasRepeatedOrCollection = true
			rep := children[0]
			var elemCol *parquet.Column
			if rep.Leaf() {
				elemCol = rep
			} else if repChildren := rep.Columns(); len(repChildren) == 1 && rep.Name() != "array" && rep.Name() != col.Name()+"_tuple" {
				// Standard 3-level Parquet LIST: outer -> repeated group (list) -> element.
				elemCol = repChildren[0]
			} else {
				// 2-level Parquet LIST where the repeated group itself is the element struct.
				elemCol = rep
			}
			var elemProj *parquetProjectionNode
			if proj != nil && !proj.all {
				repProj, ok := proj.children[rep.Name()]
				if !ok {
					return nil, fmt.Errorf("parquet projection on list %q did not match repeated group %q", fullPath, rep.Name())
				}
				if !repProj.all {
					if elemCol == rep {
						elemProj = repProj
					} else {
						var okElem bool
						elemProj, okElem = repProj.children[elemCol.Name()]
						if !okElem {
							return nil, fmt.Errorf("parquet projection on list %q did not match element %q", fullPath, elemCol.Name())
						}
					}
				}
			}
			elemNode, err := compileParquetNode(elemCol, elemCol != rep, "", rep.MaxDefinitionLevel(), nil, elemProj, plan)
			if err != nil {
				return nil, err
			}
			if elemProj != nil && !elemProj.all && elemNode.firstSlot < 0 {
				return nil, fmt.Errorf("parquet projection on list %q matched no leaf columns", fullPath)
			}
			return &parquetNode{
				name:            col.Name(),
				quotedKey:       makeQuotedJSONKey(col.Name()),
				kind:            pqNodeList,
				defLevel:        col.MaxDefinitionLevel(),
				repLevel:        col.MaxRepetitionLevel(),
				firstSlot:       elemNode.firstSlot,
				lastSlot:        elemNode.lastSlot,
				fullPath:        fullPath,
				declaredColIdx:  -1,
				parentDefLevel:  parentDefLevel,
				elemRepLevel:    rep.MaxRepetitionLevel(),
				elemRepDefLevel: rep.MaxDefinitionLevel(),
				elem:            elemNode,
			}, nil
		}
	}

	// Regular GROUP (struct / object): propagate dotted pathPrefix, declared
	// typed-column metadata, and optional nested projection subtree.
	children := col.Columns()
	compiledChildren := make([]*parquetNode, 0, len(children))
	firstSlot, lastSlot := -1, -1
	reqNonNull := false
	groupDefLevel := col.MaxDefinitionLevel()
	for _, ch := range children {
		var childProj *parquetProjectionNode
		if proj != nil && !proj.all {
			var ok bool
			childProj, ok = proj.children[ch.Name()]
			if !ok {
				continue
			}
		}
		cn, err := compileParquetNode(ch, true, fullPath, groupDefLevel, declared, childProj, plan)
		if err != nil {
			return nil, err
		}
		compiledChildren = append(compiledChildren, cn)
		if cn.requiresNonNull {
			reqNonNull = true
		}
		if cn.firstSlot >= 0 {
			if firstSlot < 0 || cn.firstSlot < firstSlot {
				firstSlot = cn.firstSlot
			}
			if cn.lastSlot > lastSlot {
				lastSlot = cn.lastSlot
			}
		}
	}
	return &parquetNode{
		name:            col.Name(),
		quotedKey:       makeQuotedJSONKey(col.Name()),
		kind:            pqNodeGroup,
		defLevel:        groupDefLevel,
		repLevel:        col.MaxRepetitionLevel(),
		firstSlot:       firstSlot,
		lastSlot:        lastSlot,
		fullPath:        fullPath,
		declaredColIdx:  -1,
		parentDefLevel:  parentDefLevel,
		requiresNonNull: reqNonNull,
		children:        compiledChildren,
	}, nil
}

func classifyParquetLeafType(typ parquet.Type, n *parquetNode) error {
	if typ == nil {
		return nil
	}
	lt := typ.LogicalType()
	if lt == nil || lt.Value == nil {
		return nil
	}
	switch v := lt.Value.(type) {
	case *format.StringType, *format.EnumType:
		n.logical = pqLogString
	case *format.JsonType:
		n.logical = pqLogJSON
	case *format.UUIDType:
		n.logical = pqLogUUID
	case *format.DateType:
		n.logical = pqLogDate
	case *format.TimestampType:
		n.logical = pqLogTimestamp
		switch v.Unit.Value.(type) {
		case *format.MilliSeconds:
			n.tsUnit = pqTSMillis
		case *format.MicroSeconds:
			n.tsUnit = pqTSMicros
		case *format.NanoSeconds:
			n.tsUnit = pqTSNanos
		default:
			n.tsUnit = pqTSMicros
		}
	case *format.TimeType:
		n.logical = pqLogTime
		switch v.Unit.Value.(type) {
		case *format.MilliSeconds:
			n.tsUnit = pqTSMillis
		case *format.MicroSeconds:
			n.tsUnit = pqTSMicros
		case *format.NanoSeconds:
			n.tsUnit = pqTSNanos
		default:
			n.tsUnit = pqTSMicros
		}
	case *format.DecimalType:
		if v.Precision < 1 || v.Precision > maxParquetDecimalPrecision || v.Scale < 0 || v.Scale > v.Precision {
			return fmt.Errorf("column %q has invalid DECIMAL(precision=%d, scale=%d) annotation", n.fullPath, v.Precision, v.Scale)
		}
		n.logical = pqLogDecimal
		n.decScale = v.Scale
		n.decPrecision = v.Precision
	case *format.IntType:
		n.intBitWidth = v.BitWidth
		if v.IsSigned {
			n.logical = pqLogSignedInt
		} else {
			n.logical = pqLogUnsignedInt
		}
	case *format.Float16Type:
		n.logical = pqLogFloat16
	case *format.NullType:
		n.logical = pqLogNull
	}
	return nil
}

func (w *ingestWorkerState) nextGeneratedIDFromArena(arena *[]byte) []byte {
	w.seq++
	var raw [20]byte
	copy(raw[0:8], w.runPrefix[:])
	binary.BigEndian.PutUint32(raw[8:12], w.workerID)
	binary.BigEndian.PutUint64(raw[12:20], w.seq)
	a := *arena
	if cap(a)-len(a) < 40 {
		a = make([]byte, 0, ingestParquetIDArenaSize)
	}
	start := len(a)
	a = a[:start+40]
	hex.Encode(a[start:start+40], raw[:])
	*arena = a
	return a[start : start+40 : start+40]
}

func copyBytesIntoArena(arena *[]byte, chunkSize int, src []byte) []byte {
	n := len(src)
	a := *arena
	if cap(a)-len(a) < n {
		sz := chunkSize
		if n > sz {
			sz = n
		}
		a = make([]byte, 0, sz)
	}
	start := len(a)
	a = append(a, src...)
	*arena = a
	return a[start : start+n : start+n]
}

func copyStringIntoArena(arena *[]byte, chunkSize int, src string) []byte {
	n := len(src)
	a := *arena
	if cap(a)-len(a) < n {
		sz := chunkSize
		if n > sz {
			sz = n
		}
		a = make([]byte, 0, sz)
	}
	start := len(a)
	a = append(a, src...)
	*arena = a
	return a[start : start+n : start+n]
}

func encodeRowPrimaryKeyIDIntoArena(arena *[]byte, col RowColumnDef, v RowValue) ([]byte, error) {
	need := 16
	switch col.Type {
	case RowColString:
		need = len(v.String)
	case RowColBytes:
		need = len(v.Bytes)
	case RowColBool:
		need = 5
	}
	a := *arena
	if cap(a)-len(a) < need {
		sz := ingestParquetIDArenaSize
		if need > sz {
			sz = need
		}
		a = make([]byte, 0, sz)
	}
	start := len(a)
	next, err := appendEncodedRowPrimaryKeyID(a, col, v)
	if err != nil {
		return nil, err
	}
	*arena = next
	return next[start:len(next):len(next)], nil
}

type parquetStringArenaMark struct {
	chunkIdx   int
	offset     int
	batchBytes int
}

// parquetStringArena packs per-batch RowColString values into chunked,
// never-reallocating byte buffers so unsafe.String headers remain valid until
// batch commit and detach cleanly on rotateAfterFlush().
type parquetStringArena struct {
	chunks       [][]byte
	batchBytes   int
	nextChunkCap int
}

func newParquetStringArena() parquetStringArena {
	return parquetStringArena{
		nextChunkCap: ingestParquetStringArenaMinChunk,
	}
}

func (a *parquetStringArena) mark() parquetStringArenaMark {
	if a == nil || len(a.chunks) == 0 {
		return parquetStringArenaMark{chunkIdx: -1}
	}
	last := len(a.chunks) - 1
	return parquetStringArenaMark{
		chunkIdx:   last,
		offset:     len(a.chunks[last]),
		batchBytes: a.batchBytes,
	}
}

func (a *parquetStringArena) rewind(m parquetStringArenaMark) {
	if a == nil {
		return
	}
	if m.chunkIdx < 0 {
		clear(a.chunks)
		a.chunks = a.chunks[:0]
		a.batchBytes = 0
		return
	}
	if m.chunkIdx < len(a.chunks) {
		if m.chunkIdx+1 < len(a.chunks) {
			clear(a.chunks[m.chunkIdx+1:])
			a.chunks = a.chunks[:m.chunkIdx+1]
		}
		if m.offset <= len(a.chunks[m.chunkIdx]) {
			a.chunks[m.chunkIdx] = a.chunks[m.chunkIdx][:m.offset]
		}
	}
	a.batchBytes = m.batchBytes
}

func (a *parquetStringArena) copyBytes(src []byte) string {
	n := len(src)
	if n == 0 {
		return ""
	}
	if a == nil {
		return string(src)
	}
	var cur []byte
	if len(a.chunks) > 0 {
		cur = a.chunks[len(a.chunks)-1]
	}
	if cap(cur)-len(cur) < n {
		sz := a.nextChunkCap
		if sz < ingestParquetStringArenaMinChunk {
			sz = ingestParquetStringArenaMinChunk
		}
		if len(a.chunks) > 0 {
			doubled := cap(cur) * 2
			if doubled > sz {
				sz = doubled
			}
		}
		if sz > ingestParquetStringArenaMaxChunk {
			sz = ingestParquetStringArenaMaxChunk
		}
		if n > sz {
			sz = n
		}
		cur = make([]byte, 0, sz)
		a.chunks = append(a.chunks, cur)
	}
	last := len(a.chunks) - 1
	start := len(cur)
	end := start + n
	cur = cur[:end]
	copy(cur[start:end], src)
	a.chunks[last] = cur
	a.batchBytes += n
	return unsafe.String(unsafe.SliceData(cur[start:end]), n)
}

func (a *parquetStringArena) resetKeepFirstChunk() {
	if a == nil || len(a.chunks) == 0 {
		return
	}
	if len(a.chunks) > 1 {
		clear(a.chunks[1:])
		a.chunks = a.chunks[:1]
	}
	if cap(a.chunks[0]) > ingestParquetStringArenaMaxChunk {
		a.chunks[0] = nil
		a.chunks = a.chunks[:0]
	} else {
		a.chunks[0] = a.chunks[0][:0]
	}
	a.batchBytes = 0
}

func (a *parquetStringArena) rotateAfterFlush() {
	if a == nil {
		return
	}
	if a.batchBytes > 0 {
		next := a.batchBytes
		if next < ingestParquetStringArenaMinChunk {
			next = ingestParquetStringArenaMinChunk
		}
		if next > ingestParquetStringArenaMaxChunk {
			next = ingestParquetStringArenaMaxChunk
		}
		a.nextChunkCap = next
	}
	a.chunks = nil
	a.batchBytes = 0
}

type parquetRowArena struct {
	buf             []RowValue
	batchElems      int
	nextInitialCap  int
	maxElemsPerSlab int
}

func newParquetRowArena(numCols, batchSize int) parquetRowArena {
	maxSlab := ingestParquetRowArenaElems
	if batchSize > 0 && numCols > 0 && batchSize <= maxSlab/numCols {
		maxSlab = batchSize * numCols
	}
	if numCols > maxSlab {
		maxSlab = numCols
	}
	initCap := numCols * 16
	if initCap < 64 {
		initCap = 64
	}
	if initCap > maxSlab {
		initCap = maxSlab
	}
	if initCap < numCols {
		initCap = numCols
	}
	return parquetRowArena{
		nextInitialCap:  initCap,
		maxElemsPerSlab: maxSlab,
	}
}

func (a *parquetRowArena) alloc(numCols int) []RowValue {
	if cap(a.buf)-len(a.buf) < numCols {
		var sz int
		if a.buf == nil {
			sz = a.nextInitialCap
		} else {
			sz = cap(a.buf) * 2
		}
		if sz > a.maxElemsPerSlab {
			sz = a.maxElemsPerSlab
		}
		if sz < numCols {
			sz = numCols
		}
		a.buf = make([]RowValue, 0, sz)
	}
	start := len(a.buf)
	end := start + numCols
	a.buf = a.buf[:end]
	for i := start; i < end; i++ {
		a.buf[i] = RowNull()
	}
	a.batchElems += numCols
	return a.buf[start:end:end]
}

func (a *parquetRowArena) discardLast(numCols int) {
	if numCols <= 0 || len(a.buf) < numCols {
		return
	}
	start := len(a.buf) - numCols
	clear(a.buf[start:])
	a.buf = a.buf[:start]
	a.batchElems -= numCols
}

func (a *parquetRowArena) rotateAfterFlush() {
	if a.batchElems > 0 {
		next := a.batchElems
		if next > a.maxElemsPerSlab {
			next = a.maxElemsPerSlab
		}
		a.nextInitialCap = next
	}
	a.buf = nil
	a.batchElems = 0
}

var errParquetShortColumnPage = errors.New("short parquet column page")

func (w *ingestWorkerState) processParquetRowGroup(ctx context.Context, fs *ingestParquetFileState, rgIdx int) error {
	rg := fs.rowGroups[rgIdx]
	plan := fs.plan
	numLeaves := len(plan.projectedLeafIndices)
	if rg.NumRows() == 0 {
		return nil
	}
	if numLeaves == 0 {
		if w.opts.OnError == IngestFilesOnErrorIgnore {
			fs.partialRead.Store(true)
			w.rowsSkipped.Add(rg.NumRows())
			return nil
		}
		return fmt.Errorf("collections: parquet %q row group %d has no projected leaf columns", fs.path, rgIdx)
	}
	if plan.isFlatNonRepeated {
		return w.processParquetRowGroupFlatColumnar(ctx, fs, rgIdx)
	}
	return w.processParquetRowGroupRows(ctx, fs, rgIdx)
}

func (w *ingestWorkerState) parquetColumnPrebuildFlags(plan *ingestParquetPlan) (trustedJSON, useDirectDeclared, allDeclared, omitJSON bool) {
	if w.schema != nil || !w.canPrebuildColumn || w.preparedIneligible.Load() {
		return false, false, false, false
	}
	trustedJSON = true
	if !plan.canDirectDecodeDeclared {
		return true, false, false, false
	}
	useDirectDeclared = true
	allDeclared = plan.allProjectedDeclared
	if allDeclared &&
		(w.col == nil || w.col.db == nil || !w.col.db.CommandWALEnabled()) &&
		(w.col == nil || w.col.manager == nil || !w.col.manager.changeStreamEnabled()) {
		omitJSON = true
	}
	return trustedJSON, useDirectDeclared, allDeclared, omitJSON
}

func (w *ingestWorkerState) ensureParquetDocBatchMode(
	ctx context.Context,
	plan *ingestParquetPlan,
	trustedJSON, useDirectDeclared, allDeclared, omitJSON bool,
) error {
	if !trustedJSON && !useDirectDeclared && !omitJSON {
		return nil
	}
	return w.ensureDocBatchMode(
		ctx,
		trustedJSON,
		useDirectDeclared,
		allDeclared,
		omitJSON,
		plan.declaredSchemaHash,
		plan.declaredCfg,
	)
}

func (w *ingestWorkerState) processParquetRowGroupRows(ctx context.Context, fs *ingestParquetFileState, rgIdx int) error {
	rg := fs.rowGroups[rgIdx]
	plan := fs.plan
	numLeaves := len(plan.projectedLeafIndices)

	var rows parquet.Rows
	if plan.isProjectedSubset {
		allChunks := rg.ColumnChunks()
		projChunks := make([]parquet.ColumnChunk, numLeaves)
		for i, origIdx := range plan.projectedLeafIndices {
			if origIdx < 0 || origIdx >= len(allChunks) {
				return fmt.Errorf("collections: parquet %q row group %d column index %d out of range (%d)", fs.path, rgIdx, origIdx, len(allChunks))
			}
			projChunks[i] = allChunks[origIdx]
		}
		rows = parquet.NewRowGroupRowReader(&projectedParquetRowGroup{
			base:    rg,
			columns: projChunks,
		})
	} else {
		rows = rg.Rows()
	}
	defer func() { _ = rows.Close() }()

	trustedJSON, useDirectDeclared, allDeclared, omitJSON := w.parquetColumnPrebuildFlags(plan)
	if w.schema == nil && trustedJSON {
		if err := w.ensureParquetDocBatchMode(ctx, plan, trustedJSON, useDirectDeclared, allDeclared, omitJSON); err != nil {
			return err
		}
	}

	rowBuf := make([]parquet.Row, ingestParquetReadBatchRows)
	slots := make([][]parquet.Value, numLeaves)
	pos := make([]int, numLeaves)
	leafToSlot := plan.leafIndexToSlot

	var (
		jsonScratch    = make([]byte, 0, 4096)
		idScratch      = make([]byte, 0, 128)
		convertScratch = make([]byte, 0, 128)
		docArena       []byte
		idArena        []byte
		rowArena       parquetRowArena
		strArena       parquetStringArena
		singleRow      []RowValue
		rowsRead       int64
	)
	if w.schema != nil {
		rowArena = newParquetRowArena(plan.numSchemaCols, w.opts.BatchSize)
		strArena = newParquetStringArena()
	}
	numDeclaredCols := len(plan.declaredCfg.Columns)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n, readErr := rows.ReadRows(rowBuf)
		for rIdx := 0; rIdx < n; rIdx++ {
			rowsRead++
			row := rowBuf[rIdx]
			for i := range slots {
				slots[i] = nil
				pos[i] = 0
			}
			for i := 0; i < len(row); {
				origCol := row[i].Column()
				j := i + 1
				for j < len(row) && row[j].Column() == origCol {
					j++
				}
				if origCol >= 0 && origCol < len(leafToSlot) {
					if slot := leafToSlot[origCol]; slot >= 0 {
						slots[slot] = row[i:j]
					}
				}
				i = j
			}

			// Every projected leaf must supply at least one Dremel value/null marker
			// per row; a missing slot indicates a short/truncated column chunk.
			missingLeaf := -1
			for s := range slots {
				if len(slots[s]) == 0 {
					missingLeaf = s
					break
				}
			}
			if missingLeaf >= 0 {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					fs.partialRead.Store(true)
					w.rowsSkipped.Add(1)
					continue
				}
				return fmt.Errorf("collections: truncated parquet %q row group %d row %d: missing value for projected leaf %d", fs.path, rgIdx, rowsRead, plan.projectedLeafIndices[missingLeaf])
			}

			if w.schema != nil {
				if w.canStreamPrebuiltRowSchema() {
					if len(w.rows) > 0 {
						if err := w.promoteBufferedRowsToDirectTD1D(); err != nil {
							return err
						}
						rowArena.rotateAfterFlush()
						strArena.rotateAfterFlush()
					}
					if singleRow == nil {
						singleRow = make([]RowValue, plan.numSchemaCols)
					}
					for i := range singleRow {
						singleRow[i] = RowNull()
					}
					strMark := strArena.mark()
					id, approxBytes, convErr := w.decodeParquetRowSchema(plan, slots, pos, singleRow, &jsonScratch, &idScratch, &idArena, &strArena)
					if convErr != nil {
						strArena.rewind(strMark)
						if w.opts.OnError == IngestFilesOnErrorIgnore {
							w.rowsSkipped.Add(1)
							continue
						}
						return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, convErr)
					}
					err := w.appendRowDirectTD1D(ctx, id, singleRow, approxBytes)
					strArena.resetKeepFirstChunk()
					if err != nil {
						return err
					}
					if w.pendingRowCount() == 0 {
						idArena = nil
					}
				} else {
					rowVals := rowArena.alloc(plan.numSchemaCols)
					strMark := strArena.mark()
					id, approxBytes, convErr := w.decodeParquetRowSchema(plan, slots, pos, rowVals, &jsonScratch, &idScratch, &idArena, &strArena)
					if convErr != nil {
						rowArena.discardLast(plan.numSchemaCols)
						strArena.rewind(strMark)
						if w.opts.OnError == IngestFilesOnErrorIgnore {
							w.rowsSkipped.Add(1)
							continue
						}
						return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, convErr)
					}
					if err := w.appendRow(ctx, id, rowVals, approxBytes); err != nil {
						return err
					}
					if w.pendingRowCount() == 0 {
						rowArena.rotateAfterFlush()
						strArena.rotateAfterFlush()
						idArena = nil
					}
				}
			} else if useDirectDeclared {
				if len(w.ids) == 0 {
					if err := w.ensureParquetDocBatchMode(ctx, plan, trustedJSON, useDirectDeclared, allDeclared, omitJSON); err != nil {
						return err
					}
				}
				declaredVals := w.allocDeclaredValues(numDeclaredCols)
				id, doc, encErr := w.encodeParquetJSONDocAndDeclared(plan, slots, pos, declaredVals, w.getDeclaredStringInterner(), &jsonScratch, &idScratch, &convertScratch, &docArena, &idArena)
				if encErr != nil {
					w.discardLastDeclaredValues(numDeclaredCols)
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						w.rowsSkipped.Add(1)
						continue
					}
					return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, encErr)
				}
				if err := w.appendParquetDoc(ctx, id, doc, columnDeclaredRow{ID: id, Values: declaredVals}, true, int64(len(id)+len(doc))); err != nil {
					return err
				}
			} else if trustedJSON {
				if len(w.ids) == 0 {
					if err := w.ensureParquetDocBatchMode(ctx, plan, true, false, false, false); err != nil {
						return err
					}
				}
				id, doc, encErr := w.encodeParquetJSONDoc(plan, slots, pos, &jsonScratch, &idScratch, &docArena, &idArena)
				if encErr != nil {
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						w.rowsSkipped.Add(1)
						continue
					}
					return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, encErr)
				}
				if err := w.appendParquetDoc(ctx, id, doc, columnDeclaredRow{}, false, int64(len(id)+len(doc))); err != nil {
					return err
				}
			} else {
				id, doc, encErr := w.encodeParquetJSONDoc(plan, slots, pos, &jsonScratch, &idScratch, &docArena, &idArena)
				if encErr != nil {
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						w.rowsSkipped.Add(1)
						continue
					}
					return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, encErr)
				}
				if err := w.appendDoc(ctx, id, doc); err != nil {
					return err
				}
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if rowsRead < rg.NumRows() {
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						fs.partialRead.Store(true)
						w.rowsSkipped.Add(rg.NumRows() - rowsRead)
						return nil
					}
					return fmt.Errorf("collections: truncated parquet %q row group %d: read %d of %d rows", fs.path, rgIdx, rowsRead, rg.NumRows())
				}
				return nil
			}
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				fs.partialRead.Store(true)
				remaining := rg.NumRows() - rowsRead
				if remaining < 1 {
					remaining = 1
				}
				w.rowsSkipped.Add(remaining)
				return nil
			}
			return fmt.Errorf("collections: read parquet %q row group %d: %w", fs.path, rgIdx, readErr)
		}
	}
}

// --- Direct Columnar ColumnChunk.Pages() Fast Path (Flat Non-Repeated Row Groups) ---

type parquetFlatColMode uint8

const (
	pqFlatModeValues parquetFlatColMode = iota
	pqFlatModeInt32
	pqFlatModeInt64
	pqFlatModeInt96
	pqFlatModeFloat
	pqFlatModeDouble
	pqFlatModeByteArray
	pqFlatModeFixedLenByteArray
	pqFlatModeDictInt32
	pqFlatModeBool
)

type parquetFlatColumnCursor struct {
	node        *parquetNode
	pages       parquet.Pages
	curPage     parquet.Page
	eof         bool
	pageRows    int
	pagePos     int
	nonNullIx   int
	consumedRow int64
	defLevels   []byte
	maxDef      byte
	mode        parquetFlatColMode

	int32s    []int32
	int64s    []int64
	int96s    []deprecated.Int96
	floats    []float32
	doubles   []float64
	baData    []byte
	baOffsets []uint32
	flbaData  []byte
	flbaSize  int

	dict      parquet.Dictionary
	dictIdxs  []int32
	dictStrs  []string
	dictReady []bool

	boolRdr parquet.BooleanReader
	boolBuf [256]bool
	boolOff int
	boolLen int

	valRdr parquet.ValueReader
	valBuf []parquet.Value
	valOff int
	valLen int
}

func (c *parquetFlatColumnCursor) close() {
	if c.curPage != nil {
		parquet.Release(c.curPage)
		c.curPage = nil
	}
	if c.pages != nil {
		_ = c.pages.Close()
		c.pages = nil
	}
}

func (c *parquetFlatColumnCursor) bindFallbackPage(p parquet.Page) {
	c.mode = pqFlatModeValues
	c.valRdr = p.Values()
	c.valOff = 0
	c.valLen = 0
	if len(c.valBuf) == 0 {
		c.valBuf = make([]parquet.Value, 256)
	}
}

func (c *parquetFlatColumnCursor) ensurePage() (bool, error) {
	if c.eof {
		return false, nil
	}
	for c.curPage == nil || c.pagePos >= c.pageRows {
		if c.curPage != nil {
			parquet.Release(c.curPage)
			c.curPage = nil
		}
		p, err := c.pages.ReadPage()
		if err != nil {
			if errors.Is(err, io.EOF) {
				c.eof = true
				return false, nil
			}
			return false, err
		}
		if p == nil {
			continue
		}
		nRows := int(p.NumValues())
		if nRows <= 0 {
			parquet.Release(p)
			continue
		}
		c.curPage = p
		c.pageRows = nRows
		c.pagePos = 0
		c.nonNullIx = 0
		c.defLevels = p.DefinitionLevels()
		c.maxDef = byte(c.node.defLevel)
		if c.defLevels != nil && len(c.defLevels) != nRows {
			c.bindFallbackPage(p)
			return true, nil
		}
		if dict := p.Dictionary(); dict != nil {
			data := p.Data()
			if data.Kind() == encoding.Int32 {
				c.mode = pqFlatModeDictInt32
				if c.dict != dict || len(c.dictStrs) < dict.Len() {
					c.dict = dict
					c.dictStrs = nil
					c.dictReady = nil
				}
				c.dictIdxs = data.Int32()
				return true, nil
			}
			c.bindFallbackPage(p)
			return true, nil
		}
		data := p.Data()
		switch data.Kind() {
		case encoding.Int32:
			if c.node.physKind == parquet.Int32 {
				c.mode = pqFlatModeInt32
				c.int32s = data.Int32()
				return true, nil
			}
		case encoding.Int64:
			if c.node.physKind == parquet.Int64 {
				c.mode = pqFlatModeInt64
				c.int64s = data.Int64()
				return true, nil
			}
		case encoding.Int96:
			if c.node.physKind == parquet.Int96 {
				c.mode = pqFlatModeInt96
				c.int96s = data.Int96()
				return true, nil
			}
		case encoding.Float:
			if c.node.physKind == parquet.Float {
				c.mode = pqFlatModeFloat
				c.floats = data.Float()
				return true, nil
			}
		case encoding.Double:
			if c.node.physKind == parquet.Double {
				c.mode = pqFlatModeDouble
				c.doubles = data.Double()
				return true, nil
			}
		case encoding.ByteArray:
			if c.node.physKind == parquet.ByteArray {
				baData, baOffsets := data.ByteArray()
				if len(baOffsets) > 0 {
					c.mode = pqFlatModeByteArray
					c.baData = baData
					c.baOffsets = baOffsets
					return true, nil
				}
			}
		case encoding.FixedLenByteArray:
			if c.node.physKind == parquet.FixedLenByteArray {
				flbaData, flbaSize := data.FixedLenByteArray()
				if flbaSize > 0 {
					c.mode = pqFlatModeFixedLenByteArray
					c.flbaData = flbaData
					c.flbaSize = flbaSize
					return true, nil
				}
			}
		case encoding.Boolean:
			if c.node.physKind == parquet.Boolean && c.defLevels == nil {
				if br, ok := p.Values().(parquet.BooleanReader); ok {
					c.mode = pqFlatModeBool
					c.boolRdr = br
					c.boolOff = 0
					c.boolLen = 0
					return true, nil
				}
			}
		}
		c.bindFallbackPage(p)
		return true, nil
	}
	return true, nil
}

func (c *parquetFlatColumnCursor) ensureValBuf() error {
	if c.valOff < c.valLen {
		return nil
	}
	n, err := c.valRdr.ReadValues(c.valBuf)
	if n > 0 {
		c.valOff = 0
		c.valLen = n
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return errParquetShortColumnPage
	}
	return err
}

func (c *parquetFlatColumnCursor) ensureBoolBuf() error {
	if c.boolOff < c.boolLen {
		return nil
	}
	n, err := c.boolRdr.ReadBooleans(c.boolBuf[:])
	if n > 0 {
		c.boolOff = 0
		c.boolLen = n
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return errParquetShortColumnPage
	}
	return err
}

func (c *parquetFlatColumnCursor) curDefLevel() (int, error) {
	if c.mode == pqFlatModeValues {
		if err := c.ensureValBuf(); err != nil {
			return 0, err
		}
		return c.valBuf[c.valOff].DefinitionLevel(), nil
	}
	if c.defLevels != nil {
		return int(c.defLevels[c.pagePos]), nil
	}
	return int(c.maxDef), nil
}

func (c *parquetFlatColumnCursor) skipRow(rowNum int64) error {
	if c.consumedRow >= rowNum {
		return nil
	}
	c.consumedRow = rowNum
	switch c.mode {
	case pqFlatModeValues:
		if err := c.ensureValBuf(); err != nil {
			return err
		}
		c.valOff++
		c.pagePos++
		return nil
	case pqFlatModeBool:
		if err := c.ensureBoolBuf(); err != nil {
			return err
		}
		c.boolOff++
		c.pagePos++
		return nil
	default:
		if c.defLevels == nil || c.defLevels[c.pagePos] == c.maxDef {
			c.nonNullIx++
		}
		c.pagePos++
		return nil
	}
}

func (c *parquetFlatColumnCursor) skipNull(rowNum int64) error {
	if c.consumedRow >= rowNum {
		return nil
	}
	c.consumedRow = rowNum
	if c.mode == pqFlatModeValues {
		if err := c.ensureValBuf(); err != nil {
			return err
		}
		c.valOff++
	}
	c.pagePos++
	return nil
}

// readParquetValue advances the cursor by 1 row and returns the current value
// as a parquet.Value (plus whether it is null). Used for complex logical types,
// nested structs, and fallback pages.
func (c *parquetFlatColumnCursor) readParquetValue(rowNum int64) (parquet.Value, bool, error) {
	c.consumedRow = rowNum
	if c.mode == pqFlatModeValues {
		if err := c.ensureValBuf(); err != nil {
			return parquet.Value{}, false, err
		}
		v := c.valBuf[c.valOff]
		c.valOff++
		c.pagePos++
		return v, v.IsNull() || v.DefinitionLevel() < c.node.defLevel, nil
	}
	if c.defLevels != nil && c.defLevels[c.pagePos] < c.maxDef {
		c.pagePos++
		return parquet.Value{}, true, nil
	}
	c.pagePos++
	switch c.mode {
	case pqFlatModeInt32:
		if c.nonNullIx >= len(c.int32s) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		v := parquet.Int32Value(c.int32s[c.nonNullIx])
		c.nonNullIx++
		return v, false, nil
	case pqFlatModeInt64:
		if c.nonNullIx >= len(c.int64s) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		v := parquet.Int64Value(c.int64s[c.nonNullIx])
		c.nonNullIx++
		return v, false, nil
	case pqFlatModeInt96:
		if c.nonNullIx >= len(c.int96s) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		v := parquet.Int96Value(c.int96s[c.nonNullIx])
		c.nonNullIx++
		return v, false, nil
	case pqFlatModeFloat:
		if c.nonNullIx >= len(c.floats) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		v := parquet.FloatValue(c.floats[c.nonNullIx])
		c.nonNullIx++
		return v, false, nil
	case pqFlatModeDouble:
		if c.nonNullIx >= len(c.doubles) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		v := parquet.DoubleValue(c.doubles[c.nonNullIx])
		c.nonNullIx++
		return v, false, nil
	case pqFlatModeByteArray:
		if c.nonNullIx+1 >= len(c.baOffsets) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		start := c.baOffsets[c.nonNullIx]
		end := c.baOffsets[c.nonNullIx+1]
		c.nonNullIx++
		if start > end || int(end) > len(c.baData) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		return parquet.ByteArrayValue(c.baData[start:end]), false, nil
	case pqFlatModeFixedLenByteArray:
		off := c.nonNullIx * c.flbaSize
		end := off + c.flbaSize
		c.nonNullIx++
		if end > len(c.flbaData) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		return parquet.FixedLenByteArrayValue(c.flbaData[off:end]), false, nil
	case pqFlatModeDictInt32:
		if c.nonNullIx >= len(c.dictIdxs) {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		idx := c.dictIdxs[c.nonNullIx]
		c.nonNullIx++
		if idx < 0 || int(idx) >= c.dict.Len() {
			return parquet.Value{}, false, errParquetShortColumnPage
		}
		return c.dict.Index(idx), false, nil
	case pqFlatModeBool:
		if err := c.ensureBoolBuf(); err != nil {
			return parquet.Value{}, false, err
		}
		b := c.boolBuf[c.boolOff]
		c.boolOff++
		return parquet.BooleanValue(b), false, nil
	default:
		return parquet.Value{}, false, errParquetShortColumnPage
	}
}

func (c *parquetFlatColumnCursor) resolveDictString(idx int32, interner *columnDeclaredStringInterner) (string, error) {
	dictLen := c.dict.Len()
	if idx < 0 || int(idx) >= dictLen {
		return "", errParquetShortColumnPage
	}
	if len(c.dictReady) < dictLen {
		c.dictStrs = make([]string, dictLen)
		c.dictReady = make([]bool, dictLen)
	}
	if c.dictReady[idx] {
		return c.dictStrs[idx], nil
	}
	raw := c.dict.Index(idx).ByteArray()
	s := internParquetUTF8String(raw, c.node.declaredDict, interner)
	c.dictStrs[idx] = s
	c.dictReady[idx] = true
	return s, nil
}

func (c *parquetFlatColumnCursor) resolveRowSchemaDictString(idx int32) (string, error) {
	dictLen := c.dict.Len()
	if idx < 0 || int(idx) >= dictLen {
		return "", errParquetShortColumnPage
	}
	if len(c.dictReady) < dictLen {
		c.dictStrs = make([]string, dictLen)
		c.dictReady = make([]bool, dictLen)
	}
	if c.dictReady[idx] {
		return c.dictStrs[idx], nil
	}
	s := string(c.dict.Index(idx).ByteArray())
	c.dictStrs[idx] = s
	c.dictReady[idx] = true
	return s, nil
}

// decodeDeclaredValueFast decodes the current row from c directly into a
// columnDeclaredValue without parquet.Value boxing on common scalar types.
func (c *parquetFlatColumnCursor) decodeDeclaredValueFast(
	rowNum int64,
	col ColumnStoreColumn,
	interner *columnDeclaredStringInterner,
	scratch *[]byte,
) (columnDeclaredValue, error) {
	n := c.node
	if c.mode != pqFlatModeValues {
		if c.defLevels != nil && c.defLevels[c.pagePos] < c.maxDef {
			c.consumedRow = rowNum
			c.pagePos++
			if !col.Nullable {
				return columnDeclaredValue{}, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			return columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}, nil
		}
		if n.logical == pqLogNull {
			if err := c.skipRow(rowNum); err != nil {
				return columnDeclaredValue{}, err
			}
			if !col.Nullable {
				return columnDeclaredValue{}, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			return columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}, nil
		}
		switch col.ValueType {
		case ColumnStoreValueInt64:
			if c.mode == pqFlatModeInt64 && n.logical != pqLogDecimal && n.logical != pqLogUnsignedInt {
				if c.nonNullIx >= len(c.int64s) {
					return columnDeclaredValue{}, errParquetShortColumnPage
				}
				v := c.int64s[c.nonNullIx]
				c.nonNullIx++
				c.pagePos++
				c.consumedRow = rowNum
				return columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: v}, nil
			}
			if c.mode == pqFlatModeInt32 && n.logical != pqLogDecimal && n.logical != pqLogUnsignedInt {
				if c.nonNullIx >= len(c.int32s) {
					return columnDeclaredValue{}, errParquetShortColumnPage
				}
				v := int64(c.int32s[c.nonNullIx])
				c.nonNullIx++
				c.pagePos++
				c.consumedRow = rowNum
				return columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: v}, nil
			}
		case ColumnStoreValueInt32:
			if c.mode == pqFlatModeInt32 && n.logical != pqLogDecimal && n.logical != pqLogUnsignedInt {
				if c.nonNullIx >= len(c.int32s) {
					return columnDeclaredValue{}, errParquetShortColumnPage
				}
				v := c.int32s[c.nonNullIx]
				c.nonNullIx++
				c.pagePos++
				c.consumedRow = rowNum
				return columnDeclaredValue{Type: ColumnStoreValueInt32, Present: true, Int32: v}, nil
			}
		case ColumnStoreValueUint64:
			if c.mode == pqFlatModeInt64 && n.logical == pqLogUnsignedInt {
				if c.nonNullIx >= len(c.int64s) {
					return columnDeclaredValue{}, errParquetShortColumnPage
				}
				v := uint64(c.int64s[c.nonNullIx])
				c.nonNullIx++
				c.pagePos++
				c.consumedRow = rowNum
				return columnDeclaredValue{Type: ColumnStoreValueUint64, Present: true, Uint64: v}, nil
			}
		case ColumnStoreValueDouble:
			if c.mode == pqFlatModeDouble && n.logical == pqLogNone {
				if c.nonNullIx >= len(c.doubles) {
					return columnDeclaredValue{}, errParquetShortColumnPage
				}
				f := c.doubles[c.nonNullIx]
				c.nonNullIx++
				c.pagePos++
				c.consumedRow = rowNum
				if math.IsNaN(f) || math.IsInf(f, 0) {
					if col.Nullable {
						return columnDeclaredValue{Type: ColumnStoreValueDouble, Present: true, Null: true}, nil
					}
					return columnDeclaredValue{}, fmt.Errorf("column %q non-finite float in NOT NULL %s column", n.fullPath, col.ValueType)
				}
				return columnDeclaredValue{Type: ColumnStoreValueDouble, Present: true, Double: f}, nil
			}
		case ColumnStoreValueFloat32:
			if c.mode == pqFlatModeFloat && n.logical == pqLogNone {
				if c.nonNullIx >= len(c.floats) {
					return columnDeclaredValue{}, errParquetShortColumnPage
				}
				f := c.floats[c.nonNullIx]
				c.nonNullIx++
				c.pagePos++
				c.consumedRow = rowNum
				if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
					if col.Nullable {
						return columnDeclaredValue{Type: ColumnStoreValueFloat32, Present: true, Null: true}, nil
					}
					return columnDeclaredValue{}, fmt.Errorf("column %q non-finite float in NOT NULL %s column", n.fullPath, col.ValueType)
				}
				return columnDeclaredValue{Type: ColumnStoreValueFloat32, Present: true, Float32: f}, nil
			}
		case ColumnStoreValueBool:
			if c.mode == pqFlatModeBool {
				if err := c.ensureBoolBuf(); err != nil {
					return columnDeclaredValue{}, err
				}
				b := c.boolBuf[c.boolOff]
				c.boolOff++
				c.pagePos++
				c.consumedRow = rowNum
				return columnDeclaredValue{Type: ColumnStoreValueBool, Present: true, Bool: b}, nil
			}
		case ColumnStoreValueString:
			if n.logical == pqLogString || n.logical == pqLogJSON {
				if c.mode == pqFlatModeDictInt32 {
					if c.nonNullIx >= len(c.dictIdxs) {
						return columnDeclaredValue{}, errParquetShortColumnPage
					}
					idx := c.dictIdxs[c.nonNullIx]
					c.nonNullIx++
					c.pagePos++
					c.consumedRow = rowNum
					s, err := c.resolveDictString(idx, interner)
					if err != nil {
						return columnDeclaredValue{}, err
					}
					return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: s}, nil
				}
				if c.mode == pqFlatModeByteArray {
					if c.nonNullIx+1 >= len(c.baOffsets) {
						return columnDeclaredValue{}, errParquetShortColumnPage
					}
					start := c.baOffsets[c.nonNullIx]
					end := c.baOffsets[c.nonNullIx+1]
					c.nonNullIx++
					c.pagePos++
					c.consumedRow = rowNum
					if start > end || int(end) > len(c.baData) {
						return columnDeclaredValue{}, errParquetShortColumnPage
					}
					s := internParquetUTF8String(c.baData[start:end], col.Dictionary, interner)
					return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: s}, nil
				}
			}
		}
	}

	v, isNull, err := c.readParquetValue(rowNum)
	if err != nil {
		return columnDeclaredValue{}, err
	}
	if isNull {
		if !col.Nullable {
			return columnDeclaredValue{}, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}, nil
	}
	return decodeParquetLeafToDeclaredValue(n, v, col, interner, scratch)
}

func (w *ingestWorkerState) processParquetRowGroupFlatColumnar(ctx context.Context, fs *ingestParquetFileState, rgIdx int) error {
	rg := fs.rowGroups[rgIdx]
	plan := fs.plan
	numLeaves := len(plan.projectedLeafIndices)
	allChunks := rg.ColumnChunks()
	cursors := make([]parquetFlatColumnCursor, numLeaves)
	for s, origIdx := range plan.projectedLeafIndices {
		if origIdx < 0 || origIdx >= len(allChunks) {
			for k := 0; k < s; k++ {
				cursors[k].close()
			}
			return fmt.Errorf("collections: parquet %q row group %d column index %d out of range (%d)", fs.path, rgIdx, origIdx, len(allChunks))
		}
		cursors[s] = parquetFlatColumnCursor{
			node:  plan.leafNodes[s],
			pages: allChunks[origIdx].Pages(),
		}
	}
	defer func() {
		for s := range cursors {
			cursors[s].close()
		}
	}()

	trustedJSON, useDirectDeclared, allDeclared, omitJSON := w.parquetColumnPrebuildFlags(plan)
	if w.schema == nil && trustedJSON {
		if err := w.ensureParquetDocBatchMode(ctx, plan, trustedJSON, useDirectDeclared, allDeclared, omitJSON); err != nil {
			return err
		}
	}

	var (
		jsonScratch    = make([]byte, 0, 4096)
		idScratch      = make([]byte, 0, 128)
		convertScratch = make([]byte, 0, 128)
		docArena       []byte
		idArena        []byte
		rowArena       parquetRowArena
		strArena       parquetStringArena
		singleRow      []RowValue
		rowsRead       int64
	)
	if w.schema != nil {
		rowArena = newParquetRowArena(plan.numSchemaCols, w.opts.BatchSize)
		strArena = newParquetStringArena()
	}
	numDeclaredCols := len(plan.declaredCfg.Columns)

	finishRowCursors := func(rowNum int64) error {
		for s := range cursors {
			if cursors[s].consumedRow < rowNum {
				if err := cursors[s].skipRow(rowNum); err != nil {
					return err
				}
			}
		}
		return nil
	}

	handleReadErr := func(readErr error) error {
		if w.opts.OnError == IngestFilesOnErrorIgnore {
			fs.partialRead.Store(true)
			remaining := rg.NumRows() - rowsRead
			if remaining < 1 {
				remaining = 1
			}
			w.rowsSkipped.Add(remaining)
			return nil
		}
		return fmt.Errorf("collections: read parquet %q row group %d: %w", fs.path, rgIdx, readErr)
	}

	for {
		if rowsRead&255 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}

		eofCount := 0
		firstEOFSlot := -1
		for s := range cursors {
			hasRow, err := cursors[s].ensurePage()
			if err != nil {
				return handleReadErr(err)
			}
			if !hasRow {
				eofCount++
				if firstEOFSlot < 0 {
					firstEOFSlot = s
				}
			}
		}
		if eofCount == numLeaves {
			if rowsRead < rg.NumRows() {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					fs.partialRead.Store(true)
					w.rowsSkipped.Add(rg.NumRows() - rowsRead)
					return nil
				}
				return fmt.Errorf("collections: truncated parquet %q row group %d: read %d of %d rows", fs.path, rgIdx, rowsRead, rg.NumRows())
			}
			return nil
		}
		rowsRead++
		if eofCount > 0 {
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				fs.partialRead.Store(true)
				w.rowsSkipped.Add(1)
				for s := range cursors {
					if !cursors[s].eof {
						if err := cursors[s].skipRow(rowsRead); err != nil {
							return handleReadErr(err)
						}
					}
				}
				continue
			}
			return fmt.Errorf("collections: truncated parquet %q row group %d row %d: missing value for projected leaf %d", fs.path, rgIdx, rowsRead, plan.projectedLeafIndices[firstEOFSlot])
		}

		if w.schema != nil {
			if w.canStreamPrebuiltRowSchema() {
				if len(w.rows) > 0 {
					if err := w.promoteBufferedRowsToDirectTD1D(); err != nil {
						return err
					}
					rowArena.rotateAfterFlush()
					strArena.rotateAfterFlush()
				}
				if singleRow == nil {
					singleRow = make([]RowValue, plan.numSchemaCols)
				}
				for i := range singleRow {
					singleRow[i] = RowNull()
				}
				strMark := strArena.mark()
				id, approxBytes, convErr := w.decodeParquetFlatRowSchema(plan, cursors, rowsRead, singleRow, &jsonScratch, &idScratch, &idArena, &strArena)
				if convErr != nil {
					strArena.rewind(strMark)
					if errors.Is(convErr, errParquetShortColumnPage) {
						return handleReadErr(convErr)
					}
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						if skipErr := finishRowCursors(rowsRead); skipErr != nil {
							return handleReadErr(skipErr)
						}
						w.rowsSkipped.Add(1)
						continue
					}
					return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, convErr)
				}
				err := w.appendRowDirectTD1D(ctx, id, singleRow, approxBytes)
				strArena.resetKeepFirstChunk()
				if err != nil {
					return err
				}
				if w.pendingRowCount() == 0 {
					idArena = nil
				}
			} else {
				rowVals := rowArena.alloc(plan.numSchemaCols)
				strMark := strArena.mark()
				id, approxBytes, convErr := w.decodeParquetFlatRowSchema(plan, cursors, rowsRead, rowVals, &jsonScratch, &idScratch, &idArena, &strArena)
				if convErr != nil {
					rowArena.discardLast(plan.numSchemaCols)
					strArena.rewind(strMark)
					if errors.Is(convErr, errParquetShortColumnPage) {
						return handleReadErr(convErr)
					}
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						if skipErr := finishRowCursors(rowsRead); skipErr != nil {
							return handleReadErr(skipErr)
						}
						w.rowsSkipped.Add(1)
						continue
					}
					return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, convErr)
				}
				if err := w.appendRow(ctx, id, rowVals, approxBytes); err != nil {
					return err
				}
				if w.pendingRowCount() == 0 {
					rowArena.rotateAfterFlush()
					strArena.rotateAfterFlush()
					idArena = nil
				}
			}
		} else if useDirectDeclared && omitJSON {
			if len(w.ids) == 0 {
				if err := w.ensureParquetDocBatchMode(ctx, plan, true, true, true, true); err != nil {
					return err
				}
			}
			declaredVals := w.allocDeclaredValues(numDeclaredCols)
			id, approxBytes, decErr := w.decodeParquetFlatAllDeclaredOnly(plan, cursors, rowsRead, declaredVals, w.getDeclaredStringInterner(), &idScratch, &convertScratch, &idArena)
			if decErr != nil {
				w.discardLastDeclaredValues(numDeclaredCols)
				if errors.Is(decErr, errParquetShortColumnPage) {
					return handleReadErr(decErr)
				}
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					if skipErr := finishRowCursors(rowsRead); skipErr != nil {
						return handleReadErr(skipErr)
					}
					w.rowsSkipped.Add(1)
					continue
				}
				return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, decErr)
			}
			if err := w.appendParquetDoc(ctx, id, nil, columnDeclaredRow{ID: id, Values: declaredVals}, true, approxBytes); err != nil {
				return err
			}
		} else if useDirectDeclared {
			if len(w.ids) == 0 {
				if err := w.ensureParquetDocBatchMode(ctx, plan, true, true, allDeclared, false); err != nil {
					return err
				}
			}
			declaredVals := w.allocDeclaredValues(numDeclaredCols)
			id, doc, encErr := w.encodeParquetFlatJSONDocAndDeclared(plan, cursors, rowsRead, declaredVals, w.getDeclaredStringInterner(), &jsonScratch, &idScratch, &convertScratch, &docArena, &idArena)
			if encErr != nil {
				w.discardLastDeclaredValues(numDeclaredCols)
				if errors.Is(encErr, errParquetShortColumnPage) {
					return handleReadErr(encErr)
				}
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					if skipErr := finishRowCursors(rowsRead); skipErr != nil {
						return handleReadErr(skipErr)
					}
					w.rowsSkipped.Add(1)
					continue
				}
				return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, encErr)
			}
			if err := w.appendParquetDoc(ctx, id, doc, columnDeclaredRow{ID: id, Values: declaredVals}, true, int64(len(id)+len(doc))); err != nil {
				return err
			}
		} else if trustedJSON {
			if len(w.ids) == 0 {
				if err := w.ensureParquetDocBatchMode(ctx, plan, true, false, false, false); err != nil {
					return err
				}
			}
			id, doc, encErr := w.encodeParquetFlatJSONDoc(plan, cursors, rowsRead, &jsonScratch, &idScratch, &docArena, &idArena)
			if encErr != nil {
				if errors.Is(encErr, errParquetShortColumnPage) {
					return handleReadErr(encErr)
				}
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					if skipErr := finishRowCursors(rowsRead); skipErr != nil {
						return handleReadErr(skipErr)
					}
					w.rowsSkipped.Add(1)
					continue
				}
				return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, encErr)
			}
			if err := w.appendParquetDoc(ctx, id, doc, columnDeclaredRow{}, false, int64(len(id)+len(doc))); err != nil {
				return err
			}
		} else {
			id, doc, encErr := w.encodeParquetFlatJSONDoc(plan, cursors, rowsRead, &jsonScratch, &idScratch, &docArena, &idArena)
			if encErr != nil {
				if errors.Is(encErr, errParquetShortColumnPage) {
					return handleReadErr(encErr)
				}
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					if skipErr := finishRowCursors(rowsRead); skipErr != nil {
						return handleReadErr(skipErr)
					}
					w.rowsSkipped.Add(1)
					continue
				}
				return fmt.Errorf("collections: %s (row group %d, row %d): %w", fs.path, rgIdx, rowsRead, encErr)
			}
			if err := w.appendDoc(ctx, id, doc); err != nil {
				return err
			}
		}
	}
}

func (w *ingestWorkerState) decodeParquetFlatRowSchema(
	plan *ingestParquetPlan,
	cursors []parquetFlatColumnCursor,
	rowNum int64,
	rowVals []RowValue,
	jsonScratch *[]byte,
	idScratch *[]byte,
	idArena *[]byte,
	strArena *parquetStringArena,
) ([]byte, int64, error) {
	m := w.rowMapping
	var (
		explicitID  []byte
		approxBytes int64
	)

	for ti, node := range plan.topNodes {
		si := plan.rowSchemaSlots[ti]
		isIDCol := ti == plan.idTopIdx

		if isIDCol && si < 0 {
			idBytes, hasID, err := extractParquetFlatIDValue(node, cursors, rowNum, (*idScratch)[:0])
			if err != nil {
				return nil, 0, err
			}
			if hasID {
				*idScratch = idBytes
				explicitID = idBytes
			}
			continue
		}

		sc := m.schema.Columns[si]
		rv, valBytes, err := decodeParquetFlatNodeToRowValue(node, sc, cursors, rowNum, jsonScratch, strArena)
		if err != nil {
			return nil, 0, err
		}
		if rv.IsNull && !sc.Nullable {
			return nil, 0, fmt.Errorf("column %q is NOT NULL", sc.Name)
		}
		rowVals[si] = rv
		approxBytes += valBytes

		if isIDCol && !rv.IsNull {
			switch sc.Type {
			case RowColString:
				if rv.String != "" {
					*idScratch = append((*idScratch)[:0], rv.String...)
					explicitID = *idScratch
				}
			case RowColInt64:
				*idScratch = strconv.AppendInt((*idScratch)[:0], rv.Int64, 10)
				explicitID = *idScratch
			case RowColUint64:
				*idScratch = strconv.AppendUint((*idScratch)[:0], rv.Uint64, 10)
				explicitID = *idScratch
			case RowColBytes:
				if len(rv.Bytes) > 0 {
					explicitID = rv.Bytes
				}
			}
		}
	}

	for si, sc := range m.schema.Columns {
		if rowVals[si].IsNull && !sc.Nullable {
			return nil, 0, fmt.Errorf("missing required NOT NULL column %q", sc.Name)
		}
	}

	id, err := w.deriveParquetRowSchemaID(explicitID, rowVals, idArena)
	if err != nil {
		return nil, 0, err
	}
	return id, approxBytes, nil
}

func extractParquetFlatIDValue(node *parquetNode, cursors []parquetFlatColumnCursor, rowNum int64, dst []byte) ([]byte, bool, error) {
	if node.firstSlot < 0 {
		return dst, false, nil
	}
	defLevel, err := cursors[node.firstSlot].curDefLevel()
	if err != nil {
		return dst, false, err
	}
	if defLevel < node.defLevel {
		for s := node.firstSlot; s <= node.lastSlot; s++ {
			if err := cursors[s].skipNull(rowNum); err != nil {
				return dst, false, err
			}
		}
		return dst, false, nil
	}
	if node.kind != pqNodeLeaf {
		for s := node.firstSlot; s <= node.lastSlot; s++ {
			_ = cursors[s].skipRow(rowNum)
		}
		return dst, false, errors.New("_id column must be a scalar type")
	}
	v, isNull, err := cursors[node.slotIdx].readParquetValue(rowNum)
	if err != nil {
		return dst, false, err
	}
	if isNull {
		return dst, false, nil
	}
	dst = appendParquetLeafAsPlainString(dst, node, v)
	if len(dst) == 0 {
		return dst, false, nil
	}
	return dst, true, nil
}

func decodeParquetFlatNodeToRowValue(
	n *parquetNode,
	sc RowColumnDef,
	cursors []parquetFlatColumnCursor,
	rowNum int64,
	jsonScratch *[]byte,
	strArena *parquetStringArena,
) (RowValue, int64, error) {
	if n.firstSlot < 0 {
		return RowNull(), 0, nil
	}
	defLevel, err := cursors[n.firstSlot].curDefLevel()
	if err != nil {
		return RowValue{}, 0, err
	}
	if defLevel < n.defLevel {
		for s := n.firstSlot; s <= n.lastSlot; s++ {
			if err := cursors[s].skipNull(rowNum); err != nil {
				return RowValue{}, 0, err
			}
		}
		return RowNull(), 0, nil
	}
	if n.kind == pqNodeLeaf {
		if n.logical != pqLogNull {
			cur := &cursors[n.slotIdx]
			switch sc.Type {
			case RowColString:
				if (n.physKind == parquet.ByteArray || n.physKind == parquet.FixedLenByteArray) &&
					(n.logical == pqLogString || n.logical == pqLogJSON || n.logical == pqLogNone) {
					switch cur.mode {
					case pqFlatModeByteArray:
						cur.consumedRow = rowNum
						if cur.defLevels != nil && cur.defLevels[cur.pagePos] < cur.maxDef {
							cur.pagePos++
							return RowNull(), 0, nil
						}
						cur.pagePos++
						if cur.nonNullIx+1 >= len(cur.baOffsets) {
							return RowValue{}, 0, errParquetShortColumnPage
						}
						start := cur.baOffsets[cur.nonNullIx]
						end := cur.baOffsets[cur.nonNullIx+1]
						cur.nonNullIx++
						if start > end || int(end) > len(cur.baData) {
							return RowValue{}, 0, errParquetShortColumnPage
						}
						s := strArena.copyBytes(cur.baData[start:end])
						return RowString(s), int64(len(s)), nil
					case pqFlatModeDictInt32:
						cur.consumedRow = rowNum
						if cur.defLevels != nil && cur.defLevels[cur.pagePos] < cur.maxDef {
							cur.pagePos++
							return RowNull(), 0, nil
						}
						cur.pagePos++
						if cur.nonNullIx >= len(cur.dictIdxs) {
							return RowValue{}, 0, errParquetShortColumnPage
						}
						idx := cur.dictIdxs[cur.nonNullIx]
						cur.nonNullIx++
						s, err := cur.resolveRowSchemaDictString(idx)
						if err != nil {
							return RowValue{}, 0, err
						}
						return RowString(s), int64(len(s)), nil
					}
				}
			case RowColInt64:
				if n.logical != pqLogDecimal && n.logical != pqLogUnsignedInt {
					switch cur.mode {
					case pqFlatModeInt64:
						cur.consumedRow = rowNum
						if cur.defLevels != nil && cur.defLevels[cur.pagePos] < cur.maxDef {
							cur.pagePos++
							return RowNull(), 0, nil
						}
						cur.pagePos++
						if cur.nonNullIx >= len(cur.int64s) {
							return RowValue{}, 0, errParquetShortColumnPage
						}
						v := cur.int64s[cur.nonNullIx]
						cur.nonNullIx++
						return RowInt64(v), 8, nil
					case pqFlatModeInt32:
						cur.consumedRow = rowNum
						if cur.defLevels != nil && cur.defLevels[cur.pagePos] < cur.maxDef {
							cur.pagePos++
							return RowNull(), 0, nil
						}
						cur.pagePos++
						if cur.nonNullIx >= len(cur.int32s) {
							return RowValue{}, 0, errParquetShortColumnPage
						}
						v := int64(cur.int32s[cur.nonNullIx])
						cur.nonNullIx++
						return RowInt64(v), 8, nil
					}
				}
			case RowColFloat64:
				if n.logical == pqLogNone && cur.mode == pqFlatModeDouble {
					cur.consumedRow = rowNum
					if cur.defLevels != nil && cur.defLevels[cur.pagePos] < cur.maxDef {
						cur.pagePos++
						return RowNull(), 0, nil
					}
					cur.pagePos++
					if cur.nonNullIx >= len(cur.doubles) {
						return RowValue{}, 0, errParquetShortColumnPage
					}
					f := cur.doubles[cur.nonNullIx]
					cur.nonNullIx++
					if math.IsNaN(f) || math.IsInf(f, 0) {
						if sc.Nullable {
							return RowNull(), 0, nil
						}
						return RowValue{}, 0, fmt.Errorf("column %q non-finite float64 in NOT NULL column", sc.Name)
					}
					return RowFloat64(f), 8, nil
				}
			case RowColBool:
				if cur.mode == pqFlatModeBool {
					cur.consumedRow = rowNum
					if cur.defLevels != nil && cur.defLevels[cur.pagePos] < cur.maxDef {
						cur.pagePos++
						return RowNull(), 0, nil
					}
					cur.pagePos++
					if err := cur.ensureBoolBuf(); err != nil {
						return RowValue{}, 0, err
					}
					b := cur.boolBuf[cur.boolOff]
					cur.boolOff++
					return RowBool(b), 1, nil
				}
			}
		}
		v, isNull, err := cursors[n.slotIdx].readParquetValue(rowNum)
		if err != nil {
			return RowValue{}, 0, err
		}
		if isNull {
			return RowNull(), 0, nil
		}
		return decodeParquetLeafToRowValue(n, v, sc, jsonScratch, strArena)
	}
	buf, err := appendParquetFlatNodeJSON((*jsonScratch)[:0], n, cursors, rowNum)
	if err != nil {
		return RowValue{}, 0, err
	}
	*jsonScratch = buf
	switch sc.Type {
	case RowColJSON:
		cp := make([]byte, len(buf))
		copy(cp, buf)
		return RowJSON(cp), int64(len(cp)), nil
	case RowColString:
		s := strArena.copyBytes(buf)
		return RowString(s), int64(len(s)), nil
	case RowColBytes:
		cp := make([]byte, len(buf))
		copy(cp, buf)
		return RowBytes(cp), int64(len(cp)), nil
	default:
		return RowValue{}, 0, fmt.Errorf("column %q of type %s cannot accept nested parquet column", sc.Name, sc.Type)
	}
}

func appendParquetFlatNodeJSON(dst []byte, n *parquetNode, cursors []parquetFlatColumnCursor, rowNum int64) ([]byte, error) {
	if n.firstSlot < 0 {
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		if n.kind == pqNodeGroup {
			return append(dst, '{', '}'), nil
		}
		return append(dst, "null"...), nil
	}
	defLevel, err := cursors[n.firstSlot].curDefLevel()
	if err != nil {
		return nil, err
	}
	if defLevel < n.defLevel {
		for s := n.firstSlot; s <= n.lastSlot; s++ {
			if err := cursors[s].skipNull(rowNum); err != nil {
				return nil, err
			}
		}
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return append(dst, "null"...), nil
	}
	if n.kind == pqNodeLeaf {
		v, isNull, err := cursors[n.slotIdx].readParquetValue(rowNum)
		if err != nil {
			return nil, err
		}
		if isNull {
			if n.requiresNonNull {
				return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			return append(dst, "null"...), nil
		}
		return appendParquetLeafJSON(dst, n, v)
	}
	if n.kind == pqNodeGroup {
		dst = append(dst, '{')
		for i, ch := range n.children {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, ch.quotedKey...)
			var err error
			dst, err = appendParquetFlatNodeJSON(dst, ch, cursors, rowNum)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	}
	return append(dst, "null"...), nil
}

func (w *ingestWorkerState) encodeParquetFlatJSONDoc(
	plan *ingestParquetPlan,
	cursors []parquetFlatColumnCursor,
	rowNum int64,
	jsonScratch *[]byte,
	idScratch *[]byte,
	docArena *[]byte,
	idArena *[]byte,
) ([]byte, []byte, error) {
	buf := (*jsonScratch)[:0]
	buf = append(buf, '{')
	var explicitID []byte

	for ti, node := range plan.topNodes {
		if ti > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, node.quotedKey...)
		if ti == plan.idTopIdx && node.kind == pqNodeLeaf && node.slotIdx >= 0 {
			v, isNull, err := cursors[node.slotIdx].readParquetValue(rowNum)
			if err != nil {
				return nil, nil, err
			}
			if isNull {
				if node.requiresNonNull {
					return nil, nil, fmt.Errorf("column %q is NOT NULL", node.fullPath)
				}
				buf = append(buf, "null"...)
				continue
			}
			idBytes := appendParquetLeafAsPlainString((*idScratch)[:0], node, v)
			if len(idBytes) > 0 {
				*idScratch = idBytes
				explicitID = idBytes
			}
			buf, err = appendParquetLeafJSON(buf, node, v)
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		var err error
		buf, err = appendParquetFlatNodeJSON(buf, node, cursors, rowNum)
		if err != nil {
			return nil, nil, err
		}
	}
	buf = append(buf, '}')
	*jsonScratch = buf

	var id []byte
	if len(explicitID) > 0 {
		id = copyBytesIntoArena(idArena, ingestParquetIDArenaSize, explicitID)
	} else {
		id = w.nextGeneratedIDFromArena(idArena)
	}
	doc := copyBytesIntoArena(docArena, ingestParquetDocArenaSize, buf)
	return id, doc, nil
}

func initParquetUnboundDeclaredValues(plan *ingestParquetPlan, declaredVals []columnDeclaredValue) error {
	if !plan.hasUnboundDeclared {
		return nil
	}
	if plan.unboundRequiredCol != "" {
		return fmt.Errorf("column %q is NOT NULL", plan.unboundRequiredCol)
	}
	for colIdx, col := range plan.declaredCfg.Columns {
		if !plan.declaredColBound[colIdx] {
			declaredVals[colIdx] = columnDeclaredValue{
				Type:    col.ValueType,
				Present: false,
				Null:    true,
			}
		}
	}
	return nil
}

func approxColumnDeclaredValueBytes(val columnDeclaredValue) int64 {
	if val.Null || !val.Present {
		return 1
	}
	switch val.Type {
	case ColumnStoreValueString:
		return int64(len(val.String)) + 2
	case ColumnStoreValueBytes:
		return int64(len(val.Bytes)) + 2
	default:
		return 8
	}
}

func (w *ingestWorkerState) decodeParquetFlatAllDeclaredOnly(
	plan *ingestParquetPlan,
	cursors []parquetFlatColumnCursor,
	rowNum int64,
	declaredVals []columnDeclaredValue,
	interner *columnDeclaredStringInterner,
	idScratch *[]byte,
	convertScratch *[]byte,
	idArena *[]byte,
) ([]byte, int64, error) {
	if err := initParquetUnboundDeclaredValues(plan, declaredVals); err != nil {
		return nil, 0, err
	}
	cols := plan.declaredCfg.Columns
	var (
		explicitID  []byte
		approxBytes int64
	)
	for ti, node := range plan.topNodes {
		colIdx := node.declaredColIdx
		col := cols[colIdx]
		if ti == plan.idTopIdx {
			// Always derive storage _id from the source Parquet value before
			// declared-column type coercion so distinct source IDs (e.g. string
			// "001" vs "1" with declared int64 _id) never collide.
			v, isNull, err := cursors[node.slotIdx].readParquetValue(rowNum)
			if err != nil {
				return nil, 0, err
			}
			var val columnDeclaredValue
			if isNull {
				if !col.Nullable {
					return nil, 0, fmt.Errorf("column %q is NOT NULL", node.fullPath)
				}
				val = columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}
			} else {
				idBytes := appendParquetLeafAsPlainString((*idScratch)[:0], node, v)
				if len(idBytes) > 0 {
					*idScratch = idBytes
					explicitID = idBytes
				}
				val, err = decodeParquetLeafToDeclaredValue(node, v, col, interner, convertScratch)
				if err != nil {
					return nil, 0, err
				}
			}
			declaredVals[colIdx] = val
			approxBytes += approxColumnDeclaredValueBytes(val)
			continue
		}
		val, err := cursors[node.slotIdx].decodeDeclaredValueFast(rowNum, col, interner, convertScratch)
		if err != nil {
			return nil, 0, err
		}
		declaredVals[colIdx] = val
		approxBytes += approxColumnDeclaredValueBytes(val)
	}
	var id []byte
	if len(explicitID) > 0 {
		id = copyBytesIntoArena(idArena, ingestParquetIDArenaSize, explicitID)
	} else {
		id = w.nextGeneratedIDFromArena(idArena)
	}
	return id, approxBytes + int64(len(id)), nil
}

func markNullGroupDeclaredLeaves(n *parquetNode, declaredVals []columnDeclaredValue, cols []ColumnStoreColumn) error {
	if n.kind == pqNodeLeaf {
		if n.declaredColIdx >= 0 {
			col := cols[n.declaredColIdx]
			if !col.Nullable {
				return fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			declaredVals[n.declaredColIdx] = columnDeclaredValue{
				Type:    col.ValueType,
				Present: false,
				Null:    true,
			}
		}
		return nil
	}
	if n.kind == pqNodeGroup {
		for _, ch := range n.children {
			if err := markNullGroupDeclaredLeaves(ch, declaredVals, cols); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendParquetFlatNodeJSONAndDeclared(
	dst []byte,
	n *parquetNode,
	cursors []parquetFlatColumnCursor,
	rowNum int64,
	declaredVals []columnDeclaredValue,
	cols []ColumnStoreColumn,
	interner *columnDeclaredStringInterner,
	convertScratch *[]byte,
) ([]byte, error) {
	if n.firstSlot < 0 {
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		if n.kind == pqNodeGroup {
			return append(dst, '{', '}'), nil
		}
		return append(dst, "null"...), nil
	}
	defLevel, err := cursors[n.firstSlot].curDefLevel()
	if err != nil {
		return nil, err
	}
	if defLevel < n.defLevel {
		for s := n.firstSlot; s <= n.lastSlot; s++ {
			if err := cursors[s].skipNull(rowNum); err != nil {
				return nil, err
			}
		}
		if n.kind == pqNodeLeaf && n.declaredColIdx >= 0 {
			col := cols[n.declaredColIdx]
			if !col.Nullable {
				return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			declaredVals[n.declaredColIdx] = columnDeclaredValue{
				Type:    col.ValueType,
				Present: true,
				Null:    true,
			}
			return append(dst, "null"...), nil
		}
		if n.kind == pqNodeGroup {
			if err := markNullGroupDeclaredLeaves(n, declaredVals, cols); err != nil {
				return nil, err
			}
		} else if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return append(dst, "null"...), nil
	}
	if n.kind == pqNodeLeaf {
		if n.declaredColIdx >= 0 {
			col := cols[n.declaredColIdx]
			val, err := cursors[n.slotIdx].decodeDeclaredValueFast(rowNum, col, interner, convertScratch)
			if err != nil {
				return nil, err
			}
			declaredVals[n.declaredColIdx] = val
			return appendColumnDeclaredValueJSON(dst, val), nil
		}
		v, isNull, err := cursors[n.slotIdx].readParquetValue(rowNum)
		if err != nil {
			return nil, err
		}
		if isNull {
			if n.requiresNonNull {
				return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			return append(dst, "null"...), nil
		}
		return appendParquetLeafJSON(dst, n, v)
	}
	if n.kind == pqNodeGroup {
		dst = append(dst, '{')
		for i, ch := range n.children {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, ch.quotedKey...)
			var err error
			dst, err = appendParquetFlatNodeJSONAndDeclared(dst, ch, cursors, rowNum, declaredVals, cols, interner, convertScratch)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	}
	return append(dst, "null"...), nil
}

func (w *ingestWorkerState) encodeParquetFlatJSONDocAndDeclared(
	plan *ingestParquetPlan,
	cursors []parquetFlatColumnCursor,
	rowNum int64,
	declaredVals []columnDeclaredValue,
	interner *columnDeclaredStringInterner,
	jsonScratch *[]byte,
	idScratch *[]byte,
	convertScratch *[]byte,
	docArena *[]byte,
	idArena *[]byte,
) ([]byte, []byte, error) {
	if err := initParquetUnboundDeclaredValues(plan, declaredVals); err != nil {
		return nil, nil, err
	}
	cols := plan.declaredCfg.Columns
	buf := (*jsonScratch)[:0]
	buf = append(buf, '{')
	var explicitID []byte

	for ti, node := range plan.topNodes {
		if ti > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, node.quotedKey...)
		if ti == plan.idTopIdx && node.kind == pqNodeLeaf && node.slotIdx >= 0 {
			if node.declaredColIdx >= 0 {
				col := cols[node.declaredColIdx]
				// Always derive storage _id from the source Parquet value before
				// declared-column type coercion so distinct source IDs (e.g. string
				// "001" vs "1" with declared int64 _id) never collide.
				v, isNull, err := cursors[node.slotIdx].readParquetValue(rowNum)
				if err != nil {
					return nil, nil, err
				}
				var val columnDeclaredValue
				if isNull {
					if !col.Nullable {
						return nil, nil, fmt.Errorf("column %q is NOT NULL", node.fullPath)
					}
					val = columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}
				} else {
					idBytes := appendParquetLeafAsPlainString((*idScratch)[:0], node, v)
					if len(idBytes) > 0 {
						*idScratch = idBytes
						explicitID = idBytes
					}
					val, err = decodeParquetLeafToDeclaredValue(node, v, col, interner, convertScratch)
					if err != nil {
						return nil, nil, err
					}
				}
				declaredVals[node.declaredColIdx] = val
				buf = appendColumnDeclaredValueJSON(buf, val)
				continue
			}
			v, isNull, err := cursors[node.slotIdx].readParquetValue(rowNum)
			if err != nil {
				return nil, nil, err
			}
			if isNull {
				if node.requiresNonNull {
					return nil, nil, fmt.Errorf("column %q is NOT NULL", node.fullPath)
				}
				buf = append(buf, "null"...)
				continue
			}
			idBytes := appendParquetLeafAsPlainString((*idScratch)[:0], node, v)
			if len(idBytes) > 0 {
				*idScratch = idBytes
				explicitID = idBytes
			}
			buf, err = appendParquetLeafJSON(buf, node, v)
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		var err error
		buf, err = appendParquetFlatNodeJSONAndDeclared(buf, node, cursors, rowNum, declaredVals, cols, interner, convertScratch)
		if err != nil {
			return nil, nil, err
		}
	}
	buf = append(buf, '}')
	*jsonScratch = buf

	var id []byte
	if len(explicitID) > 0 {
		id = copyBytesIntoArena(idArena, ingestParquetIDArenaSize, explicitID)
	} else {
		id = w.nextGeneratedIDFromArena(idArena)
	}
	doc := copyBytesIntoArena(docArena, ingestParquetDocArenaSize, buf)
	return id, doc, nil
}

// --- Direct RowSchema Fast Path (ENGINE = row / ENGINE = hybrid) ---

func (w *ingestWorkerState) decodeParquetRowSchema(
	plan *ingestParquetPlan,
	slots [][]parquet.Value,
	pos []int,
	rowVals []RowValue,
	jsonScratch *[]byte,
	idScratch *[]byte,
	idArena *[]byte,
	strArena *parquetStringArena,
) ([]byte, int64, error) {
	m := w.rowMapping
	var (
		explicitID  []byte
		approxBytes int64
	)

	for ti, node := range plan.topNodes {
		si := plan.rowSchemaSlots[ti]
		isIDCol := ti == plan.idTopIdx

		if isIDCol && si < 0 {
			// Synthetic _id column not declared in RowSchema.
			idBytes, hasID, err := extractParquetIDValue(node, slots, pos, (*idScratch)[:0])
			if err != nil {
				return nil, 0, err
			}
			if hasID {
				*idScratch = idBytes
				explicitID = idBytes
			}
			continue
		}

		sc := m.schema.Columns[si]
		rv, valBytes, err := decodeParquetNodeToRowValue(node, sc, slots, pos, jsonScratch, strArena)
		if err != nil {
			return nil, 0, err
		}
		if rv.IsNull && !sc.Nullable {
			return nil, 0, fmt.Errorf("column %q is NOT NULL", sc.Name)
		}
		rowVals[si] = rv
		approxBytes += valBytes

		if isIDCol && !rv.IsNull {
			switch sc.Type {
			case RowColString:
				if rv.String != "" {
					*idScratch = append((*idScratch)[:0], rv.String...)
					explicitID = *idScratch
				}
			case RowColInt64:
				*idScratch = strconv.AppendInt((*idScratch)[:0], rv.Int64, 10)
				explicitID = *idScratch
			case RowColUint64:
				*idScratch = strconv.AppendUint((*idScratch)[:0], rv.Uint64, 10)
				explicitID = *idScratch
			case RowColBytes:
				if len(rv.Bytes) > 0 {
					explicitID = rv.Bytes
				}
			}
		}
	}

	for si, sc := range m.schema.Columns {
		if rowVals[si].IsNull && !sc.Nullable {
			return nil, 0, fmt.Errorf("missing required NOT NULL column %q", sc.Name)
		}
	}

	id, err := w.deriveParquetRowSchemaID(explicitID, rowVals, idArena)
	if err != nil {
		return nil, 0, err
	}
	return id, approxBytes, nil
}

func (w *ingestWorkerState) deriveParquetRowSchemaID(explicitID []byte, row []RowValue, idArena *[]byte) ([]byte, error) {
	m := w.rowMapping
	if m.pkSchemaIdx >= 0 {
		pkCol := m.schema.Columns[m.pkSchemaIdx]
		v := row[m.pkSchemaIdx]
		if v.IsNull {
			return nil, fmt.Errorf("primary key column %q cannot be NULL", pkCol.Name)
		}
		if m.schema.OrderedPrimaryKeyIDs || pkCol.Name != "_id" {
			return encodeRowPrimaryKeyIDIntoArena(idArena, pkCol, v)
		}
		if v.String != "" {
			return copyStringIntoArena(idArena, ingestParquetIDArenaSize, v.String), nil
		}
	}
	if len(explicitID) > 0 {
		return copyBytesIntoArena(idArena, ingestParquetIDArenaSize, explicitID), nil
	}
	if m.idSchemaIdx >= 0 && !row[m.idSchemaIdx].IsNull {
		v := row[m.idSchemaIdx]
		if v.String != "" {
			return copyStringIntoArena(idArena, ingestParquetIDArenaSize, v.String), nil
		}
	}
	return w.nextGeneratedIDFromArena(idArena), nil
}

func decodeParquetNodeToRowValue(
	n *parquetNode,
	sc RowColumnDef,
	slots [][]parquet.Value,
	pos []int,
	jsonScratch *[]byte,
	strArena *parquetStringArena,
) (RowValue, int64, error) {
	if n.firstSlot < 0 {
		return RowNull(), 0, nil
	}
	s0 := slots[n.firstSlot]
	p0 := pos[n.firstSlot]
	if p0 >= len(s0) {
		return RowNull(), 0, nil
	}
	v0 := s0[p0]
	if v0.DefinitionLevel() < n.defLevel {
		advanceParquetNullSubtree(n, pos)
		return RowNull(), 0, nil
	}

	if n.kind == pqNodeLeaf {
		pos[n.slotIdx]++
		if v0.IsNull() {
			return RowNull(), 0, nil
		}
		return decodeParquetLeafToRowValue(n, v0, sc, jsonScratch, strArena)
	}

	// Non-leaf node (GROUP, LIST, MAP).
	if sc.Type == RowColFloat32Vector && n.kind == pqNodeList && n.elem != nil && n.elem.kind == pqNodeLeaf {
		return decodeParquetListToFloat32Vector(n, sc.Name, slots, pos, jsonScratch)
	}

	buf, err := appendParquetNodeJSON((*jsonScratch)[:0], n, slots, pos)
	if err != nil {
		return RowValue{}, 0, err
	}
	*jsonScratch = buf
	switch sc.Type {
	case RowColJSON:
		cp := make([]byte, len(buf))
		copy(cp, buf)
		return RowJSON(cp), int64(len(cp)), nil
	case RowColString:
		s := strArena.copyBytes(buf)
		return RowString(s), int64(len(s)), nil
	case RowColBytes:
		cp := make([]byte, len(buf))
		copy(cp, buf)
		return RowBytes(cp), int64(len(cp)), nil
	default:
		return RowValue{}, 0, fmt.Errorf("column %q of type %s cannot accept nested parquet column", sc.Name, sc.Type)
	}
}

func decodeParquetLeafToFloat64(n *parquetNode, v parquet.Value, colName string, allowStringParse bool, scratch *[]byte) (float64, error) {
	switch n.physKind {
	case parquet.Float:
		if n.logical != pqLogNone {
			return 0, fmt.Errorf("column %q unsupported float logical type", colName)
		}
		return float64(v.Float()), nil
	case parquet.Double:
		if n.logical != pqLogNone {
			return 0, fmt.Errorf("column %q unsupported double logical type", colName)
		}
		return v.Double(), nil
	case parquet.Int32:
		switch n.logical {
		case pqLogDecimal:
			buf := appendParquetDecimalInt64((*scratch)[:0], int64(v.Int32()), n.decScale)
			*scratch = buf
			parsed, err := strconv.ParseFloat(string(buf), 64)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid decimal float64: %w", colName, err)
			}
			return parsed, nil
		case pqLogUnsignedInt:
			return float64(uint32(v.Int32())), nil
		case pqLogSignedInt, pqLogNone:
			return float64(v.Int32()), nil
		default:
			return 0, fmt.Errorf("column %q unsupported int32 logical type for numeric float conversion", colName)
		}
	case parquet.Int64:
		switch n.logical {
		case pqLogDecimal:
			buf := appendParquetDecimalInt64((*scratch)[:0], v.Int64(), n.decScale)
			*scratch = buf
			parsed, err := strconv.ParseFloat(string(buf), 64)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid decimal float64: %w", colName, err)
			}
			return parsed, nil
		case pqLogUnsignedInt:
			return float64(v.Uint64()), nil
		case pqLogSignedInt, pqLogNone:
			return float64(v.Int64()), nil
		default:
			return 0, fmt.Errorf("column %q unsupported int64 logical type for numeric float conversion", colName)
		}
	case parquet.ByteArray, parquet.FixedLenByteArray:
		switch n.logical {
		case pqLogFloat16:
			return float64(decodeParquetFloat16(v.ByteArray())), nil
		case pqLogDecimal:
			buf := appendParquetDecimalBytes((*scratch)[:0], v.ByteArray(), n.decScale)
			*scratch = buf
			parsed, err := strconv.ParseFloat(string(buf), 64)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid decimal float64: %w", colName, err)
			}
			return parsed, nil
		case pqLogString, pqLogNone:
			if allowStringParse {
				parsed, err := strconv.ParseFloat(string(v.ByteArray()), 64)
				if err != nil {
					return 0, fmt.Errorf("column %q invalid float64 %q", colName, string(v.ByteArray()))
				}
				return parsed, nil
			}
			return 0, fmt.Errorf("column %q unsupported binary/string element for float32_vector", colName)
		default:
			return 0, fmt.Errorf("column %q unsupported byte-array logical type for numeric float conversion", colName)
		}
	default:
		return 0, fmt.Errorf("column %q expects numeric float, got parquet %v", colName, n.physKind)
	}
}

func decodeParquetListToFloat32Vector(n *parquetNode, colName string, slots [][]parquet.Value, pos []int, scratch *[]byte) (RowValue, int64, error) {
	s0 := slots[n.firstSlot]
	if pos[n.firstSlot] >= len(s0) || s0[pos[n.firstSlot]].DefinitionLevel() < n.elemRepDefLevel {
		advanceParquetNullSubtree(n, pos)
		return RowValue{}, 0, fmt.Errorf("column %q float32_vector cannot be empty", colName)
	}
	var vec []float32
	for {
		elemPos := pos[n.elem.slotIdx]
		if elemPos >= len(slots[n.elem.slotIdx]) {
			break
		}
		ev := slots[n.elem.slotIdx][elemPos]
		pos[n.elem.slotIdx]++
		if ev.IsNull() || ev.DefinitionLevel() < n.elem.defLevel {
			return RowValue{}, 0, fmt.Errorf("column %q float32_vector element cannot be NULL", colName)
		}
		f, err := decodeParquetLeafToFloat64(n.elem, ev, colName, false, scratch)
		if err != nil {
			return RowValue{}, 0, err
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return RowValue{}, 0, fmt.Errorf("column %q float32_vector element must be finite", colName)
		}
		f32 := float32(f)
		if math.IsNaN(float64(f32)) || math.IsInf(float64(f32), 0) {
			return RowValue{}, 0, fmt.Errorf("column %q float32_vector element overflows float32", colName)
		}
		vec = append(vec, f32)
		if pos[n.firstSlot] >= len(s0) || s0[pos[n.firstSlot]].RepetitionLevel() != n.elemRepLevel {
			break
		}
	}
	if len(vec) == 0 {
		return RowValue{}, 0, fmt.Errorf("column %q float32_vector cannot be empty", colName)
	}
	return RowFloat32Vector(vec), int64(len(vec) * 4), nil
}

func decodeParquetLeafToRowValue(n *parquetNode, v parquet.Value, sc RowColumnDef, scratch *[]byte, strArena *parquetStringArena) (RowValue, int64, error) {
	if n.logical == pqLogNull {
		return RowNull(), 0, nil
	}
	switch sc.Type {
	case RowColBool:
		switch n.physKind {
		case parquet.Boolean:
			return RowBool(v.Boolean()), 1, nil
		case parquet.Int32:
			return RowBool(v.Int32() != 0), 1, nil
		case parquet.Int64:
			return RowBool(v.Int64() != 0), 1, nil
		case parquet.ByteArray, parquet.FixedLenByteArray:
			if b, ok := parseIngestBool(string(v.ByteArray())); ok {
				return RowBool(b), 1, nil
			}
			return RowValue{}, 0, fmt.Errorf("column %q invalid bool %q", sc.Name, string(v.ByteArray()))
		default:
			return RowValue{}, 0, fmt.Errorf("column %q expects bool, got parquet %v", sc.Name, n.physKind)
		}

	case RowColInt64:
		switch n.physKind {
		case parquet.Int32:
			if n.logical == pqLogDecimal {
				scaled, err := scaleParquetDecimalToInt64(int64(v.Int32()), n.decScale)
				if err != nil {
					return RowValue{}, 0, fmt.Errorf("column %q invalid int64 decimal: %w", sc.Name, err)
				}
				return RowInt64(scaled), 8, nil
			}
			if n.logical == pqLogUnsignedInt {
				return RowInt64(int64(uint32(v.Int32()))), 8, nil
			}
			return RowInt64(int64(v.Int32())), 8, nil
		case parquet.Int64:
			if n.logical == pqLogDecimal {
				scaled, err := scaleParquetDecimalToInt64(v.Int64(), n.decScale)
				if err != nil {
					return RowValue{}, 0, fmt.Errorf("column %q invalid int64 decimal: %w", sc.Name, err)
				}
				return RowInt64(scaled), 8, nil
			}
			if n.logical == pqLogUnsignedInt {
				u := v.Uint64()
				if u > math.MaxInt64 {
					return RowValue{}, 0, fmt.Errorf("column %q uint64 %d overflows int64", sc.Name, u)
				}
				return RowInt64(int64(u)), 8, nil
			}
			return RowInt64(v.Int64()), 8, nil
		case parquet.Int96:
			ns, err := parquetInt96ToUnixNano(v.Int96())
			if err != nil {
				return RowValue{}, 0, fmt.Errorf("column %q %w", sc.Name, err)
			}
			return RowInt64(ns), 8, nil
		case parquet.ByteArray, parquet.FixedLenByteArray:
			if n.logical == pqLogDecimal {
				buf := appendParquetDecimalBytes((*scratch)[:0], v.ByteArray(), n.decScale)
				*scratch = buf
				parsed, err := parseExactDecimalInt64(buf)
				if err != nil {
					return RowValue{}, 0, fmt.Errorf("column %q invalid int64 decimal: %w", sc.Name, err)
				}
				return RowInt64(parsed), 8, nil
			}
			parsed, err := strconv.ParseInt(string(v.ByteArray()), 10, 64)
			if err != nil {
				return RowValue{}, 0, fmt.Errorf("column %q invalid int64 %q", sc.Name, string(v.ByteArray()))
			}
			return RowInt64(parsed), 8, nil
		default:
			return RowValue{}, 0, fmt.Errorf("column %q expects int64, got parquet %v", sc.Name, n.physKind)
		}

	case RowColUint64:
		switch n.physKind {
		case parquet.Int32:
			if n.logical == pqLogDecimal {
				scaled, err := scaleParquetDecimalToUint64(int64(v.Int32()), n.decScale)
				if err != nil {
					return RowValue{}, 0, fmt.Errorf("column %q invalid uint64 decimal: %w", sc.Name, err)
				}
				return RowUint64(scaled), 8, nil
			}
			if n.logical == pqLogUnsignedInt {
				return RowUint64(uint64(uint32(v.Int32()))), 8, nil
			}
			i := v.Int32()
			if i < 0 {
				return RowValue{}, 0, fmt.Errorf("column %q negative int32 %d for uint64", sc.Name, i)
			}
			return RowUint64(uint64(i)), 8, nil
		case parquet.Int64:
			if n.logical == pqLogDecimal {
				scaled, err := scaleParquetDecimalToUint64(v.Int64(), n.decScale)
				if err != nil {
					return RowValue{}, 0, fmt.Errorf("column %q invalid uint64 decimal: %w", sc.Name, err)
				}
				return RowUint64(scaled), 8, nil
			}
			if n.logical == pqLogUnsignedInt {
				return RowUint64(v.Uint64()), 8, nil
			}
			i := v.Int64()
			if i < 0 {
				return RowValue{}, 0, fmt.Errorf("column %q negative int64 %d for uint64", sc.Name, i)
			}
			return RowUint64(uint64(i)), 8, nil
		case parquet.ByteArray, parquet.FixedLenByteArray:
			if n.logical == pqLogDecimal {
				buf := appendParquetDecimalBytes((*scratch)[:0], v.ByteArray(), n.decScale)
				*scratch = buf
				parsed, err := parseExactDecimalUint64(buf)
				if err != nil {
					return RowValue{}, 0, fmt.Errorf("column %q invalid uint64 decimal: %w", sc.Name, err)
				}
				return RowUint64(parsed), 8, nil
			}
			parsed, err := strconv.ParseUint(string(v.ByteArray()), 10, 64)
			if err != nil {
				return RowValue{}, 0, fmt.Errorf("column %q invalid uint64 %q", sc.Name, string(v.ByteArray()))
			}
			return RowUint64(parsed), 8, nil
		default:
			return RowValue{}, 0, fmt.Errorf("column %q expects uint64, got parquet %v", sc.Name, n.physKind)
		}

	case RowColFloat64:
		f, err := decodeParquetLeafToFloat64(n, v, sc.Name, true, scratch)
		if err != nil {
			return RowValue{}, 0, err
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			if sc.Nullable {
				return RowNull(), 0, nil
			}
			return RowValue{}, 0, fmt.Errorf("column %q non-finite float64 in NOT NULL column", sc.Name)
		}
		return RowFloat64(f), 8, nil

	case RowColBytes:
		switch n.physKind {
		case parquet.ByteArray, parquet.FixedLenByteArray:
			raw := v.ByteArray()
			cp := make([]byte, len(raw))
			copy(cp, raw)
			return RowBytes(cp), int64(len(cp)), nil
		default:
			return RowValue{}, 0, fmt.Errorf("column %q expects bytes, got parquet %v", sc.Name, n.physKind)
		}

	case RowColString:
		if (n.physKind == parquet.ByteArray || n.physKind == parquet.FixedLenByteArray) &&
			(n.logical == pqLogString || n.logical == pqLogJSON || n.logical == pqLogNone) {
			s := strArena.copyBytes(v.ByteArray())
			return RowString(s), int64(len(s)), nil
		}
		buf := appendParquetLeafAsPlainString((*scratch)[:0], n, v)
		*scratch = buf
		s := strArena.copyBytes(buf)
		return RowString(s), int64(len(s)), nil

	case RowColJSON:
		if (n.physKind == parquet.ByteArray || n.physKind == parquet.FixedLenByteArray) &&
			(n.logical == pqLogJSON || n.logical == pqLogString) {
			raw := bytes.TrimSpace(v.ByteArray())
			if len(raw) > 0 && json.Valid(raw) {
				cp := make([]byte, len(raw))
				copy(cp, raw)
				return RowJSON(cp), int64(len(cp)), nil
			}
			if n.logical == pqLogJSON {
				return RowValue{}, 0, fmt.Errorf("column %q invalid JSON value", sc.Name)
			}
		}
		buf, err := appendParquetLeafJSON((*scratch)[:0], n, v)
		if err != nil {
			return RowValue{}, 0, err
		}
		*scratch = buf
		cp := make([]byte, len(buf))
		copy(cp, buf)
		return RowJSON(cp), int64(len(cp)), nil

	case RowColFloat32Vector:
		if n.physKind == parquet.ByteArray || n.physKind == parquet.FixedLenByteArray {
			rv, err := decodeIngestFloat32Vector(v.ByteArray(), sc.Name)
			if err != nil {
				return RowValue{}, 0, err
			}
			return rv, int64(len(rv.Float32Vector) * 4), nil
		}
		return RowValue{}, 0, fmt.Errorf("column %q expects float32_vector, got parquet %v", sc.Name, n.physKind)

	default:
		return RowValue{}, 0, fmt.Errorf("column %q unsupported row schema type %s", sc.Name, sc.Type)
	}
}

// --- Direct JSON Fast Path (ENGINE = column / schemaless / TemplateV1) ---

func (w *ingestWorkerState) encodeParquetJSONDoc(
	plan *ingestParquetPlan,
	slots [][]parquet.Value,
	pos []int,
	jsonScratch *[]byte,
	idScratch *[]byte,
	docArena *[]byte,
	idArena *[]byte,
) ([]byte, []byte, error) {
	buf := (*jsonScratch)[:0]
	buf = append(buf, '{')
	var explicitID []byte

	for ti, node := range plan.topNodes {
		if ti > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, node.quotedKey...)
		if ti == plan.idTopIdx && node.kind == pqNodeLeaf && node.slotIdx >= 0 {
			s := slots[node.slotIdx]
			p := pos[node.slotIdx]
			if p < len(s) {
				v := s[p]
				if !v.IsNull() && v.DefinitionLevel() >= node.defLevel {
					idBytes := appendParquetLeafAsPlainString((*idScratch)[:0], node, v)
					if len(idBytes) > 0 {
						*idScratch = idBytes
						explicitID = idBytes
					}
				}
			}
		}
		var err error
		buf, err = appendParquetNodeJSON(buf, node, slots, pos)
		if err != nil {
			return nil, nil, err
		}
	}
	buf = append(buf, '}')
	*jsonScratch = buf

	var id []byte
	if len(explicitID) > 0 {
		id = copyBytesIntoArena(idArena, ingestParquetIDArenaSize, explicitID)
	} else {
		id = w.nextGeneratedIDFromArena(idArena)
	}
	doc := copyBytesIntoArena(docArena, ingestParquetDocArenaSize, buf)
	return id, doc, nil
}

func (w *ingestWorkerState) encodeParquetJSONDocAndDeclared(
	plan *ingestParquetPlan,
	slots [][]parquet.Value,
	pos []int,
	declaredVals []columnDeclaredValue,
	interner *columnDeclaredStringInterner,
	jsonScratch *[]byte,
	idScratch *[]byte,
	convertScratch *[]byte,
	docArena *[]byte,
	idArena *[]byte,
) ([]byte, []byte, error) {
	if err := initParquetUnboundDeclaredValues(plan, declaredVals); err != nil {
		return nil, nil, err
	}
	cols := plan.declaredCfg.Columns
	buf := (*jsonScratch)[:0]
	buf = append(buf, '{')
	var explicitID []byte

	for ti, node := range plan.topNodes {
		if ti > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, node.quotedKey...)
		if ti == plan.idTopIdx && node.kind == pqNodeLeaf && node.slotIdx >= 0 {
			s := slots[node.slotIdx]
			p := pos[node.slotIdx]
			if p < len(s) {
				v := s[p]
				if !v.IsNull() && v.DefinitionLevel() >= node.defLevel {
					idBytes := appendParquetLeafAsPlainString((*idScratch)[:0], node, v)
					if len(idBytes) > 0 {
						*idScratch = idBytes
						explicitID = idBytes
					}
				}
			}
		}
		var err error
		buf, err = appendParquetNodeJSONAndDeclared(buf, node, slots, pos, declaredVals, cols, interner, convertScratch)
		if err != nil {
			return nil, nil, err
		}
	}
	buf = append(buf, '}')
	*jsonScratch = buf

	var id []byte
	if len(explicitID) > 0 {
		id = copyBytesIntoArena(idArena, ingestParquetIDArenaSize, explicitID)
	} else {
		id = w.nextGeneratedIDFromArena(idArena)
	}
	doc := copyBytesIntoArena(docArena, ingestParquetDocArenaSize, buf)
	return id, doc, nil
}

func appendParquetNodeJSONAndDeclared(
	dst []byte,
	n *parquetNode,
	slots [][]parquet.Value,
	pos []int,
	declaredVals []columnDeclaredValue,
	cols []ColumnStoreColumn,
	interner *columnDeclaredStringInterner,
	convertScratch *[]byte,
) ([]byte, error) {
	if n.firstSlot < 0 {
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		if n.kind == pqNodeGroup {
			return append(dst, '{', '}'), nil
		}
		return append(dst, "null"...), nil
	}
	s0 := slots[n.firstSlot]
	p0 := pos[n.firstSlot]
	if p0 >= len(s0) {
		if n.kind == pqNodeLeaf && n.declaredColIdx >= 0 {
			col := cols[n.declaredColIdx]
			if !col.Nullable {
				return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			declaredVals[n.declaredColIdx] = columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}
			return append(dst, "null"...), nil
		}
		if n.kind == pqNodeGroup {
			if err := markNullGroupDeclaredLeaves(n, declaredVals, cols); err != nil {
				return nil, err
			}
		} else if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return append(dst, "null"...), nil
	}
	v0 := s0[p0]
	if v0.DefinitionLevel() < n.defLevel {
		advanceParquetNullSubtree(n, pos)
		if n.kind == pqNodeLeaf && n.declaredColIdx >= 0 {
			col := cols[n.declaredColIdx]
			if !col.Nullable {
				return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			declaredVals[n.declaredColIdx] = columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}
			return append(dst, "null"...), nil
		}
		if n.kind == pqNodeGroup {
			if err := markNullGroupDeclaredLeaves(n, declaredVals, cols); err != nil {
				return nil, err
			}
		} else if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return append(dst, "null"...), nil
	}

	switch n.kind {
	case pqNodeLeaf:
		pos[n.slotIdx]++
		if v0.IsNull() {
			if n.declaredColIdx >= 0 {
				col := cols[n.declaredColIdx]
				if !col.Nullable {
					return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
				}
				declaredVals[n.declaredColIdx] = columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}
				return append(dst, "null"...), nil
			}
			if n.requiresNonNull {
				return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			return append(dst, "null"...), nil
		}
		if n.declaredColIdx >= 0 {
			col := cols[n.declaredColIdx]
			val, err := decodeParquetLeafToDeclaredValue(n, v0, col, interner, convertScratch)
			if err != nil {
				return nil, err
			}
			declaredVals[n.declaredColIdx] = val
			return appendColumnDeclaredValueJSON(dst, val), nil
		}
		return appendParquetLeafJSON(dst, n, v0)

	case pqNodeGroup:
		dst = append(dst, '{')
		for i, ch := range n.children {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, ch.quotedKey...)
			var err error
			dst, err = appendParquetNodeJSONAndDeclared(dst, ch, slots, pos, declaredVals, cols, interner, convertScratch)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil

	default:
		// Lists and maps cannot contain declared scalar columns (verified in plan).
		return appendParquetNodeJSON(dst, n, slots, pos)
	}
}

func extractParquetIDValue(node *parquetNode, slots [][]parquet.Value, pos []int, dst []byte) ([]byte, bool, error) {
	if node.firstSlot < 0 {
		return dst, false, nil
	}
	s0 := slots[node.firstSlot]
	p0 := pos[node.firstSlot]
	if p0 >= len(s0) {
		return dst, false, nil
	}
	v0 := s0[p0]
	if v0.DefinitionLevel() < node.defLevel {
		advanceParquetNullSubtree(node, pos)
		return dst, false, nil
	}
	if node.kind != pqNodeLeaf {
		// Advance cursors for nested _id (unsupported as scalar ID).
		_, _ = appendParquetNodeJSON(nil, node, slots, pos)
		return dst, false, errors.New("_id column must be a scalar type")
	}
	pos[node.slotIdx]++
	if v0.IsNull() {
		return dst, false, nil
	}
	dst = appendParquetLeafAsPlainString(dst, node, v0)
	if len(dst) == 0 {
		return dst, false, nil
	}
	return dst, true, nil
}

func advanceParquetNullSubtree(n *parquetNode, pos []int) {
	if n.firstSlot < 0 {
		return
	}
	for s := n.firstSlot; s <= n.lastSlot; s++ {
		pos[s]++
	}
}

func appendParquetNodeJSON(dst []byte, n *parquetNode, slots [][]parquet.Value, pos []int) ([]byte, error) {
	if n.firstSlot < 0 {
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		if n.kind == pqNodeGroup {
			return append(dst, '{', '}'), nil
		}
		return append(dst, "null"...), nil
	}
	s0 := slots[n.firstSlot]
	p0 := pos[n.firstSlot]
	if p0 >= len(s0) {
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return append(dst, "null"...), nil
	}
	v0 := s0[p0]
	if v0.DefinitionLevel() < n.defLevel {
		advanceParquetNullSubtree(n, pos)
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return append(dst, "null"...), nil
	}

	switch n.kind {
	case pqNodeLeaf:
		pos[n.slotIdx]++
		if v0.IsNull() {
			if n.requiresNonNull {
				return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
			}
			return append(dst, "null"...), nil
		}
		return appendParquetLeafJSON(dst, n, v0)

	case pqNodeGroup:
		dst = append(dst, '{')
		for i, ch := range n.children {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, ch.quotedKey...)
			var err error
			dst, err = appendParquetNodeJSON(dst, ch, slots, pos)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil

	case pqNodeList:
		if v0.DefinitionLevel() < n.elemRepDefLevel {
			advanceParquetNullSubtree(n, pos)
			return append(dst, '[', ']'), nil
		}
		dst = append(dst, '[')
		first := true
		for {
			if !first {
				dst = append(dst, ',')
			}
			first = false
			var err error
			dst, err = appendParquetNodeJSON(dst, n.elem, slots, pos)
			if err != nil {
				return nil, err
			}
			if pos[n.firstSlot] >= len(s0) || s0[pos[n.firstSlot]].RepetitionLevel() != n.elemRepLevel {
				break
			}
		}
		return append(dst, ']'), nil

	case pqNodeMap:
		if v0.DefinitionLevel() < n.entryRepDefLevel {
			advanceParquetNullSubtree(n, pos)
			return append(dst, '{', '}'), nil
		}
		dst = append(dst, '{')
		first := true
		for {
			if !first {
				dst = append(dst, ',')
			}
			first = false
			var err error
			dst, err = appendParquetMapKeyJSON(dst, n.mapKey, slots, pos)
			if err != nil {
				return nil, err
			}
			dst = append(dst, ':')
			if n.mapVal != nil {
				dst, err = appendParquetNodeJSON(dst, n.mapVal, slots, pos)
				if err != nil {
					return nil, err
				}
			} else {
				dst = append(dst, "null"...)
			}
			if pos[n.firstSlot] >= len(s0) || s0[pos[n.firstSlot]].RepetitionLevel() != n.entryRepLevel {
				break
			}
		}
		return append(dst, '}'), nil

	default:
		return append(dst, "null"...), nil
	}
}

func appendParquetMapKeyJSON(dst []byte, keyNode *parquetNode, slots [][]parquet.Value, pos []int) ([]byte, error) {
	if keyNode == nil || keyNode.firstSlot < 0 {
		return append(dst, `""`...), nil
	}
	s := slots[keyNode.firstSlot]
	p := pos[keyNode.firstSlot]
	if p >= len(s) {
		return append(dst, `""`...), nil
	}
	v := s[p]
	if v.DefinitionLevel() < keyNode.defLevel {
		advanceParquetNullSubtree(keyNode, pos)
		return append(dst, `""`...), nil
	}
	if keyNode.kind != pqNodeLeaf {
		tmp, err := appendParquetNodeJSON(nil, keyNode, slots, pos)
		if err != nil {
			return nil, err
		}
		return appendIngestJSONStringBytes(dst, tmp), nil
	}
	pos[keyNode.slotIdx]++
	if v.IsNull() {
		return append(dst, `""`...), nil
	}
	if (keyNode.physKind == parquet.ByteArray || keyNode.physKind == parquet.FixedLenByteArray) &&
		(keyNode.logical == pqLogString || keyNode.logical == pqLogJSON) {
		return appendIngestJSONStringBytes(dst, v.ByteArray()), nil
	}
	var stackBuf [64]byte
	keyStr := appendParquetLeafAsPlainString(stackBuf[:0], keyNode, v)
	return appendIngestJSONStringBytes(dst, keyStr), nil
}

func typedColumnSignedIntBounds(vt ColumnStoreValueType) (minVal, maxVal int64, bitSize int, ok bool) {
	switch vt {
	case ColumnStoreValueInt8:
		return math.MinInt8, math.MaxInt8, 8, true
	case ColumnStoreValueInt16:
		return math.MinInt16, math.MaxInt16, 16, true
	case ColumnStoreValueInt32:
		return math.MinInt32, math.MaxInt32, 32, true
	case ColumnStoreValueInt64:
		return math.MinInt64, math.MaxInt64, 64, true
	default:
		return 0, 0, 0, false
	}
}

func typedColumnUnsignedIntBounds(vt ColumnStoreValueType) (maxVal uint64, bitSize int, ok bool) {
	switch vt {
	case ColumnStoreValueUint8:
		return math.MaxUint8, 8, true
	case ColumnStoreValueUint16:
		return math.MaxUint16, 16, true
	case ColumnStoreValueUint32:
		return math.MaxUint32, 32, true
	case ColumnStoreValueUint64:
		return math.MaxUint64, 64, true
	default:
		return 0, 0, false
	}
}

func internParquetUTF8String(raw []byte, useDict bool, interner *columnDeclaredStringInterner) string {
	if len(raw) == 0 {
		return ""
	}
	if !utf8.Valid(raw) {
		norm := strings.ToValidUTF8(string(raw), "\ufffd")
		if useDict && interner != nil {
			return interner.intern([]byte(norm))
		}
		return norm
	}
	if useDict && interner != nil {
		return interner.intern(raw)
	}
	return string(raw)
}

func decodeParquetDeclaredSignedInt(n *parquetNode, v parquet.Value, minV, maxV int64, bitSize int) (int64, error) {
	var iv int64
	switch n.physKind {
	case parquet.Int32:
		if n.logical == pqLogDecimal {
			var err error
			iv, err = scaleParquetDecimalToInt64(int64(v.Int32()), n.decScale)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s decimal: %w", n.fullPath, n.colStoreType, err)
			}
		} else if n.logical == pqLogUnsignedInt {
			iv = int64(uint32(v.Int32()))
		} else {
			iv = int64(v.Int32())
		}
	case parquet.Int64:
		if n.logical == pqLogDecimal {
			var err error
			iv, err = scaleParquetDecimalToInt64(v.Int64(), n.decScale)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s decimal: %w", n.fullPath, n.colStoreType, err)
			}
		} else if n.logical == pqLogUnsignedInt {
			u := v.Uint64()
			if u > uint64(maxV) {
				return 0, fmt.Errorf("column %q uint64 %d overflows %s", n.fullPath, u, n.colStoreType)
			}
			iv = int64(u)
		} else {
			iv = v.Int64()
		}
	case parquet.Int96:
		var err error
		iv, err = parquetInt96ToUnixNano(v.Int96())
		if err != nil {
			return 0, fmt.Errorf("column %q %w", n.fullPath, err)
		}
	case parquet.ByteArray, parquet.FixedLenByteArray:
		if n.logical == pqLogDecimal {
			var stackBuf [64]byte
			decBuf := appendParquetDecimalBytes(stackBuf[:0], v.ByteArray(), n.decScale)
			var err error
			iv, err = parseExactDecimalInt64(decBuf)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s decimal: %w", n.fullPath, n.colStoreType, err)
			}
		} else if n.logical == pqLogString {
			var err error
			iv, err = strconv.ParseInt(strings.TrimSpace(string(v.ByteArray())), 10, bitSize)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s %q: %w", n.fullPath, n.colStoreType, string(v.ByteArray()), err)
			}
		} else {
			return 0, fmt.Errorf("column %q expects %s, got parquet %v", n.fullPath, n.colStoreType, n.physKind)
		}
	default:
		return 0, fmt.Errorf("column %q expects %s, got parquet %v", n.fullPath, n.colStoreType, n.physKind)
	}
	if iv < minV || iv > maxV {
		return 0, fmt.Errorf("column %q value %d overflows %s", n.fullPath, iv, n.colStoreType)
	}
	return iv, nil
}

func decodeParquetDeclaredUnsignedInt(n *parquetNode, v parquet.Value, maxU uint64, bitSize int) (uint64, error) {
	var uv uint64
	switch n.physKind {
	case parquet.Int32:
		if n.logical == pqLogDecimal {
			var err error
			uv, err = scaleParquetDecimalToUint64(int64(v.Int32()), n.decScale)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s decimal: %w", n.fullPath, n.colStoreType, err)
			}
		} else if n.logical == pqLogUnsignedInt {
			uv = uint64(uint32(v.Int32()))
		} else {
			i := v.Int32()
			if i < 0 {
				return 0, fmt.Errorf("column %q negative value %d for %s", n.fullPath, i, n.colStoreType)
			}
			uv = uint64(i)
		}
	case parquet.Int64:
		if n.logical == pqLogDecimal {
			var err error
			uv, err = scaleParquetDecimalToUint64(v.Int64(), n.decScale)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s decimal: %w", n.fullPath, n.colStoreType, err)
			}
		} else if n.logical == pqLogUnsignedInt {
			uv = v.Uint64()
		} else {
			i := v.Int64()
			if i < 0 {
				return 0, fmt.Errorf("column %q negative value %d for %s", n.fullPath, i, n.colStoreType)
			}
			uv = uint64(i)
		}
	case parquet.Int96:
		ns, err := parquetInt96ToUnixNano(v.Int96())
		if err != nil {
			return 0, fmt.Errorf("column %q %w", n.fullPath, err)
		}
		if ns < 0 {
			return 0, fmt.Errorf("column %q negative INT96 timestamp %d for %s", n.fullPath, ns, n.colStoreType)
		}
		uv = uint64(ns)
	case parquet.ByteArray, parquet.FixedLenByteArray:
		if n.logical == pqLogDecimal {
			var stackBuf [64]byte
			decBuf := appendParquetDecimalBytes(stackBuf[:0], v.ByteArray(), n.decScale)
			var err error
			uv, err = parseExactDecimalUint64(decBuf)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s decimal: %w", n.fullPath, n.colStoreType, err)
			}
		} else if n.logical == pqLogString {
			var err error
			uv, err = strconv.ParseUint(strings.TrimSpace(string(v.ByteArray())), 10, bitSize)
			if err != nil {
				return 0, fmt.Errorf("column %q invalid %s %q: %w", n.fullPath, n.colStoreType, string(v.ByteArray()), err)
			}
		} else {
			return 0, fmt.Errorf("column %q expects %s, got parquet %v", n.fullPath, n.colStoreType, n.physKind)
		}
	default:
		return 0, fmt.Errorf("column %q expects %s, got parquet %v", n.fullPath, n.colStoreType, n.physKind)
	}
	if uv > maxU {
		return 0, fmt.Errorf("column %q value %d overflows %s", n.fullPath, uv, n.colStoreType)
	}
	return uv, nil
}

func decodeParquetDeclaredFloat(n *parquetNode, v parquet.Value, nullable bool, isFloat32 bool) (float64, bool, error) {
	var scratchBuf [64]byte
	scratch := scratchBuf[:0]
	f, err := decodeParquetLeafToFloat64(n, v, n.fullPath, true, &scratch)
	if err != nil {
		return 0, false, err
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		if nullable {
			return 0, true, nil
		}
		return 0, false, fmt.Errorf("column %q non-finite float in NOT NULL %s column", n.fullPath, n.colStoreType)
	}
	if isFloat32 {
		f32 := float32(f)
		if math.IsNaN(float64(f32)) || math.IsInf(float64(f32), 0) {
			return 0, false, fmt.Errorf("column %q value %g overflows float32", n.fullPath, f)
		}
		f = float64(f32)
	}
	return f, false, nil
}

func decodeParquetDeclaredBool(n *parquetNode, v parquet.Value) (bool, error) {
	switch n.physKind {
	case parquet.Boolean:
		return v.Boolean(), nil
	case parquet.ByteArray, parquet.FixedLenByteArray:
		if n.logical == pqLogString {
			if b, ok := parseIngestBool(string(v.ByteArray())); ok {
				return b, nil
			}
		}
		return false, fmt.Errorf("column %q invalid bool %q", n.fullPath, string(v.ByteArray()))
	default:
		return false, fmt.Errorf("column %q expects bool, got parquet %v", n.fullPath, n.physKind)
	}
}

func decodeParquetLeafToDeclaredValue(
	n *parquetNode,
	v parquet.Value,
	col ColumnStoreColumn,
	interner *columnDeclaredStringInterner,
	scratch *[]byte,
) (columnDeclaredValue, error) {
	if n.logical == pqLogNull {
		if !col.Nullable {
			return columnDeclaredValue{}, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}, nil
	}
	if minV, maxV, bitSize, ok := typedColumnSignedIntBounds(col.ValueType); ok {
		iv, err := decodeParquetDeclaredSignedInt(n, v, minV, maxV, bitSize)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		out := columnDeclaredValue{Type: col.ValueType, Present: true}
		switch col.ValueType {
		case ColumnStoreValueInt8:
			out.Int8 = int8(iv)
		case ColumnStoreValueInt16:
			out.Int16 = int16(iv)
		case ColumnStoreValueInt32:
			out.Int32 = int32(iv)
		case ColumnStoreValueInt64:
			out.Int64 = iv
		}
		return out, nil
	}
	if maxU, bitSize, ok := typedColumnUnsignedIntBounds(col.ValueType); ok {
		uv, err := decodeParquetDeclaredUnsignedInt(n, v, maxU, bitSize)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		out := columnDeclaredValue{Type: col.ValueType, Present: true}
		switch col.ValueType {
		case ColumnStoreValueUint8:
			out.Uint8 = uint8(uv)
		case ColumnStoreValueUint16:
			out.Uint16 = uint16(uv)
		case ColumnStoreValueUint32:
			out.Uint32 = uint32(uv)
		case ColumnStoreValueUint64:
			out.Uint64 = uv
		}
		return out, nil
	}
	switch col.ValueType {
	case ColumnStoreValueFloat32, ColumnStoreValueDouble:
		isF32 := col.ValueType == ColumnStoreValueFloat32
		f, isNull, err := decodeParquetDeclaredFloat(n, v, col.Nullable, isF32)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		if isNull {
			return columnDeclaredValue{Type: col.ValueType, Present: true, Null: true}, nil
		}
		if isF32 {
			return columnDeclaredValue{Type: ColumnStoreValueFloat32, Present: true, Float32: float32(f)}, nil
		}
		return columnDeclaredValue{Type: ColumnStoreValueDouble, Present: true, Double: f}, nil

	case ColumnStoreValueBool:
		b, err := decodeParquetDeclaredBool(n, v)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		return columnDeclaredValue{Type: ColumnStoreValueBool, Present: true, Bool: b}, nil

	case ColumnStoreValueBytes:
		switch n.physKind {
		case parquet.ByteArray, parquet.FixedLenByteArray:
			raw := v.ByteArray()
			cp := make([]byte, len(raw))
			copy(cp, raw)
			return columnDeclaredValue{Type: ColumnStoreValueBytes, Present: true, Bytes: cp}, nil
		default:
			return columnDeclaredValue{}, fmt.Errorf("column %q expects bytes, got parquet %v", n.fullPath, n.physKind)
		}

	case ColumnStoreValueString:
		switch n.physKind {
		case parquet.ByteArray, parquet.FixedLenByteArray:
			raw := v.ByteArray()
			switch n.logical {
			case pqLogString, pqLogJSON:
				s := internParquetUTF8String(raw, col.Dictionary, interner)
				return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: s}, nil
			case pqLogUUID:
				if len(raw) == 16 {
					var ubuf [36]byte
					formatParquetUUID(&ubuf, raw)
					s := internParquetUTF8String(ubuf[:], col.Dictionary, interner)
					return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: s}, nil
				}
				buf := appendParquetBase64Raw((*scratch)[:0], raw)
				*scratch = buf
				return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: internParquetUTF8String(buf, col.Dictionary, interner)}, nil
			case pqLogDecimal:
				buf := appendParquetDecimalBytes((*scratch)[:0], raw, n.decScale)
				*scratch = buf
				return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: internParquetUTF8String(buf, col.Dictionary, interner)}, nil
			default:
				buf := appendParquetBase64Raw((*scratch)[:0], raw)
				*scratch = buf
				return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: internParquetUTF8String(buf, col.Dictionary, interner)}, nil
			}
		case parquet.Int32:
			i32 := v.Int32()
			var buf []byte
			switch n.logical {
			case pqLogDate:
				t := time.Unix(int64(i32)*86400, 0).UTC()
				buf = t.AppendFormat((*scratch)[:0], "2006-01-02")
			case pqLogTime:
				buf = appendParquetTimeOfDay((*scratch)[:0], int64(i32), n.tsUnit)
			case pqLogDecimal:
				buf = appendParquetDecimalInt64((*scratch)[:0], int64(i32), n.decScale)
			default:
				return columnDeclaredValue{}, fmt.Errorf("column %q expects string, got parquet %v", n.fullPath, n.physKind)
			}
			*scratch = buf
			return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: internParquetUTF8String(buf, col.Dictionary, interner)}, nil
		case parquet.Int64:
			i64 := v.Int64()
			var buf []byte
			switch n.logical {
			case pqLogTimestamp:
				t := parquetTimestampToTime(i64, n.tsUnit)
				buf = t.AppendFormat((*scratch)[:0], time.RFC3339Nano)
			case pqLogTime:
				buf = appendParquetTimeOfDay((*scratch)[:0], i64, n.tsUnit)
			case pqLogDecimal:
				buf = appendParquetDecimalInt64((*scratch)[:0], i64, n.decScale)
			default:
				return columnDeclaredValue{}, fmt.Errorf("column %q expects string, got parquet %v", n.fullPath, n.physKind)
			}
			*scratch = buf
			return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: internParquetUTF8String(buf, col.Dictionary, interner)}, nil
		case parquet.Int96:
			t := parquetInt96ToTime(v.Int96())
			buf := t.AppendFormat((*scratch)[:0], time.RFC3339Nano)
			*scratch = buf
			return columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: internParquetUTF8String(buf, col.Dictionary, interner)}, nil
		default:
			return columnDeclaredValue{}, fmt.Errorf("column %q expects string, got parquet %v", n.fullPath, n.physKind)
		}
	default:
		return columnDeclaredValue{}, fmt.Errorf("column %q unsupported declared type %s", n.fullPath, col.ValueType)
	}
}

func appendColumnDeclaredValueJSON(dst []byte, val columnDeclaredValue) []byte {
	if !val.Present || val.Null {
		return append(dst, "null"...)
	}
	switch val.Type {
	case ColumnStoreValueInt8:
		return strconv.AppendInt(dst, int64(val.Int8), 10)
	case ColumnStoreValueInt16:
		return strconv.AppendInt(dst, int64(val.Int16), 10)
	case ColumnStoreValueInt32:
		return strconv.AppendInt(dst, int64(val.Int32), 10)
	case ColumnStoreValueInt64:
		return strconv.AppendInt(dst, val.Int64, 10)
	case ColumnStoreValueUint8:
		return strconv.AppendUint(dst, uint64(val.Uint8), 10)
	case ColumnStoreValueUint16:
		return strconv.AppendUint(dst, uint64(val.Uint16), 10)
	case ColumnStoreValueUint32:
		return strconv.AppendUint(dst, uint64(val.Uint32), 10)
	case ColumnStoreValueUint64:
		return strconv.AppendUint(dst, val.Uint64, 10)
	case ColumnStoreValueFloat32:
		return strconv.AppendFloat(dst, float64(val.Float32), 'g', -1, 32)
	case ColumnStoreValueDouble:
		return strconv.AppendFloat(dst, val.Double, 'g', -1, 64)
	case ColumnStoreValueBool:
		if val.Bool {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case ColumnStoreValueBytes:
		return appendParquetJSONByteArray(dst, val.Bytes)
	case ColumnStoreValueString:
		return appendIngestJSONString(dst, val.String)
	default:
		return append(dst, "null"...)
	}
}

func appendParquetDeclaredLeafJSON(dst []byte, n *parquetNode, v parquet.Value) ([]byte, error) {
	if minV, maxV, bitSize, ok := typedColumnSignedIntBounds(n.colStoreType); ok {
		iv, err := decodeParquetDeclaredSignedInt(n, v, minV, maxV, bitSize)
		if err != nil {
			return nil, err
		}
		return strconv.AppendInt(dst, iv, 10), nil
	}

	if maxU, bitSize, ok := typedColumnUnsignedIntBounds(n.colStoreType); ok {
		uv, err := decodeParquetDeclaredUnsignedInt(n, v, maxU, bitSize)
		if err != nil {
			return nil, err
		}
		return strconv.AppendUint(dst, uv, 10), nil
	}

	switch n.colStoreType {
	case ColumnStoreValueFloat32, ColumnStoreValueDouble:
		isF32 := n.colStoreType == ColumnStoreValueFloat32
		f, isNull, err := decodeParquetDeclaredFloat(n, v, n.colStoreNullable, isF32)
		if err != nil {
			return nil, err
		}
		if isNull {
			return append(dst, "null"...), nil
		}
		bitSize := 64
		if isF32 {
			bitSize = 32
		}
		return strconv.AppendFloat(dst, f, 'g', -1, bitSize), nil

	case ColumnStoreValueBool:
		b, err := decodeParquetDeclaredBool(n, v)
		if err != nil {
			return nil, err
		}
		if b {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil

	case ColumnStoreValueBytes:
		switch n.physKind {
		case parquet.ByteArray, parquet.FixedLenByteArray:
			return appendParquetJSONByteArray(dst, v.ByteArray()), nil
		default:
			return nil, fmt.Errorf("column %q expects bytes, got parquet %v", n.fullPath, n.physKind)
		}

	case ColumnStoreValueString:
		switch n.physKind {
		case parquet.ByteArray, parquet.FixedLenByteArray:
			raw := v.ByteArray()
			switch n.logical {
			case pqLogString, pqLogJSON:
				return appendIngestJSONStringBytes(dst, raw), nil
			case pqLogUUID:
				if len(raw) == 16 {
					var ubuf [36]byte
					formatParquetUUID(&ubuf, raw)
					dst = append(dst, '"')
					dst = append(dst, ubuf[:]...)
					return append(dst, '"'), nil
				}
				return appendParquetBase64JSONString(dst, raw), nil
			case pqLogDecimal:
				dst = append(dst, '"')
				dst = appendParquetDecimalBytes(dst, raw, n.decScale)
				return append(dst, '"'), nil
			default:
				return appendParquetBase64JSONString(dst, raw), nil
			}
		case parquet.Int32:
			i32 := v.Int32()
			switch n.logical {
			case pqLogDate:
				t := time.Unix(int64(i32)*86400, 0).UTC()
				dst = append(dst, '"')
				dst = t.AppendFormat(dst, "2006-01-02")
				return append(dst, '"'), nil
			case pqLogTime:
				dst = append(dst, '"')
				dst = appendParquetTimeOfDay(dst, int64(i32), n.tsUnit)
				return append(dst, '"'), nil
			case pqLogDecimal:
				dst = append(dst, '"')
				dst = appendParquetDecimalInt64(dst, int64(i32), n.decScale)
				return append(dst, '"'), nil
			default:
				return nil, fmt.Errorf("column %q expects string, got parquet %v", n.fullPath, n.physKind)
			}
		case parquet.Int64:
			i64 := v.Int64()
			switch n.logical {
			case pqLogTimestamp:
				t := parquetTimestampToTime(i64, n.tsUnit)
				dst = append(dst, '"')
				dst = t.AppendFormat(dst, time.RFC3339Nano)
				return append(dst, '"'), nil
			case pqLogTime:
				dst = append(dst, '"')
				dst = appendParquetTimeOfDay(dst, i64, n.tsUnit)
				return append(dst, '"'), nil
			case pqLogDecimal:
				dst = append(dst, '"')
				dst = appendParquetDecimalInt64(dst, i64, n.decScale)
				return append(dst, '"'), nil
			default:
				return nil, fmt.Errorf("column %q expects string, got parquet %v", n.fullPath, n.physKind)
			}
		case parquet.Int96:
			t := parquetInt96ToTime(v.Int96())
			dst = append(dst, '"')
			dst = t.AppendFormat(dst, time.RFC3339Nano)
			return append(dst, '"'), nil
		default:
			return nil, fmt.Errorf("column %q expects string, got parquet %v", n.fullPath, n.physKind)
		}
	}
	return nil, nil
}

func appendParquetLeafJSON(dst []byte, n *parquetNode, v parquet.Value) ([]byte, error) {
	if n.logical == pqLogNull {
		if n.requiresNonNull {
			return nil, fmt.Errorf("column %q is NOT NULL", n.fullPath)
		}
		return append(dst, "null"...), nil
	}
	if n.colStoreType != "" {
		out, err := appendParquetDeclaredLeafJSON(dst, n, v)
		if err != nil {
			return nil, err
		}
		if out != nil {
			return out, nil
		}
	}
	switch n.physKind {
	case parquet.Boolean:
		if v.Boolean() {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil

	case parquet.Int32:
		i32 := v.Int32()
		switch n.logical {
		case pqLogDate:
			t := time.Unix(int64(i32)*86400, 0).UTC()
			dst = append(dst, '"')
			dst = t.AppendFormat(dst, "2006-01-02")
			return append(dst, '"'), nil
		case pqLogTime:
			dst = append(dst, '"')
			dst = appendParquetTimeOfDay(dst, int64(i32), n.tsUnit)
			return append(dst, '"'), nil
		case pqLogDecimal:
			return appendParquetDecimalInt64(dst, int64(i32), n.decScale), nil
		case pqLogUnsignedInt:
			return strconv.AppendUint(dst, uint64(uint32(i32)), 10), nil
		default:
			return strconv.AppendInt(dst, int64(i32), 10), nil
		}

	case parquet.Int64:
		i64 := v.Int64()
		switch n.logical {
		case pqLogTimestamp:
			t := parquetTimestampToTime(i64, n.tsUnit)
			dst = append(dst, '"')
			dst = t.AppendFormat(dst, time.RFC3339Nano)
			return append(dst, '"'), nil
		case pqLogTime:
			dst = append(dst, '"')
			dst = appendParquetTimeOfDay(dst, i64, n.tsUnit)
			return append(dst, '"'), nil
		case pqLogDecimal:
			return appendParquetDecimalInt64(dst, i64, n.decScale), nil
		case pqLogUnsignedInt:
			return strconv.AppendUint(dst, v.Uint64(), 10), nil
		default:
			return strconv.AppendInt(dst, i64, 10), nil
		}

	case parquet.Int96:
		t := parquetInt96ToTime(v.Int96())
		dst = append(dst, '"')
		dst = t.AppendFormat(dst, time.RFC3339Nano)
		return append(dst, '"'), nil

	case parquet.Float:
		f := float64(v.Float())
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return append(dst, "null"...), nil
		}
		return strconv.AppendFloat(dst, f, 'g', -1, 32), nil

	case parquet.Double:
		f := v.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return append(dst, "null"...), nil
		}
		return strconv.AppendFloat(dst, f, 'g', -1, 64), nil

	case parquet.ByteArray, parquet.FixedLenByteArray:
		raw := v.ByteArray()
		switch n.logical {
		case pqLogString:
			return appendIngestJSONStringBytes(dst, raw), nil
		case pqLogJSON:
			trimmed := bytes.TrimSpace(raw)
			if len(trimmed) > 0 && json.Valid(trimmed) {
				return append(dst, trimmed...), nil
			}
			return appendIngestJSONStringBytes(dst, raw), nil
		case pqLogUUID:
			if len(raw) == 16 {
				var ubuf [36]byte
				formatParquetUUID(&ubuf, raw)
				dst = append(dst, '"')
				dst = append(dst, ubuf[:]...)
				return append(dst, '"'), nil
			}
			return appendParquetBase64JSONString(dst, raw), nil
		case pqLogDecimal:
			return appendParquetDecimalBytes(dst, raw, n.decScale), nil
		case pqLogFloat16:
			f := float64(decodeParquetFloat16(raw))
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return append(dst, "null"...), nil
			}
			return strconv.AppendFloat(dst, f, 'g', -1, 32), nil
		default:
			// Raw binary BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY without a string
			// logical annotation always uses injective base64 encoding as a JSON
			// string regardless of UTF-8 validity (consistent with _id derivation).
			return appendParquetBase64JSONString(dst, raw), nil
		}

	default:
		return append(dst, "null"...), nil
	}
}

func appendParquetLeafAsPlainString(dst []byte, n *parquetNode, v parquet.Value) []byte {
	switch n.physKind {
	case parquet.Boolean:
		if v.Boolean() {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case parquet.Int32:
		i32 := v.Int32()
		switch n.logical {
		case pqLogDate:
			return time.Unix(int64(i32)*86400, 0).UTC().AppendFormat(dst, "2006-01-02")
		case pqLogTime:
			return appendParquetTimeOfDay(dst, int64(i32), n.tsUnit)
		case pqLogDecimal:
			return appendParquetDecimalInt64(dst, int64(i32), n.decScale)
		case pqLogUnsignedInt:
			return strconv.AppendUint(dst, uint64(uint32(i32)), 10)
		default:
			return strconv.AppendInt(dst, int64(i32), 10)
		}
	case parquet.Int64:
		i64 := v.Int64()
		switch n.logical {
		case pqLogTimestamp:
			return parquetTimestampToTime(i64, n.tsUnit).AppendFormat(dst, time.RFC3339Nano)
		case pqLogTime:
			return appendParquetTimeOfDay(dst, i64, n.tsUnit)
		case pqLogDecimal:
			return appendParquetDecimalInt64(dst, i64, n.decScale)
		case pqLogUnsignedInt:
			return strconv.AppendUint(dst, v.Uint64(), 10)
		default:
			return strconv.AppendInt(dst, i64, 10)
		}
	case parquet.Int96:
		return parquetInt96ToTime(v.Int96()).AppendFormat(dst, time.RFC3339Nano)
	case parquet.Float:
		return strconv.AppendFloat(dst, float64(v.Float()), 'g', -1, 32)
	case parquet.Double:
		return strconv.AppendFloat(dst, v.Double(), 'g', -1, 64)
	case parquet.ByteArray, parquet.FixedLenByteArray:
		raw := v.ByteArray()
		switch n.logical {
		case pqLogUUID:
			if len(raw) == 16 {
				var ubuf [36]byte
				formatParquetUUID(&ubuf, raw)
				return append(dst, ubuf[:]...)
			}
			return appendParquetBase64Raw(dst, raw)
		case pqLogDecimal:
			return appendParquetDecimalBytes(dst, raw, n.decScale)
		case pqLogFloat16:
			return strconv.AppendFloat(dst, float64(decodeParquetFloat16(raw)), 'g', -1, 32)
		case pqLogString, pqLogJSON:
			return append(dst, raw...)
		default:
			// Always base64-encode unannotated raw binary values so distinct
			// byte sequences (e.g. 0xff vs "/w==") never collide and always match
			// appendParquetLeafJSON.
			return appendParquetBase64Raw(dst, raw)
		}
	default:
		return dst
	}
}

func appendParquetBase64JSONString(dst, raw []byte) []byte {
	encLen := base64.StdEncoding.EncodedLen(len(raw))
	dst = slices.Grow(dst, encLen+2)
	dst = append(dst, '"')
	start := len(dst)
	dst = dst[:start+encLen]
	base64.StdEncoding.Encode(dst[start:start+encLen], raw)
	return append(dst, '"')
}

func appendParquetBase64Raw(dst, raw []byte) []byte {
	encLen := base64.StdEncoding.EncodedLen(len(raw))
	dst = slices.Grow(dst, encLen)
	start := len(dst)
	dst = dst[:start+encLen]
	base64.StdEncoding.Encode(dst[start:start+encLen], raw)
	return dst
}

func appendParquetJSONByteArray(dst, raw []byte) []byte {
	dst = append(dst, '[')
	for i, b := range raw {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = strconv.AppendUint(dst, uint64(b), 10)
	}
	return append(dst, ']')
}

func parquetTimestampToTime(raw int64, unit parquetTSUnit) time.Time {
	switch unit {
	case pqTSMillis:
		return time.UnixMilli(raw).UTC()
	case pqTSNanos:
		return time.Unix(0, raw).UTC()
	default:
		return time.UnixMicro(raw).UTC()
	}
}

func parquetInt96ToTime(i96 deprecated.Int96) time.Time {
	nanosOfDay := uint64(i96[0]) | (uint64(i96[1]) << 32)
	julianDay := int64(i96[2])
	const julianUnixEpoch = 2440588
	sec := (julianDay - julianUnixEpoch) * 86400
	sec += int64(nanosOfDay / 1_000_000_000)
	nsec := int64(nanosOfDay % 1_000_000_000)
	return time.Unix(sec, nsec).UTC()
}

func parquetInt96ToUnixNano(i96 deprecated.Int96) (int64, error) {
	nanosOfDay := uint64(i96[0]) | (uint64(i96[1]) << 32)
	julianDay := int64(i96[2])
	const julianUnixEpoch = 2440588
	days := julianDay - julianUnixEpoch
	// Valid int64 unix nanoseconds span approx ±292.47 years (±106751.99 days).
	const maxDays = 106752
	if days < -maxDays || days > maxDays {
		return 0, fmt.Errorf("INT96 timestamp (julianDay=%d) overflows int64 unix nanoseconds", julianDay)
	}
	extraSec := nanosOfDay / 1_000_000_000
	if extraSec > math.MaxInt64/2 {
		return 0, fmt.Errorf("INT96 timestamp (nanosOfDay=%d) overflows int64 unix nanoseconds", nanosOfDay)
	}
	sec := days*86400 + int64(extraSec)
	nsec := int64(nanosOfDay % 1_000_000_000)
	const (
		minSec = math.MinInt64 / 1_000_000_000 // -9223372036
		minRem = math.MinInt64 % 1_000_000_000 // -854775808
		maxSec = math.MaxInt64 / 1_000_000_000 //  9223372036
		maxRem = math.MaxInt64 % 1_000_000_000 //  854775807
	)
	if sec > maxSec || (sec == maxSec && nsec > maxRem) {
		return 0, fmt.Errorf("INT96 timestamp (sec=%d, nsec=%d) overflows int64 unix nanoseconds", sec, nsec)
	}
	if sec < minSec-1 || (sec == minSec-1 && nsec < 1_000_000_000+minRem) {
		return 0, fmt.Errorf("INT96 timestamp (sec=%d, nsec=%d) underflows int64 unix nanoseconds", sec, nsec)
	}
	if sec == minSec-1 {
		return minSec*1_000_000_000 + (nsec - 1_000_000_000), nil
	}
	return sec*1_000_000_000 + nsec, nil
}

func appendParquetTimeOfDay(dst []byte, raw int64, unit parquetTSUnit) []byte {
	var totalNanos int64
	switch unit {
	case pqTSMillis:
		totalNanos = raw * 1_000_000
	case pqTSMicros:
		totalNanos = raw * 1_000
	default:
		totalNanos = raw
	}
	if totalNanos < 0 {
		totalNanos = 0
	}
	hours := totalNanos / int64(time.Hour)
	rem := totalNanos % int64(time.Hour)
	mins := rem / int64(time.Minute)
	rem %= int64(time.Minute)
	secs := rem / int64(time.Second)
	nanos := rem % int64(time.Second)

	dst = appendTwoDigits(dst, int(hours))
	dst = append(dst, ':')
	dst = appendTwoDigits(dst, int(mins))
	dst = append(dst, ':')
	dst = appendTwoDigits(dst, int(secs))
	if nanos > 0 {
		var frac [9]byte
		v := nanos
		for i := 8; i >= 0; i-- {
			frac[i] = byte('0' + v%10)
			v /= 10
		}
		end := 9
		for end > 0 && frac[end-1] == '0' {
			end--
		}
		dst = append(dst, '.')
		dst = append(dst, frac[:end]...)
	}
	return dst
}

func appendTwoDigits(dst []byte, v int) []byte {
	if v < 0 {
		v = 0
	}
	if v < 10 {
		return append(dst, '0', byte('0'+v))
	}
	return strconv.AppendInt(dst, int64(v), 10)
}

func formatParquetUUID(out *[36]byte, raw []byte) {
	const hexDigits = "0123456789abcdef"
	pos := 0
	for i := 0; i < 16; i++ {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[pos] = '-'
			pos++
		}
		b := raw[i]
		out[pos] = hexDigits[b>>4]
		out[pos+1] = hexDigits[b&0x0f]
		pos += 2
	}
}

func appendParquetDecimalInt64(dst []byte, unscaled int64, scale int32) []byte {
	var mag uint64
	if unscaled < 0 {
		dst = append(dst, '-')
		mag = uint64(-unscaled)
	} else {
		mag = uint64(unscaled)
	}
	var tmp [24]byte
	digits := strconv.AppendUint(tmp[:0], mag, 10)
	return appendDecimalDigits(dst, digits, scale)
}

func appendParquetDecimalBytes(dst, raw []byte, scale int32) []byte {
	if len(raw) == 0 {
		return append(dst, '0')
	}
	neg := (raw[0] & 0x80) != 0
	if len(raw) <= 8 {
		var u uint64
		if neg {
			u = ^uint64(0)
		}
		for _, b := range raw {
			u = (u << 8) | uint64(b)
		}
		return appendParquetDecimalInt64(dst, int64(u), scale)
	}
	var bi big.Int
	if neg {
		dst = append(dst, '-')
		// Two's complement magnitude: invert bytes and add 1.
		inv := make([]byte, len(raw))
		carry := uint16(1)
		for i := len(raw) - 1; i >= 0; i-- {
			sum := uint16(^raw[i]) + carry
			inv[i] = byte(sum)
			carry = sum >> 8
		}
		bi.SetBytes(inv)
	} else {
		bi.SetBytes(raw)
	}
	digits := bi.Append(nil, 10)
	return appendDecimalDigits(dst, digits, scale)
}

func appendDecimalDigits(dst, digits []byte, scale int32) []byte {
	if scale <= 0 {
		dst = append(dst, digits...)
		for i := int32(0); i < -scale; i++ {
			dst = append(dst, '0')
		}
		return dst
	}
	sc := int(scale)
	if sc >= len(digits) {
		dst = append(dst, '0', '.')
		for i := 0; i < sc-len(digits); i++ {
			dst = append(dst, '0')
		}
		return append(dst, digits...)
	}
	split := len(digits) - sc
	dst = append(dst, digits[:split]...)
	dst = append(dst, '.')
	return append(dst, digits[split:]...)
}

func decodeParquetFloat16(b []byte) float32 {
	if len(b) < 2 {
		return 0
	}
	bits := binary.LittleEndian.Uint16(b)
	sign := uint32(bits>>15) << 31
	exp := uint32((bits >> 10) & 0x1f)
	frac := uint32(bits & 0x3ff)
	switch exp {
	case 0:
		if frac == 0 {
			return math.Float32frombits(sign)
		}
		f := float32(math.Ldexp(float64(frac)/1024.0, -14))
		if sign != 0 {
			return -f
		}
		return f
	case 0x1f:
		if frac == 0 {
			return math.Float32frombits(sign | (0xff << 23))
		}
		return math.Float32frombits(sign | (0xff << 23) | (frac << 13) | 1)
	default:
		return math.Float32frombits(sign | ((exp + 112) << 23) | (frac << 13))
	}
}

var parquetPow10Int64 = [19]int64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
	10_000_000_000,
	100_000_000_000,
	1_000_000_000_000,
	10_000_000_000_000,
	100_000_000_000_000,
	1_000_000_000_000_000,
	10_000_000_000_000_000,
	100_000_000_000_000_000,
	1_000_000_000_000_000_000,
}

var parquetPow10Uint64 = [20]uint64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
	10_000_000_000,
	100_000_000_000,
	1_000_000_000_000,
	10_000_000_000_000,
	100_000_000_000_000,
	1_000_000_000_000_000,
	10_000_000_000_000_000,
	100_000_000_000_000_000,
	1_000_000_000_000_000_000,
	10_000_000_000_000_000_000,
}

func scaleParquetDecimalToInt64(unscaled int64, scale int32) (int64, error) {
	if scale == 0 || unscaled == 0 {
		return unscaled, nil
	}
	if scale > 0 {
		if int(scale) >= len(parquetPow10Int64) {
			return 0, fmt.Errorf("fractional decimal (scale=%d) cannot be represented as int64", scale)
		}
		div := parquetPow10Int64[scale]
		if unscaled%div != 0 {
			return 0, fmt.Errorf("fractional decimal (unscaled=%d, scale=%d) cannot be represented as int64", unscaled, scale)
		}
		return unscaled / div, nil
	}
	val := unscaled
	for i := int32(0); i < -scale; i++ {
		if val > math.MaxInt64/10 || val < math.MinInt64/10 {
			return 0, fmt.Errorf("decimal (unscaled=%d, scale=%d) overflows int64", unscaled, scale)
		}
		val *= 10
	}
	return val, nil
}

func scaleParquetDecimalToUint64(unscaled int64, scale int32) (uint64, error) {
	if unscaled < 0 {
		return 0, fmt.Errorf("negative decimal (unscaled=%d, scale=%d) for uint64", unscaled, scale)
	}
	if scale == 0 || unscaled == 0 {
		return uint64(unscaled), nil
	}
	u := uint64(unscaled)
	if scale > 0 {
		if int(scale) >= len(parquetPow10Uint64) {
			return 0, fmt.Errorf("fractional decimal (scale=%d) cannot be represented as uint64", scale)
		}
		div := parquetPow10Uint64[scale]
		if u%div != 0 {
			return 0, fmt.Errorf("fractional decimal (unscaled=%d, scale=%d) cannot be represented as uint64", unscaled, scale)
		}
		return u / div, nil
	}
	for i := int32(0); i < -scale; i++ {
		if u > math.MaxUint64/10 {
			return 0, fmt.Errorf("decimal (unscaled=%d, scale=%d) overflows uint64", unscaled, scale)
		}
		u *= 10
	}
	return u, nil
}

func parseExactDecimalInt64(s []byte) (int64, error) {
	if dot := bytes.IndexByte(s, '.'); dot >= 0 {
		for _, ch := range s[dot+1:] {
			if ch != '0' {
				return 0, fmt.Errorf("fractional decimal %q cannot be represented as int64", string(s))
			}
		}
		s = s[:dot]
	}
	return strconv.ParseInt(string(s), 10, 64)
}

func parseExactDecimalUint64(s []byte) (uint64, error) {
	if dot := bytes.IndexByte(s, '.'); dot >= 0 {
		for _, ch := range s[dot+1:] {
			if ch != '0' {
				return 0, fmt.Errorf("fractional decimal %q cannot be represented as uint64", string(s))
			}
		}
		s = s[:dot]
	}
	return strconv.ParseUint(string(s), 10, 64)
}
