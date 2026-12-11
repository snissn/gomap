package collections

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/buger/jsonparser"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/workstats"
	"github.com/tidwall/gjson"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type prepRowInsertMode uint8

const (
	prepRowInsertModeSemanticStream prepRowInsertMode = iota
	prepRowInsertModeHybridHTAP
	prepRowInsertModeRowStore
)

const prepRowParallelMinDocs = 256

func prepRowWorkerCountForConfig(cfg ColumnStoreConfig, n int) int {
	if n >= 16 && columnStoreHasFloat32VectorColumn(cfg) {
		workers := runtime.GOMAXPROCS(0)
		if maxWorkers := (n + 15) / 16; workers > maxWorkers {
			workers = maxWorkers
		}
		if workers < 1 {
			return 1
		}
		return workers
	}
	return prepRowWorkerCount(n)
}

func prepRowWorkerCount(n int) int {
	if n < prepRowParallelMinDocs {
		return 1
	}
	workers := runtime.GOMAXPROCS(0)
	if maxWorkers := n / 128; workers > maxWorkers {
		workers = maxWorkers
	}
	if workers < 1 {
		return 1
	}
	return workers
}

func prepHybridIsEligibleMeta(meta CollectionMeta) bool {
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled ||
		len(meta.Indexes) != 0 || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 ||
		cfg.RetainedPayload != ColumnRetainedPayloadFull {
		return false
	}
	encoding := columnRetainedPayloadEffectiveEncoding(cfg)
	switch normalizedDocumentFormat(meta.Options.DocumentFormat) {
	case DocumentFormatJSON:
		return encoding == ColumnRetainedPayloadEncodingJSON
	case DocumentFormatTemplateV1:
		return encoding == ColumnRetainedPayloadEncodingTemplateV1
	case DocumentFormatBSON:
		return encoding == ColumnRetainedPayloadEncodingBSON
	default:
		return false
	}
}

func prepRowIsEligibleMeta(meta CollectionMeta) bool {
	cfg := meta.Options.ColumnStore
	if cfg != nil && cfg.Enabled {
		return false
	}
	if len(meta.Indexes) != 0 || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 {
		return false
	}
	switch normalizedDocumentFormat(meta.Options.DocumentFormat) {
	case DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON:
		return true
	default:
		return false
	}
}

func prepRowValidateInputBounds(ids, documents [][]byte, maxOwnedBytes int64) error {
	if maxOwnedBytes <= 0 {
		return fmt.Errorf("%w: byte limit %d", ErrPreparedInsertResourceLimit, maxOwnedBytes)
	}
	if len(ids) > preparedInsertMaxRows {
		return fmt.Errorf("%w: batch has %d rows, maximum %d", ErrPreparedInsertResourceLimit, len(ids), preparedInsertMaxRows)
	}
	for _, id := range ids {
		if len(id) > preparedInsertMaxIDBytes {
			return fmt.Errorf("%w: document ID has %d bytes, maximum %d", ErrPreparedInsertResourceLimit, len(id), preparedInsertMaxIDBytes)
		}
	}
	for _, document := range documents {
		if len(document) > preparedInsertMaxDocumentBytes {
			return fmt.Errorf("%w: document has %d bytes, maximum %d", ErrPreparedInsertResourceLimit, len(document), preparedInsertMaxDocumentBytes)
		}
	}
	inputBytes := preparedInsertInputBytes(ids, documents)
	if inputBytes > maxOwnedBytes {
		return fmt.Errorf("%w: input bytes %d exceed %d", ErrPreparedInsertResourceLimit, inputBytes, maxOwnedBytes)
	}
	if !preparedInsertUnusedOuterSlotsEmpty(ids, documents) {
		return fmt.Errorf("%w: unused outer-slice slots retain uncharged buffers", ErrPreparedInsertResourceLimit)
	}
	return nil
}

func prepHybridValidateInsert(meta CollectionMeta, ids, documents [][]byte, maxOwnedBytes int64) error {
	cfg := meta.Options.ColumnStore
	if !prepHybridIsEligibleMeta(meta) {
		return fmt.Errorf("%w: requires no-index row-primary collection with projected column sidecars", ErrPreparedInsertIneligible)
	}
	if !preparedInsertBoundedScalarColumns(cfg.Columns) {
		return fmt.Errorf("%w: prepared declared-row cursor supports one to %d Int64/String column paths of at most %d bytes", ErrPreparedInsertIneligible, preparedInsertMaxScalarColumns, preparedInsertMaxSchemaPathBytes)
	}
	if cfg.AssetManager == nil || len(cfg.AssetManager.Namespace) > preparedInsertMaxAssetNamespaceBytes {
		return fmt.Errorf("%w: column asset namespace exceeds %d bytes", ErrPreparedInsertIneligible, preparedInsertMaxAssetNamespaceBytes)
	}
	if !preparedInsertBoundedAggregateMetadata(*cfg) {
		return fmt.Errorf("%w: aggregate metadata is outside prepared insert eligibility", ErrPreparedInsertIneligible)
	}
	return prepRowValidateInputBounds(ids, documents, maxOwnedBytes)
}

func prepRowHasTemplateV1Prefix(doc []byte) bool {
	return len(doc) >= 4 && doc[0] == 0x54 && doc[1] == 0x44 && doc[2] == 0x31 &&
		(doc[3] == 0x49 || doc[3] == 0x48 || doc[3] == 0x44) // TD1I, TD1H, TD1D
}

func prepRowCommitReserveBytes(publishedBytes int64, rows int, isTemplateV1 bool) preparedInsertCommitBudget {
	n := int64(rows)
	materialization := preparedInsertMul(4, publishedBytes)
	materialization = saturatingAddNonNegativeInt64(materialization, preparedInsertMul(256, n))
	materialization = saturatingAddNonNegativeInt64(materialization, 4<<20)

	walAndRuns := preparedInsertMul(4, publishedBytes)
	walAndRuns = saturatingAddNonNegativeInt64(walAndRuns, preparedInsertMul(512, n))
	walAndRuns = saturatingAddNonNegativeInt64(walAndRuns, 4<<20)

	total := saturatingAddNonNegativeInt64(materialization, walAndRuns)
	if isTemplateV1 {
		total = saturatingAddNonNegativeInt64(total, preparedInsertMul(2, publishedBytes))
		total = saturatingAddNonNegativeInt64(total, 2<<20)
	}
	total = saturatingAddNonNegativeInt64(total, preparedInsertPublisherReserveBytes())
	return preparedInsertCommitBudget{materialization: materialization, total: total}
}

type prepHybridPathTrieNode struct {
	leafCols       []int
	descendantCols []int
	children       map[string]*prepHybridPathTrieNode
}

func prepHybridBuildPathTrie(columns []ColumnStoreColumn) *prepHybridPathTrieNode {
	root := &prepHybridPathTrieNode{}
	for colIdx, col := range columns {
		curr := root
		for _, seg := range strings.Split(col.Path, ".") {
			if curr.children == nil {
				curr.children = make(map[string]*prepHybridPathTrieNode, 2)
			}
			next := curr.children[seg]
			if next == nil {
				next = &prepHybridPathTrieNode{}
				curr.children[seg] = next
			}
			next.descendantCols = append(next.descendantCols, colIdx)
			curr = next
		}
		curr.leafCols = append(curr.leafCols, colIdx)
	}
	return root
}

func prepHybridWalkJSONObjectLastKey(obj []byte, node *prepHybridPathTrieNode, out []jsonParserIndexValue, keyScratch *[]byte) error {
	return jsonparser.ObjectEach(obj, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		lookupKey := key
		if bytes.IndexByte(key, 0x5c) >= 0 { // backslash escape
			unescaped, err := jsonparser.Unescape(key, (*keyScratch)[:0])
			if err != nil {
				return err
			}
			*keyScratch = unescaped
			lookupKey = unescaped
		}
		child := node.children[string(lookupKey)]
		if child == nil {
			return nil
		}
		for _, colIdx := range child.descendantCols {
			out[colIdx] = jsonParserIndexValue{}
		}
		for _, colIdx := range child.leafCols {
			out[colIdx] = jsonParserIndexValue{raw: value, valueType: dataType}
		}
		if dataType == jsonparser.Object && len(child.children) > 0 {
			return prepHybridWalkJSONObjectLastKey(value, child, out, keyScratch)
		}
		return nil
	})
}

func prepHybridExtractDeclaredRowsChunk(
	cfg ColumnStoreConfig,
	orderedIDs, orderedDocs [][]byte,
	lo, hi int,
	fastRoot bool,
	dstRows []columnDeclaredRow,
	dstValues []columnDeclaredValue,
	usedStrBytes *atomic.Int64,
	strBudget int64,
) (int64, error) {
	numCols := len(cfg.Columns)
	intern := make(map[string]string, 64)
	var strArena []byte
	var stringBackingBytes int64
	internBytes := func(b []byte) (string, error) {
		if len(b) == 0 {
			return "", nil
		}
		if existing, ok := intern[string(b)]; ok {
			return existing, nil
		}
		var cloned string
		if len(b) <= columnDeclaredStringArenaChunkSize/2 {
			if cap(strArena)-len(strArena) >= len(b) {
				off := len(strArena)
				strArena = append(strArena, b...)
				cloned = unsafe.String(&strArena[off], len(b))
				intern[cloned] = cloned
				return cloned, nil
			}
			const chunkCharge = int64(columnDeclaredStringArenaChunkSize)
			reservedChunk := false
			for {
				cur := usedStrBytes.Load()
				if cur > strBudget-chunkCharge {
					break
				}
				if usedStrBytes.CompareAndSwap(cur, cur+chunkCharge) {
					reservedChunk = true
					break
				}
			}
			if reservedChunk {
				strArena = make([]byte, 0, columnDeclaredStringArenaChunkSize)
				strArena = append(strArena, b...)
				cloned = unsafe.String(&strArena[0], len(b))
				intern[cloned] = cloned
				stringBackingBytes = saturatingAddNonNegativeInt64(stringBackingBytes, chunkCharge)
				return cloned, nil
			}
		}
		charge := int64(len(b))
		if usedStrBytes.Add(charge) > strBudget {
			return "", fmt.Errorf("%w: declared string backing exceeds remaining credit %d", ErrPreparedInsertResourceLimit, strBudget)
		}
		cloned = string(b)
		intern[cloned] = cloned
		stringBackingBytes = saturatingAddNonNegativeInt64(stringBackingBytes, charge)
		return cloned, nil
	}

	chargeBytes := func(b []byte) error {
		charge := int64(cap(b))
		if charge <= 0 {
			return nil
		}
		if usedStrBytes.Add(charge) > strBudget {
			usedStrBytes.Add(-charge)
			return fmt.Errorf("%w: declared bytes backing exceeds remaining credit %d", ErrPreparedInsertResourceLimit, strBudget)
		}
		return nil
	}

	if fastRoot {
		var stackValues [8]jsonParserIndexValue
		var valuesRaw []jsonParserIndexValue
		if numCols <= len(stackValues) {
			valuesRaw = stackValues[:numCols]
		} else {
			valuesRaw = make([]jsonParserIndexValue, numCols)
		}
		var scratch []byte
		for docIdx := lo; docIdx < hi; docIdx++ {
			workstats.IndexedJSON.ColumnRows.Add(1)
			doc := orderedDocs[docIdx]
			if !gjson.ValidBytes(doc) {
				return 0, fmt.Errorf("%w: document[%d] invalid JSON: invalid JSON", ErrColumnDeclaredValueUnsupported, docIdx)
			}
			if !jsonDocumentLooksObject(doc) {
				return 0, fmt.Errorf("%w: document[%d] root is not object", ErrColumnDeclaredValueUnsupported, docIdx)
			}
			clear(valuesRaw)
			if err := jsonparser.ObjectEach(doc, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
				for colIdx, col := range cfg.Columns {
					if string(key) == col.Path {
						valuesRaw[colIdx] = jsonParserIndexValue{raw: value, valueType: dataType}
					}
				}
				return nil
			}); err != nil {
				return 0, fmt.Errorf("%w: document[%d] invalid JSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
			}
			off := docIdx * numCols
			rowVals := dstValues[off : off+numCols : off+numCols]
			for colIdx, col := range cfg.Columns {
				raw := valuesRaw[colIdx]
				if col.ValueType == ColumnStoreValueString {
					exists := raw.valueType != jsonparser.NotExist
					if !exists || raw.valueType == jsonparser.Null {
						if col.Nullable {
							rowVals[colIdx] = columnDeclaredValue{Type: col.ValueType, Present: exists, Null: true}
							continue
						}
						return 0, fmt.Errorf("%w: document[%d] column[%d] %q: missing non-null declared value", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name)
					}
					if raw.valueType != jsonparser.String {
						return 0, fmt.Errorf("%w: document[%d] column[%d] %q: expected string got %s", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, raw.valueType)
					}
					unescaped, err := columnJSONParserStringBytes(raw.raw, &scratch)
					if err != nil {
						return 0, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
					}
					s, err := internBytes(unescaped)
					if err != nil {
						return 0, err
					}
					rowVals[colIdx] = columnDeclaredValue{Type: col.ValueType, Present: true, String: s}
					continue
				}
				value, err := convertColumnDeclaredJSONParserValue(col, raw, &scratch)
				if err != nil {
					return 0, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
				}
				if cap(value.Bytes) > 0 {
					if err := chargeBytes(value.Bytes); err != nil {
						return 0, err
					}
				}
				rowVals[colIdx] = value
			}
			dstRows[docIdx] = columnDeclaredRow{
				ID:     orderedIDs[docIdx],
				Values: rowVals,
			}
		}
		return stringBackingBytes, nil
	}

	pathTrie := prepHybridBuildPathTrie(cfg.Columns)
	var stackValues [8]jsonParserIndexValue
	var valuesRaw []jsonParserIndexValue
	if numCols <= len(stackValues) {
		valuesRaw = stackValues[:numCols]
	} else {
		valuesRaw = make([]jsonParserIndexValue, numCols)
	}
	var scratch []byte
	var keyScratch []byte
	for docIdx := lo; docIdx < hi; docIdx++ {
		workstats.IndexedJSON.ColumnRows.Add(1)
		doc := orderedDocs[docIdx]
		if !gjson.ValidBytes(doc) {
			return 0, fmt.Errorf("%w: document[%d] invalid JSON: invalid JSON", ErrColumnDeclaredValueUnsupported, docIdx)
		}
		if !jsonDocumentLooksObject(doc) {
			return 0, fmt.Errorf("%w: document[%d] root is not object", ErrColumnDeclaredValueUnsupported, docIdx)
		}
		clear(valuesRaw)
		if err := prepHybridWalkJSONObjectLastKey(doc, pathTrie, valuesRaw, &keyScratch); err != nil {
			return 0, fmt.Errorf("%w: document[%d] invalid JSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
		}
		off := docIdx * numCols
		rowVals := dstValues[off : off+numCols : off+numCols]
		for colIdx, col := range cfg.Columns {
			raw := valuesRaw[colIdx]
			if col.ValueType == ColumnStoreValueString {
				exists := raw.valueType != jsonparser.NotExist
				if !exists || raw.valueType == jsonparser.Null {
					if col.Nullable {
						rowVals[colIdx] = columnDeclaredValue{Type: col.ValueType, Present: exists, Null: true}
						continue
					}
					return 0, fmt.Errorf("%w: document[%d] column[%d] %q: missing non-null declared value", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name)
				}
				if raw.valueType != jsonparser.String {
					return 0, fmt.Errorf("%w: document[%d] column[%d] %q: expected string got %s", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, raw.valueType)
				}
				unescaped, err := columnJSONParserStringBytes(raw.raw, &scratch)
				if err != nil {
					return 0, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
				}
				s, err := internBytes(unescaped)
				if err != nil {
					return 0, err
				}
				rowVals[colIdx] = columnDeclaredValue{Type: col.ValueType, Present: true, String: s}
				continue
			}
			value, err := convertColumnDeclaredJSONParserValue(col, raw, &scratch)
			if err != nil {
				return 0, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
			}
			if cap(value.Bytes) > 0 {
				if err := chargeBytes(value.Bytes); err != nil {
					return 0, err
				}
			}
			rowVals[colIdx] = value
		}
		dstRows[docIdx] = columnDeclaredRow{
			ID:     orderedIDs[docIdx],
			Values: rowVals,
		}
	}
	return stringBackingBytes, nil
}

func prepHybridDeclaredRowsBackingBytes(rows, numCols int) int64 {
	rowSliceBytes := preparedInsertMul(int64(rows), int64(unsafe.Sizeof(columnDeclaredRow{})))
	valSliceBytes := preparedInsertMul(preparedInsertMul(int64(rows), int64(numCols)), int64(unsafe.Sizeof(columnDeclaredValue{})))
	return saturatingAddNonNegativeInt64(rowSliceBytes, valSliceBytes)
}

func prepHybridExtractDeclaredRowsParallel(
	cfg ColumnStoreConfig,
	orderedIDs, orderedDocs [][]byte,
	remainingCredit int64,
	slabOut ...*[]columnDeclaredValue,
) ([]columnDeclaredRow, int64, error) {
	n := len(orderedDocs)
	numCols := len(cfg.Columns)
	declaredBacking := prepHybridDeclaredRowsBackingBytes(n, numCols)
	if declaredBacking > remainingCredit {
		return nil, 0, fmt.Errorf("%w: declared rows backing %d exceeds remaining credit %d", ErrPreparedInsertResourceLimit, declaredBacking, remainingCredit)
	}
	strBudget := remainingCredit - declaredBacking
	var usedStrBytes atomic.Int64

	rows := make([]columnDeclaredRow, n)
	var valueSlab []columnDeclaredValue
	var excessSlabBytes int64
	if len(slabOut) > 0 && slabOut[0] != nil {
		valueSlab = acquireColumnDeclaredValueSlabLoose(n * numCols)
		if cap(valueSlab) > n*numCols {
			excess := preparedInsertMul(int64(cap(valueSlab)-n*numCols), int64(unsafe.Sizeof(columnDeclaredValue{})))
			if saturatingAddNonNegativeInt64(declaredBacking, excess) > remainingCredit {
				releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{valueSlab})
				valueSlab = make([]columnDeclaredValue, n*numCols)
			} else {
				excessSlabBytes = excess
				strBudget -= excess
			}
		}
		*slabOut[0] = valueSlab
	} else {
		valueSlab = make([]columnDeclaredValue, n*numCols)
	}

	fastRoot := true
	for _, col := range cfg.Columns {
		if col.Path == "" || strings.Contains(col.Path, ".") || !columnDeclaredJSONParserValueSupported(col.ValueType) {
			fastRoot = false
			break
		}
	}

	workers := prepRowWorkerCountForConfig(cfg, n)
	if workers <= 1 {
		strBytes, err := prepHybridExtractDeclaredRowsChunk(cfg, orderedIDs, orderedDocs, 0, n, fastRoot, rows, valueSlab, &usedStrBytes, strBudget)
		if err != nil {
			return nil, 0, err
		}
		return rows, saturatingAddNonNegativeInt64(strBytes, excessSlabBytes), nil
	}

	chunkSize := (n + workers - 1) / workers
	errs := make([]error, workers)
	strBytesPerWorker := make([]int64, workers)
	var wg sync.WaitGroup
	for w := 1; w < workers; w++ {
		lo := w * chunkSize
		if lo >= n {
			break
		}
		hi := min(lo+chunkSize, n)
		wg.Add(1)
		go func(workerIdx, start, end int) {
			defer wg.Done()
			strBytesPerWorker[workerIdx], errs[workerIdx] = prepHybridExtractDeclaredRowsChunk(
				cfg, orderedIDs, orderedDocs, start, end, fastRoot, rows, valueSlab, &usedStrBytes, strBudget,
			)
		}(w, lo, hi)
	}
	strBytesPerWorker[0], errs[0] = prepHybridExtractDeclaredRowsChunk(
		cfg, orderedIDs, orderedDocs, 0, min(chunkSize, n), fastRoot, rows, valueSlab, &usedStrBytes, strBudget,
	)
	wg.Wait()

	var totalStrBytes int64
	for w := range errs {
		if errs[w] != nil {
			return nil, 0, errs[w]
		}
		totalStrBytes = saturatingAddNonNegativeInt64(totalStrBytes, strBytesPerWorker[w])
	}
	return rows, saturatingAddNonNegativeInt64(totalStrBytes, excessSlabBytes), nil
}

func prepHybridExtractDeclaredRowsBSONChunk(
	cfg ColumnStoreConfig,
	pathSegments [][]string,
	orderedIDs, orderedDocs [][]byte,
	lo, hi int,
	dstRows []columnDeclaredRow,
	dstValues []columnDeclaredValue,
	usedStrBytes *atomic.Int64,
	strBudget int64,
) (int64, error) {
	numCols := len(cfg.Columns)
	intern := make(map[string]string, 64)
	var stringBackingBytes int64
	internString := func(s string) (string, error) {
		if s == "" {
			return "", nil
		}
		if existing, ok := intern[s]; ok {
			return existing, nil
		}
		charge := int64(len(s))
		if usedStrBytes.Add(charge) > strBudget {
			return "", fmt.Errorf("%w: declared string backing exceeds remaining credit %d", ErrPreparedInsertResourceLimit, strBudget)
		}
		cloned := strings.Clone(s)
		intern[cloned] = cloned
		stringBackingBytes = saturatingAddNonNegativeInt64(stringBackingBytes, charge)
		return cloned, nil
	}

	for docIdx := lo; docIdx < hi; docIdx++ {
		doc := orderedDocs[docIdx]
		if err := validateBSONDocument(doc); err != nil {
			return 0, fmt.Errorf("%w: document[%d] invalid BSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
		}
		raw := bson.Raw(doc)
		off := docIdx * numCols
		rowVals := dstValues[off : off+numCols : off+numCols]
		for colIdx, col := range cfg.Columns {
			rv := raw.Lookup(pathSegments[colIdx]...)
			val, err := convertColumnDeclaredBSONRawValue(col, rv)
			if err != nil {
				return 0, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
			}
			if col.ValueType == ColumnStoreValueString && val.Present && !val.Null && val.String != "" {
				interned, err := internString(val.String)
				if err != nil {
					return 0, err
				}
				val.String = interned
			}
			rowVals[colIdx] = val
		}
		dstRows[docIdx] = columnDeclaredRow{
			ID:     orderedIDs[docIdx],
			Values: rowVals,
		}
	}
	return stringBackingBytes, nil
}

func prepHybridExtractDeclaredRowsBSONParallel(
	cfg ColumnStoreConfig,
	orderedIDs, orderedDocs [][]byte,
	remainingCredit int64,
) ([]columnDeclaredRow, int64, error) {
	n := len(orderedDocs)
	numCols := len(cfg.Columns)
	declaredBacking := prepHybridDeclaredRowsBackingBytes(n, numCols)
	if declaredBacking > remainingCredit {
		return nil, 0, fmt.Errorf("%w: declared rows backing %d exceeds remaining credit %d", ErrPreparedInsertResourceLimit, declaredBacking, remainingCredit)
	}
	strBudget := remainingCredit - declaredBacking
	var usedStrBytes atomic.Int64

	rows := make([]columnDeclaredRow, n)
	valueSlab := make([]columnDeclaredValue, n*numCols)
	pathSegments := splitColumnPathSegments(cfg.Columns)

	workers := prepRowWorkerCountForConfig(cfg, n)
	if workers <= 1 {
		strBytes, err := prepHybridExtractDeclaredRowsBSONChunk(cfg, pathSegments, orderedIDs, orderedDocs, 0, n, rows, valueSlab, &usedStrBytes, strBudget)
		if err != nil {
			return nil, 0, err
		}
		return rows, strBytes, nil
	}

	chunkSize := (n + workers - 1) / workers
	errs := make([]error, workers)
	strBytesPerWorker := make([]int64, workers)
	var wg sync.WaitGroup
	for w := 1; w < workers; w++ {
		lo := w * chunkSize
		if lo >= n {
			break
		}
		hi := min(lo+chunkSize, n)
		wg.Add(1)
		go func(workerIdx, start, end int) {
			defer wg.Done()
			strBytesPerWorker[workerIdx], errs[workerIdx] = prepHybridExtractDeclaredRowsBSONChunk(
				cfg, pathSegments, orderedIDs, orderedDocs, start, end, rows, valueSlab, &usedStrBytes, strBudget,
			)
		}(w, lo, hi)
	}
	strBytesPerWorker[0], errs[0] = prepHybridExtractDeclaredRowsBSONChunk(
		cfg, pathSegments, orderedIDs, orderedDocs, 0, min(chunkSize, n), rows, valueSlab, &usedStrBytes, strBudget,
	)
	wg.Wait()

	var totalStrBytes int64
	for w := range errs {
		if errs[w] != nil {
			return nil, 0, errs[w]
		}
		totalStrBytes = saturatingAddNonNegativeInt64(totalStrBytes, strBytesPerWorker[w])
	}
	return rows, totalStrBytes, nil
}

func prepHybridExtractAndEncodeTemplateV1Chunk(
	cfg ColumnStoreConfig,
	entries []noIndexBatchEntry,
	lo, hi int,
	fastRoot bool,
	pathTrie *prepHybridPathTrieNode,
	dstRows []columnDeclaredRow,
	dstValues []columnDeclaredValue,
	usedBudget *atomic.Int64,
	budget int64,
	encodedDocBytes *atomic.Int64,
) (int64, error) {
	numCols := len(cfg.Columns)
	intern := make(map[string]string, 64)
	var stringBackingBytes int64
	internString := func(s string) (string, error) {
		if s == "" {
			return "", nil
		}
		if existing, ok := intern[s]; ok {
			return existing, nil
		}
		charge := int64(len(s))
		if usedBudget.Add(charge) > budget {
			usedBudget.Add(-charge)
			return "", fmt.Errorf("%w: declared string backing exceeds remaining credit %d", ErrPreparedInsertResourceLimit, budget)
		}
		cloned := strings.Clone(s)
		intern[cloned] = cloned
		stringBackingBytes = saturatingAddNonNegativeInt64(stringBackingBytes, charge)
		return cloned, nil
	}
	chargeBytes := func(b []byte) error {
		charge := int64(cap(b))
		if charge <= 0 {
			return nil
		}
		if usedBudget.Add(charge) > budget {
			usedBudget.Add(-charge)
			return fmt.Errorf("%w: declared bytes backing exceeds remaining credit %d", ErrPreparedInsertResourceLimit, budget)
		}
		return nil
	}

	var stackValues [8]jsonParserIndexValue
	var valuesRaw []jsonParserIndexValue
	if numCols <= len(stackValues) {
		valuesRaw = stackValues[:numCols]
	} else {
		valuesRaw = make([]jsonParserIndexValue, numCols)
	}
	var scratch []byte
	var keyScratch []byte

	for docIdx := lo; docIdx < hi; docIdx++ {
		doc := entries[docIdx].document
		if prepRowHasTemplateV1Prefix(doc) {
			if _, err := parseTemplateV1InsertDocument(doc, false); err != nil {
				return 0, err
			}
			if doc[3] == 0x48 {
				return 0, fmt.Errorf("%w: template-v1 hash envelope requires collection template resolver", ErrPreparedInsertIneligible)
			}
			prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments([][]byte{doc}, nil, false, false)
			if err != nil {
				return 0, err
			}
			jsonDoc, err := templateV1StoredDocumentJSON(prepared[0], nextResolver)
			if err != nil {
				return 0, err
			}
			rows, err := extractColumnDeclaredRowsFromJSONDocuments(cfg, []columnWriteDocument{{ID: entries[docIdx].id, Document: jsonDoc}})
			if err != nil {
				return 0, err
			}
			off := docIdx * numCols
			rowVals := dstValues[off : off+numCols : off+numCols]
			for colIdx, val := range rows[0].Values {
				if cfg.Columns[colIdx].ValueType == ColumnStoreValueString && val.Present && !val.Null && val.String != "" {
					s, err := internString(val.String)
					if err != nil {
						return 0, err
					}
					val.String = s
				}
				if cap(val.Bytes) > 0 {
					if err := chargeBytes(val.Bytes); err != nil {
						return 0, err
					}
				}
				rowVals[colIdx] = val
			}
			dstRows[docIdx] = columnDeclaredRow{ID: entries[docIdx].id, Values: rowVals}
			continue
		}

		workstats.IndexedJSON.ColumnRows.Add(1)
		if !gjson.ValidBytes(doc) {
			return 0, fmt.Errorf("%w: document[%d] invalid JSON: invalid JSON", ErrColumnDeclaredValueUnsupported, docIdx)
		}
		if !jsonDocumentLooksObject(doc) {
			return 0, fmt.Errorf("%w: document[%d] root is not object", ErrColumnDeclaredValueUnsupported, docIdx)
		}
		clear(valuesRaw)
		if fastRoot {
			if err := jsonparser.ObjectEach(doc, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
				for colIdx, col := range cfg.Columns {
					if string(key) == col.Path {
						valuesRaw[colIdx] = jsonParserIndexValue{raw: value, valueType: dataType}
					}
				}
				return nil
			}); err != nil {
				return 0, fmt.Errorf("%w: document[%d] invalid JSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
			}
		} else {
			if err := prepHybridWalkJSONObjectLastKey(doc, pathTrie, valuesRaw, &keyScratch); err != nil {
				return 0, fmt.Errorf("%w: document[%d] invalid JSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
			}
		}
		off := docIdx * numCols
		rowVals := dstValues[off : off+numCols : off+numCols]
		for colIdx, col := range cfg.Columns {
			value, err := convertColumnDeclaredJSONParserValue(col, valuesRaw[colIdx], &scratch)
			if err != nil {
				return 0, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
			}
			if col.ValueType == ColumnStoreValueString && value.Present && !value.Null {
				if value.String != "" {
					s, err := internString(value.String)
					if err != nil {
						return 0, err
					}
					value.String = s
				} else if len(value.StringBytes) > 0 {
					s, err := internString(string(value.StringBytes))
					if err != nil {
						return 0, err
					}
					value.String = s
					value.StringBytes = nil
				}
			}
			if cap(value.Bytes) > 0 {
				if err := chargeBytes(value.Bytes); err != nil {
					return 0, err
				}
			}
			rowVals[colIdx] = value
		}
		dstRows[docIdx] = columnDeclaredRow{
			ID:     entries[docIdx].id,
			Values: rowVals,
		}

		scratchReserve := saturatingAddNonNegativeInt64(preparedInsertMul(int64(len(doc)), 48), 4096)
		if usedBudget.Add(scratchReserve) > budget {
			usedBudget.Add(-scratchReserve)
			return 0, fmt.Errorf("%w: template-v1 encoding scratch %d exceeds remaining credit %d", ErrPreparedInsertResourceLimit, scratchReserve, budget)
		}
		enc, err := EncodeTemplateV1DocumentJSON(doc)
		if err != nil {
			usedBudget.Add(-scratchReserve)
			return 0, err
		}
		encCap := int64(cap(enc))
		if usedBudget.Add(encCap-scratchReserve) > budget {
			return 0, fmt.Errorf("%w: template-v1 encoded bytes exceed remaining credit %d", ErrPreparedInsertResourceLimit, budget)
		}
		entries[docIdx].document = enc
		encodedDocBytes.Add(encCap)
	}
	return stringBackingBytes, nil
}

func prepHybridExtractAndEncodeTemplateV1Parallel(
	cfg ColumnStoreConfig,
	entries []noIndexBatchEntry,
	remainingCredit int64,
) ([]columnDeclaredRow, int64, int64, error) {
	n := len(entries)
	numCols := len(cfg.Columns)
	declaredBacking := prepHybridDeclaredRowsBackingBytes(n, numCols)
	if declaredBacking > remainingCredit {
		return nil, 0, 0, fmt.Errorf("%w: declared rows backing %d exceeds remaining credit %d", ErrPreparedInsertResourceLimit, declaredBacking, remainingCredit)
	}
	budget := remainingCredit - declaredBacking
	var usedBudget atomic.Int64
	var encodedDocBytes atomic.Int64

	rows := make([]columnDeclaredRow, n)
	valueSlab := make([]columnDeclaredValue, n*numCols)

	fastRoot := true
	for _, col := range cfg.Columns {
		if col.Path == "" || strings.Contains(col.Path, ".") || !columnDeclaredJSONParserValueSupported(col.ValueType) {
			fastRoot = false
			break
		}
	}
	var pathTrie *prepHybridPathTrieNode
	if !fastRoot {
		pathTrie = prepHybridBuildPathTrie(cfg.Columns)
	}

	workers := prepRowWorkerCountForConfig(cfg, n)
	if workers <= 1 {
		strBytes, err := prepHybridExtractAndEncodeTemplateV1Chunk(cfg, entries, 0, n, fastRoot, pathTrie, rows, valueSlab, &usedBudget, budget, &encodedDocBytes)
		if err != nil {
			return nil, 0, 0, err
		}
		return rows, strBytes, encodedDocBytes.Load(), nil
	}

	chunkSize := (n + workers - 1) / workers
	errs := make([]error, workers)
	strBytesPerWorker := make([]int64, workers)
	var wg sync.WaitGroup
	for w := 1; w < workers; w++ {
		lo := w * chunkSize
		if lo >= n {
			break
		}
		hi := min(lo+chunkSize, n)
		wg.Add(1)
		go func(workerIdx, start, end int) {
			defer wg.Done()
			strBytesPerWorker[workerIdx], errs[workerIdx] = prepHybridExtractAndEncodeTemplateV1Chunk(
				cfg, entries, start, end, fastRoot, pathTrie, rows, valueSlab, &usedBudget, budget, &encodedDocBytes,
			)
		}(w, lo, hi)
	}
	strBytesPerWorker[0], errs[0] = prepHybridExtractAndEncodeTemplateV1Chunk(
		cfg, entries, 0, min(chunkSize, n), fastRoot, pathTrie, rows, valueSlab, &usedBudget, budget, &encodedDocBytes,
	)
	wg.Wait()

	var totalStrBytes int64
	for w := range errs {
		if errs[w] != nil {
			return nil, 0, 0, errs[w]
		}
		totalStrBytes = saturatingAddNonNegativeInt64(totalStrBytes, strBytesPerWorker[w])
	}
	return rows, totalStrBytes, encodedDocBytes.Load(), nil
}

func (c *Collection) prepHybridPrepareInsertBatchOwned(meta CollectionMeta, ids, documents [][]byte, maxOwnedBytes int64) (*PreparedInsertBatch, error) {
	if err := prepHybridValidateInsert(meta, ids, documents, maxOwnedBytes); err != nil {
		return nil, err
	}
	cfg := meta.Options.ColumnStore
	inputBytes := preparedInsertInputBytes(ids, documents)
	batchHeaderCredit := saturatingAddNonNegativeInt64(inputBytes, preparedInsertMul(preparedSemanticStreamBatchHeaderBytesPerRow, int64(len(ids))))
	batchHeaderCredit = saturatingAddNonNegativeInt64(batchHeaderCredit, preparedSemanticStreamBatchReserveBytes)
	declaredReserve := prepHybridDeclaredRowsBackingBytes(len(ids), len(cfg.Columns))
	if batchHeaderCredit >= maxOwnedBytes || declaredReserve > maxOwnedBytes-batchHeaderCredit {
		return nil, fmt.Errorf("%w: batch header credit %d plus declared rows backing %d exceeds limit %d", ErrPreparedInsertResourceLimit, batchHeaderCredit, declaredReserve, maxOwnedBytes)
	}
	if err := c.requireColumnStoreCommandWAL(meta, nil); err != nil {
		return nil, err
	}
	if err := requireColumnStoreWriteOperationSupported(meta, ColumnPublishOperationInsert); err != nil {
		return nil, err
	}

	entries := make([]noIndexBatchEntry, len(ids))
	for i := range ids {
		entries[i] = noIndexBatchEntry{id: ids[i], document: documents[i]}
	}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].id, entries[j].id) < 0 })
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].id, entries[i].id) {
			return nil, ErrDuplicateDocumentID
		}
	}
	orderedIDs := make([][]byte, len(entries))
	orderedDocs := make([][]byte, len(entries))
	for i := range entries {
		orderedIDs[i] = entries[i].id
		orderedDocs[i] = entries[i].document
	}

	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	start := time.Now()
	type prepHybridWALResult struct {
		payload    []byte
		lease      *commandWALPayloadBufLease
		durability backenddb.DurabilityMode
		err        error
	}
	startWAL := func() chan prepHybridWALResult {
		if c.db == nil || !c.db.CommandWALEnabled() {
			return nil
		}
		walReserveBytes := saturatingAddNonNegativeInt64(inputBytes, int64(len(orderedIDs))*64+4096)
		if walReserveBytes >= maxOwnedBytes/2 {
			return nil
		}
		walDurability := c.db.DurabilityMode()
		walName := meta.Name
		ch := make(chan prepHybridWALResult, 1)
		go func() {
			docs := collectionDocumentsFromNoIndexEntries(entries)
			lease := acquireCommandWALPayloadBuf()
			var payload []byte
			var encodeErr error
			if walDurability == backenddb.DurabilityDurable {
				payload, encodeErr = commitlog.EncodeCollectionInsertBatchByIDPayloadCompressedTo(lease.buf[:0], walName, docs)
			} else {
				payload, encodeErr = commitlog.EncodeCollectionInsertBatchByIDPayloadTo(lease.buf[:0], walName, docs)
			}
			if encodeErr != nil {
				releaseCommandWALPayloadBuf(lease)
				lease = nil
			} else {
				lease.buf = payload
			}
			ch <- prepHybridWALResult{payload: payload, lease: lease, durability: walDurability, err: encodeErr}
		}()
		return ch
	}
	var walDone chan prepHybridWALResult
	extractMaxOwned := maxOwnedBytes
	if c.db != nil && c.db.CommandWALEnabled() {
		walReserveBytes := saturatingAddNonNegativeInt64(inputBytes, int64(len(orderedIDs))*64+4096)
		if walReserveBytes < maxOwnedBytes/2 {
			extractMaxOwned = maxOwnedBytes - walReserveBytes
		}
	}
	if format != DocumentFormatTemplateV1 {
		walDone = startWAL()
	}
	waitWAL := func() prepHybridWALResult {
		if walDone == nil {
			return prepHybridWALResult{}
		}
		res := <-walDone
		walDone = nil
		return res
	}
	defer func() {
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
	}()

	baseOwned := saturatingAddNonNegativeInt64(inputBytes,
		saturatingAddNonNegativeInt64(
			int64(cap(entries))*int64(unsafe.Sizeof(noIndexBatchEntry{})),
			int64(cap(orderedIDs)+cap(orderedDocs))*int64(unsafe.Sizeof([]byte{})),
		),
	)
	if baseOwned > extractMaxOwned {
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
		return nil, fmt.Errorf("%w: base owned bytes %d exceed extract limit %d", ErrPreparedInsertResourceLimit, baseOwned, extractMaxOwned)
	}
	var declaredRows []columnDeclaredRow
	var declaredValueSlab []columnDeclaredValue
	var declaredStrBytes int64
	var encodedDocBytes int64
	var err error
	switch format {
	case DocumentFormatJSON:
		declaredRows, declaredStrBytes, err = prepHybridExtractDeclaredRowsParallel(*cfg, orderedIDs, orderedDocs, extractMaxOwned-baseOwned, &declaredValueSlab)
	case DocumentFormatBSON:
		declaredRows, declaredStrBytes, err = prepHybridExtractDeclaredRowsBSONParallel(*cfg, orderedIDs, orderedDocs, extractMaxOwned-baseOwned)
	case DocumentFormatTemplateV1:
		declaredRows, declaredStrBytes, encodedDocBytes, err = prepHybridExtractAndEncodeTemplateV1Parallel(*cfg, entries, extractMaxOwned-baseOwned)
		if err == nil {
			walDone = startWAL()
		}
	default:
		err = fmt.Errorf("%w: unsupported document format %q", ErrPreparedInsertIneligible, format)
	}
	if err != nil {
		if len(declaredValueSlab) > 0 {
			releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{declaredValueSlab})
		}
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
		return nil, err
	}
	retained := columnRetainedPayloadStorageDocuments{
		declaredRows:               declaredRows,
		declaredRowsReady:          true,
		declaredStringBackingBytes: declaredStrBytes,
	}
	if len(declaredValueSlab) > 0 {
		retained.declaredValueSlabs = [][]columnDeclaredValue{declaredValueSlab}
	}

	ownedBeforeTyped := inputBytes +
		encodedDocBytes +
		int64(cap(entries))*int64(unsafe.Sizeof(noIndexBatchEntry{})) +
		int64(cap(orderedIDs)+cap(orderedDocs))*int64(unsafe.Sizeof([]byte{})) +
		preparedDeclaredBackingBytes(retained.declaredRows, retained.declaredStringBackingBytes)
	if columnStoreHasTypedColumnPartOwners(*cfg) &&
		(ownedBeforeTyped > maxOwnedBytes || preparedTypedScalarPrepareReserve(len(ids), len(cfg.Columns)) > maxOwnedBytes-ownedBeforeTyped) {
		return nil, fmt.Errorf("%w: typed preparation exceeds request credit", ErrPreparedInsertResourceLimit)
	}

	var typedBatch *typedColumnAdapterPreparedBatch
	typedBatchOwned := false
	defer func() {
		if !typedBatchOwned {
			typedBatch.release()
		}
	}()
	if columnStoreHasTypedColumnPartOwners(*cfg) {
		typedBatch, err = prepareTypedColumnPartBatchFromSource(*cfg, 0, newTypedColumnDeclaredRowSource(cfg.Columns, retained.declaredRows))
		if err != nil {
			return nil, err
		}
		if preparedTypedBatchHasZSTDGranule(typedBatch) {
			return nil, fmt.Errorf("%w: ZSTD typed granules are outside prepared insert eligibility", ErrPreparedInsertIneligible)
		}
	}
	var preparedTypedImage *preparedTypedColumnPartImage
	if typedBatch != nil && ownedBeforeTyped <= maxOwnedBytes && preparedTypedBatchBackingBytes(typedBatch) <= (maxOwnedBytes-ownedBeforeTyped)/2 {
		preparedTypedImage, err = prepareTypedColumnPartImageFromPreparedBatch(typedBatch)
		if err != nil {
			return nil, err
		}
	}

	ownedBytes := saturatingAddNonNegativeInt64(ownedBeforeTyped, preparedTypedBatchBackingBytes(typedBatch))
	ownedBytes = saturatingAddNonNegativeInt64(ownedBytes, preparedInsertSchemaCopyReserveBytes)

	var keyBytes int64
	for _, id := range ids {
		keyBytes += int64(len(id))
	}
	typedColumns, granules := 0, 0
	if typedBatch != nil {
		typedColumns = len(typedBatch.Columns) + 1
		rowsPerGranule := typedBatch.Options.RowsPerGranule
		if rowsPerGranule == 0 {
			rowsPerGranule = typedColumnDefaultRowsPerGranule()
		}
		if adaptive := typedBatch.Options.AdaptiveMarkSizing; adaptive.Enabled {
			rowsPerGranule = adaptive.MinRows
		}
		if rowsPerGranule < 1 {
			rowsPerGranule = 1
		}
		granules = (len(ids) + rowsPerGranule - 1) / rowsPerGranule
	}
	publishedBytes := saturatingAddNonNegativeInt64(inputBytes, encodedDocBytes)
	rowAssetStringBytes, aggregateGroupBytes := preparedInsertRepeatedStringBytes(*cfg, retained.declaredRows)
	commitBudget := preparedInsertCommitReserveBytes(
		publishedBytes,
		keyBytes,
		preparedTypedDictionaryStringBytes(typedBatch),
		rowAssetStringBytes,
		aggregateGroupBytes,
		len(ids),
		len(cfg.Columns),
		typedColumns,
		granules,
	)
	commitBudget.total = saturatingAddNonNegativeInt64(commitBudget.total, preparedInsertPublisherReserveBytes())

	walRes := waitWAL()
	if walRes.err != nil {
		return nil, walRes.err
	}
	var walPayload []byte
	var walPayloadLease *commandWALPayloadBufLease
	var walDurability backenddb.DurabilityMode
	if walPayloadBytes := int64(cap(walRes.payload)); walPayloadBytes > 0 {
		candidateOwned := saturatingAddNonNegativeInt64(ownedBytes, walPayloadBytes)
		if candidateOwned <= maxOwnedBytes && commitBudget.total <= maxOwnedBytes-candidateOwned {
			ownedBytes = candidateOwned
			walPayload = walRes.payload
			walPayloadLease = walRes.lease
			walDurability = walRes.durability
		} else {
			releaseCommandWALPayloadBuf(walRes.lease)
		}
	} else {
		releaseCommandWALPayloadBuf(walRes.lease)
	}
	if imgBytes := preparedTypedImage.estimatedBytes(); imgBytes > 0 {
		candidateOwned := saturatingAddNonNegativeInt64(ownedBytes, imgBytes)
		if candidateOwned <= maxOwnedBytes && commitBudget.total <= maxOwnedBytes-candidateOwned {
			ownedBytes = candidateOwned
		} else {
			preparedTypedImage = nil
		}
	}
	if ownedBytes > maxOwnedBytes || commitBudget.total > maxOwnedBytes-ownedBytes {
		releaseCommandWALPayloadBuf(walPayloadLease)
		return nil, fmt.Errorf("%w: prepared bytes %d plus commit reserve %d exceed %d", ErrPreparedInsertResourceLimit, ownedBytes, commitBudget.total, maxOwnedBytes)
	}
	typedBatchOwned = true
	return &PreparedInsertBatch{
		mode:               prepRowInsertModeHybridHTAP,
		collection:         c,
		meta:               preparedInsertSchemaMeta(meta),
		ids:                ids,
		documents:          documents,
		entries:            entries,
		retained:           retained,
		typedBatch:         typedBatch,
		preparedTypedImage: preparedTypedImage,
		walPayload:         walPayload,
		walPayloadLease:    walPayloadLease,
		walDurability:      walDurability,
		prepareElapsed:     time.Since(start),
		ownedBytes:         ownedBytes,
		commitReserve:      commitBudget.total,
		materializeReserve: commitBudget.materialization,
	}, nil
}

func (c *Collection) prepRowPrepareInsertBatchOwned(meta CollectionMeta, ids, documents [][]byte, maxOwnedBytes int64) (*PreparedInsertBatch, error) {
	if err := prepRowValidateInputBounds(ids, documents, maxOwnedBytes); err != nil {
		return nil, err
	}
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	inputBytes := preparedInsertInputBytes(ids, documents)
	batchHeaderCredit := saturatingAddNonNegativeInt64(inputBytes, int64(len(ids))*int64(unsafe.Sizeof(noIndexBatchEntry{}))+preparedInsertSchemaCopyReserveBytes)
	minCommitBudget := prepRowCommitReserveBytes(inputBytes, len(ids), format == DocumentFormatTemplateV1)
	if batchHeaderCredit >= maxOwnedBytes || minCommitBudget.total > maxOwnedBytes-batchHeaderCredit {
		return nil, fmt.Errorf("%w: batch header credit %d plus commit reserve %d exceed limit %d", ErrPreparedInsertResourceLimit, batchHeaderCredit, minCommitBudget.total, maxOwnedBytes)
	}

	entries := make([]noIndexBatchEntry, len(ids))
	for i := range ids {
		entries[i] = noIndexBatchEntry{id: ids[i], document: documents[i]}
	}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].id, entries[j].id) < 0 })
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].id, entries[i].id) {
			return nil, ErrDuplicateDocumentID
		}
	}

	start := time.Now()
	encodeRemainingBudget := maxOwnedBytes - batchHeaderCredit - minCommitBudget.total
	var encodeUsedBytes atomic.Int64

	type prepRowWALResult struct {
		payload    []byte
		lease      *commandWALPayloadBufLease
		durability backenddb.DurabilityMode
		err        error
	}
	startWAL := func() chan prepRowWALResult {
		if c.db == nil || !c.db.CommandWALEnabled() {
			return nil
		}
		walReserveBytes := saturatingAddNonNegativeInt64(inputBytes, int64(len(entries))*64+4096)
		if walReserveBytes >= maxOwnedBytes/2 {
			return nil
		}
		walDurability := c.db.DurabilityMode()
		walName := meta.Name
		ch := make(chan prepRowWALResult, 1)
		go func() {
			docs := collectionDocumentsFromNoIndexEntries(entries)
			lease := acquireCommandWALPayloadBuf()
			var payload []byte
			var encodeErr error
			if walDurability == backenddb.DurabilityDurable {
				payload, encodeErr = commitlog.EncodeCollectionInsertBatchByIDPayloadCompressedTo(lease.buf[:0], walName, docs)
			} else {
				payload, encodeErr = commitlog.EncodeCollectionInsertBatchByIDPayloadTo(lease.buf[:0], walName, docs)
			}
			if encodeErr != nil {
				releaseCommandWALPayloadBuf(lease)
				lease = nil
			} else {
				lease.buf = payload
			}
			ch <- prepRowWALResult{payload: payload, lease: lease, durability: walDurability, err: encodeErr}
		}()
		return ch
	}

	var walDone chan prepRowWALResult
	// For JSON and BSON, entries are immutable during validation so WAL encoding runs concurrently.
	if format != DocumentFormatTemplateV1 {
		walDone = startWAL()
	}
	waitWAL := func() prepRowWALResult {
		if walDone == nil {
			return prepRowWALResult{}
		}
		res := <-walDone
		walDone = nil
		return res
	}
	defer func() {
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
	}()

	var encodedDocBytes atomic.Int64
	workers := prepRowWorkerCount(len(entries))
	runRange := func(lo, hi int) error {
		switch format {
		case DocumentFormatJSON:
			for i := lo; i < hi; i++ {
				if !gjson.ValidBytes(entries[i].document) {
					return fmt.Errorf("collections: invalid JSON document at index %d", i)
				}
			}
		case DocumentFormatBSON:
			for i := lo; i < hi; i++ {
				if err := validateBSONDocument(entries[i].document); err != nil {
					return fmt.Errorf("collections: BSON document %d: %w", i, err)
				}
			}
		case DocumentFormatTemplateV1:
			for i := lo; i < hi; i++ {
				doc := entries[i].document
				if prepRowHasTemplateV1Prefix(doc) {
					if _, err := parseTemplateV1InsertDocument(doc, false); err != nil {
						return err
					}
					continue
				}
				scratchReserve := saturatingAddNonNegativeInt64(preparedInsertMul(int64(len(doc)), 48), 4096)
				if encodeUsedBytes.Add(scratchReserve) > encodeRemainingBudget {
					encodeUsedBytes.Add(-scratchReserve)
					return fmt.Errorf("%w: template-v1 encoding scratch %d exceeds remaining credit %d", ErrPreparedInsertResourceLimit, scratchReserve, encodeRemainingBudget)
				}
				enc, err := EncodeTemplateV1DocumentJSON(doc)
				if err != nil {
					encodeUsedBytes.Add(-scratchReserve)
					return err
				}
				encCap := int64(cap(enc))
				if encodeUsedBytes.Add(encCap-scratchReserve) > encodeRemainingBudget {
					return fmt.Errorf("%w: template-v1 encoded bytes exceed remaining credit %d", ErrPreparedInsertResourceLimit, encodeRemainingBudget)
				}
				entries[i].document = enc
				encodedDocBytes.Add(encCap)
			}
		default:
			return fmt.Errorf("%w: unsupported document format %q", ErrPreparedInsertIneligible, format)
		}
		return nil
	}

	if workers <= 1 {
		if err := runRange(0, len(entries)); err != nil {
			waitWAL()
			return nil, err
		}
	} else {
		chunkSize := (len(entries) + workers - 1) / workers
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for w := 1; w < workers; w++ {
			lo := w * chunkSize
			if lo >= len(entries) {
				break
			}
			hi := min(lo+chunkSize, len(entries))
			wg.Add(1)
			go func(workerIdx, s, e int) {
				defer wg.Done()
				errs[workerIdx] = runRange(s, e)
			}(w, lo, hi)
		}
		errs[0] = runRange(0, min(chunkSize, len(entries)))
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				waitWAL()
				return nil, err
			}
		}
	}

	// For TemplateV1, encode WAL after parallel TD1I encoding so WAL replay receives TD1I/TD1H/TD1D payloads.
	if format == DocumentFormatTemplateV1 {
		walDone = startWAL()
	}

	ownedBytes := saturatingAddNonNegativeInt64(inputBytes, int64(cap(entries))*int64(unsafe.Sizeof(noIndexBatchEntry{})))
	ownedBytes = saturatingAddNonNegativeInt64(ownedBytes, encodedDocBytes.Load())
	ownedBytes = saturatingAddNonNegativeInt64(ownedBytes, preparedInsertSchemaCopyReserveBytes)

	publishedBytes := saturatingAddNonNegativeInt64(inputBytes, encodedDocBytes.Load())
	commitBudget := prepRowCommitReserveBytes(publishedBytes, len(entries), format == DocumentFormatTemplateV1)

	walRes := waitWAL()
	if walRes.err != nil {
		return nil, walRes.err
	}
	var walPayload []byte
	var walPayloadLease *commandWALPayloadBufLease
	var walDurability backenddb.DurabilityMode
	if walPayloadBytes := int64(cap(walRes.payload)); walPayloadBytes > 0 {
		candidateOwned := saturatingAddNonNegativeInt64(ownedBytes, walPayloadBytes)
		if candidateOwned <= maxOwnedBytes && commitBudget.total <= maxOwnedBytes-candidateOwned {
			ownedBytes = candidateOwned
			walPayload = walRes.payload
			walPayloadLease = walRes.lease
			walDurability = walRes.durability
		} else {
			releaseCommandWALPayloadBuf(walRes.lease)
		}
	} else {
		releaseCommandWALPayloadBuf(walRes.lease)
	}
	if ownedBytes > maxOwnedBytes || commitBudget.total > maxOwnedBytes-ownedBytes {
		releaseCommandWALPayloadBuf(walPayloadLease)
		return nil, fmt.Errorf("%w: prepared bytes %d plus commit reserve %d exceed %d", ErrPreparedInsertResourceLimit, ownedBytes, commitBudget.total, maxOwnedBytes)
	}

	return &PreparedInsertBatch{
		mode:               prepRowInsertModeRowStore,
		collection:         c,
		meta:               preparedInsertSchemaMeta(meta),
		ids:                ids,
		documents:          documents,
		entries:            entries,
		walPayload:         walPayload,
		walPayloadLease:    walPayloadLease,
		walDurability:      walDurability,
		prepareElapsed:     time.Since(start),
		ownedBytes:         ownedBytes,
		commitReserve:      commitBudget.total,
		materializeReserve: commitBudget.materialization,
	}, nil
}

func prepRowRetryCommit(intent *backenddb.CommandWALIntent, run func() ([][]byte, error)) ([][]byte, error) {
	if intent != nil && intent.AssignedLSN() != 0 {
		return run()
	}
	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		resultIDs, err := run()
		if (intent == nil || intent.AssignedLSN() == 0) && isRetriableCollectionMutationError(err) {
			lastErr = err
			waitBeforeCollectionMutationRetry(attempt)
			continue
		}
		return resultIDs, err
	}
	return nil, collectionMutationRetryExhausted(lastErr)
}

func (p *PreparedInsertBatch) prepHybridCommitWithSealReceipt() (outIDs [][]byte, receipt PreparedInsertSealReceipt, resultErr error) {
	var intent *backenddb.CommandWALIntent
	c := p.collection
	coord := c.collectionSchemaCoordinator()
	if coord != nil {
		coord.liveDocCount.beginMutation()
		defer func() {
			if resultErr == nil {
				if len(outIDs) > 0 {
					coord.liveDocCount.endMutation(int64(len(outIDs)))
				} else {
					coord.liveDocCount.endMutationNoop()
				}
			} else if backenddb.CommitPublicationAccepted(resultErr) || errors.Is(resultErr, ErrCommitAmbiguous) {
				coord.liveDocCount.endMutationInvalidate()
			} else {
				coord.liveDocCount.endMutationNoop()
			}
		}()
	}
	defer func() {
		intent.ReleaseSealedReceipt()
		intent = nil
		p.release()
	}()
	resultIDs, err := func() ([][]byte, error) {
		unlockSchema := c.lockCollectionSchemaRead()
		defer unlockSchema()
		admissionState := c.lockCollectionCommandWALAdmission()
		admission := &admissionState
		defer admission.unlock()
		if err := c.ensureWriteDomainOpen(); err != nil {
			return nil, err
		}
		var err error
		if p.walPayload != nil && c.db != nil && c.db.CommandWALEnabled() &&
			c.db.DurabilityMode() == p.walDurability && c.currentMeta().Name == p.meta.Name {
			intent, err = c.db.NewTrustedCommandWALIntent(
				commitlog.CommandKindCollectionInsertBatchByID,
				commitlog.CommandScopeCollection,
				commitlog.PayloadFormatCollectionInsertBatchByIDV1,
				p.walPayload,
			)
		} else {
			intent, err = c.newCollectionInsertCommandWALIntent(collectionDocumentsFromNoIndexEntries(p.entries), nil, nil)
		}
		if err != nil {
			return nil, err
		}
		if intent == nil {
			return nil, ErrPreparedInsertIneligible
		}
		if err = intent.PrepareSealedReceipt(); err != nil {
			return nil, err
		}

		return prepRowRetryCommit(intent, func() ([][]byte, error) {
			unlockMutation := c.lockMutation()
			mutationLocked := true
			defer func() {
				if mutationLocked {
					unlockMutation.Unlock()
					mutationLocked = false
				}
			}()
			prevMutation, prevHeld := admission.bindMutation(&unlockMutation, &mutationLocked)
			defer admission.restoreMutation(prevMutation, prevHeld)

			if c.writeDomain != nil {
				domain := c.writeDomain
				domain.mu.RLock()
				pending := domain.count != 0 || hasBufferedNoIndexTableWritesLocked(domain) ||
					hasBufferedIndexedPendingWrites(domain) || domain.indexedAsyncFlushRunning()
				domain.mu.RUnlock()
				if pending {
					return nil, fmt.Errorf("%w: buffered collection writes must drain before prepared commit", ErrPreparedInsertResourceLimit)
				}
			}

			snap := c.db.AcquireSnapshot()
			if snap == nil {
				return nil, backenddb.ErrClosed
			}
			defer func() { _ = snap.Close() }()

			catalog, err := c.catalogForPreparedInsertSnapshot(snap, p.meta)
			if err != nil {
				return nil, err
			}
			if catalog == nil {
				return nil, errCollectionNotFound
			}
			meta := catalog.meta
			c.setMeta(meta)
			if !sameCollectionMeta(preparedInsertSchemaMeta(meta), p.meta) {
				return nil, fmt.Errorf("collections: concurrent schema modification detected for %q", p.meta.Name)
			}
			if err := c.requireColumnStoreCommandWAL(meta, intent); err != nil {
				return nil, err
			}
			if err := requireColumnStoreWriteOperationSupported(meta, ColumnPublishOperationInsert); err != nil {
				return nil, err
			}
			plannerOptions, err := collectionPlannerOptionsForDB(c.db, meta)
			if err != nil {
				return nil, err
			}
			resultIDs, err := cloneBatchDocumentIDs(p.ids)
			if err != nil {
				return nil, err
			}

			rootName := collectionPrimaryRootName(meta.Name)
			if err := rejectNoIndexBatchDocumentConflicts(snap, catalog, rootName, p.entries, nil); err != nil {
				return nil, err
			}

			var storedDocs [][]byte
			var templateRecords []templateV1Record
			if normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
				plannerOptions.learnTemplateIDs = false
				plannerOptions.allowTemplateV1Stored = false
				plannerOptions.trustedRowSchema = false
				if meta.Options.RowSchema != nil {
					compiled, cerr := c.compiledRowSchema()
					if cerr != nil {
						return nil, cerr
					}
					plannerOptions.compiledRowSchema = compiled
				}
				plannerOptions = collectionOptionsWithTemplateV1Resolver(plannerOptions, snap, catalog)
				sortedDocs := make([][]byte, len(p.entries))
				for i := range p.entries {
					sortedDocs[i] = p.entries[i].document
				}
				planScratch := acquireInsertBatchPlanScratch()
				defer releaseInsertBatchPlanScratch(planScratch)
				var prepErr error
				storedDocs, templateRecords, _, _, prepErr = prepareInsertDocumentsWithScratch(
					sortedDocs, plannerOptions, planScratch,
				)
				if prepErr != nil {
					return nil, prepErr
				}
			}

			stats := CollectionInsertStats{
				Documents:                   len(p.entries),
				RetainedPayloadPrepare:      p.prepareElapsed,
				RetainedPayloadRows:         len(p.entries),
				RetainedPayloadDeclaredRows: len(p.retained.declaredRows),
			}

			phaseStart := time.Now()
			table := newCollectionRunTable(len(p.entries))
			var rowRemainderBytes int64
			if err := applyCollectionRunEntries(table, len(p.entries), func(i int) (key, value []byte, err error) {
				doc := p.entries[i].document
				if storedDocs != nil {
					doc = storedDocs[i]
				}
				rowRemainderBytes = saturatingAddNonNegativeInt64(rowRemainderBytes, int64(len(p.entries[i].id)+len(doc)))
				return p.entries[i].id, doc, nil
			}); err != nil {
				resetCollectionRunTable(table)
				return nil, err
			}
			table.Freeze()
			stats.PrimaryRunBuild = time.Since(phaseStart)

			publishTable, pointerized, _, err := pointerizeCollectionRunTableValuesForRootWithStats(c.db, meta, rootName, table)
			if err != nil {
				resetCollectionRunTable(table)
				return nil, err
			}
			if pointerized {
				defer resetCollectionRunTable(publishTable)
			}
			iter := publishTable.NewIterator(nil, nil)
			defer func() {
				_ = iter.Close()
				resetCollectionRunTable(table)
			}()

			baseRoot := catalog.rootID(rootName)
			baseCommitSeq := snapshotCommitSeq(snap)
			baseSystemRoot := snapshotSystemRoot(snap)
			rootNames := []string{rootName}
			baseRootIDs := map[string]uint64{rootName: baseRoot}
			materializeBudget := &backenddb.OrderedRootDeltaMaterializationBudget{RemainingBytes: p.materializeReserve}
			ordered := []backenddb.OrderedRootDeltaPublishInput{
				{
					BaseRoot:              baseRoot,
					Iter:                  iter,
					StoragePolicy:         plannerOptions.dataStoragePolicy,
					MaterializeMaxEntries: len(p.entries),
					MaterializeBudget:     materializeBudget,
				},
			}

			var templateTables []memtable.Table
			var templateIters []iterator.UnsafeIterator
			defer func() {
				for _, it := range templateIters {
					_ = it.Close()
				}
				resetCollectionTables(templateTables)
			}()
			if len(templateRecords) > 0 {
				templatePlan := &insertBatchPlan{}
				if err := (insertBatchPlanner{
					collection:             meta.Name,
					templateRoot:           collectionTemplateRootName(meta.Name),
					options:                plannerOptions,
					cloneTemplateRunValues: true,
				}).emitTemplateRun(templatePlan, templateRecords); err != nil {
					return nil, err
				}
				for _, run := range templatePlan.runs {
					templateTables = append(templateTables, run.table)
					templateIter := run.table.NewIterator(nil, nil)
					templateIters = append(templateIters, templateIter)
					rootNames = append(rootNames, run.name)
					baseRootIDs[run.name] = catalog.rootID(run.name)
					ordered = append(ordered, backenddb.OrderedRootDeltaPublishInput{
						BaseRoot:              catalog.rootID(run.name),
						Iter:                  templateIter,
						StoragePolicy:         run.storagePolicy,
						MaterializeMaxEntries: run.table.Len(),
						MaterializeBudget:     materializeBudget,
					})
				}
			}

			columnDocuments := columnWriteDocumentsFromNoIndexEntries(p.entries)
			var newSystemRoot uint64
			var rootIDs []uint64
			var publishMeta CollectionMeta
			var publishRootNames []string
			publishStart := time.Now()
			err = c.withCommandWALPublishCoordinatorAdmission(intent, admission, func() error {
				return c.validateMutationRootDescriptors(snap.Pager(), snapshotUserRoot(snap), baseSystemRoot, baseCommitSeq)
			}, func() error {
				current := c.db.AcquireSnapshot()
				if current == nil {
					return backenddb.ErrClosed
				}
				defer func() { _ = current.Close() }()
				currentCatalog, refreshErr := c.catalogForPreparedInsertSnapshot(current, p.meta)
				if refreshErr != nil {
					return refreshErr
				}
				if currentCatalog == nil {
					return errCollectionNotFound
				}
				if !sameCollectionMeta(currentCatalog.meta, c.currentMeta()) {
					if !columnStoreWriteEnabled(currentCatalog.meta) ||
						!sameCollectionMetaIgnoringColumnManifestProgress(currentCatalog.meta, c.currentMeta()) {
						return fmt.Errorf("collections: concurrent schema modification detected for %q", c.currentMeta().Name)
					}
					if err := rejectNoIndexBatchDocumentConflicts(current, currentCatalog, rootName, p.entries, nil); err != nil {
						return err
					}
					c.setMeta(currentCatalog.meta)
				}
				for i, rn := range rootNames {
					rid := currentCatalog.rootID(rn)
					baseRootIDs[rn] = rid
					ordered[i].BaseRoot = rid
				}
				catalog = currentCatalog
				baseCommitSeq = snapshotCommitSeq(current)
				baseSystemRoot = snapshotSystemRoot(current)

				newSystemRoot, rootIDs, publishMeta, publishRootNames, err = c.publishRootDeltaGroupMaybeColumn(ordered, columnWritePublishInput{
					preparedInsert:     true,
					preparedTypedBatch: p.typedBatch,
					preparedTypedImage: p.preparedTypedImage,
					meta:               c.currentMeta(),
					catalog:            catalog,
					baseCommitSeq:      baseCommitSeq,
					baseSystemRoot:     baseSystemRoot,
					rootNames:          cloneColumnPublishRootNames(rootNames),
					baseRootIDs:        cloneColumnPublishBaseRootIDs(baseRootIDs),
					commandWALIntent:   intent,
					rawPublishLocked:   true,
					operation:          ColumnPublishOperationInsert,
					documents:          columnDocuments,
					rows:               len(p.entries),
					declaredRows:       p.retained.declaredRows,
					declaredRowsReady:  p.retained.declaredRowsReady,
					rowRemainderBytes:  rowRemainderBytes,
					insertStats:        &stats,
				})
				return err
			})
			stats.Publish = time.Since(publishStart)
			if err != nil {
				return nil, wrapPreparedOrderedRootLimitError(intent, err)
			}
			if len(rootIDs) != len(publishRootNames) {
				return nil, unexpectedOrderedRootCountError(c.currentMeta().Name, len(publishRootNames), len(rootIDs))
			}
			stats.Runs = len(rootNames)
			nextCatalog := cloneCatalogWithRootUpdates(catalog, publishMeta, publishRootNames, rootIDs)
			c.setMeta(publishMeta)
			c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
			c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
			if storedDocs != nil {
				for i := range p.entries {
					p.entries[i].document = storedDocs[i]
				}
			}
			c.replacePrimaryDocumentCacheAfterInsert(newSystemRoot, publishMeta, p.entries)
			c.recordInsertBatchStats(stats, insertBatchExecutionOptions{})
			err = commitAmbiguousError("PreparedInsertBatch vector index maintenance", c.notifyVectorIndexesUpsert(resultIDs))
			return resultIDs, c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
		})
	}()
	if err != nil {
		return resultIDs, PreparedInsertSealReceipt{}, err
	}
	return resultIDs, PreparedInsertSealReceipt{receipt: intent.ExactSealedReceipt()}, nil
}

func (p *PreparedInsertBatch) prepRowCommitWithSealReceipt() (outIDs [][]byte, receipt PreparedInsertSealReceipt, resultErr error) {
	var intent *backenddb.CommandWALIntent
	c := p.collection
	coord := c.collectionSchemaCoordinator()
	if coord != nil {
		coord.liveDocCount.beginMutation()
		defer func() {
			if resultErr == nil {
				if len(outIDs) > 0 {
					coord.liveDocCount.endMutation(int64(len(outIDs)))
				} else {
					coord.liveDocCount.endMutationNoop()
				}
			} else if backenddb.CommitPublicationAccepted(resultErr) || errors.Is(resultErr, ErrCommitAmbiguous) {
				coord.liveDocCount.endMutationInvalidate()
			} else {
				coord.liveDocCount.endMutationNoop()
			}
		}()
	}
	defer func() {
		intent.ReleaseSealedReceipt()
		intent = nil
		p.release()
	}()
	resultIDs, err := func() ([][]byte, error) {
		unlockSchema := c.lockCollectionSchemaRead()
		defer unlockSchema()
		admissionState := c.lockCollectionCommandWALAdmission()
		admission := &admissionState
		defer admission.unlock()
		if err := c.ensureWriteDomainOpen(); err != nil {
			return nil, err
		}

		var err error
		if c.db != nil && c.db.CommandWALEnabled() {
			if p.walPayload != nil && c.db.DurabilityMode() == p.walDurability && c.currentMeta().Name == p.meta.Name {
				intent, err = c.db.NewTrustedCommandWALIntent(
					commitlog.CommandKindCollectionInsertBatchByID,
					commitlog.CommandScopeCollection,
					commitlog.PayloadFormatCollectionInsertBatchByIDV1,
					p.walPayload,
				)
			} else {
				intent, err = c.newCollectionInsertCommandWALIntent(collectionDocumentsFromNoIndexEntries(p.entries), nil, nil)
			}
			if err != nil {
				return nil, err
			}
			if intent != nil {
				if err = intent.PrepareSealedReceipt(); err != nil {
					return nil, err
				}
			}
		}

		return prepRowRetryCommit(intent, func() ([][]byte, error) {
			unlockMutation := c.lockMutation()
			mutationLocked := true
			defer func() {
				if mutationLocked {
					unlockMutation.Unlock()
					mutationLocked = false
				}
			}()
			prevMutation, prevHeld := admission.bindMutation(&unlockMutation, &mutationLocked)
			defer admission.restoreMutation(prevMutation, prevHeld)

			if c.writeDomain != nil {
				domain := c.writeDomain
				domain.mu.RLock()
				pending := domain.count != 0 || hasBufferedNoIndexTableWritesLocked(domain) ||
					hasBufferedIndexedPendingWrites(domain) || domain.indexedAsyncFlushRunning()
				domain.mu.RUnlock()
				if pending {
					return nil, fmt.Errorf("%w: buffered collection writes must drain before prepared commit", ErrPreparedInsertResourceLimit)
				}
			}

			snap := c.db.AcquireSnapshot()
			if snap == nil {
				return nil, backenddb.ErrClosed
			}
			defer func() { _ = snap.Close() }()

			catalog, err := c.catalogForPreparedInsertSnapshot(snap, p.meta)
			if err != nil {
				return nil, err
			}
			if catalog == nil {
				return nil, errCollectionNotFound
			}
			meta := catalog.meta
			c.setMeta(meta)
			if !sameCollectionMeta(preparedInsertSchemaMeta(meta), p.meta) {
				return nil, fmt.Errorf("collections: concurrent schema modification detected for %q", p.meta.Name)
			}

			plannerOptions, err := collectionPlannerOptionsForDB(c.db, meta)
			if err != nil {
				return nil, err
			}
			resultIDs, err := cloneBatchDocumentIDs(p.ids)
			if err != nil {
				return nil, err
			}

			rootName := collectionPrimaryRootName(meta.Name)
			if err := rejectNoIndexBatchDocumentConflicts(snap, catalog, rootName, p.entries, nil); err != nil {
				return nil, err
			}

			var storedDocs [][]byte
			var templateRecords []templateV1Record
			if normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
				plannerOptions.learnTemplateIDs = false
				plannerOptions.allowTemplateV1Stored = false
				plannerOptions.trustedRowSchema = false
				if meta.Options.RowSchema != nil {
					compiled, cerr := c.compiledRowSchema()
					if cerr != nil {
						return nil, cerr
					}
					plannerOptions.compiledRowSchema = compiled
				}
				plannerOptions = collectionOptionsWithTemplateV1Resolver(plannerOptions, snap, catalog)
				sortedDocs := make([][]byte, len(p.entries))
				for i := range p.entries {
					sortedDocs[i] = p.entries[i].document
				}
				planScratch := acquireInsertBatchPlanScratch()
				defer releaseInsertBatchPlanScratch(planScratch)
				var prepErr error
				storedDocs, templateRecords, _, _, prepErr = prepareInsertDocumentsWithScratch(
					sortedDocs, plannerOptions, planScratch,
				)
				if prepErr != nil {
					return nil, prepErr
				}
			}

			stats := CollectionInsertStats{
				Documents:        len(p.entries),
				PrepareDocuments: p.prepareElapsed,
			}
			phaseStart := time.Now()
			table := newCollectionRunTable(len(p.entries))
			var deltaPayloadBytes int64
			if err := applyCollectionRunEntries(table, len(p.entries), func(i int) (key, value []byte, err error) {
				doc := p.entries[i].document
				if storedDocs != nil {
					doc = storedDocs[i]
				}
				deltaPayloadBytes = saturatingAddNonNegativeInt64(deltaPayloadBytes, int64(len(p.entries[i].id)+len(doc)))
				return p.entries[i].id, doc, nil
			}); err != nil {
				resetCollectionRunTable(table)
				return nil, err
			}
			table.Freeze()
			stats.PrimaryRunBuild = time.Since(phaseStart)

			publishTable, pointerized, _, err := pointerizeCollectionRunTableValuesForRootWithStats(c.db, meta, rootName, table)
			if err != nil {
				resetCollectionRunTable(table)
				return nil, err
			}
			if pointerized {
				defer resetCollectionRunTable(publishTable)
			}
			iter := publishTable.NewIterator(nil, nil)
			defer func() {
				_ = iter.Close()
				resetCollectionRunTable(table)
			}()

			baseRoot := catalog.rootID(rootName)
			baseCommitSeq := snapshotCommitSeq(snap)
			baseSystemRoot := snapshotSystemRoot(snap)
			var rootNamesBuf [2]string
			rootNames := append(rootNamesBuf[:0], rootName)
			baseRootIDs := map[string]uint64{rootName: baseRoot}
			materializeBudget := &backenddb.OrderedRootDeltaMaterializationBudget{RemainingBytes: p.materializeReserve}
			var orderedBuf [2]backenddb.OrderedRootDeltaPublishInput
			ordered := append(orderedBuf[:0], backenddb.OrderedRootDeltaPublishInput{
				BaseRoot:              baseRoot,
				Iter:                  iter,
				StoragePolicy:         plannerOptions.dataStoragePolicy,
				MaterializeMaxEntries: len(p.entries),
				MaterializeBudget:     materializeBudget,
			})

			var templateTables []memtable.Table
			var templateIters []iterator.UnsafeIterator
			defer func() {
				for _, it := range templateIters {
					_ = it.Close()
				}
				resetCollectionTables(templateTables)
			}()
			if len(templateRecords) > 0 {
				templatePlan := &insertBatchPlan{}
				if err := (insertBatchPlanner{
					collection:             meta.Name,
					templateRoot:           collectionTemplateRootName(meta.Name),
					options:                plannerOptions,
					cloneTemplateRunValues: true,
				}).emitTemplateRun(templatePlan, templateRecords); err != nil {
					return nil, err
				}
				for _, run := range templatePlan.runs {
					templateTables = append(templateTables, run.table)
					templateIter := run.table.NewIterator(nil, nil)
					templateIters = append(templateIters, templateIter)
					rootNames = append(rootNames, run.name)
					baseRootIDs[run.name] = catalog.rootID(run.name)
					ordered = append(ordered, backenddb.OrderedRootDeltaPublishInput{
						BaseRoot:              catalog.rootID(run.name),
						Iter:                  templateIter,
						StoragePolicy:         run.storagePolicy,
						MaterializeMaxEntries: run.table.Len(),
						MaterializeBudget:     materializeBudget,
					})
				}
			}

			profilePreparedSystem := func(sysRoot uint64, limits *backenddb.PreparedRootPublicationLimits) error {
				if err := checkPreparedInsertPublicationBase(c.db.PreparedRootPublicationBaseProfile()); err != nil {
					return err
				}
				systemKeys := make([][]byte, 0, len(rootNames)+1)
				for _, rn := range rootNames {
					systemKeys = append(systemKeys, []byte(systemCollectionRootKey(rn)))
				}
				systemKeys = append(systemKeys, []byte(systemCollectionDocumentGenerationKey(meta.Name)))
				sort.Slice(systemKeys, func(i, j int) bool { return bytes.Compare(systemKeys[i], systemKeys[j]) < 0 })
				systemProfile, err := c.db.ProfilePreparedRootPointKeys(sysRoot, backenddb.OrderedRootStorageDefault, systemKeys, preparedInsertRootPointCensusLimit)
				if err != nil {
					return fmt.Errorf("%w: prepared system root profile: %v", ErrPreparedInsertResourceLimit, err)
				}
				maxEntries, maxBytes, err := preparedInsertSystemDeltaSourceLimit(meta.Name, rootNames)
				if err != nil {
					return err
				}
				if limits != nil {
					limits.SystemPointProfile = systemProfile
					limits.MaxSystemDeltaEntries = maxEntries
					limits.MaxSystemDeltaBytes = maxBytes
				}
				return nil
			}

			var newSystemRoot uint64
			var rootIDs []uint64
			publishStart := time.Now()
			if intent != nil {
				err = c.withCommandWALPublishCoordinatorAdmission(intent, admission, func() error {
					return c.validateMutationRootDescriptors(snap.Pager(), snapshotUserRoot(snap), baseSystemRoot, baseCommitSeq)
				}, func() error {
					current := c.db.AcquireSnapshot()
					if current == nil {
						return backenddb.ErrClosed
					}
					defer func() { _ = current.Close() }()
					currentCatalog, refreshErr := c.catalogForPreparedInsertSnapshot(current, p.meta)
					if refreshErr != nil {
						return refreshErr
					}
					if currentCatalog == nil {
						return errCollectionNotFound
					}
					if !sameCollectionMeta(currentCatalog.meta, c.currentMeta()) {
						return fmt.Errorf("collections: concurrent schema modification detected for %q", c.currentMeta().Name)
					}
					for i, rn := range rootNames {
						rid := currentCatalog.rootID(rn)
						baseRootIDs[rn] = rid
						ordered[i].BaseRoot = rid
					}
					catalog = currentCatalog
					baseCommitSeq = snapshotCommitSeq(current)
					baseSystemRoot = snapshotSystemRoot(current)

					preparedLimits := preparedInsertPublicationLimits()
					preflight := func() error {
						if err := c.validateMutationRootDescriptors(current.Pager(), snapshotUserRoot(current), baseSystemRoot, baseCommitSeq); err != nil {
							return err
						}
						state, ok := c.db.StateToken()
						if !ok {
							return backenddb.ErrClosed
						}
						return profilePreparedSystem(state.SystemRootPageID, preparedLimits)
					}
					newSystemRoot, rootIDs, err = c.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextRootBuilderAndSystemDeltaBuilderWithPreparedLimits(
						ordered, preflight, intent, nil,
						func(_ backenddb.CommandWALPublishContext, rootIDs []uint64) (iterator.UnsafeIterator, error) {
							return c.buildRootDescriptorSystemDeltaIterator(baseCommitSeq, baseSystemRoot, rootNames, baseRootIDs, rootIDs)
						},
						preparedLimits,
					)
					return err
				})
			} else {
				preflight := func() error {
					if deltaPayloadBytes > p.materializeReserve {
						return fmt.Errorf("%w: ordered root delta payload %d exceeds materialize reserve %d", ErrPreparedInsertResourceLimit, deltaPayloadBytes, p.materializeReserve)
					}
					if err := c.validateMutationRootDescriptors(snap.Pager(), snapshotUserRoot(snap), baseSystemRoot, baseCommitSeq); err != nil {
						return err
					}
					state, ok := c.db.StateToken()
					if !ok {
						return backenddb.ErrClosed
					}
					return profilePreparedSystem(state.SystemRootPageID, nil)
				}
				newSystemRoot, rootIDs, err = c.db.PublishOrderedRootDeltaGroupWithPreflightAndSystemDeltaBuilder(
					ordered, preflight,
					func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
						return c.buildRootDescriptorSystemDeltaIterator(baseCommitSeq, baseSystemRoot, rootNames, baseRootIDs, rootIDs)
					},
				)
			}
			stats.Publish = time.Since(publishStart)
			if err != nil {
				return nil, wrapPreparedOrderedRootLimitError(intent, err)
			}
			if len(rootIDs) != len(rootNames) {
				return nil, unexpectedOrderedRootCountError(meta.Name, len(rootNames), len(rootIDs))
			}
			stats.Runs = len(rootNames)
			nextCatalog := cloneCatalogWithRootUpdates(catalog, meta, rootNames, rootIDs)
			c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
			c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
			if storedDocs != nil {
				for i := range p.entries {
					p.entries[i].document = storedDocs[i]
				}
			}
			c.replacePrimaryDocumentCacheAfterInsert(newSystemRoot, meta, p.entries)
			c.recordInsertBatchStats(stats, insertBatchExecutionOptions{})
			err = commitAmbiguousError("PreparedInsertBatch vector index maintenance", c.notifyVectorIndexesUpsert(resultIDs))
			return resultIDs, c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
		})
	}()
	if err != nil {
		return resultIDs, PreparedInsertSealReceipt{}, err
	}
	if intent == nil {
		return resultIDs, PreparedInsertSealReceipt{sealed: true}, nil
	}
	return resultIDs, PreparedInsertSealReceipt{receipt: intent.ExactSealedReceipt()}, nil
}
