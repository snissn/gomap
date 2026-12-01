package collections

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sort"
	"sync"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

const (
	textV2KeyKindPosition byte = 0x22

	textV2PositionValueVersionV1 byte = 1
	textV2PositionValueVersion   byte = 2
)

type textV2PositionFieldValue struct {
	FieldIndex uint32
	Frequency  uint32
	Positions  []uint32
	Offsets    []textTokenOffset
}

type textV2PositionValue struct {
	FormatVersion uint32
	Ordinal       uint64
	Generation    uint64
	Term          string
	Fields        []textV2PositionFieldValue
}

func encodeTextV2PositionKey(ordinal uint64, term string) []byte {
	out := make([]byte, 0, 2+8+binary.MaxVarintLen64+len(term))
	return appendEncodedTextV2PositionKey(out, ordinal, term)
}

func appendEncodedTextV2PositionKey(out []byte, ordinal uint64, term string) []byte {
	out = append(out, textV2KeyVersion, textV2KeyKindPosition)
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], ordinal)
	out = append(out, buf[:]...)
	out = appendTextString(out, term)
	return out
}

func decodeTextV2PositionKey(raw []byte) (uint64, string, error) {
	if len(raw) < 10 {
		return 0, "", errMalformedTextStorage("short text-v2 position key")
	}
	if raw[0] != textV2KeyVersion {
		return 0, "", errUnsupportedTextStorageVersion("text-v2 position key", raw[0])
	}
	if raw[1] != textV2KeyKindPosition {
		return 0, "", errMalformedTextStorage("text-v2 position key kind %d", raw[1])
	}
	ordinal := binary.BigEndian.Uint64(raw[2:10])
	if ordinal == 0 {
		return 0, "", errMalformedTextStorage("text-v2 position key has zero ordinal")
	}
	cur := textCursor{buf: raw[10:]}
	term, err := cur.readString()
	if err != nil {
		return 0, "", errMalformedTextStorage("text-v2 position key term: %v", err)
	}
	if term == "" {
		return 0, "", errMalformedTextStorage("text-v2 position key missing term")
	}
	if cur.remaining() != 0 {
		return 0, "", errMalformedTextStorage("text-v2 position key trailing bytes")
	}
	return ordinal, term, nil
}

func textV2PositionFieldsSorted(fields []textV2PositionFieldValue) bool {
	for i := 1; i < len(fields); i++ {
		if fields[i].FieldIndex < fields[i-1].FieldIndex {
			return false
		}
	}
	return true
}

func encodeTextV2PositionValue(value textV2PositionValue) []byte {
	out := make([]byte, 0, estimateTextV2PositionValueLen(value, value.Fields))
	return appendEncodedTextV2PositionValue(out, value)
}

func appendEncodedTextV2PositionValue(out []byte, value textV2PositionValue) []byte {
	fields := value.Fields
	if len(fields) > 1 && !textV2PositionFieldsSorted(fields) {
		fields = append([]textV2PositionFieldValue(nil), fields...)
		sort.Slice(fields, func(i, j int) bool { return fields[i].FieldIndex < fields[j].FieldIndex })
	}
	out = append(out, textV2PositionValueVersion)
	out = appendTextUvarint(out, uint64(value.FormatVersion))
	out = appendTextUvarint(out, value.Ordinal)
	out = appendTextUvarint(out, value.Generation)
	out = appendTextV2PositionTermBinding(out, value.Term)
	out = appendTextUvarint(out, uint64(len(fields)))
	for _, field := range fields {
		out = appendTextUvarint(out, uint64(field.FieldIndex))
		out = appendTextUvarint(out, uint64(field.Frequency))
		out = appendTextV2PositionDeltas(out, field.Positions)
		out = appendTextOffsetSlice(out, field.Offsets)
	}
	return out
}

func decodeTextV2PositionValue(raw []byte) (textV2PositionValue, error) {
	return decodeTextV2PositionValueForTerm(raw, "")
}

func decodeTextV2PositionValueForTerm(raw []byte, keyTerm string) (textV2PositionValue, error) {
	var out textV2PositionValue
	if err := decodeTextV2PositionValueForTermInto(&out, nil, raw, keyTerm); err != nil {
		return textV2PositionValue{}, err
	}
	return out, nil
}

// decodeTextV2PositionValueForTermInto decodes a text-v2 position record into
// dst, reusing dst.Fields and posScratch (when non-nil) to avoid per-lookup
// slice allocations on hot phrase verification paths.
func decodeTextV2PositionValueForTermInto(dst *textV2PositionValue, posScratch *[]uint32, raw []byte, keyTerm string) error {
	if dst == nil {
		return errMalformedTextStorage("nil text-v2 position destination")
	}
	if len(raw) == 0 {
		return errMalformedTextStorage("empty text-v2 position value")
	}
	valueVersion := raw[0]
	if valueVersion != textV2PositionValueVersion && valueVersion != textV2PositionValueVersionV1 {
		return errUnsupportedTextStorageVersion("text-v2 position value", raw[0])
	}
	if valueVersion == textV2PositionValueVersion && keyTerm == "" {
		return errMalformedTextStorage("text-v2 position value v2 requires key term")
	}
	cur := textCursor{buf: raw[1:]}
	formatVersion, err := cur.readUvarint()
	if err != nil {
		return errMalformedTextStorage("text-v2 position format version: %v", err)
	}
	if formatVersion != uint64(textV2FormatVersion) {
		return errMalformedTextStorage("unsupported text-v2 position format version %d", formatVersion)
	}
	ordinal, err := cur.readUvarint()
	if err != nil {
		return errMalformedTextStorage("text-v2 position ordinal: %v", err)
	}
	generation, err := cur.readUvarint()
	if err != nil {
		return errMalformedTextStorage("text-v2 position generation: %v", err)
	}
	term := keyTerm
	if valueVersion == textV2PositionValueVersion {
		if err := readTextV2PositionTermBinding(&cur, keyTerm); err != nil {
			return err
		}
	}
	if valueVersion == textV2PositionValueVersionV1 {
		term, err = cur.readString()
		if err != nil {
			return errMalformedTextStorage("text-v2 position term: %v", err)
		}
		if keyTerm != "" && term != keyTerm {
			return errMalformedTextStorage("text-v2 position key/value term mismatch")
		}
	}
	fieldCount, err := cur.readUvarint()
	if err != nil {
		return errMalformedTextStorage("text-v2 position field count: %v", err)
	}
	if ordinal == 0 || generation == 0 || term == "" {
		return errMalformedTextStorage("text-v2 position value missing ordinal/generation/term")
	}
	if fieldCount == 0 || fieldCount > uint64(textV2PostingBlockMaxFieldCount) || fieldCount > uint64(cur.remaining()+1) {
		return errMalformedTextStorage("text-v2 position field count invalid")
	}
	fields := dst.Fields[:0]
	if cap(fields) < int(fieldCount) {
		fields = make([]textV2PositionFieldValue, 0, int(fieldCount))
	}
	if posScratch != nil {
		*posScratch = (*posScratch)[:0]
	}
	var prevField uint32
	for i := uint64(0); i < fieldCount; i++ {
		fieldIndexRaw, err := cur.readUvarint()
		if err != nil {
			return errMalformedTextStorage("text-v2 position field[%d] index: %v", i, err)
		}
		frequencyRaw, err := cur.readUvarint()
		if err != nil {
			return errMalformedTextStorage("text-v2 position field[%d] frequency: %v", i, err)
		}
		var positions []uint32
		if valueVersion == textV2PositionValueVersionV1 {
			positions, err = cur.readUint32Slice()
		} else if posScratch != nil {
			start := len(*posScratch)
			err = cur.readTextV2PositionDeltasInto(posScratch)
			if err == nil {
				positions = (*posScratch)[start:]
			}
		} else {
			positions, err = cur.readTextV2PositionDeltas()
		}
		if err != nil {
			return errMalformedTextStorage("text-v2 position field[%d] positions: %v", i, err)
		}
		offsets, err := cur.readOffsetSlice()
		if err != nil {
			return errMalformedTextStorage("text-v2 position field[%d] offsets: %v", i, err)
		}
		fieldIndex := checkedTextUint32(fieldIndexRaw)
		frequency := checkedTextUint32(frequencyRaw)
		if uint64(fieldIndex) != fieldIndexRaw || uint64(frequency) != frequencyRaw || frequency == 0 {
			return errMalformedTextStorage("text-v2 position field[%d] invalid index/frequency", i)
		}
		if i > 0 && fieldIndex <= prevField {
			return errMalformedTextStorage("text-v2 position fields not strictly increasing")
		}
		if uint32(len(positions)) != frequency {
			return errMalformedTextStorage("text-v2 position field[%d] position count %d does not match frequency %d", i, len(positions), frequency)
		}
		if len(offsets) != 0 && len(offsets) != len(positions) {
			return errMalformedTextStorage("text-v2 position field[%d] offsets/positions length mismatch", i)
		}
		for j := 1; j < len(positions); j++ {
			if positions[j] <= positions[j-1] {
				return errMalformedTextStorage("text-v2 position field[%d] positions not strictly increasing", i)
			}
		}
		fields = append(fields, textV2PositionFieldValue{FieldIndex: fieldIndex, Frequency: frequency, Positions: positions, Offsets: offsets})
		prevField = fieldIndex
	}
	if cur.remaining() != 0 {
		return errMalformedTextStorage("text-v2 position trailing bytes")
	}
	// When posScratch is reused across multiple fields, re-slice after all
	// appends so any backing-array growth cannot leave earlier fields pointing
	// to stale slices.
	if valueVersion != textV2PositionValueVersionV1 && posScratch != nil && len(fields) > 1 {
		off := 0
		base := *posScratch
		for i := range fields {
			n := len(fields[i].Positions)
			fields[i].Positions = base[off : off+n : off+n]
			off += n
		}
	}
	if len(dst.Fields) > len(fields) {
		clear(dst.Fields[len(fields):])
	}
	dst.FormatVersion = uint32(formatVersion)
	dst.Ordinal = ordinal
	dst.Generation = generation
	dst.Term = term
	dst.Fields = fields
	return nil
}

func deleteTextV2PositionEntriesForDocument(table memtable.Table, def TextIndexDefinition, ordinal uint64, state textDocumentStateValue) int {
	n, _ := deleteTextV2PositionEntriesForDocumentAdmitted(table, def, ordinal, state, nil)
	return n
}
func deleteTextV2PositionEntriesForDocumentAdmitted(table memtable.Table, def TextIndexDefinition, ordinal uint64, state textDocumentStateValue, admit func(uint64) error) (int, error) {
	if table == nil || !def.StorePositions || ordinal == 0 {
		return 0, nil
	}
	terms, err := textDocumentStateTerms(state, admit)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, term := range terms {
		if term != "" {
			table.DeleteSteal(encodeTextV2PositionKey(ordinal, term))
			count++
		}
	}
	return count, nil
}

type encodedTextV2PositionEntry struct {
	keyOff uint32
	keyLen uint32
	valOff uint32
	valLen uint32
}

type encodedTextV2DocumentPositions struct {
	slab    []byte
	entries []encodedTextV2PositionEntry
}

const (
	textV2PositionScratchMaxMapEntries = 8192
	textV2PositionScratchMaxSliceCap   = 16384
)

type textV2PositionEncodeScratch struct {
	fieldIndices []int
	byTerm       map[string][]textV2PositionFieldValue
	singleSlab   []textV2PositionFieldValue
	terms        []string
}

var textV2PositionEncodeScratchPool = sync.Pool{
	New: func() any {
		return &textV2PositionEncodeScratch{}
	},
}

func getTextV2PositionEncodeScratch() *textV2PositionEncodeScratch {
	return textV2PositionEncodeScratchPool.Get().(*textV2PositionEncodeScratch)
}

func putTextV2PositionEncodeScratch(s *textV2PositionEncodeScratch) {
	if s == nil {
		return
	}
	if len(s.byTerm) > textV2PositionScratchMaxMapEntries {
		s.byTerm = nil
	} else if s.byTerm != nil {
		clear(s.byTerm)
	}
	if cap(s.singleSlab) > textV2PositionScratchMaxSliceCap {
		s.singleSlab = nil
	} else if len(s.singleSlab) > 0 {
		clear(s.singleSlab)
		s.singleSlab = s.singleSlab[:0]
	}
	if cap(s.terms) > textV2PositionScratchMaxSliceCap {
		s.terms = nil
	} else if len(s.terms) > 0 {
		clear(s.terms)
		s.terms = s.terms[:0]
	}
	if cap(s.fieldIndices) > 256 {
		s.fieldIndices = nil
	} else {
		s.fieldIndices = s.fieldIndices[:0]
	}
	textV2PositionEncodeScratchPool.Put(s)
}

func encodeTextV2PositionEntriesForDocument(def TextIndexDefinition, ordinal, generation uint64, analysis textAnalyzedDocument) (encodedTextV2DocumentPositions, error) {
	if !def.StorePositions {
		return encodedTextV2DocumentPositions{}, nil
	}
	if ordinal == 0 || generation == 0 {
		return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position document ordinal/generation cannot be zero")
	}
	scratch := getTextV2PositionEncodeScratch()
	defer putTextV2PositionEncodeScratch(scratch)

	maxFieldTerms := 0
	totalTermFields := 0
	nonEmptyFields := 0
	singleFieldIdx := -1
	singleFieldDefIdx := -1
	if cap(scratch.fieldIndices) < len(analysis.Fields) {
		scratch.fieldIndices = make([]int, len(analysis.Fields))
	} else {
		scratch.fieldIndices = scratch.fieldIndices[:len(analysis.Fields)]
	}
	fieldIndices := scratch.fieldIndices
	for i, field := range analysis.Fields {
		fieldIndex := textV2FieldIndex(def, field.Field)
		if fieldIndex < 0 {
			return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position field %q missing from definition", field.Field)
		}
		fieldIndices[i] = fieldIndex
		if len(field.Terms) > 0 {
			nonEmptyFields++
			singleFieldIdx = i
			singleFieldDefIdx = fieldIndex
			if len(field.Terms) > maxFieldTerms {
				maxFieldTerms = len(field.Terms)
			}
			totalTermFields += len(field.Terms)
		}
	}
	if totalTermFields == 0 {
		return encodedTextV2DocumentPositions{}, nil
	}

	if nonEmptyFields == 1 {
		field := analysis.Fields[singleFieldIdx]
		terms := scratch.terms[:0]
		if cap(terms) < len(field.Terms) {
			terms = make([]string, 0, len(field.Terms))
		}
		for termName, term := range field.Terms {
			if term == nil || term.Frequency == 0 {
				continue
			}
			if uint32(len(term.Positions)) != term.Frequency {
				scratch.terms = terms
				return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position term %q field %q positions=%d frequency=%d", termName, field.Field, len(term.Positions), term.Frequency)
			}
			if def.StoreOffsets && uint32(len(term.Offsets)) != term.Frequency {
				scratch.terms = terms
				return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position term %q field %q offsets=%d frequency=%d", termName, field.Field, len(term.Offsets), term.Frequency)
			}
			terms = append(terms, termName)
		}
		scratch.terms = terms
		if len(terms) == 0 {
			return encodedTextV2DocumentPositions{}, nil
		}
		sort.Strings(terms)
		slab := make([]byte, 0, len(terms)*48)
		entries := make([]encodedTextV2PositionEntry, 0, len(terms))
		var oneField [1]textV2PositionFieldValue
		for _, termName := range terms {
			term := field.Terms[termName]
			offsets := term.Offsets
			if !def.StoreOffsets {
				offsets = nil
			}
			oneField[0] = textV2PositionFieldValue{
				FieldIndex: uint32(singleFieldDefIdx),
				Frequency:  term.Frequency,
				Positions:  term.Positions,
				Offsets:    offsets,
			}
			keyOff := len(slab)
			slab = appendEncodedTextV2PositionKey(slab, ordinal, termName)
			keyLen := len(slab) - keyOff
			valOff := len(slab)
			slab = appendEncodedTextV2PositionValue(slab, textV2PositionValue{
				FormatVersion: textV2FormatVersion,
				Ordinal:       ordinal,
				Generation:    generation,
				Term:          termName,
				Fields:        oneField[:],
			})
			valLen := len(slab) - valOff
			if uint64(len(slab)) > math.MaxUint32 {
				return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position slab overflow")
			}
			entries = append(entries, encodedTextV2PositionEntry{
				keyOff: uint32(keyOff),
				keyLen: uint32(keyLen),
				valOff: uint32(valOff),
				valLen: uint32(valLen),
			})
		}
		return encodedTextV2DocumentPositions{slab: slab, entries: entries}, nil
	}

	byTerm := scratch.byTerm
	if byTerm == nil {
		byTerm = make(map[string][]textV2PositionFieldValue, maxFieldTerms)
		scratch.byTerm = byTerm
	}
	if cap(scratch.singleSlab) < totalTermFields {
		scratch.singleSlab = make([]textV2PositionFieldValue, totalTermFields)
	} else {
		scratch.singleSlab = scratch.singleSlab[:totalTermFields]
	}
	singleSlab := scratch.singleSlab
	slabUsed := 0
	for i, field := range analysis.Fields {
		if len(field.Terms) == 0 {
			continue
		}
		fieldIndex := fieldIndices[i]
		for termName, term := range field.Terms {
			if term == nil || term.Frequency == 0 {
				continue
			}
			if uint32(len(term.Positions)) != term.Frequency {
				return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position term %q field %q positions=%d frequency=%d", termName, field.Field, len(term.Positions), term.Frequency)
			}
			offsets := term.Offsets
			if !def.StoreOffsets {
				offsets = nil
			} else if uint32(len(offsets)) != term.Frequency {
				return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position term %q field %q offsets=%d frequency=%d", termName, field.Field, len(offsets), term.Frequency)
			}
			fv := textV2PositionFieldValue{
				FieldIndex: uint32(fieldIndex),
				Frequency:  term.Frequency,
				Positions:  term.Positions,
				Offsets:    offsets,
			}
			if existing, ok := byTerm[termName]; ok {
				byTerm[termName] = append(existing, fv)
			} else {
				singleSlab[slabUsed] = fv
				byTerm[termName] = singleSlab[slabUsed : slabUsed+1 : slabUsed+1]
				slabUsed++
			}
		}
	}
	if len(byTerm) == 0 {
		return encodedTextV2DocumentPositions{}, nil
	}
	terms := scratch.terms[:0]
	if cap(terms) < len(byTerm) {
		terms = make([]string, 0, len(byTerm))
	}
	for termName := range byTerm {
		terms = append(terms, termName)
	}
	scratch.terms = terms
	sort.Strings(terms)
	slab := make([]byte, 0, len(terms)*48)
	entries := make([]encodedTextV2PositionEntry, 0, len(terms))
	for _, termName := range terms {
		keyOff := len(slab)
		slab = appendEncodedTextV2PositionKey(slab, ordinal, termName)
		keyLen := len(slab) - keyOff
		valOff := len(slab)
		slab = appendEncodedTextV2PositionValue(slab, textV2PositionValue{
			FormatVersion: textV2FormatVersion,
			Ordinal:       ordinal,
			Generation:    generation,
			Term:          termName,
			Fields:        byTerm[termName],
		})
		valLen := len(slab) - valOff
		if uint64(len(slab)) > math.MaxUint32 {
			return encodedTextV2DocumentPositions{}, errMalformedTextStorage("text-v2 position slab overflow")
		}
		entries = append(entries, encodedTextV2PositionEntry{
			keyOff: uint32(keyOff),
			keyLen: uint32(keyLen),
			valOff: uint32(valOff),
			valLen: uint32(valLen),
		})
	}
	return encodedTextV2DocumentPositions{slab: slab, entries: entries}, nil
}

func applyEncodedTextV2DocumentPositions(table memtable.Table, docs []encodedTextV2DocumentPositions) (int, uint64, error) {
	if table == nil || len(docs) == 0 {
		return 0, 0, nil
	}
	totalEntries := 0
	for i := range docs {
		totalEntries += len(docs[i].entries)
	}
	if totalEntries == 0 {
		return 0, 0, nil
	}
	var bytesWritten uint64
	if appender, ok := table.(interface {
		ApplyStealEntryFunc(count int, emit func(i int) (key, value []byte, ptr page.ValuePtr, flags byte, err error)) error
	}); ok {
		docIdx := 0
		entryIdx := 0
		for docIdx < len(docs) && len(docs[docIdx].entries) == 0 {
			docIdx++
		}
		err := appender.ApplyStealEntryFunc(totalEntries, func(_ int) ([]byte, []byte, page.ValuePtr, byte, error) {
			doc := &docs[docIdx]
			e := doc.entries[entryIdx]
			kEnd := e.keyOff + e.keyLen
			vEnd := e.valOff + e.valLen
			key := doc.slab[e.keyOff:kEnd:kEnd]
			val := doc.slab[e.valOff:vEnd:vEnd]
			bytesWritten += uint64(e.keyLen) + uint64(e.valLen)
			entryIdx++
			if entryIdx >= len(doc.entries) {
				entryIdx = 0
				docIdx++
				for docIdx < len(docs) && len(docs[docIdx].entries) == 0 {
					docIdx++
				}
			}
			return key, val, page.ValuePtr{}, node.FlagInline, nil
		})
		if err != nil {
			return 0, 0, err
		}
		return totalEntries, bytesWritten, nil
	}
	for i := range docs {
		slab := docs[i].slab
		for _, e := range docs[i].entries {
			kEnd := e.keyOff + e.keyLen
			vEnd := e.valOff + e.valLen
			table.SetSteal(slab[e.keyOff:kEnd:kEnd], slab[e.valOff:vEnd:vEnd])
			bytesWritten += uint64(e.keyLen) + uint64(e.valLen)
		}
	}
	return totalEntries, bytesWritten, nil
}

func addTextV2PositionEntriesForDocument(table memtable.Table, def TextIndexDefinition, ordinal, generation uint64, analysis textAnalyzedDocument) (int, uint64, error) {
	if table == nil || !def.StorePositions {
		return 0, 0, nil
	}
	encoded, err := encodeTextV2PositionEntriesForDocument(def, ordinal, generation, analysis)
	if err != nil {
		return 0, 0, err
	}
	if len(encoded.entries) == 0 {
		return 0, 0, nil
	}
	docs := [1]encodedTextV2DocumentPositions{encoded}
	return applyEncodedTextV2DocumentPositions(table, docs[:])
}

func addTextV2PositionEntriesForState(table memtable.Table, def TextIndexDefinition, ordinal, generation uint64, state textDocumentStateValue, admission ...func(uint64) error) (int, uint64, error) {
	if table == nil || !def.StorePositions {
		return 0, 0, nil
	}
	if ordinal == 0 || generation == 0 {
		return 0, 0, errMalformedTextStorage("text-v2 position document ordinal/generation cannot be zero")
	}
	var admit func(uint64) error
	if len(admission) > 0 {
		admit = admission[0]
	}
	byTerm := textValues[[]textV2PositionFieldValue]{admit: admit}
	for _, field := range state.Fields {
		fieldIndex := textV2FieldIndex(def, field.Field)
		if fieldIndex < 0 {
			return 0, 0, errMalformedTextStorage("text-v2 position field %q missing from definition", field.Field)
		}
		for _, term := range field.Terms {
			if term.Frequency == 0 {
				continue
			}
			if uint32(len(term.Positions)) != term.Frequency {
				return 0, 0, errMalformedTextStorage("text-v2 position term %q field %q positions=%d frequency=%d", term.Term, field.Field, len(term.Positions), term.Frequency)
			}
			offsets := term.Offsets
			if !def.StoreOffsets {
				offsets = nil
			} else if uint32(len(offsets)) != term.Frequency {
				return 0, 0, errMalformedTextStorage("text-v2 position term %q field %q offsets=%d frequency=%d", term.Term, field.Field, len(offsets), term.Frequency)
			}
			fields, err := appendTextConstructor(byTerm.get(term.Term), textV2PositionFieldValue{
				FieldIndex: uint32(fieldIndex),
				Frequency:  term.Frequency,
				Positions:  term.Positions,
				Offsets:    offsets,
			}, admit)
			if err != nil {
				return 0, 0, err
			}
			if err = byTerm.set(term.Term, fields); err != nil {
				return 0, 0, err
			}
		}
	}
	return writeTextV2PositionEntriesForDocument(table, ordinal, generation, byTerm)
}

func writeTextV2PositionEntriesForDocument(table memtable.Table, ordinal, generation uint64, byTerm textValues[[]textV2PositionFieldValue]) (int, uint64, error) {
	terms, err := byTerm.keys()
	if err != nil {
		return 0, 0, err
	}

	sort.Strings(terms)
	var bytesWritten uint64
	for _, term := range terms {
		key := encodeTextV2PositionKey(ordinal, term)
		value := encodeTextV2PositionValue(textV2PositionValue{FormatVersion: textV2FormatVersion, Ordinal: ordinal, Generation: generation, Term: term, Fields: byTerm.get(term)})
		table.SetSteal(key, value)
		bytesWritten += uint64(len(key) + len(value))
	}
	return len(terms), bytesWritten, nil
}

// textV2PositionValidation is built while TextIndexStorageStats scans the
// posting-block root. It caches one doc-map block while position keys advance
// by ordinal, avoiding repeated doc-map decodes without retaining every doc.
type textV2PositionValidation struct {
	postings map[string]textV2PositionPostingValidationPartition
	docMap   *textV2DocMapBlockValue
}

type textV2PositionPostingValidationKey struct {
	ordinal    uint64
	generation uint64
}

type textV2PositionPostingValidationEntry struct {
	posting   textV2SearchPostingValue
	duplicate bool
}

type textV2PositionPostingValidationPartition struct {
	ordinal uint64
	entry   textV2PositionPostingValidationEntry
	entries map[textV2PositionPostingValidationKey]textV2PositionPostingValidationEntry
}

func newTextV2PositionValidation() *textV2PositionValidation {
	return &textV2PositionValidation{
		postings: make(map[string]textV2PositionPostingValidationPartition),
	}
}

func (v *textV2PositionValidation) docMapCurrentAtRoot(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName string, ordinal, generation uint64) (bool, error) {
	blockStart := textV2OrdinalBlockStart(ordinal, textV2DefaultDocMapBlockSize)
	if blockStart == 0 {
		return false, errMalformedTextStorage("text-v2 invalid position ordinal %d", ordinal)
	}
	if v == nil {
		return false, nil
	}
	if v.docMap == nil || v.docMap.BlockStart != blockStart {
		raw, ok, err := collectionGetAppendAtCatalogRoot(snap, catalog, rootName, encodeTextV2BlockKey(blockStart), nil)
		if err != nil || !ok {
			return false, err
		}
		block, err := decodeTextV2DocMapBlockValue(raw)
		if err != nil {
			return false, err
		}
		if block.BlockStart != blockStart || block.BlockSize != textV2DefaultDocMapBlockSize {
			return false, errMalformedTextStorage("text-v2 position docmap block key/value mismatch")
		}
		v.docMap = &block
	}
	for _, entry := range v.docMap.Entries {
		if entry.Ordinal == ordinal {
			return !entry.tombstoned() && entry.Generation == generation, nil
		}
	}
	return false, nil
}

func (v *textV2PositionValidation) add(term string, entry textV2PostingBlockEntry, fieldCount int) error {
	if v == nil {
		return nil
	}
	posting, err := textV2SearchPostingValueFromEntry(entry, fieldCount)
	if err != nil {
		return err
	}
	partition, exists := v.postings[term]
	if !exists {
		v.postings[term] = textV2PositionPostingValidationPartition{
			ordinal: entry.Ordinal,
			entry:   textV2PositionPostingValidationEntry{posting: posting},
		}
		return nil
	}
	if partition.entries == nil {
		if partition.ordinal == entry.Ordinal && partition.entry.posting.generation == entry.Generation {
			partition.entry.duplicate = true
			v.postings[term] = partition
			return nil
		}
		partition.entries = make(map[textV2PositionPostingValidationKey]textV2PositionPostingValidationEntry, 2)
		partition.entries[textV2PositionPostingValidationKey{ordinal: partition.ordinal, generation: partition.entry.posting.generation}] = partition.entry
	}
	key := textV2PositionPostingValidationKey{ordinal: entry.Ordinal, generation: entry.Generation}
	if existing, exists := partition.entries[key]; exists {
		existing.duplicate = true
		partition.entries[key] = existing
		v.postings[term] = partition
		return nil
	}
	partition.entries[key] = textV2PositionPostingValidationEntry{posting: posting}
	v.postings[term] = partition
	return nil
}

func (v *textV2PositionValidation) lookup(term string, ordinal, generation uint64) (textV2SearchPostingValue, bool, bool) {
	if v == nil {
		return textV2SearchPostingValue{}, false, false
	}
	partition, ok := v.postings[term]
	if !ok {
		return textV2SearchPostingValue{}, false, false
	}
	if partition.entries == nil {
		if partition.ordinal != ordinal || partition.entry.posting.generation != generation {
			return textV2SearchPostingValue{}, false, false
		}
		return partition.entry.posting, true, partition.entry.duplicate
	}
	entry, ok := partition.entries[textV2PositionPostingValidationKey{ordinal: ordinal, generation: generation}]
	return entry.posting, ok, entry.duplicate
}

func validateTextV2PositionEntryAtSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, key []byte, value textV2PositionValue, status textV2IndexStatusValue, validation *textV2PositionValidation) error {
	if catalog == nil {
		return errCollectionNotFound
	}
	ordinal, term, err := decodeTextV2PositionKey(key)
	if err != nil {
		return err
	}
	if value.Ordinal != ordinal || value.Term != term {
		return errMalformedTextStorage("text-v2 position key/value mismatch")
	}
	if value.Ordinal >= status.NextOrdinal || value.Generation > status.RootGeneration {
		return errMalformedTextStorage("text-v2 position entry outside status snapshot")
	}
	if err := validateTextV2PositionValueForDefinition(value, def); err != nil {
		return err
	}
	docMapCurrent, err := validation.docMapCurrentAtRoot(snap, catalog, collectionTextV2DocMapRootName(catalog.meta.Name, def.Name), value.Ordinal, value.Generation)
	if err != nil {
		return err
	}
	if !docMapCurrent {
		return errMalformedTextStorage("text-v2 position entry ordinal %d generation %d is not current", value.Ordinal, value.Generation)
	}
	posting, ok, duplicate := validation.lookup(value.Term, value.Ordinal, value.Generation)
	if duplicate {
		return errMalformedTextStorage("duplicate text-v2 scoring posting for position ordinal %d term %q generation %d", value.Ordinal, value.Term, value.Generation)
	}
	if !ok {
		return errMalformedTextStorage("text-v2 position entry ordinal %d term %q has no matching scoring posting", value.Ordinal, value.Term)
	}
	return validateTextV2PositionValueMatchesPosting(value, def, posting)
}

func readTextV2PositionPostingAtRoot(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName, term string, ordinal, generation uint64, fieldCount int) (textV2SearchPostingValue, bool, error) {
	posting, found, _, err := readTextV2PositionPostingAtRootCounted(snap, catalog, rootName, term, ordinal, generation, fieldCount)
	return posting, found, err
}

func readTextV2PositionPostingAtRootCounted(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName, term string, ordinal, generation uint64, fieldCount int) (textV2SearchPostingValue, bool, int, error) {
	posting, found, scanned, _, err := readTextV2PositionPostingAtRootCountedBounded(snap, catalog, rootName, term, ordinal, generation, fieldCount, -1)
	return posting, found, scanned, err
}

func readTextV2PositionPostingAtRootCountedBounded(snap *backenddb.Snapshot, catalog *collectionCatalog, rootName, term string, ordinal, generation uint64, fieldCount, remaining int) (textV2SearchPostingValue, bool, int, bool, error) {
	prefix := encodeTextV2PostingBlockTermPrefix(term)
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, prefix, textSearchPrefixEnd(prefix), true)
	if err != nil || it == nil {
		return textV2SearchPostingValue{}, false, 0, false, err
	}
	defer func() { _ = it.Close() }()
	var scratch []uint32
	var found bool
	var out textV2SearchPostingValue
	var scanned int
	for it.Valid() {
		keyBytes := it.UnsafeKey()
		if !bytes.HasPrefix(keyBytes, prefix) {
			break
		}
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key, err := decodeTextV2PostingBlockKeyForPrefix(keyBytes, prefix)
		if err != nil {
			return textV2SearchPostingValue{}, false, scanned, false, err
		}
		scanner, err := newTextV2PostingBlockEntryScanner(it.UnsafeValue(), scratch)
		if err != nil {
			return textV2SearchPostingValue{}, false, scanned, false, err
		}
		if scanner.block.BlockStart != key.BlockStart || scanner.block.BlockID != key.BlockID {
			return textV2SearchPostingValue{}, false, scanned, false, errMalformedTextStorage("text-v2 position posting block key/value identity mismatch")
		}
		if ordinal < scanner.block.Summary.FirstOrdinal || ordinal > scanner.block.Summary.LastOrdinal {
			var discard textV2PostingBlockEntry
			for scanner.remaining > 0 {
				if remaining >= 0 && scanned >= remaining {
					return textV2SearchPostingValue{}, false, scanned, true, nil
				}
				if !scanner.Next(&discard) {
					break
				}
				scanned++
			}
			if err := scanner.Err(); err != nil {
				return textV2SearchPostingValue{}, false, scanned, false, err
			}
			scratch = scanner.scratch
			it.Next()
			continue
		}
		var entry textV2PostingBlockEntry
		for scanner.remaining > 0 {
			if remaining >= 0 && scanned >= remaining {
				return textV2SearchPostingValue{}, false, scanned, true, nil
			}
			if !scanner.Next(&entry) {
				break
			}
			scanned++
			if entry.Ordinal != ordinal || entry.Generation != generation {
				continue
			}
			posting, err := textV2SearchPostingValueFromEntry(entry, fieldCount)
			if err != nil {
				return textV2SearchPostingValue{}, false, scanned, false, err
			}
			if found {
				return textV2SearchPostingValue{}, false, scanned, false, errMalformedTextStorage("duplicate text-v2 scoring posting for position ordinal %d term %q generation %d", ordinal, term, generation)
			}
			out = posting
			found = true
		}
		if err := scanner.Err(); err != nil {
			return textV2SearchPostingValue{}, false, scanned, false, err
		}
		scratch = scanner.scratch
		it.Next()
	}
	if err := it.Error(); err != nil {
		return textV2SearchPostingValue{}, false, scanned, false, err
	}
	return out, found, scanned, false, nil
}

func validateTextV2PositionValueForDefinition(value textV2PositionValue, def TextIndexDefinition) error {
	if !def.StorePositions {
		return errMalformedTextStorage("text-v2 position entry present for index without store_positions")
	}
	if len(value.Fields) == 0 {
		return errMalformedTextStorage("text-v2 position value has no fields")
	}
	for _, field := range value.Fields {
		if int(field.FieldIndex) >= len(def.Fields) {
			return errMalformedTextStorage("text-v2 position field index %d outside field count %d", field.FieldIndex, len(def.Fields))
		}
		if uint32(len(field.Positions)) != field.Frequency {
			return errMalformedTextStorage("text-v2 position field %d position count %d does not match frequency %d", field.FieldIndex, len(field.Positions), field.Frequency)
		}
		if def.StoreOffsets {
			if uint32(len(field.Offsets)) != field.Frequency {
				return errMalformedTextStorage("text-v2 position field %d offset count %d does not match frequency %d", field.FieldIndex, len(field.Offsets), field.Frequency)
			}
		} else if len(field.Offsets) != 0 {
			return errMalformedTextStorage("text-v2 position field %d has offsets for index without store_offsets", field.FieldIndex)
		}
	}
	return nil
}

func validateTextV2PositionValueMatchesPosting(value textV2PositionValue, def TextIndexDefinition, posting textV2SearchPostingValue) error {
	if err := validateTextV2PositionValueForDefinition(value, def); err != nil {
		return err
	}
	seen := make(map[uint32]struct{}, len(value.Fields))
	for _, field := range value.Fields {
		if _, dup := seen[field.FieldIndex]; dup {
			return errMalformedTextStorage("text-v2 position duplicate field index %d", field.FieldIndex)
		}
		seen[field.FieldIndex] = struct{}{}
		freq := posting.fieldFrequency(int(field.FieldIndex))
		if freq == 0 {
			return errMalformedTextStorage("text-v2 position field %d not present in scoring posting", field.FieldIndex)
		}
		if field.Frequency != freq {
			return errMalformedTextStorage("text-v2 position field %d frequency %d does not match scoring frequency %d", field.FieldIndex, field.Frequency, freq)
		}
	}
	for fieldIdx := 0; fieldIdx < posting.fieldCount; fieldIdx++ {
		if posting.fieldFrequency(fieldIdx) == 0 {
			continue
		}
		if _, ok := seen[uint32(fieldIdx)]; !ok {
			return errMalformedTextStorage("text-v2 position missing field %d present in scoring posting", fieldIdx)
		}
	}
	return nil
}

func cloneTextV2PositionFields(fields []textV2PositionFieldValue) []textV2PositionFieldValue {
	if len(fields) == 0 {
		return nil
	}
	out := make([]textV2PositionFieldValue, len(fields))
	for i := range fields {
		out[i] = fields[i]
		out[i].Positions = append([]uint32(nil), fields[i].Positions...)
		out[i].Offsets = append([]textTokenOffset(nil), fields[i].Offsets...)
	}
	return out
}

func estimateTextV2PositionValueLen(value textV2PositionValue, fields []textV2PositionFieldValue) int {
	n := 1 + binary.MaxVarintLen64*4 + encodedTextV2PositionTermBindingLen(value.Term)
	for _, field := range fields {
		n += binary.MaxVarintLen64 * 2
		n += encodedTextV2PositionDeltasLen(field.Positions)
		n += encodedTextOffsetSliceLen(field.Offsets)
	}
	return n
}

const textV2PositionTermFingerprintSize = 5

func appendTextV2PositionTermBinding(out []byte, term string) []byte {
	out = appendTextUvarint(out, uint64(len(term)))
	fingerprint := textV2PositionTermFingerprint(term)
	return append(out, fingerprint[:]...)
}

func readTextV2PositionTermBinding(cur *textCursor, keyTerm string) error {
	termLen, err := cur.readUvarint()
	if err != nil {
		return errMalformedTextStorage("text-v2 position term length: %v", err)
	}
	if termLen != uint64(len(keyTerm)) {
		return errMalformedTextStorage("text-v2 position key/value term mismatch")
	}
	if cur.remaining() < textV2PositionTermFingerprintSize {
		return errMalformedTextStorage("text-v2 position term fingerprint: %v", io.ErrUnexpectedEOF)
	}
	termFingerprint := cur.buf[cur.pos : cur.pos+textV2PositionTermFingerprintSize]
	cur.pos += textV2PositionTermFingerprintSize
	wantFingerprint := textV2PositionTermFingerprint(keyTerm)
	if !bytes.Equal(termFingerprint, wantFingerprint[:]) {
		return errMalformedTextStorage("text-v2 position key/value term mismatch")
	}
	return nil
}

func encodedTextV2PositionTermBindingLen(term string) int {
	return textUvarintLen(uint64(len(term))) + textV2PositionTermFingerprintSize
}

func textV2PositionTermFingerprint(term string) [textV2PositionTermFingerprintSize]byte {
	// Store the exact term length plus a SHA-256/40 fingerprint so the compressed
	// v2 payload keeps an independent key/value term binding without
	// reintroducing the full duplicate term string.
	sum := sha256.Sum256([]byte(term))
	var out [textV2PositionTermFingerprintSize]byte
	copy(out[:], sum[:textV2PositionTermFingerprintSize])
	return out
}

func encodedTextV2PositionDeltasLen(values []uint32) int {
	n := textUvarintLen(uint64(len(values)))
	var prev uint32
	for i, value := range values {
		delta := value
		if i > 0 {
			if value <= prev {
				delta = 0
			} else {
				delta = value - prev
			}
		}
		n += textUvarintLen(uint64(delta))
		prev = value
	}
	return n
}

func appendTextV2PositionDeltas(dst []byte, values []uint32) []byte {
	dst = appendTextUvarint(dst, uint64(len(values)))
	var prev uint32
	for i, value := range values {
		delta := value
		if i > 0 {
			if value <= prev {
				delta = 0
			} else {
				delta = value - prev
			}
		}
		dst = appendTextUvarint(dst, uint64(delta))
		prev = value
	}
	return dst
}

func (c *textCursor) readTextV2PositionDeltas() ([]uint32, error) {
	var out []uint32
	if err := c.readTextV2PositionDeltasInto(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *textCursor) readTextV2PositionDeltasInto(dst *[]uint32) error {
	count, err := c.readUvarint()
	if err != nil {
		return err
	}
	if count > uint64(c.remaining()+1) {
		return errors.New("count too large")
	}
	out := *dst
	if need := len(out) + int(count); cap(out) < need {
		newCap := cap(out) * 2
		if newCap < need {
			newCap = need
		}
		grown := make([]uint32, len(out), newCap)
		copy(grown, out)
		out = grown
	}
	var prev uint32
	for i := uint64(0); i < count; i++ {
		delta, err := c.readUvarint()
		if err != nil {
			return err
		}
		if delta > uint64(^uint32(0)) {
			return errors.New("uint32 overflow")
		}
		var value uint32
		if i == 0 {
			value = uint32(delta)
		} else {
			if delta == 0 {
				return errors.New("non-increasing position delta")
			}
			if delta > uint64(^uint32(0)-prev) {
				return errors.New("uint32 overflow")
			}
			value = prev + uint32(delta)
		}
		out = append(out, value)
		prev = value
	}
	*dst = out
	return nil
}
