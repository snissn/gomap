package collections

import (
	"hash/maphash"
	"sort"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

const (
	textV2DocumentPostingInlineTerms = 16
	textV2PostingBlockMutationIDBase = uint64(1) << 63
)

func textV2PostingBlockMutationBlockIDStart(generation uint64) (uint64, error) {
	if generation == 0 || generation >= textV2PostingBlockMutationIDBase {
		return 0, errMalformedTextStorage("text-v2 posting block mutation generation %d cannot be encoded in block id namespace", generation)
	}
	return textV2PostingBlockMutationIDBase | generation, nil
}

func textV2ScoringAnalysisDefinition(def TextIndexDefinition) TextIndexDefinition {
	def.StorePositions = false
	def.StoreOffsets = false
	return def
}

type textV2PostingBatchBuilder struct {
	fieldCount uint32
	byTerm     textValues[[]textV2PostingBlockEntry]
	admit      func(uint64) error
}

type textV2DocumentPostingTerm struct {
	Term             string
	TermFrequency    uint32
	FieldFrequencies []uint32
}

type textV2DocumentPostingAccumulator struct {
	fieldCount   int
	inline       [textV2DocumentPostingInlineTerms]textV2DocumentPostingTerm
	inlineFreqs  [textV2DocumentPostingInlineTerms * 4]uint32
	freqSlab     []uint32
	terms        []textV2DocumentPostingTerm
	lookup       map[string]int
	nativeLookup *localIDIndex
	admit        func(uint64) error
}

func newTextV2DocumentPostingAccumulator(fieldCount int) textV2DocumentPostingAccumulator {
	acc := textV2DocumentPostingAccumulator{fieldCount: fieldCount}
	acc.terms = acc.inline[:0]
	return acc
}

func (a *textV2DocumentPostingAccumulator) allocFieldFreqs() []uint32 {
	n := a.fieldCount
	if len(a.freqSlab) < n {
		if a.freqSlab == nil && n <= 4 {
			a.freqSlab = a.inlineFreqs[:]
		} else {
			chunk := 32 * n
			if chunk < n {
				chunk = n
			}
			a.freqSlab = make([]uint32, chunk)
		}
	}
	out := a.freqSlab[:n:n]
	a.freqSlab = a.freqSlab[n:]
	return out
}

func (a *textV2DocumentPostingAccumulator) add(term string, fieldIndex int, frequency uint32) error {
	if frequency == 0 {
		return nil
	}
	if fieldIndex < 0 || fieldIndex >= a.fieldCount {
		return errMalformedTextStorage("text-v2 posting accumulator field index %d outside field count %d", fieldIndex, a.fieldCount)
	}
	idx := -1
	if a.nativeLookup != nil {
		if found, ok := a.nativeLookup.lookup(term); ok {
			idx = found
		}
	} else if a.lookup != nil {
		if found, ok := a.lookup[term]; ok {
			idx = found
		}
	} else {
		for i := range a.terms {
			if a.terms[i].Term == term {
				idx = i
				break
			}
		}
	}
	if idx < 0 && a.admit != nil {
		capacity, err := textTermGrowthCapacity(len(a.terms), cap(a.terms))
		if err != nil {
			return err
		}
		var charge nativeTextAdmissionSum
		if capacity != cap(a.terms) {
			charge.array(uint64(capacity), uint64(unsafe.Sizeof(textV2DocumentPostingTerm{})))
		}
		charge.array(uint64(a.fieldCount), uint64(unsafe.Sizeof(uint32(0))))
		if charge.bad {
			return memtable.ErrCOWCapacity
		}
		if a.nativeLookup == nil {
			initial, err := localIDIndexCharge(len(a.terms) + 1)
			if err != nil || initial > ^uint64(0)-charge.total {
				return memtable.ErrCOWCapacity
			}
			if err = a.admit(initial + charge.total); err != nil {
				return err
			}
			count, _ := localIDCapacity(len(a.terms) + 1)
			a.nativeLookup = &localIDIndex{cells: make([]localIDCell, count), admit: a.admit, seed: maphash.MakeSeed()}
			for i := range a.terms {
				a.nativeLookup.insert(a.terms[i].Term, i)
			}
		} else if err = a.nativeLookup.prepare(charge.total); err != nil {
			return err
		}
		if capacity != cap(a.terms) {
			next := make([]textV2DocumentPostingTerm, len(a.terms), capacity)
			copy(next, a.terms)
			a.terms = next
		}
		idx = len(a.terms)
		a.terms = append(a.terms, textV2DocumentPostingTerm{Term: term, FieldFrequencies: make([]uint32, a.fieldCount)})
		a.nativeLookup.insert(term, idx)
	} else if idx < 0 {
		idx = len(a.terms)
		a.terms = append(a.terms, textV2DocumentPostingTerm{Term: term, FieldFrequencies: a.allocFieldFreqs()})
		if a.lookup != nil {
			a.lookup[term] = idx
		} else if len(a.terms) > textV2DocumentPostingInlineTerms {
			a.lookup = make(map[string]int, len(a.terms)*2)
			for i := range a.terms {
				a.lookup[a.terms[i].Term] = i
			}
		}
	}
	entry := &a.terms[idx]
	entry.TermFrequency += frequency
	entry.FieldFrequencies[fieldIndex] += frequency
	return nil
}

func (b *textV2PostingBatchBuilder) addDocument(def TextIndexDefinition, ordinal, generation uint64, analysis textAnalyzedDocument) error {
	acc, err := b.beginDocument(def, ordinal, generation)
	if err != nil {
		return err
	}
	for _, field := range analysis.Fields {
		fieldIndex := textV2FieldIndex(def, field.Field)
		if fieldIndex < 0 {
			return errMalformedTextStorage("text-v2 posting field %q missing from definition", field.Field)
		}
		for _, term := range field.Terms {
			if term == nil {
				continue
			}
			if err := acc.add(term.Term, fieldIndex, term.Frequency); err != nil {
				return err
			}
		}
	}
	return b.finishDocument(ordinal, generation, acc)
}

func (b *textV2PostingBatchBuilder) addDocumentState(def TextIndexDefinition, ordinal, generation uint64, state textDocumentStateValue) error {
	acc, err := b.beginDocument(def, ordinal, generation)
	if err != nil {
		return err
	}
	for _, field := range state.Fields {
		fieldIndex := textV2FieldIndex(def, field.Field)
		if fieldIndex < 0 {
			return errMalformedTextStorage("text-v2 posting field %q missing from definition", field.Field)
		}
		for _, term := range field.Terms {
			if err := acc.add(term.Term, fieldIndex, term.Frequency); err != nil {
				return err
			}
		}
	}
	return b.finishDocument(ordinal, generation, acc)
}

func (b *textV2PostingBatchBuilder) beginDocument(def TextIndexDefinition, ordinal, generation uint64) (textV2DocumentPostingAccumulator, error) {
	if ordinal == 0 || generation == 0 {
		return textV2DocumentPostingAccumulator{}, errMalformedTextStorage("text-v2 posting document ordinal/generation cannot be zero")
	}
	fieldCount := len(def.Fields)
	if fieldCount == 0 || fieldCount > int(textV2PostingBlockMaxFieldCount) {
		return textV2DocumentPostingAccumulator{}, errMalformedTextStorage("text-v2 posting document field count %d invalid", fieldCount)
	}
	if b.fieldCount == 0 {
		b.fieldCount = uint32(fieldCount)
	} else if b.fieldCount != uint32(fieldCount) {
		return textV2DocumentPostingAccumulator{}, errMalformedTextStorage("text-v2 posting batch field count changed from %d to %d", b.fieldCount, fieldCount)
	}
	b.byTerm.admit = b.admit
	acc := newTextV2DocumentPostingAccumulator(fieldCount)
	acc.admit = b.admit
	return acc, nil
}

func (b *textV2PostingBatchBuilder) finishDocument(ordinal, generation uint64, acc textV2DocumentPostingAccumulator) error {
	for _, term := range acc.terms {
		if term.TermFrequency == 0 {
			continue
		}
		entry := textV2PostingBlockEntry{
			Ordinal:          ordinal,
			Generation:       generation,
			TermFrequency:    term.TermFrequency,
			FieldFrequencies: term.FieldFrequencies,
		}
		entries, err := appendTextConstructor(b.byTerm.get(term.Term), entry, b.admit)
		if err != nil {
			return err
		}
		if err = b.byTerm.set(term.Term, entries); err != nil {
			return err
		}
	}
	return nil
}

func (b *textV2PostingBatchBuilder) empty() bool {
	return b == nil || b.byTerm.len() == 0
}

func buildTextV2PostingBatchTable(table memtable.Table, builder *textV2PostingBatchBuilder, kind textV2PostingBlockKind, targetPostings uint32, blockIDStart uint64) (int, uint64, textValues[uint64], error) {
	if table == nil || builder == nil || builder.byTerm.len() == 0 {
		return 0, 0, textValues[uint64]{}, nil
	}
	terms, err := builder.byTerm.keys()
	if err != nil {
		return 0, 0, textValues[uint64]{}, err
	}
	sort.Strings(terms)
	blockCounts := textValues[uint64]{admit: builder.admit}
	var blocksWritten int
	var bytesWritten uint64
	for _, term := range terms {
		blocks, err := buildTextV2PostingBlockKVs(term, builder.byTerm.get(term), builder.fieldCount, textV2PostingBlockBuildOptions{Kind: kind, TargetPostings: targetPostings, BlockIDStart: blockIDStart, FixedBlockID: kind == textV2PostingBlockKindMicro})
		if err != nil {
			return 0, 0, textValues[uint64]{}, err
		}
		for _, kv := range blocks {
			table.SetSteal(kv.Key, kv.Value)
			blocksWritten++
			bytesWritten += uint64(len(kv.Key) + len(kv.Value))
		}
		if len(blocks) > 0 {
			if err := blockCounts.set(term, uint64(len(blocks))); err != nil {
				return 0, 0, textValues[uint64]{}, err
			}
		}
	}
	return blocksWritten, bytesWritten, blockCounts, nil
}

func textV2FieldIndex(def TextIndexDefinition, fieldName string) int {
	for i := range def.Fields {
		if def.Fields[i].Field == fieldName {
			return i
		}
	}
	return -1
}
