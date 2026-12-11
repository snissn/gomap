package collections

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
	"github.com/snissn/gomap/TreeDB/node"
)

func nativeInsertEffectsTestBuildPlan(collectionName string, numDocs, numSecondary int, includeTemplate, includeIndexState bool) (*directBufferedInsertPlan, CollectionMeta) {
	meta := CollectionMeta{
		Name:    collectionName,
		Indexes: make([]IndexDefinition, numSecondary),
	}
	plan := &directBufferedInsertPlan{
		primaryRootName:    collectionPrimaryRootName(collectionName),
		templateRootName:   collectionTemplateRootName(collectionName),
		indexStateRootName: collectionIndexStateRootName(collectionName),
		primaryEntries:     make([]directBufferedRootEntry, numDocs),
		secondaryRootPlans: make([]directBufferedSecondaryRootPlan, numSecondary),
	}
	plan.rootNames = append(plan.rootNames, plan.primaryRootName)
	plan.policies = append(plan.policies, backenddb.OrderedRootStoragePolicy(1))

	for i := 0; i < numDocs; i++ {
		id := []byte(fmt.Sprintf("doc-%06d", i))
		val := []byte(fmt.Sprintf("payload-%06d", i))
		plan.primaryEntries[i] = directBufferedRootEntry{key: id, value: val, flags: node.FlagInline}
	}
	if includeTemplate {
		plan.templateEntries = []directBufferedRootEntry{
			{key: []byte("tpl-1"), value: []byte("schema-1"), flags: node.FlagInline},
		}
		plan.rootNames = append(plan.rootNames, plan.templateRootName)
		plan.policies = append(plan.policies, backenddb.OrderedRootStoragePolicy(2))
	}
	if includeIndexState {
		plan.indexStateEntries = make([]directBufferedRootEntry, numDocs)
		for i := 0; i < numDocs; i++ {
			plan.indexStateEntries[i] = directBufferedRootEntry{
				key:   plan.primaryEntries[i].key,
				value: []byte("idx-state"),
				flags: node.FlagInline,
			}
		}
		plan.rootNames = append(plan.rootNames, plan.indexStateRootName)
		plan.policies = append(plan.policies, backenddb.OrderedRootStoragePolicy(3))
	}
	for s := 0; s < numSecondary; s++ {
		idxName := fmt.Sprintf("idx_%02d", s)
		meta.Indexes[s] = IndexDefinition{Name: idxName, Field: idxName, ValueType: IndexValueBSONOrderedV2}
		rootName := collectionSecondaryRootName(collectionName, idxName)
		entries := make([]directBufferedSecondaryRootEntry, numDocs)
		for i := 0; i < numDocs; i++ {
			entries[i] = directBufferedSecondaryRootEntry{
				key:       []byte(fmt.Sprintf("k-%02d-%06d", s, i)),
				tombstone: i%7 == 0,
			}
		}
		plan.secondaryRootPlans[s] = directBufferedSecondaryRootPlan{
			rootName:   rootName,
			entries:    entries,
			indexName:  idxName,
			valueType:  IndexValueBSONOrderedV2,
			runtimeIdx: s,
		}
		plan.rootNames = append(plan.rootNames, rootName)
		plan.policies = append(plan.policies, backenddb.OrderedRootStoragePolicy(4+s))
	}
	return plan, meta
}

func nativeInsertEffectsTestAssertContiguousSlab(t *testing.T, domains []nativeJSONDomainChange) {
	t.Helper()
	mutationSize := unsafe.Sizeof(memtable.COWMutation{})
	var expectedNext uintptr
	for i, d := range domains {
		if len(d.entries) == 0 {
			continue
		}
		if cap(d.entries) != len(d.entries) {
			t.Fatalf("domain[%d] (%s): cap=%d != len=%d (missing 3-index isolation)", i, d.name, cap(d.entries), len(d.entries))
		}
		ptr := uintptr(unsafe.Pointer(unsafe.SliceData(d.entries)))
		if expectedNext != 0 && ptr != expectedNext {
			t.Fatalf("domain[%d] (%s): backing ptr %#x != expected contiguous %#x", i, d.name, ptr, expectedNext)
		}
		expectedNext = ptr + uintptr(len(d.entries))*mutationSize
	}
}

func TestNativeInsertEffectsPreCollapseAboveMaxJournalCapacity(t *testing.T) {
	t.Run("32_indexes_2500_docs", func(t *testing.T) {
		const (
			numDocs      = 2500
			numSecondary = 32
			incarnation  = uint64(42)
		)
		plan, meta := nativeInsertEffectsTestBuildPlan("docs", numDocs, numSecondary, true, true)
		primary := make([]memtable.COWMutation, numDocs)

		var admitted uint64
		admit := func(charge uint64) error {
			admitted += charge
			return nil
		}

		additional, effects, err := extractNativeInsertEffectsAndTextPtr("docs", incarnation, plan, primary, admit, nil, &meta)
		if err != nil {
			t.Fatalf("extractNativeInsertEffectsAndTextPtr: %v", err)
		}

		// Active namespaces: primary(1), template(2), index-state(3), 32 secondaries(4..35) = 35.
		wantNamespaces := 1 + 1 + 1 + numSecondary
		if len(effects) != wantNamespaces {
			t.Fatalf("len(effects)=%d, want %d", len(effects), wantNamespaces)
		}
		seen := make(map[txnhistory.Namespace]bool, len(effects))
		for i, eff := range effects {
			if eff.Kind != txnhistory.CapacityBarrierEffect {
				t.Fatalf("effects[%d].Kind=%v, want CapacityBarrierEffect", i, eff.Kind)
			}
			if eff.Key != nil || eff.End != nil {
				t.Fatalf("effects[%d] has non-nil key/end: %+v", i, eff)
			}
			if eff.Namespace.Kind != txnhistory.CollectionNamespace || eff.Namespace.Collection != incarnation || eff.Namespace.Interpretation != 1 {
				t.Fatalf("effects[%d] unexpected namespace: %+v", i, eff.Namespace)
			}
			if seen[eff.Namespace] {
				t.Fatalf("duplicate namespace in effects: %+v", eff.Namespace)
			}
			seen[eff.Namespace] = true
		}
		for domain := uint64(1); domain <= uint64(3+numSecondary); domain++ {
			ns := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: domain, Interpretation: 1}
			if !seen[ns] {
				t.Fatalf("missing namespace domain=%d", domain)
			}
		}

		// Verify primary mutations and additional domain slab layout.
		for i, row := range plan.primaryEntries {
			got := primary[i]
			if !bytes.Equal(got.Key, row.key) || !bytes.Equal(got.Value, row.value) || got.Flags != row.flags {
				t.Fatalf("primary[%d]=%+v, want key=%q val=%q flags=%d", i, got, row.key, row.value, row.flags)
			}
		}
		if len(additional) != 2+numSecondary {
			t.Fatalf("len(additional)=%d, want %d", len(additional), 2+numSecondary)
		}
		nativeInsertEffectsTestAssertContiguousSlab(t, additional)
		for s := 0; s < numSecondary; s++ {
			got := additional[2+s]
			want := plan.secondaryRootPlans[s]
			if len(got.entries) != len(want.entries) {
				t.Fatalf("secondary[%d] len=%d, want %d", s, len(got.entries), len(want.entries))
			}
			for i, row := range want.entries {
				wantFlag := byte(node.FlagInline)
				if row.tombstone {
					wantFlag = node.FlagTombstone
				}
				if !bytes.Equal(got.entries[i].Key, row.key) || got.entries[i].Flags != wantFlag {
					t.Fatalf("secondary[%d].entries[%d]=%+v, want key=%q flag=%d", s, i, got.entries[i], row.key, wantFlag)
				}
			}
		}

		// Verify admission reflects the single slab + pre-collapsed effects slice.
		extra := len(plan.templateEntries) + len(plan.indexStateEntries) + numSecondary*numDocs
		wantCharge := memtable.COWAllocationCharge(uint64(len(additional))*uint64(unsafe.Sizeof(nativeJSONDomainChange{}))) +
			memtable.COWAllocationCharge(uint64(wantNamespaces)*uint64(unsafe.Sizeof(txnhistory.Effect{}))) +
			memtable.COWAllocationCharge(uint64(extra)*uint64(unsafe.Sizeof(memtable.COWMutation{})))
		if admitted != wantCharge {
			t.Fatalf("admitted=%d, want %d", admitted, wantCharge)
		}

		// End-to-end verification in txnhistory.History at MaxJournalCapacity.
		h, err := txnhistory.New(txnhistory.MaxJournalCapacity, 64<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		prep, err := h.PrepareEffects(nil, nil, false, effects)
		if err != nil {
			t.Fatalf("txnhistory.PrepareEffects: %v", err)
		}
		if !h.Install(prep, 1) {
			t.Fatal("txnhistory.Install returned false")
		}
		if stats := h.BarrierStats(); stats.EffectCapacity != uint64(wantNamespaces) || stats.LogicalReplacement != 0 {
			t.Fatalf("txnhistory BarrierStats=%+v, want EffectCapacity=%d", stats, wantNamespaces)
		}
		if !h.PointChangedIn(0, txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: 1, Interpretation: 1}, []byte("any")) {
			t.Fatal("primary namespace did not conflict after pre-collapsed install")
		}
		if h.PointChangedIn(0, txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation + 1, Domain: 1, Interpretation: 1}, []byte("any")) {
			t.Fatal("unrelated collection falsely conflicted")
		}
	})

	t.Run("deduplicates_text_domains_and_omits_empty_primary", func(t *testing.T) {
		plan, meta := nativeInsertEffectsTestBuildPlan("docs", 0, 2, false, false)
		meta.TextIndexes = []TextIndexDefinition{
			{Name: "body", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}, Analyzer: TextAnalyzerSimple},
		}
		// Force overflow across the 2 secondary root plans with zero primary rows.
		perSec := txnhistory.MaxJournalCapacity/2 + 10
		for s := range plan.secondaryRootPlans {
			entries := make([]directBufferedSecondaryRootEntry, perSec)
			for i := range entries {
				entries[i] = directBufferedSecondaryRootEntry{key: []byte(fmt.Sprintf("s%d-%d", s, i))}
			}
			plan.secondaryRootPlans[s].entries = entries
		}
		textRoots := collectionTextRootNamesForDefinition(meta.Name, meta.TextIndexes[0])
		if len(textRoots) < 2 {
			t.Fatalf("expected >=2 text roots, got %d", len(textRoots))
		}
		textDomain0 := trimCollectionDomainPrefix(textRoots[0], meta.Name)
		textDomain1 := trimCollectionDomainPrefix(textRoots[1], meta.Name)
		textChanges := []nativeJSONDomainChange{
			{name: textDomain0, entries: []memtable.COWMutation{{Key: []byte("t1"), Flags: node.FlagInline}}},
			{name: textDomain0, entries: []memtable.COWMutation{{Key: []byte("t2"), Flags: node.FlagInline}}}, // duplicate namespace
			{name: textDomain1, entries: nil}, // empty: must NOT emit a barrier
		}

		additional, effects, err := extractNativeInsertEffectsAndTextPtr("docs", 9, plan, nil, func(uint64) error { return nil }, textChanges, &meta)
		if err != nil {
			t.Fatalf("extractNativeInsertEffectsAndTextPtr: %v", err)
		}
		if len(additional) != 2+len(textChanges) {
			t.Fatalf("len(additional)=%d, want %d", len(additional), 2+len(textChanges))
		}
		// Active distinct namespaces: secondary 0 (domain 4), secondary 1 (domain 5), textDomain0.
		// Primary is empty, textDomain1 is empty, duplicate textDomain0 is deduplicated.
		wantDomains := map[uint64]bool{
			4: true,
			5: true,
			nativeTextDomainNumber(meta, textDomain0): true,
		}
		if len(effects) != len(wantDomains) {
			t.Fatalf("len(effects)=%d, want %d (%+v)", len(effects), len(wantDomains), effects)
		}
		for _, eff := range effects {
			if eff.Kind != txnhistory.CapacityBarrierEffect {
				t.Fatalf("unexpected kind %v", eff.Kind)
			}
			if !wantDomains[eff.Namespace.Domain] {
				t.Fatalf("unexpected namespace domain %d", eff.Namespace.Domain)
			}
			delete(wantDomains, eff.Namespace.Domain)
		}
		if len(wantDomains) != 0 {
			t.Fatalf("missing domains: %v", wantDomains)
		}
	})

	t.Run("exact_capacity_boundary", func(t *testing.T) {
		for _, total := range []int{txnhistory.MaxJournalCapacity, txnhistory.MaxJournalCapacity + 1} {
			plan, meta := nativeInsertEffectsTestBuildPlan("docs", total, 0, false, false)
			primary := make([]memtable.COWMutation, total)
			admitCalls := 0
			_, effects, err := extractNativeInsertEffectsAndTextPtr("docs", 11, plan, primary, func(uint64) error {
				admitCalls++
				return nil
			}, nil, &meta)
			if err != nil {
				t.Fatalf("total=%d err=%v", total, err)
			}
			if admitCalls != 0 {
				t.Fatalf("total=%d no-index caller invoked admit %d times, want 0", total, admitCalls)
			}
			if total == txnhistory.MaxJournalCapacity {
				if len(effects) != total {
					t.Fatalf("at boundary len(effects)=%d, want %d", len(effects), total)
				}
				if effects[0].Kind != txnhistory.PointEffect || effects[total-1].Kind != txnhistory.PointEffect {
					t.Fatalf("at boundary expected PointEffect, got first=%v last=%v", effects[0].Kind, effects[total-1].Kind)
				}
			} else {
				if len(effects) != 1 || effects[0].Kind != txnhistory.CapacityBarrierEffect || effects[0].Namespace.Domain != 1 {
					t.Fatalf("above boundary got effects=%+v, want 1 primary CapacityBarrierEffect", effects)
				}
			}
		}
	})
}

func TestNativeInsertEffectsPreservesPointEffectsAtOrBelowMaxJournalCapacity(t *testing.T) {
	const (
		numDocs      = 32
		numSecondary = 4
		incarnation  = uint64(5)
	)
	plan, meta := nativeInsertEffectsTestBuildPlan("items", numDocs, numSecondary, true, true)
	meta.TextIndexes = []TextIndexDefinition{
		{Name: "title", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "title"}}, Analyzer: TextAnalyzerSimple},
	}
	textRoots := collectionTextRootNamesForDefinition(meta.Name, meta.TextIndexes[0])
	textDomain := trimCollectionDomainPrefix(textRoots[0], meta.Name)
	textChanges := []nativeJSONDomainChange{
		{name: textDomain, entries: []memtable.COWMutation{{Key: []byte("tok"), Flags: node.FlagInline}}},
	}

	primary := make([]memtable.COWMutation, numDocs)
	additional, effects, err := extractNativeInsertEffectsAndTextPtr("items", incarnation, plan, primary, func(uint64) error { return nil }, textChanges, &meta)
	if err != nil {
		t.Fatalf("extractNativeInsertEffectsAndTextPtr: %v", err)
	}

	wantEffects := numDocs + len(plan.templateEntries) + len(plan.indexStateEntries) + numSecondary*numDocs + 1
	if len(effects) != wantEffects {
		t.Fatalf("len(effects)=%d, want %d", len(effects), wantEffects)
	}
	// Verify exact PointEffect prefix ordering and RangeEffect tail.
	off := 0
	for i, row := range plan.primaryEntries {
		e := effects[off+i]
		if e.Kind != txnhistory.PointEffect || e.Namespace.Domain != 1 || !bytes.Equal(e.Key, row.key) {
			t.Fatalf("primary effect[%d]=%+v, want domain=1 key=%q", i, e, row.key)
		}
	}
	off += len(plan.primaryEntries)
	for i, row := range plan.templateEntries {
		e := effects[off+i]
		if e.Kind != txnhistory.PointEffect || e.Namespace.Domain != 2 || !bytes.Equal(e.Key, row.key) {
			t.Fatalf("template effect[%d]=%+v, want domain=2 key=%q", i, e, row.key)
		}
	}
	off += len(plan.templateEntries)
	for i, row := range plan.indexStateEntries {
		e := effects[off+i]
		if e.Kind != txnhistory.PointEffect || e.Namespace.Domain != 3 || !bytes.Equal(e.Key, row.key) {
			t.Fatalf("indexState effect[%d]=%+v, want domain=3 key=%q", i, e, row.key)
		}
	}
	off += len(plan.indexStateEntries)
	for s, sec := range plan.secondaryRootPlans {
		wantDomain := uint64(4 + s)
		for i, row := range sec.entries {
			e := effects[off+i]
			if e.Kind != txnhistory.PointEffect || e.Namespace.Domain != wantDomain || !bytes.Equal(e.Key, row.key) {
				t.Fatalf("secondary[%d] effect[%d]=%+v, want domain=%d key=%q", s, i, e, wantDomain, row.key)
			}
		}
		off += len(sec.entries)
	}
	textEff := effects[off]
	wantTextDomain := nativeTextDomainNumber(meta, textDomain)
	if textEff.Kind != txnhistory.RangeEffect || textEff.Namespace.Domain != wantTextDomain || textEff.Key != nil || textEff.End != nil {
		t.Fatalf("text effect=%+v, want RangeEffect domain=%d", textEff, wantTextDomain)
	}

	// Non-text additional domains share one contiguous backing slab with isolated capacities.
	nativeInsertEffectsTestAssertContiguousSlab(t, additional[:len(additional)-len(textChanges)])
}

// nativeInsertEffectsTestRefSecondaryRootPlans is the exact original
// runtime-major implementation used as a bit-for-bit parity oracle.
func nativeInsertEffectsTestRefSecondaryRootPlans(collectionName string, runtimes []indexRuntime, changed []preparedBatchUpdate, stats *CollectionUpdateStats) ([]directBufferedSecondaryRootPlan, int64, error) {
	if len(runtimes) == 0 || len(changed) == 0 {
		return nil, 0, nil
	}
	plans := make([]directBufferedSecondaryRootPlan, 0, len(runtimes))
	var stagedBytes int64
	for runtimeIdx, runtime := range runtimes {
		runStats := CollectionUpdateSecondaryRunStats{IndexName: runtime.def.name}
		for _, item := range changed {
			if !item.indexStateChanged || !preparedBatchUpdateIndexChanged(item, runtimeIdx) {
				continue
			}
			for _, encoded := range item.oldState.valuesAt(runtimeIdx) {
				keyBytes, err := indexEntryKeySizeForValueType(runtime.def.valueType, encoded, item.documentID)
				if err != nil {
					return nil, 0, err
				}
				if keyBytes > int(^uint(0)>>1)-runStats.KeyBytes {
					return nil, 0, errors.New("collections: index key backing too large")
				}
				runStats.Deletes++
				runStats.KeyBytes += keyBytes
			}
			for _, encoded := range item.newState.valuesAt(runtimeIdx) {
				keyBytes, err := indexEntryKeySizeForValueType(runtime.def.valueType, encoded, item.documentID)
				if err != nil {
					return nil, 0, err
				}
				if keyBytes > int(^uint(0)>>1)-runStats.KeyBytes {
					return nil, 0, errors.New("collections: index key backing too large")
				}
				runStats.Sets++
				runStats.KeyBytes += keyBytes
			}
		}
		entryCount := runStats.Deletes + runStats.Sets
		if entryCount == 0 {
			continue
		}
		plan := directBufferedSecondaryRootPlan{
			rootName:   runtimeSecondaryRootName(collectionName, runtime),
			entries:    make([]directBufferedSecondaryRootEntry, 0, entryCount),
			arena:      make([]byte, 0, runStats.KeyBytes),
			indexName:  runtime.def.name,
			valueType:  runtime.def.valueType,
			unique:     runtime.def.unique,
			deletes:    runStats.Deletes,
			sets:       runStats.Sets,
			keyBytes:   runStats.KeyBytes,
			runtimeIdx: runtimeIdx,
		}
		for _, item := range changed {
			if !item.indexStateChanged || !preparedBatchUpdateIndexChanged(item, runtimeIdx) {
				continue
			}
			for _, encoded := range item.oldState.valuesAt(runtimeIdx) {
				var key []byte
				var err error
				plan.arena, key, err = appendIndexEntryKeyForValueType(plan.arena, runtime.def.valueType, encoded, item.documentID)
				if err != nil {
					return nil, 0, err
				}
				plan.entries = append(plan.entries, directBufferedSecondaryRootEntry{key: key, tombstone: true})
			}
			for _, encoded := range item.newState.valuesAt(runtimeIdx) {
				var key []byte
				var err error
				plan.arena, key, err = appendIndexEntryKeyForValueType(plan.arena, runtime.def.valueType, encoded, item.documentID)
				if err != nil {
					return nil, 0, err
				}
				plan.entries = append(plan.entries, directBufferedSecondaryRootEntry{key: key})
			}
		}
		stagedBytes = saturatingAddNonNegativeInt64(stagedBytes, int64(runStats.KeyBytes))
		if stats != nil {
			stats.SecondaryDeleteEntries += runStats.Deletes
			stats.SecondarySetEntries += runStats.Sets
			stats.SecondaryKeyBytes += runStats.KeyBytes
			stats.SecondaryRuns = append(stats.SecondaryRuns, runStats)
			if runtimeIdx < stats.IndexStatsCount {
				stats.IndexStats[runtimeIdx].SecondaryDeletes += runStats.Deletes
				stats.IndexStats[runtimeIdx].SecondarySets += runStats.Sets
				stats.IndexStats[runtimeIdx].SecondaryKeyBytes += runStats.KeyBytes
				stats.IndexStats[runtimeIdx].SecondaryRuns++
			}
		}
		plans = append(plans, plan)
	}
	return plans, stagedBytes, nil
}

func nativeInsertEffectsTestEncodeBSONStringV2(t testing.TB, s string) []byte {
	t.Helper()
	tpe, raw, err := bson.MarshalValue(s)
	if err != nil {
		t.Fatalf("bson.MarshalValue(%q): %v", s, err)
	}
	encoded, err := encodeBSONIndexKeyComponentV2(bson.RawValue{Type: tpe, Value: raw})
	if err != nil {
		t.Fatalf("encodeBSONIndexKeyComponentV2(%q): %v", s, err)
	}
	return encoded
}

func TestDirectBufferedSecondaryRootPlansBitForBitParityAndSlabIsolation(t *testing.T) {
	for _, numRuntimes := range []int{8, 68} {
		t.Run(fmt.Sprintf("runtimes_%d", numRuntimes), func(t *testing.T) {
			runtimes := make([]indexRuntime, numRuntimes)
			for r := 0; r < numRuntimes; r++ {
				vt := IndexValueBSONOrderedV2
				if r%3 == 0 {
					vt = IndexValueString
				}
				name := fmt.Sprintf("idx_%02d", r)
				runtimes[r] = indexRuntime{
					def: indexDefinition{
						name:      name,
						field:     name,
						valueType: vt,
						unique:    r%4 == 1,
					},
					secondaryRootName: collectionSecondaryRootName("orders", name),
				}
			}

			const numDocs = 24
			changed := make([]preparedBatchUpdate, numDocs)
			for d := 0; d < numDocs; d++ {
				docID := []byte(fmt.Sprintf("id\x00%04d", d))
				oldState := make(orderedDocumentIndexState, numRuntimes)
				newState := make(orderedDocumentIndexState, numRuntimes)
				if d%6 == 5 {
					// Unchanged doc must be skipped cleanly.
					changed[d] = preparedBatchUpdate{documentID: docID, indexStateChanged: false}
					continue
				}
				var mask uint64
				for r := 0; r < numRuntimes; r++ {
					// Leave runtime 2 completely inactive across all docs.
					if r == 2 {
						continue
					}
					if (d+r)%5 == 0 {
						continue
					}
					encode := func(tag string) []byte {
						if runtimes[r].def.valueType == IndexValueBSONOrderedV2 {
							return nativeInsertEffectsTestEncodeBSONStringV2(t, tag)
						}
						return []byte(tag + "\x00")
					}
					// Runtime 0: deletes only; Runtime 1: sets only; others: mixed + multikey.
					if r != 1 && (r == 0 || d%2 == 0) {
						oldState[r] = [][]byte{encode(fmt.Sprintf("old-%d-%d", r, d))}
						if d%4 == 0 {
							oldState[r] = append(oldState[r], encode(fmt.Sprintf("old2-%d-%d", r, d)))
						}
					}
					if r != 0 && (r == 1 || d%3 != 0) {
						newState[r] = [][]byte{encode(fmt.Sprintf("new-%d-%d", r, d))}
						if d%3 == 1 {
							newState[r] = append(newState[r], encode(fmt.Sprintf("new2-%d-%d", r, d)))
						}
					}
					if r < 64 && (len(oldState[r]) > 0 || len(newState[r]) > 0) {
						mask |= uint64(1) << uint(r)
					}
				}
				changed[d] = preparedBatchUpdate{
					documentID:        docID,
					oldState:          oldState,
					newState:          newState,
					changedIndexes:    mask,
					indexStateChanged: true,
				}
			}

			refStats := CollectionUpdateStats{IndexStatsCount: maxCollectionUpdateInlineIndexStats}
			gotStats := CollectionUpdateStats{IndexStatsCount: maxCollectionUpdateInlineIndexStats}

			refPlans, refBytes, err := nativeInsertEffectsTestRefSecondaryRootPlans("orders", runtimes, changed, &refStats)
			if err != nil {
				t.Fatalf("ref error: %v", err)
			}
			gotPlans, gotBytes, err := buildDirectBufferedSecondaryRootPlans("orders", runtimes, changed, &gotStats)
			if err != nil {
				t.Fatalf("got error: %v", err)
			}

			if gotBytes != refBytes {
				t.Fatalf("stagedBytes=%d, want %d", gotBytes, refBytes)
			}
			if !reflect.DeepEqual(gotStats, refStats) {
				t.Fatalf("stats mismatch:\n got=%+v\nwant=%+v", gotStats, refStats)
			}
			if len(gotPlans) != len(refPlans) {
				t.Fatalf("len(plans)=%d, want %d", len(gotPlans), len(refPlans))
			}

			entrySize := unsafe.Sizeof(directBufferedSecondaryRootEntry{})
			var expectedNextEntry, expectedNextArena uintptr
			for i := range refPlans {
				got := gotPlans[i]
				want := refPlans[i]
				if got.rootName != want.rootName ||
					got.indexName != want.indexName ||
					got.valueType != want.valueType ||
					got.unique != want.unique ||
					got.deletes != want.deletes ||
					got.sets != want.sets ||
					got.keyBytes != want.keyBytes ||
					got.runtimeIdx != want.runtimeIdx {
					t.Fatalf("plan[%d] metadata mismatch: got=%+v want=%+v", i, got, want)
				}
				if !bytes.Equal(got.arena, want.arena) {
					t.Fatalf("plan[%d] arena mismatch", i)
				}
				if len(got.entries) != len(want.entries) {
					t.Fatalf("plan[%d] entries len=%d, want %d", i, len(got.entries), len(want.entries))
				}
				for j := range want.entries {
					if got.entries[j].tombstone != want.entries[j].tombstone || !bytes.Equal(got.entries[j].key, want.entries[j].key) {
						t.Fatalf("plan[%d].entries[%d] mismatch: got=%+v want=%+v", i, j, got.entries[j], want.entries[j])
					}
				}
				if cap(got.entries) != len(got.entries) {
					t.Fatalf("plan[%d] entries cap=%d != len=%d", i, cap(got.entries), len(got.entries))
				}
				if cap(got.arena) != len(got.arena) {
					t.Fatalf("plan[%d] arena cap=%d != len=%d", i, cap(got.arena), len(got.arena))
				}
				entryPtr := uintptr(unsafe.Pointer(unsafe.SliceData(got.entries)))
				if expectedNextEntry != 0 && entryPtr != expectedNextEntry {
					t.Fatalf("plan[%d] entries not contiguous in slab: %#x != %#x", i, entryPtr, expectedNextEntry)
				}
				expectedNextEntry = entryPtr + uintptr(len(got.entries))*entrySize

				arenaPtr := uintptr(unsafe.Pointer(unsafe.SliceData(got.arena)))
				if expectedNextArena != 0 && arenaPtr != expectedNextArena {
					t.Fatalf("plan[%d] arena not contiguous in slab: %#x != %#x", i, arenaPtr, expectedNextArena)
				}
				expectedNextArena = arenaPtr + uintptr(len(got.arena))
			}

			// Verify 3-index isolation: appending to plan[0] cannot clobber plan[1].
			if len(gotPlans) >= 2 {
				origEntry := gotPlans[1].entries[0]
				origArena0 := gotPlans[1].arena[0]
				_ = append(gotPlans[0].entries, directBufferedSecondaryRootEntry{key: []byte("clobber"), tombstone: true})
				_ = append(gotPlans[0].arena, 0xfe)
				if gotPlans[1].entries[0].tombstone != origEntry.tombstone || !bytes.Equal(gotPlans[1].entries[0].key, origEntry.key) {
					t.Fatal("appending to plan[0].entries clobbered plan[1].entries[0]")
				}
				if gotPlans[1].arena[0] != origArena0 {
					t.Fatal("appending to plan[0].arena clobbered plan[1].arena[0]")
				}
			}
		})
	}
}

func TestNativeInsertEffectsPreCollapseConcurrentWriteValidation(t *testing.T) {
	t.Run("end_to_end_disjoint_commits_and_overlap_conflicts", func(t *testing.T) {
		const (
			numSecondary = 32
			numDocs      = 2100 // 2100 * (1 primary + 1 index-state + 32 secondaries) = 71,400 > 65,536
		)
		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := owner.Close(); err != nil {
				t.Error(err)
			}
		})
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatal(err)
		}
		manager := NewCollectionManager(backend)
		t.Cleanup(func() {
			if err := manager.Close(); err != nil {
				t.Error(err)
			}
		})

		indexes := make([]IndexDefinition, numSecondary)
		for i := 0; i < numSecondary; i++ {
			name := fmt.Sprintf("f%02d", i)
			indexes[i] = IndexDefinition{Name: name, Field: name, ValueType: IndexValueString}
		}
		meta := CollectionMeta{Name: "docs", Indexes: indexes}
		if _, err := manager.CreateCollection(&meta); err != nil {
			t.Fatal(err)
		}
		c, err := manager.OpenCollection(meta.Name)
		if err != nil {
			t.Fatal(err)
		}

		var docBuf strings.Builder
		docBuf.WriteByte('{')
		for i := 0; i < numSecondary; i++ {
			if i > 0 {
				docBuf.WriteByte(',')
			}
			fmt.Fprintf(&docBuf, `"f%02d":"shared"`, i)
		}
		docBuf.WriteByte('}')
		sharedDoc := []byte(docBuf.String())

		makeBatch := func(prefix string) ([][]byte, [][]byte) {
			ids := make([][]byte, numDocs)
			docs := make([][]byte, numDocs)
			for i := 0; i < numDocs; i++ {
				ids[i] = []byte(fmt.Sprintf("%s-%04d", prefix, i))
				docs[i] = sharedDoc
			}
			return ids, docs
		}

		effectCapTotal := func() uint64 {
			raw := owner.Stats()["treedb.cache.cow.txn.barrier_effect_capacity_total"]
			if raw == "" {
				return 0
			}
			v, parseErr := strconv.ParseUint(raw, 10, 64)
			if parseErr != nil {
				t.Fatalf("parse treedb.cache.cow.txn.barrier_effect_capacity_total %q: %v", raw, parseErr)
			}
			return v
		}

		// 1. Disjoint concurrent write in the same collection advances logicalSeq
		// while the >MaxJournalCapacity batch is open; exact key validation must
		// allow the batch to commit cleanly and still install CapacityBarrierEffects.
		beforeBarriers := effectCapTotal()
		txn, err := c.nativeJSON.Begin(c.name)
		if err != nil {
			t.Fatal(err)
		}
		defer txn.Close()
		ids, docs := makeBatch("batch")
		if err := txn.InsertBatch(ids, docs); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Insert([]byte("concurrent-disjoint"), sharedDoc); err != nil {
			t.Fatalf("concurrent disjoint insert: %v", err)
		}
		if err := txn.Commit(); err != nil {
			t.Fatalf("pre-collapsed batch falsely conflicted with disjoint concurrent write: %v", err)
		}
		afterBarriers := effectCapTotal()
		wantDelta := uint64(1 + 1 + numSecondary) // primary + index-state + 32 secondaries
		if gotDelta := afterBarriers - beforeBarriers; gotDelta != wantDelta {
			t.Fatalf("barrier_effect_capacity_total delta=%d, want %d (before=%d after=%d)", gotDelta, wantDelta, beforeBarriers, afterBarriers)
		}
		for _, id := range []string{"concurrent-disjoint", "batch-0000", "batch-2099"} {
			got, err := c.Get([]byte(id))
			if err != nil || !bytes.Equal(got, sharedDoc) {
				t.Fatalf("Get(%q) = (%q, %v), want %q", id, got, err, sharedDoc)
			}
		}

		// 2. Overlapping concurrent write on a key inside the >MaxJournalCapacity
		// batch must fail with ErrConcurrentModification and publish nothing.
		txn2, err := c.nativeJSON.Begin(c.name)
		if err != nil {
			t.Fatal(err)
		}
		defer txn2.Close()
		ids2, docs2 := makeBatch("overlap")
		if err := txn2.InsertBatch(ids2, docs2); err != nil {
			t.Fatal(err)
		}
		otherDoc := []byte(`{"f00":"winner"}`)
		if _, err := c.Insert([]byte("overlap-1000"), otherDoc); err != nil {
			t.Fatalf("concurrent overlapping insert: %v", err)
		}
		if err := txn2.Commit(); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("overlapping pre-collapsed batch err=%v, want ErrConcurrentModification", err)
		}
		if _, found, err := c.GetInto([]byte("overlap-0000"), nil); err != nil || found {
			t.Fatalf("aborted batch leaked key overlap-0000: found=%v err=%v", found, err)
		}
		if got, err := c.Get([]byte("overlap-1000")); err != nil || !bytes.Equal(got, otherDoc) {
			t.Fatalf("overlap-1000 = (%q, %v), want %q", got, err, otherDoc)
		}
	})

	t.Run("secondary_key_conflict_and_zero_allocs", func(t *testing.T) {
		const incarnation = uint64(7)
		plan, meta := nativeInsertEffectsTestBuildPlan("docs", 2500, 32, true, true)
		primary := make([]memtable.COWMutation, len(plan.primaryEntries))
		additional, effects, err := extractNativeInsertEffectsAndTextPtr("docs", incarnation, plan, primary, func(uint64) error { return nil }, nil, &meta)
		if err != nil {
			t.Fatal(err)
		}
		txn := &NativeJSONTxn{count: 1}
		txn.bindings = txn.singleBinding[:1]
		txn.bindings[0] = nativeJSONTxnBinding{
			name:        "docs",
			incarnation: incarnation,
			probe:       NativeJSONRead{meta: meta},
			plan:        &nativeJSONLogicalInsert{name: "docs", incarnation: incarnation, mutations: primary, additional: additional},
			effects:     effects,
		}

		h, err := txnhistory.New(256, 1<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()

		// Disjoint writes across primary, templates, index-state, and secondary index 15.
		disjoint := []txnhistory.Effect{
			{Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: 1, Interpretation: 1}, Kind: txnhistory.PointEffect, Key: []byte("other-doc")},
			{Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: 2, Interpretation: 1}, Kind: txnhistory.PointEffect, Key: []byte("other-tpl")},
			{Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: 3, Interpretation: 1}, Kind: txnhistory.PointEffect, Key: []byte("other-doc")},
			{Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: 4 + 15, Interpretation: 1}, Kind: txnhistory.PointEffect, Key: []byte("other-sec-key")},
		}
		p, err := h.PrepareEffects(nil, nil, false, disjoint)
		if err != nil || !h.Install(p, 1) {
			t.Fatalf("install disjoint: err=%v", err)
		}
		changed, err := txn.validatePreCollapsedWriteEffects(0, h)
		if err != nil || changed {
			t.Fatalf("disjoint validatePreCollapsedWriteEffects = (%v, %v), want (false, nil)", changed, err)
		}
		allocs := testing.AllocsPerRun(5, func() {
			c, e := txn.validatePreCollapsedWriteEffects(0, h)
			if e != nil || c {
				t.Fatalf("unexpected (%v, %v)", c, e)
			}
		})
		if allocs != 0 {
			t.Fatalf("validatePreCollapsedWriteEffects allocated %.1f times, want 0", allocs)
		}

		// Secondary-only overlap on index 15, doc 1234 must be detected.
		secKey := plan.secondaryRootPlans[15].entries[1234].key
		p2, err := h.PrepareEffects(nil, nil, false, []txnhistory.Effect{{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: incarnation, Domain: 4 + 15, Interpretation: 1},
			Kind:      txnhistory.PointEffect,
			Key:       secKey,
		}})
		if err != nil || !h.Install(p2, 2) {
			t.Fatalf("install secondary overlap: err=%v", err)
		}
		changed, err = txn.validatePreCollapsedWriteEffects(1, h)
		if err != nil || !changed {
			t.Fatalf("secondary overlap validatePreCollapsedWriteEffects = (%v, %v), want (true, nil)", changed, err)
		}

		// Expired history returns ErrTooOld.
		h.Evict()
		if _, err := txn.validatePreCollapsedWriteEffects(0, h); !errors.Is(err, txnhistory.ErrTooOld) {
			t.Fatalf("expired validatePreCollapsedWriteEffects err=%v, want ErrTooOld", err)
		}
	})
}

func BenchmarkBuildDirectBufferedSecondaryRootPlans_32Indexes_2500Docs(b *testing.B) {
	const (
		numRuntimes = 32
		numDocs     = 2500
	)
	runtimes := make([]indexRuntime, numRuntimes)
	for r := 0; r < numRuntimes; r++ {
		name := fmt.Sprintf("idx_%02d", r)
		runtimes[r] = indexRuntime{
			def: indexDefinition{
				name:      name,
				field:     name,
				valueType: IndexValueBSONOrderedV2,
			},
			secondaryRootName: collectionSecondaryRootName("bench", name),
		}
	}
	encodedPool := make([][]byte, 64)
	for i := range encodedPool {
		encodedPool[i] = nativeInsertEffectsTestEncodeBSONStringV2(b, fmt.Sprintf("val-%02d", i))
	}
	changed := make([]preparedBatchUpdate, numDocs)
	allMask := (uint64(1) << numRuntimes) - 1
	for d := 0; d < numDocs; d++ {
		newState := make(orderedDocumentIndexState, numRuntimes)
		for r := 0; r < numRuntimes; r++ {
			newState[r] = [][]byte{encodedPool[(d+r)%len(encodedPool)]}
		}
		changed[d] = preparedBatchUpdate{
			documentID:        []byte(fmt.Sprintf("doc-%08d", d)),
			newState:          newState,
			changedIndexes:    allMask,
			indexStateChanged: true,
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plans, _, err := buildDirectBufferedSecondaryRootPlans("bench", runtimes, changed, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(plans) != numRuntimes {
			b.Fatalf("len(plans)=%d, want %d", len(plans), numRuntimes)
		}
	}
}

func BenchmarkExtractNativeInsertEffects_32Indexes_2500Docs(b *testing.B) {
	const (
		numDocs      = 2500
		numSecondary = 32
	)
	plan, meta := nativeInsertEffectsTestBuildPlan("bench", numDocs, numSecondary, false, true)
	primary := make([]memtable.COWMutation, numDocs)
	noAdmit := func(uint64) error { return nil }

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		additional, effects, err := extractNativeInsertEffectsAndTextPtr("bench", 1, plan, primary, noAdmit, nil, &meta)
		if err != nil {
			b.Fatal(err)
		}
		if len(additional) != 1+numSecondary || len(effects) == 0 {
			b.Fatalf("unexpected result: additional=%d effects=%d", len(additional), len(effects))
		}
	}
}
