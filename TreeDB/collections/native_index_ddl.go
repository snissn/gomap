package collections

import (
	"bytes"
	"errors"
	"reflect"
	"sort"
	"strings"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

// nativeIndexMutation is synchronous logical work belonging to the opening
// capture. It retains no mutable collection facade or physical publication role.
type nativeIndexMutation struct {
	name                        string
	incarnation, interpretation uint64
	bootstrap                   *nativeEngineVersion
	before                      CollectionMeta
	meta                        CollectionMeta
	domains                     []nativeJSONDomainChange
	catalog                     []memtable.COWMutation
	custody                     *nativeMutationCustody
	admit                       func(uint64) error
}

func (p *nativeIndexMutation) PrepareNativePublication(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	base, ok := latest.(*nativeEngineVersion)
	if latest == nil {
		base = p.bootstrap
		ok = base != nil
	}
	if !ok || exact == nil {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	old, found := base.names.Get(p.name)
	if !found || old.incarnation != p.incarnation {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrConcurrentModification
	}
	meta := p.meta
	if meta.Options.ColumnStore != nil {
		if !nativeIndexLogicalMetaEqual(*old.schema.meta, p.before) {
			return backenddb.NativeFinalizedPublication{}, backenddb.ErrConcurrentModification
		}
		// Physical typed publication can advance while this logical drop is
		// prepared. Keep its exact current manifest/configuration and change
		// only index declarations; never restore the capture's older manifest.
		meta = *old.schema.meta
		meta.Indexes = p.meta.Indexes
		meta = normalizeCollectionIndexedBufferOptions(meta)
		if err := nativeIndexSchemaScratch(meta, nil, p.admit); err != nil {
			return backenddb.NativeFinalizedPublication{}, err
		}
		encoded, err := encodeNormalizedCollectionMeta(meta)
		if err != nil {
			return backenddb.NativeFinalizedPublication{}, err
		}
		for i := range p.catalog {
			if string(p.catalog[i].Key) == systemCollectionMetaKey(p.name) {
				p.catalog[i].Value = encoded
			}
		}
		p.meta = meta
	}
	counter, err := nativeCatalogIdentityRecord(base.nextIncarnation, true)
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	for i := range p.catalog {
		if string(p.catalog[i].Key) == nativeCatalogNextIncarnationKey {
			copy(p.catalog[i].Value, counter[:])
		}
	}
	next, err := prepareNativeIndexMutation(base, old, meta, p.domains, p.catalog, p.interpretation)
	if err == nil {
		c, _ := next.collections.Get(p.incarnation)
		(nativeCollectionLifetime{}).Retain(c)
		p.custody.adoptCollection(c)
	}
	return backenddb.NativeFinalizedPublication{State: next}, err
}

// These four fields are the physical outputs of columnPublishUpdatedMeta,
// not schema. All remaining collection/column settings and index definitions
// still compare exactly, including retained representation and schema hash.
// Inputs are normalized at native capture/create or canonical metadata decode;
// comparison must not allocate normalization scratch inside a handoff promise.
func nativeIndexLogicalMetaEqual(current, before CollectionMeta) bool {
	if current.Options.ColumnStore == nil || before.Options.ColumnStore == nil {
		return collectionMetaValuesEqual(current, before)
	}
	cfg := *current.Options.ColumnStore
	prior := before.Options.ColumnStore
	nativeTypedCopyPhysicalMetadata(&cfg, prior)
	current.Options.ColumnStore = &cfg
	return collectionMetaValuesEqual(current, before)
}

// nativeTypedCopyPhysicalMetadata copies only the maintained physical build
// outputs. Both arguments borrow live schema data; destination must be a private
// caller-owned config copy. It allocates nothing and retains no aliases beyond
// those already owned by the caller's original schema/capture lifetime.
func nativeTypedCopyPhysicalMetadata(destination, physical *ColumnStoreConfig) {
	destination.ActiveManifest = physical.ActiveManifest
	destination.RecoveryAuthoritativeManifest = physical.RecoveryAuthoritativeManifest
	destination.RecoveryAuthoritativeAppliedCommandLSN = physical.RecoveryAuthoritativeAppliedCommandLSN
	destination.PhysicalMutationParts = physical.PhysicalMutationParts
}

func nativeIndexDomain(name string) bool {
	return name == "index-state" || strings.HasPrefix(name, "index/")
}

// A pure drop is an ordered subset with exactly the same index definitions.
// Index-state values encode names, so neither surviving roots nor their pending
// sources need to be rewritten when a declaration is removed.
func nativeIndexSubsetRemoval(before, after []IndexDefinition) bool {
	if len(after) >= len(before) {
		return false
	}
	next := 0
	for _, prior := range before {
		if next < len(after) && prior.Name == after[next].Name {
			if !indexDefinitionValuesEqual(prior, after[next]) {
				return false
			}
			next++
		}
	}
	return next == len(after)
}

func nativeIndexRemovedDomain(name string, after []IndexDefinition) bool {
	if name == "index-state" {
		return len(after) == 0
	}
	indexName, ok := strings.CutPrefix(name, "index/")
	if !ok {
		return false
	}
	for _, index := range after {
		if index.Name == indexName {
			return false
		}
	}
	return true
}

// Preserve the latest primary/templates and their original physical resources.
// Creation replaces schema-derived domains from the complete opening cut. Pure
// removal retains unchanged roots, source boundaries and interpretations.
func prepareNativeIndexMutation(base *nativeEngineVersion, old *nativeCollectionState, meta CollectionMeta, changes []nativeJSONDomainChange, effects []memtable.COWMutation, interpretation uint64) (next *nativeEngineVersion, resultErr error) {
	scratch, err := newNativeEnginePreparation(base, 1, len(changes), base.allocator)
	if err != nil {
		return nil, err
	}
	p := scratch.preparation
	defer func() {
		p.sealPrivateBuilders(scratch)
		p = nil
		work := scratch.Release()
		scratch = nil
		resultErr = errors.Join(resultErr, finishPrivateNative(work))
	}()
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return base.allocator.AdmitNativeBytes(n) }
	p.schema, err = newNativeSchemaState(&meta, admit)
	if err != nil {
		return nil, err
	}
	scalarSame := reflect.DeepEqual(old.schema.meta.Indexes, meta.Indexes)
	pureDrop := nativeIndexSubsetRemoval(old.schema.meta.Indexes, meta.Indexes)
	mutations := old.domains.Len() + len(changes)
	p.domainBuilder, err = cowbtree.NewOwnedMapBuilder(old.domains, mutations, nativeDomainLifetime{}, admit)
	if err != nil {
		return nil, err
	}
	p.pendingDomainBuilder, err = cowbtree.NewOwnedMapBuilder(old.pending, mutations, nativeDomainLifetime{}, admit)
	if err != nil {
		return nil, err
	}
	old.domains.Scan(func(name string, _ *nativeDomainState) bool {
		_, _, text := nativeTextDomain(name)
		if (nativeIndexDomain(name) && !scalarSame && (!pureDrop || nativeIndexRemovedDomain(name, meta.Indexes))) || nativeVectorDomainRemoved(name, meta) || (text && !nativeTextDomainDeclared(meta, name)) {
			err = p.domainBuilder.Delete(name)
			if err == nil {
				err = p.pendingDomainBuilder.Delete(name)
			}
		}
		return err == nil
	})
	if err != nil {
		return nil, err
	}
	for _, change := range changes {
		if !nativeIndexDomain(change.name) && !strings.HasPrefix(change.name, "vector-index/") && !nativeTextDomainDeclared(meta, change.name) {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		domain, e := prepareNativeDomainUpdate(nil, change.name, 0, interpretation, change.policy, change.entries, base.allocator)
		if domain != nil {
			p.ownedDomains = append(p.ownedDomains, domain)
		}
		if e != nil {
			return nil, e
		}
		if prior, found := old.domains.Get(change.name); found {
			domain.catalogRoot = prior.catalogRoot
		}
		if err = p.domainBuilder.Set(change.name, domain); err != nil {
			return nil, err
		}
		if err = p.pendingDomainBuilder.Set(change.name, domain); err != nil {
			return nil, err
		}
	}
	p.domains, p.pendingDomains = p.domainBuilder.Seal(), p.pendingDomainBuilder.Seal()
	p.domainBuilder, p.pendingDomainBuilder = nil, nil
	collection, err := newNativeCollectionState(old.incarnation, old.documentGeneration, p.schema, p.domains, p.pendingDomains, admit)
	if err != nil {
		return nil, err
	}
	p.schema, p.domains, p.pendingDomains = nil, nil, nil
	p.ownedCollections = append(p.ownedCollections, collection)
	next, err = prepareNativeCatalogReplacement(base, old, collection, effects)
	return next, err
}

// Every DDL operation conflicts on the catalog name already read by native
// transaction bindings. The facade holds its shared vector mutation gate.
func (m *NativeJSONManager) mutateIndexFamilies(owner *Collection, name string, create *IndexDefinition, remove map[string]struct{}, all bool, vector *VectorIndexDefinition, dropVector string, text *nativeTextIndexDDL) (out *CollectionMeta, resultErr error) {
	if m == nil || m.db == nil {
		return nil, backenddb.ErrClosed
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.mutateIndexFamiliesLocked(owner, name, create, remove, all, vector, dropVector, text)
}

// mutateIndexFamiliesLocked requires the manager DDL authority and vector mutation gate.
func (m *NativeJSONManager) mutateIndexFamiliesLocked(owner *Collection, name string, create *IndexDefinition, remove map[string]struct{}, all bool, vector *VectorIndexDefinition, dropVector string, text *nativeTextIndexDDL) (out *CollectionMeta, resultErr error) {
	read, err := m.Capture(name)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	if read.meta.Options.ColumnStore != nil && (create != nil || !nativeTypedMeta(read.meta)) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if vector != nil {
		normalized, e := validateNativeVectorIndexCreate(read.meta, *vector)
		if e != nil {
			return nil, e
		}
		*vector = normalized
	}
	base := read.engine
	// All temporary arrays, decoder objects and encoded bytes remain within this
	// operation receipt until private COW sources own their copies and Write returns.
	lease, err := base.allocator.AdmitNativeBytes(0)
	if err != nil {
		return nil, err
	}
	var charge uint64
	admit := func(n uint64) error {
		n = memtable.COWAllocationCharge(n)
		if n > ^uint64(0)-charge {
			return memtable.ErrCOWCapacity
		}
		if e := lease.Resize(charge + n); e != nil {
			return e
		}
		charge += n
		return nil
	}
	defer lease.Close()
	return func() (*CollectionMeta, error) {
		if err = nativeIndexSchemaScratch(read.meta, create, admit); err != nil {
			return nil, err
		}
		meta := read.meta
		var normalizedVector VectorIndexDefinition
		if text != nil {
			if !nativeTextDocumentFormat(meta.Options.DocumentFormat) || meta.Options.ColumnStore != nil {
				return nil, backenddb.ErrNativeSemanticUnsupported
			}
			if text.create != nil {
				// Admit the extra declaration before the maintained normalizer
				// allocates candidate/normalized copies and analyzer options.
				n, e := nativeTextDefinitionCharge(*text.create, 4)
				if e != nil {
					return nil, e
				}
				if e = admit(n); e != nil {
					return nil, e
				}
				meta, _, err = addTextIndexToCollectionMeta(meta, *text.create)
			} else {
				meta = *meta.copy()
				found := false
				kept := meta.TextIndexes[:0]
				for _, def := range meta.TextIndexes {
					if def.Name == text.drop {
						found = true
					} else {
						kept = append(kept, def)
					}
				}
				if !found {
					return nil, ErrIndexNotFound
				}
				meta.TextIndexes = kept
			}
			if err != nil {
				return nil, err
			}
			if err = nativeIndexSchemaScratch(meta, nil, admit); err != nil {
				return nil, err
			}
		} else if vector != nil {
			vector.SchemaGeneration = read.capture.LogicalSequence() + 1
			meta, normalizedVector, err = addVectorIndexToCollectionMeta(meta, *vector)
		} else if dropVector != "" {
			meta = *meta.copy()
			found := false
			kept := meta.VectorIndexes[:0]
			for _, def := range meta.VectorIndexes {
				if def.Name == dropVector {
					found = true
				} else {
					kept = append(kept, def)
				}
			}
			if !found {
				return nil, ErrIndexNotFound
			}
			meta.VectorIndexes = kept
		} else if create != nil {
			meta, _, err = addIndexToCollectionMeta(meta, *create)
		} else {
			meta = *meta.copy()
			kept := meta.Indexes[:0]
			dropped := 0
			for _, index := range meta.Indexes {
				_, selected := remove[index.Name]
				if all || selected {
					dropped++
				} else {
					kept = append(kept, index)
				}
			}
			if !all && dropped != len(remove) {
				return nil, ErrIndexNotFound
			}
			if dropped == 0 {
				return meta.copy(), nil
			}
			meta.Indexes = kept
		}
		if err != nil {
			return nil, err
		}
		meta, err = nativeJSONMeta(meta)
		if err != nil {
			return nil, err
		}
		var rows nativeJSONRows
		var domains []nativeJSONDomainChange
		var catalog []memtable.COWMutation
		var plan *directBufferedInsertPlan
		var logical *nativeIndexMutation
		if err = admit(uint64(unsafe.Sizeof(nativeIndexMutation{}))); err != nil {
			return nil, err
		}
		pureDrop := nativeIndexSubsetRemoval(read.meta.Indexes, meta.Indexes)
		if read.meta.Options.ColumnStore != nil && !pureDrop {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		if !pureDrop && vector == nil && dropVector == "" && text == nil {
			if err = admit(uint64(page.PageSize)); err != nil {
				return nil, err
			}
			cursor := make([]byte, page.PageSize)
			if read.domain.domain != nil {
				var start []byte
				for {
					entry, found, e := nativeJSONSeekLive(&read.domain, read, start, nil, cursor)
					if e != nil {
						return nil, e
					}
					if !found {
						break
					}
					if len(entry.Key) >= len(cursor) {
						return nil, memtable.ErrCOWCapacity
					}
					if err = admit(uint64(len(entry.Key))); err != nil {
						return nil, err
					}
					id := bytes.Clone(entry.Key)
					var value []byte
					if entry.Flags&node.FlagPointer != 0 {
						value, e = read.readValue(entry.ValuePtr, admit)
					} else {
						if e = admit(uint64(len(entry.Value))); e == nil {
							value = bytes.Clone(entry.Value)
						}
					}
					if e != nil {
						return nil, e
					}
					row, e := rows.touch(id, func([]byte) ([]byte, error) { return nil, nil }, admit)
					if e != nil {
						return nil, e
					}
					row.current = value
					n := copy(cursor, id)
					cursor[n] = 0
					start = cursor[:n+1]
				}
			}
			var scratchPeak uint64
			scratch := func(doc []byte) error {
				n, e := nativeJSONIndexedPlanCharge(meta, [][]byte{cursor}, [][]byte{doc})
				if e != nil {
					return e
				}
				if n <= scratchPeak {
					return nil
				}
				if e = admit(n - scratchPeak); e != nil {
					return e
				}
				scratchPeak = n
				return nil
			}
			var resolver templateV1Resolver
			if normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
				// Only template backfill needs this exact-capture resolver. Admit
				// its header and closure (entry, read pointer, admission function)
				// before constructing them; JSON/BSON retain their original path.
				environment := uint64(unsafe.Sizeof(struct {
					entry uintptr
					read  *NativeJSONRead
					admit func(uint64) error
				}{}))
				if err = admit(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeTemplateResolver{}))) + memtable.COWAllocationCharge(environment)); err != nil {
					return nil, err
				}
				resolver = read.templateResolver(admit)
			}
			plan, _, _, err = nativeJSONFinalRowsResolved(name, meta, &rows, admit, scratch, updateBatchModeAny, resolver)
			if err != nil {
				return nil, err
			}
			if err = admitNativeInsertArray(len(plan.primaryEntries), uint64(unsafe.Sizeof(memtable.COWMutation{})), admit); err != nil {
				return nil, err
			}
			primary := make([]memtable.COWMutation, len(plan.primaryEntries))
			domains, _, err = extractNativeInsertEffects(name, read.collection.incarnation, plan, primary, admit)
			if err != nil {
				return nil, err
			}
			if err = admitNativeInsertArray(len(meta.Indexes)+1, uint64(unsafe.Sizeof(nativeJSONDomainChange{})), admit); err != nil {
				return nil, err
			}
			complete := make([]nativeJSONDomainChange, 0, len(meta.Indexes)+1)
			for _, domain := range domains {
				if nativeIndexDomain(domain.name) {
					complete = append(complete, domain)
				}
			}
			domains = complete
			// Missing/empty index roots must also replace their old physical domain.
			for _, index := range meta.Indexes {
				if err = admit(uint64(len("index/") + len(index.Name))); err != nil {
					return nil, err
				}
				relative := "index/" + index.Name
				found := false
				for _, d := range domains {
					found = found || d.name == relative
				}
				if !found {
					policy, _ := backendRootStoragePolicy(index.StoragePolicy)
					if err = admit(uint64(unsafe.Sizeof(nativeJSONDomainChange{})) + uint64(len(relative))); err != nil {
						return nil, err
					}
					domains = append(domains, nativeJSONDomainChange{name: relative, policy: policy})
				}
			}
		}
		if vector != nil {
			if vectorIndexUsesCosineNormalizedF32V1(normalizedVector) {
				if _, _, found, e := read.namedDomainSeek("primary", nil, nil, false); e != nil {
					return nil, e
				} else if found {
					return nil, backenddb.ErrNativeSemanticUnsupported
				}
			}
			domains = append(domains, nativeJSONDomainChange{name: "vector-index/" + normalizedVector.Name})
		}

		if text != nil && text.create != nil {
			def, _ := findTextIndex(meta.TextIndexes, text.create.Name)
			domains, text.stats, err = nativeTextBackfill(read, meta, def, admit)
			if err != nil {
				return nil, err
			}
		}

		before, err := encodeNormalizedCollectionMeta(read.meta)
		if err != nil {
			return nil, err
		}
		after, err := encodeNormalizedCollectionMeta(meta)
		if err != nil {
			return nil, err
		}
		catalog, err = nativeIndexCatalogEffects(read.meta, meta, after, read.collection.incarnation, base.nextIncarnation, admit)
		if err != nil {
			return nil, err
		}
		if err = admit(uint64(22 + len(name) + len(before) + len(after))); err != nil {
			return nil, err
		}
		payload, err := commitlog.EncodeCatalogIndexMutationPayload(commitlog.CatalogIndexMutationPayload{Collection: name, Incarnation: read.collection.incarnation, BeforeMetadata: before, Metadata: after})
		if err != nil {
			return nil, err
		}
		if read.capture.LogicalSequence() == ^uint64(0) {
			return nil, memtable.ErrCOWCapacity
		}
		if err = admit(uint64(unsafe.Sizeof(backenddb.NativePreparedPublication{})) + uint64(unsafe.Sizeof(backenddb.CommandWALIntent{})) + uint64(unsafe.Sizeof(txnhistory.Effect{})) + 2*uint64(unsafe.Sizeof(txnhistory.Dependency{})) + uint64(len(name))); err != nil {
			return nil, err
		}
		custody, err := newNativeMutationCustody(0, 1, base.allocator)
		if err != nil {
			return nil, err
		}
		logical = &nativeIndexMutation{name: name, incarnation: read.collection.incarnation, interpretation: read.capture.LogicalSequence() + 1, bootstrap: base, before: read.meta, meta: meta, domains: domains, catalog: catalog, custody: custody, admit: admit}
		changed := []txnhistory.Effect{{Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace}, Kind: txnhistory.PointEffect, Key: []byte(name)}}
		dependencies := []txnhistory.Dependency{changed[0], {Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: read.collection.incarnation, Domain: 1, Interpretation: 1}, Kind: txnhistory.RangeEffect}}
		publication := &backenddb.NativePreparedPublication{Basis: read.capture.State(), StartSequence: read.capture.LogicalSequence(), Reprepare: logical, Custody: custody, Effects: changed, Dependencies: dependencies}
		intent, err := m.db.NewTrustedCommandWALIntent(commitlog.CommandKindCatalogIndexMutation, commitlog.CommandScopeCatalog, commitlog.PayloadFormatCatalogIndexMutationV1, payload)
		if err != nil {
			return nil, errors.Join(err, cancelPrivateNativePublication(publication))
		}
		result, err := m.db.WriteNativePublication(publication, intent, false)
		if result.LogicalInstalled {
		}
		if err != nil && (result.Assigned || result.LogicalInstalled) {
			err = commitAmbiguousError("native index DDL completion", err)
		}
		if !result.Consumed {
			err = errors.Join(err, cancelPrivateNativePublication(publication))
		}
		if err != nil {
			if result.LogicalInstalled {
				return logical.meta.copy(), err
			}
			return nil, err
		}
		return logical.meta.copy(), nil
	}()
}

func nativeIndexCatalogEffects(before, after CollectionMeta, encoded []byte, incarnation, next uint64, admit func(uint64) error) ([]memtable.COWMutation, error) {
	identity, err := nativeCatalogIdentityRecord(incarnation, false)
	if err != nil {
		return nil, err
	}
	counter, err := nativeCatalogIdentityRecord(next, true)
	if err != nil {
		return nil, err
	}
	if err = admit(uint64(len(after.Name)+len(nativeCatalogIncarnationPrefix)+len(nativeCatalogNextIncarnationKey)) + 32); err != nil {
		return nil, err
	}
	count := 4 + len(before.Indexes) + 2*len(before.VectorIndexes) + len(after.VectorIndexes) + 10*len(before.TextIndexes)
	if err = admitNativeInsertArray(count, uint64(unsafe.Sizeof(memtable.COWMutation{})), admit); err != nil {
		return nil, err
	}
	effects := make([]memtable.COWMutation, 0, count)
	add := func(key string, value []byte, flags byte) error {
		if e := admit(uint64(len(key)) + uint64(len(value))); e != nil {
			return e
		}
		effects = append(effects, memtable.COWMutation{Key: []byte(key), Value: value, Flags: flags})
		return nil
	}
	if err = add(systemCollectionMetaKey(after.Name), encoded, node.FlagInline); err != nil {
		return nil, err
	}
	if err = add(nativeCatalogIncarnationPrefix+after.Name, identity[:], node.FlagInline); err != nil {
		return nil, err
	}
	if err = add(nativeCatalogNextIncarnationKey, counter[:], node.FlagInline); err != nil {
		return nil, err
	}
	pureDrop := nativeIndexSubsetRemoval(before.Indexes, after.Indexes)
	for _, index := range before.Indexes {
		if reflect.DeepEqual(before.Indexes, after.Indexes) {
			continue
		}
		if pureDrop && !nativeIndexRemovedDomain("index/"+index.Name, after.Indexes) {
			continue
		}
		if err = add(systemCollectionRootKey(collectionSecondaryRootName(before.Name, index.Name)), nil, node.FlagTombstone); err != nil {
			return nil, err
		}
	}
	if !reflect.DeepEqual(before.Indexes, after.Indexes) && (!pureDrop || len(after.Indexes) == 0) {
		if err = add(systemCollectionRootKey(collectionIndexStateRootName(before.Name)), nil, node.FlagTombstone); err != nil {
			return nil, err
		}
	}
	for _, def := range after.VectorIndexes {
		if _, exists := findVectorIndex(before.VectorIndexes, def.Name); !exists {
			version := nativeVectorVersionRecord(def.SchemaGeneration, 0)
			if err = add(nativeVectorVersionKey(after.Name, def.Name), bytes.Clone(version[:]), node.FlagInline); err != nil {
				return nil, err
			}
		}
	}

	for _, def := range before.VectorIndexes {
		if nativeVectorDomainRemoved("vector-index/"+def.Name, after) {
			if err = add(systemCollectionRootKey(collectionVectorIndexRootName(before.Name, def.Name)), nil, node.FlagTombstone); err != nil {
				return nil, err
			}
			if err = add(nativeVectorVersionKey(before.Name, def.Name), nil, node.FlagTombstone); err != nil {
				return nil, err
			}
		}
	}

	for _, def := range before.TextIndexes {
		if _, exists := findTextIndex(after.TextIndexes, def.Name); exists {
			continue
		}
		// Match legacy DropTextIndex: clear both maintained version families.
		if err = admit(10 * (uint64(len(before.Name)+len(def.Name)) + 128)); err != nil {
			return nil, err
		}
		for _, root := range collectionTextAllRootNames(before.Name, def.Name) {
			if err = add(systemCollectionRootKey(root), nil, node.FlagTombstone); err != nil {
				return nil, err
			}
		}
	}

	sort.Slice(effects, func(i, j int) bool { return bytes.Compare(effects[i].Key, effects[j].Key) < 0 })
	return effects, nil
}

// Admission precedes the maintained normalization and encoding helpers. Four
// schema backings cover candidate slice growth, both normalization passes and
// the returned API copy. Normalization's name/component maps use the same
// conservative small-group/growth allowance as nativeJSONFinalPlanCharge.
// Marshal may retain its growable buffer alongside the returned encoded copy;
// both before/after images are reserved using a checked JSON byte upper bound.
func nativeIndexSchemaScratch(meta CollectionMeta, create *IndexDefinition, admit func(uint64) error) error {
	backing, err := nativeSchemaBackingCharge(reflect.ValueOf(&meta), 0)
	if err != nil {
		return err
	}
	encoded, err := nativeIndexJSONBound(reflect.ValueOf(collectionMetaDisk{Version: collectionMetaVersion, Name: meta.Name, Options: meta.Options, Indexes: meta.Indexes, VectorIndexes: meta.VectorIndexes, TextIndexes: meta.TextIndexes}), 0)
	if err != nil {
		return err
	}
	count := uint64(len(meta.Indexes))
	if create != nil {
		extra, e := nativeSchemaBackingCharge(reflect.ValueOf(create), 0)
		if e != nil {
			return e
		}
		if extra > ^uint64(0)-backing {
			return memtable.ErrCOWCapacity
		}
		backing += extra
		extra, e = nativeIndexJSONBound(reflect.ValueOf(*create), 0)
		if e != nil {
			return e
		}
		if extra >= ^uint64(0)-encoded {
			return memtable.ErrCOWCapacity
		}
		encoded += extra + 1
		count++
	}
	// Appending an index may replace a full slice with a doubled backing.
	if count > ^uint64(0)/(2*uint64(unsafe.Sizeof(IndexDefinition{}))) {
		return memtable.ErrCOWCapacity
	}
	if err = admit(count * 2 * uint64(unsafe.Sizeof(IndexDefinition{}))); err != nil {
		return err
	}
	for copy := 0; copy < 4; copy++ {
		if err = admit(backing); err != nil {
			return err
		}
	}
	for normalization := 0; normalization < 2; normalization++ {
		if err = admit(256); err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			if err = admit(768 + 256 + 768 + uint64(unsafe.Sizeof(IndexComponent{}))); err != nil {
				return err
			}
		}
	}
	// bytes.Buffer growth is bounded by twice its final size; json.Marshal
	// copies that buffer once. Reserve each actual allocation independently.
	for image := 0; image < 2; image++ {
		if encoded > ^uint64(0)/2 {
			return memtable.ErrCOWCapacity
		}
		if err = admit(2 * encoded); err != nil {
			return err
		}
		if err = admit(encoded); err != nil {
			return err
		}
	}
	return nil
}

// Metadata's finite scalar/struct/slice shape permits a no-output size census.
// Omitempty fields are included conservatively; strings may escape every byte
// as six JSON bytes. This is construction scratch, never a catalog authority.
func nativeIndexJSONBound(v reflect.Value, depth int) (uint64, error) {
	if depth > 32 {
		return 0, backenddb.ErrNativeSemanticUnsupported
	}
	var total uint64
	add := func(n uint64) error {
		if n > ^uint64(0)-total {
			return memtable.ErrCOWCapacity
		}
		total += n
		return nil
	}
	child := func(value reflect.Value) error {
		n, err := nativeIndexJSONBound(value, depth+1)
		if err != nil {
			return err
		}
		return add(n)
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return 4, nil
		}
		return nativeIndexJSONBound(v.Elem(), depth+1)
	case reflect.String:
		if uint64(v.Len()) > (^uint64(0)-2)/6 {
			return 0, memtable.ErrCOWCapacity
		}
		return 2 + 6*uint64(v.Len()), nil
	case reflect.Bool:
		return 5, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		return 24, nil
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return 4, nil
		}
		total = 2
		for i := 0; i < v.Len(); i++ {
			if err := add(1); err != nil {
				return 0, err
			}
			if err := child(v.Index(i)); err != nil {
				return 0, err
			}
		}
	case reflect.Struct:
		total = 2
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			if field.PkgPath != "" {
				continue
			}
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if name == "-" {
				continue
			}
			if name == "" {
				name = field.Name
			}
			if err := add(4 + 6*uint64(len(name))); err != nil {
				return 0, err
			}
			if err := child(v.Field(i)); err != nil {
				return 0, err
			}
		}
	case reflect.Map:
		if v.Len() != 0 {
			return 0, backenddb.ErrNativeSemanticUnsupported
		}
		return 4, nil
	default:
		return 0, backenddb.ErrNativeSemanticUnsupported
	}
	return total, nil
}

func nativeVectorDomainRemoved(name string, meta CollectionMeta) bool {
	n, ok := strings.CutPrefix(name, "vector-index/")
	if !ok {
		return false
	}
	_, found := findVectorIndex(meta.VectorIndexes, n)
	return !found
}

// Unlike a DDL owner's idempotent declaration admission, public creation
// rejects duplicate names. Keep this candidate identical to publication's check.
func validateNativeVectorIndexCreate(meta CollectionMeta, requested VectorIndexDefinition) (VectorIndexDefinition, error) {
	normalized, err := normalizeVectorIndexDefinition(requested)
	if err != nil {
		return VectorIndexDefinition{}, err
	}
	candidate := *meta.copy()
	candidate.VectorIndexes = append(candidate.VectorIndexes, normalized)
	if _, err := normalizeCollectionMeta(candidate); err != nil {
		return VectorIndexDefinition{}, err
	}
	if meta.Options.ColumnStore != nil {
		return VectorIndexDefinition{}, backenddb.ErrNativeSemanticUnsupported
	}
	if _, err := nativeJSONMeta(candidate); err != nil {
		return VectorIndexDefinition{}, err
	}
	return normalized, nil
}

func (c *Collection) nativeCreateVectorIndex(def VectorIndexDefinition) (*CollectionMeta, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	if err := c.nativeVectorIndexDDLPreflight(func(meta CollectionMeta) error {
		_, err := validateNativeVectorIndexCreate(meta, def)
		return err
	}); err != nil {
		return nil, err
	}
	if err := c.nativeJSON.db.PrepareNativeProducer(); err != nil {
		return nil, err
	}
	unlock := c.lockVectorIndexMutation()
	defer unlock()
	meta, err := c.nativeJSON.mutateIndexFamilies(c, c.name, nil, nil, false, &def, "", nil)
	if meta != nil {
		c.collectionSchemaCoordinator().hasNativeVectorIndexes.Store(len(meta.VectorIndexes) != 0)
	}
	return meta, err
}

func (c *Collection) nativeDropVectorIndex(name string) (*CollectionMeta, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	if err := c.nativeJSON.db.PrepareNativeProducer(); err != nil {
		return nil, err
	}
	unlock := c.lockVectorIndexMutation()
	defer unlock()
	meta, err := c.nativeJSON.mutateIndexFamilies(c, c.name, nil, nil, false, nil, name, nil)
	if meta != nil {
		c.collectionSchemaCoordinator().hasNativeVectorIndexes.Store(len(meta.VectorIndexes) != 0)
		c.removeColumnGraphPartitionLiveCarrier(name)
	}
	return meta, err
}
func (c *Collection) nativeMutateIndexes(create *IndexDefinition, remove map[string]struct{}, all bool) (*CollectionMeta, error) {
	if err := c.nativeJSON.db.PrepareNativeProducer(); err != nil {
		return nil, err
	}
	unlock := c.lockVectorIndexMutation()
	defer unlock()
	meta, err := c.nativeJSON.mutateIndexFamilies(c, c.name, create, remove, all, nil, "", nil)
	if meta != nil {
		if coord := c.collectionSchemaCoordinator(); coord != nil {
			coord.secondaryIndexCount.Store(int32(len(meta.Indexes)))
		}
	}
	return meta, err
}
