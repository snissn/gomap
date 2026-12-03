package collections

import (
	"context"
	"fmt"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// VectorIndexStatus reports the operational state of one declared collection
// vector index. Status checks may inspect the persisted graph root and are
// intended for operational paths, not search hot paths.
type VectorIndexStatus struct {
	Definition            VectorIndexDefinition
	Name                  string
	Strategy              VectorIndexStrategy
	State                 VectorIndexState
	Reason                VectorIndexReason
	Loaded                bool
	RootName              string
	RootID                uint64
	ExactFallbackReason   string
	Registered            bool
	Stats                 VectorIndexStats
	RebuildNeeded         bool
	Duration              time.Duration
	ColumnGraphBuild      ColumnGraphBuildTiming
	OnlineDeltaActive     bool
	OnlineDeltaVectors    int
	OnlineDeltaTombstones int
	BaseGraphGeneration   uint64
}

// ColumnGraphBuildTiming records completed named rebuild stages.
// Asset preparation and publication overlap because the command-WAL publisher
// invokes the preparation callback; sync durations are nested producer work.
// It is populated only for a successful column_graph rebuild.
type ColumnGraphBuildTiming struct {
	Total                     time.Duration
	Snapshot                  time.Duration
	RowExtraction             time.Duration
	AdjacencyBuild            time.Duration
	LocalityRemap             time.Duration
	AssetPreparation          time.Duration
	InvNormPreparation        time.Duration
	AdjacencyStatePreparation time.Duration
	RowRefPreparation         time.Duration
	DocumentIDPreparation     time.Duration
	QuantizedPreparation      time.Duration
	SearchPackPreparation     time.Duration
	ManifestFinalization      time.Duration
	FileSync                  time.Duration
	FileSyncCount             uint64
	NamespaceSync             time.Duration
	NamespaceSyncCount        uint64
	Publication               time.Duration
	// ConstructionDecisions is present only when the owning CollectionManager
	// enabled bounded construction diagnostics for this rebuild.
	ConstructionDecisions *VectorIndexConstructionDecisionSnapshot
}

// VectorIndexStatus returns persisted-root and runtime status for a declared
// vector index.
func (c *Collection) VectorIndexStatus(name string) (VectorIndexStatus, error) {
	status, err := c.vectorIndexStatus(name, true)
	if err != nil {
		return status, err
	}
	return status, nil
}

// RebuildVectorIndex scans canonical collection documents, rebuilds the
// declared HNSW graph, and publishes a full native vector-index root. It is an
// operational maintenance call: collection writes wait during construction.
// In command-WAL mode, final publication briefly releases mutation ownership
// to drain earlier commands without a checkpoint lock inversion. An intervening
// collection change rejects the rebuild before append; unrelated writes do not.
func (c *Collection) RebuildVectorIndex(name string) (VectorIndexStatus, error) {
	if c != nil && c.nativeJSON != nil {
		return c.nativeRebuildVectorGraph(name)
	}
	if policy := c.typedGraphServingPolicy(); policy != nil {
		if err := c.FoldColumnGraphServing(context.Background(), name); err != nil {
			return VectorIndexStatus{}, err
		}
		return c.vectorIndexStatus(name, false)
	}
	status, err := c.rebuildVectorIndexWithCommandWALIntent(name, nil)
	if err == nil {
		c.invalidateOnlineVectorStates()
	}
	return status, err
}

func (c *Collection) declaredVectorIndexDefinition(name string) (VectorIndexDefinition, error) {
	if c == nil {
		return VectorIndexDefinition{}, errCollectionNil
	}
	if c.db == nil {
		return VectorIndexDefinition{}, errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return VectorIndexDefinition{}, err
	}
	return c.declaredVectorIndexDefinitionPrepared(name)
}

// ValidatedVectorFromDocumentV1 decodes one declared index's vector from the
// exact document bytes that a collection mutation will store. It is the
// canonical boundary for callers that must bind routing to persisted content.
func (c *Collection) ValidatedVectorFromDocumentV1(index string, format DocumentFormat, document []byte) ([]float32, error) {
	def, err := c.declaredVectorIndexDefinition(index)
	if err != nil {
		return nil, err
	}
	return c.validatedVectorFromDefinitionV1(def, format, document)
}

func (c *Collection) validatedVectorFromDocumentPreparedV1(index string, format DocumentFormat, document []byte) ([]float32, error) {
	def, err := c.declaredVectorIndexDefinitionPrepared(index)
	if err != nil {
		return nil, err
	}
	return c.validatedVectorFromDefinitionV1(def, format, document)
}

func (c *Collection) validatedVectorFromDefinitionV1(def VectorIndexDefinition, format DocumentFormat, document []byte) ([]float32, error) {
	want, err := normalizeDocumentFormat(c.currentMeta().Options.DocumentFormat)
	if err != nil {
		return nil, err
	}
	got, err := normalizeDocumentFormat(format)
	if err != nil {
		return nil, err
	}
	if got != want {
		return nil, fmt.Errorf("collections: document format %q does not match collection format %q", got, want)
	}
	path, err := parseVectorFieldPath(def.Field)
	if err != nil {
		return nil, err
	}
	var vector []float32
	var ok bool
	switch got {
	case DocumentFormatJSON:
		vector, ok, err = vectorFromJSONField(document, path)
	case DocumentFormatBSON:
		vector, ok, err = vectorFromBSONField(document, path)
	case DocumentFormatTemplateV1:
		var resolver templateV1Resolver
		if hasTemplateV1Magic(document, templateV1StoredMagic) || hasTemplateV1Magic(document, templateV1InsertDocumentMagic) {
			if c.db == nil {
				return nil, errCollectionDBNil
			}
			snap := c.db.AcquireSnapshot()
			if snap == nil {
				return nil, backenddb.ErrClosed
			}
			defer func() { _ = snap.Close() }()
			catalog, catErr := loadCollectionCatalog(snap, c.currentMeta().Name)
			if catErr != nil {
				return nil, catErr
			}
			if catalog == nil {
				return nil, errCollectionNotFound
			}
			resolver = &templateV1SnapshotResolver{
				snap:   snap,
				rootID: catalog.rootID(collectionTemplateRootName(catalog.meta.Name)),
				byID:   make(map[uint64]*templateV1Template),
				byHash: make(map[[32]byte]*templateV1Template),
			}
		}
		vector, ok, err = vectorFromTemplateV1Field(document, path, resolver)
	default:
		return nil, fmt.Errorf("collections: routed vector mutation does not support document format %q", got)
	}
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("collections: document is missing vector field %q", def.Field)
	}
	if err := validateIngestVectors([][]float32{vector}, def); err != nil {
		return nil, err
	}
	return vector, nil
}

func (c *Collection) declaredVectorIndexDefinitionPrepared(name string) (VectorIndexDefinition, error) {
	if c == nil {
		return VectorIndexDefinition{}, errCollectionNil
	}
	if c.db == nil {
		return VectorIndexDefinition{}, errCollectionDBNil
	}
	if err := ValidateIndexName(name); err != nil {
		return VectorIndexDefinition{}, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return VectorIndexDefinition{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return VectorIndexDefinition{}, err
	}
	if catalog == nil {
		return VectorIndexDefinition{}, errCollectionNotFound
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, name)
	if !ok {
		return VectorIndexDefinition{}, ErrIndexNotFound
	}
	return def, nil
}

func (c *Collection) vectorIndexStatus(name string, inspectNativeRoot bool) (VectorIndexStatus, error) {
	if c == nil {
		return VectorIndexStatus{}, errCollectionNil
	}
	if c.nativeJSON != nil {
		return c.nativeVectorGraphStatus(name)
	}
	if c.db == nil {
		return VectorIndexStatus{}, errCollectionDBNil
	}
	if err := ValidateIndexName(name); err != nil {
		return VectorIndexStatus{}, err
	}
	if err := c.flushBufferedWrites(); err != nil {
		return VectorIndexStatus{}, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return VectorIndexStatus{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	snap.MarkForegroundRead()
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if catalog == nil {
		return VectorIndexStatus{}, errCollectionNotFound
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, name)
	if !ok {
		return VectorIndexStatus{}, ErrIndexNotFound
	}
	if def.Strategy == VectorIndexStrategyColumnGraph {
		status, err := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, snap)
		if err != nil {
			return status, err
		}
		c.populateOnlineDeltaVectorIndexStatus(def, catalog, snap, &status)
		return status, nil
	}

	return VectorIndexStatus{}, fmt.Errorf("%w: unsupported vector strategy %q", backenddb.ErrNativeSemanticUnsupported, def.Strategy)
}

func vectorIndexStatusRootID(catalog *collectionCatalog, rootName string) (uint64, []uint64) {
	rootID := catalog.rootID(rootName)
	overlayRootIDs := catalog.overlayRootIDs(rootName)
	if rootID == 0 && len(overlayRootIDs) != 0 {
		rootID = overlayRootIDs[0]
	}
	return rootID, overlayRootIDs
}

func (c *Collection) registeredVectorPartitionLiveCarriersV1() []*columnGraphPartitionLiveCarrier {
	if c == nil {
		return nil
	}
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return nil
	}
	return coord.partitionLiveCarrierList()
}

func (c *Collection) registeredColumnGraphPartitionLiveCarrier(name string) *columnGraphPartitionLiveCarrier {
	if c == nil {
		return nil
	}
	if coord := c.collectionSchemaCoordinator(); coord != nil {
		return coord.partitionLiveCarrier(name)
	}
	return nil
}
