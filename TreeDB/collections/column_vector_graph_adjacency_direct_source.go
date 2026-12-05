package collections

import (
	"errors"
	"fmt"
	"math"

	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"github.com/snissn/gomap/TreeDB/internal/typeddecode"
)

type columnVectorGraphLayer0AdjacencySourceOutcome uint8

const (
	columnVectorGraphLayer0AdjacencySourceOutcomeUnknown columnVectorGraphLayer0AdjacencySourceOutcome = iota
	columnVectorGraphLayer0AdjacencySourceOutcomeMmapDirect
	columnVectorGraphLayer0AdjacencySourceOutcomeHeapCopyTypedView
	columnVectorGraphLayer0AdjacencySourceOutcomeScratchDecode
	columnVectorGraphLayer0AdjacencySourceOutcomePreparedCSRMmapDirect
	columnVectorGraphLayer0AdjacencySourceOutcomeTypedListMmapDirect
	columnVectorGraphLayer0AdjacencySourceOutcomeTypedListHeapCopyTypedView
	columnVectorGraphLayer0AdjacencySourceOutcomeTypedListScratchDecode
)

func (o columnVectorGraphLayer0AdjacencySourceOutcome) String() string {
	switch o {
	case columnVectorGraphLayer0AdjacencySourceOutcomeMmapDirect:
		return "mmap_direct"
	case columnVectorGraphLayer0AdjacencySourceOutcomeHeapCopyTypedView:
		return "heap_copy_typed_view"
	case columnVectorGraphLayer0AdjacencySourceOutcomeScratchDecode:
		return "scratch_decode"
	case columnVectorGraphLayer0AdjacencySourceOutcomePreparedCSRMmapDirect:
		return "prepared_csr_mmap_direct"
	case columnVectorGraphLayer0AdjacencySourceOutcomeTypedListMmapDirect:
		return "typed_list_mmap_direct"
	case columnVectorGraphLayer0AdjacencySourceOutcomeTypedListHeapCopyTypedView:
		return "typed_list_heap_copy_typed_view"
	case columnVectorGraphLayer0AdjacencySourceOutcomeTypedListScratchDecode:
		return "typed_list_scratch_decode"
	default:
		return "unknown"
	}
}

type columnVectorGraphLayer0AdjacencyDirectSource struct {
	layer   int
	rows    int
	offsets []uint64
	values  []uint32
	outcome columnVectorGraphLayer0AdjacencySourceOutcome

	manager       *mappedresource.Manager
	offsetsHandle *mappedresource.Handle
	valuesHandle  *mappedresource.Handle

	mappedBytes     uint64
	heapCopyBytes   uint64
	decodedBytes    uint64
	activeHandles   int64
	deniedResources uint64
	owned           bool
	closed          bool
}

type columnVectorGraphAdjacencyDirectSources struct {
	pack      *columnHNSWSearchPackPreparedView // borrowed native layers, never auxiliary edges
	sources   []*columnVectorGraphLayer0AdjacencyDirectSource
	allLayers bool
	closed    bool
}

func columnVectorGraphTypedListAdjacencyDirectSourceFromHandles(manager *mappedresource.Manager, layer int, rows int, valuesCount int, directReq typeddecode.Uint32OffsetsListDirectViewRequest, offsetsHandle *mappedresource.Handle, valuesHandle *mappedresource.Handle) (*columnVectorGraphLayer0AdjacencyDirectSource, typeddecode.Reason, error) {
	return columnVectorGraphAdjacencyDirectSourceFromHandles(manager, layer, rows, valuesCount, directReq, offsetsHandle, valuesHandle, columnVectorGraphLayer0AdjacencySourceOutcomeTypedListMmapDirect, columnVectorGraphLayer0AdjacencySourceOutcomeTypedListHeapCopyTypedView, columnVectorGraphLayer0AdjacencySourceOutcomeTypedListScratchDecode, true, "vector-index state adjacency")
}

func columnVectorGraphPreparedCSRAdjacencyDirectSourceFromHandles(manager *mappedresource.Manager, layer int, rows int, valuesCount int, req typeddecode.GraphUint32ListDirectViewRequest, fallbackReq typeddecode.Uint32OffsetsListDirectViewRequest, offsetsHandle *mappedresource.Handle, valuesHandle *mappedresource.Handle) (*columnVectorGraphLayer0AdjacencyDirectSource, typeddecode.Reason, error) {
	return columnVectorGraphPreparedCSRAdjacencyDirectSourceFromHandlesWithScratch(manager, layer, rows, valuesCount, req, fallbackReq, offsetsHandle, valuesHandle, true)
}

func columnVectorGraphPreparedCSRAdjacencyDirectSourceFromHandlesWithScratch(manager *mappedresource.Manager, layer int, rows int, valuesCount int, req typeddecode.GraphUint32ListDirectViewRequest, fallbackReq typeddecode.Uint32OffsetsListDirectViewRequest, offsetsHandle *mappedresource.Handle, valuesHandle *mappedresource.Handle, allowScratch bool) (*columnVectorGraphLayer0AdjacencyDirectSource, typeddecode.Reason, error) {
	view, status := typeddecode.CertifyGraphUint32ListDirectView(req)
	if status.Direct() {
		if len(view.Values) != valuesCount {
			releaseErr := view.Close()
			return nil, typeddecode.ReasonValuesLengthMismatch, errors.Join(fmt.Errorf("collections: vector-index state prepared CSR adjacency layer %d values=%d want %d", layer, len(view.Values), valuesCount), releaseErr)
		}
		return &columnVectorGraphLayer0AdjacencyDirectSource{layer: layer, rows: rows, offsets: view.Offsets, values: view.Values, outcome: columnVectorGraphLayer0AdjacencySourceOutcomePreparedCSRMmapDirect, manager: manager, offsetsHandle: view.OffsetsHandle, valuesHandle: view.ValuesHandle}, "", nil
	}
	if columnVectorGraphPreparedCSRAdjacencyFallbackAllowed(status) {
		return columnVectorGraphAdjacencyDirectSourceFromHandles(manager, layer, rows, valuesCount, fallbackReq, offsetsHandle, valuesHandle, columnVectorGraphLayer0AdjacencySourceOutcomeTypedListMmapDirect, columnVectorGraphLayer0AdjacencySourceOutcomeTypedListHeapCopyTypedView, columnVectorGraphLayer0AdjacencySourceOutcomeTypedListScratchDecode, allowScratch, "vector-index state adjacency")
	}
	return nil, status.Reason, fmt.Errorf("collections: vector-index state prepared CSR adjacency layer %d certification: %s", layer, status.String())
}

func columnVectorGraphPreparedCSRAdjacencyFallbackAllowed(status typeddecode.Status) bool {
	return status.Reason == typeddecode.ReasonHandleSourceUnsupported
}

func columnVectorGraphAdjacencyDirectSourceFromHandles(manager *mappedresource.Manager, layer int, rows int, valuesCount int, directReq typeddecode.Uint32OffsetsListDirectViewRequest, offsetsHandle *mappedresource.Handle, valuesHandle *mappedresource.Handle, mmapOutcome, heapOutcome, scratchOutcome columnVectorGraphLayer0AdjacencySourceOutcome, allowScratch bool, label string) (*columnVectorGraphLayer0AdjacencyDirectSource, typeddecode.Reason, error) {
	if offsetsHandle == nil || valuesHandle == nil {
		status := typeddecode.StreamingStatus(typeddecode.ReasonNilHandle, "nil adjacency source handle")
		return nil, status.Reason, fmt.Errorf("collections: %s handle validation: %s", label, status.String())
	}
	if offsetsHandle.Released() || valuesHandle.Released() {
		status := typeddecode.UnsupportedStatus(typeddecode.ReasonStaleHandle, "released adjacency source handle")
		return nil, status.Reason, fmt.Errorf("collections: %s handle validation: %s", label, status.String())
	}
	decodeScratch := func(firstStatus typeddecode.Status, fallbackReason typeddecode.Reason) (*columnVectorGraphLayer0AdjacencyDirectSource, typeddecode.Reason, error) {
		decoded, decodeErr := typedcolumn.DecodeRawUint32OffsetsListFallback(nil, nil, offsetsHandle.Bytes(), valuesHandle.Bytes(), rows)
		releaseErr := errors.Join(offsetsHandle.Release(), valuesHandle.Release())
		if decodeErr != nil {
			return nil, typeddecode.ReasonValidationFailed, errors.Join(fmt.Errorf("collections: %s direct-view validation: %s", label, firstStatus.String()), decodeErr, releaseErr)
		}
		if releaseErr != nil {
			return nil, fallbackReason, errors.Join(fmt.Errorf("collections: %s direct-view validation: %s", label, firstStatus.String()), releaseErr)
		}
		if len(decoded.Values) != valuesCount {
			return nil, typeddecode.ReasonValuesLengthMismatch, fmt.Errorf("collections: %s layer %d decoded values=%d want %d", label, layer, len(decoded.Values), valuesCount)
		}
		return &columnVectorGraphLayer0AdjacencyDirectSource{layer: layer, rows: rows, offsets: decoded.Offsets, values: decoded.Values, outcome: scratchOutcome, manager: manager, decodedBytes: uint64(len(decoded.Offsets))*8 + uint64(len(decoded.Values))*4, owned: true}, fallbackReason, nil
	}
	if status := typeddecode.ValidateUint32OffsetsListDirectViewSections(directReq); !status.Direct() {
		if allowScratch && typedColumnUint32OffsetsListScratchFallbackAllowed(status) {
			return decodeScratch(status, status.Reason)
		}
		return nil, status.Reason, fmt.Errorf("collections: %s section validation: %s", label, status.String())
	}
	offsets, values, status := typeddecode.Uint32OffsetsListView(manager, offsetsHandle, valuesHandle, directReq, typeddecode.ResourceViewOptions{RequireMapped: true})
	if status.Direct() {
		if len(values) != valuesCount {
			return nil, typeddecode.ReasonValuesLengthMismatch, fmt.Errorf("collections: %s layer %d values=%d want %d", label, layer, len(values), valuesCount)
		}
		return &columnVectorGraphLayer0AdjacencyDirectSource{layer: layer, rows: rows, offsets: offsets, values: values, outcome: mmapOutcome, manager: manager, offsetsHandle: offsetsHandle, valuesHandle: valuesHandle}, "", nil
	}
	firstStatus := status
	fallbackReason := status.Reason
	if status.Reason == typeddecode.ReasonHandleSourceUnsupported || status.Reason == typeddecode.ReasonActualPointerUnaligned {
		offsets, values, status = typeddecode.Uint32OffsetsListView(manager, offsetsHandle, valuesHandle, directReq, typeddecode.ResourceViewOptions{RequireMapped: false})
		if status.Direct() {
			if len(values) != valuesCount {
				return nil, typeddecode.ReasonValuesLengthMismatch, fmt.Errorf("collections: %s layer %d values=%d want %d", label, layer, len(values), valuesCount)
			}
			return &columnVectorGraphLayer0AdjacencyDirectSource{layer: layer, rows: rows, offsets: offsets, values: values, outcome: heapOutcome, manager: manager, offsetsHandle: offsetsHandle, valuesHandle: valuesHandle}, "", nil
		}
		fallbackReason = status.Reason
	}
	if allowScratch && typedColumnUint32OffsetsListScratchFallbackAllowed(status) {
		return decodeScratch(firstStatus, fallbackReason)
	}
	if status.Reason == "" {
		status = firstStatus
	}
	return nil, status.Reason, fmt.Errorf("collections: %s direct-view validation: %s", label, status.String())
}

func (g *columnVectorGraphAdjacencyDirectSources) layerCount() int {
	if g == nil {
		return 0
	}
	if g.pack != nil {
		return len(g.pack.AdjacencyLayers)
	}
	return len(g.sources)
}

func (g *columnVectorGraphAdjacencyDirectSources) Neighbors(layer, ordinal int) ([]uint32, columnVectorGraphLayer0AdjacencySourceOutcome, typeddecode.Reason, bool) {
	if g != nil && g.pack != nil {
		if g.closed || !g.pack.metadataAlive() {
			return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, typeddecode.ReasonStaleHandle, false
		}
		neighbors, err := g.pack.adjacencyLayerForOrdinal(ordinal, layer, nil)
		if err != nil {
			return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, typeddecode.ReasonRowCountMismatch, false
		}
		outcome := columnVectorGraphLayer0AdjacencySourceOutcomeHeapCopyTypedView
		if g.pack.status == columnHNSWSearchPackPreparedStatusDirect {
			outcome = columnVectorGraphLayer0AdjacencySourceOutcomeMmapDirect
		}
		return neighbors, outcome, "", true
	}
	if g == nil || g.closed || layer < 0 || layer >= len(g.sources) || g.sources[layer] == nil {
		return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, "", false
	}
	return g.sources[layer].Neighbors(ordinal)
}

func (g *columnVectorGraphAdjacencyDirectSources) preparedCSRNeighbors(layer, ordinal int) ([]uint32, typeddecode.Reason, bool) {
	if g == nil {
		return nil, "", false
	}
	if g.closed {
		return nil, typeddecode.ReasonStaleHandle, false
	}
	if g.pack != nil {
		if g.pack.status != columnHNSWSearchPackPreparedStatusDirect {
			return nil, typeddecode.ReasonHandleSourceUnsupported, false
		}
		neighbors, _, reason, ok := g.Neighbors(layer, ordinal)
		return neighbors, reason, ok
	}
	if layer < 0 || layer >= len(g.sources) || g.sources[layer] == nil {
		return nil, typeddecode.ReasonRowCountMismatch, false
	}
	return g.sources[layer].preparedCSRNeighbors(ordinal)
}

func (g *columnVectorGraphAdjacencyDirectSources) MaxLayerForOrdinal(ordinal int) (int, []uint32, columnVectorGraphAdjacencySourceCounterSnapshot, typeddecode.Reason, bool) {
	if g == nil || g.closed || g.layerCount() == 0 {
		return 0, nil, columnVectorGraphAdjacencySourceCounterSnapshot{}, "", false
	}
	var counters columnVectorGraphAdjacencySourceCounterSnapshot
	for layer := g.layerCount() - 1; layer >= 0; layer-- {
		neighbors, outcome, reason, ok := g.Neighbors(layer, ordinal)
		if !ok {
			return 0, nil, counters, reason, false
		}
		counters.addOutcome(len(neighbors), outcome)
		if len(neighbors) > 0 {
			return layer, neighbors, counters, "", true
		}
	}
	return 0, nil, counters, "", true
}

func (g *columnVectorGraphAdjacencyDirectSources) Close() error {
	if g == nil || g.closed {
		return nil
	}
	g.closed = true
	var closeErr error
	for i, source := range g.sources {
		if err := source.Close(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
		g.sources[i] = nil
	}
	return closeErr
}

func (g *columnVectorGraphAdjacencyDirectSources) ActiveHandles() int64 {
	if g == nil || g.closed {
		return 0
	}
	var handles int64
	for _, source := range g.sources {
		if source != nil && source.manager != nil {
			handles += source.manager.Stats().ActiveHandles
		}
	}
	return handles
}

func (s *columnVectorGraphLayer0AdjacencyDirectSource) Neighbors(ordinal int) ([]uint32, columnVectorGraphLayer0AdjacencySourceOutcome, typeddecode.Reason, bool) {
	if s == nil {
		return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, "", false
	}
	if s.closed {
		return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, typeddecode.ReasonStaleHandle, false
	}
	if !s.owned && (s.offsetsHandle == nil || s.valuesHandle == nil || s.offsetsHandle.Released() || s.valuesHandle.Released()) {
		return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, typeddecode.ReasonStaleHandle, false
	}
	if ordinal < 0 || ordinal >= s.rows || ordinal+1 >= len(s.offsets) {
		return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, typeddecode.ReasonRowCountMismatch, false
	}
	start64 := s.offsets[ordinal]
	end64 := s.offsets[ordinal+1]
	if end64 < start64 || end64 > uint64(len(s.values)) || end64 > uint64(math.MaxInt) {
		return nil, columnVectorGraphLayer0AdjacencySourceOutcomeUnknown, typeddecode.ReasonValuesLengthMismatch, false
	}
	return s.values[int(start64):int(end64)], s.outcome, "", true
}

func (s *columnVectorGraphLayer0AdjacencyDirectSource) preparedCSRNeighbors(ordinal int) ([]uint32, typeddecode.Reason, bool) {
	if s == nil {
		return nil, "", false
	}
	if s.closed {
		return nil, typeddecode.ReasonStaleHandle, false
	}
	if s.outcome != columnVectorGraphLayer0AdjacencySourceOutcomePreparedCSRMmapDirect {
		return nil, typeddecode.ReasonHandleSourceUnsupported, false
	}
	if !s.owned && (s.offsetsHandle == nil || s.valuesHandle == nil || s.offsetsHandle.Released() || s.valuesHandle.Released()) {
		return nil, typeddecode.ReasonStaleHandle, false
	}
	return s.neighborsUncheckedHandle(ordinal)
}

func (s *columnVectorGraphLayer0AdjacencyDirectSource) neighborsUncheckedHandle(ordinal int) ([]uint32, typeddecode.Reason, bool) {
	if ordinal < 0 || ordinal >= s.rows || ordinal+1 >= len(s.offsets) {
		return nil, typeddecode.ReasonRowCountMismatch, false
	}
	start64 := s.offsets[ordinal]
	end64 := s.offsets[ordinal+1]
	if end64 < start64 || end64 > uint64(len(s.values)) || end64 > uint64(math.MaxInt) {
		return nil, typeddecode.ReasonValuesLengthMismatch, false
	}
	return s.values[int(start64):int(end64)], "", true
}

func (s *columnVectorGraphLayer0AdjacencyDirectSource) captureResourceStats() {
	if s == nil || s.manager == nil {
		return
	}
	stats := s.manager.Stats()
	if stats.ActiveMappedBytes > 0 {
		s.mappedBytes = uint64(stats.ActiveMappedBytes)
	}
	if stats.ActiveHeapCopyBytes > 0 {
		s.heapCopyBytes = uint64(stats.ActiveHeapCopyBytes)
	}
	s.activeHandles = stats.ActiveHandles
	for _, count := range stats.DeniedByReason {
		s.deniedResources += count
	}
}

func (s *columnVectorGraphLayer0AdjacencyDirectSource) Close() error {
	if s == nil || s.closed {
		return nil
	}
	s.closed = true
	closeErr := errors.Join(releaseMappedResourceHandle(s.offsetsHandle), releaseMappedResourceHandle(s.valuesHandle))
	s.offsetsHandle = nil
	s.valuesHandle = nil
	s.offsets = nil
	s.values = nil
	s.outcome = columnVectorGraphLayer0AdjacencySourceOutcomeUnknown
	s.rows = 0
	s.decodedBytes = 0
	s.activeHandles = 0
	s.owned = false
	return closeErr
}
