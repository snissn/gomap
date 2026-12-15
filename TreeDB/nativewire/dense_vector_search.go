package nativewire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/documentservice"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

const (
	denseFilterMaxDepth  = 16
	denseFilterMaxLeaves = 64

	denseFilterEQ  = 1
	denseFilterGT  = 2
	denseFilterGTE = 3
	denseFilterLT  = 4
	denseFilterLTE = 5

	denseValueString = 1
	denseValueBool   = 2
	denseValueInt64  = 3
	denseValueDouble = 4
)

// DenseVectorSearchRequest selects the negotiated ordinary service policy or an
// explicitly selected typed capability. Older ordinary peers retain ANN-only v1.
type DenseVectorSearchRequest struct {
	// TypedColumnGraph requires hello-negotiated dense v2 and selected admission.
	TypedColumnGraph          bool
	Index                     string
	Query                     []float32
	TopK                      int
	EfSearch                  int
	QueryMode                 collections.VectorIndexQueryMode
	QuantizedIndexName        string
	QuantizedRerankCandidates int
	ExpectedGeneration        uint64
	Filter                    *documentservice.Filter
	ReturnEmbedding           bool
	VectorRepresentation      collections.VectorIndexRepresentation
	Diagnostics               bool
}

// DenseVectorSearchResult borrows ID and Document from the client's response
// buffer until its next round trip.
type DenseVectorSearchResult struct {
	ID       []byte
	Score    float64
	Document []byte
}

// DenseVectorSearchResponse.Results borrows from the client until its next
// round trip. DenseWork, ScorePlane, and RouteIdentity are independently owned
// and remain valid afterward.
type DenseVectorSearchResponse struct {
	DenseWork                 documentservice.DenseSearchWork
	ScorePlane                *collections.ColumnGraphScorePlaneWork
	RouteIdentity             *documentservice.DenseSearchRouteIdentity
	TypedColumnGraph          bool
	Exact                     bool
	ColumnGraphPreparedSearch uint64
	SearchPackSearch          uint64
	ColumnGraphFallbackSearch uint64
	ColumnGraphDeltaScored    uint64
	DocumentsScanned          uint64
	Results                   []DenseVectorSearchResult
	Route                     documentservice.Route
	Candidates                int
	ExactFallbacks            uint64
	FullDocumentScanFallbacks uint64
}

// DenseVectorSearch executes the negotiated service query with its actual route.
func (c *Client) DenseVectorSearch(ctx context.Context, request DenseVectorSearchRequest) (DenseVectorSearchResponse, error) {
	if c == nil {
		return DenseVectorSearchResponse{}, io.ErrClosedPipe
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return DenseVectorSearchResponse{}, protocolError(iwire.ErrInvalidCommand, "bounded dense search deadline is required")
	}
	mode := request.QueryMode
	if mode == "" {
		mode = collections.VectorIndexQueryModeExact
	}
	if mode == collections.VectorIndexQueryModeExact && (request.QuantizedIndexName != "" || request.QuantizedRerankCandidates != 0) {
		return DenseVectorSearchResponse{}, protocolError(iwire.ErrInvalidCommand, "exact dense search does not accept quantized options")
	}
	if mode == collections.VectorIndexQueryModeQuantizedRerank && request.QuantizedIndexName == "" {
		return DenseVectorSearchResponse{}, protocolError(iwire.ErrInvalidCommand, "quantized dense search requires an index name")
	}
	request.QueryMode = mode
	version := iwire.DenseVectorSearchOrdinaryVersion
	if request.VectorRepresentation != "" {
		if request.VectorRepresentation != collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "unsupported dense vector representation")
		}
		if !c.denseNormalizedNegotiated {
			return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "hello did not negotiate normalized dense search")
		}
		if request.ExpectedGeneration == 0 || request.EfSearch <= 0 {
			return DenseVectorSearchResponse{}, protocolError(iwire.ErrInvalidCommand, "normalized dense search requires positive expected_generation and ef_search")
		}
		if request.QueryMode == collections.VectorIndexQueryModeExact {
			if request.QuantizedIndexName != "" || request.QuantizedRerankCandidates != 0 {
				return DenseVectorSearchResponse{}, protocolError(iwire.ErrInvalidCommand, "normalized exact search does not accept quantized options")
			}
		} else if request.QueryMode == collections.VectorIndexQueryModeQuantizedRerank {
			if request.QuantizedIndexName == "" || request.QuantizedRerankCandidates < request.TopK || request.QuantizedRerankCandidates <= 0 {
				return DenseVectorSearchResponse{}, protocolError(iwire.ErrInvalidCommand, "normalized quantized search requires a named score plane and rerank width at least top_k")
			}
		} else {
			return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "unsupported normalized dense query mode")
		}
		version = iwire.DenseVectorSearchNormalizedVersion
	} else if request.Diagnostics {
		return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "dense diagnostics require the normalized representation")
	} else if request.TypedColumnGraph {
		if request.QueryMode == collections.VectorIndexQueryModeQuantizedRerank {
			if !c.denseTypedQuantizedNegotiated {
				return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "hello did not negotiate typed dense quantized search")
			}
			version = iwire.DenseVectorSearchTypedQuantizedVersion
		} else if request.QueryMode != "" && request.QueryMode != collections.VectorIndexQueryModeExact {
			return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "unsupported typed dense query mode")
		} else if !c.denseTypedNegotiated {
			return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "hello did not negotiate typed dense search")
		} else {
			version = iwire.DenseVectorSearchTypedVersion
		}
	} else if request.QueryMode != "" && request.QueryMode != collections.VectorIndexQueryModeExact {
		return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "quantized dense search requires typed column graph")
	} else if !c.denseOrdinaryNegotiated {
		return DenseVectorSearchResponse{}, protocolError(iwire.ErrUnsupportedFeature, "hello did not negotiate ordinary dense search")
	}

	payload, err := appendDenseVectorSearchRequest(c.denseRequest[:0], request, c.limits)
	if err != nil {
		return DenseVectorSearchResponse{}, err
	}
	var deadlineBuf [binary.MaxVarintLen64]byte
	var requestSectionsBuf [4]iwire.Section
	requestSections := requestSectionsBuf[:2]
	requestSections[0] = iwire.Section{ID: iwire.SectionDenseSearchRequest, Bytes: payload}
	requestSections[1] = iwire.Section{ID: iwire.SectionDeadline, Bytes: binary.AppendUvarint(deadlineBuf[:0], uint64(deadline.UnixNano()))}
	if version == iwire.DenseVectorSearchTypedQuantizedVersion {
		// The selected v3 proof must bind the candidate width to a concrete
		// request value. Zero means "use the index default" to the service, but
		// the native response does not carry authenticated index metadata. Native
		// callers therefore resolve the positive default before encoding.
		if request.EfSearch == 0 {
			return DenseVectorSearchResponse{}, protocolError(iwire.ErrInvalidCommand, "typed dense quantized search requires an explicit positive ef_search")
		}
		options, optionsErr := appendDenseQuantizedOptions(c.denseOptions[:0], request, c.limits)
		if optionsErr != nil {
			return DenseVectorSearchResponse{}, optionsErr
		}
		c.denseOptions = retainSmallPayloadScratch(options)
		requestSections = append(requestSections, iwire.Section{ID: iwire.SectionDenseSearchQuantizedOptions, Flags: iwire.SectionFlagCritical, Bytes: options})
	}
	if version == iwire.DenseVectorSearchNormalizedVersion {
		options, optionsErr := appendDenseNormalizedOptions(c.denseOptions[:0], request, c.limits)
		if optionsErr != nil {
			return DenseVectorSearchResponse{}, optionsErr
		}
		c.denseOptions = retainSmallPayloadScratch(options)
		requestSections = append(requestSections, iwire.Section{ID: iwire.SectionDenseSearchNormalizedOptions, Flags: iwire.SectionFlagCritical, Bytes: options})
		if request.Diagnostics {
			var diagBuf = [1]byte{1}
			requestSections = append(requestSections, iwire.Section{ID: iwire.SectionDenseSearchDiagnostics, Flags: iwire.SectionFlagCritical, Bytes: diagBuf[:]})
		}
	}
	body, err := appendVersionedCommandRequestBody(c.requestBody[:0], iwire.CommandDenseVectorSearch, version, requestSections...)
	if err != nil {
		return DenseVectorSearchResponse{}, err
	}
	_, response, err := c.roundTripLockedStreamVersion(ctx, 0, iwire.FrameRequest, body, iwire.FrameResponse, version)
	c.denseRequest = retainSmallPayloadScratch(payload)
	c.requestBody = retainSmallPayloadScratch(body)
	if err != nil {
		if version == iwire.DenseVectorSearchTypedQuantizedVersion {
			err = validateDenseQuantizedFailureProof(err, request)
		} else if version == iwire.DenseVectorSearchNormalizedVersion {
			err = validateDenseNormalizedFailure(err, request)
		}
		return DenseVectorSearchResponse{}, err
	}
	decoded := false
	defer func() {
		if !decoded {
			c.clearBorrowedResponseViews()
			c.readBody = retainSmallPayloadScratch(c.readBody)
		}
	}()
	c.vectorSections, err = iwire.DecodeSectionsInto(c.vectorSections[:0], response, c.limits)
	if err != nil {
		return DenseVectorSearchResponse{}, err
	}
	if version == iwire.DenseVectorSearchNormalizedVersion {
		var out DenseVectorSearchResponse
		out, c.denseIDs, c.denseDocuments, c.denseResults, err = decodeDenseNormalizedResponse(
			c.vectorSections, request, c.limits, c.denseIDs, c.denseDocuments, c.denseResults,
		)
		decoded = err == nil
		if err != nil {
			var work *documentservice.DenseSearchWork
			if out.DenseWork.Version != 0 {
				owned := out.DenseWork
				work = &owned
			}
			return DenseVectorSearchResponse{}, &DenseVectorSearchDecodeError{Err: err, DenseWork: work, ScorePlane: out.ScorePlane}
		}
		return out, nil
	}
	var out DenseVectorSearchResponse
	var workErr, scorePlaneErr error
	if version == iwire.DenseVectorSearchOrdinaryVersion {
		workErr = validateOrdinaryDenseSections(c.vectorSections)
	} else {
		out.DenseWork, workErr = decodeDenseWorkSectionVersion(c.vectorSections, version)
	}
	if version == iwire.DenseVectorSearchTypedQuantizedVersion {
		out.ScorePlane, scorePlaneErr = decodeDenseScorePlaneSection(c.vectorSections, true, c.limits)
	}
	if workErr != nil {
		err = workErr
	} else if scorePlaneErr != nil {
		err = scorePlaneErr
	}
	var meta, ids, docs []byte
	if err == nil {
		var ok bool
		meta, ok, err = singletonSection(c.vectorSections, iwire.SectionDenseSearchResponse)
		if err == nil && !ok {
			err = protocolError(iwire.ErrMalformedFrame, "dense search response metadata missing")
		}
	}
	if err == nil {
		var ok bool
		ids, ok, err = singletonSection(c.vectorSections, iwire.SectionDocumentIDs)
		if err == nil && !ok {
			err = protocolError(iwire.ErrMalformedFrame, "dense search response ids missing")
		}
	}
	if err == nil {
		var ok bool
		docs, ok, err = singletonSection(c.vectorSections, iwire.SectionDocuments)
		if err == nil && !ok {
			err = protocolError(iwire.ErrMalformedFrame, "dense search response documents missing")
		}
	}
	if err == nil {
		var decodedOut DenseVectorSearchResponse
		decodedOut, c.denseIDs, c.denseDocuments, c.denseResults, err = decodeVersionedDenseVectorSearchResponse(
			version, ids, docs, meta, request.TopK, c.limits, c.denseIDs, c.denseDocuments, c.denseResults,
		)
		decodedOut.DenseWork, decodedOut.ScorePlane = out.DenseWork, out.ScorePlane
		out = decodedOut
	}
	if err == nil && version == iwire.DenseVectorSearchTypedQuantizedVersion {
		if !denseV3CandidateCountMatchesRows(out.Candidates, len(out.Results)) {
			err = protocolError(iwire.ErrConsistencyUnavailable, "dense v3 candidate count does not match returned rows")
		} else if !denseV3ResultsHaveValidIDs(out.Results) {
			err = protocolError(iwire.ErrConsistencyUnavailable, "dense v3 results contain invalid or duplicate IDs")
		} else if !denseV3ResultDocumentsMatchRequest(out.Results, request) {
			err = protocolError(iwire.ErrConsistencyUnavailable, "dense v3 result documents do not match the request")
		} else if !denseV3ResultsHaveCosineScores(out.Results) {
			err = protocolError(iwire.ErrConsistencyUnavailable, "dense v3 results contain an invalid cosine score")
		} else if !denseV3ResultsOrdered(out.Results) {
			err = protocolError(iwire.ErrConsistencyUnavailable, "dense v3 results are not in score and ID order")
		} else {
			err = validateDenseQuantizedScorePlaneResponse(out.DenseWork, out.ScorePlane, request, len(out.Results))
		}
	}
	if err == nil && (version == iwire.DenseVectorSearchTypedVersion || version == iwire.DenseVectorSearchTypedQuantizedVersion) {
		err = validateDenseWorkResults(out.DenseWork, out.Results)
	}
	if err == nil && version == iwire.DenseVectorSearchOrdinaryVersion {
		if !denseV3ResultsHaveValidIDs(out.Results) || !denseResultDocumentsMatchRequest(out.Results, request, false) || !denseOrdinaryResultsOrdered(out) {
			err = protocolError(iwire.ErrConsistencyUnavailable, "ordinary dense results do not match the request or ranking")
		}
	}
	decoded = err == nil
	if err != nil {
		var work *documentservice.DenseSearchWork
		if out.DenseWork.Version != 0 {
			owned := out.DenseWork
			work = &owned
		}
		failure := &DenseVectorSearchDecodeError{Err: err, DenseWork: work, ScorePlane: out.ScorePlane}
		if version == iwire.DenseVectorSearchTypedQuantizedVersion {
			return DenseVectorSearchResponse{}, validateDenseQuantizedFailureProof(failure, request)
		}
		return DenseVectorSearchResponse{}, failure
	}
	return out, err
}

const denseCosineScoreTolerance = 1e-6

func denseV3ResultsHaveCosineScores(results []DenseVectorSearchResult) bool {
	for _, result := range results {
		if math.IsNaN(result.Score) || math.IsInf(result.Score, 0) ||
			result.Score < -1-denseCosineScoreTolerance || result.Score > 1+denseCosineScoreTolerance {
			return false
		}
	}
	return true
}

func denseV3CandidateCountMatchesRows(candidates, resultCount int) bool {
	return candidates >= 0 && resultCount >= 0 && candidates == resultCount
}

func denseV3ResultsHaveValidIDs(results []DenseVectorSearchResult) bool {
	seen := make(map[string]struct{}, len(results))
	for _, result := range results {
		if len(result.ID) == 0 || !utf8.Valid(result.ID) || !bytes.Equal(bytes.TrimSpace(result.ID), result.ID) {
			return false
		}
		key := string(result.ID)
		if _, exists := seen[key]; exists {
			return false
		}
		seen[key] = struct{}{}
	}
	return true
}

func denseV3ResultDocumentsMatchRequest(results []DenseVectorSearchResult, request DenseVectorSearchRequest) bool {
	return denseResultDocumentsMatchRequest(results, request, true)
}

func denseResultDocumentsMatchRequest(results []DenseVectorSearchResult, request DenseVectorSearchRequest, verifyCosine bool) bool {
	if err := request.Filter.Validate(); err != nil {
		return false
	}
	fastNoFilter := request.Filter == nil && !request.ReturnEmbedding
	for _, result := range results {
		if fastNoFilter {
			if matched, handled := validateDenseResultDocumentNoFilterFast(result.Document, result.ID); handled {
				if !matched {
					return false
				}
				continue
			}
		}
		document, ok := decodeDenseV3ResultDocument(result.Document)
		if !ok {
			return false
		}
		if document.ID != string(result.ID) {
			return false
		}
		if !request.ReturnEmbedding {
			if document.Embedding != nil {
				return false
			}
		} else {
			if len(document.Embedding) != len(request.Query) {
				return false
			}
			for _, value := range document.Embedding {
				if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
					return false
				}
			}
			if verifyCosine && !denseV3EmbeddingScoreMatches(request.Query, document.Embedding, result.Score) {
				return false
			}
		}
		matches, err := request.Filter.MatchesDocument(document)
		if err != nil || !matches {
			return false
		}
	}
	return true
}

func denseV3EmbeddingScoreMatches(query, embedding []float32, score float64) bool {
	if len(query) == 0 || len(query) != len(embedding) || math.IsNaN(score) || math.IsInf(score, 0) {
		return false
	}
	var queryNorm, embeddingNorm float64
	for i := range query {
		q, d := float64(query[i]), float64(embedding[i])
		if math.IsNaN(q) || math.IsInf(q, 0) || math.IsNaN(d) || math.IsInf(d, 0) {
			return false
		}
		queryNorm += q * q
		embeddingNorm += d * d
	}
	if queryNorm == 0 || embeddingNorm == 0 {
		return false
	}
	distance := vectorops.CosineDistanceFloat32Normalized(
		query, embedding, 1/math.Sqrt(queryNorm), 1/math.Sqrt(embeddingNorm),
	)
	expected := 1 - float64(distance)
	return math.Abs(score-expected) <= denseCosineScoreTolerance
}

func decodeDenseV3ResultDocument(raw []byte) (documentservice.Document, bool) {
	if !utf8.Valid(raw) {
		return documentservice.Document{}, false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	opening, err := decoder.Token()
	if err != nil || opening != json.Delim('{') {
		return documentservice.Document{}, false
	}
	var document documentservice.Document
	seen := make(map[string]struct{}, 4)
	for decoder.More() {
		fieldToken, err := decoder.Token()
		field, ok := fieldToken.(string)
		if err != nil || !ok {
			return documentservice.Document{}, false
		}
		if _, duplicate := seen[field]; duplicate {
			return documentservice.Document{}, false
		}
		seen[field] = struct{}{}
		switch field {
		case "id":
			var value *string
			if err = decoder.Decode(&value); err == nil && value != nil {
				document.ID = *value
			} else {
				return documentservice.Document{}, false
			}
		case "content":
			var value *string
			if err = decoder.Decode(&value); err == nil && value != nil {
				document.Content = *value
			} else {
				return documentservice.Document{}, false
			}
		case "embedding":
			err = decoder.Decode(&document.Embedding)
		case "meta":
			var value any
			value, ok = decodeDenseV3UniqueJSONValue(decoder)
			if !ok {
				return documentservice.Document{}, false
			}
			if value != nil {
				document.Meta, ok = value.(map[string]any)
				if !ok {
					return documentservice.Document{}, false
				}
			}
		default:
			return documentservice.Document{}, false
		}
		if err != nil {
			return documentservice.Document{}, false
		}
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') {
		return documentservice.Document{}, false
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return documentservice.Document{}, false
	}
	return document, true
}

func decodeDenseV3UniqueJSONValue(decoder *json.Decoder) (any, bool) {
	token, err := decoder.Token()
	if err != nil {
		return nil, false
	}
	delim, composite := token.(json.Delim)
	if !composite {
		return token, true
	}
	switch delim {
	case '{':
		object := make(map[string]any)
		for decoder.More() {
			keyToken, err := decoder.Token()
			key, ok := keyToken.(string)
			if err != nil || !ok {
				return nil, false
			}
			if _, duplicate := object[key]; duplicate {
				return nil, false
			}
			value, ok := decodeDenseV3UniqueJSONValue(decoder)
			if !ok {
				return nil, false
			}
			object[key] = value
		}
		closing, err := decoder.Token()
		return object, err == nil && closing == json.Delim('}')
	case '[':
		array := make([]any, 0)
		for decoder.More() {
			value, ok := decodeDenseV3UniqueJSONValue(decoder)
			if !ok {
				return nil, false
			}
			array = append(array, value)
		}
		closing, err := decoder.Token()
		return array, err == nil && closing == json.Delim(']')
	default:
		return nil, false
	}
}

// Ordinary ANN preserves the service's equal-score order, which can follow
// physical graph ordinals rather than lexical IDs. Exact and typed-v3 responses
// retain their stricter score-and-ID ordering.
func denseOrdinaryResultsOrdered(response DenseVectorSearchResponse) bool {
	if response.Exact {
		return denseV3ResultsOrdered(response.Results)
	}
	for i := 1; i < len(response.Results); i++ {
		if response.Results[i-1].Score < response.Results[i].Score {
			return false
		}
	}
	return true
}

func denseV3ResultsOrdered(results []DenseVectorSearchResult) bool {
	for i := 1; i < len(results); i++ {
		previous, current := results[i-1], results[i]
		if previous.Score < current.Score || (previous.Score == current.Score && bytes.Compare(previous.ID, current.ID) >= 0) {
			return false
		}
	}
	return true
}

func validateDenseQuantizedScorePlaneResponse(work documentservice.DenseSearchWork, proof *collections.ColumnGraphScorePlaneWork, request DenseVectorSearchRequest, resultCount int) error {
	if !work.Completed || !denseQuantizedCompletedGraphMatches(work, proof, request, resultCount) {
		return protocolError(iwire.ErrConsistencyUnavailable, "dense score-plane proof does not match the request")
	}
	return nil
}

func denseScorePlaneRouteMatchesGraph(graphRoute, proofRoute string) bool {
	switch proofRoute {
	case "typed_empty":
		return graphRoute == "typed_empty"
	case "typed_exact":
		return graphRoute == "typed_exact"
	case "quantized_rerank":
		return graphRoute == "typed_hnsw"
	default:
		return false
	}
}

func denseScorePlanePrefixRouteMatchesGraph(graphRoute, proofRoute string) bool {
	if graphRoute == "" {
		return proofRoute == "quantized_rerank"
	}
	return denseScorePlaneRouteMatchesGraph(graphRoute, proofRoute)
}

func denseFailureScoreCountersMatchGraph(graph collections.ColumnGraphQueryWork, proof *collections.ColumnGraphScorePlaneWork) bool {
	if proof == nil || !denseScorePlanePrefixCandidateCountersMatch(proof) ||
		graph.BaseCandidates > proof.QuantizedScoreCalls ||
		(proof.NormalizedCandidateWidth == 0 && graph.BaseShadowed != 0) ||
		proof.ExactSmallFilterScoreCalls > ^uint64(0)-proof.ExactBaseRerankScoreCalls {
		return false
	}
	exactBaseScoreCalls := proof.ExactBaseRerankScoreCalls + proof.ExactSmallFilterScoreCalls
	return proof.QuantizedScoreCalls == graph.BaseANNScored &&
		exactBaseScoreCalls == graph.ExactBaseScored &&
		exactBaseScoreCalls == graph.BaseResultIDs &&
		proof.ExactSuffixScoreCalls == graph.DeltaScored
}

func denseQuantizedCompletedGraphMatches(work documentservice.DenseSearchWork, proof *collections.ColumnGraphScorePlaneWork, request DenseVectorSearchRequest, resultCount int) bool {
	if proof == nil || !proof.Available || !proof.Completed || !proof.Snapshot.Available ||
		!denseScorePlaneRequestMatches(proof, request, true) ||
		(proof.Route != "typed_empty" && proof.Route != "typed_exact" && proof.Route != "quantized_rerank") ||
		!work.Graph.Available || !work.Graph.Completed || !denseScorePlaneRouteMatchesGraph(work.Graph.Route, proof.Route) ||
		proof.Snapshot != work.Graph.Snapshot ||
		work.Graph.Filter.Attempted != (request.Filter != nil) ||
		(work.Graph.Filter.Attempted && !work.Graph.Filter.Completed) ||
		(request.Filter != nil && (resultCount < 0 || uint64(resultCount) != minUint64(uint64(request.TopK), work.Graph.Filter.EligibleRows))) ||
		!denseScorePlaneRerankCountersMatch(proof) ||
		!denseScorePlaneCountersMatchWork(work, proof, resultCount, request.Filter != nil) ||
		((proof.Route == "typed_exact" || proof.Route == "quantized_rerank") && !denseExactResultCountMatchesTopK(proof, request.TopK, resultCount)) ||
		resultCount > request.TopK ||
		(proof.Route == "typed_empty" && (resultCount != 0 || !work.Graph.Filter.Attempted || work.Graph.Filter.EligibleRows != 0)) ||
		(proof.Route == "quantized_rerank" && (proof.ActualRerankCandidates > proof.RerankCandidateCap ||
			proof.LiveShortlistCandidates > proof.RawRetainedCandidates ||
			proof.RawRetainedCandidates > proof.RawCandidateWidth ||
			proof.ActualRerankCandidates > proof.LiveShortlistCandidates ||
			(request.QuantizedRerankCandidates != 0 && proof.RerankCandidateCap > uint64(request.QuantizedRerankCandidates)))) {
		return false
	}
	return true
}

func denseScorePlaneRequestMatches(proof *collections.ColumnGraphScorePlaneWork, request DenseVectorSearchRequest, completedBytes bool) bool {
	codecOK := proof != nil && (proof.QuantizedCodec == collections.QuantizedVectorCodecScalarU8 ||
		(request.VectorRepresentation == collections.VectorIndexRepresentationCosineNormalizedF32V1 && proof.QuantizedCodec == collections.QuantizedVectorCodecSQ4))
	if proof == nil || request.TopK < 0 || request.EfSearch < 0 || request.QuantizedRerankCandidates < 0 ||
		proof.RequestedMode != request.QueryMode ||
		proof.EffectiveMode != collections.VectorIndexQueryModeQuantizedRerank ||
		proof.QuantizedIndexName != request.QuantizedIndexName ||
		!codecOK || proof.QuantizedVersion != 1 ||
		proof.QuantizedConfigHash != 0 || proof.RequestedTopK != uint64(request.TopK) ||
		proof.RequestedEFSearch != uint64(request.EfSearch) ||
		proof.RequestedRerankCandidates != uint64(request.QuantizedRerankCandidates) ||
		(request.ExpectedGeneration != 0 && proof.Snapshot.Available && proof.Snapshot.SchemaGeneration > request.ExpectedGeneration) {
		return false
	}
	return !completedBytes || denseScorePlaneByteCountersMatch(proof, uint64(len(request.Query)))
}

func denseFailureProofs(err error) (*documentservice.DenseSearchWork, *collections.ColumnGraphScorePlaneWork) {
	var decoded *DenseVectorSearchDecodeError
	if errors.As(err, &decoded) {
		return decoded.DenseWork, decoded.ScorePlane
	}
	var remote *WireError
	if errors.As(err, &remote) {
		return remote.DenseWork, remote.ScorePlane
	}
	return nil, nil
}

func denseWorkRequiresScorePlane(work *documentservice.DenseSearchWork) bool {
	if work == nil {
		return false
	}
	// Availability, snapshot, and filter evidence can all exist before the
	// selected quantized search establishes its score-plane owner.
	graph, output := work.Graph, work.Output
	return work.Completed || graph.Completed || graph.Route != "" ||
		graph.BaseANNScored != 0 || graph.BaseCandidates != 0 || graph.BaseEdges != 0 ||
		graph.DeltaScored != 0 || graph.ExactBaseScored != 0 || graph.BaseShadowed != 0 || graph.BaseResultIDs != 0 ||
		output.Attempted || output.Completed || output.Requested != 0 || output.Fetched != 0 || output.Missing != 0 ||
		output.OutputBytes != 0 || output.RetainedPayloadFetches != 0 || output.JSONReconstructionRows != 0 || output.TypedColumnRows != 0
}

func denseCompletedGraphResultCount(proof *collections.ColumnGraphScorePlaneWork, topK int) (int, bool) {
	if proof == nil || !proof.Completed || topK < 0 {
		return 0, false
	}
	if proof.Route == "typed_empty" {
		return 0, true
	}
	if proof.Route != "typed_exact" && proof.Route != "quantized_rerank" ||
		proof.ExactSmallFilterScoreCalls > ^uint64(0)-proof.ExactBaseRerankScoreCalls {
		return 0, false
	}
	total := proof.ExactBaseRerankScoreCalls + proof.ExactSmallFilterScoreCalls
	if proof.ExactSuffixScoreCalls > ^uint64(0)-total {
		return 0, false
	}
	total += proof.ExactSuffixScoreCalls
	if uint64(topK) < total {
		total = uint64(topK)
	}
	return int(total), uint64(int(total)) == total
}

func denseFailureOutputMatchesCompletedGraph(output documentservice.DenseSearchOutputWork, resultCount uint64) bool {
	if !output.Attempted {
		return output == (documentservice.DenseSearchOutputWork{})
	}
	if output.Requested != resultCount || output.Fetched > output.Requested || output.Missing > output.Requested-output.Fetched ||
		output.Missing > resultCount || output.RetainedPayloadFetches > resultCount-output.Missing ||
		output.Fetched > output.RetainedPayloadFetches || output.JSONReconstructionRows != output.Fetched ||
		output.TypedColumnRows > output.RetainedPayloadFetches || (output.Fetched == 0 && output.OutputBytes != 0) {
		return false
	}
	return !output.Completed ||
		(output.RetainedPayloadFetches == resultCount-output.Missing && output.Fetched == output.RetainedPayloadFetches)
}

// validateDenseQuantizedFailureProof binds any decoded failure evidence to the
// public request. Failure proofs are prefixes: request identity and captured
// owner/filter state and already-emitted sibling score counters remain
// authoritative, while result-count and byte relations apply only to a pair
// of completed proofs.
func validateDenseQuantizedFailureProof(err error, request DenseVectorSearchRequest) error {
	work, proof := denseFailureProofs(err)
	if work == nil && proof == nil {
		return err
	}
	mismatch := (proof != nil && work == nil) || (proof == nil && denseWorkRequiresScorePlane(work))
	if proof != nil && !denseScorePlaneRequestMatches(proof, request, proof.Completed) {
		mismatch = true
	}
	if work != nil {
		graph := work.Graph
		if graph.Snapshot.Available && request.ExpectedGeneration != 0 && graph.Snapshot.SchemaGeneration > request.ExpectedGeneration {
			mismatch = true
		}
		if graph.Filter.Attempted && request.Filter == nil {
			mismatch = true
		}
		if proof != nil {
			if !proof.Available || !graph.Available ||
				!proof.Snapshot.Available || !graph.Snapshot.Available || graph.Snapshot != proof.Snapshot ||
				proof.Completed != graph.Completed ||
				!denseScorePlanePrefixRouteMatchesGraph(graph.Route, proof.Route) ||
				!denseFailureScoreCountersMatchGraph(graph, proof) ||
				(work.Completed && (!graph.Completed || !work.Output.Completed)) {
				mismatch = true
			}
			if request.Filter != nil && (!graph.Filter.Attempted || !graph.Filter.Completed) {
				mismatch = true
			}
			if graph.Completed && proof.Completed {
				resultCount, ok := denseCompletedGraphResultCount(proof, request.TopK)
				if !ok || !denseQuantizedCompletedGraphMatches(*work, proof, request, resultCount) ||
					!denseFailureOutputMatchesCompletedGraph(work.Output, uint64(resultCount)) {
					mismatch = true
				}
			} else if work.Output != (documentservice.DenseSearchOutputWork{}) {
				mismatch = true
			}
		}
	}
	if !mismatch {
		return err
	}
	// Do not wrap the remote WireError: callers must not continue to classify a
	// request-mismatched proof as an authenticated service error.
	return &DenseVectorSearchDecodeError{
		Err:       protocolError(iwire.ErrConsistencyUnavailable, "dense failure proof does not match the request"),
		DenseWork: work, ScorePlane: proof,
	}
}

func denseExactResultCountMatchesTopK(proof *collections.ColumnGraphScorePlaneWork, topK, resultCount int) bool {
	if proof == nil || topK < 0 || resultCount < 0 || proof.ExactSmallFilterScoreCalls > ^uint64(0)-proof.ExactBaseRerankScoreCalls {
		return false
	}
	total := proof.ExactBaseRerankScoreCalls + proof.ExactSmallFilterScoreCalls
	if proof.ExactSuffixScoreCalls > ^uint64(0)-total {
		return false
	}
	total += proof.ExactSuffixScoreCalls
	if uint64(topK) < total {
		total = uint64(topK)
	}
	return uint64(resultCount) == total
}

const denseTypedScalarExactLimit = uint64(4096)

func denseScorePlaneCountersMatchWork(work documentservice.DenseSearchWork, proof *collections.ColumnGraphScorePlaneWork, resultCount int, filterRequested bool) bool {
	if proof == nil || resultCount < 0 || proof.ExactSmallFilterScoreCalls > ^uint64(0)-proof.ExactBaseRerankScoreCalls {
		return false
	}
	exactBaseScoreCalls := proof.ExactBaseRerankScoreCalls + proof.ExactSmallFilterScoreCalls
	if proof.ExactSuffixScoreCalls > ^uint64(0)-exactBaseScoreCalls {
		return false
	}
	exactScoreCalls := exactBaseScoreCalls + proof.ExactSuffixScoreCalls
	if work.Graph.BaseEdges != 0 || (proof.NormalizedCandidateWidth == 0 && work.Graph.BaseShadowed != 0) ||
		(!filterRequested && proof.ExactSmallFilterScoreCalls != 0) ||
		(filterRequested && (exactScoreCalls > work.Graph.Filter.EligibleRows ||
			(proof.Route == "typed_exact" && exactScoreCalls != work.Graph.Filter.EligibleRows))) {
		return false
	}
	switch proof.Route {
	case "typed_empty":
		if work.Graph.BaseShadowed != 0 {
			return false
		}
	case "typed_exact":
		if filterRequested {
			if work.Graph.Filter.EligibleRows == 0 ||
				(proof.NormalizedCandidateWidth != 0 && work.Graph.Filter.EligibleRows > denseTypedScalarExactLimit) {
				return false
			}
		} else if proof.NormalizedCandidateWidth != 0 || proof.RawCandidateWidth != 0 || proof.RerankCandidateCap != 0 || work.Graph.BaseShadowed != 0 {
			return false
		}
	case "quantized_rerank":
		// Minimal traversal suppresses BaseCandidates without a filter; filtered
		// traversal reports the candidate set that must cover every retained row.
		if filterRequested {
			if work.Graph.Filter.EligibleRows <= denseTypedScalarExactLimit || proof.RawRetainedCandidates > work.Graph.BaseCandidates {
				return false
			}
		} else if work.Graph.BaseCandidates != 0 {
			return false
		}
		if work.Graph.BaseShadowed > proof.RawRetainedCandidates ||
			proof.LiveShortlistCandidates != minUint64(proof.NormalizedCandidateWidth, proof.RawRetainedCandidates-work.Graph.BaseShadowed) {
			return false
		}
	default:
		return false
	}
	return proof.QuantizedScoreCalls == work.Graph.BaseANNScored &&
		work.Graph.BaseCandidates <= proof.QuantizedScoreCalls &&
		exactBaseScoreCalls == work.Graph.ExactBaseScored &&
		work.Graph.BaseResultIDs == exactBaseScoreCalls &&
		proof.ExactSuffixScoreCalls == work.Graph.DeltaScored &&
		uint64(resultCount) <= exactScoreCalls
}

func denseScorePlaneByteCountersMatch(proof *collections.ColumnGraphScorePlaneWork, dimension uint64) bool {
	if proof == nil || dimension == 0 {
		return false
	}
	codeBytesPerRow := dimension
	if proof.QuantizedCodec == collections.QuantizedVectorCodecSQ4 {
		codeBytesPerRow = (dimension + 1) / 2
	}
	if proof.QuantizedScoreCalls > ^uint64(0)/codeBytesPerRow {
		return false
	}
	if proof.QuantizedCodeBytesRead != proof.QuantizedScoreCalls*codeBytesPerRow {
		return false
	}
	if dimension > ^uint64(0)/4 {
		return false
	}
	bytesPerExact := dimension * 4
	if proof.ExactSmallFilterScoreCalls > ^uint64(0)-proof.ExactBaseRerankScoreCalls {
		return false
	}
	exactBaseCalls := proof.ExactBaseRerankScoreCalls + proof.ExactSmallFilterScoreCalls
	if exactBaseCalls > ^uint64(0)/bytesPerExact || proof.ExactSuffixScoreCalls > ^uint64(0)/bytesPerExact {
		return false
	}
	return proof.ExactBaseVectorBytesRead == exactBaseCalls*bytesPerExact &&
		proof.ExactSuffixVectorBytesRead == proof.ExactSuffixScoreCalls*bytesPerExact
}

func (s *Server) handleVersionedDenseVectorSearch(ctx context.Context, state *connState, version uint64, sections []iwire.Section, dst []byte) (_ []byte, err error) {
	if version == iwire.DenseVectorSearchNormalizedVersion {
		return s.handleDenseNormalizedVectorSearch(ctx, state, sections, dst)
	}
	if version != iwire.DenseVectorSearchTypedVersion && version != iwire.DenseVectorSearchTypedQuantizedVersion && version != iwire.DenseVectorSearchOrdinaryVersion {
		return nil, protocolError(iwire.ErrUnsupportedVersion, "unsupported dense query version")
	}
	typed := version == iwire.DenseVectorSearchTypedVersion || version == iwire.DenseVectorSearchTypedQuantizedVersion
	defer clearDenseVectorSearchScratch(state)
	var proof *documentservice.DenseSearchWork
	var scorePlane *collections.ColumnGraphScorePlaneWork
	defer func() {
		if err != nil && typed {
			if proof == nil {
				proof = denseServiceWork(err)
			}
			if version == iwire.DenseVectorSearchTypedQuantizedVersion && scorePlane == nil {
				scorePlane = denseServiceScorePlane(err)
			}
			if proof != nil {
				err = &denseWorkError{error: err, work: *proof, scorePlane: scorePlane, version: version}
			}
		}
	}()
	deadline, err := deadlineUnixNanosFromSections(sections)
	if err != nil {
		return nil, err
	}
	if deadline <= 0 {
		return nil, protocolError(iwire.ErrInvalidCommand, "positive dense search deadline is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithDeadline(ctx, time.Unix(0, deadline))
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.documentService == nil {
		return nil, protocolError(iwire.ErrUnsupportedFeature, "dense document service is not configured")
	}
	sectionCount := 3
	if typed {
		sectionCount++
	}
	if version == iwire.DenseVectorSearchTypedQuantizedVersion {
		sectionCount++
	}
	if err := s.checkResponseSectionCount(sectionCount); err != nil {
		return nil, err
	}
	raw, ok, err := singletonSection(sections, iwire.SectionDenseSearchRequest)
	if err != nil || !ok {
		if err == nil {
			err = protocolError(iwire.ErrInvalidCommand, "dense search request missing")
		}
		return nil, err
	}
	request, leaves, err := decodeDenseVectorSearchRequest(raw, s.limits, state.vectorQuery[:0], &state.denseFilter, state.denseFilters[:0])
	if err != nil {
		return nil, err
	}
	state.vectorQuery = request.Query[:0]
	state.denseFilters = leaves[:0]
	if version == iwire.DenseVectorSearchTypedQuantizedVersion {
		optionsRaw, optionsOK, optionsErr := singletonSection(sections, iwire.SectionDenseSearchQuantizedOptions)
		if optionsErr != nil || !optionsOK {
			if optionsErr == nil {
				optionsErr = protocolError(iwire.ErrInvalidCommand, "dense quantized options missing")
			}
			return nil, optionsErr
		}
		for _, section := range sections {
			if section.ID == iwire.SectionDenseSearchQuantizedOptions && section.Flags != iwire.SectionFlagCritical {
				return nil, protocolError(iwire.ErrInvalidCommand, "dense quantized options section must be critical")
			}
		}
		options, optionsErr := decodeDenseQuantizedOptions(optionsRaw, s.limits)
		if optionsErr != nil {
			return nil, optionsErr
		}
		request.QueryMode = options.QueryMode
		request.QuantizedIndexName = options.QuantizedIndexName
		request.QuantizedRerankCandidates = options.QuantizedRerankCandidates
		if request.EfSearch == 0 {
			return nil, protocolError(iwire.ErrInvalidCommand, "typed dense quantized search requires an explicit positive ef_search")
		}
	}
	// Legacy typed commands retain their mandatory proofs through the service's
	// legacy representation path; they do not request the normalized-v4 opt-in.
	query := documentservice.DenseVectorSearchRequest{
		ExpectedGeneration:          request.ExpectedGeneration,
		QueryEmbedding:              request.Query,
		TopK:                        request.TopK,
		EfSearch:                    request.EfSearch,
		QueryMode:                   request.QueryMode,
		QuantizedIndexName:          request.QuantizedIndexName,
		QuantizedRerankCandidates:   request.QuantizedRerankCandidates,
		Route:                       documentservice.RouteAnn,
		Filter:                      request.Filter,
		ReturnEmbedding:             request.ReturnEmbedding,
		VectorRepresentation:        "",
		RequireVectorRepresentation: true,
	}
	var response documentservice.RawDenseVectorSearchResponse
	if version == iwire.DenseVectorSearchOrdinaryVersion {
		query.Route = ""
		response, err = s.documentService.SearchDenseVectorRawInto(ctx, request.Index, query, state.denseResults[:0])
	} else {
		response, err = s.documentService.SearchDenseVectorNativeRawInto(ctx, request.Index, query, state.denseResults[:0])
	}
	if err != nil {
		return nil, err
	}
	proof = response.DenseWork
	scorePlane = response.ScorePlane
	state.denseResults = response.Results[:0]
	if response.TypedColumnGraph != typed {
		return nil, protocolError(iwire.ErrUnsupportedFeature, "dense command version does not match index strategy")
	}

	if version == iwire.DenseVectorSearchOrdinaryVersion && ordinaryDenseResponseRouteTag(response) == 0 {
		return nil, protocolError(iwire.ErrConsistencyUnavailable, "ordinary dense service response did not prove the selected route")
	}

	state.idsScratch = resizeByteSlices(state.idsScratch, len(response.Results))
	state.docsScratch = resizeByteSlices(state.docsScratch, len(response.Results))
	for i := range response.Results {
		state.idsScratch[i] = response.Results[i].ID
		state.docsScratch[i] = response.Results[i].Document
	}
	state.denseMeta = appendVersionedDenseVectorSearchResponse(state.denseMeta[:0], response, version)
	if typed {
		state.denseMeta[0] = iwire.DenseVectorSearchTypedRouteTag
		if version == iwire.DenseVectorSearchTypedQuantizedVersion {
			state.denseMeta[0] = iwire.DenseVectorSearchTypedQuantizedRouteTag
		}
	}
	var proofBytes []byte
	var proofScratch [380]byte
	var scorePlaneBytes []byte
	var scorePlaneScratch [2048]byte
	if typed {
		if proof == nil || !proof.Completed {
			return nil, protocolError(iwire.ErrConsistencyUnavailable, "selected dense work is unavailable")
		}
		proofBytes, err = appendDenseWork(proofScratch[:0], *proof)
		if err != nil {
			return nil, err
		}
		if err := s.checkResponseSectionLen("dense work", len(proofBytes)); err != nil {
			return nil, err
		}
	}
	if version == iwire.DenseVectorSearchTypedQuantizedVersion {
		if scorePlane == nil || !scorePlane.Available || !scorePlane.Completed {
			return nil, protocolError(iwire.ErrConsistencyUnavailable, "selected dense score-plane proof is unavailable")
		}
		scorePlaneBytes, err = appendDenseScorePlane(scorePlaneScratch[:0], *scorePlane, s.limits)
		if err != nil {
			return nil, err
		}
		if err := s.checkResponseSectionLen("dense score-plane proof", len(scorePlaneBytes)); err != nil {
			return nil, err
		}
	}
	idLen := iwire.ByteVectorEncodedLen(state.idsScratch)
	docLen := iwire.ByteVectorEncodedLen(state.docsScratch)
	idBytes, err := denseByteVectorPayloadLen(state.idsScratch)
	if err != nil {
		return nil, err
	}
	docBytes, err := denseByteVectorPayloadLen(state.docsScratch)
	if err != nil {
		return nil, err
	}
	if err := s.checkResponseSectionLen("dense ids", idLen); err != nil {
		return nil, err
	}
	if err := s.checkResponseSectionLen("dense documents", docLen); err != nil {
		return nil, err
	}
	if err := s.checkResponseSectionLen("dense metadata", len(state.denseMeta)); err != nil {
		return nil, err
	}
	if err := s.checkResponseByteVectorLen("dense ids", idBytes); err != nil {
		return nil, err
	}
	if err := s.checkResponseByteVectorLen("dense documents", docBytes); err != nil {
		return nil, err
	}
	bodyLen := uint64(0)
	for _, section := range []struct {
		id     iwire.SectionID
		length int
	}{{iwire.SectionDocumentIDs, idLen}, {iwire.SectionDocuments, docLen}, {iwire.SectionDenseSearchResponse, len(state.denseMeta)}} {
		sectionLen, err := responseSectionBodyLen(section.id, section.length)
		if err != nil {
			return nil, err
		}
		bodyLen, err = addResponseLen(bodyLen, sectionLen)
		if err != nil {
			return nil, err
		}
	}
	if proofBytes != nil {
		sectionLen, err := responseSectionBodyLen(iwire.SectionDenseSearchWork, len(proofBytes))
		if err != nil {
			return nil, err
		}
		bodyLen, err = addResponseLen(bodyLen, sectionLen)
		if err != nil {
			return nil, err
		}
	}
	if scorePlaneBytes != nil {
		sectionLen, err := responseSectionBodyLen(iwire.SectionDenseSearchScorePlaneProof, len(scorePlaneBytes))
		if err != nil {
			return nil, err
		}
		bodyLen, err = addResponseLen(bodyLen, sectionLen)
		if err != nil {
			return nil, err
		}
	}
	if err := s.checkResponseBodyLen(bodyLen); err != nil {
		return nil, err
	}
	for _, section := range []struct {
		id     iwire.SectionID
		length int
	}{
		{iwire.SectionDocumentIDs, idLen},
		{iwire.SectionDocuments, docLen},
		{iwire.SectionDenseSearchResponse, len(state.denseMeta)},
	} {
		dst, err = iwire.AppendSectionHeader(dst, section.id, 0, section.length)
		if err != nil {
			return nil, err
		}
		switch section.id {
		case iwire.SectionDocumentIDs:
			dst = iwire.AppendByteVectorWithEncodedLen(dst, idLen, state.idsScratch...)
		case iwire.SectionDocuments:
			dst = iwire.AppendByteVectorWithEncodedLen(dst, docLen, state.docsScratch...)
		default:
			dst = append(dst, state.denseMeta...)
		}
	}
	if proofBytes != nil {
		dst, err = iwire.AppendSection(dst, iwire.Section{ID: iwire.SectionDenseSearchWork, Flags: iwire.SectionFlagCritical, Bytes: proofBytes})
		if err != nil {
			return nil, err
		}
	}
	if scorePlaneBytes != nil {
		dst, err = iwire.AppendSection(dst, iwire.Section{ID: iwire.SectionDenseSearchScorePlaneProof, Flags: iwire.SectionFlagCritical, Bytes: scorePlaneBytes})
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func clearDenseVectorSearchScratch(state *connState) {
	state.denseMeta = retainSmallPayloadScratch(state.denseMeta)
	clear(state.denseResults[:cap(state.denseResults)])
	if cap(state.denseResults) > maxRetainedGetManyScratchItems {
		state.denseResults = nil
	} else {
		state.denseResults = state.denseResults[:0]
	}
	clear(state.idsScratch[:cap(state.idsScratch)])
	if cap(state.idsScratch) > maxRetainedGetManyScratchItems {
		state.idsScratch = nil
	} else {
		state.idsScratch = state.idsScratch[:0]
	}
	clear(state.docsScratch[:cap(state.docsScratch)])
	if cap(state.docsScratch) > maxRetainedGetManyScratchItems {
		state.docsScratch = nil
	} else {
		state.docsScratch = state.docsScratch[:0]
	}
	if cap(state.vectorQuery) > maxRetainedGetManyScratchItems {
		state.vectorQuery = nil
	} else {
		state.vectorQuery = state.vectorQuery[:0]
	}
	clear(state.denseFilters[:cap(state.denseFilters)])
	state.denseFilters = state.denseFilters[:0]
	state.denseFilter = documentservice.Filter{}
}

func retainSmallPayloadScratch(payload []byte) []byte {
	if cap(payload) > maxRetainedGetManyPayloadBytes {
		return nil
	}
	return payload[:0]
}

func denseByteVectorPayloadLen(items [][]byte) (int, error) {
	total := 0
	for _, item := range items {
		var ok bool
		total, ok = addPayloadLen(total, len(item))
		if !ok {
			return 0, protocolError(iwire.ErrResourceExhausted, "dense byte-vector length exceeds int capacity")
		}
	}
	return total, nil
}

func resizeByteSlices(dst [][]byte, count int) [][]byte {
	if count <= cap(dst) {
		if count < len(dst) {
			clear(dst[count:])
		}
		return dst[:count]
	}
	return make([][]byte, count)
}

func appendDenseVectorSearchRequest(dst []byte, request DenseVectorSearchRequest, limits iwire.Limits) ([]byte, error) {
	limits = denseDefaultLimits(limits)
	if request.Index == "" || request.TopK <= 0 || request.EfSearch < 0 || len(request.Query) == 0 {
		return nil, protocolError(iwire.ErrInvalidCommand, "dense search requires index, query, positive top_k, and non-negative ef_search")
	}
	if request.TopK > limits.MaxByteVectorItems {
		return nil, protocolError(iwire.ErrResourceExhausted, "dense top_k %d exceeds limit %d", request.TopK, limits.MaxByteVectorItems)
	}
	if request.EfSearch > limits.MaxByteVectorItems {
		return nil, protocolError(iwire.ErrResourceExhausted, "dense ef_search %d exceeds limit %d", request.EfSearch, limits.MaxByteVectorItems)
	}
	if uint64(len(request.Index)) > limits.MaxDeterministicNameBytes {
		return nil, protocolError(iwire.ErrResourceExhausted, "dense index name exceeds limit")
	}
	if len(request.Query) > limits.MaxByteVectorItems || uint64(len(request.Query))*4 > limits.MaxSectionLen {
		return nil, protocolError(iwire.ErrResourceExhausted, "dense query exceeds limit")
	}
	leaves, err := countDenseFilterLeaves(request.Filter, 0)
	if err != nil {
		return nil, err
	}

	dst = binary.AppendUvarint(dst, uint64(len(request.Index)))
	dst = append(dst, request.Index...)
	dst = binary.AppendUvarint(dst, uint64(request.TopK))
	dst = binary.AppendUvarint(dst, uint64(request.EfSearch))
	dst = binary.AppendUvarint(dst, request.ExpectedGeneration)
	if request.ReturnEmbedding {
		dst = append(dst, 1)
	} else {
		dst = append(dst, 0)
	}
	dst = binary.AppendUvarint(dst, uint64(len(request.Query)))
	for _, value := range request.Query {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, protocolError(iwire.ErrInvalidCommand, "dense query must be finite")
		}
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(value))
	}
	dst = binary.AppendUvarint(dst, uint64(leaves))
	dst, err = appendDenseFilterLeaves(dst, request.Filter, limits)
	if err == nil && uint64(len(dst)) > limits.MaxSectionLen {
		err = protocolError(iwire.ErrResourceExhausted, "dense search request exceeds section limit")
	}
	return dst, err
}

const denseQuantizedOptionsVersion = uint64(1)

func appendDenseQuantizedOptions(dst []byte, request DenseVectorSearchRequest, limits iwire.Limits) ([]byte, error) {
	limits = denseDefaultLimits(limits)
	if request.QueryMode != collections.VectorIndexQueryModeQuantizedRerank {
		return nil, protocolError(iwire.ErrInvalidCommand, "typed dense quantized options require query_mode quantized_rerank")
	}
	if request.QuantizedIndexName == "" {
		return nil, protocolError(iwire.ErrInvalidCommand, "typed dense quantized options require quantized_index_name")
	}
	if !utf8.ValidString(request.QuantizedIndexName) {
		return nil, protocolError(iwire.ErrInvalidCommand, "typed dense quantized index name must be valid UTF-8")
	}
	if request.QuantizedRerankCandidates < 0 {
		return nil, protocolError(iwire.ErrInvalidCommand, "typed dense quantized rerank candidates must be non-negative")
	}
	if request.QuantizedRerankCandidates != 0 && request.QuantizedRerankCandidates < request.TopK {
		return nil, protocolError(iwire.ErrInvalidCommand, "typed dense quantized rerank candidates must be zero or at least top_k")
	}
	if request.QuantizedRerankCandidates > limits.MaxByteVectorItems {
		return nil, protocolError(iwire.ErrResourceExhausted, "typed dense quantized rerank candidates exceed limit")
	}
	if uint64(len(request.QuantizedIndexName)) > limits.MaxDeterministicNameBytes {
		return nil, protocolError(iwire.ErrResourceExhausted, "typed dense quantized index name exceeds limit")
	}
	dst = binary.AppendUvarint(dst, denseQuantizedOptionsVersion)
	dst = binary.AppendUvarint(dst, 1) // quantized_rerank mode
	dst = binary.AppendUvarint(dst, uint64(len(request.QuantizedIndexName)))
	dst = append(dst, request.QuantizedIndexName...)
	dst = binary.AppendUvarint(dst, uint64(request.QuantizedRerankCandidates))
	if uint64(len(dst)) > limits.MaxSectionLen {
		return nil, protocolError(iwire.ErrResourceExhausted, "typed dense quantized options exceed section limit")
	}
	return dst, nil
}

func decodeDenseQuantizedOptions(raw []byte, limits iwire.Limits) (DenseVectorSearchRequest, error) {
	limits = denseDefaultLimits(limits)
	off := 0
	version, err := readUvarintField(raw, &off, "dense quantized options version")
	if err != nil || version != denseQuantizedOptionsVersion {
		if err != nil {
			return DenseVectorSearchRequest{}, err
		}
		return DenseVectorSearchRequest{}, protocolError(iwire.ErrUnsupportedVersion, "unsupported dense quantized options version %d", version)
	}
	mode, err := readUvarintField(raw, &off, "dense quantized options mode")
	if err != nil || mode != 1 {
		if err != nil {
			return DenseVectorSearchRequest{}, err
		}
		return DenseVectorSearchRequest{}, protocolError(iwire.ErrUnsupportedFeature, "unsupported dense quantized options mode")
	}
	name, err := readDenseString(raw, &off, limits.MaxDeterministicNameBytes, "dense quantized index name")
	if err != nil || name == "" {
		if err != nil {
			return DenseVectorSearchRequest{}, err
		}
		return DenseVectorSearchRequest{}, protocolError(iwire.ErrInvalidCommand, "dense quantized index name is empty")
	}
	if !utf8.ValidString(name) {
		return DenseVectorSearchRequest{}, protocolError(iwire.ErrMalformedFrame, "dense quantized index name must be valid UTF-8")
	}
	r, err := readDenseInt(raw, &off, "dense quantized rerank candidates")
	if err != nil {
		return DenseVectorSearchRequest{}, err
	}
	if r > limits.MaxByteVectorItems {
		return DenseVectorSearchRequest{}, protocolError(iwire.ErrResourceExhausted, "dense quantized rerank candidates exceed limit")
	}
	if off != len(raw) {
		return DenseVectorSearchRequest{}, protocolError(iwire.ErrMalformedFrame, "dense quantized options have trailing bytes")
	}
	return DenseVectorSearchRequest{QueryMode: collections.VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: name, QuantizedRerankCandidates: r}, nil
}

func countDenseFilterLeaves(filter *documentservice.Filter, depth int) (int, error) {
	if filter == nil {
		return 0, nil
	}
	if depth >= denseFilterMaxDepth {
		return 0, protocolError(iwire.ErrResourceExhausted, "dense filter exceeds maximum depth")
	}
	op := strings.ToLower(strings.TrimSpace(filter.Operator))
	if op != "and" {
		if _, ok := denseFilterOperatorCode(op); !ok || strings.TrimSpace(filter.Field) == "" || len(filter.Conditions) != 0 {
			return 0, protocolError(iwire.ErrUnsupportedFeature, "dense filter supports equality/range leaves joined by AND")
		}
		return 1, nil
	}
	if filter.Field != "" || filter.Value != nil || len(filter.Conditions) == 0 {
		return 0, protocolError(iwire.ErrInvalidCommand, "dense AND filter is malformed")
	}
	total := 0
	for i := range filter.Conditions {
		count, err := countDenseFilterLeaves(&filter.Conditions[i], depth+1)
		if err != nil {
			return 0, err
		}
		total += count
		if total > denseFilterMaxLeaves {
			return 0, protocolError(iwire.ErrResourceExhausted, "dense filter exceeds leaf limit")
		}
	}
	return total, nil
}

func appendDenseFilterLeaves(dst []byte, filter *documentservice.Filter, limits iwire.Limits) ([]byte, error) {
	if filter == nil {
		return dst, nil
	}
	op := strings.ToLower(strings.TrimSpace(filter.Operator))
	if op == "and" {
		var err error
		for i := range filter.Conditions {
			dst, err = appendDenseFilterLeaves(dst, &filter.Conditions[i], limits)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	}
	code, _ := denseFilterOperatorCode(op)
	field := strings.TrimSpace(filter.Field)
	if uint64(len(field)) > limits.MaxDeterministicNameBytes {
		return nil, protocolError(iwire.ErrResourceExhausted, "dense filter field exceeds limit")
	}
	dst = binary.AppendUvarint(dst, uint64(len(field)))
	dst = append(dst, field...)
	dst = append(dst, code)
	return appendDenseFilterValue(dst, filter.Value, code, limits)
}

func denseFilterOperatorCode(op string) (byte, bool) {
	switch op {
	case "==":
		return denseFilterEQ, true
	case ">":
		return denseFilterGT, true
	case ">=":
		return denseFilterGTE, true
	case "<":
		return denseFilterLT, true
	case "<=":
		return denseFilterLTE, true
	default:
		return 0, false
	}
}

func denseFilterOperator(code byte) (string, bool) {
	switch code {
	case denseFilterEQ:
		return "==", true
	case denseFilterGT:
		return ">", true
	case denseFilterGTE:
		return ">=", true
	case denseFilterLT:
		return "<", true
	case denseFilterLTE:
		return "<=", true
	default:
		return "", false
	}
}

func appendDenseFilterValue(dst []byte, value any, operator byte, limits iwire.Limits) ([]byte, error) {
	switch typed := value.(type) {
	case string:
		if uint64(len(typed)) > limits.MaxSectionLen {
			return nil, protocolError(iwire.ErrResourceExhausted, "dense filter string exceeds limit")
		}
		dst = append(dst, denseValueString)
		dst = binary.AppendUvarint(dst, uint64(len(typed)))
		return append(dst, typed...), nil
	case bool:
		if operator != denseFilterEQ {
			return nil, protocolError(iwire.ErrInvalidCommand, "boolean dense filters support equality only")
		}
		dst = append(dst, denseValueBool)
		if typed {
			return append(dst, 1), nil
		}
		return append(dst, 0), nil
	case int:
		return appendDenseInt64(dst, int64(typed)), nil
	case int64:
		return appendDenseInt64(dst, typed), nil
	case float64:
		return appendDenseFloat64(dst, typed)
	case json.Number:
		if integer, err := typed.Int64(); err == nil {
			return appendDenseInt64(dst, integer), nil
		}
		value, err := typed.Float64()
		if err != nil {
			return nil, protocolError(iwire.ErrInvalidCommand, "dense filter number is invalid")
		}
		return appendDenseFloat64(dst, value)
	default:
		return nil, protocolError(iwire.ErrInvalidCommand, "dense filter value type is unsupported")
	}
}

func appendDenseInt64(dst []byte, value int64) []byte {
	dst = append(dst, denseValueInt64)
	return binary.AppendVarint(dst, value)
}

func appendDenseFloat64(dst []byte, value float64) ([]byte, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, protocolError(iwire.ErrInvalidCommand, "dense filter number must be finite")
	}
	dst = append(dst, denseValueDouble)
	return binary.LittleEndian.AppendUint64(dst, math.Float64bits(value)), nil
}

func decodeDenseVectorSearchRequest(src []byte, limits iwire.Limits, query []float32, root *documentservice.Filter, leaves []documentservice.Filter) (DenseVectorSearchRequest, []documentservice.Filter, error) {
	limits = denseDefaultLimits(limits)
	var request DenseVectorSearchRequest
	off := 0
	index, err := readDenseString(src, &off, limits.MaxDeterministicNameBytes, "index")
	if err != nil || index == "" {
		return request, leaves, denseDecodeError(err, "dense index is empty")
	}
	request.Index = index
	topK, err := readDenseInt(src, &off, "top_k")
	if err != nil || topK <= 0 {
		return request, leaves, denseDecodeError(err, "dense top_k must be positive")
	}
	if topK > limits.MaxByteVectorItems {
		return request, leaves, protocolError(iwire.ErrResourceExhausted, "dense top_k %d exceeds limit %d", topK, limits.MaxByteVectorItems)
	}
	request.TopK = topK
	efSearch, err := readDenseInt(src, &off, "ef_search")
	if err != nil {
		return request, leaves, err
	}
	if efSearch > limits.MaxByteVectorItems {
		return request, leaves, protocolError(iwire.ErrResourceExhausted, "dense ef_search %d exceeds limit %d", efSearch, limits.MaxByteVectorItems)
	}
	request.EfSearch = efSearch
	request.ExpectedGeneration, err = readUvarintField(src, &off, "expected_generation")
	if err != nil {
		return request, leaves, err
	}
	if off >= len(src) || (src[off] != 0 && src[off] != 1) {
		return request, leaves, protocolError(iwire.ErrMalformedFrame, "dense return_embedding is invalid")
	}
	request.ReturnEmbedding = src[off] == 1
	off++
	queryCount, err := readUvarintField(src, &off, "query_count")
	if err != nil || queryCount == 0 || queryCount > uint64(limits.MaxByteVectorItems) || queryCount > uint64((len(src)-off)/4) {
		return request, leaves, denseDecodeError(err, "dense query length is invalid")
	}
	if int(queryCount) <= cap(query) {
		query = query[:int(queryCount)]
	} else {
		query = make([]float32, int(queryCount))
	}
	for i := range query {
		query[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[off+i*4:]))
		if math.IsNaN(float64(query[i])) || math.IsInf(float64(query[i]), 0) {
			return request, leaves, protocolError(iwire.ErrInvalidCommand, "dense query must be finite")
		}
	}
	off += len(query) * 4
	request.Query = query
	leafCount, err := readUvarintField(src, &off, "filter_count")
	if err != nil || leafCount > denseFilterMaxLeaves || leafCount > uint64(len(src)-off) {
		return request, leaves, denseDecodeError(err, "dense filter count is invalid")
	}
	if int(leafCount) <= cap(leaves) {
		leaves = leaves[:int(leafCount)]
		clear(leaves)
	} else {
		leaves = make([]documentservice.Filter, int(leafCount))
	}
	for i := range leaves {
		field, err := readDenseString(src, &off, limits.MaxDeterministicNameBytes, "filter field")
		if err != nil || field == "" || off >= len(src) {
			return request, leaves, denseDecodeError(err, "dense filter field/operator is invalid")
		}
		op, ok := denseFilterOperator(src[off])
		off++
		if !ok {
			return request, leaves, protocolError(iwire.ErrUnsupportedFeature, "dense filter operator is unsupported")
		}
		value, err := readDenseFilterValue(src, &off, op, limits)
		if err != nil {
			return request, leaves, err
		}
		leaves[i] = documentservice.Filter{Field: field, Operator: op, Value: value}
	}
	if off != len(src) {
		return request, leaves, protocolError(iwire.ErrMalformedFrame, "dense request has trailing bytes")
	}
	if len(leaves) == 1 {
		*root = leaves[0]
		request.Filter = root
	} else if len(leaves) > 1 {
		*root = documentservice.Filter{Operator: "AND", Conditions: leaves}
		request.Filter = root
	} else {
		*root = documentservice.Filter{}
	}
	return request, leaves, nil
}

func readDenseFilterValue(src []byte, off *int, operator string, limits iwire.Limits) (any, error) {
	if *off >= len(src) {
		return nil, protocolError(iwire.ErrMalformedFrame, "dense filter value is missing")
	}
	kind := src[*off]
	*off += 1
	switch kind {
	case denseValueString:
		return readDenseString(src, off, limits.MaxSectionLen, "filter string")
	case denseValueBool:
		if operator != "==" || *off >= len(src) || (src[*off] != 0 && src[*off] != 1) {
			return nil, protocolError(iwire.ErrInvalidCommand, "dense boolean filter value is invalid")
		}
		value := src[*off] == 1
		*off += 1
		return value, nil
	case denseValueInt64:
		return readVarint(src, off)
	case denseValueDouble:
		if len(src)-*off < 8 {
			return nil, protocolError(iwire.ErrMalformedFrame, "dense double filter value is truncated")
		}
		value := math.Float64frombits(binary.LittleEndian.Uint64(src[*off:]))
		*off += 8
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, protocolError(iwire.ErrInvalidCommand, "dense filter number must be finite")
		}
		return value, nil
	default:
		return nil, protocolError(iwire.ErrMalformedFrame, "dense filter value type is invalid")
	}
}

func readDenseString(src []byte, off *int, limit uint64, field string) (string, error) {
	length, err := readUvarintField(src, off, field+" length")
	if err != nil {
		return "", err
	}
	if length > limit || length > uint64(len(src)-*off) {
		return "", protocolError(iwire.ErrResourceExhausted, "%s exceeds limit", field)
	}
	value := string(src[*off : *off+int(length)])
	*off += int(length)
	return value, nil
}

func readDenseInt(src []byte, off *int, field string) (int, error) {
	value, err := readUvarintField(src, off, field)
	if err != nil {
		return 0, err
	}
	maxInt := uint64(^uint(0) >> 1)
	if value > maxInt {
		return 0, protocolError(iwire.ErrResourceExhausted, "%s exceeds int capacity", field)
	}
	return int(value), nil
}

func denseDecodeError(err error, message string) error {
	if err != nil {
		return err
	}
	return protocolError(iwire.ErrMalformedFrame, "%s", message)
}

// ordinaryDenseANNRouteValid requires exactly one unit route counter, using
// comparisons rather than a sum that could overflow on malformed input.
func ordinaryDenseANNRouteValid(prepared, pack, fallback uint64) bool {
	return (prepared == 1 && pack == 0 && fallback == 0) ||
		(prepared == 0 && pack == 1 && fallback == 0) ||
		(prepared == 0 && pack == 0 && fallback == 1)
}

func ordinaryDenseResponseRouteTag(response documentservice.RawDenseVectorSearchResponse) byte {
	if response.TypedColumnGraph || response.ExactFallbacks != 0 || response.FullDocumentScanFallbacks != 0 || response.Candidates < len(response.Results) {
		return 0
	}
	if response.Route == documentservice.RouteExact && response.Exact && response.ColumnGraphPreparedSearch == 0 && response.SearchPackSearch == 0 && response.ColumnGraphFallbackSearch == 0 && response.ColumnGraphDeltaScored == 0 && uint64(response.Candidates) <= response.DocumentsScanned {
		return iwire.DenseVectorSearchOrdinaryExactRouteTag
	}
	if response.Route != documentservice.RouteAnn || response.Exact || response.DocumentsScanned != 0 || !ordinaryDenseANNRouteValid(response.ColumnGraphPreparedSearch, response.SearchPackSearch, response.ColumnGraphFallbackSearch) {
		return 0
	}
	if response.ColumnGraphFallbackSearch == 1 {
		return iwire.DenseVectorSearchOrdinaryCompatibilityANNRouteTag
	}
	return iwire.DenseVectorSearchOrdinaryANNRouteTag
}

func appendVersionedDenseVectorSearchResponse(dst []byte, response documentservice.RawDenseVectorSearchResponse, version uint64) []byte {
	tag := byte(0)
	if version == iwire.DenseVectorSearchOrdinaryVersion {
		tag = ordinaryDenseResponseRouteTag(response)
	}
	dst = append(dst, tag)
	dst = binary.AppendUvarint(dst, uint64(response.Candidates))
	dst = binary.AppendUvarint(dst, response.ExactFallbacks)
	dst = binary.AppendUvarint(dst, response.FullDocumentScanFallbacks)
	if version == iwire.DenseVectorSearchOrdinaryVersion {
		dst = binary.AppendUvarint(dst, response.ColumnGraphPreparedSearch)
		dst = binary.AppendUvarint(dst, response.SearchPackSearch)
		dst = binary.AppendUvarint(dst, response.ColumnGraphDeltaScored)
		dst = binary.AppendUvarint(dst, response.DocumentsScanned)
	}
	dst = binary.AppendUvarint(dst, uint64(len(response.Results)))
	for i := range response.Results {
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(response.Results[i].Score))
	}
	return dst
}

func validateOrdinaryDenseSections(sections []iwire.Section) error {
	if len(sections) != 3 {
		return protocolError(iwire.ErrMalformedFrame, "ordinary dense response requires exactly three sections")
	}
	for _, section := range sections {
		if section.Flags != 0 {
			return protocolError(iwire.ErrMalformedFrame, "ordinary dense response section flags are invalid")
		}
		switch section.ID {
		case iwire.SectionDocumentIDs, iwire.SectionDocuments, iwire.SectionDenseSearchResponse:
		default:
			return protocolError(iwire.ErrUnsupportedFeature, "unexpected ordinary dense response section")
		}
	}
	return nil
}

func decodeVersionedDenseVectorSearchResponse(version uint64, idsRaw, docsRaw, meta []byte, topK int, limits iwire.Limits, ids, docs [][]byte, results []DenseVectorSearchResult) (DenseVectorSearchResponse, [][]byte, [][]byte, []DenseVectorSearchResult, error) {
	limits = denseDefaultLimits(limits)
	var response DenseVectorSearchResponse
	var err error
	if version != iwire.DenseVectorSearchTypedVersion && version != iwire.DenseVectorSearchTypedQuantizedVersion && version != iwire.DenseVectorSearchOrdinaryVersion {
		return response, ids, docs, results, protocolError(iwire.ErrUnsupportedVersion, "unsupported dense search response version %d", version)
	}
	typed := version == iwire.DenseVectorSearchTypedVersion || version == iwire.DenseVectorSearchTypedQuantizedVersion
	ordinary := version == iwire.DenseVectorSearchOrdinaryVersion
	validTypedTag := metaTagForDenseVersion(version)
	if topK <= 0 || len(meta) == 0 || (typed && meta[0] != validTypedTag) || (ordinary && meta[0] != iwire.DenseVectorSearchOrdinaryANNRouteTag && meta[0] != iwire.DenseVectorSearchOrdinaryExactRouteTag && meta[0] != iwire.DenseVectorSearchOrdinaryCompatibilityANNRouteTag) {
		return response, ids, docs, results, protocolError(iwire.ErrMalformedFrame, "dense route proof is invalid")
	}
	response.Route = documentservice.RouteAnn
	response.TypedColumnGraph = typed
	if ordinary && meta[0] == iwire.DenseVectorSearchOrdinaryExactRouteTag {
		response.Route = documentservice.RouteExact
		response.Exact = true
	}
	off := 1
	response.Candidates, err = readDenseInt(meta, &off, "candidates")
	if err != nil {
		return response, ids, docs, results, err
	}
	response.ExactFallbacks, err = readUvarintField(meta, &off, "exact_fallbacks")
	if err != nil {
		return response, ids, docs, results, err
	}
	response.FullDocumentScanFallbacks, err = readUvarintField(meta, &off, "full_document_scan_fallbacks")
	if err != nil {
		return response, ids, docs, results, err
	}
	if ordinary {
		response.ColumnGraphPreparedSearch, err = readUvarintField(meta, &off, "column_graph_prepared_search")
		if err != nil {
			return response, ids, docs, results, err
		}
		response.SearchPackSearch, err = readUvarintField(meta, &off, "search_pack_search")
		if err != nil {
			return response, ids, docs, results, err
		}
		response.ColumnGraphDeltaScored, err = readUvarintField(meta, &off, "column_graph_delta_scored")
		if err != nil {
			return response, ids, docs, results, err
		}
		response.DocumentsScanned, err = readUvarintField(meta, &off, "documents_scanned")
		if err != nil {
			return response, ids, docs, results, err
		}
		if meta[0] == iwire.DenseVectorSearchOrdinaryCompatibilityANNRouteTag {
			response.ColumnGraphFallbackSearch = 1
		}
		ordinaryGraphRoute := ordinaryDenseANNRouteValid(response.ColumnGraphPreparedSearch, response.SearchPackSearch, response.ColumnGraphFallbackSearch)
		if (response.Exact && (response.ColumnGraphPreparedSearch != 0 || response.SearchPackSearch != 0 || response.ColumnGraphFallbackSearch != 0 || response.ColumnGraphDeltaScored != 0 || uint64(response.Candidates) > response.DocumentsScanned)) ||
			(!response.Exact && response.DocumentsScanned != 0) ||
			(!response.Exact && !ordinaryGraphRoute) {
			return response, ids, docs, results, protocolError(iwire.ErrConsistencyUnavailable, "ordinary dense counters do not match the selected route")
		}
	}
	count, err := readUvarintField(meta, &off, "result_count")
	if err != nil || count > uint64(topK) || count > uint64(limits.MaxByteVectorItems) || count > uint64((len(meta)-off)/8) || len(meta)-off != int(count)*8 {
		return response, ids, docs, results, denseDecodeError(err, "dense response lengths do not match")
	}
	ids, err = iwire.DecodeByteVectorItemsInto(ids[:0], idsRaw, limits)
	if err != nil {
		return response, ids, docs, results, err
	}
	docs, err = iwire.DecodeByteVectorItemsInto(docs[:0], docsRaw, limits)
	if err != nil {
		return response, ids, docs, results, err
	}
	if count != uint64(len(ids)) || len(ids) != len(docs) {
		return response, ids, docs, results, protocolError(iwire.ErrMalformedFrame, "dense response lengths do not match")
	}
	if int(count) <= cap(results) {
		if int(count) < len(results) {
			clear(results[int(count):])
		}
		results = results[:int(count)]
	} else {
		results = make([]DenseVectorSearchResult, int(count))
	}
	for i := range results {
		score := math.Float64frombits(binary.LittleEndian.Uint64(meta[off+i*8:]))
		if math.IsNaN(score) || math.IsInf(score, 0) {
			return response, ids, docs, results, protocolError(iwire.ErrMalformedFrame, "dense response score is not finite")
		}
		results[i] = DenseVectorSearchResult{ID: ids[i], Score: score, Document: docs[i]}
	}
	response.Results = results
	if response.ExactFallbacks != 0 || response.FullDocumentScanFallbacks != 0 || response.Candidates < len(results) {
		return DenseVectorSearchResponse{}, ids, docs, results, protocolError(iwire.ErrConsistencyUnavailable, "dense response did not prove the native route")
	}
	return response, ids, docs, results, nil
}

func metaTagForDenseVersion(version uint64) byte {
	if version == iwire.DenseVectorSearchTypedQuantizedVersion {
		return iwire.DenseVectorSearchTypedQuantizedRouteTag
	}
	return iwire.DenseVectorSearchTypedRouteTag
}

func denseDefaultLimits(limits iwire.Limits) iwire.Limits {
	defaults := iwire.DefaultLimits()
	if limits.MaxSectionLen == 0 {
		limits.MaxSectionLen = defaults.MaxSectionLen
	}
	if limits.MaxByteVectorItems <= 0 {
		limits.MaxByteVectorItems = defaults.MaxByteVectorItems
	}
	if limits.MaxDeterministicNameBytes == 0 {
		limits.MaxDeterministicNameBytes = defaults.MaxDeterministicNameBytes
	}
	return limits
}

// validateDenseResultDocumentNoFilterFast validates the common no-filter,
// no-embedding result document JSON without reflection or heap allocations.
// It returns handled=false on any complex JSON construct (escapes, nested
// objects/arrays, or >16 meta keys) so the caller falls back to the full
// encoding/json decoder with 100% identical fail-closed semantics.
func validateDenseResultDocumentNoFilterFast(raw, wantID []byte) (matched bool, handled bool) {
	if !utf8.Valid(raw) {
		return false, true
	}
	i := skipJSONWS(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return false, true
	}
	i = skipJSONWS(raw, i+1)
	if i >= len(raw) {
		return false, true
	}
	var seen uint8 // bit 0: id, 1: content, 2: embedding, 3: meta
	idMatched := false
	if raw[i] != '}' {
		for {
			key, next, ok, simple := parseSimpleJSONString(raw, i)
			if !simple {
				return false, false
			}
			if !ok {
				return false, true
			}
			i = skipJSONWS(raw, next)
			if i >= len(raw) || raw[i] != ':' {
				return false, true
			}
			i = skipJSONWS(raw, i+1)
			if i >= len(raw) {
				return false, true
			}
			switch string(key) {
			case "id":
				if seen&1 != 0 {
					return false, true
				}
				seen |= 1
				val, n, ok, simple := parseSimpleJSONString(raw, i)
				if !simple {
					return false, false
				}
				if !ok || !bytes.Equal(val, wantID) {
					return false, true
				}
				idMatched = true
				i = n
			case "content":
				if seen&2 != 0 {
					return false, true
				}
				seen |= 2
				_, n, ok, simple := parseSimpleJSONString(raw, i)
				if !simple {
					return false, false
				}
				if !ok {
					return false, true
				}
				i = n
			case "embedding":
				if seen&4 != 0 {
					return false, true
				}
				seen |= 4
				if !hasJSONNull(raw, i) {
					return false, true
				}
				i += 4
			case "meta":
				if seen&8 != 0 {
					return false, true
				}
				seen |= 8
				if hasJSONNull(raw, i) {
					i += 4
				} else {
					n, ok, simple := parseSimpleFlatJSONObject(raw, i)
					if !simple {
						return false, false
					}
					if !ok {
						return false, true
					}
					i = n
				}
			default:
				return false, true
			}
			i = skipJSONWS(raw, i)
			if i >= len(raw) {
				return false, true
			}
			if raw[i] == '}' {
				break
			}
			if raw[i] != ',' {
				return false, true
			}
			i = skipJSONWS(raw, i+1)
			if i >= len(raw) {
				return false, true
			}
		}
	}
	i = skipJSONWS(raw, i+1)
	if i != len(raw) {
		return false, true
	}
	if !idMatched && len(wantID) != 0 {
		return false, true
	}
	return true, true
}

func skipJSONWS(raw []byte, i int) int {
	for i < len(raw) {
		switch raw[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func hasJSONNull(raw []byte, i int) bool {
	return i+4 <= len(raw) && raw[i] == 'n' && raw[i+1] == 'u' && raw[i+2] == 'l' && raw[i+3] == 'l'
}

func parseSimpleJSONString(raw []byte, i int) (val []byte, next int, ok bool, simple bool) {
	if i >= len(raw) || raw[i] != '"' {
		return nil, i, false, true
	}
	start := i + 1
	for j := start; j < len(raw); j++ {
		c := raw[j]
		if c == '"' {
			return raw[start:j], j + 1, true, true
		}
		if c == '\\' || c < 0x20 {
			return nil, i, false, false
		}
	}
	return nil, i, false, true
}

func parseSimpleFlatJSONObject(raw []byte, i int) (next int, ok bool, simple bool) {
	if i >= len(raw) || raw[i] != '{' {
		return i, false, true
	}
	i = skipJSONWS(raw, i+1)
	if i >= len(raw) {
		return i, false, true
	}
	if raw[i] == '}' {
		return i + 1, true, true
	}
	var keys [16][]byte
	nKeys := 0
	for {
		key, n, kOK, kSimple := parseSimpleJSONString(raw, i)
		if !kSimple {
			return i, false, false
		}
		if !kOK {
			return i, false, true
		}
		for j := 0; j < nKeys; j++ {
			if bytes.Equal(keys[j], key) {
				return i, false, true
			}
		}
		if nKeys >= len(keys) {
			return i, false, false
		}
		keys[nKeys] = key
		nKeys++
		i = skipJSONWS(raw, n)
		if i >= len(raw) || raw[i] != ':' {
			return i, false, true
		}
		i = skipJSONWS(raw, i+1)
		if i >= len(raw) {
			return i, false, true
		}
		switch raw[i] {
		case '"':
			_, vn, vOK, vSimple := parseSimpleJSONString(raw, i)
			if !vSimple {
				return i, false, false
			}
			if !vOK {
				return i, false, true
			}
			i = vn
		case 't':
			if i+4 > len(raw) || string(raw[i:i+4]) != "true" {
				return i, false, true
			}
			i += 4
		case 'f':
			if i+5 > len(raw) || string(raw[i:i+5]) != "false" {
				return i, false, true
			}
			i += 5
		case 'n':
			if !hasJSONNull(raw, i) {
				return i, false, true
			}
			i += 4
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			vn, vOK := parseSimpleJSONNumber(raw, i)
			if !vOK {
				return i, false, false
			}
			i = vn
		default:
			return i, false, false
		}
		i = skipJSONWS(raw, i)
		if i >= len(raw) {
			return i, false, true
		}
		if raw[i] == '}' {
			return i + 1, true, true
		}
		if raw[i] != ',' {
			return i, false, true
		}
		i = skipJSONWS(raw, i+1)
		if i >= len(raw) {
			return i, false, true
		}
	}
}

func parseSimpleJSONNumber(raw []byte, i int) (int, bool) {
	if i < len(raw) && raw[i] == '-' {
		i++
	}
	if i >= len(raw) {
		return i, false
	}
	if raw[i] == '0' {
		i++
	} else if raw[i] >= '1' && raw[i] <= '9' {
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	} else {
		return i, false
	}
	if i < len(raw) && raw[i] == '.' {
		i++
		if i >= len(raw) || raw[i] < '0' || raw[i] > '9' {
			return i, false
		}
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	}
	if i < len(raw) && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
			i++
		}
		if i >= len(raw) || raw[i] < '0' || raw[i] > '9' {
			return i, false
		}
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	}
	return i, true
}
