package collections

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/brq"
	"github.com/snissn/gomap/TreeDB/internal/quantizedasset"
	"github.com/snissn/gomap/TreeDB/internal/rabitq"
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

const columnVectorGraphScalarU8CodeScale = 255.0 * 255.0

type columnVectorGraphQuantizedScorerKind uint8

const (
	columnVectorGraphQuantizedScorerKindNone columnVectorGraphQuantizedScorerKind = iota
	columnVectorGraphQuantizedScorerKindScalarU8
	columnVectorGraphQuantizedScorerKindRabitQ1Bit
	columnVectorGraphQuantizedScorerKindRabitQ1BitFastScan
	columnVectorGraphQuantizedScorerKindBRQ1Bit
	columnVectorGraphQuantizedScorerKindFloat16
	columnVectorGraphQuantizedScorerKindBFloat16
	columnVectorGraphQuantizedScorerKindFP8E4M3
	columnVectorGraphQuantizedScorerKindSQ4
)

type columnVectorGraphQuantizedScorer struct {
	kind           columnVectorGraphQuantizedScorerKind
	scalarU8       columnVectorGraphScalarU8QuantizedScorer
	rabitq         columnVectorGraphRabitQQuantizedScorer
	rabitqFastScan columnVectorGraphRabitQFastScanQuantizedScorer
	brq            columnVectorGraphBRQQuantizedScorer
	halfPrecision  columnVectorGraphHalfPrecisionQuantizedScorer
	fp8E4M3        columnVectorGraphFP8E4M3QuantizedScorer
	sq4            columnVectorGraphSQ4QuantizedScorer
}

func (r *columnVectorGraphPhysicalRowReader) prepareQuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, queryInvNorm float32, scratch *columnVectorGraphNativeSearchScratch) (columnVectorGraphQuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphQuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphQuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	switch qdef.Codec {
	case QuantizedVectorCodecScalarU8:
		scorer, err := r.prepareScalarU8QuantizedScorer(mode, indexName, query, queryInvNorm, scratch)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindScalarU8, scalarU8: scorer}, nil
	case rabitq.CodecName:
		scorer, err := r.prepareRabitQQuantizedScorer(mode, indexName, query, scratch)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindRabitQ1Bit, rabitq: scorer}, nil
	case QuantizedVectorCodecRaBitQ1BitFastScan:
		scorer, err := r.prepareRabitQFastScanQuantizedScorer(mode, indexName, query, scratch)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindRabitQ1BitFastScan, rabitqFastScan: scorer}, nil
	case brq.CodecName:
		scorer, err := r.prepareBRQQuantizedScorer(mode, indexName, query, scratch)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindBRQ1Bit, brq: scorer}, nil
	case QuantizedVectorCodecFloat16:
		scorer, err := r.prepareHalfPrecisionQuantizedScorer(mode, indexName, query, queryInvNorm, scratch, false)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindFloat16, halfPrecision: scorer}, nil
	case QuantizedVectorCodecBFloat16:
		scorer, err := r.prepareHalfPrecisionQuantizedScorer(mode, indexName, query, queryInvNorm, scratch, true)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindBFloat16, halfPrecision: scorer}, nil
	case QuantizedVectorCodecFP8E4M3:
		scorer, err := r.prepareFP8E4M3QuantizedScorer(mode, indexName, query, queryInvNorm, scratch)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindFP8E4M3, fp8E4M3: scorer}, nil
	case QuantizedVectorCodecSQ4:
		scorer, err := r.prepareSQ4QuantizedScorer(mode, indexName, query, queryInvNorm, scratch)
		if err != nil {
			return columnVectorGraphQuantizedScorer{}, err
		}
		return columnVectorGraphQuantizedScorer{kind: columnVectorGraphQuantizedScorerKindSQ4, sq4: scorer}, nil
	default:
		return columnVectorGraphQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is unsupported", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version)
	}
}

func (s *columnVectorGraphQuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if s == nil {
		return 0, fmt.Errorf("%w: column_graph quantized scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	switch s.kind {
	case columnVectorGraphQuantizedScorerKindScalarU8:
		return s.scalarU8.scoreOrdinal(ordinal, scratch, stats)
	case columnVectorGraphQuantizedScorerKindRabitQ1Bit:
		return s.rabitq.scoreOrdinal(ordinal, scratch, stats)
	case columnVectorGraphQuantizedScorerKindRabitQ1BitFastScan:
		return s.rabitqFastScan.scoreOrdinal(ordinal, scratch, stats)
	case columnVectorGraphQuantizedScorerKindBRQ1Bit:
		return s.brq.scoreOrdinal(ordinal, scratch, stats)
	case columnVectorGraphQuantizedScorerKindFloat16, columnVectorGraphQuantizedScorerKindBFloat16:
		return s.halfPrecision.scoreOrdinal(ordinal, scratch, stats)
	case columnVectorGraphQuantizedScorerKindFP8E4M3:
		return s.fp8E4M3.scoreOrdinal(ordinal, scratch, stats)
	case columnVectorGraphQuantizedScorerKindSQ4:
		return s.sq4.scoreOrdinal(ordinal, scratch, stats)
	default:
		return 0, fmt.Errorf("%w: column_graph quantized scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
}

func (s *columnVectorGraphQuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if s == nil {
		return dst[:0], fmt.Errorf("%w: column_graph quantized scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	switch s.kind {
	case columnVectorGraphQuantizedScorerKindScalarU8:
		return s.scalarU8.scoreOrdinals(ordinals, dst, scratch, stats)
	case columnVectorGraphQuantizedScorerKindRabitQ1Bit:
		return s.rabitq.scoreOrdinals(ordinals, dst, scratch, stats)
	case columnVectorGraphQuantizedScorerKindRabitQ1BitFastScan:
		return s.rabitqFastScan.scoreOrdinals(ordinals, dst, scratch, stats)
	case columnVectorGraphQuantizedScorerKindBRQ1Bit:
		return s.brq.scoreOrdinals(ordinals, dst, scratch, stats)
	case columnVectorGraphQuantizedScorerKindFloat16, columnVectorGraphQuantizedScorerKindBFloat16:
		return s.halfPrecision.scoreOrdinals(ordinals, dst, scratch, stats)
	case columnVectorGraphQuantizedScorerKindFP8E4M3:
		return s.fp8E4M3.scoreOrdinals(ordinals, dst, scratch, stats)
	case columnVectorGraphQuantizedScorerKindSQ4:
		return s.sq4.scoreOrdinals(ordinals, dst, scratch, stats)
	default:
		return dst[:0], fmt.Errorf("%w: column_graph quantized scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
}

type columnVectorGraphScalarU8QuantizedScorer struct {
	indexName     string
	metric        VectorMetric
	dims          int
	queryNorm     float64
	queryNormSq   float64
	invNormValues []float32
	codeRows      quantizedasset.CodeRowView
	codePayload   []byte
	codeSums      []uint32
	// centeredQuery aliases caller-owned search scratch.
	centeredQuery vectorops.ScalarU8CenteredQuery
	// alphaLookup is non-nil only for scalar_u8 per_granule_alpha scoring.
	alphaLookup *columnVectorGraphScalarU8AlphaLookup
	queryAlpha  float32
	// alphaScoreScales stores queryAlpha*granuleAlpha/(255*255), indexed by
	// alpha granule. It aliases caller-owned scratch and is valid for the
	// lifetime of the prepared search using that scratch.
	alphaScoreScales []float64
}

func quantizedMetricScoreFromCosine(metric VectorMetric, cosEst, queryNorm, queryNormSq float64, invNorm float32) (float64, bool) {
	if metric == VectorMetricCosine {
		return cosEst, true
	}
	if math.IsNaN(cosEst) || math.IsInf(cosEst, 0) || math.IsNaN(float64(invNorm)) || math.IsInf(float64(invNorm), 0) || invNorm < 0 {
		return 0, false
	}
	switch metric {
	case VectorMetricInnerProduct:
		if queryNorm == 0 || invNorm == 0 {
			return 0, true
		}
		score := queryNorm * (1.0 / float64(invNorm)) * cosEst
		if math.IsNaN(score) || math.IsInf(score, 0) {
			return 0, false
		}
		return score, true
	case VectorMetricL2:
		if invNorm == 0 {
			score := -queryNormSq
			if math.IsNaN(score) || math.IsInf(score, 0) {
				return 0, false
			}
			return score, true
		}
		vNorm := 1.0 / float64(invNorm)
		vNormSq := vNorm * vNorm
		if queryNorm == 0 {
			score := -vNormSq
			if math.IsNaN(score) || math.IsInf(score, 0) {
				return 0, false
			}
			return score, true
		}
		l2Sq := queryNormSq + vNormSq - 2.0*queryNorm*vNorm*cosEst
		if l2Sq < 0 {
			l2Sq = 0
		}
		score := -l2Sq
		if math.IsNaN(score) || math.IsInf(score, 0) {
			return 0, false
		}
		return score, true
	default:
		return 0, false
	}
}

func (r *columnVectorGraphPhysicalRowReader) quantizedInvNormValues(mode columnVectorGraphNativeSearchQueryMode, indexName string) ([]float32, error) {
	if r == nil || r.def.Metric == VectorMetricCosine {
		return nil, nil
	}
	source := r.invNormSource
	if source == nil {
		return nil, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q metric %q requires inv_norm state source", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName, r.def.Metric)
	}
	if source.closed || (source.handle != nil && source.handle.Released()) {
		return nil, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q inv_norm state source is closed", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetClosed, r.def.Name, mode.String(), indexName)
	}
	if source.rows != r.RowCount() || len(source.values) != r.RowCount() {
		return nil, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q inv_norm rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, len(source.values), r.RowCount())
	}
	return source.values, nil
}

func columnVectorGraphQuantizedZeroUnitQuery(dims int) []float32 {
	unit := make([]float32, dims)
	if dims > 0 {
		unit[0] = 1
	}
	return unit
}

func (r *columnVectorGraphPhysicalRowReader) prepareScalarU8QuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, queryInvNorm float32, scratch *columnVectorGraphNativeSearchScratch) (columnVectorGraphScalarU8QuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphScalarU8QuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	status, ok := r.quantizedAssetStatus[indexName]
	if !ok {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	if status.Err != nil {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q score-plane asset unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, status.Err)
	}
	if status.Prepared == nil {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	if !quantizedVectorIndexDefinitionValuesEqual(status.Definition, qdef) {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared definition mismatch", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName)
	}
	if qdef.Codec != QuantizedVectorCodecScalarU8 || qdef.Version != 1 {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is not scalar_u8 v1", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version)
	}
	if _, err := normalizeVectorMetric(r.def.Metric); err != nil {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q metric %q is unsupported for scalar_u8 scorer", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, r.def.Metric)
	}
	if len(query) != r.def.Dimensions {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if scratch == nil {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	var queryNorm, queryNormSq float64
	var invNormValues []float32
	if r.def.Metric != VectorMetricCosine {
		derivedInvNorm, qNorm, qNormSq, normErr := columnVectorGraphQueryNormDecomposition(r.def.Metric, query)
		if normErr != nil {
			return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, normErr)
		}
		queryInvNorm = derivedInvNorm
		queryNorm = qNorm
		queryNormSq = qNormSq
		var invErr error
		invNormValues, invErr = r.quantizedInvNormValues(mode, indexName)
		if invErr != nil {
			return columnVectorGraphScalarU8QuantizedScorer{}, invErr
		}
	}
	prepared := status.Prepared
	if prepared.Rows() != r.RowCount() {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, prepared.Rows(), r.RowCount())
	}
	codeRows, ok := prepared.CodeRowView(quantizedasset.RoleCodes)
	if !ok {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row view unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	if codeRows.Rows() != r.RowCount() {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row view rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, codeRows.Rows(), r.RowCount())
	}
	if bytesPerRow := codeRows.BytesPerRow(); bytesPerRow != r.def.Dimensions {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code bytes_per_row=%d want dimensions=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, bytesPerRow, r.def.Dimensions)
	}
	if elements := codeRows.ElementsPerRow(); elements != r.def.Dimensions {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code elements_per_row=%d want dimensions=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, elements, r.def.Dimensions)
	}
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != r.RowCount()*r.def.Dimensions {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codePayload), ok, r.RowCount()*r.def.Dimensions)
	}
	queryAlpha := float32(1)
	var alphaLookup *columnVectorGraphScalarU8AlphaLookup
	if !scalarU8CalibrationIsLegacy(qdef) {
		alphaLookup = status.ScalarU8Alpha
		if err := alphaLookup.validateForScoring(r.RowCount()); err != nil {
			return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q scalar_u8 alpha metadata unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, err)
		}
		if r.def.Metric != VectorMetricCosine && queryNorm == 0 {
			queryAlpha = 1
		} else {
			var alphaErr error
			queryAlpha, alphaErr = columnVectorGraphScalarU8QueryAlpha(qdef, query, queryInvNorm, scratch)
			if alphaErr != nil {
				return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q scalar_u8 query alpha: %v", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, alphaErr)
			}
		}
		scratch.quantizedScalarU8AlphaScales = ensureColumnVectorGraphNativeFloat64Scratch(scratch.quantizedScalarU8AlphaScales, alphaLookup.granules)
		if !prepareColumnVectorGraphScalarU8AlphaScoreScales(scratch.quantizedScalarU8AlphaScales[:alphaLookup.granules], alphaLookup, queryAlpha) {
			return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q scalar_u8 alpha score scales unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
		}
	}
	centeredScratch := resizeColumnVectorGraphNativeScalarU8CenteredScratch(scratch.quantizedQueryCentered, r.def.Dimensions)[:r.def.Dimensions]
	var halfScratch []int8
	if len(status.ScalarU8CodeSums) == r.RowCount() && vectorops.DotScalarU8CenteredIndexedPreparedByteEligible(r.def.Dimensions) {
		halfScratch = resizeColumnVectorGraphNativeInt8Scratch(scratch.quantizedQueryHalf, r.def.Dimensions)[:r.def.Dimensions]
	}
	var centeredSum int64
	if r.def.Metric != VectorMetricCosine {
		// Apply queryInvNorm before dividing by queryAlpha in float64 so small
		// non-cosine queries with large reciprocal norms and alpha < 1 never
		// overflow queryInvNorm*(1/queryAlpha) into +Inf and corrupt zero
		// coordinates into NaN (code 0 instead of neutral 128).
		invNorm64 := float64(queryInvNorm)
		invAlpha64 := 1.0
		if alphaLookup != nil {
			invAlpha64 = 1.0 / float64(queryAlpha)
		}
		for i, value := range query {
			scaled := float32((float64(value) * invNorm64) * invAlpha64)
			code := columnVectorGraphScalarU8Code(scaled)
			centered := vectorops.ScalarU8CenteredValue(code)
			centeredScratch[i] = centered
			if halfScratch != nil {
				halfScratch[i] = int8(int(code) - 128)
			}
			centeredSum += int64(centered)
		}
	} else {
		queryCodeScale := queryInvNorm
		if alphaLookup != nil {
			queryCodeScale *= 1 / queryAlpha
		}
		for i, value := range query {
			code := columnVectorGraphScalarU8Code(value * queryCodeScale)
			centered := vectorops.ScalarU8CenteredValue(code)
			centeredScratch[i] = centered
			if halfScratch != nil {
				halfScratch[i] = int8(int(code) - 128)
			}
			centeredSum += int64(centered)
		}
	}
	var centeredQuery vectorops.ScalarU8CenteredQuery
	if halfScratch != nil {
		centeredQuery, centeredScratch, ok = vectorops.PrepareScalarU8CenteredQueryFromCenteredWithHalf(centeredScratch, halfScratch, r.def.Dimensions, centeredSum)
		scratch.quantizedQueryHalf = halfScratch
	} else {
		centeredQuery, centeredScratch, ok = vectorops.PrepareScalarU8CenteredQueryFromCentered(centeredScratch, r.def.Dimensions, centeredSum)
	}
	if !ok {
		return columnVectorGraphScalarU8QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q centered scalar_u8 query unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	scratch.quantizedQueryCentered = centeredScratch
	var alphaScoreScales []float64
	if alphaLookup != nil {
		alphaScoreScales = scratch.quantizedScalarU8AlphaScales[:alphaLookup.granules]
	}
	return columnVectorGraphScalarU8QuantizedScorer{indexName: indexName, metric: r.def.Metric, dims: r.def.Dimensions, queryNorm: queryNorm, queryNormSq: queryNormSq, invNormValues: invNormValues, codeRows: codeRows, codePayload: codePayload, codeSums: status.ScalarU8CodeSums, centeredQuery: centeredQuery, alphaLookup: alphaLookup, queryAlpha: queryAlpha, alphaScoreScales: alphaScoreScales}, nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if err := s.validatePrepared(); err != nil {
		return 0, err
	}
	rows := s.codeRows.Rows()
	if ordinal < 0 || ordinal >= rows || uint64(ordinal) > uint64(^uint32(0)) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q code row ordinal=%d unavailable len=0 ok=false want %d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, s.dims)
	}
	return s.scoreRowIDPrepared(uint32(ordinal), scratch, stats)
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	if scratch == nil {
		return dst[:0], fmt.Errorf("collections: column_graph quantized scalar_u8 scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, len(ordinals))
	rowIDs := scratch.scoreTileRowIDs[:len(ordinals)]
	rows := s.codeRows.Rows()
	for i, ordinal := range ordinals {
		if ordinal < 0 || ordinal >= rows || uint64(ordinal) > uint64(^uint32(0)) {
			return dst[:0], fmt.Errorf("%w: column_graph quantized index %q code row ordinal=%d unavailable len=0 ok=false want %d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, s.dims)
		}
		rowIDs[i] = uint32(ordinal)
	}
	return s.scoreRowIDsPrepared(rowIDs, dst, scratch, stats)
}

func (s *columnVectorGraphScalarU8QuantizedScorer) validatePrepared() error {
	if s == nil || !s.codeRows.Valid() || s.dims <= 0 || len(s.codePayload) != s.codeRows.Rows()*s.dims || !s.centeredQuery.ValidForDims(s.dims) {
		return fmt.Errorf("%w: column_graph quantized scalar_u8 scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	if len(s.codeSums) != 0 && len(s.codeSums) != s.codeRows.Rows() {
		return fmt.Errorf("%w: column_graph quantized scalar_u8 scorer code sums are unavailable", ErrVectorIndexSearchUnavailable)
	}
	if s.metric != VectorMetricCosine && len(s.invNormValues) != s.codeRows.Rows() {
		return fmt.Errorf("%w: column_graph quantized scalar_u8 scorer inv_norm state is unavailable", ErrVectorIndexSearchUnavailable)
	}
	if s.alphaLookup != nil {
		if !validColumnVectorGraphScalarU8Alpha(s.queryAlpha) || !s.alphaLookup.validShapeForRows(s.codeRows.Rows()) {
			return fmt.Errorf("%w: column_graph quantized scalar_u8 alpha scorer is unavailable", ErrVectorIndexSearchUnavailable)
		}
		if len(s.alphaScoreScales) > 0 && len(s.alphaScoreScales) != s.alphaLookup.granules {
			return fmt.Errorf("%w: column_graph quantized scalar_u8 alpha scorer is unavailable", ErrVectorIndexSearchUnavailable)
		}
	}
	return nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRowIDPrevalidated(rowID uint32, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if err := s.validatePrepared(); err != nil {
		return 0, err
	}
	return s.scoreRowIDPrepared(rowID, scratch, stats)
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRowIDPrepared(rowID uint32, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	dot, err := s.scoreRawDotRowIDPrepared(rowID, scratch, stats)
	if err != nil {
		return 0, err
	}
	score, ok := s.scoreFromDotRowID(dot, rowID)
	if !ok {
		return 0, fmt.Errorf("%w: column_graph quantized index %q scalar_u8 alpha row_id=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, rowID)
	}
	return score, nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(rowIDs) {
		dst = make([]float64, len(rowIDs))
	} else {
		dst = dst[:len(rowIDs)]
	}
	if len(rowIDs) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	return s.scoreRowIDsPrepared(rowIDs, dst, scratch, stats)
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRowIDsPrepared(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	var dotScratch []int64
	if scratch != nil {
		dotScratch = scratch.scoreTileQuantizedDots
	}
	dots, err := s.scoreRawDotRowIDsPrepared(rowIDs, dotScratch, scratch, stats)
	if err != nil {
		return dst[:0], err
	}
	if s.alphaLookup == nil && s.metric == VectorMetricCosine {
		for i, dot := range dots {
			dst[i] = scalarU8QuantizedCosineScoreFromDot(dot)
		}
		return dst, nil
	}
	for i, dot := range dots {
		score, ok := s.scoreFromDotRowID(dot, rowIDs[i])
		if !ok {
			return dst[:0], fmt.Errorf("%w: column_graph quantized index %q scalar_u8 row_id=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, rowIDs[i])
		}
		dst[i] = score
	}
	return dst, nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreFromDotRowID(dot int64, rowID uint32) (float64, bool) {
	if s == nil {
		return scalarU8QuantizedCosineScoreFromDot(dot), true
	}
	var cosEst float64
	if s.alphaLookup == nil {
		cosEst = scalarU8QuantizedCosineScoreFromDot(dot)
	} else {
		var ok bool
		cosEst, ok = s.scoreAlphaFromDotRowID(dot, rowID)
		if !ok {
			return 0, false
		}
	}
	if s.metric == VectorMetricCosine {
		return cosEst, true
	}
	if int(rowID) < 0 || int(rowID) >= len(s.invNormValues) {
		return 0, false
	}
	return quantizedMetricScoreFromCosine(s.metric, cosEst, s.queryNorm, s.queryNormSq, s.invNormValues[rowID])
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreAlphaFromDotRowID(dot int64, rowID uint32) (float64, bool) {
	if s == nil || s.alphaLookup == nil {
		return 0, false
	}
	row := int(rowID)
	if len(s.alphaScoreScales) == s.alphaLookup.granules {
		if row < 0 || row >= s.alphaLookup.rows {
			return 0, false
		}
		if uniform := s.alphaLookup.uniformGranuleRows; uniform > 0 {
			granule := row / uniform
			if granule >= len(s.alphaScoreScales) {
				granule = len(s.alphaScoreScales) - 1
			}
			return float64(dot) * s.alphaScoreScales[granule], true
		}
		granule, ok := s.alphaLookup.granuleForRow(row)
		if !ok {
			return 0, false
		}
		return float64(dot) * s.alphaScoreScales[granule], true
	}
	alpha, _, ok := s.alphaLookup.AlphaForRow(row)
	if !ok {
		return 0, false
	}
	return scalarU8QuantizedCosineScoreFromDot(dot) * float64(s.queryAlpha) * float64(alpha), true
}

func prepareColumnVectorGraphScalarU8AlphaScoreScales(dst []float64, lookup *columnVectorGraphScalarU8AlphaLookup, queryAlpha float32) bool {
	if lookup == nil || len(dst) != lookup.granules || len(lookup.alphaPayload) != lookup.granules*4 || !validColumnVectorGraphScalarU8Alpha(queryAlpha) {
		return false
	}
	queryScale := float64(queryAlpha) / columnVectorGraphScalarU8CodeScale
	for granule := 0; granule < lookup.granules; granule++ {
		alpha := math.Float32frombits(binary.LittleEndian.Uint32(lookup.alphaPayload[granule*4 : granule*4+4]))
		if !validColumnVectorGraphScalarU8Alpha(alpha) {
			return false
		}
		dst[granule] = queryScale * float64(alpha)
	}
	return true
}

func columnVectorGraphScalarU8QueryAlpha(q QuantizedVectorIndexDefinition, query []float32, queryInvNorm float32, scratch *columnVectorGraphNativeSearchScratch) (float32, error) {
	if q.Codec != QuantizedVectorCodecScalarU8 || q.Version != 1 || scalarU8CalibrationIsLegacy(q) {
		return 1, nil
	}
	cfg := q.ScalarU8Calibration
	if cfg == nil || cfg.Mode != ScalarU8CalibrationModePerGranuleAlpha {
		return 0, fmt.Errorf("mode %q is not per_granule_alpha", scalarU8CalibrationMode(q))
	}
	if len(query) == 0 || queryInvNorm <= 0 || math.IsNaN(float64(queryInvNorm)) || math.IsInf(float64(queryInvNorm), 0) {
		return 0, errors.New("query norm is invalid")
	}
	policy := cfg.AlphaPolicy
	switch policy.Name {
	case "", ScalarU8AlphaPolicyMaxAbs:
		alpha := columnVectorGraphScalarU8MaxAbsQueryAlpha(query, queryInvNorm)
		if !validColumnVectorGraphScalarU8Alpha(alpha) {
			return 0, fmt.Errorf("computed query alpha=%v is not positive finite", alpha)
		}
		return alpha, nil
	case ScalarU8AlphaPolicyAbsQuantile:
		if policy.QuantilePPM != ScalarU8AlphaPolicyAbsQuantilePPM999 {
			return 0, fmt.Errorf("abs_quantile quantile_ppm=%d is unsupported", policy.QuantilePPM)
		}
		if scratch == nil {
			return 0, errColumnVectorGraphNativeSearchScratchRequired
		}
		alpha := columnVectorGraphScalarU8AbsQuantileQueryAlpha(query, queryInvNorm, policy.QuantilePPM, scratch)
		if !validColumnVectorGraphScalarU8Alpha(alpha) {
			return 0, fmt.Errorf("computed query alpha=%v is not positive finite", alpha)
		}
		return alpha, nil
	default:
		return 0, fmt.Errorf("alpha_policy name %q is unsupported", policy.Name)
	}
}

func columnVectorGraphScalarU8MaxAbsQueryAlpha(query []float32, queryInvNorm float32) float32 {
	maxAbs := float32(0)
	for _, value := range query {
		normalized := value * queryInvNorm
		if normalized < 0 {
			normalized = -normalized
		}
		if normalized > maxAbs {
			maxAbs = normalized
		}
	}
	return maxAbs
}

func columnVectorGraphScalarU8AbsQuantileQueryAlpha(query []float32, queryInvNorm float32, quantilePPM uint32, scratch *columnVectorGraphNativeSearchScratch) float32 {
	if len(query) == 0 || scratch == nil {
		return 0
	}
	values := scratch.scoreScratch.Float32Values
	if cap(values) < len(query) {
		values = ensureColumnVectorGraphNativeFloat32Scratch(values, len(query))
	}
	values = values[:len(query)]
	maxAbs := float32(0)
	for i, value := range query {
		normalized := value * queryInvNorm
		if normalized < 0 {
			normalized = -normalized
		}
		if normalized > maxAbs {
			maxAbs = normalized
		}
		values[i] = normalized
	}
	scratch.scoreScratch.Float32Values = values
	idx := int((uint64(len(values))*uint64(quantilePPM) + 999999) / 1000000)
	if idx <= 0 {
		idx = 1
	}
	if idx > len(values) {
		idx = len(values)
	}
	alpha := columnVectorGraphSelectKthFloat32(values, idx-1)
	if validColumnVectorGraphScalarU8Alpha(alpha) {
		return alpha
	}
	// Match build-time abs_quantile's sparse-granule positive fallback: if
	// the requested quantile lands on zero but the query has a positive finite
	// coordinate, use the smallest positive finite alpha instead of failing the
	// otherwise valid query as unavailable.
	if maxAbs > 0 {
		fallback := float32(0)
		for _, candidate := range values {
			if validColumnVectorGraphScalarU8Alpha(candidate) && (fallback == 0 || candidate < fallback) {
				fallback = candidate
			}
		}
		if validColumnVectorGraphScalarU8Alpha(fallback) {
			return fallback
		}
		if validColumnVectorGraphScalarU8Alpha(maxAbs) {
			return maxAbs
		}
	}
	return alpha
}

func columnVectorGraphSelectKthFloat32(values []float32, k int) float32 {
	if len(values) == 0 || k < 0 || k >= len(values) {
		return 0
	}
	left, right := 0, len(values)-1
	for left < right {
		pivot := values[(left+right)>>1]
		i, j := left, right
		for i <= j {
			for values[i] < pivot {
				i++
			}
			for values[j] > pivot {
				j--
			}
			if i <= j {
				values[i], values[j] = values[j], values[i]
				i++
				j--
			}
		}
		if k <= j {
			right = j
		} else if k >= i {
			left = i
		} else {
			return values[k]
		}
	}
	return values[left]
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRawDotOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int64, error) {
	if err := s.validatePrepared(); err != nil {
		return 0, err
	}
	rows := s.codeRows.Rows()
	if ordinal < 0 || ordinal >= rows || uint64(ordinal) > uint64(^uint32(0)) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q code row ordinal=%d unavailable len=0 ok=false want %d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, s.dims)
	}
	return s.scoreRawDotRowIDPrepared(uint32(ordinal), scratch, stats)
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRawDotRowIDPrepared(rowID uint32, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int64, error) {
	if scratch == nil {
		return 0, fmt.Errorf("collections: column_graph quantized scalar_u8 scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, 1)
	rowIDs := scratch.scoreTileRowIDs[:1]
	rowIDs[0] = rowID
	scratch.scoreTileQuantizedDots = ensureColumnVectorGraphNativeInt64Scratch(scratch.scoreTileQuantizedDots, 1)
	dots, err := s.scoreRawDotRowIDsPrepared(rowIDs, scratch.scoreTileQuantizedDots, scratch, stats)
	if err != nil {
		return 0, err
	}
	return dots[0], nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRawDotRowIDsPrevalidated(rowIDs []uint32, dst []int64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]int64, error) {
	if cap(dst) < len(rowIDs) {
		if scratch != nil {
			scratch.scoreTileQuantizedDots = ensureColumnVectorGraphNativeInt64Scratch(scratch.scoreTileQuantizedDots, len(rowIDs))
			dst = scratch.scoreTileQuantizedDots[:len(rowIDs)]
		} else {
			dst = make([]int64, len(rowIDs))
		}
	} else {
		dst = dst[:len(rowIDs)]
	}
	if len(rowIDs) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	return s.scoreRawDotRowIDsPrepared(rowIDs, dst, scratch, stats)
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreRawDotRowIDsPrepared(rowIDs []uint32, dst []int64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]int64, error) {
	if scratch == nil {
		return dst[:0], fmt.Errorf("collections: column_graph quantized scalar_u8 scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	if cap(dst) < len(rowIDs) {
		scratch.scoreTileQuantizedDots = ensureColumnVectorGraphNativeInt64Scratch(scratch.scoreTileQuantizedDots, len(rowIDs))
		dst = scratch.scoreTileQuantizedDots[:len(rowIDs)]
	} else {
		dst = dst[:len(rowIDs)]
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	var status vectorops.ScalarU8DotBatchStatus
	if len(s.codeSums) == s.codeRows.Rows() {
		status = vectorops.DotScalarU8CenteredIndexedPrevalidatedWithByteSums(dst, s.codePayload, s.codeSums, s.centeredQuery, rowIDs, s.dims)
	} else {
		status = vectorops.DotScalarU8CenteredIndexedPrevalidated(dst, s.codePayload, s.centeredQuery, rowIDs, s.dims)
	}
	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	if status.Invalid || status.Rows != len(rowIDs) {
		return dst[:0], fmt.Errorf("%w: column_graph quantized index %q scalar_u8 batch score invalid status=%+v rows=%d want %d", ErrVectorIndexSearchUnavailable, s.indexName, status, status.Rows, len(rowIDs))
	}
	if stats != nil {
		recordColumnVectorGraphScoreBatchStats(stats, status.Rows, status.Optimized, status.Fallback)
	}
	s.recordScoreStats(stats, status.Rows)
	return dst, nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if len(rowIDs) == 0 {
		return best, bestScore, false, nil
	}
	var dotScratch []int64
	if scratch != nil {
		dotScratch = scratch.scoreTileQuantizedDots
	}
	dots, err := s.scoreRawDotRowIDsPrevalidated(rowIDs, dotScratch, scratch, stats)
	if err != nil {
		return best, bestScore, false, err
	}
	changed := false
	if s.alphaLookup == nil && s.metric == VectorMetricCosine {
		for i, rowID := range rowIDs {
			neighborOrdinal := int(rowID)
			score := scalarU8QuantizedCosineScoreFromDot(dots[i])
			// Preserve the prepared traversal's public float64 score formula and
			// exact lower-ordinal tie behavior while avoiding the intermediate
			// float64 score tile used by the generic row-ID score seam.
			if score > bestScore || (score == bestScore && neighborOrdinal < best) {
				best = neighborOrdinal
				bestScore = score
				changed = true
			}
		}
		return best, bestScore, changed, nil
	}
	for i, rowID := range rowIDs {
		neighborOrdinal := int(rowID)
		score, ok := s.scoreFromDotRowID(dots[i], rowID)
		if !ok {
			return best, bestScore, false, fmt.Errorf("%w: column_graph quantized index %q scalar_u8 row_id=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, rowID)
		}
		if score > bestScore || (score == bestScore && neighborOrdinal < best) {
			best = neighborOrdinal
			bestScore = score
			changed = true
		}
	}
	return best, bestScore, changed, nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if len(rowIDs) == 0 {
		return 0, nil
	}
	var dotScratch []int64
	if scratch != nil {
		dotScratch = scratch.scoreTileQuantizedDots
	}
	dots, err := s.scoreRawDotRowIDsPrevalidated(rowIDs, dotScratch, scratch, stats)
	if err != nil {
		return 0, err
	}
	if s.alphaLookup == nil && s.metric == VectorMetricCosine {
		for i, rowID := range rowIDs {
			candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scalarU8QuantizedCosineScoreFromDot(dots[i])}
			if scratch.insertTop(topK, candidate) {
				scratch.pushFrontierAccounting(candidate, stats)
			}
		}
		return len(rowIDs), nil
	}
	for i, rowID := range rowIDs {
		score, ok := s.scoreFromDotRowID(dots[i], rowID)
		if !ok {
			return 0, fmt.Errorf("%w: column_graph quantized index %q scalar_u8 row_id=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, rowID)
		}
		candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: score}
		if scratch.insertTop(topK, candidate) {
			scratch.pushFrontierAccounting(candidate, stats)
		}
	}
	return len(rowIDs), nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) scoreAndPushRawDotFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if len(rowIDs) == 0 {
		return 0, nil
	}
	var dotScratch []int64
	if scratch != nil {
		dotScratch = scratch.scoreTileQuantizedDots
	}
	dots, err := s.scoreRawDotRowIDsPrevalidated(rowIDs, dotScratch, scratch, stats)
	if err != nil {
		return 0, err
	}
	for i, rowID := range rowIDs {
		candidate := columnVectorGraphRawDotSearchCandidate{ordinal: int(rowID), dot: dots[i]}
		if scratch.insertRawDotTop(topK, candidate) {
			scratch.pushRawDotFrontierAccounting(candidate, stats)
		}
	}
	return len(rowIDs), nil
}

func (s *columnVectorGraphScalarU8QuantizedScorer) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.QuantizedScoreCalls += count64
	stats.QuantizedCodeBytesRead += count64 * uint64(s.dims)
	if s.alphaLookup != nil {
		stats.QuantizedScoreCodecScalarU8Alpha = 1
	}
}

type columnVectorGraphRabitQQuantizedScorer struct {
	indexName                     string
	metric                        VectorMetric
	queryNorm                     float64
	queryNormSq                   float64
	invNormValues                 []float32
	plan                          *rabitq.Plan
	query                         rabitq.Query
	queryWeightSum                float64
	queryByteMismatchWeights      []float64
	codeRows                      quantizedasset.CodeRowView
	codePayload                   []byte
	codeCountPayload              []byte
	quantizedDotProductInvPayload []byte
	bytesPerCode                  int
	codeDimensions                int
}

func (r *columnVectorGraphPhysicalRowReader) prepareRabitQQuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, scratch *columnVectorGraphNativeSearchScratch) (columnVectorGraphRabitQQuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphRabitQQuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	status, ok := r.quantizedAssetStatus[indexName]
	if !ok {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	if status.Err != nil {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q score-plane asset unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, status.Err)
	}
	if status.Prepared == nil {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	if !quantizedVectorIndexDefinitionValuesEqual(status.Definition, qdef) {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared definition mismatch", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName)
	}
	if qdef.Codec != rabitq.CodecName || qdef.Version != rabitq.CodecVersion {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is not rabitq_1bit v%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version, rabitq.CodecVersion)
	}
	if _, err := normalizeVectorMetric(r.def.Metric); err != nil {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q metric %q is unsupported for rabitq_1bit scorer", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, r.def.Metric)
	}
	if len(query) != r.def.Dimensions {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if scratch == nil {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	var queryNorm, queryNormSq float64
	var invNormValues []float32
	encodeQuery := query
	if r.def.Metric != VectorMetricCosine {
		_, qNorm, qNormSq, normErr := columnVectorGraphQueryNormDecomposition(r.def.Metric, query)
		if normErr != nil {
			return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, normErr)
		}
		queryNorm = qNorm
		queryNormSq = qNormSq
		var invErr error
		invNormValues, invErr = r.quantizedInvNormValues(mode, indexName)
		if invErr != nil {
			return columnVectorGraphRabitQQuantizedScorer{}, invErr
		}
		if queryNorm == 0 {
			encodeQuery = columnVectorGraphQuantizedZeroUnitQuery(r.def.Dimensions)
		}
	}
	prepared := status.Prepared
	if prepared.Rows() != r.RowCount() {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, prepared.Rows(), r.RowCount())
	}
	plan := status.RabitQPlan
	if plan == nil || plan.VectorDimensions() != r.def.Dimensions {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q rabitq_1bit plan unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	codeRows, ok := prepared.CodeRowView(quantizedasset.RolePackedCodes)
	if !ok {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	if codeRows.Rows() != r.RowCount() {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, codeRows.Rows(), r.RowCount())
	}
	if bytesPerRow := codeRows.BytesPerRow(); bytesPerRow != plan.BytesPerCode() {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code bytes_per_row=%d want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, bytesPerRow, plan.BytesPerCode())
	}
	if elements := codeRows.ElementsPerRow(); elements != plan.CodeDimensions() {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code elements_per_row=%d want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, elements, plan.CodeDimensions())
	}
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != r.RowCount()*plan.BytesPerCode() {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codePayload), ok, r.RowCount()*plan.BytesPerCode())
	}
	codeCountPayload, ok := prepared.Uint32Payload(quantizedasset.RoleCodeCount)
	if !ok || len(codeCountPayload) != r.RowCount()*4 {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code_count payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codeCountPayload), ok, r.RowCount()*4)
	}
	qdpInvPayload, ok := prepared.Float32Payload(quantizedasset.RoleQuantizedDotProductInv)
	if !ok || len(qdpInvPayload) != r.RowCount()*4 {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q quantized_dot_product_inv payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(qdpInvPayload), ok, r.RowCount()*4)
	}
	encodedQuery, err := plan.EncodeQuery(encodeQuery, &scratch.quantizedRabitQWorkspace)
	if err != nil {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q rabitq_1bit query encode: %v", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, err)
	}
	queryByteMismatchWeights, queryWeightSum, ok := rabitq.PrepareQueryByteMismatchWeights(encodedQuery, &scratch.quantizedRabitQWorkspace)
	if !ok {
		return columnVectorGraphRabitQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q rabitq_1bit query byte tables unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	return columnVectorGraphRabitQQuantizedScorer{indexName: indexName, metric: r.def.Metric, queryNorm: queryNorm, queryNormSq: queryNormSq, invNormValues: invNormValues, plan: plan, query: encodedQuery, queryWeightSum: queryWeightSum, queryByteMismatchWeights: queryByteMismatchWeights, codeRows: codeRows, codePayload: codePayload, codeCountPayload: codeCountPayload, quantizedDotProductInvPayload: qdpInvPayload, bytesPerCode: plan.BytesPerCode(), codeDimensions: plan.CodeDimensions()}, nil
}

func (s *columnVectorGraphRabitQQuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if err := s.validate(); err != nil {
		return 0, err
	}
	if scratch == nil {
		return 0, fmt.Errorf("collections: column_graph quantized rabitq_1bit scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	score, err := s.scoreOrdinalUnchecked(ordinal)
	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	if err != nil {
		return 0, err
	}
	if stats != nil {
		recordColumnVectorGraphScoreBatchStats(stats, 1, false, true)
		s.recordScoreStats(stats, 1)
	}
	return score, nil
}

func (s *columnVectorGraphRabitQQuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	if err := s.validate(); err != nil {
		return dst[:0], err
	}
	if scratch == nil {
		return dst[:0], fmt.Errorf("collections: column_graph quantized rabitq_1bit scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	rows := s.codeRows.Rows()
	bytesPerCode := s.bytesPerCode
	codeDims := float64(s.query.CodeDimensions)
	maxCodeCount := uint32(s.codeDimensions)
	i := 0
	for ; i+4 <= len(ordinals); i += 4 {
		o0, o1, o2, o3 := ordinals[i], ordinals[i+1], ordinals[i+2], ordinals[i+3]
		if o0 < 0 || o0 >= rows || o1 < 0 || o1 >= rows || o2 < 0 || o2 >= rows || o3 < 0 || o3 >= rows {
			break
		}
		side0, side1, side2, side3 := o0*4, o1*4, o2*4, o3*4
		if binary.LittleEndian.Uint32(s.codeCountPayload[side0:side0+4]) > maxCodeCount ||
			binary.LittleEndian.Uint32(s.codeCountPayload[side1:side1+4]) > maxCodeCount ||
			binary.LittleEndian.Uint32(s.codeCountPayload[side2:side2+4]) > maxCodeCount ||
			binary.LittleEndian.Uint32(s.codeCountPayload[side3:side3+4]) > maxCodeCount {
			break
		}
		qdp0 := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[side0 : side0+4]))
		qdp1 := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[side1 : side1+4]))
		qdp2 := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[side2 : side2+4]))
		qdp3 := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[side3 : side3+4]))
		if !(qdp0 > 0 && qdp1 > 0 && qdp2 > 0 && qdp3 > 0) ||
			math.IsInf(float64(qdp0), 0) || math.IsInf(float64(qdp1), 0) || math.IsInf(float64(qdp2), 0) || math.IsInf(float64(qdp3), 0) {
			break
		}
		start0 := o0 * bytesPerCode
		start1 := o1 * bytesPerCode
		start2 := o2 * bytesPerCode
		start3 := o3 * bytesPerCode
		weights := rabitqByteTableMismatchWeightBatch4(
			s.query.SignBits,
			s.codePayload[start0:start0+bytesPerCode],
			s.codePayload[start1:start1+bytesPerCode],
			s.codePayload[start2:start2+bytesPerCode],
			s.codePayload[start3:start3+bytesPerCode],
			s.queryByteMismatchWeights,
		)
		s0 := (s.queryWeightSum - 2*weights[0]) / (float64(qdp0) * codeDims)
		s1 := (s.queryWeightSum - 2*weights[1]) / (float64(qdp1) * codeDims)
		s2 := (s.queryWeightSum - 2*weights[2]) / (float64(qdp2) * codeDims)
		s3 := (s.queryWeightSum - 2*weights[3]) / (float64(qdp3) * codeDims)
		if s.metric != VectorMetricCosine {
			var ok0, ok1, ok2, ok3 bool
			s0, ok0 = quantizedMetricScoreFromCosine(s.metric, s0, s.queryNorm, s.queryNormSq, s.invNormValues[o0])
			s1, ok1 = quantizedMetricScoreFromCosine(s.metric, s1, s.queryNorm, s.queryNormSq, s.invNormValues[o1])
			s2, ok2 = quantizedMetricScoreFromCosine(s.metric, s2, s.queryNorm, s.queryNormSq, s.invNormValues[o2])
			s3, ok3 = quantizedMetricScoreFromCosine(s.metric, s3, s.queryNorm, s.queryNormSq, s.invNormValues[o3])
			if !ok0 || !ok1 || !ok2 || !ok3 {
				break
			}
		} else if math.IsNaN(s0) || math.IsInf(s0, 0) ||
			math.IsNaN(s1) || math.IsInf(s1, 0) ||
			math.IsNaN(s2) || math.IsInf(s2, 0) ||
			math.IsNaN(s3) || math.IsInf(s3, 0) {
			break
		}
		dst[i] = s0
		dst[i+1] = s1
		dst[i+2] = s2
		dst[i+3] = s3
	}
	for ; i < len(ordinals); i++ {
		score, err := s.scoreOrdinalUnchecked(ordinals[i])
		if err != nil {
			columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
			return dst[:i], err
		}
		dst[i] = score
	}
	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	if stats != nil {
		recordColumnVectorGraphScoreBatchStats(stats, len(ordinals), false, true)
		s.recordScoreStats(stats, len(ordinals))
	}
	return dst, nil
}

func (s *columnVectorGraphRabitQQuantizedScorer) validate() error {
	if s == nil || s.plan == nil || !s.codeRows.Valid() || s.bytesPerCode <= 0 || s.codeDimensions <= 0 || len(s.codePayload) != s.codeRows.Rows()*s.bytesPerCode || len(s.codeCountPayload) != s.codeRows.Rows()*4 || len(s.quantizedDotProductInvPayload) != s.codeRows.Rows()*4 || !rabitqQueryShapeValidForPlan(s.query, s.plan) || !rabitq.QueryByteMismatchWeightsValid(s.query, s.queryByteMismatchWeights, s.queryWeightSum) {
		return fmt.Errorf("%w: column_graph quantized rabitq_1bit scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	if s.metric != VectorMetricCosine && len(s.invNormValues) != s.codeRows.Rows() {
		return fmt.Errorf("%w: column_graph quantized rabitq_1bit scorer inv_norm state is unavailable", ErrVectorIndexSearchUnavailable)
	}
	return nil
}

func (s *columnVectorGraphRabitQQuantizedScorer) scoreOrdinalUnchecked(ordinal int) (float64, error) {
	rows := s.codeRows.Rows()
	if ordinal < 0 || ordinal >= rows {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit code row ordinal=%d unavailable want rows=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, rows)
	}
	start := ordinal * s.bytesPerCode
	end := start + s.bytesPerCode
	if start < 0 || end < start || end > len(s.codePayload) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit code row ordinal=%d range [%d,%d) outside payload=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, start, end, len(s.codePayload))
	}
	sideStart := ordinal * 4
	if sideStart < 0 || sideStart > len(s.codeCountPayload)-4 || sideStart > len(s.quantizedDotProductInvPayload)-4 {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit side row ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	code := s.codePayload[start:end]
	codeCount := binary.LittleEndian.Uint32(s.codeCountPayload[sideStart : sideStart+4])
	if codeCount > uint32(s.codeDimensions) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit code_count ordinal=%d value=%d exceeds code_dimensions=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, codeCount, s.codeDimensions)
	}
	qdpInv := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[sideStart : sideStart+4]))
	score, ok := rabitqQuantizedCosineScoreWithByteTablesPrevalidated(s.query, code, qdpInv, s.queryByteMismatchWeights, s.queryWeightSum)
	if !ok {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit score ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	if s.metric != VectorMetricCosine {
		score, ok = quantizedMetricScoreFromCosine(s.metric, score, s.queryNorm, s.queryNormSq, s.invNormValues[ordinal])
		if !ok {
			return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit metric score ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
		}
	}
	return score, nil
}

func (s *columnVectorGraphRabitQQuantizedScorer) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.QuantizedScoreCalls += count64
	stats.QuantizedCodeBytesRead += count64 * uint64(s.bytesPerCode)
}

type columnVectorGraphRabitQFastScanQuantizedScorer struct {
	indexName                     string
	metric                        VectorMetric
	queryNorm                     float64
	queryNormSq                   float64
	invNormValues                 []float32
	plan                          *rabitq.Plan
	codeRows                      quantizedasset.CodeRowView
	codePayload                   []byte
	codeCountPayload              []byte
	quantizedDotProductInvPayload []byte
	queryLUT                      []uint8
	lutScale                      float64
	lutOffset                     float64
	scaledLutScale                float64
	scaledLutOffset               float64
	bytesPerCode                  int
	codeDimensions                int
	numNibbles                    int
}

func (r *columnVectorGraphPhysicalRowReader) prepareRabitQFastScanQuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, scratch *columnVectorGraphNativeSearchScratch) (columnVectorGraphRabitQFastScanQuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	status, ok := r.quantizedAssetStatus[indexName]
	if !ok {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	if status.Err != nil {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q score-plane asset unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, status.Err)
	}
	if status.Prepared == nil {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	if !quantizedVectorIndexDefinitionValuesEqual(status.Definition, qdef) {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared definition mismatch", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName)
	}
	if qdef.Codec != QuantizedVectorCodecRaBitQ1BitFastScan || qdef.Version != rabitq.CodecVersion {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is not rabitq_1bit_fastscan v%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version, rabitq.CodecVersion)
	}
	if _, err := normalizeVectorMetric(r.def.Metric); err != nil {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q metric %q is unsupported for rabitq_1bit_fastscan scorer", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, r.def.Metric)
	}
	if len(query) != r.def.Dimensions {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if scratch == nil {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	var queryNorm, queryNormSq float64
	var invNormValues []float32
	encodeQuery := query
	if r.def.Metric != VectorMetricCosine {
		_, qNorm, qNormSq, normErr := columnVectorGraphQueryNormDecomposition(r.def.Metric, query)
		if normErr != nil {
			return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, normErr)
		}
		queryNorm = qNorm
		queryNormSq = qNormSq
		var invErr error
		invNormValues, invErr = r.quantizedInvNormValues(mode, indexName)
		if invErr != nil {
			return columnVectorGraphRabitQFastScanQuantizedScorer{}, invErr
		}
		if queryNorm == 0 {
			encodeQuery = columnVectorGraphQuantizedZeroUnitQuery(r.def.Dimensions)
		}
	}
	prepared := status.Prepared
	if prepared.Rows() != r.RowCount() {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, prepared.Rows(), r.RowCount())
	}
	plan := status.RabitQPlan
	if plan == nil || plan.VectorDimensions() != r.def.Dimensions {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q rabitq_1bit_fastscan plan unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	codeRows, ok := prepared.CodeRowView(quantizedasset.RolePackedCodes)
	if !ok {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	if codeRows.Rows() != r.RowCount() {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, codeRows.Rows(), r.RowCount())
	}
	if bytesPerRow := codeRows.BytesPerRow(); bytesPerRow != plan.BytesPerCode() {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code bytes_per_row=%d want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, bytesPerRow, plan.BytesPerCode())
	}
	if elements := codeRows.ElementsPerRow(); elements != plan.CodeDimensions() {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code elements_per_row=%d want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, elements, plan.CodeDimensions())
	}
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != r.RowCount()*plan.BytesPerCode() {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codePayload), ok, r.RowCount()*plan.BytesPerCode())
	}
	codeCountPayload, ok := prepared.Uint32Payload(quantizedasset.RoleCodeCount)
	if !ok || len(codeCountPayload) != r.RowCount()*4 {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code_count payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codeCountPayload), ok, r.RowCount()*4)
	}
	qdpInvPayload, ok := prepared.Float32Payload(quantizedasset.RoleQuantizedDotProductInv)
	if !ok || len(qdpInvPayload) != r.RowCount()*4 {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q quantized_dot_product_inv payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(qdpInvPayload), ok, r.RowCount()*4)
	}
	encodedQuery, err := plan.EncodeQuery(encodeQuery, &scratch.quantizedRabitQWorkspace)
	if err != nil {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q rabitq_1bit_fastscan query encode: %v", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, err)
	}
	codeDims := plan.CodeDimensions()
	if cap(scratch.quantizedQueryFloat32) < codeDims {
		scratch.quantizedQueryFloat32 = make([]float32, codeDims)
	} else {
		scratch.quantizedQueryFloat32 = scratch.quantizedQueryFloat32[:codeDims]
	}
	rotated := scratch.quantizedQueryFloat32
	for i := 0; i < codeDims; i++ {
		w := encodedQuery.AbsWeights[i]
		if encodedQuery.SignBits[i>>3]&(1<<uint(i&7)) != 0 {
			rotated[i] = w
		} else {
			rotated[i] = -w
		}
	}
	numNibbles := vectorops.RaBitQFastScanNumNibbles(codeDims)
	lutBytes := numNibbles * vectorops.RaBitQFastScanLUTEntryBytes
	if cap(scratch.quantizedRabitQFastScanLUT) < lutBytes {
		scratch.quantizedRabitQFastScanLUT = make([]uint8, lutBytes)
	} else {
		scratch.quantizedRabitQFastScanLUT = scratch.quantizedRabitQFastScanLUT[:lutBytes]
	}
	lutScale, lutOffset := vectorops.BuildRaBitQFastScanQueryLUT(scratch.quantizedRabitQFastScanLUT, rotated)
	if lutScale <= 0 || math.IsNaN(lutScale) || math.IsInf(lutScale, 0) || math.IsNaN(lutOffset) || math.IsInf(lutOffset, 0) {
		return columnVectorGraphRabitQFastScanQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q rabitq_1bit_fastscan query LUT unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	return columnVectorGraphRabitQFastScanQuantizedScorer{
		indexName:                     indexName,
		metric:                        r.def.Metric,
		queryNorm:                     queryNorm,
		queryNormSq:                   queryNormSq,
		invNormValues:                 invNormValues,
		plan:                          plan,
		codeRows:                      codeRows,
		codePayload:                   codePayload,
		codeCountPayload:              codeCountPayload,
		quantizedDotProductInvPayload: qdpInvPayload,
		queryLUT:                      scratch.quantizedRabitQFastScanLUT,
		lutScale:                      lutScale,
		lutOffset:                     lutOffset,
		scaledLutScale:                lutScale / float64(codeDims),
		scaledLutOffset:               lutOffset / float64(codeDims),
		bytesPerCode:                  plan.BytesPerCode(),
		codeDimensions:                codeDims,
		numNibbles:                    numNibbles,
	}, nil
}

func (s *columnVectorGraphRabitQFastScanQuantizedScorer) validate() error {
	if s == nil || s.plan == nil || !s.codeRows.Valid() || s.bytesPerCode <= 0 || s.codeDimensions <= 0 || s.numNibbles <= 0 || len(s.codePayload) != s.codeRows.Rows()*s.bytesPerCode || len(s.codeCountPayload) != s.codeRows.Rows()*4 || len(s.quantizedDotProductInvPayload) != s.codeRows.Rows()*4 || len(s.queryLUT) != s.numNibbles*vectorops.RaBitQFastScanLUTEntryBytes || s.lutScale <= 0 || math.IsNaN(s.lutScale) || math.IsInf(s.lutScale, 0) || math.IsNaN(s.lutOffset) || math.IsInf(s.lutOffset, 0) {
		return fmt.Errorf("%w: column_graph quantized rabitq_1bit_fastscan scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	if s.metric != VectorMetricCosine && len(s.invNormValues) != s.codeRows.Rows() {
		return fmt.Errorf("%w: column_graph quantized rabitq_1bit_fastscan scorer inv_norm state is unavailable", ErrVectorIndexSearchUnavailable)
	}
	return nil
}

func (s *columnVectorGraphRabitQFastScanQuantizedScorer) scoreFromAcc(ordinal int, acc uint16) (float64, error) {
	sideStart := ordinal * 4
	codeCount := binary.LittleEndian.Uint32(s.codeCountPayload[sideStart : sideStart+4])
	if codeCount > uint32(s.codeDimensions) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit_fastscan code_count=%d exceeds code_dimensions=%d", ErrVectorIndexSearchUnavailable, s.indexName, codeCount, s.codeDimensions)
	}
	qdpInv := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[sideStart : sideStart+4]))
	if !(qdpInv > 0) || math.IsInf(float64(qdpInv), 0) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit_fastscan quantized_dot_product_inv=%v invalid", ErrVectorIndexSearchUnavailable, s.indexName, qdpInv)
	}
	cosEst := (float64(acc)*s.scaledLutScale + s.scaledLutOffset) / float64(qdpInv)
	if math.IsNaN(cosEst) || math.IsInf(cosEst, 0) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit_fastscan cosine score ordinal=%d invalid", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	if s.metric != VectorMetricCosine {
		score, ok := quantizedMetricScoreFromCosine(s.metric, cosEst, s.queryNorm, s.queryNormSq, s.invNormValues[ordinal])
		if !ok {
			return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit_fastscan metric score ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
		}
		return score, nil
	}
	return cosEst, nil
}

func (s *columnVectorGraphRabitQFastScanQuantizedScorer) scoreOrdinalUnchecked(ordinal int) (float64, error) {
	rows := s.codeRows.Rows()
	if ordinal < 0 || ordinal >= rows {
		return 0, fmt.Errorf("%w: column_graph quantized index %q rabitq_1bit_fastscan code row ordinal=%d unavailable want rows=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, rows)
	}
	code := s.codePayload[ordinal*s.bytesPerCode : (ordinal+1)*s.bytesPerCode]
	lut := s.queryLUT
	fullBytes := s.numNibbles / 2
	var acc uint16
	for b := 0; b < fullBytes; b++ {
		c := code[b]
		acc += uint16(lut[(2*b)*16+int(c&0x0f)]) + uint16(lut[(2*b+1)*16+int(c>>4)])
	}
	if s.numNibbles&1 != 0 {
		acc += uint16(lut[(s.numNibbles-1)*16+int(code[fullBytes]&0x0f)])
	}
	return s.scoreFromAcc(ordinal, acc)
}

func (s *columnVectorGraphRabitQFastScanQuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if err := s.validate(); err != nil {
		return 0, err
	}
	if scratch == nil {
		return 0, fmt.Errorf("collections: column_graph quantized rabitq_1bit_fastscan scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	score, err := s.scoreOrdinalUnchecked(ordinal)
	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	if err != nil {
		return 0, err
	}
	if stats != nil {
		recordColumnVectorGraphScoreBatchStats(stats, 1, false, true)
		s.recordScoreStats(stats, 1)
	}
	return score, nil
}

func (s *columnVectorGraphRabitQFastScanQuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	if err := s.validate(); err != nil {
		return dst[:0], err
	}
	if scratch == nil {
		return dst[:0], fmt.Errorf("collections: column_graph quantized rabitq_1bit_fastscan scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	rows := s.codeRows.Rows()
	bytesPerCode := s.bytesPerCode
	blockBytes := vectorops.RaBitQFastScanBlockBytes(bytesPerCode)
	scaledLutScale := s.scaledLutScale
	scaledLutOffset := s.scaledLutOffset
	maxCodeCount := uint32(s.codeDimensions)
	isCosine := s.metric == VectorMetricCosine
	codeCountPayload := s.codeCountPayload
	qdpInvPayload := s.quantizedDotProductInvPayload
	var blockOut [vectorops.RaBitQFastScanBlockWidth]uint16
	var byteOffsets [vectorops.RaBitQFastScanBlockWidth]int

	i := 0
	for i < len(ordinals) {
		o0 := ordinals[i]
		if o0 < 0 || o0 >= rows {
			score, err := s.scoreOrdinalUnchecked(o0)
			if err != nil {
				columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
				return dst[:i], err
			}
			dst[i] = score
			i++
			continue
		}

		// SIMD gather + transpose up to 32 valid ordinals into the bounded per-query
		// scratch buffer and score via RaBitQFastScanBlock32 (zero heap sidecar).
		rem := len(ordinals) - i
		if rem >= 4 {
			cnt := rem
			if cnt > vectorops.RaBitQFastScanBlockWidth {
				cnt = vectorops.RaBitQFastScanBlockWidth
			}
			validCnt := 0
			for validCnt < cnt {
				ord := ordinals[i+validCnt]
				if ord < 0 || ord >= rows {
					break
				}
				byteOffsets[validCnt] = ord * bytesPerCode
				validCnt++
			}
			if validCnt >= 4 {
				if cap(scratch.quantizedRabitQFastScanBlock) < blockBytes {
					scratch.quantizedRabitQFastScanBlock = make([]byte, blockBytes)
				} else {
					scratch.quantizedRabitQFastScanBlock = scratch.quantizedRabitQFastScanBlock[:blockBytes]
				}
				block := scratch.quantizedRabitQFastScanBlock
				if !vectorops.PackRaBitQFastScanBlock32Indexed(block, s.codePayload, byteOffsets[:validCnt], bytesPerCode) {
					score, err := s.scoreOrdinalUnchecked(o0)
					if err != nil {
						columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
						return dst[:i], err
					}
					dst[i] = score
					i++
					continue
				}
				vectorops.RaBitQFastScanBlock32(block, s.queryLUT, s.numNibbles, &blockOut)
				if isCosine {
					ordSlice := ordinals[i : i+validCnt]
					out := dst[i : i+validCnt]
					for v := 0; v < validCnt; v++ {
						ord := ordSlice[v]
						side := ord * 4
						if binary.LittleEndian.Uint32(codeCountPayload[side:side+4]) <= maxCodeCount {
							qdpInv := math.Float32frombits(binary.LittleEndian.Uint32(qdpInvPayload[side : side+4]))
							if qdpInv > 0 && !math.IsInf(float64(qdpInv), 0) {
								cosEst := (float64(blockOut[v])*scaledLutScale + scaledLutOffset) / float64(qdpInv)
								if !math.IsNaN(cosEst) && !math.IsInf(cosEst, 0) {
									out[v] = cosEst
									continue
								}
							}
						}
						score, err := s.scoreFromAcc(ord, blockOut[v])
						if err != nil {
							columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
							return dst[:i+v], err
						}
						out[v] = score
					}
				} else {
					for v := 0; v < validCnt; v++ {
						score, err := s.scoreFromAcc(ordinals[i+v], blockOut[v])
						if err != nil {
							columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
							return dst[:i+v], err
						}
						dst[i+v] = score
					}
				}
				i += validCnt
				continue
			}
		}

		score, err := s.scoreOrdinalUnchecked(o0)
		if err != nil {
			columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
			return dst[:i], err
		}
		dst[i] = score
		i++
	}

	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	if stats != nil {
		recordColumnVectorGraphScoreBatchStats(stats, len(ordinals), false, true)
		s.recordScoreStats(stats, len(ordinals))
	}
	return dst, nil
}

func (s *columnVectorGraphRabitQFastScanQuantizedScorer) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.QuantizedScoreCalls += count64
	stats.QuantizedCodeBytesRead += count64 * uint64(s.bytesPerCode)
}

type columnVectorGraphBRQQuantizedScorer struct {
	indexName                     string
	metric                        VectorMetric
	queryNorm                     float64
	queryNormSq                   float64
	invNormValues                 []float32
	plan                          *brq.Plan
	query                         brq.Query
	codeRows                      quantizedasset.CodeRowView
	codePayload                   []byte
	codeCountPayload              []byte
	quantizedDotProductInvPayload []byte
	bytesPerCode                  int
	codeDimensions                int
}

func (r *columnVectorGraphPhysicalRowReader) prepareBRQQuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, scratch *columnVectorGraphNativeSearchScratch) (columnVectorGraphBRQQuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphBRQQuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	status, ok := r.quantizedAssetStatus[indexName]
	if !ok {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	if status.Err != nil {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q score-plane asset unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, status.Err)
	}
	if status.Prepared == nil {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	if !quantizedVectorIndexDefinitionValuesEqual(status.Definition, qdef) {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared definition mismatch", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName)
	}
	if qdef.Codec != brq.CodecName || qdef.Version != brq.CodecVersion {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is not brq_1bit v%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version, brq.CodecVersion)
	}
	if _, err := normalizeVectorMetric(r.def.Metric); err != nil {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q metric %q is unsupported for brq_1bit scorer", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, r.def.Metric)
	}
	if len(query) != r.def.Dimensions {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if scratch == nil {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	var queryNorm, queryNormSq float64
	var invNormValues []float32
	encodeQuery := query
	if r.def.Metric != VectorMetricCosine {
		_, qNorm, qNormSq, normErr := columnVectorGraphQueryNormDecomposition(r.def.Metric, query)
		if normErr != nil {
			return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, normErr)
		}
		queryNorm = qNorm
		queryNormSq = qNormSq
		var invErr error
		invNormValues, invErr = r.quantizedInvNormValues(mode, indexName)
		if invErr != nil {
			return columnVectorGraphBRQQuantizedScorer{}, invErr
		}
		if queryNorm == 0 {
			encodeQuery = columnVectorGraphQuantizedZeroUnitQuery(r.def.Dimensions)
		}
	}
	prepared := status.Prepared
	if prepared.Rows() != r.RowCount() {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, prepared.Rows(), r.RowCount())
	}
	plan := status.BRQPlan
	if plan == nil || plan.VectorDimensions() != r.def.Dimensions {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q brq_1bit plan unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	codeRows, ok := prepared.CodeRowView(quantizedasset.RolePackedCodes)
	if !ok {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	if codeRows.Rows() != r.RowCount() {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, codeRows.Rows(), r.RowCount())
	}
	if bytesPerRow := codeRows.BytesPerRow(); bytesPerRow != plan.BytesPerCode() {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code bytes_per_row=%d want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, bytesPerRow, plan.BytesPerCode())
	}
	if elements := codeRows.ElementsPerRow(); elements != plan.CodeDimensions() {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code elements_per_row=%d want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, elements, plan.CodeDimensions())
	}
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != r.RowCount()*plan.BytesPerCode() {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codePayload), ok, r.RowCount()*plan.BytesPerCode())
	}
	codeCountPayload, ok := prepared.Uint32Payload(quantizedasset.RoleCodeCount)
	if !ok || len(codeCountPayload) != r.RowCount()*4 {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code_count payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codeCountPayload), ok, r.RowCount()*4)
	}
	qdpInvPayload, ok := prepared.Float32Payload(quantizedasset.RoleQuantizedDotProductInv)
	if !ok || len(qdpInvPayload) != r.RowCount()*4 {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q quantized_dot_product_inv payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(qdpInvPayload), ok, r.RowCount()*4)
	}
	encodedQuery, err := plan.EncodeQuery(encodeQuery, &scratch.quantizedBRQWorkspace)
	if err != nil {
		return columnVectorGraphBRQQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q brq_1bit query encode: %v", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, err)
	}
	return columnVectorGraphBRQQuantizedScorer{indexName: indexName, metric: r.def.Metric, queryNorm: queryNorm, queryNormSq: queryNormSq, invNormValues: invNormValues, plan: plan, query: encodedQuery, codeRows: codeRows, codePayload: codePayload, codeCountPayload: codeCountPayload, quantizedDotProductInvPayload: qdpInvPayload, bytesPerCode: plan.BytesPerCode(), codeDimensions: plan.CodeDimensions()}, nil
}

func (s *columnVectorGraphBRQQuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if err := s.validate(); err != nil {
		return 0, err
	}
	if scratch == nil {
		return 0, fmt.Errorf("collections: column_graph quantized brq_1bit scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	score, err := s.scoreOrdinalUnchecked(ordinal)
	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	if err != nil {
		return 0, err
	}
	if stats != nil {
		recordColumnVectorGraphScoreBatchStats(stats, 1, false, true)
		s.recordScoreStats(stats, 1)
	}
	return score, nil
}

func (s *columnVectorGraphBRQQuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	if err := s.validate(); err != nil {
		return dst[:0], err
	}
	if scratch == nil {
		return dst[:0], fmt.Errorf("collections: column_graph quantized brq_1bit scorer: %w", errColumnVectorGraphNativeSearchScratchRequired)
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	if len(ordinals) == 1 {
		score, err := s.scoreOrdinalUnchecked(ordinals[0])
		columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
		if err != nil {
			return dst[:0], err
		}
		dst[0] = score
		if stats != nil {
			recordColumnVectorGraphScoreBatchStats(stats, 1, false, true)
			s.recordScoreStats(stats, 1)
		}
		return dst, nil
	}

	const chunkCap = 64
	var rowIDsBuf [chunkCap]uint32
	var posBuf [chunkCap]uint32
	var negBuf [chunkCap]uint32
	rows := s.codeRows.Rows()

	for chunkStart := 0; chunkStart < len(ordinals); chunkStart += chunkCap {
		chunkEnd := chunkStart + chunkCap
		if chunkEnd > len(ordinals) {
			chunkEnd = len(ordinals)
		}
		chunk := ordinals[chunkStart:chunkEnd]

		validLen := len(chunk)
		hasInvalid := false
		invalidOrdinal := 0
		for k, ordinal := range chunk {
			if ordinal < 0 || ordinal >= rows || uint64(ordinal) > uint64(^uint32(0)) {
				validLen = k
				hasInvalid = true
				invalidOrdinal = ordinal
				break
			}
			rowIDsBuf[k] = uint32(ordinal)
		}

		if validLen > 0 {
			rowIDs := rowIDsBuf[:validLen]
			posCounts := posBuf[:validLen]
			negCounts := negBuf[:validLen]
			if !vectorops.BRQScoreBatch4PlaneIndexed(posCounts, s.codePayload, s.query.PosQ1, s.query.PosQ2, s.query.PosQ4, s.query.PosQ8, rowIDs, s.bytesPerCode) ||
				!vectorops.BRQScoreBatch4PlaneIndexed(negCounts, s.codePayload, s.query.NegQ1, s.query.NegQ2, s.query.NegQ4, s.query.NegQ8, rowIDs, s.bytesPerCode) {
				columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
				return dst[:chunkStart], fmt.Errorf("%w: column_graph quantized index %q brq_1bit batch scorer unavailable", ErrVectorIndexSearchUnavailable, s.indexName)
			}
			for j := 0; j < validLen; j++ {
				ordinal := chunk[j]
				sideStart := ordinal * 4
				if sideStart < 0 || sideStart > len(s.codeCountPayload)-4 || sideStart > len(s.quantizedDotProductInvPayload)-4 {
					columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
					return dst[:chunkStart+j], fmt.Errorf("%w: column_graph quantized index %q brq_1bit side row ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
				}
				codeCount := binary.LittleEndian.Uint32(s.codeCountPayload[sideStart : sideStart+4])
				if codeCount > uint32(s.codeDimensions) {
					columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
					return dst[:chunkStart+j], fmt.Errorf("%w: column_graph quantized index %q brq_1bit code_count ordinal=%d value=%d exceeds code_dimensions=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, codeCount, s.codeDimensions)
				}
				qdpInv := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[sideStart : sideStart+4]))
				score, ok := brqQuantizedCosineScoreFromBitProducts(s.query, posCounts[j], negCounts[j], qdpInv)
				if !ok {
					columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
					return dst[:chunkStart+j], fmt.Errorf("%w: column_graph quantized index %q brq_1bit score ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
				}
				if s.metric != VectorMetricCosine {
					score, ok = quantizedMetricScoreFromCosine(s.metric, score, s.queryNorm, s.queryNormSq, s.invNormValues[ordinal])
					if !ok {
						columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
						return dst[:chunkStart+j], fmt.Errorf("%w: column_graph quantized index %q brq_1bit metric score ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
					}
				}
				dst[chunkStart+j] = score
			}
		}

		if hasInvalid {
			columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
			return dst[:chunkStart+validLen], fmt.Errorf("%w: column_graph quantized index %q brq_1bit code row ordinal=%d unavailable want rows=%d", ErrVectorIndexSearchUnavailable, s.indexName, invalidOrdinal, rows)
		}
	}

	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	if stats != nil {
		recordColumnVectorGraphScoreBatchStats(stats, len(ordinals), false, true)
		s.recordScoreStats(stats, len(ordinals))
	}
	return dst, nil
}

func (s *columnVectorGraphBRQQuantizedScorer) validate() error {
	if s == nil || s.plan == nil || !s.codeRows.Valid() || s.bytesPerCode <= 0 || s.codeDimensions <= 0 || len(s.codePayload) != s.codeRows.Rows()*s.bytesPerCode || len(s.codeCountPayload) != s.codeRows.Rows()*4 || len(s.quantizedDotProductInvPayload) != s.codeRows.Rows()*4 || !brqQueryShapeValidForPlan(s.query, s.plan) {
		return fmt.Errorf("%w: column_graph quantized brq_1bit scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	if s.metric != VectorMetricCosine && len(s.invNormValues) != s.codeRows.Rows() {
		return fmt.Errorf("%w: column_graph quantized brq_1bit scorer inv_norm state is unavailable", ErrVectorIndexSearchUnavailable)
	}
	return nil
}

func (s *columnVectorGraphBRQQuantizedScorer) scoreOrdinalUnchecked(ordinal int) (float64, error) {
	rows := s.codeRows.Rows()
	if ordinal < 0 || ordinal >= rows {
		return 0, fmt.Errorf("%w: column_graph quantized index %q brq_1bit code row ordinal=%d unavailable want rows=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, rows)
	}
	start := ordinal * s.bytesPerCode
	end := start + s.bytesPerCode
	if start < 0 || end < start || end > len(s.codePayload) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q brq_1bit code row ordinal=%d range [%d,%d) outside payload=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, start, end, len(s.codePayload))
	}
	sideStart := ordinal * 4
	if sideStart < 0 || sideStart > len(s.codeCountPayload)-4 || sideStart > len(s.quantizedDotProductInvPayload)-4 {
		return 0, fmt.Errorf("%w: column_graph quantized index %q brq_1bit side row ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	code := s.codePayload[start:end]
	codeCount := binary.LittleEndian.Uint32(s.codeCountPayload[sideStart : sideStart+4])
	if codeCount > uint32(s.codeDimensions) {
		return 0, fmt.Errorf("%w: column_graph quantized index %q brq_1bit code_count ordinal=%d value=%d exceeds code_dimensions=%d", ErrVectorIndexSearchUnavailable, s.indexName, ordinal, codeCount, s.codeDimensions)
	}
	qdpInv := math.Float32frombits(binary.LittleEndian.Uint32(s.quantizedDotProductInvPayload[sideStart : sideStart+4]))
	score, ok := brqQuantizedCosineScore(s.query, code, qdpInv)
	if !ok {
		return 0, fmt.Errorf("%w: column_graph quantized index %q brq_1bit score ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	if s.metric != VectorMetricCosine {
		score, ok = quantizedMetricScoreFromCosine(s.metric, score, s.queryNorm, s.queryNormSq, s.invNormValues[ordinal])
		if !ok {
			return 0, fmt.Errorf("%w: column_graph quantized index %q brq_1bit metric score ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
		}
	}
	return score, nil
}

func (s *columnVectorGraphBRQQuantizedScorer) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.QuantizedScoreCalls += count64
	stats.QuantizedCodeBytesRead += count64 * uint64(s.bytesPerCode)
	stats.QuantizedScoreCodecBRQ1Bit = 1
	stats.BRQ1BitQueryWeightBits = brq.QueryWeightBits
	stats.BRQ1BitBitProductPasses += count64 * 2
	stats.BRQ1BitQueryWeightScale = s.query.QueryWeightScale
}

func brqQueryShapeValidForPlan(query brq.Query, plan *brq.Plan) bool {
	return plan != nil && query.CodeDimensions == plan.CodeDimensions() && len(query.SignBits) == plan.BytesPerCode() && len(query.Weights) == plan.CodeDimensions() && len(query.PosQ1) == plan.BytesPerCode() && len(query.PosQ2) == plan.BytesPerCode() && len(query.PosQ4) == plan.BytesPerCode() && len(query.PosQ8) == plan.BytesPerCode() && len(query.NegQ1) == plan.BytesPerCode() && len(query.NegQ2) == plan.BytesPerCode() && len(query.NegQ4) == plan.BytesPerCode() && len(query.NegQ8) == plan.BytesPerCode() && query.QueryWeightScale > 0 && !math.IsNaN(query.QueryWeightScale) && !math.IsInf(query.QueryWeightScale, 0) && query.QueryWeightSumInt > 0
}

func brqQuantizedCosineScore(query brq.Query, code []byte, quantizedDotProductInv float32) (float64, bool) {
	if query.CodeDimensions <= 0 || len(code) != len(query.SignBits) || len(query.Weights) < query.CodeDimensions || quantizedDotProductInv <= 0 || math.IsNaN(float64(quantizedDotProductInv)) || math.IsInf(float64(quantizedDotProductInv), 0) || query.QueryWeightScale <= 0 || math.IsNaN(query.QueryWeightScale) || math.IsInf(query.QueryWeightScale, 0) || query.QueryWeightSumInt == 0 {
		return 0, false
	}
	posSet := brqBitProductNoValidate(code, query.PosQ1, query.PosQ2, query.PosQ4, query.PosQ8)
	negSet := brqBitProductNoValidate(code, query.NegQ1, query.NegQ2, query.NegQ4, query.NegQ8)
	return brqQuantizedCosineScoreFromBitProducts(query, posSet, negSet, quantizedDotProductInv)
}

func brqQuantizedCosineScoreFromBitProducts(query brq.Query, posSet, negSet uint32, quantizedDotProductInv float32) (float64, bool) {
	if quantizedDotProductInv <= 0 || math.IsNaN(float64(quantizedDotProductInv)) || math.IsInf(float64(quantizedDotProductInv), 0) || negSet > query.NegativeWeightSumInt {
		return 0, false
	}
	matchWeight := posSet + (query.NegativeWeightSumInt - negSet)
	signedWeight := int64(2*matchWeight) - int64(query.QueryWeightSumInt)
	score := float64(signedWeight) * query.QueryWeightScale / (float64(quantizedDotProductInv) * float64(query.CodeDimensions))
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, false
	}
	return score, true
}

func brqBitProductNoValidate(code, q1, q2, q4, q8 []byte) uint32 {
	return vectorops.BRQBitProduct4Plane(code, q1, q2, q4, q8)
}

func rabitqQueryShapeValidForPlan(query rabitq.Query, plan *rabitq.Plan) bool {
	return plan != nil && query.CodeDimensions == plan.CodeDimensions() && len(query.SignBits) == plan.BytesPerCode() && len(query.AbsWeights) == plan.CodeDimensions() && query.WeightSum > 0 && !math.IsNaN(float64(query.WeightSum)) && !math.IsInf(float64(query.WeightSum), 0)
}

func rabitqQuantizedCosineScoreWithByteTables(query rabitq.Query, code []byte, quantizedDotProductInv float32, byteMismatchWeights []float64, queryWeightSum float64) (float64, bool) {
	if !rabitq.QueryByteMismatchWeightsValid(query, byteMismatchWeights, queryWeightSum) || len(code) != len(query.SignBits) || quantizedDotProductInv <= 0 || math.IsNaN(float64(quantizedDotProductInv)) || math.IsInf(float64(quantizedDotProductInv), 0) {
		return 0, false
	}
	return rabitqQuantizedCosineScoreWithByteTablesPrevalidated(query, code, quantizedDotProductInv, byteMismatchWeights, queryWeightSum)
}

// rabitqQuantizedCosineScoreWithByteTablesPrevalidated is the hot-loop form for
// callers that already validated the query shape and byte mismatch table. It
// still checks per-row code/qdp side inputs so corrupted row data fails closed.
func rabitqQuantizedCosineScoreWithByteTablesPrevalidated(query rabitq.Query, code []byte, quantizedDotProductInv float32, byteMismatchWeights []float64, queryWeightSum float64) (float64, bool) {
	if len(code) != len(query.SignBits) || quantizedDotProductInv <= 0 || math.IsNaN(float64(quantizedDotProductInv)) || math.IsInf(float64(quantizedDotProductInv), 0) {
		return 0, false
	}
	mismatchWeight := rabitqByteTableMismatchWeight(query.SignBits, code, byteMismatchWeights)
	weightedSignDot := queryWeightSum - 2*mismatchWeight
	score := weightedSignDot / (float64(quantizedDotProductInv) * float64(query.CodeDimensions))
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, false
	}
	return score, true
}

func rabitqQuantizedCosineScore(query rabitq.Query, code []byte, quantizedDotProductInv float32) (float64, bool) {
	if query.CodeDimensions <= 0 || len(query.AbsWeights) < query.CodeDimensions || len(query.SignBits) == 0 || len(code) != len(query.SignBits) || quantizedDotProductInv <= 0 || math.IsNaN(float64(quantizedDotProductInv)) || math.IsInf(float64(quantizedDotProductInv), 0) {
		return 0, false
	}
	var weightedSignDot float64
	for i, weight32 := range query.AbsWeights[:query.CodeDimensions] {
		weight := float64(weight32)
		if math.IsNaN(weight) || math.IsInf(weight, 0) || weight < 0 {
			return 0, false
		}
		mask := byte(1 << uint(i&7))
		if (code[i>>3]&mask != 0) == (query.SignBits[i>>3]&mask != 0) {
			weightedSignDot += weight
		} else {
			weightedSignDot -= weight
		}
	}
	score := weightedSignDot / (float64(quantizedDotProductInv) * float64(query.CodeDimensions))
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, false
	}
	return score, true
}

func scalarU8CenteredQuantizedCosineScore(query vectorops.ScalarU8CenteredQuery, row []byte) (float64, bool) {
	dot, ok := vectorops.ScalarU8CenteredDot(query, row)
	if !ok {
		return 0, false
	}
	return scalarU8QuantizedCosineScoreFromDot(dot), true
}

func scalarU8QuantizedCosineScoreFromDot(dot int64) float64 {
	return float64(dot) / columnVectorGraphScalarU8CodeScale
}

var quantizedHalfPrecisionHostLittleEndian = func() bool {
	var v uint16 = 0x0102
	return *(*byte)(unsafe.Pointer(&v)) == 0x02
}()

type columnVectorGraphHalfPrecisionQuantizedScorer struct {
	indexName   string
	metric      VectorMetric
	isBFloat16  bool
	dims        int
	codeRows    quantizedasset.CodeRowView
	codePayload []byte
	codeWords   []uint16
	// query aliases caller-owned scratch (unit-normalized for Cosine; raw for InnerProduct/L2).
	query []float32
}

func (r *columnVectorGraphPhysicalRowReader) prepareHalfPrecisionQuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, queryInvNorm float32, scratch *columnVectorGraphNativeSearchScratch, isBFloat16 bool) (columnVectorGraphHalfPrecisionQuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	wantCodec := QuantizedVectorCodecFloat16
	if isBFloat16 {
		wantCodec = QuantizedVectorCodecBFloat16
	}
	status, ok := r.quantizedAssetStatus[indexName]
	if !ok {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	if status.Err != nil {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q score-plane asset unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, status.Err)
	}
	if status.Prepared == nil {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	if !quantizedVectorIndexDefinitionValuesEqual(status.Definition, qdef) {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared definition mismatch", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName)
	}
	if qdef.Codec != wantCodec || qdef.Version != 1 {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is not %s v1", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version, wantCodec)
	}
	if _, err := normalizeVectorMetric(r.def.Metric); err != nil {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q metric %q is unsupported for %s scorer", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, r.def.Metric, wantCodec)
	}
	if len(query) != r.def.Dimensions {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if scratch == nil {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	prepared := status.Prepared
	if prepared.Rows() != r.RowCount() {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, prepared.Rows(), r.RowCount())
	}
	codeRows, ok := prepared.CodeRowView(quantizedasset.RoleCodes)
	if !ok {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row view unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	wantRowBytes := r.def.Dimensions * 2
	if codeRows.Rows() != r.RowCount() {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row view rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, codeRows.Rows(), r.RowCount())
	}
	if codeRows.BytesPerRow() != wantRowBytes || codeRows.ElementsPerRow() != r.def.Dimensions {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code shape bytes/elements=(%d,%d) want (%d,%d)", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, codeRows.BytesPerRow(), codeRows.ElementsPerRow(), wantRowBytes, r.def.Dimensions)
	}
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != r.RowCount()*wantRowBytes {
		return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codePayload), ok, r.RowCount()*wantRowBytes)
	}
	scratch.quantizedQueryFloat32 = ensureColumnVectorGraphNativeFloat32Scratch(scratch.quantizedQueryFloat32, r.def.Dimensions)
	preparedQuery := scratch.quantizedQueryFloat32[:r.def.Dimensions]
	if r.def.Metric == VectorMetricCosine {
		if queryInvNorm <= 0 || math.IsNaN(float64(queryInvNorm)) || math.IsInf(float64(queryInvNorm), 0) {
			derived, err := columnVectorGraphInvNormForMetric(VectorMetricCosine, query)
			if err != nil {
				return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
			}
			queryInvNorm = derived
		}
		for i, v := range query {
			preparedQuery[i] = v * queryInvNorm
		}
	} else {
		if err := validateFloat32Vector(query); err != nil {
			return columnVectorGraphHalfPrecisionQuantizedScorer{}, fmt.Errorf("collections: column_graph %q query: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
		}
		copy(preparedQuery, query)
	}
	var codeWords []uint16
	if quantizedHalfPrecisionHostLittleEndian && len(codePayload) > 0 && len(codePayload)%2 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(codePayload)))%2 == 0 {
		codeWords = unsafe.Slice((*uint16)(unsafe.Pointer(unsafe.SliceData(codePayload))), len(codePayload)/2)
	}
	return columnVectorGraphHalfPrecisionQuantizedScorer{
		indexName:   indexName,
		metric:      r.def.Metric,
		isBFloat16:  isBFloat16,
		dims:        r.def.Dimensions,
		codeRows:    codeRows,
		codePayload: codePayload,
		codeWords:   codeWords,
		query:       preparedQuery,
	}, nil
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) validatePrepared() error {
	if s == nil || !s.codeRows.Valid() || s.dims <= 0 || len(s.codePayload) != s.codeRows.Rows()*s.dims*2 || len(s.query) != s.dims {
		return fmt.Errorf("%w: column_graph quantized half-precision scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	return nil
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) rowWords(ordinal int, fallback []uint16) ([]uint16, bool) {
	if ordinal < 0 || ordinal >= s.codeRows.Rows() {
		return nil, false
	}
	if len(s.codeWords) == s.codeRows.Rows()*s.dims {
		start := ordinal * s.dims
		return s.codeWords[start : start+s.dims], true
	}
	rowBytes, ok := s.codeRows.RowBytes(ordinal)
	if !ok || len(rowBytes) != s.dims*2 {
		return nil, false
	}
	if cap(fallback) < s.dims {
		fallback = make([]uint16, s.dims)
	} else {
		fallback = fallback[:s.dims]
	}
	for i := 0; i < s.dims; i++ {
		fallback[i] = binary.LittleEndian.Uint16(rowBytes[i*2 : i*2+2])
	}
	return fallback, true
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) scoreSingleWords(row []uint16) (float64, bool) {
	var score float64
	switch s.metric {
	case VectorMetricL2:
		if s.isBFloat16 {
			score = -vectorops.L2SquaredBFloat16Float32Fast(row, s.query)
		} else {
			score = -vectorops.L2SquaredFloat16Float32Fast(row, s.query)
		}
	case VectorMetricCosine:
		// Both stored vectors and the prepared query are unit-normalized
		// (sum(|a_i * b_i|) <= 1), so FP32 FMA accumulation has bounded
		// rounding error without catastrophic cancellation.
		if s.isBFloat16 {
			score = vectorops.DotBFloat16Float32Fast(row, s.query)
		} else {
			score = vectorops.DotFloat16Float32Fast(row, s.query)
		}
	default:
		// InnerProduct queries/rows can have large cancelling components
		// where FP32 accumulation loses precision; retain FP64 accumulation.
		if s.isBFloat16 {
			score = vectorops.DotBFloat16Float32(row, s.query)
		} else {
			score = vectorops.DotFloat16Float32(row, s.query)
		}
	}
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, false
	}
	return score, true
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) scoreBatch4Words(r0, r1, r2, r3 []uint16) ([4]float64, bool) {
	var out [4]float64
	switch s.metric {
	case VectorMetricL2:
		if s.isBFloat16 {
			d := vectorops.L2SquaredBFloat16Float32Batch4Fast(r0, r1, r2, r3, s.query)
			out = [4]float64{-d[0], -d[1], -d[2], -d[3]}
		} else {
			d := vectorops.L2SquaredFloat16Float32Batch4Fast(r0, r1, r2, r3, s.query)
			out = [4]float64{-d[0], -d[1], -d[2], -d[3]}
		}
	case VectorMetricCosine:
		if s.isBFloat16 {
			out = vectorops.DotBFloat16Float32Batch4Fast(r0, r1, r2, r3, s.query)
		} else {
			out = vectorops.DotFloat16Float32Batch4Fast(r0, r1, r2, r3, s.query)
		}
	default:
		if s.isBFloat16 {
			out = vectorops.DotBFloat16Float32Batch4(r0, r1, r2, r3, s.query)
		} else {
			out = vectorops.DotFloat16Float32Batch4(r0, r1, r2, r3, s.query)
		}
	}
	for i := range out {
		if math.IsNaN(out[i]) || math.IsInf(out[i], 0) {
			return [4]float64{}, false
		}
	}
	return out, true
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.QuantizedScoreCalls += count64
	stats.QuantizedCodeBytesRead += count64 * uint64(s.dims) * 2
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if err := s.validatePrepared(); err != nil {
		return 0, err
	}
	var fallback []uint16
	if scratch != nil {
		fallback = scratch.quantizedHalfRowScratch
	}
	words, ok := s.rowWords(ordinal, fallback)
	if !ok {
		return 0, fmt.Errorf("%w: column_graph quantized index %q half-precision ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	if scratch != nil && len(s.codeWords) == 0 {
		scratch.quantizedHalfRowScratch = words
	}
	score, ok := s.scoreSingleWords(words)
	if !ok {
		return 0, fmt.Errorf("%w: column_graph quantized index %q half-precision ordinal=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	s.recordScoreStats(stats, 1)
	return score, nil
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	rows := s.codeRows.Rows()
	dims := s.dims
	if len(s.codeWords) == rows*dims {
		i := 0
		for ; i+3 < len(ordinals); i += 4 {
			o0, o1, o2, o3 := ordinals[i], ordinals[i+1], ordinals[i+2], ordinals[i+3]
			if o0 < 0 || o0 >= rows || o1 < 0 || o1 >= rows || o2 < 0 || o2 >= rows || o3 < 0 || o3 >= rows {
				return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision ordinal out of range", ErrVectorIndexSearchUnavailable, s.indexName)
			}
			b0, b1, b2, b3 := o0*dims, o1*dims, o2*dims, o3*dims
			batch, ok := s.scoreBatch4Words(s.codeWords[b0:b0+dims], s.codeWords[b1:b1+dims], s.codeWords[b2:b2+dims], s.codeWords[b3:b3+dims])
			if !ok {
				return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision batch produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName)
			}
			dst[i], dst[i+1], dst[i+2], dst[i+3] = batch[0], batch[1], batch[2], batch[3]
		}
		for ; i < len(ordinals); i++ {
			o := ordinals[i]
			if o < 0 || o >= rows {
				return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision ordinal=%d out of range", ErrVectorIndexSearchUnavailable, s.indexName, o)
			}
			b := o * dims
			score, ok := s.scoreSingleWords(s.codeWords[b : b+dims])
			if !ok {
				return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision ordinal=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, o)
			}
			dst[i] = score
		}
		s.recordScoreStats(stats, len(ordinals))
		return dst, nil
	}
	var fallback []uint16
	if scratch != nil {
		fallback = scratch.quantizedHalfRowScratch
	}
	for i, o := range ordinals {
		words, ok := s.rowWords(o, fallback)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, o)
		}
		fallback = words
		score, ok := s.scoreSingleWords(words)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision ordinal=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, o)
		}
		dst[i] = score
	}
	if scratch != nil {
		scratch.quantizedHalfRowScratch = fallback
	}
	s.recordScoreStats(stats, len(ordinals))
	return dst, nil
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(rowIDs) {
		dst = make([]float64, len(rowIDs))
	} else {
		dst = dst[:len(rowIDs)]
	}
	if len(rowIDs) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	rows := s.codeRows.Rows()
	dims := s.dims
	if len(s.codeWords) == rows*dims {
		i := 0
		for ; i+3 < len(rowIDs); i += 4 {
			b0 := int(rowIDs[i]) * dims
			b1 := int(rowIDs[i+1]) * dims
			b2 := int(rowIDs[i+2]) * dims
			b3 := int(rowIDs[i+3]) * dims
			batch, ok := s.scoreBatch4Words(s.codeWords[b0:b0+dims], s.codeWords[b1:b1+dims], s.codeWords[b2:b2+dims], s.codeWords[b3:b3+dims])
			if !ok {
				return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision batch produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName)
			}
			dst[i], dst[i+1], dst[i+2], dst[i+3] = batch[0], batch[1], batch[2], batch[3]
		}
		for ; i < len(rowIDs); i++ {
			b := int(rowIDs[i]) * dims
			score, ok := s.scoreSingleWords(s.codeWords[b : b+dims])
			if !ok {
				return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision row_id=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, rowIDs[i])
			}
			dst[i] = score
		}
		s.recordScoreStats(stats, len(rowIDs))
		return dst, nil
	}
	var fallback []uint16
	if scratch != nil {
		fallback = scratch.quantizedHalfRowScratch
	}
	for i, rowID := range rowIDs {
		words, ok := s.rowWords(int(rowID), fallback)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision row_id=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, rowID)
		}
		fallback = words
		score, ok := s.scoreSingleWords(words)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q half-precision row_id=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, rowID)
		}
		dst[i] = score
	}
	if scratch != nil {
		scratch.quantizedHalfRowScratch = fallback
	}
	s.recordScoreStats(stats, len(rowIDs))
	return dst, nil
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if len(rowIDs) == 0 {
		return best, bestScore, false, nil
	}
	var scoreScratch []float64
	if scratch != nil {
		scoreScratch = scratch.scoreTileScores
	}
	scores, err := s.scoreRowIDsPrevalidated(rowIDs, scoreScratch, scratch, stats)
	if err != nil {
		return best, bestScore, false, err
	}
	if scratch != nil {
		scratch.scoreTileScores = scores
	}
	changed := false
	for i, rowID := range rowIDs {
		neighborOrdinal := int(rowID)
		score := scores[i]
		if score > bestScore || (score == bestScore && neighborOrdinal < best) {
			best = neighborOrdinal
			bestScore = score
			changed = true
		}
	}
	return best, bestScore, changed, nil
}

func (s *columnVectorGraphHalfPrecisionQuantizedScorer) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if len(rowIDs) == 0 {
		return 0, nil
	}
	var scoreScratch []float64
	if scratch != nil {
		scoreScratch = scratch.scoreTileScores
	}
	scores, err := s.scoreRowIDsPrevalidated(rowIDs, scoreScratch, scratch, stats)
	if err != nil {
		return 0, err
	}
	if scratch != nil {
		scratch.scoreTileScores = scores
	}
	for i, rowID := range rowIDs {
		candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scores[i]}
		if scratch.insertTop(topK, candidate) {
			scratch.pushFrontierAccounting(candidate, stats)
		}
	}
	return len(rowIDs), nil
}

type columnVectorGraphFP8E4M3QuantizedScorer struct {
	indexName    string
	metric       VectorMetric
	dims         int
	codeRows     quantizedasset.CodeRowView
	codePayload  []byte
	scalePayload []byte
	scales       []float32
	// query aliases caller-owned scratch (unit-normalized for Cosine; raw for InnerProduct/L2).
	query []float32
}

func (r *columnVectorGraphPhysicalRowReader) prepareFP8E4M3QuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, queryInvNorm float32, scratch *columnVectorGraphNativeSearchScratch) (columnVectorGraphFP8E4M3QuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	status, ok := r.quantizedAssetStatus[indexName]
	if !ok {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	if status.Err != nil {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q score-plane asset unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, status.Err)
	}
	if status.Prepared == nil {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	if !quantizedVectorIndexDefinitionValuesEqual(status.Definition, qdef) {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared definition mismatch", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName)
	}
	if qdef.Codec != QuantizedVectorCodecFP8E4M3 || qdef.Version != 1 {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is not fp8_e4m3 v1", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version)
	}
	if _, err := normalizeVectorMetric(r.def.Metric); err != nil {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q metric %q is unsupported for fp8_e4m3 scorer", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, r.def.Metric)
	}
	if len(query) != r.def.Dimensions {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if scratch == nil {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	prepared := status.Prepared
	if prepared.Rows() != r.RowCount() {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, prepared.Rows(), r.RowCount())
	}
	codeRows, ok := prepared.CodeRowView(quantizedasset.RoleCodes)
	if !ok {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row view unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	if codeRows.Rows() != r.RowCount() {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row view rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, codeRows.Rows(), r.RowCount())
	}
	if codeRows.BytesPerRow() != r.def.Dimensions || codeRows.ElementsPerRow() != r.def.Dimensions {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code shape bytes/elements=(%d,%d) want (%d,%d)", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, codeRows.BytesPerRow(), codeRows.ElementsPerRow(), r.def.Dimensions, r.def.Dimensions)
	}
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != r.RowCount()*r.def.Dimensions {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codePayload), ok, r.RowCount()*r.def.Dimensions)
	}
	scalePayload, ok := prepared.Float32Payload(quantizedasset.RoleStep)
	if !ok || len(scalePayload) != r.RowCount()*4 {
		return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q fp8_scale payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(scalePayload), ok, r.RowCount()*4)
	}
	scratch.quantizedQueryFloat32 = ensureColumnVectorGraphNativeFloat32Scratch(scratch.quantizedQueryFloat32, r.def.Dimensions)
	preparedQuery := scratch.quantizedQueryFloat32[:r.def.Dimensions]
	if r.def.Metric == VectorMetricCosine {
		if queryInvNorm <= 0 || math.IsNaN(float64(queryInvNorm)) || math.IsInf(float64(queryInvNorm), 0) {
			derived, err := columnVectorGraphInvNormForMetric(VectorMetricCosine, query)
			if err != nil {
				return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
			}
			queryInvNorm = derived
		}
		for i, v := range query {
			preparedQuery[i] = v * queryInvNorm
		}
	} else {
		if err := validateFloat32Vector(query); err != nil {
			return columnVectorGraphFP8E4M3QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
		}
		copy(preparedQuery, query)
	}
	var scales []float32
	if quantizedHalfPrecisionHostLittleEndian && len(scalePayload) > 0 && len(scalePayload)%4 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(scalePayload)))%4 == 0 {
		scales = unsafe.Slice((*float32)(unsafe.Pointer(unsafe.SliceData(scalePayload))), len(scalePayload)/4)
	}
	return columnVectorGraphFP8E4M3QuantizedScorer{
		indexName:    indexName,
		metric:       r.def.Metric,
		dims:         r.def.Dimensions,
		codeRows:     codeRows,
		codePayload:  codePayload,
		scalePayload: scalePayload,
		scales:       scales,
		query:        preparedQuery,
	}, nil
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) validatePrepared() error {
	if s == nil || !s.codeRows.Valid() || s.dims <= 0 || len(s.codePayload) != s.codeRows.Rows()*s.dims || len(s.scalePayload) != s.codeRows.Rows()*4 || len(s.query) != s.dims {
		return fmt.Errorf("%w: column_graph quantized fp8_e4m3 scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	return nil
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scaleAt(ordinal int) float64 {
	if len(s.scales) == s.codeRows.Rows() {
		return float64(s.scales[ordinal])
	}
	off := ordinal * 4
	return float64(math.Float32frombits(binary.LittleEndian.Uint32(s.scalePayload[off : off+4])))
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scoreSingleRow(row []byte, scale float64) (float64, bool) {
	var score float64
	if s.metric == VectorMetricL2 {
		score = -vectorops.L2SquaredFP8E4M3Float32(row, scale, s.query)
	} else {
		score = scale * vectorops.DotFP8E4M3Float32(row, s.query)
	}
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, false
	}
	return score, true
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scoreBatch4Rows(r0, r1, r2, r3 []byte, s0, s1, s2, s3 float64) ([4]float64, bool) {
	var out [4]float64
	if s.metric == VectorMetricL2 {
		d := vectorops.L2SquaredFP8E4M3Float32Batch4(r0, r1, r2, r3, s0, s1, s2, s3, s.query)
		out = [4]float64{-d[0], -d[1], -d[2], -d[3]}
	} else {
		dots := vectorops.DotFP8E4M3Float32Batch4(r0, r1, r2, r3, s.query)
		out = [4]float64{s0 * dots[0], s1 * dots[1], s2 * dots[2], s3 * dots[3]}
	}
	for i := range out {
		if math.IsNaN(out[i]) || math.IsInf(out[i], 0) {
			return [4]float64{}, false
		}
	}
	return out, true
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.QuantizedScoreCalls += count64
	stats.QuantizedCodeBytesRead += count64 * uint64(s.dims)
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	_ = scratch
	if err := s.validatePrepared(); err != nil {
		return 0, err
	}
	if ordinal < 0 || ordinal >= s.codeRows.Rows() {
		return 0, fmt.Errorf("%w: column_graph quantized index %q fp8_e4m3 ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	base := ordinal * s.dims
	score, ok := s.scoreSingleRow(s.codePayload[base:base+s.dims], s.scaleAt(ordinal))
	if !ok {
		return 0, fmt.Errorf("%w: column_graph quantized index %q fp8_e4m3 ordinal=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	s.recordScoreStats(stats, 1)
	return score, nil
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	_ = scratch
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	rows := s.codeRows.Rows()
	dims := s.dims
	for _, o := range ordinals {
		if o < 0 || o >= rows {
			return dst[:0], fmt.Errorf("%w: column_graph quantized index %q fp8_e4m3 ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, o)
		}
	}
	i := 0
	for ; i+3 < len(ordinals); i += 4 {
		o0, o1, o2, o3 := ordinals[i], ordinals[i+1], ordinals[i+2], ordinals[i+3]
		b0, b1, b2, b3 := o0*dims, o1*dims, o2*dims, o3*dims
		batch, ok := s.scoreBatch4Rows(
			s.codePayload[b0:b0+dims], s.codePayload[b1:b1+dims], s.codePayload[b2:b2+dims], s.codePayload[b3:b3+dims],
			s.scaleAt(o0), s.scaleAt(o1), s.scaleAt(o2), s.scaleAt(o3),
		)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q fp8_e4m3 batch produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName)
		}
		dst[i], dst[i+1], dst[i+2], dst[i+3] = batch[0], batch[1], batch[2], batch[3]
	}
	for ; i < len(ordinals); i++ {
		o := ordinals[i]
		b := o * dims
		score, ok := s.scoreSingleRow(s.codePayload[b:b+dims], s.scaleAt(o))
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q fp8_e4m3 ordinal=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, o)
		}
		dst[i] = score
	}
	s.recordScoreStats(stats, len(ordinals))
	return dst, nil
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	_ = scratch
	if cap(dst) < len(rowIDs) {
		dst = make([]float64, len(rowIDs))
	} else {
		dst = dst[:len(rowIDs)]
	}
	if len(rowIDs) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	dims := s.dims
	i := 0
	for ; i+3 < len(rowIDs); i += 4 {
		o0, o1, o2, o3 := int(rowIDs[i]), int(rowIDs[i+1]), int(rowIDs[i+2]), int(rowIDs[i+3])
		b0, b1, b2, b3 := o0*dims, o1*dims, o2*dims, o3*dims
		batch, ok := s.scoreBatch4Rows(
			s.codePayload[b0:b0+dims], s.codePayload[b1:b1+dims], s.codePayload[b2:b2+dims], s.codePayload[b3:b3+dims],
			s.scaleAt(o0), s.scaleAt(o1), s.scaleAt(o2), s.scaleAt(o3),
		)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q fp8_e4m3 batch produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName)
		}
		dst[i], dst[i+1], dst[i+2], dst[i+3] = batch[0], batch[1], batch[2], batch[3]
	}
	for ; i < len(rowIDs); i++ {
		o := int(rowIDs[i])
		b := o * dims
		score, ok := s.scoreSingleRow(s.codePayload[b:b+dims], s.scaleAt(o))
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q fp8_e4m3 row_id=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, rowIDs[i])
		}
		dst[i] = score
	}
	s.recordScoreStats(stats, len(rowIDs))
	return dst, nil
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if len(rowIDs) == 0 {
		return best, bestScore, false, nil
	}
	var scoreScratch []float64
	if scratch != nil {
		scoreScratch = scratch.scoreTileScores
	}
	scores, err := s.scoreRowIDsPrevalidated(rowIDs, scoreScratch, scratch, stats)
	if err != nil {
		return best, bestScore, false, err
	}
	if scratch != nil {
		scratch.scoreTileScores = scores
	}
	changed := false
	for i, rowID := range rowIDs {
		neighborOrdinal := int(rowID)
		score := scores[i]
		if score > bestScore || (score == bestScore && neighborOrdinal < best) {
			best = neighborOrdinal
			bestScore = score
			changed = true
		}
	}
	return best, bestScore, changed, nil
}

func (s *columnVectorGraphFP8E4M3QuantizedScorer) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if len(rowIDs) == 0 {
		return 0, nil
	}
	var scoreScratch []float64
	if scratch != nil {
		scoreScratch = scratch.scoreTileScores
	}
	scores, err := s.scoreRowIDsPrevalidated(rowIDs, scoreScratch, scratch, stats)
	if err != nil {
		return 0, err
	}
	if scratch != nil {
		scratch.scoreTileScores = scores
	}
	for i, rowID := range rowIDs {
		candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scores[i]}
		if scratch.insertTop(topK, candidate) {
			scratch.pushFrontierAccounting(candidate, stats)
		}
	}
	return len(rowIDs), nil
}

type columnVectorGraphSQ4QuantizedScorer struct {
	indexName    string
	metric       VectorMetric
	dims         int
	packedBytes  int
	codeRows     quantizedasset.CodeRowView
	codePayload  []byte
	scalePayload []byte
	scales       []float32
	minPayload   []byte
	mins         []float32
	// query aliases caller-owned scratch (unit-normalized for Cosine; raw for InnerProduct/L2).
	query []float32
	// queryInt8 aliases caller-owned scratch.quantizedQueryHalf for Cosine/InnerProduct.
	queryInt8 []int8
	qScale    float64
	qSum      float64
}

func (r *columnVectorGraphPhysicalRowReader) prepareSQ4QuantizedScorer(mode columnVectorGraphNativeSearchQueryMode, indexName string, query []float32, queryInvNorm float32, scratch *columnVectorGraphNativeSearchScratch) (columnVectorGraphSQ4QuantizedScorer, error) {
	if r == nil {
		return columnVectorGraphSQ4QuantizedScorer{}, errNilColumnVectorGraphPhysicalRowReader
	}
	status, ok := r.quantizedAssetStatus[indexName]
	if !ok {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	if status.Err != nil {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: column_graph %q query_mode=%s quantized index %q score-plane asset unavailable: %w", ErrVectorIndexSearchUnavailable, r.def.Name, mode.String(), indexName, status.Err)
	}
	if status.Prepared == nil {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q has no prepared quantized score-plane asset", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetMissing, r.def.Name, mode.String(), indexName)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, indexName)
	if !ok {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: column_graph %q quantized index %q is not declared", ErrVectorIndexSearchUnavailable, r.def.Name, indexName)
	}
	if !quantizedVectorIndexDefinitionValuesEqual(status.Definition, qdef) {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared definition mismatch", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName)
	}
	if qdef.Codec != QuantizedVectorCodecSQ4 || qdef.Version != 1 {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q codec/version=(%q,%d) is not sq4 v1", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, qdef.Codec, qdef.Version)
	}
	if _, err := normalizeVectorMetric(r.def.Metric); err != nil {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q quantized index %q metric %q is unsupported for sq4 scorer", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, indexName, r.def.Metric)
	}
	if len(query) != r.def.Dimensions {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if scratch == nil {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	rotPlan := status.SQ4RotationPlan
	if rotPlan == nil || rotPlan.Dimensions() != r.def.Dimensions {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q sq4 rotation plan unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	prepared := status.Prepared
	if prepared.Rows() != r.RowCount() {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q prepared rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, prepared.Rows(), r.RowCount())
	}
	codeRows, ok := prepared.CodeRowView(quantizedasset.RolePackedCodes)
	if !ok {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view unavailable", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName)
	}
	if codeRows.Rows() != r.RowCount() {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q packed code row view rows=%d want graph rows=%d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetStale, r.def.Name, mode.String(), indexName, codeRows.Rows(), r.RowCount())
	}
	packedBytes := vectorops.SQ4PackedBytes(r.def.Dimensions)
	if codeRows.BytesPerRow() != packedBytes || codeRows.ElementsPerRow() != r.def.Dimensions {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code shape bytes/elements=(%d,%d) want (%d,%d)", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, codeRows.BytesPerRow(), codeRows.ElementsPerRow(), packedBytes, r.def.Dimensions)
	}
	codePayload, ok := codeRows.PayloadBytes()
	if !ok || len(codePayload) != r.RowCount()*packedBytes {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q code row payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(codePayload), ok, r.RowCount()*packedBytes)
	}
	scalePayload, ok := prepared.Float32Payload(quantizedasset.RoleStep)
	if !ok || len(scalePayload) != r.RowCount()*4 {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q sq4_scale payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(scalePayload), ok, r.RowCount()*4)
	}
	minPayload, ok := prepared.Float32Payload(quantizedasset.RoleLower)
	if !ok || len(minPayload) != r.RowCount()*4 {
		return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("%w: %w: column_graph %q query_mode=%s quantized index %q sq4_min payload bytes=%d ok=%v want %d", ErrVectorIndexSearchUnavailable, errColumnVectorGraphQuantizedAssetInvalid, r.def.Name, mode.String(), indexName, len(minPayload), ok, r.RowCount()*4)
	}
	scratch.quantizedQueryFloat32 = ensureColumnVectorGraphNativeFloat32Scratch(scratch.quantizedQueryFloat32, r.def.Dimensions)
	preparedQuery := scratch.quantizedQueryFloat32[:r.def.Dimensions]
	if r.def.Metric == VectorMetricCosine {
		if queryInvNorm <= 0 || math.IsNaN(float64(queryInvNorm)) || math.IsInf(float64(queryInvNorm), 0) {
			derived, err := columnVectorGraphInvNormForMetric(VectorMetricCosine, query)
			if err != nil {
				return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
			}
			queryInvNorm = derived
		}
		for i, v := range query {
			preparedQuery[i] = v * queryInvNorm
		}
	} else {
		if err := validateFloat32Vector(query); err != nil {
			return columnVectorGraphSQ4QuantizedScorer{}, fmt.Errorf("collections: column_graph %q query: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
		}
		copy(preparedQuery, query)
	}
	// Apply the identical 2-round exact-dimension orthogonal FWHT rotation Q to
	// preparedQuery (zero heap allocs for D <= 2048) so inner products and L2
	// distances match the rotated SQ4 codes exactly.
	rotPlan.RotateInPlace(preparedQuery)
	var queryInt8 []int8
	var qScale float64
	var qSum float64
	if r.def.Metric != VectorMetricL2 {
		queryInt8 = resizeColumnVectorGraphNativeInt8Scratch(scratch.quantizedQueryHalf, r.def.Dimensions)[:r.def.Dimensions]
		var qSumInt int64
		qScale, qSumInt = vectorops.QuantizeSQ4Int8Query(queryInt8, preparedQuery)
		scratch.quantizedQueryHalf = queryInt8
		qSum = float64(qSumInt)
	}
	var scales []float32
	if quantizedHalfPrecisionHostLittleEndian && len(scalePayload) > 0 && len(scalePayload)%4 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(scalePayload)))%4 == 0 {
		scales = unsafe.Slice((*float32)(unsafe.Pointer(unsafe.SliceData(scalePayload))), len(scalePayload)/4)
	}
	var mins []float32
	if quantizedHalfPrecisionHostLittleEndian && len(minPayload) > 0 && len(minPayload)%4 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(minPayload)))%4 == 0 {
		mins = unsafe.Slice((*float32)(unsafe.Pointer(unsafe.SliceData(minPayload))), len(minPayload)/4)
	}
	return columnVectorGraphSQ4QuantizedScorer{
		indexName:    indexName,
		metric:       r.def.Metric,
		dims:         r.def.Dimensions,
		packedBytes:  packedBytes,
		codeRows:     codeRows,
		codePayload:  codePayload,
		scalePayload: scalePayload,
		scales:       scales,
		minPayload:   minPayload,
		mins:         mins,
		query:        preparedQuery,
		queryInt8:    queryInt8,
		qScale:       qScale,
		qSum:         qSum,
	}, nil
}

func (s *columnVectorGraphSQ4QuantizedScorer) validatePrepared() error {
	if s == nil || !s.codeRows.Valid() || s.dims <= 0 || s.packedBytes != vectorops.SQ4PackedBytes(s.dims) || len(s.codePayload) != s.codeRows.Rows()*s.packedBytes || len(s.scalePayload) != s.codeRows.Rows()*4 || len(s.minPayload) != s.codeRows.Rows()*4 || len(s.query) != s.dims || (s.metric != VectorMetricL2 && len(s.queryInt8) != s.dims) {
		return fmt.Errorf("%w: column_graph quantized sq4 scorer is unavailable", ErrVectorIndexSearchUnavailable)
	}
	return nil
}

func (s *columnVectorGraphSQ4QuantizedScorer) scaleAt(ordinal int) float64 {
	if len(s.scales) == s.codeRows.Rows() {
		return float64(s.scales[ordinal])
	}
	off := ordinal * 4
	return float64(math.Float32frombits(binary.LittleEndian.Uint32(s.scalePayload[off : off+4])))
}

func (s *columnVectorGraphSQ4QuantizedScorer) minAt(ordinal int) float64 {
	if len(s.mins) == s.codeRows.Rows() {
		return float64(s.mins[ordinal])
	}
	off := ordinal * 4
	return float64(math.Float32frombits(binary.LittleEndian.Uint32(s.minPayload[off : off+4])))
}

func (s *columnVectorGraphSQ4QuantizedScorer) scoreSingleRow(row []byte, minVal, scale float64) (float64, bool) {
	var score float64
	if s.metric == VectorMetricL2 {
		score = -vectorops.L2SquaredSQ4AsymmetricFloat32Fast(row, s.dims, minVal, scale, s.query)
	} else {
		rawDot := vectorops.DotSQ4Int8Query(row, s.queryInt8, s.dims)
		score = (scale*float64(rawDot) + minVal*s.qSum) * s.qScale
	}
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, false
	}
	return score, true
}

func (s *columnVectorGraphSQ4QuantizedScorer) scoreBatch4Rows(r0, r1, r2, r3 []byte, m0, m1, m2, m3, s0, s1, s2, s3 float64) ([4]float64, bool) {
	var out [4]float64
	if s.metric == VectorMetricL2 {
		d := vectorops.L2SquaredSQ4AsymmetricFloat32Batch4Fast(r0, r1, r2, r3, s.dims, m0, m1, m2, m3, s0, s1, s2, s3, s.query)
		out = [4]float64{-d[0], -d[1], -d[2], -d[3]}
	} else {
		dots := vectorops.DotSQ4Int8QueryBatch4(r0, r1, r2, r3, s.queryInt8, s.dims)
		qSum := s.qSum
		qs := s.qScale
		out = [4]float64{
			(s0*float64(dots[0]) + m0*qSum) * qs,
			(s1*float64(dots[1]) + m1*qSum) * qs,
			(s2*float64(dots[2]) + m2*qSum) * qs,
			(s3*float64(dots[3]) + m3*qSum) * qs,
		}
	}
	for i := range out {
		if math.IsNaN(out[i]) || math.IsInf(out[i], 0) {
			return [4]float64{}, false
		}
	}
	return out, true
}

func (s *columnVectorGraphSQ4QuantizedScorer) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.QuantizedScoreCalls += count64
	stats.QuantizedCodeBytesRead += count64 * uint64(s.packedBytes)
}

func (s *columnVectorGraphSQ4QuantizedScorer) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	_ = scratch
	if err := s.validatePrepared(); err != nil {
		return 0, err
	}
	if ordinal < 0 || ordinal >= s.codeRows.Rows() {
		return 0, fmt.Errorf("%w: column_graph quantized index %q sq4 ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	base := ordinal * s.packedBytes
	score, ok := s.scoreSingleRow(s.codePayload[base:base+s.packedBytes], s.minAt(ordinal), s.scaleAt(ordinal))
	if !ok {
		return 0, fmt.Errorf("%w: column_graph quantized index %q sq4 ordinal=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, ordinal)
	}
	s.recordScoreStats(stats, 1)
	return score, nil
}

func (s *columnVectorGraphSQ4QuantizedScorer) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	_ = scratch
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	rows := s.codeRows.Rows()
	stride := s.packedBytes
	for _, o := range ordinals {
		if o < 0 || o >= rows {
			return dst[:0], fmt.Errorf("%w: column_graph quantized index %q sq4 ordinal=%d unavailable", ErrVectorIndexSearchUnavailable, s.indexName, o)
		}
	}
	i := 0
	for ; i+3 < len(ordinals); i += 4 {
		o0, o1, o2, o3 := ordinals[i], ordinals[i+1], ordinals[i+2], ordinals[i+3]
		b0, b1, b2, b3 := o0*stride, o1*stride, o2*stride, o3*stride
		batch, ok := s.scoreBatch4Rows(
			s.codePayload[b0:b0+stride], s.codePayload[b1:b1+stride], s.codePayload[b2:b2+stride], s.codePayload[b3:b3+stride],
			s.minAt(o0), s.minAt(o1), s.minAt(o2), s.minAt(o3),
			s.scaleAt(o0), s.scaleAt(o1), s.scaleAt(o2), s.scaleAt(o3),
		)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q sq4 batch produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName)
		}
		dst[i], dst[i+1], dst[i+2], dst[i+3] = batch[0], batch[1], batch[2], batch[3]
	}
	for ; i < len(ordinals); i++ {
		o := ordinals[i]
		b := o * stride
		score, ok := s.scoreSingleRow(s.codePayload[b:b+stride], s.minAt(o), s.scaleAt(o))
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q sq4 ordinal=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, o)
		}
		dst[i] = score
	}
	s.recordScoreStats(stats, len(ordinals))
	return dst, nil
}

func (s *columnVectorGraphSQ4QuantizedScorer) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	_ = scratch
	if cap(dst) < len(rowIDs) {
		dst = make([]float64, len(rowIDs))
	} else {
		dst = dst[:len(rowIDs)]
	}
	if len(rowIDs) == 0 {
		return dst, nil
	}
	if err := s.validatePrepared(); err != nil {
		return dst[:0], err
	}
	stride := s.packedBytes
	i := 0
	for ; i+3 < len(rowIDs); i += 4 {
		o0, o1, o2, o3 := int(rowIDs[i]), int(rowIDs[i+1]), int(rowIDs[i+2]), int(rowIDs[i+3])
		b0, b1, b2, b3 := o0*stride, o1*stride, o2*stride, o3*stride
		batch, ok := s.scoreBatch4Rows(
			s.codePayload[b0:b0+stride], s.codePayload[b1:b1+stride], s.codePayload[b2:b2+stride], s.codePayload[b3:b3+stride],
			s.minAt(o0), s.minAt(o1), s.minAt(o2), s.minAt(o3),
			s.scaleAt(o0), s.scaleAt(o1), s.scaleAt(o2), s.scaleAt(o3),
		)
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q sq4 batch produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName)
		}
		dst[i], dst[i+1], dst[i+2], dst[i+3] = batch[0], batch[1], batch[2], batch[3]
	}
	for ; i < len(rowIDs); i++ {
		o := int(rowIDs[i])
		b := o * stride
		score, ok := s.scoreSingleRow(s.codePayload[b:b+stride], s.minAt(o), s.scaleAt(o))
		if !ok {
			return dst[:i], fmt.Errorf("%w: column_graph quantized index %q sq4 row_id=%d produced non-finite score", ErrVectorIndexSearchUnavailable, s.indexName, rowIDs[i])
		}
		dst[i] = score
	}
	s.recordScoreStats(stats, len(rowIDs))
	return dst, nil
}

func (s *columnVectorGraphSQ4QuantizedScorer) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if len(rowIDs) == 0 {
		return best, bestScore, false, nil
	}
	var scoreScratch []float64
	if scratch != nil {
		scoreScratch = scratch.scoreTileScores
	}
	scores, err := s.scoreRowIDsPrevalidated(rowIDs, scoreScratch, scratch, stats)
	if err != nil {
		return best, bestScore, false, err
	}
	if scratch != nil {
		scratch.scoreTileScores = scores
	}
	changed := false
	for i, rowID := range rowIDs {
		neighborOrdinal := int(rowID)
		score := scores[i]
		if score > bestScore || (score == bestScore && neighborOrdinal < best) {
			best = neighborOrdinal
			bestScore = score
			changed = true
		}
	}
	return best, bestScore, changed, nil
}

func (s *columnVectorGraphSQ4QuantizedScorer) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if len(rowIDs) == 0 {
		return 0, nil
	}
	var scoreScratch []float64
	if scratch != nil {
		scoreScratch = scratch.scoreTileScores
	}
	scores, err := s.scoreRowIDsPrevalidated(rowIDs, scoreScratch, scratch, stats)
	if err != nil {
		return 0, err
	}
	if scratch != nil {
		scratch.scoreTileScores = scores
	}
	for i, rowID := range rowIDs {
		candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scores[i]}
		if scratch.insertTop(topK, candidate) {
			scratch.pushFrontierAccounting(candidate, stats)
		}
	}
	return len(rowIDs), nil
}
