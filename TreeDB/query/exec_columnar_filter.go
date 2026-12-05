package query

import (
	"bytes"

	"github.com/snissn/gomap/TreeDB/collections"
)

type columnarFastPredKind uint8

const (
	colPredIntEq columnarFastPredKind = iota + 1
	colPredIntNeq
	colPredIntLt
	colPredIntLte
	colPredIntGt
	colPredIntGte
	colPredIntIn
	colPredDictLike
	colPredDictMultiLike
	colPredDictEq
	colPredDictNeq
	colPredDictIn
)

// columnarFastPred is a compiled single-column predicate that can execute
// directly on a ProjectedColumnBatch (compressed-domain int64 / dictionary-LUT)
// before materializing row tuples or calling EvalBool.
type columnarFastPred struct {
	slotIdx          int
	kind             columnarFastPredKind
	intVal           int64
	intSet           map[int64]struct{}
	strVal           []byte
	strSet           map[string]struct{}
	likeFast         likeFastKind
	likeNeedle       []byte
	likePattern      []byte
	prefilterLiteral []byte
	ac               *ahoCorasickMatcher
	acNeedles        [][]byte
	caseInsensitive  bool
	negated          bool
}

// compileColumnarFastFilter compiles an AND-conjunction of simple int64
// comparisons and dictionary-string LIKE/EQ/NEQ predicates into a flat slice
// of columnarFastPreds. Returns (preds, true) only when the entire filter is
// covered (zero residual); otherwise returns (nil, false) to use EvalBool.
func compileColumnarFastFilter(ce *CompiledExpr) ([]columnarFastPred, bool) {
	if ce == nil {
		return nil, false
	}
	var out []columnarFastPred
	var walk func(e *CompiledExpr) bool
	walk = func(e *CompiledExpr) bool {
		if e == nil {
			return false
		}
		if e.kind == ExprBinary && e.binOp == OpAnd {
			return walk(e.left) && walk(e.right)
		}
		if e.kind == ExprInList && !e.inHasNull && !e.matchArrayElem && len(e.inList) > 0 && e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
			allInt := true
			allStr := true
			for _, v := range e.inList {
				if v.Kind != KindInt64 {
					allInt = false
				}
				if v.Kind != KindString {
					allStr = false
				}
			}
			if allInt {
				set := make(map[int64]struct{}, len(e.inList))
				for _, v := range e.inList {
					set[v.I64] = struct{}{}
				}
				out = append(out, columnarFastPred{
					slotIdx: e.child.slotIdx,
					kind:    colPredIntIn,
					intSet:  set,
					negated: e.negated,
				})
				return true
			}
			if allStr {
				set := make(map[string]struct{}, len(e.inList))
				for _, v := range e.inList {
					set[v.AsString()] = struct{}{}
				}
				out = append(out, columnarFastPred{
					slotIdx: e.child.slotIdx,
					kind:    colPredDictIn,
					strSet:  set,
					negated: e.negated,
				})
				return true
			}
		}
		if e.kind == ExprBinary && e.binOp == OpOr {
			if slot, needles, ok := extractOrContainsLike(e); ok {
				var ac *ahoCorasickMatcher
				if len(needles) >= ahoCorasickNeedleThreshold {
					ac = compileAhoCorasick(needles)
				}
				out = append(out, columnarFastPred{
					slotIdx:   slot,
					kind:      colPredDictMultiLike,
					ac:        ac,
					acNeedles: needles,
				})
				return true
			}
		}
		if e.kind == ExprLike && e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
			pred := columnarFastPred{
				slotIdx:         e.child.slotIdx,
				kind:            colPredDictLike,
				likeFast:        e.likeFast,
				likeNeedle:      e.likeNeedle,
				likePattern:     e.patternBytes,
				caseInsensitive: e.caseInsensitive,
				negated:         e.negated,
			}
			if !pred.caseInsensitive && pred.likeFast == likeFastGeneral {
				if lit := extractLongestLikeLiteral(pred.likePattern); len(lit) >= 2 {
					pred.prefilterLiteral = lit
				}
			}
			out = append(out, pred)
			return true
		}
		if e.kind == ExprBinary && e.left != nil && e.right != nil {
			var slot int
			var lit Value
			var op BinaryOp
			if e.left.kind == ExprFieldRef && e.left.slotIdx >= 0 && len(e.left.subPath) == 0 && e.right.kind == ExprLiteral {
				slot = e.left.slotIdx
				lit = e.right.lit
				op = e.binOp
			} else if e.right.kind == ExprFieldRef && e.right.slotIdx >= 0 && len(e.right.subPath) == 0 && e.left.kind == ExprLiteral {
				slot = e.right.slotIdx
				lit = e.left.lit
				op = flipZoneBinOp(e.binOp)
			} else {
				return false
			}
			if lit.Kind == KindInt64 {
				var k columnarFastPredKind
				switch op {
				case OpEq:
					k = colPredIntEq
				case OpNeq:
					k = colPredIntNeq
				case OpLt:
					k = colPredIntLt
				case OpLte:
					k = colPredIntLte
				case OpGt:
					k = colPredIntGt
				case OpGte:
					k = colPredIntGte
				default:
					return false
				}
				out = append(out, columnarFastPred{
					slotIdx: slot,
					kind:    k,
					intVal:  lit.I64,
				})
				return true
			}
			if lit.Kind == KindString && (op == OpEq || op == OpNeq) {
				k := colPredDictEq
				if op == OpNeq {
					k = colPredDictNeq
				}
				out = append(out, columnarFastPred{
					slotIdx: slot,
					kind:    k,
					strVal:  lit.Bytes,
				})
				return true
			}
		}
		return false
	}
	if !walk(ce) || len(out) == 0 {
		return nil, false
	}
	return out, true
}

// evalColumnarFastFilterMask evaluates preds directly over batch's typed slices
// and dictionary LUTs, writing passing row indices into dstRows. Returns
// (dstRows, true) when all predicates matched fast-path column types, or
// (nil, false) to fall back to per-row EvalBool.
func columnarRowIsNullOrMissing(col *collections.ProjectedColumnSlice, r int) bool {
	return (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r])
}

func evalColumnarFastFilterMask(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	lutScratch *[]uint8,
	semantics NullSemantics,
) ([]int, bool) {
	n := batch.Rows
	if n == 0 {
		return dstRows[:0], true
	}
	// Verify every predicate matches a direct int64 slice or DictBytes.
	// Nullable columns (Valid/Missing) are supported under SQL null semantics
	// where any comparison with NULL/Missing evaluates to false.
	for i := range preds {
		p := &preds[i]
		if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
			return nil, false
		}
		col := &batch.Columns[p.slotIdx]
		if (col.Valid != nil || col.Missing != nil) && semantics != NullSemanticsSQL {
			return nil, false
		}
		switch p.kind {
		case colPredIntEq, colPredIntNeq, colPredIntLt, colPredIntLte, colPredIntGt, colPredIntGte, colPredIntIn:
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				return nil, false
			}
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictIn:
			if col.Kind != collections.ProjectedColumnString || col.DictBytes == nil || len(col.DictCodes) != n {
				return nil, false
			}
		}
	}

	// Build per-predicate dictionary match LUTs once per part (O(dict_size) instead of O(rows)).
	luts := make([][]uint8, len(preds))
	for i := range preds {
		p := &preds[i]
		if p.kind != colPredDictLike && p.kind != colPredDictMultiLike && p.kind != colPredDictEq && p.kind != colPredDictNeq && p.kind != colPredDictIn {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		dict := col.DictBytes
		var lut []uint8
		if len(preds) == 1 && lutScratch != nil {
			if cap(*lutScratch) < len(dict) {
				*lutScratch = make([]uint8, len(dict))
			} else {
				*lutScratch = (*lutScratch)[:len(dict)]
			}
			lut = *lutScratch
		} else {
			lut = make([]uint8, len(dict))
		}
		// Grep-style contiguous-buffer fast paths over DictArena + DictOffsets:
		// avoids per-entry function calls and scans raw bytes in a single pass.
		hasArena := col.DictArena != nil && len(col.DictOffsets) == len(dict)+1
		if hasArena && p.kind == colPredDictLike && !p.caseInsensitive {
			if p.likeFast == likeFastContains {
				evalDictContainsContiguous(col.DictArena, col.DictOffsets, p.likeNeedle, p.negated, nil, lut)
				luts[i] = lut
				continue
			}
			if p.likeFast == likeFastGeneral && len(p.prefilterLiteral) >= 2 {
				evalDictContainsContiguous(col.DictArena, col.DictOffsets, p.prefilterLiteral, p.negated, func(b []byte) bool {
					return matchSQLLike(b, p.likePattern, false)
				}, lut)
				luts[i] = lut
				continue
			}
		}
		if hasArena && p.kind == colPredDictMultiLike {
			evalDictMultiLikeContiguous(col.DictArena, col.DictOffsets, p.acNeedles, p.ac, p.negated, lut)
			luts[i] = lut
			continue
		}
		for code, b := range dict {
			var m bool
			switch p.kind {
			case colPredDictEq:
				m = bytes.Equal(b, p.strVal)
			case colPredDictNeq:
				m = !bytes.Equal(b, p.strVal)
			case colPredDictIn:
				_, m = p.strSet[string(b)]
				if p.negated {
					m = !m
				}
			case colPredDictMultiLike:
				for _, needle := range p.acNeedles {
					if bytes.Contains(b, needle) {
						m = true
						break
					}
				}
				if p.negated {
					m = !m
				}
			case colPredDictLike:
				if p.caseInsensitive {
					m = matchSQLLike(b, p.likePattern, true)
				} else {
					switch p.likeFast {
					case likeFastMatchAll:
						m = true
					case likeFastExact:
						m = bytes.Equal(b, p.likeNeedle)
					case likeFastPrefix:
						m = bytes.HasPrefix(b, p.likeNeedle)
					case likeFastSuffix:
						m = bytes.HasSuffix(b, p.likeNeedle)
					case likeFastContains:
						m = bytes.Contains(b, p.likeNeedle)
					default:
						m = matchSQLLike(b, p.likePattern, false)
					}
				}
				if p.negated {
					m = !m
				}
			}
			if m {
				lut[code] = 1
			} else {
				lut[code] = 0
			}
		}
		luts[i] = lut
	}

	out := dstRows[:0]
	vis := batch.Visible
	// Evaluate first predicate to seed surviving rows, then refine by remaining predicates.
	p0 := &preds[0]
	col0 := &batch.Columns[p0.slotIdx]
	nullable0 := col0.Valid != nil || col0.Missing != nil
	switch p0.kind {
	case colPredIntEq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] == v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] == v {
					out = append(out, r)
				}
			}
		}
	case colPredIntNeq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] != v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] != v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] < v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] < v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] <= v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] <= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] > v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] > v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && vals[r] >= v {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] >= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntIn:
		set, neg, vals := p0.intSet, p0.negated, col0.Int64s
		for r := 0; r < n; r++ {
			if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
				continue
			}
			_, ok := set[vals[r]]
			if ok != neg {
				out = append(out, r)
			}
		}
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictIn:
		codes, lut := col0.DictCodes, luts[0]
		lutLen := int64(len(lut))
		if !nullable0 {
			for r := 0; r < n; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				c := codes[r]
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(col0, r) {
					continue
				}
				c := codes[r]
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		}
	}

	// Refine surviving rows by remaining conjuncts in-place.
	for pi := 1; pi < len(preds) && len(out) > 0; pi++ {
		p := &preds[pi]
		col := &batch.Columns[p.slotIdx]
		nullable := col.Valid != nil || col.Missing != nil
		w := 0
		switch p.kind {
		case colPredIntEq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] == v {
					out[w] = r
					w++
				}
			}
		case colPredIntNeq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] != v {
					out[w] = r
					w++
				}
			}
		case colPredIntLt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] < v {
					out[w] = r
					w++
				}
			}
		case colPredIntLte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] <= v {
					out[w] = r
					w++
				}
			}
		case colPredIntGt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] > v {
					out[w] = r
					w++
				}
			}
		case colPredIntGte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] >= v {
					out[w] = r
					w++
				}
			}
		case colPredIntIn:
			set, neg, vals := p.intSet, p.negated, col.Int64s
			for _, r := range out {
				if nullable && columnarRowIsNullOrMissing(col, r) {
					continue
				}
				_, ok := set[vals[r]]
				if ok != neg {
					out[w] = r
					w++
				}
			}
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictIn:
			codes, lut := col.DictCodes, luts[pi]
			lutLen := int64(len(lut))
			for _, r := range out {
				if nullable && columnarRowIsNullOrMissing(col, r) {
					continue
				}
				c := codes[r]
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out[w] = r
					w++
				}
			}
		}
		out = out[:w]
	}

	return out, true
}
