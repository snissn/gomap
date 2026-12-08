package sql

import (
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// Qualified star (`alias.*`, `table.*`, `schema.table.*`) support.
//
// The parser represents a qualified star as a SelectItem with Star == true and
// Expr set to an *IdentExpr holding the qualifier parts (e.g. ["t1"] or
// ["s", "t"]). A bare `*` keeps Expr == nil. Qualified stars always force the
// extended executor (see selectExprsNeedExtended), where evalSelect expands
// them into explicit per-column projections before any other SELECT-list
// processing.

// starQualifier reports the normalized qualifier of a qualified-star select
// item. A leading "public." schema is dropped to mirror parseTableName.
func starQualifier(item SelectItem) (string, bool) {
	if !item.Star || item.Expr == nil {
		return "", false
	}
	id, ok := item.Expr.(*IdentExpr)
	if !ok || len(id.Parts) == 0 {
		return "", false
	}
	parts := id.Parts
	if len(parts) == 2 && strings.EqualFold(parts[0], "public") {
		parts = parts[1:]
	}
	return strings.Join(parts, "."), true
}

// sourceMatchesStarQualifier reports whether a FROM/JOIN source with the given
// alias and table name is referenced by qualifier q.
func sourceMatchesStarQualifier(q, alias, table string) bool {
	eff := alias
	if eff == "" {
		eff = table
	}
	if eff == "" {
		return false
	}
	if q == eff {
		return true
	}
	if table != "" && strings.Contains(table, ".") && (alias == "" || alias == table || alias == bareTableQualifier(table)) {
		return q == table || q == bareTableQualifier(table)
	}
	return false
}

// selectHasQualifiedStar reports whether any SELECT item is a qualified star.
func selectHasQualifiedStar(sel *SelectStmt) bool {
	if sel == nil {
		return false
	}
	for _, item := range sel.Select {
		if _, ok := starQualifier(item); ok {
			return true
		}
	}
	return false
}

// starSourceRefs returns the FROM source followed by every JOIN source of sel,
// in column order, as TableRefs.
func starSourceRefs(sel *SelectStmt) []TableRef {
	refs := []TableRef{sel.From}
	joins := make([]*JoinClause, 0, 1+len(sel.ExtraJoins))
	if sel.Join != nil {
		joins = append(joins, sel.Join)
	}
	joins = append(joins, sel.ExtraJoins...)
	for _, j := range joins {
		refs = append(refs, TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases})
	}
	return refs
}

func starRefNames(ref TableRef) (alias, table string) {
	alias, table = ref.Alias, ref.Name
	if alias == "" && ref.TableFunc != nil {
		alias = strings.ToLower(ref.TableFunc.Name)
	}
	return alias, table
}

// finishQualifiedStarItem validates a SELECT list item whose expression parse
// produced a qualified star and returns the corresponding SelectItem. Only a
// plain top-level `qual.*` (one or two qualifier parts, no alias) is
// supported; everything else fails closed.
func (p *parser) finishQualifiedStarItem(expr Expr, qs *IdentExpr) (SelectItem, error) {
	if id, ok := expr.(*IdentExpr); !ok || id != qs {
		return SelectItem{}, fmt.Errorf("%w: %s.* is only supported as a plain SELECT list item", ErrUnsupportedSQL, strings.Join(qs.Parts, "."))
	}
	if len(qs.Parts) > 2 {
		return SelectItem{}, fmt.Errorf("%w: cross-database reference %s.* is not supported", ErrUnsupportedSQL, strings.Join(qs.Parts, "."))
	}
	if p.cur.Kind == TokAs || p.isBareAlias() {
		return SelectItem{}, fmt.Errorf("%w: column alias on %s.* is not supported", ErrUnsupportedSQL, strings.Join(qs.Parts, "."))
	}
	return SelectItem{Star: true, Expr: qs}, nil
}

// qualifiedStarOrderedColumns statically resolves the output columns of q.*
// within sel. It reports false when the source is unknown or ambiguous.
func qualifiedStarOrderedColumns(sel *SelectStmt, q string, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) ([]string, bool) {
	var cols []string
	found := false
	for _, ref := range starSourceRefs(sel) {
		alias, table := starRefNames(ref)
		if !sourceMatchesStarQualifier(q, alias, table) {
			continue
		}
		if found {
			return nil, false
		}
		found = true
		c, ok := collectOrderedTableRefColumnsSeen(ref, mgr, ctes, seenViews)
		if !ok {
			return nil, false
		}
		cols = c
	}
	return cols, found
}

func missingFromClauseEntryError(q string) error {
	return fmt.Errorf("treedb/sql: missing FROM-clause entry for table %q", q)
}

// starSourceSpan records the contiguous slot range [start, end) contributed
// by one FROM/JOIN source to the evalSelect working table.
type starSourceSpan struct {
	alias, table string
	start, end   int
}

// expandQualifiedStars rewrites every qualified-star item into explicit
// per-column items referencing the matching source's slots. labels maps the
// index of each generated item to its output column name.
func expandQualifiedStars(items []SelectItem, spans []starSourceSpan, src *memTable, outer *outerScope) ([]SelectItem, map[int]string, error) {
	var out []SelectItem
	var labels map[int]string
	for i, item := range items {
		q, ok := starQualifier(item)
		if !ok {
			if out != nil {
				out = append(out, item)
			}
			continue
		}
		if out == nil {
			out = make([]SelectItem, 0, len(items)+len(src.columns))
			out = append(out, items[:i]...)
			labels = make(map[int]string)
		}
		found := false
		for _, sp := range spans {
			if !sourceMatchesStarQualifier(q, sp.alias, sp.table) {
				continue
			}
			if found {
				return nil, nil, fmt.Errorf("treedb/sql: table reference %q is ambiguous", q)
			}
			found = true
			if sp.start < 0 || sp.end > len(src.columns) || sp.start > sp.end {
				return nil, nil, fmt.Errorf("%w: cannot resolve columns for %s.*", ErrUnsupportedSQL, q)
			}
			for colIdx := sp.start; colIdx < sp.end; colIdx++ {
				if src.isHidden(colIdx) {
					continue
				}
				colName := src.columns[colIdx]
				var expr Expr
				if idx, ok := src.colIndex[colName]; ok && idx == colIdx {
					expr = &IdentExpr{Parts: []string{colName}}
				} else if idx, ok := src.colIndex[sp.alias+"."+colName]; ok && sp.alias != "" && idx == colIdx && !strings.Contains(colName, ".") {
					expr = &IdentExpr{Parts: append(strings.Split(sp.alias, "."), colName)}
				} else {
					key := fmt.Sprintf("__src_slot_%d", colIdx)
					for _, taken := src.colIndex[key]; taken; _, taken = src.colIndex[key] {
						key = "_" + key
					}
					src.colIndex[key] = colIdx
					expr = &IdentExpr{Parts: []string{key}}
				}
				labels[len(out)] = colName
				out = append(out, SelectItem{Expr: expr})
			}
		}
		if !found {
			if outer != nil && outer.aliases[q] {
				return nil, nil, fmt.Errorf("%w: %s.* referencing an outer query is not supported", ErrUnsupportedSQL, q)
			}
			for _, sp := range spans {
				if sp.alias != "" && sp.table != "" && sourceMatchesStarQualifier(q, "", sp.table) {
					return nil, nil, fmt.Errorf("treedb/sql: invalid reference to FROM-clause entry for table %q", q)
				}
			}
			return nil, nil, missingFromClauseEntryError(q)
		}
	}
	if out == nil {
		return items, nil, nil
	}
	return out, labels, nil
}
