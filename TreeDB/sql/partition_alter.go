package sql

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func isPartitionAlterStmt(stmt *AlterTableStmt) bool {
	if stmt == nil || len(stmt.Actions) == 0 {
		return false
	}
	k := stmt.Actions[0].Kind
	return k == AlterActionAttachPartition || k == AlterActionDetachPartition
}

func (p *parser) parseAlterTablePartition(tbl string, ifExists bool) (*AlterTableStmt, error) {
	isAttach := p.isIdentWord("ATTACH")
	p.advance() // consume ATTACH or DETACH
	if p.cur.Kind != TokPartition {
		verb := "DETACH"
		if isAttach {
			verb = "ATTACH"
		}
		return nil, fmt.Errorf("%w: expected PARTITION after %s at offset %d", ErrSyntax, verb, p.cur.Pos)
	}
	p.advance() // consume PARTITION
	child, err := p.parseTableName()
	if err != nil {
		return nil, err
	}

	var act AlterTableAction
	if isAttach {
		bound, err := p.parsePartitionBoundSpec()
		if err != nil {
			return nil, err
		}
		if p.cur.Kind == TokComma {
			return nil, fmt.Errorf("%w: ALTER TABLE ATTACH PARTITION cannot be combined with other actions", ErrUnsupportedSQL)
		}
		act = AlterTableAction{
			Kind:           AlterActionAttachPartition,
			PartitionName:  child,
			PartitionBound: &bound,
		}
	} else {
		var concurrently, finalize bool
		if p.isIdentWord("CONCURRENTLY") {
			p.advance()
			concurrently = true
		} else if p.isIdentWord("FINALIZE") {
			p.advance()
			finalize = true
		}
		if p.cur.Kind == TokComma {
			return nil, fmt.Errorf("%w: ALTER TABLE DETACH PARTITION cannot be combined with other actions", ErrUnsupportedSQL)
		}
		act = AlterTableAction{
			Kind:               AlterActionDetachPartition,
			PartitionName:      child,
			DetachConcurrently: concurrently,
			DetachFinalize:     finalize,
		}
	}

	if p.maxParamIdx > 0 {
		return nil, fmt.Errorf("%w: ALTER TABLE cannot contain parameters", ErrUnsupportedSQL)
	}
	return &AlterTableStmt{
		Table:    tbl,
		IfExists: ifExists,
		Actions:  []AlterTableAction{act},
	}, nil
}

func execAlterTablePartition(ctx context.Context, mgr *collections.CollectionManager, stmt *AlterTableStmt) error {
	if len(stmt.Actions) != 1 {
		return fmt.Errorf("%w: partition ALTER TABLE action cannot be combined with other actions", ErrUnsupportedSQL)
	}
	act := stmt.Actions[0]
	switch act.Kind {
	case AlterActionAttachPartition:
		return execAlterTableAttachPartition(ctx, mgr, stmt.Table, stmt.IfExists, act)
	case AlterActionDetachPartition:
		return execAlterTableDetachPartition(ctx, mgr, stmt.Table, stmt.IfExists, act)
	default:
		return fmt.Errorf("%w: unsupported partition ALTER TABLE action", ErrUnsupportedSQL)
	}
}

func acquirePartitionAlterLocks(ctx context.Context, mgr *collections.CollectionManager, parent, child string) (func(), error) {
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return nil, err
	}
	var unlocks []func()
	unlockAll := func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
		unlockBarrier()
	}
	// Lock parent and child in deterministic sorted order to prevent deadlocks.
	first, second := parent, child
	if second < first {
		first, second = second, first
	}
	u1, err := acquireTableWriteLock(ctx, mgr, first)
	if err != nil {
		unlockAll()
		return nil, err
	}
	unlocks = append(unlocks, u1)
	if second != first {
		u2, err := acquireTableWriteLock(ctx, mgr, second)
		if err != nil {
			unlockAll()
			return nil, err
		}
		unlocks = append(unlocks, u2)
	}
	uPart, err := acquireTableWriteLock(ctx, mgr, reservedPartitionsCollection)
	if err != nil {
		unlockAll()
		return nil, err
	}
	unlocks = append(unlocks, uPart)
	return unlockAll, nil
}

func checkPartitionAlterRLS(ctx context.Context, table string, col *collections.Collection) error {
	policy := col.RLSPolicy()
	if !policy.Enabled {
		return nil
	}
	p, ok := collections.PrincipalFromContext(ctx)
	if !ok {
		return collections.ErrRLSMissingPrincipal
	}
	if !p.AllowBypass {
		return fmt.Errorf("%w: ALTER TABLE on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, table)
	}
	return nil
}

func collectAttachLockTargets(partCol *collections.Collection, parentName, childName string, isDefault bool) ([]string, error) {
	set := map[string]struct{}{
		parentName: {},
		childName:  {},
	}
	if partCol != nil {
		childSubtree, err := collectPartitionSubtreeTables(partCol, childName)
		if err != nil {
			return nil, err
		}
		for _, t := range childSubtree {
			set[t] = struct{}{}
		}
		if !isDefault {
			parentRec, ok, err := readPartitionMetaFromCol(partCol, parentName)
			if err != nil {
				return nil, err
			}
			if ok && parentRec != nil {
				for _, sib := range parentRec.Children {
					if sib.Bound.IsDefault {
						defSubtree, err := collectPartitionSubtreeTables(partCol, sib.Name)
						if err != nil {
							return nil, err
						}
						for _, t := range defSubtree {
							set[t] = struct{}{}
						}
						break
					}
				}
			}
		}
	}
	targets := make([]string, 0, len(set))
	for t := range set {
		targets = append(targets, t)
	}
	slices.Sort(targets)
	return targets, nil
}

func acquirePartitionAttachLocks(ctx context.Context, mgr *collections.CollectionManager, parentName, childName string, isDefault bool) (func(), error) {
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return nil, err
	}
	for {
		// Discover all tables that will be mutated or scanned (parent, child subtree,
		// and any existing DEFAULT partition subtree) without holding table locks.
		uPartDiscover, err := acquireTableWriteLock(ctx, mgr, reservedPartitionsCollection)
		if err != nil {
			unlockBarrier()
			return nil, err
		}
		var partCol *collections.Collection
		if c, openErr := mgr.OpenCollection(reservedPartitionsCollection); openErr == nil {
			partCol = c
		} else if !errors.Is(openErr, collections.ErrCollectionNotFound) {
			uPartDiscover()
			unlockBarrier()
			return nil, openErr
		}
		targets, err := collectAttachLockTargets(partCol, parentName, childName, isDefault)
		uPartDiscover()
		if err != nil {
			unlockBarrier()
			return nil, err
		}

		// Acquire write locks on all targets in deterministic sorted order, then lock
		// the partition catalog.
		var unlocks []func()
		releaseRound := func() {
			for i := len(unlocks) - 1; i >= 0; i-- {
				unlocks[i]()
			}
		}
		lockErr := error(nil)
		for _, t := range targets {
			u, err := acquireTableWriteLock(ctx, mgr, t)
			if err != nil {
				lockErr = err
				break
			}
			unlocks = append(unlocks, u)
		}
		if lockErr != nil {
			releaseRound()
			unlockBarrier()
			return nil, lockErr
		}
		uPart, err := acquireTableWriteLock(ctx, mgr, reservedPartitionsCollection)
		if err != nil {
			releaseRound()
			unlockBarrier()
			return nil, err
		}
		unlocks = append(unlocks, uPart)

		// Verify the set of lock targets did not change while acquiring table locks.
		var verifyCol *collections.Collection
		if c, openErr := mgr.OpenCollection(reservedPartitionsCollection); openErr == nil {
			verifyCol = c
		} else if !errors.Is(openErr, collections.ErrCollectionNotFound) {
			releaseRound()
			unlockBarrier()
			return nil, openErr
		}
		verified, err := collectAttachLockTargets(verifyCol, parentName, childName, isDefault)
		if err != nil {
			releaseRound()
			unlockBarrier()
			return nil, err
		}
		if slices.Equal(targets, verified) {
			return func() {
				releaseRound()
				unlockBarrier()
			}, nil
		}
		releaseRound()
	}
}

func execAlterTableAttachPartition(ctx context.Context, mgr *collections.CollectionManager, parentName string, ifExists bool, act AlterTableAction) error {
	childName := act.PartitionName
	if childName == "" || act.PartitionBound == nil {
		return fmt.Errorf("%w: invalid ATTACH PARTITION specification", ErrSyntax)
	}
	if isReservedInternalCollection(childName) {
		return fmt.Errorf("treedb/sql: cannot alter reserved collection %q", childName)
	}

	unlock, err := acquirePartitionAttachLocks(ctx, mgr, parentName, childName, act.PartitionBound.IsDefault)
	if err != nil {
		return err
	}
	defer unlock()

	parentCol, err := mgr.OpenCollection(parentName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if ifExists {
				return nil
			}
			return &pgUndefinedRelationError{name: parentName}
		}
		return err
	}
	if err := checkPartitionAlterRLS(ctx, parentName, parentCol); err != nil {
		return err
	}

	partCol, err := openOrCreatePartitionsCollection(mgr)
	if err != nil {
		return err
	}
	parentRec, ok, err := readPartitionMetaFromCol(partCol, parentName)
	if err != nil {
		return err
	}
	if !ok || parentRec == nil || parentRec.Spec == nil {
		return partErr("42809", "%q is not partitioned", parentName)
	}

	parentMeta := parentCol.Meta()
	if parentMeta.Options.RowSchema == nil {
		return fmt.Errorf("%w: ATTACH PARTITION requires a parent table with a strict row schema", ErrUnsupportedSQL)
	}

	if childName == parentName {
		return partErr("42P16", "cannot attach table %q as a partition of itself", childName)
	}

	childCol, err := mgr.OpenCollection(childName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return &pgUndefinedRelationError{name: childName}
		}
		return err
	}
	if err := checkPartitionAlterRLS(ctx, childName, childCol); err != nil {
		return err
	}

	childMeta := childCol.Meta()
	if childMeta.Options.RowSchema == nil {
		return fmt.Errorf("%w: ATTACH PARTITION requires a child table with a strict row schema", ErrUnsupportedSQL)
	}

	childRec, _, err := readPartitionMetaFromCol(partCol, childName)
	if err != nil {
		return err
	}
	if childRec != nil && childRec.Parent != "" {
		return partErr("42P17", "table %q is already a partition of %q", childName, childRec.Parent)
	}

	// Prevent circular partition hierarchies when attaching a partitioned table as a sub-partition.
	for anc := parentRec.Parent; anc != ""; {
		if anc == childName {
			return partErr("42P17", "circular partition hierarchy: %q is an ancestor of %q", childName, parentName)
		}
		ancRec, ancOK, ancErr := readPartitionMetaFromCol(partCol, anc)
		if ancErr != nil {
			return ancErr
		}
		if !ancOK || ancRec == nil {
			break
		}
		anc = ancRec.Parent
	}

	if err := validateAttachChildSchema(parentName, parentMeta, childName, childMeta); err != nil {
		return err
	}

	normBound, err := normalizeAndValidatePartitionBound(childName, parentRec.Spec, parentMeta, *act.PartitionBound, parentRec.Children, false)
	if err != nil {
		return err
	}

	colTypes, err := partitionKeyColumnTypes(parentRec.Spec, parentMeta)
	if err != nil {
		return err
	}

	// Validate all existing rows in child (and any descendant sub-partitions) satisfy normBound.
	if err := validateTableHierarchyRowsForAttach(ctx, mgr, partCol, childName, parentRec.Spec, normBound, parentRec.Children, colTypes); err != nil {
		return err
	}

	// If parent is itself a partition (sub-partitioning), validate existing rows in child
	// against every ancestor's partition bound up to the root partitioned table.
	for curRec := parentRec; curRec.Parent != "" && curRec.Bound != nil; {
		ancCol, ancOpenErr := mgr.OpenCollection(curRec.Parent)
		if ancOpenErr != nil {
			return ancOpenErr
		}
		ancRec, ancOK, ancErr := readPartitionMetaFromCol(partCol, curRec.Parent)
		if ancErr != nil {
			return ancErr
		}
		if !ancOK || ancRec == nil || ancRec.Spec == nil {
			break
		}
		ancColTypes, ancTypeErr := partitionKeyColumnTypes(ancRec.Spec, ancCol.Meta())
		if ancTypeErr != nil {
			return ancTypeErr
		}
		if err := validateTableHierarchyRowsForAttach(ctx, mgr, partCol, childName, ancRec.Spec, *curRec.Bound, ancRec.Children, ancColTypes); err != nil {
			return err
		}
		curRec = ancRec
	}

	// If parent has a DEFAULT partition and we are attaching a non-default partition,
	// ensure no existing row in the DEFAULT partition now falls into normBound.
	if !normBound.IsDefault {
		for _, sib := range parentRec.Children {
			if sib.Bound.IsDefault {
				if err := validateDefaultPartitionNoConflict(ctx, mgr, partCol, sib.Name, parentRec.Spec, normBound, colTypes); err != nil {
					return err
				}
				break
			}
		}
	}

	// Persist catalog update: add child to parent's Children and set child's Parent/Bound.
	prevChildren := append([]PartitionChildEntry(nil), parentRec.Children...)
	parentRec.Children = append(parentRec.Children, PartitionChildEntry{Name: childName, Bound: normBound})
	if err := writePartitionMetaToCol(partCol, parentRec); err != nil {
		return err
	}

	if childRec == nil {
		childRec = &TablePartitionMeta{Table: childName}
	}
	boundCopy := normBound
	childRec.Parent = parentName
	childRec.Bound = &boundCopy
	if err := writePartitionMetaToCol(partCol, childRec); err != nil {
		parentRec.Children = prevChildren
		_ = writePartitionMetaToCol(partCol, parentRec)
		return err
	}
	return nil
}

func execAlterTableDetachPartition(ctx context.Context, mgr *collections.CollectionManager, parentName string, ifExists bool, act AlterTableAction) error {
	childName := act.PartitionName
	if childName == "" {
		return fmt.Errorf("%w: invalid DETACH PARTITION specification", ErrSyntax)
	}
	if isReservedInternalCollection(childName) {
		return fmt.Errorf("treedb/sql: cannot alter reserved collection %q", childName)
	}

	unlock, err := acquirePartitionAlterLocks(ctx, mgr, parentName, childName)
	if err != nil {
		return err
	}
	defer unlock()

	parentCol, err := mgr.OpenCollection(parentName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if ifExists {
				return nil
			}
			return &pgUndefinedRelationError{name: parentName}
		}
		return err
	}
	if err := checkPartitionAlterRLS(ctx, parentName, parentCol); err != nil {
		return err
	}

	partCol, err := mgr.OpenCollection(reservedPartitionsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return partErr("42809", "%q is not partitioned", parentName)
		}
		return err
	}
	parentRec, ok, err := readPartitionMetaFromCol(partCol, parentName)
	if err != nil {
		return err
	}
	if !ok || parentRec == nil || parentRec.Spec == nil {
		return partErr("42809", "%q is not partitioned", parentName)
	}

	childCol, err := mgr.OpenCollection(childName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return &pgUndefinedRelationError{name: childName}
		}
		return err
	}
	if err := checkPartitionAlterRLS(ctx, childName, childCol); err != nil {
		return err
	}

	childIdx := -1
	for i, c := range parentRec.Children {
		if c.Name == childName {
			childIdx = i
			break
		}
	}
	if childIdx < 0 {
		return partErr("42809", "relation %q is not a partition of relation %q", childName, parentName)
	}

	prevChildren := append([]PartitionChildEntry(nil), parentRec.Children...)
	parentRec.Children = append(parentRec.Children[:childIdx], parentRec.Children[childIdx+1:]...)
	if err := writePartitionMetaToCol(partCol, parentRec); err != nil {
		return err
	}

	childRec, childOK, err := readPartitionMetaFromCol(partCol, childName)
	if err != nil {
		parentRec.Children = prevChildren
		_ = writePartitionMetaToCol(partCol, parentRec)
		return err
	}
	if childOK && childRec != nil {
		childRec.Parent = ""
		childRec.Bound = nil
		if childRec.Spec == nil && len(childRec.Children) == 0 {
			if err := partCol.Delete([]byte(childName)); err != nil {
				parentRec.Children = prevChildren
				_ = writePartitionMetaToCol(partCol, parentRec)
				return err
			}
		} else {
			if err := writePartitionMetaToCol(partCol, childRec); err != nil {
				parentRec.Children = prevChildren
				_ = writePartitionMetaToCol(partCol, parentRec)
				return err
			}
		}
	}
	return nil
}

func extractVectorDimsByCol(meta collections.CollectionMeta) map[string]int {
	dims := make(map[string]int)
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil {
		for _, f := range layout.Fields {
			if f.VectorDims > 0 {
				if f.Name != "" {
					dims[f.Name] = f.VectorDims
				}
				if f.Path != "" {
					dims[f.Path] = f.VectorDims
				}
			}
		}
	}
	if meta.Options.ColumnSidecars != nil {
		for _, c := range meta.Options.ColumnSidecars.Columns {
			if c.VectorDims > 0 {
				if c.Name != "" {
					dims[c.Name] = c.VectorDims
				}
				if c.Path != "" {
					dims[c.Path] = c.VectorDims
				}
			}
		}
	}
	return dims
}

func normalizeCheckExpr(expr string) string {
	s := strings.TrimSpace(expr)
	var b strings.Builder
	b.Grow(len(s))
	var quote byte
	inSpace := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if quote != 0 {
			b.WriteByte(ch)
			if ch == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					b.WriteByte(s[i])
				} else {
					quote = 0
				}
			}
			continue
		}
		if ch == '\'' || ch == '"' {
			if inSpace {
				b.WriteByte(' ')
				inSpace = false
			}
			quote = ch
			b.WriteByte(ch)
			continue
		}
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			if b.Len() > 0 {
				inSpace = true
			}
			continue
		}
		if inSpace {
			b.WriteByte(' ')
			inSpace = false
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func normalizeFKAction(action string) string {
	a := strings.ToUpper(strings.Join(strings.Fields(strings.TrimSpace(action)), " "))
	if a == "" {
		return "NO ACTION"
	}
	return a
}

func foreignKeyMatches(a, b collections.RowForeignKeyConstraint) bool {
	return a.RefTable == b.RefTable &&
		slices.Equal(a.Columns, b.Columns) &&
		slices.Equal(a.RefColumns, b.RefColumns) &&
		normalizeFKAction(a.OnDelete) == normalizeFKAction(b.OnDelete) &&
		normalizeFKAction(a.OnUpdate) == normalizeFKAction(b.OnUpdate) &&
		a.Deferrable == b.Deferrable &&
		a.InitiallyDeferred == b.InitiallyDeferred
}

func validateAttachChildSchema(parentName string, parentMeta collections.CollectionMeta, childName string, childMeta collections.CollectionMeta) error {
	parentCols := parentMeta.Options.RowSchema.Columns
	childCols := childMeta.Options.RowSchema.Columns

	childByName := make(map[string]collections.RowColumnDef, len(childCols))
	for _, c := range childCols {
		childByName[c.Name] = c
	}
	parentHasPK := false
	for _, pc := range parentCols {
		if pc.PrimaryKey {
			parentHasPK = true
			break
		}
	}
	parentByName := make(map[string]struct{}, len(parentCols))
	parentVecDims := extractVectorDimsByCol(parentMeta)
	childVecDims := extractVectorDimsByCol(childMeta)

	for _, pc := range parentCols {
		parentByName[pc.Name] = struct{}{}
		cc, ok := childByName[pc.Name]
		if !ok {
			return partErr("42804", "table %q to be attached is missing column %q", childName, pc.Name)
		}
		if cc.Type != pc.Type || !strings.EqualFold(cc.ArrayElementType, pc.ArrayElementType) {
			ccType := rowColTypeToSQL[cc.Type]
			if cc.ArrayElementType != "" {
				ccType = cc.ArrayElementType + "[]"
			}
			pcType := rowColTypeToSQL[pc.Type]
			if pc.ArrayElementType != "" {
				pcType = pc.ArrayElementType + "[]"
			}
			return partErr("42804", "child table %q column %q has type %s, expected %s",
				childName, pc.Name, ccType, pcType)
		}
		if !pc.Nullable && cc.Nullable {
			return partErr("42804", "column %q in child table %q must be marked NOT NULL", pc.Name, childName)
		}
		if pc.PrimaryKey && !cc.PrimaryKey {
			return partErr("42804", "child table %q must have PRIMARY KEY on column %q to match parent table %q", childName, pc.Name, parentName)
		}
		if parentHasPK && !pc.PrimaryKey && cc.PrimaryKey {
			return partErr("42804", "child table %q has PRIMARY KEY on column %q which does not match parent table %q", childName, pc.Name, parentName)
		}
		if pc.Type == collections.RowColFloat32Vector && parentVecDims[pc.Name] != childVecDims[pc.Name] {
			return partErr("42804", "child table %q column %q has vector dimension %d, expected %d",
				childName, pc.Name, childVecDims[pc.Name], parentVecDims[pc.Name])
		}
	}
	for _, cc := range childCols {
		if _, ok := parentByName[cc.Name]; !ok {
			return partErr("42804", "child table %q contains column %q not in parent table %q", childName, cc.Name, parentName)
		}
	}
	if len(parentMeta.Options.RowSchema.CheckConstraints) > 0 {
		childChecks := make(map[string]struct{}, len(childMeta.Options.RowSchema.CheckConstraints))
		for _, cc := range childMeta.Options.RowSchema.CheckConstraints {
			childChecks[normalizeCheckExpr(cc.Expr)] = struct{}{}
		}
		for _, pc := range parentMeta.Options.RowSchema.CheckConstraints {
			if _, ok := childChecks[normalizeCheckExpr(pc.Expr)]; !ok {
				return partErr("23514", "child table %q is missing check constraint %q (%s)", childName, pc.Name, pc.Expr)
			}
		}
	}
	if len(parentMeta.Options.RowSchema.ForeignKeys) > 0 {
		childFKs := childMeta.Options.RowSchema.ForeignKeys
		for _, pfk := range parentMeta.Options.RowSchema.ForeignKeys {
			matched := false
			for _, cfk := range childFKs {
				if foreignKeyMatches(pfk, cfk) {
					matched = true
					break
				}
			}
			if !matched {
				return partErr("23503", "child table %q is missing foreign key constraint %q referencing %q", childName, pfk.Name, pfk.RefTable)
			}
		}
	}
	return nil
}

func collectPartitionSubtreeTables(partCol *collections.Collection, root string) ([]string, error) {
	seen := map[string]struct{}{root: {}}
	queue := []string{root}
	var out []string
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		out = append(out, cur)
		rec, ok, err := readPartitionMetaFromCol(partCol, cur)
		if err != nil {
			return nil, err
		}
		if ok && rec != nil {
			for _, c := range rec.Children {
				if _, dup := seen[c.Name]; !dup {
					seen[c.Name] = struct{}{}
					queue = append(queue, c.Name)
				}
			}
		}
	}
	return out, nil
}

func scanPartitionKeyTuples(ctx context.Context, mgr *collections.CollectionManager, table string, spec *PartitionSpec, colTypes []collections.RowColumnType) ([][]PartitionBoundDatum, error) {
	col, err := mgr.OpenCollection(table)
	if err != nil {
		return nil, err
	}
	if err := checkPartitionAlterRLS(ctx, table, col); err != nil {
		return nil, err
	}
	postProj := make([]query.NamedExpr, len(spec.Columns))
	for i, c := range spec.Columns {
		postProj[i] = query.NamedExpr{Name: c, Expr: query.Field(c)}
	}
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: table,
		PostProject:    postProj,
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		return nil, err
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		return nil, err
	}
	tuples := make([][]PartitionBoundDatum, len(res.Rows))
	for rIdx, r := range res.Rows {
		tup := make([]PartitionBoundDatum, len(colTypes))
		for cIdx, ct := range colTypes {
			tup[cIdx] = queryValueToPartitionBoundDatum(r.Values[cIdx], ct)
		}
		tuples[rIdx] = tup
	}
	return tuples, nil
}

func validateTableHierarchyRowsForAttach(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partCol *collections.Collection,
	childName string,
	parentSpec *PartitionSpec,
	normBound PartitionBoundSpec,
	existingSiblings []PartitionChildEntry,
	colTypes []collections.RowColumnType,
) error {
	tables, err := collectPartitionSubtreeTables(partCol, childName)
	if err != nil {
		return err
	}
	for _, tbl := range tables {
		tuples, err := scanPartitionKeyTuples(ctx, mgr, tbl, parentSpec, colTypes)
		if err != nil {
			return err
		}
		for _, tup := range tuples {
			if !rowSatisfiesPartitionBound(tup, parentSpec, normBound, existingSiblings, colTypes) {
				return partErr("23514", "partition constraint for table %q is violated by some row", childName)
			}
		}
	}
	return nil
}

func validateDefaultPartitionNoConflict(
	ctx context.Context,
	mgr *collections.CollectionManager,
	partCol *collections.Collection,
	defaultName string,
	parentSpec *PartitionSpec,
	newBound PartitionBoundSpec,
	colTypes []collections.RowColumnType,
) error {
	tables, err := collectPartitionSubtreeTables(partCol, defaultName)
	if err != nil {
		return err
	}
	for _, tbl := range tables {
		tuples, err := scanPartitionKeyTuples(ctx, mgr, tbl, parentSpec, colTypes)
		if err != nil {
			return err
		}
		for _, tup := range tuples {
			if rowMatchesNonDefaultBound(tup, parentSpec, newBound, colTypes) {
				return partErr("23514", "updated partition constraint for default partition %q would be violated by some row", defaultName)
			}
		}
	}
	return nil
}

func rowSatisfiesPartitionBound(
	tup []PartitionBoundDatum,
	parentSpec *PartitionSpec,
	bound PartitionBoundSpec,
	existingSiblings []PartitionChildEntry,
	colTypes []collections.RowColumnType,
) bool {
	if bound.IsDefault {
		for _, sib := range existingSiblings {
			if sib.Bound.IsDefault {
				continue
			}
			if rowMatchesNonDefaultBound(tup, parentSpec, sib.Bound, colTypes) {
				return false
			}
		}
		return true
	}
	return rowMatchesNonDefaultBound(tup, parentSpec, bound, colTypes)
}

func rowMatchesNonDefaultBound(
	tup []PartitionBoundDatum,
	parentSpec *PartitionSpec,
	bound PartitionBoundSpec,
	colTypes []collections.RowColumnType,
) bool {
	switch parentSpec.Strategy {
	case PartitionStrategyRange:
		for _, d := range tup {
			if d.Kind == PartitionBoundNull {
				return false
			}
		}
		return compareRangeTuples(tup, bound.From, colTypes) >= 0 && compareRangeTuples(tup, bound.To, colTypes) < 0
	case PartitionStrategyList:
		if len(tup) == 0 {
			return false
		}
		for _, v := range bound.ListValues {
			if comparePartitionDatum(tup[0], v, colTypes[0]) == 0 {
				return true
			}
		}
		return false
	case PartitionStrategyHash:
		if bound.Modulus <= 0 {
			return false
		}
		h := hashPartitionKeyTuple(tup, colTypes)
		return int64(h%uint64(bound.Modulus)) == bound.Remainder
	default:
		return false
	}
}

func queryValueToPartitionBoundDatum(v query.Value, colType collections.RowColumnType) PartitionBoundDatum {
	if v.IsNullOrMissing() {
		return PartitionBoundDatum{Kind: PartitionBoundNull}
	}
	switch colType {
	case collections.RowColInt64:
		if v.Kind == query.KindInt64 {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "INT", IntVal: v.I64}
		}
		if v.Kind == query.KindUint64 {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "INT", IntVal: int64(v.U64)}
		}
		if f, ok := v.AsFloat64(); ok {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "INT", IntVal: int64(f)}
		}
	case collections.RowColUint64:
		if v.Kind == query.KindUint64 {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "UINT", UintVal: v.U64}
		}
		if v.Kind == query.KindInt64 && v.I64 >= 0 {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "UINT", UintVal: uint64(v.I64)}
		}
	case collections.RowColFloat64:
		if f, ok := v.AsFloat64(); ok {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "FLOAT", FloatVal: f}
		}
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "BOOL", BoolVal: v.Bool}
		}
	case collections.RowColBytes:
		if v.Kind == query.KindBytes {
			return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: string(v.Bytes)}
		}
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: v.AsString()}
	default:
		return PartitionBoundDatum{Kind: PartitionBoundValue, ValueType: "STRING", StrVal: v.AsString()}
	}
	return PartitionBoundDatum{Kind: PartitionBoundNull}
}

func hashPartitionKeyTuple(tup []PartitionBoundDatum, colTypes []collections.RowColumnType) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	for i, d := range tup {
		if d.Kind == PartitionBoundNull {
			_, _ = h.Write([]byte{0x00})
			continue
		}
		_, _ = h.Write([]byte{0x01})
		switch colTypes[i] {
		case collections.RowColInt64:
			binary.LittleEndian.PutUint64(buf[:], uint64(d.IntVal))
			_, _ = h.Write(buf[:])
		case collections.RowColUint64:
			binary.LittleEndian.PutUint64(buf[:], d.UintVal)
			_, _ = h.Write(buf[:])
		case collections.RowColFloat64:
			f := d.FloatVal
			if f == 0 {
				f = 0 // normalize -0.0 to +0.0
			}
			binary.LittleEndian.PutUint64(buf[:], math.Float64bits(f))
			_, _ = h.Write(buf[:])
		case collections.RowColBool:
			if d.BoolVal {
				_, _ = h.Write([]byte{1})
			} else {
				_, _ = h.Write([]byte{0})
			}
		default:
			binary.LittleEndian.PutUint64(buf[:], uint64(len(d.StrVal)))
			_, _ = h.Write(buf[:])
			_, _ = h.Write([]byte(d.StrVal))
		}
	}
	return h.Sum64()
}
