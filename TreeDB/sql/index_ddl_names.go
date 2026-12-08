package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
)

// pgMaxIdentLen is PostgreSQL's NAMEDATALEN-1 identifier byte limit.
const pgMaxIdentLen = 63

// parseDropIndex parses the remainder of DROP INDEX (INDEX is current):
//
//	DROP INDEX [IF EXISTS] name ON table                       (TreeDB form)
//	DROP INDEX [CONCURRENTLY] [IF EXISTS] name [, ...] [CASCADE | RESTRICT]
func (p *parser) parseDropIndex() (*DropIndexStmt, error) {
	p.advance() // consume INDEX
	stmt := &DropIndexStmt{}
	if p.isIdentWord("CONCURRENTLY") {
		p.advance()
		stmt.Concurrently = true
	}
	if p.isIdentWord("IF") {
		p.advance()
		if p.cur.Kind != TokExists {
			return nil, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		stmt.IfExists = true
	}
	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.Name = name
	if p.cur.Kind == TokOn {
		if stmt.Concurrently {
			return nil, fmt.Errorf("%w: DROP INDEX CONCURRENTLY ... ON table_name is not supported", ErrUnsupportedSQL)
		}
		p.advance() // consume ON
		tbl, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.Table = tbl
		return stmt, nil
	}
	for p.cur.Kind == TokComma {
		p.advance()
		extra, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.ExtraNames = append(stmt.ExtraNames, extra)
	}
	if p.isIdentWord("CASCADE") {
		p.advance()
		stmt.Cascade = true
	} else if p.isIdentWord("RESTRICT") {
		p.advance()
	}
	if stmt.Concurrently && len(stmt.ExtraNames) > 0 {
		return nil, fmt.Errorf("%w: DROP INDEX CONCURRENTLY does not support dropping multiple objects", ErrUnsupportedSQL)
	}
	if stmt.Concurrently && stmt.Cascade {
		return nil, fmt.Errorf("%w: DROP INDEX CONCURRENTLY does not support CASCADE", ErrUnsupportedSQL)
	}
	return stmt, nil
}

// pgClipName clips s to at most n bytes without splitting a UTF-8 sequence
// (PostgreSQL pg_mbcliplen).
func pgClipName(s string, n int) string {
	if n >= len(s) {
		return s
	}
	if n <= 0 {
		return ""
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// pgMakeObjectName mirrors PostgreSQL's makeObjectName: name1[_name2][_label],
// truncating the longer of name1/name2 until the result fits in 63 bytes.
func pgMakeObjectName(name1, name2, label string) string {
	overhead := 0
	if label != "" {
		overhead += len(label) + 1
	}
	if name2 != "" {
		overhead += 1
	}
	avail := pgMaxIdentLen - overhead
	n1, n2 := len(name1), len(name2)
	for n1+n2 > avail {
		if n1 > n2 {
			n1--
		} else {
			n2--
		}
	}
	var sb strings.Builder
	sb.WriteString(pgClipName(name1, n1))
	if name2 != "" {
		sb.WriteByte('_')
		sb.WriteString(pgClipName(name2, n2))
	}
	if label != "" {
		sb.WriteByte('_')
		sb.WriteString(label)
	}
	return sb.String()
}

// pgIndexNameAddition mirrors ChooseIndexColumnNames + ChooseIndexNameAddition:
// column names (deduplicated with numeric suffixes) joined by '_'.
func pgIndexNameAddition(cols []IndexColumnSpec) string {
	used := make(map[string]struct{}, len(cols))
	var sb strings.Builder
	for _, c := range cols {
		orig := strings.ReplaceAll(c.Column, ".", "_")
		if orig == "" {
			orig = "expr"
		}
		name := orig
		for i := 1; ; i++ {
			if _, dup := used[name]; !dup {
				break
			}
			suffix := strconv.Itoa(i)
			name = pgClipName(orig, pgMaxIdentLen-len(suffix)) + suffix
		}
		used[name] = struct{}{}
		if sb.Len() > 0 {
			sb.WriteByte('_')
		}
		sb.WriteString(name)
		if sb.Len() >= pgMaxIdentLen+1 {
			break
		}
	}
	return sb.String()
}

// pgDefaultIndexName mirrors ChooseIndexName/ChooseRelationName for a plain
// (non-constraint) index: <table>_<cols>_idx, then _idx1, _idx2, ... on
// collision. PostgreSQL uses _idx for CREATE UNIQUE INDEX too (_key is only
// for UNIQUE constraints).
func pgDefaultIndexName(table string, cols []IndexColumnSpec, taken func(string) bool) string {
	name1 := bareTableQualifier(table)
	name2 := pgIndexNameAddition(cols)
	label := "idx"
	for pass := 1; ; pass++ {
		name := pgMakeObjectName(name1, name2, label)
		if !taken(name) {
			return name
		}
		label = "idx" + strconv.Itoa(pass)
	}
}

func addMetaRelationNames(set map[string]struct{}, meta collections.CollectionMeta) {
	set[bareTableQualifier(meta.Name)] = struct{}{}
	for _, idx := range meta.Indexes {
		set[idx.Name] = struct{}{}
	}
	for _, idx := range meta.TextIndexes {
		set[idx.Name] = struct{}{}
	}
	for _, idx := range meta.VectorIndexes {
		set[idx.Name] = struct{}{}
	}
}

// withDefaultIndexName returns stmt unchanged when it is named, otherwise a
// copy carrying the PostgreSQL default name. target is the caller's current
// view of the indexed table (it may include staged in-transaction indexes).
// The parsed statement is never mutated so cached/prepared ASTs re-execute
// with a freshly chosen name.
func withDefaultIndexName(mgr *collections.CollectionManager, stmt *CreateIndexStmt, target collections.CollectionMeta) (*CreateIndexStmt, error) {
	if stmt == nil || stmt.Name != "" {
		return stmt, nil
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	return withDefaultIndexNameFromMetas(metas, stmt, target), nil
}

// withDefaultIndexNameInTx is like withDefaultIndexName but builds the taken
// relation/index name set from the transaction's full staged catalog overlay so
// unnamed indexes created on different tables in the same transaction never
// collide.
func (c *sqlConn) withDefaultIndexNameInTx(stmt *CreateIndexStmt, target collections.CollectionMeta) (*CreateIndexStmt, error) {
	if stmt == nil || stmt.Name != "" {
		return stmt, nil
	}
	metas, err := c.txIndexCatalogMetas()
	if err != nil {
		return nil, err
	}
	return withDefaultIndexNameFromMetas(metas, stmt, target), nil
}

func withDefaultIndexNameFromMetas(metas []collections.CollectionMeta, stmt *CreateIndexStmt, target collections.CollectionMeta) *CreateIndexStmt {
	taken := make(map[string]struct{}, len(metas)*2)
	for _, m := range metas {
		if isReservedInternalCollection(m.Name) {
			continue
		}
		addMetaRelationNames(taken, m)
	}
	addMetaRelationNames(taken, target)
	cp := *stmt
	cp.Name = pgDefaultIndexName(stmt.Table, stmt.Columns, func(n string) bool {
		_, ok := taken[n]
		return ok
	})
	return &cp
}

// txIndexCatalogMetas returns the transaction's catalog view: committed tables
// overlaid with staged CREATE/DROP/ALTER TABLE DDL (removing dropped tables)
// and any staged index DDL operations.
func (c *sqlConn) txIndexCatalogMetas() ([]collections.CollectionMeta, error) {
	committed, err := c.connector.mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	byName := make(map[string]collections.CollectionMeta, len(committed))
	order := make([]string, 0, len(committed))
	for _, m := range committed {
		byName[m.Name] = m
		order = append(order, m.Name)
	}
	dropped := make(map[string]struct{})
	if c.activeTx != nil {
		for _, st := range c.activeTx.StagedDDLCollections() {
			if st.StagedDropped {
				delete(byName, st.Name)
				dropped[st.Name] = struct{}{}
				continue
			}
			delete(dropped, st.Name)
			if _, exists := byName[st.Name]; !exists {
				order = append(order, st.Name)
			}
			byName[st.Name] = st.Meta
		}
		for _, op := range c.txDDLOps {
			if _, isDropped := dropped[op.table]; isDropped {
				continue
			}
			meta, err := c.activeTx.Meta(op.table)
			if err != nil {
				continue
			}
			if _, exists := byName[op.table]; !exists {
				order = append(order, op.table)
			}
			byName[op.table] = meta
		}
	}
	metas := make([]collections.CollectionMeta, 0, len(byName))
	for _, name := range order {
		if m, ok := byName[name]; ok {
			metas = append(metas, m)
		}
	}
	return metas, nil
}

func metaHasIndexNamed(meta collections.CollectionMeta, name string) bool {
	for _, idx := range meta.Indexes {
		if idx.Name == name {
			return true
		}
	}
	for _, idx := range meta.TextIndexes {
		if idx.Name == name {
			return true
		}
	}
	for _, idx := range meta.VectorIndexes {
		if idx.Name == name {
			return true
		}
	}
	return false
}

// resolveDropIndexTargets expands a table-less DROP INDEX into one
// single-index statement per resolved (table, index) pair. All names are
// resolved before anything is dropped so a missing name fails the whole
// statement, like PostgreSQL.
func resolveDropIndexTargets(stmt *DropIndexStmt, metas []collections.CollectionMeta) ([]*DropIndexStmt, error) {
	names := append([]string{stmt.Name}, stmt.ExtraNames...)
	out := make([]*DropIndexStmt, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		var owners []string
		for _, m := range metas {
			if isReservedInternalCollection(m.Name) {
				continue
			}
			if metaHasIndexNamed(m, name) {
				owners = append(owners, m.Name)
			}
		}
		switch len(owners) {
		case 0:
			if stmt.IfExists {
				continue // PostgreSQL: NOTICE index "x" does not exist, skipping
			}
			return nil, fmt.Errorf("%w: index %q does not exist", collections.ErrIndexNotFound, name)
		case 1:
			out = append(out, &DropIndexStmt{Name: name, Table: owners[0], IfExists: stmt.IfExists})
		default:
			return nil, fmt.Errorf("%w: index name %q is ambiguous (defined on tables %s); use DROP INDEX %s ON table_name",
				ErrUnsupportedSQL, name, strings.Join(owners, ", "), name)
		}
	}
	return out, nil
}

// execDropIndexStmt is the autocommit entry point for DROP INDEX.
func (c *sqlConn) execDropIndexStmt(ctx context.Context, s *DropIndexStmt) (driver.Result, error) {
	mgr := c.connector.mgr
	if s.Table != "" {
		if err := ExecDropIndex(ctx, mgr, s); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(s.Table)
		return driver.RowsAffected(0), nil
	}
	if mgr == nil {
		return nil, errors.New("treedb/sql: nil CollectionManager")
	}
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return nil, err
	}
	defer unlockBarrier()
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	targets, err := resolveDropIndexTargets(s, metas)
	if err != nil {
		return nil, err
	}
	for _, t := range targets {
		if err := execDropIndexWithBarrier(ctx, mgr, t, false); err != nil {
			return nil, err
		}
		c.connector.invalidateCollection(t.Table)
	}
	return driver.RowsAffected(0), nil
}

// execDropIndexByNameInTx resolves a table-less DROP INDEX against the
// transaction's view of the catalog (committed tables overlaid with staged
// CREATE/DROP/ALTER TABLE and index DDL) and stages each drop.
func (c *sqlConn) execDropIndexByNameInTx(ctx context.Context, stmt *DropIndexStmt) (driver.Result, error) {
	if stmt.Concurrently {
		return nil, fmt.Errorf("%w: DROP INDEX CONCURRENTLY cannot run inside a transaction block", ErrUnsupportedSQL)
	}
	metas, err := c.txIndexCatalogMetas()
	if err != nil {
		return nil, err
	}
	targets, err := resolveDropIndexTargets(stmt, metas)
	if err != nil {
		return nil, err
	}
	for _, t := range targets {
		if _, err := c.execDropIndexInTx(ctx, t); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(0), nil
}
