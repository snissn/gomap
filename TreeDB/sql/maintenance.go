package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// MaintenanceKind identifies a PostgreSQL maintenance utility statement.
type MaintenanceKind uint8

const (
	MaintenanceAnalyze MaintenanceKind = iota + 1
	MaintenanceVacuum
	MaintenanceCheckpoint
	MaintenanceCluster
)

// CommandTag returns the PostgreSQL command tag for the statement kind.
func (k MaintenanceKind) CommandTag() string {
	switch k {
	case MaintenanceAnalyze:
		return "ANALYZE"
	case MaintenanceVacuum:
		return "VACUUM"
	case MaintenanceCheckpoint:
		return "CHECKPOINT"
	case MaintenanceCluster:
		return "CLUSTER"
	default:
		return "OK"
	}
}

// MaintenanceTarget is one table_and_columns entry of VACUUM/ANALYZE (or the
// CLUSTER table).
type MaintenanceTarget struct {
	Table   string
	Columns []string
}

// MaintenanceStmt represents ANALYZE, VACUUM, CHECKPOINT or CLUSTER. TreeDB has
// no planner statistics, dead-tuple heap or physical clustering, so these
// statements are validated (relations, columns, indexes, transaction state)
// and then executed as no-ops.
type MaintenanceStmt struct {
	Kind MaintenanceKind
	// Analyze is set for ANALYZE and for VACUUM ... ANALYZE / VACUUM (ANALYZE).
	Analyze bool
	Targets []MaintenanceTarget
	// Index is the CLUSTER ... USING index name, if any.
	Index string
}

func (*MaintenanceStmt) stmtNode() {}

// maintenanceError carries PostgreSQL-exact message text while still
// unwrapping to a TreeDB sentinel (when base is non-nil).
type maintenanceError struct {
	msg  string
	base error
}

func (e *maintenanceError) Error() string { return e.msg }
func (e *maintenanceError) Unwrap() error { return e.base }

func (p *parser) isMaintenanceStart() bool {
	return p.isIdentWord("ANALYZE") || p.isIdentWord("ANALYSE") || p.isIdentWord("VACUUM") ||
		p.isIdentWord("CHECKPOINT") || p.isIdentWord("CLUSTER")
}

func (p *parser) parseMaintenance() (Stmt, error) {
	word := strings.ToUpper(p.cur.Raw)
	p.advance()
	switch word {
	case "CHECKPOINT":
		return &MaintenanceStmt{Kind: MaintenanceCheckpoint}, nil
	case "ANALYZE", "ANALYSE":
		stmt := &MaintenanceStmt{Kind: MaintenanceAnalyze, Analyze: true}
		if p.cur.Kind == TokLParen {
			if err := p.parseMaintenanceOptions(stmt, "ANALYZE"); err != nil {
				return nil, err
			}
		} else if p.isIdentWord("VERBOSE") {
			p.advance()
		}
		return p.parseMaintenanceTargets(stmt)
	case "VACUUM":
		stmt := &MaintenanceStmt{Kind: MaintenanceVacuum}
		if p.cur.Kind == TokLParen {
			if err := p.parseMaintenanceOptions(stmt, "VACUUM"); err != nil {
				return nil, err
			}
		} else {
			if p.cur.Kind == TokFull {
				p.advance()
			}
			for _, w := range []string{"FREEZE", "VERBOSE"} {
				if p.isIdentWord(w) {
					p.advance()
				}
			}
			if p.isIdentWord("ANALYZE") || p.isIdentWord("ANALYSE") {
				p.advance()
				stmt.Analyze = true
			}
		}
		return p.parseMaintenanceTargets(stmt)
	default: // CLUSTER
		stmt := &MaintenanceStmt{Kind: MaintenanceCluster}
		if p.cur.Kind == TokLParen {
			if err := p.parseMaintenanceOptions(stmt, "CLUSTER"); err != nil {
				return nil, err
			}
		} else if p.isIdentWord("VERBOSE") {
			p.advance()
		}
		if p.cur.Kind == TokEOF || p.cur.Kind == TokSemicolon {
			return stmt, nil
		}
		tbl, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		if p.cur.Kind == TokOn {
			return nil, fmt.Errorf("%w: CLUSTER index_name ON table_name is not supported; use CLUSTER table USING index", ErrUnsupportedSQL)
		}
		stmt.Targets = []MaintenanceTarget{{Table: tbl}}
		if p.isIdentWord("USING") {
			p.advance()
			idx, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			stmt.Index = idx
		}
		return stmt, nil
	}
}

// parseMaintenanceOptions parses a PostgreSQL utility_option_list
// "( name [arg] [, ...] )" and validates it for the given command.
func (p *parser) parseMaintenanceOptions(stmt *MaintenanceStmt, cmd string) error {
	p.advance() // consume (
	onlyDBStats, skipDBStats, full, parallel, hasBufLimit := false, false, false, false, false
	for {
		if p.cur.Kind != TokIdent && p.cur.Kind != TokQuotedIdent && !isKeywordToken(p.cur.Kind) {
			return fmt.Errorf("%w: expected %s option name, got %q at offset %d", ErrSyntax, cmd, p.cur.Raw, p.cur.Pos)
		}
		name := p.cur.Raw
		if p.cur.Kind != TokQuotedIdent {
			name = strings.ToLower(name)
		}
		if name == "analyse" {
			name = "analyze"
		}
		p.advance()
		arg, hasArg := "", false
		switch p.cur.Kind {
		case TokComma, TokRParen:
		case TokString:
			arg, hasArg = unescapeSQLQuote(p.cur.Raw, '\''), true
			p.advance()
		case TokInt, TokFloat, TokIdent, TokTrue, TokFalse, TokOn:
			arg, hasArg = strings.ToLower(p.cur.Raw), true
			p.advance()
		default:
			return fmt.Errorf("%w: unexpected token %q in %s option list at offset %d", ErrSyntax, p.cur.Raw, cmd, p.cur.Pos)
		}
		if name == "" || strings.Contains(name, ",") || !strings.Contains(maintenanceOptionNames[cmd], ","+name+",") {
			return &maintenanceError{msg: fmt.Sprintf("unrecognized %s option \"%s\"", cmd, name), base: ErrSyntax}
		}
		switch name {
		case "buffer_usage_limit":
			if !hasArg {
				return &maintenanceError{msg: fmt.Sprintf("%s requires a parameter", name), base: ErrSyntax}
			}
			if !isValidBufferUsageLimit(arg) {
				return &SQLStateError{Code: "22023", Message: fmt.Sprintf("invalid value for parameter \"buffer_usage_limit\": %q", arg)}
			}
			hasBufLimit = true
		case "parallel":
			n, err := strconv.Atoi(strings.TrimSpace(arg))
			if !hasArg || err != nil || n < 0 || n > 1024 {
				return &SQLStateError{Code: "22023", Message: "parallel workers for vacuum must be between 0 and 1024"}
			}
			if n > 0 {
				parallel = true
			}
		case "index_cleanup":
			if !strings.EqualFold(strings.TrimSpace(arg), "auto") {
				if _, err := maintenanceBool(name, arg, hasArg); err != nil {
					return err
				}
			}
		default:
			b, err := maintenanceBool(name, arg, hasArg)
			if err != nil {
				return err
			}
			switch name {
			case "analyze":
				stmt.Analyze = b
			case "full":
				full = b
			case "only_database_stats":
				onlyDBStats = b
			case "skip_database_stats":
				skipDBStats = b
			}
		}
		if p.cur.Kind == TokComma {
			p.advance()
			continue
		}
		if _, err := p.expect(TokRParen); err != nil {
			return err
		}
		break
	}
	if full && parallel {
		return &SQLStateError{Code: "0A000", Message: "VACUUM FULL cannot be performed in parallel"}
	}
	if full && hasBufLimit {
		return &SQLStateError{Code: "0A000", Message: "BUFFER_USAGE_LIMIT cannot be specified for VACUUM FULL"}
	}
	if onlyDBStats && skipDBStats {
		return &SQLStateError{Code: "0A000", Message: "ONLY_DATABASE_STATS cannot be specified with SKIP_DATABASE_STATS"}
	}
	if onlyDBStats && p.cur.Kind != TokEOF && p.cur.Kind != TokSemicolon {
		return &SQLStateError{Code: "0A000", Message: "ONLY_DATABASE_STATS cannot be specified with a list of tables"}
	}
	return nil
}

func isValidBufferUsageLimit(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return false
	}
	for _, suf := range []string{"tb", "gb", "mb", "kb", "b"} {
		if strings.HasSuffix(s, suf) {
			s = strings.TrimSpace(strings.TrimSuffix(s, suf))
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n >= 0
}

// maintenanceOptionNames lists the PG17 utility options accepted per command.
var maintenanceOptionNames = map[string]string{
	"ANALYZE": ",verbose,skip_locked,buffer_usage_limit,",
	"VACUUM": ",verbose,skip_locked,buffer_usage_limit,analyze,freeze,full,disable_page_skipping," +
		"index_cleanup,process_main,process_toast,truncate,parallel,skip_database_stats,only_database_stats,",
	"CLUSTER": ",verbose,",
}

func maintenanceBool(name, arg string, hasArg bool) (bool, error) {
	if !hasArg {
		return true, nil
	}
	switch strings.ToLower(strings.TrimSpace(arg)) {
	case "true", "t", "on", "1", "yes", "y":
		return true, nil
	case "false", "f", "off", "0", "no", "n":
		return false, nil
	}
	return false, &SQLStateError{Code: "22023", Message: fmt.Sprintf("%s requires a Boolean value", name)}
}

// parseMaintenanceTargets parses an optional "table [ (col [, ...]) ] [, ...]" list.
func (p *parser) parseMaintenanceTargets(stmt *MaintenanceStmt) (Stmt, error) {
	if p.cur.Kind == TokEOF || p.cur.Kind == TokSemicolon {
		return stmt, nil
	}
	for {
		tbl, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		target := MaintenanceTarget{Table: tbl}
		if p.cur.Kind == TokLParen {
			p.advance()
			for {
				col, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				target.Columns = append(target.Columns, col)
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			if !stmt.Analyze {
				return nil, &maintenanceError{msg: "ANALYZE option must be specified when a column list is provided", base: ErrSyntax}
			}
		}
		stmt.Targets = append(stmt.Targets, target)
		if p.cur.Kind != TokComma {
			return stmt, nil
		}
		p.advance()
	}
}

// execMaintenance validates a maintenance statement and executes it as a no-op.
// ErrActiveSQLTransaction is returned when a statement (such as VACUUM or bare
// CLUSTER) cannot run inside an active transaction block (SQLSTATE 25001).
var ErrActiveSQLTransaction = errors.New("treedb/sql: active sql transaction")

func (c *sqlConn) execMaintenance(ctx context.Context, stmt *MaintenanceStmt, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: %s takes no arguments, got %d", ErrSyntax, stmt.Kind.CommandTag(), len(args))
	}
	inTxBlock := c.activeTx != nil || c.inReadOnlyTx
	switch {
	case stmt.Kind == MaintenanceVacuum && inTxBlock:
		return nil, &maintenanceError{msg: "VACUUM cannot run inside a transaction block", base: ErrActiveSQLTransaction}
	case stmt.Kind == MaintenanceCluster && inTxBlock && len(stmt.Targets) == 0:
		return nil, &maintenanceError{msg: "CLUSTER cannot run inside a transaction block", base: ErrActiveSQLTransaction}
	case stmt.Kind == MaintenanceCluster && c.inReadOnlyTx:
		return nil, &maintenanceError{msg: "cannot execute CLUSTER in a read-only transaction", base: ErrReadOnlyTransaction}
	}
	for _, t := range stmt.Targets {
		meta, found, err := c.maintenanceTableMeta(t.Table)
		if err != nil {
			return nil, err
		}
		if !found {
			if stmt.Kind != MaintenanceCluster {
				// PostgreSQL skips views with a WARNING for VACUUM/ANALYZE.
				_, isView, vErr := lookupView(ctx, c.connector.mgr, t.Table)
				if vErr != nil {
					return nil, vErr
				}
				if isView {
					continue
				}
			}
			return nil, &maintenanceError{msg: fmt.Sprintf("relation \"%s\" does not exist", t.Table), base: collections.ErrCollectionNotFound}
		}
		if err := validateMaintenanceColumns(meta, t); err != nil {
			return nil, err
		}
		if stmt.Index != "" && !maintenanceHasIndex(meta, t.Table, stmt.Index) {
			return nil, &SQLStateError{Code: "42704", Message: fmt.Sprintf("index \"%s\" for table \"%s\" does not exist", stmt.Index, t.Table)}
		}
	}
	return driver.RowsAffected(0), nil
}

// maintenanceTableMeta resolves a table's metadata, observing the active
// transaction's staged DDL when one is open.
func (c *sqlConn) maintenanceTableMeta(name string) (collections.CollectionMeta, bool, error) {
	if isReservedInternalCollection(name) {
		return collections.CollectionMeta{}, false, nil
	}
	if c.activeTx != nil {
		// Consult only the tx's staged DDL overlay (catalog metadata); never
		// pin the collection into the tx, which would open a document read
		// view and reject schemas unsupported in multi-document transactions.
		for _, st := range c.activeTx.StagedDDLCollections() {
			if st.Name == name {
				if st.StagedDropped {
					return collections.CollectionMeta{}, false, nil
				}
				return st.Meta, true, nil
			}
		}
	}
	col, err := c.connector.mgr.OpenCollection(name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return collections.CollectionMeta{}, false, nil
		}
		return collections.CollectionMeta{}, false, err
	}
	return col.Meta(), true, nil
}

func validateMaintenanceColumns(meta collections.CollectionMeta, t MaintenanceTarget) error {
	if len(t.Columns) == 0 || meta.Options.RowSchema == nil {
		// Schemaless (document) tables have no fixed column set to validate.
		return nil
	}
	seen := make(map[string]struct{}, len(t.Columns))
	for _, name := range t.Columns {
		resolved := ""
		for _, def := range meta.Options.RowSchema.Columns {
			if def.Name == name {
				resolved = def.Name
				break
			}
		}
		if resolved == "" {
			for _, def := range meta.Options.RowSchema.Columns {
				if strings.EqualFold(def.Name, name) {
					resolved = def.Name
					break
				}
			}
		}
		if resolved == "" {
			return &SQLStateError{Code: "42703", Message: fmt.Sprintf("column \"%s\" of relation \"%s\" does not exist", name, t.Table)}
		}
		if _, dup := seen[resolved]; dup {
			return &SQLStateError{Code: "42701", Message: fmt.Sprintf("column \"%s\" of relation \"%s\" appears more than once", name, t.Table)}
		}
		seen[resolved] = struct{}{}
	}
	return nil
}

func maintenanceHasIndex(meta collections.CollectionMeta, table, index string) bool {
	if meta.Options.RowSchema != nil && strings.EqualFold(index, bareTableQualifier(table)+"_pkey") {
		for _, def := range meta.Options.RowSchema.Columns {
			if def.PrimaryKey {
				return true
			}
		}
	}
	for _, idx := range meta.Indexes {
		if idx.Name == index {
			return true
		}
	}
	for _, idx := range meta.TextIndexes {
		if idx.Name == index {
			return true
		}
	}
	for _, idx := range meta.VectorIndexes {
		if idx.Name == index {
			return true
		}
	}
	return false
}
