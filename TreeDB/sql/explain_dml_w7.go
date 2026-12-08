package sql

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

// ExplainDMLStmt represents EXPLAIN [(options...)] INSERT|UPDATE|DELETE ...
type ExplainDMLStmt struct {
	Options *ExplainOptions
	Target  Stmt // *InsertStmt, *UpdateStmt, or *DeleteStmt
}

func (*ExplainDMLStmt) stmtNode() {}

func (p *parser) parseExplainDML(opts *ExplainOptions) (Stmt, error) {
	var target Stmt
	var err error
	switch p.cur.Kind {
	case TokInsert:
		target, err = p.parseInsert()
	case TokUpdate:
		target, err = p.parseUpdate()
	case TokDelete:
		target, err = p.parseDelete()
	default:
		return nil, fmt.Errorf("%w: EXPLAIN only supports SELECT, INSERT, UPDATE, and DELETE statements", ErrUnsupportedSQL)
	}
	if err != nil {
		return nil, err
	}
	return &ExplainDMLStmt{
		Options: opts,
		Target:  target,
	}, nil
}

func validateExplainDMLOptions(opts *ExplainOptions) error {
	if opts == nil || opts.Format == "" || strings.EqualFold(opts.Format, "TEXT") || strings.EqualFold(opts.Format, "JSON") {
		return nil
	}
	return fmt.Errorf("%w: EXPLAIN FORMAT %s is not supported (only TEXT and JSON are supported)", ErrUnsupportedSQL, opts.Format)
}

type explainDMLPlan struct {
	Operation      string // "Insert", "Update", "Delete"
	RelationName   string
	Alias          string
	ChildNodeType  string
	ChildRelation  string
	ChildIndexName string
	Filter         string
	ConflictAction string
	HasReturning   bool
	EstimatedRows  int64
	Analyze        bool
	ActualRows     int64
	Elapsed        time.Duration
	ShowCosts      bool
	ShowTiming     bool
	Verbose        bool
}

type explainDMLRows struct {
	lines []string
	pos   int
}

func (r *explainDMLRows) Columns() []string {
	return []string{"QUERY PLAN"}
}

func (r *explainDMLRows) Close() error {
	r.pos = len(r.lines)
	return nil
}

func (r *explainDMLRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.lines) {
		return io.EOF
	}
	dest[0] = r.lines[r.pos]
	r.pos++
	return nil
}

func (c *sqlConn) execExplainDML(ctx context.Context, stmt *ExplainDMLStmt, args []driver.NamedValue) (driver.Rows, error) {
	if stmt == nil || stmt.Target == nil {
		return nil, fmt.Errorf("%w: empty EXPLAIN DML statement", ErrSyntax)
	}
	if err := validateExplainDMLOptions(stmt.Options); err != nil {
		return nil, err
	}
	target, err := expandUserFunctionsInStmt(ctx, c.connector.mgr, stmt.Target)
	if err != nil {
		return nil, err
	}
	if expected := stmtNumParams(target); expected >= 0 && len(args) != expected {
		return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, expected, len(args))
	}
	params, err := convertNamedValues(args)
	if err != nil {
		return nil, err
	}

	plan, err := c.buildExplainDMLPlan(ctx, target, stmt.Options, params)
	if err != nil {
		return nil, err
	}

	if stmt.Options != nil && stmt.Options.Analyze {
		if c.inReadOnlyTx {
			return nil, ErrReadOnlyTransaction
		}
		start := time.Now()
		res, err := c.execDMLAST(ctx, target, args)
		if err != nil {
			return nil, err
		}
		elapsed := time.Since(start)
		var affected int64
		if res != nil {
			if n, rErr := res.RowsAffected(); rErr == nil {
				affected = n
			}
		}
		plan.Analyze = true
		plan.ActualRows = affected
		plan.Elapsed = elapsed
	}

	if stmt.Options != nil && strings.EqualFold(stmt.Options.Format, "JSON") {
		lines, err := formatExplainDMLJSON(plan)
		if err != nil {
			return nil, err
		}
		return &explainDMLRows{lines: lines}, nil
	}
	return &explainDMLRows{lines: formatExplainDMLText(plan)}, nil
}

func (c *sqlConn) buildExplainDMLPlan(ctx context.Context, target Stmt, opts *ExplainOptions, params []ParamValue) (explainDMLPlan, error) {
	plan := explainDMLPlan{
		ShowCosts:     opts == nil || opts.Costs == nil || *opts.Costs,
		ShowTiming:    opts == nil || opts.Timing == nil || *opts.Timing,
		Verbose:       opts != nil && opts.Verbose,
		EstimatedRows: 1,
	}

	switch s := target.(type) {
	case *InsertStmt:
		plan.Operation = "Insert"
		plan.RelationName = s.Table
		plan.Alias = s.Table
		plan.HasReturning = len(s.Returning) > 0
		if s.OnConflict != nil {
			switch s.OnConflict.Action {
			case OnConflictDoNothing:
				plan.ConflictAction = "NOTHING"
			case OnConflictDoUpdate:
				plan.ConflictAction = "UPDATE"
			}
		}
		_, meta, isPart, err := c.validateExplainDMLTable(ctx, s.Table, "INSERT into")
		if err != nil {
			return explainDMLPlan{}, err
		}
		if s.Select != nil {
			if s.Select.Explain {
				return explainDMLPlan{}, fmt.Errorf("%w: EXPLAIN is not allowed in INSERT INTO ... SELECT", ErrUnsupportedSQL)
			}
			cteNames := make(map[string]struct{}, len(s.Select.With))
			for _, cte := range s.Select.With {
				if cte != nil && cte.Name != "" {
					cteNames[strings.ToLower(cte.Name)] = struct{}{}
				}
			}
			if err := c.validateExplainSourceTable(ctx, s.Select.From.Name, cteNames); err != nil {
				return explainDMLPlan{}, err
			}
			plan.ChildNodeType = "Subquery Scan"
			if s.Select.From.Name != "" {
				plan.ChildRelation = s.Select.From.Name
			} else {
				plan.ChildRelation = "*SELECT*"
			}
		} else {
			if !isPart {
				if err := validateExplainInsertRows(meta, s); err != nil {
					return explainDMLPlan{}, err
				}
			}
			plan.ChildNodeType = "Values Scan"
			plan.ChildRelation = "*VALUES*"
			if len(s.Rows) > 0 {
				plan.EstimatedRows = int64(len(s.Rows))
			} else {
				plan.EstimatedRows = 0
			}
		}
		return plan, nil

	case *UpdateStmt:
		plan.Operation = "Update"
		plan.RelationName = s.Table
		plan.Alias = s.Alias
		if plan.Alias == "" {
			plan.Alias = s.Table
		}
		plan.HasReturning = len(s.Returning) > 0
		col, _, isPart, err := c.validateExplainDMLTable(ctx, s.Table, "UPDATE")
		if err != nil {
			return explainDMLPlan{}, err
		}
		if s.From != nil {
			if err := c.validateExplainSourceTable(ctx, s.From.Name, nil); err != nil {
				return explainDMLPlan{}, err
			}
			plan.ChildNodeType = "Nested Loop"
			plan.ChildRelation = s.Table
			if s.Where != nil {
				plan.Filter = "(where)"
			}
		} else {
			var scanCol *collections.Collection
			if !isPart {
				scanCol = col
			}
			nodeType, indexName, filter, err := c.planExplainDMLScan(ctx, scanCol, s.Table, s.Alias, s.Where, params)
			if err != nil {
				return explainDMLPlan{}, err
			}
			plan.ChildNodeType = nodeType
			plan.ChildRelation = s.Table
			plan.ChildIndexName = indexName
			plan.Filter = filter
		}
		return plan, nil

	case *DeleteStmt:
		plan.Operation = "Delete"
		plan.RelationName = s.Table
		plan.Alias = s.Alias
		if plan.Alias == "" {
			plan.Alias = s.Table
		}
		plan.HasReturning = len(s.Returning) > 0
		col, _, isPart, err := c.validateExplainDMLTable(ctx, s.Table, "DELETE from")
		if err != nil {
			return explainDMLPlan{}, err
		}
		if s.Using != nil {
			if err := c.validateExplainSourceTable(ctx, s.Using.Name, nil); err != nil {
				return explainDMLPlan{}, err
			}
			plan.ChildNodeType = "Nested Loop"
			plan.ChildRelation = s.Table
			if s.Where != nil {
				plan.Filter = "(where)"
			}
		} else {
			var scanCol *collections.Collection
			if !isPart {
				scanCol = col
			}
			nodeType, indexName, filter, err := c.planExplainDMLScan(ctx, scanCol, s.Table, s.Alias, s.Where, params)
			if err != nil {
				return explainDMLPlan{}, err
			}
			plan.ChildNodeType = nodeType
			plan.ChildRelation = s.Table
			plan.ChildIndexName = indexName
			plan.Filter = filter
		}
		return plan, nil

	default:
		return explainDMLPlan{}, fmt.Errorf("%w: EXPLAIN DML target %T is not supported", ErrUnsupportedSQL, target)
	}
}

func validateExplainInsertRows(meta collections.CollectionMeta, stmt *InsertStmt) error {
	if len(stmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		for _, row := range stmt.Rows {
			if len(row) > len(schemaCols) {
				return fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(schemaCols))
			}
		}
		return nil
	}
	for _, row := range stmt.Rows {
		if len(row) != len(stmt.Columns) {
			return fmt.Errorf("%w: INSERT into %q VALUES row has %d expressions, expected %d", ErrSyntax, stmt.Table, len(row), len(stmt.Columns))
		}
	}
	return nil
}

func (c *sqlConn) validateExplainDMLTable(ctx context.Context, tableName, op string) (*collections.Collection, collections.CollectionMeta, bool, error) {
	if isReservedInternalCollection(tableName) {
		return nil, collections.CollectionMeta{}, false, fmt.Errorf("treedb/sql: cannot %s reserved collection %q", op, tableName)
	}
	if _, isView, err := lookupView(ctx, c.connector.mgr, tableName); err != nil {
		return nil, collections.CollectionMeta{}, false, err
	} else if isView {
		return nil, collections.CollectionMeta{}, false, fmt.Errorf("%w: cannot %s view %q", ErrUnsupportedSQL, op, tableName)
	}
	if _, isPart, err := lookupPartitionedParent(c.connector.mgr, tableName); err != nil {
		return nil, collections.CollectionMeta{}, false, err
	} else if isPart {
		return nil, collections.CollectionMeta{}, true, nil
	}
	if c.activeTx != nil {
		meta, err := c.activeTx.Meta(tableName)
		if err != nil {
			return nil, collections.CollectionMeta{}, false, err
		}
		col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, tableName)
		return col, meta, false, nil
	}
	col, err := c.connector.mgr.OpenCollection(tableName)
	if err != nil {
		return nil, collections.CollectionMeta{}, false, err
	}
	return col, col.Meta(), false, nil
}

func (c *sqlConn) validateExplainSourceTable(ctx context.Context, name string, cteNames map[string]struct{}) error {
	if name == "" {
		return nil
	}
	if _, ok := cteNames[strings.ToLower(name)]; ok {
		return nil
	}
	if resolvesToVirtualCatalog(ctx, c.connector.mgr, name) {
		return nil
	}
	if _, isView, err := lookupView(ctx, c.connector.mgr, name); err != nil {
		return err
	} else if isView {
		return nil
	}
	if _, isPart, err := lookupPartitionedParent(c.connector.mgr, name); err != nil {
		return err
	} else if isPart {
		return nil
	}
	if c.activeTx != nil {
		_, err := c.activeTx.Meta(name)
		return err
	}
	_, err := c.connector.mgr.OpenCollection(name)
	return err
}

func (c *sqlConn) planExplainDMLScan(
	ctx context.Context,
	col *collections.Collection,
	table, alias string,
	where Expr,
	params []ParamValue,
) (nodeType, indexName, filter string, err error) {
	nodeType = "Seq Scan"
	if where == nil {
		return nodeType, "", "", nil
	}
	if col != nil {
		sel := &SelectStmt{
			Select: []SelectItem{{Expr: &IdentExpr{Parts: []string{"_id"}}}},
			From:   TableRef{Name: table, Alias: dmlTargetAlias(table, alias)},
			Where:  where,
		}
		cs, cerr := compileSelectWithContext(ctx, col, c.connector.mgr, sel, params, c.connector.cfg.queryOpts, DatabaseNameFromContext(ctx))
		if cerr != nil {
			return "", "", "", cerr
		}
		if cs != nil && cs.Plan != nil {
			exp := cs.Plan.Explain()
			switch exp.Route {
			case query.RouteTextBM25F, query.RouteVectorFilteredANN, query.RouteHybridRRF:
				return "", "", "", fmt.Errorf("%w: ranked search predicates (MATCH/VECTOR_DISTANCE) are not supported in UPDATE/DELETE WHERE", ErrUnsupportedSQL)
			case query.RoutePrimaryKeyRange:
				nodeType = "Primary Key Scan"
			case query.RouteIndexedRowScan, query.RouteCoveringIndex:
				nodeType = "Index Scan"
			default:
				nodeType = "Seq Scan"
			}
			if len(exp.SelectedIndexes) > 0 {
				indexName = exp.SelectedIndexes[0]
			}
			if len(exp.PushedPredicates) > 0 {
				filter = strings.Join(exp.PushedPredicates, " AND ")
			}
		}
	}
	if filter == "" {
		filter = "(where)"
	}
	return nodeType, indexName, filter, nil
}

func explainDMLDurationMS(d time.Duration) float64 {
	ms := float64(d) / float64(time.Millisecond)
	return math.Round(ms*1000) / 1000
}

func formatExplainDMLText(plan explainDMLPlan) []string {
	var lines []string

	var root strings.Builder
	fmt.Fprintf(&root, "ModifyTable (%s) on %s", plan.Operation, plan.RelationName)
	if plan.Alias != "" && plan.Alias != plan.RelationName {
		fmt.Fprintf(&root, " %s", plan.Alias)
	}
	if plan.ShowCosts {
		fmt.Fprintf(&root, "  (cost=0.00..0.01 rows=%d width=0)", plan.EstimatedRows)
	}
	if plan.Analyze {
		if plan.ShowTiming {
			fmt.Fprintf(&root, "  (actual time=0.000..%.3f rows=%d loops=1)", explainDMLDurationMS(plan.Elapsed), plan.ActualRows)
		} else {
			fmt.Fprintf(&root, "  (actual rows=%d loops=1)", plan.ActualRows)
		}
	}
	lines = append(lines, root.String())

	if plan.ConflictAction != "" {
		lines = append(lines, fmt.Sprintf("  Conflict Resolution: %s", plan.ConflictAction))
	}
	if plan.HasReturning {
		lines = append(lines, "  Returning: true")
	}

	var child strings.Builder
	fmt.Fprintf(&child, "  ->  %s", plan.ChildNodeType)
	if plan.ChildRelation != "" {
		if strings.HasPrefix(plan.ChildRelation, "*") {
			fmt.Fprintf(&child, " on %q", plan.ChildRelation)
		} else {
			fmt.Fprintf(&child, " on %s", plan.ChildRelation)
		}
	}
	if plan.ChildIndexName != "" {
		fmt.Fprintf(&child, " using %s", plan.ChildIndexName)
	}
	if plan.ShowCosts {
		fmt.Fprintf(&child, "  (cost=0.00..0.01 rows=%d width=0)", plan.EstimatedRows)
	}
	if plan.Analyze {
		if plan.ShowTiming {
			fmt.Fprintf(&child, "  (actual time=0.000..%.3f rows=%d loops=1)", explainDMLDurationMS(plan.Elapsed), plan.ActualRows)
		} else {
			fmt.Fprintf(&child, "  (actual rows=%d loops=1)", plan.ActualRows)
		}
	}
	lines = append(lines, child.String())

	if plan.Filter != "" {
		lines = append(lines, fmt.Sprintf("        Filter: %s", plan.Filter))
	}
	if plan.Analyze && plan.ShowTiming {
		lines = append(lines, fmt.Sprintf("Execution Time: %.3f ms", explainDMLDurationMS(plan.Elapsed)))
	}
	return lines
}

type explainDMLJSONRoot struct {
	Plan          explainDMLJSONNode `json:"Plan"`
	ExecutionTime *float64           `json:"Execution Time,omitempty"`
}

type explainDMLJSONNode struct {
	NodeType           string               `json:"Node Type"`
	Operation          string               `json:"Operation,omitempty"`
	ParentRelationship string               `json:"Parent Relationship,omitempty"`
	RelationName       string               `json:"Relation Name,omitempty"`
	Alias              string               `json:"Alias,omitempty"`
	IndexName          string               `json:"Index Name,omitempty"`
	ConflictResolution string               `json:"Conflict Resolution,omitempty"`
	Filter             string               `json:"Filter,omitempty"`
	StartupCost        *float64             `json:"Startup Cost,omitempty"`
	TotalCost          *float64             `json:"Total Cost,omitempty"`
	PlanRows           *int64               `json:"Plan Rows,omitempty"`
	PlanWidth          *int                 `json:"Plan Width,omitempty"`
	ActualStartupTime  *float64             `json:"Actual Startup Time,omitempty"`
	ActualTotalTime    *float64             `json:"Actual Total Time,omitempty"`
	ActualRows         *int64               `json:"Actual Rows,omitempty"`
	ActualLoops        *int                 `json:"Actual Loops,omitempty"`
	Plans              []explainDMLJSONNode `json:"Plans,omitempty"`
}

func formatExplainDMLJSON(plan explainDMLPlan) ([]string, error) {
	child := explainDMLJSONNode{
		NodeType:           plan.ChildNodeType,
		ParentRelationship: "Outer",
		Alias:              plan.ChildRelation,
		IndexName:          plan.ChildIndexName,
		Filter:             plan.Filter,
	}
	if plan.ChildRelation != "" && !strings.HasPrefix(plan.ChildRelation, "*") {
		child.RelationName = plan.ChildRelation
	}

	rootNode := explainDMLJSONNode{
		NodeType:           "ModifyTable",
		Operation:          plan.Operation,
		RelationName:       plan.RelationName,
		Alias:              plan.Alias,
		ConflictResolution: plan.ConflictAction,
	}

	if plan.ShowCosts {
		s0 := 0.0
		t0 := 0.01
		rows := plan.EstimatedRows
		w0 := 0
		rootNode.StartupCost = &s0
		rootNode.TotalCost = &t0
		rootNode.PlanRows = &rows
		rootNode.PlanWidth = &w0

		cs0 := 0.0
		ct0 := 0.01
		crows := plan.EstimatedRows
		cw0 := 0
		child.StartupCost = &cs0
		child.TotalCost = &ct0
		child.PlanRows = &crows
		child.PlanWidth = &cw0
	}

	root := explainDMLJSONRoot{}
	if plan.Analyze {
		actualRows := plan.ActualRows
		loops := 1
		rootNode.ActualRows = &actualRows
		rootNode.ActualLoops = &loops

		cActualRows := plan.ActualRows
		cLoops := 1
		child.ActualRows = &cActualRows
		child.ActualLoops = &cLoops

		if plan.ShowTiming {
			ms := explainDMLDurationMS(plan.Elapsed)
			z := 0.0
			rootNode.ActualStartupTime = &z
			rootNode.ActualTotalTime = &ms

			cz := 0.0
			cms := ms
			child.ActualStartupTime = &cz
			child.ActualTotalTime = &cms

			execMS := ms
			root.ExecutionTime = &execMS
		}
	}

	rootNode.Plans = []explainDMLJSONNode{child}
	root.Plan = rootNode

	raw, err := json.MarshalIndent([]explainDMLJSONRoot{root}, "", "  ")
	if err != nil {
		return nil, err
	}
	return []string{string(raw)}, nil
}
