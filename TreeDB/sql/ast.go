package sql

import (
	"errors"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/query"
)

var (
	// ErrUnsupportedSQL is returned fail-closed for unsupported SQL constructs
	// (e.g. WITH RECURSIVE, explicit window frames, correlated scalar/IN subqueries,
	// non-equality correlated EXISTS, unsupported ALTER/DDL, multi-statement QueryContext).
	ErrUnsupportedSQL = errors.New("treedb/sql: unsupported SQL construct")

	// ErrSyntax is returned when SQL input cannot be parsed.
	ErrSyntax = errors.New("treedb/sql: syntax error")

	// ErrTransactionsUnsupported is returned fail-closed when BeginTx requests
	// a read-write transaction.
	ErrTransactionsUnsupported = errors.New("treedb/sql: read-write transactions are unsupported")

	// ErrReadOnlyTransaction is returned when a write statement is attempted
	// inside a read-only transaction (PostgreSQL SQLSTATE 25006). It wraps
	// ErrTransactionsUnsupported for backward compatibility.
	ErrReadOnlyTransaction = fmt.Errorf("%w: write statements are not permitted in read-only transactions", ErrTransactionsUnsupported)

	// ErrInvalidOnConflictTarget is returned when INSERT ... ON CONFLICT (...)
	// specifies target columns that do not match the table's primary key or a
	// unique index (PostgreSQL SQLSTATE 42P10).
	ErrInvalidOnConflictTarget = errors.New("treedb/sql: there is no unique or exclusion constraint matching the ON CONFLICT specification")

	// ErrOnConflictSecondUpdate is returned when a single INSERT ... ON CONFLICT
	// DO UPDATE statement attempts to update the same conflicting row more than
	// once (PostgreSQL SQLSTATE 21000).
	ErrOnConflictSecondUpdate = errors.New("treedb/sql: ON CONFLICT DO UPDATE command cannot affect row a second time")

	// ErrCheckViolation is returned when an INSERT, UPDATE, or ALTER TABLE ADD CHECK
	// violates a table CHECK constraint (PostgreSQL SQLSTATE 23514).
	ErrCheckViolation = errors.New("treedb/sql: new row violates check constraint")

	// ErrForeignKeyViolation is returned when an INSERT, UPDATE, DELETE, ALTER TABLE,
	// or deferred COMMIT violates a FOREIGN KEY constraint (PostgreSQL SQLSTATE 23503).
	ErrForeignKeyViolation = errors.New("treedb/sql: insert or update or delete violates foreign key constraint")
)

// Stmt is the root AST node interface for a parsed SQL statement.
// Parsed ASTs are immutable and schema-independent so they can be safely cached
// across executions and concurrent connections.
type Stmt interface {
	stmtNode()
}

// Expr is the AST node interface for a SQL expression.
type Expr interface {
	exprNode()
}

// CTEDef represents one Common Table Expression in a WITH clause. For a
// WITH RECURSIVE "anchor UNION [ALL] term" body, Query is the anchor and
// carries the recursive plan (see recursiveCTEPlan).
type CTEDef struct {
	Name    string
	Columns []string
	Query   *SelectStmt
}

// ExplainOptions holds parsed PostgreSQL EXPLAIN (...) option flags.
// A nil *ExplainOptions on SelectStmt (when Explain == true) represents plain EXPLAIN.
type ExplainOptions struct {
	Analyze  bool
	Verbose  bool
	Costs    *bool // nil means default (true)
	Buffers  bool
	Timing   *bool // nil means default (true when Analyze)
	Summary  *bool // nil means default
	Settings bool
	WAL      bool
	Memory   bool
	Format   string // normalized uppercase: "", "TEXT", "JSON", "XML", "YAML"
}

// RowLockMode specifies the row-level locking strength for SELECT ... FOR ...
type RowLockMode uint8

const (
	RowLockNone RowLockMode = iota
	RowLockUpdate
	RowLockNoKeyUpdate
	RowLockShare
	RowLockKeyShare
)

// RowLockWait specifies the wait behavior when a row lock cannot be acquired immediately.
type RowLockWait uint8

const (
	RowLockWaitDefault RowLockWait = iota
	RowLockNoWait
	RowLockSkipLocked
)

// SelectLockingClause represents FOR [NO KEY] UPDATE | FOR [KEY] SHARE [OF table, ...] [NOWAIT | SKIP LOCKED].
type SelectLockingClause struct {
	Mode   RowLockMode
	Wait   RowLockWait
	Tables []string
}

// SelectStmt represents [WITH ...] SELECT [DISTINCT] ... [FROM ...] [UNNEST ...] [JOIN ...]
// [WHERE ...] [GROUP BY ...] [HAVING ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...] [FOR ...].
type SelectStmt struct {
	Explain     bool
	ExplainOpts *ExplainOptions
	Distinct    bool
	With        []*CTEDef
	Select      []SelectItem
	Values      [][]Expr // non-nil for a VALUES (...) list; Select carries columnN aliases
	From        TableRef
	Unnest      *UnnestClause
	Join        *JoinClause
	ExtraJoins  []*JoinClause
	Where       Expr
	GroupBy     []Expr
	Having      Expr
	OrderBy     []OrderByItem
	Limit       Expr
	Offset      Expr
	Locking     *SelectLockingClause
	NumParam    int
	HasExtended bool // true when CTEs, literal SELECT, subqueries, windows, or RIGHT/FULL joins are used

	pkFast *pkSelectFastShape
	// recursive is set on the non-recursive term of a WITH RECURSIVE CTE body.
	recursive *recursiveCTEPlan
	// setOp is set when a query is combined with UNION [ALL|DISTINCT].
	setOp *valuesSetOp
}

func (*SelectStmt) stmtNode() {}

// SelectItem is one item in a SELECT projection list.
type SelectItem struct {
	Star  bool
	Expr  Expr
	Alias string
}

// TableFuncColDef represents one typed column in a table function column
// definition list: AS alias(col1 type1, col2 type2).
type TableFuncColDef struct {
	Name     string
	Type     string
	NormType string
	Quoted   bool
}

// TableFunc represents a table-valued function in a FROM or JOIN clause
// (e.g. generate_series(start, stop [, step])).
type TableFunc struct {
	Name string // normalized uppercase (e.g. "GENERATE_SERIES")
	Args []Expr
	// WithOrdinality adds a trailing 1-based "ordinality" column.
	WithOrdinality bool
	// ColumnDefs holds typed columns from AS alias(col type, ...) for
	// record-returning table functions such as json[b]_to_record[set].
	ColumnDefs []TableFuncColDef
	// JSONTable holds the parsed specification for FROM JSON_TABLE(...).
	JSONTable *JSONTableSpec
}

// TableRef identifies a collection, CTE, view, derived subquery, or table-valued
// function in a FROM clause.
type TableRef struct {
	Name          string
	Subquery      *SelectStmt
	TableFunc     *TableFunc
	Alias         string
	ColumnAliases []string
	Lateral       bool // LATERAL keyword preceded this source
}

// UnnestClause represents [CROSS JOIN | ,] UNNEST(path) [AS alias].
type UnnestClause struct {
	Path      string
	Alias     string
	AfterJoin bool
}

// JoinClause represents [INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER] | CROSS] JOIN table [AS alias] [ON left = right].
type JoinClause struct {
	Kind          query.JoinKind
	IsRight       bool
	IsFull        bool
	IsCross       bool
	Table         string
	Subquery      *SelectStmt
	TableFunc     *TableFunc
	Alias         string
	ColumnAliases []string
	Lateral       bool // LATERAL keyword preceded this source
	LeftField     string
	RightField    string
	// OnExpr holds a general JOIN ... ON condition (AND/OR/NOT, non-equality
	// comparisons, literals). It is nil when the condition is a single
	// column = column equality, which is carried in LeftField/RightField.
	OnExpr Expr
}

// OrderByItem represents one ORDER BY expression and direction.
type OrderByItem struct {
	Expr          Expr
	Desc          bool
	NullsLast     bool
	HasNullsOrder bool
}

// OnConflictAction specifies the conflict resolution action for INSERT ... ON CONFLICT.
type OnConflictAction uint8

const (
	OnConflictActionNone OnConflictAction = iota
	OnConflictDoNothing
	OnConflictDoUpdate
)

// OnConflictClause represents:
//
//	ON CONFLICT [(target_col, ...) [WHERE index_predicate] | ON CONSTRAINT constraint_name]
//	DO NOTHING | DO UPDATE SET ... [WHERE update_predicate]
type OnConflictClause struct {
	TargetColumns  []string
	TargetWhere    Expr
	ConstraintName string
	Action         OnConflictAction
	Assignments    []Assignment
	Where          Expr
}

// InsertStmt represents INSERT INTO table [(col1, col2, ...)] VALUES (...), ... | SELECT ... [ON CONFLICT ...] [RETURNING ...].
type InsertStmt struct {
	Table      string
	Columns    []string
	Rows       [][]Expr
	Select     *SelectStmt
	OnConflict *OnConflictClause
	Returning  []SelectItem
	NumParam   int
}

func (*InsertStmt) stmtNode() {}

// UpdateStmt represents UPDATE table [[AS] alias] SET col1 = expr1, ... [FROM ...] [WHERE expr] [RETURNING ...].
type UpdateStmt struct {
	Table       string
	Alias       string
	Assignments []Assignment
	From        *TableRef
	FromJoins   []*JoinClause
	Where       Expr
	Returning   []SelectItem
	NumParam    int
}

func (*UpdateStmt) stmtNode() {}

// Assignment is one col = expr pair in an UPDATE SET clause.
type Assignment struct {
	Column string
	Value  Expr
}

// DeleteStmt represents DELETE FROM table [[AS] alias] [USING ...] [WHERE expr] [RETURNING ...].
type DeleteStmt struct {
	Table      string
	Alias      string
	Using      *TableRef
	UsingJoins []*JoinClause
	Where      Expr
	Returning  []SelectItem
	NumParam   int
}

func (*DeleteStmt) stmtNode() {}

// CheckConstraintDef represents a parsed SQL CHECK (<expr>) constraint.
type CheckConstraintDef struct {
	Name    string
	ExprSQL string
	Expr    Expr
}

// ForeignKeyConstraintDef represents a parsed SQL FOREIGN KEY / REFERENCES constraint.
type ForeignKeyConstraintDef struct {
	Name              string
	Columns           []string
	RefTable          string
	RefColumns        []string
	OnDelete          string
	OnUpdate          string
	Deferrable        bool
	InitiallyDeferred bool
}

// ColumnDef declares one typed column in a CREATE TABLE statement.
type ColumnDef struct {
	Name          string
	TypeName      string // normalized uppercase SQL type name
	VectorDims    int    // optional positive dimension for VECTOR(N) / FLOAT32[N]
	Nullable      bool   // true unless NOT NULL, PRIMARY KEY, or SERIAL is specified
	PrimaryKey    bool
	AutoIncrement bool   // true for SERIAL / SMALLSERIAL / BIGSERIAL columns
	GeneratedExpr string // non-empty for GENERATED ALWAYS AS (expr) STORED columns
	GeneratedAST  Expr   // parsed AST for GeneratedExpr
	Checks        []CheckConstraintDef
	ForeignKeys   []ForeignKeyConstraintDef
}

// DDLListDirection records the optional sort direction attached to an item in a
// parenthesized WITH (...) option list.
type DDLListDirection uint8

const (
	DDLListDirNone DDLListDirection = iota
	DDLListDirAsc
	DDLListDirDesc
)

// DDLOption represents one key = value option inside a WITH (...) DDL clause.
type DDLOption struct {
	Key    string             // normalized lowercase option key
	Value  string             // scalar value when !IsList
	List   []string           // list elements when IsList
	Dirs   []DDLListDirection // optional explicit ASC/DESC flags aligned with List
	IsList bool
}

// CreateTableLikeClause represents a LIKE source_table [INCLUDING|EXCLUDING ...]
// item inside a CREATE TABLE (...) column/constraint list.
type CreateTableLikeClause struct {
	SourceTable        string
	InsertAt           int  // index in CreateTableStmt.Columns where this LIKE clause appeared
	IncludeDefaults    bool // INCLUDING DEFAULTS / ALL
	IncludeConstraints bool // INCLUDING CONSTRAINTS / ALL
	IncludeIndexes     bool // INCLUDING INDEXES / ALL
	IncludeGenerated   bool // INCLUDING GENERATED / ALL
}

// CreateTableStmt represents:
// CREATE [UNLOGGED | [LOCAL] TEMP | TEMPORARY] TABLE [IF NOT EXISTS] name
//
//	[(col type [NOT NULL | NULL] [PRIMARY KEY] | LIKE src [INCLUDING|EXCLUDING ...], ...)]
//	[ENGINE = document|row|column|hybrid|vector]
//	[WITH (key = val, ...)]
type CreateTableStmt struct {
	Name            string
	Temporary       bool
	Unlogged        bool
	IfNotExists     bool
	Columns         []ColumnDef
	HasColumnList   bool // true when (...) was explicitly written, including empty ()
	Likes           []CreateTableLikeClause
	TablePrimaryKey string // deferred table-level PRIMARY KEY column resolved after LIKE expansion
	Checks          []CheckConstraintDef
	ForeignKeys     []ForeignKeyConstraintDef
	Engine          string
	HasEngine       bool
	OrderBy         []string
	Options         []DDLOption
	AsSelect        *SelectStmt
	WithNoData      bool
	PartitionBy     *PartitionSpec
	PartitionOf     *PartitionOfSpec
	NumParam        int
}

func (*CreateTableStmt) stmtNode() {}

// DropTableStmt represents DROP TABLE [IF EXISTS] name.
type DropTableStmt struct {
	Name     string
	IfExists bool
}

func (*DropTableStmt) stmtNode() {}

// IndexKind classifies the physical index family declared by CREATE INDEX.
type IndexKind uint8

const (
	IndexKindBTree IndexKind = iota
	IndexKindText
	IndexKindVector
)

// IndexColumnSpec represents one column (or dotted field path) and optional
// direction in a CREATE INDEX statement.
type IndexColumnSpec struct {
	Column string
	Desc   bool
}

// CreateIndexStmt represents:
// CREATE [UNIQUE | TEXT | VECTOR] INDEX [IF NOT EXISTS] name
//
//	ON table (col [ASC|DESC], ...) [WITH (key = val, ...)] [WHERE predicate]
type CreateIndexStmt struct {
	Name        string
	Table       string
	Kind        IndexKind
	Unique      bool
	IfNotExists bool
	Columns     []IndexColumnSpec
	Options     []DDLOption
	Where       Expr
	// Concurrently records CREATE INDEX CONCURRENTLY. TreeDB builds indexes
	// synchronously, so outside a transaction block it is a no-op.
	Concurrently bool
}

func (*CreateIndexStmt) stmtNode() {}

// ShowTablesStmt represents SHOW TABLES.
type ShowTablesStmt struct{}

func (*ShowTablesStmt) stmtNode() {}

// DropIndexStmt represents DROP INDEX [IF EXISTS] name ON table, or the
// PostgreSQL form DROP INDEX [CONCURRENTLY] [IF EXISTS] name [, ...]
// [CASCADE | RESTRICT]. When Table is empty the owning table of each name is
// resolved from the catalog at execution time.
type DropIndexStmt struct {
	Name     string
	Table    string
	IfExists bool
	// ExtraNames holds the second and later names of a multi-name DROP INDEX
	// (only valid when Table is empty).
	ExtraNames   []string
	Concurrently bool
	Cascade      bool
}

func (*DropIndexStmt) stmtNode() {}

// ReindexStmt represents REINDEX TABLE table or REINDEX INDEX name ON table.
type ReindexStmt struct {
	Kind  string // "TABLE" or "INDEX"
	Name  string // index name when Kind == "INDEX"
	Table string
}

func (*ReindexStmt) stmtNode() {}

// TruncateTableStmt represents TRUNCATE [TABLE] table.
type TruncateTableStmt struct {
	Table string
}

func (*TruncateTableStmt) stmtNode() {}

// AlterTableAddColumnStmt represents ALTER TABLE table ADD [COLUMN] col_def.
type AlterTableAddColumnStmt struct {
	Table  string
	Column ColumnDef
}

func (*AlterTableAddColumnStmt) stmtNode() {}

// AlterTableActionKind identifies one comma-separated ALTER TABLE action.
type AlterTableActionKind uint8

const (
	AlterActionDropColumn AlterTableActionKind = iota + 1
	AlterActionSetDefault
	AlterActionDropDefault
	AlterActionSetNotNull
	AlterActionDropNotNull
	AlterActionSetType
	AlterActionAddCheck
	AlterActionAddForeignKey
	AlterActionDropConstraint
	AlterActionAttachPartition
	AlterActionDetachPartition
)

// AlterTableAction is one action of an AlterTableStmt.
type AlterTableAction struct {
	Kind               AlterTableActionKind
	Column             string
	IfExists           bool   // DROP COLUMN / DROP CONSTRAINT IF EXISTS
	Cascade            bool   // DROP COLUMN / DROP CONSTRAINT ... CASCADE (RESTRICT is the default)
	Default            Expr   // SET DEFAULT expression
	TypeName           string // SET DATA TYPE target (normalized uppercase)
	VectorDims         int
	Using              Expr // optional TYPE ... USING expression
	ConstraintName     string
	Check              *CheckConstraintDef
	ForeignKey         *ForeignKeyConstraintDef
	PartitionName      string
	PartitionBound     *PartitionBoundSpec
	DetachConcurrently bool
	DetachFinalize     bool
}

// SetConstraintsStmt represents SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }.
type SetConstraintsStmt struct {
	All      bool
	Names    []string
	Deferred bool
}

func (*SetConstraintsStmt) stmtNode() {}

// AlterTableStmt represents ALTER TABLE t action [, action ...] where every
// action is DROP COLUMN or ALTER COLUMN (ADD COLUMN uses AlterTableAddColumnStmt).
type AlterTableStmt struct {
	Table    string
	IfExists bool
	Actions  []AlterTableAction
}

func (*AlterTableStmt) stmtNode() {}

// CreateViewStmt represents CREATE [OR REPLACE] VIEW name AS SELECT ...
type CreateViewStmt struct {
	Name       string
	OrReplace  bool
	QuerySQL   string
	Query      *SelectStmt
	SearchPath []string
}

func (*CreateViewStmt) stmtNode() {}

// DropViewStmt represents DROP VIEW [IF EXISTS] name.
type DropViewStmt struct {
	Name     string
	IfExists bool
}

func (*DropViewStmt) stmtNode() {}

// MultiStmt represents a ';'-separated batch of raw SQL statements.
type MultiStmt struct {
	RawStmts []string
}

func (*MultiStmt) stmtNode() {}

// IdentExpr represents a simple or dotted identifier path (e.g. user.country or "user.country").
type IdentExpr struct {
	Parts []string
}

func (*IdentExpr) exprNode() {}

// Path joins identifier parts with '.'.
func (e *IdentExpr) Path() string {
	if len(e.Parts) == 1 {
		return e.Parts[0]
	}
	return strings.Join(e.Parts, ".")
}

// LiteralExpr represents a constant SQL literal value.
type LiteralExpr struct {
	Val       query.Value
	AsPGArray bool
}

func (*LiteralExpr) exprNode() {}

// ParamExpr represents a bound parameter placeholder (? or $N), 0-based Index.
type ParamExpr struct {
	Index int
}

func (*ParamExpr) exprNode() {}

// BinaryExpr represents a binary operation.
type BinaryExpr struct {
	Op    query.BinaryOp
	Left  Expr
	Right Expr
}

func (*BinaryExpr) exprNode() {}

// UnaryExpr represents a unary operation (NOT, -, IS NULL, IS NOT NULL).
type UnaryExpr struct {
	Op    query.UnaryOp
	Child Expr
}

func (*UnaryExpr) exprNode() {}

// InExpr represents expr [NOT] IN (e1, e2, ...).
type InExpr struct {
	Child   Expr
	List    []Expr
	Negated bool
}

func (*InExpr) exprNode() {}

// BetweenExpr represents expr [NOT] BETWEEN low AND high.
type BetweenExpr struct {
	Child   Expr
	Low     Expr
	High    Expr
	Negated bool
}

func (*BetweenExpr) exprNode() {}

// LikeExpr represents expr [NOT] LIKE / ILIKE pattern.
type LikeExpr struct {
	Child           Expr
	Pattern         Expr
	CaseInsensitive bool
	Negated         bool
}

func (*LikeExpr) exprNode() {}

// JSONPathExpr represents PostgreSQL-style JSON path navigation (doc->'a'->>'b').
type JSONPathExpr struct {
	Target Expr
	Path   []string
	AsText bool
}

func (*JSONPathExpr) exprNode() {}

// FuncExpr represents a SQL function or aggregate call (e.g. COUNT(*), SUM(x), MATCH(...), VECTOR_DISTANCE(...)).
type FuncExpr struct {
	Name        string // normalized uppercase
	Args        []Expr
	Distinct    bool
	Star        bool
	OrderBy     []OrderByItem // optional ORDER BY inside aggregate call (e.g. array_agg(x ORDER BY y))
	WithinGroup []OrderByItem // optional WITHIN GROUP (ORDER BY ...) for ordered-set aggregates
}

func (*FuncExpr) exprNode() {}

// CastExpr represents CAST(expr AS targetType), expr::targetType, or a typed string literal.
type CastExpr struct {
	Expr       Expr
	TargetType string // normalized uppercase
}

func (*CastExpr) exprNode() {}

// ArrayExpr represents a PostgreSQL ARRAY[e1, e2, ...] constructor literal.
type ArrayExpr struct {
	Elements []Expr
}

func (*ArrayExpr) exprNode() {}

// SubscriptExpr represents 1-based PostgreSQL array subscripting: target[index].
type SubscriptExpr struct {
	Target Expr
	Index  Expr
}

func (*SubscriptExpr) exprNode() {}

// CaseWhen is one WHEN cond THEN result branch in a CASE expression.
type CaseWhen struct {
	Cond   Expr
	Result Expr
}

// CaseExpr represents CASE [operand] WHEN ... THEN ... [ELSE ...] END.
type CaseExpr struct {
	Operand Expr
	Whens   []CaseWhen
	Else    Expr
}

func (*CaseExpr) exprNode() {}

// SubqueryExpr represents a scalar subquery: (SELECT ...).
type SubqueryExpr struct {
	Query *SelectStmt
}

func (*SubqueryExpr) exprNode() {}

// InSubqueryExpr represents expr [NOT] IN (SELECT ...).
type InSubqueryExpr struct {
	Child   Expr
	Query   *SelectStmt
	Negated bool
}

func (*InSubqueryExpr) exprNode() {}

// ExistsExpr represents [NOT] EXISTS (SELECT ...).
type ExistsExpr struct {
	Query   *SelectStmt
	Negated bool
}

func (*ExistsExpr) exprNode() {}

// WindowSpec represents OVER ([PARTITION BY ...] [ORDER BY ...] [frame_clause]).
type WindowSpec struct {
	PartitionBy []Expr
	OrderBy     []OrderByItem
	Frame       *WindowFrame
}

// WindowExpr represents a window function call: func(...) OVER (...).
type WindowExpr struct {
	Func *FuncExpr
	Over *WindowSpec
}

func (*WindowExpr) exprNode() {}
