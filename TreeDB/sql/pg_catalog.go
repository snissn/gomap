package sql

import (
	"context"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

const (
	pgNamespaceCatalogOID int64 = 11
	pgNamespacePublicOID  int64 = 2200
	pgNamespaceInfoOID    int64 = 13405
)

type pgCatalogTypeDef struct {
	oid      int64
	name     string
	typlen   int64
	category string
	typelem  int64
	typarray int64
}

var pgCatalogBuiltinTypes = []pgCatalogTypeDef{
	{oid: 16, name: "bool", typlen: 1, category: "B", typarray: 1000},
	{oid: 17, name: "bytea", typlen: -1, category: "U", typarray: 1001},
	{oid: 19, name: "name", typlen: 64, category: "S", typarray: 1003},
	{oid: 20, name: "int8", typlen: 8, category: "N", typarray: 1016},
	{oid: 21, name: "int2", typlen: 2, category: "N", typarray: 1005},
	{oid: 23, name: "int4", typlen: 4, category: "N", typarray: 1007},
	{oid: 25, name: "text", typlen: -1, category: "S", typarray: 1009},
	{oid: 26, name: "oid", typlen: 4, category: "N", typarray: 1028},
	{oid: 114, name: "json", typlen: -1, category: "U", typarray: 199},
	{oid: 700, name: "float4", typlen: 4, category: "N", typarray: 1021},
	{oid: 701, name: "float8", typlen: 8, category: "N", typarray: 1022},
	{oid: 1043, name: "varchar", typlen: -1, category: "S", typarray: 1015},
	{oid: 1082, name: "date", typlen: 4, category: "D", typarray: 1182},
	{oid: 1114, name: "timestamp", typlen: 8, category: "D", typarray: 1115},
	{oid: 1184, name: "timestamptz", typlen: 8, category: "D", typarray: 1185},
	{oid: 1700, name: "numeric", typlen: -1, category: "N", typarray: 1231},
	{oid: 2950, name: "uuid", typlen: 16, category: "U", typarray: 2951},
	{oid: 3802, name: "jsonb", typlen: -1, category: "U", typarray: 3807},
	// Array types commonly queried by pgx/psycopg/ORMs.
	{oid: 199, name: "_json", typlen: -1, category: "A", typelem: 114},
	{oid: 1000, name: "_bool", typlen: -1, category: "A", typelem: 16},
	{oid: 1001, name: "_bytea", typlen: -1, category: "A", typelem: 17},
	{oid: 1003, name: "_name", typlen: -1, category: "A", typelem: 19},
	{oid: 1005, name: "_int2", typlen: -1, category: "A", typelem: 21},
	{oid: 1007, name: "_int4", typlen: -1, category: "A", typelem: 23},
	{oid: 1009, name: "_text", typlen: -1, category: "A", typelem: 25},
	{oid: 1015, name: "_varchar", typlen: -1, category: "A", typelem: 1043},
	{oid: 1016, name: "_int8", typlen: -1, category: "A", typelem: 20},
	{oid: 1021, name: "_float4", typlen: -1, category: "A", typelem: 700},
	{oid: 1022, name: "_float8", typlen: -1, category: "A", typelem: 701},
	{oid: 1028, name: "_oid", typlen: -1, category: "A", typelem: 26},
	{oid: 1231, name: "_numeric", typlen: -1, category: "A", typelem: 1700},
	{oid: 3807, name: "_jsonb", typlen: -1, category: "A", typelem: 3802},
}

func normalizeVirtualCatalogName(name string) string {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case "pg_catalog.pg_namespace", "pg_namespace":
		return "pg_catalog.pg_namespace"
	case "pg_catalog.pg_type", "pg_type":
		return "pg_catalog.pg_type"
	case "pg_catalog.pg_class", "pg_class":
		return "pg_catalog.pg_class"
	case "pg_catalog.pg_attribute", "pg_attribute":
		return "pg_catalog.pg_attribute"
	case "pg_catalog.pg_index", "pg_index":
		return "pg_catalog.pg_index"
	case "information_schema.tables":
		return "information_schema.tables"
	case "information_schema.columns":
		return "information_schema.columns"
	case "information_schema.schemata":
		return "information_schema.schemata"
	default:
		return ""
	}
}

// isVirtualCatalogTable reports whether name refers to a built-in virtual
// pg_catalog or information_schema metadata view.
func isVirtualCatalogTable(name string) bool {
	return normalizeVirtualCatalogName(name) != ""
}

// resolvesToVirtualCatalog reports whether name resolves to a built-in virtual
// catalog view rather than a physical collection or persisted user view.
func resolvesToVirtualCatalog(ctx context.Context, mgr *collections.CollectionManager, name string) bool {
	if !isVirtualCatalogTable(name) {
		return false
	}
	if mgr != nil {
		if _, err := mgr.OpenCollection(name); err == nil {
			return false
		}
		if _, ok, err := lookupView(ctx, mgr, name); err == nil && ok {
			return false
		}
	}
	return true
}

func stableCatalogOID(kind, name string) int64 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(kind))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(name))
	// Keep user relation OIDs in PostgreSQL's standard >= 16384 range.
	return 16384 + int64(h.Sum32()&0x3fffffff)
}

func splitCatalogRelationName(full string) (schema, rel string) {
	if idx := strings.IndexByte(full, '.'); idx > 0 && idx < len(full)-1 {
		return full[:idx], full[idx+1:]
	}
	return "public", full
}

func catalogNamespaceOID(schema string) int64 {
	switch schema {
	case "pg_catalog":
		return pgNamespaceCatalogOID
	case "public":
		return pgNamespacePublicOID
	case "information_schema":
		return pgNamespaceInfoOID
	default:
		return stableCatalogOID("namespace", schema)
	}
}

func collectCatalogUserSchemas(cols []*collections.Collection, views []string) []string {
	seen := map[string]struct{}{
		"pg_catalog":         {},
		"public":             {},
		"information_schema": {},
	}
	var extra []string
	add := func(full string) {
		schema, _ := splitCatalogRelationName(full)
		if schema == "" {
			return
		}
		if _, ok := seen[schema]; ok {
			return
		}
		seen[schema] = struct{}{}
		extra = append(extra, schema)
	}
	for _, col := range cols {
		add(col.Name())
	}
	for _, vn := range views {
		add(vn)
	}
	sort.Strings(extra)
	return extra
}

type catalogOIDKey struct {
	kind string
	name string
}

type catalogOIDAllocator struct {
	oids map[catalogOIDKey]int64
	used map[int64]struct{}
}

func buildCatalogOIDAllocator(cols []*collections.Collection, views []string) *catalogOIDAllocator {
	a := &catalogOIDAllocator{
		oids: make(map[catalogOIDKey]int64),
		used: map[int64]struct{}{
			pgNamespaceCatalogOID: {},
			pgNamespacePublicOID:  {},
			pgNamespaceInfoOID:    {},
		},
	}
	assign := func(kind, name string) {
		k := catalogOIDKey{kind: kind, name: name}
		if _, ok := a.oids[k]; ok {
			return
		}
		oid := stableCatalogOID(kind, name)
		for {
			if _, taken := a.used[oid]; !taken {
				break
			}
			oid++
			if oid < 16384 || oid > 0x7fffffff {
				oid = 16384
			}
		}
		a.oids[k] = oid
		a.used[oid] = struct{}{}
	}
	for _, schema := range collectCatalogUserSchemas(cols, views) {
		assign("namespace", schema)
	}
	for _, col := range cols {
		meta := col.Meta()
		assign("table", meta.Name)
		if meta.Options.RowSchema != nil {
			for _, sc := range meta.Options.RowSchema.Columns {
				if sc.PrimaryKey {
					assign("pkey", meta.Name)
					break
				}
			}
		}
		idxNames := make([]string, 0, len(meta.Indexes)+len(meta.TextIndexes)+len(meta.VectorIndexes))
		for _, idx := range meta.Indexes {
			idxNames = append(idxNames, idx.Name)
		}
		for _, idx := range meta.TextIndexes {
			idxNames = append(idxNames, idx.Name)
		}
		for _, idx := range meta.VectorIndexes {
			idxNames = append(idxNames, idx.Name)
		}
		sort.Strings(idxNames)
		for _, iname := range idxNames {
			assign("index", meta.Name+"."+iname)
		}
	}
	for _, vn := range views {
		assign("view", vn)
	}
	return a
}

func (a *catalogOIDAllocator) get(kind, name string) int64 {
	if kind == "namespace" {
		switch name {
		case "pg_catalog":
			return pgNamespaceCatalogOID
		case "public":
			return pgNamespacePublicOID
		case "information_schema":
			return pgNamespaceInfoOID
		}
	}
	if oid, ok := a.oids[catalogOIDKey{kind: kind, name: name}]; ok {
		return oid
	}
	return stableCatalogOID(kind, name)
}

func rowColTypeToCatalogMeta(t collections.RowColumnType) (oid int64, typlen int64, dataType, udtName string) {
	switch t {
	case collections.RowColInt64, collections.RowColUint64:
		return 20, 8, "bigint", "int8"
	case collections.RowColFloat64:
		return 701, 8, "double precision", "float8"
	case collections.RowColBool:
		return 16, 1, "boolean", "bool"
	case collections.RowColString:
		return 25, -1, "text", "text"
	case collections.RowColBytes:
		return 17, -1, "bytea", "bytea"
	case collections.RowColJSON:
		return 3802, -1, "jsonb", "jsonb"
	case collections.RowColFloat32Vector:
		return 1021, -1, "ARRAY", "_float4"
	default:
		return 25, -1, "text", "text"
	}
}

func (ec *extendedExecCtx) loadVirtualCatalogMemTable(name, alias string) (*memTable, error) {
	canon := normalizeVirtualCatalogName(name)
	if canon == "" {
		return nil, collections.ErrCollectionNotFound
	}
	dbName := DatabaseNameFromContext(ec.ctx)
	if dbName == "" {
		dbName = "treedb"
	}

	var tbl *memTable
	var err error
	switch canon {
	case "pg_catalog.pg_namespace":
		tbl, err = buildPGNamespaceTable(ec.ctx, ec.mgr)
	case "pg_catalog.pg_type":
		tbl = buildPGTypeTable()
	case "pg_catalog.pg_class":
		tbl, err = buildPGClassTable(ec)
	case "pg_catalog.pg_attribute":
		tbl, err = buildPGAttributeTable(ec)
	case "pg_catalog.pg_index":
		tbl, err = buildPGIndexTable(ec.ctx, ec.mgr)
	case "information_schema.tables":
		tbl, err = buildInfoSchemaTables(ec.ctx, ec.mgr, dbName)
	case "information_schema.columns":
		tbl, err = buildInfoSchemaColumns(ec, dbName)
	case "information_schema.schemata":
		tbl, err = buildInfoSchemaSchemata(ec.ctx, ec.mgr, dbName)
	default:
		return nil, collections.ErrCollectionNotFound
	}
	if err != nil {
		return nil, err
	}
	if ec.budget != nil {
		for _, row := range tbl.rows {
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
		}
	}
	tbl.databaseName = dbName
	return tbl.cloneWithAlias(alias, name), nil
}

func buildPGNamespaceTable(ctx context.Context, mgr *collections.CollectionManager) (*memTable, error) {
	tbl := newMemTable([]string{"oid", "nspname", "nspowner"})
	tbl.rows = [][]query.Value{
		{query.Int64Value(pgNamespaceCatalogOID), query.StringValue("pg_catalog"), query.Int64Value(10)},
		{query.Int64Value(pgNamespacePublicOID), query.StringValue("public"), query.Int64Value(10)},
		{query.Int64Value(pgNamespaceInfoOID), query.StringValue("information_schema"), query.Int64Value(10)},
	}
	cols, views, err := listCatalogUserCollections(ctx, mgr)
	if err != nil {
		return nil, err
	}
	oids := buildCatalogOIDAllocator(cols, views)
	allSchemas, _, err := mergeCatalogUserSchemas(mgr, cols, views)
	if err != nil {
		return nil, err
	}
	for _, schema := range allSchemas {
		tbl.rows = append(tbl.rows, []query.Value{
			query.Int64Value(oids.get("namespace", schema)),
			query.StringValue(schema),
			query.Int64Value(10),
		})
	}
	return tbl, nil
}

func buildPGTypeTable() *memTable {
	tbl := newMemTable([]string{
		"oid", "typname", "typnamespace", "typlen", "typtype",
		"typcategory", "typelem", "typarray", "typbasetype", "typnotnull",
	})
	tbl.rows = make([][]query.Value, 0, len(pgCatalogBuiltinTypes))
	for _, td := range pgCatalogBuiltinTypes {
		tbl.rows = append(tbl.rows, []query.Value{
			query.Int64Value(td.oid),
			query.StringValue(td.name),
			query.Int64Value(pgNamespaceCatalogOID),
			query.Int64Value(td.typlen),
			query.StringValue("b"),
			query.StringValue(td.category),
			query.Int64Value(td.typelem),
			query.Int64Value(td.typarray),
			query.Int64Value(0),
			query.BoolValue(false),
		})
	}
	return tbl
}

func listCatalogUserCollections(ctx context.Context, mgr *collections.CollectionManager) ([]*collections.Collection, []string, error) {
	if mgr == nil {
		return nil, nil, nil
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, nil, err
	}
	names := make([]string, 0, len(metas))
	for _, m := range metas {
		if isReservedInternalCollection(m.Name) || strings.HasPrefix(m.Name, "__treedb_sql_alter_") {
			continue
		}
		names = append(names, m.Name)
	}
	sort.Strings(names)
	cols := make([]*collections.Collection, 0, len(names))
	for _, n := range names {
		col, err := mgr.OpenCollection(n)
		if err != nil {
			continue
		}
		cols = append(cols, col)
	}
	views, err := listCatalogViewNames(ctx, mgr)
	if err != nil {
		return cols, nil, nil
	}
	return cols, views, nil
}

func listCatalogViewNames(ctx context.Context, mgr *collections.CollectionManager) ([]string, error) {
	if mgr == nil {
		return nil, nil
	}
	vcol, err := mgr.OpenCollection(reservedViewsCollection)
	if err != nil {
		return nil, nil
	}
	var names []string
	opts := collections.PrimaryKeyRangeScanOptions{}
	for {
		var lastID []byte
		truncated, err := vcol.ScanBorrowedDocumentsRangeFuncContext(ctx, opts, 10000, func(rec collections.BorrowedDocumentRecord) (bool, error) {
			if len(rec.ID) > 0 {
				names = append(names, string(rec.ID))
				lastID = append(lastID[:0], rec.ID...)
			}
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if !truncated || len(lastID) == 0 {
			break
		}
		opts.Start = append([]byte(nil), lastID...)
		opts.StartInclusive = false
		opts.HasStart = true
	}
	sort.Strings(names)
	return names, nil
}

type catalogColumnInfo struct {
	name     string
	oid      int64
	typlen   int64
	notNull  bool
	dataType string
	udtName  string
}

func typedColumnTypeToCatalogMeta(t collections.ColumnStoreValueType) (oid int64, typlen int64, dataType, udtName string) {
	switch t {
	case collections.ColumnStoreValueInt8, collections.ColumnStoreValueInt16:
		return 21, 2, "smallint", "int2"
	case collections.ColumnStoreValueInt32:
		return 23, 4, "integer", "int4"
	case collections.ColumnStoreValueInt64, collections.ColumnStoreValueUint8, collections.ColumnStoreValueUint16, collections.ColumnStoreValueUint32, collections.ColumnStoreValueUint64:
		return 20, 8, "bigint", "int8"
	case collections.ColumnStoreValueFloat32:
		return 700, 4, "real", "float4"
	case collections.ColumnStoreValueDouble:
		return 701, 8, "double precision", "float8"
	case collections.ColumnStoreValueBool:
		return 16, 1, "boolean", "bool"
	case collections.ColumnStoreValueBytes:
		return 17, -1, "bytea", "bytea"
	case collections.ColumnStoreValueFloat32Vector:
		return 1021, -1, "ARRAY", "_float4"
	case collections.ColumnStoreValueString:
		return 25, -1, "text", "text"
	default:
		return 25, -1, "text", "text"
	}
}

func catalogColumnsForMeta(meta collections.CollectionMeta) []catalogColumnInfo {
	if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
		out := make([]catalogColumnInfo, 0, len(meta.Options.RowSchema.Columns))
		for _, sc := range meta.Options.RowSchema.Columns {
			oid, typlen, dataType, udtName := rowColDefToCatalogMeta(sc)
			out = append(out, catalogColumnInfo{
				name:     sc.Name,
				oid:      oid,
				typlen:   typlen,
				notNull:  !sc.Nullable || sc.PrimaryKey,
				dataType: dataType,
				udtName:  udtName,
			})
		}
		return out
	}
	if meta.Options.DeclaredColumns != nil {
		typedByName := make(map[string]collections.ColumnStoreColumn)
		if meta.Options.ColumnStore != nil {
			for _, tc := range meta.Options.ColumnStore.Columns {
				typedByName[tc.Name] = tc
				if tc.Path != "" {
					typedByName[tc.Path] = tc
				}
			}
		}
		if meta.Options.ColumnSidecars != nil {
			for _, tc := range meta.Options.ColumnSidecars.Columns {
				typedByName[tc.Name] = tc
				if tc.Path != "" {
					typedByName[tc.Path] = tc
				}
			}
		}
		declared := *meta.Options.DeclaredColumns
		out := make([]catalogColumnInfo, 0, len(declared))
		for _, name := range declared {
			oid, typlen, dataType, udtName := int64(25), int64(-1), "text", "text"
			notNull := name == "_id"
			if tc, ok := typedByName[name]; ok {
				oid, typlen, dataType, udtName = typedColumnTypeToCatalogMeta(tc.ValueType)
				notNull = notNull || !tc.Nullable
			}
			out = append(out, catalogColumnInfo{
				name:     name,
				oid:      oid,
				typlen:   typlen,
				notNull:  notNull,
				dataType: dataType,
				udtName:  udtName,
			})
		}
		return out
	}
	return []catalogColumnInfo{
		{name: "_id", oid: 25, typlen: -1, notNull: true, dataType: "text", udtName: "text"},
		{name: "_doc", oid: 3802, typlen: -1, notNull: false, dataType: "jsonb", udtName: "jsonb"},
	}
}

// VirtualCatalogColumn describes a single column of a built-in virtual
// pg_catalog or information_schema metadata view for wire-protocol Describe.
type VirtualCatalogColumn struct {
	Name string
	OID  uint32
}

// VirtualCatalogColumns returns the fixed column names and PostgreSQL type OIDs
// for name when it resolves to a built-in virtual catalog view (i.e. not
// shadowed by a physical collection or persisted user view).
func VirtualCatalogColumns(ctx context.Context, mgr *collections.CollectionManager, name string) ([]VirtualCatalogColumn, bool) {
	if !resolvesToVirtualCatalog(ctx, mgr, name) {
		return nil, false
	}
	canon := normalizeVirtualCatalogName(name)
	defs := virtualCatalogColumnDefs(canon)
	if len(defs) == 0 {
		return nil, false
	}
	out := make([]VirtualCatalogColumn, len(defs))
	for i, d := range defs {
		out[i] = VirtualCatalogColumn{
			Name: d.name,
			OID:  uint32(d.oid),
		}
	}
	return out, true
}

func virtualCatalogColumnDefs(canon string) []catalogColumnInfo {
	int8Col := func(name string) catalogColumnInfo {
		return catalogColumnInfo{name: name, oid: 20, typlen: 8, notNull: true, dataType: "bigint", udtName: "int8"}
	}
	float8Col := func(name string) catalogColumnInfo {
		return catalogColumnInfo{name: name, oid: 701, typlen: 8, notNull: true, dataType: "double precision", udtName: "float8"}
	}
	boolCol := func(name string) catalogColumnInfo {
		return catalogColumnInfo{name: name, oid: 16, typlen: 1, notNull: true, dataType: "boolean", udtName: "bool"}
	}
	textCol := func(name string, notNull bool) catalogColumnInfo {
		return catalogColumnInfo{name: name, oid: 25, typlen: -1, notNull: notNull, dataType: "text", udtName: "text"}
	}
	switch canon {
	case "pg_catalog.pg_namespace":
		return []catalogColumnInfo{int8Col("oid"), textCol("nspname", true), int8Col("nspowner")}
	case "pg_catalog.pg_type":
		return []catalogColumnInfo{
			int8Col("oid"), textCol("typname", true), int8Col("typnamespace"), int8Col("typlen"),
			textCol("typtype", true), textCol("typcategory", true), int8Col("typelem"),
			int8Col("typarray"), int8Col("typbasetype"), boolCol("typnotnull"),
		}
	case "pg_catalog.pg_class":
		return []catalogColumnInfo{
			int8Col("oid"), textCol("relname", true), int8Col("relnamespace"), textCol("relkind", true),
			textCol("relpersistence", true), boolCol("relhasindex"), int8Col("relnatts"),
			float8Col("reltuples"), int8Col("relpages"),
		}
	case "pg_catalog.pg_attribute":
		return []catalogColumnInfo{
			int8Col("attrelid"), textCol("attname", true), int8Col("atttypid"), int8Col("attlen"),
			int8Col("attnum"), boolCol("attnotnull"), boolCol("atthasdef"), boolCol("attisdropped"),
		}
	case "pg_catalog.pg_index":
		return []catalogColumnInfo{
			int8Col("indexrelid"), int8Col("indrelid"), int8Col("indnatts"),
			boolCol("indisunique"), boolCol("indisprimary"), boolCol("indisvalid"),
		}
	case "information_schema.tables":
		return []catalogColumnInfo{
			textCol("table_catalog", true), textCol("table_schema", true),
			textCol("table_name", true), textCol("table_type", true),
		}
	case "information_schema.columns":
		return []catalogColumnInfo{
			textCol("table_catalog", true), textCol("table_schema", true), textCol("table_name", true),
			textCol("column_name", true), int8Col("ordinal_position"), textCol("column_default", false),
			textCol("is_nullable", true), textCol("data_type", true), textCol("udt_name", true),
		}
	case "information_schema.schemata":
		return []catalogColumnInfo{
			textCol("catalog_name", true), textCol("schema_name", true), textCol("schema_owner", true),
		}
	default:
		return nil
	}
}

func catalogColumnsForRelation(ec *extendedExecCtx, relName string, useExtendedSchemaless bool, visitedViews map[string]struct{}) ([]catalogColumnInfo, error) {
	if relName == "" {
		return nil, nil
	}
	if ec != nil && ec.mgr != nil {
		if col, err := ec.mgr.OpenCollection(relName); err == nil {
			meta := col.Meta()
			hasExplicitSchema := (meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0) ||
				meta.Options.DeclaredColumns != nil
			if !hasExplicitSchema && useExtendedSchemaless {
				tbl, lErr := ec.loadCollectionToMemTable(col, col.Name(), "")
				if lErr != nil {
					return nil, lErr
				}
				if tbl != nil {
					out := make([]catalogColumnInfo, 0, len(tbl.columns))
					for i, colName := range tbl.columns {
						if tbl.isHidden(i) {
							continue
						}
						out = append(out, catalogColumnInfo{
							name:     colName,
							oid:      25,
							typlen:   -1,
							notNull:  colName == "_id",
							dataType: "text",
							udtName:  "text",
						})
					}
					return out, nil
				}
			}
			cols := catalogColumnsForMeta(meta)
			hasID := false
			for _, c := range cols {
				if c.name == "_id" {
					hasID = true
					break
				}
			}
			if !hasID {
				out := make([]catalogColumnInfo, 0, len(cols)+1)
				out = append(out, catalogColumnInfo{name: "_id", oid: 25, typlen: -1, notNull: true, dataType: "text", udtName: "text"})
				out = append(out, cols...)
				return out, nil
			}
			return cols, nil
		}
		cols, vErr := catalogColumnsForView(ec, relName, visitedViews)
		if vErr != nil {
			return nil, vErr
		}
		if len(cols) > 0 {
			return cols, nil
		}
	}
	if canon := normalizeVirtualCatalogName(relName); canon != "" {
		return virtualCatalogColumnDefs(canon), nil
	}
	return nil, nil
}

func catalogMetaForPGTypeName(typeName string) catalogColumnInfo {
	t := strings.ToUpper(strings.TrimSpace(typeName))
	if idx := strings.IndexByte(t, '('); idx >= 0 {
		t = strings.TrimSpace(t[:idx])
	}
	switch t {
	case "SMALLINT", "INT2":
		return catalogColumnInfo{oid: 21, typlen: 2, dataType: "smallint", udtName: "int2"}
	case "INT", "INTEGER", "INT4":
		return catalogColumnInfo{oid: 23, typlen: 4, dataType: "integer", udtName: "int4"}
	case "BIGINT", "INT8":
		return catalogColumnInfo{oid: 20, typlen: 8, dataType: "bigint", udtName: "int8"}
	case "REAL", "FLOAT4":
		return catalogColumnInfo{oid: 700, typlen: 4, dataType: "real", udtName: "float4"}
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT", "FLOAT8", "NUMERIC", "DECIMAL":
		return catalogColumnInfo{oid: 701, typlen: 8, dataType: "double precision", udtName: "float8"}
	case "BOOL", "BOOLEAN":
		return catalogColumnInfo{oid: 16, typlen: 1, dataType: "boolean", udtName: "bool"}
	case "BYTEA", "BLOB":
		return catalogColumnInfo{oid: 17, typlen: -1, dataType: "bytea", udtName: "bytea"}
	case "JSON", "JSONB":
		return catalogColumnInfo{oid: 3802, typlen: -1, dataType: "jsonb", udtName: "jsonb"}
	default:
		return catalogColumnInfo{oid: 25, typlen: -1, dataType: "text", udtName: "text"}
	}
}

func isCatalogIntOID(oid int64) bool {
	return oid == 20 || oid == 21 || oid == 23
}

func isCatalogFloatOID(oid int64) bool {
	return oid == 700 || oid == 701
}

func inferViewExprCatalogMeta(e Expr, baseByName, baseByQualified map[string]catalogColumnInfo) catalogColumnInfo {
	textMeta := catalogColumnInfo{oid: 25, typlen: -1, dataType: "text", udtName: "text"}
	int8Meta := catalogColumnInfo{oid: 20, typlen: 8, dataType: "bigint", udtName: "int8"}
	float8Meta := catalogColumnInfo{oid: 701, typlen: 8, dataType: "double precision", udtName: "float8"}
	boolMeta := catalogColumnInfo{oid: 16, typlen: 1, dataType: "boolean", udtName: "bool"}
	byteaMeta := catalogColumnInfo{oid: 17, typlen: -1, dataType: "bytea", udtName: "bytea"}

	switch x := e.(type) {
	case *IdentExpr:
		if len(x.Parts) == 0 {
			return textMeta
		}
		field := strings.ToLower(x.Parts[len(x.Parts)-1])
		if len(x.Parts) >= 2 {
			qual := strings.ToLower(x.Parts[len(x.Parts)-2])
			if bc, ok := baseByQualified[qual+"."+field]; ok {
				return bc
			}
		}
		if bc, ok := baseByName[field]; ok {
			return bc
		}
		return textMeta
	case *LiteralExpr:
		switch x.Val.Kind {
		case query.KindInt64, query.KindUint64:
			return int8Meta
		case query.KindFloat64:
			return float8Meta
		case query.KindBool:
			return boolMeta
		case query.KindBytes:
			return byteaMeta
		default:
			return textMeta
		}
	case *CastExpr:
		return catalogMetaForPGTypeName(x.TargetType)
	case *WindowExpr:
		if x.Func != nil {
			m := inferViewExprCatalogMeta(x.Func, baseByName, baseByQualified)
			m.notNull = false
			return m
		}
		return textMeta
	case *FuncExpr:
		switch strings.ToUpper(x.Name) {
		case "COUNT", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH",
			"STRPOS", "POSITION", "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE":
			return int8Meta
		case "AVG", "STDDEV", "VARIANCE", "BM25_SCORE", "VECTOR_DISTANCE",
			"ROUND", "SQRT", "LN", "LOG", "EXP", "POWER", "POW",
			"SIN", "COS", "TAN", "PERCENT_RANK", "CUME_DIST":
			return float8Meta
		case "BOOL_AND", "BOOL_OR":
			return boolMeta
		case "SUM", "MIN", "MAX", "ABS", "COALESCE", "NULLIF", "FIRST_VALUE", "LAST_VALUE", "LAG", "LEAD":
			for _, arg := range x.Args {
				if lit, ok := arg.(*LiteralExpr); ok && lit.Val.Kind == query.KindNull {
					continue
				}
				m := inferViewExprCatalogMeta(arg, baseByName, baseByQualified)
				m.notNull = false
				if strings.ToUpper(x.Name) == "SUM" && isCatalogIntOID(m.oid) {
					return int8Meta
				}
				return m
			}
			return textMeta
		default:
			return textMeta
		}
	case *BinaryExpr:
		switch x.Op {
		case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
			query.OpAnd, query.OpOr, query.OpIsDistinctFrom, query.OpIsNotDistinctFrom,
			query.OpJSONBContains, query.OpJSONBContainedBy,
			query.OpJSONBExists, query.OpJSONBExistsAny, query.OpJSONBExistsAll:
			return boolMeta
		case query.OpConcat:
			return textMeta
		case query.OpAdd, query.OpSub, query.OpMul, query.OpDiv, query.OpMod:
			lm := inferViewExprCatalogMeta(x.Left, baseByName, baseByQualified)
			rm := inferViewExprCatalogMeta(x.Right, baseByName, baseByQualified)
			if isCatalogFloatOID(lm.oid) || isCatalogFloatOID(rm.oid) || x.Op == query.OpDiv {
				return float8Meta
			}
			if isCatalogIntOID(lm.oid) && isCatalogIntOID(rm.oid) {
				return int8Meta
			}
			return textMeta
		default:
			return textMeta
		}
	case *UnaryExpr:
		switch x.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull, query.OpExists:
			return boolMeta
		case query.OpNeg:
			m := inferViewExprCatalogMeta(x.Child, baseByName, baseByQualified)
			m.notNull = false
			return m
		default:
			return textMeta
		}
	case *InExpr, *BetweenExpr, *LikeExpr:
		return boolMeta
	case *CaseExpr:
		for _, w := range x.Whens {
			if lit, ok := w.Result.(*LiteralExpr); ok && lit.Val.Kind == query.KindNull {
				continue
			}
			m := inferViewExprCatalogMeta(w.Result, baseByName, baseByQualified)
			m.notNull = false
			return m
		}
		if x.Else != nil {
			m := inferViewExprCatalogMeta(x.Else, baseByName, baseByQualified)
			m.notNull = false
			return m
		}
		return textMeta
	default:
		return textMeta
	}
}

func catalogColumnsForView(ec *extendedExecCtx, viewName string, visitedViews map[string]struct{}) ([]catalogColumnInfo, error) {
	if ec == nil || ec.mgr == nil || viewName == "" {
		return nil, nil
	}
	if visitedViews == nil {
		visitedViews = make(map[string]struct{})
	}
	if _, seen := visitedViews[viewName]; seen {
		return nil, nil
	}
	sel, ok, err := LookupViewSelect(ec.ctx, ec.mgr, viewName)
	if err != nil || !ok || sel == nil {
		return nil, nil
	}
	visitedViews[viewName] = struct{}{}
	defer delete(visitedViews, viewName)
	return catalogColumnsForSelect(ec, sel, nil, visitedViews)
}

func catalogColumnsForSelect(ec *extendedExecCtx, sel *SelectStmt, outerCTEs map[string][]catalogColumnInfo, visitedViews map[string]struct{}) ([]catalogColumnInfo, error) {
	if sel == nil {
		return nil, nil
	}
	var mgr *collections.CollectionManager
	if ec != nil {
		mgr = ec.mgr
	}
	localCTEs := outerCTEs
	if len(sel.With) > 0 {
		localCTEs = make(map[string][]catalogColumnInfo, len(outerCTEs)+len(sel.With))
		for k, v := range outerCTEs {
			localCTEs[k] = v
		}
		for _, cte := range sel.With {
			if cte == nil || cte.Name == "" || cte.Query == nil {
				continue
			}
			cols, err := catalogColumnsForSelect(ec, cte.Query, localCTEs, visitedViews)
			if err != nil {
				return nil, err
			}
			if len(cte.Columns) > 0 {
				renamed := make([]catalogColumnInfo, len(cols))
				copy(renamed, cols)
				for i := 0; i < len(renamed) && i < len(cte.Columns); i++ {
					renamed[i].name = cte.Columns[i]
				}
				cols = renamed
			}
			localCTEs[strings.ToLower(cte.Name)] = cols
		}
	}

	// Mirror extendedExecCtx.evalSelect's exact native fast-path eligibility:
	// when a non-extended SELECT * queries schemaless collection(s) without
	// CTEs/views/subqueries/ExtraJoins, evalNativeSelect returns (_id, _doc).
	nativeSchemalessStar := false
	if !sel.HasExtended && sel.From.Name != "" && sel.From.Subquery == nil && len(sel.ExtraJoins) == 0 && mgr != nil {
		if _, isCTE := localCTEs[strings.ToLower(sel.From.Name)]; !isCTE {
			if fromCol, err := mgr.OpenCollection(sel.From.Name); err == nil && len(collectionDeclaredColumnNames(fromCol.Meta())) == 0 {
				joinEligible := true
				if sel.Join != nil {
					if sel.Join.Subquery != nil {
						joinEligible = false
					} else if _, isJCTE := localCTEs[strings.ToLower(sel.Join.Table)]; isJCTE {
						joinEligible = false
					} else if jcol, jErr := mgr.OpenCollection(sel.Join.Table); jErr != nil || len(collectionDeclaredColumnNames(jcol.Meta())) > 0 {
						joinEligible = false
					}
				}
				if joinEligible && (sel.Unnest == nil || !sel.Unnest.AfterJoin) {
					nativeSchemalessStar = true
				}
			}
		}
	}
	useExtendedSchemaless := !nativeSchemalessStar

	type viewRelSource struct {
		name           string
		alias          string
		cols           []catalogColumnInfo
		nullableByJoin bool
	}
	var sources []viewRelSource
	addSource := func(name, alias string, subq *SelectStmt, tf *TableFunc, colAliases []string, nullable bool) error {
		var cols []catalogColumnInfo
		var err error
		switch {
		case tf != nil:
			names := tableFuncColumnNames(tf, alias, colAliases)
			if alias == "" {
				alias = strings.ToLower(tf.Name)
			}
			for i, n := range names {
				ci := catalogColumnInfo{name: n, oid: 25, typlen: -1, dataType: "text", udtName: "text"}
				if tf.Name == "GENERATE_SERIES" || (tf.WithOrdinality && i == len(names)-1) {
					ci = catalogColumnInfo{name: n, oid: 20, typlen: 8, dataType: "bigint", udtName: "int8"}
				} else if i < len(tf.ColumnDefs) {
					ci = catalogMetaForPGTypeName(tf.ColumnDefs[i].Type)
					ci.name = n
				}
				cols = append(cols, ci)
			}
		case subq != nil:
			cols, err = catalogColumnsForSelect(ec, subq, localCTEs, visitedViews)
			if err == nil && len(colAliases) > 0 {
				renamed := make([]catalogColumnInfo, len(cols))
				copy(renamed, cols)
				for i := 0; i < len(renamed) && i < len(colAliases); i++ {
					renamed[i].name = colAliases[i]
				}
				cols = renamed
			}
		case name != "":
			if cteCols, ok := localCTEs[strings.ToLower(name)]; ok {
				cols = cteCols
			} else {
				cols, err = catalogColumnsForRelation(ec, name, useExtendedSchemaless, visitedViews)
			}
		default:
			return nil
		}
		if err != nil {
			return err
		}
		sources = append(sources, viewRelSource{
			name:           name,
			alias:          alias,
			cols:           cols,
			nullableByJoin: nullable,
		})
		return nil
	}
	addUnnest := func() {
		if sel.Unnest == nil || sel.Unnest.Alias == "" {
			return
		}
		sources = append(sources, viewRelSource{
			alias: sel.Unnest.Alias,
			cols: []catalogColumnInfo{{
				name:     sel.Unnest.Alias,
				oid:      25,
				typlen:   -1,
				notNull:  false,
				dataType: "text",
				udtName:  "text",
			}},
		})
	}
	addJoin := func(j *JoinClause) error {
		if j == nil {
			return nil
		}
		if j.IsRight || j.IsFull {
			for i := range sources {
				sources[i].nullableByJoin = true
			}
		}
		rightNullable := j.Kind == query.JoinLeft || j.IsFull
		return addSource(j.Table, j.Alias, j.Subquery, j.TableFunc, j.ColumnAliases, rightNullable)
	}
	if err := addSource(sel.From.Name, sel.From.Alias, sel.From.Subquery, sel.From.TableFunc, sel.From.ColumnAliases, false); err != nil {
		return nil, err
	}
	if sel.Unnest != nil && !sel.Unnest.AfterJoin {
		addUnnest()
	}
	if err := addJoin(sel.Join); err != nil {
		return nil, err
	}
	for _, ej := range sel.ExtraJoins {
		if err := addJoin(ej); err != nil {
			return nil, err
		}
	}
	if sel.Unnest != nil && sel.Unnest.AfterJoin {
		addUnnest()
	}

	baseByName := make(map[string]catalogColumnInfo)
	baseByQualified := make(map[string]catalogColumnInfo)
	for _, src := range sources {
		for _, bc := range src.cols {
			if src.nullableByJoin {
				bc.notNull = false
			}
			lc := strings.ToLower(bc.name)
			if _, exists := baseByName[lc]; !exists {
				baseByName[lc] = bc
			}
			if src.name != "" {
				baseByQualified[strings.ToLower(src.name)+"."+lc] = bc
			}
			if src.alias != "" {
				baseByQualified[strings.ToLower(src.alias)+"."+lc] = bc
			}
		}
	}

	out := make([]catalogColumnInfo, 0, len(sel.Select))
	for i, c := range sel.Select {
		if c.Star {
			if nativeSchemalessStar {
				out = append(out,
					catalogColumnInfo{name: "_id", oid: 25, typlen: -1, notNull: true, dataType: "text", udtName: "text"},
					catalogColumnInfo{name: "_doc", oid: 3802, typlen: -1, notNull: false, dataType: "jsonb", udtName: "jsonb"},
				)
				continue
			}
			var qual string
			if id, ok := c.Expr.(*IdentExpr); ok && len(id.Parts) > 0 {
				qual = strings.ToLower(id.Parts[len(id.Parts)-1])
			}
			q, _ := starQualifier(c)
			for _, src := range sources {
				if qual != "" && strings.ToLower(src.alias) != qual && strings.ToLower(src.name) != qual && !sourceMatchesStarQualifier(q, src.alias, src.name) {
					continue
				}
				for _, bc := range src.cols {
					if src.nullableByJoin {
						bc.notNull = false
					}
					out = append(out, bc)
				}
			}
			continue
		}
		name := c.Alias
		if name == "" {
			if id, ok := c.Expr.(*IdentExpr); ok && len(id.Parts) > 0 {
				name = id.Parts[len(id.Parts)-1]
			} else {
				name = defaultExprName(c.Expr, fmt.Sprintf("col%d", i))
			}
		}
		info := inferViewExprCatalogMeta(c.Expr, baseByName, baseByQualified)
		info.name = name
		out = append(out, info)
	}
	return out, nil
}

func buildPGClassTable(ec *extendedExecCtx) (*memTable, error) {
	tbl := newMemTable([]string{
		"oid", "relname", "relnamespace", "relkind", "relpersistence",
		"relhasindex", "relnatts", "reltuples", "relpages",
	})
	cols, views, err := listCatalogUserCollections(ec.ctx, ec.mgr)
	if err != nil {
		return nil, err
	}
	oids := buildCatalogOIDAllocator(cols, views)
	for _, col := range cols {
		meta := col.Meta()
		schema, relName := splitCatalogRelationName(meta.Name)
		nsOID := oids.get("namespace", schema)
		catCols := catalogColumnsForMeta(meta)
		hasPK := false
		if meta.Options.RowSchema != nil {
			for _, c := range meta.Options.RowSchema.Columns {
				if c.PrimaryKey {
					hasPK = true
					break
				}
			}
		}
		hasIdx := hasPK || len(meta.Indexes) > 0 || len(meta.TextIndexes) > 0 || len(meta.VectorIndexes) > 0
		tbl.rows = append(tbl.rows, []query.Value{
			query.Int64Value(oids.get("table", meta.Name)),
			query.StringValue(relName),
			query.Int64Value(nsOID),
			query.StringValue("r"),
			query.StringValue("p"),
			query.BoolValue(hasIdx),
			query.Int64Value(int64(len(catCols))),
			query.Float64Value(0),
			query.Int64Value(0),
		})
		if hasPK {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(oids.get("pkey", meta.Name)),
				query.StringValue(relName + "_pkey"),
				query.Int64Value(nsOID),
				query.StringValue("i"),
				query.StringValue("p"),
				query.BoolValue(false),
				query.Int64Value(1),
				query.Float64Value(0),
				query.Int64Value(0),
			})
		}
		for _, idx := range meta.Indexes {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(oids.get("index", meta.Name+"."+idx.Name)),
				query.StringValue(idx.Name),
				query.Int64Value(nsOID),
				query.StringValue("i"),
				query.StringValue("p"),
				query.BoolValue(false),
				query.Int64Value(int64(max(1, len(idx.Components)))),
				query.Float64Value(0),
				query.Int64Value(0),
			})
		}
		for _, idx := range meta.TextIndexes {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(oids.get("index", meta.Name+"."+idx.Name)),
				query.StringValue(idx.Name),
				query.Int64Value(nsOID),
				query.StringValue("i"),
				query.StringValue("p"),
				query.BoolValue(false),
				query.Int64Value(int64(max(1, len(idx.Fields)))),
				query.Float64Value(0),
				query.Int64Value(0),
			})
		}
		for _, idx := range meta.VectorIndexes {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(oids.get("index", meta.Name+"."+idx.Name)),
				query.StringValue(idx.Name),
				query.Int64Value(nsOID),
				query.StringValue("i"),
				query.StringValue("p"),
				query.BoolValue(false),
				query.Int64Value(1),
				query.Float64Value(0),
				query.Int64Value(0),
			})
		}
	}
	for _, vn := range views {
		schema, relName := splitCatalogRelationName(vn)
		vCols, err := catalogColumnsForView(ec, vn, nil)
		if err != nil {
			return nil, err
		}
		tbl.rows = append(tbl.rows, []query.Value{
			query.Int64Value(oids.get("view", vn)),
			query.StringValue(relName),
			query.Int64Value(oids.get("namespace", schema)),
			query.StringValue("v"),
			query.StringValue("p"),
			query.BoolValue(false),
			query.Int64Value(int64(len(vCols))),
			query.Float64Value(0),
			query.Int64Value(0),
		})
	}
	return tbl, nil
}

func buildPGAttributeTable(ec *extendedExecCtx) (*memTable, error) {
	tbl := newMemTable([]string{
		"attrelid", "attname", "atttypid", "attlen", "attnum",
		"attnotnull", "atthasdef", "attisdropped",
	})
	cols, views, err := listCatalogUserCollections(ec.ctx, ec.mgr)
	if err != nil {
		return nil, err
	}
	oids := buildCatalogOIDAllocator(cols, views)
	for _, col := range cols {
		meta := col.Meta()
		relOID := oids.get("table", meta.Name)
		for i, cc := range catalogColumnsForMeta(meta) {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(relOID),
				query.StringValue(cc.name),
				query.Int64Value(cc.oid),
				query.Int64Value(cc.typlen),
				query.Int64Value(int64(i + 1)),
				query.BoolValue(cc.notNull),
				query.BoolValue(false),
				query.BoolValue(false),
			})
		}
	}
	for _, vn := range views {
		relOID := oids.get("view", vn)
		vCols, err := catalogColumnsForView(ec, vn, nil)
		if err != nil {
			return nil, err
		}
		for i, cc := range vCols {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(relOID),
				query.StringValue(cc.name),
				query.Int64Value(cc.oid),
				query.Int64Value(cc.typlen),
				query.Int64Value(int64(i + 1)),
				query.BoolValue(cc.notNull),
				query.BoolValue(false),
				query.BoolValue(false),
			})
		}
	}
	return tbl, nil
}

func buildPGIndexTable(ctx context.Context, mgr *collections.CollectionManager) (*memTable, error) {
	tbl := newMemTable([]string{
		"indexrelid", "indrelid", "indnatts", "indisunique", "indisprimary", "indisvalid",
	})
	cols, views, err := listCatalogUserCollections(ctx, mgr)
	if err != nil {
		return nil, err
	}
	oids := buildCatalogOIDAllocator(cols, views)
	for _, col := range cols {
		meta := col.Meta()
		relOID := oids.get("table", meta.Name)
		if meta.Options.RowSchema != nil {
			for _, sc := range meta.Options.RowSchema.Columns {
				if sc.PrimaryKey {
					tbl.rows = append(tbl.rows, []query.Value{
						query.Int64Value(oids.get("pkey", meta.Name)),
						query.Int64Value(relOID),
						query.Int64Value(1),
						query.BoolValue(true),
						query.BoolValue(true),
						query.BoolValue(true),
					})
					break
				}
			}
		}
		for _, idx := range meta.Indexes {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(oids.get("index", meta.Name+"."+idx.Name)),
				query.Int64Value(relOID),
				query.Int64Value(int64(max(1, len(idx.Components)))),
				query.BoolValue(idx.Unique),
				query.BoolValue(false),
				query.BoolValue(true),
			})
		}
		for _, idx := range meta.TextIndexes {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(oids.get("index", meta.Name+"."+idx.Name)),
				query.Int64Value(relOID),
				query.Int64Value(int64(max(1, len(idx.Fields)))),
				query.BoolValue(false),
				query.BoolValue(false),
				query.BoolValue(true),
			})
		}
		for _, idx := range meta.VectorIndexes {
			tbl.rows = append(tbl.rows, []query.Value{
				query.Int64Value(oids.get("index", meta.Name+"."+idx.Name)),
				query.Int64Value(relOID),
				query.Int64Value(1),
				query.BoolValue(false),
				query.BoolValue(false),
				query.BoolValue(true),
			})
		}
	}
	return tbl, nil
}

func buildInfoSchemaTables(ctx context.Context, mgr *collections.CollectionManager, dbName string) (*memTable, error) {
	tbl := newMemTable([]string{"table_catalog", "table_schema", "table_name", "table_type"})
	cols, views, err := listCatalogUserCollections(ctx, mgr)
	if err != nil {
		return nil, err
	}
	for _, col := range cols {
		schema, relName := splitCatalogRelationName(col.Name())
		tbl.rows = append(tbl.rows, []query.Value{
			query.StringValue(dbName),
			query.StringValue(schema),
			query.StringValue(relName),
			query.StringValue("BASE TABLE"),
		})
	}
	for _, vn := range views {
		schema, relName := splitCatalogRelationName(vn)
		tbl.rows = append(tbl.rows, []query.Value{
			query.StringValue(dbName),
			query.StringValue(schema),
			query.StringValue(relName),
			query.StringValue("VIEW"),
		})
	}
	return tbl, nil
}

func buildInfoSchemaColumns(ec *extendedExecCtx, dbName string) (*memTable, error) {
	tbl := newMemTable([]string{
		"table_catalog", "table_schema", "table_name", "column_name",
		"ordinal_position", "column_default", "is_nullable", "data_type", "udt_name",
	})
	cols, views, err := listCatalogUserCollections(ec.ctx, ec.mgr)
	if err != nil {
		return nil, err
	}
	for _, col := range cols {
		meta := col.Meta()
		schema, relName := splitCatalogRelationName(meta.Name)
		for i, cc := range catalogColumnsForMeta(meta) {
			nullable := "YES"
			if cc.notNull {
				nullable = "NO"
			}
			tbl.rows = append(tbl.rows, []query.Value{
				query.StringValue(dbName),
				query.StringValue(schema),
				query.StringValue(relName),
				query.StringValue(cc.name),
				query.Int64Value(int64(i + 1)),
				query.NullValue(),
				query.StringValue(nullable),
				query.StringValue(cc.dataType),
				query.StringValue(cc.udtName),
			})
		}
	}
	for _, vn := range views {
		schema, relName := splitCatalogRelationName(vn)
		vCols, err := catalogColumnsForView(ec, vn, nil)
		if err != nil {
			return nil, err
		}
		for i, cc := range vCols {
			nullable := "YES"
			if cc.notNull {
				nullable = "NO"
			}
			tbl.rows = append(tbl.rows, []query.Value{
				query.StringValue(dbName),
				query.StringValue(schema),
				query.StringValue(relName),
				query.StringValue(cc.name),
				query.Int64Value(int64(i + 1)),
				query.NullValue(),
				query.StringValue(nullable),
				query.StringValue(cc.dataType),
				query.StringValue(cc.udtName),
			})
		}
	}
	return tbl, nil
}

func buildInfoSchemaSchemata(ctx context.Context, mgr *collections.CollectionManager, dbName string) (*memTable, error) {
	tbl := newMemTable([]string{"catalog_name", "schema_name", "schema_owner"})
	tbl.rows = [][]query.Value{
		{query.StringValue(dbName), query.StringValue("pg_catalog"), query.StringValue("treedb")},
		{query.StringValue(dbName), query.StringValue("public"), query.StringValue("treedb")},
		{query.StringValue(dbName), query.StringValue("information_schema"), query.StringValue("treedb")},
	}
	cols, views, err := listCatalogUserCollections(ctx, mgr)
	if err != nil {
		return nil, err
	}
	allSchemas, owners, err := mergeCatalogUserSchemas(mgr, cols, views)
	if err != nil {
		return nil, err
	}
	for _, schema := range allSchemas {
		owner := owners[schema]
		if owner == "" {
			owner = "treedb"
		}
		tbl.rows = append(tbl.rows, []query.Value{
			query.StringValue(dbName),
			query.StringValue(schema),
			query.StringValue(owner),
		})
	}
	return tbl, nil
}
