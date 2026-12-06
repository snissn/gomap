package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestSQLDocumentEngineDeclaredColumnsPositionalInsertAlterAndReopen(t *testing.T) {
	formats := []struct {
		name    string
		withOpt string
	}{
		{name: "default_template_v1", withOpt: ""},
		{name: "json", withOpt: " WITH (document_format = 'json')"},
		{name: "bson", withOpt: " WITH (document_format = 'bson')"},
	}

	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mgr, cleanup := openNonWALBackendTestManager(t, dir)
			db := tdbsql.OpenDB(mgr)

			createSQL := `CREATE TABLE items (a INT, b TEXT) ENGINE = document` + tc.withOpt
			if _, err := db.Exec(createSQL); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("CREATE TABLE items: %v", err)
			}

			col, err := mgr.OpenCollection("items")
			if err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("OpenCollection(items): %v", err)
			}
			if got := collections.InferCollectionEngine(col.Meta()); got != collections.EngineDocument {
				_ = db.Close()
				cleanup()
				t.Fatalf("engine = %q, want %q", got, collections.EngineDocument)
			}
			if got := tdbsql.DeclaredSchemaColumns(col.Meta()); len(got) != 2 || got[0] != "a" || got[1] != "b" {
				_ = db.Close()
				cleanup()
				t.Fatalf("DeclaredSchemaColumns = %v, want [a b]", got)
			}

			// Multi-row positional INSERT.
			if _, err := db.Exec(`INSERT INTO items VALUES (1, 'hi'), (2, 'bye')`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("positional INSERT: %v", err)
			}
			// Partial positional INSERT leaves trailing declared columns NULL.
			if _, err := db.Exec(`INSERT INTO items VALUES (4)`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("partial positional INSERT: %v", err)
			}
			// Too many expressions must fail closed.
			if _, err := db.Exec(`INSERT INTO items VALUES (9, 'too', 'many')`); err == nil || !strings.Contains(err.Error(), "more expressions") {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected more expressions error, got %v", err)
			}

			// ALTER TABLE ADD COLUMN persists updated DeclaredColumns and preserves existing rows.
			if _, err := db.Exec(`ALTER TABLE items ADD COLUMN c BOOL`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("ALTER TABLE items ADD COLUMN c: %v", err)
			}
			if _, err := db.Exec(`ALTER TABLE items ADD COLUMN c BOOL`); err == nil || !strings.Contains(err.Error(), "duplicate column") {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected duplicate column error on second ALTER, got %v", err)
			}
			if _, err := db.Exec(`INSERT INTO items VALUES (3, 'x', true)`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("positional INSERT after ALTER: %v", err)
			}

			// Close and reopen to verify DeclaredColumns and rows persist durably.
			if err := db.Close(); err != nil {
				cleanup()
				t.Fatalf("db.Close: %v", err)
			}
			cleanup()

			mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
			defer cleanup2()
			db2 := tdbsql.OpenDB(mgr2)
			defer func() { _ = db2.Close() }()

			col2, err := mgr2.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			if got := tdbsql.DeclaredSchemaColumns(col2.Meta()); len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
				t.Fatalf("DeclaredSchemaColumns after reopen = %v, want [a b c]", got)
			}

			if _, err := db2.Exec(`INSERT INTO items VALUES (5, 'reopen', false)`); err != nil {
				t.Fatalf("positional INSERT after reopen: %v", err)
			}

			rows, err := db2.Query(`SELECT _id, a, b, c FROM items ORDER BY a`)
			if err != nil {
				t.Fatalf("SELECT items: %v", err)
			}
			defer func() { _ = rows.Close() }()

			type row struct {
				a int64
				b stdsql.NullString
				c stdsql.NullBool
			}
			var got []row
			seenIDs := make(map[string]struct{})
			for rows.Next() {
				var id string
				var r row
				if err := rows.Scan(&id, &r.a, &r.b, &r.c); err != nil {
					t.Fatalf("Scan: %v", err)
				}
				if id == "" {
					t.Fatalf("expected non-empty auto-generated _id")
				}
				if _, dup := seenIDs[id]; dup {
					t.Fatalf("duplicate auto-generated _id %q", id)
				}
				seenIDs[id] = struct{}{}
				got = append(got, r)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			want := []row{
				{a: 1, b: stdsql.NullString{String: "hi", Valid: true}},
				{a: 2, b: stdsql.NullString{String: "bye", Valid: true}},
				{a: 3, b: stdsql.NullString{String: "x", Valid: true}, c: stdsql.NullBool{Bool: true, Valid: true}},
				{a: 4},
				{a: 5, b: stdsql.NullString{String: "reopen", Valid: true}, c: stdsql.NullBool{Bool: false, Valid: true}},
			}
			if len(got) != len(want) {
				t.Fatalf("got %d rows (%+v), want %d", len(got), got, len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("row[%d] = %+v, want %+v", i, got[i], want[i])
				}
			}
		})
	}
}

func TestSQLSchemalessDocumentTableAlterAddColumnEnablesPositionalInsert(t *testing.T) {
	dir := t.TempDir()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)

	if _, err := db.Exec(`CREATE TABLE s ENGINE = document`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("CREATE TABLE s: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s VALUES (1)`); err == nil || !strings.Contains(err.Error(), "declared schema columns") {
		_ = db.Close()
		cleanup()
		t.Fatalf("expected declared schema columns error before ALTER, got %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s (a) VALUES (10)`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("explicit INSERT into s: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE s ADD COLUMN a INT`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("ALTER TABLE s ADD COLUMN a: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE s ADD COLUMN b TEXT`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("ALTER TABLE s ADD COLUMN b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s VALUES (20, 'second')`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("positional INSERT after ALTER on schemaless document table: %v", err)
	}

	if err := db.Close(); err != nil {
		cleanup()
		t.Fatalf("db.Close: %v", err)
	}
	cleanup()

	mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
	defer cleanup2()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	rows, err := db2.Query(`SELECT a, b FROM s ORDER BY a`)
	if err != nil {
		t.Fatalf("SELECT s after reopen: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type row struct {
		a int64
		b stdsql.NullString
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.a, &r.b); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []row{
		{a: 10},
		{a: 20, b: stdsql.NullString{String: "second", Valid: true}},
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestSQLDocumentTableWithDeclaredDocColumnName(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE notes (doc TEXT, n INT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE notes: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO notes VALUES ('plain text', 7)`); err != nil {
		t.Fatalf("positional INSERT into notes with declared doc column: %v", err)
	}
	var doc string
	var n int64
	if err := db.QueryRow(`SELECT doc, n FROM notes`).Scan(&doc, &n); err != nil {
		t.Fatalf("SELECT notes: %v", err)
	}
	if doc != "plain text" || n != 7 {
		t.Fatalf("got (%q, %d), want (%q, %d)", doc, n, "plain text", 7)
	}
}

func TestSQLDocumentTableRejectsPrimaryKey(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE bad_pk (id INT PRIMARY KEY, name TEXT) ENGINE = document`); err == nil || !strings.Contains(err.Error(), "PRIMARY KEY") {
		t.Fatalf("expected PRIMARY KEY rejection on ENGINE = document, got %v", err)
	}
}

func TestSQLDocumentTableAlterPreservesNativeBSONTypes(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE bson_native (title TEXT) ENGINE = document WITH (document_format = 'bson')`); err != nil {
		t.Fatalf("CREATE TABLE bson_native: %v", err)
	}
	col, err := mgr.OpenCollection("bson_native")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	oid := bson.NewObjectID()
	ts := bson.DateTime(1735689600000)
	bin := bson.Binary{Subtype: 0x00, Data: []byte{0xde, 0xad, 0xbe, 0xef}}
	rawBSON, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "b1"},
		{Key: "title", Value: "native"},
		{Key: "oid", Value: oid},
		{Key: "ts", Value: ts},
		{Key: "bin", Value: bin},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := col.Insert([]byte("b1"), rawBSON); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	if _, err := db.Exec(`ALTER TABLE bson_native ADD COLUMN extra INT`); err != nil {
		t.Fatalf("ALTER TABLE bson_native ADD COLUMN extra: %v", err)
	}

	colAfter, err := mgr.OpenCollection("bson_native")
	if err != nil {
		t.Fatalf("OpenCollection after ALTER: %v", err)
	}
	gotRaw, err := colAfter.Get([]byte("b1"))
	if err != nil {
		t.Fatalf("colAfter.Get: %v", err)
	}
	if !bytes.Equal(gotRaw, rawBSON) {
		t.Fatalf("native BSON bytes altered across ALTER TABLE:\ngot:  %x\nwant: %x", gotRaw, rawBSON)
	}

	// Verify positional INSERT also works after ALTER.
	if _, err := db.Exec(`INSERT INTO bson_native VALUES ('second', 42)`); err != nil {
		t.Fatalf("positional INSERT after ALTER: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM bson_native`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("COUNT(*) got %d err=%v, want 2", cnt, err)
	}
}

func TestSQLDocumentTableAlterWithRLSEnabledNonEmpty(t *testing.T) {
	for _, tc := range []struct {
		name    string
		withOpt string
	}{
		{name: "template_v1", withOpt: ""},
		{name: "bson", withOpt: " WITH (document_format = 'bson')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(`CREATE TABLE rls_doc (tenant TEXT, val INT) ENGINE = document` + tc.withOpt); err != nil {
				t.Fatalf("CREATE TABLE rls_doc: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO rls_doc VALUES ('t1', 10), ('t2', 20)`); err != nil {
				t.Fatalf("INSERT rls_doc: %v", err)
			}

			col, err := mgr.OpenCollection("rls_doc")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			policy := collections.RLSPolicy{
				Enabled: true,
				ReadPredicate: func(_ context.Context, p collections.Principal, _ []byte) (bool, error) {
					return p.AllowBypass, nil
				},
			}
			col.SetRLSPolicy(policy)

			// Without AllowBypass principal, ALTER TABLE must fail closed.
			if _, err := db.Exec(`ALTER TABLE rls_doc ADD COLUMN note TEXT`); err == nil {
				t.Fatalf("expected RLS error without AllowBypass principal")
			}

			// With AllowBypass principal, ALTER TABLE succeeds on non-empty table and preserves rows + RLS policy.
			bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
			if _, err := db.ExecContext(bypassCtx, `ALTER TABLE rls_doc ADD COLUMN note TEXT`); err != nil {
				t.Fatalf("ALTER TABLE rls_doc with AllowBypass: %v", err)
			}

			colAfter, err := mgr.OpenCollection("rls_doc")
			if err != nil {
				t.Fatalf("OpenCollection after ALTER: %v", err)
			}
			if !colAfter.RLSEnabled() {
				t.Fatalf("expected RLS policy to remain enabled after ALTER TABLE")
			}
			if got := tdbsql.DeclaredSchemaColumns(colAfter.Meta()); len(got) != 3 || got[0] != "tenant" || got[1] != "val" || got[2] != "note" {
				t.Fatalf("DeclaredSchemaColumns = %v, want [tenant val note]", got)
			}

			var cnt int64
			if err := db.QueryRowContext(bypassCtx, `SELECT COUNT(*) FROM rls_doc`).Scan(&cnt); err != nil || cnt != 2 {
				t.Fatalf("COUNT(*) with AllowBypass got %d err=%v, want 2", cnt, err)
			}
		})
	}
}

func TestSQLDocumentTableRejectsNotNullConstraint(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE bad_nn (a INT NOT NULL, b TEXT) ENGINE = document`); err == nil || !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL rejection on CREATE TABLE ENGINE = document, got %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE doc_nn (a INT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_nn: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE doc_nn ADD COLUMN req TEXT NOT NULL`); err == nil || !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL rejection on ALTER TABLE ENGINE = document, got %v", err)
	}
}

func TestSQLDocumentTableAlterPreservesNativeTemplateV1Bytes(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE tpl_bin (title TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE tpl_bin: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_bin")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	wantBin := []byte{0xde, 0xad}
	rawDoc, err := collections.EncodeTemplateV1Document([]string{"title", "bin"}, []any{"native", wantBin})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	if _, err := col.Insert([]byte("t1"), rawDoc); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	if _, err := db.Exec(`ALTER TABLE tpl_bin ADD COLUMN extra TEXT`); err != nil {
		t.Fatalf("ALTER TABLE tpl_bin ADD COLUMN extra: %v", err)
	}

	colAfter, err := mgr.OpenCollection("tpl_bin")
	if err != nil {
		t.Fatalf("OpenCollection after ALTER: %v", err)
	}
	cp, err := query.Compile(colAfter, mgr, query.QueryPlan{
		CollectionName: "tpl_bin",
		PostProject: []query.NamedExpr{
			{Name: "bin", Expr: query.Field("bin")},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("query.Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("cp.Execute: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(res.Rows))
	}
	v := res.Rows[0].Values[0]
	if v.Kind != query.KindBytes || !bytes.Equal(v.Bytes, wantBin) {
		t.Fatalf("bin value after ALTER = (kind=%v, bytes=%x), want (KindBytes, %x)", v.Kind, v.Bytes, wantBin)
	}

	// Verify positional INSERT works after ALTER as well.
	if _, err := db.Exec(`INSERT INTO tpl_bin VALUES ('second', 'ok')`); err != nil {
		t.Fatalf("positional INSERT after ALTER: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM tpl_bin`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("COUNT(*) got %d err=%v, want 2", cnt, err)
	}
}
