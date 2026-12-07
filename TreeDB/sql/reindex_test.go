package sql_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestSQLReindexParse(t *testing.T) {
	t.Run("table", func(t *testing.T) {
		stmt, err := tdbsql.ParseUncached(`REINDEX TABLE vec_items`)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		rs, ok := stmt.(*tdbsql.ReindexStmt)
		if !ok {
			t.Fatalf("got %T, want *ReindexStmt", stmt)
		}
		if rs.Kind != "TABLE" || rs.Table != "vec_items" || rs.Name != "" {
			t.Fatalf("got %+v, want Kind=TABLE Table=vec_items Name=''", rs)
		}
	})

	t.Run("index_on_table", func(t *testing.T) {
		stmt, err := tdbsql.ParseUncached(`reindex index "vec_emb" on "vec_items";`)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		rs, ok := stmt.(*tdbsql.ReindexStmt)
		if !ok {
			t.Fatalf("got %T, want *ReindexStmt", stmt)
		}
		if rs.Kind != "INDEX" || rs.Name != "vec_emb" || rs.Table != "vec_items" {
			t.Fatalf("got %+v, want Kind=INDEX Name=vec_emb Table=vec_items", rs)
		}
	})

	t.Run("soft_keyword_column", func(t *testing.T) {
		stmt, err := tdbsql.ParseUncached(`SELECT reindex FROM items`)
		if err != nil {
			t.Fatalf("expected reindex to remain unreserved identifier, got err: %v", err)
		}
		if _, ok := stmt.(*tdbsql.SelectStmt); !ok {
			t.Fatalf("got %T, want *SelectStmt", stmt)
		}
	})

	t.Run("errors", func(t *testing.T) {
		cases := []struct {
			sql     string
			wantErr error
		}{
			{`REINDEX`, tdbsql.ErrSyntax},
			{`REINDEX DATABASE mydb`, tdbsql.ErrUnsupportedSQL},
			{`REINDEX INDEX vec_emb`, tdbsql.ErrUnsupportedSQL},
		}
		for _, tc := range cases {
			_, err := tdbsql.ParseUncached(tc.sql)
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("ParseUncached(%q): got err=%v, want %v", tc.sql, err, tc.wantErr)
			}
		}
	})
}

func TestSQLReindexVectorExceedsOnlineDeltaMaxVectors(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	owner, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	t.Cleanup(func() { _ = owner.Close() })

	mgr := collections.NewCollectionManager(owner)
	t.Cleanup(func() { _ = mgr.Close() })

	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()

	const (
		totalRows = 5000 // > OnlineDeltaMaxVectors (4096)
		dim       = 16
		topK      = 10
		batchSize = 500
	)

	if _, err := db.ExecContext(ctx, `CREATE TABLE vec_items (
		cat BIGINT NOT NULL,
		emb VECTOR(16) NOT NULL
	) ENGINE = vector WITH (vector_field = 'emb', vector_dim = 16, metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE TABLE vec_items: %v", err)
	}

	rng := rand.New(rand.NewSource(6747))
	makeUnitVec := func() []float32 {
		v := make([]float32, dim)
		var norm float64
		for d := 0; d < dim; d++ {
			x := float32(rng.NormFloat64())
			v[d] = x
			norm += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := range v {
			v[d] *= inv
		}
		return v
	}

	vecs := make([][]float32, totalRows)
	for base := 0; base < totalRows; base += batchSize {
		n := min(batchSize, totalRows-base)
		var sb strings.Builder
		sb.WriteString("INSERT INTO vec_items (_id, cat, emb) VALUES ")
		args := make([]any, 0, n*3)
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			v := makeUnitVec()
			vecs[id] = v
			sb.WriteString("(?, ?, ?)")
			args = append(args, fmt.Sprintf("v%05d", id), int64(id%10), v)
		}
		if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
			t.Fatalf("INSERT batch %d: %v", base, err)
		}
	}

	// Pure-SQL REINDEX TABLE builds the physical column_graph HNSW index over all 5,000 vectors.
	if _, err := db.ExecContext(ctx, `REINDEX TABLE vec_items`); err != nil {
		t.Fatalf("REINDEX TABLE vec_items: %v", err)
	}

	// Verify EXPLAIN uses vector_filtered_ann route.
	queryVec := makeUnitVec()
	var eng, route, idxs, preds, notes string
	if err := db.QueryRowContext(ctx, `EXPLAIN SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, queryVec).
		Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN vec_items: %v", err)
	}
	if eng != string(collections.EngineVector) || route != string(query.RouteVectorFilteredANN) {
		t.Fatalf("EXPLAIN got engine=%q route=%q, want %q / %q", eng, route, collections.EngineVector, query.RouteVectorFilteredANN)
	}

	// Compute exact top-10 by cosine distance (1 - dot for unit vectors).
	type scored struct {
		id   string
		dist float64
	}
	exact := make([]scored, totalRows)
	for i := 0; i < totalRows; i++ {
		var dot float64
		for d := 0; d < dim; d++ {
			dot += float64(vecs[i][d]) * float64(queryVec[d])
		}
		exact[i] = scored{id: fmt.Sprintf("v%05d", i), dist: 1.0 - dot}
	}
	slices.SortFunc(exact, func(a, b scored) int {
		if a.dist < b.dist {
			return -1
		}
		if a.dist > b.dist {
			return 1
		}
		return strings.Compare(a.id, b.id)
	})
	exactTopK := make(map[string]struct{}, topK)
	for i := 0; i < topK; i++ {
		exactTopK[exact[i].id] = struct{}{}
	}

	// Execute top-10 ANN query and verify count, monotonic distances, and recall.
	rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, queryVec)
	if err != nil {
		t.Fatalf("SELECT top-10 ANN: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var gotIDs []string
	prevDist := -1.0
	hits := 0
	for rows.Next() {
		var id string
		var dist float64
		if err := rows.Scan(&id, &dist); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if prevDist >= 0 && dist+1e-6 < prevDist {
			t.Fatalf("distances not ascending: prev=%v cur=%v", prevDist, dist)
		}
		prevDist = dist
		gotIDs = append(gotIDs, id)
		if _, ok := exactTopK[id]; ok {
			hits++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(gotIDs) != topK {
		t.Fatalf("got %d rows, want %d", len(gotIDs), topK)
	}
	if hits < 7 {
		t.Fatalf("top-%d recall too low: %d/%d (got=%v)", topK, hits, topK, gotIDs)
	}

	// Exact self-query should return v00042 at rank 0 with distance ~0.
	var selfID string
	var selfDist float64
	if err := db.QueryRowContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 1`, vecs[42]).
		Scan(&selfID, &selfDist); err != nil {
		t.Fatalf("self query: %v", err)
	}
	if selfID != "v00042" || math.Abs(selfDist) > 1e-4 {
		t.Fatalf("self query got (%q, %v), want (v00042, ~0)", selfID, selfDist)
	}

	// REINDEX INDEX vec_emb ON vec_items should also succeed cleanly.
	if _, err := db.ExecContext(ctx, `REINDEX INDEX vec_emb ON vec_items`); err != nil {
		t.Fatalf("REINDEX INDEX vec_emb ON vec_items: %v", err)
	}

	// Error paths: missing index and missing table.
	if _, err := db.ExecContext(ctx, `REINDEX INDEX no_such_idx ON vec_items`); err == nil {
		t.Fatalf("expected error for REINDEX INDEX on missing index")
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE no_such_table`); err == nil {
		t.Fatalf("expected error for REINDEX TABLE on missing table")
	}

	// REINDEX TABLE on a regular row table without vector indexes succeeds cleanly.
	if _, err := db.ExecContext(ctx, `CREATE TABLE plain_t (id BIGINT NOT NULL PRIMARY KEY, val TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE plain_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE plain_t`); err != nil {
		t.Fatalf("REINDEX TABLE plain_t: %v", err)
	}

	// REINDEX inside a transaction must fail closed.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `REINDEX TABLE vec_items`); err == nil {
		t.Fatalf("expected REINDEX TABLE inside transaction to fail")
	}
	_ = tx.Rollback()
}

func TestSQLReindexBTreeIndex(t *testing.T) {
	dir := t.TempDir()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE plain_t (id BIGINT NOT NULL PRIMARY KEY, val TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE plain_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE INDEX idx_val ON plain_t (val)`); err != nil {
		t.Fatalf("CREATE INDEX idx_val: %v", err)
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE plain_t`); err != nil {
		t.Fatalf("REINDEX TABLE plain_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `REINDEX INDEX idx_val ON plain_t`); err != nil {
		t.Fatalf("REINDEX INDEX idx_val ON plain_t: %v", err)
	}
}
