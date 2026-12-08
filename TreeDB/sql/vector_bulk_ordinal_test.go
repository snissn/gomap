package sql_test

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openVectorBulkTestEnv(tb testing.TB, dir string) (*backenddb.DB, *collections.CollectionManager, *tdbsql.Connector, *stdsql.DB) {
	tb.Helper()
	owner, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		tb.Fatalf("backenddb.Open: %v", err)
	}
	mgr := collections.NewCollectionManager(owner)
	conn := tdbsql.NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	return owner, mgr, conn, db
}

func makeUnitVector(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	var norm float64
	for i := range v {
		x := rng.NormFloat64()
		v[i] = float32(x)
		norm += x * x
	}
	if norm == 0 {
		v[0] = 1
		return v
	}
	inv := float32(1.0 / math.Sqrt(norm))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func TestSQLBulkVectorInsert_SingleAndTypedAndReopenDurability(t *testing.T) {
	const dim = 16
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}

	owner, mgr, conn, db := openVectorBulkTestEnv(t, dir)
	ctx := context.Background()
	rng := rand.New(rand.NewSource(701))

	// 1. Single-vector column table (routes through BulkInsertFloat32Vectors).
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE vec_single (
		emb VECTOR(%d) NOT NULL
	) ENGINE = vector WITH (metric = 'cosine', retained_payload = 'non_column', m = 16, ef_construction = 64, ef_search = 64)`, dim)); err != nil {
		t.Fatalf("CREATE TABLE vec_single: %v", err)
	}

	const nSingle = 24
	singleVecs := make([][]float32, nSingle)
	var sb strings.Builder
	sb.WriteString("INSERT INTO vec_single (_id, emb) VALUES ")
	args := make([]any, 0, nSingle*2)
	for i := 0; i < nSingle; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		v := makeUnitVector(rng, dim)
		singleVecs[i] = v
		sb.WriteString("(?, ?)")
		args = append(args, fmt.Sprintf("s%03d", i), v)
	}
	res, err := db.ExecContext(ctx, sb.String(), args...)
	if err != nil {
		t.Fatalf("bulk INSERT vec_single: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != nSingle {
		t.Fatalf("vec_single RowsAffected=%d want %d", aff, nSingle)
	}

	// Also verify auto-generated _id multi-row insert + string vector literal.
	litVec := make([]float32, dim)
	litVec[0] = 1.0
	parts := make([]string, dim)
	for i, x := range litVec {
		parts[i] = fmt.Sprintf("%g", x)
	}
	litStr := "[" + strings.Join(parts, ",") + "]"
	if _, err := db.ExecContext(ctx, "INSERT INTO vec_single (emb) VALUES (?), (?)", litStr, litVec); err != nil {
		t.Fatalf("auto-id bulk INSERT vec_single: %v", err)
	}

	// 2. String + vector table (routes through BulkInsertTypedBatch).
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE vec_typed (
		cat TEXT NOT NULL,
		emb VECTOR(%d) NOT NULL
	) ENGINE = vector WITH (metric = 'cosine', retained_payload = 'non_column', m = 16, ef_construction = 64, ef_search = 64)`, dim)); err != nil {
		t.Fatalf("CREATE TABLE vec_typed: %v", err)
	}
	const nTyped = 30
	typedVecs := make([][]float32, nTyped)
	sb.Reset()
	sb.WriteString("INSERT INTO vec_typed (_id, cat, emb) VALUES ")
	args = args[:0]
	for i := 0; i < nTyped; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		v := makeUnitVector(rng, dim)
		typedVecs[i] = v
		sb.WriteString("(?, ?, ?)")
		args = append(args, fmt.Sprintf("t%03d", i), fmt.Sprintf("c%d", i%3), v)
	}
	if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
		t.Fatalf("bulk INSERT vec_typed: %v", err)
	}

	// 3. cosine_normalized_f32_v1 table with retained integer id + string + vector.
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE vec_norm_bulk (
		id INT NOT NULL,
		cat TEXT NOT NULL,
		emb VECTOR(%d) NOT NULL
	) ENGINE = vector WITH (
		metric = 'cosine',
		vector_representation = 'cosine_normalized_f32_v1',
		m = 16,
		ef_construction = 64,
		ef_search = 64
	)`, dim)); err != nil {
		t.Fatalf("CREATE TABLE vec_norm_bulk: %v", err)
	}
	unnormA := make([]float32, dim)
	unnormA[1] = 4.0
	unnormB := make([]float32, dim)
	unnormB[2] = 7.0
	if _, err := db.ExecContext(ctx, "INSERT INTO vec_norm_bulk (id, cat, emb) VALUES (?, ?, ?), (?, ?, ?)",
		101, "alpha", unnormA,
		102, "beta", unnormB,
	); err != nil {
		t.Fatalf("bulk INSERT vec_norm_bulk: %v", err)
	}

	for _, tbl := range []string{"vec_single", "vec_typed", "vec_norm_bulk"} {
		if _, err := db.ExecContext(ctx, "REINDEX TABLE "+tbl); err != nil {
			t.Fatalf("REINDEX %s: %v", tbl, err)
		}
	}

	// Close everything and reopen to verify durability across restart.
	_ = db.Close()
	_ = conn.Close()
	_ = mgr.Close()
	_ = owner.Close()

	owner2, mgr2, conn2, db2 := openVectorBulkTestEnv(t, dir)
	defer func() {
		_ = db2.Close()
		_ = conn2.Close()
		_ = mgr2.Close()
		_ = owner2.Close()
	}()

	var cnt int64
	if err := db2.QueryRowContext(ctx, "SELECT COUNT(*) FROM vec_single").Scan(&cnt); err != nil {
		t.Fatalf("COUNT vec_single after reopen: %v", err)
	}
	if cnt != nSingle+2 {
		t.Fatalf("vec_single count=%d want %d", cnt, nSingle+2)
	}

	var topID string
	var topDist float64
	if err := db2.QueryRowContext(ctx, "SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_single ORDER BY dist ASC LIMIT 1", singleVecs[7]).
		Scan(&topID, &topDist); err != nil {
		t.Fatalf("ANN vec_single after reopen: %v", err)
	}
	if topID != "s007" || topDist > 1e-4 {
		t.Fatalf("vec_single top1=(%q, %g) want (\"s007\", ~0)", topID, topDist)
	}

	var gotCat string
	if err := db2.QueryRowContext(ctx, "SELECT _id, cat, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_typed ORDER BY dist ASC LIMIT 1", typedVecs[10]).
		Scan(&topID, &gotCat, &topDist); err != nil {
		t.Fatalf("ANN vec_typed after reopen: %v", err)
	}
	if topID != "t010" || gotCat != "c1" || topDist > 1e-4 {
		t.Fatalf("vec_typed top1=(%q, %q, %g) want (\"t010\", \"c1\", ~0)", topID, gotCat, topDist)
	}

	var normID int64
	var normCat string
	if err := db2.QueryRowContext(ctx, "SELECT id, cat FROM vec_norm_bulk ORDER BY VECTOR_DISTANCE(emb, ?) ASC LIMIT 1", unnormB).
		Scan(&normID, &normCat); err != nil {
		t.Fatalf("ANN vec_norm_bulk after reopen: %v", err)
	}
	if normID != 102 || normCat != "beta" {
		t.Fatalf("vec_norm_bulk top1=(%d, %q) want (102, \"beta\")", normID, normCat)
	}
}

func TestSQLBulkVectorInsert_FailClosedValidation(t *testing.T) {
	const dim = 8
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}

	owner, mgr, conn, db := openVectorBulkTestEnv(t, dir)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE vec_valid (
		emb VECTOR(%d) NOT NULL
	) ENGINE = vector WITH (metric = 'cosine', retained_payload = 'non_column')`, dim)); err != nil {
		t.Fatalf("CREATE TABLE vec_valid: %v", err)
	}

	good := []float32{1, 0, 0, 0, 0, 0, 0, 0}
	wrongDim := []float32{1, 0, 0, 0}
	nanVec := []float32{1, float32(math.NaN()), 0, 0, 0, 0, 0, 0}
	infVec := []float32{1, float32(math.Inf(1)), 0, 0, 0, 0, 0, 0}
	zeroVec := []float32{0, 0, 0, 0, 0, 0, 0, 0}

	cases := []struct {
		name string
		id1  string
		v1   []float32
		id2  string
		v2   []float32
	}{
		{name: "wrong_dimension", id1: "d1", v1: good, id2: "d2", v2: wrongDim},
		{name: "nan_element", id1: "d3", v1: good, id2: "d4", v2: nanVec},
		{name: "inf_element", id1: "d5", v1: good, id2: "d6", v2: infVec},
		{name: "zero_cosine_vector", id1: "d7", v1: good, id2: "d8", v2: zeroVec},
		{name: "duplicate_id_in_batch", id1: "dup", v1: good, id2: "dup", v2: good},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, "INSERT INTO vec_valid (_id, emb) VALUES (?, ?), (?, ?)", tc.id1, tc.v1, tc.id2, tc.v2); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			var cnt int64
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM vec_valid").Scan(&cnt); err != nil {
				t.Fatalf("COUNT after %s: %v", tc.name, err)
			}
			if cnt != 0 {
				t.Fatalf("%s left %d partial rows, want 0 (fail-closed)", tc.name, cnt)
			}
		})
	}
}

func createFilteredVectorTableForTest(tb testing.TB, db *stdsql.DB, mgr *collections.CollectionManager, tableName, indexName string, dim int) {
	tb.Helper()
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (
		cat TEXT NOT NULL,
		emb VECTOR(%d) NOT NULL
	) ENGINE = vector WITH (metric = 'cosine', retained_payload = 'non_column', m = 16, ef_construction = 64, ef_search = 64)`, tableName, dim)); err != nil {
		tb.Fatalf("CREATE TABLE %s: %v", tableName, err)
	}
	tmplCol, err := mgr.OpenCollection(tableName)
	if err != nil {
		tb.Fatalf("OpenCollection(%s): %v", tableName, err)
	}
	meta := tmplCol.Meta()
	if _, err := db.ExecContext(ctx, "DROP TABLE "+tableName); err != nil {
		tb.Fatalf("DROP TABLE %s: %v", tableName, err)
	}
	meta.Indexes = []collections.IndexDefinition{{
		Name:      indexName,
		Field:     "cat",
		ValueType: collections.IndexValueString,
	}}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		tb.Fatalf("CreateCollection(%s): %v", tableName, err)
	}
}

func TestSQLBulkVectorInsert_CodexEdgeCases(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	owner, mgr, conn, db := openVectorBulkTestEnv(t, dir)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}()
	ctx := context.Background()

	// 1. P1: Multi-row INSERT exceeding single chunk (4097 rows) falls back to
	// atomic insert so a duplicate key on row 4097 commits 0 new rows.
	t.Run("large_batch_4097_atomic_fallback", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE vec_atomic_4097 (
			emb VECTOR(4) NOT NULL
		) ENGINE = vector WITH (metric = 'cosine', retained_payload = 'non_column')`); err != nil {
			t.Fatalf("CREATE TABLE vec_atomic_4097: %v", err)
		}
		v := []float32{1, 0, 0, 0}
		if _, err := db.ExecContext(ctx, `INSERT INTO vec_atomic_4097 (_id, emb) VALUES (?, ?)`, "existing_dup", v); err != nil {
			t.Fatalf("seed existing row: %v", err)
		}
		const nRows = collections.DefaultTypedBulkInsertBatchSize + 1
		var sb strings.Builder
		sb.WriteString("INSERT INTO vec_atomic_4097 (_id, emb) VALUES ")
		args := make([]any, 0, nRows*2)
		for i := 0; i < nRows; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("(?, ?)")
			id := fmt.Sprintf("r%05d", i)
			if i == nRows-1 {
				id = "existing_dup"
			}
			args = append(args, id, v)
		}
		if _, err := db.ExecContext(ctx, sb.String(), args...); err == nil {
			t.Fatalf("expected duplicate key error on 4097th row, got nil")
		}
		var cnt int64
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM vec_atomic_4097`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT vec_atomic_4097: %v", err)
		}
		if cnt != 1 {
			t.Fatalf("vec_atomic_4097 count=%d want 1 (atomic rollback, 0 partial rows)", cnt)
		}
	})

	// 2. P2: Table with declared typed `id` column falls back cleanly instead
	// of colliding with auto-generated retained `{"id":...}`.
	t.Run("declared_typed_id_column_fallback", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE vec_decl_id (
			id TEXT NOT NULL,
			emb VECTOR(2) NOT NULL
		) ENGINE = vector WITH (metric = 'cosine', retained_payload = 'non_column')`); err != nil {
			t.Fatalf("CREATE TABLE vec_decl_id: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO vec_decl_id (id, emb) VALUES (?, ?), (?, ?)`,
			"a", []float32{1, 0},
			"b", []float32{0, 1},
		); err != nil {
			t.Fatalf("multi-row INSERT vec_decl_id: %v", err)
		}
		var cnt int64
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM vec_decl_id`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT vec_decl_id: %v", err)
		}
		if cnt != 2 {
			t.Fatalf("vec_decl_id count=%d want 2", cnt)
		}
	})

	// 3. P2: Duplicate ordinary integer `id` values without explicit `_id` on
	// cosine_normalized_f32_v1 preserve generated document keys (matching
	// separate single-row inserts).
	t.Run("duplicate_ordinary_int_id_preserves_auto_doc_key", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE vec_dup_int_id (
			id INT NOT NULL,
			cat TEXT NOT NULL,
			emb VECTOR(4) NOT NULL
		) ENGINE = vector WITH (
			metric = 'cosine',
			vector_representation = 'cosine_normalized_f32_v1'
		)`); err != nil {
			t.Fatalf("CREATE TABLE vec_dup_int_id: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO vec_dup_int_id (id, cat, emb) VALUES (?, ?, ?), (?, ?, ?)`,
			42, "first", []float32{1, 0, 0, 0},
			42, "second", []float32{0, 1, 0, 0},
		); err != nil {
			t.Fatalf("multi-row INSERT vec_dup_int_id with duplicate ordinary int id: %v", err)
		}
		var cnt int64
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM vec_dup_int_id WHERE id = 42`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT vec_dup_int_id: %v", err)
		}
		if cnt != 2 {
			t.Fatalf("vec_dup_int_id count for id=42 got %d want 2", cnt)
		}
	})
}

func TestSQLVectorOrdinalFilterCache_ParityInvalidationAndRace(t *testing.T) {
	const (
		totalRows = 600
		dim       = 32
		topK      = 10
	)
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	owner, mgr, conn, db := openVectorBulkTestEnv(t, dir)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}()
	ctx := context.Background()

	createFilteredVectorTableForTest(t, db, mgr, "vec_filt", "idx_vec_filt_cat", dim)

	rng := rand.New(rand.NewSource(702))
	vecs := make([][]float32, totalRows)
	cats := make([]string, totalRows)
	const batchSize = 200
	for base := 0; base < totalRows; base += batchSize {
		n := min(batchSize, totalRows-base)
		var sb strings.Builder
		sb.WriteString("INSERT INTO vec_filt (_id, cat, emb) VALUES ")
		args := make([]any, 0, n*3)
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			v := makeUnitVector(rng, dim)
			cat := fmt.Sprintf("c%d", id%6)
			vecs[id] = v
			cats[id] = cat
			sb.WriteString("(?, ?, ?)")
			args = append(args, fmt.Sprintf("v%05d", id), cat, v)
		}
		if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
			t.Fatalf("INSERT batch %d: %v", base, err)
		}
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE vec_filt`); err != nil {
		t.Fatalf("REINDEX TABLE vec_filt: %v", err)
	}

	// Verify EXPLAIN routes through vector_filtered_ann with idx_vec_filt_cat pushed.
	var eng, route, idxs, preds, notes string
	if err := db.QueryRowContext(ctx,
		`EXPLAIN SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_filt WHERE cat = 'c2' ORDER BY dist ASC LIMIT 10`,
		vecs[2],
	).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	if route != string(query.RouteVectorFilteredANN) || !strings.Contains(idxs, "idx_vec_filt_cat") {
		t.Fatalf("EXPLAIN route=%q idxs=%q, want %q with idx_vec_filt_cat", route, idxs, query.RouteVectorFilteredANN)
	}

	queryFiltered := func(cat string, q []float32, limit int) ([]string, error) {
		rows, err := db.QueryContext(ctx,
			fmt.Sprintf(`SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_filt WHERE cat = ? ORDER BY dist ASC LIMIT %d`, limit),
			q, cat,
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var id string
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				return nil, err
			}
			out = append(out, id)
		}
		return out, rows.Err()
	}

	// 1st query for c2 -> cache miss; next 4 queries for c2 -> cache hits.
	gotFirst, err := queryFiltered("c2", vecs[2], topK)
	if err != nil {
		t.Fatalf("first filtered query: %v", err)
	}
	if len(gotFirst) != topK || gotFirst[0] != "v00002" {
		t.Fatalf("first filtered query got %v, want len=%d top1=v00002", gotFirst, topK)
	}
	hits, misses := conn.VectorOrdinalFilterCacheStats()
	if misses != 1 || hits != 0 {
		t.Fatalf("after 1st query stats=(hits=%d, misses=%d), want (0, 1)", hits, misses)
	}

	for i := 1; i <= 4; i++ {
		idx := 2 + i*6
		got, err := queryFiltered("c2", vecs[idx], topK)
		if err != nil {
			t.Fatalf("repeated filtered query %d: %v", i, err)
		}
		if len(got) != topK || got[0] != fmt.Sprintf("v%05d", idx) {
			t.Fatalf("repeated query %d got %v, want top1=v%05d", i, got, idx)
		}
		for _, id := range got {
			var n int
			if _, err := fmt.Sscanf(id, "v%05d", &n); err != nil || cats[n] != "c2" {
				t.Fatalf("filtered result %q does not belong to cat=c2", id)
			}
		}
	}
	hits, misses = conn.VectorOrdinalFilterCacheStats()
	if hits != 4 || misses != 1 {
		t.Fatalf("after repeated c2 queries stats=(hits=%d, misses=%d), want (4, 1)", hits, misses)
	}

	// Distinct filter c3 -> miss, then hit.
	if _, err := queryFiltered("c3", vecs[3], topK); err != nil {
		t.Fatalf("c3 query 1: %v", err)
	}
	if _, err := queryFiltered("c3", vecs[9], topK); err != nil {
		t.Fatalf("c3 query 2: %v", err)
	}
	hits, misses = conn.VectorOrdinalFilterCacheStats()
	if hits != 5 || misses != 2 {
		t.Fatalf("after c3 queries stats=(hits=%d, misses=%d), want (5, 2)", hits, misses)
	}

	// Concurrent -race reads across multiple categories.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			cat := fmt.Sprintf("c%d", gid%6)
			for i := 0; i < 12; i++ {
				qIdx := (gid % 6) + ((i * 6) % totalRows)
				if qIdx >= totalRows {
					qIdx = gid % 6
				}
				res, qErr := queryFiltered(cat, vecs[qIdx], 5)
				if qErr != nil {
					t.Errorf("concurrent query g=%d i=%d: %v", gid, i, qErr)
					return
				}
				if len(res) == 0 {
					t.Errorf("concurrent query g=%d i=%d returned 0 rows", gid, i)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// Invalidation on INSERT: immediately after INSERT (before REINDEX), the
	// cache must NOT serve stale results; after REINDEX it must miss, rebuild,
	// and return the newly inserted exact-match vector at top-1.
	newVec := make([]float32, dim)
	newVec[0] = 1.0
	if _, err := db.ExecContext(ctx, `INSERT INTO vec_filt (_id, cat, emb) VALUES (?, ?, ?)`, "v_new_c2", "c2", newVec); err != nil {
		t.Fatalf("INSERT v_new_c2: %v", err)
	}
	hitsBeforeStale, missesBeforeStale := conn.VectorOrdinalFilterCacheStats()
	if _, err := queryFiltered("c2", newVec, 1); err == nil {
		t.Fatalf("expected stale column_graph error before REINDEX, got nil")
	}
	hitsAfterStale, missesAfterStale := conn.VectorOrdinalFilterCacheStats()
	if hitsAfterStale != hitsBeforeStale || missesAfterStale != missesBeforeStale+1 {
		t.Fatalf("expected cache miss (no stale hit) immediately after INSERT: delta=(hits=%d, misses=%d)",
			hitsAfterStale-hitsBeforeStale, missesAfterStale-missesBeforeStale)
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE vec_filt`); err != nil {
		t.Fatalf("REINDEX after INSERT: %v", err)
	}
	_, missesBeforeInsertQuery := conn.VectorOrdinalFilterCacheStats()
	gotAfterInsert, err := queryFiltered("c2", newVec, 1)
	if err != nil {
		t.Fatalf("query after INSERT+REINDEX: %v", err)
	}
	if len(gotAfterInsert) != 1 || gotAfterInsert[0] != "v_new_c2" {
		t.Fatalf("after INSERT+REINDEX got %v, want [v_new_c2]", gotAfterInsert)
	}
	_, missesAfterInsertQuery := conn.VectorOrdinalFilterCacheStats()
	if missesAfterInsertQuery != missesBeforeInsertQuery+1 {
		t.Fatalf("expected cache miss after INSERT+REINDEX: before=%d after=%d", missesBeforeInsertQuery, missesAfterInsertQuery)
	}

	// Invalidation on DELETE + REINDEX: delete v_new_c2, reindex, and verify
	// cache misses, no longer returns v_new_c2, and warms again on repeat.
	if _, err := db.ExecContext(ctx, `DELETE FROM vec_filt WHERE _id = ?`, "v_new_c2"); err != nil {
		t.Fatalf("DELETE v_new_c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE vec_filt`); err != nil {
		t.Fatalf("REINDEX after DELETE: %v", err)
	}
	hitsBeforeDeleteQuery, missesBeforeDeleteQuery := conn.VectorOrdinalFilterCacheStats()
	gotAfterDelete, err := queryFiltered("c2", newVec, 5)
	if err != nil {
		t.Fatalf("query after DELETE+REINDEX: %v", err)
	}
	for _, id := range gotAfterDelete {
		if id == "v_new_c2" {
			t.Fatalf("deleted id v_new_c2 still returned after DELETE+REINDEX: %v", gotAfterDelete)
		}
	}
	gotAfterDelete2, err := queryFiltered("c2", vecs[8], 5)
	if err != nil {
		t.Fatalf("second query after DELETE+REINDEX: %v", err)
	}
	if len(gotAfterDelete2) == 0 || gotAfterDelete2[0] != "v00008" {
		t.Fatalf("second query after DELETE+REINDEX got %v, want top1=v00008", gotAfterDelete2)
	}
	hitsAfterDeleteQuery, missesAfterDeleteQuery := conn.VectorOrdinalFilterCacheStats()
	if missesAfterDeleteQuery != missesBeforeDeleteQuery+1 || hitsAfterDeleteQuery != hitsBeforeDeleteQuery+1 {
		t.Fatalf("after DELETE+REINDEX stats delta=(hits=%d, misses=%d), want (+1, +1)",
			hitsAfterDeleteQuery-hitsBeforeDeleteQuery, missesAfterDeleteQuery-missesBeforeDeleteQuery)
	}
}

func BenchmarkSQLVectorMultiRowInsert(b *testing.B) {
	const (
		batchSize = 256
		dim       = 128
	)
	dir := b.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		b.Fatalf("SaveFormatConfig: %v", err)
	}
	owner, mgr, conn, db := openVectorBulkTestEnv(b, dir)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE bench_vec_bulk (
		emb VECTOR(%d) NOT NULL
	) ENGINE = vector WITH (metric = 'cosine', retained_payload = 'non_column')`, dim)); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}

	rng := rand.New(rand.NewSource(703))
	vecs := make([][]float32, batchSize)
	for i := range vecs {
		vecs[i] = makeUnitVector(rng, dim)
	}
	var sb strings.Builder
	sb.WriteString("INSERT INTO bench_vec_bulk (_id, emb) VALUES ")
	for i := 0; i < batchSize; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(?, ?)")
	}
	stmtSQL := sb.String()
	args := make([]any, batchSize*2)

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		base := iter * batchSize
		for i := 0; i < batchSize; i++ {
			args[i*2] = fmt.Sprintf("b%09d", base+i)
			args[i*2+1] = vecs[i]
		}
		if _, err := db.ExecContext(ctx, stmtSQL, args...); err != nil {
			b.Fatalf("INSERT iter %d: %v", iter, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N*batchSize)/b.Elapsed().Seconds(), "rows/sec")
}

func BenchmarkSQLVectorFilteredANNRepeated(b *testing.B) {
	const (
		totalRows = 2000
		dim       = 32
	)
	dir := b.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		b.Fatalf("SaveFormatConfig: %v", err)
	}
	owner, mgr, conn, db := openVectorBulkTestEnv(b, dir)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}()
	ctx := context.Background()

	createFilteredVectorTableForTest(b, db, mgr, "bench_vec_filt", "idx_bench_vec_filt_cat", dim)

	rng := rand.New(rand.NewSource(704))
	vecs := make([][]float32, totalRows)
	const batchSize = 500
	for base := 0; base < totalRows; base += batchSize {
		n := min(batchSize, totalRows-base)
		var sb strings.Builder
		sb.WriteString("INSERT INTO bench_vec_filt (_id, cat, emb) VALUES ")
		args := make([]any, 0, n*3)
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			v := makeUnitVector(rng, dim)
			vecs[id] = v
			sb.WriteString("(?, ?, ?)")
			args = append(args, fmt.Sprintf("f%06d", id), fmt.Sprintf("c%d", id%10), v)
		}
		if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
			b.Fatalf("INSERT batch %d: %v", base, err)
		}
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE bench_vec_filt`); err != nil {
		b.Fatalf("REINDEX: %v", err)
	}

	// Warm the prepared ordinal filter cache.
	rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM bench_vec_filt WHERE cat = 'c3' ORDER BY dist ASC LIMIT 10`, vecs[3])
	if err != nil {
		b.Fatalf("warmup query: %v", err)
	}
	rows.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := vecs[(i*10+3)%totalRows]
		rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM bench_vec_filt WHERE cat = 'c3' ORDER BY dist ASC LIMIT 10`, q)
		if err != nil {
			b.Fatalf("query %d: %v", i, err)
		}
		for rows.Next() {
			var id string
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				rows.Close()
				b.Fatalf("scan: %v", err)
			}
		}
		rows.Close()
	}
}
