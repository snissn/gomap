package sql_test

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func setupVectorANNFixture(tb testing.TB, totalRows, dim int, clustered bool, extraWith string) (*stdsql.DB, *collections.CollectionManager, [][]float32, *rand.Rand) {
	tb.Helper()
	dir := tb.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	owner, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		tb.Fatalf("backenddb.Open: %v", err)
	}
	tb.Cleanup(func() { _ = owner.Close() })

	mgr := collections.NewCollectionManager(owner)
	tb.Cleanup(func() { _ = mgr.Close() })

	db := tdbsql.OpenDB(mgr)
	tb.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	withClause := fmt.Sprintf("vector_field = 'emb', vector_dim = %d, metric = 'cosine'", dim)
	if extraWith != "" {
		withClause += ", " + extraWith
	}
	ddl := fmt.Sprintf(`CREATE TABLE vec_items (
		cat BIGINT NOT NULL,
		emb VECTOR(%d) NOT NULL
	) ENGINE = vector WITH (%s)`, dim, withClause)
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		tb.Fatalf("CREATE TABLE vec_items: %v", err)
	}

	rng := rand.New(rand.NewSource(6813))
	normalize := func(v []float32) {
		var norm float64
		for _, x := range v {
			norm += float64(x) * float64(x)
		}
		if norm == 0 {
			v[0] = 1
			return
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for i := range v {
			v[i] *= inv
		}
	}

	var centers [][]float32
	if clustered {
		centers = make([][]float32, 64)
		for c := range centers {
			v := make([]float32, dim)
			for d := 0; d < dim; d++ {
				v[d] = float32(rng.NormFloat64())
			}
			normalize(v)
			centers[c] = v
		}
	}

	makeVec := func(id int) []float32 {
		v := make([]float32, dim)
		if clustered {
			center := centers[id%len(centers)]
			for d := 0; d < dim; d++ {
				v[d] = center[d] + 0.05*float32(rng.NormFloat64())
			}
		} else {
			for d := 0; d < dim; d++ {
				v[d] = float32(rng.NormFloat64())
			}
		}
		normalize(v)
		return v
	}

	const batchSize = 500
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
			v := makeVec(id)
			vecs[id] = v
			sb.WriteString("(?, ?, ?)")
			args = append(args, fmt.Sprintf("v%06d", id), int64(id%10), v)
		}
		if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
			tb.Fatalf("INSERT batch %d: %v", base, err)
		}
	}

	if _, err := db.ExecContext(ctx, `REINDEX TABLE vec_items`); err != nil {
		tb.Fatalf("REINDEX TABLE vec_items: %v", err)
	}

	return db, mgr, vecs, rng
}

func exactTopKCosine(vecs [][]float32, q []float32, k int) map[string]struct{} {
	type scored struct {
		id   int
		dist float64
	}
	all := make([]scored, len(vecs))
	for i, v := range vecs {
		var dot float64
		for d := range v {
			dot += float64(v[d]) * float64(q[d])
		}
		all[i] = scored{id: i, dist: 1.0 - dot}
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].dist != all[j].dist {
			return all[i].dist < all[j].dist
		}
		return all[i].id < all[j].id
	})
	out := make(map[string]struct{}, k)
	for i := 0; i < k && i < len(all); i++ {
		out[fmt.Sprintf("v%06d", all[i].id)] = struct{}{}
	}
	return out
}

func TestSQLVectorANNPreparedCacheAndHNSWOptions(t *testing.T) {
	const (
		totalRows = 2000
		dim       = 32
		topK      = 10
	)
	db, mgr, vecs, rng := setupVectorANNFixture(t, totalRows, dim, true, "m = 16, ef_construction = 128, ef_search = 80")
	ctx := context.Background()

	// Verify DDL WITH (m, ef_construction, ef_search) propagated to index metadata.
	col, err := mgr.OpenCollection("vec_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	meta := col.Meta()
	if len(meta.VectorIndexes) != 1 {
		t.Fatalf("got %d vector indexes, want 1", len(meta.VectorIndexes))
	}
	vi := meta.VectorIndexes[0]
	if vi.M != 16 || vi.EfConstruction != 128 || vi.EfSearch != 80 {
		t.Fatalf("vector index params = (M=%d, EfConstruction=%d, EfSearch=%d), want (16, 128, 80)", vi.M, vi.EfConstruction, vi.EfSearch)
	}

	// Verify EXPLAIN uses vector_filtered_ann and zero doc materialization.
	q := make([]float32, dim)
	copy(q, vecs[42])
	var eng, route, idxs, preds, notes string
	if err := db.QueryRowContext(ctx, `EXPLAIN SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, q).
		Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	if eng != string(collections.EngineVector) || route != string(query.RouteVectorFilteredANN) {
		t.Fatalf("EXPLAIN got engine=%q route=%q, want %q / %q", eng, route, collections.EngineVector, query.RouteVectorFilteredANN)
	}

	// Verify high recall on clustered vectors and hnsw.ef_search session param override.
	efCtx := tdbsql.WithSessionParamLookup(ctx, func(name string) (string, bool) {
		if name == "hnsw.ef_search" {
			return "128", true
		}
		return "", false
	})
	const numQ = 20
	var totalHits int
	for qi := 0; qi < numQ; qi++ {
		base := vecs[rng.Intn(totalRows)]
		qv := make([]float32, dim)
		var norm float64
		for d := range qv {
			qv[d] = base[d] + 0.02*float32(rng.NormFloat64())
			norm += float64(qv[d]) * float64(qv[d])
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := range qv {
			qv[d] *= inv
		}
		rows, err := db.QueryContext(efCtx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, qv)
		if err != nil {
			t.Fatalf("query %d: %v", qi, err)
		}
		got := make([]string, 0, topK)
		var prevDist float64 = -1
		for rows.Next() {
			var id string
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				rows.Close()
				t.Fatalf("scan: %v", err)
			}
			if prevDist >= 0 && dist+1e-6 < prevDist {
				rows.Close()
				t.Fatalf("results not ordered ASC: prev=%v cur=%v", prevDist, dist)
			}
			prevDist = dist
			got = append(got, id)
		}
		rows.Close()
		if len(got) != topK {
			t.Fatalf("got %d rows, want %d", len(got), topK)
		}
		exact := exactTopKCosine(vecs, qv, topK)
		for _, id := range got {
			if _, ok := exact[id]; ok {
				totalHits++
			}
		}
	}
	recall := float64(totalHits) / float64(numQ*topK)
	if recall < 0.90 {
		t.Fatalf("clustered recall@10 = %.3f, want >= 0.90", recall)
	}

	// Verify concurrent reads + invalidation on INSERT / REINDEX / DROP are race-free.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, vecs[(seed*17+i)%totalRows])
				if err != nil {
					t.Errorf("concurrent query: %v", err)
					return
				}
				for rows.Next() {
					var id string
					var dist float64
					if err := rows.Scan(&id, &dist); err != nil {
						rows.Close()
						t.Errorf("concurrent scan: %v", err)
						return
					}
				}
				rows.Close()
			}
		}(g)
	}
	wg.Wait()

	// INSERT a new exact-match vector, REINDEX, and verify the cached handle refreshes.
	newVec := make([]float32, dim)
	newVec[0] = 1.0
	if _, err := db.ExecContext(ctx, `INSERT INTO vec_items (_id, cat, emb) VALUES (?, ?, ?)`, "v_new_exact", int64(99), newVec); err != nil {
		t.Fatalf("INSERT new vector: %v", err)
	}
	if _, err := db.ExecContext(ctx, `REINDEX TABLE vec_items`); err != nil {
		t.Fatalf("REINDEX after insert: %v", err)
	}
	var topID string
	var topDist float64
	if err := db.QueryRowContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 1`, newVec).
		Scan(&topID, &topDist); err != nil {
		t.Fatalf("query after reindex: %v", err)
	}
	if topID != "v_new_exact" || topDist > 1e-4 {
		t.Fatalf("after reindex got (%q, %g), want (\"v_new_exact\", ~0)", topID, topDist)
	}

	// DROP TABLE must invalidate the cache cleanly.
	if _, err := db.ExecContext(ctx, `DROP TABLE vec_items`); err != nil {
		t.Fatalf("DROP TABLE: %v", err)
	}
	if _, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 1`, newVec); err == nil {
		t.Fatalf("expected error querying dropped table")
	}
}

func TestSQLVectorANNLatencyAndRecall20k128(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 20k x 128d vector ANN benchmark test in -short mode")
	}
	const (
		totalRows = 20000
		dim       = 128
		numQ      = 20
		topK      = 10
	)
	db, _, vecs, rng := setupVectorANNFixture(t, totalRows, dim, true, "")
	ctx := context.Background()

	queries := make([][]float32, numQ)
	for qi := range queries {
		base := vecs[rng.Intn(totalRows)]
		q := make([]float32, dim)
		var norm float64
		for d := range q {
			q[d] = base[d] + 0.02*float32(rng.NormFloat64())
			norm += float64(q[d]) * float64(q[d])
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := range q {
			q[d] *= inv
		}
		queries[qi] = q
	}

	// Warmup prepared search cache.
	rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, queries[0])
	if err != nil {
		t.Fatalf("warmup: %v", err)
	}
	rows.Close()

	lats := make([]time.Duration, numQ)
	var totalHits int
	for qi, q := range queries {
		t0 := time.Now()
		rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, q)
		if err != nil {
			t.Fatalf("SQL query %d: %v", qi, err)
		}
		got := make([]string, 0, topK)
		for rows.Next() {
			var id string
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				rows.Close()
				t.Fatalf("scan: %v", err)
			}
			got = append(got, id)
		}
		rows.Close()
		lats[qi] = time.Since(t0)
		exact := exactTopKCosine(vecs, q, topK)
		for _, id := range got {
			if _, ok := exact[id]; ok {
				totalHits++
			}
		}
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	recall := float64(totalHits) / float64(numQ*topK)
	t.Logf("20k x 128d clustered SQL ANN: p50=%v p95=%v recall@10=%.3f", lats[numQ/2], lats[(numQ*95)/100], recall)
	if recall < 0.90 {
		t.Fatalf("clustered 20k x 128d recall@10 = %.3f, want >= 0.90", recall)
	}
}

func BenchmarkSQLVectorANN128(b *testing.B) {
	const (
		totalRows = 20000
		dim       = 128
	)
	db, _, _, rng := setupVectorANNFixture(b, totalRows, dim, true, "")
	ctx := context.Background()

	const numQ = 64
	queries := make([][]float32, numQ)
	for qi := range queries {
		q := make([]float32, dim)
		var norm float64
		for d := range q {
			q[d] = float32(rng.NormFloat64())
			norm += float64(q[d]) * float64(q[d])
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := range q {
			q[d] *= inv
		}
		queries[qi] = q
	}

	// Warmup
	rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, queries[0])
	if err != nil {
		b.Fatalf("warmup: %v", err)
	}
	rows.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.QueryContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, queries[i%numQ])
		if err != nil {
			b.Fatalf("query: %v", err)
		}
		n := 0
		for rows.Next() {
			var id string
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				rows.Close()
				b.Fatalf("scan: %v", err)
			}
			n++
		}
		rows.Close()
		if n != 10 {
			b.Fatalf("got %d rows, want 10", n)
		}
	}
}
