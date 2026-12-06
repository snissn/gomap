package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"math"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

const sqlBenchDocCount = 100_000

func openBenchManager(b *testing.B) (*collections.CollectionManager, func()) {
	b.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open bench backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanup()
	}
}

func seedBenchAnalyticalCollection(b *testing.B, mgr *collections.CollectionManager, name string, opts collections.CollectionOptions, indexes []collections.IndexDefinition) *collections.Collection {
	b.Helper()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    name,
		Options: opts,
		Indexes: indexes,
	}); err != nil {
		b.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		b.Fatalf("OpenCollection(%s): %v", name, err)
	}

	depts := []string{"eng", "sales", "ops", "hr", "fin", "ml", "infra", "sec"}
	regions := []string{"us", "eu", "ap", "latam"}
	const batchSize = 4096

	isTemplateV1 := opts.DocumentFormat == collections.DocumentFormatTemplateV1
	var enc collections.TemplateV1Encoder

	for start := 0; start < sqlBenchDocCount; start += batchSize {
		end := start + batchSize
		if end > sqlBenchDocCount {
			end = sqlBenchDocCount
		}
		n := end - start
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			idx := start + i
			ids[i] = []byte(fmt.Sprintf("d%06d", idx))
			raw := fmt.Appendf(nil,
				`{"dept":"%s","region":"%s","salary":%d,"counter":%d,"status":"active"}`,
				depts[idx%len(depts)],
				regions[idx%len(regions)],
				50+(idx*37)%10000,
				idx%100,
			)
			if isTemplateV1 {
				encoded, err := enc.EncodeDocumentJSON(raw)
				if err != nil {
					b.Fatalf("EncodeDocumentJSON: %v", err)
				}
				docs[i] = encoded
			} else {
				docs[i] = raw
			}
		}
		if isTemplateV1 {
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
				b.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
			}
		} else {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
		}
	}
	if err := col.Flush(); err != nil {
		b.Fatalf("Flush(%s): %v", name, err)
	}
	return col
}

func BenchmarkTreeDBSQL(b *testing.B) {
	// 1. GROUP BY via Column Sidecars vs Projected Row Scan (100k docs).
	b.Run("GroupByColumnSidecars_100k", func(b *testing.B) {
		mgr, cleanup := openBenchManager(b)
		defer cleanup()

		var sidecarOpts collections.CollectionOptions
		raw := `{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "dept", "path": "dept", "value_type": "string", "dictionary": true},
					{"name": "salary", "path": "salary", "value_type": "int64"}
				]
			}
		}`
		if err := json.Unmarshal([]byte(raw), &sidecarOpts); err != nil {
			b.Fatalf("unmarshal sidecar opts: %v", err)
		}
		seedBenchAnalyticalCollection(b, mgr, "emps_sidecar", sidecarOpts, nil)

		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		const q = `SELECT dept, COUNT(*) AS cnt FROM emps_sidecar GROUP BY dept`
		var engine, route, idxs, preds, notes string
		if err := db.QueryRow("EXPLAIN "+q).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
			b.Fatalf("EXPLAIN: %v", err)
		}
		if route != string(query.RouteColumnSidecar) {
			b.Fatalf("expected route %q, got %q", query.RouteColumnSidecar, route)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rows, err := db.Query(q)
			if err != nil {
				b.Fatalf("query: %v", err)
			}
			var groups int
			for rows.Next() {
				var dept string
				var cnt int64
				if err := rows.Scan(&dept, &cnt); err != nil {
					b.Fatalf("scan: %v", err)
				}
				groups++
			}
			_ = rows.Close()
			if groups != 8 {
				b.Fatalf("expected 8 groups, got %d", groups)
			}
		}
	})

	b.Run("GroupByProjectedRowScan_100k", func(b *testing.B) {
		mgr, cleanup := openBenchManager(b)
		defer cleanup()

		seedBenchAnalyticalCollection(b, mgr, "emps_row", collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		}, nil)

		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		const q = `SELECT dept, COUNT(*) AS cnt FROM emps_row GROUP BY dept`
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rows, err := db.Query(q)
			if err != nil {
				b.Fatalf("query: %v", err)
			}
			var groups int
			for rows.Next() {
				var dept string
				var cnt int64
				if err := rows.Scan(&dept, &cnt); err != nil {
					b.Fatalf("scan: %v", err)
				}
				groups++
			}
			_ = rows.Close()
			if groups != 8 {
				b.Fatalf("expected 8 groups, got %d", groups)
			}
		}
	})

	// 2. ORDER BY ... LIMIT 20 Late Materialization (100k docs).
	b.Run("OrderByLimit20LateMat_100k", func(b *testing.B) {
		mgr, cleanup := openBenchManager(b)
		defer cleanup()

		seedBenchAnalyticalCollection(b, mgr, "emps_topn", collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		}, []collections.IndexDefinition{
			{
				Name:      "idx_salary",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "salary", Direction: 1},
				},
			},
		})

		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		const q = `SELECT _id, dept, salary FROM emps_topn ORDER BY salary DESC LIMIT 20`
		var engine, route, idxs, preds, notes string
		if err := db.QueryRow("EXPLAIN "+q).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
			b.Fatalf("EXPLAIN: %v", err)
		}
		if route != string(query.RouteLateMaterializedTopN) {
			b.Fatalf("expected route %q, got %q", query.RouteLateMaterializedTopN, route)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rows, err := db.Query(q)
			if err != nil {
				b.Fatalf("query: %v", err)
			}
			var count int
			for rows.Next() {
				var id, dept string
				var sal int64
				if err := rows.Scan(&id, &dept, &sal); err != nil {
					b.Fatalf("scan: %v", err)
				}
				count++
			}
			_ = rows.Close()
			if count != 20 {
				b.Fatalf("expected 20 rows, got %d", count)
			}
		}
	})

	// 3. VECTOR_DISTANCE Filtered ANN (100k docs).
	b.Run("VectorDistanceFilteredANN_100k", func(b *testing.B) {
		d, err := backenddb.Open(backenddb.Options{
			Dir: b.TempDir(),
		})
		if err != nil {
			b.Fatalf("open backend: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "vecs",
			Indexes: []collections.IndexDefinition{
				{
					Name:      "idx_cat",
					ValueType: collections.IndexValueBSONOrderedV2,
					Components: []collections.IndexComponent{
						{Field: "category", Direction: 1},
					},
				},
			},
		}); err != nil {
			b.Fatalf("create vecs: %v", err)
		}
		col, err := mgr.OpenCollection("vecs")
		if err != nil {
			b.Fatalf("open vecs: %v", err)
		}
		if _, err := col.CreateVectorIndex(collections.VectorIndexDefinition{
			Name:                  "vec_emb",
			Field:                 "embedding",
			Dimensions:            8,
			Metric:                collections.VectorMetricCosine,
			OnlineDeltaMaxVectors: sqlBenchDocCount + 1024,
		}); err != nil {
			b.Fatalf("CreateVectorIndex: %v", err)
		}
		cats := []string{"books", "tools", "music", "games", "home", "sports", "food", "tech"}
		const batchSize = 4096
		for start := 0; start < sqlBenchDocCount; start += batchSize {
			end := start + batchSize
			if end > sqlBenchDocCount {
				end = sqlBenchDocCount
			}
			n := end - start
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				idx := start + i
				ids[i] = []byte(fmt.Sprintf("v%06d", idx))
				angle := float64(idx%360) * math.Pi / 180.0
				v0 := math.Cos(angle)
				v1 := math.Sin(angle)
				v2 := float64((idx%17)+1) / 20.0
				docs[i] = fmt.Appendf(nil,
					`{"category":"%s","embedding":[%.4f,%.4f,%.4f,0.1,0.2,0.3,0.4,0.5]}`,
					cats[idx%len(cats)], v0, v1, v2,
				)
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch vecs: %v", err)
			}
		}
		if err := col.Flush(); err != nil {
			b.Fatalf("flush vecs: %v", err)
		}
		if _, err := col.CompactVectorIndex(context.Background(), "vec_emb"); err != nil {
			b.Fatalf("CompactVectorIndex: %v", err)
		}

		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		qVec := []float32{1.0, 0.0, 0.2, 0.1, 0.2, 0.3, 0.4, 0.5}
		const q = `SELECT _id, VECTOR_DISTANCE(embedding, ?) AS dist FROM vecs WHERE category = ? ORDER BY dist ASC LIMIT 10`
		var engine, route, idxs, preds, notes string
		if err := db.QueryRow("EXPLAIN "+q, qVec, "books").Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
			b.Fatalf("EXPLAIN: %v", err)
		}
		if route != string(query.RouteVectorFilteredANN) {
			b.Fatalf("expected route %q, got %q", query.RouteVectorFilteredANN, route)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rows, err := db.QueryContext(context.Background(), q, qVec, "books")
			if err != nil {
				b.Fatalf("vector query: %v", err)
			}
			var count int
			for rows.Next() {
				var id string
				var dist float64
				if err := rows.Scan(&id, &dist); err != nil {
					b.Fatalf("scan: %v", err)
				}
				count++
			}
			_ = rows.Close()
			if count == 0 {
				b.Fatalf("expected vector results")
			}
		}
	})

	// 4. template-v1 Point UPDATE ... SET counter = counter + 1 WHERE _id = ? (100k docs).
	b.Run("TemplateV1PointUpdateInc_100k", func(b *testing.B) {
		mgr, cleanup := openBenchManager(b)
		defer cleanup()

		seedBenchAnalyticalCollection(b, mgr, "emps_tv1", collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatTemplateV1,
		}, nil)

		conn := tdbsql.NewConnector(mgr)
		db := stdsql.OpenDB(conn)
		defer func() { _ = db.Close() }()

		const q = `UPDATE emps_tv1 SET counter = counter + 1 WHERE _id = ?`
		stmt, err := db.Prepare(q)
		if err != nil {
			b.Fatalf("prepare: %v", err)
		}
		defer func() { _ = stmt.Close() }()

		// Pre-build ID strings to isolate UPDATE cost.
		ids := make([]string, 1024)
		for i := range ids {
			ids[i] = fmt.Sprintf("d%06d", i)
		}

		conn.ResetUpdateStats()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := stmt.Exec(ids[i&1023]); err != nil {
				b.Fatalf("update: %v", err)
			}
		}
		b.StopTimer()
		st := conn.UpdateStats()
		b.ReportMetric(float64(st.TemplateV1PatchStats.FastPathSpliced)/float64(b.N), "fast_path_spliced/op")
		if st.TemplateV1PatchStats.FastPathSpliced == 0 {
			b.Fatalf("expected FastPathSpliced > 0, got %+v", st.TemplateV1PatchStats)
		}
	})
}

func BenchmarkSQLTxn_InsertCommit(b *testing.B) {
	mgr, cleanup := openBenchManager(b)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "txn_items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	ids := make([]string, b.N)
	for i := range ids {
		ids[i] = fmt.Sprintf("k%09d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.Begin()
		if err != nil {
			b.Fatalf("Begin: %v", err)
		}
		if _, err := tx.Exec(`INSERT INTO txn_items (_id, val) VALUES (?, ?)`, ids[i], int64(i)); err != nil {
			_ = tx.Rollback()
			b.Fatalf("INSERT: %v", err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}

func BenchmarkSQLTxn_PointRead(b *testing.B) {
	mgr, cleanup := openBenchManager(b)
	defer cleanup()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "txn_reads",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	const nDocs = 1024
	ids := make([]string, nDocs)
	for i := 0; i < nDocs; i++ {
		ids[i] = fmt.Sprintf("r%06d", i)
		if _, err := db.Exec(`INSERT INTO txn_reads (_id, val) VALUES (?, ?)`, ids[i], int64(i)); err != nil {
			b.Fatalf("seed INSERT: %v", err)
		}
	}

	tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		b.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.Prepare(`SELECT val FROM txn_reads WHERE _id = ?`)
	if err != nil {
		b.Fatalf("Prepare: %v", err)
	}
	defer func() { _ = stmt.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var val int64
		if err := stmt.QueryRow(ids[i&(nDocs-1)]).Scan(&val); err != nil {
			b.Fatalf("QueryRow: %v", err)
		}
	}
}
