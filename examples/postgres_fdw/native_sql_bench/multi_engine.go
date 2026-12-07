package main

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

// runMultiEngineShowcase benchmarks TreeDB's ENGINE = hybrid (HTAP columnar
// sidecar GROUP BY + row-primary OLTP point reads) and ENGINE = vector
// (native HNSW ANN via VECTOR_DISTANCE) directly through Go database/sql with
// zero PostgreSQL server process and ProfileCommandWALDurable durability.
func runMultiEngineShowcase(ctx context.Context, cfg config, out io.Writer) error {
	dir := cfg.dir
	cleanupDir := false
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "treedb-multi-engine-sql-*")
		if err != nil {
			return err
		}
		cleanupDir = true
	}
	if cleanupDir {
		defer func() { _ = os.RemoveAll(dir) }()
	}

	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		return fmt.Errorf("save format config: %w", err)
	}
	owner, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		return fmt.Errorf("open treedb: %w", err)
	}
	defer func() { _ = owner.Close() }()
	mgr := collections.NewCollectionManager(owner)
	defer func() { _ = mgr.Close() }()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)

	emit := newJSONEmitter(out)

	// --- 1. ENGINE = hybrid (HTAP: columnar sidecar GROUP BY + row-primary point lookup) ---
	htapRows := cfg.rows
	if htapRows <= 0 {
		htapRows = 64000
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE htap_events (
		id BIGINT NOT NULL PRIMARY KEY,
		dept TEXT NOT NULL,
		amount BIGINT NOT NULL
	) ENGINE = hybrid WITH (columns = 'dept,amount')`); err != nil {
		return fmt.Errorf("create htap_events: %w", err)
	}

	const numDepts = 50
	const batchSize = 2000
	depts := make([]string, numDepts)
	for i := 0; i < numDepts; i++ {
		depts[i] = fmt.Sprintf("dept_%02d", i)
	}

	t0 := time.Now()
	for base := 0; base < htapRows; base += batchSize {
		n := min(batchSize, htapRows-base)
		var sb strings.Builder
		sb.WriteString("INSERT INTO htap_events (id, dept, amount) VALUES ")
		args := make([]any, 0, n*3)
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := int64(base + i)
			sb.WriteString("(?, ?, ?)")
			args = append(args, id, depts[id%numDepts], (id*17)%10000)
		}
		if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
			return fmt.Errorf("seed htap_events batch %d: %w", base, err)
		}
	}
	htapLoadSec := time.Since(t0).Seconds()

	var hybEngine, hybRoute, hybIdxs, hybPreds, hybNotes string
	if err := db.QueryRowContext(ctx, `EXPLAIN SELECT dept, SUM(amount) FROM htap_events GROUP BY dept`).Scan(&hybEngine, &hybRoute, &hybIdxs, &hybPreds, &hybNotes); err != nil {
		return fmt.Errorf("explain htap group by: %w", err)
	}
	if hybRoute != "column_sidecar" {
		return fmt.Errorf("htap group by route = %q, want %q", hybRoute, "column_sidecar")
	}

	// Warmup + timed GROUP BY analytics over ENGINE = hybrid.
	wantGroups := min(htapRows, numDepts)
	for i := 0; i < 3; i++ {
		if err := drainGroupBy(ctx, db, wantGroups); err != nil {
			return err
		}
	}
	groupIters := 25
	groupLats := make([]float64, 0, groupIters)
	for i := 0; i < groupIters; i++ {
		st := time.Now()
		if err := drainGroupBy(ctx, db, wantGroups); err != nil {
			return err
		}
		groupLats = append(groupLats, float64(time.Since(st).Microseconds())/1000.0)
	}
	sort.Float64s(groupLats)

	// Timed row-primary point lookups on the exact same ENGINE = hybrid table.
	ptStmt, err := db.PrepareContext(ctx, `SELECT id, dept, amount FROM htap_events WHERE id = ?`)
	if err != nil {
		return fmt.Errorf("prepare htap point: %w", err)
	}
	defer func() { _ = ptStmt.Close() }()
	rng := rand.New(rand.NewSource(42))
	ptIters := 500
	ptLats := make([]float64, 0, ptIters)
	for i := 0; i < ptIters; i++ {
		target := int64(rng.Intn(htapRows))
		st := time.Now()
		var gotID, gotAmt int64
		var gotDept string
		if err := ptStmt.QueryRowContext(ctx, target).Scan(&gotID, &gotDept, &gotAmt); err != nil {
			return fmt.Errorf("htap point id=%d: %w", target, err)
		}
		ptLats = append(ptLats, float64(time.Since(st).Microseconds()))
	}
	sort.Float64s(ptLats)

	if err := emit.emit(map[string]any{
		"op":             "multi_engine_hybrid",
		"engine":         hybEngine,
		"groupby_route":  hybRoute,
		"rows":           htapRows,
		"load_rows_s":    int64(float64(htapRows) / htapLoadSec),
		"groupby_p50_ms": round1(groupLats[len(groupLats)/2]),
		"groupby_p95_ms": round1(groupLats[(len(groupLats)*95)/100]),
		"point_p50_us":   round1(ptLats[len(ptLats)/2]),
		"point_p95_us":   round1(ptLats[(len(ptLats)*95)/100]),
	}); err != nil {
		return err
	}

	// --- 2. ENGINE = vector (cfg.vecRows x 128d cosine ANN via pure SQL VECTOR_DISTANCE + REINDEX TABLE) ---
	vecRows := cfg.vecRows
	if vecRows <= 0 {
		vecRows = 50000
	}
	const vecDim = 128
	if _, err := db.ExecContext(ctx, `CREATE TABLE vec_items (cat BIGINT NOT NULL, emb VECTOR(128) NOT NULL) ENGINE = vector WITH (vector_field = 'emb', vector_dim = 128, metric = 'cosine')`); err != nil {
		return fmt.Errorf("create vec_items: %w", err)
	}
	makeUnitVec := func(seed int64) []float32 {
		r := rand.New(rand.NewSource(seed))
		v := make([]float32, vecDim)
		var norm float64
		for j := 0; j < vecDim; j++ {
			x := r.Float32()*2 - 1
			v[j] = x
			norm += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for j := range v {
			v[j] *= inv
		}
		return v
	}

	allVecs := make([][]float32, vecRows)

	tv0 := time.Now()
	const vecBatch = 500
	for base := 0; base < vecRows; base += vecBatch {
		n := min(vecBatch, vecRows-base)
		var sb strings.Builder
		sb.WriteString("INSERT INTO vec_items (_id, cat, emb) VALUES ")
		args := make([]any, 0, n*3)
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			v := makeUnitVec(int64(id + 1))
			allVecs[id] = v
			sb.WriteString("(?, ?, ?)")
			args = append(args, fmt.Sprintf("v%06d", id), int64(id%10), v)
		}
		if _, err := db.ExecContext(ctx, sb.String(), args...); err != nil {
			return fmt.Errorf("seed vec_items batch %d: %w", base, err)
		}
	}
	vecLoadSec := time.Since(tv0).Seconds()

	tr0 := time.Now()
	if _, err := db.ExecContext(ctx, `REINDEX TABLE vec_items`); err != nil {
		return fmt.Errorf("reindex vec_items: %w", err)
	}
	reindexSec := time.Since(tr0).Seconds()

	qVec := makeUnitVec(123456)
	var vecEngine, vecRoute, vecIdxs, vecPreds, vecNotes string
	if err := db.QueryRowContext(ctx, `EXPLAIN SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`, qVec).Scan(&vecEngine, &vecRoute, &vecIdxs, &vecPreds, &vecNotes); err != nil {
		return fmt.Errorf("explain vec ann: %w", err)
	}
	if vecRoute != "vector_filtered_ann" {
		return fmt.Errorf("vec ann route = %q, want %q", vecRoute, "vector_filtered_ann")
	}

	vecStmt, err := db.PrepareContext(ctx, `SELECT _id, VECTOR_DISTANCE(emb, ?) AS dist FROM vec_items ORDER BY dist ASC LIMIT 10`)
	if err != nil {
		return fmt.Errorf("prepare vec ann: %w", err)
	}
	defer func() { _ = vecStmt.Close() }()

	// Warmup 5 ANN queries.
	for i := 0; i < 5; i++ {
		rows, err := vecStmt.QueryContext(ctx, makeUnitVec(int64(800000+i)))
		if err != nil {
			return fmt.Errorf("vec ann warmup %d: %w", i, err)
		}
		for rows.Next() {
		}
		_ = rows.Close()
	}

	const (
		vecIters     = 100
		recallSample = 5
		topK         = 10
	)
	vecLats := make([]float64, 0, vecIters)
	recallSum := 0.0
	for i := 0; i < vecIters; i++ {
		qv := makeUnitVec(int64(900000 + i))
		st := time.Now()
		rows, err := vecStmt.QueryContext(ctx, qv)
		if err != nil {
			return fmt.Errorf("vec ann iter %d: %w", i, err)
		}
		gotIDs := make([]string, 0, topK)
		for rows.Next() {
			var id string
			var dist float64
			if err := rows.Scan(&id, &dist); err != nil {
				_ = rows.Close()
				return err
			}
			gotIDs = append(gotIDs, id)
		}
		rowErr := rows.Err()
		_ = rows.Close()
		if rowErr != nil {
			return fmt.Errorf("vec ann iter %d rows: %w", i, rowErr)
		}
		if len(gotIDs) != topK {
			return fmt.Errorf("vec ann returned %d rows, want %d", len(gotIDs), topK)
		}
		vecLats = append(vecLats, float64(time.Since(st).Microseconds())/1000.0)
		if i < recallSample {
			recallSum += exactCosineRecallAtK(allVecs, qv, gotIDs, topK)
		}
	}
	sort.Float64s(vecLats)

	if err := emit.emit(map[string]any{
		"op":           "multi_engine_vector",
		"engine":       vecEngine,
		"ann_route":    vecRoute,
		"rows":         vecRows,
		"dim":          vecDim,
		"load_rows_s":  int64(float64(vecRows) / vecLoadSec),
		"reindex_sec":  math.Round(reindexSec*100) / 100,
		"ann_p50_ms":   round1(vecLats[len(vecLats)/2]),
		"ann_p95_ms":   round1(vecLats[(len(vecLats)*95)/100]),
		"recall_at_10": math.Round((recallSum/float64(recallSample))*1000) / 1000,
	}); err != nil {
		return err
	}
	return nil
}

func exactCosineRecallAtK(allVecs [][]float32, qv []float32, gotIDs []string, k int) float64 {
	type scored struct {
		idx  int
		dist float64
	}
	scores := make([]scored, len(allVecs))
	for i, v := range allVecs {
		var dot float64
		for d := range v {
			dot += float64(v[d]) * float64(qv[d])
		}
		scores[i] = scored{idx: i, dist: 1.0 - dot}
	}
	sort.Slice(scores, func(i, j int) bool {
		if scores[i].dist != scores[j].dist {
			return scores[i].dist < scores[j].dist
		}
		return scores[i].idx < scores[j].idx
	})
	exact := make(map[string]struct{}, k)
	for i := 0; i < k && i < len(scores); i++ {
		exact[fmt.Sprintf("v%06d", scores[i].idx)] = struct{}{}
	}
	hits := 0
	for _, id := range gotIDs {
		if _, ok := exact[id]; ok {
			hits++
		}
	}
	return float64(hits) / float64(k)
}

func drainGroupBy(ctx context.Context, db *stdsql.DB, wantGroups int) error {
	rows, err := db.QueryContext(ctx, `SELECT dept, SUM(amount) FROM htap_events GROUP BY dept ORDER BY dept`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for rows.Next() {
		var dept string
		var sum int64
		if err := rows.Scan(&dept, &sum); err != nil {
			return err
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != wantGroups {
		return fmt.Errorf("htap group by returned %d groups, want %d", n, wantGroups)
	}
	return nil
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}
