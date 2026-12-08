package sql_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestSQLVectorReindexReclaimsSupersededAssetsAndQuantizedSession(t *testing.T) {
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
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	ddl := `CREATE TABLE vec_sql_p9 (
		id INT NOT NULL,
		cat TEXT NOT NULL,
		emb VECTOR(32) NOT NULL
	) ENGINE = vector WITH (
		metric = 'cosine',
		vector_quant = 'scalar_u8,fp8_e4m3,sq4,rabitq_1bit_fastscan',
		m = 16,
		ef_construction = 64,
		ef_search = 64
	)`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	col, err := mgr.OpenCollection("vec_sql_p9")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	meta := col.Meta()
	if len(meta.VectorIndexes) != 1 {
		t.Fatalf("vector indexes=%d want 1", len(meta.VectorIndexes))
	}
	if len(meta.VectorIndexes[0].QuantizedIndexes) != 4 {
		t.Fatalf("QuantizedIndexes=%+v want 4 codecs", meta.VectorIndexes[0].QuantizedIndexes)
	}

	rng := rand.New(rand.NewSource(99))
	makeVec := func() []float32 {
		vals := make([]float32, 32)
		var norm float64
		for i := range vals {
			v := rng.NormFloat64()
			vals[i] = float32(v)
			norm += v * v
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for i := range vals {
			vals[i] *= inv
		}
		return vals
	}
	makeVecLit := func() string {
		v := makeVec()
		parts := make([]string, len(v))
		for i, x := range v {
			parts[i] = fmt.Sprintf("%.5f", x)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}

	for b := 0; b < 2; b++ {
		for i := 0; i < 60; i++ {
			id := b*60 + i + 1
			if _, err := db.ExecContext(ctx, "INSERT INTO vec_sql_p9 (id, cat, emb) VALUES ($1, $2, $3)", id, fmt.Sprintf("c%d", id%5), makeVec()); err != nil {
				t.Fatalf("INSERT id=%d: %v", id, err)
			}
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush batch %d: %v", b, err)
		}
	}

	if _, err := db.ExecContext(ctx, "REINDEX TABLE vec_sql_p9"); err != nil {
		t.Fatalf("REINDEX TABLE: %v", err)
	}
	gcDry, err := col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC DryRun: %v", err)
	}
	if !gcDry.Plan.Complete {
		t.Fatalf("expected complete GC plan after REINDEX")
	}
	if gcDry.SegmentsEligible != 0 {
		t.Fatalf("expected 0 eligible uncollected segments after REINDEX, got %d", gcDry.SegmentsEligible)
	}

	for _, mode := range []string{"quantized_rerank", "quantized_only", "exact"} {
		qCtx := tdbsql.WithSessionParamLookup(ctx, func(name string) (string, bool) {
			switch name {
			case "hnsw.ef_search":
				return "64", true
			case "hnsw.query_mode":
				return mode, true
			case "hnsw.rerank_candidates":
				return "24", true
			}
			return "", false
		})
		qLit := makeVecLit()
		qSQL := fmt.Sprintf("SELECT id FROM vec_sql_p9 ORDER BY VECTOR_DISTANCE(emb, '%s', 'cosine') LIMIT 5", qLit)
		rows, err := db.QueryContext(qCtx, qSQL)
		if err != nil {
			t.Fatalf("mode=%s SELECT: %v", mode, err)
		}
		cnt := 0
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			cnt++
		}
		rows.Close()
		if cnt != 5 {
			t.Fatalf("mode=%s got %d rows want 5", mode, cnt)
		}
	}
}

func TestSQLVectorCosineNormalizedF32V1EndToEnd(t *testing.T) {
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
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()

	// Fail-closed DDL validation checks.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_rep_metric (
		id INT NOT NULL,
		emb VECTOR(8) NOT NULL
	) ENGINE = vector WITH (metric = 'l2', vector_representation = 'cosine_normalized_f32_v1')`); err == nil {
		t.Fatalf("expected error for l2 metric with cosine_normalized_f32_v1")
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_rep_null (
		id INT NOT NULL,
		emb VECTOR(8)
	) ENGINE = vector WITH (metric = 'cosine', vector_representation = 'cosine_normalized_f32_v1')`); err == nil {
		t.Fatalf("expected error for nullable vector column with cosine_normalized_f32_v1")
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_rep_name (
		id INT NOT NULL,
		emb VECTOR(8) NOT NULL
	) ENGINE = vector WITH (metric = 'cosine', vector_representation = 'bogus_v99')`); err == nil {
		t.Fatalf("expected error for unknown vector_representation")
	}

	ddl := `CREATE TABLE vec_norm_p10 (
		id INT NOT NULL,
		cat TEXT NOT NULL,
		emb VECTOR(16) NOT NULL
	) ENGINE = vector WITH (
		metric = 'cosine',
		vector_representation = 'cosine_normalized_f32_v1',
		vector_quant = 'scalar_u8',
		m = 16,
		ef_construction = 64,
		ef_search = 64
	)`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE cosine_normalized_f32_v1: %v", err)
	}

	col, err := mgr.OpenCollection("vec_norm_p10")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	meta := col.Meta()
	if len(meta.VectorIndexes) != 1 || meta.VectorIndexes[0].Representation != collections.VectorIndexRepresentationCosineNormalizedF32V1 {
		t.Fatalf("unexpected VectorIndexes=%+v", meta.VectorIndexes)
	}

	rng := rand.New(rand.NewSource(123))
	makeRawVec := func() []float32 {
		// Unnormalized non-zero vector — canonical typed admission normalizes it automatically.
		vals := make([]float32, 16)
		for i := range vals {
			vals[i] = float32(rng.NormFloat64()*3.0 + 0.5)
		}
		return vals
	}
	makeVecLit := func() string {
		v := makeRawVec()
		parts := make([]string, len(v))
		for i, x := range v {
			parts[i] = fmt.Sprintf("%.5f", x)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}

	for i := 1; i <= 50; i++ {
		if _, err := db.ExecContext(ctx, "INSERT INTO vec_norm_p10 (id, cat, emb) VALUES ($1, $2, $3)", i, fmt.Sprintf("c%d", i%5), makeRawVec()); err != nil {
			t.Fatalf("INSERT id=%d: %v", i, err)
		}
	}
	// Verify INSERT ... RETURNING projects canonicalized unit-normalized vector values.
	unnorm := make([]float32, 16)
	unnorm[0] = 2.0
	var retID int
	var retCat string
	var retEmb string
	if err := db.QueryRowContext(ctx, "INSERT INTO vec_norm_p10 (id, cat, emb) VALUES ($1, $2, $3) RETURNING id, cat, emb", 51, "c1", unnorm).Scan(&retID, &retCat, &retEmb); err != nil {
		t.Fatalf("INSERT RETURNING: %v", err)
	}
	if retID != 51 || retCat != "c1" {
		t.Fatalf("INSERT RETURNING got id=%d cat=%q want 51/c1", retID, retCat)
	}
	if !strings.HasPrefix(retEmb, "[1,0,0,") && !strings.HasPrefix(retEmb, "[1.0") {
		t.Fatalf("INSERT RETURNING expected unit-normalized emb starting with 1, got %q", retEmb)
	}

	// Verify string document IDs (id TEXT NOT NULL) resolve consistently without _id.
	if _, err := db.ExecContext(ctx, `CREATE TABLE vec_norm_text_p10 (
		id TEXT NOT NULL,
		cat TEXT NOT NULL,
		emb VECTOR(16) NOT NULL
	) ENGINE = vector WITH (
		metric = 'cosine',
		vector_representation = 'cosine_normalized_f32_v1',
		vector_quant = 'scalar_u8'
	)`); err != nil {
		t.Fatalf("CREATE TABLE vec_norm_text_p10: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO vec_norm_text_p10 (id, cat, emb) VALUES ($1, $2, $3)", "doc-alpha", "c0", unnorm); err != nil {
		t.Fatalf("INSERT string id into vec_norm_text_p10: %v", err)
	}
	var gotTextID, gotTextCat string
	if err := db.QueryRowContext(ctx, "SELECT id, cat FROM vec_norm_text_p10 WHERE id = 'doc-alpha'").Scan(&gotTextID, &gotTextCat); err != nil {
		t.Fatalf("SELECT string id from vec_norm_text_p10: %v", err)
	}
	if gotTextID != "doc-alpha" || gotTextCat != "c0" {
		t.Fatalf("vec_norm_text_p10 got id=%q cat=%q want doc-alpha/c0", gotTextID, gotTextCat)
	}

	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := db.ExecContext(ctx, "REINDEX TABLE vec_norm_p10"); err != nil {
		t.Fatalf("REINDEX TABLE: %v", err)
	}

	for _, mode := range []string{"quantized_rerank", "quantized_only", "exact"} {
		qCtx := tdbsql.WithSessionParamLookup(ctx, func(name string) (string, bool) {
			switch name {
			case "hnsw.ef_search":
				return "64", true
			case "hnsw.query_mode":
				return mode, true
			case "hnsw.quantized_index":
				return "scalar_u8", true
			case "hnsw.rerank_candidates":
				return "32", true
			default:
				return "", false
			}
		})
		qLit := makeVecLit()
		rows, err := db.QueryContext(qCtx, fmt.Sprintf("SELECT id, cat FROM vec_norm_p10 ORDER BY VECTOR_DISTANCE(emb, '%s', 'cosine') LIMIT 5", qLit))
		if err != nil {
			t.Fatalf("ANN SELECT mode=%s: %v", mode, err)
		}
		got := 0
		for rows.Next() {
			var id int
			var cat string
			if err := rows.Scan(&id, &cat); err != nil {
				_ = rows.Close()
				t.Fatalf("Scan mode=%s: %v", mode, err)
			}
			got++
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			t.Fatalf("rows.Err mode=%s: %v", mode, err)
		}
		_ = rows.Close()
		if got != 5 {
			t.Fatalf("mode=%s got %d rows want 5", mode, got)
		}
	}
}
