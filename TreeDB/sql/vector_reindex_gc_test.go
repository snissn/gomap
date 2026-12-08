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
