package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openJSONBenchBlueskyCollection(t *testing.T, withAggregateMetadata bool) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()

	dir := t.TempDir()
	openDB := func() (*collections.CollectionManager, func() error) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.ValueLog.PointerThreshold = 128
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		return mgr, func() error {
			err1 := mgr.Close()
			err2 := closeDB()
			if err1 != nil {
				return err1
			}
			return err2
		}
	}
	mgr, closeSetup := openDB()

	aggMetaJSON := ``
	if withAggregateMetadata {
		aggMetaJSON = fmt.Sprintf(`,"aggregate_metadata":[
			{"name":"event_count","group_column":"event","kind":%q},
			{"name":"feed_event_hour_count","column":"time_us","group_column":"event","kind":%q,"predicates":[
				{"column":"kind","value":"commit"},
				{"column":"operation","value":"create"},
				{"column":"event","kind":%q,"values":["app.bsky.feed.post","app.bsky.feed.repost","app.bsky.feed.like"]}
			]}
		]`, collections.ColumnAggregateCount, collections.ColumnAggregateGroupHourCount, collections.ColumnPhysicalQueryPredicateInList)
	}
	var colOpts collections.CollectionOptions
	rawOpts := fmt.Sprintf(`{
		"document_format":"json",
		"column_store":{
			"enabled":true,
			"columns":[
				{"name":"event","path":"commit.collection","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"did","path":"did","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"kind","path":"kind","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"operation","path":"commit.operation","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"time_us","path":"time_us","value_type":"int64","owner":%q}
			],
			"sort_key":[{"column":"time_us"}],
			"retained_payload":%q,
			"retained_payload_encoding":%q,
			"reconstruction":%q%s
		}
	}`,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.ColumnRetainedPayloadNonColumn,
		collections.ColumnRetainedPayloadEncodingSemanticStreamV1,
		collections.ColumnReconstructionRetainedPayloadAndColumns,
		aggMetaJSON,
	)
	if err := json.Unmarshal([]byte(rawOpts), &colOpts); err != nil {
		_ = closeSetup()
		t.Fatalf("unmarshal options: %v", err)
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bluesky",
		Options: colOpts,
	}); err != nil {
		_ = closeSetup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		_ = closeSetup()
		t.Fatalf("OpenCollection setup: %v", err)
	}

	// Base timestamp: 2024-09-05T00:00:00Z in microseconds (exact midnight UTC).
	const baseUS int64 = 1725494400_000_000
	const hourUS int64 = 3_600_000_000
	const secUS int64 = 1_000_000

	docs := []string{
		// did:plc:alpha: 3 posts, min = base + 1h + 10s, max = base + 5h + 45s (span = 4h + 35s)
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"p1"}}}`, baseUS+1*hourUS+10*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"p2"}}}`, baseUS+3*hourUS+20*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"p3"}}}`, baseUS+5*hourUS+45*secUS),
		// did:plc:beta: 2 posts, min = base + 0h + 5s (earliest!), max = base + 10h + 100s (largest span = 10h + 95s!)
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"b1"}}}`, baseUS+0*hourUS+5*secUS),
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"b2"}}}`, baseUS+10*hourUS+100*secUS),
		// did:plc:gamma: 2 posts, min = base + 2h + 30s, max = base + 8h + 90s (span = 6h + 60s)
		fmt.Sprintf(`{"did":"did:plc:gamma","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"g1"}}}`, baseUS+2*hourUS+30*secUS),
		fmt.Sprintf(`{"did":"did:plc:gamma","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"g2"}}}`, baseUS+8*hourUS+90*secUS),
		// did:plc:delta: 2 posts, min = base + 4h + 15s, max = base + 4h + 25s (small span = 10s)
		fmt.Sprintf(`{"did":"did:plc:delta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"d1"}}}`, baseUS+4*hourUS+15*secUS),
		fmt.Sprintf(`{"did":"did:plc:delta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"d2"}}}`, baseUS+4*hourUS+25*secUS),
		// likes & reposts & follows across multiple hours and users
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s1"}}}`, baseUS+1*hourUS+11*secUS),
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s2"}}}`, baseUS+1*hourUS+12*secUS),
		fmt.Sprintf(`{"did":"did:plc:gamma","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s3"}}}`, baseUS+23*hourUS+59*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s4"}}}`, baseUS+23*hourUS+500*secUS),
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.repost","record":{"subject":"r1"}}}`, baseUS+2*hourUS+7*secUS),
		fmt.Sprintf(`{"did":"did:plc:delta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.repost","record":{"subject":"r2"}}}`, baseUS+2*hourUS+8*secUS),
		fmt.Sprintf(`{"did":"did:plc:epsilon","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.graph.follow","record":{"subject":"f1"}}}`, baseUS+6*hourUS+3*secUS),
		// Non-create commit (must be excluded by operation = 'create')
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post"}}`, baseUS+12*hourUS+1*secUS),
		// Non-commit identity event (missing commit.collection and commit.operation!)
		fmt.Sprintf(`{"did":"did:plc:ident1","time_us":%d,"kind":"identity","identity":{"handle":"ident1.bsky.social"}}`, baseUS+7*hourUS+2*secUS),
	}

	ids := make([][]byte, len(docs))
	rawDocs := make([][]byte, len(docs))
	for i, doc := range docs {
		ids[i] = []byte(fmt.Sprintf("%020d", i+1))
		rawDocs[i] = []byte(doc)
	}
	if _, err := col.InsertBatch(ids, rawDocs); err != nil {
		_ = closeSetup()
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := closeSetup(); err != nil {
		t.Fatalf("Close setup db: %v", err)
	}

	reopenMgr, closeReopen := openDB()
	reopenCol, err := reopenMgr.OpenCollection("bluesky")
	if err != nil {
		_ = closeReopen()
		t.Fatalf("OpenCollection reopened: %v", err)
	}
	prepared, err := reopenCol.PrepareQueryReadyColumnGeneration(context.Background(), collections.QueryReadyColumnPreparationOptions{
		MaxWorkers:       1,
		MaxInFlightBytes: 64 << 20,
	})
	closePrepared := func() {
		if prepared != nil {
			_ = prepared.Close()
		}
		_ = closeReopen()
	}
	if typedcolumn.QueryReadyGenerationFileOpenSupported() {
		if err != nil {
			closePrepared()
			t.Fatalf("PrepareQueryReadyColumnGeneration: %v", err)
		}
	} else {
		var openErr *typedcolumn.QueryReadyGenerationOpenError
		if prepared != nil || !errors.As(err, &openErr) ||
			openErr.State != typedcolumn.QueryReadyOpenUnsupportedOrStale ||
			!strings.Contains(openErr.Error(), "mmap range is unsupported") {
			closePrepared()
			t.Fatalf("PrepareQueryReadyColumnGeneration: prepared=%p err=%v, want unsupported mmap", prepared, err)
		}
	}
	return reopenMgr, reopenCol, closePrepared
}

func assertSQLUsesColumnSidecar(t *testing.T, db *stdsql.DB, col *collections.Collection, mgr *collections.CollectionManager, sqlQuery string) {
	t.Helper()
	ctx := context.Background()

	// 1. Check EXPLAIN via database/sql (columns: engine, route, selected_indexes, pushed_predicates, notes).
	var explainEngine, explainRoute, explainIndexes, explainPushed, explainNotes string
	if err := db.QueryRowContext(ctx, "EXPLAIN "+sqlQuery).Scan(&explainEngine, &explainRoute, &explainIndexes, &explainPushed, &explainNotes); err != nil {
		t.Fatalf("EXPLAIN %q failed: %v", sqlQuery, err)
	}
	if explainRoute != string(query.RouteColumnSidecar) {
		t.Fatalf("EXPLAIN %q did not route to %s: engine=%q route=%q notes=%q", sqlQuery, query.RouteColumnSidecar, explainEngine, explainRoute, explainNotes)
	}

	// 2. Check CompileSelect + Plan.Execute stats directly (zero primary doc reads / materializations).
	stmt, err := tdbsql.ParseUncached(sqlQuery)
	if err != nil {
		t.Fatalf("ParseUncached(%q): %v", sqlQuery, err)
	}
	sel, ok := stmt.(*tdbsql.SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", stmt)
	}
	cs, err := tdbsql.CompileSelect(col, mgr, sel, nil, query.QueryOptions{})
	if err != nil {
		t.Fatalf("CompileSelect(%q): %v", sqlQuery, err)
	}
	if got := cs.Plan.Explain().Route; got != query.RouteColumnSidecar {
		t.Fatalf("CompileSelect(%q) route=%s want %s (notes=%v)", sqlQuery, got, query.RouteColumnSidecar, cs.Plan.Explain().Notes)
	}
	res, err := cs.Plan.Execute(ctx)
	if err != nil {
		t.Fatalf("Plan.Execute(%q): %v", sqlQuery, err)
	}
	if res.Stats.Route != query.RouteColumnSidecar {
		t.Fatalf("Plan.Execute(%q) runtime stats.Route=%s want %s (fell back!)", sqlQuery, res.Stats.Route, query.RouteColumnSidecar)
	}
	if res.Stats.PrimaryDocsRead != 0 || res.Stats.FullDocsMaterialized != 0 {
		t.Fatalf("Plan.Execute(%q) touched primary docs: PrimaryDocsRead=%d FullDocsMaterialized=%d", sqlQuery, res.Stats.PrimaryDocsRead, res.Stats.FullDocsMaterialized)
	}
}

func TestSQLJSONBenchAllSixPushdownParity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		aggMeta bool
	}{
		{name: "no_aggregate_metadata", aggMeta: false},
		{name: "auto_aggregate_metadata", aggMeta: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, col, cleanup := openJSONBenchBlueskyCollection(t, tc.aggMeta)
			defer cleanup()

			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()
			ctx := context.Background()

			commitCreate := []collections.ColumnPhysicalQueryPredicate{
				{Column: "kind", Value: "commit"},
				{Column: "operation", Value: "create"},
			}
			feedCreate := append(append([]collections.ColumnPhysicalQueryPredicate(nil), commitCreate...), collections.ColumnPhysicalQueryPredicate{
				Column: "event",
				Kind:   collections.ColumnPhysicalQueryPredicateInList,
				Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"},
			})
			postCreate := append(append([]collections.ColumnPhysicalQueryPredicate(nil), commitCreate...), collections.ColumnPhysicalQueryPredicate{
				Column: "event",
				Value:  "app.bsky.feed.post",
			})

			// --- Q1: event count ---
			t.Run("q1", func(t *testing.T) {
				physReq := collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQueryGroupCount,
					GroupColumn: "event",
				}
				if tc.aggMeta {
					physReq.AggregateMetadataName = "event_count"
				}
				physRes, err := col.RunColumnPhysicalQuery(physReq)
				if err != nil {
					t.Fatalf("RunColumnPhysicalQuery(q1): %v", err)
				}
				want := make(map[string]int64, len(physRes.Groups))
				for _, g := range physRes.Groups {
					want[g.Key] = int64(g.Count)
				}

				queries := []string{
					`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`,
					`SELECT COALESCE("commit.collection", '') AS event, COUNT(*) AS count FROM bluesky GROUP BY COALESCE("commit.collection", '') ORDER BY count DESC`,
				}
				for _, q := range queries {
					assertSQLUsesColumnSidecar(t, db, col, mgr, q)
					rows, err := db.QueryContext(ctx, q)
					if err != nil {
						t.Fatalf("QueryContext(%q): %v", q, err)
					}
					got := make(map[string]int64)
					var prevCount int64 = 1<<62 - 1
					for rows.Next() {
						var ev string
						var cnt int64
						if err := rows.Scan(&ev, &cnt); err != nil {
							_ = rows.Close()
							t.Fatalf("Scan: %v", err)
						}
						if cnt > prevCount {
							_ = rows.Close()
							t.Fatalf("q1 not ordered DESC: %d after %d", cnt, prevCount)
						}
						prevCount = cnt
						got[ev] = cnt
					}
					if err := rows.Err(); err != nil {
						_ = rows.Close()
						t.Fatalf("rows.Err: %v", err)
					}
					_ = rows.Close()
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("q1 (%s) got=%v want=%v", q, got, want)
					}
				}
			})

			// --- Q2: event count + distinct users ---
			t.Run("q2", func(t *testing.T) {
				physRes, err := col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:           collections.ColumnPhysicalQueryGroupCountAndDistinct,
					GroupColumn:    "event",
					DistinctColumn: "did",
					Predicates:     commitCreate,
				})
				if err != nil {
					t.Fatalf("RunColumnPhysicalQuery(q2): %v", err)
				}
				type pair struct{ count, users int64 }
				want := make(map[string]pair, len(physRes.Groups))
				for _, g := range physRes.Groups {
					want[g.Key] = pair{count: int64(g.Count), users: int64(g.DistinctCount)}
				}

				queries := []string{
					`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count, uniqExact(COALESCE(data.did, '')) AS users FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' GROUP BY event ORDER BY count DESC`,
					`SELECT COALESCE("commit.collection", '') AS event, COUNT(*) AS count, COUNT(DISTINCT COALESCE(did, '')) AS users FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' GROUP BY COALESCE("commit.collection", '') ORDER BY count DESC`,
				}
				for _, q := range queries {
					assertSQLUsesColumnSidecar(t, db, col, mgr, q)
					rows, err := db.QueryContext(ctx, q)
					if err != nil {
						t.Fatalf("QueryContext(%q): %v", q, err)
					}
					got := make(map[string]pair)
					for rows.Next() {
						var ev string
						var cnt, users int64
						if err := rows.Scan(&ev, &cnt, &users); err != nil {
							_ = rows.Close()
							t.Fatalf("Scan: %v", err)
						}
						got[ev] = pair{count: cnt, users: users}
					}
					if err := rows.Err(); err != nil {
						_ = rows.Close()
						t.Fatalf("rows.Err: %v", err)
					}
					_ = rows.Close()
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("q2 (%s) got=%v want=%v", q, got, want)
					}
				}
			})

			// --- Q3: event x hour_of_day count ---
			t.Run("q3", func(t *testing.T) {
				physReq := collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQueryGroupHourCount,
					GroupColumn: "event",
					ValueColumn: "time_us",
					Predicates:  feedCreate,
				}
				if tc.aggMeta {
					physReq.AggregateMetadataName = "feed_event_hour_count"
				}
				physRes, err := col.RunColumnPhysicalQuery(physReq)
				if err != nil {
					t.Fatalf("RunColumnPhysicalQuery(q3): %v", err)
				}
				type q3Row struct {
					event string
					hour  int64
					count int64
				}
				want := make([]q3Row, 0, len(physRes.Groups))
				for _, g := range physRes.Groups {
					want = append(want, q3Row{event: g.Key, hour: int64(g.Hour), count: int64(g.Count)})
				}
				sort.Slice(want, func(i, j int) bool {
					if want[i].hour != want[j].hour {
						return want[i].hour < want[j].hour
					}
					return want[i].event < want[j].event
				})

				queries := []string{
					`SELECT data.commit.collection AS event, toHour(fromUnixTimestamp64Micro(data.time_us)) AS hour_of_day, count() AS count FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection IN ['app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like'] GROUP BY event, hour_of_day ORDER BY hour_of_day, event`,
					`SELECT "commit.collection" AS event, EXTRACT(HOUR FROM fromUnixTimestamp64Micro(time_us)) AS hour_of_day, COUNT(*) AS count FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY "commit.collection", hour_of_day ORDER BY hour_of_day, event`,
					`SELECT "commit.collection" AS event, (FLOOR(time_us / 3600000000) % 24) AS hour_of_day, COUNT(*) AS count FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY "commit.collection", hour_of_day ORDER BY hour_of_day, event`,
					`SELECT "commit.collection" AS event, (intDiv(time_us, 3600000000) % 24) AS hour_of_day, COUNT(*) AS count FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY "commit.collection", hour_of_day ORDER BY hour_of_day, event`,
				}
				for _, q := range queries {
					assertSQLUsesColumnSidecar(t, db, col, mgr, q)
					rows, err := db.QueryContext(ctx, q)
					if err != nil {
						t.Fatalf("QueryContext(%q): %v", q, err)
					}
					var got []q3Row
					for rows.Next() {
						var r q3Row
						if err := rows.Scan(&r.event, &r.hour, &r.count); err != nil {
							_ = rows.Close()
							t.Fatalf("Scan: %v", err)
						}
						got = append(got, r)
					}
					if err := rows.Err(); err != nil {
						_ = rows.Close()
						t.Fatalf("rows.Err: %v", err)
					}
					_ = rows.Close()
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("q3 (%s) got=%+v want=%+v", q, got, want)
					}
				}
			})

			// --- Q4: earliest 3 posters (MIN(time_us) ASC LIMIT 3) ---
			t.Run("q4", func(t *testing.T) {
				physRes, err := col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQueryGroupMinInt64,
					GroupColumn: "did",
					ValueColumn: "time_us",
					Predicates:  postCreate,
					TopK:        3,
					TopKOrder:   collections.ColumnPhysicalQueryTopKInt64Asc,
				})
				if err != nil {
					t.Fatalf("RunColumnPhysicalQuery(q4): %v", err)
				}
				type q4Row struct {
					userID string
					ts     int64
				}
				want := make([]q4Row, 0, len(physRes.Groups))
				for _, g := range physRes.Groups {
					want = append(want, q4Row{userID: g.Key, ts: g.Int64})
				}

				queries := []string{
					`SELECT data.did::String AS user_id, min(fromUnixTimestamp64Micro(data.time_us)) AS first_post_ts FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY first_post_ts ASC LIMIT 3`,
					`SELECT COALESCE(did, '') AS user_id, MIN(time_us) AS first_post_ts FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" = 'app.bsky.feed.post' GROUP BY COALESCE(did, '') ORDER BY first_post_ts ASC LIMIT 3`,
				}
				for _, q := range queries {
					assertSQLUsesColumnSidecar(t, db, col, mgr, q)
					rows, err := db.QueryContext(ctx, q)
					if err != nil {
						t.Fatalf("QueryContext(%q): %v", q, err)
					}
					var got []q4Row
					for rows.Next() {
						var r q4Row
						if err := rows.Scan(&r.userID, &r.ts); err != nil {
							_ = rows.Close()
							t.Fatalf("Scan: %v", err)
						}
						got = append(got, r)
					}
					if err := rows.Err(); err != nil {
						_ = rows.Close()
						t.Fatalf("rows.Err: %v", err)
					}
					_ = rows.Close()
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("q4 (%s) got=%+v want=%+v", q, got, want)
					}
				}
			})

			// --- Q5: top 3 longest activity spans (MAX(time_us) - MIN(time_us) DESC LIMIT 3) ---
			t.Run("q5", func(t *testing.T) {
				physRes, err := col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQueryGroupInt64Span,
					GroupColumn: "did",
					ValueColumn: "time_us",
					Predicates:  postCreate,
					TopK:        3,
					TopKOrder:   collections.ColumnPhysicalQueryTopKInt64Desc,
				})
				if err != nil {
					t.Fatalf("RunColumnPhysicalQuery(q5): %v", err)
				}
				type q5Row struct {
					userID string
					span   int64
				}
				wantUS := make([]q5Row, 0, len(physRes.Groups))
				wantMS := make([]q5Row, 0, len(physRes.Groups))
				for _, g := range physRes.Groups {
					wantUS = append(wantUS, q5Row{userID: g.Key, span: g.Int64})
					wantMS = append(wantMS, q5Row{userID: g.Key, span: g.Int64 / 1000})
				}

				for _, variant := range []struct {
					sql  string
					want []q5Row
				}{
					{
						sql:  `SELECT COALESCE(did, '') AS user_id, (MAX(time_us) - MIN(time_us)) AS activity_span FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" = 'app.bsky.feed.post' GROUP BY COALESCE(did, '') ORDER BY activity_span DESC LIMIT 3`,
						want: wantUS,
					},
					{
						sql:  `SELECT data.did::String AS user_id, date_diff('microseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY activity_span DESC LIMIT 3`,
						want: wantUS,
					},
					{
						sql:  `SELECT data.did::String AS user_id, date_diff('milliseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY activity_span DESC LIMIT 3`,
						want: wantMS,
					},
				} {
					assertSQLUsesColumnSidecar(t, db, col, mgr, variant.sql)
					rows, err := db.QueryContext(ctx, variant.sql)
					if err != nil {
						t.Fatalf("QueryContext(%q): %v", variant.sql, err)
					}
					var got []q5Row
					for rows.Next() {
						var r q5Row
						if err := rows.Scan(&r.userID, &r.span); err != nil {
							_ = rows.Close()
							t.Fatalf("Scan: %v", err)
						}
						got = append(got, r)
					}
					if err := rows.Err(); err != nil {
						_ = rows.Close()
						t.Fatalf("rows.Err: %v", err)
					}
					_ = rows.Close()
					if !reflect.DeepEqual(got, variant.want) {
						t.Fatalf("q5 (%s) got=%+v want=%+v", variant.sql, got, variant.want)
					}
				}
			})

			// --- QExpr: SUM(second_of_day * second_of_day) ---
			t.Run("qexpr", func(t *testing.T) {
				physRes, err := col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQuerySumSecondOfDaySquare,
					ValueColumn: "time_us",
				})
				if err != nil {
					t.Fatalf("RunColumnPhysicalQuery(qexpr): %v", err)
				}
				if len(physRes.Groups) != 1 {
					t.Fatalf("expected 1 group for qexpr, got %+v", physRes.Groups)
				}
				want := physRes.Groups[0].Int64

				queries := []string{
					`SELECT SUM((intDiv(data.time_us, 1000000) % 86400) * (intDiv(data.time_us, 1000000) % 86400)) AS sum_sq FROM bluesky AS data`,
					`SELECT SUM((FLOOR(time_us / 1000000) % 86400) * (FLOOR(time_us / 1000000) % 86400)) AS sum_sq FROM bluesky`,
					`SELECT SUM(POWER(toUnixTimestamp(fromUnixTimestamp64Micro(data.time_us)) % 86400, 2)) AS sum_sq FROM bluesky AS data`,
				}
				for _, q := range queries {
					assertSQLUsesColumnSidecar(t, db, col, mgr, q)
					var got int64
					if err := db.QueryRowContext(ctx, q).Scan(&got); err != nil {
						t.Fatalf("QueryRowContext(%q): %v", q, err)
					}
					if got != want {
						t.Fatalf("qexpr (%s) got=%d want=%d", q, got, want)
					}
				}
			})
		})
	}
}

func TestSQLJSONBenchPushdownReviewGuards(t *testing.T) {
	mgr, col, cleanup := openJSONBenchBlueskyCollection(t, false)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	// 1. Fractional '/' in hour-grouping MUST NOT route to RouteColumnSidecar (OpDiv is float64).
	t.Run("FractionalDivHourDeclined", func(t *testing.T) {
		const q = `SELECT "commit.collection" AS event, ((time_us / 3600000000) % 24) AS hour_of_day, COUNT(*) AS count FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY "commit.collection", hour_of_day`
		stmt, err := tdbsql.ParseUncached(q)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		cs, err := tdbsql.CompileSelect(col, mgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect: %v", err)
		}
		if cs.Plan.Explain().Route == query.RouteColumnSidecar {
			t.Fatalf("fractional '/' hour grouping must NOT route to %s", query.RouteColumnSidecar)
		}
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("QueryContext: %v", err)
		}
		defer func() { _ = rows.Close() }()
		sawFractional := false
		for rows.Next() {
			var ev string
			var hr float64
			var cnt int64
			if err := rows.Scan(&ev, &hr, &cnt); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			if hr != float64(int64(hr)) {
				sawFractional = true
			}
		}
		if !sawFractional {
			t.Fatalf("expected fractional hour_of_day values to be preserved")
		}
	})

	// 2. Fractional '/' in second-of-day SUM MUST NOT route to RouteColumnSidecar.
	t.Run("FractionalDivSecondOfDaySumDeclined", func(t *testing.T) {
		const q = `SELECT SUM(((time_us / 1000000) % 86400) * ((time_us / 1000000) % 86400)) AS sum_sq FROM bluesky`
		stmt, err := tdbsql.ParseUncached(q)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		cs, err := tdbsql.CompileSelect(col, mgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect: %v", err)
		}
		if cs.Plan.Explain().Route == query.RouteColumnSidecar {
			t.Fatalf("fractional '/' second-of-day SUM must NOT route to %s", query.RouteColumnSidecar)
		}
	})

	// 3. Bare nullable dictionary GROUP BY MUST NOT silently merge NULL into "".
	t.Run("NullableGroupKeyPreservesNullOnShreddedCollection", func(t *testing.T) {
		const q = `SELECT "commit.collection" AS event, COUNT(*) AS count FROM bluesky GROUP BY "commit.collection"`
		stmt, err := tdbsql.ParseUncached(q)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		cs, err := tdbsql.CompileSelect(col, mgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect: %v", err)
		}
		if cs.Plan.Explain().Route == query.RouteColumnSidecar {
			t.Fatalf("bare nullable GROUP BY must NOT route to %s", query.RouteColumnSidecar)
		}
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("QueryContext: %v", err)
		}
		defer func() { _ = rows.Close() }()
		sawNull := false
		for rows.Next() {
			var ev stdsql.NullString
			var cnt int64
			if err := rows.Scan(&ev, &cnt); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			if !ev.Valid {
				sawNull = true
				if cnt != 1 {
					t.Fatalf("NULL group count=%d want 1", cnt)
				}
			}
		}
		if !sawNull {
			t.Fatalf("expected NULL group key for identity event missing commit.collection")
		}
	})

	// 4. Empty PostProject with [MIN, MAX] MUST NOT lower onto GroupInt64Span.
	t.Run("EmptyPostProjectSpanDeclined", func(t *testing.T) {
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			Filter: query.And(
				query.Eq(query.Field("kind"), query.Lit(query.StringValue("commit"))),
				query.And(
					query.Eq(query.Field("commit.operation"), query.Lit(query.StringValue("create"))),
					query.And(
						query.Eq(query.Field("commit.collection"), query.Lit(query.StringValue("app.bsky.feed.post"))),
						query.Neq(query.Field("did"), query.Lit(query.StringValue(""))),
					),
				),
			),
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "did", Expr: query.Field("did")}},
				Aggs: []query.AggSpec{
					{Name: "min_ts", Op: query.AggMin, Expr: query.Field("time_us")},
					{Name: "max_ts", Op: query.AggMax, Expr: query.Field("time_us")},
				},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route == query.RouteColumnSidecar {
			t.Fatalf("empty PostProject [MIN, MAX] must NOT lower to %s", query.RouteColumnSidecar)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) == 0 {
			t.Fatalf("expected non-empty result")
		}
		for _, r := range res.Rows {
			if r.Values[1].I64 <= 0 || r.Values[2].I64 < r.Values[1].I64 {
				t.Fatalf("unexpected [did, min, max] row: %+v", r.Values)
			}
		}
	})

	// 5. Microsecond timestamp units from fromUnixTimestamp64Micro must survive
	// intermediate expressions (COALESCE, grouped MIN/MAX) when passed to
	// toUnixTimestamp, toHour, and EXTRACT.
	t.Run("MicroTimestampUnitsPreservedThroughIntermediateExprs", func(t *testing.T) {
		var sec int64
		if err := db.QueryRowContext(ctx, `SELECT toUnixTimestamp(COALESCE(fromUnixTimestamp64Micro(1500000), 0))`).Scan(&sec); err != nil {
			t.Fatalf("COALESCE toUnixTimestamp: %v", err)
		}
		if sec != 1 {
			t.Fatalf("toUnixTimestamp(COALESCE(fromUnixTimestamp64Micro(1500000), 0)) = %d, want 1", sec)
		}

		var hr int64
		if err := db.QueryRowContext(ctx, `SELECT EXTRACT(HOUR FROM COALESCE(fromUnixTimestamp64Micro(7200000000), 0))`).Scan(&hr); err != nil {
			t.Fatalf("COALESCE EXTRACT HOUR: %v", err)
		}
		if hr != 2 {
			t.Fatalf("EXTRACT(HOUR FROM COALESCE(fromUnixTimestamp64Micro(7200000000), 0)) = %d, want 2", hr)
		}

		var minSec int64
		if err := db.QueryRowContext(ctx, `SELECT toUnixTimestamp(MIN(fromUnixTimestamp64Micro(time_us))) FROM bluesky`).Scan(&minSec); err != nil {
			t.Fatalf("MIN toUnixTimestamp: %v", err)
		}
		if minSec < 1_700_000_000 || minSec > 1_800_000_000 {
			t.Fatalf("toUnixTimestamp(MIN(fromUnixTimestamp64Micro(time_us))) = %d, want Unix seconds (~1.725e9), not microseconds", minSec)
		}
	})

	// 6. Bare toHour(time_us) without fromUnixTimestamp64Micro uses Unix-second
	// semantics in scalar evaluation and must NOT lower to the microsecond sidecar reducer.
	t.Run("BareToHourDeclined", func(t *testing.T) {
		const q = `SELECT "commit.collection" AS event, toHour(time_us) AS hr, COUNT(*) AS cnt FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY "commit.collection", hr`
		stmt, err := tdbsql.ParseUncached(q)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		cs, err := tdbsql.CompileSelect(col, mgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect: %v", err)
		}
		if cs.Plan.Explain().Route == query.RouteColumnSidecar {
			t.Fatalf("bare toHour(time_us) without fromUnixTimestamp64Micro must NOT route to %s", query.RouteColumnSidecar)
		}
	})
}
