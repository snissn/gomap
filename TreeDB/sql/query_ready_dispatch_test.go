package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

type qrdFixture struct {
	dir     string
	mgr     *collections.CollectionManager
	col     *collections.Collection
	closeDB func() error
}

func qrdOpenBlueskyFixture(t *testing.T, withAggregateMetadata bool, multiPartBatches int) *qrdFixture {
	t.Helper()
	dir := t.TempDir()

	openDB := func() (*collections.CollectionManager, func() error) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.ValueLog.PointerThreshold = 128
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("qrd open db: %v", err)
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
		t.Fatalf("qrd unmarshal options: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bluesky",
		Options: colOpts,
	}); err != nil {
		_ = closeSetup()
		t.Fatalf("qrd CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		_ = closeSetup()
		t.Fatalf("qrd OpenCollection: %v", err)
	}

	const baseUS int64 = 1725494400_000_000
	const hourUS int64 = 3_600_000_000
	const secUS int64 = 1_000_000

	docs := []string{
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"p1"}}}`, baseUS+1*hourUS+10*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"p2"}}}`, baseUS+3*hourUS+20*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"p3"}}}`, baseUS+5*hourUS+45*secUS),
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"b1"}}}`, baseUS+0*hourUS+5*secUS),
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"b2"}}}`, baseUS+10*hourUS+100*secUS),
		fmt.Sprintf(`{"did":"did:plc:gamma","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"g1"}}}`, baseUS+2*hourUS+30*secUS),
		fmt.Sprintf(`{"did":"did:plc:gamma","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"g2"}}}`, baseUS+8*hourUS+90*secUS),
		fmt.Sprintf(`{"did":"did:plc:delta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"d1"}}}`, baseUS+4*hourUS+15*secUS),
		fmt.Sprintf(`{"did":"did:plc:delta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"d2"}}}`, baseUS+4*hourUS+25*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s1"}}}`, baseUS+1*hourUS+11*secUS),
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s2"}}}`, baseUS+1*hourUS+12*secUS),
		fmt.Sprintf(`{"did":"did:plc:gamma","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s3"}}}`, baseUS+23*hourUS+59*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like","record":{"subject":"s4"}}}`, baseUS+23*hourUS+500*secUS),
		fmt.Sprintf(`{"did":"did:plc:beta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.repost","record":{"subject":"r1"}}}`, baseUS+2*hourUS+7*secUS),
		fmt.Sprintf(`{"did":"did:plc:delta","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.repost","record":{"subject":"r2"}}}`, baseUS+2*hourUS+8*secUS),
		fmt.Sprintf(`{"did":"did:plc:epsilon","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.graph.follow","record":{"subject":"f1"}}}`, baseUS+6*hourUS+3*secUS),
		fmt.Sprintf(`{"did":"did:plc:alpha","time_us":%d,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post"}}`, baseUS+12*hourUS+1*secUS),
		fmt.Sprintf(`{"did":"did:plc:ident1","time_us":%d,"kind":"identity","identity":{"handle":"ident1.bsky.social"}}`, baseUS+7*hourUS+2*secUS),
	}

	if multiPartBatches <= 1 {
		ids := make([][]byte, len(docs))
		rawDocs := make([][]byte, len(docs))
		for i, doc := range docs {
			ids[i] = []byte(fmt.Sprintf("%020d", i+1))
			rawDocs[i] = []byte(doc)
		}
		if _, err := col.InsertBatch(ids, rawDocs); err != nil {
			_ = closeSetup()
			t.Fatalf("qrd InsertBatch: %v", err)
		}
	} else {
		// Insert initial batch plus additional disjoint future-timestamp batches
		// to produce multiple typed-column parts for Top-K zone-map pruning tests.
		ids := make([][]byte, len(docs))
		rawDocs := make([][]byte, len(docs))
		for i, doc := range docs {
			ids[i] = []byte(fmt.Sprintf("%020d", i+1))
			rawDocs[i] = []byte(doc)
		}
		if _, err := col.InsertBatch(ids, rawDocs); err != nil {
			_ = closeSetup()
			t.Fatalf("qrd InsertBatch(0): %v", err)
		}
		nextID := len(docs) + 1
		for b := 1; b < multiPartBatches; b++ {
			batchBase := baseUS + int64(b+2)*24*hourUS
			bIDs := make([][]byte, 4)
			bDocs := make([][]byte, 4)
			for j := 0; j < 4; j++ {
				bIDs[j] = []byte(fmt.Sprintf("%020d", nextID))
				nextID++
				bDocs[j] = []byte(fmt.Sprintf(
					`{"did":"did:plc:later_%d_%d","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"late"}}}`,
					b, j, batchBase+int64(j)*secUS,
				))
			}
			if _, err := col.InsertBatch(bIDs, bDocs); err != nil {
				_ = closeSetup()
				t.Fatalf("qrd InsertBatch(%d): %v", b, err)
			}
		}
	}

	if err := closeSetup(); err != nil {
		t.Fatalf("qrd close setup: %v", err)
	}

	reopenMgr, closeReopen := openDB()
	reopenCol, err := reopenMgr.OpenCollection("bluesky")
	if err != nil {
		_ = closeReopen()
		t.Fatalf("qrd reopen collection: %v", err)
	}
	f := &qrdFixture{
		dir:     dir,
		mgr:     reopenMgr,
		col:     reopenCol,
		closeDB: closeReopen,
	}
	t.Cleanup(func() {
		if f.closeDB != nil {
			_ = f.closeDB()
		}
	})
	return f
}

func qrdExec(t *testing.T, conn *stdsql.Conn, sqlStr string) {
	t.Helper()
	if _, err := conn.ExecContext(context.Background(), sqlStr); err != nil {
		t.Fatalf("qrdExec(%q): %v", sqlStr, err)
	}
}

func qrdAssertNoCacheActivity(t *testing.T, hits, misses int64) {
	t.Helper()
	if hits != 0 || misses != 0 {
		t.Fatalf("expected no QueryReady cache activity without mmap, got hits=%d misses=%d", hits, misses)
	}
}

func qrdAssertCacheStats(t *testing.T, connector *tdbsql.Connector, wantHits, wantMisses int64) {
	t.Helper()
	hits, misses := connector.QueryReadyCacheStats()
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		qrdAssertNoCacheActivity(t, hits, misses)
	} else if hits != wantHits || misses != wantMisses {
		t.Fatalf("QueryReady cache hits=%d misses=%d, want hits=%d misses=%d", hits, misses, wantHits, wantMisses)
	}
}

func qrdAssertCacheActivity(t *testing.T, connector *tdbsql.Connector) {
	t.Helper()
	hits, misses := connector.QueryReadyCacheStats()
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		qrdAssertNoCacheActivity(t, hits, misses)
	} else if hits+misses == 0 {
		t.Fatalf("expected QueryReady cache activity, got hits=%d misses=%d", hits, misses)
	}
}

func TestQueryReadyDispatchParityAllSix(t *testing.T) {
	for _, tc := range []struct {
		name        string
		withAggMeta bool
		sessionMode string // "auto" or "off"
	}{
		{name: "no_meta_auto", withAggMeta: false, sessionMode: "auto"},
		{name: "with_meta_auto", withAggMeta: true, sessionMode: "auto"},
		{name: "with_meta_off", withAggMeta: true, sessionMode: "off"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := qrdOpenBlueskyFixture(t, tc.withAggMeta, 1)
			connector := tdbsql.NewConnector(fx.mgr)
			db := stdsql.OpenDB(connector)
			defer func() { _ = db.Close() }()

			ctx := context.Background()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("db.Conn: %v", err)
			}
			defer func() { _ = conn.Close() }()

			qrdExec(t, conn, fmt.Sprintf("SET treedb.aggregate_metadata = '%s'", tc.sessionMode))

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

			// Q1
			t.Run("q1", func(t *testing.T) {
				physRes, err := fx.col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQueryGroupCount,
					GroupColumn: "event",
				})
				if err != nil {
					t.Fatalf("physical q1: %v", err)
				}
				want := make(map[string]int64, len(physRes.Groups))
				for _, g := range physRes.Groups {
					want[g.Key] = int64(g.Count)
				}
				const q = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`
				rows, err := conn.QueryContext(ctx, q)
				if err != nil {
					t.Fatalf("sql q1: %v", err)
				}
				got := make(map[string]int64)
				var prev int64 = 1<<62 - 1
				for rows.Next() {
					var ev string
					var cnt int64
					if err := rows.Scan(&ev, &cnt); err != nil {
						_ = rows.Close()
						t.Fatalf("scan q1: %v", err)
					}
					if cnt > prev {
						_ = rows.Close()
						t.Fatalf("q1 not ordered DESC: %d after %d", cnt, prev)
					}
					prev = cnt
					got[ev] = cnt
				}
				_ = rows.Close()
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("q1 got=%v want=%v", got, want)
				}
			})

			// Q2
			t.Run("q2", func(t *testing.T) {
				physRes, err := fx.col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:           collections.ColumnPhysicalQueryGroupCountAndDistinct,
					GroupColumn:    "event",
					DistinctColumn: "did",
					Predicates:     commitCreate,
				})
				if err != nil {
					t.Fatalf("physical q2: %v", err)
				}
				type pair struct{ count, users int64 }
				want := make(map[string]pair, len(physRes.Groups))
				for _, g := range physRes.Groups {
					want[g.Key] = pair{count: int64(g.Count), users: int64(g.DistinctCount)}
				}
				const q = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count, uniqExact(COALESCE(data.did, '')) AS users FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' GROUP BY event ORDER BY count DESC`
				rows, err := conn.QueryContext(ctx, q)
				if err != nil {
					t.Fatalf("sql q2: %v", err)
				}
				got := make(map[string]pair)
				for rows.Next() {
					var ev string
					var cnt, users int64
					if err := rows.Scan(&ev, &cnt, &users); err != nil {
						_ = rows.Close()
						t.Fatalf("scan q2: %v", err)
					}
					got[ev] = pair{count: cnt, users: users}
				}
				_ = rows.Close()
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("q2 got=%v want=%v", got, want)
				}
			})

			// Q3
			t.Run("q3", func(t *testing.T) {
				physRes, err := fx.col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQueryGroupHourCount,
					GroupColumn: "event",
					ValueColumn: "time_us",
					Predicates:  feedCreate,
				})
				if err != nil {
					t.Fatalf("physical q3: %v", err)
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
				const q = `SELECT data.commit.collection AS event, toHour(fromUnixTimestamp64Micro(data.time_us)) AS hour_of_day, count() AS count FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection IN ['app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like'] GROUP BY event, hour_of_day ORDER BY hour_of_day, event`
				rows, err := conn.QueryContext(ctx, q)
				if err != nil {
					t.Fatalf("sql q3: %v", err)
				}
				var got []q3Row
				for rows.Next() {
					var r q3Row
					if err := rows.Scan(&r.event, &r.hour, &r.count); err != nil {
						_ = rows.Close()
						t.Fatalf("scan q3: %v", err)
					}
					got = append(got, r)
				}
				_ = rows.Close()
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("q3 got=%+v want=%+v", got, want)
				}
			})

			// Q4 (dynamic Top-K MIN)
			t.Run("q4", func(t *testing.T) {
				physRes, err := fx.col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:              collections.ColumnPhysicalQueryGroupMinInt64,
					GroupColumn:       "did",
					ValueColumn:       "time_us",
					Predicates:        postCreate,
					TopK:              3,
					TopKOrder:         collections.ColumnPhysicalQueryTopKInt64Asc,
					SkipEmptyGroupKey: true,
				})
				if err != nil {
					t.Fatalf("physical q4: %v", err)
				}
				type q4Row struct {
					userID string
					ts     int64
				}
				want := make([]q4Row, 0, len(physRes.Groups))
				for _, g := range physRes.Groups {
					want = append(want, q4Row{userID: g.Key, ts: g.Int64})
				}
				const q = `SELECT data.did::String AS user_id, min(fromUnixTimestamp64Micro(data.time_us)) AS first_post_ts FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY first_post_ts ASC LIMIT 3`
				rows, err := conn.QueryContext(ctx, q)
				if err != nil {
					t.Fatalf("sql q4: %v", err)
				}
				var got []q4Row
				for rows.Next() {
					var r q4Row
					if err := rows.Scan(&r.userID, &r.ts); err != nil {
						_ = rows.Close()
						t.Fatalf("scan q4: %v", err)
					}
					got = append(got, r)
				}
				_ = rows.Close()
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("q4 got=%+v want=%+v", got, want)
				}
			})

			// Q5 (span DESC LIMIT 3 in us & ms)
			t.Run("q5", func(t *testing.T) {
				physRes, err := fx.col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:              collections.ColumnPhysicalQueryGroupInt64Span,
					GroupColumn:       "did",
					ValueColumn:       "time_us",
					Predicates:        postCreate,
					TopK:              3,
					TopKOrder:         collections.ColumnPhysicalQueryTopKInt64Desc,
					SkipEmptyGroupKey: true,
				})
				if err != nil {
					t.Fatalf("physical q5: %v", err)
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
				for _, v := range []struct {
					q    string
					want []q5Row
				}{
					{
						q:    `SELECT COALESCE(did, '') AS user_id, (MAX(time_us) - MIN(time_us)) AS activity_span FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" = 'app.bsky.feed.post' AND did != '' GROUP BY COALESCE(did, '') ORDER BY activity_span DESC LIMIT 3`,
						want: wantUS,
					},
					{
						q:    `SELECT data.did::String AS user_id, date_diff('milliseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY activity_span DESC LIMIT 3`,
						want: wantMS,
					},
				} {
					rows, err := conn.QueryContext(ctx, v.q)
					if err != nil {
						t.Fatalf("sql q5: %v", err)
					}
					var got []q5Row
					for rows.Next() {
						var r q5Row
						if err := rows.Scan(&r.userID, &r.span); err != nil {
							_ = rows.Close()
							t.Fatalf("scan q5: %v", err)
						}
						got = append(got, r)
					}
					_ = rows.Close()
					if !reflect.DeepEqual(got, v.want) {
						t.Fatalf("q5 got=%+v want=%+v", got, v.want)
					}
				}
			})

			// QExpr
			t.Run("qexpr", func(t *testing.T) {
				physRes, err := fx.col.RunColumnPhysicalQuery(collections.ColumnPhysicalQueryRequest{
					Kind:        collections.ColumnPhysicalQuerySumSecondOfDaySquare,
					ValueColumn: "time_us",
				})
				if err != nil {
					t.Fatalf("physical qexpr: %v", err)
				}
				want := physRes.Groups[0].Int64
				const q = `SELECT SUM((intDiv(data.time_us, 1000000) % 86400) * (intDiv(data.time_us, 1000000) % 86400)) AS sum_sq FROM bluesky AS data`
				var got int64
				if err := conn.QueryRowContext(ctx, q).Scan(&got); err != nil {
					t.Fatalf("sql qexpr: %v", err)
				}
				if got != want {
					t.Fatalf("qexpr got=%d want=%d", got, want)
				}
			})

			// Verify Connector cached & reused QueryReadyColumnPreparedGeneration!
			hits, misses := connector.QueryReadyCacheStats()
			if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
				qrdAssertNoCacheActivity(t, hits, misses)
			} else if misses != 1 {
				t.Fatalf("expected exactly 1 QueryReady cache miss, got hits=%d misses=%d", hits, misses)
			} else if hits < 3 {
				t.Fatalf("expected >= 3 QueryReady cache hits across q1-q5+qexpr, got hits=%d misses=%d", hits, misses)
			}
		})
	}
}

func TestQueryReadyStreamSelectParity(t *testing.T) {
	fx := qrdOpenBlueskyFixture(t, false, 1)
	connector := tdbsql.NewConnector(fx.mgr)
	defer func() { _ = connector.Close() }()

	stmt, err := tdbsql.ParseUncached(`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	sel := stmt.(*tdbsql.SelectStmt)
	var gotRows int
	cols, handled, err := connector.StreamSelect(context.Background(), sel, nil, nil, func(row []query.Value) error {
		if len(row) != 2 {
			return fmt.Errorf("expected 2 cols, got %d", len(row))
		}
		gotRows++
		return nil
	})
	if err != nil || !handled {
		t.Fatalf("StreamSelect handled=%v err=%v", handled, err)
	}
	if !reflect.DeepEqual(cols, []string{"event", "count"}) {
		t.Fatalf("StreamSelect cols=%v want [event count]", cols)
	}
	if gotRows == 0 {
		t.Fatalf("StreamSelect returned 0 rows")
	}
	qrdAssertCacheStats(t, connector, 0, 1)
	// The second call reuses the cached prepared generation when supported.
	_, handled, err = connector.StreamSelect(context.Background(), sel, nil, nil, func([]query.Value) error { return nil })
	if err != nil || !handled {
		t.Fatalf("2nd StreamSelect handled=%v err=%v", handled, err)
	}
	qrdAssertCacheStats(t, connector, 1, 1)
}

func TestQueryReadySessionSettings(t *testing.T) {
	fx := qrdOpenBlueskyFixture(t, true, 1)
	db := tdbsql.OpenDB(fx.mgr)
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	var val string
	if err := conn.QueryRowContext(ctx, `SHOW treedb.aggregate_metadata`).Scan(&val); err != nil {
		t.Fatalf("SHOW treedb.aggregate_metadata: %v", err)
	}
	if val != "auto" {
		t.Fatalf("default treedb.aggregate_metadata = %q, want auto", val)
	}

	qrdExec(t, conn, `SET treedb.aggregate_metadata = 'off'`)
	if err := conn.QueryRowContext(ctx, `SHOW treedb.aggregate_metadata`).Scan(&val); err != nil {
		t.Fatalf("SHOW after SET off: %v", err)
	}
	if val != "off" {
		t.Fatalf("after SET off: got %q, want off", val)
	}
	if err := conn.QueryRowContext(ctx, `SELECT current_setting('treedb.aggregate_metadata')`).Scan(&val); err != nil {
		t.Fatalf("current_setting(treedb.aggregate_metadata): %v", err)
	}
	if val != "off" {
		t.Fatalf("current_setting = %q, want off", val)
	}

	// Multi-statement batch SET + memory size suffix.
	qrdExec(t, conn, `SET treedb.aggregate_metadata = 'auto'; SET max_memory_bytes = '128MB'`)
	if err := conn.QueryRowContext(ctx, `SHOW max_memory_bytes`).Scan(&val); err != nil {
		t.Fatalf("SHOW max_memory_bytes: %v", err)
	}
	if val != fmt.Sprintf("%d", 128<<20) {
		t.Fatalf("SHOW max_memory_bytes = %q, want %d", val, 128<<20)
	}
	if err := conn.QueryRowContext(ctx, `SELECT current_setting('max_memory_bytes')`).Scan(&val); err != nil {
		t.Fatalf("current_setting(max_memory_bytes): %v", err)
	}
	if val != fmt.Sprintf("%d", 128<<20) {
		t.Fatalf("current_setting(max_memory_bytes) = %q, want %d", val, 128<<20)
	}

	// Numeric byte limit enforcement on streamedRows.
	qrdExec(t, conn, `SET max_memory_bytes = 32`)
	_, err = conn.QueryContext(ctx, `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event`)
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded with max_memory_bytes=32, got %v", err)
	}

	// RESET restores defaults.
	qrdExec(t, conn, `RESET ALL`)
	if err := conn.QueryRowContext(ctx, `SHOW treedb.aggregate_metadata`).Scan(&val); err != nil {
		t.Fatalf("SHOW after RESET ALL: %v", err)
	}
	if val != "auto" {
		t.Fatalf("after RESET ALL: got %q, want auto", val)
	}
	if err := conn.QueryRowContext(ctx, `SHOW max_memory_bytes`).Scan(&val); err != nil {
		t.Fatalf("SHOW max_memory_bytes after RESET ALL: %v", err)
	}
	if val != fmt.Sprintf("%d", query.DefaultMaxMemoryBytes) {
		t.Fatalf("after RESET ALL: max_memory_bytes = %q, want %d", val, query.DefaultMaxMemoryBytes)
	}

	// Invalid values fail closed.
	if _, err := conn.ExecContext(ctx, `SET treedb.aggregate_metadata = 'invalid'`); err == nil {
		t.Fatalf("expected error on invalid treedb.aggregate_metadata")
	}
	if _, err := conn.ExecContext(ctx, `SET max_memory_bytes = -10`); err == nil {
		t.Fatalf("expected error on negative max_memory_bytes")
	}
}

func TestQueryReadyCacheInvalidationCloseReopen(t *testing.T) {
	fx := qrdOpenBlueskyFixture(t, false, 1)
	connector := tdbsql.NewConnector(fx.mgr)
	db := stdsql.OpenDB(connector)
	ctx := context.Background()

	const q = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`

	countPost := func(d *stdsql.DB) int64 {
		t.Helper()
		rows, err := d.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var ev string
			var cnt int64
			if err := rows.Scan(&ev, &cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			if ev == "app.bsky.feed.post" {
				return cnt
			}
		}
		return 0
	}

	before := countPost(db)
	if before != 10 {
		t.Fatalf("before post count = %d, want 10", before)
	}
	// Second query must hit cache.
	if got := countPost(db); got != before {
		t.Fatalf("2nd query post count = %d, want %d", got, before)
	}
	qrdAssertCacheStats(t, connector, 1, 1)

	// Append 2 more post documents -> CollectionStateToken changes -> cache must invalidate!
	const baseUS int64 = 1725494400_000_000
	if _, err := fx.col.InsertBatch(
		[][]byte{[]byte("00000000000000000101"), []byte("00000000000000000102")},
		[][]byte{
			[]byte(fmt.Sprintf(`{"did":"did:plc:new1","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`, baseUS+50_000_000)),
			[]byte(fmt.Sprintf(`{"did":"did:plc:new2","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`, baseUS+60_000_000)),
		},
	); err != nil {
		t.Fatalf("InsertBatch post-mutation: %v", err)
	}

	after := countPost(db)
	if after != before+2 {
		t.Fatalf("after InsertBatch post count = %d, want %d", after, before+2)
	}
	hits2, misses2 := connector.QueryReadyCacheStats()
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		qrdAssertNoCacheActivity(t, hits2, misses2)
	} else if misses2 < 2 {
		t.Fatalf("expected cache rebuild (misses >= 2) after token change, got hits=%d misses=%d", hits2, misses2)
	}

	// Close db (retires cached QueryReadyColumnPreparedGeneration) and reopen new Connector on same mgr.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db2 := tdbsql.OpenDB(fx.mgr)
	defer func() { _ = db2.Close() }()
	if got := countPost(db2); got != after {
		t.Fatalf("after reopen post count = %d, want %d", got, after)
	}
}

func TestQueryReadyConcurrentDispatchRace(t *testing.T) {
	fx := qrdOpenBlueskyFixture(t, false, 1)
	connector := tdbsql.NewConnector(fx.mgr)
	db := stdsql.OpenDB(connector)
	defer func() { _ = db.Close() }()

	queries := []string{
		`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`,
		`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count, uniqExact(COALESCE(data.did, '')) AS users FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' GROUP BY event ORDER BY count DESC`,
		`SELECT data.commit.collection AS event, toHour(fromUnixTimestamp64Micro(data.time_us)) AS hour_of_day, count() AS count FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection IN ['app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like'] GROUP BY event, hour_of_day ORDER BY hour_of_day, event`,
		`SELECT data.did::String AS user_id, min(fromUnixTimestamp64Micro(data.time_us)) AS first_post_ts FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY first_post_ts ASC LIMIT 3`,
		`SELECT data.did::String AS user_id, date_diff('microseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY activity_span DESC LIMIT 3`,
		`SELECT SUM((intDiv(data.time_us, 1000000) % 86400) * (intDiv(data.time_us, 1000000) % 86400)) AS sum_sq FROM bluesky AS data`,
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8*len(queries))
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			ctx := context.Background()
			for iter := 0; iter < 3; iter++ {
				q := queries[(worker+iter)%len(queries)]
				rows, err := db.QueryContext(ctx, q)
				if err != nil {
					errCh <- fmt.Errorf("worker %d query %q: %w", worker, q, err)
					return
				}
				cols, _ := rows.Columns()
				dest := make([]any, len(cols))
				ptrs := make([]any, len(cols))
				for i := range dest {
					ptrs[i] = &dest[i]
				}
				for rows.Next() {
					if err := rows.Scan(ptrs...); err != nil {
						_ = rows.Close()
						errCh <- err
						return
					}
				}
				if err := rows.Err(); err != nil {
					_ = rows.Close()
					errCh <- err
					return
				}
				_ = rows.Close()
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent query error: %v", err)
	}
	hits, misses := connector.QueryReadyCacheStats()
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		qrdAssertNoCacheActivity(t, hits, misses)
	} else if misses == 0 || hits == 0 {
		t.Fatalf("expected cache reuse under concurrency, got hits=%d misses=%d", hits, misses)
	}
}

func TestQueryReadyDispatchReviewFixes(t *testing.T) {
	fx := qrdOpenBlueskyFixture(t, false, 1)
	ctx := context.Background()

	// 1. ORDER BY SUM(-time_us) must NOT alias projected SUM(time_us).
	t.Run("OrderByAggregateArgsMustMatch", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		const qFast = `SELECT did, SUM(time_us) AS s FROM bluesky WHERE did != '' GROUP BY did ORDER BY SUM(-time_us) DESC LIMIT 3`
		const qRef = `SELECT did, SUM(time_us) AS s FROM bluesky WHERE did != '' GROUP BY did ORDER BY SUM(-time_us) DESC LIMIT 3 OFFSET 0`

		scanPairs := func(q string) []string {
			rows, err := db.QueryContext(ctx, q)
			if err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			defer func() { _ = rows.Close() }()
			var out []string
			for rows.Next() {
				var did string
				var sum int64
				if err := rows.Scan(&did, &sum); err != nil {
					t.Fatalf("scan: %v", err)
				}
				out = append(out, fmt.Sprintf("%s=%d", did, sum))
			}
			return out
		}
		got := scanPairs(qFast)
		want := scanPairs(qRef)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("ORDER BY SUM(-time_us) mismatch:\ngot:  %v\nwant: %v", got, want)
		}
	})

	// 2. Mixed-unit span projections preserve independent scaling per output column.
	t.Run("MixedUnitSpanProjections", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		const q = `SELECT data.did::String AS user_id, (MAX(data.time_us) - MIN(data.time_us)) AS span_us, date_diff('milliseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS span_ms FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY span_ms DESC LIMIT 3`
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("mixed span query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		count := 0
		for rows.Next() {
			var uid string
			var us, ms int64
			if err := rows.Scan(&uid, &us, &ms); err != nil {
				t.Fatalf("scan: %v", err)
			}
			if us/1000 != ms || (us > 0 && us == ms) {
				t.Fatalf("mixed span unit mismatch for %s: us=%d ms=%d", uid, us, ms)
			}
			count++
		}
		if count != 3 {
			t.Fatalf("expected 3 rows, got %d", count)
		}
	})

	// 3. WithMaxResultBytes enforces ErrResultSizeExceeded on grouped COUNT.
	t.Run("MaxResultBytesEnforced", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr, tdbsql.WithMaxResultBytes(1))
		defer func() { _ = db.Close() }()

		_, err := db.QueryContext(ctx, `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`)
		if !errors.Is(err, query.ErrResultSizeExceeded) {
			t.Fatalf("expected ErrResultSizeExceeded with WithMaxResultBytes(1), got %v", err)
		}
	})

	// 4. Default output column names match compiler defaultExprName (count(*), colN).
	t.Run("DefaultOutputColumnNamesParity", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		rows, err := db.QueryContext(ctx, `SELECT COALESCE("commit.collection", ''), COUNT(*) FROM bluesky GROUP BY COALESCE("commit.collection", '')`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		cols, err := rows.Columns()
		_ = rows.Close()
		if err != nil {
			t.Fatalf("Columns: %v", err)
		}
		wantCols := []string{"coalesce", "count(*)"}
		if !reflect.DeepEqual(cols, wantCols) {
			t.Fatalf("default cols = %v, want %v", cols, wantCols)
		}

		rows2, err := db.QueryContext(ctx, `SELECT COALESCE(did, ''), (MAX(time_us) - MIN(time_us)) FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" = 'app.bsky.feed.post' GROUP BY COALESCE(did, '') LIMIT 2`)
		if err != nil {
			t.Fatalf("span query: %v", err)
		}
		cols2, err := rows2.Columns()
		_ = rows2.Close()
		if err != nil {
			t.Fatalf("Columns2: %v", err)
		}
		wantCols2 := []string{"coalesce", "col1"}
		if !reflect.DeepEqual(cols2, wantCols2) {
			t.Fatalf("default span cols = %v, want %v", cols2, wantCols2)
		}
	})

	// 5. StreamSelect enforces MaxMemoryBytes on direct analytical streaming.
	t.Run("StreamSelectMaxMemoryEnforced", func(t *testing.T) {
		connector := tdbsql.NewConnector(fx.mgr, tdbsql.WithMaxMemoryBytes(32))
		defer func() { _ = connector.Close() }()

		stmt, err := tdbsql.ParseUncached(`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		_, handled, err := connector.StreamSelect(ctx, stmt.(*tdbsql.SelectStmt), nil, nil, func([]query.Value) error { return nil })
		if !handled {
			t.Fatalf("expected StreamSelect to handle query")
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on StreamSelect, got %v", err)
		}
	})

	// 6. Cancelled context fails closed even when prepared generation is already cached.
	t.Run("CanceledContextRespectsCancellation", func(t *testing.T) {
		connector := tdbsql.NewConnector(fx.mgr)
		db := stdsql.OpenDB(connector)
		defer func() { _ = db.Close() }()

		const q = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`
		// Warm the QueryReady cache.
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("warm query: %v", err)
		}
		_ = rows.Close()

		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := db.QueryContext(cctx, q); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on cached QueryReady path, got %v", err)
		}
	})

	// 7. SET max_memory_bytes applies uniformly to extended SELECTs (CTEs/subqueries/views).
	t.Run("ExtendedSelectMaxMemoryEnforced", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()

		qrdExec(t, conn, `SET max_memory_bytes = 1`)
		_, err = conn.QueryContext(ctx, `WITH x AS (SELECT COALESCE(data.commit.collection, '') AS event FROM bluesky AS data) SELECT * FROM x`)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on CTE with SET max_memory_bytes=1, got %v", err)
		}
	})

	// 8. SET LOCAL is rejected fail-closed with ErrUnsupportedSQL without mutating session settings.
	t.Run("SetLocalRejectedFailClosed", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, err := conn.ExecContext(ctx, `SET LOCAL treedb.aggregate_metadata = 'off'`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for SET LOCAL treedb.aggregate_metadata, got %v", err)
		}
		if _, err := conn.ExecContext(ctx, `SET LOCAL max_memory_bytes = 67108864`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for SET LOCAL max_memory_bytes, got %v", err)
		}
		var mode string
		if err := conn.QueryRowContext(ctx, `SHOW treedb.aggregate_metadata`).Scan(&mode); err != nil {
			t.Fatalf("SHOW treedb.aggregate_metadata: %v", err)
		}
		if mode != "auto" {
			t.Fatalf("SET LOCAL mutated session treedb.aggregate_metadata to %q, want auto", mode)
		}
	})

	// 9. SET treedb.aggregate_metadata = 'off' is honored even on the generic planner fallback (OFFSET 0).
	t.Run("AggregateMetadataOffHonoredOnGenericFallback", func(t *testing.T) {
		fxMeta := qrdOpenBlueskyFixture(t, true, 1)
		db := tdbsql.OpenDB(fxMeta.mgr)
		defer func() { _ = db.Close() }()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()

		const qFallback = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC OFFSET 0`
		var engine, route, idxs, preds, notesAuto, notesOff string
		if err := conn.QueryRowContext(ctx, "EXPLAIN ANALYZE "+qFallback).Scan(&engine, &route, &idxs, &preds, &notesAuto); err != nil {
			t.Fatalf("EXPLAIN ANALYZE auto: %v", err)
		}
		telAuto, ok := tdbsql.ParseColumnarExplainTelemetry(notesAuto)
		if !ok || telAuto.RowsScanned != 0 {
			t.Fatalf("expected auto aggregate metadata shortcut to scan 0 rows on OFFSET 0 fallback, got tel=%+v notes=%q", telAuto, notesAuto)
		}

		qrdExec(t, conn, `SET treedb.aggregate_metadata = 'off'`)
		if err := conn.QueryRowContext(ctx, "EXPLAIN ANALYZE "+qFallback).Scan(&engine, &route, &idxs, &preds, &notesOff); err != nil {
			t.Fatalf("EXPLAIN ANALYZE off: %v", err)
		}
		telOff, ok := tdbsql.ParseColumnarExplainTelemetry(notesOff)
		if !ok || telOff.AggregateMetadataMode != "off" || telOff.RowsScanned <= 0 {
			t.Fatalf("expected aggregate_metadata=off to bypass metadata shortcut (rows_scanned > 0) on OFFSET 0 fallback, got tel=%+v notes=%q", telOff, notesOff)
		}
	})

	// 10. SET max_memory_bytes is enforced inside explicit transactions (both plain and extended SELECTs).
	t.Run("TransactionRespectsSessionMaxMemory", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, err := fx.mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "qrd_tx_mem",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection qrd_tx_mem: %v", err)
		}
		qrdExec(t, conn, `INSERT INTO qrd_tx_mem (id, label) VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')`)
		qrdExec(t, conn, `SET max_memory_bytes = 1`)
		qrdExec(t, conn, `BEGIN`)
		defer func() { _, _ = conn.ExecContext(ctx, `ROLLBACK`) }()

		if _, err := conn.QueryContext(ctx, `SELECT id, label FROM qrd_tx_mem ORDER BY id`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on tx SELECT, got %v", err)
		}
		if _, err := conn.QueryContext(ctx, `WITH x AS (SELECT id, label FROM qrd_tx_mem) SELECT * FROM x`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on tx CTE SELECT, got %v", err)
		}
	})

	// 11. Inherited WithSessionParamLookup("treedb.aggregate_metadata" = "off") is not shadowed by default sqlConn.
	t.Run("InheritedSessionParamLookupAggregateMetadataOff", func(t *testing.T) {
		fxMeta := qrdOpenBlueskyFixture(t, true, 1)
		db := tdbsql.OpenDB(fxMeta.mgr)
		defer func() { _ = db.Close() }()

		inheritedCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
			if key == "treedb.aggregate_metadata" {
				return "off", true
			}
			return "", false
		})

		var cur string
		if err := db.QueryRowContext(inheritedCtx, `SELECT current_setting('treedb.aggregate_metadata')`).Scan(&cur); err != nil {
			t.Fatalf("current_setting: %v", err)
		}
		if cur != "off" {
			t.Fatalf("inherited current_setting('treedb.aggregate_metadata') = %q, want off", cur)
		}

		for _, q := range []string{
			`EXPLAIN ANALYZE SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`,
			`EXPLAIN ANALYZE SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC OFFSET 0`,
		} {
			var engine, route, idxs, preds, notes string
			if err := db.QueryRowContext(inheritedCtx, q).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
			if !ok || tel.AggregateMetadataMode != "off" || tel.RowsScanned <= 0 {
				t.Fatalf("inherited aggregate_metadata=off not honored for %q: tel=%+v notes=%q", q, tel, notes)
			}
		}
	})

	// 12. StreamSelectParams honors inherited max_memory_bytes on generic fallback shapes (OFFSET 0).
	t.Run("StreamSelectInheritedMaxMemoryFallback", func(t *testing.T) {
		connector := tdbsql.NewConnector(fx.mgr)
		defer func() { _ = connector.Close() }()

		inheritedCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
			if key == "max_memory_bytes" {
				return "1", true
			}
			return "", false
		})
		stmt, err := tdbsql.ParseUncached(`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC OFFSET 0`)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		_, handled, err := connector.StreamSelect(inheritedCtx, stmt.(*tdbsql.SelectStmt), nil, nil, func([]query.Value) error { return nil })
		if !handled {
			t.Fatalf("expected StreamSelect to handle OFFSET 0 fallback query")
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on inherited max_memory_bytes=1 StreamSelect fallback, got %v", err)
		}
	})

	// 13. Transactions honor inherited WithSessionParamLookup max_memory_bytes.
	t.Run("TransactionInheritsCtxMaxMemory", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, err := fx.mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "qrd_tx_ctx_mem",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection qrd_tx_ctx_mem: %v", err)
		}
		qrdExec(t, conn, `INSERT INTO qrd_tx_ctx_mem (id, label) VALUES (1, 'alpha'), (2, 'beta')`)
		qrdExec(t, conn, `BEGIN`)
		defer func() { _, _ = conn.ExecContext(ctx, `ROLLBACK`) }()

		inheritedCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
			if key == "max_memory_bytes" {
				return "1", true
			}
			return "", false
		})
		if _, err := conn.QueryContext(inheritedCtx, `SELECT id, label FROM qrd_tx_ctx_mem ORDER BY id`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on inherited-ctx tx SELECT, got %v", err)
		}
		if _, err := conn.QueryContext(inheritedCtx, `WITH x AS (SELECT id, label FROM qrd_tx_ctx_mem) SELECT * FROM x`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on inherited-ctx tx CTE SELECT, got %v", err)
		}
	})

	// 14. Inherited treedb.max_memory_bytes is not shadowed when querying current_setting('max_memory_bytes').
	t.Run("InheritedTreedbMaxMemoryAlias", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		inheritedCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
			if key == "treedb.max_memory_bytes" {
				return "4096", true
			}
			return "", false
		})
		var got string
		if err := db.QueryRowContext(inheritedCtx, `SELECT current_setting('max_memory_bytes')`).Scan(&got); err != nil {
			t.Fatalf("current_setting: %v", err)
		}
		if got != "4096" {
			t.Fatalf("current_setting('max_memory_bytes') = %q, want 4096", got)
		}
	})

	// 15. Generic RouteColumnSidecar fallback classifies AutoAggregateMetadata in EXPLAIN and EXPLAIN ANALYZE.
	t.Run("GenericFallbackExplainClassifiesAutoAggregateMetadata", func(t *testing.T) {
		fxMeta := qrdOpenBlueskyFixture(t, true, 1)
		db := tdbsql.OpenDB(fxMeta.mgr)
		defer func() { _ = db.Close() }()

		for _, prefix := range []string{"EXPLAIN ", "EXPLAIN ANALYZE "} {
			var engine, route, idxs, preds, notes string
			q := prefix + `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC OFFSET 0`
			if err := db.QueryRowContext(ctx, q).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
				t.Fatalf("%s failed: %v", prefix, err)
			}
			tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
			if !ok || tel.Path != tdbsql.ColumnarPathAutoAggregateMeta || tel.AggregateMetadataName != "event_count" {
				t.Fatalf("%s expected AutoAggregateMetadata/event_count, got tel=%+v notes=%q", prefix, tel, notes)
			}
		}
	})

	// 16. CTAS respects session SET max_memory_bytes.
	t.Run("CTASRespectsSessionMaxMemory", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()

		qrdExec(t, conn, `SET max_memory_bytes = 1`)
		if _, err := conn.ExecContext(ctx, `CREATE TABLE qrd_ctas_mem AS SELECT did FROM bluesky`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on CTAS with SET max_memory_bytes=1, got %v", err)
		}
	})

	// 17. Nullable dictionary column WHERE col = '' excludes NULL rows.
	t.Run("NullableEmptyStringWhereExcludesNull", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		rows, err := db.QueryContext(ctx, `SELECT COALESCE("commit.collection", '') AS ev, COUNT(*) FROM bluesky WHERE "commit.collection" = '' GROUP BY COALESCE("commit.collection", '')`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		if rows.Next() {
			t.Fatalf("expected 0 rows for nullable commit.collection = '' (NULL must not match '')")
		}
	})

	// 18. SHOW reflects inherited WithSessionParamLookup values.
	t.Run("ShowReflectsInheritedSettings", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr)
		defer func() { _ = db.Close() }()

		inheritedCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
			switch key {
			case "treedb.aggregate_metadata":
				return "off", true
			case "treedb.max_memory_bytes":
				return "4096", true
			}
			return "", false
		})
		var mode, mem string
		if err := db.QueryRowContext(inheritedCtx, `SHOW treedb.aggregate_metadata`).Scan(&mode); err != nil {
			t.Fatalf("SHOW aggregate_metadata: %v", err)
		}
		if mode != "off" {
			t.Fatalf("SHOW treedb.aggregate_metadata = %q, want off", mode)
		}
		if err := db.QueryRowContext(inheritedCtx, `SHOW max_memory_bytes`).Scan(&mem); err != nil {
			t.Fatalf("SHOW max_memory_bytes: %v", err)
		}
		if mem != "4096" {
			t.Fatalf("SHOW max_memory_bytes = %q, want 4096", mem)
		}
	})

	// 19. EXPLAIN ANALYZE enforces WithMaxResultBytes identically to SELECT.
	t.Run("ExplainAnalyzeEnforcesMaxResultBytes", func(t *testing.T) {
		db := tdbsql.OpenDB(fx.mgr, tdbsql.WithMaxResultBytes(1))
		defer func() { _ = db.Close() }()

		var engine, route, idxs, preds, notes string
		err := db.QueryRowContext(ctx, `EXPLAIN ANALYZE SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`).Scan(&engine, &route, &idxs, &preds, &notes)
		if !errors.Is(err, query.ErrResultSizeExceeded) {
			t.Fatalf("expected ErrResultSizeExceeded on EXPLAIN ANALYZE with WithMaxResultBytes(1), got %v", err)
		}
	})

	// 20. WithMaxScanDocs(large) still routes onto QueryReadyColumnGeneration,
	// while WithMaxScanDocs(small) falls back and enforces ErrMaxScanDocsExceeded.
	t.Run("MaxScanDocsLargeVsSmall", func(t *testing.T) {
		connector := tdbsql.NewConnector(fx.mgr, tdbsql.WithMaxMemoryBytes(1<<30), tdbsql.WithMaxScanDocs(1<<40))
		dbLarge := stdsql.OpenDB(connector)
		defer func() { _ = dbLarge.Close() }()

		q1 := `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC, event ASC`
		var engine, route, idxs, preds, notes string
		if err := dbLarge.QueryRowContext(ctx, "EXPLAIN ANALYZE "+q1).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
			t.Fatalf("EXPLAIN ANALYZE with large MaxScanDocs: %v", err)
		}
		qrdAssertAnalyzeScanPath(t, notes, tdbsql.ColumnarPathQueryReadyGeneration)
		rows, err := dbLarge.QueryContext(ctx, q1)
		if err != nil {
			t.Fatalf("SELECT q1 with large MaxScanDocs: %v", err)
		}
		rows.Close()
		qrdAssertCacheActivity(t, connector)

		// Tight cap smaller than collection row count must fall back and fail closed
		// with ErrScanLimitExceeded on either eager or deferred error paths.
		dbSmall := tdbsql.OpenDB(fx.mgr, tdbsql.WithMaxScanDocs(2))
		defer func() { _ = dbSmall.Close() }()
		r2, err := dbSmall.QueryContext(ctx, q1)
		if err == nil {
			for r2.Next() {
			}
			err = r2.Err()
			_ = r2.Close()
		}
		if !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded with WithMaxScanDocs(2), got %v", err)
		}
	})

	// 21. SkipEmptyGroupKey (col != '') without LIMIT/TopK must still execute on
	// QueryReadyColumnGeneration (and AutoAggregateMetadata) and exclude empty keys.
	t.Run("SkipEmptyGroupKeyWithoutTopK", func(t *testing.T) {
		fxMeta := qrdOpenBlueskyFixture(t, true, 1)
		// Seed a commit/create row with an empty commit.collection so q2 exercises
		// the group == emptyGlobal skip path when TopK == 0.
		if _, err := fxMeta.col.InsertBatch(
			[][]byte{[]byte("empty_event_commit_create")},
			[][]byte{[]byte(`{"kind":"commit","commit":{"operation":"create","collection":""},"did":"did:plc:empty_ev","time_us":1700000099000000}`)},
		); err != nil {
			t.Fatalf("insert empty-event commit row: %v", err)
		}
		connector := tdbsql.NewConnector(fxMeta.mgr, tdbsql.WithMaxMemoryBytes(1<<30), tdbsql.WithMaxScanDocs(1<<40))
		db := stdsql.OpenDB(connector)
		defer func() { _ = db.Close() }()

		q2 := `SELECT data.commit.collection AS event, count() AS count, count(DISTINCT COALESCE(data.did, '')) AS users FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection != '' GROUP BY event ORDER BY count DESC, event ASC`
		var engine, route, idxs, preds, notes string
		if err := db.QueryRowContext(ctx, "EXPLAIN ANALYZE "+q2).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
			t.Fatalf("EXPLAIN ANALYZE q2: %v", err)
		}
		qrdAssertAnalyzeScanPath(t, notes, tdbsql.ColumnarPathQueryReadyGeneration)
		rows, err := db.QueryContext(ctx, q2)
		if err != nil {
			t.Fatalf("SELECT q2: %v", err)
		}
		q2Count := 0
		for rows.Next() {
			var ev string
			var cnt, users int64
			if err := rows.Scan(&ev, &cnt, &users); err != nil {
				_ = rows.Close()
				t.Fatalf("scan q2: %v", err)
			}
			if ev == "" {
				_ = rows.Close()
				t.Fatalf("q2 returned empty event despite data.commit.collection != ''")
			}
			q2Count++
		}
		_ = rows.Close()
		if q2Count == 0 {
			t.Fatalf("q2 returned 0 rows")
		}
		qrdAssertCacheActivity(t, connector)

		// Verify q1 with event != '' excludes empty group on both auto_aggregate_metadata and off.
		q1NonEmpty := `SELECT data.commit.collection AS event, count() AS count FROM bluesky AS data WHERE data.commit.collection != '' GROUP BY event ORDER BY count DESC, event ASC`
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()
		var autoRows, offRows [][2]any
		for _, mode := range []string{"auto", "off"} {
			if _, err := conn.ExecContext(ctx, "SET treedb.aggregate_metadata = '"+mode+"'"); err != nil {
				t.Fatalf("SET aggregate_metadata=%s: %v", mode, err)
			}
			r, err := conn.QueryContext(ctx, q1NonEmpty)
			if err != nil {
				t.Fatalf("q1 non-empty (%s): %v", mode, err)
			}
			var got [][2]any
			for r.Next() {
				var ev string
				var cnt int64
				if err := r.Scan(&ev, &cnt); err != nil {
					_ = r.Close()
					t.Fatalf("scan q1 (%s): %v", mode, err)
				}
				if ev == "" {
					_ = r.Close()
					t.Fatalf("q1 (%s) returned empty event despite != ''", mode)
				}
				got = append(got, [2]any{ev, cnt})
			}
			_ = r.Close()
			if len(got) == 0 {
				t.Fatalf("q1 (%s) returned 0 rows", mode)
			}
			if mode == "auto" {
				autoRows = got
			} else {
				offRows = got
			}
		}
		if !reflect.DeepEqual(autoRows, offRows) {
			t.Fatalf("q1 non-empty mismatch between auto=%v and off=%v", autoRows, offRows)
		}
	})
}

func TestQueryReadySQLCloseReclaimsDiskAcrossRepeatedRuns(t *testing.T) {
	fx := qrdOpenBlueskyFixture(t, false, 1)

	columnAssetsBytes := func() int64 {
		var sum int64
		err := filepath.WalkDir(fx.dir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".tca") {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			sum += info.Size()
			return nil
		})
		if err != nil {
			t.Fatalf("WalkDir(%s): %v", fx.dir, err)
		}
		return sum
	}

	baseline := columnAssetsBytes()
	const q1 = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`

	for run := 0; run < 3; run++ {
		db := tdbsql.OpenDB(fx.mgr)
		rows, err := db.QueryContext(context.Background(), q1)
		if err != nil {
			_ = db.Close()
			t.Fatalf("run %d query: %v", run, err)
		}
		var count int
		for rows.Next() {
			var ev string
			var cnt int64
			if err := rows.Scan(&ev, &cnt); err != nil {
				_ = rows.Close()
				_ = db.Close()
				t.Fatalf("run %d scan: %v", run, err)
			}
			count++
		}
		_ = rows.Close()
		if count == 0 {
			_ = db.Close()
			t.Fatalf("run %d returned 0 rows", run)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("run %d db.Close: %v", run, err)
		}
		if after := columnAssetsBytes(); after != baseline {
			t.Fatalf("run %d column_assets bytes=%d want baseline=%d (QRBG disk leak after sql.DB.Close)", run, after, baseline)
		}
	}
}

func TestQueryReadySQLSkipsColdWideTableQRBG(t *testing.T) {
	ctx := context.Background()
	optsDB := treedb.Options{Dir: t.TempDir()}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "val", "path": "val", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_00", "path": "extra_00", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_01", "path": "extra_01", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_02", "path": "extra_02", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_03", "path": "extra_03", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_04", "path": "extra_04", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_05", "path": "extra_05", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_06", "path": "extra_06", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_07", "path": "extra_07", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_08", "path": "extra_08", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_09", "path": "extra_09", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_10", "path": "extra_10", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_11", "path": "extra_11", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "wide_hits", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wide_hits")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, 60)
	docs := make([][]byte, 60)
	groups := []string{"a", "b", "c"}
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("w-%03d", i))
		docs[i] = []byte(fmt.Sprintf(
			`{"grp":%q,"val":%d,"extra_00":1,"extra_01":2,"extra_02":3,"extra_03":4,"extra_04":5,"extra_05":6,"extra_06":7,"extra_07":8,"extra_08":9,"extra_09":10,"extra_10":11,"extra_11":12}`,
			groups[i%len(groups)], i+1,
		))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	connector := tdbsql.NewConnector(mgr, tdbsql.WithMaxMemoryBytes(1<<30), tdbsql.WithMaxScanDocs(1<<40))
	db := stdsql.OpenDB(connector)
	defer func() { _ = db.Close() }()

	const q = `SELECT grp, COUNT(*) AS cnt FROM wide_hits GROUP BY grp ORDER BY cnt DESC, grp ASC LIMIT 10`
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		t.Fatalf("QueryContext cold wide table: %v", err)
	}
	var got [][2]any
	for rows.Next() {
		var g string
		var cnt int64
		if err := rows.Scan(&g, &cnt); err != nil {
			_ = rows.Close()
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, [2]any{g, cnt})
	}
	_ = rows.Close()
	if len(got) != 3 {
		t.Fatalf("cold wide query rows=%v want 3 groups", got)
	}
	if col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("cold wide table query unexpectedly built a QRBG on disk")
	}
	hits, misses := connector.QueryReadyCacheStats()
	if hits+misses != 0 {
		t.Fatalf("cold wide table query unexpectedly triggered QRBG cache (hits=%d misses=%d)", hits, misses)
	}

	// StreamSelectParams must also skip cold QRBG build on wide tables.
	stmt, err := tdbsql.ParseUncached(q)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	var streamed int
	if _, handled, err := connector.StreamSelectParams(ctx, stmt.(*tdbsql.SelectStmt), nil, nil, func(_ []query.Value) error {
		streamed++
		return nil
	}); err != nil || !handled {
		t.Fatalf("StreamSelectParams cold wide table: handled=%v err=%v", handled, err)
	}
	if streamed != 3 {
		t.Fatalf("streamed=%d want 3", streamed)
	}
	hitsAfterStream, missesAfterStream := connector.QueryReadyCacheStats()
	if hitsAfterStream+missesAfterStream != 0 {
		t.Fatalf("cold wide table StreamSelectParams unexpectedly triggered QRBG cache (hits=%d misses=%d)", hitsAfterStream, missesAfterStream)
	}

	// Contrast with a 6-column table whose names and paths are all distinct
	// (6 declared columns -> 12 byPath aliases): must still count as narrow (<12 columns)
	// and build/use the QueryReady cache.
	var sixAliasOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "payload.grp", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "val", "path": "payload.val", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "a", "path": "payload.a", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "b", "path": "payload.b", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "c", "path": "payload.c", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "d", "path": "payload.d", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &sixAliasOpts); err != nil {
		t.Fatalf("unmarshal sixAliasOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "six_alias_hits", Options: sixAliasOpts}); err != nil {
		t.Fatalf("CreateCollection six_alias_hits: %v", err)
	}
	sixCol, err := mgr.OpenCollection("six_alias_hits")
	if err != nil {
		t.Fatalf("OpenCollection six_alias_hits: %v", err)
	}
	sixDocs := make([][]byte, len(ids))
	for i := range ids {
		sixDocs[i] = []byte(fmt.Sprintf(
			`{"payload":{"grp":%q,"val":%d,"a":1,"b":2,"c":3,"d":4}}`,
			groups[i%len(groups)], i+1,
		))
	}
	if _, err := sixCol.InsertBatch(ids, sixDocs); err != nil {
		t.Fatalf("InsertBatch six_alias_hits: %v", err)
	}

	beforeSixHits, beforeSixMisses := connector.QueryReadyCacheStats()
	const qSix = `SELECT payload.grp, COUNT(*) AS cnt FROM six_alias_hits GROUP BY payload.grp ORDER BY cnt DESC, payload.grp ASC LIMIT 10`
	rows2, err := db.QueryContext(ctx, qSix)
	if err != nil {
		t.Fatalf("QueryContext six_alias_hits: %v", err)
	}
	var got2 [][2]any
	for rows2.Next() {
		var g string
		var cnt int64
		if err := rows2.Scan(&g, &cnt); err != nil {
			_ = rows2.Close()
			t.Fatalf("Scan2: %v", err)
		}
		got2 = append(got2, [2]any{g, cnt})
	}
	_ = rows2.Close()
	if !reflect.DeepEqual(got2, got) {
		t.Fatalf("six-column aliased vs wide query mismatch: got=%v want=%v", got2, got)
	}
	hits2, misses2 := connector.QueryReadyCacheStats()
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		qrdAssertNoCacheActivity(t, hits2, misses2)
	} else if hits2+misses2 <= beforeSixHits+beforeSixMisses {
		t.Fatalf("expected 6-column distinct-name/path table (<12 declared columns) to use QueryReady cache, before=(%d,%d) after=(%d,%d)",
			beforeSixHits, beforeSixMisses, hits2, misses2)
	}
}
