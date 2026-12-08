package pgwire

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func startDurableTestServer(tb testing.TB, cfg Config) *testEnv {
	tb.Helper()
	dir := tb.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.DisableBackgroundPrune = true
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open durable backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	srv := New(mgr, cfg)
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = cleanup()
		tb.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	tb.Cleanup(func() {
		_ = srv.Close()
		<-done
		_ = mgr.Close()
		_ = cleanup()
	})
	return &testEnv{
		srv:     srv,
		mgr:     mgr,
		cleanup: cleanup,
		addr:    ln.Addr().String(),
	}
}

func runCopyInFrames(t *testing.T, c *pgClient, copySQL string, frames [][]byte) (string, *PGError, byte) {
	t.Helper()
	if err := c.writeMsg(msgQuery, append([]byte(copySQL), 0)); err != nil {
		t.Fatalf("write COPY query: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush COPY query: %v", err)
	}
	typ, msgPayload, err := c.readMsg()
	if err != nil {
		t.Fatalf("read response to COPY: %v", err)
	}
	if typ == respError {
		pgErr := parseErrorPayload(msgPayload)
		state := readReadyState(t, c)
		return "", pgErr, state
	}
	if typ != respCopyInResponse {
		t.Fatalf("expected CopyInResponse ('G') or Error ('E'), got %q", typ)
	}
	for _, frame := range frames {
		if err := c.writeMsg(msgCopyData, frame); err != nil {
			t.Fatalf("write CopyData: %v", err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("flush CopyData: %v", err)
		}
	}
	if err := c.writeMsg(msgCopyDone, nil); err != nil {
		t.Fatalf("write CopyDone: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush CopyDone: %v", err)
	}

	var tag string
	var pgErr *PGError
	for {
		typ, msgPayload, err = c.readMsg()
		if err != nil {
			t.Fatalf("read post-COPY response: %v", err)
		}
		switch typ {
		case respCommandComplete:
			tag, _, _ = readCString(msgPayload, 0)
		case respError:
			pgErr = parseErrorPayload(msgPayload)
		case respReadyForQuery:
			state := msgPayload[0]
			c.state = state
			return tag, pgErr, state
		}
	}
}

func TestPGWire_ParseCopyStatement_JSONOptions(t *testing.T) {
	valid := []struct {
		sql           string
		wantTable     string
		wantFormat    copyFormat
		wantOnError   copyOnError
		wantBatchSize int
	}{
		{
			sql:        `COPY bluesky FROM STDIN (FORMAT json)`,
			wantTable:  "bluesky",
			wantFormat: copyFormatJSON,
		},
		{
			sql:        `COPY bluesky FROM STDIN WITH (FORMAT json)`,
			wantTable:  "bluesky",
			wantFormat: copyFormatJSON,
		},
		{
			sql:        `COPY bluesky FROM STDIN (FORMAT ndjson)`,
			wantTable:  "bluesky",
			wantFormat: copyFormatJSON,
		},
		{
			sql:         `COPY bluesky FROM STDIN WITH (FORMAT json, ON_ERROR ignore)`,
			wantTable:   "bluesky",
			wantFormat:  copyFormatJSON,
			wantOnError: copyOnErrorIgnore,
		},
		{
			sql:           `COPY bluesky FROM STDIN WITH (FORMAT json, ON_ERROR stop, BATCH_SIZE 50000)`,
			wantTable:     "bluesky",
			wantFormat:    copyFormatJSON,
			wantOnError:   copyOnErrorStop,
			wantBatchSize: 50000,
		},
		{
			sql:           `COPY "bluesky" FROM STDIN (FORMAT 'ndjson', ON_ERROR 'ignore', BATCH_SIZE 1000000)`,
			wantTable:     "bluesky",
			wantFormat:    copyFormatJSON,
			wantOnError:   copyOnErrorIgnore,
			wantBatchSize: 1000000,
		},
	}

	for _, tc := range valid {
		spec, err := parseCopyStatement(tc.sql)
		if err != nil {
			t.Fatalf("parseCopyStatement(%q) unexpected error: %v", tc.sql, err)
		}
		if spec.table != tc.wantTable || spec.format != tc.wantFormat || spec.onError != tc.wantOnError || spec.batchSize != tc.wantBatchSize {
			t.Fatalf("parseCopyStatement(%q) = %+v, want table=%q fmt=%v onErr=%v batch=%d",
				tc.sql, spec, tc.wantTable, tc.wantFormat, tc.wantOnError, tc.wantBatchSize)
		}
	}

	invalid := []struct {
		sql      string
		wantCode string
	}{
		{`COPY bluesky (doc) FROM STDIN (FORMAT json)`, SQLStateFeatureNotSupported},
		{`COPY bluesky TO STDOUT (FORMAT json)`, SQLStateFeatureNotSupported},
		{`COPY bluesky FROM STDIN (FORMAT json, BATCH_SIZE 0)`, SQLStateInvalidParameter},
		{`COPY bluesky FROM STDIN (FORMAT json, BATCH_SIZE -5)`, SQLStateInvalidParameter},
		{`COPY bluesky FROM STDIN (FORMAT json, BATCH_SIZE 1000001)`, SQLStateInvalidParameter},
		{`COPY bluesky FROM STDIN (FORMAT json, BATCH_SIZE abc)`, SQLStateInvalidParameter},
		{`COPY bluesky FROM STDIN (FORMAT json, ON_ERROR bogus)`, SQLStateInvalidParameter},
		{`COPY bluesky FROM STDIN (FORMAT text, ON_ERROR ignore)`, SQLStateFeatureNotSupported},
		{`COPY bluesky FROM STDIN (FORMAT text, BATCH_SIZE 100)`, SQLStateFeatureNotSupported},
		{`COPY bluesky FROM STDIN (FORMAT binary, ON_ERROR ignore)`, SQLStateFeatureNotSupported},
		{`COPY bluesky FROM STDIN (FORMAT json, UNKNOWN_OPT 1)`, SQLStateFeatureNotSupported},
		{`COPY bluesky FROM STDIN (FORMAT json, FORMAT text)`, SQLStateSyntaxError},
		{`COPY bluesky FROM STDIN (FORMAT json,)`, SQLStateSyntaxError},
	}

	for _, tc := range invalid {
		_, err := parseCopyStatement(tc.sql)
		if err == nil {
			t.Fatalf("parseCopyStatement(%q) expected error %s, got nil", tc.sql, tc.wantCode)
		}
		pgErr, ok := err.(*PGError)
		if !ok {
			t.Fatalf("parseCopyStatement(%q) expected *PGError, got %T (%v)", tc.sql, err, err)
		}
		if pgErr.Code != tc.wantCode {
			t.Fatalf("parseCopyStatement(%q) code = %s (%s), want %s", tc.sql, pgErr.Code, pgErr.Message, tc.wantCode)
		}
	}
}

func blueskyColumnShreddedOptions() collections.CollectionOptions {
	return collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatJSON,
		ColumnStore: &collections.ColumnStoreConfig{
			Enabled: true,
			Columns: []collections.ColumnStoreColumn{
				{Name: "event", Path: "commit.collection", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "did", Path: "did", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "kind", Path: "kind", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "operation", Path: "commit.operation", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "time_us", Path: "time_us", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			},
			SortKey:                 []collections.ColumnSortKey{{Column: "time_us"}},
			RetainedPayload:         collections.ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: collections.ColumnRetainedPayloadEncodingSemanticStreamV1,
			Reconstruction:          collections.ColumnReconstructionRetainedPayloadAndColumns,
			ProfileSupport:          collections.ColumnStoreProfileBenchmarkRelaxed,
		},
	}
}

func makeBlueskyJSONLine(i int) string {
	cols := []string{"app.bsky.feed.like", "app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.graph.follow"}
	ts := int64(1725500000000000) + int64(i)*1000
	col := cols[i%len(cols)]
	did := fmt.Sprintf("did:plc:user%04d", i%7)
	return fmt.Sprintf(
		`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"3l3%06d","operation":"create","collection":%q,"rkey":"3l3r%05d","record":{"$type":%q,"text":"post %d"}}}`,
		did, ts, i, col, i, col, i,
	)
}

func TestPGWire_CopyJSON_ColumnShreddedBlueskyRoundTripAndSQL(t *testing.T) {
	env := startDurableTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	if _, err := env.mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bluesky",
		Options: blueskyColumnShreddedOptions(),
	}); err != nil {
		t.Fatalf("CreateCollection(bluesky): %v", err)
	}

	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(20 * time.Second))

	// First COPY with FORMAT json (including CRLF, blank lines, and one explicit _id doc).
	var sb strings.Builder
	sb.WriteString("\n")
	for i := 0; i < 12; i++ {
		sb.WriteString(makeBlueskyJSONLine(i))
		if i%2 == 0 {
			sb.WriteString("\r\n")
		} else {
			sb.WriteString("\n")
		}
	}
	sb.WriteString("   \r\n")
	explicitDoc := `{"_id":"bsky-explicit-1","did":"did:plc:explicit","time_us":1725500099000000,"kind":"commit","commit":{"rev":"3l3exp","operation":"delete","collection":"app.bsky.feed.like","rkey":"3l3rexp"}}`
	sb.WriteString(explicitDoc)
	sb.WriteString("\n")

	tag, pgErr, state := runCopyIn(t, c, `COPY bluesky FROM STDIN (FORMAT json)`, []byte(sb.String()))
	if pgErr != nil || tag != "COPY 13" || state != 'I' {
		t.Fatalf("first COPY json: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	// Second COPY with WITH (FORMAT ndjson) verifies unique generated IDs do not collide.
	var sb2 strings.Builder
	for i := 12; i < 20; i++ {
		sb2.WriteString(makeBlueskyJSONLine(i))
		sb2.WriteString("\n")
	}
	tag, pgErr, state = runCopyIn(t, c, `COPY bluesky FROM STDIN WITH (FORMAT ndjson)`, []byte(sb2.String()))
	if pgErr != nil || tag != "COPY 8" || state != 'I' {
		t.Fatalf("second COPY ndjson: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	// Verify Collection.Get round-trip on explicit _id and generated IDs.
	col, err := env.mgr.OpenCollection("bluesky")
	if err != nil {
		t.Fatalf("OpenCollection(bluesky): %v", err)
	}
	raw, err := col.Get([]byte("bsky-explicit-1"))
	if err != nil {
		t.Fatalf("col.Get(bsky-explicit-1): %v", err)
	}
	var gotObj map[string]any
	if err := json.Unmarshal(raw, &gotObj); err != nil {
		t.Fatalf("unmarshal reconstructed explicit doc: %v (raw=%s)", err, string(raw))
	}
	if gotObj["did"] != "did:plc:explicit" {
		t.Fatalf("explicit doc did = %v, want did:plc:explicit", gotObj["did"])
	}

	// Verify SQL SELECT COUNT(*) and Bluesky-style aggregation queries.
	res := c.simpleQuery(`SELECT COUNT(*) FROM bluesky`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "21" {
		t.Fatalf("SELECT COUNT(*): %+v", res)
	}

	// Verify generated-ID round-trip via SELECT _id -> col.Get.
	idRes := c.simpleQuery(`SELECT _id FROM bluesky WHERE did = 'did:plc:user0000' LIMIT 1`)
	if idRes.err != nil || len(idRes.rows) != 1 || len(idRes.rows[0][0]) == 0 {
		t.Fatalf("SELECT _id: %+v", idRes)
	}
	genRaw, err := col.Get(idRes.rows[0][0])
	if err != nil || !json.Valid(genRaw) {
		t.Fatalf("col.Get(generated id %q): err=%v raw=%q", string(idRes.rows[0][0]), err, string(genRaw))
	}

	// Group by shredded column (commit.collection -> event) and verify exact counts:
	// 20 generated docs = 5 of each of 4 collections, plus 1 explicit app.bsky.feed.like = 6.
	grpRes := c.simpleQuery(`SELECT "commit.collection", COUNT(*) AS cnt FROM bluesky GROUP BY "commit.collection" ORDER BY cnt DESC, "commit.collection" ASC`)
	if grpRes.err != nil {
		t.Fatalf("GROUP BY commit.collection: %v", grpRes.err)
	}
	if len(grpRes.rows) != 4 {
		t.Fatalf("expected 4 collection groups, got %d: %+v", len(grpRes.rows), grpRes.rows)
	}
	if string(grpRes.rows[0][0]) != "app.bsky.feed.like" || string(grpRes.rows[0][1]) != "6" {
		t.Fatalf("top group = (%q, %q), want (app.bsky.feed.like, 6)", string(grpRes.rows[0][0]), string(grpRes.rows[0][1]))
	}

	// Filtered query on operation = 'delete'.
	delRes := c.simpleQuery(`SELECT did, time_us FROM bluesky WHERE "commit.operation" = 'delete'`)
	if delRes.err != nil || len(delRes.rows) != 1 {
		t.Fatalf("WHERE commit.operation = delete: %+v", delRes)
	}
	if string(delRes.rows[0][0]) != "did:plc:explicit" || string(delRes.rows[0][1]) != "1725500099000000" {
		t.Fatalf("delete row = (%q, %q), want (did:plc:explicit, 1725500099000000)", string(delRes.rows[0][0]), string(delRes.rows[0][1]))
	}

	// q2-style: COUNT(*) + COUNT(DISTINCT did) per collection.
	q2Res := c.simpleQuery(`SELECT "commit.collection", COUNT(*) AS cnt, COUNT(DISTINCT did) AS users FROM bluesky WHERE "commit.collection" != '' GROUP BY "commit.collection" ORDER BY cnt DESC, "commit.collection" ASC`)
	if q2Res.err != nil || len(q2Res.rows) != 4 {
		t.Fatalf("q2-style query: %+v", q2Res)
	}
	if string(q2Res.rows[0][0]) != "app.bsky.feed.like" || string(q2Res.rows[0][1]) != "6" || string(q2Res.rows[0][2]) != "6" {
		t.Fatalf("q2 top row = (%q, %q, %q), want (app.bsky.feed.like, 6, 6)", string(q2Res.rows[0][0]), string(q2Res.rows[0][1]), string(q2Res.rows[0][2]))
	}

	// q3-style: hourly bucket counts.
	q3Res := c.simpleQuery(`SELECT "commit.collection", FLOOR(time_us / 3600000000) AS hr, COUNT(*) AS cnt FROM bluesky GROUP BY "commit.collection", FLOOR(time_us / 3600000000) ORDER BY cnt DESC, "commit.collection" ASC`)
	if q3Res.err != nil || len(q3Res.rows) != 4 {
		t.Fatalf("q3-style query: %+v", q3Res)
	}
	if string(q3Res.rows[0][0]) != "app.bsky.feed.like" || string(q3Res.rows[0][1]) != "479305" || string(q3Res.rows[0][2]) != "6" {
		t.Fatalf("q3 top row = (%q, %q, %q), want (app.bsky.feed.like, 479305, 6)", string(q3Res.rows[0][0]), string(q3Res.rows[0][1]), string(q3Res.rows[0][2]))
	}

	// q4-style: earliest timestamp per did for create operations.
	q4Res := c.simpleQuery(`SELECT did, MIN(time_us) AS first_ts FROM bluesky WHERE "commit.operation" = 'create' GROUP BY did ORDER BY first_ts ASC LIMIT 3`)
	if q4Res.err != nil || len(q4Res.rows) != 3 {
		t.Fatalf("q4-style query: %+v", q4Res)
	}
	if string(q4Res.rows[0][0]) != "did:plc:user0000" || string(q4Res.rows[0][1]) != "1725500000000000" ||
		string(q4Res.rows[1][0]) != "did:plc:user0001" || string(q4Res.rows[1][1]) != "1725500000001000" {
		t.Fatalf("q4 rows = %+v", q4Res.rows)
	}

	// q5-style: timestamp span (MAX - MIN) per did.
	q5Res := c.simpleQuery(`SELECT did, MAX(time_us) - MIN(time_us) AS span FROM bluesky GROUP BY did ORDER BY span DESC, did ASC LIMIT 1`)
	if q5Res.err != nil || len(q5Res.rows) != 1 {
		t.Fatalf("q5-style query: %+v", q5Res)
	}
	if string(q5Res.rows[0][0]) != "did:plc:user0000" || string(q5Res.rows[0][1]) != "14000" {
		t.Fatalf("q5 top row = (%q, %q), want (did:plc:user0000, 14000)", string(q5Res.rows[0][0]), string(q5Res.rows[0][1]))
	}
}

func TestPGWire_CopyJSON_MultiBatchStreaming(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(20 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE mb_json ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	const totalRows = 137
	var sb strings.Builder
	for i := 1; i <= totalRows; i++ {
		sb.WriteString(fmt.Sprintf(`{"seq":%d,"bucket":"b%d"}`+"\n", i, i%3))
	}

	tag, pgErr, state := runCopyIn(t, c, `COPY mb_json FROM STDIN WITH (FORMAT json, BATCH_SIZE 50)`, []byte(sb.String()))
	if pgErr != nil || tag != fmt.Sprintf("COPY %d", totalRows) || state != 'I' {
		t.Fatalf("multi-batch COPY json: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	res := c.simpleQuery(`SELECT COUNT(*) FROM mb_json`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprintf("%d", totalRows) {
		t.Fatalf("SELECT COUNT(*): %+v", res)
	}

	// Spot-check rows across batch 1 (seq=1), batch 2 (seq=75), and batch 3 (seq=137).
	for _, seq := range []int{1, 75, 137} {
		q := fmt.Sprintf(`SELECT bucket FROM mb_json WHERE seq = %d`, seq)
		r := c.simpleQuery(q)
		want := fmt.Sprintf("b%d", seq%3)
		if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != want {
			t.Fatalf("query %q: got %+v, want %q", q, r, want)
		}
	}
}

func TestPGWire_CopyJSON_FrameBoundarySplits(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE split_json ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// Split a single JSON line across 3 separate CopyData wire frames, then split
	// two more lines mid-token, ending without a trailing newline.
	frames := [][]byte{
		[]byte(`{"_id":"s1","msg":`),
		[]byte(`"split across three `),
		[]byte(`wire frames","n":1}` + "\n" + `{"_id":"s2",`),
		[]byte(`"msg":"second","n":2}` + "\r\n" + `{"_id":"s3","msg":"no trailing nl","n":3}`),
	}

	tag, pgErr, state := runCopyInFrames(t, c, `COPY split_json FROM STDIN (FORMAT json)`, frames)
	if pgErr != nil || tag != "COPY 3" || state != 'I' {
		t.Fatalf("frame-split COPY json: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	res := c.simpleQuery(`SELECT _id, msg FROM split_json ORDER BY n ASC`)
	if res.err != nil || len(res.rows) != 3 {
		t.Fatalf("SELECT split_json: %+v", res)
	}
	if string(res.rows[0][0]) != "s1" || string(res.rows[0][1]) != "split across three wire frames" {
		t.Fatalf("row 0 = (%q, %q)", string(res.rows[0][0]), string(res.rows[0][1]))
	}
	if string(res.rows[2][0]) != "s3" || string(res.rows[2][1]) != "no trailing nl" {
		t.Fatalf("row 2 = (%q, %q)", string(res.rows[2][0]), string(res.rows[2][1]))
	}
}

func TestPGWire_CopyJSON_OnErrorIgnoreVsStop(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE err_json ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// 1. ON_ERROR ignore skips malformed JSON, non-object JSON (arrays/scalars), and blank lines.
	mixed := strings.Join([]string{
		`{"_id":"ok1","v":1}`,
		`{not valid json`,
		`[1, 2, 3]`,
		`"just a string"`,
		``,
		`{"_id":"ok2","v":2}`,
	}, "\n") + "\n"

	tag, pgErr, state := runCopyIn(t, c, `COPY err_json FROM STDIN WITH (FORMAT json, ON_ERROR ignore)`, []byte(mixed))
	if pgErr != nil || tag != "COPY 2" || state != 'I' {
		t.Fatalf("COPY ON_ERROR ignore: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	res := c.simpleQuery(`SELECT COUNT(*) FROM err_json`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "2" {
		t.Fatalf("count after ON_ERROR ignore: %+v", res)
	}

	// 2. ON_ERROR stop (default) fails cleanly with 22P02 and leaves connection usable
	// even when trailing CopyData frames were pipelined after the bad line.
	badFrames := [][]byte{
		[]byte(`{"_id":"ok3","v":3}` + "\n" + `{broken json` + "\n"),
		[]byte(`{"_id":"ok4","v":4}` + "\n"),
	}
	_, pgErr, state = runCopyInFrames(t, c, `COPY err_json FROM STDIN (FORMAT json)`, badFrames)
	if pgErr == nil || pgErr.Code != SQLStateInvalidTextRepr || state != 'I' {
		t.Fatalf("COPY ON_ERROR stop: got err=%v state=%q, want 22P02 + 'I'", pgErr, state)
	}

	// Connection must remain healthy after error + trailing frame discard.
	afterRes := c.simpleQuery(`SELECT COUNT(*) FROM err_json`)
	if afterRes.err != nil || len(afterRes.rows) != 1 || string(afterRes.rows[0][0]) != "2" {
		t.Fatalf("connection unusable or partial batch leaked after ON_ERROR stop: %+v", afterRes)
	}
}

func TestPGWire_CopyJSON_ErrorCases(t *testing.T) {
	env := startTestServer(t, Config{
		DefaultEngine: "document",
		DefaultFormat: collections.DocumentFormatJSON,
		MaxFrameBytes: 256,
	})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE doc_t ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE doc_t: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE row_t (id bigint NOT NULL PRIMARY KEY, name text NULL) ENGINE = row`); res.err != nil {
		t.Fatalf("CREATE TABLE row_t: %v", res.err)
	}

	// 1. Explicit BEGIN transaction fails closed with 0A000.
	if res := c.simpleQuery(`BEGIN`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: %+v", res)
	}
	res := c.simpleQuery(`COPY doc_t FROM STDIN (FORMAT json)`)
	if res.err == nil || res.err.Code != SQLStateFeatureNotSupported || res.state != 'E' {
		t.Fatalf("COPY json in BEGIN: got %+v, want 0A000 + 'E'", res)
	}
	if res := c.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK: %+v", res)
	}

	// 2. Row-schema table fails closed with 0A000.
	res = c.simpleQuery(`COPY row_t FROM STDIN (FORMAT json)`)
	if res.err == nil || res.err.Code != SQLStateFeatureNotSupported || res.state != 'I' {
		t.Fatalf("COPY json into row table: got %+v, want 0A000 + 'I'", res)
	}

	// 3. Single line exceeding max line cap fails closed with 54000 without OOM.
	oversizedFrames := [][]byte{
		[]byte(`{"_id":"big","pad":"` + strings.Repeat("a", 150)),
		[]byte(strings.Repeat("b", 150) + `"}` + "\n"),
	}
	_, pgErr, state := runCopyInFrames(t, c, `COPY doc_t FROM STDIN (FORMAT json)`, oversizedFrames)
	if pgErr == nil || pgErr.Code != SQLStateProgramLimitExceeded || state != 'I' {
		t.Fatalf("oversized COPY json line: got err=%v state=%q, want 54000 + 'I'", pgErr, state)
	}

	// Connection remains healthy after oversized line rejection.
	if res := c.simpleQuery(`SELECT COUNT(*) FROM doc_t`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("SELECT after oversized COPY: %+v", res)
	}
}

func TestPGWire_CopyJSON_EscapedIDKeyPreserved(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE esc_id_json ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	payload := `{"\u005fid":"k1","v":1}` + "\n" + `{"\u005f\u0069\u0064":"k2","v":2}` + "\n"
	tag, pgErr, state := runCopyIn(t, c, `COPY esc_id_json FROM STDIN (FORMAT json)`, []byte(payload))
	if pgErr != nil || tag != "COPY 2" || state != 'I' {
		t.Fatalf("COPY escaped _id: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	col, err := env.mgr.OpenCollection("esc_id_json")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for _, id := range []string{"k1", "k2"} {
		raw, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("col.Get(%q): %v", id, err)
		}
		if len(raw) == 0 {
			t.Fatalf("col.Get(%q) returned empty payload", id)
		}
	}

	res := c.simpleQuery(`SELECT _id, v FROM esc_id_json ORDER BY _id ASC`)
	if res.err != nil || len(res.rows) != 2 {
		t.Fatalf("SELECT esc_id_json: %+v", res)
	}
	if string(res.rows[0][0]) != "k1" || string(res.rows[0][1]) != "1" ||
		string(res.rows[1][0]) != "k2" || string(res.rows[1][1]) != "2" {
		t.Fatalf("unexpected rows: %+v", res.rows)
	}

	// Duplicate top-level _id is rejected in stop mode and skipped in ignore mode.
	dupPayload := `{"_id":"first","_id":"last","v":9}` + "\n"
	_, pgErr, state = runCopyIn(t, c, `COPY esc_id_json FROM STDIN (FORMAT json, ON_ERROR stop)`, []byte(dupPayload))
	if pgErr == nil || pgErr.Code != SQLStateInvalidTextRepr || state != 'I' {
		t.Fatalf("duplicate _id stop mode: err=%v state=%q, want 22P02 + 'I'", pgErr, state)
	}
	tag, pgErr, state = runCopyIn(t, c, `COPY esc_id_json FROM STDIN (FORMAT json, ON_ERROR ignore)`, []byte(dupPayload+`{"_id":"k3","v":3}`+"\n"))
	if pgErr != nil || tag != "COPY 1" || state != 'I' {
		t.Fatalf("duplicate _id ignore mode: tag=%q err=%v state=%q, want COPY 1", tag, pgErr, state)
	}

	// Literal backslash key "\u005fid" is distinct from "_id" (must not be double-unescaped).
	literalKeyPayload := `{"\\u005fid":"other","_id":"k4","v":4}` + "\n"
	tag, pgErr, state = runCopyIn(t, c, `COPY esc_id_json FROM STDIN (FORMAT json, ON_ERROR stop)`, []byte(literalKeyPayload))
	if pgErr != nil || tag != "COPY 1" || state != 'I' {
		t.Fatalf("literal backslash key with _id: tag=%q err=%v state=%q, want COPY 1", tag, pgErr, state)
	}
	if raw, err := col.Get([]byte("k4")); err != nil || len(raw) == 0 {
		t.Fatalf("col.Get(k4): err=%v raw=%q", err, string(raw))
	}
}

func TestPGWire_CopyJSON_TemplateV1EncoderErrorsAndPrefixDetail(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE tv1_err ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// ON_ERROR ignore skips template-v1 encoder input errors (empty key "") while inserting neighbors.
	ignorePayload := "{\"v\":1}\n{\"\":2}\n{\"v\":3}\n"
	tag, pgErr, state := runCopyIn(t, c, `COPY tv1_err FROM STDIN (FORMAT json, ON_ERROR ignore)`, []byte(ignorePayload))
	if pgErr != nil || tag != "COPY 2" || state != 'I' {
		t.Fatalf("template-v1 ON_ERROR ignore: tag=%q err=%v state=%q, want COPY 2", tag, pgErr, state)
	}

	// ON_ERROR stop crossing a BATCH_SIZE 1 flush boundary reports the line and committed prefix.
	stopPayload := "{\"_id\":\"ok1\",\"v\":10}\n{\"\":20}\n"
	_, pgErr, state = runCopyIn(t, c, `COPY tv1_err FROM STDIN (FORMAT json, ON_ERROR stop, BATCH_SIZE 1)`, []byte(stopPayload))
	if pgErr == nil || pgErr.Code != SQLStateInvalidTextRepr || state != 'I' {
		t.Fatalf("template-v1 ON_ERROR stop: err=%v state=%q, want 22P02 + 'I'", pgErr, state)
	}
	if !strings.Contains(pgErr.Message, "line 2") || !strings.Contains(pgErr.Message, "committed 1 rows in earlier batches") {
		t.Fatalf("stop error message = %q, want line 2 + committed 1 rows in earlier batches", pgErr.Message)
	}
}

func TestPGWire_CopyJSON_TransportEOFWithoutCopyDoneDoesNotInsertTrailingLine(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE eof_t ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	if err := c.writeMsg(msgQuery, append([]byte(`COPY eof_t FROM STDIN (FORMAT json, BATCH_SIZE 1)`), 0)); err != nil {
		t.Fatalf("write COPY: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush COPY: %v", err)
	}
	typ, _, err := c.readMsg()
	if err != nil || typ != respCopyInResponse {
		t.Fatalf("expected CopyInResponse, got typ=%q err=%v", typ, err)
	}
	// Send unterminated final line and abruptly close socket without CopyDone.
	if err := c.writeMsg(msgCopyData, []byte(`{"_id":"unterminated","v":1}`)); err != nil {
		t.Fatalf("write CopyData: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush CopyData: %v", err)
	}
	c.close()

	// Verify on a fresh connection that 0 rows were inserted.
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()
	_ = c2.nc.SetDeadline(time.Now().Add(15 * time.Second))
	deadline := time.Now().Add(2 * time.Second)
	for {
		res := c2.simpleQuery(`SELECT COUNT(*) FROM eof_t`)
		if res.err != nil {
			t.Fatalf("SELECT COUNT(*): %v", res.err)
		}
		if len(res.rows) == 1 && string(res.rows[0][0]) != "0" {
			t.Fatalf("unterminated trailing line was inserted on transport EOF: count=%s", string(res.rows[0][0]))
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestPGWire_CopyJSON_CollectionReplacedMidStreamFailsClosed(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE swap_t ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	if err := c.writeMsg(msgQuery, append([]byte(`COPY swap_t FROM STDIN (FORMAT json, BATCH_SIZE 1)`), 0)); err != nil {
		t.Fatalf("write COPY: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush COPY: %v", err)
	}
	typ, _, err := c.readMsg()
	if err != nil || typ != respCopyInResponse {
		t.Fatalf("expected CopyInResponse, got typ=%q err=%v", typ, err)
	}

	// Send first batch (flushes immediately because BATCH_SIZE 1).
	if err := c.writeMsg(msgCopyData, []byte("{\"_id\":\"b1\",\"v\":1}\n")); err != nil {
		t.Fatalf("write first CopyData: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush first CopyData: %v", err)
	}
	// Wait until batch 1 is visible, then drop and recreate swap_t from a second connection.
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()
	_ = c2.nc.SetDeadline(time.Now().Add(15 * time.Second))
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		res := c2.simpleQuery(`SELECT COUNT(*) FROM swap_t`)
		if res.err == nil && len(res.rows) == 1 && string(res.rows[0][0]) == "1" {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for first batch commit: %+v", res)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if res := c2.simpleQuery(`DROP TABLE swap_t`); res.err != nil {
		t.Fatalf("DROP TABLE swap_t: %v", res.err)
	}
	if res := c2.simpleQuery(`CREATE TABLE swap_t ENGINE = document`); res.err != nil {
		t.Fatalf("recreate swap_t: %v", res.err)
	}

	// Send second batch + CopyDone; COPY must fail without writing into the replacement collection.
	if err := c.writeMsg(msgCopyData, []byte("{\"_id\":\"b2\",\"v\":2}\n")); err != nil {
		t.Fatalf("write second CopyData: %v", err)
	}
	if err := c.writeMsg(msgCopyDone, nil); err != nil {
		t.Fatalf("write CopyDone: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush second batch: %v", err)
	}
	var gotErr *PGError
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		if typ == respError {
			gotErr = parseErrorPayload(payload)
		}
		if typ == respReadyForQuery {
			break
		}
	}
	if gotErr == nil {
		t.Fatalf("expected error when collection was replaced mid-COPY, got nil")
	}

	// Replacement collection must remain empty (0 rows).
	res := c2.simpleQuery(`SELECT COUNT(*) FROM swap_t`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("replacement collection should have 0 rows, got %+v", res)
	}
}
