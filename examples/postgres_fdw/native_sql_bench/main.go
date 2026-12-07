package main

import (
	"context"
	stdsql "database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

const (
	engineName = "treedb_native_sql"
	numBuckets = 128
)

type config struct {
	dir          string
	table        string
	rows         int
	vecRows      int
	iterations   int
	reps         int
	payloadBytes int
	mixed        bool
	multiEngine  bool
}

func main() {
	cfg := parseFlags(os.Args[1:])
	var err error
	if cfg.multiEngine {
		err = runMultiEngineShowcase(context.Background(), cfg, os.Stdout)
	} else {
		err = runBenchmark(context.Background(), cfg, os.Stdout)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "native_sql_bench: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags(args []string) config {
	fs := flag.NewFlagSet("native_sql_bench", flag.ExitOnError)
	var cfg config
	fs.StringVar(&cfg.dir, "dir", "", "TreeDB data directory (default: temporary directory removed on exit)")
	fs.StringVar(&cfg.table, "table", "native_t", "table name to create and benchmark")
	fs.IntVar(&cfg.rows, "rows", 64000, "number of rows to seed")
	fs.IntVar(&cfg.vecRows, "vec-rows", 50000, "number of 128d vectors to seed in --multi-engine mode")
	fs.IntVar(&cfg.iterations, "iterations", 1000, "base timed iterations per client per rep")
	fs.IntVar(&cfg.reps, "reps", 3, "number of benchmark repetitions")
	fs.IntVar(&cfg.payloadBytes, "payload-bytes", 128, "payload size in bytes (must be >= 9)")
	fs.BoolVar(&cfg.mixed, "mixed", true, "include 4-client mixed_rw (3R+1W) workload")
	fs.BoolVar(&cfg.multiEngine, "multi-engine", false, "run ENGINE = hybrid (HTAP) + ENGINE = vector (ANN) SQL showcase")
	_ = fs.Parse(args)
	return cfg
}

type jsonEmitter struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func newJSONEmitter(w io.Writer) *jsonEmitter {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return &jsonEmitter{enc: enc}
}

func (e *jsonEmitter) emit(v any) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.enc.Encode(v)
}

var updateMutationSeq atomic.Uint64

func makeMutatedBlob(rowID int64, payloadBytes int, seq uint64) []byte {
	buf := makeBlob(rowID, payloadBytes)
	buf[payloadBytes-1] = 'b' + byte(seq%25)
	return buf
}

func makeBlob(rowID int64, payloadBytes int) []byte {
	buf := make([]byte, payloadBytes)
	binary.BigEndian.PutUint64(buf[:8], uint64(rowID))
	for i := 8; i < payloadBytes; i++ {
		buf[i] = 'a'
	}
	return buf
}

func dirBytes(root string, excludeWAL bool) (int64, error) {
	var total int64
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			if excludeWAL && d.Name() == "wal" {
				return filepath.SkipDir
			}
			return nil
		}
		info, statErr := d.Info()
		if statErr != nil {
			if os.IsNotExist(statErr) {
				return nil
			}
			return statErr
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func quantUs(samplesNs []int64, q float64) float64 {
	if len(samplesNs) == 0 {
		return 0
	}
	cp := make([]int64, len(samplesNs))
	copy(cp, samplesNs)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(math.Ceil(float64(len(cp))*q)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return math.Round(float64(cp[idx])/100.0) / 10.0 // round to 0.1 us, matching run.py
}

func roundMiB(b int64) float64 {
	return math.Round(float64(b)/(1024.0*1024.0)*100.0) / 100.0
}

func isRetryableConflict(err error) bool {
	return errors.Is(err, collections.ErrTxnConflict) || errors.Is(err, collections.ErrConcurrentMutation)
}

func openTunedOptions(dir string) treedb.Options {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.ValueLog.PointerThreshold = 1536
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.IndexOuterLeavesInValueLog = false
	opts.LeafPageReadCacheEntries = -1
	opts.MemtableShards = 1
	return opts
}

func runBenchmark(ctx context.Context, cfg config, out io.Writer) error {
	if cfg.rows < 301 {
		return fmt.Errorf("rows must be >= 301 (got %d)", cfg.rows)
	}
	if cfg.payloadBytes < 9 {
		return fmt.Errorf("payload-bytes must be >= 9 (got %d)", cfg.payloadBytes)
	}
	if cfg.iterations < 1 {
		return fmt.Errorf("iterations must be >= 1 (got %d)", cfg.iterations)
	}
	if cfg.reps < 1 {
		return fmt.Errorf("reps must be >= 1 (got %d)", cfg.reps)
	}

	dir := cfg.dir
	cleanupDir := false
	if dir == "" {
		tmp, err := os.MkdirTemp("", "treedb-native-sql-bench-*")
		if err != nil {
			return fmt.Errorf("create temp dir: %w", err)
		}
		dir = tmp
		cleanupDir = true
	} else {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("mkdir %s: %w", dir, err)
		}
	}
	if cleanupDir {
		defer os.RemoveAll(dir)
	}

	opts := openTunedOptions(dir)
	owner, err := treedb.Open(opts)
	if err != nil {
		return fmt.Errorf("open treedb owner: %w", err)
	}
	defer func() {
		_ = owner.Close()
	}()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		return fmt.Errorf("activate native semantic backend: %w", err)
	}

	mgr := collections.NewCollectionManager(backend)
	defer func() {
		_ = mgr.Close()
	}()

	db := tdbsql.OpenDB(mgr)
	defer func() {
		_ = db.Close()
	}()
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	emitter := newJSONEmitter(out)

	// 1. Schema creation (identical columns/index to run.py, explicit ENGINE = row).
	createTableSQL := fmt.Sprintf(
		"CREATE TABLE %s (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL) ENGINE = row",
		cfg.table,
	)
	if _, err := db.ExecContext(ctx, createTableSQL); err != nil {
		return fmt.Errorf("create table: %w", err)
	}
	createIdxSQL := fmt.Sprintf("CREATE INDEX idx_bucket ON %s (bucket, id)", cfg.table)
	if _, err := db.ExecContext(ctx, createIdxSQL); err != nil {
		return fmt.Errorf("create index: %w", err)
	}

	// 2. Bulk load: 2,000-row (or 500-row for >256 B) batched BEGIN + prepared INSERT + COMMIT.
	if err := seedTable(ctx, db, emitter, cfg); err != nil {
		return fmt.Errorf("seed table: %w", err)
	}

	// Capture pre-checkpoint raw bytes before timed cells so the timed state
	// matches pgwire_t (which runs timed cells immediately after COPY without an
	// intervening checkpoint). Post-checkpoint WAL-excluded footprint is measured
	// after the timed cells finish.
	rawBytes, err := dirBytes(dir, false)
	if err != nil {
		return fmt.Errorf("measure raw dir bytes: %w", err)
	}

	// 3. Timed cells (1c and 4c) + optional 4c mixed_rw.
	ops := []string{"point", "hot", "range8", "range128", "secondary", "secondary_keyonly", "update"}
	for rep := 0; rep < cfg.reps; rep++ {
		for _, clients := range []int{1, 4} {
			for _, op := range ops {
				div := 1
				if op == "range8" || op == "range128" || op == "secondary" || op == "secondary_keyonly" {
					div = 4
				} else if op == "update" {
					div = 6
				}
				n := cfg.iterations / div
				if n < 10 {
					n = 10
				}
				if err := runCell(ctx, db, emitter, cfg, op, clients, n, rep); err != nil {
					return fmt.Errorf("cell op=%s clients=%d rep=%d: %w", op, clients, rep, err)
				}
			}
		}
		if cfg.mixed {
			n := cfg.iterations / 4
			if n < 20 {
				n = 20
			}
			if err := runMixedCell(ctx, db, emitter, cfg, n, rep); err != nil {
				return fmt.Errorf("mixed_rw rep=%d: %w", rep, err)
			}
		}
	}

	// 4. Post-run checkpoint & WAL-excluded disk footprint.
	if err := owner.Checkpoint(); err != nil {
		return fmt.Errorf("checkpoint: %w", err)
	}
	postCkptBytes, err := dirBytes(dir, false)
	if err != nil {
		return fmt.Errorf("measure post-checkpoint dir bytes: %w", err)
	}
	walExclBytes, err := dirBytes(dir, true)
	if err != nil {
		return fmt.Errorf("measure wal-excluded dir bytes: %w", err)
	}
	if err := emitter.emit(map[string]any{
		"op":                       "disk_footprint",
		"table":                    cfg.table,
		"engine":                   engineName,
		"rows":                     cfg.rows,
		"payload_bytes":            cfg.payloadBytes,
		"bytes":                    rawBytes,
		"disk_mib":                 roundMiB(rawBytes),
		"post_checkpoint_bytes":    postCkptBytes,
		"post_checkpoint_disk_mib": roundMiB(postCkptBytes),
		"wal_excluded_bytes":       walExclBytes,
		"wal_excluded_disk_mib":    roundMiB(walExclBytes),
	}); err != nil {
		return err
	}

	return nil
}

func buildMultiRowInsertSQL(table string, n int) string {
	var b strings.Builder
	b.Grow(len(table) + 48 + n*16)
	fmt.Fprintf(&b, "INSERT INTO %s (id, bucket, payload) VALUES ", table)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		base := i*3 + 1
		fmt.Fprintf(&b, "($%d,$%d,$%d)", base, base+1, base+2)
	}
	return b.String()
}

func seedTable(ctx context.Context, db *stdsql.DB, emitter *jsonEmitter, cfg config) error {
	batchRows := 2000
	if cfg.payloadBytes > 256 {
		batchRows = 500
	}
	fullBatchSQL := buildMultiRowInsertSQL(cfg.table, batchRows)
	t0 := time.Now()
	span := t0
	var progress [][2]int64
	var sinceLast int

	for start := 0; start < cfg.rows; start += batchRows {
		end := start + batchRows
		if end > cfg.rows {
			end = cfg.rows
		}
		n := end - start
		stmtSQL := fullBatchSQL
		if n != batchRows {
			stmtSQL = buildMultiRowInsertSQL(cfg.table, n)
		}
		args := make([]any, 0, n*3)
		for id := start; id < end; id++ {
			k := int64(id)
			args = append(args, k, k%numBuckets, makeBlob(k, cfg.payloadBytes))
		}
		if _, err := db.ExecContext(ctx, stmtSQL, args...); err != nil {
			return fmt.Errorf("insert batch %d..%d: %w", start, end, err)
		}
		sinceLast += n
		if ((start/batchRows)+1)%10 == 0 || end >= cfg.rows {
			now := time.Now()
			dt := now.Sub(span).Seconds()
			if dt < 1e-9 {
				dt = 1e-9
			}
			progress = append(progress, [2]int64{int64(end), int64(math.Round(float64(sinceLast) / dt))})
			span = now
			sinceLast = 0
		}
	}

	elapsed := time.Since(t0).Seconds()
	if elapsed < 1e-9 {
		elapsed = 1e-9
	}

	var gotRows int64
	if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM %s", cfg.table)).Scan(&gotRows); err != nil {
		return fmt.Errorf("count after seed: %w", err)
	}
	if int(gotRows) != cfg.rows {
		return fmt.Errorf("count after seed=%d want %d", gotRows, cfg.rows)
	}

	return emitter.emit(map[string]any{
		"op":            "LOAD_BATCH_INSERT",
		"table":         cfg.table,
		"engine":        engineName,
		"rows":          cfg.rows,
		"payload_bytes": cfg.payloadBytes,
		"per_commit":    batchRows,
		"rows_s":        int64(math.Round(float64(cfg.rows) / elapsed)),
		"growth":        progress,
	})
}

func queryPlan(table, op string) (string, int, error) {
	switch op {
	case "point", "hot":
		return fmt.Sprintf("SELECT id, bucket, payload FROM %s WHERE id = $1", table), 1, nil
	case "update":
		// NOTE: TreeDB/sql currently rejects `SET payload = payload` (*sql.IdentExpr),
		// so pass the identical payload bytes as $2 until IdentExpr RHS is supported.
		return fmt.Sprintf("UPDATE %s SET payload = $2 WHERE id = $1", table), 1, nil
	case "range8", "range128":
		return fmt.Sprintf("SELECT id, bucket, payload FROM %s WHERE id >= $1 AND id < $2 ORDER BY id", table), 2, nil
	case "secondary":
		return fmt.Sprintf("SELECT id, bucket, payload FROM %s WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id", table), 3, nil
	case "secondary_keyonly":
		return fmt.Sprintf("SELECT id, bucket FROM %s WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id", table), 3, nil
	default:
		return "", 0, fmt.Errorf("unsupported op %q", op)
	}
}

type laneResult struct {
	start   time.Time
	end     time.Time
	ns      []int64
	retries int64
	err     error
}

func execTimedOp(
	ctx context.Context,
	stmt *stdsql.Stmt,
	op string,
	arity int,
	rangeRows int64,
	payloadBytes int,
	k int64,
	verify bool,
) (int64, int64, error) {
	var args []any
	switch arity {
	case 1:
		args = []any{k}
	case 2:
		args = []any{k, k + rangeRows}
	case 3:
		args = []any{k % numBuckets, k, k + 256}
	}

	if op == "update" {
		seq := updateMutationSeq.Add(1)
		updateArgs := []any{k, makeMutatedBlob(k, payloadBytes, seq)}
		var retries int64
		t0 := time.Now()
		for {
			res, err := stmt.ExecContext(ctx, updateArgs...)
			if err != nil {
				if isRetryableConflict(err) {
					retries++
					continue
				}
				return 0, retries, err
			}
			aff, err := res.RowsAffected()
			if err != nil {
				return 0, retries, err
			}
			if aff != 1 {
				return 0, retries, fmt.Errorf("update id=%d affected=%d want 1", k, aff)
			}
			return time.Since(t0).Nanoseconds(), retries, nil
		}
	}

	t0 := time.Now()
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return 0, 0, err
	}
	wantRows := 1
	if arity == 2 {
		wantRows = int(rangeRows)
	} else if arity == 3 {
		wantRows = 2
	}

	var (
		gotRows      int
		firstID      int64
		firstBucket  int64
		firstPayload []byte
		lastID       int64
		lastBucket   int64
		lastPayload  []byte
	)
	for rows.Next() {
		var id, bucket int64
		var payload []byte
		if op == "secondary_keyonly" {
			if err := rows.Scan(&id, &bucket); err != nil {
				_ = rows.Close()
				return 0, 0, err
			}
		} else {
			if err := rows.Scan(&id, &bucket, &payload); err != nil {
				_ = rows.Close()
				return 0, 0, err
			}
		}
		if gotRows == 0 {
			firstID, firstBucket = id, bucket
			if verify && op != "secondary_keyonly" {
				firstPayload = append([]byte(nil), payload...)
			}
		}
		lastID, lastBucket = id, bucket
		if verify && op != "secondary_keyonly" {
			lastPayload = append(lastPayload[:0], payload...)
		}
		gotRows++
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, 0, err
	}
	d := time.Since(t0).Nanoseconds()

	if gotRows != wantRows {
		return 0, 0, fmt.Errorf("op=%s k=%d got %d rows want %d", op, k, gotRows, wantRows)
	}
	if verify {
		checkRow := func(idx int, id, bucket int64, payload []byte) error {
			var wantID int64
			switch arity {
			case 1:
				wantID = k
			case 2:
				wantID = k + int64(idx)
			case 3:
				wantID = k + int64(idx)*numBuckets
			}
			if id != wantID || bucket != wantID%numBuckets {
				return fmt.Errorf("op=%s k=%d row=%d got (id=%d,bucket=%d) want (%d,%d)", op, k, idx, id, bucket, wantID, wantID%numBuckets)
			}
			if op != "secondary_keyonly" {
				// Updates mutate the trailing byte to force a real durable write;
				// verify payload length and 8-byte row-ID prefix.
				if len(payload) != payloadBytes || binary.BigEndian.Uint64(payload[:8]) != uint64(wantID) {
					return fmt.Errorf("op=%s k=%d row=%d payload mismatch (len=%d want %d)", op, k, idx, len(payload), payloadBytes)
				}
			}
			return nil
		}
		if err := checkRow(0, firstID, firstBucket, firstPayload); err != nil {
			return 0, 0, err
		}
		if gotRows > 1 {
			if err := checkRow(gotRows-1, lastID, lastBucket, lastPayload); err != nil {
				return 0, 0, err
			}
		}
	}
	return d, 0, nil
}

func runCell(
	ctx context.Context,
	db *stdsql.DB,
	emitter *jsonEmitter,
	cfg config,
	op string,
	clients int,
	n int,
	rep int,
) error {
	sqlStr, arity, err := queryPlan(cfg.table, op)
	if err != nil {
		return err
	}
	rangeRows := int64(8)
	if op == "range128" {
		rangeRows = 128
	}

	results := make([]laneResult, clients)
	var readyWG sync.WaitGroup
	readyWG.Add(clients)
	startGate := make(chan struct{})
	var doneWG sync.WaitGroup
	doneWG.Add(clients)

	for i := 0; i < clients; i++ {
		i := i
		go func() {
			defer doneWG.Done()
			conn, err := db.Conn(ctx)
			if err != nil {
				readyWG.Done()
				results[i].err = err
				return
			}
			defer conn.Close()

			stmt, err := conn.PrepareContext(ctx, sqlStr)
			if err != nil {
				readyWG.Done()
				results[i].err = err
				return
			}
			defer stmt.Close()

			// Warmup: 12 iterations matching run.py.
			warmMod := cfg.rows - 300
			if warmMod < 1 {
				warmMod = 1
			}
			for j := 0; j < 12; j++ {
				kk := int64((j*31 + i) % warmMod)
				if _, _, err := execTimedOp(ctx, stmt, op, arity, rangeRows, cfg.payloadBytes, kk, false); err != nil {
					readyWG.Done()
					results[i].err = fmt.Errorf("warmup j=%d: %w", j, err)
					return
				}
			}

			readyWG.Done()
			<-startGate

			rng := rand.New(rand.NewSource(int64(23 + 17*i + 71*rep)))
			ns := make([]int64, 0, n)
			var retries int64
			t0 := time.Now()
			for j := 0; j < n; j++ {
				var k int64
				if op == "update" {
					span := (cfg.rows - 257) / clients
					if span < 1 {
						span = 1
					}
					k = int64(rng.Intn(span)*clients + i)
				} else if op == "hot" {
					lim := cfg.rows - 257
					if lim > 32 {
						lim = 32
					}
					k = int64(rng.Intn(lim))
				} else {
					k = int64(rng.Intn(cfg.rows - 257))
				}
				d, r, err := execTimedOp(ctx, stmt, op, arity, rangeRows, cfg.payloadBytes, k, j%32 == 0)
				if err != nil {
					results[i].err = err
					return
				}
				retries += r
				ns = append(ns, d)
			}
			results[i] = laneResult{
				start:   t0,
				end:     time.Now(),
				ns:      ns,
				retries: retries,
			}
		}()
	}

	readyWG.Wait()
	close(startGate)
	doneWG.Wait()

	var (
		allNs      []int64
		totalRetry int64
		minStart   time.Time
		maxEnd     time.Time
	)
	for i, res := range results {
		if res.err != nil {
			return fmt.Errorf("client %d: %w", i, res.err)
		}
		if i == 0 || res.start.Before(minStart) {
			minStart = res.start
		}
		if i == 0 || res.end.After(maxEnd) {
			maxEnd = res.end
		}
		allNs = append(allNs, res.ns...)
		totalRetry += res.retries
	}
	wall := maxEnd.Sub(minStart).Seconds()
	if wall < 1e-9 {
		wall = 1e-9
	}

	return emitter.emit(map[string]any{
		"op":            op,
		"table":         cfg.table,
		"engine":        engineName,
		"clients":       clients,
		"rows":          cfg.rows,
		"payload_bytes": cfg.payloadBytes,
		"rep":           rep,
		"n":             len(allNs),
		"qps":           int64(math.Round(float64(len(allNs)) / wall)),
		"p50_us":        quantUs(allNs, 0.50),
		"p95_us":        quantUs(allNs, 0.95),
		"p99_us":        quantUs(allNs, 0.99),
		"retries":       totalRetry,
	})
}

func runMixedCell(
	ctx context.Context,
	db *stdsql.DB,
	emitter *jsonEmitter,
	cfg config,
	n int,
	rep int,
) error {
	const clients = 4
	results := make([]laneResult, clients)
	var readyWG sync.WaitGroup
	readyWG.Add(clients)
	startGate := make(chan struct{})
	var doneWG sync.WaitGroup
	doneWG.Add(clients)
	var retries atomic.Int64

	for i := 0; i < clients; i++ {
		i := i
		isWriter := i == 0
		go func() {
			defer doneWG.Done()
			op := "range128"
			if isWriter {
				op = "update"
			}
			sqlStr, arity, err := queryPlan(cfg.table, op)
			if err != nil {
				readyWG.Done()
				results[i].err = err
				return
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				readyWG.Done()
				results[i].err = err
				return
			}
			defer conn.Close()

			stmt, err := conn.PrepareContext(ctx, sqlStr)
			if err != nil {
				readyWG.Done()
				results[i].err = err
				return
			}
			defer stmt.Close()

			warmMod := cfg.rows - 300
			if warmMod < 1 {
				warmMod = 1
			}
			for j := 0; j < 8; j++ {
				kk := int64((j*31 + i) % warmMod)
				if _, _, err := execTimedOp(ctx, stmt, op, arity, 128, cfg.payloadBytes, kk, false); err != nil {
					readyWG.Done()
					results[i].err = fmt.Errorf("mixed warmup j=%d: %w", j, err)
					return
				}
			}

			readyWG.Done()
			<-startGate

			rng := rand.New(rand.NewSource(int64(101 + 19*i + 73*rep)))
			iters := n
			if isWriter {
				iters = n / 2
				if iters < 10 {
					iters = 10
				}
			}
			ns := make([]int64, 0, iters)
			t0 := time.Now()
			for j := 0; j < iters; j++ {
				k := int64(rng.Intn(cfg.rows - 257))
				d, r, err := execTimedOp(ctx, stmt, op, arity, 128, cfg.payloadBytes, k, j%32 == 0)
				if err != nil {
					results[i].err = err
					return
				}
				if r > 0 {
					retries.Add(r)
				}
				ns = append(ns, d)
			}
			results[i] = laneResult{
				start: t0,
				end:   time.Now(),
				ns:    ns,
			}
		}()
	}

	readyWG.Wait()
	close(startGate)
	doneWG.Wait()

	var (
		wNs      []int64
		rNs      []int64
		minStart time.Time
		maxEnd   time.Time
	)
	for i, res := range results {
		if res.err != nil {
			return fmt.Errorf("mixed client %d: %w", i, res.err)
		}
		if i == 0 || res.start.Before(minStart) {
			minStart = res.start
		}
		if i == 0 || res.end.After(maxEnd) {
			maxEnd = res.end
		}
		if i == 0 {
			wNs = append(wNs, res.ns...)
		} else {
			rNs = append(rNs, res.ns...)
		}
	}
	wall := maxEnd.Sub(minStart).Seconds()
	if wall < 1e-9 {
		wall = 1e-9
	}

	return emitter.emit(map[string]any{
		"op":            "mixed_rw",
		"table":         cfg.table,
		"engine":        engineName,
		"clients":       clients,
		"rows":          cfg.rows,
		"payload_bytes": cfg.payloadBytes,
		"rep":           rep,
		"read_qps":      int64(math.Round(float64(len(rNs)) / wall)),
		"write_qps":     int64(math.Round(float64(len(wNs)) / wall)),
		"read_p50_us":   quantUs(rNs, 0.50),
		"read_p95_us":   quantUs(rNs, 0.95),
		"read_p99_us":   quantUs(rNs, 0.99),
		"write_p50_us":  quantUs(wNs, 0.50),
		"write_p95_us":  quantUs(wNs, 0.95),
		"write_p99_us":  quantUs(wNs, 0.99),
		"retries":       retries.Load(),
	})
}
