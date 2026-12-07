package pgwire

import (
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// TestPGWire_ElleBankConservation runs a concurrent multi-session bank transfer
// workload over live pgwire connections with concurrent snapshot auditors,
// asserting strict balance conservation (SUM(bal) == 500) on every snapshot
// read and at final quiescence.
//
// References: snissn/gomap#6635 (parent tracker #6638).
func TestPGWire_ElleBankConservation(t *testing.T) {
	for _, spec := range []struct {
		name    string
		ddl     string
		seedFmt string
	}{
		{
			name:    "json",
			ddl:     `CREATE TABLE elle_bank WITH (document_format = 'json')`,
			seedFmt: `INSERT INTO elle_bank (_id, id, bal) VALUES ('a%d', 'a%d', %d)`,
		},
		{
			name:    "row",
			ddl:     `CREATE TABLE elle_bank (id TEXT PRIMARY KEY, bal INT) ENGINE = row`,
			seedFmt: `INSERT INTO elle_bank (id, bal) VALUES ('a%d', %d)`,
		},
	} {
		t.Run(spec.name, func(t *testing.T) {
			var env *testEnv
			if spec.name == "row" {
				env = startNativeTestServer(t, Config{})
			} else {
				env = startTestServer(t, Config{})
			}
			setup := dialPG(t, "tcp", env.addr, false)
			defer setup.close()

			const (
				numAccounts = 5
				initBal     = 100
				wantTotal   = numAccounts * initBal
				numWorkers  = 4
				txnsPerWkr  = 35
				auditReads  = 50
			)
			if err := hermitageExec(setup, spec.ddl); err != nil {
				t.Fatalf("CREATE TABLE elle_bank (%s): %v", spec.name, err)
			}
			for i := 0; i < numAccounts; i++ {
				var q string
				if spec.name == "json" {
					q = fmt.Sprintf(spec.seedFmt, i, i, initBal)
				} else {
					q = fmt.Sprintf(spec.seedFmt, i, initBal)
				}
				if err := hermitageExec(setup, q); err != nil {
					t.Fatalf("seed account a%d: %v", i, err)
				}
			}

			var (
				committed  atomic.Int64
				conflicted atomic.Int64
				otherErrs  atomic.Int64
				violations atomic.Int64
				wg         sync.WaitGroup
			)
			for w := 0; w < numWorkers; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					rng := rand.New(rand.NewSource(int64(202600 + worker)))
					c := dialPG(t, "tcp", env.addr, false)
					defer c.close()

					for step := 0; step < txnsPerWkr; step++ {
						from := rng.Intn(numAccounts)
						to := (from + 1 + rng.Intn(numAccounts-1)) % numAccounts
						amt := 1 + rng.Intn(10)

						if err := hermitageExec(c, `BEGIN`); err != nil {
							otherErrs.Add(1)
							continue
						}
						sFrom, e1 := hermitageScalar(t, c, fmt.Sprintf(`SELECT bal FROM elle_bank WHERE id = 'a%d'`, from))
						sTo, e2 := hermitageScalar(t, c, fmt.Sprintf(`SELECT bal FROM elle_bank WHERE id = 'a%d'`, to))
						if e1 != nil || e2 != nil {
							_ = hermitageExec(c, `ROLLBACK`)
							otherErrs.Add(1)
							continue
						}
						bFrom, _ := strconv.Atoi(sFrom)
						bTo, _ := strconv.Atoi(sTo)
						u1 := hermitageExec(c, fmt.Sprintf(`UPDATE elle_bank SET bal = %d WHERE id = 'a%d'`, bFrom-amt, from))
						u2 := hermitageExec(c, fmt.Sprintf(`UPDATE elle_bank SET bal = %d WHERE id = 'a%d'`, bTo+amt, to))
						if u1 != nil || u2 != nil {
							_ = hermitageExec(c, `ROLLBACK`)
							if isSerializationConflict(u1) || isSerializationConflict(u2) {
								conflicted.Add(1)
							} else {
								otherErrs.Add(1)
							}
							continue
						}
						if ec := hermitageExec(c, `COMMIT`); ec != nil {
							_ = hermitageExec(c, `ROLLBACK`)
							if isSerializationConflict(ec) {
								conflicted.Add(1)
							} else {
								otherErrs.Add(1)
							}
							continue
						}
						committed.Add(1)
					}
				}(w)
			}

			// Two concurrent snapshot auditors verifying SUM(bal) == wantTotal.
			for a := 0; a < 2; a++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					c := dialPG(t, "tcp", env.addr, false)
					defer c.close()
					for i := 0; i < auditReads; i++ {
						if err := hermitageExec(c, `BEGIN READ ONLY`); err != nil {
							otherErrs.Add(1)
							continue
						}
						s, err := hermitageScalar(t, c, `SELECT SUM(bal) FROM elle_bank`)
						_ = hermitageExec(c, `COMMIT`)
						if err != nil {
							otherErrs.Add(1)
							continue
						}
						if got, _ := strconv.Atoi(s); got != wantTotal {
							violations.Add(1)
							t.Errorf("Elle-Bank conservation violation during snapshot read: SUM(bal)=%s want %d", s, wantTotal)
						}
					}
				}()
			}
			wg.Wait()

			finalStr, err := hermitageScalar(t, setup, `SELECT SUM(bal) FROM elle_bank`)
			if err != nil {
				t.Fatalf("final SUM(bal): %v", err)
			}
			if got, _ := strconv.Atoi(finalStr); got != wantTotal {
				t.Fatalf("Elle-Bank final conservation violation: SUM(bal)=%s want %d", finalStr, wantTotal)
			}
			if otherErrs.Load() != 0 {
				t.Fatalf("Elle-Bank unexpected non-conflict errors: %d", otherErrs.Load())
			}
			if violations.Load() != 0 {
				t.Fatalf("Elle-Bank snapshot conservation violations: %d", violations.Load())
			}
			if committed.Load() == 0 {
				t.Fatalf("Elle-Bank committed 0 transfers (conflicted=%d)", conflicted.Load())
			}
			t.Logf("Elle-Bank (%s) passed: committed=%d conflicted=%d finalSum=%s", spec.name, committed.Load(), conflicted.Load(), finalStr)
		})
	}
}

type elleListTxnRecord struct {
	txnID     int
	committed bool
	aborted   bool
	reads     map[string][]int // key -> parsed list of txnIDs observed
	writes    map[string]int   // key -> txnID appended
}

func parseElleList(s string) []int {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err == nil {
			out = append(out, v)
		}
	}
	return out
}

func hasDirectedCycle(adj map[int]map[int]struct{}) (bool, []int) {
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	color := make(map[int]int, len(adj))
	var stack []int
	var dfs func(u int) (bool, []int)
	dfs = func(u int) (bool, []int) {
		color[u] = visiting
		stack = append(stack, u)
		for v := range adj[u] {
			if color[v] == visiting {
				return true, append([]int(nil), append(stack, v)...)
			}
			if color[v] == unvisited {
				if cyc, path := dfs(v); cyc {
					return true, path
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[u] = visited
		return false, nil
	}
	for u := range adj {
		if color[u] == unvisited {
			if cyc, path := dfs(u); cyc {
				return true, path
			}
		}
	}
	return false, nil
}

// TestPGWire_ElleListAppendHistory executes a randomized concurrent multi-key
// list-append workload over live pgwire sessions (with deliberate aborts) and
// runs an Adya dependency-graph checker over the recorded history verifying:
//   - Zero G1a (Aborted Read): no aborted/conflicted txn ID is ever observed.
//   - Zero P4 (Lost Update): every committed append survives in the final list.
//   - Zero G0/G1c/G-SI cycles in the ww + wr dependency graph.
//
// References: snissn/gomap#6635 (parent tracker #6638).
func TestPGWire_ElleListAppendHistory(t *testing.T) {
	for _, spec := range []struct {
		name    string
		ddl     string
		seedFmt string
	}{
		{
			name:    "json",
			ddl:     `CREATE TABLE elle_list WITH (document_format = 'json')`,
			seedFmt: `INSERT INTO elle_list (_id, id, log) VALUES ('k%d', 'k%d', '')`,
		},
		{
			name:    "row",
			ddl:     `CREATE TABLE elle_list (id TEXT PRIMARY KEY, log TEXT) ENGINE = row`,
			seedFmt: `INSERT INTO elle_list (id, log) VALUES ('k%d', '')`,
		},
	} {
		t.Run(spec.name, func(t *testing.T) {
			var env *testEnv
			if spec.name == "row" {
				env = startNativeTestServer(t, Config{})
			} else {
				env = startTestServer(t, Config{})
			}
			setup := dialPG(t, "tcp", env.addr, false)
			defer setup.close()

			const (
				numKeys    = 4
				numWorkers = 4
				txnsPerWkr = 25
			)
			if err := hermitageExec(setup, spec.ddl); err != nil {
				t.Fatalf("CREATE TABLE elle_list (%s): %v", spec.name, err)
			}
			for i := 0; i < numKeys; i++ {
				var q string
				if spec.name == "json" {
					q = fmt.Sprintf(spec.seedFmt, i, i)
				} else {
					q = fmt.Sprintf(spec.seedFmt, i)
				}
				if err := hermitageExec(setup, q); err != nil {
					t.Fatalf("seed k%d: %v", i, err)
				}
			}

			var (
				nextTxnID atomic.Int64
				recMu     sync.Mutex
				records   []elleListTxnRecord
				otherErrs atomic.Int64
				wg        sync.WaitGroup
			)
			for w := 0; w < numWorkers; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					rng := rand.New(rand.NewSource(int64(77700 + worker)))
					c := dialPG(t, "tcp", env.addr, false)
					defer c.close()

					for step := 0; step < txnsPerWkr; step++ {
						id := int(nextTxnID.Add(1))
						k1 := fmt.Sprintf("k%d", rng.Intn(numKeys))
						k2 := fmt.Sprintf("k%d", rng.Intn(numKeys))
						deliberateAbort := step%7 == 6

						rec := elleListTxnRecord{
							txnID:  id,
							reads:  make(map[string][]int),
							writes: make(map[string]int),
						}
						if err := hermitageExec(c, `BEGIN`); err != nil {
							otherErrs.Add(1)
							continue
						}
						v1, e1 := hermitageScalar(t, c, fmt.Sprintf(`SELECT log FROM elle_list WHERE id = '%s'`, k1))
						if e1 != nil {
							_ = hermitageExec(c, `ROLLBACK`)
							otherErrs.Add(1)
							continue
						}
						rec.reads[k1] = parseElleList(v1)
						nextV1 := strconv.Itoa(id)
						if v1 != "" {
							nextV1 = v1 + "," + nextV1
						}
						if err := hermitageExec(c, fmt.Sprintf(`UPDATE elle_list SET log = '%s' WHERE id = '%s'`, nextV1, k1)); err != nil {
							_ = hermitageExec(c, `ROLLBACK`)
							rec.aborted = true
							if !isSerializationConflict(err) {
								otherErrs.Add(1)
							}
							recMu.Lock()
							records = append(records, rec)
							recMu.Unlock()
							continue
						}
						rec.writes[k1] = id

						if k2 != k1 {
							v2, e2 := hermitageScalar(t, c, fmt.Sprintf(`SELECT log FROM elle_list WHERE id = '%s'`, k2))
							if e2 != nil {
								_ = hermitageExec(c, `ROLLBACK`)
								rec.aborted = true
								otherErrs.Add(1)
								recMu.Lock()
								records = append(records, rec)
								recMu.Unlock()
								continue
							}
							rec.reads[k2] = parseElleList(v2)
							nextV2 := strconv.Itoa(id)
							if v2 != "" {
								nextV2 = v2 + "," + nextV2
							}
							if err := hermitageExec(c, fmt.Sprintf(`UPDATE elle_list SET log = '%s' WHERE id = '%s'`, nextV2, k2)); err != nil {
								_ = hermitageExec(c, `ROLLBACK`)
								rec.aborted = true
								if !isSerializationConflict(err) {
									otherErrs.Add(1)
								}
								recMu.Lock()
								records = append(records, rec)
								recMu.Unlock()
								continue
							}
							rec.writes[k2] = id
						}

						if deliberateAbort {
							_ = hermitageExec(c, `ROLLBACK`)
							rec.aborted = true
						} else if ec := hermitageExec(c, `COMMIT`); ec != nil {
							_ = hermitageExec(c, `ROLLBACK`)
							rec.aborted = true
							if !isSerializationConflict(ec) {
								otherErrs.Add(1)
							}
						} else {
							rec.committed = true
						}

						recMu.Lock()
						records = append(records, rec)
						recMu.Unlock()
					}
				}(w)
			}
			wg.Wait()

			if otherErrs.Load() != 0 {
				t.Fatalf("Elle-ListAppend unexpected non-conflict errors: %d", otherErrs.Load())
			}

			committedSet := make(map[int]elleListTxnRecord)
			abortedSet := make(map[int]struct{})
			for _, r := range records {
				if r.committed {
					committedSet[r.txnID] = r
				} else {
					abortedSet[r.txnID] = struct{}{}
				}
			}
			if len(committedSet) == 0 {
				t.Fatalf("Elle-ListAppend committed 0 transactions")
			}

			// Read final lists for all keys.
			finalLists := make(map[string][]int, numKeys)
			for i := 0; i < numKeys; i++ {
				k := fmt.Sprintf("k%d", i)
				s, err := hermitageScalar(t, setup, fmt.Sprintf(`SELECT log FROM elle_list WHERE id = '%s'`, k))
				if err != nil {
					t.Fatalf("final SELECT %s: %v", k, err)
				}
				finalLists[k] = parseElleList(s)
			}

			// 1. Check G1a (Aborted Read): no aborted/conflicted txn ID may appear in any read or final list.
			for _, r := range records {
				for k, vals := range r.reads {
					for _, id := range vals {
						if _, bad := abortedSet[id]; bad {
							t.Fatalf("G1a Aborted Read: txn %d read aborted txn %d on key %s", r.txnID, id, k)
						}
					}
				}
			}
			for k, vals := range finalLists {
				for _, id := range vals {
					if _, bad := abortedSet[id]; bad {
						t.Fatalf("G1a Aborted Write persisted: aborted txn %d found in final list of %s", id, k)
					}
				}
			}

			// 2. Check P4 (Lost Update): every committed write (k, txnID) must exist in finalLists[k].
			for _, r := range committedSet {
				for k := range r.writes {
					found := false
					for _, id := range finalLists[k] {
						if id == r.txnID {
							found = true
							break
						}
					}
					if !found {
						t.Fatalf("P4 Lost Update: committed txn %d missing from final list of %s (%v)", r.txnID, k, finalLists[k])
					}
				}
			}

			// 3. Build Adya ww + wr dependency graph over committed transactions and verify acyclicity.
			adj := make(map[int]map[int]struct{})
			addEdge := func(from, to int) {
				if from == to {
					return
				}
				if adj[from] == nil {
					adj[from] = make(map[int]struct{})
				}
				adj[from][to] = struct{}{}
			}
			// ww edges from final version order of each key.
			for _, vals := range finalLists {
				for i := 0; i+1 < len(vals); i++ {
					addEdge(vals[i], vals[i+1])
				}
			}
			// wr edges from every committed transaction's observed reads.
			for _, r := range committedSet {
				for _, vals := range r.reads {
					for _, writerID := range vals {
						addEdge(writerID, r.txnID)
					}
				}
			}
			if cyc, path := hasDirectedCycle(adj); cyc {
				t.Fatalf("Adya ww+wr dependency cycle detected (G0/G1c/G-SI violation): %v", path)
			}
			t.Logf("Elle-ListAppend (%s) passed: committed=%d aborted/conflicted=%d keys=%d (0 G1a, 0 P4, 0 ww+wr cycles)",
				spec.name, len(committedSet), len(abortedSet), numKeys)
		})
	}
}

// TestPGWire_ElleSavepointAndOnConflict expands the Elle transaction history
// checker to exercise:
//  1. Multi-client concurrent SAVEPOINT + speculative writes + nested
//     ROLLBACK TO SAVEPOINT + RELEASE SAVEPOINT + COMMIT, verifying zero G1a
//     (rolled-back subtransaction writes never leak to committed state or
//     other sessions), zero P4 (lost updates), and zero Adya ww+wr cycles.
//  2. Concurrent INSERT ... ON CONFLICT (id/_id) DO UPDATE SET v = ...
//     bank transfer conservation (with speculative unbalanced savepoint
//     rollbacks and concurrent snapshot auditors) and counter conservation
//     verifying exact sum conservation with zero lost updates and zero anomalies.
//
// Runs on both document_format='json' and ENGINE=row.
// References: snissn/gomap#6792.
func TestPGWire_ElleSavepointAndOnConflict(t *testing.T) {
	specs := []struct {
		name          string
		listDDL       string
		listSeedFmt   string
		acctDDL       string
		acctSeedFmt   string
		acctUpsertFmt string
		acctNoopFmt   string
		cntDDL        string
		cntUpsertFmt  string
		cntNoopFmt    string
	}{
		{
			name:          "json",
			listDDL:       `CREATE TABLE elle_sp_list WITH (document_format = 'json')`,
			listSeedFmt:   `INSERT INTO elle_sp_list (_id, id, log) VALUES ('k%d', 'k%d', '')`,
			acctDDL:       `CREATE TABLE elle_oc_acct WITH (document_format = 'json')`,
			acctSeedFmt:   `INSERT INTO elle_oc_acct (_id, id, v) VALUES ('a%d', 'a%d', %d)`,
			acctUpsertFmt: `INSERT INTO elle_oc_acct (_id, id, v) VALUES ('a%d', 'a%d', %d) ON CONFLICT (_id) DO UPDATE SET v = elle_oc_acct.v + EXCLUDED.v`,
			acctNoopFmt:   `INSERT INTO elle_oc_acct (_id, id, v) VALUES ('a%d', 'a%d', %d) ON CONFLICT (_id) DO NOTHING`,
			cntDDL:        `CREATE TABLE elle_oc_cnt WITH (document_format = 'json')`,
			cntUpsertFmt:  `INSERT INTO elle_oc_cnt (_id, id, v) VALUES ('c%d', 'c%d', %d) ON CONFLICT (_id) DO UPDATE SET v = elle_oc_cnt.v + EXCLUDED.v`,
			cntNoopFmt:    `INSERT INTO elle_oc_cnt (_id, id, v) VALUES ('c%d', 'c%d', %d) ON CONFLICT (_id) DO NOTHING`,
		},
		{
			name:          "row",
			listDDL:       `CREATE TABLE elle_sp_list (id TEXT PRIMARY KEY, log TEXT) ENGINE = row`,
			listSeedFmt:   `INSERT INTO elle_sp_list (id, log) VALUES ('k%d', '')`,
			acctDDL:       `CREATE TABLE elle_oc_acct (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
			acctSeedFmt:   `INSERT INTO elle_oc_acct (id, v) VALUES ('a%d', %d)`,
			acctUpsertFmt: `INSERT INTO elle_oc_acct (id, v) VALUES ('a%d', %d) ON CONFLICT (id) DO UPDATE SET v = elle_oc_acct.v + EXCLUDED.v`,
			acctNoopFmt:   `INSERT INTO elle_oc_acct (id, v) VALUES ('a%d', %d) ON CONFLICT (id) DO NOTHING`,
			cntDDL:        `CREATE TABLE elle_oc_cnt (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
			cntUpsertFmt:  `INSERT INTO elle_oc_cnt (id, v) VALUES ('c%d', %d) ON CONFLICT (id) DO UPDATE SET v = elle_oc_cnt.v + EXCLUDED.v`,
			cntNoopFmt:    `INSERT INTO elle_oc_cnt (id, v) VALUES ('c%d', %d) ON CONFLICT (id) DO NOTHING`,
		},
	}

	formatPair := func(isJSON bool, tmpl string, idx int, extra ...any) string {
		if isJSON {
			args := make([]any, 0, 2+len(extra))
			args = append(args, idx, idx)
			args = append(args, extra...)
			return fmt.Sprintf(tmpl, args...)
		}
		args := make([]any, 0, 1+len(extra))
		args = append(args, idx)
		args = append(args, extra...)
		return fmt.Sprintf(tmpl, args...)
	}

	for _, spec := range specs {
		spec := spec
		isJSON := spec.name == "json"
		t.Run(spec.name, func(t *testing.T) {
			var env *testEnv
			if isJSON {
				env = startTestServer(t, Config{})
			} else {
				env = startNativeTestServer(t, Config{})
			}

			// Subtest 1: Concurrent SAVEPOINT + speculative writes + nested ROLLBACK TO SAVEPOINT + RELEASE SAVEPOINT.
			t.Run("savepoint_history", func(t *testing.T) {
				setup := dialPG(t, "tcp", env.addr, false)
				defer setup.close()

				const (
					numKeys      = 4
					numWorkers   = 4
					txnsPerWkr   = 25
					specIDBase   = 1000000 // Any ID >= specIDBase is a rolled-back savepoint sentinel.
					auditorReads = 40
				)
				if err := hermitageExec(setup, spec.listDDL); err != nil {
					t.Fatalf("CREATE TABLE elle_sp_list (%s): %v", spec.name, err)
				}
				for i := 0; i < numKeys; i++ {
					if err := hermitageExec(setup, formatPair(isJSON, spec.listSeedFmt, i)); err != nil {
						t.Fatalf("seed k%d: %v", i, err)
					}
				}

				var (
					nextTxnID  atomic.Int64
					nextSpecID atomic.Int64
					recMu      sync.Mutex
					records    []elleListTxnRecord
					otherErrs  atomic.Int64
					g1aLeaks   atomic.Int64
					wg         sync.WaitGroup
				)
				nextSpecID.Store(specIDBase)

				appendList := func(cur string, id int) string {
					if cur == "" {
						return strconv.Itoa(id)
					}
					return cur + "," + strconv.Itoa(id)
				}

				for w := 0; w < numWorkers; w++ {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						rng := rand.New(rand.NewSource(int64(88800 + worker)))
						c := dialPG(t, "tcp", env.addr, false)
						defer c.close()

						for step := 0; step < txnsPerWkr; step++ {
							id := int(nextTxnID.Add(1))
							k1 := fmt.Sprintf("k%d", rng.Intn(numKeys))
							k2 := fmt.Sprintf("k%d", rng.Intn(numKeys))
							deliberateAbort := step%7 == 6

							rec := elleListTxnRecord{
								txnID:  id,
								reads:  make(map[string][]int),
								writes: make(map[string]int),
							}

							failAbort := func(err *PGError) {
								_ = hermitageExec(c, `ROLLBACK`)
								rec.aborted = true
								if err != nil && !isSerializationConflict(err) {
									otherErrs.Add(1)
									t.Errorf("worker %d step %d unexpected error: %v", worker, step, err)
								}
								recMu.Lock()
								records = append(records, rec)
								recMu.Unlock()
							}

							if err := hermitageExec(c, `BEGIN`); err != nil {
								otherErrs.Add(1)
								continue
							}

							v1, e1 := hermitageScalar(t, c, fmt.Sprintf(`SELECT log FROM elle_sp_list WHERE id = '%s'`, k1))
							if e1 != nil {
								failAbort(e1)
								continue
							}
							rec.reads[k1] = parseElleList(v1)
							keptV1 := appendList(v1, id)

							// Keep the primary write inside a released savepoint on half the steps.
							useKeepSP := step%2 == 0
							if useKeepSP {
								if err := hermitageExec(c, `SAVEPOINT sp_keep`); err != nil {
									failAbort(err)
									continue
								}
							}
							if err := hermitageExec(c, fmt.Sprintf(`UPDATE elle_sp_list SET log = '%s' WHERE id = '%s'`, keptV1, k1)); err != nil {
								failAbort(err)
								continue
							}
							if useKeepSP {
								if err := hermitageExec(c, `RELEASE SAVEPOINT sp_keep`); err != nil {
									failAbort(err)
									continue
								}
							}
							rec.writes[k1] = id

							// Speculative savepoint sp1 (always rolled back).
							spec1 := int(nextSpecID.Add(1))
							if err := hermitageExec(c, `SAVEPOINT sp1`); err != nil {
								failAbort(err)
								continue
							}
							specV1 := appendList(keptV1, spec1)
							if err := hermitageExec(c, fmt.Sprintf(`UPDATE elle_sp_list SET log = '%s' WHERE id = '%s'`, specV1, k1)); err != nil {
								failAbort(err)
								continue
							}

							// Nested speculative savepoint sp2 on half the steps.
							if step%2 == 1 {
								spec2 := int(nextSpecID.Add(1))
								if err := hermitageExec(c, `SAVEPOINT sp2`); err != nil {
									failAbort(err)
									continue
								}
								specV2 := appendList(specV1, spec2)
								if err := hermitageExec(c, fmt.Sprintf(`UPDATE elle_sp_list SET log = '%s' WHERE id = '%s'`, specV2, k1)); err != nil {
									failAbort(err)
									continue
								}
								if err := hermitageExec(c, `ROLLBACK TO SAVEPOINT sp2`); err != nil {
									failAbort(err)
									continue
								}
								// RYOW check: sp2 rolled back, sp1 still visible.
								afterSP2, eSP2 := hermitageScalar(t, c, fmt.Sprintf(`SELECT log FROM elle_sp_list WHERE id = '%s'`, k1))
								if eSP2 != nil {
									failAbort(eSP2)
									continue
								}
								if afterSP2 != specV1 {
									g1aLeaks.Add(1)
									t.Errorf("worker %d step %d after ROLLBACK TO sp2: got %q want %q", worker, step, afterSP2, specV1)
								}
								if err := hermitageExec(c, `RELEASE SAVEPOINT sp2`); err != nil {
									failAbort(err)
									continue
								}
							}

							// Roll back sp1 and verify RYOW restores keptV1 (no spec1 residue).
							if err := hermitageExec(c, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
								failAbort(err)
								continue
							}
							afterSP1, eSP1 := hermitageScalar(t, c, fmt.Sprintf(`SELECT log FROM elle_sp_list WHERE id = '%s'`, k1))
							if eSP1 != nil {
								failAbort(eSP1)
								continue
							}
							if afterSP1 != keptV1 {
								g1aLeaks.Add(1)
								t.Errorf("worker %d step %d after ROLLBACK TO sp1: got %q want %q", worker, step, afterSP1, keptV1)
							}
							if err := hermitageExec(c, `RELEASE SAVEPOINT sp1`); err != nil {
								failAbort(err)
								continue
							}

							// Optional second-key kept write inside another released savepoint.
							if k2 != k1 {
								v2, e2 := hermitageScalar(t, c, fmt.Sprintf(`SELECT log FROM elle_sp_list WHERE id = '%s'`, k2))
								if e2 != nil {
									failAbort(e2)
									continue
								}
								rec.reads[k2] = parseElleList(v2)
								keptV2 := appendList(v2, id)
								if err := hermitageExec(c, `SAVEPOINT sp_k2`); err != nil {
									failAbort(err)
									continue
								}
								if err := hermitageExec(c, fmt.Sprintf(`UPDATE elle_sp_list SET log = '%s' WHERE id = '%s'`, keptV2, k2)); err != nil {
									failAbort(err)
									continue
								}
								if err := hermitageExec(c, `RELEASE SAVEPOINT sp_k2`); err != nil {
									failAbort(err)
									continue
								}
								rec.writes[k2] = id
							}

							if deliberateAbort {
								_ = hermitageExec(c, `ROLLBACK`)
								rec.aborted = true
							} else if ec := hermitageExec(c, `COMMIT`); ec != nil {
								_ = hermitageExec(c, `ROLLBACK`)
								rec.aborted = true
								if !isSerializationConflict(ec) {
									otherErrs.Add(1)
									t.Errorf("worker %d step %d COMMIT unexpected error: %v", worker, step, ec)
								}
							} else {
								rec.committed = true
							}

							recMu.Lock()
							records = append(records, rec)
							recMu.Unlock()
						}
					}(w)
				}

				// Concurrent snapshot auditor verifying no rolled-back savepoint sentinel ever leaks.
				wg.Add(1)
				go func() {
					defer wg.Done()
					c := dialPG(t, "tcp", env.addr, false)
					defer c.close()
					for i := 0; i < auditorReads; i++ {
						if err := hermitageExec(c, `BEGIN READ ONLY`); err != nil {
							otherErrs.Add(1)
							continue
						}
						for kIdx := 0; kIdx < numKeys; kIdx++ {
							s, err := hermitageScalar(t, c, fmt.Sprintf(`SELECT log FROM elle_sp_list WHERE id = 'k%d'`, kIdx))
							if err != nil {
								otherErrs.Add(1)
								break
							}
							for _, val := range parseElleList(s) {
								if val >= specIDBase {
									g1aLeaks.Add(1)
									t.Errorf("G1a Savepoint Leak: snapshot auditor observed rolled-back savepoint sentinel %d on k%d", val, kIdx)
								}
							}
						}
						_ = hermitageExec(c, `COMMIT`)
					}
				}()

				wg.Wait()

				if otherErrs.Load() != 0 {
					t.Fatalf("Elle-Savepoint (%s) unexpected non-conflict errors: %d", spec.name, otherErrs.Load())
				}
				if g1aLeaks.Load() != 0 {
					t.Fatalf("Elle-Savepoint (%s) G1a savepoint leaks: %d", spec.name, g1aLeaks.Load())
				}

				committedSet := make(map[int]elleListTxnRecord)
				abortedSet := make(map[int]struct{})
				for _, r := range records {
					if r.committed {
						committedSet[r.txnID] = r
					} else {
						abortedSet[r.txnID] = struct{}{}
					}
				}
				if len(committedSet) == 0 {
					t.Fatalf("Elle-Savepoint (%s) committed 0 transactions", spec.name)
				}

				finalLists := make(map[string][]int, numKeys)
				for i := 0; i < numKeys; i++ {
					k := fmt.Sprintf("k%d", i)
					s, err := hermitageScalar(t, setup, fmt.Sprintf(`SELECT log FROM elle_sp_list WHERE id = '%s'`, k))
					if err != nil {
						t.Fatalf("final SELECT %s: %v", k, err)
					}
					finalLists[k] = parseElleList(s)
				}

				// 1. Zero G1a (no aborted txn ID and no rolled-back savepoint sentinel in any read or final list).
				for _, r := range records {
					for k, vals := range r.reads {
						for _, id := range vals {
							if id >= specIDBase {
								t.Fatalf("G1a Savepoint Leak: txn %d read rolled-back savepoint sentinel %d on %s", r.txnID, id, k)
							}
							if _, bad := abortedSet[id]; bad {
								t.Fatalf("G1a Aborted Read: txn %d read aborted txn %d on %s", r.txnID, id, k)
							}
						}
					}
				}
				for k, vals := range finalLists {
					for _, id := range vals {
						if id >= specIDBase {
							t.Fatalf("G1a Savepoint Leak persisted: sentinel %d found in final list of %s", id, k)
						}
						if _, bad := abortedSet[id]; bad {
							t.Fatalf("G1a Aborted Write persisted: aborted txn %d found in final list of %s", id, k)
						}
					}
				}

				// 2. Zero P4 (Lost Update).
				for _, r := range committedSet {
					for k := range r.writes {
						found := false
						for _, id := range finalLists[k] {
							if id == r.txnID {
								found = true
								break
							}
						}
						if !found {
							t.Fatalf("P4 Lost Update: committed txn %d missing from final list of %s (%v)", r.txnID, k, finalLists[k])
						}
					}
				}

				// 3. Zero Adya ww+wr cycles.
				adj := make(map[int]map[int]struct{})
				addEdge := func(from, to int) {
					if from == to {
						return
					}
					if adj[from] == nil {
						adj[from] = make(map[int]struct{})
					}
					adj[from][to] = struct{}{}
				}
				for _, vals := range finalLists {
					for i := 0; i+1 < len(vals); i++ {
						addEdge(vals[i], vals[i+1])
					}
				}
				for _, r := range committedSet {
					for _, vals := range r.reads {
						for _, writerID := range vals {
							addEdge(writerID, r.txnID)
						}
					}
				}
				if cyc, path := hasDirectedCycle(adj); cyc {
					t.Fatalf("Adya ww+wr dependency cycle detected: %v", path)
				}
				t.Logf("Elle-Savepoint (%s) passed: committed=%d aborted/conflicted=%d (0 G1a, 0 P4, 0 ww+wr cycles)",
					spec.name, len(committedSet), len(abortedSet))
			})

			// Subtest 2: Concurrent INSERT ... ON CONFLICT DO UPDATE bank + counter conservation.
			t.Run("on_conflict_conservation", func(t *testing.T) {
				setup := dialPG(t, "tcp", env.addr, false)
				defer setup.close()

				const (
					numAccounts = 5
					initBal     = 100
					wantAcctSum = numAccounts * initBal
					numCounters = 4
					numWorkers  = 4
					txnsPerWkr  = 25
					auditReads  = 40
				)
				if err := hermitageExec(setup, spec.acctDDL); err != nil {
					t.Fatalf("CREATE TABLE elle_oc_acct (%s): %v", spec.name, err)
				}
				for i := 0; i < numAccounts; i++ {
					if err := hermitageExec(setup, formatPair(isJSON, spec.acctSeedFmt, i, initBal)); err != nil {
						t.Fatalf("seed account a%d: %v", i, err)
					}
				}
				if err := hermitageExec(setup, spec.cntDDL); err != nil {
					t.Fatalf("CREATE TABLE elle_oc_cnt (%s): %v", spec.name, err)
				}

				var (
					acctCommitted atomic.Int64
					acctConflicts atomic.Int64
					cntExpected   atomic.Int64
					otherErrs     atomic.Int64
					violations    atomic.Int64
					wg            sync.WaitGroup
				)

				// Bank transfer workers using INSERT ... ON CONFLICT DO UPDATE + speculative savepoint rollbacks.
				for w := 0; w < numWorkers; w++ {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						rng := rand.New(rand.NewSource(int64(99900 + worker)))
						c := dialPG(t, "tcp", env.addr, false)
						defer c.close()

						for step := 0; step < txnsPerWkr; step++ {
							from := rng.Intn(numAccounts)
							to := (from + 1 + rng.Intn(numAccounts-1)) % numAccounts
							amt := 1 + rng.Intn(10)

							if err := hermitageExec(c, `BEGIN`); err != nil {
								otherErrs.Add(1)
								continue
							}

							// Speculative unbalanced upsert inside a savepoint that is rolled back.
							if step%2 == 0 {
								if err := hermitageExec(c, `SAVEPOINT sp_unbal`); err != nil {
									_ = hermitageExec(c, `ROLLBACK`)
									otherErrs.Add(1)
									continue
								}
								if err := hermitageExec(c, formatPair(isJSON, spec.acctUpsertFmt, from, 777)); err != nil {
									_ = hermitageExec(c, `ROLLBACK`)
									if isSerializationConflict(err) {
										acctConflicts.Add(1)
									} else {
										otherErrs.Add(1)
									}
									continue
								}
								if err := hermitageExec(c, `ROLLBACK TO SAVEPOINT sp_unbal`); err != nil {
									_ = hermitageExec(c, `ROLLBACK`)
									otherErrs.Add(1)
									continue
								}
								if err := hermitageExec(c, `RELEASE SAVEPOINT sp_unbal`); err != nil {
									_ = hermitageExec(c, `ROLLBACK`)
									otherErrs.Add(1)
									continue
								}
							}

							// Also mix in ON CONFLICT DO NOTHING on an existing account (must be a no-op).
							if step%3 == 0 {
								if err := hermitageExec(c, formatPair(isJSON, spec.acctNoopFmt, from, 9999)); err != nil {
									_ = hermitageExec(c, `ROLLBACK`)
									if isSerializationConflict(err) {
										acctConflicts.Add(1)
									} else {
										otherErrs.Add(1)
									}
									continue
								}
							}

							// Balanced transfer via ON CONFLICT DO UPDATE.
							u1 := hermitageExec(c, formatPair(isJSON, spec.acctUpsertFmt, from, -amt))
							u2 := hermitageExec(c, formatPair(isJSON, spec.acctUpsertFmt, to, amt))
							if u1 != nil || u2 != nil {
								_ = hermitageExec(c, `ROLLBACK`)
								if isSerializationConflict(u1) || isSerializationConflict(u2) {
									acctConflicts.Add(1)
								} else {
									otherErrs.Add(1)
								}
								continue
							}

							if ec := hermitageExec(c, `COMMIT`); ec != nil {
								_ = hermitageExec(c, `ROLLBACK`)
								if isSerializationConflict(ec) {
									acctConflicts.Add(1)
								} else {
									otherErrs.Add(1)
								}
								continue
							}
							acctCommitted.Add(1)

							// Concurrent counter conservation via autocommit ON CONFLICT DO UPDATE + DO NOTHING.
							cIdx := rng.Intn(numCounters)
							delta := 1 + rng.Intn(5)
							if err := hermitageExec(c, formatPair(isJSON, spec.cntUpsertFmt, cIdx, delta)); err != nil {
								if !isSerializationConflict(err) {
									otherErrs.Add(1)
									t.Errorf("worker %d step %d counter upsert error: %v", worker, step, err)
								}
							} else {
								cntExpected.Add(int64(delta))
								// Subsequent DO NOTHING on the now-existing counter must not alter its value.
								if err := hermitageExec(c, formatPair(isJSON, spec.cntNoopFmt, cIdx, 99999)); err != nil {
									if !isSerializationConflict(err) {
										otherErrs.Add(1)
										t.Errorf("worker %d step %d counter DO NOTHING error: %v", worker, step, err)
									}
								}
							}
						}
					}(w)
				}

				// Two concurrent snapshot auditors verifying exact bank conservation SUM(v) == wantAcctSum.
				for a := 0; a < 2; a++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						c := dialPG(t, "tcp", env.addr, false)
						defer c.close()
						for i := 0; i < auditReads; i++ {
							if err := hermitageExec(c, `BEGIN READ ONLY`); err != nil {
								otherErrs.Add(1)
								continue
							}
							s, err := hermitageScalar(t, c, `SELECT SUM(v) FROM elle_oc_acct`)
							_ = hermitageExec(c, `COMMIT`)
							if err != nil {
								otherErrs.Add(1)
								continue
							}
							if got, _ := strconv.Atoi(s); got != wantAcctSum {
								violations.Add(1)
								t.Errorf("Elle-OnConflict (%s) bank conservation violation: SUM(v)=%s want %d", spec.name, s, wantAcctSum)
							}
						}
					}()
				}

				wg.Wait()

				if otherErrs.Load() != 0 {
					t.Fatalf("Elle-OnConflict (%s) unexpected non-conflict errors: %d", spec.name, otherErrs.Load())
				}
				if violations.Load() != 0 {
					t.Fatalf("Elle-OnConflict (%s) bank snapshot violations: %d", spec.name, violations.Load())
				}
				if acctCommitted.Load() == 0 {
					t.Fatalf("Elle-OnConflict (%s) committed 0 bank transfers (conflicts=%d)", spec.name, acctConflicts.Load())
				}
				if cntExpected.Load() == 0 {
					t.Fatalf("Elle-OnConflict (%s) committed 0 counter upserts", spec.name)
				}

				finalAcctStr, err := hermitageScalar(t, setup, `SELECT SUM(v) FROM elle_oc_acct`)
				if err != nil {
					t.Fatalf("final SUM(v) elle_oc_acct: %v", err)
				}
				if got, _ := strconv.Atoi(finalAcctStr); got != wantAcctSum {
					t.Fatalf("Elle-OnConflict (%s) final bank sum=%s, want %d", spec.name, finalAcctStr, wantAcctSum)
				}

				finalCntStr, err := hermitageScalar(t, setup, `SELECT SUM(v) FROM elle_oc_cnt`)
				if err != nil {
					t.Fatalf("final SUM(v) elle_oc_cnt: %v", err)
				}
				if got, _ := strconv.ParseInt(finalCntStr, 10, 64); got != cntExpected.Load() {
					t.Fatalf("Elle-OnConflict (%s) final counter sum=%s, want exact %d (lost update detected)", spec.name, finalCntStr, cntExpected.Load())
				}

				t.Logf("Elle-OnConflict (%s) passed: bankCommitted=%d bankConflicts=%d bankSum=%s counterSum=%s",
					spec.name, acctCommitted.Load(), acctConflicts.Load(), finalAcctStr, finalCntStr)
			})
		})
	}
}
