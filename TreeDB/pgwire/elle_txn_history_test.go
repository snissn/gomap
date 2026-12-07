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
