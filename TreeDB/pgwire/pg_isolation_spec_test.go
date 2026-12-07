package pgwire

import (
	"fmt"
	"strings"
	"testing"
)

// isolationStep represents one named SQL step executed by a specific session
// in a PostgreSQL src/test/isolation-style declarative .spec schedule.
type isolationStep struct {
	name          string
	session       string
	sql           string
	wantErrCode   string // optional exact SQLSTATE (e.g. "40001", "25P02", "0A000")
	wantConflict  bool   // expects serialization/write conflict (40001 or conflict message)
	wantScalar    string // optional expected first-cell scalar value
	allowAnyError bool   // step may fail cleanly (e.g. conflict)
}

// isolationSpec models a PostgreSQL isolationtester .spec file with setup SQL,
// named sessions, named steps, and explicit step permutations.
type isolationSpec struct {
	name         string
	useNative    bool
	setup        []string
	teardown     []string
	sessions     []string
	steps        map[string]isolationStep
	permutations [][]string
	verifySQL    string
	wantVerify   string
}

func runIsolationSpec(t *testing.T, spec isolationSpec) {
	t.Helper()
	for pIdx, perm := range spec.permutations {
		t.Run(fmt.Sprintf("%s/perm_%d", spec.name, pIdx), func(t *testing.T) {
			var env *testEnv
			if spec.useNative {
				env = startNativeTestServer(t, Config{})
			} else {
				env = startTestServer(t, Config{})
			}
			admin := dialPG(t, "tcp", env.addr, false)
			defer admin.close()

			for _, q := range spec.setup {
				if res := admin.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			conns := make(map[string]*pgClient, len(spec.sessions))
			for _, sName := range spec.sessions {
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()
				conns[sName] = c
			}

			for _, stepName := range perm {
				step, ok := spec.steps[stepName]
				if !ok {
					t.Fatalf("unknown step %q in permutation %v", stepName, perm)
				}
				c := conns[step.session]
				if c == nil {
					t.Fatalf("unknown session %q for step %q", step.session, stepName)
				}
				res := c.simpleQuery(step.sql)
				switch {
				case step.wantErrCode != "":
					if res.err == nil || res.err.Code != step.wantErrCode {
						t.Fatalf("step %s (%s: %s): got err=%v, want SQLSTATE %s", stepName, step.session, step.sql, res.err, step.wantErrCode)
					}
				case step.wantConflict:
					if res.err == nil {
						t.Fatalf("step %s (%s: %s): expected serialization conflict, got nil", stepName, step.session, step.sql)
					}
					msg := strings.ToLower(res.err.Message)
					if res.err.Code != "40001" && !strings.Contains(msg, "conflict") && !strings.Contains(msg, "concurrent") {
						t.Fatalf("step %s (%s: %s): expected 40001/conflict, got %v", stepName, step.session, step.sql, res.err)
					}
				case !step.allowAnyError:
					if res.err != nil {
						t.Fatalf("step %s (%s: %s): unexpected error %v", stepName, step.session, step.sql, res.err)
					}
				}
				if step.wantScalar != "" {
					var got string
					if len(res.rows) > 0 && len(res.rows[0]) > 0 {
						if res.rows[0][0] == nil {
							got = "<NULL>"
						} else {
							got = string(res.rows[0][0])
						}
					}
					if got != step.wantScalar {
						t.Fatalf("step %s (%s: %s): got scalar %q, want %q", stepName, step.session, step.sql, got, step.wantScalar)
					}
				}
			}

			if spec.verifySQL != "" {
				res := admin.simpleQuery(spec.verifySQL)
				if res.err != nil {
					t.Fatalf("verify %q: %v", spec.verifySQL, res.err)
				}
				var got string
				if len(res.rows) > 0 && len(res.rows[0]) > 0 {
					if res.rows[0][0] == nil {
						got = "<NULL>"
					} else {
						got = string(res.rows[0][0])
					}
				}
				if got != spec.wantVerify {
					t.Fatalf("verify %q: got %q, want %q", spec.verifySQL, got, spec.wantVerify)
				}
			}

			for _, q := range spec.teardown {
				_ = admin.simpleQuery(q)
			}
		})
	}
}

// TestPGWire_PostgresIsolationSpecs runs curated PostgreSQL src/test/isolation
// multi-session concurrency schedules over live pgwire connections.
//
// References: snissn/gomap#6634 (parent tracker #6638).
func TestPGWire_PostgresIsolationSpecs(t *testing.T) {
	specs := []isolationSpec{
		{
			name: "update_conflict_both_orders",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10)`,
			},
			sessions: []string{"s1", "s2"},
			steps: map[string]isolationStep{
				"s1_begin":  {name: "s1_begin", session: "s1", sql: `BEGIN`},
				"s2_begin":  {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s1_upd":    {name: "s1_upd", session: "s1", sql: `UPDATE t SET v = 11 WHERE id = '1'`},
				"s2_upd":    {name: "s2_upd", session: "s2", sql: `UPDATE t SET v = 22 WHERE id = '1'`},
				"s1_commit": {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s2_abort":  {name: "s2_abort", session: "s2", sql: `COMMIT`, wantConflict: true},
				"s2_commit": {name: "s2_commit", session: "s2", sql: `COMMIT`},
				"s1_abort":  {name: "s1_abort", session: "s1", sql: `COMMIT`, wantConflict: true},
			},
			permutations: [][]string{
				{"s1_begin", "s2_begin", "s1_upd", "s2_upd", "s1_commit", "s2_abort"},
				{"s1_begin", "s2_begin", "s1_upd", "s2_upd", "s2_commit", "s1_abort"},
			},
		},
		{
			name: "delete_vs_update_conflict",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10)`,
			},
			sessions: []string{"s1", "s2"},
			steps: map[string]isolationStep{
				"s1_begin":  {name: "s1_begin", session: "s1", sql: `BEGIN`},
				"s2_begin":  {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s1_del":    {name: "s1_del", session: "s1", sql: `DELETE FROM t WHERE id = '1'`},
				"s2_upd":    {name: "s2_upd", session: "s2", sql: `UPDATE t SET v = 99 WHERE id = '1'`},
				"s1_commit": {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s2_abort":  {name: "s2_abort", session: "s2", sql: `COMMIT`, wantConflict: true},
			},
			permutations: [][]string{
				{"s1_begin", "s2_begin", "s1_del", "s2_upd", "s1_commit", "s2_abort"},
			},
			verifySQL:  `SELECT COUNT(*) FROM t WHERE id = '1'`,
			wantVerify: "0",
		},
		{
			name: "three_session_snapshot_visibility",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10), ('2', '2', 20)`,
			},
			sessions: []string{"s1", "s2", "s3"},
			steps: map[string]isolationStep{
				"s1_begin":    {name: "s1_begin", session: "s1", sql: `BEGIN READ ONLY`},
				"s1_sum_init": {name: "s1_sum_init", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "30"},
				"s2_begin":    {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s2_ins":      {name: "s2_ins", session: "s2", sql: `INSERT INTO t (_id, id, v) VALUES ('3', '3', 30)`},
				"s2_commit":   {name: "s2_commit", session: "s2", sql: `COMMIT`},
				"s3_begin":    {name: "s3_begin", session: "s3", sql: `BEGIN READ ONLY`},
				"s3_sum_mid":  {name: "s3_sum_mid", session: "s3", sql: `SELECT SUM(v) FROM t`, wantScalar: "60"},
				"s1_sum_late": {name: "s1_sum_late", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "30"},
				"s1_commit":   {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s3_commit":   {name: "s3_commit", session: "s3", sql: `COMMIT`},
			},
			permutations: [][]string{
				{"s1_begin", "s1_sum_init", "s2_begin", "s2_ins", "s2_commit", "s3_begin", "s3_sum_mid", "s1_sum_late", "s1_commit", "s3_commit"},
			},
			verifySQL:  `SELECT SUM(v) FROM t`,
			wantVerify: "60",
		},
		{
			name: "savepoint_fail_closed_consistent_0A000",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10)`,
			},
			sessions: []string{"s1"},
			steps: map[string]isolationStep{
				"begin1":    {name: "begin1", session: "s1", sql: `BEGIN`},
				"savepoint": {name: "savepoint", session: "s1", sql: `SAVEPOINT sp1`, wantErrCode: "0A000"},
				"after_sp":  {name: "after_sp", session: "s1", sql: `SELECT v FROM t WHERE id = '1'`, wantErrCode: "25P02"},
				"rb1":       {name: "rb1", session: "s1", sql: `ROLLBACK`},
				"begin2":    {name: "begin2", session: "s1", sql: `BEGIN`},
				"rb_to_sp":  {name: "rb_to_sp", session: "s1", sql: `ROLLBACK TO SAVEPOINT sp1`, wantErrCode: "0A000"},
				"rb2":       {name: "rb2", session: "s1", sql: `ROLLBACK`},
				"begin3":    {name: "begin3", session: "s1", sql: `BEGIN`},
				"rel_sp":    {name: "rel_sp", session: "s1", sql: `RELEASE SAVEPOINT sp1`, wantErrCode: "0A000"},
				"rb3":       {name: "rb3", session: "s1", sql: `ROLLBACK`},
			},
			permutations: [][]string{
				{"begin1", "savepoint", "after_sp", "rb1", "begin2", "rb_to_sp", "rb2", "begin3", "rel_sp", "rb3"},
			},
			verifySQL:  `SELECT v FROM t WHERE id = '1'`,
			wantVerify: "10",
		},
	}

	for _, sp := range specs {
		runIsolationSpec(t, sp)
	}

	// Run ENGINE=row (template-v1) multi-session isolation specs as well (enabled by #6632).
	rowSpecs := []isolationSpec{
		{
			name:      "row_update_conflict_both_orders",
			useNative: true,
			setup: []string{
				`CREATE TABLE t (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
				`INSERT INTO t (id, v) VALUES ('1', 10)`,
			},
			sessions: []string{"s1", "s2"},
			steps: map[string]isolationStep{
				"s1_begin":  {name: "s1_begin", session: "s1", sql: `BEGIN`},
				"s2_begin":  {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s1_lit":    {name: "s1_lit", session: "s1", sql: `SELECT 1 + 1`, wantScalar: "2"},
				"s1_upd":    {name: "s1_upd", session: "s1", sql: `UPDATE t SET v = 11 WHERE id = '1'`},
				"s2_upd":    {name: "s2_upd", session: "s2", sql: `UPDATE t SET v = 22 WHERE id = '1'`},
				"s1_commit": {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s2_abort":  {name: "s2_abort", session: "s2", sql: `COMMIT`, wantConflict: true},
				"s2_commit": {name: "s2_commit", session: "s2", sql: `COMMIT`},
				"s1_abort":  {name: "s1_abort", session: "s1", sql: `COMMIT`, wantConflict: true},
			},
			permutations: [][]string{
				{"s1_begin", "s2_begin", "s1_lit", "s1_upd", "s2_upd", "s1_commit", "s2_abort"},
				{"s1_begin", "s2_begin", "s1_upd", "s2_upd", "s2_commit", "s1_abort"},
			},
		},
		{
			name:      "row_three_session_snapshot_visibility",
			useNative: true,
			setup: []string{
				`CREATE TABLE t (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
				`INSERT INTO t (id, v) VALUES ('1', 10), ('2', 20)`,
			},
			sessions: []string{"s1", "s2", "s3"},
			steps: map[string]isolationStep{
				"s1_begin":    {name: "s1_begin", session: "s1", sql: `BEGIN READ ONLY`},
				"s1_sum_init": {name: "s1_sum_init", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "30"},
				"s2_begin":    {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s2_ins":      {name: "s2_ins", session: "s2", sql: `INSERT INTO t (id, v) VALUES ('3', 30)`},
				"s2_commit":   {name: "s2_commit", session: "s2", sql: `COMMIT`},
				"s3_begin":    {name: "s3_begin", session: "s3", sql: `BEGIN READ ONLY`},
				"s3_sum_mid":  {name: "s3_sum_mid", session: "s3", sql: `SELECT SUM(v) FROM t`, wantScalar: "60"},
				"s1_sum_late": {name: "s1_sum_late", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "30"},
				"s1_commit":   {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s3_commit":   {name: "s3_commit", session: "s3", sql: `COMMIT`},
			},
			permutations: [][]string{
				{"s1_begin", "s1_sum_init", "s2_begin", "s2_ins", "s2_commit", "s3_begin", "s3_sum_mid", "s1_sum_late", "s1_commit", "s3_commit"},
			},
			verifySQL:  `SELECT SUM(v) FROM t`,
			wantVerify: "60",
		},
	}
	for _, sp := range rowSpecs {
		runIsolationSpec(t, sp)
	}
}
