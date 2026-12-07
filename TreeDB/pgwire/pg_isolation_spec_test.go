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
			name: "savepoint_nested_rollback_and_release",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10)`,
			},
			sessions: []string{"s1", "s2"},
			steps: map[string]isolationStep{
				"s1_begin":    {name: "s1_begin", session: "s1", sql: `BEGIN`},
				"s2_begin":    {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s1_ins2":     {name: "s1_ins2", session: "s1", sql: `INSERT INTO t (_id, id, v) VALUES ('2', '2', 20)`},
				"s1_sp1":      {name: "s1_sp1", session: "s1", sql: `SAVEPOINT sp1`},
				"s1_ins3":     {name: "s1_ins3", session: "s1", sql: `INSERT INTO t (_id, id, v) VALUES ('3', '3', 30)`},
				"s1_sp2":      {name: "s1_sp2", session: "s1", sql: `SAVEPOINT sp2`},
				"s1_upd1":     {name: "s1_upd1", session: "s1", sql: `UPDATE t SET v = 999 WHERE id = '1'`},
				"s1_rb_sp2":   {name: "s1_rb_sp2", session: "s1", sql: `ROLLBACK TO SAVEPOINT sp2`},
				"s1_sum_sp2":  {name: "s1_sum_sp2", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "60"},
				"s1_ins4":     {name: "s1_ins4", session: "s1", sql: `INSERT INTO t (_id, id, v) VALUES ('4', '4', 40)`},
				"s1_rb_sp2_2": {name: "s1_rb_sp2_2", session: "s1", sql: `ROLLBACK TO sp2`},
				"s1_rel_sp2":  {name: "s1_rel_sp2", session: "s1", sql: `RELEASE SAVEPOINT sp2`},
				"s1_rb_sp1":   {name: "s1_rb_sp1", session: "s1", sql: `ROLLBACK WORK TO SAVEPOINT sp1`},
				"s1_sum_sp1":  {name: "s1_sum_sp1", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "30"},
				"s2_sum_snap": {name: "s2_sum_snap", session: "s2", sql: `SELECT SUM(v) FROM t`, wantScalar: "10"},
				"s1_commit":   {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s2_commit":   {name: "s2_commit", session: "s2", sql: `COMMIT`},
			},
			permutations: [][]string{
				{
					"s1_begin", "s2_begin", "s1_ins2", "s1_sp1", "s1_ins3", "s1_sp2",
					"s1_upd1", "s1_rb_sp2", "s1_sum_sp2", "s1_ins4", "s1_rb_sp2_2",
					"s1_rel_sp2", "s1_rb_sp1", "s1_sum_sp1", "s2_sum_snap", "s1_commit", "s2_commit",
				},
			},
			verifySQL:  `SELECT SUM(v) FROM t`,
			wantVerify: "30",
		},
		{
			name: "savepoint_error_state_recovery_25P02_to_T",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10)`,
			},
			sessions: []string{"s1"},
			steps: map[string]isolationStep{
				"begin":      {name: "begin", session: "s1", sql: `BEGIN`},
				"ins2":       {name: "ins2", session: "s1", sql: `INSERT INTO t (_id, id, v) VALUES ('2', '2', 20)`},
				"sp1":        {name: "sp1", session: "s1", sql: `SAVEPOINT sp1`},
				"ins3":       {name: "ins3", session: "s1", sql: `INSERT INTO t (_id, id, v) VALUES ('3', '3', 30)`},
				"dup_err":    {name: "dup_err", session: "s1", sql: `INSERT INTO t (_id, id, v) VALUES ('1', '1', 99)`, wantErrCode: "23505"},
				"in_err_sel": {name: "in_err_sel", session: "s1", sql: `SELECT SUM(v) FROM t`, wantErrCode: "25P02"},
				"in_err_sp":  {name: "in_err_sp", session: "s1", sql: `SAVEPOINT sp2`, wantErrCode: "25P02"},
				"in_err_rel": {name: "in_err_rel", session: "s1", sql: `RELEASE SAVEPOINT sp1`, wantErrCode: "25P02"},
				"rb_missing": {name: "rb_missing", session: "s1", sql: `ROLLBACK TO SAVEPOINT nope`, wantErrCode: "3B001"},
				"still_err":  {name: "still_err", session: "s1", sql: `SELECT SUM(v) FROM t`, wantErrCode: "25P02"},
				"rb_sp1":     {name: "rb_sp1", session: "s1", sql: `ROLLBACK TO SAVEPOINT sp1`},
				"recovered":  {name: "recovered", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "30"},
				"commit":     {name: "commit", session: "s1", sql: `COMMIT`},
			},
			permutations: [][]string{
				{
					"begin", "ins2", "sp1", "ins3", "dup_err",
					"in_err_sel", "in_err_sp", "in_err_rel", "rb_missing", "still_err",
					"rb_sp1", "recovered", "commit",
				},
			},
			verifySQL:  `SELECT SUM(v) FROM t`,
			wantVerify: "30",
		},
		{
			name: "savepoint_error_codes_25P01_and_3B001",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10)`,
			},
			sessions: []string{"s1"},
			steps: map[string]isolationStep{
				"sp_outside":  {name: "sp_outside", session: "s1", sql: `SAVEPOINT sp1`, wantErrCode: "25P01"},
				"rb_outside":  {name: "rb_outside", session: "s1", sql: `ROLLBACK TO SAVEPOINT sp1`, wantErrCode: "25P01"},
				"rel_outside": {name: "rel_outside", session: "s1", sql: `RELEASE SAVEPOINT sp1`, wantErrCode: "25P01"},
				"begin1":      {name: "begin1", session: "s1", sql: `BEGIN`},
				"rb_missing":  {name: "rb_missing", session: "s1", sql: `ROLLBACK TO SAVEPOINT missing_sp`, wantErrCode: "3B001"},
				"after_3b":    {name: "after_3b", session: "s1", sql: `SELECT v FROM t WHERE id = '1'`, wantErrCode: "25P02"},
				"rb1":         {name: "rb1", session: "s1", sql: `ROLLBACK`},
				"begin2":      {name: "begin2", session: "s1", sql: `BEGIN`},
				"rel_missing": {name: "rel_missing", session: "s1", sql: `RELEASE SAVEPOINT missing_sp`, wantErrCode: "3B001"},
				"rb2":         {name: "rb2", session: "s1", sql: `ROLLBACK`},
			},
			permutations: [][]string{
				{"sp_outside", "rb_outside", "rel_outside", "begin1", "rb_missing", "after_3b", "rb1", "begin2", "rel_missing", "rb2"},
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
		{
			name:      "row_savepoint_nested_and_error_recovery",
			useNative: true,
			setup: []string{
				`CREATE TABLE t (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
				`INSERT INTO t (id, v) VALUES ('1', 10)`,
			},
			sessions: []string{"s1", "s2"},
			steps: map[string]isolationStep{
				"s1_begin":   {name: "s1_begin", session: "s1", sql: `BEGIN`},
				"s2_begin":   {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s1_ins2":    {name: "s1_ins2", session: "s1", sql: `INSERT INTO t (id, v) VALUES ('2', 20)`},
				"s1_sp1":     {name: "s1_sp1", session: "s1", sql: `SAVEPOINT sp1`},
				"s1_ins3":    {name: "s1_ins3", session: "s1", sql: `INSERT INTO t (id, v) VALUES ('3', 30)`},
				"s1_sp2":     {name: "s1_sp2", session: "s1", sql: `SAVEPOINT sp2`},
				"s1_upd1":    {name: "s1_upd1", session: "s1", sql: `UPDATE t SET v = 999 WHERE id = '1'`},
				"s1_sum_bad": {name: "s1_sum_bad", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "1049"},
				"s1_rb_sp2":  {name: "s1_rb_sp2", session: "s1", sql: `ROLLBACK TO SAVEPOINT sp2`},
				"s1_sum_sp2": {name: "s1_sum_sp2", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "60"},
				"s1_dup":     {name: "s1_dup", session: "s1", sql: `INSERT INTO t (id, v) VALUES ('1', 77)`, wantErrCode: "23505"},
				"s1_in_err":  {name: "s1_in_err", session: "s1", sql: `SELECT SUM(v) FROM t`, wantErrCode: "25P02"},
				"s1_rb_sp1":  {name: "s1_rb_sp1", session: "s1", sql: `ROLLBACK TO SAVEPOINT sp1`},
				"s1_sum_sp1": {name: "s1_sum_sp1", session: "s1", sql: `SELECT SUM(v) FROM t`, wantScalar: "30"},
				"s2_snap":    {name: "s2_snap", session: "s2", sql: `SELECT SUM(v) FROM t`, wantScalar: "10"},
				"s1_commit":  {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s2_commit":  {name: "s2_commit", session: "s2", sql: `COMMIT`},
			},
			permutations: [][]string{
				{
					"s1_begin", "s2_begin", "s1_ins2", "s1_sp1", "s1_ins3", "s1_sp2",
					"s1_upd1", "s1_sum_bad", "s1_rb_sp2", "s1_sum_sp2", "s1_dup", "s1_in_err",
					"s1_rb_sp1", "s1_sum_sp1", "s2_snap", "s1_commit", "s2_commit",
				},
			},
			verifySQL:  `SELECT SUM(v) FROM t`,
			wantVerify: "30",
		},
	}
	for _, sp := range rowSpecs {
		runIsolationSpec(t, sp)
	}
}

func TestPGWire_SavepointQuotedKeywordAndPortalLifetime(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE sp_p WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO sp_p (_id, v) VALUES ('1', 10), ('2', 20)`); res.err != nil {
		t.Fatalf("seed: %v", res.err)
	}

	// 1. Quoted savepoint name matching optional keyword "savepoint".
	if res := c.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN: %v", res.err)
	}
	if res := c.simpleQuery(`SAVEPOINT "savepoint"`); res.err != nil || res.tag != "SAVEPOINT" {
		t.Fatalf(`SAVEPOINT "savepoint": err=%v tag=%q`, res.err, res.tag)
	}
	if res := c.simpleQuery(`INSERT INTO sp_p (_id, v) VALUES ('3', 30)`); res.err != nil {
		t.Fatalf("INSERT 3: %v", res.err)
	}
	if res := c.simpleQuery(`ROLLBACK TO "savepoint"`); res.err != nil || res.tag != "ROLLBACK" {
		t.Fatalf(`ROLLBACK TO "savepoint": err=%v tag=%q`, res.err, res.tag)
	}
	if res := c.simpleQuery(`RELEASE "savepoint"`); res.err != nil || res.tag != "RELEASE" {
		t.Fatalf(`RELEASE "savepoint": err=%v tag=%q`, res.err, res.tag)
	}
	if res := c.simpleQuery(`SELECT COUNT(*) FROM sp_p`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "2" {
		t.Fatalf("count after quoted savepoint rollback: rows=%q err=%v, want 2", res.rows, res.err)
	}

	// 2. Named portal created before SAVEPOINT survives ROLLBACK TO SAVEPOINT.
	c.writeParse("q1", `SELECT v FROM sp_p ORDER BY v ASC`, nil)
	c.writeBind("p1", "q1", nil, nil, nil)
	c.writeExecute("p1", 1)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("first execute p1 row: typ=%q err=%v", typ, err)
	}
	if row := parseDataRow(payload); len(row) != 1 || string(row[0]) != "10" {
		t.Fatalf("first execute p1 row=%q, want [10]", row)
	}
	expectMsg(t, c, respPortalSuspended)
	expectReady(t, c, 'T')

	if res := c.simpleQuery(`SAVEPOINT sp_keep`); res.err != nil {
		t.Fatalf("SAVEPOINT sp_keep: %v", res.err)
	}
	// Portal p2 created after sp_keep should be closed by ROLLBACK TO sp_keep.
	c.writeParse("q2", `SELECT v FROM sp_p ORDER BY v DESC`, nil)
	c.writeBind("p2", "q2", nil, nil, nil)
	c.writeExecute("p2", 1)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("first execute p2 row: typ=%q err=%v", typ, err)
	}
	if row := parseDataRow(payload); len(row) != 1 || string(row[0]) != "20" {
		t.Fatalf("first execute p2 row=%q, want [20]", row)
	}
	expectMsg(t, c, respPortalSuspended)
	expectReady(t, c, 'T')

	if res := c.simpleQuery(`ROLLBACK TO SAVEPOINT sp_keep`); res.err != nil {
		t.Fatalf("ROLLBACK TO sp_keep: %v", res.err)
	}

	// p1 (created before sp_keep) must still return its remaining row (20).
	c.writeExecute("p1", 0)
	c.writeSync()
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("second execute p1 after rollback: typ=%q err=%v", typ, err)
	}
	if row := parseDataRow(payload); len(row) != 1 || string(row[0]) != "20" {
		t.Fatalf("second execute p1 row=%q, want [20]", row)
	}
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'T')

	// p2 (created after sp_keep) must have been closed.
	c.writeExecute("p2", 0)
	c.writeSync()
	typ, _, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected p2 error after ROLLBACK TO sp_keep, got typ=%q err=%v", typ, err)
	}
	expectReady(t, c, 'E')

	if res := c.simpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("final ROLLBACK: %v", res.err)
	}
}
