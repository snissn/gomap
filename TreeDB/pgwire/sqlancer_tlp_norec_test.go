package pgwire

import (
	"fmt"
	"math/rand"
	"strconv"
	"testing"
)

// TestPGWire_SQLancerTLPAndNoREC runs SQLancer-style Ternary Logic Partitioning
// (TLP) and NoREC (indexed vs unindexed evaluation) oracles over live pgwire
// connections on both schemaless JSON and typed ENGINE=row tables containing
// NULLs, empty strings, negatives, and secondary indexes.
//
// References: snissn/gomap#6636 (parent tracker #6638).
func TestPGWire_SQLancerTLPAndNoREC(t *testing.T) {
	predicates := []string{
		`a = 10`,
		`a <> 10`,
		`a > 0`,
		`a <= 0`,
		`a = b`,
		`a IS DISTINCT FROM b`,
		`a IS NOT DISTINCT FROM b`,
		`a < b OR s = 'alpha'`,
		`a = 10 AND b = 20`,
		`s LIKE 'a%'`,
		`s || '!' = 'alpha!'`,
		`a IN (10, NULL)`,
		`a NOT IN (10, NULL)`,
		`a BETWEEN -5 AND 10`,
		`COALESCE(a, -99) > 0`,
		`NULLIF(a, 10) IS NULL`,
	}

	for _, spec := range []struct {
		name     string
		ddlIdx   string
		ddlNoIdx string
		seedFmt  string
	}{
		{
			name:     "json",
			ddlIdx:   `CREATE TABLE tlp_idx WITH (document_format = 'json')`,
			ddlNoIdx: `CREATE TABLE tlp_raw WITH (document_format = 'json')`,
			seedFmt:  `INSERT INTO %s (_id, id, a, b, s) VALUES (%s)`,
		},
		{
			name:     "row",
			ddlIdx:   `CREATE TABLE tlp_idx (id INT PRIMARY KEY, a INT, b INT, s TEXT) ENGINE = row`,
			ddlNoIdx: `CREATE TABLE tlp_raw (id INT PRIMARY KEY, a INT, b INT, s TEXT) ENGINE = row`,
			seedFmt:  `INSERT INTO %s (id, a, b, s) VALUES (%s)`,
		},
	} {
		t.Run(spec.name, func(t *testing.T) {
			env := startTestServer(t, Config{})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			if err := pgCompatExec(c, spec.ddlIdx); err != nil {
				t.Fatalf("CREATE tlp_idx: %v", err)
			}
			if err := pgCompatExec(c, `CREATE INDEX idx_tlp_a ON tlp_idx (a)`); err != nil {
				t.Fatalf("CREATE INDEX idx_tlp_a: %v", err)
			}
			if err := pgCompatExec(c, `CREATE INDEX idx_tlp_s ON tlp_idx (s)`); err != nil {
				t.Fatalf("CREATE INDEX idx_tlp_s: %v", err)
			}
			if err := pgCompatExec(c, spec.ddlNoIdx); err != nil {
				t.Fatalf("CREATE tlp_raw: %v", err)
			}

			var tuples []string
			if spec.name == "json" {
				tuples = []string{
					`'1', 1, 10, 20, 'alpha'`,
					`'2', 2, NULL, 20, 'beta'`,
					`'3', 3, 10, NULL, NULL`,
					`'4', 4, 0, 0, ''`,
					`'5', 5, -5, 10, 'alpha'`,
					`'6', 6, NULL, NULL, NULL`,
					`'7', 7, 10, 10, 'gamma'`,
					`'8', 8, -5, -5, 'alpha'`,
				}
			} else {
				tuples = []string{
					`1, 10, 20, 'alpha'`,
					`2, NULL, 20, 'beta'`,
					`3, 10, NULL, NULL`,
					`4, 0, 0, ''`,
					`5, -5, 10, 'alpha'`,
					`6, NULL, NULL, NULL`,
					`7, 10, 10, 'gamma'`,
					`8, -5, -5, 'alpha'`,
				}
			}
			for _, tbl := range []string{"tlp_idx", "tlp_raw"} {
				for _, tup := range tuples {
					if err := pgCompatExec(c, fmt.Sprintf(spec.seedFmt, tbl, tup)); err != nil {
						t.Fatalf("seed %s (%s): %v", tbl, tup, err)
					}
				}
			}

			totalStr, err := pgCompatScalar(t, c, `SELECT COUNT(*) FROM tlp_idx`)
			if err != nil {
				t.Fatalf("COUNT(*): %v", err)
			}
			total, _ := strconv.Atoi(totalStr)
			if total != len(tuples) {
				t.Fatalf("COUNT(*)=%d want %d", total, len(tuples))
			}

			for _, pred := range predicates {
				// 1. TLP Oracle: COUNT(WHERE P) + COUNT(WHERE NOT P) + COUNT(WHERE P IS NULL) == total
				sT, eT := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM tlp_idx WHERE (%s)`, pred))
				sF, eF := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM tlp_idx WHERE NOT (%s)`, pred))
				sN, eN := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM tlp_idx WHERE (%s) IS NULL`, pred))
				if eT != nil || eF != nil || eN != nil {
					t.Fatalf("TLP error on pred=%q: T=%v F=%v N=%v", pred, eT, eF, eN)
				}
				cT, _ := strconv.Atoi(sT)
				cF, _ := strconv.Atoi(sF)
				cN, _ := strconv.Atoi(sN)
				if cT+cF+cN != total {
					t.Fatalf("TLP violation on %s pred=%q: T(%d)+F(%d)+NULL(%d)=%d != total(%d)",
						spec.name, pred, cT, cF, cN, cT+cF+cN, total)
				}

				// 2. NoREC Oracle: indexed table result must match unindexed table result.
				rawT, eRaw := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM tlp_raw WHERE (%s)`, pred))
				if eRaw != nil {
					t.Fatalf("NoREC raw error on pred=%q: %v", pred, eRaw)
				}
				if rawT != sT {
					t.Fatalf("NoREC index-vs-scan mismatch on %s pred=%q: indexed=%s raw=%s", spec.name, pred, sT, rawT)
				}
			}
		})
	}
}

// TestPGWire_SQLancerRandomizedTLPAndNoREC generates 60 deterministic
// randomized compound SQL predicates (combining comparisons, NULLs, IS [NOT]
// DISTINCT FROM, BETWEEN, IN, LIKE, ||, COALESCE, NULLIF, AND/OR/NOT) and
// verifies both the SQLancer TLP identity (T + F + NULL == total) and NoREC
// (indexed vs unindexed parity) across both json and ENGINE=row tables.
func TestPGWire_SQLancerRandomizedTLPAndNoREC(t *testing.T) {
	atoms := []string{
		`a = 10`, `a <> 10`, `a < 0`, `a <= 10`, `a > -5`, `a >= 0`,
		`b = 20`, `b < a`, `a = b`, `a IS NULL`, `b IS NOT NULL`,
		`a IS DISTINCT FROM b`, `a IS NOT DISTINCT FROM b`,
		`a IS DISTINCT FROM 10`, `s IS NOT DISTINCT FROM 'alpha'`,
		`s LIKE 'a%'`, `s = ''`, `s || '!' = 'alpha!'`,
		`a IN (10, -5, NULL)`, `a NOT IN (0, NULL)`,
		`a BETWEEN -5 AND 10`, `COALESCE(a, -1) >= 0`, `NULLIF(a, 10) IS NULL`,
	}
	rng := rand.New(rand.NewSource(20261206))
	const numPreds = 60
	preds := make([]string, 0, numPreds)
	for i := 0; i < numPreds; i++ {
		lhs := atoms[rng.Intn(len(atoms))]
		if rng.Intn(3) == 0 {
			lhs = "NOT (" + lhs + ")"
		}
		if rng.Intn(4) == 0 {
			preds = append(preds, lhs)
			continue
		}
		rhs := atoms[rng.Intn(len(atoms))]
		if rng.Intn(3) == 0 {
			rhs = "NOT (" + rhs + ")"
		}
		comb := "AND"
		if rng.Intn(2) == 0 {
			comb = "OR"
		}
		preds = append(preds, fmt.Sprintf("(%s) %s (%s)", lhs, comb, rhs))
	}

	for _, spec := range []struct {
		name     string
		ddlIdx   string
		ddlNoIdx string
		seedFmt  string
		tuples   []string
	}{
		{
			name:     "json",
			ddlIdx:   `CREATE TABLE rtlp_idx WITH (document_format = 'json')`,
			ddlNoIdx: `CREATE TABLE rtlp_raw WITH (document_format = 'json')`,
			seedFmt:  `INSERT INTO %s (_id, id, a, b, s) VALUES (%s)`,
			tuples: []string{
				`'1', 1, 10, 20, 'alpha'`,
				`'2', 2, NULL, 20, 'beta'`,
				`'3', 3, 10, NULL, NULL`,
				`'4', 4, 0, 0, ''`,
				`'5', 5, -5, 10, 'alpha'`,
				`'6', 6, NULL, NULL, NULL`,
				`'7', 7, 10, 10, 'gamma'`,
				`'8', 8, -5, -5, 'alpha'`,
			},
		},
		{
			name:     "row",
			ddlIdx:   `CREATE TABLE rtlp_idx (id INT PRIMARY KEY, a INT, b INT, s TEXT) ENGINE = row`,
			ddlNoIdx: `CREATE TABLE rtlp_raw (id INT PRIMARY KEY, a INT, b INT, s TEXT) ENGINE = row`,
			seedFmt:  `INSERT INTO %s (id, a, b, s) VALUES (%s)`,
			tuples: []string{
				`1, 10, 20, 'alpha'`,
				`2, NULL, 20, 'beta'`,
				`3, 10, NULL, NULL`,
				`4, 0, 0, ''`,
				`5, -5, 10, 'alpha'`,
				`6, NULL, NULL, NULL`,
				`7, 10, 10, 'gamma'`,
				`8, -5, -5, 'alpha'`,
			},
		},
	} {
		t.Run(spec.name, func(t *testing.T) {
			env := startTestServer(t, Config{})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			if err := pgCompatExec(c, spec.ddlIdx); err != nil {
				t.Fatalf("CREATE rtlp_idx: %v", err)
			}
			if err := pgCompatExec(c, `CREATE INDEX idx_rtlp_a ON rtlp_idx (a)`); err != nil {
				t.Fatalf("CREATE INDEX idx_rtlp_a: %v", err)
			}
			if err := pgCompatExec(c, `CREATE INDEX idx_rtlp_s ON rtlp_idx (s)`); err != nil {
				t.Fatalf("CREATE INDEX idx_rtlp_s: %v", err)
			}
			if err := pgCompatExec(c, spec.ddlNoIdx); err != nil {
				t.Fatalf("CREATE rtlp_raw: %v", err)
			}
			for _, tbl := range []string{"rtlp_idx", "rtlp_raw"} {
				for _, tup := range spec.tuples {
					if err := pgCompatExec(c, fmt.Sprintf(spec.seedFmt, tbl, tup)); err != nil {
						t.Fatalf("seed %s: %v", tbl, err)
					}
				}
			}

			total := len(spec.tuples)
			for _, pred := range preds {
				sT, eT := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM rtlp_idx WHERE (%s)`, pred))
				sF, eF := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM rtlp_idx WHERE NOT (%s)`, pred))
				sN, eN := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM rtlp_idx WHERE (%s) IS NULL`, pred))
				if eT != nil || eF != nil || eN != nil {
					t.Fatalf("randomized TLP error on %s pred=%q: T=%v F=%v N=%v", spec.name, pred, eT, eF, eN)
				}
				cT, _ := strconv.Atoi(sT)
				cF, _ := strconv.Atoi(sF)
				cN, _ := strconv.Atoi(sN)
				if cT+cF+cN != total {
					t.Fatalf("randomized TLP violation on %s pred=%q: T(%d)+F(%d)+NULL(%d)=%d != total(%d)",
						spec.name, pred, cT, cF, cN, cT+cF+cN, total)
				}
				rawT, eRaw := pgCompatScalar(t, c, fmt.Sprintf(`SELECT COUNT(*) FROM rtlp_raw WHERE (%s)`, pred))
				if eRaw != nil {
					t.Fatalf("randomized NoREC raw error on %s pred=%q: %v", spec.name, pred, eRaw)
				}
				if rawT != sT {
					t.Fatalf("randomized NoREC mismatch on %s pred=%q: indexed=%s raw=%s", spec.name, pred, sT, rawT)
				}
			}
		})
	}
}
