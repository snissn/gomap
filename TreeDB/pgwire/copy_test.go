package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
)

func runCopyIn(t *testing.T, c *pgClient, copySQL string, payload []byte) (string, *PGError, byte) {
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
	if len(payload) > 0 {
		if err := c.writeMsg(msgCopyData, payload); err != nil {
			t.Fatalf("write CopyData: %v", err)
		}
	}
	if err := c.writeMsg(msgCopyDone, nil); err != nil {
		t.Fatalf("write CopyDone: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush CopyData/CopyDone: %v", err)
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

func readReadyState(t *testing.T, c *pgClient) byte {
	t.Helper()
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("read ReadyForQuery: %v", err)
		}
		if typ == respReadyForQuery {
			c.state = payload[0]
			return payload[0]
		}
	}
}

func buildCopyBinaryIntTextPayload(rows []struct {
	id   int64
	name string
}) []byte {
	var buf bytes.Buffer
	buf.Write(pgCopyBinarySignature)
	_ = binary.Write(&buf, binary.BigEndian, uint32(0)) // flags
	_ = binary.Write(&buf, binary.BigEndian, uint32(0)) // extLen
	for _, r := range rows {
		_ = binary.Write(&buf, binary.BigEndian, int16(2))
		_ = binary.Write(&buf, binary.BigEndian, int32(8))
		_ = binary.Write(&buf, binary.BigEndian, r.id)
		_ = binary.Write(&buf, binary.BigEndian, int32(len(r.name)))
		buf.WriteString(r.name)
	}
	_ = binary.Write(&buf, binary.BigEndian, int16(-1)) // trailer
	return buf.Bytes()
}

func TestPGWire_CopyInTransaction_CommitRollbackSavepoint(t *testing.T) {
	engines := []struct {
		name      string
		cfg       Config
		createDDL string
		copySQL   string
		preSQL    string
		rowLine   func(i int) string
		countSQL  string
		preCheck  string
	}{
		{
			name:      "row",
			cfg:       Config{DefaultEngine: "row"},
			createDDL: `CREATE TABLE cp_tx_t (id bigint NOT NULL PRIMARY KEY, name text NULL) ENGINE = row`,
			copySQL:   `COPY cp_tx_t FROM STDIN (FORMAT text)`,
			preSQL:    `INSERT INTO cp_tx_t (id, name) VALUES (9999, 'pre_sp')`,
			rowLine:   func(i int) string { return fmt.Sprintf("%d\trow_%d\n", i, i) },
			countSQL:  `SELECT COUNT(*) FROM cp_tx_t`,
			preCheck:  `SELECT name FROM cp_tx_t WHERE id = 9999`,
		},
		{
			name:      "json",
			cfg:       Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON},
			createDDL: `CREATE TABLE cp_tx_t ENGINE = document`,
			copySQL:   `COPY cp_tx_t (_id, name) FROM STDIN (FORMAT text)`,
			preSQL:    `INSERT INTO cp_tx_t (_id, name) VALUES ('pre_9999', 'pre_sp')`,
			rowLine:   func(i int) string { return fmt.Sprintf("k_%d\trow_%d\n", i, i) },
			countSQL:  `SELECT COUNT(*) FROM cp_tx_t`,
			preCheck:  `SELECT name FROM cp_tx_t WHERE _id = 'pre_9999'`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			env := startNativeTestServer(t, eng.cfg)
			c1 := dialPG(t, "tcp", env.addr, false)
			defer c1.close()
			c2 := dialPG(t, "tcp", env.addr, false)
			defer c2.close()
			_ = c1.nc.SetDeadline(time.Now().Add(15 * time.Second))
			_ = c2.nc.SetDeadline(time.Now().Add(15 * time.Second))

			if res := c1.simpleQuery(eng.createDDL); res.err != nil {
				t.Fatalf("CREATE TABLE: %v", res.err)
			}

			// 1. BEGIN; COPY (300 rows across >1 chunk); verify isolation; COMMIT.
			if res := c1.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
				t.Fatalf("BEGIN: %+v", res)
			}
			var sb strings.Builder
			const commitRows = 300
			for i := 1; i <= commitRows; i++ {
				sb.WriteString(eng.rowLine(i))
			}
			tag, pgErr, state := runCopyIn(t, c1, eng.copySQL, []byte(sb.String()))
			if pgErr != nil || tag != fmt.Sprintf("COPY %d", commitRows) || state != 'T' {
				t.Fatalf("COPY in BEGIN: tag=%q err=%v state=%q", tag, pgErr, state)
			}
			// Visible inside c1 before COMMIT.
			if res := c1.simpleQuery(eng.countSQL); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprintf("%d", commitRows) {
				t.Fatalf("c1 count before COMMIT: %+v", res)
			}
			// Not visible to concurrent c2 before COMMIT.
			if res := c2.simpleQuery(eng.countSQL); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
				t.Fatalf("c2 count before COMMIT: want 0, got %+v", res)
			}
			if res := c1.simpleQuery("COMMIT"); res.err != nil || res.state != 'I' {
				t.Fatalf("COMMIT: %+v", res)
			}
			// Visible to c2 atomically after COMMIT.
			if res := c2.simpleQuery(eng.countSQL); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprintf("%d", commitRows) {
				t.Fatalf("c2 count after COMMIT: want %d, got %+v", commitRows, res)
			}

			// 2. BEGIN; COPY; ROLLBACK leaves row count unchanged.
			if res := c1.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
				t.Fatalf("BEGIN for rollback: %+v", res)
			}
			sb.Reset()
			for i := 1001; i <= 1010; i++ {
				sb.WriteString(eng.rowLine(i))
			}
			tag, pgErr, state = runCopyIn(t, c1, eng.copySQL, []byte(sb.String()))
			if pgErr != nil || tag != "COPY 10" || state != 'T' {
				t.Fatalf("COPY before ROLLBACK: tag=%q err=%v state=%q", tag, pgErr, state)
			}
			if res := c1.simpleQuery("ROLLBACK"); res.err != nil || res.state != 'I' {
				t.Fatalf("ROLLBACK: %+v", res)
			}
			if res := c2.simpleQuery(eng.countSQL); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprintf("%d", commitRows) {
				t.Fatalf("count after ROLLBACK: want %d, got %+v", commitRows, res)
			}

			// 3. BEGIN; INSERT; SAVEPOINT sp1; COPY; ROLLBACK TO SAVEPOINT sp1; COMMIT.
			if res := c1.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
				t.Fatalf("BEGIN for savepoint: %+v", res)
			}
			if res := c1.simpleQuery(eng.preSQL); res.err != nil || res.state != 'T' {
				t.Fatalf("pre-savepoint INSERT: %+v", res)
			}
			if res := c1.simpleQuery("SAVEPOINT sp1"); res.err != nil || res.state != 'T' {
				t.Fatalf("SAVEPOINT sp1: %+v", res)
			}
			sb.Reset()
			for i := 2001; i <= 2015; i++ {
				sb.WriteString(eng.rowLine(i))
			}
			tag, pgErr, state = runCopyIn(t, c1, eng.copySQL, []byte(sb.String()))
			if pgErr != nil || tag != "COPY 15" || state != 'T' {
				t.Fatalf("COPY after SAVEPOINT: tag=%q err=%v state=%q", tag, pgErr, state)
			}
			if res := c1.simpleQuery("ROLLBACK TO SAVEPOINT sp1"); res.err != nil || res.state != 'T' {
				t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %+v", res)
			}
			if res := c1.simpleQuery("COMMIT"); res.err != nil || res.state != 'I' {
				t.Fatalf("COMMIT after ROLLBACK TO SAVEPOINT: %+v", res)
			}
			// Pre-savepoint row kept, 15 COPY rows discarded.
			if res := c2.simpleQuery(eng.countSQL); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprintf("%d", commitRows+1) {
				t.Fatalf("count after SAVEPOINT rollback: want %d, got %+v", commitRows+1, res)
			}
			if res := c2.simpleQuery(eng.preCheck); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "pre_sp" {
				t.Fatalf("pre-savepoint row missing: %+v", res)
			}
		})
	}
}

func TestPGWire_CopyInTransaction_RollbackLeavesZeroRows(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cfg       Config
		createDDL string
		copySQL   string
		payload   string
	}{
		{
			name:      "row",
			cfg:       Config{DefaultEngine: "row"},
			createDDL: `CREATE TABLE cp_rb (id bigint NOT NULL PRIMARY KEY, name text NULL) ENGINE = row`,
			copySQL:   `COPY cp_rb FROM STDIN (FORMAT text)`,
			payload:   "1\talice\n2\tbob\n3\tcarol\n",
		},
		{
			name:      "json",
			cfg:       Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON},
			createDDL: `CREATE TABLE cp_rb ENGINE = document`,
			copySQL:   `COPY cp_rb (_id, name) FROM STDIN (FORMAT text)`,
			payload:   "k1\talice\nk2\tbob\nk3\tcarol\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := startNativeTestServer(t, tc.cfg)
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()
			_ = c.nc.SetDeadline(time.Now().Add(10 * time.Second))

			if res := c.simpleQuery(tc.createDDL); res.err != nil {
				t.Fatalf("CREATE TABLE: %v", res.err)
			}
			if res := c.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
				t.Fatalf("BEGIN: %+v", res)
			}
			tag, pgErr, state := runCopyIn(t, c, tc.copySQL, []byte(tc.payload))
			if pgErr != nil || tag != "COPY 3" || state != 'T' {
				t.Fatalf("COPY: tag=%q err=%v state=%q", tag, pgErr, state)
			}
			if res := c.simpleQuery("ROLLBACK"); res.err != nil || res.state != 'I' {
				t.Fatalf("ROLLBACK: %+v", res)
			}
			if res := c.simpleQuery("SELECT COUNT(*) FROM cp_rb"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
				t.Fatalf("expected 0 rows after ROLLBACK, got %+v", res)
			}
		})
	}
}

func TestPGWire_CopyInTransaction_ReadOnlyFails25006(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cfg       Config
		createDDL string
		copySQL   string
	}{
		{
			name:      "row_text",
			cfg:       Config{DefaultEngine: "row"},
			createDDL: `CREATE TABLE cp_ro (id bigint NOT NULL PRIMARY KEY, name text NULL) ENGINE = row`,
			copySQL:   `COPY cp_ro FROM STDIN (FORMAT text)`,
		},
		{
			name:      "row_binary",
			cfg:       Config{DefaultEngine: "row"},
			createDDL: `CREATE TABLE cp_ro (id bigint NOT NULL PRIMARY KEY, name text NULL) ENGINE = row`,
			copySQL:   `COPY cp_ro FROM STDIN (FORMAT binary)`,
		},
		{
			name:      "json_text",
			cfg:       Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON},
			createDDL: `CREATE TABLE cp_ro ENGINE = document`,
			copySQL:   `COPY cp_ro (_id, name) FROM STDIN (FORMAT text)`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := startNativeTestServer(t, tc.cfg)
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()
			_ = c.nc.SetDeadline(time.Now().Add(10 * time.Second))

			if res := c.simpleQuery(tc.createDDL); res.err != nil {
				t.Fatalf("CREATE TABLE: %v", res.err)
			}
			if res := c.simpleQuery("BEGIN READ ONLY"); res.err != nil || res.state != 'T' {
				t.Fatalf("BEGIN READ ONLY: %+v", res)
			}
			res := c.simpleQuery(tc.copySQL)
			if res.err == nil || res.err.Code != SQLStateReadOnlySQLTransaction || res.state != 'E' {
				t.Fatalf("expected 25006 + 'E' on COPY in READ ONLY tx, got %+v", res)
			}
			// Subsequent COPY in failed tx ('E') fails with 25P02.
			res = c.simpleQuery(tc.copySQL)
			if res.err == nil || res.err.Code != SQLStateInFailedTxn || res.state != 'E' {
				t.Fatalf("expected 25P02 + 'E' on COPY in failed tx, got %+v", res)
			}
			if res := c.simpleQuery("ROLLBACK"); res.err != nil || res.state != 'I' {
				t.Fatalf("ROLLBACK: %+v", res)
			}
		})
	}
}

func TestPGWire_CopyInTransaction_ErrorsAndSavepointRecovery(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))

	if res := c.simpleQuery(`CREATE TABLE cp_err (id bigint NOT NULL PRIMARY KEY, name text NOT NULL) ENGINE = row`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO cp_err (id, name) VALUES (1, 'existing')`); res.err != nil {
		t.Fatalf("seed INSERT: %v", res.err)
	}

	if res := c.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: %+v", res)
	}
	if res := c.simpleQuery(`INSERT INTO cp_err (id, name) VALUES (2, 'pre_sp')`); res.err != nil || res.state != 'T' {
		t.Fatalf("pre_sp INSERT: %+v", res)
	}

	// 1. Duplicate key (23505) -> 'E' -> ROLLBACK TO SAVEPOINT recovers.
	if res := c.simpleQuery("SAVEPOINT sp_dup"); res.err != nil || res.state != 'T' {
		t.Fatalf("SAVEPOINT sp_dup: %+v", res)
	}
	_, pgErr, state := runCopyIn(t, c, "COPY cp_err FROM STDIN (FORMAT text)", []byte("10\tok\n1\tdup\n"))
	if pgErr == nil || pgErr.Code != SQLStateUniqueViolation || state != 'E' {
		t.Fatalf("expected 23505 + 'E' on duplicate key COPY, got err=%v state=%q", pgErr, state)
	}
	if res := c.simpleQuery("ROLLBACK TO SAVEPOINT sp_dup"); res.err != nil || res.state != 'T' {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp_dup: %+v", res)
	}

	// 2. Bad type (22P02) with pipelined trailing CopyData + CopyDone -> 'E' -> ROLLBACK TO SAVEPOINT recovers.
	if res := c.simpleQuery("SAVEPOINT sp_type"); res.err != nil || res.state != 'T' {
		t.Fatalf("SAVEPOINT sp_type: %+v", res)
	}
	_, pgErr, state = runCopyIn(t, c, "COPY cp_err FROM STDIN (FORMAT text)", []byte("not_a_number\tbad\n20\tafter_bad\n"))
	if pgErr == nil || pgErr.Code != SQLStateInvalidTextRepr || state != 'E' {
		t.Fatalf("expected 22P02 + 'E' on bad type COPY, got err=%v state=%q", pgErr, state)
	}
	if res := c.simpleQuery("ROLLBACK TO SAVEPOINT sp_type"); res.err != nil || res.state != 'T' {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp_type: %+v", res)
	}

	// 3. NOT NULL violation (23502) -> 'E' -> ROLLBACK TO SAVEPOINT recovers.
	if res := c.simpleQuery("SAVEPOINT sp_null"); res.err != nil || res.state != 'T' {
		t.Fatalf("SAVEPOINT sp_null: %+v", res)
	}
	_, pgErr, state = runCopyIn(t, c, "COPY cp_err FROM STDIN (FORMAT text)", []byte("30\t\\N\n"))
	if pgErr == nil || pgErr.Code != SQLStateNotNullViolation || state != 'E' {
		t.Fatalf("expected 23502 + 'E' on NOT NULL COPY, got err=%v state=%q", pgErr, state)
	}
	if res := c.simpleQuery("ROLLBACK TO SAVEPOINT sp_null"); res.err != nil || res.state != 'T' {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp_null: %+v", res)
	}

	// 4. Valid binary COPY after recovery succeeds and commits along with pre_sp row.
	binPayload := buildCopyBinaryIntTextPayload([]struct {
		id   int64
		name string
	}{
		{40, "bin_row_40"},
		{41, "bin_row_41"},
	})
	tag, pgErr, state := runCopyIn(t, c, "COPY cp_err FROM STDIN (FORMAT binary)", binPayload)
	if pgErr != nil || tag != "COPY 2" || state != 'T' {
		t.Fatalf("binary COPY in tx: tag=%q err=%v state=%q", tag, pgErr, state)
	}
	if res := c.simpleQuery("COMMIT"); res.err != nil || res.state != 'I' {
		t.Fatalf("COMMIT: %+v", res)
	}
	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_err"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "4" {
		t.Fatalf("expected 4 rows (existing + pre_sp + 2 binary rows), got %+v", res)
	}
}
