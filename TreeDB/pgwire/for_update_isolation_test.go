package pgwire

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

type forUpdateTableVariant struct {
	name      string
	createSQL string
	insertRow func(id int, status string, val int) string
	idPred    func(id int) string
	idStr     func(id int) string
}

func forUpdateTableVariants() []forUpdateTableVariant {
	return []forUpdateTableVariant{
		{
			name:      "json",
			createSQL: `CREATE TABLE jobs WITH (document_format = 'json')`,
			insertRow: func(id int, status string, val int) string {
				return fmt.Sprintf(`INSERT INTO jobs (_id, id, status, val) VALUES ('%d', %d, '%s', %d)`, id, id, status, val)
			},
			idPred: func(id int) string {
				return fmt.Sprintf(`_id = '%d'`, id)
			},
			idStr: func(id int) string {
				return fmt.Sprintf("%d", id)
			},
		},
		{
			name:      "row",
			createSQL: `CREATE TABLE jobs (id BIGINT PRIMARY KEY, status TEXT, val BIGINT) ENGINE=row`,
			insertRow: func(id int, status string, val int) string {
				return fmt.Sprintf(`INSERT INTO jobs (id, status, val) VALUES (%d, '%s', %d)`, id, status, val)
			},
			idPred: func(id int) string {
				return fmt.Sprintf(`id = %d`, id)
			},
			idStr: func(id int) string {
				return fmt.Sprintf("%d", id)
			},
		},
	}
}

func TestPGWire_ForUpdate_NowaitAndRelease(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
				v.insertRow(2, "pending", 20),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			// Outside a transaction, SELECT ... FOR UPDATE is a valid autocommit no-op.
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("autocommit FOR UPDATE failed: %v", res.err)
			} else if len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
				t.Fatalf("autocommit FOR UPDATE rows = %v, want [[1]]", res.rows)
			}

			// S1 locks row 1 FOR UPDATE; S2 attempts FOR UPDATE NOWAIT -> 55P03.
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}

			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err == nil || res.err.Code != SQLStateLockNotAvailable {
				t.Fatalf("s2 FOR UPDATE NOWAIT: got err=%v, want SQLSTATE %s", res.err, SQLStateLockNotAvailable)
			}
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK: %v", res.err)
			}

			// Lock on row 1 does not block locking row 2.
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN(2): %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(2))); res.err != nil {
				t.Fatalf("s2 FOR UPDATE NOWAIT row 2: %v", res.err)
			}
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK(2): %v", res.err)
			}

			// Release S1 via COMMIT -> S2 can now acquire FOR UPDATE NOWAIT on row 1.
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN(3): %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s2 FOR UPDATE NOWAIT after COMMIT: %v", res.err)
			}
			// Release S2 via ROLLBACK -> S1 can immediately acquire again.
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK(3): %v", res.err)
			}
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN(2): %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE OF jobs NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE OF jobs NOWAIT after ROLLBACK: %v", res.err)
			}
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT(2): %v", res.err)
			}
		})
	}
}

func TestPGWire_ForUpdate_SkipLockedJobQueue(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()
			s3 := dialPG(t, "tcp", env.addr, false)
			defer s3.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 100),
				v.insertRow(2, "pending", 200),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			claimSQL := `SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`

			// Worker 1 claims job 1.
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			res1 := s1.simpleQuery(claimSQL)
			if res1.err != nil {
				t.Fatalf("s1 claim: %v", res1.err)
			}
			if len(res1.rows) != 1 || string(res1.rows[0][0]) != v.idStr(1) {
				t.Fatalf("s1 claimed %v, want job 1", res1.rows)
			}

			// Worker 2 skips locked job 1 and claims job 2.
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			res2 := s2.simpleQuery(claimSQL)
			if res2.err != nil {
				t.Fatalf("s2 claim: %v", res2.err)
			}
			if len(res2.rows) != 1 || string(res2.rows[0][0]) != v.idStr(2) {
				t.Fatalf("s2 claimed %v, want job 2", res2.rows)
			}

			// Worker 3 sees all matching rows locked and receives 0 rows.
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN: %v", res.err)
			}
			res3 := s3.simpleQuery(claimSQL)
			if res3.err != nil {
				t.Fatalf("s3 claim: %v", res3.err)
			}
			if len(res3.rows) != 0 {
				t.Fatalf("s3 claimed %v, want 0 rows", res3.rows)
			}

			// Worker 1 rolls back -> Worker 3 can now claim job 1.
			if res := s1.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s1 ROLLBACK: %v", res.err)
			}
			res3b := s3.simpleQuery(claimSQL)
			if res3b.err != nil {
				t.Fatalf("s3 claim after s1 rollback: %v", res3b.err)
			}
			if len(res3b.rows) != 1 || string(res3b.rows[0][0]) != v.idStr(1) {
				t.Fatalf("s3 claimed %v after rollback, want job 1", res3b.rows)
			}

			_ = s2.simpleQuery(`COMMIT`)
			_ = s3.simpleQuery(`COMMIT`)
		})
	}
}

func TestPGWire_ForShare_CompatibilityAndConflict(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()
			s3 := dialPG(t, "tcp", env.addr, false)
			defer s3.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "active", 42),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			// S1 acquires FOR SHARE.
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR SHARE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR SHARE: %v", res.err)
			}

			// S2 also acquires FOR KEY SHARE NOWAIT concurrently -> must succeed.
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR KEY SHARE NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s2 FOR KEY SHARE NOWAIT: %v", res.err)
			}

			// S3 attempts FOR UPDATE NOWAIT and FOR NO KEY UPDATE NOWAIT -> must fail with 55P03.
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN: %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err == nil || res.err.Code != SQLStateLockNotAvailable {
				t.Fatalf("s3 FOR UPDATE NOWAIT: got err=%v, want %s", res.err, SQLStateLockNotAvailable)
			}
			if res := s3.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s3 ROLLBACK: %v", res.err)
			}

			// S1 commits; S2 still holds shared lock -> S3 FOR NO KEY UPDATE NOWAIT still fails with 55P03.
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN(2): %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR NO KEY UPDATE NOWAIT`, v.idPred(1))); res.err == nil || res.err.Code != SQLStateLockNotAvailable {
				t.Fatalf("s3 FOR NO KEY UPDATE NOWAIT while S2 holds share: got err=%v, want %s", res.err, SQLStateLockNotAvailable)
			}
			if res := s3.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s3 ROLLBACK(2): %v", res.err)
			}

			// S2 rolls back -> S3 can now acquire FOR UPDATE NOWAIT.
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK: %v", res.err)
			}
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN(3): %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s3 FOR UPDATE NOWAIT after all share holders released: %v", res.err)
			}
			if res := s3.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s3 COMMIT: %v", res.err)
			}
		})
	}
}

func TestPGWire_ForUpdate_ReadOnlyTransactionRejected(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := c.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			for _, clause := range []string{"FOR UPDATE", "FOR NO KEY UPDATE", "FOR SHARE", "FOR KEY SHARE"} {
				if res := c.simpleQuery(`BEGIN READ ONLY`); res.err != nil {
					t.Fatalf("BEGIN READ ONLY: %v", res.err)
				}
				res := c.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s %s`, v.idPred(1), clause))
				if res.err == nil || res.err.Code != SQLStateReadOnlySQLTransaction {
					t.Fatalf("BEGIN READ ONLY + %s: got err=%v, want SQLSTATE %s", clause, res.err, SQLStateReadOnlySQLTransaction)
				}
				if res := c.simpleQuery(`ROLLBACK`); res.err != nil {
					t.Fatalf("ROLLBACK after %s: %v", clause, res.err)
				}
			}
		})
	}
}

func TestPGWire_ForUpdate_BlockingWaitAndConflict(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name+"/unblocks_on_rollback", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1)))
			}()

			// S2 must remain blocked while S1 holds the lock.
			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			// S1 rolls back -> S2 unblocks and acquires the lock cleanly.
			if res := s1.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s1 ROLLBACK: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 FOR UPDATE after s1 rollback: %v", res.err)
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != v.idStr(1) {
					t.Fatalf("s2 rows = %v, want job 1", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 rollback")
			}
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
		})

		t.Run(v.name+"/conflict_on_commit_update", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 99 WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1)))
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			// S1 commits the update -> S2 wakes up and detects serialization conflict (40001).
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err == nil {
					t.Fatalf("s2 FOR UPDATE after concurrent update commit: expected 40001 conflict, got nil")
				}
				msg := strings.ToLower(res.err.Message)
				if res.err.Code != SQLStateSerializationFailure && !strings.Contains(msg, "conflict") {
					t.Fatalf("s2 FOR UPDATE after concurrent update commit: got err=%v, want SQLSTATE %s", res.err, SQLStateSerializationFailure)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}
			_ = s2.simpleQuery(`ROLLBACK`)
		})
	}
}
