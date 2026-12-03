#!/usr/bin/env python3
"""SQL semantics and planner regression on a new, disposable PostgreSQL 17 cluster."""
import argparse
import concurrent.futures
import ctypes
import hashlib
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "tests"))
from support import Cluster, PGError, common_args, create_tables, fix_paths


def run(args):
    with Cluster(args, "regression") as cluster, cluster.connection() as db:
        q = db.query
        create_tables(db)

        def rows(sql, *args):
            return q(sql, *args)[2]

        def fails(sql, needle):
            try:
                q(sql)
            except PGError as error:
                assert needle.lower() in str(error).lower(), (sql, str(error))
            else:
                raise AssertionError(f"expected failure: {sql}")

        q(
            "INSERT INTO foreign_t VALUES (-2,-1,'\\x00ff'), (1,5,''), (2,5,'\\xffff'), (3,9,'a')"
        )
        assert rows(
            "SELECT id,bucket,encode(payload,'hex') FROM foreign_t ORDER BY id"
        ) == [
            (b"-2", b"-1", b"00ff"),
            (b"1", b"5", b""),
            (b"2", b"5", b"ffff"),
            (b"3", b"9", b"61"),
        ]
        for query, expected in [
            ("SELECT * FROM foreign_t WHERE id=2", "primary key lookup"),
            ("SELECT * FROM foreign_t WHERE id>=1 AND id<3", "primary B+tree range"),
            ("SELECT * FROM foreign_t WHERE bucket=5", "secondary (bucket,id)"),
            ("SELECT * FROM foreign_t", "full primary B+tree scan"),
        ]:
            assert expected in str(rows("EXPLAIN (COSTS OFF) " + query))
        assert rows(
            "SELECT id FROM foreign_t WHERE bucket=$1::bigint ORDER BY id", 5
        ) == [(b"1",), (b"2",)]
        assert rows("SELECT id FROM foreign_t WHERE 2<=id AND 2>=id") == [(b"2",)]
        assert (
            rows("SELECT id FROM foreign_t WHERE id > '9223372036854775807'::bigint")
            == []
        )
        assert (
            rows("SELECT id FROM foreign_t WHERE id < '-9223372036854775808'::bigint")
            == []
        )
        fails("INSERT INTO foreign_t VALUES (1,1,'dup')", "duplicate")
        fails("INSERT INTO foreign_t VALUES (4,NULL,'x')", "null")
        fails(
            "UPDATE foreign_t t SET bucket=10+COALESCE((SELECT SUM(x.bucket) FROM foreign_t x WHERE x.id<t.id),0)",
            "additional foreign-table",
        )
        fails(
            "UPDATE foreign_t SET bucket=bucket+1 FROM generate_series(1,2) s",
            "UPDATE FROM",
        )
        fails("DELETE FROM foreign_t USING generate_series(1,2) s", "DELETE USING")
        assert rows("SELECT bucket FROM foreign_t WHERE id=2") == [(b"5",)]
        # Non-inline STABLE functions execute a second SQL plan; their lookup
        # does not appear in the outer UPDATE RTEs. Never read our own UPDATE
        # before its statement has finished, even if the reference is hidden.
        q(
            "CREATE FUNCTION hidden_lookup(bigint) RETURNS bigint LANGUAGE SQL STABLE "
            "SET search_path=public AS 'SELECT bucket FROM foreign_t WHERE id=$1'"
        )
        fails(
            "UPDATE foreign_t SET bucket=CASE WHEN id=3 THEN hidden_lookup(id-1) ELSE 91 END WHERE id IN (2,3)",
            "nested TreeDB access",
        )
        assert rows(
            "SELECT id,bucket FROM foreign_t WHERE id IN (2,3) ORDER BY id"
        ) == [(b"2", b"5"), (b"3", b"9")]
        # Reverse direction: a VOLATILE function may begin a write while
        # the outer SELECT is already running, but before the target scan
        # has fetched any row. This must not expose a partial outer snapshot.
        q(
            "CREATE FUNCTION bump() RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$ "
            "BEGIN UPDATE foreign_t SET bucket=bucket+30 WHERE id=2; RETURN 2; END $$"
        )
        fails(
            "SELECT f.bucket FROM (SELECT bump() AS wanted OFFSET 0) s "
            "CROSS JOIN LATERAL (SELECT bucket FROM foreign_t WHERE id=s.wanted OFFSET 0) f",
            "nested TreeDB write",
        )
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"5"
        # No foreign-table entry in the outer SQL. Its STABLE helper must
        # not read a TreeDB write staged by the VOLATILE argument. Test
        # both an already-loaded and a fresh backend.
        stale_sql = "SELECT hidden_lookup(bump())"
        stale_error = "read snapshot predates staged writes"
        fails(stale_sql, stale_error)
        with cluster.connection() as fresh:
            try:
                fresh.query(stale_sql)
            except PGError as error:
                assert stale_error in str(error)
            else:
                raise AssertionError("fresh backend exposed a stale native read")
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"5"

        # Committed DB is not a fallback for an older snapshot: this older
        # snapshot would also have to include an earlier staged statement.
        q("BEGIN")
        q("UPDATE foreign_t SET bucket=6 WHERE id=2")
        assert db.scalar("SELECT hidden_lookup(2)") == b"6"
        fails(stale_sql, stale_error)
        q("ROLLBACK")
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"5"

        q(
            "CREATE FUNCTION fresh_after_write(boolean) RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$ "
            "DECLARE result bigint; BEGIN UPDATE foreign_t SET bucket=bucket+30 WHERE id=2 AND $1; "
            "SELECT bucket INTO result FROM foreign_t WHERE id=2; RETURN result; END $$"
        )
        q("BEGIN")
        assert db.scalar("SELECT fresh_after_write(true)") == b"35"
        q("ROLLBACK")
        # A nested writer that touched no physical row did not advance
        # the staged-write watermark, so the outer stable read is fine.
        q(
            "CREATE FUNCTION no_change() RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$ "
            "BEGIN UPDATE foreign_t SET bucket=bucket+30 WHERE id=2 AND false; RETURN 2; END $$"
        )
        assert db.scalar("SELECT hidden_lookup(no_change())") == b"5"
        q("BEGIN")
        assert db.scalar("SELECT bump()") == b"2"
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"35"
        q("ROLLBACK")
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"5"
        q("BEGIN")
        q("UPDATE foreign_t SET bucket=bucket+1 WHERE bucket=5")
        assert rows("SELECT id FROM foreign_t WHERE bucket=5") == []
        assert rows("SELECT id FROM foreign_t WHERE bucket=6 ORDER BY id") == [
            (b"1",),
            (b"2",),
        ]
        assert rows(
            "DELETE FROM foreign_t WHERE id=-2 RETURNING id,bucket,encode(payload,'hex')"
        ) == [(b"-2", b"-1", b"00ff")]
        q("ROLLBACK")
        assert rows("SELECT count(*) FROM foreign_t WHERE bucket=5") == [(b"2",)]
        assert rows("SELECT id FROM foreign_t WHERE id=-2") == [(b"-2",)]
        q("BEGIN")
        q("INSERT INTO foreign_t VALUES (42,10,'q')")
        q("SAVEPOINT inner_point")
        fails("UPDATE foreign_t SET bucket=12 WHERE id=42", "subtransaction")
        q("ROLLBACK TO inner_point")
        q("RELEASE inner_point")
        q("COMMIT")
        assert rows("SELECT id FROM foreign_t WHERE bucket=10") == [(b"42",)]
        for first in [True, False]:
            q("BEGIN")
            stmts = [
                "INSERT INTO foreign_t VALUES (90,2,'x')",
                "INSERT INTO heap_t VALUES (90,2,'x')",
            ]
            for s in stmts if first else stmts[::-1]:
                q(s)
            fails("COMMIT", "PostgreSQL XID")
            assert rows("SELECT id FROM heap_t WHERE id=90") == []
            assert rows("SELECT id FROM foreign_t WHERE id=90") == []
        # Both immediate statement failure and an initially-deferred local
        # constraint must prevent publication of a previously staged FDW row.
        q(
            "CREATE TABLE deferred_local (k integer UNIQUE DEFERRABLE INITIALLY DEFERRED)"
        )
        q("INSERT INTO deferred_local VALUES (1)")
        q("BEGIN")
        q("INSERT INTO foreign_t VALUES (91,7,'deferred')")
        q("INSERT INTO deferred_local VALUES (1)")
        fails("COMMIT", "duplicate key")
        assert db.scalar("SELECT count(*) FROM foreign_t WHERE id=91") == b"0"
        assert db.scalar("SELECT count(*) FROM deferred_local") == b"1"
        q("BEGIN")
        q("INSERT INTO foreign_t VALUES (92,7,'statement')")
        fails("SELECT 1/0", "division by zero")
        assert q("COMMIT")[0] == "ROLLBACK"
        assert db.scalar("SELECT count(*) FROM foreign_t WHERE id=92") == b"0"
        fails(
            "WITH w AS (INSERT INTO foreign_t VALUES (93,7,'cte') RETURNING id,bucket,payload) "
            "INSERT INTO heap_t SELECT * FROM w",
            "PostgreSQL XID",
        )
        assert db.scalar("SELECT count(*) FROM heap_t WHERE id=93") == b"0"
        assert db.scalar("SELECT count(*) FROM foreign_t WHERE id=93") == b"0"
        # Exercise the v1 maximum itself, not just a small example. Refusing
        # an oversized replacement must not alter the previous payload/index.
        q("INSERT INTO foreign_t VALUES (77,11,decode(repeat('f0',1048576),'hex'))")
        digest = hashlib.md5(b"\xf0" * 1048576).hexdigest().encode("ascii")
        assert db.scalar("SELECT md5(payload) FROM foreign_t WHERE bucket=11") == digest
        fails(
            "UPDATE foreign_t SET bucket=12,payload=decode(repeat('f1',1048577),'hex') WHERE id=77",
            "exceeds 1048576",
        )
        assert db.scalar("SELECT md5(payload) FROM foreign_t WHERE bucket=11") == digest
        assert db.scalar("SELECT count(*) FROM foreign_t WHERE bucket=12") == b"0"
        q("DELETE FROM foreign_t WHERE id=77")
        # COPY FROM uses a different PostgreSQL FDW insert hook from INSERT.
        # Start with a read-only FDW transaction, then prove COPY upgraded it.
        copy_path = cluster.work / "copy.tsv"
        copy_path.write_text("779\t22\tcopy-body\n")
        copy_file = str(copy_path).replace("'", "''")
        q("BEGIN")
        assert db.scalar("SELECT count(*) FROM foreign_t WHERE id=779") == b"0"
        q(f"COPY foreign_t FROM '{copy_file}'")
        q("COMMIT")
        assert (
            db.scalar("SELECT convert_from(payload,'UTF8') FROM foreign_t WHERE id=779")
            == b"copy-body"
        )
        q(
            "CREATE FOREIGN TABLE copy_other (id bigint,bucket bigint,payload bytea) SERVER s OPTIONS (store 'copy_other')"
        )
        q("BEGIN")
        q("INSERT INTO foreign_t VALUES (780,22,'before copy')")
        fails(f"COPY copy_other FROM '{copy_file}'", "only one TreeDB store")
        q("ROLLBACK")
        assert db.scalar("SELECT count(*) FROM foreign_t WHERE id=780") == b"0"
        assert db.scalar("SELECT count(*) FROM copy_other") == b"0"
        q("DELETE FROM foreign_t WHERE id=779")
        q(
            "CREATE TABLE copy_parent (id bigint,bucket bigint,payload bytea) PARTITION BY RANGE (id)"
        )
        q(
            "CREATE FOREIGN TABLE copy_partition PARTITION OF copy_parent FOR VALUES FROM (0) TO (10) SERVER s OPTIONS (store 'route_child')"
        )
        fails("INSERT INTO copy_parent VALUES (1,2,'x')", "partition routing")
        assert db.scalar("SELECT count(*) FROM copy_partition") == b"0"

        q("BEGIN READ ONLY")
        fails("INSERT INTO foreign_t VALUES (99,1,'x')", "read-only")
        q("ROLLBACK")
        q("BEGIN")
        q("UPDATE foreign_t SET bucket=16 WHERE id=42")
        with cluster.connection() as other, concurrent.futures.ThreadPoolExecutor(
            1
        ) as pool:
            future = pool.submit(
                other.scalar, "SELECT bucket FROM foreign_t WHERE id=42"
            )
            time.sleep(0.15)
            assert not future.done(), "second backend should wait for store ownership"
            q("COMMIT")
            assert future.result(timeout=10) == b"16"
        assert rows("SELECT count(*) FROM foreign_t WHERE bucket=10") == [(b"0",)]
        fails("UPDATE foreign_t SET id=43 WHERE id=42", "primary key")
        # A read acquires the same owner lease as a writer. Opening the native
        # writer lazily must not admit a second backend between those phases.
        q("BEGIN")
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=42") == b"16"
        with cluster.connection() as other, concurrent.futures.ThreadPoolExecutor(
            1
        ) as pool:
            future = pool.submit(
                other.query, "UPDATE foreign_t SET bucket=bucket+1 WHERE id=42"
            )
            time.sleep(0.15)
            assert not future.done(), "first read must hold the store lease"
            assert db.scalar("SELECT bucket FROM foreign_t WHERE id=42") == b"16"
            q("UPDATE foreign_t SET bucket=19 WHERE id=42")
            assert db.scalar("SELECT bucket FROM foreign_t WHERE id=42") == b"19"
            assert db.scalar("SELECT id FROM foreign_t WHERE bucket=19") == b"42"
            q("COMMIT")
            assert future.result(timeout=10)[1] == 1
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=42") == b"20"
        q("UPDATE foreign_t SET bucket=16 WHERE id=42")
        # Force repeated execution of a parameterized point scan with a miss
        # between hits; per-scan done and buffer hints must not persist wrongly.
        rescan = """SELECT want, f.bucket FROM (VALUES(1::bigint),(42),(99),(-2)) k(want)
                LEFT JOIN LATERAL (
                  SELECT bucket FROM foreign_t WHERE id=k.want OFFSET 0
                ) f ON true ORDER BY want"""
        assert "primary key lookup" in str(rows("EXPLAIN (COSTS OFF) " + rescan))
        assert rows(rescan) == [
            (b"-2", b"-1"),
            (b"1", b"5"),
            (b"42", b"16"),
            (b"99", None),
        ]
        # An already-open plain SELECT iterator keeps its committed view
        # across a local upgrade; an ordinary fresh read sees staged writes.
        q("BEGIN")
        q(
            "DECLARE stable_rows NO SCROLL CURSOR FOR SELECT id,bucket FROM foreign_t WHERE id>=1 AND id<=3"
        )
        assert rows("FETCH NEXT FROM stable_rows") == [(b"1", b"5")]
        q("UPDATE foreign_t SET bucket=707 WHERE id=2")
        assert rows("FETCH NEXT FROM stable_rows") == [(b"2", b"5")]
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"707"
        q("ROLLBACK")
        # Unfetched cursors must keep their declaration-time cut too.
        for predicate in ("id=2", "bucket=5 AND id<=2"):
            q("BEGIN")
            q(
                "DECLARE delayed CURSOR FOR SELECT bucket FROM foreign_t WHERE "
                + predicate
            )
            q("UPDATE foreign_t SET bucket=707 WHERE id=2")
            assert (b"5",) in rows("FETCH ALL FROM delayed")
            assert rows("FETCH ALL FROM delayed") == []
            assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"707"
            q("ROLLBACK")
        # PostgreSQL materializes a WITH HOLD cursor on COMMIT while the
        # underlying TreeDB lease is still owned by this transaction.
        q("BEGIN")
        q("DECLARE held CURSOR WITH HOLD FOR SELECT bucket FROM foreign_t WHERE id=2")
        q("UPDATE foreign_t SET bucket=707 WHERE id=2")
        q("COMMIT")
        assert rows("FETCH ALL FROM held") == [(b"5",)]
        q("CLOSE held")
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"707"
        q("UPDATE foreign_t SET bucket=5 WHERE id=2")
        # A cursor declared with staged data cannot silently read a different
        # private cut. Closing one still lets the same transaction write.
        q("BEGIN")
        q("UPDATE foreign_t SET bucket=707 WHERE id=2")
        q("DECLARE staged CURSOR FOR SELECT bucket FROM foreign_t WHERE id=2")
        fails("UPDATE foreign_t SET bucket=708 WHERE id=2", "close the TreeDB cursor")
        q("ROLLBACK")
        q("BEGIN")
        q("UPDATE foreign_t SET bucket=707 WHERE id=2")
        q("DECLARE staged CURSOR FOR SELECT bucket FROM foreign_t WHERE id=2")
        assert rows("FETCH ALL FROM staged") == [(b"707",)]
        q("CLOSE staged")
        q("UPDATE foreign_t SET bucket=708 WHERE id=2")
        assert db.scalar("SELECT bucket FROM foreign_t WHERE id=2") == b"708"
        q("ROLLBACK")
        q(
            "CREATE FOREIGN TABLE dedicated (id bigint,bucket bigint,payload bytea) SERVER s OPTIONS (store 'bench',ownership 'session')"
        )
        with cluster.connection() as dedicated:
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"16"
            dedicated.query("BEGIN")
            dedicated.query("UPDATE dedicated SET bucket=18 WHERE id=42")
            dedicated.query("ROLLBACK")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"16"
            dedicated.query("UPDATE dedicated SET bucket=20 WHERE id=42")
            fails("SELECT * FROM foreign_t WHERE id=42", "incompatible ownership")
            fails("SELECT * FROM dedicated WHERE id=42", "incompatible ownership")
            # Pool cleanup can remove SQL-level advisory locks but cannot drop
            # the native process file lock. Check the promised retryable code.
            dedicated.query("DISCARD ALL")
            # Nested DO/EXCEPTION would itself open a subtransaction. Read
            # the server SQLSTATE directly through libpq's verbose errors.
            db.pq.PQsetErrorVerbosity.argtypes = [ctypes.c_void_p, ctypes.c_int]
            db.pq.PQsetErrorVerbosity.restype = ctypes.c_int
            db.pq.PQsetErrorVerbosity(db.raw, 2)
            fails("SELECT * FROM foreign_t WHERE id=42", "55P03")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"20"
            # Session-mode read-only cgo elision safety checks:
            # 1) Standalone autocommit point & range SELECTs (elided fast path)
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"20"
            assert dedicated.query(
                "SELECT id, bucket FROM dedicated WHERE id>=1 AND id<=3 ORDER BY id"
            )[2] == [(b"1", b"5"), (b"2", b"5"), (b"3", b"9")]
            # 2) Mid-scan error on standalone autocommit range scan must clean up native cursor
            try:
                dedicated.query("SELECT 1 / (id - 2) FROM dedicated WHERE id>=1 AND id<=3")
            except PGError as err:
                assert "division by zero" in str(err).lower(), str(err)
            else:
                raise AssertionError("expected division by zero during standalone range scan")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"20"
            # 3) Explicit transaction block (IsTransactionBlock) + staged read-your-own-writes
            dedicated.query("BEGIN")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"20"
            dedicated.query("UPDATE dedicated SET bucket=25 WHERE id=42")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"25"
            assert dedicated.query("SELECT id FROM dedicated WHERE bucket=25")[2] == [(b"42",)]
            # 4) SAVEPOINT inside dedicated session transaction must still reject
            dedicated.query("SAVEPOINT sp_sess")
            try:
                dedicated.query("SELECT bucket FROM dedicated WHERE id=42")
            except PGError as err:
                assert "subtransaction" in str(err).lower(), str(err)
            else:
                raise AssertionError("dedicated session allowed read inside SAVEPOINT")
            dedicated.query("ROLLBACK TO sp_sess")
            dedicated.query("RELEASE sp_sess")
            # 5) Open DECLARE CURSOR and WITH HOLD cursor in dedicated session
            dedicated.query("DECLARE sess_cur CURSOR FOR SELECT bucket FROM dedicated WHERE id=42")
            assert dedicated.query("FETCH ALL FROM sess_cur")[2] == [(b"25",)]
            dedicated.query("CLOSE sess_cur")
            dedicated.query("ROLLBACK")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"20"
            dedicated.query("BEGIN")
            dedicated.query("DECLARE sess_hold CURSOR WITH HOLD FOR SELECT bucket FROM dedicated WHERE id=42")
            dedicated.query("UPDATE dedicated SET bucket=26 WHERE id=42")
            dedicated.query("COMMIT")
            assert dedicated.query("FETCH ALL FROM sess_hold")[2] == [(b"20",)]
            dedicated.query("CLOSE sess_hold")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"26"
            # 6) Modifying CTE in dedicated session
            assert dedicated.query(
                "WITH u AS (UPDATE dedicated SET bucket=20 WHERE id=42 RETURNING id, bucket) SELECT * FROM u"
            )[2] == [(b"42", b"20")]
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"20"
            # 7) Trigger on dedicated session table
            dedicated.query(
                "CREATE FUNCTION sess_trig_fn() RETURNS trigger LANGUAGE plpgsql AS $$ "
                "BEGIN NEW.bucket := NEW.bucket + 1; RETURN NEW; END $$"
            )
            dedicated.query(
                "CREATE TRIGGER sess_trig BEFORE UPDATE ON dedicated FOR EACH ROW EXECUTE FUNCTION sess_trig_fn()"
            )
            dedicated.query("BEGIN")
            dedicated.query("UPDATE dedicated SET bucket=30 WHERE id=42")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"31"
            dedicated.query("ROLLBACK")
            dedicated.query("DROP TRIGGER sess_trig ON dedicated")
            dedicated.query("DROP FUNCTION sess_trig_fn()")
            assert dedicated.scalar("SELECT bucket FROM dedicated WHERE id=42") == b"20"
            # 8) Opt-in no-op FFI probe sanity, determinism, privilege & bounds enforcement
            assert dedicated.scalar("SELECT octet_length(treedb_fdw_ffi_probe(42, 128))") == b"128"
            assert dedicated.scalar("SELECT octet_length(treedb_fdw_ffi_probe(0, 0))") == b"0"
            assert dedicated.scalar("SELECT treedb_fdw_ffi_probe(42, 4096) = treedb_fdw_ffi_probe(42, 4096)") == b"t"
            assert dedicated.scalar(
                "SELECT has_function_privilege('public', 'treedb_fdw_ffi_probe(bigint, integer)', 'EXECUTE')"
            ) == b"f"
            try:
                dedicated.query("SELECT treedb_fdw_ffi_probe(1, -1)")
            except PGError as err:
                assert "payload_bytes" in str(err).lower(), str(err)
            else:
                raise AssertionError("ffi_probe accepted negative payload_bytes")
            try:
                dedicated.query("SELECT treedb_fdw_ffi_probe(1, 1048577)")
            except PGError as err:
                assert "payload_bytes" in str(err).lower(), str(err)
            else:
                raise AssertionError("ffi_probe accepted oversized payload_bytes")
        # Wait only for backend exit; libpq close is asynchronous relative to postmaster.
        for _ in range(100):
            try:
                assert db.scalar("SELECT bucket FROM foreign_t WHERE id=42") == b"20"
                break
            except PGError as err:
                if "55P03" not in str(err):
                    raise
                time.sleep(0.02)
        else:
            raise AssertionError("session owner did not release on disconnect")
        q(
            "CREATE FOREIGN TABLE proof (id bigint,bucket bigint,payload bytea) SERVER s OPTIONS (store 'proof')"
        )
        q(
            "INSERT INTO proof SELECT i,i%128,decode(md5(i::text),'hex') FROM generate_series(0,4095) i"
        )
        evidence = {}
        for predicate, fetched, returned in [
            ("id=256", 1, 1),
            ("id>=256 AND id<272", 16, 16),
            ("bucket=7", 32, 32),
            ("id%128=7", 4096, 32),
        ]:
            plan = json.loads(
                db.scalar(
                    "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) SELECT id,bucket,payload FROM proof WHERE "
                    + predicate
                )
            )[0]["Plan"]
            assert (
                plan["TreeDB rows fetched"] == fetched
                and plan["Actual Rows"] == returned
            ), plan
            evidence[predicate] = {
                "path": plan["TreeDB access"],
                "native_rows": fetched,
                "returned": returned,
            }
        (args.output / "pushdown.json").write_text(
            json.dumps(evidence, indent=2) + "\n"
        )
        print(
            "PASS: indexed SQL, binary rows, filtering, range endpoints, primary uniqueness,"
            " read-your-writes, atomic rollback, nested rejection, mixed writes in both orders,"
            " and two-backend transaction handoff."
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    common_args(p)
    args = p.parse_args()
    fix_paths(args)
    run(args)
