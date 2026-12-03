#!/usr/bin/env python3
"""SQL semantics and planner regression on a new, disposable PostgreSQL 17 cluster."""
import argparse
import concurrent.futures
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
        # Wait only for backend exit; libpq close is asynchronous relative to postmaster.
        for _ in range(100):
            try:
                assert db.scalar("SELECT bucket FROM foreign_t WHERE id=42") == b"20"
                break
            except PGError as err:
                if "incompatible ownership" not in str(err):
                    raise
                time.sleep(0.02)
        else:
            raise AssertionError("session owner did not release on disconnect")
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
