#!/usr/bin/env python3
"""Real PostgreSQL 17 read and COPY paths across FDW batch boundaries."""
import argparse
import hashlib
import json

from bench_compare import Binary, I64
from support import Cluster, PGError, common_args, create_tables, fix_paths


KINDS = (0, 1, 127, 128, 487, 488, 489, 500, 1024, 4096)
IDS = tuple(range(-263, 776))  # enough for several small native batches
BIG_ID = 63


def payload(k):
    width = (1 << 20) if k == BIG_ID else KINDS[k % len(KINDS)]
    return hashlib.shake_256(I64.pack(k)).digest(width)


def row(k, bucket=None, value=None):
    return (
        str(k).encode(),
        str(k % 19 if bucket is None else bucket).encode(),
        hashlib.md5(payload(k) if value is None else value).hexdigest().encode(),
    )


def test(a):
    with Cluster(a, "batch-validate") as c:
        with c.connection() as db:
            create_tables(db, native=False, foreign=True, ownership=a.ownership)
            Binary(db).copy("foreign_t", IDS, 19, payload)
            q = db.query

            def rows(pred):
                return q("SELECT id,bucket,md5(payload) FROM foreign_t " + pred)[2]

            def verify_groups(keys, bucket):
                assert rows(f"WHERE bucket={bucket} ORDER BY id") == [
                    row(k) for k in keys if k % 19 == bucket
                ]

            def plan(pred, cols="id,bucket,payload"):
                return json.loads(
                    db.scalar(
                        "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
                        f"SELECT {cols} FROM foreign_t " + pred
                    )
                )[0]["Plan"]

            assert rows("ORDER BY id") == [row(k) for k in IDS]
            assert rows("ORDER BY id DESC") == [row(k) for k in reversed(IDS)]
            for b in (0, 6, 17, 18):
                verify_groups(IDS, b)
            assert rows("WHERE id>=60 AND id<320 ORDER BY id") == [
                row(k) for k in range(60, 320)
            ]
            assert rows("WHERE id=63") == [row(63)]
            # The potentially multi-batch paths are still demanded one slot at a time.
            assert rows("WHERE id>=59 AND id<234 ORDER BY id LIMIT 1") == [row(59)]
            assert rows("WHERE id>=59 AND id<234 ORDER BY id LIMIT 5") == [
                row(k) for k in range(59, 64)
            ]
            assert rows("WHERE bucket=6 ORDER BY id LIMIT 1") == [
                row(next(k for k in IDS if k % 19 == 6))
            ]
            # Modifying scans spool old rows, including the giant row, before
            # opening any subsequent update snapshot.
            q("BEGIN")
            assert q("UPDATE foreign_t SET bucket=100 WHERE id>=59 AND id<74")[1] == 15
            assert rows("WHERE bucket=100 ORDER BY id") == [
                row(k, 100) for k in range(59, 74)
            ]
            assert q("DELETE FROM foreign_t WHERE bucket=100")[1] == 15
            assert rows("WHERE bucket=100") == []
            q("ROLLBACK")
            # Virtual bytea slots crossing arena refills cannot mutate earlier
            # tuples stored by a sort or inside a materialized cursor.
            q("BEGIN")
            q(
                "DECLARE snap CURSOR WITH HOLD FOR SELECT id,bucket,md5(payload) FROM foreign_t WHERE id>=58 AND id<76 ORDER BY id"
            )
            assert q("FETCH FORWARD 7 FROM snap")[2] == [row(k) for k in range(58, 65)]
            q("UPDATE foreign_t SET bucket=111 WHERE id>=58 AND id<76")
            q("COMMIT")
            assert q("FETCH ALL FROM snap")[2] == [row(k) for k in range(65, 76)]
            q("CLOSE snap")
            q("UPDATE foreign_t SET bucket=(id % 19) WHERE id>=58 AND id<76")

            # Parameterized lateral scan must not reuse a previous batch
            # when the executor binds a new, possibly empty, interval.
            got = q(
                """
                SELECT n, f.id, md5(f.payload) FROM (VALUES (-10),(59),(10000),(513)) p(n)
                LEFT JOIN LATERAL (
                    SELECT id,payload FROM foreign_t
                    WHERE id >= p.n AND id < p.n+15 LIMIT 100
                ) f ON TRUE ORDER BY n,f.id
            """
            )[2]
            wanted = [
                (str(n).encode(), str(k).encode(), row(k)[2])
                for n in (-10, 59, 513)
                for k in range(n, n + 15)
            ]
            wanted.append((b"10000", None, None))
            assert got == wanted

            # Exercise the ordinary INSERT callback (COPY's outer buffering
            # is a different PostgreSQL executor path).
            q("BEGIN")
            q(
                "INSERT INTO foreign_t SELECT i,i%19,decode(md5(i::text),'hex') "
                "FROM generate_series(3000,3400) g(i)"
            )
            assert db.scalar("SELECT count(*) FROM foreign_t WHERE id>=3000") == b"401"
            q("ROLLBACK")
            assert db.scalar("SELECT count(*) FROM foreign_t WHERE id>=3000") == b"0"
            try:
                q(
                    "INSERT INTO foreign_t SELECT CASE WHEN i=3400 THEN 3001 ELSE i END,"
                    "i%19,decode(md5(i::text),'hex') FROM generate_series(3000,3400) g(i)"
                )
            except PGError as failure:
                assert "duplicate" in str(failure).lower()
            else:
                raise AssertionError("INSERT allowed late cross-batch duplicate")
            assert db.scalar("SELECT count(*) FROM foreign_t WHERE id>=3000") == b"0"

            # COPY and ordinary INSERT can see their staged effects before COMMIT;
            # ROLLBACK must drop every native primary and secondary.
            q("BEGIN")
            Binary(db).copy("foreign_t", tuple(range(2000, 2401)), 19, payload)
            assert db.scalar("SELECT count(*) FROM foreign_t WHERE id>=2000") == b"401"
            assert (
                db.scalar("SELECT count(*) FROM foreign_t WHERE bucket=5 AND id>=2000")
                == b"22"
            )
            q("ROLLBACK")
            assert db.scalar("SELECT count(*) FROM foreign_t WHERE id>=2000") == b"0"
            q(
                """CREATE FUNCTION batch_change() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN NEW.bucket := NEW.bucket + 10; RETURN NEW; END $$"""
            )
            q(
                "CREATE TRIGGER batch_trig BEFORE INSERT ON foreign_t FOR EACH ROW EXECUTE FUNCTION batch_change()"
            )
            q("BEGIN")
            assert q(
                "INSERT INTO foreign_t VALUES (4000,1,'a'),(4001,1,'b') RETURNING id,bucket"
            )[2] == [(b"4000", b"11"), (b"4001", b"11")]
            Binary(db).copy("foreign_t", [4010, 4011], 19, payload)
            assert rows("WHERE id>=4010 ORDER BY id") == [
                row(k, k % 19 + 10) for k in (4010, 4011)
            ]
            q("ROLLBACK")
            q("DROP TRIGGER batch_trig ON foreign_t")
            evidence = {
                name: plan(pred)
                for name, pred in (
                    ("point", "WHERE id=100"),
                    ("range", "WHERE id>=100 AND id<600 ORDER BY id"),
                    ("secondary", "WHERE bucket=6 ORDER BY id"),
                    ("early_stop", "WHERE id>=60 ORDER BY id LIMIT 1"),
                    ("descending", "WHERE id>=100 AND id<600 ORDER BY id DESC"),
                )
            }

            q("SET plan_cache_mode=force_generic_plan")
            q(
                """PREPARE composite(bigint,bigint,bigint) AS
                 SELECT id,bucket,md5(payload) FROM foreign_t
                 WHERE bucket=$1 AND id >= $2 AND id < $3 ORDER BY id DESC"""
            )
            assert q("EXECUTE composite(6,120,143)")[2] == [row(139), row(120)]
            composite = json.loads(
                db.scalar(
                    "EXPLAIN (ANALYZE,COSTS OFF,TIMING OFF,FORMAT JSON) EXECUTE composite(6,120,143)"
                )
            )[0]["Plan"]
            if composite["Node Type"] == "Sort":
                composite = composite["Plans"][0]
            assert composite["TreeDB secondary id bounds"] == "applied", composite
            assert composite["TreeDB native rows packed"] == 2, composite
            assert q("EXECUTE composite(6,120,NULL)")[2] == []
            assert q("EXECUTE composite(6,143,120)")[2] == []
            evidence["bounded secondary"] = composite
            evidence["projection"] = plan(
                "WHERE id>=60 AND id<74 ORDER BY id", "id,bucket"
            )
            evidence["payload qual"] = plan(
                "WHERE id>=60 AND id<74 AND octet_length(payload)>0 ORDER BY id", "id"
            )
            evidence["whole row"] = plan(
                "WHERE id>=60 AND id<74 ORDER BY id", "foreign_t"
            )
            evidence["secondary descending"] = plan(
                "WHERE bucket>=3 AND bucket<9 ORDER BY bucket DESC,id DESC"
            )
            evidence["secondary mixed order"] = plan(
                "WHERE bucket>=3 AND bucket<9 ORDER BY bucket DESC,id ASC"
            )
            assert evidence["point"].get("TreeDB native batch calls") is None, evidence[
                "point"
            ]
            for name in ("range", "descending"):
                record = evidence[name]
                assert record["Node Type"] == "Foreign Scan", record
                assert (
                    record["TreeDB rows fetched"]
                    == record["TreeDB native rows packed"]
                    == 500
                ), record
                assert 0 < record["TreeDB native batch calls"] < 100, record
            early = evidence["early_stop"]["Plans"][0]
            assert early["Node Type"] == "Foreign Scan", evidence["early_stop"]
            assert (
                early["TreeDB native batch calls"]
                == early["TreeDB native rows packed"]
                == 1
            ), early
            projection = evidence["projection"]
            assert projection["TreeDB payload"] == "not requested", projection
            for name in ("payload qual", "whole row"):
                assert (
                    evidence[name].get("TreeDB payload") != "not requested"
                ), evidence[name]
            assert evidence["secondary descending"]["Node Type"] == "Foreign Scan"
            assert evidence["secondary mixed order"]["Node Type"] in (
                "Sort",
                "Incremental Sort",
            )
            assert rows(
                "WHERE bucket>=3 AND bucket<9 ORDER BY bucket DESC,id DESC"
            ) == [
                row(k)
                for k in sorted(
                    (k for k in IDS if 3 <= k % 19 < 9),
                    key=lambda k: (k % 19, k),
                    reverse=True,
                )
            ]

        # Connection closes on a COPY error, so a fresh backend proves
        # persistence (and not just same-session visibility) after each error.
        for case, ids, pack, error in (
            ("duplicate early in COPY", [3501, 3501], payload, "duplicate"),
            (
                "duplicate late in COPY",
                [*range(2400, 2850), 2401],
                payload,
                "duplicate",
            ),
            ("existing primary", [*range(2400, 2850), 41], payload, "duplicate"),
            (
                "outsize payload late in COPY",
                list(range(2400, 2851)),
                lambda k: b"?" * ((1 << 20) + 1) if k == 2850 else payload(k),
                "exceeds",
            ),
        ):
            with c.connection() as db:
                try:
                    Binary(db).copy("foreign_t", ids, 19, pack)
                except PGError as failure:
                    assert error in str(failure).lower(), (case, str(failure))
                else:
                    raise AssertionError(f"COPY accepted {case}")
            with c.connection() as db:
                assert (
                    db.scalar("SELECT count(*) FROM foreign_t WHERE id>=2000") == b"0"
                )
                actual = db.query(
                    "SELECT id,bucket,md5(payload) FROM foreign_t ORDER BY id"
                )[2]
                assert actual == [row(k) for k in IDS]
                # Preserving old rows alone would miss ghost secondary keys.
                for b in (0, 4, 14, 18):
                    actual = db.query(
                        f"SELECT id,bucket,md5(payload) FROM foreign_t WHERE bucket={b} ORDER BY id"
                    )[2]
                    assert actual == [row(k) for k in IDS if k % 19 == b]

        (a.output / "plans.json").write_text(json.dumps(evidence, indent=2) + "\n")
        print(
            "PASS: mixed-width batch range and secondary; point, LIMIT, rescan, cursors; "
            "COPY and INSERT commit/rollback, trigger fallback and whole-statement abort."
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    common_args(p)
    args = p.parse_args()
    fix_paths(args)
    test(args)
