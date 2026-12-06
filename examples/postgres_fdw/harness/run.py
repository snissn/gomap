import argparse
import ctypes as C
import json
import math
import os
import random
import secrets
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

base = Path(__file__).resolve().parents[1]
from pg_support import Binary, Cluster, Conn, I64, LibPQ, PGError


def quant(samples, q):
    return round(sorted(samples)[min(len(samples) - 1, math.ceil(len(samples) * q) - 1)] / 1e3, 1)


def emit(**obj):
    print(json.dumps(obj), flush=True)


def dir_bytes(root: Path) -> int:
    total = 0
    for dirpath, _, filenames in os.walk(root):
        for fn in filenames:
            try:
                total += (Path(dirpath) / fn).stat().st_size
            except FileNotFoundError:
                pass
    return total


def dir_bytes_excl_wal(root: Path) -> int:
    total = 0
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d != "wal"]
        for fn in filenames:
            try:
                total += (Path(dirpath) / fn).stat().st_size
            except FileNotFoundError:
                pass
    return total


class PGWireServer:
    def __init__(self, area, output, pgwire_bin, durability="command-wal-durable", default_engine="row"):
        self.area = Path(area)
        self.db_dir = self.area / "pgwire_db"
        self.output = Path(output)
        self.pgwire_bin = str(pgwire_bin)
        self.durability = durability
        self.default_engine = default_engine
        self.logs = open(self.output / "pgwire.log", "ab", 0)
        self.proc = None
        self.addr = None
        self.port = None

    def start(self):
        self.proc = subprocess.Popen(
            [
                self.pgwire_bin,
                "-network",
                "tcp",
                "-addr",
                "127.0.0.1:0",
                "-dir",
                str(self.db_dir),
                "-durability",
                self.durability,
                "-default-engine",
                self.default_engine,
                "-bench-tuning",
            ],
            stdout=subprocess.PIPE,
            stderr=self.logs,
        )
        self.addr = self.proc.stdout.readline().decode().strip()
        assert self.addr, (self.proc.poll(), "pgwire startup", self.output)
        self.port = int(self.addr.rsplit(":", 1)[1])

    def stop(self, kill=False):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
            self.proc.wait(timeout=55)
        if self.logs and not self.logs.closed:
            self.logs.close()


class PGWireCluster:
    """Cluster-compatible wrapper around a running treedb-pgwire server."""

    def __init__(self, port):
        self.port = int(port)
        self.password = ""
        self.pq = LibPQ()

    @contextmanager
    def connection(self):
        with Conn(self.pq, self.port, self.password) as db:
            yield db


class Owner:
    def __init__(self, area, network, output, owner_bin):
        self.area = Path(area)
        self.network = network
        self.output = output
        self.owner_bin = str(owner_bin)
        self.addr = str(self.area / "socket") if network == "unix" else "127.0.0.1:0"
        self.logs = open(output / "owner.log", "ab", 0)
        self.proc = None

    def start(self):
        # Only remove a leftover Unix socket inside this run's private directory after
        # our own previously launched child is proven dead (SIGKILL leaves its path).
        if self.network == "unix" and self.proc is not None and self.proc.poll() is not None:
            stale = self.area / "socket"
            if stale.is_socket() and self.addr == str(stale):
                stale.unlink()
        self.proc = subprocess.Popen(
            [
                self.owner_bin,
                "-network",
                self.network,
                "-addr",
                self.addr,
                "-dir",
                str(self.area / "db"),
                "-drop-ack-file",
                str(self.area / "drop-ack"),
            ],
            stdout=subprocess.PIPE,
            stderr=self.logs,
        )
        self.addr = self.proc.stdout.readline().decode().strip()
        assert self.addr, (self.proc.poll(), "owner startup", self.output)
        os.environ["FDWIPC_ADDR"] = self.addr if self.network == "unix" else self.addr.split(":")[1]

    def stop(self, kill=False):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
            self.proc.wait(timeout=55)


def make_blob(row_id, payload_bytes=128):
    assert payload_bytes >= 8
    return I64.pack(row_id) + b"a" * (payload_bytes - 8)


schema = "id bigint NOT NULL, bucket bigint NOT NULL, payload bytea NOT NULL"


def point_lookup(conn, table, row_id):
    return conn.query("select id,bucket,payload from " + table + " where id=$1", row_id)[2]


def expecterr(fn):
    try:
        fn()
    except PGError as e:
        return str(e).splitlines()[0]
    raise RuntimeError("expected error")


def explain_text(conn, sql):
    rows = conn.query("EXPLAIN " + sql)[2]
    return "\n".join(r[0].decode() for r in rows)


def correctness(cluster, owner, check_v2=True):
    with cluster.connection() as a, cluster.connection() as b:
        # 1. Rollback, RYW, pinned cut, write conflict, secondary index, mixed-heap rejection.
        a.query("BEGIN")
        a.query("insert into ipc_t values(-1,8,'abc')")
        assert a.scalar("select bucket from ipc_t where id=-1") == b"8"
        assert not point_lookup(b, "ipc_t", -1)
        a.query("ROLLBACK")
        assert not point_lookup(b, "ipc_t", -1)

        a.query("insert into ipc_t values(-1,8,'abc')")
        a.query("BEGIN")
        assert a.scalar("select bucket from ipc_t where id=-1") == b"8"
        b.query("update ipc_t set bucket=9 where id=-1")
        assert a.scalar("select bucket from ipc_t where id=-1") == b"8"
        a.query("update ipc_t set bucket=10 where id=-1")
        err = expecterr(lambda: a.query("COMMIT"))
        assert b.scalar("select bucket from ipc_t where id=-1") == b"9"
        assert b.scalar("select count(*) from ipc_t where bucket=10") == b"0"

        a.query("BEGIN")
        a.query("insert into ipc_t values(-2,9,'def')")
        assert a.scalar("select count(*) from ipc_t where bucket=9") == b"2"
        a.query("ROLLBACK")
        assert b.scalar("select count(*) from ipc_t where bucket=9") == b"1"

        b.query("BEGIN")
        b.query("insert into ipc_t values(-2,9,'test')")
        b.query("insert into heap_t values(-2,9,'test')")
        cross = expecterr(lambda: b.query("COMMIT"))
        assert not point_lookup(b, "heap_t", -2) and not point_lookup(b, "ipc_t", -2)

        # 2. BEGIN; UPDATE; ROLLBACK and SAVEPOINT rejection (must never commit before PRE_COMMIT!).
        a.query("BEGIN")
        a.query("UPDATE ipc_t SET bucket=77 WHERE id=-1")
        assert a.scalar("SELECT bucket FROM ipc_t WHERE id=-1") == b"77"
        a.query("ROLLBACK")
        assert b.scalar("SELECT bucket FROM ipc_t WHERE id=-1") == b"9"

        a.query("BEGIN")
        a.query("SAVEPOINT sp1")
        sp_err = expecterr(lambda: a.query("INSERT INTO ipc_t VALUES(-3,1,'sp')"))
        a.query("ROLLBACK")
        assert "savepoint" in sp_err.lower() or "subtransaction" in sp_err.lower(), sp_err
        assert not point_lookup(b, "ipc_t", -3)

        # 3. Multi-row INSERT duplicate PK & multi-row DML failing on row 2 -> zero partial writes!
        dup_err = expecterr(lambda: a.query("INSERT INTO ipc_t VALUES(-10,1,'a'), (-10,2,'b')"))
        assert "duplicate" in dup_err.lower(), dup_err
        assert not point_lookup(b, "ipc_t", -10)

        a.query("INSERT INTO ipc_t VALUES(-11,1,'r1'), (-12,1,'r2')")
        row2_err = expecterr(
            lambda: a.query(
                "UPDATE ipc_t SET payload = CASE WHEN id = -12 THEN NULL ELSE 'changed'::bytea END WHERE id IN (-11, -12)"
            )
        )
        assert "null" in row2_err.lower(), row2_err
        assert point_lookup(b, "ipc_t", -11)[0][2] == b"\\x7231"  # 'r1' unchanged!

        # 4. AFTER trigger raising an error MUST abort remote TreeDB txn (never pre-PRE_COMMIT!).
        a.query(
            "CREATE OR REPLACE FUNCTION fail_after_trig() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'boom_after'; END $$"
        )
        a.query("CREATE TRIGGER ipc_fail_trig AFTER INSERT OR UPDATE ON ipc_t FOR EACH ROW EXECUTE FUNCTION fail_after_trig()")
        try:
            trig_ins_err = expecterr(lambda: a.query("INSERT INTO ipc_t VALUES(-13,5,'should_rollback')"))
            assert "boom_after" in trig_ins_err, trig_ins_err
            assert not point_lookup(b, "ipc_t", -13)

            trig_upd_err = expecterr(lambda: a.query("UPDATE ipc_t SET bucket=55 WHERE id=-11"))
            assert "boom_after" in trig_upd_err, trig_upd_err
            assert b.scalar("SELECT bucket FROM ipc_t WHERE id=-11") == b"1"
        finally:
            a.query("DROP TRIGGER ipc_fail_trig ON ipc_t")
            a.query("DROP FUNCTION fail_after_trig()")

        a.query("DELETE FROM ipc_t WHERE id IN (-1, -11, -12)")

        # 5. Candidate v2 planner checks: Sort elimination + omit_payload safety + multi-page one-shot cleanup.
        if check_v2:
            # Seed 300 temporary negative rows for ordering/projection/multi-page tests.
            a.query(
                "INSERT INTO ipc_t SELECT -1000 + g, ((-1000 + g) % 10 + 10) % 10, decode(repeat('78', 64), 'hex') FROM generate_series(0, 299) g"
            )
            # EXPLAIN Sort elimination checks.
            for label, sql in [
                ("id_asc", "SELECT id, bucket, payload FROM ipc_t WHERE id >= -1000 AND id < -900 ORDER BY id ASC"),
                ("id_desc", "SELECT id, bucket, payload FROM ipc_t WHERE id >= -1000 AND id < -900 ORDER BY id DESC"),
                ("bucket_id_asc", "SELECT id, bucket, payload FROM ipc_t WHERE bucket >= 0 AND bucket <= 5 ORDER BY bucket ASC, id ASC"),
                ("bucket_id_desc", "SELECT id, bucket, payload FROM ipc_t WHERE bucket >= 0 AND bucket <= 5 ORDER BY bucket DESC, id DESC"),
                ("sec_bucket_eq_id_asc", "SELECT id, bucket, payload FROM ipc_t WHERE bucket = 3 AND id >= -1000 AND id < -800 ORDER BY id ASC"),
                ("sec_bucket_eq_id_desc", "SELECT id, bucket, payload FROM ipc_t WHERE bucket = 3 AND id >= -1000 AND id < -800 ORDER BY id DESC"),
            ]:
                plan = explain_text(a, sql)
                assert "Sort" not in plan, (label, plan)

            # Verify reverse ORDER BY id DESC & bucket DESC, id DESC actual row order!
            desc_rows = [int(r[0]) for r in a.query("SELECT id FROM ipc_t WHERE id >= -910 AND id <= -901 ORDER BY id DESC")[2]]
            assert desc_rows == list(range(-901, -911, -1)), desc_rows
            sec_desc = [int(r[0]) for r in a.query("SELECT id FROM ipc_t WHERE bucket = 3 AND id >= -1000 AND id <= -950 ORDER BY id DESC")[2]]
            assert sec_desc == sorted(sec_desc, reverse=True) and len(sec_desc) > 0, sec_desc

            # EXPLAIN omit_payload activation checks.
            for label, sql in [
                ("key_only_sec", "SELECT id, bucket FROM ipc_t WHERE bucket = 3"),
                ("count_distinct_sec", "SELECT count(DISTINCT id) FROM ipc_t WHERE bucket = 3"),
            ]:
                plan = explain_text(a, sql)
                assert "omit_payload" in plan, (label, plan)
            plan_count_sec = explain_text(a, "SELECT count(*) FROM ipc_t WHERE bucket = 3")
            assert "aggregate pushdown" in plan_count_sec, plan_count_sec

            # EXPLAIN omit_payload EXCLUSION checks (MUST NEVER activate!).
            for label, sql in [
                ("whole_row_varattno0", "SELECT ipc_t FROM ipc_t WHERE id = -900"),
                ("unpushed_payload_qual", "SELECT id FROM ipc_t WHERE bucket = 3 AND octet_length(payload) > 0"),
                ("returning_update", "UPDATE ipc_t SET bucket = 3 WHERE id = -900 RETURNING id"),
                ("returning_delete", "DELETE FROM ipc_t WHERE id = -900 RETURNING id"),
                ("dml_target_update", "UPDATE ipc_t SET bucket = 3 WHERE id = -900"),
                ("for_update", "SELECT id FROM ipc_t WHERE id = -900 FOR UPDATE"),
            ]:
                plan = explain_text(a, sql)
                assert "omit_payload" not in plan, (label, plan)

            # Execute whole-row Var & unpushed payload qual to verify live execution too.
            wr = a.query("SELECT ipc_t FROM ipc_t WHERE id = -900")[2]
            assert len(wr) == 1
            pq = a.query("SELECT count(*) FROM ipc_t WHERE bucket = 3 AND octet_length(payload) = 64")[2]
            assert pq[0][0] == b"30", pq

            # Multi-page one-shot snapshot: full 300-row scan, early LIMIT close ('X'), and mid-scan error abort!
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id >= -1000 AND id < -700") == b"300"
            assert len(a.query("SELECT id FROM ipc_t WHERE id >= -1000 ORDER BY id LIMIT 5")[2]) == 5
            div_err = expecterr(lambda: a.query("SELECT 1 / (id + 950) FROM ipc_t WHERE id >= -1000 ORDER BY id"))
            assert "division by zero" in div_err.lower(), div_err
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id >= -1000 AND id < -700") == b"300"

            # One-shot eligibility EXPLAIN + live SQL checks (STABLE fn, upper-plan VOLATILE fn, ordinary 1-RTT path).
            for label, sql in [
                ("oneshot_point", "SELECT id, bucket, payload FROM ipc_t WHERE id = -900"),
                ("oneshot_range", "SELECT id, bucket, payload FROM ipc_t WHERE id >= -1000 AND id < -900 ORDER BY id"),
                ("oneshot_count", "SELECT count(*) FROM ipc_t WHERE bucket = 3"),
                ("oneshot_sec", "SELECT id, bucket FROM ipc_t WHERE bucket = 3 AND id >= -1000 AND id < -800 ORDER BY id"),
            ]:
                plan = explain_text(a, sql)
                assert "one-shot" in plan, (label, plan)

            a.query("PREPARE oneshot_param_range(bigint, bigint) AS SELECT id, bucket, payload FROM ipc_t WHERE id >= $1 AND id < $2 ORDER BY id")
            try:
                plan = explain_text(a, "EXECUTE oneshot_param_range(-1000, -900)")
                assert "one-shot" in plan, ("oneshot_param_range", plan)
            finally:
                a.query("DEALLOCATE oneshot_param_range")

            a.query(
                "CREATE OR REPLACE FUNCTION stable_ipc_lookup(k bigint) RETURNS bigint LANGUAGE plpgsql STABLE AS $$ "
                "DECLARE b bigint; BEGIN SELECT bucket INTO b FROM ipc_t WHERE id = k; RETURN b; END $$"
            )
            a.query(
                "CREATE OR REPLACE FUNCTION volatile_ipc_fn(k bigint) RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$ "
                "BEGIN RETURN k + 1; END $$"
            )
            try:
                stable_sql = "SELECT id, stable_ipc_lookup(id) FROM ipc_t WHERE id >= -1000 AND id < -990 ORDER BY id"
                stable_plan = explain_text(a, stable_sql)
                assert "one-shot" not in stable_plan, ("stable_fn_must_pin", stable_plan)
                stable_rows = [(int(r[0]), int(r[1])) for r in a.query(stable_sql)[2]]
                assert stable_rows == [(-1000 + g, ((-1000 + g) % 10 + 10) % 10) for g in range(10)], stable_rows

                # Multi-page outer scan with STABLE SQL function reading ipc_t falls back cleanly to pinned txn.
                stable_multi = a.query("SELECT count(*) FROM (SELECT id, stable_ipc_lookup(id) FROM ipc_t WHERE id >= -1000 AND id < -700 ORDER BY id) q")[2]
                assert stable_multi[0][0] == b"300", stable_multi

                vol_sort_sql = "SELECT volatile_ipc_fn(id) FROM ipc_t WHERE id >= -1000 AND id < -990 ORDER BY bucket"
                vol_sort_plan = explain_text(a, vol_sort_sql)
                assert "Sort" in vol_sort_plan and "one-shot" not in vol_sort_plan, ("volatile_upper_sort", vol_sort_plan)
                vol_sort_rows = a.query(vol_sort_sql)[2]
                assert len(vol_sort_rows) == 10, vol_sort_rows

                vol_agg_sql = "SELECT count(*), volatile_ipc_fn(max(id)) FROM ipc_t WHERE id >= -1000 AND id < -990"
                vol_agg_plan = explain_text(a, vol_agg_sql)
                assert "Aggregate" in vol_agg_plan and "one-shot" not in vol_agg_plan, ("volatile_upper_agg", vol_agg_plan)
                assert a.query(vol_agg_sql)[2][0][0] == b"10"

                # User-defined aggregate whose SFUNC/FINALFUNC is STABLE/VOLATILE must NOT use one-shot.
                a.query(
                    "CREATE OR REPLACE FUNCTION stable_agg_sfunc(state bigint, k bigint) RETURNS bigint LANGUAGE plpgsql STABLE AS $$ "
                    "DECLARE b bigint; BEGIN SELECT bucket INTO b FROM ipc_t WHERE id = k; RETURN COALESCE(state, 0) + COALESCE(b, 0); END $$"
                )
                a.query("CREATE AGGREGATE stable_ipc_agg(bigint) (SFUNC = stable_agg_sfunc, STYPE = bigint, INITCOND = '0')")
                a.query(
                    "CREATE OR REPLACE FUNCTION volatile_agg_ffunc(state bigint) RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$ "
                    "BEGIN RETURN COALESCE(state, 0) + 1; END $$"
                )
                a.query("CREATE AGGREGATE volatile_final_ipc_agg(bigint) (SFUNC = int8pl, STYPE = bigint, FINALFUNC = volatile_agg_ffunc, INITCOND = '0')")
                try:
                    sagg_sql = "SELECT stable_ipc_agg(id) FROM ipc_t WHERE id >= -1000 AND id < -990"
                    sagg_plan = explain_text(a, sagg_sql)
                    assert "one-shot" not in sagg_plan, ("stable_sfunc_agg_must_pin", sagg_plan)
                    assert int(a.scalar(sagg_sql)) == sum(((-1000 + g) % 10 + 10) % 10 for g in range(10))

                    fagg_sql = "SELECT volatile_final_ipc_agg(id) FROM ipc_t WHERE id >= -1000 AND id < -990"
                    fagg_plan = explain_text(a, fagg_sql)
                    assert "one-shot" not in fagg_plan, ("volatile_ffunc_agg_must_pin", fagg_plan)
                    assert int(a.scalar(fagg_sql)) == sum(-1000 + g for g in range(10)) + 1
                finally:
                    a.query("DROP AGGREGATE stable_ipc_agg(bigint)")
                    a.query("DROP AGGREGATE volatile_final_ipc_agg(bigint)")
                    a.query("DROP FUNCTION stable_agg_sfunc(bigint, bigint)")
                    a.query("DROP FUNCTION volatile_agg_ffunc(bigint)")
            finally:
                a.query("DROP FUNCTION stable_ipc_lookup(bigint)")
                a.query("DROP FUNCTION volatile_ipc_fn(bigint)")

            # treedb_ipc_probe MUST enforce superuser() in C even if EXECUTE is granted.
            a.query("CREATE ROLE treedb_non_su NOSUPERUSER")
            try:
                a.query("GRANT EXECUTE ON FUNCTION treedb_ipc_probe(int, int) TO treedb_non_su")
                a.query("SET ROLE treedb_non_su")
                try:
                    su_err = expecterr(lambda: a.query("SELECT treedb_ipc_probe(1, 1)"))
                    assert "only a superuser can run treedb_ipc_probe" in su_err.lower(), su_err
                finally:
                    a.query("RESET ROLE")
                a.query("REVOKE ALL ON FUNCTION treedb_ipc_probe(int, int) FROM treedb_non_su")
            finally:
                a.query("DROP ROLE treedb_non_su")

            # 6. Batched UPDATE & DELETE safety tests (500 x 4 KiB rows, mid-batch abort, RETURNING, AFTER UPDATE triggers).
            a.query(
                "INSERT INTO ipc_t SELECT -2500 + g, g % 10, decode(repeat('31', 4096), 'hex') FROM generate_series(0, 499) g"
            )
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id >= -2500 AND id < -2000") == b"500"

            # 6a. 500-row batched UPDATE modifying both bucket and 4 KiB payload.
            a.query(
                "UPDATE ipc_t SET bucket = bucket + 20, payload = decode(repeat('32', 4096), 'hex') "
                "WHERE id >= -2500 AND id < -2000"
            )
            assert a.scalar(
                "SELECT count(*) FROM ipc_t WHERE id >= -2500 AND id < -2000 "
                "AND bucket >= 20 AND bucket <= 29 AND octet_length(payload) = 4096 AND get_byte(payload, 0) = 50"
            ) == b"500"
            # Verify secondary index updated cleanly (500 in new buckets, 0 stale in old buckets).
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket >= 20 AND bucket <= 29 AND id >= -2500 AND id < -2000") == b"500"
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket >= 0 AND bucket <= 9 AND id >= -2500 AND id < -2000") == b"0"

            # 6b. Multi-row batched UPDATE failing on row 200 (NOT NULL violation -> 0 partial writes, clean recovery).
            null_err = expecterr(
                lambda: a.query(
                    "UPDATE ipc_t SET bucket = CASE WHEN id = -2301 THEN NULL ELSE bucket + 100 END "
                    "WHERE id >= -2500 AND id < -2000"
                )
            )
            assert "cannot be null" in null_err.lower(), null_err
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket >= 100 AND id >= -2500 AND id < -2000") == b"0"
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket >= 20 AND bucket <= 29 AND id >= -2500 AND id < -2000") == b"500"
            # Next statement on same session works cleanly (no stale batch buffer).
            a.query("UPDATE ipc_t SET bucket = 25 WHERE id = -2500")
            assert a.scalar("SELECT bucket FROM ipc_t WHERE id = -2500") == b"25"
            a.query("UPDATE ipc_t SET bucket = 20 WHERE id = -2500")

            # 6c. EXPLAIN must prove ordinary UPDATE/DELETE use batched mode while RETURNING uses unbuffered mode.
            p_batched = explain_text(a, "UPDATE ipc_t SET bucket = 77 WHERE id >= -2010 AND id < -2000")
            assert "TreeDB write mode: batched" in p_batched, p_batched
            p_ret_upd = explain_text(a, "UPDATE ipc_t SET bucket = 77 WHERE id >= -2010 AND id < -2000 RETURNING id, bucket")
            assert "TreeDB write mode: unbuffered" in p_ret_upd, p_ret_upd
            p_ret_del = explain_text(a, "DELETE FROM ipc_t WHERE id >= -2005 AND id < -2000 RETURNING id")
            assert "TreeDB write mode: unbuffered" in p_ret_del, p_ret_del
            ret_upd = [(int(r[0]), int(r[1])) for r in a.query(
                "UPDATE ipc_t SET bucket = 77 WHERE id >= -2010 AND id < -2000 RETURNING id, bucket"
            )[2]]
            assert sorted(ret_upd) == [(-2010 + g, 77) for g in range(10)], ret_upd
            ret_del = [int(r[0]) for r in a.query(
                "DELETE FROM ipc_t WHERE id >= -2005 AND id < -2000 RETURNING id"
            )[2]]
            assert sorted(ret_del) == list(range(-2005, -2000)), ret_del
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id >= -2500 AND id < -2000") == b"495"

            # 6d. AFTER UPDATE trigger reading ipc_t (and explicit error) -> unbuffered path + full rollback.
            a.query(
                "CREATE OR REPLACE FUNCTION after_upd_read_and_fail() RETURNS trigger LANGUAGE plpgsql AS $$ "
                "DECLARE c bigint; BEGIN "
                "SELECT count(*) INTO c FROM ipc_t WHERE id = NEW.id; "
                "RAISE EXCEPTION 'boom_after_read_%', c; "
                "END $$"
            )
            a.query("CREATE TRIGGER ipc_after_upd_read AFTER UPDATE ON ipc_t FOR EACH ROW EXECUTE FUNCTION after_upd_read_and_fail()")
            try:
                p_trig = explain_text(a, "UPDATE ipc_t SET bucket = 88 WHERE id >= -2500 AND id < -2490")
                assert "TreeDB write mode: unbuffered" in p_trig, p_trig
                trig_read_err = expecterr(
                    lambda: a.query("UPDATE ipc_t SET bucket = 88 WHERE id >= -2500 AND id < -2490")
                )
                assert ("nested treedb" in trig_read_err.lower() or "boom_after_read_" in trig_read_err.lower()), trig_read_err
                assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket = 88 AND id >= -2500 AND id < -2000") == b"0"
                assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket >= 20 AND bucket <= 29 AND id >= -2500 AND id < -2490") == b"10"
            finally:
                a.query("DROP TRIGGER ipc_after_upd_read ON ipc_t")
                a.query("DROP FUNCTION after_upd_read_and_fail()")

            a.query(
                "CREATE OR REPLACE FUNCTION after_upd_fail_200() RETURNS trigger LANGUAGE plpgsql AS $$ "
                "BEGIN IF NEW.id = -2301 THEN RAISE EXCEPTION 'boom_after_200'; END IF; RETURN NULL; END $$"
            )
            a.query("CREATE TRIGGER ipc_after_upd_200 AFTER UPDATE ON ipc_t FOR EACH ROW EXECUTE FUNCTION after_upd_fail_200()")
            try:
                trig_200_err = expecterr(
                    lambda: a.query("UPDATE ipc_t SET bucket = 89 WHERE id >= -2500 AND id < -2005")
                )
                assert "boom_after_200" in trig_200_err, trig_200_err
                assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket = 89 AND id >= -2500 AND id < -2000") == b"0"
            finally:
                a.query("DROP TRIGGER ipc_after_upd_200 ON ipc_t")
                a.query("DROP FUNCTION after_upd_fail_200()")

            # 6e. Batched multi-row DELETE (re-insert 5 rows so full 500-row batched DELETE runs).
            a.query(
                "INSERT INTO ipc_t SELECT -2005 + g, 77, decode(repeat('33', 4096), 'hex') FROM generate_series(0, 4) g"
            )
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id >= -2500 AND id < -2000") == b"500"
            a.query("DELETE FROM ipc_t WHERE id >= -2500 AND id < -2000")
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id >= -2500 AND id < -2000") == b"0"
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket >= 20 AND bucket <= 77 AND id >= -2500 AND id < -2000") == b"0"

            # Clean up temporary rows.
            a.query("DELETE FROM ipc_t WHERE id >= -1000 AND id < -700")
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id >= -1000 AND id < -700") == b"0"

            # 7. Aggregate pushdown (GetForeignUpperPaths): empty table, GROUP BY bucket,
            #    ungrouped, sort elimination, 128-bit SUM overflow, parameterized ranges,
            #    RYW + rollback, pinned snapshot isolation, LATERAL/subquery ReScan, and
            #    fail-closed fallback parity vs heap_t.
            # Ensure both tables are completely empty before empty-table checks.
            a.query("DELETE FROM ipc_t")
            a.query("DELETE FROM heap_t")
            assert a.scalar("SELECT count(*) FROM ipc_t") == b"0"
            assert a.scalar("SELECT count(*) FROM heap_t") == b"0"

            # 7a. Empty table parity (ungrouped & grouped).
            empty_ung_sql = "SELECT count(*), count(id), count(bucket), sum(id), sum(bucket), min(id), max(bucket) FROM {t}"
            got_ipc = a.query(empty_ung_sql.format(t="ipc_t"))[2]
            got_heap = a.query(empty_ung_sql.format(t="heap_t"))[2]
            assert got_ipc == got_heap == [(b"0", b"0", b"0", None, None, None, None)], (got_ipc, got_heap)
            assert a.query("SELECT bucket, count(*) FROM ipc_t GROUP BY bucket")[2] == []
            assert a.query("SELECT bucket, count(*) FROM heap_t GROUP BY bucket")[2] == []

            # Populate identical rows in ipc_t and heap_t including negative values and
            # INT64_MAX/INT64_MIN extremes for 128-bit SUM overflow parity.
            i64_max = (1 << 63) - 1
            i64_min = -(1 << 63)
            agg_rows = [
                (i64_min, i64_min),
                (i64_min + 1, i64_min),
                (i64_min + 2, i64_min),
                (-50, -5),
                (-10, -5),
                (0, 0),
                (1, 1),
                (2, 1),
                (3, 1),
                (10, 2),
                (20, 2),
                (30, 5),
                (i64_max - 2, i64_max),
                (i64_max - 1, i64_max),
                (i64_max, i64_max),
            ]
            for tbl in ("ipc_t", "heap_t"):
                for rid, rb in agg_rows:
                    a.query(f"INSERT INTO {tbl} VALUES ($1, $2, 'aggpay'::bytea)", rid, rb)

            # 7b. EXPLAIN (ANALYZE) activation + sort elimination + exact parity vs heap_t.
            gb_asc_sql = "SELECT bucket, count(*), sum(id), min(id), max(id) FROM {t} GROUP BY bucket ORDER BY bucket"
            p_gb_asc = explain_text(a, gb_asc_sql.format(t="ipc_t"))
            assert "secondary (bucket,id) B+tree aggregate pushdown" in p_gb_asc, p_gb_asc
            assert "TreeDB execution: one-shot" in p_gb_asc, p_gb_asc
            assert "Sort" not in p_gb_asc, p_gb_asc
            assert "Aggregate" not in p_gb_asc, p_gb_asc
            p_gb_ana = "\n".join(
                r[0].decode() for r in a.query("EXPLAIN (ANALYZE) " + gb_asc_sql.format(t="ipc_t"))[2]
            )
            assert "TreeDB groups fetched: 7" in p_gb_ana, p_gb_ana
            assert "TreeDB rows scanned: 15" in p_gb_ana, p_gb_ana
            assert a.query(gb_asc_sql.format(t="ipc_t"))[2] == a.query(gb_asc_sql.format(t="heap_t"))[2]

            # ORDER BY bucket DESC (pushdown + PG Sort descending)
            gb_desc_sql = "SELECT bucket, count(*), sum(id), sum(bucket) FROM {t} GROUP BY bucket ORDER BY bucket DESC"
            p_gb_desc = explain_text(a, gb_desc_sql.format(t="ipc_t"))
            assert "aggregate pushdown" in p_gb_desc, p_gb_desc
            assert a.query(gb_desc_sql.format(t="ipc_t"))[2] == a.query(gb_desc_sql.format(t="heap_t"))[2]

            # 0-agg GROUP BY bucket (sort eliminated)
            gb_zero_sql = "SELECT bucket FROM {t} GROUP BY bucket ORDER BY bucket"
            p_gb_zero = explain_text(a, gb_zero_sql.format(t="ipc_t"))
            assert "aggregate pushdown" in p_gb_zero and "Sort" not in p_gb_zero, p_gb_zero
            assert a.query(gb_zero_sql.format(t="ipc_t"))[2] == a.query(gb_zero_sql.format(t="heap_t"))[2]

            # Ungrouped multi-col mixed aggs including 128-bit SUM(id) and SUM(bucket)
            ung_all_sql = (
                "SELECT count(*), count(id), count(bucket), sum(id), sum(bucket), "
                "min(id), max(id), min(bucket), max(bucket) FROM {t}"
            )
            p_ung = explain_text(a, ung_all_sql.format(t="ipc_t"))
            assert "secondary (bucket,id) B+tree aggregate pushdown" in p_ung, p_ung
            assert a.query(ung_all_sql.format(t="ipc_t"))[2] == a.query(ung_all_sql.format(t="heap_t"))[2]

            # Reordered & duplicate specs in targetlist
            dup_sql = "SELECT sum(id), bucket, count(*), sum(id), min(bucket), max(id), count(id) FROM {t} GROUP BY bucket ORDER BY bucket"
            p_dup = explain_text(a, dup_sql.format(t="ipc_t"))
            assert "aggregate pushdown" in p_dup and "Sort" not in p_dup, p_dup
            assert a.query(dup_sql.format(t="ipc_t"))[2] == a.query(dup_sql.format(t="heap_t"))[2]

            # 7c. Parameterized WHERE bucket BETWEEN $1 AND $2 (normal, inverted, NULL).
            b_range_sql = "SELECT bucket, count(*), sum(id) FROM {t} WHERE bucket >= $1 AND bucket <= $2 GROUP BY bucket ORDER BY bucket"
            p_br = explain_text(a, "SELECT bucket, count(*), sum(id) FROM ipc_t WHERE bucket >= -5 AND bucket <= 2 GROUP BY bucket ORDER BY bucket")
            assert "secondary (bucket,id) B+tree aggregate pushdown" in p_br and "Sort" not in p_br, p_br
            for lo_b, hi_b in [(-5, 2), (1, 1), (10, -10)]:
                assert a.query(b_range_sql.format(t="ipc_t"), lo_b, hi_b)[2] == a.query(b_range_sql.format(t="heap_t"), lo_b, hi_b)[2], (lo_b, hi_b)
            # NULL PARAM_EXTERN bound checks via PREPARE/EXECUTE (must return empty grouped & (0, NULL) ungrouped).
            a.query("PREPARE agg_b_null(bigint, bigint) AS SELECT bucket, count(*), sum(id) FROM ipc_t WHERE bucket >= $1 AND bucket <= $2 GROUP BY bucket ORDER BY bucket")
            a.query("PREPARE agg_u_null(bigint) AS SELECT count(*), sum(id) FROM ipc_t WHERE bucket = $1")
            try:
                assert a.query("EXECUTE agg_b_null(NULL, 2)")[2] == []
                assert a.query("EXECUTE agg_b_null(1, NULL)")[2] == []
                assert a.query("EXECUTE agg_u_null(NULL)")[2] == [(b"0", None)]
            finally:
                a.query("DEALLOCATE agg_b_null")
                a.query("DEALLOCATE agg_u_null")

            # 7d. Parameterized ungrouped WHERE id >= $1 AND id < $2 (primary B+tree aggregate pushdown).
            id_range_sql = "SELECT count(*), count(id), sum(id), min(id), max(id) FROM {t} WHERE id >= $1 AND id < $2"
            p_ir = explain_text(a, "SELECT count(*), count(id), sum(id), min(id), max(id) FROM ipc_t WHERE id >= -50 AND id < 30")
            assert "primary B+tree aggregate pushdown" in p_ir, p_ir
            for lo_i, hi_i in [(-50, 30), (1, 4), (100, 50)]:
                assert a.query(id_range_sql.format(t="ipc_t"), lo_i, hi_i)[2] == a.query(id_range_sql.format(t="heap_t"), lo_i, hi_i)[2], (lo_i, hi_i)
            a.query("PREPARE agg_id_null(bigint, bigint) AS SELECT count(*), sum(id), min(id), max(id) FROM ipc_t WHERE id >= $1 AND id < $2")
            try:
                assert a.query("EXECUTE agg_id_null(NULL, 10)")[2] == [(b"0", None, None, None)]
            finally:
                a.query("DEALLOCATE agg_id_null")

            # 7e. RYW inside BEGIN with insert, bucket-changing UPDATE, DELETE + ROLLBACK.
            a.query("BEGIN")
            a.query("INSERT INTO ipc_t VALUES (999, 2, 'staged'::bytea)")
            a.query("UPDATE ipc_t SET bucket = 5 WHERE id = 1")
            a.query("DELETE FROM ipc_t WHERE id = 2")
            p_intxn = explain_text(a, "SELECT bucket, count(*), sum(id) FROM ipc_t WHERE bucket >= 1 AND bucket <= 5 GROUP BY bucket ORDER BY bucket")
            assert "aggregate pushdown" in p_intxn, p_intxn
            got_ryw = a.query("SELECT bucket, count(*), sum(id) FROM ipc_t WHERE bucket >= 1 AND bucket <= 5 GROUP BY bucket ORDER BY bucket")[2]
            # bucket 1 had (1,2,3) -> 1 moved to 5, 2 deleted -> only (3): count=1, sum=3
            # bucket 2 had (10,20) + 999 -> count=3, sum=1029
            # bucket 5 had (30) + 1 -> count=2, sum=31
            assert got_ryw == [(b"1", b"1", b"3"), (b"2", b"3", b"1029"), (b"5", b"2", b"31")], got_ryw
            a.query("ROLLBACK")
            assert a.query("SELECT bucket, count(*), sum(id) FROM ipc_t WHERE bucket >= 1 AND bucket <= 5 GROUP BY bucket ORDER BY bucket")[2] ==                 a.query("SELECT bucket, count(*), sum(id) FROM heap_t WHERE bucket >= 1 AND bucket <= 5 GROUP BY bucket ORDER BY bucket")[2]

            # 7f. Pinned snapshot visibility under concurrent writer.
            a.query("BEGIN")
            before_pin = a.query("SELECT count(*) FROM ipc_t WHERE bucket = 777")[2]
            assert before_pin == [(b"0",)], before_pin
            b.query("INSERT INTO ipc_t VALUES (7770, 777, 'conc'::bytea)")
            # a still sees its pinned snapshot (0 rows in bucket 777).
            during_pin = a.query("SELECT count(*) FROM ipc_t WHERE bucket = 777")[2]
            assert during_pin == [(b"0",)], during_pin
            a.query("COMMIT")
            # Fresh autocommit one-shot aggregate now sees b's committed row.
            after_pin = a.query("SELECT count(*), sum(id) FROM ipc_t WHERE bucket = 777")[2]
            assert after_pin == [(b"1", b"7770")], after_pin
            b.query("DELETE FROM ipc_t WHERE id = 7770")

            # 7g. ReScan: LATERAL and correlated scalar subquery over pushed aggregate.
            lat_sql = (
                "SELECT g, s.cnt, s.sm FROM (VALUES (-5::bigint), (0), (1), (2), (NULL), (5)) AS v(g) "
                "LEFT JOIN LATERAL (SELECT count(*) AS cnt, sum(id) AS sm FROM {t} WHERE bucket = v.g) s ON true "
                "ORDER BY g NULLS LAST"
            )
            p_lat = explain_text(a, lat_sql.format(t="ipc_t"))
            assert "aggregate pushdown" in p_lat, p_lat
            assert a.query(lat_sql.format(t="ipc_t"))[2] == a.query(lat_sql.format(t="heap_t"))[2]

            subq_sql = "SELECT g, (SELECT count(*) FROM {t} WHERE bucket = g) FROM generate_series(-5, 5) AS g ORDER BY g"
            assert a.query(subq_sql.format(t="ipc_t"))[2] == a.query(subq_sql.format(t="heap_t"))[2]

            # 7h. Fail-closed fallback checks: MUST NOT claim aggregate pushdown, YET 100% parity vs heap_t.
            for label, tmpl in [
                ("count_distinct", "SELECT count(DISTINCT id) FROM {t}"),
                ("agg_filter", "SELECT count(*) FILTER (WHERE id > 0) FROM {t}"),
                ("having", "SELECT bucket, count(*) FROM {t} GROUP BY bucket HAVING count(*) > 1 ORDER BY bucket"),
                ("payload_agg", "SELECT sum(octet_length(payload)) FROM {t}"),
                ("group_by_id", "SELECT id, count(*) FROM {t} GROUP BY id ORDER BY id LIMIT 10"),
                ("where_id_group_bucket", "SELECT bucket, count(*) FROM {t} WHERE id >= 0 GROUP BY bucket ORDER BY bucket"),
                ("multi_col_group_by", "SELECT bucket, id, count(*) FROM {t} GROUP BY bucket, id ORDER BY bucket, id LIMIT 10"),
                ("where_id_sum_bucket", "SELECT count(*), sum(bucket) FROM {t} WHERE id >= 0"),
                ("mixed_id_bucket_quals", "SELECT count(*) FROM {t} WHERE bucket >= 0 AND id >= 0"),
                ("grouping_sets", "SELECT bucket, count(*) FROM {t} GROUP BY GROUPING SETS ((bucket), ()) ORDER BY bucket NULLS LAST"),
                ("residual_payload_qual", "SELECT count(*) FROM {t} WHERE octet_length(payload) > 0"),
                ("compound_tlist_expr", "SELECT bucket, count(*) + 1, coalesce(sum(id), 0) * 2 FROM {t} GROUP BY bucket ORDER BY bucket"),
            ]:
                plan = explain_text(a, tmpl.format(t="ipc_t"))
                assert "aggregate pushdown" not in plan, (label, plan)
                r_ipc = a.query(tmpl.format(t="ipc_t"))[2]
                r_heap = a.query(tmpl.format(t="heap_t"))[2]
                assert r_ipc == r_heap, (label, r_ipc, r_heap)

            # 7i. Multi-page outer ipc_t scan + correlated LATERAL inner 'Q' aggregate
            #     (regression guard against connection-shared startBuf/endBuf aliasing).
            a.query("DELETE FROM ipc_t")
            a.query("DELETE FROM heap_t")
            wire_a = Binary(a)
            for tbl in ("ipc_t", "heap_t"):
                wire_a.copy(tbl, range(0, 750), 15, lambda i: b"latpay12")
            mp_lat_sql = (
                "SELECT t1.id, x.c FROM {t} t1, "
                "LATERAL (SELECT count(*) AS c FROM {t} t2 WHERE t2.id >= t1.id AND t2.id < 750) x "
                "WHERE t1.bucket >= 0 AND t1.bucket <= 10 ORDER BY t1.id"
            )
            p_mplat = explain_text(a, mp_lat_sql.format(t="ipc_t"))
            assert "aggregate pushdown" in p_mplat, p_mplat
            r_ipc_mp = a.query(mp_lat_sql.format(t="ipc_t"))[2]
            r_heap_mp = a.query(mp_lat_sql.format(t="heap_t"))[2]
            assert len(r_ipc_mp) == 550 and r_ipc_mp == r_heap_mp, (len(r_ipc_mp), len(r_heap_mp))

            # 7j. High-cardinality GROUP BY bucket exceeding 4 MiB TDB1 frame limit (85,000 distinct buckets
            #     * 53 B = ~4.5 MiB across 3+ paginated 'U' pages), plus LIMIT 1 early 'X' close
            #     and mid-scan error abort + backend reuse.
            a.query("DELETE FROM ipc_t")
            a.query("DELETE FROM heap_t")
            hi_card = 85000
            for start in range(0, hi_card, 5000):
                wire_a.copy("ipc_t", range(start, min(hi_card, start + 5000)), hi_card, lambda i: b"hc123456")
            hc_sql = "SELECT bucket, count(*), sum(id), min(id), max(id) FROM ipc_t GROUP BY bucket ORDER BY bucket"
            p_hc = explain_text(a, hc_sql)
            assert "aggregate pushdown" in p_hc and "Sort" not in p_hc and "one-shot" in p_hc, p_hc
            hc_rows = a.query(hc_sql)[2]
            assert len(hc_rows) == hi_card, len(hc_rows)
            assert hc_rows[0] == (b"0", b"1", b"0", b"0", b"0"), hc_rows[0]
            assert hc_rows[-1] == (str(hi_card - 1).encode(), b"1", str(hi_card - 1).encode(), str(hi_card - 1).encode(), str(hi_card - 1).encode()), hc_rows[-1]
            # Early LIMIT 1 closes the multi-page server aggregate cursor via 'X'.
            hc_lim1 = a.query(hc_sql + " LIMIT 1")[2]
            assert hc_lim1 == [(b"0", b"1", b"0", b"0", b"0")], hc_lim1
            # Mid-scan error during multi-page pushed aggregate must close server cursor via 'X' in ipc_end.
            hc_err_sql = (
                "WITH g AS MATERIALIZED ("
                "SELECT bucket, count(*), sum(id), min(id), max(id) FROM ipc_t GROUP BY bucket"
                ") SELECT 1 / (bucket - 5) FROM g"
            )
            p_hc_err = explain_text(a, hc_err_sql)
            assert "aggregate pushdown" in p_hc_err, p_hc_err
            hc_err = expecterr(lambda: a.query(hc_err_sql))
            assert "division by zero" in hc_err.lower(), hc_err
            # Backend must remain cleanly reusable after early LIMIT 1 and mid-scan error!
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE bucket = 42000") == b"1"

            # 7k. Staged-read cursor guard: DECLARE CURSOR over pushed aggregate must block
            #     writes until CLOSE c (matching ordinary scans), then allow writes after CLOSE c.
            a.query("BEGIN")
            a.query("DECLARE agg_c CURSOR FOR SELECT count(*) FROM ipc_t")
            cursor_err = expecterr(lambda: a.query("INSERT INTO ipc_t VALUES (999999, 1, 'blocked'::bytea)"))
            assert "close the treedb cursor" in cursor_err.lower(), cursor_err
            a.query("ROLLBACK")
            a.query("BEGIN")
            a.query("DECLARE agg_c CURSOR FOR SELECT count(*) FROM ipc_t")
            assert a.query("FETCH ALL FROM agg_c")[2] == [(str(hi_card).encode(),)]
            a.query("CLOSE agg_c")
            a.query("INSERT INTO ipc_t VALUES (999999, 1, 'after_close'::bytea)")
            assert a.scalar("SELECT count(*) FROM ipc_t WHERE id = 999999") == b"1"
            a.query("ROLLBACK")

            # Clean up aggregate test rows from both tables in bounded chunks.
            for start in range(0, hi_card, 10000):
                a.query("DELETE FROM ipc_t WHERE id >= $1 AND id < $2", start, start + 10000)
            assert a.scalar("SELECT count(*) FROM ipc_t") == b"0"
            a.query("DELETE FROM heap_t")

    emit(
        check="rollback, RYW, pinned cut, write conflict, secondary, mixed-heap, savepoint, trigger-abort, multirow-abort, sort-elim, omit_payload, multipage-oneshot, batched-update-delete, agg-pushdown",
        ok=True,
        conflict=err,
        mixed=cross,
        check_v2=check_v2,
    )


def seed(conn, table, rows, payload_bytes=128):
    wire = Binary(conn)
    t0 = time.monotonic()
    span = t0
    progress = []
    n = 0
    batch_rows = 2000 if payload_bytes <= 256 else 500
    for start in range(0, rows, batch_rows):
        ids = range(start, min(start + batch_rows, rows))
        wire.copy(table, ids, 128, lambda i: make_blob(i, payload_bytes))
        n += len(ids)
        if (start // batch_rows + 1) % 10 == 0 or start + batch_rows >= rows:
            now = time.monotonic()
            progress.append([start + len(ids), round(n / max(now - span, 1e-9))])
            span = now
            n = 0
    emit(op="COPY", table=table, rows=rows, payload_bytes=payload_bytes, per_commit=batch_rows, rows_s=round(rows / (time.monotonic() - t0)), growth=progress)
    assert conn.scalar("select count(*) from " + table) == str(rows).encode()


def prep(wire, name, sql, arity, param_types=None):
    oids = param_types if param_types is not None else [20] * arity
    r = wire.pq.PQprepare(wire.conn.raw, name.encode(), sql.encode(), arity, (C.c_uint * arity)(*oids))
    try:
        wire.check(r, 1)
    finally:
        wire.pq.PQclear(r)


def qplan(table, op, payload_bytes=128):
    if table == "sql_echo":
        if op in ["point", "hot"]:
            return f"select $1::bigint, $1::bigint % 128, decode(repeat('61',{payload_bytes}),'hex')", 1
        if op.startswith("range"):
            return f"select g::bigint, (g % 128)::bigint, decode(repeat('61',{payload_bytes}),'hex') from generate_series($1::bigint, $2::bigint - 1) g", 2
        if op == "secondary":
            return f"select g::bigint, (g % 128)::bigint, decode(repeat('61',{payload_bytes}),'hex') from generate_series($2::bigint + (($1::bigint - ($2::bigint % 128) + 128) % 128), $3::bigint - 1, 128) g", 3
        if op == "secondary_keyonly":
            return "select g::bigint, (g % 128)::bigint from generate_series($2::bigint + (($1::bigint - ($2::bigint % 128) + 128) % 128), $3::bigint - 1, 128) g", 3
    if op in ["point", "hot"]:
        return f"select id,bucket,payload from {table} where id=$1", 1
    if op == "update":
        if table == "pgwire_t":
            # TreeDB/sql currently rejects `SET payload = payload` (*sql.IdentExpr),
            # so bind the identical payload bytes as $2 (bytea, OID 17).
            return f"update {table} set payload=$2 where id=$1", 2
        return f"update {table} set payload=payload where id=$1", 1
    if op.startswith("range"):
        return f"select id,bucket,payload from {table} where id>=$1 and id<$2 order by id", 2
    if op == "secondary":
        return f"select id,bucket,payload from {table} where bucket=$1 and id>=$2 and id<$3 order by id", 3
    if op == "secondary_keyonly":
        return f"select id,bucket from {table} where bucket=$1 and id>=$2 and id<$3 order by id", 3
    raise ValueError((table, op))


def is_retryable_pg_conflict(err: PGError) -> bool:
    msg = str(err).lower()
    return "40001" in msg or "conflict" in msg or "serialization" in msg or "concurrent" in msg


def encode_op_args(table, op, arity, k, range_rows, payload_bytes, seq=0):
    if op == "update" and table == "pgwire_t":
        blob = bytearray(make_blob(k, payload_bytes))
        blob[-1] = ord("b") + (seq % 25)
        return (I64.pack(k), bytes(blob))
    bind = [k] if arity == 1 else [k, k + range_rows] if arity == 2 else [k % 128, k, k + 256]
    return tuple(I64.pack(x) for x in bind)


def cell(cluster, table, op, clients, rows, n, rep, payload_bytes=128):
    if n < 1:
        return
    echo_payload_bytes = b"a" * payload_bytes

    def lane(i, rd=None, wr=None):
        with cluster.connection() as conn:
            wire = Binary(conn)
            sql, arity = qplan(table, op, payload_bytes)
            param_types = [20, 17] if (op == "update" and table == "pgwire_t") else None
            prep(wire, "q", sql, arity, param_types)
            rng = random.Random(23 + 17 * i + 71 * rep)
            ns = []
            retries = 0
            range_rows = 128 if op == "range128" else 8
            for j in range(12):
                kk = (j * 31 + i) % max(1, rows - 300)
                encoded = encode_op_args(table, op, arity, kk, range_rows, payload_bytes, seq=rep * 100000 + i * 1000 + j)
                rr, _ = wire.timed_execute("q", encoded)
                try:
                    wire.check(rr, 1 if op == "update" else 2)
                finally:
                    wire.pq.PQclear(rr)
            if wr is not None:
                os.write(wr, b"R")
                assert os.read(rd, 1) == b"G"
            t0 = time.monotonic()
            for j in range(n):
                k = (
                    rng.randrange(max(1, (rows - 257) // clients)) * clients + i
                    if op == "update"
                    else rng.randrange(min(rows - 257, 32) if op == "hot" else rows - 257)
                )
                encoded = encode_op_args(table, op, arity, k, range_rows, payload_bytes, seq=rep * 100000 + i * 10000 + j + 1)
                total_d = 0
                while True:
                    r, d = wire.timed_execute("q", encoded)
                    total_d += d
                    try:
                        try:
                            wire.check(r, 1 if op == "update" else 2)
                        except PGError as exc:
                            if op == "update" and table == "pgwire_t" and is_retryable_pg_conflict(exc):
                                retries += 1
                                continue
                            raise
                        if op != "update":
                            nr = wire.pq.PQntuples(r)
                            want = 1 if arity == 1 else range_rows if arity == 2 else 2
                            assert nr == want, (table, op, k, nr, want)
                            if not j % 32:
                                for x in (0, nr - 1):
                                    v = k + (x if arity == 2 else x * 128 if arity == 3 else 0)
                                    assert I64.unpack(wire.bytes_at(r, x, 0))[0] == v and I64.unpack(wire.bytes_at(r, x, 1))[0] == v % 128
                                    if op != "secondary_keyonly":
                                        got_payload = wire.bytes_at(r, x, 2)
                                        if table == "pgwire_t":
                                            # Updates mutate the trailing byte to force a real durable write;
                                            # verify payload length and 8-byte row-ID prefix.
                                            assert len(got_payload) == payload_bytes and got_payload[:8] == I64.pack(v), (table, op, v, len(got_payload))
                                        else:
                                            want_payload = echo_payload_bytes if table in ["sql_echo", "ipc_echo"] else make_blob(v, payload_bytes)
                                            if table == "ipc_echo":
                                                want_payload = b"a" * 128
                                            assert got_payload == want_payload
                        else:
                            assert wire.pq.PQcmdTuples(r) == b"1"
                        break
                    finally:
                        wire.pq.PQclear(r)
                ns.append(total_d)
            end = time.monotonic()
            return t0, end, ns, retries

    if clients == 1:
        ret = [lane(0)]
    else:
        pipes = []
        for i in range(clients):
            startR, startW = os.pipe()
            resultR, resultW = os.pipe()
            pid = os.fork()
            if pid == 0:
                try:
                    os.close(startW)
                    os.close(resultR)
                    for _, sw, rr in pipes:
                        os.close(sw)
                        os.close(rr)
                    value = lane(i, startR, resultW)
                    with os.fdopen(resultW, "wb", 0) as hh:
                        hh.write(json.dumps(value).encode())
                    os._exit(0)
                except BaseException:
                    try:
                        os.write(resultW, traceback.format_exc().encode())
                    finally:
                        os._exit(1)
            os.close(startR)
            os.close(resultW)
            pipes.append((pid, startW, resultR))
        for pid, sw, rr in pipes:
            assert os.read(rr, 1) == b"R", (pid, "failed before ready")
        for _, sw, _ in pipes:
            os.write(sw, b"G")
            os.close(sw)
        ret = []
        for pid, _, rr in pipes:
            with os.fdopen(rr, "rb", 0) as hh:
                payload = hh.read()
            _, status = os.waitpid(pid, 0)
            assert status == 0, (pid, payload)
            ret.append(json.loads(payload))
    ns = [v for _, _, times, _ in ret for v in times]
    total_retries = sum(x[3] for x in ret)
    rec = dict(
        op=op,
        table=table,
        clients=clients,
        payload_bytes=payload_bytes,
        rep=rep,
        n=len(ns),
        qps=round(len(ns) / (max(x[1] for x in ret) - min(x[0] for x in ret))),
        p50_us=quant(ns, 0.5),
        p95_us=quant(ns, 0.95),
        p99_us=quant(ns, 0.99),
    )
    if table == "pgwire_t" or total_retries:
        rec["retries"] = total_retries
    if table == "pgwire_t":
        rec["engine"] = "treedb_pgwire"
    emit(**rec)


def mixed_cell(cluster, table, rows, n, rep, payload_bytes=128):
    """4-client mixed read+write: 1 writer doing synced UPDATEs + 3 readers doing 128-row ranges."""
    clients = 4

    def lane(i, rd, wr):
        is_writer = i == 0
        with cluster.connection() as conn:
            wire = Binary(conn)
            op_name = "update" if is_writer else "range128"
            sql, arity = qplan(table, op_name, payload_bytes)
            param_types = [20, 17] if (is_writer and table == "pgwire_t") else None
            prep(wire, "q", sql, arity, param_types)
            rng = random.Random(101 + 19 * i + 73 * rep)
            for j in range(8):
                kk = (j * 31 + i) % max(1, rows - 300)
                encoded = encode_op_args(table, op_name, arity, kk, 128, payload_bytes)
                rr, _ = wire.timed_execute("q", encoded)
                try:
                    wire.check(rr, 1 if is_writer else 2)
                finally:
                    wire.pq.PQclear(rr)
            os.write(wr, b"R")
            assert os.read(rd, 1) == b"G"
            t0 = time.monotonic()
            ns = []
            retries = 0
            iters = max(10, n // 2) if is_writer else n
            for step in range(iters):
                k = rng.randrange(rows - 257)
                encoded = encode_op_args(table, op_name, arity, k, 128, payload_bytes, seq=rep * 100000 + i * 10000 + step + 1)
                total_d = 0
                while True:
                    r, d = wire.timed_execute("q", encoded)
                    total_d += d
                    try:
                        try:
                            wire.check(r, 1 if is_writer else 2)
                        except PGError as exc:
                            if is_writer and table == "pgwire_t" and is_retryable_pg_conflict(exc):
                                retries += 1
                                continue
                            raise
                        break
                    finally:
                        wire.pq.PQclear(r)
                ns.append(total_d)
            end = time.monotonic()
            return is_writer, t0, end, ns, retries

    pipes = []
    for i in range(clients):
        startR, startW = os.pipe()
        resultR, resultW = os.pipe()
        pid = os.fork()
        if pid == 0:
            try:
                os.close(startW)
                os.close(resultR)
                for _, sw, rr in pipes:
                    os.close(sw)
                    os.close(rr)
                value = lane(i, startR, resultW)
                with os.fdopen(resultW, "wb", 0) as hh:
                    hh.write(json.dumps(value).encode())
                os._exit(0)
            except BaseException:
                try:
                    os.write(resultW, traceback.format_exc().encode())
                finally:
                    os._exit(1)
        os.close(startR)
        os.close(resultW)
        pipes.append((pid, startW, resultR))
    for pid, _, rr in pipes:
        assert os.read(rr, 1) == b"R", (pid, "failed before ready")
    for _, sw, _ in pipes:
        os.write(sw, b"G")
        os.close(sw)
    ret = []
    for pid, _, rr in pipes:
        with os.fdopen(rr, "rb", 0) as hh:
            payload = hh.read()
        _, status = os.waitpid(pid, 0)
        assert status == 0, (pid, payload)
        ret.append(json.loads(payload))
    w_ns = [v for is_w, _, _, times, _ in ret if is_w for v in times]
    r_ns = [v for is_w, _, _, times, _ in ret if not is_w for v in times]
    total_retries = sum(x[4] for x in ret)
    wall = max(x[2] for x in ret) - min(x[1] for x in ret)
    rec = dict(
        op="mixed_rw",
        table=table,
        clients=clients,
        payload_bytes=payload_bytes,
        rep=rep,
        read_qps=round(len(r_ns) / wall),
        write_qps=round(len(w_ns) / wall),
        read_p50_us=quant(r_ns, 0.5),
        write_p50_us=quant(w_ns, 0.5),
    )
    if table == "pgwire_t" or total_retries:
        rec["retries"] = total_retries
    if table == "pgwire_t":
        rec["engine"] = "treedb_pgwire"
    emit(**rec)


def crash(cluster, owner, output):
    oracle = []
    path = output / "crash-oracle.jsonl"
    with open(path, "w") as f:
        for i in range(4):
            k = -100 - i * 10
            with cluster.connection() as c:
                c.query("BEGIN")
                c.query("INSERT INTO ipc_t values($1,127,'alive')", k)
                c.query("COMMIT")
                oracle.append(k)
                f.write(json.dumps(dict(ack=k)) + "\n")
                f.flush()
                os.fsync(f.fileno())
                c.query("BEGIN")
                c.query("INSERT INTO ipc_t values($1,127,'absent')", k - 1)
                if i % 2 == 0:
                    owner.stop(True)
                    owner.start()
                    expecterr(lambda: c.query("select count(*) from ipc_t"))
                    c.query("ROLLBACK")
                else:
                    pid = int(c.scalar("select pg_backend_pid()"))
                    pos = cluster.log.stat().st_size
                    os.kill(pid, signal.SIGKILL)
                    cluster.recovery(pid, pos)
            with cluster.connection() as c:
                for ack in oracle:
                    assert len(point_lookup(c, "ipc_t", ack)) == 1 and not point_lookup(c, "ipc_t", ack - 1)
    emit(check="4 attributed process kills, fsynced ack oracle, uncommitted writes absent", ok=True)


def probe(cluster, network):
    with cluster.connection() as c:
        for r in range(3):
            for trips in ([1, 3] if r % 2 == 0 else [3, 1]):
                result = json.loads(c.scalar("SELECT treedb_ipc_probe(1000,%d)" % trips))
                emit(op="C-frame-calibration", network=network, rep=r, **result)


def edge(cluster, own, output):
    with cluster.connection() as a, cluster.connection() as b:
        for sz in (4096, 8000, 65536):
            a.query("INSERT INTO ipc_t VALUES(-5,19,convert_to(repeat('x',%d),'UTF8'))" % sz)
            got = point_lookup(a, "ipc_t", -5)
            assert len(got) == 1 and got[0][2] == b"\\x" + b"78" * sz
            a.query("DELETE FROM ipc_t WHERE id=-5")

        a.query("INSERT INTO ipc_t VALUES(-55,1,'c')")
        a.query("BEGIN")
        a.query("UPDATE ipc_t SET bucket=42 WHERE id=-55")
        (own.area / "drop-ack").touch()
        msg = expecterr(lambda: a.query("COMMIT"))
        assert "connection lost" in msg and "unknown" in msg
        assert b.scalar("select count(*) from ipc_t where id=-55 and bucket=42") == b"1"
        own.stop(True)
        own.start()
        with cluster.connection() as fresh:
            assert fresh.scalar("select bucket from ipc_t where id=-55") == b"42"
        emit(check="explicit durable commit with deliberately lost acknowledgement", ok=True, reply=msg)

    with cluster.connection() as a, cluster.connection() as b:
        a.query("BEGIN")
        a.query("INSERT INTO ipc_t VALUES(-56,1,'cancelled')")
        pid = int(a.scalar("select pg_backend_pid()"))
        os.kill(own.proc.pid, signal.SIGSTOP)
        for _ in range(200):
            try:
                if "State:	T" in Path(f"/proc/{own.proc.pid}/status").read_text():
                    break
            except OSError:
                break
            time.sleep(0.002)
        try:
            assert a.pq.PQsendQuery(a.raw, b"select id,bucket,payload from ipc_t where id=-56") == 1
            for _ in range(200):
                if b.scalar("select state from pg_stat_activity where pid=%d" % pid) == b"active":
                    break
                time.sleep(0.005)
            assert b.scalar("select pg_cancel_backend(%d)" % pid) == b"t"
            err = []
            while rr := a.pq.PQgetResult(a.raw):
                err.append((a.pq.PQresultErrorMessage(rr) or b"").decode())
                a.pq.PQclear(rr)
            assert "canceling statement" in str(err), err
        finally:
            os.kill(own.proc.pid, signal.SIGCONT)
        a.query("ROLLBACK")
        assert not point_lookup(a, "ipc_t", -56)
        a.query("INSERT INTO ipc_t VALUES(-56,2,'reusable')")
        assert b.scalar("select bucket from ipc_t where id=-56") == b"2"
        emit(check="in-flight cancellation discarded connection and staged insert; same backend reused", ok=True)
    with cluster.connection() as c:
        c.query("delete from ipc_t where id>=-56 and id<=-55")


def run_native_sql_bench(native_bin, rows, iterations, reps, payload_bytes, mixed):
    cmd = [
        str(native_bin),
        "-rows",
        str(rows),
        "-iterations",
        str(iterations),
        "-reps",
        str(reps),
        "-payload-bytes",
        str(payload_bytes),
        f"-mixed={'true' if mixed else 'false'}",
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=sys.stderr, text=True)
    assert proc.stdout is not None
    for line in proc.stdout:
        line = line.strip()
        if not line:
            continue
        # Validate JSONL before forwarding into the unified stream.
        json.loads(line)
        print(line, flush=True)
    rc = proc.wait()
    if rc != 0:
        raise RuntimeError(f"native_sql_bench exited with status {rc}")


if __name__ == "__main__":
    pa = argparse.ArgumentParser()
    pa.add_argument("--rows", type=int, default=120000)
    pa.add_argument("--iterations", type=int, default=800)
    pa.add_argument("--reps", type=int, default=2)
    pa.add_argument("--payload-bytes", type=int, default=128)
    pa.add_argument("--network", choices=["unix", "tcp"], default="unix")
    pa.add_argument("--output", required=True)
    pa.add_argument("--pg-prefix", default=str(base / "pg"))
    pa.add_argument("--owner-bin", default=str(base / "owner"))
    pa.add_argument("--include-pgwire", action="store_true")
    pa.add_argument("--pgwire-bin", default=None)
    pa.add_argument("--pgwire-durability", choices=["command-wal-durable", "durable", "relaxed", "fast"], default="command-wal-durable")
    pa.add_argument("--native-sql-bin", default=None)
    pa.add_argument("--no-crashes", action="store_true")
    pa.add_argument("--no-direct", action="store_true", help=argparse.SUPPRESS)
    pa.add_argument("--baseline-compat", action="store_true")
    pa.add_argument("--mixed", action="store_true")
    a = pa.parse_args()
    if a.payload_bytes < 9:
        pa.error("--payload-bytes must be >= 9 (8-byte row-ID prefix + >=1 mutable suffix byte)")

    pgwire_bin = a.pgwire_bin or (str(base / "treedb-pgwire") if a.include_pgwire else None)

    out = Path(a.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    prefix = Path(a.pg_prefix).resolve()
    args = SimpleNamespace(
        pg_bindir=prefix / "usr/lib/postgresql/17/bin",
        pg_sharedir=prefix / "usr/share/postgresql/17",
        work_dir=out,
        output=out,
    )
    os.environ["FDWIPC_SECRET"] = secrets.token_hex(32)
    os.environ["LIBPQ"] = os.environ.get("LIBPQ", "libpq.so.5")
    with tempfile.TemporaryDirectory(dir=out, prefix="owner-") as td:
        own = Owner(td, a.network, out, a.owner_bin)
        own.start()
        pgwire_srv = None
        pgwire_cluster = None
        if pgwire_bin:
            pgwire_srv = PGWireServer(td, out, pgwire_bin, durability=a.pgwire_durability, default_engine="row")
            pgwire_srv.start()
            pgwire_cluster = PGWireCluster(pgwire_srv.port)
        try:
            with Cluster(args, "ipc") as cluster:
                with cluster.connection() as c:
                    c.query(f"CREATE TABLE heap_t ({schema}, PRIMARY KEY (id))")
                    c.query("CREATE INDEX heap_t_bucket_id ON heap_t (bucket, id)")
                    c.query("CREATE EXTENSION treedb_ipc")
                    c.query("CREATE SERVER svc FOREIGN DATA WRAPPER treedb_ipc")
                    for tbl, store in [("ipc_t", "bench"), ("ipc_echo", "echo")]:
                        c.query(f"CREATE FOREIGN TABLE {tbl} ({schema}) SERVER svc OPTIONS (store '{store}')")
                if pgwire_cluster is not None:
                    with pgwire_cluster.connection() as c:
                        c.query("CREATE TABLE pgwire_t (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)")
                        c.query("CREATE INDEX idx_bucket ON pgwire_t (bucket, id)")
                correctness(cluster, own, check_v2=not a.baseline_compat)
                probe(cluster, a.network)
                for t in ("heap_t", "ipc_t"):
                    with cluster.connection() as c:
                        seed(c, t, a.rows, a.payload_bytes)
                emit(op="disk_footprint", table="ipc_t", rows=a.rows, payload_bytes=a.payload_bytes, bytes=dir_bytes(Path(td) / "db"))
                if pgwire_cluster is not None:
                    with pgwire_cluster.connection() as c:
                        seed(c, "pgwire_t", a.rows, a.payload_bytes)
                    pgw_raw = dir_bytes(pgwire_srv.db_dir)
                    pgw_excl = dir_bytes_excl_wal(pgwire_srv.db_dir)
                    emit(
                        op="disk_footprint",
                        table="pgwire_t",
                        engine="treedb_pgwire",
                        rows=a.rows,
                        payload_bytes=a.payload_bytes,
                        bytes=pgw_raw,
                        disk_mib=round(pgw_raw / (1024 * 1024), 2),
                        wal_excluded_bytes=pgw_excl,
                        wal_excluded_disk_mib=round(pgw_excl / (1024 * 1024), 2),
                    )
                ops = ["point", "hot", "range8", "range128", "secondary", "secondary_keyonly", "update"]
                for r in range(a.reps):
                    for clients in [1, 4]:
                        for op in ops:
                            ts = ["heap_t", "ipc_t"]
                            if pgwire_cluster is not None:
                                ts.append("pgwire_t")
                            if op == "point":
                                ts += ["sql_echo", "ipc_echo"]
                            elif op in ("range8", "range128", "secondary", "secondary_keyonly") and a.payload_bytes == 128:
                                ts += ["sql_echo"]
                                if not a.baseline_compat:
                                    ts += ["ipc_echo"]
                            if r % 2:
                                ts.reverse()
                            for t in ts:
                                n = max(10, a.iterations // (4 if op.startswith("range") or op.startswith("secondary") else 6 if op == "update" else 1))
                                target_cluster = pgwire_cluster if t == "pgwire_t" else cluster
                                cell(target_cluster, t, op, clients, a.rows, n, r, a.payload_bytes)
                    if a.mixed:
                        mixed_tables = ["heap_t", "ipc_t"]
                        if pgwire_cluster is not None:
                            mixed_tables.append("pgwire_t")
                        if r % 2:
                            mixed_tables.reverse()
                        for t in mixed_tables:
                            target_cluster = pgwire_cluster if t == "pgwire_t" else cluster
                            mixed_cell(target_cluster, t, a.rows, max(20, a.iterations // 4), r, a.payload_bytes)
                if not a.no_crashes:
                    crash(cluster, own, out)
                    edge(cluster, own, out)
        finally:
            if pgwire_srv is not None:
                pgwire_srv.stop()
            own.stop()

    if a.native_sql_bin:
        run_native_sql_bench(a.native_sql_bin, a.rows, a.iterations, a.reps, a.payload_bytes, a.mixed)
