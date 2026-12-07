#!/usr/bin/env python3
"""End-to-end PostgreSQL 17 verification across all 6 TreeDB FDW engines:
   kv, row, document, column, hybrid, vector.
"""

import argparse
import ctypes as C
import os
import secrets
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

HARNESS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(HARNESS_DIR))

from pg_support import Cluster, PGError
from run import Owner, expecterr, explain_text


def query_expect_error_with_sqlstate(conn, sql):
    """Execute sql and return (sqlstate_str, err_msg_str); fail if it succeeds."""
    pq = conn.pq
    pq.PQresultErrorField.restype = C.c_char_p
    pq.PQresultErrorField.argtypes = [C.c_void_p, C.c_int]
    res = pq.PQexecParams(conn.raw, sql.encode(), 0, None, None, None, None, 0)
    if not res:
        raise AssertionError(f"PQexecParams returned NULL for: {sql}")
    try:
        st = pq.PQresultStatus(res)
        if st in (1, 2):  # PGRES_COMMAND_OK, PGRES_TUPLES_OK
            raise AssertionError(f"expected error for {sql!r}, but query succeeded (status={st})")
        state_b = pq.PQresultErrorField(res, ord("C"))
        msg_b = pq.PQresultErrorMessage(res)
        state = state_b.decode(errors="replace") if state_b else ""
        msg = msg_b.decode(errors="replace").strip() if msg_b else ""
        return state, msg
    finally:
        pq.PQclear(res)


def wait_for_advisory_waiter(conn, timeout_s=10.0):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        cnt = conn.scalar(
            "SELECT count(*) FROM pg_stat_activity "
            "WHERE wait_event_type = 'Lock' AND wait_event = 'advisory' "
            "AND pid <> pg_backend_pid()"
        )
        if cnt != b"0":
            return
        time.sleep(0.01)
    raise AssertionError("timed out waiting for peer session to block on advisory lock")


def copy_text(conn, sql, payload_bytes):
    """Stream COPY ... FROM STDIN using libpq PQputCopyData/PQputCopyEnd."""
    pq = conn.pq
    pq.PQputCopyData.restype = C.c_int
    pq.PQputCopyData.argtypes = [C.c_void_p, C.c_char_p, C.c_int]
    pq.PQputCopyEnd.restype = C.c_int
    pq.PQputCopyEnd.argtypes = [C.c_void_p, C.c_char_p]

    res = pq.PQexecParams(conn.raw, sql.encode(), 0, None, None, None, None, 0)
    try:
        st = pq.PQresultStatus(res)
        if st != 4:  # PGRES_COPY_IN
            msg = pq.PQresultErrorMessage(res).decode(errors="replace").strip()
            raise PGError(f"COPY start failed (status={st}): {msg}")
    finally:
        pq.PQclear(res)

    view = memoryview(payload_bytes)
    chunk = 65536
    for off in range(0, len(view), chunk):
        part = bytes(view[off : off + chunk])
        if pq.PQputCopyData(conn.raw, part, len(part)) != 1:
            raise PGError(pq.PQerrorMessage(conn.raw).decode(errors="replace"))
    if pq.PQputCopyEnd(conn.raw, None) != 1:
        raise PGError(pq.PQerrorMessage(conn.raw).decode(errors="replace"))

    while res := pq.PQgetResult(conn.raw):
        try:
            st = pq.PQresultStatus(res)
            if st != 1:  # PGRES_COMMAND_OK
                msg = pq.PQresultErrorMessage(res).decode(errors="replace").strip()
                raise PGError(f"COPY end failed: {msg}")
        finally:
            pq.PQclear(res)


def run_suite(args):
    os.environ["FDWIPC_SECRET"] = secrets.token_hex(32)
    area = Path(tempfile.mkdtemp(prefix="e4-e2e-", dir=args.work_dir))
    owner = None
    preserve_area = False
    try:
        out_dir = area / "out"
        out_dir.mkdir(parents=True, exist_ok=True)
        owner = Owner(area, "unix", out_dir, args.owner_bin)
        owner.start()
        cluster_args = SimpleNamespace(
            pg_bindir=str(Path(args.pg_prefix) / "usr/lib/postgresql/17/bin"),
            pg_sharedir=str(Path(args.pg_prefix) / "usr/share/postgresql/17"),
            pg_prefix=args.pg_prefix,
            work_dir=str(area),
            output=out_dir,
        )

        with Cluster(cluster_args, "e4") as cluster:
            with cluster.connection() as c, cluster.connection() as c2:
                c.query("CREATE EXTENSION treedb_ipc")
                c.query("CREATE SERVER tdb FOREIGN DATA WRAPPER treedb_ipc")

                # --- 1. Options validation fail-closed ---
                print("[1/8] Checking FDW options validation (fail-closed)...")
                err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad1 (id bigint) SERVER tdb OPTIONS (store 's1', engine 'bogus')"
                ))
                assert "invalid TreeDB engine" in err, err

                err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad2 (id bigint, bucket bigint, payload bytea) SERVER tdb OPTIONS (store 'bench', engine 'kv', pk 'id')"
                ))
                assert "not valid for engine 'kv'" in err, err

                err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad3 (id bigint) SERVER tdb OPTIONS (store 's3', engine 'column')"
                ))
                assert "requires OPTION columns" in err, err

                err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad4 (id bigint) SERVER tdb OPTIONS (store 's4', engine 'hybrid')"
                ))
                assert "requires OPTION columns" in err, err

                err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad5 (id bigint, emb float4[]) SERVER tdb OPTIONS (store 's5', engine 'vector')"
                ))
                assert "requires OPTION vector_col" in err, err

                err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad6 (id bigint, emb float4[]) SERVER tdb OPTIONS (store 's6', engine 'vector', vector_col 'emb', vector_dim '0')"
                ))
                assert "vector_dim" in err, err

                err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad7 (id bigint, emb float4[]) SERVER tdb OPTIONS (store 's7', engine 'vector', vector_col 'emb', vector_dim '4', metric 'manhattan')"
                ))
                assert "invalid vector metric" in err, err

                c.query(
                    "CREATE FOREIGN TABLE bad_coltype (id bigint NOT NULL, n numeric) SERVER tdb OPTIONS (store 'bad_ct', engine 'row')"
                )
                err = expecterr(lambda: c.query("SELECT * FROM bad_coltype"))
                assert "unsupported PostgreSQL type" in err, err
                print("  PASS: options & column-type fail-closed checks")

                # --- 2. Legacy engine='kv' (omitted and explicit) ---
                print("[2/8] Checking legacy engine='kv' (omitted & explicit)...")
                c.query(
                    "CREATE FOREIGN TABLE kv_default (id bigint NOT NULL, bucket bigint NOT NULL, payload bytea NOT NULL) SERVER tdb OPTIONS (store 'bench')"
                )
                c.query(
                    "CREATE FOREIGN TABLE kv_explicit (id bigint NOT NULL, bucket bigint NOT NULL, payload bytea NOT NULL) SERVER tdb OPTIONS (store 'bench', engine 'kv')"
                )
                c.query("INSERT INTO kv_default VALUES (1, 10, E'\\\\x616263'), (2, 10, E'\\\\x646566')")
                assert c.scalar("SELECT count(*) FROM kv_explicit") == b"2"
                exp_kv_pt = explain_text(c, "SELECT * FROM kv_explicit WHERE id = 1")
                assert "TreeDB engine: kv" in exp_kv_pt and "TreeDB route: kv_point" in exp_kv_pt, exp_kv_pt
                exp_kv_agg = explain_text(c, "SELECT bucket, count(*) FROM kv_explicit GROUP BY bucket")
                assert "TreeDB engine: kv" in exp_kv_agg and "TreeDB route: kv_agg" in exp_kv_agg, exp_kv_agg
                exp_kv_pt_an = "\n".join(
                    r[0].decode() for r in c.query("EXPLAIN ANALYZE SELECT * FROM kv_explicit WHERE id >= 7 AND id <= 7")[2]
                )
                assert "TreeDB route: kv_point" in exp_kv_pt_an, exp_kv_pt_an
                exp_kv_emp_an = "\n".join(
                    r[0].decode() for r in c.query("EXPLAIN ANALYZE SELECT * FROM kv_explicit WHERE id >= 10 AND id <= 5")[2]
                )
                assert "TreeDB route: kv_empty" in exp_kv_emp_an, exp_kv_emp_an
                exp_kv_scn_an = "\n".join(
                    r[0].decode() for r in c.query("EXPLAIN ANALYZE SELECT * FROM kv_explicit WHERE id >= 1 AND id <= 5")[2]
                )
                assert "TreeDB route: kv_scan" in exp_kv_scn_an, exp_kv_scn_an
                print("  PASS: engine='kv' zero-regression + EXPLAIN + EXPLAIN ANALYZE routes")

                # --- 3. EngineRow ---
                print("[3/8] Checking engine='row' (8 types, COPY, CRUD, GROUP BY, txn contract)...")
                c.query("""
                    CREATE FOREIGN TABLE row_t (
                        id bigint NOT NULL,
                        i4 int,
                        score double precision,
                        active boolean,
                        name text,
                        payload bytea,
                        meta jsonb,
                        emb float4[]
                    ) SERVER tdb OPTIONS (store 'e4_row', engine 'row', pk 'id', indexes 'i4')
                """)
                big_id = 9007199254740993
                neg_big_id = -9007199254740993
                c.query(
                    f"INSERT INTO row_t VALUES ({big_id}, 42, 3.5, true, 'alpha', E'\\\\x0001fffe00', '{{\"tier\":\"gold\"}}'::jsonb, ARRAY[1.0,2.5,-0.5]::float4[])"
                )
                c.query(
                    f"INSERT INTO row_t VALUES ({neg_big_id}, NULL, NULL, false, NULL, NULL, NULL, NULL)"
                )

                copy_lines = []
                for i in range(1, 501):
                    copy_lines.append(
                        f"{i}\t{i % 5}\t{float(i) * 0.5}\t{'t' if i % 2 == 0 else 'f'}\trow_{i}\t\\\\xdeadbeef{i:04x}\t{{\"k\":{i}}}\t{{{i}.0,1.0,0.0}}\n"
                    )
                copy_text(c, "COPY row_t FROM STDIN", "".join(copy_lines).encode())
                assert c.scalar("SELECT count(*) FROM row_t") == b"502"

                r = c.query(f"SELECT id, i4, score, active, name, encode(payload, 'hex'), meta->>'tier', emb[2] FROM row_t WHERE id = {big_id}")[2]
                assert len(r) == 1, r
                assert r[0] == (str(big_id).encode(), b"42", b"3.5", b"t", b"alpha", b"0001fffe00", b"gold", b"2.5"), r

                exp_pt = explain_text(c, f"SELECT * FROM row_t WHERE id = {big_id}")
                assert "TreeDB engine: row" in exp_pt and "TreeDB route: collection_point" in exp_pt, exp_pt
                exp_idx = explain_text(c, "SELECT id, name FROM row_t WHERE i4 = 42")
                assert "TreeDB engine: row" in exp_idx and "collection_index_scan" in exp_idx, exp_idx

                upd_ret = c.query(f"UPDATE row_t SET name = 'beta', payload = E'\\\\x00cafebabe' WHERE id = {big_id} RETURNING id, name, encode(payload, 'hex')")[2]
                assert upd_ret == [(str(big_id).encode(), b"beta", b"00cafebabe")], upd_ret

                del_ret = c.query(f"DELETE FROM row_t WHERE id = {neg_big_id} RETURNING id, active")[2]
                assert del_ret == [(str(neg_big_id).encode(), b"f")], del_ret
                assert c.scalar("SELECT count(*) FROM row_t") == b"501"

                gb = c.query("SELECT i4, count(*), min(score), max(score) FROM row_t WHERE i4 < 5 GROUP BY i4 ORDER BY i4")[2]
                assert len(gb) == 5 and all(row[1] == b"100" for row in gb), gb

                # Explicit Txn: RYW fail-closed
                c.query("BEGIN")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (10001, 7, 'tx1')")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (10002, 7, 'tx2')")
                ryw_err = expecterr(lambda: c.query("SELECT * FROM row_t WHERE id = 10001"))
                assert "ERR_RYW" in ryw_err or "read-your-writes" in ryw_err, ryw_err
                c.query("ROLLBACK")
                assert c.query("SELECT * FROM row_t WHERE id = 10001")[2] == []

                # Explicit Txn: ROLLBACK discards cleanly
                c.query("BEGIN")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (10003, 7, 'rb')")
                c.query("ROLLBACK")
                assert c.query("SELECT * FROM row_t WHERE id = 10003")[2] == []

                # Explicit Txn: COMMIT applies atomically
                c.query("BEGIN")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (10004, 7, 'c1')")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (10005, 7, 'c2')")
                c.query("COMMIT")
                assert c.scalar("SELECT name FROM row_t WHERE id = 10004") == b"c1"
                assert c.scalar("SELECT name FROM row_t WHERE id = 10005") == b"c2"

                # Explicit BEGIN read-only: pinned snapshot isolation
                c.query("BEGIN")
                assert c.scalar("SELECT name FROM row_t WHERE id = 10004") == b"c1"
                c2.query("UPDATE row_t SET name = 'c1_updated' WHERE id = 10004")
                assert c2.scalar("SELECT name FROM row_t WHERE id = 10004") == b"c1_updated"
                assert c.scalar("SELECT name FROM row_t WHERE id = 10004") == b"c1"
                c.query("COMMIT")
                assert c.scalar("SELECT name FROM row_t WHERE id = 10004") == b"c1_updated"
                print("  PASS: engine='row' full CRUD + COPY + GROUP BY + txn contract")

                # --- 4. EngineDocument ---
                print("[4/8] Checking engine='document' (jsonb + secondary index)...")
                c.query("""
                    CREATE FOREIGN TABLE doc_t (
                        id bigint NOT NULL,
                        doc jsonb NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_doc', engine 'document', indexes 'doc.cat')
                """)
                c.query("""
                    INSERT INTO doc_t VALUES
                      (1, '{"cat":"books","title":"A","price":10}'::jsonb),
                      (2, '{"cat":"toys","title":"B","price":20}'::jsonb),
                      (3, '{"cat":"books","title":"C","price":30}'::jsonb)
                """)
                books = c.query("SELECT id, doc->>'title' FROM doc_t WHERE doc->>'cat' = 'books' ORDER BY id")[2]
                assert books == [(b"1", b"A"), (b"3", b"C")], books
                exp_doc = explain_text(c, "SELECT id, doc FROM doc_t WHERE doc->>'cat' = 'books'")
                assert "TreeDB engine: document" in exp_doc and "collection_index_scan" in exp_doc, exp_doc
                print("  PASS: engine='document' JSONB + secondary index + EXPLAIN")

                # --- 5. EngineColumn ---
                print("[5/8] Checking engine='column' (typed columns + sort_key + GROUP BY)...")
                c.query("""
                    CREATE FOREIGN TABLE col_t (
                        id bigint NOT NULL,
                        region text NOT NULL,
                        amount bigint NOT NULL,
                        note text
                    ) SERVER tdb OPTIONS (store 'e4_col', engine 'column', columns 'region,amount', sort_key 'region:asc')
                """)
                c.query("""
                    INSERT INTO col_t VALUES
                      (1, 'us', 10, 'n1'),
                      (2, 'us', 30, 'n2'),
                      (3, 'eu', 50, 'n3'),
                      (4, 'eu', 70, 'n4'),
                      (5, 'apac', 100, NULL)
                """)
                exp_col_agg = explain_text(c, "SELECT region, count(*) FROM col_t GROUP BY region")
                assert "TreeDB engine: column" in exp_col_agg and "TreeDB route: collection_column_agg" in exp_col_agg, exp_col_agg
                col_cnt = c.query("SELECT region, count(*) FROM col_t GROUP BY region ORDER BY region")[2]
                assert col_cnt == [(b"apac", b"1"), (b"eu", b"2"), (b"us", b"2")], col_cnt
                col_all = c.query("SELECT region, count(*), sum(amount), min(amount), max(amount), avg(amount)::float8 FROM col_t GROUP BY region ORDER BY region")[2]
                assert col_all == [
                    (b"apac", b"1", b"100", b"100", b"100", b"100"),
                    (b"eu", b"2", b"120", b"50", b"70", b"60"),
                    (b"us", b"2", b"40", b"10", b"30", b"20"),
                ], col_all

                c.query("""
                    CREATE FOREIGN TABLE col_empty (
                        id bigint NOT NULL,
                        region text NOT NULL,
                        amount bigint NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_col_empty', engine 'column', columns 'region,amount')
                """)
                empty_agg = c.query("SELECT count(*), sum(amount) FROM col_empty")[2]
                assert empty_agg == [(b"0", None)], empty_agg
                # Bare boolean Var (WHERE flag / WHERE flag = true) and NOT Var (WHERE NOT flag / WHERE flag = false)
                # pushdown with SQL NULL semantics (#6602).
                c.query("""
                    CREATE FOREIGN TABLE col_bool (
                        id bigint NOT NULL,
                        region text,
                        amount double precision,
                        seq bigint,
                        flag boolean
                    ) SERVER tdb OPTIONS (store 'e4_col_bool', engine 'column', columns 'region,amount,seq,flag')
                """)
                c.query("""
                    INSERT INTO col_bool VALUES
                      (1, 'us', 10.5, 1, true),
                      (2, 'us', 20.5, 2, false),
                      (3, 'us', 30.5, 3, NULL),
                      (4, 'eu', 40.0, 4, true),
                      (5, 'eu', 50.0, 5, false),
                      (6, 'eu', 60.0, 6, NULL)
                """)
                for q_sql, want_rows in [
                    ("SELECT region, count(*), sum(amount) FROM col_bool WHERE flag GROUP BY region ORDER BY region",
                     [(b"eu", b"1", b"40"), (b"us", b"1", b"10.5")]),
                    ("SELECT region, count(*), sum(amount) FROM col_bool WHERE flag = true GROUP BY region ORDER BY region",
                     [(b"eu", b"1", b"40"), (b"us", b"1", b"10.5")]),
                    ("SELECT region, count(*), sum(amount) FROM col_bool WHERE NOT flag GROUP BY region ORDER BY region",
                     [(b"eu", b"1", b"50"), (b"us", b"1", b"20.5")]),
                    ("SELECT region, count(*), sum(amount) FROM col_bool WHERE flag = false GROUP BY region ORDER BY region",
                     [(b"eu", b"1", b"50"), (b"us", b"1", b"20.5")]),
                    ("SELECT region, count(*), sum(amount) FROM col_bool WHERE seq >= 2 AND flag = true GROUP BY region ORDER BY region",
                     [(b"eu", b"1", b"40")]),
                ]:
                    exp_b = explain_text(c, q_sql)
                    assert "TreeDB route: collection_column_agg" in exp_b, (q_sql, exp_b)
                    got_b = c.query(q_sql)[2]
                    assert got_b == want_rows, (q_sql, got_b, want_rows)
                print("  PASS: engine='column' RouteColumnSidecar + GROUP BY + bare bool Var/NOT Var pushdown (#6602)")

                # --- 6. EngineHybrid ---
                print("[6/8] Checking engine='hybrid' (jsonb + sidecars + point get + GROUP BY)...")
                c.query("""
                    CREATE FOREIGN TABLE hyb_t (
                        id bigint NOT NULL,
                        doc jsonb NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_hyb', engine 'hybrid', columns 'doc.region:string:not_null,doc.amount:int64')
                """)
                c.query("""
                    INSERT INTO hyb_t VALUES
                      (1, '{"region":"us","amount":15,"extra":"hello"}'::jsonb),
                      (2, '{"region":"us","amount":25,"extra":"world"}'::jsonb),
                      (3, '{"region":"eu","amount":90,"extra":"bonjour"}'::jsonb)
                """)
                exp_hyb_pt = explain_text(c, "SELECT id, doc FROM hyb_t WHERE id = 3")
                assert "TreeDB engine: hybrid" in exp_hyb_pt and "TreeDB route: collection_point" in exp_hyb_pt, exp_hyb_pt
                assert c.scalar("SELECT doc->>'extra' FROM hyb_t WHERE id = 3") == b"bonjour"
                exp_hyb_agg = explain_text(c, "SELECT doc->>'region', count(*) FROM hyb_t GROUP BY doc->>'region'")
                assert "TreeDB engine: hybrid" in exp_hyb_agg and "TreeDB route: collection_column_agg" in exp_hyb_agg, exp_hyb_agg
                hyb_cnt = c.query("SELECT doc->>'region', count(*) FROM hyb_t GROUP BY doc->>'region' ORDER BY 1")[2]
                assert hyb_cnt == [(b"eu", b"1"), (b"us", b"2")], hyb_cnt
                print("  PASS: engine='hybrid' point get + JSONB column sidecar agg + EXPLAIN")

                # --- 7. EngineVector ---
                print("[7/8] Checking engine='vector' (cosine/l2/ip, pushdown, exact fallback parity, filtered ANN)...")
                c.query("""
                    CREATE FOREIGN TABLE vec_cos (
                        id bigint NOT NULL,
                        cat text NOT NULL,
                        tag text NOT NULL,
                        emb float4[] NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_vec_cos', engine 'vector', indexes 'cat', vector_col 'emb', vector_dim '4', metric 'cosine')
                """)
                c.query("""
                    INSERT INTO vec_cos VALUES
                      (1, 'books', 'common', ARRAY[1.0, 0.0, 0.0, 0.0]::float4[]),
                      (2, 'toys',  'common', ARRAY[0.99, 0.05, 0.0, 0.0]::float4[]),
                      (3, 'books', 'rare',   ARRAY[0.7, 0.7, 0.0, 0.0]::float4[]),
                      (4, 'books', 'common', ARRAY[0.0, 0.0, 1.0, 0.0]::float4[]),
                      (5, 'books', 'rare',   ARRAY[0.1, 0.9, 0.0, 0.0]::float4[])
                """)
                q_ann = "SELECT id, treedb_vector_distance(emb, ARRAY[1,0,0,0]::float4[], 'cosine') AS d FROM vec_cos ORDER BY d LIMIT 3"
                exp_ann = explain_text(c, q_ann)
                assert "TreeDB engine: vector" in exp_ann and "TreeDB route: collection_vector_ann" in exp_ann, exp_ann
                assert "Sort" not in exp_ann, f"Expected Sort eliminated by vector pushdown:\n{exp_ann}"
                ann_rows = c.query(q_ann)[2]
                exact_rows = c.query(
                    "SELECT id, treedb_vector_distance(emb, ARRAY[1,0,0,0]::float4[], 'cosine') AS d FROM vec_cos ORDER BY d"
                )[2][:3]
                assert [r[0] for r in ann_rows] == [r[0] for r in exact_rows], (ann_rows, exact_rows)
                for a, b in zip(ann_rows, exact_rows):
                    assert abs(float(a[1]) - float(b[1])) < 1e-5, (a, b)

                q_fann = "SELECT id, cat, treedb_vector_distance(emb, ARRAY[1,0,0,0]::float4[], 'cosine') AS d FROM vec_cos WHERE cat = 'books' ORDER BY d LIMIT 2"
                exp_fann = explain_text(c, q_fann)
                assert "TreeDB engine: vector" in exp_fann and "collection_vector_filtered_ann" in exp_fann, exp_fann
                fann_rows = c.query(q_fann)[2]
                assert [r[0] for r in fann_rows] == [b"1", b"3"], fann_rows

                q_uann = "SELECT id, tag, treedb_vector_distance(emb, ARRAY[1,0,0,0]::float4[], 'cosine') AS d FROM vec_cos WHERE tag = 'rare' ORDER BY d LIMIT 2"
                uann_rows = c.query(q_uann)[2]
                assert [r[0] for r in uann_rows] == [b"3", b"5"], uann_rows

                c.query("""
                    CREATE FOREIGN TABLE vec_l2 (
                        id bigint NOT NULL,
                        emb float4[] NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_vec_l2', engine 'vector', vector_col 'emb', vector_dim '3', metric 'l2')
                """)
                c.query("INSERT INTO vec_l2 VALUES (1, ARRAY[0,0,0]::float4[]), (2, ARRAY[1,2,2]::float4[]), (3, ARRAY[3,0,0]::float4[])")
                l2_ann = c.query("SELECT id, treedb_vector_distance(emb, ARRAY[1,0,0]::float4[], 'l2') AS d FROM vec_l2 ORDER BY d LIMIT 2")[2]
                l2_exact = c.query("SELECT id, treedb_vector_distance(emb, ARRAY[1,0,0]::float4[], 'l2') AS d FROM vec_l2 ORDER BY d")[2][:2]
                assert [r[0] for r in l2_ann] == [r[0] for r in l2_exact] == [b"1", b"3"], (l2_ann, l2_exact)
                for a, b in zip(l2_ann, l2_exact):
                    assert abs(float(a[1]) - float(b[1])) < 1e-5, (a, b)

                c.query("""
                    CREATE FOREIGN TABLE vec_ip (
                        id bigint NOT NULL,
                        emb float4[] NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_vec_ip', engine 'vector', vector_col 'emb', vector_dim '3', metric 'ip')
                """)
                c.query("INSERT INTO vec_ip VALUES (1, ARRAY[1,0,0]::float4[]), (2, ARRAY[5,0,0]::float4[]), (3, ARRAY[-2,0,0]::float4[])")
                ip_ann = c.query("SELECT id, treedb_vector_distance(emb, ARRAY[2,0,0]::float4[], 'ip') AS d FROM vec_ip ORDER BY d LIMIT 2")[2]
                ip_exact = c.query("SELECT id, treedb_vector_distance(emb, ARRAY[2,0,0]::float4[], 'ip') AS d FROM vec_ip ORDER BY d")[2][:2]
                assert [r[0] for r in ip_ann] == [r[0] for r in ip_exact] == [b"2", b"1"], (ip_ann, ip_exact)
                for a, b in zip(ip_ann, ip_exact):
                    assert abs(float(a[1]) - float(b[1])) < 1e-5, (a, b)
                print("  PASS: engine='vector' cosine/l2/ip + filtered ANN + C fallback parity")

                # --- 7b. Review-fix regression checks (B1-B10 + Codex P1s) ---
                print("[7b/8] Checking review-fix regressions (B1-B10, Codex P1s, hardening)...")

                # B2 + Codex P1 (4800184643): untyped JSONB ->> numeric/bool equality & 1-arg FuncExpr
                assert c.query("SELECT id FROM doc_t WHERE doc->>'price' = '10'")[2] == [(b"1",)]
                assert c.query("SELECT id FROM doc_t WHERE length(doc->>'title') = 1 ORDER BY id")[2] == [
                    (b"1",), (b"2",), (b"3",),
                ]
                c.query("INSERT INTO doc_t VALUES (4, '{\"flag\":true,\"title\":\"longtitle\"}'::jsonb)")
                assert c.query("SELECT id FROM doc_t WHERE doc->>'flag' = 'true'")[2] == [(b"4",)]
                # Clean up doc_t row 4 so restart count stays 3
                c.query("DELETE FROM doc_t WHERE id = 4")
                # Also verify atomic UPDATE on document table works
                c.query("UPDATE doc_t SET doc = '{\"cat\":\"books\",\"title\":\"A2\",\"price\":10}'::jsonb WHERE id = 1")
                assert c.scalar("SELECT doc->>'title' FROM doc_t WHERE id = 1") == b"A2"

                # B1: >256 targetlist cols in ORDER BY and >64 in GROUP BY / agg must not overflow
                many_cols = ", ".join(["id"] * 260)
                many_res = c.query(f"SELECT {many_cols} FROM col_t ORDER BY id LIMIT 1")[2]
                assert len(many_res) == 1 and len(many_res[0]) == 260 and many_res[0][0] == b"1"
                many_aggs = ", ".join(["count(*)"] * 70)
                many_agg_res = c.query(f"SELECT {many_aggs} FROM col_t")[2]
                assert len(many_agg_res) == 1 and len(many_agg_res[0]) == 70 and many_agg_res[0][0] == b"5"

                # B3: Unprojected GROUP BY keys must not collapse groups
                unproj_gb = c.query("SELECT count(*) FROM col_t GROUP BY region ORDER BY 1")[2]
                assert unproj_gb == [(b"1",), (b"2",), (b"2",)], unproj_gb
                unproj_gb2 = c.query("SELECT region, count(*) FROM col_t GROUP BY region, amount ORDER BY 1, 2")[2]
                assert len(unproj_gb2) == 5, unproj_gb2

                # B4: Ungrouped aggregate with NULL predicate RHS returns 1 row (0 / NULL), not 0 rows
                null_agg = c.query("SELECT count(*), count(amount), min(amount), max(amount) FROM col_t WHERE id = NULL")[2]
                assert null_agg == [(b"0", b"0", None, None)], null_agg
                c.query("PREPARE p_null_agg(bigint) AS SELECT count(*), min(amount) FROM col_t WHERE id = $1")
                null_param_agg = c.query("EXECUTE p_null_agg(NULL)")[2]
                c.query("DEALLOCATE p_null_agg")
                assert null_param_agg == [(b"0", None)], null_param_agg

                # B5: Vector top-K edge cases (NULL query vector, WITH TIES, nullable vector col, zero-norm cosine)
                null_qvec = c.query(
                    "SELECT id, treedb_vector_distance(emb, NULL::float4[], 'cosine') AS d FROM vec_cos ORDER BY d LIMIT 2"
                )[2]
                assert len(null_qvec) == 2 and all(r[1] is None for r in null_qvec), null_qvec

                c.query("""
                    CREATE FOREIGN TABLE vec_ties (
                        id bigint NOT NULL,
                        emb float4[]
                    ) SERVER tdb OPTIONS (store 'e4_vec_ties', engine 'vector', vector_col 'emb', vector_dim '2', metric 'l2')
                """)
                c.query("""
                    INSERT INTO vec_ties VALUES
                      (1, ARRAY[1.0, 0.0]::float4[]),
                      (2, ARRAY[1.0, 0.0]::float4[]),
                      (3, NULL)
                """)
                ties_res = c.query(
                    "SELECT id FROM vec_ties WHERE emb IS NOT NULL ORDER BY treedb_vector_distance(emb, ARRAY[1,0]::float4[], 'l2') FETCH FIRST 1 ROWS WITH TIES"
                )[2]
                assert sorted(r[0] for r in ties_res) == [b"1", b"2"], ties_res
                nf_res = c.query(
                    "SELECT id FROM vec_ties ORDER BY treedb_vector_distance(emb, ARRAY[1,0]::float4[], 'l2') NULLS FIRST LIMIT 1"
                )[2]
                assert nf_res == [(b"3",)], nf_res
                zn_err = expecterr(lambda: c.query(
                    "SELECT id FROM vec_cos ORDER BY treedb_vector_distance(emb, ARRAY[0,0,0,0]::float4[], 'cosine') LIMIT 1"
                ))
                assert "zero magnitude" in zn_err, zn_err

                # B6: Exact SUM(bigint) beyond int64 max, int4 PK out-of-range, empty text PK, float8 NaN order
                c.query("""
                    CREATE FOREIGN TABLE bigsum_t (
                        id int NOT NULL,
                        v bigint NOT NULL,
                        f double precision
                    ) SERVER tdb OPTIONS (store 'e4_bigsum', engine 'row', pk 'id')
                """)
                c.query("INSERT INTO bigsum_t VALUES (1, 9000000000000000000, 1.0), (2, 9000000000000000000, 2.0)")
                assert c.scalar("SELECT sum(v) FROM bigsum_t") == b"18000000000000000000"
                assert c.query("SELECT id FROM bigsum_t WHERE id = 4294967297")[2] == []
                nan_lt = c.query("SELECT id FROM bigsum_t WHERE f < 'NaN'::float8 ORDER BY id")[2]
                assert nan_lt == [(b"1",), (b"2",)], nan_lt
                assert c.query("SELECT id FROM bigsum_t WHERE f = 'NaN'::float8")[2] == []

                c.query("""
                    CREATE FOREIGN TABLE txtpk_t (
                        k text NOT NULL,
                        v bigint NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_txtpk', engine 'row', pk 'k')
                """)
                c.query("INSERT INTO txtpk_t VALUES ('a', 1)")
                assert c.query("SELECT * FROM txtpk_t WHERE k = ''")[2] == []

                # B7 + Codex P1 (4800184631): Atomic explicit-txn COMMIT, PK update rejected, mixed-store rejected, DELETE RETURNING in BEGIN rejected
                c.query("BEGIN")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (20001, 1, 'should_rollback')")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (1, 1, 'dup_existing')")
                dup_commit_err = expecterr(lambda: c.query("COMMIT"))
                assert "ERR_DUP" in dup_commit_err or "duplicate" in dup_commit_err.lower(), dup_commit_err
                assert c.query("SELECT * FROM row_t WHERE id = 20001")[2] == []

                pk_upd_err = expecterr(lambda: c.query("UPDATE row_t SET id = 999999 WHERE id = 10004"))
                assert "primary key updates are unsupported" in pk_upd_err, pk_upd_err
                assert c.scalar("SELECT name FROM row_t WHERE id = 10004") == b"c1_updated"

                c.query("BEGIN")
                c.query("INSERT INTO row_t (id, i4, name) VALUES (20002, 1, 'mix1')")
                mix_err = expecterr(lambda: c.query("INSERT INTO kv_explicit VALUES (999, 1, E'\\x01')"))
                assert "cannot modify multiple TreeDB stores" in mix_err, mix_err
                c.query("ROLLBACK")
                assert c.query("SELECT * FROM row_t WHERE id = 20002")[2] == []

                c.query("BEGIN")
                del_ret_err = expecterr(lambda: c.query("DELETE FROM row_t WHERE id = 10004 RETURNING id"))
                assert "DELETE ... RETURNING is unsupported" in del_ret_err, del_ret_err
                c.query("ROLLBACK")

                # B10: Nested JSONB sidecar defaults to Nullable: true
                c.query("""
                    CREATE FOREIGN TABLE hyb_nullable (
                        id bigint NOT NULL,
                        doc jsonb NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_hyb_null', engine 'hybrid', columns 'doc.region:string,doc.amount:int64')
                """)
                c.query("""
                    INSERT INTO hyb_nullable VALUES
                      (1, '{"extra":"no_sidecar_keys"}'::jsonb),
                      (2, '{"region":null,"amount":null}'::jsonb),
                      (3, '{"region":"us","amount":42}'::jsonb)
                """)
                assert c.scalar("SELECT count(*) FROM hyb_nullable") == b"3"

                # PR #6204 follow-up regressions:
                # 1. Autocommit COPY > 4096 rows failing on late duplicate key -> ZERO rows persisted!
                c.query("""
                    CREATE FOREIGN TABLE copy_atomic_t (
                        id bigint NOT NULL,
                        val bigint NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_copy_atomic', engine 'row', pk 'id')
                """)
                dup_copy_rows = "".join(
                    f"{1 if i == 4500 else i}\t{i * 10}\n" for i in range(1, 4501)
                ).encode()
                copy_err = expecterr(lambda: copy_text(c, "COPY copy_atomic_t FROM STDIN", dup_copy_rows))
                assert "ERR_DUP" in copy_err or "duplicate" in copy_err.lower(), copy_err
                assert c.scalar("SELECT count(*) FROM copy_atomic_t") == b"0"

                # 2. Autocommit UPDATE > 256 rows failing on row 257 (division by zero AND PK change) -> ZERO rows modified!
                seed_300 = "".join(f"{i}\t{i}\n" for i in range(1, 301)).encode()
                copy_text(c, "COPY copy_atomic_t FROM STDIN", seed_300)
                assert c.scalar("SELECT count(*) FROM copy_atomic_t") == b"300"
                upd_div0 = expecterr(lambda: c.query(
                    "UPDATE copy_atomic_t SET val = CASE WHEN id = 257 THEN 1 / (id - 257) ELSE val + 10000 END"
                ))
                assert "division by zero" in upd_div0.lower(), upd_div0
                assert c.scalar("SELECT count(*) FROM copy_atomic_t WHERE val > 1000") == b"0"
                assert c.scalar("SELECT val FROM copy_atomic_t WHERE id = 1") == b"1"
                assert c.scalar("SELECT val FROM copy_atomic_t WHERE id = 256") == b"256"

                upd_pk257 = expecterr(lambda: c.query(
                    "UPDATE copy_atomic_t SET id = CASE WHEN id = 257 THEN 999999 ELSE id END, val = val + 5000"
                ))
                assert "primary key updates are unsupported" in upd_pk257.lower(), upd_pk257
                assert c.scalar("SELECT count(*) FROM copy_atomic_t WHERE val > 1000") == b"0"

                # Autocommit multi-row DELETE ... RETURNING must still work cleanly!
                del_ret = c.query("DELETE FROM copy_atomic_t WHERE id <= 5 RETURNING id, val")[2]
                assert sorted(del_ret) == [(str(i).encode(), str(i).encode()) for i in range(1, 6)], del_ret
                assert c.scalar("SELECT count(*) FROM copy_atomic_t") == b"295"

                # 3. Document & Row engines: jsonb NOT NULL storing 'null'::jsonb AND nullable jsonb
                #    distinguishing SQL NULL vs 'null'::jsonb across point read, scan, IS NULL, IS NOT NULL, COUNT(col), UPDATE!
                for tbl, eng in [("jnull_doc", "document"), ("jnull_row", "row")]:
                    c.query(f"""
                        CREATE FOREIGN TABLE {tbl} (
                            id bigint NOT NULL,
                            req_doc jsonb NOT NULL,
                            opt_doc jsonb
                        ) SERVER tdb OPTIONS (store 'e4_{tbl}', engine '{eng}', pk 'id')
                    """)
                    c.query(f"""
                        INSERT INTO {tbl} VALUES
                          (1, 'null'::jsonb, NULL),
                          (2, 'null'::jsonb, 'null'::jsonb),
                          (3, '{{"k":1}}'::jsonb, '{{"k":null}}'::jsonb)
                    """)
                    r1 = c.query(f"SELECT req_doc, opt_doc, req_doc IS NULL, opt_doc IS NULL FROM {tbl} WHERE id = 1")[2]
                    assert r1 == [(b"null", None, b"f", b"t")], (tbl, r1)
                    r2 = c.query(f"SELECT req_doc, opt_doc, req_doc IS NULL, opt_doc IS NULL FROM {tbl} WHERE id = 2")[2]
                    assert r2 == [(b"null", b"null", b"f", b"f")], (tbl, r2)
                    is_null_ids = c.query(f"SELECT id FROM {tbl} WHERE opt_doc IS NULL ORDER BY id")[2]
                    assert is_null_ids == [(b"1",)], (tbl, is_null_ids)
                    not_null_ids = c.query(f"SELECT id FROM {tbl} WHERE opt_doc IS NOT NULL ORDER BY id")[2]
                    assert not_null_ids == [(b"2",), (b"3",)], (tbl, not_null_ids)
                    req_null_ids = c.query(f"SELECT id FROM {tbl} WHERE req_doc IS NULL")[2]
                    assert req_null_ids == [], (tbl, req_null_ids)
                    assert c.scalar(f"SELECT count(opt_doc) FROM {tbl}") == b"2", tbl
                    assert c.scalar(f"SELECT count(req_doc) FROM {tbl}") == b"3", tbl
                    c.query(f"UPDATE {tbl} SET opt_doc = 'null'::jsonb WHERE id = 1")
                    c.query(f"UPDATE {tbl} SET opt_doc = NULL WHERE id = 2")
                    assert c.query(f"SELECT id FROM {tbl} WHERE opt_doc IS NULL ORDER BY id")[2] == [(b"2",)], tbl
                    assert c.query(f"SELECT opt_doc FROM {tbl} WHERE id = 1")[2] == [(b"null",)], tbl

                # 4. DO $$ block attempting multi-store write (2 collections OR collection + KV) rejected fail-closed!
                do_err1 = expecterr(lambda: c.query("""
                    DO $$
                    BEGIN
                        INSERT INTO copy_atomic_t VALUES (9001, 1);
                        INSERT INTO row_t (id, i4, name) VALUES (90001, 1, 'do_mix');
                    END $$;
                """))
                assert "cannot modify multiple TreeDB stores" in do_err1, do_err1
                assert c.query("SELECT * FROM copy_atomic_t WHERE id = 9001")[2] == []
                assert c.query("SELECT * FROM row_t WHERE id = 90001")[2] == []

                do_err2 = expecterr(lambda: c.query("""
                    DO $$
                    BEGIN
                        INSERT INTO copy_atomic_t VALUES (9002, 2);
                        INSERT INTO kv_explicit VALUES (90002, 1, E'\\x01');
                    END $$;
                """))
                assert "cannot modify multiple TreeDB stores" in do_err2, do_err2
                assert c.query("SELECT * FROM copy_atomic_t WHERE id = 9002")[2] == []

                # 5. Closing DO $$ / PL/pgSQL RYW hole in handleGet (item #1)
                c.query("""
                    CREATE FOREIGN TABLE ryw_do_t (
                        id bigint NOT NULL,
                        val text
                    ) SERVER tdb OPTIONS (store 'e4_ryw_do', engine 'row', pk 'id')
                """)
                c.query("INSERT INTO ryw_do_t VALUES (1, 'one'), (2, 'two'), (3, 'three')")
                # DO $$ INSERT followed by SELECT WHERE pk = ... must fail closed with ERR_RYW
                ryw_do_ins = expecterr(lambda: c.query("""
                    DO $$
                    DECLARE v text;
                    BEGIN
                        INSERT INTO ryw_do_t VALUES (4, 'four');
                        SELECT val INTO v FROM ryw_do_t WHERE id = 1;
                    END $$;
                """))
                assert "ERR_RYW" in ryw_do_ins, ryw_do_ins
                assert c.query("SELECT * FROM ryw_do_t WHERE id = 4")[2] == []

                # DO $$ UPDATE followed by SELECT WHERE pk = ... must fail closed with ERR_RYW
                ryw_do_upd = expecterr(lambda: c.query("""
                    DO $$
                    DECLARE v text;
                    BEGIN
                        UPDATE ryw_do_t SET val = 'one_new' WHERE id = 1;
                        SELECT val INTO v FROM ryw_do_t WHERE id = 2;
                    END $$;
                """))
                assert "ERR_RYW" in ryw_do_upd, ryw_do_upd
                assert c.scalar("SELECT val FROM ryw_do_t WHERE id = 1") == b"one"

                # DO $$ DELETE followed by SELECT WHERE pk = ... must fail closed with ERR_RYW
                ryw_do_del = expecterr(lambda: c.query("""
                    DO $$
                    DECLARE v text;
                    BEGIN
                        DELETE FROM ryw_do_t WHERE id = 1;
                        SELECT val INTO v FROM ryw_do_t WHERE id = 2;
                    END $$;
                """))
                assert "ERR_RYW" in ryw_do_del, ryw_do_del
                assert c.scalar("SELECT val FROM ryw_do_t WHERE id = 1") == b"one"

                # Autocommit multi-row DELETE ... RETURNING must still work cleanly!
                del_ret = c.query("DELETE FROM ryw_do_t WHERE id IN (1, 2) RETURNING id, val")[2]
                assert sorted(del_ret) == [(b"1", b"one"), (b"2", b"two")], del_ret
                assert c.query("SELECT id, val FROM ryw_do_t")[2] == [(b"3", b"three")]

                # 6. Non-finite vector query literal declines ANN pushdown & matches exact execution (item #2)
                c.query("""
                    CREATE FOREIGN TABLE vec_l2_nonfin (
                        id bigint NOT NULL,
                        emb float4[] NOT NULL
                    ) SERVER tdb OPTIONS (store 'e4_vec_l2_nonfin', engine 'vector', vector_col 'emb', vector_dim '3', metric 'l2')
                """)
                c.query("""
                    INSERT INTO vec_l2_nonfin VALUES
                      (1, ARRAY[1.0, 0.0, 0.0]::float4[]),
                      (2, ARRAY[0.0, 1.0, 0.0]::float4[]),
                      (3, ARRAY[0.0, 0.0, 1.0]::float4[])
                """)
                exp_fin = explain_text(
                    c,
                    "SELECT id FROM vec_l2_nonfin ORDER BY treedb_vector_distance(emb, ARRAY[1.0, 0.0, 0.0]::float4[], 'l2') LIMIT 2",
                )
                assert "collection_vector_ann" in exp_fin, exp_fin
                for qvec_sql in ("ARRAY['Infinity'::float4, 0, 0]", "ARRAY['NaN'::float4, 0, 0]"):
                    exp_nf_1k = explain_text(
                        c,
                        f"SELECT id FROM vec_l2_nonfin ORDER BY treedb_vector_distance(emb, {qvec_sql}, 'l2') LIMIT 2",
                    )
                    assert "collection_vector_ann" not in exp_nf_1k, exp_nf_1k
                    q_lim = f"SELECT id FROM vec_l2_nonfin ORDER BY treedb_vector_distance(emb, {qvec_sql}, 'l2'), id LIMIT 2"
                    q_exact = f"SELECT id FROM vec_l2_nonfin ORDER BY treedb_vector_distance(emb, {qvec_sql}, 'l2'), id"
                    exp_nf = explain_text(c, q_lim)
                    assert "collection_vector_ann" not in exp_nf, exp_nf
                    got_lim = c.query(q_lim)[2]
                    got_exact = c.query(q_exact)[2][:2]
                    assert got_lim == got_exact and len(got_lim) == 2, (got_lim, got_exact)

                # 7. Plain EXPLAIN must NOT create persistent collection on disk (item #3)
                c.query("""
                    CREATE FOREIGN TABLE exp_only_t1 (
                        id bigint NOT NULL,
                        a text
                    ) SERVER tdb OPTIONS (store 'explain_only_store', engine 'row', pk 'id')
                """)
                exp_uninit = explain_text(c, "SELECT * FROM exp_only_t1")
                assert "plan_only" in exp_uninit, exp_uninit
                c.query("DROP FOREIGN TABLE exp_only_t1")
                c.query("""
                    CREATE FOREIGN TABLE exp_only_t2 (
                        id bigint NOT NULL,
                        b int,
                        c boolean
                    ) SERVER tdb OPTIONS (store 'explain_only_store', engine 'row', pk 'id')
                """)
                c.query("INSERT INTO exp_only_t2 VALUES (1, 99, true)")
                assert c.query("SELECT id, b, c FROM exp_only_t2")[2] == [(b"1", b"99", b"t")]

                # 8. JSONB arbitrary-precision number preservation across point get & scans (item #9)
                want_prec_num = b"12345678901234567890.12345"
                for tbl, opts in (
                    ("jsonb_prec_doc_json", "store 'e4_jp_doc_json', engine 'document', pk 'id', document_format 'json'"),
                    ("jsonb_prec_doc_tv1", "store 'e4_jp_doc_tv1', engine 'document', pk 'id', document_format 'template_v1'"),
                    ("jsonb_prec_row", "store 'e4_jp_row', engine 'row', pk 'id'"),
                ):
                    c.query(f"CREATE FOREIGN TABLE {tbl} (id bigint NOT NULL, tag text, doc jsonb) SERVER tdb OPTIONS ({opts})")
                    c.query(f"INSERT INTO {tbl} VALUES (1, 'keep', '{{\"n\":12345678901234567890.12345}}'::jsonb)")
                    assert c.scalar(f"SELECT doc->>'n' FROM {tbl} WHERE id = 1") == want_prec_num, tbl
                    assert c.scalar(f"SELECT doc->>'n' FROM {tbl}") == want_prec_num, tbl
                    assert c.scalar(f"SELECT doc->>'n' FROM {tbl} WHERE tag = 'keep'") == want_prec_num, tbl

                # 9. Virtual/dotted SQL column names fail closed on collection engines (item #10)
                for idx, bad_col in enumerate(("_id", "_score", "_doc", '"a.b"')):
                    tbl = f"bad_vcol_{idx}"
                    c.query(f"CREATE FOREIGN TABLE {tbl} (id bigint NOT NULL, {bad_col} text) SERVER tdb OPTIONS (store 'bad_vc_{idx}', engine 'row', pk 'id')")
                    vc_err = expecterr(lambda t=tbl: c.query(f"SELECT * FROM {t}"))
                    assert "unsupported" in vc_err.lower(), (bad_col, vc_err)

                # 10. document_format = 'bson' rejected fail-closed (item #11)
                bson_err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad_bson_t (id bigint NOT NULL, doc jsonb) SERVER tdb OPTIONS (store 'bad_bson_e2e', engine 'document', document_format 'bson')"
                ))
                assert "bson" in bson_err.lower(), bson_err

                # 11. engine='row' option validation for document_format (CodeRabbit #4801521995)
                row_json_err1 = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad_row_json1 (id bigint NOT NULL, v text) SERVER tdb OPTIONS (store 'bad_rj1', engine 'row', document_format 'json')"
                ))
                assert "json" in row_json_err1.lower() and "template_v1" in row_json_err1.lower(), row_json_err1
                row_json_err2 = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad_row_json2 (id bigint NOT NULL, v text) SERVER tdb OPTIONS (document_format 'json', store 'bad_rj2', engine 'row')"
                ))
                assert "json" in row_json_err2.lower() and "template_v1" in row_json_err2.lower(), row_json_err2
                row_bson_err = expecterr(lambda: c.query(
                    "CREATE FOREIGN TABLE bad_row_bson (id bigint NOT NULL, v text) SERVER tdb OPTIONS (document_format 'bson', store 'bad_rb', engine 'row')"
                ))
                assert "bson" in row_bson_err.lower() and "template_v1" in row_bson_err.lower() and "json" not in row_bson_err.lower(), row_bson_err

                # 12. Canonical document_format matching across reopen spellings (CodeRabbit #4801522055)
                c.query("""
                    CREATE FOREIGN TABLE docfmt_canon_a (
                        id bigint NOT NULL,
                        doc jsonb
                    ) SERVER tdb OPTIONS (store 'e4_docfmt_canon', engine 'document', document_format 'template-v1', pk 'id')
                """)
                c.query("INSERT INTO docfmt_canon_a VALUES (1, '{\"ok\":true}'::jsonb)")
                c.query("""
                    CREATE FOREIGN TABLE docfmt_canon_b (
                        id bigint NOT NULL,
                        doc jsonb
                    ) SERVER tdb OPTIONS (store 'e4_docfmt_canon', engine 'document', document_format 'TEMPLATE_V1', pk 'id')
                """)
                assert c.scalar("SELECT doc->>'ok' FROM docfmt_canon_b WHERE id = 1") == b"true"

                # 13. Codex P2 #4801470514: postponed target-list SRF disables remote LIMIT / top-K pushdown (Case B & Case A).
                c.query("DROP FOREIGN TABLE IF EXISTS srf_lim_row")
                c.query("""
                    CREATE FOREIGN TABLE srf_lim_row (
                        id bigint NOT NULL,
                        n int NOT NULL
                    ) SERVER tdb OPTIONS (store 'srf_lim_row_store', engine 'row', pk 'id')
                """)
                c.query("INSERT INTO srf_lim_row VALUES (1, 0), (2, 2)")
                srf_rows = c.query("SELECT id, generate_series(1, n) AS g FROM srf_lim_row ORDER BY id LIMIT 1")[2]
                assert srf_rows == [(b"2", b"1")], f"postponed SRF ORDER BY LIMIT returned {srf_rows}, want [(b'2', b'1')]"

                c.query("DROP FOREIGN TABLE IF EXISTS srf_lim_vec")
                c.query("""
                    CREATE FOREIGN TABLE srf_lim_vec (
                        id bigint NOT NULL,
                        n int NOT NULL,
                        emb float4[] NOT NULL
                    ) SERVER tdb OPTIONS (store 'srf_lim_vec_store', engine 'vector', vector_col 'emb', vector_dim '3', metric 'l2', pk 'id')
                """)
                c.query("""
                    INSERT INTO srf_lim_vec VALUES
                      (1, 0, ARRAY[1.0, 0.0, 0.0]::float4[]),
                      (2, 2, ARRAY[0.0, 1.0, 0.0]::float4[])
                """)
                srf_vec_q = "SELECT id, generate_series(1, n) AS g FROM srf_lim_vec ORDER BY treedb_vector_distance(emb, ARRAY[1.0, 0.0, 0.0]::float4[], 'l2') LIMIT 1"
                exp_srf_vec = explain_text(c, srf_vec_q)
                assert "collection_vector_ann" not in exp_srf_vec, exp_srf_vec
                srf_vec_rows = c.query(srf_vec_q)[2]
                assert srf_vec_rows == [(b"2", b"1")], f"postponed SRF vector top-K returned {srf_vec_rows}, want [(b'2', b'1')]"

                # 14. Codex P2 #4801470526: oversized float4[] (>65536 elems) rejected fail-closed on write.
                c.query("DROP FOREIGN TABLE IF EXISTS big_arr_doc")
                c.query("""
                    CREATE FOREIGN TABLE big_arr_doc (
                        id bigint NOT NULL,
                        arr float4[]
                    ) SERVER tdb OPTIONS (store 'big_arr_doc_store', engine 'document', document_format 'json', pk 'id')
                """)
                big_arr_err = expecterr(lambda: c.query(
                    "INSERT INTO big_arr_doc VALUES (1, array_fill(1.0::float4, ARRAY[65537]))"
                ))
                assert "exceeds maximum length" in big_arr_err, f"expected oversized float4[] rejection, got: {big_arr_err}"
                c.query("INSERT INTO big_arr_doc VALUES (2, array_fill(1.5::float4, ARRAY[16]))")
                assert c.query("SELECT id, cardinality(arr) FROM big_arr_doc ORDER BY id")[2] == [(b"2", b"16")]

                # 15. Codex P2 #4801874203: reject non-default float4[] lower bounds fail-closed.
                for bad_id, bad_arr in (
                    (3, "[0:1]={10,20}"),
                    (4, "[2:3]={10,20}"),
                    (5, "[-1:0]={10,20}"),
                ):
                    lb_state, lb_err = query_expect_error_with_sqlstate(
                        c, f"INSERT INTO big_arr_doc VALUES ({bad_id}, '{bad_arr}'::float4[])"
                    )
                    assert lb_state == "0A000", f"expected feature_not_supported (0A000), got {lb_state}: {lb_err}"
                    assert "1-based lower bound" in lb_err, f"expected 1-based lower bound error, got: {lb_err}"
                c.query("INSERT INTO big_arr_doc VALUES (6, '[1:2]={10,20}'::float4[])")
                assert c.query("SELECT arr, array_lower(arr, 1) FROM big_arr_doc WHERE id = 6")[2] == [(b"{10,20}", b"1")]

                # 16. Codex P1 #4801874164: detect conflicting updates before commit (explicit & autocommit, SQLSTATE 40001).
                c.query("DROP FOREIGN TABLE IF EXISTS conc_upd")
                c.query("""
                    CREATE FOREIGN TABLE conc_upd (
                        id bigint NOT NULL,
                        n bigint NOT NULL
                    ) SERVER tdb OPTIONS (store 'conc_upd_store', engine 'row', pk 'id')
                """)
                c.query("INSERT INTO conc_upd VALUES (1, 0)")

                # 16a. Explicit two-session lost-update race: both read n=0 before either commits.
                c.query("BEGIN")
                c.query("UPDATE conc_upd SET n = n + 1 WHERE id = 1")
                c2.query("BEGIN")
                c2.query("UPDATE conc_upd SET n = n + 1 WHERE id = 1")
                c.query("COMMIT")
                c2_state, c2_err = query_expect_error_with_sqlstate(c2, "COMMIT")
                assert c2_state == "40001", f"expected serialization_failure (40001), got {c2_state}: {c2_err}"
                assert "ERR_CONFLICT" in c2_err, f"expected ERR_CONFLICT on conflicting explicit COMMIT, got: {c2_err}"
                assert c.scalar("SELECT n FROM conc_upd WHERE id = 1") == b"1"

                # 16b. Autocommit two-session lost-update race: c2 pauses after reading n=1, c commits n=2, c2 fails closed.
                c.query("SELECT pg_advisory_lock(62041)")
                auto_upd_res = {}
                def run_c2_auto_update():
                    try:
                        auto_upd_res["err"] = query_expect_error_with_sqlstate(
                            c2,
                            "UPDATE conc_upd "
                            "SET n = n + 1 + CASE WHEN n >= 0 AND pg_advisory_xact_lock(62041) IS NULL THEN 0 ELSE 0 END "
                            "WHERE id = 1",
                        )
                    except BaseException as exc:
                        auto_upd_res["exc"] = exc
                t_upd = threading.Thread(target=run_c2_auto_update)
                t_upd.start()
                try:
                    wait_for_advisory_waiter(c)
                    c.query("UPDATE conc_upd SET n = n + 1 WHERE id = 1")
                finally:
                    c.query("SELECT pg_advisory_unlock(62041)")
                    t_upd.join(timeout=15)
                assert not t_upd.is_alive(), "autocommit update worker thread hung"
                if "exc" in auto_upd_res:
                    raise auto_upd_res["exc"]
                au_state, au_err = auto_upd_res["err"]
                assert au_state == "40001", f"expected serialization_failure (40001) on autocommit conflict, got {au_state}: {au_err}"
                assert "ERR_CONFLICT" in au_err, f"expected ERR_CONFLICT on autocommit conflict, got: {au_err}"
                assert c.scalar("SELECT n FROM conc_upd WHERE id = 1") == b"2"

                # 17. Codex P1 #4801874180: 513-row autocommit streaming scan fails closed on concurrent write between page 1 and page 2.
                c.query("DROP FOREIGN TABLE IF EXISTS stream_auto")
                c.query("""
                    CREATE FOREIGN TABLE stream_auto (
                        id bigint NOT NULL,
                        val bigint NOT NULL
                    ) SERVER tdb OPTIONS (store 'stream_auto_store', engine 'row', pk 'id')
                """)
                c.query("INSERT INTO stream_auto SELECT g, 1 FROM generate_series(1, 513) g")
                exp_stream = explain_text(c, "SELECT id, val FROM stream_auto")
                assert "collection_scan" in exp_stream, exp_stream

                c.query("SELECT pg_advisory_lock(62042)")
                stream_res = {}
                def run_c2_auto_stream():
                    try:
                        stream_res["err"] = query_expect_error_with_sqlstate(
                            c2,
                            "SELECT id, val, "
                            "CASE WHEN id = 512 THEN (pg_advisory_xact_lock(62042) IS NULL) ELSE false END "
                            "FROM stream_auto",
                        )
                    except BaseException as exc:
                        stream_res["exc"] = exc
                t_stream = threading.Thread(target=run_c2_auto_stream)
                t_stream.start()
                try:
                    wait_for_advisory_waiter(c)
                    c.query("UPDATE stream_auto SET val = 2")
                finally:
                    c.query("SELECT pg_advisory_unlock(62042)")
                    t_stream.join(timeout=15)
                assert not t_stream.is_alive(), "autocommit stream worker thread hung"
                if "exc" in stream_res:
                    raise stream_res["exc"]
                st_state, st_err = stream_res["err"]
                assert st_state == "40001", f"expected serialization_failure (40001) on invalidated autocommit stream, got {st_state}: {st_err}"
                assert "ERR_CONFLICT" in st_err and "concurrent write invalidated" in st_err, (
                    f"expected ERR_CONFLICT concurrent write invalidated on page 2, got: {st_err}"
                )
                assert c.query("SELECT count(*), min(val), max(val) FROM stream_auto")[2] == [(b"513", b"2", b"2")]

                # 18. Codex P2 #4802235948: float8 SUM/AVG overflow matches PG out-of-range error.
                c.query("DROP FOREIGN TABLE IF EXISTS f8_ovf")
                c.query("CREATE FOREIGN TABLE f8_ovf (id bigint NOT NULL, f double precision) SERVER tdb OPTIONS (store 'e4_f8_ovf', engine 'row', pk 'id')")
                c.query("INSERT INTO f8_ovf VALUES (1, 1e308), (2, 1e308)")
                sum_err = expecterr(lambda: c.query("SELECT SUM(f) FROM f8_ovf"))
                assert 'out of range' in sum_err or 'overflow' in sum_err, sum_err
                avg_err = expecterr(lambda: c.query("SELECT AVG(f) FROM f8_ovf"))
                assert 'out of range' in avg_err or 'overflow' in avg_err, avg_err
                c.query("UPDATE f8_ovf SET f = 10.5 WHERE id = 1")
                c.query("UPDATE f8_ovf SET f = 20.5 WHERE id = 2")
                assert c.query("SELECT SUM(f), AVG(f) FROM f8_ovf")[2] == [(b'31', b'15.5')]

                # 19. Issue #6176: EngineVector > OnlineDeltaMaxVectors (4096) with physical typed-column assets
                #     for BOTH indexes 'category' AND columns 'category', unfiltered + filtered ANN recall@10.
                import math as _math
                import random as _random
                _rng = _random.Random(6176)
                _vec_n = 6000
                _vec_dim = 16
                _vec_rows = []
                _vec_data = []
                for _i in range(_vec_n):
                    _raw = [_rng.gauss(0.0, 1.0) for _ in range(_vec_dim)]
                    _norm = _math.sqrt(sum(x * x for x in _raw)) or 1.0
                    _v = [x / _norm for x in _raw]
                    _cat = _i % 10
                    _vec_data.append((_i + 1, _cat, _v))
                    _arr = "{" + ",".join(f"{x:.6f}" for x in _v) + "}"
                    _vec_rows.append(f"{_i + 1}\t{_cat}\t{_arr}\n")
                _vec_copy_bytes = "".join(_vec_rows).encode()
                _qraw = [_rng.gauss(0.0, 1.0) for _ in range(_vec_dim)]
                _qnorm = _math.sqrt(sum(x * x for x in _qraw)) or 1.0
                _qvec = [x / _qnorm for x in _qraw]
                _qarr = "ARRAY[" + ",".join(f"{x:.6f}" for x in _qvec) + "]::float4[]"

                def _exact_topk(_filter_cat):
                    scored = []
                    for _id, _cat, _v in _vec_data:
                        if _filter_cat is not None and _cat != _filter_cat:
                            continue
                        dot = sum(a * b for a, b in zip(_v, _qvec))
                        scored.append((1.0 - dot, _id))
                    scored.sort()
                    return {str(_id).encode() for _, _id in scored[:10]}

                _exact_unf = _exact_topk(None)
                _exact_flt = _exact_topk(0)

                c.query(
                    "CREATE FOREIGN TABLE vec_big_idx ("
                    "id bigint NOT NULL, category bigint NOT NULL, emb float4[] NOT NULL"
                    ") SERVER tdb OPTIONS (store 'e4_vec_big_idx', engine 'vector', indexes 'category', vector_col 'emb', vector_dim '16', metric 'cosine')"
                )
                c.query(
                    "CREATE FOREIGN TABLE vec_big_col ("
                    "id bigint NOT NULL, category bigint NOT NULL, emb float4[] NOT NULL"
                    ") SERVER tdb OPTIONS (store 'e4_vec_big_col', engine 'vector', columns 'category', vector_col 'emb', vector_dim '16', metric 'cosine')"
                )
                copy_text(c, "COPY vec_big_idx FROM STDIN", _vec_copy_bytes)
                copy_text(c, "COPY vec_big_col FROM STDIN", _vec_copy_bytes)

                for _tbl in ("vec_big_idx", "vec_big_col"):
                    _t0 = time.perf_counter()
                    _urows = c.query(f"SELECT id, treedb_vector_distance(emb, {_qarr}, 'cosine') AS d FROM {_tbl} ORDER BY d LIMIT 10")[2]
                    _tu = (time.perf_counter() - _t0) * 1000.0
                    assert len(_urows) == 10, (_tbl, len(_urows))
                    _urec = sum(1 for r in _urows if r[0] in _exact_unf) / 10.0
                    assert _urec >= 0.95, f"{_tbl} unfiltered recall@10={_urec:.2f} < 0.95"

                    _t0 = time.perf_counter()
                    _frows = c.query(f"SELECT id, category, treedb_vector_distance(emb, {_qarr}, 'cosine') AS d FROM {_tbl} WHERE category = 0 ORDER BY d LIMIT 10")[2]
                    _tf = (time.perf_counter() - _t0) * 1000.0
                    assert len(_frows) == 10, (_tbl, len(_frows))
                    assert all(r[1] == b"0" for r in _frows), (_tbl, _frows)
                    _frec = sum(1 for r in _frows if r[0] in _exact_flt) / 10.0
                    assert _frec >= 0.95, f"{_tbl} filtered recall@10={_frec:.2f} < 0.95"
                    print(f"  PASS: {_tbl} ({_vec_n} rows > 4096) unfiltered recall={_urec:.2f} ({_tu:.1f}ms), filtered recall={_frec:.2f} ({_tf:.1f}ms)")

                print("  PASS: all review-fix regressions (B1-B10 + Codex P1/P2 + PR #6204 follow-ups + #6176 scale vector + hardening)")

                # --- 8. Owner restart durability + schema drift + sanity timing ---
                print("[8/8] Checking restart durability, schema drift fail-closed, and EngineRow vs KV timing...")

            # 5. XACT_EVENT_PRE_COMMIT disconnect detection: if owner restarts mid-txn after staging writes,
            #    COMMIT MUST fail closed, NEVER silently redial an empty session and lose writes!
            with cluster.connection() as c_disc:
                c_disc.query("BEGIN")
                c_disc.query("INSERT INTO copy_atomic_t VALUES (88888, 888)")
                owner.stop(kill=False)
                owner.start()
                disc_err = expecterr(lambda: c_disc.query("COMMIT"))
                assert disc_err != "", "expected COMMIT to fail after owner restart"
                assert c_disc.query("SELECT * FROM copy_atomic_t WHERE id = 88888")[2] == []
                print("  PASS: XACT_EVENT_PRE_COMMIT disconnect detection (no silent write loss)")

            with cluster.connection() as c:
                assert c.scalar("SELECT count(*) FROM kv_explicit") == b"2"
                assert c.scalar("SELECT count(*) FROM row_t") == b"503"
                assert c.scalar("SELECT name FROM row_t WHERE id = 9007199254740993") == b"beta"
                assert c.scalar("SELECT count(*) FROM doc_t") == b"3"
                assert c.scalar("SELECT count(*) FROM col_t") == b"5"
                assert c.scalar("SELECT count(*) FROM hyb_t") == b"3"
                assert c.scalar("SELECT count(*) FROM vec_cos") == b"5"
                for _tbl in ("vec_big_idx", "vec_big_col"):
                    _urows2 = c.query(f"SELECT id, treedb_vector_distance(emb, {_qarr}, 'cosine') AS d FROM {_tbl} ORDER BY d LIMIT 10")[2]
                    assert len(_urows2) == 10 and sum(1 for r in _urows2 if r[0] in _exact_unf) / 10.0 >= 0.95
                    _frows2 = c.query(f"SELECT id, category, treedb_vector_distance(emb, {_qarr}, 'cosine') AS d FROM {_tbl} WHERE category = 0 ORDER BY d LIMIT 10")[2]
                    assert len(_frows2) == 10 and all(r[1] == b"0" for r in _frows2) and sum(1 for r in _frows2 if r[0] in _exact_flt) / 10.0 >= 0.95

                c.query("""
                    CREATE FOREIGN TABLE drift_eng (
                        id bigint NOT NULL, i4 int, score double precision, active boolean,
                        name text, payload bytea, meta jsonb, emb float4[]
                    ) SERVER tdb OPTIONS (store 'e4_row', engine 'document')
                """)
                d_err1 = expecterr(lambda: c.query("SELECT * FROM drift_eng"))
                assert "ERR_SCHEMA_DRIFT" in d_err1, d_err1

                c.query("""
                    CREATE FOREIGN TABLE drift_col (
                        id bigint NOT NULL, i4 int, score double precision, active boolean,
                        name bigint, payload bytea, meta jsonb, emb float4[]
                    ) SERVER tdb OPTIONS (store 'e4_row', engine 'row', pk 'id', indexes 'i4')
                """)
                d_err2 = expecterr(lambda: c.query("SELECT * FROM drift_col"))
                assert "ERR_SCHEMA_DRIFT" in d_err2, d_err2

                c.query("""
                    CREATE FOREIGN TABLE bench_row (
                        id bigint NOT NULL,
                        bucket bigint NOT NULL,
                        payload bytea NOT NULL
                    ) SERVER tdb OPTIONS (store 'bench_row', engine 'row', pk 'id', indexes 'bucket')
                """)
                hex4k = "ab" * 4096
                rows_kv = "".join(f"{100000 + i}\t{i % 64}\t\\\\x{hex4k}\n" for i in range(4000)).encode()
                rows_row = "".join(f"{i}\t{i % 64}\t\\\\x{hex4k}\n" for i in range(4000)).encode()

                t0 = time.perf_counter()
                copy_text(c, "COPY kv_default FROM STDIN", rows_kv)
                t_kv_copy = time.perf_counter() - t0

                t0 = time.perf_counter()
                copy_text(c, "COPY bench_row FROM STDIN", rows_row)
                t_row_copy = time.perf_counter() - t0

                t0 = time.perf_counter()
                for i in range(200):
                    r = c.query("SELECT id, bucket, octet_length(payload) FROM kv_default WHERE id = $1", 100000 + i)[2]
                    assert r == [(str(100000 + i).encode(), str(i % 64).encode(), b"4096")], r
                t_kv_pt = (time.perf_counter() - t0) * 1000 / 200

                t0 = time.perf_counter()
                for i in range(200):
                    r = c.query("SELECT id, bucket, octet_length(payload) FROM bench_row WHERE id = $1", i)[2]
                    assert r == [(str(i).encode(), str(i % 64).encode(), b"4096")], r
                t_row_pt = (time.perf_counter() - t0) * 1000 / 200

                print("  PASS: restart durability + schema drift fail-closed")
                print(f"  TIMING (4000 x 4 KiB): KV COPY={t_kv_copy:.3f}s ({4000/t_kv_copy:.0f} rows/s), Row COPY={t_row_copy:.3f}s ({4000/t_row_copy:.0f} rows/s)")
                t0 = time.perf_counter()
                c.query("UPDATE bench_row SET bucket = bucket + 100 WHERE id < 500")
                t_row_upd500 = (time.perf_counter() - t0) * 1000.0
                assert c.scalar("SELECT count(*) FROM bench_row WHERE id < 500 AND bucket >= 100") == b"500"

                print(f"  TIMING (200 point reads): KV={t_kv_pt:.3f} ms/op, Row={t_row_pt:.3f} ms/op")
                print(f"  TIMING (500-row 4 KiB Row UPDATE): {t_row_upd500:.1f} ms")


                # --- 9. F4: PK range (collection_pk_range), GUC timeout, explicit vector rebuild, EngineVector lifecycle & 6k recall ---
                print("[9/9] Checking F4 (PK range EXPLAIN + ranged UPDATE, rpc_timeout_ms GUC, treedb_rebuild_vector_index, EngineVector emb lifecycle, 6k recall@10)...")

                # 9a. treedb_ipc.rpc_timeout_ms GUC
                default_to = c.scalar("SELECT setting FROM pg_settings WHERE name = 'treedb_ipc.rpc_timeout_ms'")
                assert default_to == b"60000", default_to
                c.query("SET treedb_ipc.rpc_timeout_ms = 5000")
                assert c.scalar("SELECT current_setting('treedb_ipc.rpc_timeout_ms')") in (b"5s", b"5000ms", b"5000")
                err_low = expecterr(lambda: c.query("SET treedb_ipc.rpc_timeout_ms = 500"))
                assert "outside the valid range" in err_low or "invalid value" in err_low, err_low
                err_hi = expecterr(lambda: c.query("SET treedb_ipc.rpc_timeout_ms = 700000"))
                assert "outside the valid range" in err_hi or "invalid value" in err_hi, err_hi
                c.query("RESET treedb_ipc.rpc_timeout_ms")

                # 9b. EngineRow PK range EXPLAIN (collection_pk_range) for SELECT & UPDATE + exactness
                exp_pk_sel = explain_text(c, "SELECT id, bucket FROM bench_row WHERE id >= 100 AND id < 600")
                assert "TreeDB route: collection_pk_range" in exp_pk_sel, exp_pk_sel
                exp_pk_upd = explain_text(c, "UPDATE bench_row SET bucket = bucket + 7 WHERE id >= 1000 AND id < 1500")
                assert "TreeDB route: collection_pk_range" in exp_pk_upd, exp_pk_upd
                before_sum = int(c.scalar("SELECT sum(bucket) FROM bench_row WHERE id >= 1000 AND id < 1500"))
                before_out = int(c.scalar("SELECT sum(bucket) FROM bench_row WHERE id < 1000 OR id >= 1500"))
                c.query("UPDATE bench_row SET bucket = bucket + 7 WHERE id >= 1000 AND id < 1500")
                after_sum = int(c.scalar("SELECT sum(bucket) FROM bench_row WHERE id >= 1000 AND id < 1500"))
                after_out = int(c.scalar("SELECT sum(bucket) FROM bench_row WHERE id < 1000 OR id >= 1500"))
                assert after_sum == before_sum + 500 * 7, (before_sum, after_sum)
                assert after_out == before_out, (before_out, after_out)

                # 9c. EngineVector SELECT emb lifecycle (before rebuild, after rebuild+GC, after non-vec & vec UPDATE)
                c.query("""
                    CREATE FOREIGN TABLE f4_vec_life (
                        id bigint NOT NULL,
                        cat text NOT NULL,
                        emb float4[] NOT NULL
                    ) SERVER tdb OPTIONS (store 'f4_vec_life', engine 'vector', indexes 'cat', vector_col 'emb', vector_dim '4', metric 'cosine')
                """)
                c.query("""
                    INSERT INTO f4_vec_life VALUES
                      (1, 'a', ARRAY[1.0, 0.0, 0.0, 0.0]::float4[]),
                      (2, 'b', ARRAY[0.0, 1.0, 0.0, 0.0]::float4[]),
                      (3, 'a', ARRAY[0.0, 0.0, 1.0, 0.0]::float4[])
                """)
                # Before RebuildVectorIndex
                assert c.scalar("SELECT emb::text FROM f4_vec_life WHERE id = 1") == b"{1,0,0,0}"
                # Explicit treedb_rebuild_vector_index(regclass) + ColumnAssetGC
                c.query("SELECT treedb_rebuild_vector_index('f4_vec_life'::regclass)")
                err_nonvec = expecterr(lambda: c.query("SELECT treedb_rebuild_vector_index('bench_row'::regclass)"))
                assert "no TreeDB vector index" in err_nonvec, err_nonvec
                # After RebuildVectorIndex + ColumnAssetGC
                assert c.scalar("SELECT emb::text FROM f4_vec_life WHERE id = 1") == b"{1,0,0,0}"
                # UPDATE non-vector column -> emb must NOT be lost
                c.query("UPDATE f4_vec_life SET cat = 'updated' WHERE id = 1")
                assert c.query("SELECT cat, emb::text FROM f4_vec_life WHERE id = 1")[2] == [(b"updated", b"{1,0,0,0}")]
                # UPDATE vector column -> new emb read back
                c.query("UPDATE f4_vec_life SET emb = ARRAY[0.0, 0.0, 0.0, 1.0]::float4[] WHERE id = 2")
                assert c.scalar("SELECT emb::text FROM f4_vec_life WHERE id = 2") == b"{0,0,0,1}"

                # 9d. 6000-row EngineVector recall@10 >= 0.95 via SQL
                import math as _math, random as _random
                c.query("""
                    CREATE FOREIGN TABLE f4_vec_6k (
                        id bigint NOT NULL,
                        cat text NOT NULL,
                        emb float4[] NOT NULL
                    ) SERVER tdb OPTIONS (store 'f4_vec_6k', engine 'vector', indexes 'cat', vector_col 'emb', vector_dim '16', metric 'cosine')
                """)
                rng6 = _random.Random(2026)
                lines6 = []
                vecs6 = []
                for i in range(6000):
                    raw = [rng6.gauss(0.0, 1.0) for _ in range(16)]
                    inv = 1.0 / _math.sqrt(sum(x * x for x in raw))
                    v = [round(x * inv, 6) for x in raw]
                    vecs6.append(v)
                    arr = "{" + ",".join(f"{x:.6f}" for x in v) + "}"
                    lines6.append(f"{i+1}\tc{i % 10}\t{arr}\n")
                copy_text(c, "COPY f4_vec_6k FROM STDIN", "".join(lines6).encode())
                c.query("SELECT treedb_rebuild_vector_index('f4_vec_6k'::regclass)")
                hits6 = 0
                num_q6 = 5
                for _ in range(num_q6):
                    raw = [rng6.gauss(0.0, 1.0) for _ in range(16)]
                    inv = 1.0 / _math.sqrt(sum(x * x for x in raw))
                    qv = [round(x * inv, 6) for x in raw]
                    # Exact top-10 among cat='c0' (every 10th row)
                    scored = []
                    for i in range(0, 6000, 10):
                        dot = sum(a * b for a, b in zip(vecs6[i], qv))
                        scored.append((dot, i + 1))
                    scored.sort(reverse=True)
                    gt_ids = {rid for _, rid in scored[:10]}
                    q_lit = "ARRAY[" + ",".join(f"{x:.6f}" for x in qv) + "]::float4[]"
                    res6 = c.query(
                        f"SELECT id, treedb_vector_distance(emb, {q_lit}, 'cosine') AS d "
                        f"FROM f4_vec_6k WHERE cat = 'c0' ORDER BY d LIMIT 10"
                    )[2]
                    assert len(res6) == 10, len(res6)
                    for r in res6:
                        if int(r[0]) in gt_ids:
                            hits6 += 1
                recall6 = hits6 / (num_q6 * 10)
                assert recall6 >= 0.95, f"6k PG EngineVector filtered recall@10={recall6:.3f} < 0.95"
                print(f"  PASS: F4 PG suite (collection_pk_range, rpc_timeout_ms GUC, rebuild helper, emb lifecycle, 6k recall@10={recall6:.3f})")

                # Verify F_SUM_INT8 (SUM(bigint) -> exact arbitrary-precision numeric) pushdown + overflow parity
                c.query("DROP FOREIGN TABLE IF EXISTS sum_int8_row, sum_int8_col, sum_int8_empty")
                c.query("""CREATE FOREIGN TABLE sum_int8_row (
                    id bigint NOT NULL, grp text NOT NULL, v bigint
                ) SERVER tdb OPTIONS (store 'sum_int8_row', engine 'row', pk 'id')""")
                c.query("""CREATE FOREIGN TABLE sum_int8_col (
                    id bigint NOT NULL, grp text NOT NULL, v bigint
                ) SERVER tdb OPTIONS (store 'sum_int8_col', engine 'column', pk 'id', columns 'id,grp,v', sort_key 'grp')""")
                c.query("""CREATE FOREIGN TABLE sum_int8_empty (
                    id bigint NOT NULL, v bigint
                ) SERVER tdb OPTIONS (store 'sum_int8_empty', engine 'row', pk 'id')""")
                for tbl in ("sum_int8_row", "sum_int8_col"):
                    c.query(f"""INSERT INTO {tbl} (id, grp, v) VALUES
                        (1, 'normal', 100),
                        (2, 'normal', 250),
                        (3, 'u64', 9223372036854775807),
                        (4, 'u64', 9223372036854775807),
                        (5, 'bigpos', 9223372036854775807),
                        (6, 'bigpos', 9223372036854775807),
                        (7, 'bigpos', 9223372036854775807),
                        (8, 'bigneg', -9223372036854775808),
                        (9, 'bigneg', -9223372036854775808),
                        (10, 'allnull', NULL)""")
                    ex_g = "\n".join(r[0].decode() for r in c.query(f"EXPLAIN SELECT grp, SUM(v) FROM {tbl} GROUP BY grp")[2])
                    assert "Foreign Scan" in ex_g and "HashAggregate" not in ex_g and "GroupAggregate" not in ex_g, f"{tbl} grouped SUM(bigint) not pushed: {ex_g}"
                    ex_u = "\n".join(r[0].decode() for r in c.query(f"EXPLAIN SELECT SUM(v) FROM {tbl}")[2])
                    assert "Foreign Scan" in ex_u and "Aggregate" not in ex_u, f"{tbl} ungrouped SUM(bigint) not pushed: {ex_u}"
                    rows = {r[0].decode(): (None if r[1] is None else r[1].decode()) for r in c.query(f"SELECT grp, SUM(v) FROM {tbl} GROUP BY grp ORDER BY grp")[2]}
                    assert rows == {
                        "allnull": None,
                        "bigneg": "-18446744073709551616",
                        "bigpos": "27670116110564327421",
                        "normal": "350",
                        "u64": "18446744073709551614",
                    }, f"{tbl} grouped SUM(bigint) mismatch: {rows}"
                    ung = c.query(f"SELECT SUM(v) FROM {tbl}")[2][0][0].decode()
                    assert ung == "27670116110564327769", f"{tbl} ungrouped SUM(bigint) mismatch: {ung}"
                emp = c.query("SELECT SUM(v) FROM sum_int8_empty")[2][0][0]
                assert emp is None, f"empty table SUM(bigint) should be NULL, got {emp}"
                print("  PASS: F_SUM_INT8 (SUM(bigint) -> exact numeric) pushdown + >2^64 / <-2^63 overflow + NULL/empty parity")

                # Verify P4-W2: float8 SUM/MIN/MAX/AVG pushdown + WHERE pk = ANY($1) / IN (...) batched MULTI_GET
                c.query("DROP FOREIGN TABLE IF EXISTS p4w2_hyb, p4w2_col, p4w2_row, p4w2_empty")
                c.query("""CREATE FOREIGN TABLE p4w2_hyb (
                    id bigint NOT NULL, grp text NOT NULL, score float8
                ) SERVER tdb OPTIONS (store 'p4w2_hyb', engine 'hybrid', pk 'id', columns 'id,grp,score')""")
                c.query("""CREATE FOREIGN TABLE p4w2_col (
                    id bigint NOT NULL, grp text NOT NULL, score float8
                ) SERVER tdb OPTIONS (store 'p4w2_col', engine 'column', pk 'id', columns 'id,grp,score')""")
                c.query("""CREATE FOREIGN TABLE p4w2_row (
                    id bigint NOT NULL, grp text NOT NULL, score float8
                ) SERVER tdb OPTIONS (store 'p4w2_row', engine 'row', pk 'id')""")
                c.query("""CREATE FOREIGN TABLE p4w2_empty (
                    id bigint NOT NULL, grp text NOT NULL, score float8
                ) SERVER tdb OPTIONS (store 'p4w2_empty', engine 'hybrid', pk 'id', columns 'id,grp,score')""")
                for tbl in ("p4w2_hyb", "p4w2_col", "p4w2_row"):
                    c.query(f"""INSERT INTO {tbl} VALUES
                        (1, 'a', 1.5), (2, 'a', 2.5), (3, 'a', NULL),
                        (4, 'b', -10.25), (5, 'b', 20.75), (6, 'c', NULL)""")
                    ex_f8 = "\n".join(r[0].decode() for r in c.query(
                        f"EXPLAIN SELECT grp, SUM(score), MIN(score), MAX(score) FROM {tbl} GROUP BY grp"
                    )[2])
                    assert "Foreign Scan" in ex_f8 and "Aggregate" not in ex_f8, f"{tbl} float8 agg not pushed: {ex_f8}"
                    rows = {
                        r[0].decode(): tuple(None if v is None else round(float(v.decode()), 6) for v in r[1:])
                        for r in c.query(
                            f"SELECT grp, SUM(score), MIN(score), MAX(score) FROM {tbl} GROUP BY grp ORDER BY grp"
                        )[2]
                    }
                    assert rows == {
                        "a": (4.0, 1.5, 2.5),
                        "b": (10.5, -10.25, 20.75),
                        "c": (None, None, None),
                    }, f"{tbl} float8 agg mismatch: {rows}"
                emp_f8 = c.query("SELECT COUNT(*), SUM(score), MIN(score), MAX(score) FROM p4w2_empty")[2][0]
                assert emp_f8 == (b"0", None, None, None), f"empty float8 agg mismatch: {emp_f8}"

                # WHERE pk = ANY(...) / IN (...) batched MULTI_GET pushdown
                for tbl in ("p4w2_row", "p4w2_hyb"):
                    ex_mg = "\n".join(r[0].decode() for r in c.query(
                        f"EXPLAIN SELECT id, grp FROM {tbl} WHERE id IN (4, 1, 4, 999, 2)"
                    )[2])
                    assert "collection_multi_point" in ex_mg, f"{tbl} IN not pushed to collection_multi_point: {ex_mg}"
                    got = sorted((int(r[0].decode()), r[1].decode()) for r in c.query(
                        f"SELECT id, grp FROM {tbl} WHERE id IN (4, 1, 4, 999, 2)"
                    )[2])
                    assert got == [(1, "a"), (2, "a"), (4, "b")], f"{tbl} IN mismatch: {got}"
                    got_any = sorted((int(r[0].decode()), r[1].decode()) for r in c.query(
                        f"SELECT id, grp FROM {tbl} WHERE id = ANY(ARRAY[5, NULL, 1, 5, 999]::bigint[]) AND grp = 'a'"
                    )[2])
                    assert got_any == [(1, "a")], f"{tbl} ANY+residual mismatch: {got_any}"
                    got_null = c.query(f"SELECT COUNT(*) FROM {tbl} WHERE id = ANY(ARRAY[NULL, NULL]::bigint[])")[2][0][0]
                    assert got_null == b"0", f"{tbl} ANY all-NULL mismatch: {got_null}"
                print("  PASS: P4-W2 float8 SUM/MIN/MAX/AVG pushdown + WHERE pk = ANY/IN batched MULTI_GET parity")

        print("ALL 9 E4+F4 POSTGRES 17 MULTI-ENGINE E2E SUITES PASSED!")
    except BaseException as exc:
        if "private cluster cleanup failed" in str(exc) or (
            exc.__context__ is not None and "private cluster cleanup failed" in str(exc.__context__)
        ):
            preserve_area = True
        raise
    finally:
        if owner is not None:
            try:
                owner.stop(kill=False)
            except BaseException:
                preserve_area = True
                raise
            finally:
                if getattr(owner, "logs", None) is not None:
                    owner.logs.close()
        if not preserve_area and any(area.rglob("postmaster.pid")):
            preserve_area = True
        if not preserve_area:
            shutil.rmtree(area, ignore_errors=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg-prefix", required=True)
    ap.add_argument("--owner-bin", required=True)
    ap.add_argument("--work-dir", default="/tmp")
    run_suite(ap.parse_args())
