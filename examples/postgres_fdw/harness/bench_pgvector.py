#!/usr/bin/env python3
"""Head-to-head Matrix 3C benchmark: TreeDB engine='vector' vs pgvector 0.8.x HNSW.

Runs both backends inside the SAME PostgreSQL 17 instance (same host, same client,
same clustered unit-normalized vectors, same queries) and verifies exact recall@10
against brute-force cosine ground truth for both unfiltered and 10%-filtered ANN.
"""

import argparse
import concurrent.futures
import json
import math
import os
import random
import secrets
import threading
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HARNESS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(HARNESS_DIR))

import ctypes as C
from pg_support import LibPQ, PGError, PG_COMMAND_OK, PG_TUPLES_OK

_LIBPQ = None


def _get_libpq():
    global _LIBPQ
    if _LIBPQ is None:
        lib = LibPQ().lib
        lib.PQconnectdb.argtypes = [C.c_char_p]
        lib.PQconnectdb.restype = C.c_void_p
        _LIBPQ = lib
    return _LIBPQ


class Connection:
    def __init__(self, dsn):
        self.pq = _get_libpq()
        self.raw = self.pq.PQconnectdb(dsn.encode())
        if not self.raw:
            raise PGError("libpq could not allocate connection")
        if self.pq.PQstatus(self.raw) != 0:
            msg = self.pq.PQerrorMessage(self.raw)
            self.close()
            raise PGError(msg.decode(errors="replace").strip())

    def close(self):
        if self.raw:
            self.pq.PQfinish(self.raw)
            self.raw = None

    def query(self, sql, *params):
        args = (C.c_char_p * len(params))(*(str(x).encode() for x in params))
        res = self.pq.PQexecParams(
            self.raw, sql.encode(), len(params), None, args, None, None, 0
        )
        if not res:
            raise PGError(self.pq.PQerrorMessage(self.raw).decode(errors="replace").strip())
        try:
            status = self.pq.PQresultStatus(res)
            if status not in (PG_COMMAND_OK, PG_TUPLES_OK):
                raise PGError(self.pq.PQresultErrorMessage(res).decode(errors="replace").strip())
            cmd = self.pq.PQcmdStatus(res).decode(errors="replace")
            count = int(self.pq.PQcmdTuples(res) or 0)
            fields = range(self.pq.PQnfields(res))
            rows = [
                tuple(
                    None if self.pq.PQgetisnull(res, r, c) else self.pq.PQgetvalue(res, r, c)
                    for c in fields
                )
                for r in range(self.pq.PQntuples(res))
            ]
            return cmd, count, rows
        finally:
            self.pq.PQclear(res)


def gen_clustered_vectors(n, dims, n_cats=10, seed=42):
    """Generate deterministic clustered unit-normalized vectors across n_cats categories."""
    rng = random.Random(seed)
    centers = []
    for _ in range(n_cats):
        c = [rng.gauss(0.0, 1.0) for _ in range(dims)]
        inv = 1.0 / math.sqrt(sum(x * x for x in c))
        centers.append([x * inv for x in c])

    vecs = []
    cats = []
    noise_scale = 0.14 / math.sqrt(dims / 128.0)
    for i in range(n):
        cat = i % n_cats
        base = centers[cat]
        raw = [base[d] + rng.gauss(0.0, noise_scale) for d in range(dims)]
        inv = 1.0 / math.sqrt(sum(x * x for x in raw))
        vecs.append([round(x * inv, 5) for x in raw])
        cats.append(f"c{cat}")
    return vecs, cats, centers


def gen_queries(centers, dims, n_queries=50, seed=999):
    rng = random.Random(seed)
    q_noise = 0.10 / math.sqrt(dims / 128.0)
    qs = []
    for q in range(n_queries):
        base = centers[q % len(centers)]
        raw = [base[d] + rng.gauss(0.0, q_noise) for d in range(dims)]
        inv = 1.0 / math.sqrt(sum(x * x for x in raw))
        qs.append([round(x * inv, 5) for x in raw])
    return qs


def exact_topk(vecs, cats, qvec, k=10, filter_cat=None, metric="cosine"):
    scored = []
    for i, v in enumerate(vecs):
        if filter_cat is not None and cats[i] != filter_cat:
            continue
        if metric == "l2":
            dist = math.sqrt(sum((a - b) * (a - b) for a, b in zip(qvec, v)))
        elif metric == "ip":
            dist = -sum(a * b for a, b in zip(qvec, v))
        else:
            dist = 1.0 - sum(a * b for a, b in zip(qvec, v))
        scored.append((dist, i + 1))
    scored.sort(key=lambda x: (x[0], x[1]))
    return {row_id for _, row_id in scored[:k]}


METRIC_SPEC = {
    "cosine": ("vector_cosine_ops", "<=>", "cosine"),
    "l2": ("vector_l2_ops", "<->", "l2"),
    "ip": ("vector_ip_ops", "<#>", "ip"),
}


def copy_text(conn, sql, payload_bytes):
    pq = conn.pq
    import ctypes as C

    pq.PQputCopyData.restype = C.c_int
    pq.PQputCopyData.argtypes = [C.c_void_p, C.c_char_p, C.c_int]
    pq.PQputCopyEnd.restype = C.c_int
    pq.PQputCopyEnd.argtypes = [C.c_void_p, C.c_char_p]

    res = pq.PQexecParams(conn.raw, sql.encode(), 0, None, None, None, None, 0)
    try:
        st = pq.PQresultStatus(res)
        if st != 4:
            raise RuntimeError(f"COPY start failed (status={st}): {pq.PQresultErrorMessage(res).decode()}")
    finally:
        pq.PQclear(res)

    view = memoryview(payload_bytes)
    for off in range(0, len(view), 65536):
        part = bytes(view[off : off + 65536])
        if pq.PQputCopyData(conn.raw, part, len(part)) != 1:
            raise RuntimeError(f"PQputCopyData failed: {pq.PQerrorMessage(conn.raw).decode()}")
    if pq.PQputCopyEnd(conn.raw, None) != 1:
        raise RuntimeError(f"PQputCopyEnd failed: {pq.PQerrorMessage(conn.raw).decode()}")
    while res := pq.PQgetResult(conn.raw):
        try:
            st = pq.PQresultStatus(res)
            if st != 1:
                raise RuntimeError(f"COPY end failed (status={st}): {pq.PQresultErrorMessage(res).decode()}")
        finally:
            pq.PQclear(res)


def wal_excl_mib(root: Path) -> float:
    total = 0
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        rel = str(p.relative_to(root))
        if rel.startswith("wal/") or "/wal/" in rel:
            continue
        total += p.stat().st_size
    return total / (1024 * 1024)


def run_queries_1c(conn, sql_list, truths, setup_sqls=()):
    for s in setup_sqls:
        conn.query(s)
    # Warmup
    for sql in sql_list[: min(5, len(sql_list))]:
        conn.query(sql)
    lat_ms = []
    recalls = []
    t_start = time.perf_counter()
    for sql, truth in zip(sql_list, truths):
        t0 = time.perf_counter()
        rows = conn.query(sql)[2]
        lat_ms.append((time.perf_counter() - t0) * 1000.0)
        got = {int(r[0].decode()) for r in rows}
        recalls.append(len(got & truth) / float(len(truth)))
    elapsed = time.perf_counter() - t_start
    lat_ms.sort()
    p50 = lat_ms[len(lat_ms) // 2]
    p95 = lat_ms[min(len(lat_ms) - 1, int(len(lat_ms) * 0.95))]
    qps = len(sql_list) / elapsed if elapsed > 0 else 0.0
    return {
        "p50_ms": round(p50, 3),
        "p95_ms": round(p95, 3),
        "qps_1c": round(qps, 1),
        "recall_avg": round(statistics.mean(recalls), 4),
        "recall_min": round(min(recalls), 4),
    }


def run_queries_4c(dsn, sql_list, setup_sqls=(), workers=4, rounds=2):
    start_barrier = threading.Barrier(workers + 1)
    done_barrier = threading.Barrier(workers + 1)

    def worker_fn(wid):
        c = None
        started = False
        try:
            c = Connection(dsn)
            for s in setup_sqls:
                c.query(s)
            if sql_list:
                c.query(sql_list[wid % len(sql_list)])
            start_barrier.wait()
            started = True
            lats = []
            for _ in range(rounds):
                for i in range(wid, len(sql_list), workers):
                    t0 = time.perf_counter()
                    c.query(sql_list[i])
                    lats.append((time.perf_counter() - t0) * 1000.0)
            done_barrier.wait()
            return lats
        except Exception:
            if not started:
                start_barrier.abort()
            done_barrier.abort()
            raise
        finally:
            if c is not None:
                c.close()

    all_lats = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(worker_fn, w) for w in range(workers)]
        start_barrier.wait()
        t0 = time.perf_counter()
        done_barrier.wait()
        elapsed = time.perf_counter() - t0
        for f in futs:
            all_lats.extend(f.result())
    all_lats.sort()
    p50 = all_lats[len(all_lats) // 2] if all_lats else 0.0
    qps = len(all_lats) / elapsed if elapsed > 0 else 0.0
    return {"p50_4c_ms": round(p50, 3), "qps_4c": round(qps, 1)}


def run_case(dsn, tdb_dir: Path, n_rows: int, dims: int, n_queries: int, m: int, ef_c: int, ef_s: int, rerank: int,
             metric: str = "cosine", vector_quant: str = "scalar_u8", vector_rep: str = "", live_writes: int = 0):
    pg_opclass, pg_op, tdb_metric = METRIC_SPEC[metric]
    eff_rep = vector_rep if metric == "cosine" else ""
    rep_tag = f", rep={eff_rep}" if eff_rep else ""
    print(f"\n=== Matrix 3C: {n_rows:,} x {dims}D metric={metric} quant={vector_quant}{rep_tag} (M={m}, ef_c={ef_c}, ef_s={ef_s}, rerank={rerank}, Q={n_queries}) ===", flush=True)
    t_gen = time.perf_counter()
    vecs, cats, centers = gen_clustered_vectors(n_rows, dims, n_cats=10, seed=42)
    queries = gen_queries(centers, dims, n_queries=n_queries, seed=999)
    truth_unf = [exact_topk(vecs, cats, q, k=10, filter_cat=None, metric=metric) for q in queries]
    truth_flt = [exact_topk(vecs, cats, q, k=10, filter_cat="c0", metric=metric) for q in queries]
    print(f"  Generated {n_rows:,}x{dims}D + exact ground truth in {time.perf_counter()-t_gen:.2f}s", flush=True)

    c = Connection(dsn)
    try:
        c.query("CREATE EXTENSION IF NOT EXISTS vector")
        c.query("CREATE EXTENSION IF NOT EXISTS treedb_ipc")
        c.query("DO $$ BEGIN CREATE SERVER tdb FOREIGN DATA WRAPPER treedb_ipc; EXCEPTION WHEN duplicate_object THEN NULL; END $$")

        pg_tbl = f"pgv_{n_rows}_{dims}"
        tdb_tbl = f"tdbv_{n_rows}_{dims}"
        c.query(f"DROP TABLE IF EXISTS {pg_tbl}")
        c.query(f"DROP FOREIGN TABLE IF EXISTS {tdb_tbl}")

        # --- 1) pgvector 0.8.x HNSW ---
        c.query(f"CREATE TABLE {pg_tbl} (id bigint PRIMARY KEY, cat text NOT NULL, emb vector({dims}) NOT NULL)")
        t0 = time.perf_counter()
        batch = 5000
        for s in range(0, n_rows, batch):
            lines = []
            for i in range(s, min(s + batch, n_rows)):
                vstr = "[" + ",".join(f"{x:.5f}" for x in vecs[i]) + "]"
                lines.append(f"{i+1}\t{cats[i]}\t{vstr}\n")
            copy_text(c, f"COPY {pg_tbl} FROM STDIN", "".join(lines).encode())
        pg_load_s = time.perf_counter() - t0

        t1 = time.perf_counter()
        c.query(f"CREATE INDEX {pg_tbl}_cat_idx ON {pg_tbl} (cat)")
        c.query(f"CREATE INDEX {pg_tbl}_hnsw ON {pg_tbl} USING hnsw (emb {pg_opclass}) WITH (m = {m}, ef_construction = {ef_c})")
        c.query(f"VACUUM ANALYZE {pg_tbl}")
        pg_build_s = time.perf_counter() - t1
        pg_disk_mib = int(c.query(f"SELECT pg_total_relation_size('{pg_tbl}')")[2][0][0].decode()) / (1024 * 1024)

        pg_sql_unf = [
            f"SELECT id, emb {pg_op} '[{','.join(f'{x:.5f}' for x in q)}]'::vector AS d FROM {pg_tbl} ORDER BY d LIMIT 10"
            for q in queries
        ]
        pg_sql_flt = [
            f"SELECT id, emb {pg_op} '[{','.join(f'{x:.5f}' for x in q)}]'::vector AS d FROM {pg_tbl} WHERE cat = 'c0' ORDER BY d LIMIT 10"
            for q in queries
        ]
        pg_setup_unf = (f"SET hnsw.ef_search = {ef_s}",)
        pg_setup_flt = (f"SET hnsw.ef_search = {ef_s}", "SET hnsw.iterative_scan = relaxed_order")
        pg_unf = run_queries_1c(c, pg_sql_unf, truth_unf, pg_setup_unf)
        pg_unf.update(run_queries_4c(dsn, pg_sql_unf, pg_setup_unf))
        pg_flt = run_queries_1c(c, pg_sql_flt, truth_flt, pg_setup_flt)
        pg_flt.update(run_queries_4c(dsn, pg_sql_flt, pg_setup_flt))

        print(
            f"  pgvector HNSW   | load={pg_load_s:.2f}s build={pg_build_s:.2f}s disk={pg_disk_mib:.1f} MiB | "
            f"UNF p50={pg_unf['p50_ms']}ms ({pg_unf['qps_1c']}/{pg_unf['qps_4c']} QPS, rec={pg_unf['recall_avg']}) | "
            f"FLT10% p50={pg_flt['p50_ms']}ms ({pg_flt['qps_1c']}/{pg_flt['qps_4c']} QPS, rec={pg_flt['recall_avg']})",
            flush=True,
        )

        # --- 2) TreeDB engine='vector' ---
        tdb_disk_before_mib = wal_excl_mib(tdb_dir)
        tdb_store = f"m3c_{n_rows}_{dims}_{secrets.token_hex(4)}"
        c.query(
            f"CREATE FOREIGN TABLE {tdb_tbl} (id bigint NOT NULL, cat text NOT NULL, emb float4[] NOT NULL) "
            f"SERVER tdb OPTIONS (store '{tdb_store}', engine 'vector', pk 'id', indexes 'cat', "
            f"vector_col 'emb', vector_dim '{dims}', metric '{tdb_metric}', "
            f"vector_m '{m}', vector_ef_construction '{ef_c}', "
            f"vector_quant '{vector_quant}', vector_rerank_candidates '{rerank}'"
            + (f", vector_representation '{eff_rep}'" if eff_rep else "")
            + ")"
        )
        t0 = time.perf_counter()
        for s in range(0, n_rows, batch):
            lines = []
            for i in range(s, min(s + batch, n_rows)):
                arr = "{" + ",".join(f"{x:.5f}" for x in vecs[i]) + "}"
                lines.append(f"{i+1}\t{cats[i]}\t{arr}\n")
            copy_text(c, f"COPY {tdb_tbl} FROM STDIN", "".join(lines).encode())
        tdb_load_s = time.perf_counter() - t0

        t1 = time.perf_counter()
        c.query(f"SELECT treedb_rebuild_vector_index('{tdb_tbl}'::regclass)")
        tdb_build_s = time.perf_counter() - t1
        tdb_disk_mib = max(0.0, wal_excl_mib(tdb_dir) - tdb_disk_before_mib)

        tdb_sql_unf = [
            f"SELECT id, treedb_vector_distance(emb, ARRAY[{','.join(f'{x:.5f}' for x in q)}]::float4[], '{tdb_metric}') AS d FROM {tdb_tbl} ORDER BY d LIMIT 10"
            for q in queries
        ]
        tdb_sql_flt = [
            f"SELECT id, treedb_vector_distance(emb, ARRAY[{','.join(f'{x:.5f}' for x in q)}]::float4[], '{tdb_metric}') AS d FROM {tdb_tbl} WHERE cat = 'c0' ORDER BY d LIMIT 10"
            for q in queries
        ]

        q_codecs = [tok.strip() for tok in vector_quant.split(",") if tok.strip() and tok.strip().lower() != "none"]
        q_primary = q_codecs[0] if q_codecs else ""
        modes = {}
        if q_primary:
            modes[f"{q_primary}+rerank"] = (
                "SET treedb_ipc.vector_query_mode = 'quantized_rerank'",
                f"SET treedb_ipc.vector_quant_index = '{q_primary}'",
                f"SET treedb_ipc.vector_rerank_candidates = {rerank}",
            )
            modes[f"{q_primary}_only"] = (
                "SET treedb_ipc.vector_query_mode = 'quantized_only'",
                f"SET treedb_ipc.vector_quant_index = '{q_primary}'",
            )
        modes["exact"] = (
            "SET treedb_ipc.vector_query_mode = 'exact'",
        )
        tdb_results = {}
        for mname, setup in modes.items():
            u = run_queries_1c(c, tdb_sql_unf, truth_unf, setup)
            u.update(run_queries_4c(dsn, tdb_sql_unf, setup))
            fl = run_queries_1c(c, tdb_sql_flt, truth_flt, setup)
            fl.update(run_queries_4c(dsn, tdb_sql_flt, setup))
            tdb_results[mname] = {"unfiltered": u, "filtered_10pct": fl}
            print(
                f"  TreeDB {mname:16s} | load={tdb_load_s:.2f}s build={tdb_build_s:.2f}s disk={tdb_disk_mib:.1f} MiB | "
                f"UNF p50={u['p50_ms']}ms ({u['qps_1c']}/{u['qps_4c']} QPS, rec={u['recall_avg']}) | "
                f"FLT10% p50={fl['p50_ms']}ms ({fl['qps_1c']}/{fl['qps_4c']} QPS, rec={fl['recall_avg']})",
                flush=True,
            )

        live_delta_res = None
        if live_writes > 0:
            rng_lw = random.Random(12345)
            lw_vecs = []
            lw_cats = []
            lines = []
            for j in range(live_writes):
                q_base = queries[j % len(queries)]
                raw = [x + rng_lw.gauss(0.0, 0.01) for x in q_base]
                inv = 1.0 / math.sqrt(sum(x * x for x in raw))
                v = [round(x * inv, 5) for x in raw]
                cat = f"c{j % 10}"
                lw_vecs.append(v)
                lw_cats.append(cat)
                arr = "{" + ",".join(f"{x:.5f}" for x in v) + "}"
                lines.append(f"{n_rows + j + 1}\t{cat}\t{arr}\n")
            t_lw = time.perf_counter()
            copy_text(c, f"COPY {tdb_tbl} FROM STDIN", "".join(lines).encode())
            lw_insert_ms = (time.perf_counter() - t_lw) * 1000.0
            all_vecs = vecs + lw_vecs
            all_cats = cats + lw_cats
            lw_truth = [exact_topk(all_vecs, all_cats, q, k=10, filter_cat=None, metric=metric) for q in queries]
            lw_setup = modes[f"{q_primary}+rerank"] if q_primary else modes["exact"]
            lw_q = run_queries_1c(c, tdb_sql_unf, lw_truth, lw_setup)
            lw_q["live_writes"] = live_writes
            lw_q["insert_ms"] = round(lw_insert_ms, 3)
            live_delta_res = lw_q
            print(
                f"  TreeDB live-delta (+{live_writes} no-rebuild) | ins={lw_insert_ms:.1f}ms | "
                f"UNF p50={lw_q['p50_ms']}ms ({lw_q['qps_1c']} QPS, rec={lw_q['recall_avg']})",
                flush=True,
            )

        return {
            "rows": n_rows,
            "dims": dims,
            "metric": metric,
            "vector_quant": vector_quant,
            "vector_representation": eff_rep,
            "m": m,
            "ef_construction": ef_c,
            "ef_search": ef_s,
            "rerank": rerank,
            "pgvector": {
                "load_s": round(pg_load_s, 3),
                "build_s": round(pg_build_s, 3),
                "disk_mib": round(pg_disk_mib, 2),
                "unfiltered": pg_unf,
                "filtered_10pct": pg_flt,
            },
            "treedb": {
                "load_s": round(tdb_load_s, 3),
                "build_s": round(tdb_build_s, 3),
                "disk_mib": round(tdb_disk_mib, 2),
                "modes": tdb_results,
                "live_writes_delta": live_delta_res,
            },
        }
    finally:
        c.close()


def main():
    ap = argparse.ArgumentParser(description="TreeDB engine='vector' vs pgvector 0.8.x HNSW Matrix 3C benchmark")
    ap.add_argument("--dsn", required=True, help="libpq DSN for PostgreSQL 17 with pgvector + treedb_ipc")
    ap.add_argument("--tdb-dir", required=True, help="TreeDB data directory (for WAL-excl disk measurement)")
    ap.add_argument("--smoke", action="store_true", help="Fast 5k x 128D smoke test")
    ap.add_argument("--cases", default="50000x128,20000x768,200000x128", help="Comma-separated ROWSxDIMS cases")
    ap.add_argument("--queries", type=int, default=50)
    ap.add_argument("--m", type=int, default=16)
    ap.add_argument("--ef-construction", type=int, default=64)
    ap.add_argument("--ef-search", type=int, default=64)
    ap.add_argument("--rerank", type=int, default=64)
    ap.add_argument("--metrics", default="cosine", help="Comma-separated metrics: cosine,l2,ip")
    ap.add_argument("--vector-quant", default="scalar_u8", help="TreeDB vector_quant option")
    ap.add_argument("--vector-representation", default="", help="TreeDB vector_representation option (e.g. cosine_normalized_f32_v1)")
    ap.add_argument("--live-writes", type=int, default=0, help="Insert N post-rebuild vectors without rebuilding and verify online delta recall")
    ap.add_argument("--out-json", default="")
    args = ap.parse_args()

    if args.smoke:
        cases = [(5000, 128)]
        n_q = 10
    else:
        cases = []
        for spec in args.cases.split(","):
            r, d = spec.strip().lower().split("x")
            cases.append((int(r), int(d)))
        n_q = args.queries

    metrics = [m.strip().lower() for m in args.metrics.split(",") if m.strip()]
    results = []
    for metric in metrics:
        for n_rows, dims in cases:
            res = run_case(
                args.dsn, Path(args.tdb_dir), n_rows, dims, n_q,
                args.m, args.ef_construction, args.ef_search, args.rerank,
                metric=metric, vector_quant=args.vector_quant,
                vector_rep=args.vector_representation, live_writes=args.live_writes,
            )
            results.append(res)

    if args.out_json:
        Path(args.out_json).write_text(json.dumps(results, indent=2) + "\n")
        print(f"\nWrote Matrix 3C results to {args.out_json}")


if __name__ == "__main__":
    main()
