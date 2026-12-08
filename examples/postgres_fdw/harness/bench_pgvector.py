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


def gen_cluster_centers(dims, n_cats=10, seed=42):
    rng = random.Random(seed)
    centers = []
    for _ in range(n_cats):
        c = [rng.gauss(0.0, 1.0) for _ in range(dims)]
        inv = 1.0 / math.sqrt(sum(x * x for x in c))
        centers.append([x * inv for x in c])
    return centers


def iter_vector_chunks(centers, n, dims, chunk_size=5000, n_cats=10, seed=42):
    """Yield deterministic (start_idx, vecs_chunk, cats_chunk) with bounded memory."""
    rng = random.Random(seed + 10007)
    noise_scale = 0.14 / math.sqrt(dims / 128.0)
    for start in range(0, n, chunk_size):
        end = min(start + chunk_size, n)
        vecs = []
        cats = []
        for i in range(start, end):
            cat = i % n_cats
            base = centers[cat]
            raw = [base[d] + rng.gauss(0.0, noise_scale) for d in range(dims)]
            inv = 1.0 / math.sqrt(sum(x * x for x in raw))
            vecs.append([round(x * inv, 5) for x in raw])
            cats.append(f"c{cat}")
        yield start, vecs, cats


def gen_clustered_vectors(n, dims, n_cats=10, seed=42):
    """Generate deterministic clustered unit-normalized vectors across n_cats categories."""
    centers = gen_cluster_centers(dims, n_cats=n_cats, seed=seed)
    vecs = []
    cats = []
    for _, vc, cc in iter_vector_chunks(centers, n, dims, chunk_size=max(n, 1), n_cats=n_cats, seed=seed):
        vecs.extend(vc)
        cats.extend(cc)
    return vecs, cats, centers


def pg_exact_topk_scored(conn, pg_tbl, pg_op, qvec, k=10, filter_cat=None):
    """Compute exact brute-force top-K via PostgreSQL sequential scan (before HNSW index build)."""
    qstr = "[" + ",".join(f"{x:.5f}" for x in qvec) + "]"
    where = f" WHERE cat = '{filter_cat}'" if filter_cat is not None else ""
    sql = f"SELECT id, (emb {pg_op} '{qstr}'::vector)::float8 AS d FROM {pg_tbl}{where} ORDER BY d ASC, id ASC LIMIT {k}"
    _, _, rows = conn.query(sql)
    return [(float(r[1].decode()), int(r[0].decode())) for r in rows]


def effective_rerank_candidates(rerank: int, q_codec: str, dims: int, top_k: int = 10) -> int:
    """Mirror collections_store.go resolveVectorQueryModeOptions adaptive defaults."""
    if rerank > 0:
        return rerank
    qc = (q_codec or "").strip().lower()
    if qc in ("rabitq_1bit", "rabitq_1bit_fastscan", "brq_1bit", "rabitq", "fastscan", "rabitq_fastscan"):
        if dims >= 512:
            return max(top_k * 16, 160)
        return max(top_k * 12, 128)
    if dims >= 512:
        return max(top_k * 8, 96)
    return max(top_k * 4, 64)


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


def exact_topk_scored(vecs, cats, qvec, k=10, filter_cat=None, metric="cosine", id_offset=0):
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
        scored.append((dist, id_offset + i + 1))
    scored.sort(key=lambda x: (x[0], x[1]))
    return scored[:k]


def exact_topk(vecs, cats, qvec, k=10, filter_cat=None, metric="cosine"):
    return {row_id for _, row_id in exact_topk_scored(vecs, cats, qvec, k=k, filter_cat=filter_cat, metric=metric)}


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


def wal_excl_breakdown(root: Path) -> dict:
    """Return exact WAL-excluded totals and per-subdir MiB breakdown under root."""
    if not root.exists():
        return {"total_bytes": 0, "total_mib": 0.0, "buckets_mib": {}}
    total_bytes = 0
    buckets = {}
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        rel = p.relative_to(root)
        parts = rel.parts
        if any(part.lower() in ("wal", "journal", "commitlog") for part in parts) or p.suffix.lower() == ".wal":
            continue
        sz = p.stat().st_size
        total_bytes += sz
        if len(parts) >= 2 and parts[0] == "collections":
            key = f"collections/{parts[1]}" if len(parts) == 2 else f"collections/{parts[1]}/{parts[2]}"
        else:
            key = parts[0]
        buckets[key] = buckets.get(key, 0) + sz
    return {
        "total_bytes": total_bytes,
        "total_mib": round(total_bytes / (1024 * 1024), 2),
        "buckets_mib": {k: round(v / (1024 * 1024), 2) for k, v in sorted(buckets.items(), key=lambda kv: -kv[1]) if v >= 65536},
    }


def wal_excl_mib(root: Path) -> float:
    return wal_excl_breakdown(root)["total_bytes"] / (1024 * 1024)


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
             metric: str = "cosine", vector_quant: str = "scalar_u8", vector_rep: str = "", live_writes: int = 0,
             skip_pg_hnsw: bool = False):
    pg_opclass, pg_op, tdb_metric = METRIC_SPEC[metric]
    eff_rep = vector_rep if metric == "cosine" else ""
    rep_tag = f", rep={eff_rep}" if eff_rep else ""
    q_first = vector_quant.split(",")[0].strip().lower() if vector_quant else ""
    eff_rerank = effective_rerank_candidates(rerank, q_first, dims, top_k=10)
    use_streaming = (n_rows * dims) > 15_000_000
    print(f"\n=== Matrix 3C: {n_rows:,} x {dims}D metric={metric} quant={vector_quant}{rep_tag} (M={m}, ef_c={ef_c}, ef_s={ef_s}, rerank={eff_rerank}, Q={n_queries}, stream={use_streaming}) ===", flush=True)
    t_gen = time.perf_counter()
    centers = gen_cluster_centers(dims, n_cats=10, seed=42)
    queries = gen_queries(centers, dims, n_queries=n_queries, seed=999)
    vecs = cats = None
    truth_unf_scored = truth_unf = truth_flt = None
    if not use_streaming:
        vecs, cats, _ = gen_clustered_vectors(n_rows, dims, n_cats=10, seed=42)
        truth_unf_scored = [exact_topk_scored(vecs, cats, q, k=10, filter_cat=None, metric=metric) for q in queries]
        truth_unf = [{row_id for _, row_id in s} for s in truth_unf_scored]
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
        if use_streaming:
            for s, vc, cc in iter_vector_chunks(centers, n_rows, dims, chunk_size=batch, n_cats=10, seed=42):
                lines = [
                    f"{s+j+1}\t{cc[j]}\t[" + ",".join(f"{x:.5f}" for x in vc[j]) + "]\n"
                    for j in range(len(vc))
                ]
                copy_text(c, f"COPY {pg_tbl} FROM STDIN", "".join(lines).encode())
        else:
            for s in range(0, n_rows, batch):
                lines = []
                for i in range(s, min(s + batch, n_rows)):
                    vstr = "[" + ",".join(f"{x:.5f}" for x in vecs[i]) + "]"
                    lines.append(f"{i+1}\t{cats[i]}\t{vstr}\n")
                copy_text(c, f"COPY {pg_tbl} FROM STDIN", "".join(lines).encode())
        pg_load_s = time.perf_counter() - t0

        if use_streaming:
            t_gt = time.perf_counter()
            c.query("SET enable_indexscan = off")
            c.query("SET enable_bitmapscan = off")
            truth_unf_scored = [pg_exact_topk_scored(c, pg_tbl, pg_op, q, k=10, filter_cat=None) for q in queries]
            truth_unf = [{row_id for _, row_id in s} for s in truth_unf_scored]
            truth_flt = [{row_id for _, row_id in pg_exact_topk_scored(c, pg_tbl, pg_op, q, k=10, filter_cat="c0")} for q in queries]
            c.query("RESET enable_indexscan")
            c.query("RESET enable_bitmapscan")
            print(f"  Streamed {n_rows:,}x{dims}D + PG exact brute-force truth in {time.perf_counter()-t_gt:.2f}s (load={pg_load_s:.2f}s)", flush=True)

        pg_build_s = 0.0
        pg_disk_mib = 0.0
        pg_unf = None
        pg_flt = None
        if not skip_pg_hnsw:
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
        rerank_opt = f", vector_rerank_candidates '{rerank}'" if rerank > 0 else ""
        c.query(
            f"CREATE FOREIGN TABLE {tdb_tbl} (id bigint NOT NULL, cat text NOT NULL, emb float4[] NOT NULL) "
            f"SERVER tdb OPTIONS (store '{tdb_store}', engine 'vector', pk 'id', indexes 'cat', "
            f"vector_col 'emb', vector_dim '{dims}', metric '{tdb_metric}', "
            f"vector_m '{m}', vector_ef_construction '{ef_c}', "
            f"vector_quant '{vector_quant}'{rerank_opt}"
            + (f", vector_representation '{eff_rep}'" if eff_rep else "")
            + ")"
        )
        t0 = time.perf_counter()
        if use_streaming:
            for s, vc, cc in iter_vector_chunks(centers, n_rows, dims, chunk_size=batch, n_cats=10, seed=42):
                lines = [
                    f"{s+j+1}\t{cc[j]}\t{{" + ",".join(f"{x:.5f}" for x in vc[j]) + "}\n"
                    for j in range(len(vc))
                ]
                copy_text(c, f"COPY {tdb_tbl} FROM STDIN", "".join(lines).encode())
        else:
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
                f"SET treedb_ipc.vector_rerank_candidates = {rerank if rerank > 0 else 0}",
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
            lw_truth = []
            for base_scored, q in zip(truth_unf_scored, queries):
                delta_scored = exact_topk_scored(lw_vecs, lw_cats, q, k=10, filter_cat=None, metric=metric, id_offset=n_rows)
                merged = sorted(base_scored + delta_scored, key=lambda x: (x[0], x[1]))[:10]
                lw_truth.append({row_id for _, row_id in merged})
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
            "rerank": eff_rerank,
            "requested_rerank": rerank,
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



def assert_rows_equal(qname: str, pg_rows, tdb_rows, float_cols=(), rel_tol: float = 1e-6, abs_tol: float = 1e-6):
    """Verify TreeDB and PostgreSQL return identical rows (within float tolerance for float_cols)."""
    assert len(pg_rows) > 0, f"hybrid {qname} returned empty PostgreSQL result set"
    assert len(pg_rows) == len(tdb_rows), f"hybrid {qname} row count mismatch: pg={len(pg_rows)} tdb={len(tdb_rows)}"
    for r_idx, (pg_row, tdb_row) in enumerate(zip(pg_rows, tdb_rows)):
        assert len(pg_row) == len(tdb_row), f"hybrid {qname} row {r_idx} col count mismatch: pg={len(pg_row)} tdb={len(tdb_row)}"
        for c_idx, (pv, tv) in enumerate(zip(pg_row, tdb_row)):
            if pv is None or tv is None:
                assert pv is None and tv is None, f"hybrid {qname} row {r_idx} col {c_idx} NULL mismatch: pg={pv!r} tdb={tv!r}"
                continue
            ps = pv.decode() if isinstance(pv, (bytes, bytearray)) else str(pv)
            ts = tv.decode() if isinstance(tv, (bytes, bytearray)) else str(tv)
            if c_idx in float_cols:
                pf, tf = float(ps), float(ts)
                assert math.isfinite(pf) and math.isfinite(tf), f"hybrid {qname} row {r_idx} col {c_idx} non-finite: pg={pf} tdb={tf}"
                assert math.isclose(pf, tf, rel_tol=rel_tol, abs_tol=abs_tol), (
                    f"hybrid {qname} row {r_idx} col {c_idx} float mismatch: pg={pf} tdb={tf}"
                )
            else:
                assert ps == ts, f"hybrid {qname} row {r_idx} col {c_idx} value mismatch: pg={ps!r} tdb={ts!r}"


def run_codec_sweep_case(dsn, tdb_dir: Path, n_rows: int, dims: int, n_queries: int,
                         m: int, ef_c: int, ef_s: int, rerank: int,
                         codecs: list, metric: str = "cosine", vector_rep: str = "",
                         reset_tdb_cmd: str = "", skip_pg_hnsw: bool = False):
    """Run pgvector once and benchmark each TreeDB quantized codec in its own isolated backend."""
    if len(codecs) > 1 and not reset_tdb_cmd:
        raise ValueError(
            "--codec-sweep with multiple codecs requires --reset-tdb-cmd to isolate "
            "<tdb_dir>/collections per codec, or invoke --codec-sweep with a single codec "
            "against a fresh backend directory"
        )
    pg_opclass, pg_op, tdb_metric = METRIC_SPEC[metric]
    eff_rep = vector_rep if metric == "cosine" else ""
    use_streaming = (n_rows * dims) > 15_000_000
    print(f"\n=== Matrix 3C Codec Pareto Sweep: {n_rows:,} x {dims}D metric={metric} codecs={','.join(codecs)} rep={eff_rep or 'legacy'} stream={use_streaming} ===", flush=True)
    centers = gen_cluster_centers(dims, n_cats=10, seed=42)
    queries = gen_queries(centers, dims, n_queries=n_queries, seed=999)
    vecs = cats = None
    truth_unf = truth_flt = None
    if not use_streaming:
        vecs, cats, _ = gen_clustered_vectors(n_rows, dims, n_cats=10, seed=42)
        truth_unf = [exact_topk(vecs, cats, q, k=10, filter_cat=None, metric=metric) for q in queries]
        truth_flt = [exact_topk(vecs, cats, q, k=10, filter_cat="c0", metric=metric) for q in queries]

    c = Connection(dsn)
    try:
        c.query("CREATE EXTENSION IF NOT EXISTS vector")
        c.query("CREATE EXTENSION IF NOT EXISTS treedb_ipc")
        c.query("DO $$ BEGIN CREATE SERVER tdb FOREIGN DATA WRAPPER treedb_ipc; EXCEPTION WHEN duplicate_object THEN NULL; END $$")

        pg_tbl = f"pgv_cs_{n_rows}_{dims}"
        c.query(f"DROP TABLE IF EXISTS {pg_tbl}")
        c.query(f"CREATE TABLE {pg_tbl} (id bigint PRIMARY KEY, cat text NOT NULL, emb vector({dims}) NOT NULL)")
        batch = 5000
        t0 = time.perf_counter()
        if use_streaming:
            for s_off, vc, cc in iter_vector_chunks(centers, n_rows, dims, chunk_size=batch, n_cats=10, seed=42):
                lines = [
                    f"{s_off+j+1}\t{cc[j]}\t[" + ",".join(f"{x:.5f}" for x in vc[j]) + "]\n"
                    for j in range(len(vc))
                ]
                copy_text(c, f"COPY {pg_tbl} FROM STDIN", "".join(lines).encode())
        else:
            for s_off in range(0, n_rows, batch):
                lines = [f"{i+1}\t{cats[i]}\t[{','.join(f'{x:.5f}' for x in vecs[i])}]\n" for i in range(s_off, min(s_off + batch, n_rows))]
                copy_text(c, f"COPY {pg_tbl} FROM STDIN", "".join(lines).encode())
        pg_load_s = time.perf_counter() - t0
        if use_streaming:
            c.query("SET enable_indexscan = off")
            c.query("SET enable_bitmapscan = off")
            truth_unf = [{row_id for _, row_id in pg_exact_topk_scored(c, pg_tbl, pg_op, q, k=10, filter_cat=None)} for q in queries]
            truth_flt = [{row_id for _, row_id in pg_exact_topk_scored(c, pg_tbl, pg_op, q, k=10, filter_cat="c0")} for q in queries]
            c.query("RESET enable_indexscan")
            c.query("RESET enable_bitmapscan")
        pg_build_s = 0.0
        pg_disk_mib = 0.0
        pg_unf = None
        pg_flt = None
        if not skip_pg_hnsw:
            t1 = time.perf_counter()
            c.query(f"CREATE INDEX {pg_tbl}_hnsw ON {pg_tbl} USING hnsw (emb {pg_opclass}) WITH (m = {m}, ef_construction = {ef_c})")
            c.query(f"CREATE INDEX {pg_tbl}_cat ON {pg_tbl} (cat)")
            c.query(f"VACUUM ANALYZE {pg_tbl}")
            pg_build_s = time.perf_counter() - t1
            _, _, sz_rows = c.query(f"SELECT pg_total_relation_size('{pg_tbl}'::regclass)")
            pg_disk_mib = int(sz_rows[0][0]) / (1024 * 1024)

            pg_sql_unf = [f"SELECT id, emb {pg_op} '[{','.join(f'{x:.5f}' for x in q)}]'::vector AS d FROM {pg_tbl} ORDER BY d LIMIT 10" for q in queries]
            pg_sql_flt = [f"SELECT id, emb {pg_op} '[{','.join(f'{x:.5f}' for x in q)}]'::vector AS d FROM {pg_tbl} WHERE cat = 'c0' ORDER BY d LIMIT 10" for q in queries]
            pg_unf = run_queries_1c(c, pg_sql_unf, truth_unf, (f"SET hnsw.ef_search = {ef_s}",))
            pg_unf.update(run_queries_4c(dsn, pg_sql_unf, (f"SET hnsw.ef_search = {ef_s}",)))
            pg_flt = run_queries_1c(c, pg_sql_flt, truth_flt, (f"SET hnsw.ef_search = {ef_s}", "SET hnsw.iterative_scan = relaxed_order"))
            pg_flt.update(run_queries_4c(dsn, pg_sql_flt, (f"SET hnsw.ef_search = {ef_s}", "SET hnsw.iterative_scan = relaxed_order")))
            print(
                f"  pgvector HNSW           | build={pg_build_s:.2f}s disk={pg_disk_mib:.1f} MiB | "
                f"UNF p50={pg_unf['p50_ms']}ms ({pg_unf['qps_4c']} 4c, rec={pg_unf['recall_avg']}) | "
                f"FLT10% p50={pg_flt['p50_ms']}ms ({pg_flt['qps_4c']} 4c, rec={pg_flt['recall_avg']})",
                flush=True,
            )

        codec_results = {}
        for codec in codecs:
            if reset_tdb_cmd:
                c.close()
                subprocess.run(reset_tdb_cmd, shell=True, check=True)
                c = Connection(dsn)
            if (tdb_dir / "collections").exists():
                raise RuntimeError(
                    f"refusing to measure codec {codec!r} into non-empty backend directory "
                    f"{tdb_dir / 'collections'}; pass --reset-tdb-cmd or start from a clean --tdb-dir"
                )
            tdb_tbl = f"tdb_cs_{codec.replace('-', '_')}_{n_rows}_{dims}"
            tdb_store = f"cs_{codec[:10]}_{n_rows}_{dims}_{secrets.token_hex(3)}"
            c.query(f"DROP FOREIGN TABLE IF EXISTS {tdb_tbl}")
            rep_opt = f", vector_representation '{eff_rep}'" if eff_rep else ""
            rerank_opt = f", vector_rerank_candidates '{rerank}'" if rerank > 0 else ""
            c.query(
                f"CREATE FOREIGN TABLE {tdb_tbl} (id bigint NOT NULL, cat text NOT NULL, emb float4[] NOT NULL) "
                f"SERVER tdb OPTIONS (store '{tdb_store}', engine 'vector', pk 'id', indexes 'cat', "
                f"vector_col 'emb', vector_dim '{dims}', metric '{tdb_metric}', "
                f"vector_m '{m}', vector_ef_construction '{ef_c}', "
                f"vector_quant '{codec}'{rerank_opt}{rep_opt})"
            )
            t0 = time.perf_counter()
            if use_streaming:
                for s_off, vc, cc in iter_vector_chunks(centers, n_rows, dims, chunk_size=batch, n_cats=10, seed=42):
                    lines = [
                        f"{s_off+j+1}\t{cc[j]}\t{{" + ",".join(f"{x:.5f}" for x in vc[j]) + "}\n"
                        for j in range(len(vc))
                    ]
                    copy_text(c, f"COPY {tdb_tbl} FROM STDIN", "".join(lines).encode())
            else:
                for s_off in range(0, n_rows, batch):
                    lines = [f"{i+1}\t{cats[i]}\t{{{','.join(f'{x:.5f}' for x in vecs[i])}}}\n" for i in range(s_off, min(s_off + batch, n_rows))]
                    copy_text(c, f"COPY {tdb_tbl} FROM STDIN", "".join(lines).encode())
            tdb_load_s = time.perf_counter() - t0
            t1 = time.perf_counter()
            c.query(f"SELECT treedb_rebuild_vector_index('{tdb_tbl}'::regclass)")
            tdb_build_s = time.perf_counter() - t1
            disk_bd = wal_excl_breakdown(tdb_dir)
            tdb_disk_mib = disk_bd["total_bytes"] / (1024 * 1024)

            tdb_sql_unf = [f"SELECT id, treedb_vector_distance(emb, ARRAY[{','.join(f'{x:.5f}' for x in q)}]::float4[], '{tdb_metric}') AS d FROM {tdb_tbl} ORDER BY d LIMIT 10" for q in queries]
            tdb_sql_flt = [f"SELECT id, treedb_vector_distance(emb, ARRAY[{','.join(f'{x:.5f}' for x in q)}]::float4[], '{tdb_metric}') AS d FROM {tdb_tbl} WHERE cat = 'c0' ORDER BY d LIMIT 10" for q in queries]

            modes = {}
            eff_codec_rerank = effective_rerank_candidates(rerank, codec, dims, top_k=10)
            for mode_name, setup in [
                ("rerank", ("SET treedb_ipc.vector_query_mode = 'quantized_rerank'", f"SET treedb_ipc.vector_quant_index = '{codec}'", f"SET treedb_ipc.vector_rerank_candidates = {rerank if rerank > 0 else 0}")),
                ("q_only", ("SET treedb_ipc.vector_query_mode = 'quantized_only'", f"SET treedb_ipc.vector_quant_index = '{codec}'")),
            ]:
                u = run_queries_1c(c, tdb_sql_unf, truth_unf, setup)
                u.update(run_queries_4c(dsn, tdb_sql_unf, setup))
                fl = run_queries_1c(c, tdb_sql_flt, truth_flt, setup)
                fl.update(run_queries_4c(dsn, tdb_sql_flt, setup))
                modes[mode_name] = {"unfiltered": u, "filtered_10pct": fl}
                print(
                    f"  TreeDB {codec:19s} ({mode_name:6s}) | build={tdb_build_s:.2f}s disk={tdb_disk_mib:.1f} MiB | "
                    f"UNF p50={u['p50_ms']}ms ({u['qps_4c']} 4c, rec={u['recall_avg']}) | "
                    f"FLT10% p50={fl['p50_ms']}ms ({fl['qps_4c']} 4c, rec={fl['recall_avg']})",
                    flush=True,
                )
            codec_results[codec] = {
                "load_s": round(tdb_load_s, 3),
                "build_s": round(tdb_build_s, 3),
                "disk_mib": round(tdb_disk_mib, 2),
                "disk_breakdown": disk_bd,
                "rerank": eff_codec_rerank,
                "requested_rerank": rerank,
                "modes": modes,
            }

        return {
            "kind": "codec_sweep",
            "rows": n_rows,
            "dims": dims,
            "metric": metric,
            "vector_representation": eff_rep,
            "pgvector": {"load_s": round(pg_load_s, 3), "build_s": round(pg_build_s, 3), "disk_mib": round(pg_disk_mib, 2), "unfiltered": pg_unf, "filtered_10pct": pg_flt},
            "treedb_codecs": codec_results,
        }
    finally:
        c.close()


def run_hybrid_bench(dsn, tdb_dir: Path, n_rows: int, dims: int, n_queries: int, m: int, ef_c: int, ef_s: int, rerank: int):
    """Unified single-table engine='hybrid' showcase: OLTP + columnar GROUP BY + filtered vector ANN vs PG 17 + pgvector."""
    print(f"\n=== Unified Hybrid Showcase: {n_rows:,} x {dims}D (OLTP + Columnar + Vector on ONE table) ===", flush=True)
    vecs, cats, centers = gen_clustered_vectors(n_rows, dims, n_cats=10, seed=42)
    queries = gen_queries(centers, dims, n_queries=n_queries, seed=999)
    truth_flt = [exact_topk(vecs, cats, q, k=10, filter_cat="c0", metric="cosine") for q in queries]

    def med_ms(conn, sql, reps=30, warmup=5):
        for _ in range(warmup):
            conn.query(sql)
        lats = []
        rows_out = None
        for _ in range(reps):
            t0 = time.perf_counter()
            _, _, rows_out = conn.query(sql)
            lats.append((time.perf_counter() - t0) * 1000.0)
        lats.sort()
        return round(statistics.median(lats), 3), rows_out

    c = Connection(dsn)
    try:
        c.query("CREATE EXTENSION IF NOT EXISTS vector")
        c.query("CREATE EXTENSION IF NOT EXISTS treedb_ipc")
        c.query("DO $$ BEGIN CREATE SERVER tdb FOREIGN DATA WRAPPER treedb_ipc; EXCEPTION WHEN duplicate_object THEN NULL; END $$")

        pg_tbl = f"pg_hyb_{n_rows}_{dims}"
        tdb_tbl = f"tdb_hyb_{n_rows}_{dims}"
        tdb_store = f"hyb_{n_rows}_{dims}_{secrets.token_hex(3)}"
        c.query(f"DROP TABLE IF EXISTS {pg_tbl}")
        c.query(f"DROP FOREIGN TABLE IF EXISTS {tdb_tbl}")

        c.query(f"CREATE TABLE {pg_tbl} (id bigint PRIMARY KEY, cat text NOT NULL, f8 double precision, i8 bigint, flag boolean, emb vector({dims}) NOT NULL)")
        c.query(
            f"CREATE FOREIGN TABLE {tdb_tbl} (id bigint NOT NULL, cat text NOT NULL, f8 double precision, i8 bigint, flag boolean, emb float4[] NOT NULL) "
            f"SERVER tdb OPTIONS (store '{tdb_store}', engine 'hybrid', pk 'id', indexes 'cat', columns 'cat,f8,i8,flag', "
            f"vector_col 'emb', vector_dim '{dims}', metric 'cosine', vector_m '{m}', vector_ef_construction '{ef_c}', "
            f"vector_quant 'scalar_u8', vector_rerank_candidates '{rerank}')"
        )

        batch = 5000
        for s_off in range(0, n_rows, batch):
            pg_lines, tdb_lines = [], []
            for i in range(s_off, min(s_off + batch, n_rows)):
                f8 = round((i % 1000) * 0.25 + 1.5, 4)
                fl = "t" if (i % 3) != 0 else "f"
                vec_str = ",".join(f"{x:.5f}" for x in vecs[i])
                pg_lines.append(f"{i+1}\t{cats[i]}\t{f8}\t{i}\t{fl}\t[{vec_str}]\n")
                tdb_lines.append(f"{i+1}\t{cats[i]}\t{f8}\t{i}\t{fl}\t{{{vec_str}}}\n")
            copy_text(c, f"COPY {pg_tbl} FROM STDIN", "".join(pg_lines).encode())
            copy_text(c, f"COPY {tdb_tbl} FROM STDIN", "".join(tdb_lines).encode())

        c.query(f"CREATE INDEX {pg_tbl}_cat_id ON {pg_tbl} (cat, id)")
        c.query(f"CREATE INDEX {pg_tbl}_hnsw ON {pg_tbl} USING hnsw (emb vector_cosine_ops) WITH (m = {m}, ef_construction = {ef_c})")
        c.query(f"VACUUM ANALYZE {pg_tbl}")
        c.query(f"SELECT treedb_rebuild_vector_index('{tdb_tbl}'::regclass)")

        half = n_rows // 2
        pk_target = min(12345, max(1, n_rows // 4))
        sql_res = {}
        for qname, tmpl, float_cols in [
            ("pk_point", f"SELECT id, cat, f8 FROM {{tbl}} WHERE id = {pk_target}", (2,)),
            ("sec_idx_limit100", "SELECT id, cat, f8 FROM {tbl} WHERE cat = 'c0' ORDER BY id ASC LIMIT 100", (2,)),
            ("count_star", "SELECT COUNT(*) FROM {tbl}", ()),
            ("grp_float8_sum_min_max", "SELECT cat, COUNT(*), SUM(f8), MIN(f8), MAX(f8) FROM {tbl} GROUP BY cat ORDER BY cat", (2, 3, 4)),
            ("flt_grp_float8_sum_bool", f"SELECT cat, COUNT(*), SUM(f8) FROM {{tbl}} WHERE i8 >= {half} AND flag = true GROUP BY cat ORDER BY cat", (2,)),
        ]:
            pg_ms, pg_rows = med_ms(c, tmpl.replace("{tbl}", pg_tbl))
            tdb_ms, tdb_rows = med_ms(c, tmpl.replace("{tbl}", tdb_tbl))
            assert_rows_equal(qname, pg_rows, tdb_rows, float_cols=float_cols)
            ratio = round(pg_ms / tdb_ms, 2) if tdb_ms > 0 else 0.0
            sql_res[qname] = {"treedb_hybrid_ms": tdb_ms, "pg_ms": pg_ms, "speedup_vs_pg": ratio}
            print(f"  HYBRID {qname:24s} | TreeDB={tdb_ms:6.3f} ms | PG={pg_ms:6.3f} ms | {ratio:.2f}x", flush=True)

        pg_sql_flt = [f"SELECT id, emb <=> '[{','.join(f'{x:.5f}' for x in q)}]'::vector AS d FROM {pg_tbl} WHERE cat = 'c0' ORDER BY d LIMIT 10" for q in queries]
        tdb_sql_flt = [f"SELECT id, treedb_vector_distance(emb, ARRAY[{','.join(f'{x:.5f}' for x in q)}]::float4[], 'cosine') AS d FROM {tdb_tbl} WHERE cat = 'c0' ORDER BY d LIMIT 10" for q in queries]
        pg_vec = run_queries_1c(c, pg_sql_flt, truth_flt, (f"SET hnsw.ef_search = {ef_s}", "SET hnsw.iterative_scan = relaxed_order"))
        pg_vec.update(run_queries_4c(dsn, pg_sql_flt, (f"SET hnsw.ef_search = {ef_s}", "SET hnsw.iterative_scan = relaxed_order")))
        tdb_setup = ("SET treedb_ipc.vector_query_mode = 'quantized_rerank'", "SET treedb_ipc.vector_quant_index = 'scalar_u8'", f"SET treedb_ipc.vector_rerank_candidates = {rerank}")
        tdb_vec = run_queries_1c(c, tdb_sql_flt, truth_flt, tdb_setup)
        tdb_vec.update(run_queries_4c(dsn, tdb_sql_flt, tdb_setup))
        print(
            f"  HYBRID vec_flt10%               | TreeDB={tdb_vec['p50_ms']}ms ({tdb_vec['qps_4c']} 4c, rec={tdb_vec['recall_avg']}) | "
            f"PG={pg_vec['p50_ms']}ms ({pg_vec['qps_4c']} 4c, rec={pg_vec['recall_avg']})",
            flush=True,
        )
        return {
            "kind": "hybrid_showcase",
            "rows": n_rows,
            "dims": dims,
            "sql": sql_res,
            "vector_filtered_10pct": {"treedb_hybrid": tdb_vec, "pgvector": pg_vec},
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
    ap.add_argument("--rerank", type=int, default=0, help="Explicit rerank candidates (0 = server adaptive default)")
    ap.add_argument("--skip-pg-hnsw", action="store_true", help="Load pgvector table for exact ground truth but skip pgvector HNSW index build/queries")
    ap.add_argument("--metrics", default="cosine", help="Comma-separated metrics: cosine,l2,ip")
    ap.add_argument("--vector-quant", default="scalar_u8", help="TreeDB vector_quant option")
    ap.add_argument("--vector-representation", default="", help="TreeDB vector_representation option (e.g. cosine_normalized_f32_v1)")
    ap.add_argument("--live-writes", type=int, default=0, help="Insert N post-rebuild vectors without rebuilding and verify online delta recall")
    ap.add_argument("--codec-sweep", default="", help="Comma-separated codecs for isolated Pareto sweep (e.g. scalar_u8,fp8_e4m3,sq4,rabitq_1bit_fastscan)")
    ap.add_argument("--reset-tdb-cmd", default="", help="Shell command to stop treedb-ipc, wipe --tdb-dir, and start a fresh owner before each codec in --codec-sweep")
    ap.add_argument("--hybrid-bench", default="", help="Run unified single-table engine='hybrid' showcase (e.g. 50000x128)")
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
    if args.codec_sweep:
        sweep_codecs = [c.strip() for c in args.codec_sweep.split(",") if c.strip()]
        for metric in metrics:
            for n_rows, dims in cases:
                results.append(run_codec_sweep_case(
                    args.dsn, Path(args.tdb_dir), n_rows, dims, n_q,
                    args.m, args.ef_construction, args.ef_search, args.rerank,
                    codecs=sweep_codecs, metric=metric, vector_rep=args.vector_representation,
                    reset_tdb_cmd=args.reset_tdb_cmd, skip_pg_hnsw=args.skip_pg_hnsw,
                ))
    elif args.hybrid_bench:
        hr, hd = args.hybrid_bench.strip().lower().split("x")
        results.append(run_hybrid_bench(
            args.dsn, Path(args.tdb_dir), int(hr), int(hd), n_q,
            args.m, args.ef_construction, args.ef_search, args.rerank,
        ))
    else:
        for metric in metrics:
            for n_rows, dims in cases:
                res = run_case(
                    args.dsn, Path(args.tdb_dir), n_rows, dims, n_q,
                    args.m, args.ef_construction, args.ef_search, args.rerank,
                    metric=metric, vector_quant=args.vector_quant,
                    vector_rep=args.vector_representation, live_writes=args.live_writes,
                    skip_pg_hnsw=args.skip_pg_hnsw,
                )
                results.append(res)

    if args.out_json:
        Path(args.out_json).write_text(json.dumps(results, indent=2) + "\n")
        print(f"\nWrote Matrix 3C results to {args.out_json}")


if __name__ == "__main__":
    main()
