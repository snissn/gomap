# Should PostgreSQL use TreeDB’s native protocol?
**Engineering result · December 3, 2026 · separate prototype, no change to PR #6107**

**Yes for a shared owner, and transport/protocol/storage/planner optimization closes much of the gap.** A single long-lived TreeDB owner process serves concurrent PostgreSQL 17 backends over `AF_UNIX` or loopback `TCP` without embedding a Go runtime in each backend, using the stock 40-byte TDB1 frame codec with a private transactional payload protocol. Eliminating legacy 500-byte chunking, halving socket syscalls (buffered C read-ahead + persistent `WaitEventSet` + buffered Go reader/zero-copy coalesced write), cutting autocommit range/secondary RPCs from 3 RTTs to 1 RTT via lightweight `AcquireSnapshot()`, piggybacking autocommit `Begin` (2 RTTs for `COPY`/`INSERT`, 3 RTTs for `UPDATE`), and porting `#6107`'s ordered-scan `pathkeys` + `omit_payload` covering projection cut 4-client SQL latency by **26–59%** across ranges, secondary lookups, key-only covering scans, and mixed read+write workloads, while cutting 4 KiB disk footprint by **61.9%** (104.04 MiB → 39.69 MiB).

## Storage, durability, and tuning configuration

- **Durability profile:** `ProfileCommandWALDurable` (`CommandWAL = true`, `Durability = DurabilityDurable`, `ValueLog.ReadIntegrity = IntegrityVerify`, `ValueLog.CurrentWritableMmap = false`). Every committed write transaction finishes with `CommitSync()` in `XACT_EVENT_PRE_COMMIT`; autocommit `Begin` piggybacking never commits early.
- **Single-KV row layout:** Because the shared owner is one long-lived process (never handing off a store mid-transaction), each row is stored as **one native TreeDB KV entry** (`[version=2:1B][bucket:8B ordered BE][payload:N bytes]`), eliminating legacy 500-byte overflow chunking (`prefix=3` keys = 0).
- **Value-log threshold & compression:** `o.ValueLog.PointerThreshold = 1536` keeps 128 B and 1 KiB rows inline in B+tree leaves while routing 4 KiB–1 MiB values natively to the value log in 1 KV op (setting `PointerThreshold = 8192` fails on backend 4 KiB leaf page split). `o.ValueLog.Compression = ValueLogCompressionOff` was selected after benchmarking 2,048 × 4 KiB compressible rows (8 MiB logical + WAL):

| `ValueLog.Compression` (`PointerThreshold=1536`) | 2,048×4 KiB write | Warm read | Post-checkpoint read | Disk footprint |
|---|---:|---:|---:|---:|
| **`ValueLogCompressionOff`** (selected) | **150.0 ms** | **12.90 µs** | **14.78 µs** | 16.12 MiB |
| `ValueLogCompressionBlock` | 160.0 ms | 17.85 µs | 19.08 µs | 8.10 MiB |
| `ValueLogCompressionAuto` | 171.0 ms | 21.31 µs | 19.37 µs | 8.10 MiB |

- **Memtable sharding:** `o.MemtableMode = "cow_btree"`, `o.IndexOuterLeavesInValueLog = false`, `o.MemtableShards = 1` (benchmarked `1` vs `2` vs `4`: 1 shard won 1-client point `5.45 µs` vs `6.24/6.11 µs`, 4-client point `323.7k` vs `299.7k/291.7k qps`, and 4-client range128 `22.0k` vs `20.6k/19.8k qps` because `cow_btree` reads are already lock-free and 1 shard avoids multi-shard merge overhead).

## Two experiments, not one

1. **C client to the stock wire protocol (`stock/`).** Minimal C client speaking stock TDB1 `HELLO`/`PING`/`GetMany` against the unmodified TreeDB native document collection server (`16,384` × 128-byte JSON documents, 32 warmups + 1,200 timed requests per batch size). On this host (`i5-11400F`, loopback TCP): **24,682 docs/s** at batch size 1 (`40.51 µs`), **129,920 docs/s** at batch size 8 (`61.58 µs`), and **316,265 docs/s** at batch size 64 (`202.36 µs`). Each batch size validates every document ID, length, and found bitmap.
2. **Shared transactional SQL owner (`src/` + `ext/`).** Persistent authenticated connection per PostgreSQL backend over `AF_UNIX` or loopback `TCP`, reusing embedded `ConditionalTxn` storage (`InitConditionalTxnWithSnapshot`) for explicit/mutating transactions and lightweight `AcquireSnapshot()` for standalone autocommit range/secondary queries.

## Go owner microbenchmarks & profiles (`AF_UNIX`, `-count=5 -benchmem`)

Direct Go `testing.B` comparison (`benchstat`, baseline `f53894b3` vs candidate) isolating the Go owner process:

| Benchmark | Base `sec/op` | Cand `sec/op` | Base `B/op` | Cand `B/op` | Base `allocs/op` | Cand `allocs/op` |
|---|---:|---:|---:|---:|---:|---:|
| `Owner_EchoNoop` | 5.72 µs | 4.84–7.06 µs* | 88 B | **0 B (-100%)** | 3 | **0 (-100%)** |
| `Owner_Point128` | 6.29 µs | 5.06–8.14 µs* | 104 B | **0 B (-100%)** | 4 | **0 (-100%)** |
| `Owner_Point4K` | 12.48 µs | 12.90–15.95 µs† | 1,016 B | 8,824 B† | 17 | **9 (-47%)** |
| `Owner_Range128` | 101.11 µs | **71.70 µs (-29%)** | 8.50 KiB | **2.03 KiB (-76%)** | 69 | **20 (-71%)** |
| `Owner_Secondary` | 41.48 µs | **18.50 µs (-55%)** | 56.64 KiB | **2.05 KiB (-96%)** | 72 | **20 (-72%)** |
| `Owner_SecondaryKeyOnly` | 41.98 µs | **10.48 µs (-75%)** | 56.64 KiB | **2.05 KiB (-96%)** | 72 | **20 (-72%)** |
| `Owner_BatchInsert128` | 2.755 ms | **2.123 ms (-23%)** | 512.7 KiB | 503.2 KiB | 1,284 | **846 (-34%)** |
| `Owner_Update128` | 1.955 ms | **1.459 ms (-25%)** | 15.78 KiB | **14.22 KiB (-10%)** | 61 | **46 (-25%)** |
| `Owner_MixedReadWrite` | 113.64 µs | **68.84 µs (-39%)** | 9.47 KiB | **2.73 KiB (-71%)** | 69 | **22 (-68%)** |

*\*`EchoNoop` and `Point128` hit `4.84 µs` / `5.06 µs` on quiet runs and `7.06 µs` / `8.14 µs` during concurrent host load; allocations are deterministically `0 B/op, 0 allocs/op`.*
*†In the warm uncheckpointed Go microbenchmark, baseline's 500 B chunking kept 4 KiB rows inside the RAM memtable while candidate's `PointerThreshold=1536` writes 4 KiB rows directly to the persistent value log (`cowReadWorkspace.grow` inside read-only `TreeDB/`). In real PG 17.5 SQL 4 KiB benchmarks below, single-KV + one-shot/projection wins by 40–57% latency and 61.9% smaller disk footprint.*

In CPU/memory pprof across `Point128|Point4K|Range128|Secondary|Update128`: total allocated objects fell **6.95M → 4.23M (-39.2%)**, total allocated bytes fell **3.15 GB → 1.97 GB (-37.4%)**, `cowTryReserveWithCopyArena` fell **1.82 GB (57.8%) → 83.8 MB (4.25%, 21.7× reduction)**, GC `runtime.scanObject` CPU fell **10.54% → 3.42% (-67.6%)**, and **zero `fdwipc.*` functions remain in the top-15 allocation sites**.

## Paired PostgreSQL 17.5 SQL results (Baseline `f53894b3` vs Candidate)

All paired runs use PostgreSQL 17.5 (`pg17-priv-6117-base` immutable baseline vs `pg17-priv-6117` candidate), warm prepared binary queries, 3 repetitions (medians of per-rep p50 latency and QPS), `GOMAXPROCS=4`, separate driver processes for 4-client concurrency.

### 1. C-frame calibration (`treedb_ipc_probe(1000, trips)`) & No-op controls

| Transport & Trips | Base median µs/op | Cand median µs/op | Base `recv_calls` | Cand `recv_calls` | `recv_calls` delta |
|---|---:|---:|---:|---:|---:|
| `AF_UNIX` 1-trip (1,000 ops) | 10.88 µs | **10.59 µs** (8.52 µs quiet) | 3,000 | **1,000** | **-66.7%** |
| `AF_UNIX` 3-trip (1,000 ops) | 32.88 µs | 35.35 µs (23.66 µs quiet) | 7,000 | **3,000** | **-57.1%** |
| `TCP` 1-trip (1,000 ops) | 39.68 µs | **30.79 µs (-22.4%)** | 2,704 | **1,000** | **-63.0%** |
| `TCP` 3-trip (1,000 ops) | 111.86 µs | **87.94 µs (-21.4%)** | 5,845 | **3,000** | **-48.7%** |

Expanded `AF_UNIX` 4-client no-op controls (candidate): `sql_echo` vs `ipc_echo` — `point`: `47.7 µs / 60.8k` vs `78.7 µs / 39.8k`; `range8`: `70.0 µs / 43.9k` vs `84.2 µs / 38.3k`; `range128`: `137.5 µs / 24.7k` vs `149.1 µs / 22.6k`; `secondary`: `107.2 µs / 31.3k` vs `79.2 µs / 39.7k`; `secondary_keyonly`: `99.2 µs / 33.6k` vs `77.5 µs / 37.7k`.

### 2. 128 B rows — `AF_UNIX` (64,000 rows, 3 reps)

| Workload | Heap (`p50 / qps`) | Direct FDW (`p50 / qps`) | Base IPC (`p50 / qps`) | Cand IPC (`p50 / qps`) | Cand vs Base |
|---|---:|---:|---:|---:|---:|
| 1c `point` | 39.0 µs / 19,761 | 42.1 µs / 19,956 | 58.1 µs / 14,456 | **53.0 µs / 15,646** | **-8.8% p50 / +8.2% qps** |
| 1c `range8` | 56.4 µs / 14,520 | 68.9 µs / 11,906 | 125.6 µs / 6,956 | **79.6 µs / 10,410** | **-36.6% p50 / +49.7% qps** |
| 1c `range128` | 108.1 µs / 7,902 | 202.8 µs / 4,818 | 255.7 µs / 3,624 | **181.7 µs / 5,129** | **-28.9% p50 / +41.5% qps** |
| 1c `secondary` | 52.1 µs / 15,704 | 82.4 µs / 10,081 | 130.0 µs / 6,733 | **74.7 µs / 11,336** | **-42.5% p50 / +68.4% qps** |
| 1c `secondary_keyonly` | 51.5 µs / 16,084 | 85.9 µs / 9,923 | 121.8 µs / 7,299 | **70.8 µs / 11,632** | **-41.9% p50 / +59.4% qps** |
| 1c `update` (synced) | 1,182.0 µs / 705 | 1,218.2 µs / 690 | 1,277.3 µs / 664 | **1,254.9 µs / 675** | **-1.8% p50 / +1.7% qps** |
| 4c `point` | 58.0 µs / 53,628 | not shared | 85.2 µs / 38,620 | **81.6 µs / 39,186** | **-4.2% p50 / +1.5% qps** |
| 4c `hot` | 53.7 µs / 57,173 | not shared | 88.5 µs / 36,656 | **80.2 µs / 39,765** | **-9.4% p50 / +8.5% qps** |
| 4c `range8` | 69.8 µs / 45,110 | not shared | 194.5 µs / 17,032 | **108.7 µs / 27,562** | **-44.1% p50 / +61.8% qps** |
| 4c `range128` | 145.6 µs / 23,660 | not shared | 407.7 µs / 8,103 | **301.1 µs / 11,771** | **-26.1% p50 / +45.3% qps** |
| 4c `secondary` | 69.3 µs / 45,177 | not shared | 199.0 µs / 14,763 | **110.6 µs / 27,251** | **-44.4% p50 / +84.6% qps** |
| 4c `secondary_keyonly` | 70.9 µs / 43,523 | not shared | 204.1 µs / 16,136 | **104.2 µs / 28,559** | **-48.9% p50 / +77.0% qps** |
| 4c `update` (synced) | 2,315.7 µs / 1,524 | not shared | 2,634.5 µs / 1,495 | **2,449.3 µs / 1,514** | **-7.0% p50 / +1.3% qps** |
| 4c `mixed_rw` (3R+1W) | 139.8 µs R / 1,186 µs W | not shared | 378.2 µs R / 1,412 µs W | **251.9 µs R / 1,322 µs W** | **-33.4% read p50 / -6.4% write p50** |
| `COPY` (2,000 rows/tx) | 190,955 rows/s | 145,098 rows/s | 151,035 rows/s | **152,042 rows/s** | +0.7% (disk: 32.03 → 40.03 MiB) |

### 3. 128 B rows — `TCP` loopback (64,000 rows, 3 reps, matched pair)

| Workload | Heap (`p50 / qps`) | Base IPC (`p50 / qps`) | Cand IPC (`p50 / qps`) | Cand vs Base |
|---|---:|---:|---:|---:|
| 1c `point` | 56.8 µs / 13,363 | 106.5 µs / 6,136 | **101.8 µs / 7,904** | **-4.4% p50 / +28.8% qps** |
| 1c `range8` | 74.6 µs / 7,024 | 257.0 µs / 3,056 | **138.0 µs / 5,288** | **-46.3% p50 / +73.0% qps** |
| 1c `range128` | 162.8 µs / 3,681 | 445.0 µs / 1,692 | **285.4 µs / 2,472** | **-35.9% p50 / +46.1% qps** |
| 1c `secondary` | 76.0 µs / 7,957 | 252.8 µs / 2,437 | **112.4 µs / 6,445** | **-55.5% p50 / +164.5% qps** |
| 1c `secondary_keyonly` | 70.1 µs / 8,341 | 258.9 µs / 1,893 | **119.2 µs / 6,059** | **-54.0% p50 / +220.1% qps** |
| 4c `point` | 59.9 µs / 35,251 | 151.5 µs / 12,598 | **116.8 µs / 15,468** | **-22.9% p50 / +22.8% qps** |
| 4c `range8` | 73.4 µs / 27,498 | 366.0 µs / 5,924 | **150.5 µs / 9,501** | **-58.9% p50 / +60.4% qps** |
| 4c `range128` | 176.8 µs / 12,726 | 698.8 µs / 3,566 | **423.4 µs / 4,938** | **-39.4% p50 / +38.5% qps** |
| 4c `secondary` | 74.0 µs / 31,422 | 340.6 µs / 5,263 | **164.1 µs / 12,268** | **-51.8% p50 / +133.1% qps** |
| 4c `secondary_keyonly` | 73.0 µs / 40,970 | 338.8 µs / 6,066 | **138.4 µs / 15,660** | **-59.1% p50 / +158.2% qps** |
| 4c `update` (synced) | 2,985.1 µs / 1,144 | 3,734.3 µs / 904 | **3,274.9 µs / 1,087** | **-12.3% p50 / +20.2% qps** |
| 4c `mixed_rw` (3R+1W) | 170.5 µs R / 1,388 µs W | 923.1 µs R / 2,671 µs W | **291.9 µs R / 2,102 µs W** | **-68.4% read p50 / +31.8% read qps** |

### 4. 4 KiB rows — `AF_UNIX` (8,000 rows, 3 reps — Single-KV Value Log vs Legacy 500 B Chunking)

| Workload | Heap (`p50 / qps`) | Base IPC (`p50 / qps`) | Cand IPC (`p50 / qps`) | Cand vs Base |
|---|---:|---:|---:|---:|
| Disk footprint (8,000 × 4 KiB) | — | 104.04 MiB | **39.69 MiB** | **-61.9% (2.62× smaller)** |
| 1c `point` | 62.8 µs / 11,633 | 128.8 µs / 4,821 | **117.0 µs / 4,087** | -9.2% p50 / -15.2% qps |
| 1c `range8` | 139.1 µs / 5,820 | 462.1 µs / 1,401 | **265.2 µs / 3,006** | **-42.6% p50 / +114.6% qps** |
| 1c `range128` | 1,096.5 µs / 790 | 3,993.1 µs / 234 | **2,272.3 µs / 420** | **-43.1% p50 / +79.5% qps** |
| 1c `secondary` | 75.1 µs / 4,796 | 274.8 µs / 2,976 | **163.8 µs / 3,099** | **-40.4% p50 / +4.1% qps** |
| 1c `secondary_keyonly` | 64.6 µs / 6,549 | 254.4 µs / 3,389 | **109.3 µs / 5,861** | **-57.0% p50 / +72.9% qps** |
| 4c `range8` | 153.3 µs / 11,487 | 796.4 µs / 2,579 | **344.4 µs / 5,432** | **-56.8% p50 / +110.6% qps** |
| 4c `range128` | 1,213.8 µs / 2,266 | 6,963.3 µs / 507 | **3,950.4 µs / 833** | **-43.3% p50 / +64.3% qps** |
| 4c `secondary` | 91.8 µs / 18,489 | 417.0 µs / 4,229 | **237.9 µs / 8,023** | **-42.9% p50 / +89.7% qps** |
| 4c `secondary_keyonly` | 74.0 µs / 18,219 | 346.9 µs / 5,916 | **154.5 µs / 9,066** | **-55.5% p50 / +53.2% qps** |

*Note on 4 KiB 1c `point`:* median latency improves `-9.2% p50` while mean QPS is `-15.2%`, reflecting the warm-uncheckpointed value-log read vs inline 500 B chunk tradeoff on single-client point lookups; range and secondary workloads win `40–57%` on p50 (up to `+114.6%` QPS) while durable disk footprint drops `-61.9%` (`2.62×` smaller).

## Durability, planner, and safety boundaries tested

Verified in Go (`go test -race`) and through live PostgreSQL 17.5 SQL on both `AF_UNIX` and `TCP`:
- **Buffered socket framing:** 1-byte split headers/bodies over `net.Pipe()`, coalesced 16-frame bursts (single coalesced `Write` per response and buffered `Read`), malformed/oversized frame rejection, and C `rxbuf` reset (`rxpos = rxlen = 0`) + socket close on every `EINTR`/cancel/timeout/error (`drop()`).
- **Single-KV large values (`4 KiB`, `8 KiB`, `64 KiB`, `1 MiB`):** zero prefix-3 chunk keys, staged read-your-own-writes inside `ConditionalTxn`, `ErrConcurrentModification` conflict detection, resize/shrink/delete, and `Close`+reopen durability.
- **One-shot snapshot isolation:** standalone autocommit range/secondary queries pin ONE lightweight `Snapshot` (not a 184 KiB `ConditionalTxn`), preserve snapshot isolation across concurrent commits between page 1 and page 2, and always release the snapshot on exhaustion, early `LIMIT` (`X`), mid-scan PG `elog(ERROR)` (`XACT_EVENT_ABORT`), or client disconnect.
- **Transaction atomicity & no pre-`PRE_COMMIT` commit:** `BEGIN; UPDATE; ROLLBACK`, `SAVEPOINT` rejection, `AFTER` trigger raising an error on `INSERT` and `UPDATE`, intra-batch duplicate PK (`INSERT VALUES (1,...), (1,...)`), and multi-row `UPDATE` failing on row 2 all roll back with zero partial writes.
- **Planner pushdowns:** `EXPLAIN` verifies PostgreSQL `Sort` elimination for `ORDER BY id ASC/DESC`, `ORDER BY bucket, id`, `ORDER BY bucket DESC, id DESC`, and `WHERE bucket = $1 ... ORDER BY id ASC/DESC`; `omit_payload` activates on key-only/`COUNT(*)` queries and is strictly excluded for `varattno == 0` (`SELECT ipc_t`), unpushed payload quals (`octet_length(payload) > 0`), `RETURNING`, DML target scans, and `FOR UPDATE`.
- **Crash, lost-ACK, and cancellation oracles:** 4 attributed process SIGKILLs (2 owner + 2 PG backend) against an fsynced ack oracle, deliberate ACK drop after `CommitSync()`, and `pg_cancel_backend()` against a `SIGSTOP`ped owner followed by backend reuse all pass on both `AF_UNIX` and `TCP`.

## Decision

Keep the direct FDW (`#6107`) as the dedicated single-session fast path and comparator. For multi-backend pooling, use one long-lived shared owner over `AF_UNIX` with the single-KV layout, 1-RTT one-shot snapshot reads, piggybacked autocommit `Begin`, persistent `WaitEventSet` + read-ahead framing, ordered-scan `pathkeys`, and covering `omit_payload` projection. Next steps before productionizing: graduate the transactional session command family into the production native service with real multi-tenant authorization, and evaluate planner-driven batched point lookups (`IN (...)` / nested-loop batching) where `GetMany` already scales to >300k docs/s.
