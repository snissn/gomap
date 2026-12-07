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

- **Memtable limits, leaf cache & sharding:** `o.MemtableMode = "cow_btree"`, `o.COWMemtableLimits = td.StandaloneCOWMemtableLimits()` (scales `MaxInFlightBytes` 64 MiB → 1 GiB and conflict-history ring 4,096 → 65,536 slots so 4-client disjoint batch updates never expire conflict history), `o.IndexOuterLeavesInValueLog = false` (pager-backed `index.db` cached via OS mmap, with `o.LeafPageReadCacheEntries = -1` disabling the unused `leaf_vlog` outer-leaf cache), `o.MemtableShards = 1` (benchmarked `1` vs `2` vs `4`: 1 shard won 1-client point `5.45 µs` vs `6.24/6.11 µs`, 4-client point `323.7k` vs `299.7k/291.7k qps`, and 4-client range128 `22.0k` vs `20.6k/19.8k qps` because `cow_btree` reads are already lock-free and 1 shard avoids multi-shard merge overhead).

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

### 5. Heavy Multi-GB Benchmark (500,000 × 4 KiB = 2.0 GiB raw, 50 buckets, Settled vs Unsettled & 4-Client)

To validate scaling beyond 128k small rows and eliminate unfair PostgreSQL TOAST compression, all three engines were seeded with **500,000 incompressible 4 KiB rows** (2.0 GiB raw payload, 50 buckets = 10,000 rows/bucket) on NVMe (`i5-11400F`, `GOMAXPROCS=4`, PG 17.5 with `fsync=on, synchronous_commit=on, full_page_writes=on`), measured both **Unsettled** (immediately post-seed) and **Settled** (`VACUUM ANALYZE` + `CHECKPOINT` for `PG_heap`; graceful close + reopen checkpoint for `TreeDB #6107` and `TreeDB #6117`).

#### Kernel durability proof (`strace -f -e trace=fdatasync,fsync`)

Tracing the live `owner` process across 10 committed write transactions (5 `INSERT` + 5 `UPDATE`) and 10 read-only `SELECT`s recorded **13 `fdatasync` + 32 `fsync` = 45 kernel sync syscalls** (`fdatasync` on every committed write transaction's `CommitSync()` in `XACT_EVENT_PRE_COMMIT`, plus `fsync` on DB init/segment rotation/checkpoint, and zero syncs on read-only queries).

#### Seed, disk footprint, and RSS (`#6107` vs `#6117` memtable/storage discrepancy)

| Metric (500k × 4 KiB incompressible) | `PG_heap` (17.5) | `TreeDB #6107` (in-process, 1,536 B chunks) | **`TreeDB #6117` (shared owner, single-KV + vlog)** |
|---|---:|---:|---:|
| Seed time / throughput | 26.94 s (`18,563` rows/s, `72.5` MiB/s) | 11.79 s (`42,422` rows/s, `165.7` MiB/s) | **15.64 s (`31,975` rows/s, `124.9` MiB/s)** |
| Unsettled disk footprint | `3,719.7` MiB (`2,695.7` rel + `1,024.0` `pg_wal`) | `5,132.0` MiB (`2,952.0` `index.db` + `2,180.0` `wal`) | **`2,044.4` MiB** (`4.0` `index.db` + `1,980.3` `value_vlog` + `60.1` `wal`) |
| Settled disk footprint | `3,788.1` MiB (`2,764.1` rel + `1,024.0` `pg_wal`) | `2,968.0` MiB (`2,964.0` `index.db` + `4.0` `wal`) | **`2,061.8` MiB** (`28.0` `index.db` + `2,029.8` `value_vlog` + `4.0` `wal`) |
| Unsettled RSS | `17.6` MiB/backend (+`128` MiB `shared_buffers`) | `3,125.4` MiB (single PG backend) | **`838.7` MiB** (shared owner across all backends) |
| Settled RSS | `151.4` MiB/backend (+`128` MiB `shared_buffers`) | `1,717.3` MiB (single PG backend) | **`578.0` MiB** post-restart / **`666.2` MiB** post-bench |

**Why `#6107` and `#6117` diverge so sharply on disk and RSS:** `#6107` (`26cbeae5dc`) sets `ValueLog.PointerThreshold = 1600` and splits every 4 KiB row into 3 inline 1,536-byte B+tree chunks (`0` bytes in `value_vlog`, avoiding opening a new vlog segment on backend handoffs), inflating its COW memtable, unsettled WAL (`2,180` MiB), and settled `index.db` (`2,964` MiB due to 2-entries-per-4-KiB-page internal slack and split fill factor; backend RSS `3,125` MiB unsettled / `1,717` MiB settled). `#6117` keeps `PointerThreshold = 1536`, landing 4 KiB values directly in `value_vlog` (`2,029.8` MiB) while keeping only compact `ValuePtr`s in the mmapped `index.db` pager (**`28.0` MiB settled — `105×` smaller index**, resident in the OS page cache) and WAL (`60.1` MiB unsettled / `4.0` MiB settled), cutting peak unsettled disk by **`2.51×`**, settled disk by **`30.5%`** vs `#6107` (`25.4%` vs `PG_heap` relation size), and RSS by **`2.6–3.7×`**.

#### Query & concurrent batch-update latency (Settled vs Unsettled, 1c & 4c, `AF_UNIX`)

| Workload | State | `PG_heap` (1c) | `TreeDB #6107` (1c) | **`TreeDB #6117` (1c)** | `PG_heap` (4c) | **`TreeDB #6117` (4c)** |
|---|---|---:|---:|---:|---:|---:|
| `point_burst_512` (wall / p50) | Unsettled | 71.67 ms / 137.2 µs | 50.81 ms / 94.2 µs | **66.07 ms / 124.8 µs** | 117.58 ms / 166.2 µs | **93.32 ms / 163.4 µs** |
| `point_burst_512` (wall / p50) | Settled | 62.33 ms / 118.1 µs | 51.41 ms / 100.9 µs | **66.04 ms / 123.2 µs** | 84.87 ms / 155.7 µs | **93.98 ms / 166.9 µs** |
| `range_10k_full` (median ms) | Unsettled | 142.20 ms | 87.34 ms | **92.76 ms** | 185.12 ms | **148.83 ms** |
| `range_10k_full` (median ms) | Settled | 114.93 ms | 76.84 ms | **92.83 ms** | 158.11 ms | **137.31 ms** |
| `secondary_10k_full` (median ms) | Unsettled | 155.07 ms | 112.27 ms | **111.92 ms** | 188.55 ms | **178.27 ms** |
| `secondary_10k_full` (median ms) | Settled | 179.48 ms | 110.06 ms | **123.93 ms** | 186.92 ms | **205.56 ms** |
| `full_500k_groupby` (median ms) | Unsettled | 47.13 ms | 407.06 ms | **147.28 ms** | 69.78 ms | **526.21 ms** |
| `full_500k_groupby` (median ms) | Settled | 34.74 ms | 351.68 ms | **138.38 ms** | 64.76 ms | **531.56 ms** |
| `indexed_update_500` (med / ok) | Unsettled | 37.20 ms (5/5) | 39.94 ms (5/5) | **21.07 ms (5/5)** | 52.63 ms (20/20) | **47.76 ms (20/20, 0 err)** |
| `indexed_update_500` (med / ok) | Settled | 26.24 ms (5/5) | 15.59 ms (5/5) | **26.92 ms (5/5)** | 47.25 ms (20/20) | **50.16 ms (20/20, 0 err)** |

Key engineering takeaways on 2.0 GiB:
- **Zero 4-client conflict-history expiry:** `StandaloneCOWMemtableLimits()` raises the conflict ring from 4,096 to 65,536 slots, turning 4-client concurrent 500-row indexed `UPDATE`s (1,500 KV mutations/commit × 20 commits) from `15/20` into **`20/20 OK, 0 errors`** in both Unsettled (`47.76 ms`, beating `PG_heap` `52.63 ms`) and Settled (`50.16 ms` vs `PG_heap` `47.25 ms`) states.
- **Batched `UPDATE`/`DELETE` over IPC:** Buffering up to 256 rows / 512 KiB per `M`/`m` frame (disabled automatically for `RETURNING` and triggers, flushed before every non-mutation RPC, discarded on abort/error) collapses 25 × 500-row × 4 KiB updates (12,500 rows) into **100 `M` RPCs** (`4` RPCs/update instead of `500` — **`125×` fewer write RPCs**), achieving **`21.07 ms`** unsettled / **`26.92 ms`** settled 1c latency.
- **Adaptive multi-page scan ramp-up:** Keeping page 1 bounded (`128` full / `512` key-only, `256 KiB`) while ramping page 2+ to `4,096` key-only rows (`64 KiB`) or `256` full rows (`1 MiB`) drops `full_500k_groupby` from `3,907` RTTs to `123` RTTs (**`138.38–147.28 ms`** 1c — **`2.54–2.76×` faster than `#6107`**) and lets `#6117` beat `PG_heap` on `range_10k_full` (both 1c and 4c) and 1c `secondary_10k_full`. `PG_heap` still leads `full_500k_groupby` (`34.7–47.1 ms` 1c, `64.8–69.8 ms` 4c) via in-process parallel Index-Only Scan without FDW tuple materialization or IPC copies.

## Durability, planner, and safety boundaries tested

Verified in Go (`go test -race`) and through live PostgreSQL 17.5 SQL on both `AF_UNIX` and `TCP`:
- **Buffered socket framing:** 1-byte split headers/bodies over `net.Pipe()`, coalesced 16-frame bursts (single coalesced `Write` per response and buffered `Read`), malformed/oversized frame rejection, and C `rxbuf` reset (`rxpos = rxlen = 0`) + socket close on every `EINTR`/cancel/timeout/error (`drop()`).
- **Single-KV large values (`4 KiB`, `8 KiB`, `64 KiB`, `1 MiB`):** zero prefix-3 chunk keys, staged read-your-own-writes inside `ConditionalTxn`, `ErrConcurrentModification` conflict detection, resize/shrink/delete, and `Close`+reopen durability.
- **One-shot snapshot isolation:** standalone autocommit range/secondary queries pin ONE lightweight `Snapshot` (not a 184 KiB `ConditionalTxn`), preserve snapshot isolation across concurrent commits between page 1 and page 2, and always release the snapshot on exhaustion, early `LIMIT` (`X`), mid-scan PG `elog(ERROR)` (`XACT_EVENT_ABORT`), or client disconnect.
- **Transaction atomicity & no pre-`PRE_COMMIT` commit:** `BEGIN; UPDATE; ROLLBACK`, `SAVEPOINT` rejection, `AFTER` trigger raising an error on `INSERT` and `UPDATE`, intra-batch duplicate PK (`INSERT VALUES (1,...), (1,...)`), multi-row `UPDATE` failing on row 2 or row 200 (NOT NULL violation inside a 500-row batched `UPDATE`), `UPDATE`/`DELETE ... RETURNING` and `AFTER UPDATE` triggers (unbuffered path), and 500-row batched `DELETE` all preserve exact atomicity and primary/secondary index parity with zero leaked batch state.
- **Planner pushdowns:** `EXPLAIN` verifies PostgreSQL `Sort` elimination for `ORDER BY id ASC/DESC`, `ORDER BY bucket, id`, `ORDER BY bucket DESC, id DESC`, and `WHERE bucket = $1 ... ORDER BY id ASC/DESC`; `omit_payload` activates on key-only/`COUNT(*)` queries and is strictly excluded for `varattno == 0` (`SELECT ipc_t`), unpushed payload quals (`octet_length(payload) > 0`), `RETURNING`, DML target scans, and `FOR UPDATE`.
- **Crash, lost-ACK, and cancellation oracles:** 4 attributed process SIGKILLs (2 owner + 2 PG backend) against an fsynced ack oracle, deliberate ACK drop after `CommitSync()`, and `pg_cancel_backend()` against a `SIGSTOP`ped owner followed by backend reuse all pass on both `AF_UNIX` and `TCP`.

## Decision

Keep the direct FDW (`#6107`) as the dedicated single-session fast path and comparator. For multi-backend pooling, use one long-lived shared owner over `AF_UNIX` with the single-KV layout, 1-RTT one-shot snapshot reads, piggybacked autocommit `Begin`, persistent `WaitEventSet` + read-ahead framing, ordered-scan `pathkeys`, and covering `omit_payload` projection. Next steps before productionizing: graduate the transactional session command family into the production native service with real multi-tenant authorization, and evaluate planner-driven batched point lookups (`IN (...)` / nested-loop batching) where `GetMany` already scales to >300k docs/s.

---

## 4-Way SQL Benchmark: PostgreSQL 17 Heap vs PG 17 + TreeDB FDW vs TreeDB `pgwire` vs TreeDB Native Go `database/sql` (`#6424`)

Following the completion of MVCC transactions (`#6421` / PR `#6426`) and the pure-Go PostgreSQL Wire Protocol v3 server (`#6423` / PR `#6427`), `harness/run.py` and `native_sql_bench/` were extended to compare all four SQL execution architectures on identical schemas (`CREATE TABLE t (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)` + `CREATE INDEX idx_bucket ON t (bucket, id)`), identical 64,000-row × 128 B datasets, identical queries, and identical durability:

1. **PG 17 Heap (`heap_t`)**: `psycopg2` (`libpq`) over loopback TCP → PostgreSQL 17.12 heap (`fsync=on, synchronous_commit=on`).
2. **PG 17 + TreeDB FDW (`ipc_t`)**: `psycopg2` (`libpq`) over loopback TCP → PostgreSQL 17.12 → `treedb_ipc` → shared TreeDB owner (`ProfileCommandWALDurable`, `CommitSync`).
3. **TreeDB `pgwire` (`pgwire_t`)**: identical `psycopg2` (`libpq`) over loopback TCP → `cmd/treedb-pgwire` (`-default-engine row -bench-tuning`, `DurabilityDurable`, synchronous fsync-on-commit) → `TreeDB/sql` (zero PostgreSQL process).
4. **TreeDB Native Go `database/sql` (`native_t`)**: in-process Go `database/sql` (`native_sql_bench`, `ENGINE = row`, identical `PointerThreshold=1536, ValueLogCompressionOff, cow_btree, 1 shard` bench tuning, `DurabilityDurable`, synchronous fsync-on-commit) → `TreeDB/sql` (zero TCP / wire framing).

### Environment, commit, and reproduction

- **Host:** bare-metal Linux `6.8.0-138-generic` x86_64 (`host185`, exclusive compute lease), Intel Core i5-11400F @ 2.60 GHz (6 cores / 12 threads), 31 GiB RAM, NVMe.
- **Toolchains:** Go `1.26.3`, PostgreSQL `17.12` (PGDG private prefix), `psycopg2 2.9.7`, `GOMAXPROCS=4`.
- **Commit:** Wave 4 (`0a6b27f0e`, including PRs `#6759` [Wave 4A: pointer-free `streamedRows` arena in `TreeDB/sql` + direct Bind decoding into `portal.streamParams`/`paramArena` and cached `dbCtx` in `TreeDB/pgwire`], `#6757` [Wave 4B: `pg_catalog` introspection helpers + client/ORM E2E suite], and `#6755` [Wave 4C: SQL-native `REINDEX TABLE`/`REINDEX INDEX` for `ENGINE = vector` > 4,096 + multi-engine vs PG 17 + `pgvector` harness] under tracking issue `#6747`).
- **Durability parity (100% apples-to-apples):** All four arms perform synchronous `fdatasync` on every write commit — PG 17 Heap (`fsync=on, synchronous_commit=on`), PG 17 + TreeDB FDW (`ProfileCommandWALDurable`, `CommitSync`), TreeDB `pgwire` (`-durability command-wal-durable`, `NativeSemanticBackend`, `CommandKindCatalogIndexMutation`), and TreeDB Native Go `database/sql` (`ProfileCommandWALDurable`, `NativeSemanticBackend`, `CommandKindCatalogIndexMutation`).
- **Raw captures:** [`results/four_way_sql_wave4.jsonl`](results/four_way_sql_wave4.jsonl) (257 JSONL records; 3 repetitions, 1,000 iterations/op, medians reported below; all parity/crash/cancel checks passed; matched `-bench-tuning`, matched pre-checkpoint warm timing state, and real mutated-byte fsynced updates across all 4 arms, with post-run `Checkpoint()` measuring WAL-excluded footprint after timed cells) and [`results/multi_engine_vs_pg_wave4.jsonl`](results/multi_engine_vs_pg_wave4.jsonl) (head-to-head `TreeDB/sql` `ENGINE = hybrid` + `ENGINE = vector` vs PostgreSQL 17.12 + `pgvector 0.8.2` HNSW).
- **Reproduce:**
  ```sh
  PG_PRIVATE_PREFIX=/path/to/pg17 FOUR_WAY=1 NETWORK=tcp ROWS=64000 ITERATIONS=1000 REPS=3 PGWIRE_DURABILITY=command-wal-durable bash replay.sh
  python3 harness/bench_multi_engine_vs_pg.py --pg-prefix /path/to/pg17 --native-bin ./native-sql-bench --rows 64000 --vec-rows 50000
  ```

### Bulk Load & Disk Footprint (64,000 × 128 B rows, 2,000 rows/commit, synchronous fsync per commit)

| Metric | PG 17 Heap (`heap_t`) | PG 17 + TreeDB FDW (`ipc_t`) | TreeDB `pgwire` (`pgwire_t`) | TreeDB Native Go `database/sql` (`native_t`) |
|---|---:|---:|---:|---:|
| Bulk load throughput | 160,743 rows/s (`COPY`) | 145,807 rows/s (`COPY`) | 128,151 rows/s (`COPY`) | **193,631 rows/s** (`LOAD_BATCH_INSERT`, **1.20× PG Heap**) |
| WAL-excluded post-checkpoint disk | — | 64.33 MiB (raw owner dir) | 0.25 MiB (pre-checkpoint; 28.28 MiB w/ WAL) | **16.00 MiB** (post-run `Checkpoint()`, WAL-excluded; 20.01 MiB w/ WAL) |

### 1-Client & 4-Client Query / Update Matrix (64,000 rows, median of 3 reps, TCP loopback for arms 1–3, fsync-per-commit across all 4 arms)

| Workload | PG 17 Heap (`qps / p50`) | PG 17 + TreeDB FDW (`qps / p50`) | TreeDB `pgwire` (`qps / p50`) | TreeDB Native Go `database/sql` (`qps / p50`) |
|---|---:|---:|---:|---:|
| **1c `point`** (`WHERE id = $1`) | 28,313 / 26.7 µs | 18,663 / 44.4 µs | 15,380 / 54.4 µs | **59,271 / 15.5 µs (2.09× PG Heap, +29.9% vs Wave 3)** |
| **1c `hot`** (`WHERE id = $1`) | 26,204 / 28.6 µs | 19,319 / 43.0 µs | 16,171 / 52.2 µs (**+6.7% vs Wave 3**) | **56,451 / 15.3 µs (2.15× PG Heap, +9.1% vs Wave 3)** |
| **1c `range8`** (`WHERE id >= $1 AND id < $2`) | 21,892 / 36.9 µs | 14,490 / 59.4 µs | **14,768 / 59.8 µs (beats FDW)** | **37,630 / 25.2 µs (1.72× PG Heap, +94.7% vs Wave 3)** |
| **1c `range128`** (`WHERE id >= $1 AND id < $2`) | **11,453 / 78.4 µs** | 6,827 / 130.7 µs | 6,785 / 138.6 µs | 6,313 / 158.3 µs (**+9.0% median, up to 8,223 QPS / 102.5 µs**) |
| **1c `secondary`** (`WHERE bucket = $1 ...`) | 21,922 / 37.4 µs | 12,235 / 72.5 µs | **13,007 / 65.6 µs (beats FDW)** | **26,247 / 30.5 µs (1.20× PG Heap)** |
| **1c `secondary_keyonly`** (`SELECT id, bucket ...`) | 22,827 / 36.5 µs | 15,186 / 57.1 µs | 13,959 / 61.9 µs | **34,459 / 28.1 µs (1.51× PG Heap, +74.2% vs Wave 3)** |
| **1c `update`** (`WHERE id = $1`, durable fsync) | **303 / 3,223.8 µs** | 296 / 3,333.1 µs | 298 / 3,298.0 µs (98% PG Heap) | 302 / 3,173.0 µs (1.00× PG Heap) |
| **4c `point`** (`WHERE id = $1`) | 87,485 / 32.8 µs | 55,067 / 60.7 µs | 43,821 / 72.4 µs (**+8.5% vs Wave 3**) | **112,233 / 26.7 µs (1.28× PG Heap, +12.8% vs Wave 3)** |
| **4c `hot`** (`WHERE id = $1`) | 85,544 / 34.2 µs | 54,274 / 60.7 µs | 44,334 / 70.2 µs (**+3.5% vs Wave 3**) | **110,987 / 25.3 µs (1.30× PG Heap, +11.5% vs Wave 3)** |
| **4c `range8`** (`WHERE id >= $1 AND id < $2`) | 62,172 / 46.8 µs | 39,761 / 85.8 µs | **40,739 / 77.7 µs (+8.9% vs Wave 3, beats FDW)** | **99,089 / 31.5 µs (1.59× PG Heap, +6.9% vs Wave 3)** |
| **4c `range128`** (`WHERE id >= $1 AND id < $2`) | **33,010 / 104.8 µs** | 20,247 / 176.2 µs | 19,025 / 176.3 µs | 17,658 / 201.6 µs (**+3.5% vs Wave 3, up to 18,520 QPS**) |
| **4c `secondary`** (`WHERE bucket = $1 ...`) | 63,827 / 47.2 µs | 39,095 / 86.2 µs | 35,194 / 89.4 µs (**+7.7% vs Wave 3**) | **75,643 / 39.4 µs (1.19× PG Heap, +63.3% vs Wave 3)** |
| **4c `secondary_keyonly`** (`SELECT id, bucket ...`) | 61,719 / 48.4 µs | 43,386 / 77.4 µs | 35,344 / 88.1 µs | **109,300 / 34.8 µs (1.77× PG Heap, +49.1% vs Wave 3)** |
| **4c `update`** (`WHERE id = $1`, durable fsync) | 616 / 6,413.9 µs | 609 / 6,425.8 µs | 597 / 6,380.1 µs (97% PG Heap) | **664 / 6,257.9 µs (1.08× PG Heap)** |
| **4c `mixed_rw`** (3R+1W, durable fsync, R/W qps) | 1,813 R / 302 W | 1,758 R / 293 W | **1,778 R / 296 W (beats FDW)** | **1,881 R / 314 W (beats PG Heap & FDW)** |

### Multi-Engine SQL vs PostgreSQL 17.12 + `pgvector 0.8.2` (`host185` Bare-Metal Head-to-Head)

Beyond row-table OLTP parity, `TreeDB/sql` exposes unified multi-engine storage (`ENGINE = hybrid` HTAP columnar sidecars and `ENGINE = vector` native HNSW ANN with SQL `REINDEX TABLE`) directly through standard Go `database/sql` on the same durable backend (`results/multi_engine_vs_pg_wave4.jsonl`):

| Workload | Metric | TreeDB Native SQL | PostgreSQL 17.12 (+ `pgvector 0.8.2`) | Speedup (PG / TreeDB) |
|---|---|---:|---:|---:|
| **HTAP (`64,000` rows)** | Bulk load | 86,219 rows/s | **186,792 rows/s** | — |
| **HTAP (`GROUP BY dept`)** | **p50 / p95** | **0.6 ms / 0.6 ms** (`column_sidecar`) | 7.9 ms / 8.2 ms | **13.2× p50 / 13.7× p95 faster** |
| **HTAP Point Lookup (same table)** | **p50 / p95** | **28 µs / 46 µs** (`primary_key_range`) | 40.6 µs / 51.0 µs | **1.45× p50 / 1.11× p95 faster** |
| **Vector (`50,000 × 128d` float32)** | Bulk load | 10,598 vec/s | **13,125 vec/s** | — |
| **Vector HNSW Build (`REINDEX TABLE`)** | **Build time** | **11.24 s** (`column_graph`) | 14.17 s (`CREATE INDEX USING hnsw`) | **1.26× faster build** |
| **Vector Top-10 Cosine ANN** | **p50 / p95** | 15.8 ms / 17.9 ms (`vector_filtered_ann`, recall@10 `0.36`) | **1.0 ms / 1.6 ms** (`pgvector` HNSW) | 0.06× (Wave 5 #1 optimization target) |

### Layer-by-Layer Summary (100% Apples-to-Apples `ProfileCommandWALDurable` Parity)

1. **TreeDB Native Go `database/sql` (`native_t`):** Wave 4A's flat `streamedRows` arena delivered massive multi-row and secondary-index gains (`1c range8` **+94.7%**, `1c secondary_keyonly` **+74.2%**, `4c secondary` **+63.3%**, `4c secondary_keyonly` **+49.1%**, `1c point` **+29.9%**). Native Go `database/sql` now **beats PostgreSQL 17.12 Heap on 12 of 15 timed cells** — including `1c/4c point` (**2.09× / 1.28×**), `1c/4c hot` (**2.15× / 1.30×**), `1c/4c range8` (**1.72× / 1.59×**, **99.1k QPS**), `1c/4c secondary` (**1.20× / 1.19×**), `1c/4c secondary_keyonly` (**1.51× / 1.77×**, **109.3k QPS**), `4c durable update` (**1.08×**), `4c mixed_rw` (**1,881 R / 314 W** vs `1,813 R / 302 W`), and bulk load (**1.20×**) — while delivering **13.2× faster HTAP `GROUP BY`** (`0.6 ms` vs `7.9 ms`) and **1.26× faster 50k × 128d HNSW `REINDEX`** (`11.24 s` vs `14.17 s`) on the same pure-Go handle.
2. **TreeDB `pgwire` (`pgwire_t`):** Wave 4A's direct Bind decoding into `portal.streamParams`/`paramArena` + cached `dbCtx` lifted 4-client throughput across `point` (**+8.5%** → `43.8k QPS`), `range8` (**+8.9%** → `40.7k QPS`), and `secondary` (**+7.7%** → `35.2k QPS`). `pgwire` now **beats PG 17 + TreeDB FDW** on `1c/4c range8`, `1c secondary`, `1c durable update`, and `4c mixed_rw` with zero PostgreSQL server process, and Wave 4B adds `psql` introspection helpers + `pgx/v5`/ORM E2E coverage.
3. **Honest Remaining Gaps (Wave 5 Targets):** (a) SQL-layer `ORDER BY VECTOR_DISTANCE(...) LIMIT 10` on 50k × 128d (`15.8 ms` p50 vs `pgvector` `1.0 ms`, `vector_filtered_ann` route) — eliminating per-query graph reload/SQL overhead to unlock sub-millisecond `collections` HNSW speed directly from SQL; (b) `range128` (`17.7k–19.0k` vs PG Heap `33.0k` QPS) via zero-copy `database/sql` row iteration.
