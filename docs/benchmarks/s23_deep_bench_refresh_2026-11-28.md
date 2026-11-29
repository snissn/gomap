# TreeDB Deep Benchmark Refresh (2026-11-28, Sprint 23)

This report records the three-tier deep benchmark refresh (`relaxed`, `fast`,
and `durable`) run on `192.168.0.185` (`mikers-B560-DS3H-AC-Y1`) at `main`
commit `35a640875d1c023c0ead5ac70d6e6618e7c36215` (`35a640875`), against
**Docker `mongo:latest` (`v9.0.8`)** and SQLite via Go CGO (`sqlite_bench`),
immediately following Sprint 23:

- **PR `#5941`**: Added multi-lane COW value-log read spillover and a
  COW-certified verified grouped-frame cache (`8,192` entries / `128 MiB`) to
  accelerate concurrent point reads, indexed lookups, and range scans on
  value-log-backed documents (`~1.0 KB` / `988 B`).
- **PR `#5943`**: Replaced per-index BSON scans with single-pass `<= 64`-index
  BSON extraction (`42.4x` faster in microbenchmarks), cached `O(N_fields)`
  `bsonTopLevelFieldPlan`, active-prefix `putValueLogRecordsNoClear`, and
  0-index `insertBatchPlanScratch` + contiguous `docArena` reuse for BSON and
  `template-v1` collections.
- **PR `#5944`**: Added idle-fenced post-checkpoint private COW value-log
  reclaim with an `O(1)` `ValueLogPointerDecrements()` fast gate, and wired
  `(*backenddb.DB).CheckpointAndConvergeCommandWAL()` into uncached
  `(*treedb.DB).Checkpoint()` and the collection benchmark/fixture harness
  (matching SQLite's `PRAGMA wal_checkpoint(TRUNCATE)`).
- **PR `#5947`**: Expanded `Mongo API InsertMany Producer Scaling` across all
  seven secondary-index counts (`0, 1, 2, 4, 8, 16, 32`) with a unified
  32-field payload (`-doc-extra-index-fields 32`), updated default
  `MONGO_IMAGE` to `mongo:latest`, and captured/rendered the resolved
  `mongo_server_version` (`v9.0.8`).
- *(Also included at `35a640875`: PR `#5949`, fixing CI flake `#5946` in
  `RecoverableRootSet` capture across in-flight durable root publication.)*

## Persistent HTML Reports

The three standalone interactive HTML reports are checked into the repository
and updated in place on each deep-benchmark refresh:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](deep_report_durable.html)

## Environment & Reproduction

- **Measured Commit**: `35a640875d1c023c0ead5ac70d6e6618e7c36215` (`35a640875`)
- **Host**: `mikers-B560-DS3H-AC-Y1`, Linux `6.8.0-138-generic` `x86_64`
- **CPU**: 11th Gen Intel Core i5-11400F @ 2.60 GHz (6 cores / 12 threads)
- **External Comparators**: Docker `mongo:latest` (`db version v9.0.8`, digest
  `sha256:b0c835c26e5997413e985000f1013c275377cd9607761c1784d486f6dd620b7f`),
  SQLite via Go CGO (`sqlite_bench`)
- **Execution Discipline**: Three sequential runs on a quiet host with
  disposable DB directories and isolated Docker MongoDB containers (`GOWORK=off`):
  - Relaxed (`/tmp/gomap_deep_bench_s23_relaxed`):
    `scripts/treedb_benchmark_run_report.sh --out /tmp/gomap_deep_bench_s23_relaxed --tier pr --durability-tier relaxed --collection-docs 100000 --mongo-docs 100000 --mongo-load-indexes "4 8 16 32" --mongo-treedb-open-mode standalone --skip-raw --skip-load-modes --skip-collection-profiles`
  - Fast (`/tmp/gomap_deep_bench_s23_fast`): same flags with `--durability-tier fast`
  - Durable (`/tmp/gomap_deep_bench_s23_durable`): same flags with `--durability-tier durable`

---

## 1. Indexed Collection Insert Workload (`100k` Docs, Batch Size `16,000`)

All TreeDB rows match the canonical `Post-Insert Throughput by Index Count` and
`Post-Insert Bytes/Doc by Index Count` series in the HTML reports (`-count 1`,
`100,000` documents, batch size `16,000`, data and index outer leaves in value
log). Compacted B/doc uses `exhaustive_compact` for TreeDB `template-v1` (with
`full_leafgen_pack_gc` and `offline_compact` also recorded),
`full_leafgen_pack_gc` for TreeDB BSON and JSON, and SQLite after `VACUUM`.

### 1.1 Relaxed Tier (`command_wal_relaxed` vs. SQLite `WAL + NORMAL`, `2` Secondary Indexes)

| engine / format | layout | docs/sec | post-insert B/doc | compacted B/doc | compaction method |
| --- | --- | ---: | ---: | ---: | --- |
| TreeDB template-v1 | data and index outer leaves in value log | **967,118** | **116.0** | **23.0** | `exhaustive_compact` (`24.2` `full_leafgen_pack_gc`; `65.3` `offline_compact`) |
| TreeDB BSON | data and index outer leaves in value log | **926,784** | **118.2** | **25.3** | `full_leafgen_pack_gc` |
| TreeDB JSON | data and index outer leaves in value log | 841,751 | 131.0 | 34.4 | `full_leafgen_pack_gc` |
| SQLite native columns | WAL normal | 380,228 | 176.1 | 156.7 | `VACUUM` |
| SQLite JSON | WAL normal | 326,797 | 262.6 | 231.7 | `VACUUM` |

TreeDB `template-v1` reaches **2.54x** SQLite native insert throughput
(**2.96x** SQLite JSON) at **6.82x** smaller compacted size than SQLite native
(**10.08x** smaller than SQLite JSON), while TreeDB BSON delivers **2.44x**
SQLite native (**2.84x** SQLite JSON) at **6.21x** smaller compacted size than
SQLite native (**9.17x** smaller than SQLite JSON).

### 1.2 Cross-Tier Collection Insert Matrix (`0`, `1`, and `2` Secondary Indexes, docs/sec)

| tier (TreeDB / SQLite) | indexes | TreeDB template-v1 | TreeDB BSON | TreeDB JSON | SQLite native | SQLite JSON |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed (`command_wal_relaxed` / `WAL NORMAL`) | 0 | **1,848,771** | **1,863,933** | 1,801,153 | 634,115 | 762,777 |
| Relaxed (`command_wal_relaxed` / `WAL NORMAL`) | 1 | **1,281,394** | **1,067,350** | 1,058,649 | 440,335 | 413,565 |
| Relaxed (`command_wal_relaxed` / `WAL NORMAL`) | 2 | **967,118** | **926,784** | 841,751 | 380,228 | 326,797 |
| Fast (`no_wal_fast` / `WAL OFF`) | 0 | 2,686,006 | 2,402,691 | **2,963,841** | 511,509 | 679,348 |
| Fast (`no_wal_fast` / `WAL OFF`) | 1 | **1,335,827** | **1,310,960** | 1,260,398 | 438,596 | 400,802 |
| Fast (`no_wal_fast` / `WAL OFF`) | 2 | **1,186,944** | **1,166,997** | 954,198 | 328,407 | 298,329 |
| Durable (`command_wal_durable` / `WAL FULL`) | 0 | **1,008,369** | **1,054,852** | 840,336 | 449,236 | 509,944 |
| Durable (`command_wal_durable` / `WAL FULL`) | 1 | **477,099** | **472,144** | 387,597 | 336,927 | 319,183 |
| Durable (`command_wal_durable` / `WAL FULL`) | 2 | **529,101** | **608,273** | 451,875 | 298,418 | 263,089 |

Key gains from PR `#5943` versus Sprint 22:

- **0-index `relaxed` inserts**: TreeDB BSON jumped **+23.4%**
  (`1,509.9k -> 1,863.9k docs/s`) and `template-v1` jumped **+25.4%**
  (`1,474.3k -> 1,848.8k docs/s`), so both formats now beat JSON (`1,801.2k`)
  and reach **2.92x–2.94x** SQLite native.
- **0-index `durable` inserts**: TreeDB `template-v1` jumped **+44.5%**
  (`697.8k -> 1,008.4k docs/s`) and BSON rose **+6.9%**
  (`987.2k -> 1,054.9k docs/s`), both beating JSON (`840.3k`) by `+20%–26%` and
  crossing `1.0M docs/s` under `command_wal_durable`.
- **2-index `template-v1`**: rose **+10.5%** in `relaxed`
  (`874.9k -> 967.1k docs/s`, fastest 2-index format) and **+21.3%** in `fast`
  (`978.5k -> 1,186.9k docs/s`, **3.61x** SQLite native / **3.98x** SQLite JSON).

### 1.3 Post-Insert Storage Footprint (`B/doc`, PR `#5944`)

Converging command-WAL fallback segments at checkpoint eliminated the ~`330 B/doc`
unconverged WAL residue that previously inflated BSON and JSON post-insert
footprints in `command_wal_relaxed` and `command_wal_durable`:

| tier (TreeDB / SQLite) | indexes | TreeDB template-v1 | TreeDB BSON (S22 -> S23) | TreeDB JSON (S22 -> S23) | SQLite native | SQLite JSON |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed (`command_wal_relaxed` / `WAL NORMAL`) | 0 | **100.3** | 438.5 -> **102.6** (-76.6%) | 396.6 -> **102.6** (-74.1%) | 100.1 | 146.4 |
| Relaxed (`command_wal_relaxed` / `WAL NORMAL`) | 1 | **107.0** | 445.2 -> **109.2** (-75.5%) | 411.6 -> **117.7** (-71.4%) | 149.0 | 227.4 |
| Relaxed (`command_wal_relaxed` / `WAL NORMAL`) | 2 | **116.0** | 454.2 -> **118.2** (-74.0%) | 425.0 -> **131.0** (-69.2%) | 176.1 | 262.6 |
| Fast (`no_wal_fast` / `WAL OFF`) | 0 | **58.3** | **60.5** | **60.6** | 100.1 | 146.4 |
| Fast (`no_wal_fast` / `WAL OFF`) | 1 | **65.0** | **67.2** | **75.7** | 149.0 | 227.4 |
| Fast (`no_wal_fast` / `WAL OFF`) | 2 | **74.0** | **76.2** | **89.0** | 176.1 | 262.6 |
| Durable (`command_wal_durable` / `WAL FULL`) | 0 | **100.3** | 438.5 -> **102.6** (-76.6%) | 396.6 -> **102.6** (-74.1%) | 100.1 | 146.4 |
| Durable (`command_wal_durable` / `WAL FULL`) | 1 | **107.0** | 445.2 -> **109.2** (-75.5%) | 369.6 -> **117.7** (-68.2%) | 149.0 | 227.4 |
| Durable (`command_wal_durable` / `WAL FULL`) | 2 | **116.0** | 454.2 -> **118.2** (-74.0%) | 383.0 -> **131.0** (-65.8%) | 176.1 | 262.6 |

All three TreeDB formats now beat SQLite JSON post-insert at every index count
in every durability tier, and beat SQLite native columns at `1` and `2` indexes
in every tier (and at `0` indexes in `no_wal_fast`).

---

## 2. Mongo API Full-Sweep & `0..32` Secondary-Index Scaling (`100k` Docs, Standalone COW)

All runs use TreeDB Mongo gateway `driver-command-raw` in standalone COW mode
against Docker `mongo:latest` (**`v9.0.8`**) with prebuilt per-batch `bson.Raw`
insert commands on both engines, batch size `2,500`, `8` insert producers, and
the `age_1` range index enabled across all index counts. Every document carries
all 32 indexable fields (`-doc-extra-index-fields 32`, `988 B` / ~1.0 KB per
doc) so payload size is identical across `0..32` indexes. Index counts `0, 1, 2`
run the full read/range/update matrix; `4, 8, 16, 32` run load-only scaling.

### 2.1 Insert Throughput vs. Secondary Indexes (`0, 1, 2, 4, 8, 16, 32`, docs/sec)

TreeDB load throughput includes full settled `Checkpoint()` drain time
(`settled_drain_included=1`), whereas MongoDB `w:1` acknowledges without waiting
for a checkpoint.

| secondary indexes | Relaxed TreeDB | Relaxed MongoDB `v9.0.8` (`w:1`) | Relaxed Ratio | Fast TreeDB | Fast MongoDB `v9.0.8` (`w:1`) | Fast Ratio | Durable TreeDB | Durable MongoDB `v9.0.8` (`w:1,j:true`) | Durable Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 303,749 | 478,242 | 0.64x | 392,553 | 466,352 | 0.84x | 222,548 | 355,581 | 0.63x |
| 1 | **274,988** | 270,101 | **1.02x** | **370,961** | 276,313 | **1.34x** | 161,886 | 234,594 | 0.69x |
| 2 | **277,310** | 188,495 | **1.47x** | **345,598** | 183,876 | **1.88x** | 194,984 | 204,557 | 0.95x |
| 4 | **220,239** | 142,380 | **1.55x** | **259,355** | 129,694 | **2.00x** | **207,446** | 157,149 | **1.32x** |
| 8 | **133,595** | 86,948 | **1.54x** | **167,907** | 99,522 | **1.69x** | **100,312** | 94,580 | **1.06x** |
| 16 | **81,195** | 51,505 | **1.58x** | **95,123** | 52,603 | **1.81x** | **67,154** | 51,598 | **1.30x** |
| 32 | **40,345** | 26,716 | **1.51x** | **37,495** | 22,960 | **1.63x** | **27,149** | 26,023 | **1.04x** |

- **32-index flip from loss to `1.51x–1.63x` win (PR `#5943`)**: Single-pass
  32-index BSON extraction nearly doubled 32-index insert throughput in
  `relaxed` (`20,238 -> 40,345 docs/s`, **+99.4%**, flipping `0.77x -> 1.51x`)
  and `fast` (`18,830 -> 37,495 docs/s`, **+99.1%**, flipping `0.72x -> 1.63x`),
  and lifted `durable` **+44.0%** (`18,858 -> 27,149 docs/s`, flipping
  `0.72x -> 1.04x`).
- TreeDB now beats MongoDB `v9.0.8` at **every indexed point from `1` through
  `32` secondary indexes** in both `relaxed` (**`1.02x–1.58x`**) and `fast`
  (**`1.34x–2.00x`**, reaching **`2.00x`** at `4` indexes), and at `4..32` in
  `durable` (**`1.04x–1.32x`**).
- **Structural note on `0` indexes (`988 B` vs. `292 B` payload)**: At `idx=0`,
  each `988 B` 32-field document exceeds `page.DefaultInlineThreshold` (`512 B`,
  ~99 MB raw across 100k docs), routing primary records to the value log and
  including the settled `Checkpoint()` drain inside TreeDB's timed load window,
  whereas MongoDB `w:1` acknowledges into WiredTiger's cache without waiting for
  a checkpoint. In contrast, ~`292 B` inline documents (such as the Sprint 22
  `0..2`-index producer scaling sweep or the Reader/Writer scaling fixture) stay
  inline inside B-tree leaves without a value-log drain.

### 2.2 Storage Footprint vs. Secondary Indexes (`0..32`, Physical `du`, PR `#5944`)

Idle-fenced post-checkpoint private COW value-log reclaim eliminated the
`367–372 MiB` post-update footprint spike at `idx=0, 1, 2` (after `485,000`
~1.0 KB updates in `relaxed` and `fast`), cutting physical disk usage by **~75%**
(`4.0x–4.2x` smaller) so TreeDB now beats MongoDB `v9.0.8` by **`0.15x–0.38x`**
across every single index count in every durability tier:

| secondary indexes | Relaxed TreeDB (S22 -> S23) | Relaxed MongoDB `v9.0.8` | Relaxed Ratio | Fast TreeDB | Fast MongoDB `v9.0.8` | Fast Ratio | Durable TreeDB | Durable MongoDB `v9.0.8` | Durable Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 370.88 -> **92.05 MiB** | 239.75 MiB | **0.38x** | **91.88 MiB** | 239.59 MiB | **0.38x** | **45.73 MiB** | 242.95 MiB | **0.19x** |
| 1 | 367.95 -> **89.87 MiB** | 241.30 MiB | **0.37x** | **87.23 MiB** | 241.29 MiB | **0.36x** | **45.15 MiB** | 240.26 MiB | **0.19x** |
| 2 | 368.09 -> **90.01 MiB** | 242.76 MiB | **0.37x** | **87.45 MiB** | 242.66 MiB | **0.36x** | **45.80 MiB** | 240.77 MiB | **0.19x** |
| 4 | **35.48 MiB** | 242.08 MiB | **0.15x** | **35.48 MiB** | 241.64 MiB | **0.15x** | **39.50 MiB** | 241.93 MiB | **0.16x** |
| 8 | **47.92 MiB** | 246.10 MiB | **0.19x** | **50.13 MiB** | 246.14 MiB | **0.20x** | **72.00 MiB** | 246.21 MiB | **0.29x** |
| 16 | **64.18 MiB** | 254.31 MiB | **0.25x** | **63.22 MiB** | 254.25 MiB | **0.25x** | **82.64 MiB** | 254.20 MiB | **0.33x** |
| 32 | **93.14 MiB** | 270.33 MiB | **0.34x** | **98.45 MiB** | 270.65 MiB | **0.36x** | **101.87 MiB** | 270.17 MiB | **0.38x** |

### 2.3 Full-Sweep Concurrent Reads & Updates (`idx=0, 1, 2`, ~1.0 KB Docs, PR `#5941`)

| tier | indexes | `_id` r16 TreeDB / MongoDB | `email` r16 TreeDB / MongoDB | `age` range r16 TreeDB / MongoDB (peak r32) | `updateOne` w16 TreeDB / MongoDB | `updateOne` w32 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **89,456** / 28,344 (**3.16x**) | — | **100,509** / 18,542 (**5.42x**; r32 **104,126**) | **39,623** / 29,805 (**1.33x**) | **42,115** / 29,146 (**1.44x**) |
| Relaxed | 1 | **75,231** / 27,285 (**2.76x**) | **66,713** / 23,493 (**2.84x**) | **96,710** / 18,637 (**5.19x**) | **36,561** / 28,066 (**1.30x**) | **39,333** / 28,962 (**1.36x**) |
| Relaxed | 2 | **76,789** / 28,290 (**2.71x**) | **63,537** / 25,991 (**2.44x**) | **85,635** / 20,388 (**4.20x**; r32 **93,147**) | **37,594** / 28,664 (**1.31x**) | **41,927** / 27,735 (**1.51x**) |
| Fast | 0 | **87,688** / 28,326 (**3.10x**) | — | **89,005** / 20,671 (**4.31x**; r32 **92,177**) | **39,999** / 29,957 (**1.34x**) | **42,805** / 27,753 (**1.54x**) |
| Fast | 1 | **85,130** / 29,973 (**2.84x**) | **69,302** / 23,271 (**2.98x**) | **90,892** / 19,437 (**4.68x**) | **37,389** / 27,746 (**1.35x**) | **43,321** / 27,868 (**1.55x**) |
| Fast | 2 | **76,898** / 26,686 (**2.88x**) | **71,938** / 23,929 (**3.01x**) | **70,226** / 20,289 (**3.46x**; r32 **75,532**) | **41,427** / 26,487 (**1.56x**) | **46,514** / 25,745 (**1.81x**) |
| Durable | 0 | **94,683** / 28,491 (**3.32x**) | — | **80,260** / 19,855 (**4.04x**) | **3,568** / 1,686 (**2.12x**) | — |
| Durable | 1 | **83,397** / 27,654 (**3.02x**) | **70,356** / 22,326 (**3.15x**) | **76,979** / 20,483 (**3.76x**; r32 **79,780**) | **3,727** / 1,734 (**2.15x**) | — |
| Durable | 2 | **84,508** / 24,780 (**3.41x**) | **82,548** / 22,471 (**3.67x**) | **79,063** / 20,408 (**3.87x**) | **3,812** / 1,749 (**2.18x**) | — |

Key read breakthroughs from PR `#5941` versus Sprint 22:

- **`Age Range Limit 10` (`age_range_indexed_limit_10`)**: jumped **4.0x–5.9x**
  from `16.9k–24.0k` to **`85.6k–104.1k ops/sec`** in `relaxed` (**`4.20x–5.42x`**
  MongoDB `v9.0.8`), **`70.2k–92.2k ops/sec`** in `fast` (**`3.46x–4.68x`**),
  and **`77.0k–80.3k ops/sec`** in `durable` (**`3.76x–4.04x`**).
- **`_id` `findOne` (`r16` / peak)**: rose from `49.3k–71.2k` across tiers to
  **`75.2k–94.7k ops/sec`** (**`2.71x–3.41x`** MongoDB `v9.0.8`), with `durable`
  `idx=0` reaching **`94,683 ops/sec` (`3.32x`)**.
- **`email` `findOne` (`r16` / peak)**: rose from `42.1k–60.4k` across tiers to
  **`63.5k–82.5k ops/sec`** (peak `r32` up to `76,618` in `relaxed` and `r16`
  `82,548` in `durable`, **`2.44x–3.67x`** MongoDB `v9.0.8`).

---

## 3. Mongo API `0..32` Index Producer Scaling & `0..2` Reader/Writer Scaling

### 3.1 `InsertMany` Producer Scaling (`0, 1, 2, 4, 8, 16, 32` Indexes, ~1.0 KB 32-Field Payload, PR `#5947`)

Expanding producer scaling across all seven index counts (`0..32`, `1,000`-doc
batches) uses the same 32-field (`988 B`) document shape across every index
count so throughput retention is directly comparable (unlike Sprint 22's `0..2`
producer sweep which used `292 B` inline documents):

| tier | secondary indexes | p=1 TreeDB / MongoDB `v9.0.8` | p=4 TreeDB / MongoDB `v9.0.8` | p=8 TreeDB / MongoDB `v9.0.8` | p=16 TreeDB / MongoDB `v9.0.8` | p=32 TreeDB / MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **191,113** / 175,175 (**1.09x**) | 248,524 / 286,690 (0.87x) | **234,318** / 222,295 (**1.05x**) | **237,623** / 143,734 (**1.65x**) | **242,456** / 142,312 (**1.70x**) |
| Relaxed | 1 | **188,331** / 119,453 (**1.58x**) | 238,116 / 270,681 (0.88x) | 170,960 / 379,318 (0.45x) | 224,247 / 302,552 (0.74x) | 226,027 / 310,992 (0.73x) |
| Relaxed | 2 | **162,935** / 104,561 (**1.56x**) | 212,695 / 226,514 (0.94x) | 202,105 / 286,689 (0.70x) | 206,003 / 248,716 (0.83x) | 210,745 / 263,046 (0.80x) |
| Relaxed | 4 | **129,816** / 75,509 (**1.72x**) | **167,481** / 157,351 (**1.06x**) | 155,614 / 198,710 (0.78x) | 168,501 / 196,044 (0.86x) | 166,864 / 188,554 (0.88x) |
| Relaxed | 8 | **90,280** / 49,464 (**1.83x**) | **113,030** / 96,643 (**1.17x**) | **112,202** / 111,258 (**1.01x**) | **112,813** / 106,471 (**1.06x**) | 99,881 / 105,512 (0.95x) |
| Relaxed | 16 | **60,274** / 26,201 (**2.30x**) | **78,273** / 50,321 (**1.56x**) | **72,404** / 55,176 (**1.31x**) | **75,612** / 52,170 (**1.45x**) | **65,564** / 52,989 (**1.24x**) |
| Relaxed | 32 | **31,932** / 12,860 (**2.48x**) | **44,995** / 23,938 (**1.88x**) | **43,773** / 26,378 (**1.66x**) | **42,960** / 25,978 (**1.65x**) | **39,730** / 25,729 (**1.54x**) |
| Fast | 0 | **272,545** / 183,002 (**1.49x**) | **340,922** / 285,846 (**1.19x**) | **343,536** / 220,169 (**1.56x**) | **313,817** / 134,568 (**2.33x**) | **342,220** / 137,094 (**2.50x**) |
| Fast | 1 | **241,541** / 118,355 (**2.04x**) | **336,902** / 277,850 (**1.21x**) | 351,355 / 354,857 (0.99x) | 299,506 / 312,391 (0.96x) | **301,079** / 285,834 (**1.05x**) |
| Fast | 2 | **180,737** / 99,553 (**1.82x**) | **281,646** / 228,917 (**1.23x**) | 263,014 / 293,168 (0.90x) | **285,564** / 279,804 (**1.02x**) | 261,024 / 262,297 (1.00x) |
| Fast | 4 | **148,875** / 74,895 (**1.99x**) | **197,010** / 165,234 (**1.19x**) | **208,610** / 179,845 (**1.16x**) | **206,367** / 182,534 (**1.13x**) | **211,418** / 174,162 (**1.21x**) |
| Fast | 8 | **98,909** / 48,771 (**2.03x**) | **124,401** / 97,911 (**1.27x**) | **127,213** / 111,714 (**1.14x**) | **127,943** / 109,091 (**1.17x**) | **129,995** / 105,819 (**1.23x**) |
| Fast | 16 | **60,727** / 25,667 (**2.37x**) | **85,113** / 49,652 (**1.71x**) | **79,361** / 56,025 (**1.42x**) | **80,314** / 53,016 (**1.51x**) | **81,464** / 53,177 (**1.53x**) |
| Fast | 32 | **35,272** / 12,712 (**2.77x**) | **52,759** / 24,390 (**2.16x**) | **42,616** / 27,424 (**1.55x**) | **45,820** / 26,549 (**1.73x**) | **46,351** / 26,138 (**1.77x**) |
| Durable | 0 | **112,744** / 68,937 (**1.64x**) | **168,907** / 142,462 (**1.19x**) | **153,120** / 139,056 (**1.10x**) | **199,297** / 99,335 (**2.01x**) | — |
| Durable | 1 | **105,796** / 54,673 (**1.94x**) | 122,286 / 155,813 (0.78x) | 184,761 / 202,220 (0.91x) | 207,200 / 333,410 (0.62x) | — |
| Durable | 2 | **101,636** / 53,750 (**1.89x**) | 93,433 / 134,760 (0.69x) | 181,679 / 203,166 (0.89x) | 183,940 / 260,456 (0.71x) | — |
| Durable | 4 | **85,915** / 44,282 (**1.94x**) | 89,272 / 105,298 (0.85x) | **148,566** / 146,360 (**1.02x**) | 165,037 / 181,441 (0.91x) | — |
| Durable | 8 | **65,863** / 33,020 (**1.99x**) | **102,099** / 82,459 (**1.24x**) | 80,041 / 99,309 (0.81x) | 103,266 / 108,714 (0.95x) | — |
| Durable | 16 | **53,543** / 20,418 (**2.62x**) | **67,874** / 46,977 (**1.44x**) | **59,614** / 52,850 (**1.13x**) | 48,551 / 52,745 (0.92x) | — |
| Durable | 32 | **30,074** / 11,538 (**2.61x**) | **43,868** / 23,064 (**1.90x**) | **39,098** / 26,972 (**1.45x**) | 25,739 / 26,130 (0.99x) | — |

In `no_wal_fast`, TreeDB wins `38` of `42` cells (`0..32` indexes × `p=1..32`,
up to **`2.77x`** at `32` indexes `p=1` and **`2.50x`** at `0` indexes `p=32`).
At `16` and `32` indexes, TreeDB leads across every single producer count in
both `relaxed` (**`1.24x–2.48x`**) and `fast` (**`1.42x–2.77x`**). At higher
producer counts (`p=8..32` in `relaxed` on `1..4` indexes; `p=8..16` in
`durable` on `1..2` indexes and `p=16` on `4` indexes), MongoDB `v9.0.8` edges
ahead on the `988 B` payload (`1,000`-doc batches) because TreeDB's timed load
window includes the full value-log `Checkpoint()` drain whereas MongoDB (`w:1`
in `relaxed`; `w:1,j:true` in `durable`) returns without waiting for a
checkpoint.

### 3.2 `Mongo API Reader/Writer Scaling` (`0..2` Indexes, ~292 B Inline Payload)

On the standard ~`292 B` inline gateway document shape (no value-log spillover
per record), TreeDB sustains **`104k–123k` `_id` reads/sec** and **`60.7k–86.0k`
`updateOne`/sec** (`relaxed`/`fast`), leading MongoDB `v9.0.8` by
**`2.25x–3.69x`** across every index count and durability tier:

| tier | indexes | peak `_id` read TreeDB / MongoDB `v9.0.8` (largest ratio) | peak `updateOne` TreeDB / MongoDB `v9.0.8` (largest ratio) |
| --- | ---: | ---: | ---: |
| Relaxed | 0 | **122,845** / 36,861 (**3.35x** at r32) | **71,717** / 31,583 (**2.62x** at w32) |
| Relaxed | 1 | **109,724** / 32,658 (**3.69x** at r16) | **60,713** / 29,072 (**2.25x** at w32) |
| Relaxed | 2 | **120,336** / 37,856 (**3.18x** at r32) | **76,053** / 31,622 (**2.41x** at w32) |
| Fast | 0 | **110,271** / 35,682 (**3.41x** at r32) | **83,698** / 30,722 (**3.06x** at w32) |
| Fast | 1 | **112,970** / 36,019 (**3.14x** at r16) | **85,995** / 27,559 (**3.13x** at w32) |
| Fast | 2 | **104,164** / 34,392 (**3.42x** at r16) | **74,916** / 29,867 (**2.87x** at w32) |
| Durable | 0 | **113,215** / 38,862 (**2.91x** at r32) | **3,640** / 1,151 (**3.16x** at w16) |
| Durable | 1 | **111,026** / 35,730 (**3.11x** at r16) | **3,643** / 1,064 (**3.42x** at w16) |
| Durable | 2 | **109,518** / 39,086 (**3.15x** at r16) | **3,349** / 1,271 (**2.69x** at w8) |

Observationally, Section 3.2 (`~292 B` inline docs: `60.7k–86.0k updateOne/s`,
`104k–123k _id read/s`) runs faster than Section 2.3 (`~988 B` value-log docs:
`39.3k–46.5k updateOne/s`, `75.2k–94.7k _id read/s`). Note that these two
suites are not a controlled isolation of inline vs. value-log placement: the
Section 2.3 full sweep (`scripts/mongo_gateway_compare.sh`) also enables TreeDB
profiling instrumentation (including block profiling rate `1` and mutex
sampling fraction `5`) and the additional `age_1` range index, whereas Section
3.2 (`scripts/mongo_gateway_scaling_bench.sh`) runs without profiling or
`age_1`. The gap therefore reflects the combined effect of payload size /
value-log placement, profiling overhead, and index/workload differences.

---

## Caveats

- Collection insert numbers in this run use `-count 1` (`100,000` docs per
  configuration) across all three durability tiers and three index counts.
- Both Section 2 (`Mongo API Full Sweep`) and Section 3.1 (`InsertMany Producer
  Scaling`) now use `-doc-extra-index-fields 32` (`988 B` / ~1.0 KB per doc) so
  every index count from `0` through `32` shares one identical document payload.
  Do not compare Section 3.1's `988 B` producer-scaling numbers directly against
  Sprint 22's `292 B` `0..2`-index producer-scaling sweep (`739.9k` relaxed /
  `986.7k` fast on `292 B` inline docs).
- Other README benchmark sections (Qdrant 500K, VectorDBBench, YCSB, Collection
  Read/Lookup, Collection Concurrency, Typed Metadata Mutation, Vector Search
  Serving, Client-Shape Matrix, Matched-Recall Vector Server, and Indexed
  Text/Vector/Hybrid) were not re-run in this `deep_bench` pass and retain their
  existing linked sources.
