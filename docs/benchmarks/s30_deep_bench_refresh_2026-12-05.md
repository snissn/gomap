# Sprint 30 Deep Benchmark Refresh — `1MM` `--tier large` (2026-12-05)

Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs) deep benchmark refresh on bare-metal `host111` (AMD Ryzen 7 9700X, 8 cores / 16 threads, NVMe ext4, `linux/amd64`, Go `1.26.0`) at `main` commit `5173a14c0` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh expands the deep benchmark matrix to **4 TreeDB specs** (`bson:driver-command-raw`, `bson:native-wire-tcp`, `json:native-wire-tcp`, `template-v1:native-wire-tcp`) plus the **Tier 1 + Tier 2 Mongo compatibility phases** (`tier1_*` / `tier2_*`), and captures all Sprint 30 correctness and performance wins through `#6364`:

- **`#6293` wave (`#6298`, `#6299`, `#6303`, `#6319`, `#6334`, `#6335`, `#6336`)**: Multi-lane Command WAL, `no_wal_fast` `updateMany` optimization, relaxed `template-v1` insert & `findAndModify(remove+sort)` optimizations, `tier2_type_size_all` fast path, `renameCollection`, `$nin` on array paths, and `template-v1` `DropCollection` zero-root fast path.
- **`#6364` (`5173a14c0`)**: `7/8` COW capacity headroom watermark for `MaxSources` / `MaxGenerations` in `nonReservationPressure`, raised `StandaloneCOWMemtableLimits()` (`MaxSources=512`, `MaxGenerations=1024`, `MaxResources=4096`, `MaxTotalBytes=4GiB`, `MaxRetiredBytes=4GiB`) for `1MM` `idx=32` and `dictdb`, and `tier1_*`/`tier2_*` phase budgeting in `mongo_gateway_bench` (eliminating all 300s cell timeouts).

Persistent self-contained HTML reports for this run:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](deep_report_durable.html)

### Exact Invocation & Wall-Clock Runtime Comparison

```sh
for tier in relaxed fast durable; do
  GOWORK=off bash scripts/treedb_benchmark_run_report.sh \
    --tier large --durability-tier "$tier" \
    --mongo-treedb-open-mode standalone \
    --skip-raw --skip-load-modes --skip-collection-profiles \
    --timeout 240m --out "/tmp/gomap_deep_bench_20261205_${tier}"
done
```

| Sprint / Suite | Host / Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 24 (`65cd99f1d`) | `i5-11400F`, `100,000` docs | — | — | — | **75.14 min** |
| Sprint 25 (`1278e8ef3`) | `i5-11400F`, `1,000,000` docs | — | — | — | **103.0 min** |
| Sprint 27 (`afe7e3dfb`) | `i5-11400F`, `1,000,000` docs | **36.6 min** (`2,196s`) | **34.6 min** (`2,075s`) | **32.6 min** (`1,954s`) | **103.8 min** (`6,225s`) |
| Sprint 29 (`47ee263df`) | `i5-11400F`, `1,000,000` docs | **34.1 min** (`2,049s`) | **33.8 min** (`2,027s`) | **31.5 min** (`1,891s`) | **99.5 min** (`5,967s`) |
| Sprint 30 (`5173a14c0`) | `host111` Ryzen 7 9700X, `1,000,000` docs (4 TreeDB specs + Tier 1/2) | **61.0 min** (`3,661s`) | **57.3 min** (`3,439s`) | **55.9 min** (`3,353s`) | **174.2 min** (`10,453s`) |

Sprint 30 runs **4 TreeDB specs** (gateway BSON + native-wire BSON, JSON, and `template-v1`) plus **14 scored Tier 1/2 Mongo compatibility phases** at `1,000,000` docs with **0 cell timeouts** across all three tiers.

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

Measured with `scripts/bench_collections_canonical.sh` (`-docs 1000000 -batch-size 16000 -benchtime 1000000x -count 1`). TreeDB uses `data and index outer leaves in value log`.

### 1.1 Two Secondary Indexes (`idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | online 1-pass B/doc | offline compact / VACUUM B/doc | exhaustive B/doc |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,904,762** | **33.3** | **24.4** | **17.0** | **12.7** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,929,757** | **33.8** | **25.2** | — | — |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **1,765,848** | **44.1** | **32.6** | — | — |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 652,742 | 175.6 | — | 156.4 | — |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 581,395 | 262.2 | — | 231.4 | — |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **2,203,614** | **44.1** | **35.2** | **12.7** | **12.8** |
| Fast (`WAL OFF`) | TreeDB `BSON` | **2,284,148** | **45.2** | **36.6** | — | — |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,997,204** | **58.0** | **50.7** | — | — |
| Fast (`WAL OFF`) | SQLite native columns | 662,691 | 175.6 | — | 156.4 | — |
| Fast (`WAL OFF`) | SQLite JSON | 577,034 | 262.2 | — | 231.4 | — |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **1,072,846** | **33.3** | **24.4** | **17.0** | **12.7** |
| Durable (`WAL FULL`) | TreeDB `BSON` | **1,013,890** | **33.8** | **25.2** | — | — |
| Durable (`WAL FULL`) | TreeDB `JSON` | **1,004,924** | **39.9** | **32.6** | — | — |
| Durable (`WAL FULL`) | SQLite native columns | 373,274 | 175.6 | — | 156.4 | — |
| Durable (`WAL FULL`) | SQLite JSON | 335,121 | 262.2 | — | 231.4 | — |

### 1.2 `0`, `1`, and `2` Secondary-Index Summary (`1,000,000` docs)

| tier | idx | TreeDB `template-v1` docs/s | TreeDB `BSON` docs/s | TreeDB `JSON` docs/s | SQLite native docs/s | SQLite JSON docs/s | TreeDB `template-v1` post-insert / offline / exhaustive B/doc |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | 3,445,899 | 3,404,835 | 3,541,076 | 1,149,029 | 1,396,453 | 17.0 / 13.8 / 8.3 |
| Relaxed | 1 | 2,310,002 | 2,391,772 | 2,246,686 | 909,918 | 804,505 | 23.7 / 16.9 / 10.7 |
| Relaxed | 2 | 1,904,762 | 1,929,757 | 1,765,848 | 652,742 | 581,395 | 33.3 / 17.0 / 12.7 |
| Fast | 0 | 7,082,153 | 7,662,835 | 8,077,544 | 1,153,536 | 1,427,552 | 21.6 / 18.5 / 8.3 |
| Fast | 1 | 2,906,977 | 3,074,085 | 2,715,915 | 888,099 | 790,514 | 32.5 / 25.7 / 10.7 |
| Fast | 2 | 2,203,614 | 2,284,148 | 1,997,204 | 662,691 | 577,034 | 44.1 / 12.7 / 12.8 |
| Durable | 0 | 2,064,836 | 1,999,200 | 2,204,586 | 729,927 | 816,993 | 17.0 / 13.8 / 8.3 |
| Durable | 1 | 588,928 | 887,311 | 796,813 | 377,644 | 325,415 | 23.7 / 16.9 / 10.7 |
| Durable | 2 | 1,072,846 | 1,013,890 | 1,004,924 | 373,274 | 335,121 | 33.3 / 17.0 / 12.7 |

- At `1,000,000` docs (`idx=0`), TreeDB `template-v1` reaches **7,082,153 docs/s** in `fast` (**6.14x** SQLite native / **4.96x** SQLite JSON; TreeDB `JSON` reaches **8,077,544 docs/s** and `BSON` reaches **7,662,835 docs/s**), **3,445,899 docs/s** in `relaxed` (**3.00x** SQLite native / **2.47x** SQLite JSON), and **2,064,836 docs/s** in `durable` (**2.83x** SQLite native / **2.53x** SQLite JSON).
- At `idx=2`, TreeDB `template-v1` reaches **1,904,762 docs/s** in `relaxed` (**2.92x** SQLite native / **3.28x** SQLite JSON), **2,203,614 docs/s** in `fast` (**3.33x** SQLite native / **3.82x** SQLite JSON), and **1,072,846 docs/s** in `durable` (**2.87x** SQLite native / **3.20x** SQLite JSON).
- Compacted (`exhaustive`) `template-v1` footprint is **8.3 B/doc** (`idx=0`), **10.7 B/doc** (`idx=1`), and **12.7–12.8 B/doc** (`idx=2`) across all three tiers — **15.4x–18.8x smaller** than SQLite JSON `VACUUM` (`128.1–231.4 B/doc`) and **10.7x–12.4x smaller** than SQLite native `VACUUM` (`89.1–156.4 B/doc`).

---

## 2. Mongo API Full Sweep & Secondary-Index Scaling (`1,000,000` docs, standalone COW)

Measured via `scripts/mongo_gateway_compare.sh` with `1,000,000` BSON documents, batch size `2,500`, `8` producers, `driver-command-raw` on both engines, and an identical 32-field (`~1.0 KB` per doc) payload plus the `age_1` range index. **All three durability tiers (`relaxed`, `fast`, `durable`) completed all seven secondary-index counts (`0, 1, 2, 4, 8, 16, 32`) at `1,000,000` documents, winning 41 of 42 foreground and settled cells against MongoDB `v9.0.8` (plus 1 `1.00x` tie on `durable` `idx=0` foreground).**

### 2.1 `InsertMany` Load Throughput (Symmetric Foreground & Settled)

| tier | idx | Foreground TreeDB / MongoDB `v9.0.8` | Fg Ratio | Settled TreeDB / MongoDB `v9.0.8` | Settled Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **1,401,141** / 949,310 | **1.48x** | **615,663** / 499,630 | **1.23x** |
| Relaxed | 1 | **1,260,735** / 518,382 | **2.43x** | **577,628** / 369,316 | **1.56x** |
| Relaxed | 2 | **1,158,100** / 430,855 | **2.69x** | **421,194** / 295,795 | **1.42x** |
| Relaxed | 4 | **959,379** / 284,494 | **3.37x** | **476,258** / 239,997 | **1.98x** |
| Relaxed | 8 | **706,795** / 190,314 | **3.71x** | **242,488** / 155,373 | **1.56x** |
| Relaxed | 16 | **387,460** / 102,059 | **3.80x** | **144,052** / 89,816 | **1.60x** |
| Relaxed | 32 | **149,292** / 38,561 | **3.87x** | **45,102** / 33,431 | **1.35x** |
| Fast | 0 | **1,761,099** / 997,790 | **1.77x** | **1,014,099** / 454,085 | **2.23x** |
| Fast | 1 | **1,605,436** / 522,362 | **3.07x** | **894,453** / 361,073 | **2.48x** |
| Fast | 2 | **1,463,715** / 419,551 | **3.49x** | **803,682** / 314,025 | **2.56x** |
| Fast | 4 | **1,179,689** / 279,474 | **4.22x** | **621,124** / 244,221 | **2.54x** |
| Fast | 8 | **828,959** / 183,118 | **4.53x** | **295,384** / 153,315 | **1.93x** |
| Fast | 16 | **286,454** / 101,256 | **2.83x** | **141,711** / 87,596 | **1.62x** |
| Fast | 32 | **142,488** / 44,867 | **3.18x** | **47,947** / 39,225 | **1.22x** |
| Durable | 0 | 396,912 / 398,701 | 1.00x | **336,038** / 226,663 | **1.48x** |
| Durable | 1 | **770,188** / 464,523 | **1.66x** | **600,047** / 355,314 | **1.69x** |
| Durable | 2 | **1,019,972** / 395,298 | **2.58x** | **760,011** / 326,997 | **2.32x** |
| Durable | 4 | **878,079** / 280,136 | **3.13x** | **649,520** / 251,819 | **2.58x** |
| Durable | 8 | **711,433** / 177,958 | **4.00x** | **283,827** / 154,229 | **1.84x** |
| Durable | 16 | **258,521** / 100,402 | **2.57x** | **120,173** / 89,177 | **1.35x** |
| Durable | 32 | **155,446** / 44,189 | **3.52x** | **49,217** / 38,820 | **1.27x** |

### 2.2 Storage Footprint vs. Secondary Indexes (`1,000,000` docs, Post-Load Data+Index & Physical `du`)

Post-load WAL/journal-excluded data+index storage compares TreeDB `after_load` bytes against MongoDB `dbStats.totalSize` (`after_load`). Note: for `idx=0, 1, 2`, the full sweep runs concurrent updates and Tier 1/2 mutation phases before capturing final physical `du`, so `idx=0..2` physical `du` reflects post-update/maintenance state while `idx=4..32` physical `du` reflects pure post-load state.

| tier | idx | TreeDB Data+Index (post-load) | MongoDB `dbStats.totalSize` (post-load) | Post-Load Ratio | TreeDB Physical `du` | MongoDB Physical `du` | Physical Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **157.96 MiB** | 338.68 MiB | **0.47x** | **339.88 MiB** | 564.14 MiB | **0.60x** |
| Relaxed | 1 | **161.34 MiB** | 371.14 MiB | **0.43x** | **344.03 MiB** | 634.68 MiB | **0.54x** |
| Relaxed | 2 | **167.25 MiB** | 384.26 MiB | **0.44x** | **340.74 MiB** | 611.27 MiB | **0.56x** |
| Relaxed | 4 | **171.96 MiB** | 392.19 MiB | **0.44x** | **172.05 MiB** | 617.02 MiB | **0.28x** |
| Relaxed | 8 | **177.26 MiB** | 423.41 MiB | **0.42x** | **179.86 MiB** | 649.65 MiB | **0.28x** |
| Relaxed | 16 | **212.93 MiB** | 513.29 MiB | **0.41x** | **209.46 MiB** | 740.88 MiB | **0.28x** |
| Relaxed | 32 | **256.66 MiB** | 664.13 MiB | **0.39x** | **256.74 MiB** | 887.04 MiB | **0.29x** |
| Fast | 0 | **157.94 MiB** | 333.42 MiB | **0.47x** | **356.20 MiB** | 556.85 MiB | **0.64x** |
| Fast | 1 | **161.34 MiB** | 370.75 MiB | **0.44x** | **355.51 MiB** | 627.83 MiB | **0.57x** |
| Fast | 2 | **167.45 MiB** | 364.32 MiB | **0.46x** | **356.00 MiB** | 606.32 MiB | **0.59x** |
| Fast | 4 | **171.76 MiB** | 386.57 MiB | **0.44x** | **171.85 MiB** | 610.74 MiB | **0.28x** |
| Fast | 8 | **178.27 MiB** | 431.45 MiB | **0.41x** | **180.43 MiB** | 655.91 MiB | **0.28x** |
| Fast | 16 | **211.57 MiB** | 511.01 MiB | **0.41x** | **209.09 MiB** | 735.76 MiB | **0.28x** |
| Fast | 32 | **256.10 MiB** | 665.49 MiB | **0.38x** | **256.17 MiB** | 892.32 MiB | **0.29x** |
| Durable | 0 | **157.95 MiB** | 338.08 MiB | **0.47x** | **196.02 MiB** | 556.65 MiB | **0.35x** |
| Durable | 1 | **161.36 MiB** | 370.76 MiB | **0.44x** | **243.69 MiB** | 579.42 MiB | **0.42x** |
| Durable | 2 | **167.27 MiB** | 370.72 MiB | **0.45x** | **262.06 MiB** | 593.82 MiB | **0.44x** |
| Durable | 4 | **171.84 MiB** | 384.29 MiB | **0.45x** | **175.95 MiB** | 615.31 MiB | **0.29x** |
| Durable | 8 | **177.07 MiB** | 435.18 MiB | **0.41x** | **179.73 MiB** | 661.27 MiB | **0.27x** |
| Durable | 16 | **222.74 MiB** | 507.36 MiB | **0.44x** | **223.27 MiB** | 733.78 MiB | **0.30x** |
| Durable | 32 | **254.00 MiB** | 653.25 MiB | **0.39x** | **258.08 MiB** | 873.21 MiB | **0.30x** |

### 2.3 Full-Sweep Concurrent Reads, Updates & `ping` Control (`1,000,000` docs, `idx=0, 1, 2`)

| tier | idx | `_id` r16 TreeDB / MongoDB (r32) | `email` r16 TreeDB / MongoDB (r32) | `age` range r16 TreeDB / MongoDB (r32) | `updateOne` w16 TreeDB / MongoDB | `updateOne` w32 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **229,997** / 70,496 (**3.26x**; r32 **238,677**) | — | **238,830** / 43,695 (**5.47x**; r32 **243,300**) | **93,595** / 60,963 (**1.54x**) | **163,713** / 60,852 (**2.69x**) |
| Relaxed | 1 | **230,546** / 69,368 (**3.32x**; r32 **235,379**) | **162,803** / 58,499 (**2.78x**; r32 **180,299**) | **295,706** / 42,393 (**6.98x**; r32 **306,469**) | **98,389** / 59,413 (**1.66x**) | **129,490** / 59,157 (**2.19x**) |
| Relaxed | 2 | **231,911** / 68,852 (**3.37x**; r32 **238,255**) | **159,210** / 57,654 (**2.76x**; r32 **179,301**) | **289,920** / 41,814 (**6.93x**; r32 **302,379**) | **98,752** / 58,672 (**1.68x**) | **128,049** / 57,850 (**2.21x**) |
| Fast | 0 | **234,277** / 68,536 (**3.42x**; r32 **241,572**) | — | **243,102** / 42,079 (**5.78x**; r32 **244,686**) | **133,573** / 58,433 (**2.29x**) | **143,118** / 58,185 (**2.46x**) |
| Fast | 1 | **234,810** / 69,067 (**3.40x**; r32 **241,448**) | **166,852** / 58,389 (**2.86x**; r32 **186,426**) | **299,462** / 42,473 (**7.05x**; r32 **303,861**) | **123,038** / 59,238 (**2.08x**) | **148,748** / 58,850 (**2.53x**) |
| Fast | 2 | **236,985** / 69,388 (**3.42x**; r32 **244,178**) | **161,646** / 57,675 (**2.80x**; r32 **183,613**) | **299,223** / 41,879 (**7.14x**; r32 **305,283**) | **122,694** / 58,703 (**2.09x**) | **146,185** / 58,113 (**2.52x**) |
| Durable | 0 | **214,861** / 65,050 (**3.30x**; r32 **215,997**) | — | **246,779** / 40,866 (**6.04x**; r32 **250,685**) | **3,232** / 1,130 (**2.86x**) | — |
| Durable | 1 | **213,326** / 67,116 (**3.18x**; r32 **216,372**) | **135,277** / 55,636 (**2.43x**; r32 **155,663**) | **274,922** / 41,855 (**6.57x**; r32 **277,483**) | **7,229** / 5,295 (**1.37x**) | — |
| Durable | 2 | **228,985** / 69,513 (**3.29x**; r32 **235,553**) | **158,966** / 58,341 (**2.72x**; r32 **177,741**) | **300,500** / 42,488 (**7.07x**; r32 **308,843**) | **16,962** / 5,390 (**3.15x**) | — |

#### Mongo API No-Op `ping` Control Sweep (`idx=0`, `1..64` Clients)

| tier | c=1 ops/s TreeDB / MongoDB | c=16 ops/s TreeDB / MongoDB | c=64 ops/s TreeDB / MongoDB (Ratio) | c=64 P50 TreeDB / MongoDB | c=64 P95 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed | **103,617** / 42,328 | **815,167** / 184,167 | **922,032** / 236,538 (**3.90x**) | **59 us** / 220 us | **134 us** / 579 us |
| Fast | **105,153** / 37,316 | **797,072** / 186,428 | **906,353** / 242,822 (**3.73x**) | **60 us** / 229 us | **136 us** / 552 us |
| Durable | **96,195** / 49,854 | **536,994** / 204,062 | **714,331** / 237,679 (**3.01x**) | **70 us** / 202 us | **193 us** / 636 us |

### 2.4 Native-Wire & Multi-Format Ceiling (`1,000,000` docs, `idx=2`)

Alongside the MongoDB wire-protocol gateway (`driver-command-raw`), the Sprint 30 sweep benchmarks TreeDB's `native-wire-tcp` protocol across BSON, JSON, and `template-v1` against the same `1,000,000`-doc MongoDB `v9.0.8` baseline:

| tier | TreeDB spec | `_id` r32 (Ratio vs MongoDB) | `email` r32 (Ratio) | `age` range r32 (Ratio) | `updateOne` w32 / w16 (Ratio) |
| --- | --- | ---: | ---: | ---: | ---: |
| Relaxed | Gateway BSON (`driver-command-raw`) | **238,255** (3.27x) | **179,301** (2.93x) | **302,379** (7.25x) | **128,049** w32 (2.21x) |
| Relaxed | Native Wire BSON (`native-wire-tcp`) | **565,922** (7.77x) | **302,940** (4.96x) | **424,324** (10.17x) | **177,213** w32 (3.06x) |
| Relaxed | Native Wire JSON (`native-wire-tcp`) | **416,939** (5.73x) | **235,417** (3.85x) | **443,475** (10.63x) | **149,557** w32 (2.59x) |
| Relaxed | Native Wire `template-v1` (`native-wire-tcp`) | **432,643** (5.94x) | **66,378** (1.09x) | **110,363** (2.65x) | **98,847** w32 (1.71x) |
| Fast | Gateway BSON (`driver-command-raw`) | **244,178** (3.36x) | **183,613** (3.00x) | **305,283** (7.32x) | **146,185** w32 (2.52x) |
| Fast | Native Wire BSON (`native-wire-tcp`) | **594,027** (8.18x) | **325,317** (5.31x) | **418,258** (10.03x) | **233,579** w32 (4.02x) |
| Fast | Native Wire JSON (`native-wire-tcp`) | **489,171** (6.74x) | **253,630** (4.14x) | **435,198** (10.43x) | **176,390** w32 (3.04x) |
| Fast | Native Wire `template-v1` (`native-wire-tcp`) | **489,494** (6.74x) | **89,696** (1.46x) | **110,485** (2.65x) | **232,863** w32 (4.01x) |
| Durable | Gateway BSON (`driver-command-raw`) | **235,553** (3.21x) | **177,741** (2.87x) | **308,843** (7.27x) | **16,962** w16 (3.15x) |
| Durable | Native Wire BSON (`native-wire-tcp`) | **563,280** (7.68x) | **310,346** (5.01x) | **427,967** (10.07x) | **198,373** w16 (36.80x) |
| Durable | Native Wire JSON (`native-wire-tcp`) | **503,542** (6.87x) | **256,837** (4.15x) | **433,596** (10.20x) | **152,902** w16 (28.37x) |
| Durable | Native Wire `template-v1` (`native-wire-tcp`) | — *(see `#6385`)* | — | — | — |

### 2.5 Tier 1 & Tier 2 Mongo Compatibility Phases (`1,000,000` docs, `idx=2`, `driver-command-raw`)

All 14 scored Tier 1 and Tier 2 compatibility phases ran with **0 timeouts** across all three durability tiers (`tier1_retryable_writes` requires a replica set on MongoDB standalone and is omitted from head-to-head ratios):

| phase | Relaxed TreeDB / MongoDB (Ratio) | Fast TreeDB / MongoDB (Ratio) | Durable TreeDB / MongoDB (Ratio) |
| --- | ---: | ---: | ---: |
| `tier1_count_filtered` | 680 / 1,230 (0.55x) | **637** / 585 (**1.09x**) | **679** / 300 (**2.26x**) |
| `tier1_distinct_indexed` | 62 / 18,782 (0.00x) | 64 / 17,226 (0.00x) | 65 / 18,266 (0.00x) |
| `tier1_drop_recreate` | **8,573** / 35 (**247.60x**) | **10,017** / 28 (**354.32x**) | **449** / 43 (**10.32x**) |
| `tier1_estimated_count` | 2,693 / 41,988 (0.06x) | 2,630 / 39,367 (0.07x) | 3,066 / 38,398 (0.08x) |
| `tier1_find_and_modify` | 13,846 / 28,101 (0.49x) | 15,966 / 29,495 (0.54x) | **1,229** / 753 (**1.63x**) |
| `tier1_find_and_modify_remove_sort` | **7,778** / 5,926 (**1.31x**) | **8,247** / 6,027 (**1.37x**) | **1,141** / 1,020 (**1.12x**) |
| `tier1_op_compressed` | **19,808** / 14,602 (**1.36x**) | **17,543** / 14,584 (**1.20x**) | **17,610** / 14,209 (**1.24x**) |
| `tier1_update_extended` | 11,584 / 21,420 (0.54x) | 13,312 / 20,462 (0.65x) | **1,197** / 749 (**1.60x**) |
| `tier1_update_inc` | 14,297 / 27,804 (0.51x) | 17,378 / 27,995 (0.62x) | **1,240** / 758 (**1.63x**) |
| `tier1_update_many_indexed` | 3 / 11 (0.24x) | 3 / 10 (0.30x) | 3 / 10 (0.26x) |
| `tier2_elem_match` | 839 / 2,312 (0.36x) | 890 / 2,311 (0.39x) | 835 / 2,160 (0.39x) |
| `tier2_or_negation` | 52 / 2,556 (0.02x) | 70 / 2,567 (0.03x) | 62 / 2,593 (0.02x) |
| `tier2_regex_anchored` | 4,302 / 19,468 (0.22x) | 4,289 / 19,921 (0.22x) | 8,245 / 15,512 (0.53x) |
| `tier2_type_size_all` | 114 / 149 (0.76x) | 118 / 140 (0.84x) | 118 / 154 (0.76x) |

---

## 3. Mongo API `0..32` Index Producer Scaling (`106k–250k` adaptive) & `0..2` Reader/Writer Scaling (`250k` docs)

### 3.1 `InsertMany` Producer Scaling (`0..32` Indexes, `106k–250k` Adaptive Docs, `1,000`-Doc Batches, Foreground `docs/sec`)

Under `MAX_INDEX_ENTRIES=3,500,000`, corpus size scales adaptively by index count: `250,000` docs at `idx=0..8`, `205,000` docs at `idx=16`, and `106,000` docs at `idx=32`. **TreeDB wins 119 of 119 foreground cells AND 119 of 119 settled cells across all three tiers (`42/42` `relaxed`, `42/42` `fast`, `35/35` `durable`).**

| tier | idx | p=1 TreeDB / MongoDB | p=4 TreeDB / MongoDB | p=8 TreeDB / MongoDB | p=16 TreeDB / MongoDB | p=32 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **1,020,312** / 374,256 (**2.73x**) | **1,894,405** / 1,153,281 (**1.64x**) | **1,761,919** / 1,524,606 (**1.16x**) | **1,683,581** / 1,555,046 (**1.08x**) | **1,647,127** / 1,245,627 (**1.32x**) |
| Relaxed | 1 | **793,939** / 208,083 (**3.82x**) | **1,583,966** / 581,977 (**2.72x**) | **1,509,364** / 733,635 (**2.06x**) | **1,510,949** / 541,499 (**2.79x**) | **1,437,914** / 524,324 (**2.74x**) |
| Relaxed | 2 | **663,414** / 181,440 (**3.66x**) | **1,418,863** / 479,208 (**2.96x**) | **1,375,145** / 597,287 (**2.30x**) | **1,330,848** / 475,881 (**2.80x**) | **1,324,649** / 464,670 (**2.85x**) |
| Relaxed | 4 | **476,102** / 136,162 (**3.50x**) | **1,141,858** / 335,532 (**3.40x**) | **1,161,432** / 389,056 (**2.99x**) | **1,124,240** / 336,682 (**3.34x**) | **1,099,411** / 314,616 (**3.49x**) |
| Relaxed | 8 | **315,674** / 80,659 (**3.91x**) | **796,697** / 200,157 (**3.98x**) | **811,128** / 216,296 (**3.75x**) | **796,630** / 171,787 (**4.64x**) | **816,574** / 169,972 (**4.80x**) |
| Relaxed | 16 | **190,286** / 41,366 (**4.60x**) | **481,268** / 101,247 (**4.75x**) | **505,628** / 107,994 (**4.68x**) | **497,419** / 85,258 (**5.83x**) | **495,464** / 86,669 (**5.72x**) |
| Relaxed | 32 | **114,399** / 20,138 (**5.68x**) | **286,571** / 48,749 (**5.88x**) | **283,165** / 51,572 (**5.49x**) | **294,351** / 39,672 (**7.42x**) | **290,431** / 40,662 (**7.14x**) |
| Fast | 0 | **1,409,454** / 370,071 (**3.81x**) | **2,424,141** / 1,151,063 (**2.11x**) | **2,316,654** / 1,555,224 (**1.49x**) | **2,228,995** / 1,556,691 (**1.43x**) | **2,105,564** / 1,150,232 (**1.83x**) |
| Fast | 1 | **994,875** / 208,263 (**4.78x**) | **2,006,691** / 570,685 (**3.52x**) | **2,049,447** / 722,645 (**2.84x**) | **1,962,397** / 546,551 (**3.59x**) | **1,855,817** / 525,544 (**3.53x**) |
| Fast | 2 | **785,034** / 180,760 (**4.34x**) | **1,675,271** / 475,624 (**3.52x**) | **1,836,645** / 595,277 (**3.09x**) | **1,797,420** / 472,434 (**3.80x**) | **1,717,026** / 448,789 (**3.83x**) |
| Fast | 4 | **548,330** / 136,402 (**4.02x**) | **1,315,462** / 338,397 (**3.89x**) | **1,439,627** / 395,718 (**3.64x**) | **1,383,079** / 335,220 (**4.13x**) | **1,341,636** / 311,755 (**4.30x**) |
| Fast | 8 | **341,359** / 80,674 (**4.23x**) | **894,250** / 199,842 (**4.47x**) | **980,732** / 216,099 (**4.54x**) | **972,768** / 174,645 (**5.57x**) | **967,524** / 167,721 (**5.77x**) |
| Fast | 16 | **207,331** / 40,596 (**5.11x**) | **540,211** / 102,940 (**5.25x**) | **555,559** / 108,238 (**5.13x**) | **554,512** / 86,187 (**6.43x**) | **549,419** / 86,016 (**6.39x**) |
| Fast | 32 | **118,458** / 20,159 (**5.88x**) | **301,514** / 48,196 (**6.26x**) | **298,352** / 48,431 (**6.16x**) | **315,035** / 39,809 (**7.91x**) | **312,214** / 39,752 (**7.85x**) |
| Durable | 0 | **207,621** / 99,079 (**2.10x**) | **465,575** / 306,185 (**1.52x**) | **694,467** / 461,265 (**1.51x**) | **745,792** / 562,529 (**1.33x**) | — |
| Durable | 1 | **189,782** / 91,306 (**2.08x**) | **461,634** / 230,878 (**2.00x**) | **572,092** / 334,716 (**1.71x**) | **596,370** / 355,703 (**1.68x**) | — |
| Durable | 2 | **205,273** / 79,668 (**2.58x**) | **412,289** / 217,249 (**1.90x**) | **604,244** / 328,721 (**1.84x**) | **461,709** / 428,326 (**1.08x**) | — |
| Durable | 4 | **163,836** / 67,427 (**2.43x**) | **336,491** / 182,795 (**1.84x**) | **573,945** / 253,526 (**2.26x**) | **584,561** / 314,217 (**1.86x**) | — |
| Durable | 8 | **154,102** / 47,282 (**3.26x**) | **320,182** / 153,212 (**2.09x**) | **449,210** / 190,696 (**2.36x**) | **515,057** / 175,270 (**2.94x**) | — |
| Durable | 16 | **117,064** / 28,397 (**4.12x**) | **305,757** / 88,300 (**3.46x**) | **391,057** / 109,030 (**3.59x**) | **339,548** / 81,884 (**4.15x**) | — |
| Durable | 32 | **84,497** / 16,029 (**5.27x**) | **218,743** / 43,829 (**4.99x**) | **260,354** / 51,536 (**5.05x**) | **248,407** / 39,684 (**6.26x**) | — |

### 3.2 `Mongo API Reader/Writer Scaling` (`0..2` Indexes, `250k` ~`292 B` Inline Docs)

| tier | idx | peak `_id` read TreeDB / MongoDB `v9.0.8` | peak `updateOne` TreeDB / MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: |
| Relaxed | 0 | **200,247** / 72,398 (**2.77x** at r16) | **97,554** / 55,832 (**1.75x** at w32) |
| Relaxed | 1 | **202,161** / 71,559 (**2.83x** at r16) | **96,942** / 54,006 (**1.80x** at w32) |
| Relaxed | 2 | **202,109** / 71,288 (**2.84x** at r16) | **97,379** / 54,997 (**1.77x** at w32) |
| Fast | 0 | **203,691** / 71,614 (**2.84x** at r16) | **108,042** / 55,709 (**1.94x** at w32) |
| Fast | 1 | **204,039** / 72,179 (**2.83x** at r16) | **106,894** / 55,464 (**1.93x** at w32) |
| Fast | 2 | **200,315** / 71,023 (**2.82x** at r16) | **106,509** / 55,012 (**1.94x** at w32) |
| Durable | 0 | **201,000** / 73,235 (**2.74x** at r16) | **5,965** / 1,485 (**4.02x** at w16) |
| Durable | 1 | **201,447** / 72,107 (**2.79x** at r16) | **6,107** / 1,884 (**3.24x** at w16) |
| Durable | 2 | **198,367** / 71,796 (**2.76x** at r16) | **6,776** / 1,785 (**3.80x** at w16) |

---

## Caveats

- Collection insert numbers in Section 1 use `--tier large` (`1,000,000` docs, batch size `16,000`, `-count 1`) across all three durability tiers and `0..2` secondary indexes on bare-metal `host111` (AMD Ryzen 7 9700X, NVMe ext4).
- Section 2 (`Mongo API Full Sweep`, `1,000,000` docs) and Section 3.1 (`InsertMany Producer Scaling`, adaptive `106,000–250,000` docs: `250k` at `idx=0..8`, `205k` at `idx=16`, `106k` at `idx=32` under `MAX_INDEX_ENTRIES=3,500,000`) use `-doc-extra-index-fields 32` (`~1.0 KB` per doc) so all tested index counts share one identical document shape. All three tiers (`relaxed`, `fast`, `durable`) completed all seven index counts (`0..32`) at `1,000,000` docs with `0` timeouts.
- **Known `template-v1` `standalone` follow-up (`#6385`):** `collections`, `bson:driver-command-raw`, `bson:native-wire-tcp`, `json:native-wire-tcp`, and `MongoDB` passed 100% of phases across all three tiers. Two `template-v1` `native-wire-tcp` standalone edge cases were observed and filed in [`snissn/gomap#6385`](https://github.com/snissn/gomap/issues/6385): (1) `command_wal_durable` + `standalone` + `template-v1` returned `remote error code 17` across 47 phases, and (2) `docs_1000000_idx_32` `template-v1` load-only skipped in `relaxed`/`fast`.
- Other README benchmark sections (Qdrant 500K, VectorDBBench, YCSB, Collection Read/Lookup, Collection Concurrency, Typed Metadata Mutation, Vector Search Serving, Client-Shape Matrix, Matched-Recall Vector Server, and Indexed Text/Vector/Hybrid) were not re-run in this `deep_bench` pass and retain their existing linked sources.
