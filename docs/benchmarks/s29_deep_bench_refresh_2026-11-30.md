# Sprint 28 + Sprint 29 Deep Benchmark Refresh — `1MM` `--tier large` (2026-11-30)

Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs) deep benchmark refresh on `mikers-B560-DS3H-AC-Y1` (Intel Core i5-11400F, 12 threads, `linux/amd64`) at `main` commit `47ee263df` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh captures the combined Sprint 28 (`#5989`–`#5992`, `#5994`–`#5996`) and Sprint 29 (`#5997`–`#5999`) optimization passes:

- **`#5989`–`#5992` (Sprint 28)**: Secondary-index bulk write and Command-WAL optimizations including S2-compressed large `CollectionInsertBatchByID` WAL frames (`v3`) and parallelized WAL stream cleanup scan.
- **`#5997` (`794cc4739`)**: Zero-alloc primary `_id` `FindOne` fast path accepting official `mongo-driver/v2` metadata (`lsid`, `$readPreference`, `$clusterTime`, `maxTimeMS`), `COWBoundedDecoder` fast `zstd.DecodeAll` for dictionary-less `BlockCodecZSTD` with uniform COW budget accounting, `zstd.SpeedFastest`, `8 KiB` balanced `BlockCodecZSTD` raw frame cap (keeping outer-leaf `leaf_vlog` on LZ4), and `OptionsForSemantic` defaulting to `ValueLogCompressionBlock` + `ValueLogBlockZSTD`.
- **`#5998` (`32461bf4d`)**: Zero-alloc single-pass secondary equality `FindOne` fast path (`tryFastSecondaryEqualityFindParsedInto`), unbuffered idle-reaping worker pool for `prefetchNativeBSONSetBatchRows`, and pooled `EncodeCollectionUpdateBatchByIDPayloadTo` with off-lock CRC32 precomputation.
- **`#5999` (`47ee263df`)**: Gate S2 Command-WAL insert-batch compression on `DurabilityDurable` (skipping S2 CPU cost on `command_wal_relaxed` while keeping 3.5x S2 compression on `command_wal_durable`) and encode S2 directly into caller `dst` when capacity permits.

Persistent self-contained HTML reports for this run:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](deep_report_durable.html)

### Exact Invocation & Wall-Clock Runtime Comparison

```sh
for tier in relaxed fast durable; do
  GOWORK=off scripts/treedb_benchmark_run_report.sh \
    --tier large --durability-tier "$tier" \
    --mongo-treedb-open-mode standalone \
    --skip-raw --skip-load-modes --skip-collection-profiles \
    --timeout 240m --out "/tmp/gomap_deep_bench_s29_${tier}"
done
```

| Sprint / Suite | Primary Doc Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 24 (`65cd99f1d`) | `100,000` docs (`--tier default`) | — | — | — | **75.14 min** |
| Sprint 25 (`1278e8ef3`) | `1,000,000` docs (`--tier large`) | — | — | — | **103.0 min** |
| Sprint 27 (`afe7e3dfb`) | `1,000,000` docs (`--tier large`) | **36.6 min** (`2,196s`) | **34.6 min** (`2,075s`) | **32.6 min** (`1,954s`) | **103.8 min** (`6,225s`) |
| Sprint 29 (`47ee263df`) | `1,000,000` docs (`--tier large`) | **34.1 min** (`2,049s`) | **33.8 min** (`2,027s`) | **31.5 min** (`1,891s`) | **99.5 min** (`5,967s`) |

Total 3-tier `1MM` wall-clock runtime dropped from `103.8 min` (`6,225s`) in Sprint 27 to **`99.5 min` (`5,967s`)** in Sprint 29 even while all three tiers now complete `idx=32` at `1,000,000` documents.

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

Measured with `scripts/bench_collections_canonical.sh` (`-docs 1000000 -batch-size 16000 -benchtime 1000000x -count 1`). TreeDB uses `data and index outer leaves in value log`.

### 1.1 Two Secondary Indexes (`idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | online 1-pass B/doc | offline compact / VACUUM B/doc | exhaustive B/doc |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,237,317** | **43.0** | **38.1** | **16.3** | **12.1** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,213,592** | **49.4** | **40.8** | — | — |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **1,052,299** | **62.3** | **55.0** | — | — |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 354,862 | 175.6 | — | 156.4 | — |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 313,873 | 262.2 | — | 231.4 | — |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **1,448,855** | **38.8** | **33.9** | **12.1** | **12.1** |
| Fast (`WAL OFF`) | TreeDB `BSON` | **1,404,297** | **45.2** | **36.6** | — | — |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,148,633** | **58.1** | **50.8** | — | — |
| Fast (`WAL OFF`) | SQLite native columns | 360,101 | 175.6 | — | 156.4 | — |
| Fast (`WAL OFF`) | SQLite JSON | 298,864 | 262.2 | — | 231.4 | — |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **663,130** | **43.0** | **38.1** | **16.3** | **12.1** |
| Durable (`WAL FULL`) | TreeDB `BSON` | **622,278** | **45.3** | **40.8** | — | — |
| Durable (`WAL FULL`) | TreeDB `JSON` | **519,751** | **62.3** | **55.0** | — | — |
| Durable (`WAL FULL`) | SQLite native columns | 285,796 | 175.6 | — | 156.4 | — |
| Durable (`WAL FULL`) | SQLite JSON | 252,589 | 262.2 | — | 231.4 | — |

### 1.2 `0`, `1`, and `2` Secondary-Index Summary (`1,000,000` docs)

| tier | idx | TreeDB `template-v1` docs/s | TreeDB `BSON` docs/s | TreeDB `JSON` docs/s | SQLite native docs/s | SQLite JSON docs/s | TreeDB `template-v1` post-insert / offline / exhaustive B/doc |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | 2,530,364 | 2,166,847 | 2,426,595 | 600,240 | 694,444 | 24.8 / 21.6 / 7.6 |
| Relaxed | 1 | 1,601,025 | 1,432,049 | 1,240,233 | 482,859 | 437,063 | 31.4 / 28.8 / 10.0 |
| Relaxed | 2 | 1,237,317 | 1,213,592 | 1,052,299 | 354,862 | 313,873 | 43.0 / 16.3 / 12.1 |
| Fast | 0 | 5,265,929 | 5,434,783 | 4,566,210 | 618,812 | 756,430 | 20.5 / 20.6 / 7.6 |
| Fast | 1 | 1,844,338 | 1,692,620 | 1,359,250 | 488,043 | 426,621 | 27.2 / 24.6 / 10.0 |
| Fast | 2 | 1,448,855 | 1,404,297 | 1,148,633 | 360,101 | 298,864 | 38.8 / 12.1 / 12.1 |
| Durable | 0 | 1,132,375 | 1,068,947 | 1,133,787 | 451,060 | 520,021 | 24.8 / 21.6 / 7.6 |
| Durable | 1 | 884,956 | 807,754 | 603,865 | 375,235 | 338,868 | 31.4 / 28.8 / 10.0 |
| Durable | 2 | 663,130 | 622,278 | 519,751 | 285,796 | 252,589 | 43.0 / 16.3 / 12.1 |

- At `1,000,000` docs (`idx=0`), TreeDB `template-v1` reaches **5,265,929 docs/s** in `fast` (**8.51x** SQLite native / **6.96x** SQLite JSON; TreeDB `BSON` reaches **5,434,783 docs/s**), **2,530,364 docs/s** in `relaxed` (**4.22x** SQLite native / **3.64x** SQLite JSON), and **1,132,375 docs/s** in `durable` (**2.51x** SQLite native / **2.18x** SQLite JSON).
- At `idx=2`, TreeDB `template-v1` reaches **1,237,317 docs/s** in `relaxed` (**3.49x** SQLite native / **3.94x** SQLite JSON), **1,448,855 docs/s** in `fast` (**4.02x** SQLite native / **4.85x** SQLite JSON), and **663,130 docs/s** in `durable` (**2.32x** SQLite native / **2.63x** SQLite JSON).
- Compacted (`exhaustive`) `template-v1` footprint is **7.6 B/doc** (`idx=0`), **10.0 B/doc** (`idx=1`), and **12.1 B/doc** (`idx=2`) across all three tiers — **16.8x–20.1x smaller** than SQLite JSON `VACUUM` (`128.1–231.4 B/doc`) and **11.7x–13.3x smaller** than SQLite native `VACUUM` (`89.1–156.4 B/doc`).

---

## 2. Mongo API Full Sweep & Secondary-Index Scaling (`1,000,000` docs, standalone COW)

Measured via `scripts/mongo_gateway_compare.sh` with `1,000,000` BSON documents, batch size `2,500`, `8` producers, `driver-command-raw` on both engines, and an identical 32-field (`~1.0 KB` per doc) payload plus the `age_1` range index. **All three durability tiers (`relaxed`, `fast`, `durable`) completed all seven secondary-index counts (`0, 1, 2, 4, 8, 16, 32`) at `1,000,000` documents, winning 42 of 42 foreground and settled cells against MongoDB `v9.0.8`.**

### 2.1 `InsertMany` Load Throughput (Symmetric Foreground & Settled)

| tier | idx | Foreground TreeDB / MongoDB `v9.0.8` | Fg Ratio | Settled TreeDB / MongoDB `v9.0.8` | Settled Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **867,689** / 507,114 | **1.71x** | **396,315** / 341,927 | **1.16x** |
| Relaxed | 1 | **488,850** / 288,658 | **1.69x** | **330,424** / 224,326 | **1.47x** |
| Relaxed | 2 | **433,304** / 233,694 | **1.85x** | **302,623** / 192,420 | **1.57x** |
| Relaxed | 4 | **377,707** / 162,742 | **2.32x** | **246,518** / 143,410 | **1.72x** |
| Relaxed | 8 | **297,494** / 104,416 | **2.85x** | **146,754** / 90,991 | **1.61x** |
| Relaxed | 16 | **158,018** / 57,813 | **2.73x** | **70,306** / 52,193 | **1.35x** |
| Relaxed | 32 | **79,993** / 25,052 | **3.19x** | **30,641** / 22,359 | **1.37x** |
| Fast | 0 | **1,040,513** / 504,706 | **2.06x** | **582,453** / 337,932 | **1.72x** |
| Fast | 1 | **523,800** / 278,192 | **1.88x** | **480,598** / 229,713 | **2.09x** |
| Fast | 2 | **502,845** / 222,791 | **2.26x** | **435,618** / 181,338 | **2.40x** |
| Fast | 4 | **410,634** / 162,403 | **2.53x** | **326,814** / 140,210 | **2.33x** |
| Fast | 8 | **339,513** / 98,975 | **3.43x** | **178,880** / 87,370 | **2.05x** |
| Fast | 16 | **96,152** / 57,154 | **1.68x** | **56,864** / 51,236 | **1.11x** |
| Fast | 32 | **78,649** / 26,098 | **3.01x** | **32,043** / 23,127 | **1.39x** |
| Durable | 0 | **652,560** / 405,212 | **1.61x** | **465,556** / 283,976 | **1.64x** |
| Durable | 1 | **456,282** / 257,829 | **1.77x** | **373,212** / 212,515 | **1.76x** |
| Durable | 2 | **404,107** / 213,299 | **1.89x** | **337,238** / 185,182 | **1.82x** |
| Durable | 4 | **364,821** / 157,713 | **2.31x** | **276,002** / 140,871 | **1.96x** |
| Durable | 8 | **305,023** / 102,073 | **2.99x** | **161,365** / 90,398 | **1.79x** |
| Durable | 16 | **143,945** / 56,427 | **2.55x** | **68,232** / 51,580 | **1.32x** |
| Durable | 32 | **69,793** / 25,428 | **2.74x** | **27,100** / 22,607 | **1.20x** |

### 2.2 Storage Footprint vs. Secondary Indexes (`1,000,000` docs, Data+Index & Physical `du`)

Both data+index allocated storage (`TreeDB Data+index` vs. MongoDB `dbStats.totalSize`, which reports allocated document and index space including free space) and physical directory `du` are reported side-by-side:

| tier | idx | TreeDB Data+Index | MongoDB `dbStats.totalSize` | Allocated Ratio | TreeDB Physical `du` | MongoDB Physical `du` | Physical Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **162.00 MiB** | 345.43 MiB | **0.47x** | **172.49 MiB** | 608.95 MiB | **0.28x** |
| Relaxed | 1 | **173.39 MiB** | 373.07 MiB | **0.46x** | **224.39 MiB** | 649.61 MiB | **0.35x** |
| Relaxed | 2 | **176.14 MiB** | 379.91 MiB | **0.46x** | **185.88 MiB** | 669.26 MiB | **0.28x** |
| Relaxed | 4 | **182.49 MiB** | 376.36 MiB | **0.48x** | **182.62 MiB** | 576.92 MiB | **0.32x** |
| Relaxed | 8 | **185.68 MiB** | 434.38 MiB | **0.43x** | **181.34 MiB** | 635.00 MiB | **0.29x** |
| Relaxed | 16 | **230.40 MiB** | 513.52 MiB | **0.45x** | **230.49 MiB** | 714.21 MiB | **0.32x** |
| Relaxed | 32 | **269.53 MiB** | 650.79 MiB | **0.41x** | **269.64 MiB** | 851.67 MiB | **0.32x** |
| Fast | 0 | **162.01 MiB** | 344.07 MiB | **0.47x** | **171.64 MiB** | 584.38 MiB | **0.29x** |
| Fast | 1 | **173.32 MiB** | 365.94 MiB | **0.47x** | **178.54 MiB** | 621.28 MiB | **0.29x** |
| Fast | 2 | **176.21 MiB** | 384.35 MiB | **0.46x** | **180.70 MiB** | 630.90 MiB | **0.29x** |
| Fast | 4 | **182.46 MiB** | 392.10 MiB | **0.47x** | **182.57 MiB** | 592.69 MiB | **0.31x** |
| Fast | 8 | **187.75 MiB** | 431.73 MiB | **0.43x** | **181.89 MiB** | 632.30 MiB | **0.29x** |
| Fast | 16 | **214.91 MiB** | 509.93 MiB | **0.42x** | **214.99 MiB** | 710.59 MiB | **0.30x** |
| Fast | 32 | **273.29 MiB** | 658.13 MiB | **0.42x** | **269.38 MiB** | 859.14 MiB | **0.31x** |
| Durable | 0 | **161.96 MiB** | 351.38 MiB | **0.46x** | **152.12 MiB** | 557.58 MiB | **0.27x** |
| Durable | 1 | **173.37 MiB** | 373.57 MiB | **0.46x** | **155.41 MiB** | 582.05 MiB | **0.27x** |
| Durable | 2 | **176.39 MiB** | 377.94 MiB | **0.47x** | **156.73 MiB** | 588.60 MiB | **0.27x** |
| Durable | 4 | **182.67 MiB** | 390.66 MiB | **0.47x** | **186.80 MiB** | 591.20 MiB | **0.32x** |
| Durable | 8 | **185.44 MiB** | 429.51 MiB | **0.43x** | **184.97 MiB** | 630.07 MiB | **0.29x** |
| Durable | 16 | **215.65 MiB** | 511.22 MiB | **0.42x** | **219.76 MiB** | 711.99 MiB | **0.31x** |
| Durable | 32 | **279.71 MiB** | 662.27 MiB | **0.42x** | **283.59 MiB** | 863.21 MiB | **0.33x** |

### 2.3 Full-Sweep Concurrent Reads, Updates & `ping` Control (`1,000,000` docs, `idx=0, 1, 2`)

| tier | idx | `_id` r16 TreeDB / MongoDB (r32) | `email` r16 TreeDB / MongoDB (r32) | `age` range r16 TreeDB / MongoDB (r32) | `updateOne` w16 TreeDB / MongoDB | `updateOne` w32 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **86,606** / 33,307 (**2.60x**; r32 **81,398**) | — | **104,831** / 24,667 (**4.25x**; r32 **97,906**) | **55,090** / 32,758 (**1.68x**) | **84,773** / 33,038 (**2.57x**) |
| Relaxed | 1 | **88,521** / 33,596 (**2.63x**; r32 **89,900**) | **78,965** / 29,603 (**2.67x**; r32 **80,322**) | **107,948** / 24,411 (**4.42x**; r32 **110,107**) | **55,036** / 32,768 (**1.68x**) | **77,671** / 32,204 (**2.41x**) |
| Relaxed | 2 | **84,460** / 33,207 (**2.54x**; r32 **85,035**) | **64,643** / 28,713 (**2.25x**; r32 **71,836**) | **106,511** / 23,867 (**4.46x**; r32 **110,382**) | **55,742** / 32,022 (**1.74x**) | **77,000** / 31,845 (**2.42x**) |
| Fast | 0 | **88,644** / 30,020 (**2.95x**; r32 **88,751**) | — | **94,472** / 23,612 (**4.00x**; r32 **93,584**) | **71,030** / 30,542 (**2.33x**) | **88,187** / 32,046 (**2.75x**) |
| Fast | 1 | **88,890** / 33,874 (**2.62x**; r32 **89,856**) | **79,822** / 29,931 (**2.67x**; r32 **80,208**) | **107,689** / 24,370 (**4.42x**; r32 **111,826**) | **63,229** / 32,364 (**1.95x**) | **102,102** / 33,593 (**3.04x**) |
| Fast | 2 | **82,527** / 33,558 (**2.46x**; r32 **83,474**) | **80,039** / 30,245 (**2.65x**; r32 **80,442**) | **108,664** / 23,266 (**4.67x**; r32 **110,498**) | **66,845** / 31,356 (**2.13x**) | **103,302** / 32,979 (**3.13x**) |
| Durable | 0 | **85,093** / 33,697 (**2.53x**; r32 **82,152**) | — | **109,493** / 23,808 (**4.60x**; r32 **106,365**) | **4,553** / 1,493 (**3.05x**) | — |
| Durable | 1 | **84,650** / 33,099 (**2.56x**; r32 **89,500**) | **65,977** / 29,390 (**2.24x**; r32 **74,229**) | **107,579** / 24,087 (**4.47x**; r32 **109,432**) | **4,532** / 1,445 (**3.14x**) | — |
| Durable | 2 | **82,595** / 32,294 (**2.56x**; r32 **89,861**) | **79,308** / 29,612 (**2.68x**; r32 **79,394**) | **96,105** / 23,281 (**4.13x**; r32 **108,028**) | **4,502** / 1,341 (**3.36x**) | — |

#### Mongo API No-Op `ping` Control Sweep (`idx=0`, `1..64` Clients)

| tier | c=1 ops/s TreeDB / MongoDB | c=16 ops/s TreeDB / MongoDB | c=64 ops/s TreeDB / MongoDB (Ratio) | c=64 P50 TreeDB / MongoDB | c=64 P95 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed | **29,623** / 16,171 | **232,071** / 62,032 | **274,171** / 78,957 (**3.47x**) | **195 us** / 619 us | **460 us** / 2161 us |
| Fast | **29,916** / 17,649 | **268,867** / 75,475 | **244,978** / 78,593 (**3.12x**) | **201 us** / 653 us | **527 us** / 1975 us |
| Durable | **30,273** / 17,402 | **283,724** / 75,584 | **295,349** / 90,714 (**3.26x**) | **193 us** / 550 us | **420 us** / 1722 us |

---

## 3. Mongo API `0..32` Index Producer Scaling (`106k–250k` adaptive) & `0..2` Reader/Writer Scaling (`250k` docs)

### 3.1 `InsertMany` Producer Scaling (`0..32` Indexes, `106k–250k` Adaptive Docs, `1,000`-Doc Batches, Foreground `docs/sec`)

Under `MAX_INDEX_ENTRIES=3,500,000`, corpus size scales adaptively by index count: `250,000` docs at `idx=0..8`, `205,000` docs at `idx=16`, and `106,000` docs at `idx=32`. **TreeDB wins 119 of 119 foreground cells across all three tiers (`42/42` `relaxed`, `42/42` `fast`, `35/35` `durable`).**

| tier | idx | p=1 TreeDB / MongoDB | p=4 TreeDB / MongoDB | p=8 TreeDB / MongoDB | p=16 TreeDB / MongoDB | p=32 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **463,302** / 206,913 (**2.24x**) | **1,001,690** / 572,801 (**1.75x**) | **1,093,805** / 826,615 (**1.32x**) | **1,096,085** / 832,680 (**1.32x**) | **1,071,114** / 729,152 (**1.47x**) |
| Relaxed | 1 | **392,975** / 121,312 (**3.24x**) | **944,395** / 290,444 (**3.25x**) | **980,856** / 372,458 (**2.63x**) | **958,827** / 347,235 (**2.76x**) | **938,098** / 339,260 (**2.77x**) |
| Relaxed | 2 | **320,930** / 106,576 (**3.01x**) | **801,614** / 239,580 (**3.35x**) | **837,898** / 309,690 (**2.71x**) | **838,763** / 301,022 (**2.79x**) | **798,975** / 281,288 (**2.84x**) |
| Relaxed | 4 | **253,355** / 77,739 (**3.26x**) | **617,429** / 170,410 (**3.62x**) | **687,442** / 217,080 (**3.17x**) | **664,325** / 203,730 (**3.26x**) | **680,060** / 197,421 (**3.44x**) |
| Relaxed | 8 | **189,167** / 47,958 (**3.94x**) | **478,834** / 98,391 (**4.87x**) | **498,400** / 119,769 (**4.16x**) | **494,904** / 110,450 (**4.48x**) | **475,577** / 109,120 (**4.36x**) |
| Relaxed | 16 | **120,181** / 26,519 (**4.53x**) | **289,494** / 53,577 (**5.40x**) | **305,663** / 57,593 (**5.31x**) | **276,970** / 55,690 (**4.97x**) | **283,183** / 55,536 (**5.10x**) |
| Relaxed | 32 | **68,568** / 12,939 (**5.30x**) | **154,271** / 25,059 (**6.16x**) | **175,042** / 27,682 (**6.32x**) | **184,570** / 25,850 (**7.14x**) | **174,514** / 25,357 (**6.88x**) |
| Fast | 0 | **653,949** / 203,874 (**3.21x**) | **1,363,278** / 585,964 (**2.33x**) | **1,474,563** / 808,700 (**1.82x**) | **1,555,856** / 843,750 (**1.84x**) | **1,511,266** / 626,273 (**2.41x**) |
| Fast | 1 | **505,259** / 121,270 (**4.17x**) | **1,027,557** / 296,180 (**3.47x**) | **1,291,334** / 391,575 (**3.30x**) | **1,250,814** / 358,358 (**3.49x**) | **1,266,836** / 322,916 (**3.92x**) |
| Fast | 2 | **417,998** / 104,591 (**4.00x**) | **968,569** / 240,899 (**4.02x**) | **1,118,188** / 313,367 (**3.57x**) | **1,126,664** / 291,422 (**3.87x**) | **1,117,145** / 277,273 (**4.03x**) |
| Fast | 4 | **307,856** / 76,848 (**4.01x**) | **741,864** / 171,033 (**4.34x**) | **886,588** / 217,507 (**4.08x**) | **876,975** / 206,200 (**4.25x**) | **860,616** / 193,328 (**4.45x**) |
| Fast | 8 | **213,110** / 49,989 (**4.26x**) | **547,995** / 101,253 (**5.41x**) | **589,862** / 115,728 (**5.10x**) | **586,492** / 108,964 (**5.38x**) | **586,297** / 108,136 (**5.42x**) |
| Fast | 16 | **129,180** / 25,141 (**5.14x**) | **313,029** / 53,098 (**5.90x**) | **318,559** / 59,113 (**5.39x**) | **341,229** / 55,852 (**6.11x**) | **346,617** / 55,469 (**6.25x**) |
| Fast | 32 | **70,376** / 12,887 (**5.46x**) | **182,327** / 24,990 (**7.30x**) | **200,116** / 27,666 (**7.23x**) | **177,884** / 26,009 (**6.84x**) | **197,263** / 26,424 (**7.47x**) |
| Durable | 0 | **151,562** / 71,302 (**2.13x**) | **415,119** / 207,650 (**2.00x**) | **556,421** / 315,337 (**1.76x**) | **639,225** / 440,474 (**1.45x**) | — |
| Durable | 1 | **141,189** / 57,865 (**2.44x**) | **380,133** / 162,280 (**2.34x**) | **451,013** / 248,250 (**1.82x**) | **657,244** / 308,890 (**2.13x**) | — |
| Durable | 2 | **133,772** / 52,293 (**2.56x**) | **356,372** / 149,676 (**2.38x**) | **485,296** / 208,087 (**2.33x**) | **643,287** / 286,439 (**2.25x**) | — |
| Durable | 4 | **120,073** / 46,476 (**2.58x**) | **312,866** / 124,512 (**2.51x**) | **463,920** / 166,887 (**2.78x**) | **472,156** / 202,286 (**2.33x**) | — |
| Durable | 8 | **104,132** / 33,422 (**3.12x**) | **277,163** / 87,117 (**3.18x**) | **399,746** / 111,324 (**3.59x**) | **404,291** / 111,444 (**3.63x**) | — |
| Durable | 16 | **76,813** / 19,982 (**3.84x**) | **210,014** / 49,179 (**4.27x**) | **249,830** / 57,500 (**4.34x**) | **279,859** / 54,827 (**5.10x**) | — |
| Durable | 32 | **51,804** / 11,542 (**4.49x**) | **143,055** / 24,268 (**5.89x**) | **172,144** / 27,292 (**6.31x**) | **184,618** / 26,335 (**7.01x**) | — |

### 3.2 `Mongo API Reader/Writer Scaling` (`0..2` Indexes, `250k` ~`292 B` Inline Docs)

| tier | idx | peak `_id` read TreeDB / MongoDB `v9.0.8` | peak `updateOne` TreeDB / MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: |
| Relaxed | 0 | **128,867** / 41,361 (**3.12x** at r32) | **74,422** / 32,087 (**2.32x** at w32) |
| Relaxed | 1 | **129,822** / 38,285 (**3.39x** at r16) | **73,995** / 32,564 (**2.27x** at w32) |
| Relaxed | 2 | **133,924** / 38,200 (**3.51x** at r16) | **72,555** / 32,085 (**2.26x** at w32) |
| Fast | 0 | **135,749** / 39,838 (**3.41x** at r32) | **85,729** / 31,419 (**2.73x** at w32) |
| Fast | 1 | **131,451** / 40,887 (**3.21x** at r32) | **84,353** / 32,421 (**2.60x** at w32) |
| Fast | 2 | **136,315** / 41,694 (**3.27x** at r32) | **81,720** / 31,496 (**2.59x** at w32) |
| Durable | 0 | **131,773** / 39,379 (**3.35x** at r32) | **4,315** / 1,296 (**3.33x** at w16) |
| Durable | 1 | **132,432** / 37,231 (**3.56x** at r16) | **4,201** / 1,036 (**4.05x** at w16) |
| Durable | 2 | **132,331** / 41,451 (**3.19x** at r32) | **4,525** / 1,238 (**3.65x** at w16) |

---

## Caveats

- Collection insert numbers in Section 1 use `--tier large` (`1,000,000` docs, batch size `16,000`, `-count 1`) across all three durability tiers and `0..2` secondary indexes.
- Section 2 (`Mongo API Full Sweep`, `1,000,000` docs) and Section 3.1 (`InsertMany Producer Scaling`, adaptive `106,000–250,000` docs: `250k` at `idx=0..8`, `205k` at `idx=16`, `106k` at `idx=32` under `MAX_INDEX_ENTRIES=3,500,000`) use `-doc-extra-index-fields 32` (`~1.0 KB` per doc) so all tested index counts share one identical document shape. All three tiers (`relaxed`, `fast`, `durable`) completed all seven index counts (`0..32`) at `1,000,000` docs.
- Other README benchmark sections (Qdrant 500K, VectorDBBench, YCSB, Collection Read/Lookup, Collection Concurrency, Typed Metadata Mutation, Vector Search Serving, Client-Shape Matrix, Matched-Recall Vector Server, and Indexed Text/Vector/Hybrid) were not re-run in this `deep_bench` pass and retain their existing linked sources.
