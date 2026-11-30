# Sprint 27 Deep Benchmark Refresh — `1MM` `--tier large` (2026-11-29)

Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs) deep benchmark refresh on `mikers-B560-DS3H-AC-Y1` (Intel Core i5-11400F, 12 threads, `linux/amd64`) at `main` commit `afe7e3dfb` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh captures the combined Sprint 25–27 optimization passes, culminating in the four Sprint 27 PRs:

- **`#5984` (`658b2bf2a`)**: Fast concurrency-1 Zstd `DecodeAll` path with deterministic SAME receipt accounting in `COWBoundedDecoder`, lock-free COW `dictCodecsSnap` snapshot, and `512 MiB` / `64`-segment sealed mmap default (`+44%` to `+602%` post-checkpoint reads and updates across all three tiers).
- **`#5985` (`dede29ef7`)**: Contiguous `rawScratch` + `EncodeAll` for moderate (`<= 64 KiB`) grouped dictionary frames in `FramePreparer`.
- **`#5986` (`afe7e3dfb`)**: Unified backend `maintenanceReachabilityScan` (`CollectRetainedValueLogLiveIDs`) for retained value-log pruning at `Checkpoint()`, plus `PruneMissingRetainedValueLogs` eliminating the redundant post-`ValueLogGC` full scan (`+59%` to `+139%` settled `Checkpoint()` throughput at `idx=4, 8` and up to `+85%` at `idx=16`).
- **`#5987` (`551461a0b`)**: Scale bulk preimage concurrency slot bound by total doc + secondary-index entry work (`docCount * (1 + secondaryIndexCount)`), lifting `p=16/32` high-index (`idx=8, 16, 32`) producer scaling by `+14%` to `+66%`.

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
    --timeout 240m --out "/tmp/gomap_deep_bench_s27_${tier}"
done
```

| Sprint / Suite | Primary Doc Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 24 (`65cd99f1d`) | `100,000` docs (`--tier default`) | — | — | — | **75.14 min** |
| Sprint 25 (`1278e8ef3`) | `1,000,000` docs (`--tier large`) | — | — | — | **103.0 min** |
| Sprint 27 (`afe7e3dfb`) | `1,000,000` docs (`--tier large`) | **36.6 min** (`2,196s`) | **34.6 min** (`2,075s`) | **32.6 min** (`1,954s`) | **103.8 min** (`6,225s`) |

Expanding the primary corpus **10x** (from `100,000` to `1,000,000` documents) with per-phase time budgets (`PHASE_MAX_DURATION=3s`, `PHASE_HARD_MAX_DURATION=15s`) increased total 3-tier wall-clock runtime by only **1.38x** (`75.14m -> 103.8m`).

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

Measured with `scripts/bench_collections_canonical.sh` (`-docs 1000000 -batch-size 16000 -benchtime 1000000x -count 1`). TreeDB uses `data and index outer leaves in value log`.

### 1.1 Two Secondary Indexes (`idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | online 1-pass B/doc | offline compact / VACUUM B/doc | exhaustive B/doc |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,267,106** | **43.0** | **38.1** | **16.3** | **12.1** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,206,127** | **49.4** | **40.8** | — | — |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **963,391** | **62.3** | **55.0** | — | — |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 344,471 | 175.6 | — | 156.4 | — |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 300,300 | 262.2 | — | 231.4 | — |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **1,476,669** | **38.8** | **33.9** | **12.1** | **12.1** |
| Fast (`WAL OFF`) | TreeDB `BSON` | **1,398,406** | **45.2** | **36.6** | — | — |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,040,258** | **62.2** | **50.8** | — | — |
| Fast (`WAL OFF`) | SQLite native columns | 332,779 | 175.6 | — | 156.4 | — |
| Fast (`WAL OFF`) | SQLite JSON | 275,103 | 262.2 | — | 231.4 | — |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **649,351** | **47.2** | **38.1** | **16.3** | **12.1** |
| Durable (`WAL FULL`) | TreeDB `BSON` | **583,090** | **45.3** | **40.8** | — | — |
| Durable (`WAL FULL`) | TreeDB `JSON` | **482,393** | **62.3** | **55.0** | — | — |
| Durable (`WAL FULL`) | SQLite native columns | 282,087 | 175.6 | — | 156.4 | — |
| Durable (`WAL FULL`) | SQLite JSON | 239,006 | 262.2 | — | 231.4 | — |

### 1.2 `0`, `1`, and `2` Secondary-Index Summary (`1,000,000` docs)

| tier | idx | TreeDB `template-v1` docs/s | TreeDB `BSON` docs/s | TreeDB `JSON` docs/s | SQLite native docs/s | SQLite JSON docs/s | TreeDB `template-v1` post-insert / offline / exhaustive B/doc |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | 2,506,894 | 2,237,637 | 2,323,960 | 569,801 | 668,896 | 24.8 / 21.6 / 7.6 |
| Relaxed | 1 | 1,545,834 | 1,469,292 | 1,226,091 | 497,018 | 414,938 | 31.4 / 28.8 / 10.0 |
| Relaxed | 2 | 1,267,106 | 1,206,127 | 963,391 | 344,471 | 300,300 | 43.0 / 16.3 / 12.1 |
| Fast | 0 | 5,115,090 | 4,752,852 | 4,688,233 | 637,349 | 718,907 | 20.5 / 20.6 / 7.6 |
| Fast | 1 | 1,760,873 | 1,671,682 | 1,379,120 | 489,956 | 428,082 | 27.2 / 24.6 / 10.0 |
| Fast | 2 | 1,476,669 | 1,398,406 | 1,040,258 | 332,779 | 275,103 | 38.8 / 12.1 / 12.1 |
| Durable | 0 | 846,024 | 729,927 | 676,133 | 439,560 | 483,092 | 24.8 / 21.6 / 7.6 |
| Durable | 1 | 802,568 | 747,384 | 632,111 | 359,195 | 328,407 | 31.4 / 28.8 / 10.0 |
| Durable | 2 | 649,351 | 583,090 | 482,393 | 282,087 | 239,006 | 47.2 / 16.3 / 12.1 |

- At `1,000,000` docs (`idx=0`), TreeDB `template-v1` reaches **5,115,090 docs/s** in `fast` (**8.03x** SQLite native / **7.12x** SQLite JSON), **2,506,894 docs/s** in `relaxed` (**4.40x** SQLite native / **3.75x** SQLite JSON), and **846,024 docs/s** in `durable` (**1.92x** SQLite native / **1.75x** SQLite JSON).
- At `idx=2`, TreeDB `template-v1` reaches **1,267,106 docs/s** in `relaxed` (**3.68x** SQLite native / **4.22x** SQLite JSON), **1,476,669 docs/s** in `fast` (**4.44x** SQLite native / **5.37x** SQLite JSON), and **649,351 docs/s** in `durable` (**2.30x** SQLite native / **2.72x** SQLite JSON).
- Compacted (`exhaustive`) `template-v1` footprint is **7.6 B/doc** (`idx=0`), **10.0 B/doc** (`idx=1`), and **12.1 B/doc** (`idx=2`) across all three tiers — **16.8x–20.1x smaller** than SQLite JSON `VACUUM` (`128.1–231.4 B/doc`) and **11.7x–13.3x smaller** than SQLite native `VACUUM` (`89.1–156.4 B/doc`).

---

## 2. Mongo API Full Sweep & Secondary-Index Scaling (`1,000,000` docs, standalone COW)

Measured via `scripts/mongo_gateway_compare.sh` with `1,000,000` BSON documents, batch size `2,500`, `8` producers, `driver-command-raw` on both engines, and an identical 32-field (`~1.0 KB` per doc) payload plus the `age_1` range index. `fast` completed all seven index counts (`0, 1, 2, 4, 8, 16, 32`); `relaxed` and `durable` report `0, 1, 2, 4, 8, 16` (`idx=32` at `1MM` exceeded the `300s` per-cell timeout; `idx=32` is covered across all three tiers in the `106k–250k` adaptive producer scaling sweep in Section 3.1).

### 2.1 `InsertMany` Load Throughput (Symmetric Foreground & Settled)

| tier | idx | Foreground TreeDB / MongoDB `v9.0.8` | Fg Ratio | Settled TreeDB / MongoDB `v9.0.8` | Settled Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | 376,066 / 484,405 | 0.78x | 340,604 / 349,288 | 0.98x |
| Relaxed | 1 | **368,985** / 254,542 | **1.45x** | **299,290** / 217,827 | **1.37x** |
| Relaxed | 2 | **361,599** / 231,197 | **1.56x** | **277,705** / 187,602 | **1.48x** |
| Relaxed | 4 | **315,359** / 147,956 | **2.13x** | **188,627** / 130,007 | **1.45x** |
| Relaxed | 8 | **211,732** / 94,967 | **2.23x** | **102,262** / 85,230 | **1.20x** |
| Relaxed | 16 | **105,483** / 53,311 | **1.98x** | 42,976 / 48,829 | 0.88x |
| Fast | 0 | **711,103** / 493,254 | **1.44x** | **548,741** / 346,868 | **1.58x** |
| Fast | 1 | **480,875** / 281,390 | **1.71x** | **442,304** / 230,991 | **1.91x** |
| Fast | 2 | **379,616** / 221,533 | **1.71x** | **334,804** / 185,338 | **1.81x** |
| Fast | 4 | **380,474** / 159,931 | **2.38x** | **228,367** / 140,021 | **1.63x** |
| Fast | 8 | **235,899** / 100,428 | **2.35x** | **109,041** / 89,078 | **1.22x** |
| Fast | 16 | **117,973** / 51,233 | **2.30x** | **58,763** / 46,138 | **1.27x** |
| Fast | 32 | **50,404** / 19,604 | **2.57x** | **19,124** / 17,747 | **1.08x** |
| Durable | 0 | 346,208 / 380,733 | 0.91x | **317,100** / 272,716 | **1.16x** |
| Durable | 1 | 238,175 / 244,904 | 0.97x | **216,562** / 206,593 | **1.05x** |
| Durable | 2 | **331,395** / 219,054 | **1.51x** | **277,992** / 175,540 | **1.58x** |
| Durable | 4 | **311,322** / 158,753 | **1.96x** | **181,837** / 138,187 | **1.32x** |
| Durable | 8 | **214,127** / 93,072 | **2.30x** | **118,740** / 83,837 | **1.42x** |
| Durable | 16 | **102,161** / 52,130 | **1.96x** | 41,638 / 47,874 | 0.87x |

### 2.2 Storage Footprint vs. Secondary Indexes (`1,000,000` docs, Data+Index & Physical `du`)

Both data+index allocated storage (`TreeDB Data+index` vs. MongoDB `dbStats.totalSize`, which reports allocated document and index space including free space) and physical directory `du` are reported side-by-side:

| tier | idx | TreeDB Data+Index | MongoDB `dbStats.totalSize` | Allocated Ratio | TreeDB Physical `du` | MongoDB Physical `du` | Physical Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **170.19 MiB** | 345.43 MiB | **0.49x** | **176.68 MiB** | 611.44 MiB | **0.29x** |
| Relaxed | 1 | **215.13 MiB** | 367.34 MiB | **0.59x** | **186.91 MiB** | 620.72 MiB | **0.30x** |
| Relaxed | 2 | **183.78 MiB** | 377.18 MiB | **0.49x** | **196.59 MiB** | 595.68 MiB | **0.33x** |
| Relaxed | 4 | **180.03 MiB** | 401.17 MiB | **0.45x** | **178.79 MiB** | 601.67 MiB | **0.30x** |
| Relaxed | 8 | **196.05 MiB** | 434.96 MiB | **0.45x** | **196.15 MiB** | 635.56 MiB | **0.31x** |
| Relaxed | 16 | **219.28 MiB** | 506.18 MiB | **0.43x** | **219.39 MiB** | 706.80 MiB | **0.31x** |
| Fast | 0 | **161.61 MiB** | 345.69 MiB | **0.47x** | **180.05 MiB** | 593.43 MiB | **0.30x** |
| Fast | 1 | **172.67 MiB** | 371.85 MiB | **0.46x** | **187.96 MiB** | 618.62 MiB | **0.30x** |
| Fast | 2 | **199.13 MiB** | 382.41 MiB | **0.52x** | **251.32 MiB** | 674.43 MiB | **0.37x** |
| Fast | 4 | **183.49 MiB** | 385.77 MiB | **0.48x** | **181.89 MiB** | 586.29 MiB | **0.31x** |
| Fast | 8 | **191.69 MiB** | 432.52 MiB | **0.44x** | **191.78 MiB** | 633.11 MiB | **0.30x** |
| Fast | 16 | **337.88 MiB** | 512.09 MiB | **0.66x** | **338.04 MiB** | 712.84 MiB | **0.47x** |
| Fast | 32 | **497.79 MiB** | 892.80 MiB | **0.56x** | **497.55 MiB** | 1093.57 MiB | **0.45x** |
| Durable | 0 | **161.30 MiB** | 349.10 MiB | **0.46x** | **150.26 MiB** | 554.96 MiB | **0.27x** |
| Durable | 1 | **201.74 MiB** | 378.22 MiB | **0.53x** | **152.93 MiB** | 581.30 MiB | **0.26x** |
| Durable | 2 | **192.18 MiB** | 377.21 MiB | **0.51x** | **154.41 MiB** | 586.16 MiB | **0.26x** |
| Durable | 4 | **184.37 MiB** | 395.07 MiB | **0.47x** | **189.78 MiB** | 595.60 MiB | **0.32x** |
| Durable | 8 | **226.60 MiB** | 429.42 MiB | **0.53x** | **207.64 MiB** | 629.98 MiB | **0.33x** |
| Durable | 16 | **244.52 MiB** | 500.53 MiB | **0.49x** | **248.61 MiB** | 701.22 MiB | **0.35x** |

### 2.3 Full-Sweep Concurrent Reads, Updates & `ping` Control (`1,000,000` docs, `idx=0, 1, 2`)

| tier | idx | `_id` r16 TreeDB / MongoDB (r32) | `email` r16 TreeDB / MongoDB (r32) | `age` range r16 TreeDB / MongoDB (r32) | `updateOne` w16 TreeDB / MongoDB | `updateOne` w32 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **60,975** / 28,323 (**2.15x**; r32 **63,789**) | — | **95,610** / 19,499 (**4.90x**; r32 **92,337**) | **49,772** / 23,280 (**2.14x**) | **61,719** / 28,507 (**2.17x**) |
| Relaxed | 1 | **51,081** / 30,231 (**1.69x**; r32 **53,789**) | **56,016** / 26,839 (**2.09x**; r32 **59,443**) | **77,664** / 20,340 (**3.82x**; r32 **87,173**) | **46,513** / 24,831 (**1.87x**) | **61,053** / 24,588 (**2.48x**) |
| Relaxed | 2 | **59,518** / 30,130 (**1.98x**; r32 **50,823**) | **53,305** / 23,501 (**2.27x**; r32 **50,080**) | **82,950** / 19,874 (**4.17x**; r32 **80,543**) | **51,303** / 26,819 (**1.91x**) | **62,252** / 24,948 (**2.50x**) |
| Fast | 0 | **61,380** / 26,408 (**2.32x**; r32 **39,068**) | — | **97,523** / 19,699 (**4.95x**; r32 **99,984**) | **57,975** / 28,327 (**2.05x**) | **78,056** / 27,133 (**2.88x**) |
| Fast | 1 | **59,173** / 29,806 (**1.99x**; r32 **61,146**) | **54,116** / 22,434 (**2.41x**; r32 **49,483**) | **88,259** / 20,396 (**4.33x**; r32 **83,081**) | **52,893** / 25,831 (**2.05x**) | **65,053** / 24,867 (**2.62x**) |
| Fast | 2 | **54,709** / 28,177 (**1.94x**; r32 **53,635**) | **48,849** / 24,257 (**2.01x**; r32 **50,051**) | **80,670** / 19,242 (**4.19x**; r32 **82,581**) | **57,746** / 25,948 (**2.23x**) | **67,882** / 28,296 (**2.40x**) |
| Durable | 0 | **69,803** / 32,760 (**2.13x**; r32 **69,569**) | — | **95,894** / 19,201 (**4.99x**; r32 **92,992**) | **4,637** / 1,463 (**3.17x**) | — |
| Durable | 1 | **61,948** / 30,080 (**2.06x**; r32 **57,593**) | **49,525** / 25,335 (**1.95x**; r32 **53,513**) | **89,129** / 20,381 (**4.37x**; r32 **88,216**) | **4,644** / 1,266 (**3.67x**) | — |
| Durable | 2 | **61,074** / 29,783 (**2.05x**; r32 **58,088**) | **50,672** / 23,274 (**2.18x**; r32 **51,559**) | **70,208** / 20,588 (**3.41x**; r32 **75,607**) | **4,578** / 1,292 (**3.54x**) | — |

#### Mongo API No-Op `ping` Control Sweep (`idx=0`, `1..64` Clients)

| tier | c=1 ops/s TreeDB / MongoDB | c=16 ops/s TreeDB / MongoDB | c=64 ops/s TreeDB / MongoDB (Ratio) | c=64 P50 TreeDB / MongoDB | c=64 P95 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed | **28,606** / 17,662 | **194,390** / 68,185 | **228,693** / 93,611 (**2.44x**) | **208 us** / 551 us | **600 us** / 1,596 us |
| Fast | **27,414** / 16,511 | **264,271** / 70,868 | **272,549** / 85,986 (**3.17x**) | **203 us** / 598 us | **462 us** / 1,718 us |
| Durable | **29,090** / 16,481 | **253,371** / 71,197 | **266,556** / 84,961 (**3.14x**) | **204 us** / 570 us | **501 us** / 1,991 us |

---

## 3. Mongo API `0..32` Index Producer Scaling (`106k–250k` adaptive) & `0..2` Reader/Writer Scaling (`250k` docs)

### 3.1 `InsertMany` Producer Scaling (`0..32` Indexes, `106k–250k` Adaptive Docs, `1,000`-Doc Batches, Foreground `docs/sec`)

Under `MAX_INDEX_ENTRIES=3,500,000`, corpus size scales adaptively by index count: `250,000` docs at `idx=0..8`, `205,000` docs at `idx=16`, and `106,000` docs at `idx=32`.

| tier | idx | p=1 TreeDB / MongoDB | p=4 TreeDB / MongoDB | p=8 TreeDB / MongoDB | p=16 TreeDB / MongoDB | p=32 TreeDB / MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **430,663** / 207,217 (**2.08x**) | **1,011,627** / 527,415 (**1.92x**) | **1,102,241** / 810,292 (**1.36x**) | **959,923** / 791,764 (**1.21x**) | **960,250** / 693,963 (**1.38x**) |
| Relaxed | 1 | **348,394** / 118,861 (**2.93x**) | **809,660** / 279,934 (**2.89x**) | **875,600** / 386,993 (**2.26x**) | **780,495** / 360,424 (**2.17x**) | **814,103** / 331,308 (**2.46x**) |
| Relaxed | 2 | **323,231** / 105,416 (**3.07x**) | **702,454** / 231,146 (**3.04x**) | **749,752** / 307,667 (**2.44x**) | **759,868** / 288,250 (**2.64x**) | **772,927** / 267,181 (**2.89x**) |
| Relaxed | 4 | **245,680** / 79,037 (**3.11x**) | **572,079** / 169,447 (**3.38x**) | **602,242** / 217,019 (**2.78x**) | **519,894** / 202,320 (**2.57x**) | **606,473** / 192,036 (**3.16x**) |
| Relaxed | 8 | **192,173** / 47,885 (**4.01x**) | **456,134** / 100,207 (**4.55x**) | **475,554** / 119,680 (**3.97x**) | **451,583** / 113,305 (**3.99x**) | **446,372** / 109,501 (**4.08x**) |
| Relaxed | 16 | **86,534** / 26,686 (**3.24x**) | **123,932** / 51,602 (**2.40x**) | **144,198** / 59,738 (**2.41x**) | **147,767** / 56,899 (**2.60x**) | **148,398** / 56,804 (**2.61x**) |
| Relaxed | 32 | **50,863** / 13,138 (**3.87x**) | **75,528** / 25,062 (**3.01x**) | **66,598** / 27,419 (**2.43x**) | **78,453** / 25,470 (**3.08x**) | **79,439** / 21,324 (**3.73x**) |
| Fast | 0 | **515,612** / 200,820 (**2.57x**) | **1,201,929** / 566,289 (**2.12x**) | **1,385,903** / 762,958 (**1.82x**) | **1,493,659** / 850,346 (**1.76x**) | **1,457,630** / 697,746 (**2.09x**) |
| Fast | 1 | **449,629** / 119,853 (**3.75x**) | **1,081,132** / 289,081 (**3.74x**) | **1,213,801** / 368,468 (**3.29x**) | **1,214,935** / 343,346 (**3.54x**) | **1,222,564** / 331,294 (**3.69x**) |
| Fast | 2 | **367,839** / 104,416 (**3.52x**) | **909,020** / 243,134 (**3.74x**) | **1,030,163** / 322,094 (**3.20x**) | **1,049,544** / 302,627 (**3.47x**) | **908,562** / 283,689 (**3.20x**) |
| Fast | 4 | **277,713** / 80,775 (**3.44x**) | **704,423** / 170,415 (**4.13x**) | **838,099** / 212,887 (**3.94x**) | **802,737** / 201,372 (**3.99x**) | **800,824** / 200,930 (**3.99x**) |
| Fast | 8 | **202,120** / 48,218 (**4.19x**) | **513,962** / 98,412 (**5.22x**) | **523,530** / 117,792 (**4.44x**) | **506,456** / 109,244 (**4.64x**) | **553,128** / 110,254 (**5.02x**) |
| Fast | 16 | **94,095** / 25,278 (**3.72x**) | **168,911** / 52,114 (**3.24x**) | **156,202** / 58,561 (**2.67x**) | **164,033** / 55,865 (**2.94x**) | **161,279** / 54,830 (**2.94x**) |
| Fast | 32 | **50,704** / 13,038 (**3.89x**) | **78,946** / 24,613 (**3.21x**) | **91,804** / 26,849 (**3.42x**) | **88,384** / 26,700 (**3.31x**) | **110,931** / 26,217 (**4.23x**) |
| Durable | 0 | **146,240** / 70,735 (**2.07x**) | **253,874** / 199,449 (**1.27x**) | 188,569 / 380,101 (0.50x) | 155,458 / 446,804 (0.35x) | — |
| Durable | 1 | **140,302** / 57,234 (**2.45x**) | **301,059** / 161,435 (**1.86x**) | **350,935** / 254,818 (**1.38x**) | **431,711** / 306,303 (**1.41x**) | — |
| Durable | 2 | **100,904** / 44,012 (**2.29x**) | **252,920** / 146,431 (**1.73x**) | **363,627** / 214,877 (**1.69x**) | **393,898** / 259,115 (**1.52x**) | — |
| Durable | 4 | **110,038** / 41,091 (**2.68x**) | **284,239** / 123,356 (**2.30x**) | **308,980** / 167,585 (**1.84x**) | **362,034** / 200,937 (**1.80x**) | — |
| Durable | 8 | **92,831** / 29,636 (**3.13x**) | **194,910** / 83,575 (**2.33x**) | **308,331** / 112,912 (**2.73x**) | **310,200** / 109,478 (**2.83x**) | — |
| Durable | 16 | **61,114** / 18,131 (**3.37x**) | **98,932** / 49,471 (**2.00x**) | **138,839** / 58,212 (**2.39x**) | **151,149** / 54,016 (**2.80x**) | — |
| Durable | 32 | **42,795** / 10,241 (**4.18x**) | **83,444** / 24,620 (**3.39x**) | **84,354** / 27,445 (**3.07x**) | **86,568** / 26,287 (**3.29x**) | — |

### 3.2 `Mongo API Reader/Writer Scaling` (`0..2` Indexes, `250k` ~`292 B` Inline Docs)

| tier | idx | peak `_id` read TreeDB / MongoDB `v9.0.8` | peak `updateOne` TreeDB / MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: |
| Relaxed | 0 | **97,797** / 31,254 (**3.13x** at r16) | **56,852** / 28,311 (**2.01x** at w32) |
| Relaxed | 1 | **90,176** / 34,624 (**2.60x** at r32) | **57,653** / 26,191 (**2.20x** at w32) |
| Relaxed | 2 | **116,328** / 38,249 (**3.04x** at r32) | **71,339** / 30,099 (**2.37x** at w32) |
| Fast | 0 | **117,671** / 34,949 (**3.37x** at r16) | **78,923** / 26,331 (**3.00x** at w32) |
| Fast | 1 | **103,837** / 35,308 (**2.94x** at r32) | **80,048** / 27,322 (**2.93x** at w32) |
| Fast | 2 | **114,730** / 37,583 (**3.05x** at r32) | **84,855** / 31,022 (**2.74x** at w32) |
| Durable | 0 | **115,085** / 36,604 (**3.14x** at r16) | **4,401** / 1,046 (**4.21x** at w16) |
| Durable | 1 | **113,651** / 35,814 (**3.17x** at r16) | **3,649** / 1,292 (**2.82x** at w16) |
| Durable | 2 | **113,722** / 39,559 (**2.87x** at r32) | **4,438** / 1,082 (**4.10x** at w16) |

---

## Caveats

- Collection insert numbers in Section 1 use `--tier large` (`1,000,000` docs, batch size `16,000`, `-count 1`) across all three durability tiers and `0..2` secondary indexes.
- Section 2 (`Mongo API Full Sweep`, `1,000,000` docs) and Section 3.1 (`InsertMany Producer Scaling`, adaptive `106,000–250,000` docs: `250k` at `idx=0..8`, `205k` at `idx=16`, `106k` at `idx=32` under `MAX_INDEX_ENTRIES=3,500,000`) use `-doc-extra-index-fields 32` (`~1.0 KB` per doc) so all tested index counts share one identical document shape. `fast` completed all seven index counts (`0..32`) at `1,000,000` docs; `relaxed` and `durable` report `0..16` at `1,000,000` docs and `0..32` in the adaptive producer scaling sweep (`p=1..32` for `relaxed`/`fast`, `p=1..16` for `durable`).
- Other README benchmark sections (Qdrant 500K, VectorDBBench, YCSB, Collection Read/Lookup, Collection Concurrency, Typed Metadata Mutation, Vector Search Serving, Client-Shape Matrix, Matched-Recall Vector Server, and Indexed Text/Vector/Hybrid) were not re-run in this `deep_bench` pass and retain their existing linked sources.
