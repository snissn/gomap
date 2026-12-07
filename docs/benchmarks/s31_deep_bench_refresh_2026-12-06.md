# Sprint 31 Deep Benchmark Refresh — `1MM` `--tier large` (2026-12-06)

Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs, `250,000` reader/writer scaling docs) deep benchmark refresh on bare-metal `host111` (AMD Ryzen 7 9700X, 8 cores / 16 threads, NVMe ext4, `linux/amd64`, Go `1.26.11`) at `main` commit `2ac34f512` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh validates the complete Sprint 31 Deep-Bench Sweep (`#6391` / `#6396`) across all **4 TreeDB specs** (`bson:driver-command-raw`, `bson:native-wire-tcp`, `json:native-wire-tcp`, `template-v1:native-wire-tcp`) and all **3 durability tiers** (`command_wal_relaxed`, `no_wal_fast`, `command_wal_durable`), including:

- **`#6385` / `#6406`**: Unblocked `TreeDB Native (Template V1)` across `command_wal_durable` (present and green across all `durable` full-workload `idx=0, 1, 2`, `idx=4, 8` load-only, `load_scaling`, and `reader_writer_scaling` charts).
- **`#6392` / `#6398`**: Fixed `driver-command-raw` `Ping` `c=32/64` scaling (sustaining **912k–956k ops/s** at `c=64`, **4.0x–4.4x** MongoDB).
- **`#6393` / `#6442`**: Fixed `no_wal_fast` `template-v1` and `JSON` bulk insert scaling (`json` scaling to **3.76M docs/s** at `idx=0` / **1.68M docs/s** at `idx=1`; `template-v1` scaling to **1.89M docs/s** at `idx=0` / **1.51M docs/s** at `idx=1`).
- **`#6394` / `#6443`**: Fixed `ID Update One` (`w=1..32`) scaling across all 3 durabilities (`relaxed` up to **102.3k**, `fast` up to **113.3k**, `durable` `w=16` up to **6.25k** on the `250k` RW scaling fixture; up to **198.6k** `w32` on the `1MM` full sweep).
- **`#6395`**: Resolved duplicate Reader/Writer Scaling chart labels.
- **`#6489`**: Fixed `template-v1` `TD1T` deduplication & admission accounting on multi-producer `native-wire-tcp` bulk loads.
- **`#6665` (`2ac34f512`)**: Fixed P0 `zstd.ErrWindowSizeExceeded` (`COWZSTDWindowCap` + `ResetContentSize`) on streaming Zstd value-log/leaf-log frames after `#6419` default-on compression.

Persistent self-contained HTML reports for this run:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](deep_report_durable.html)

### Exact Invocation & Wall-Clock Runtime

```sh
for tier in relaxed fast durable; do
  GOWORK=off bash scripts/treedb_benchmark_run_report.sh \
    --tier large --durability-tier "$tier" \
    --mongo-treedb-open-mode standalone \
    --skip-raw --skip-load-modes --skip-collection-profiles \
    --timeout 240m --out "/tmp/gomap_s31_deep_bench_20261206_${tier}"
done
```

| Sprint / Suite | Host / Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 29 (`47ee263df`) | `i5-11400F`, `1,000,000` docs | **34.1 min** | **33.8 min** | **31.5 min** | **99.5 min** |
| Sprint 30 (`5173a14c0`) | `host111` Ryzen 7 9700X, `1,000,000` docs (4 TreeDB specs + Tier 1/2) | **61.0 min** | **57.3 min** | **55.9 min** | **174.2 min** |
| Sprint 31 (`2ac34f512`) | `host111` Ryzen 7 9700X, `1,000,000` docs (4 TreeDB specs incl. durable `template-v1` + Tier 1/2) | **67.5 min** | **54.3 min** | **63.7 min** | **185.5 min** |

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

Measured with `scripts/bench_collections_canonical.sh` (`-docs 1000000 -batch-size 16000 -benchtime 1000000x -count 1`). TreeDB uses `data and index outer leaves in value log` with default-on value-log compression (`#6419`).

### 1.1 Two Secondary Indexes (`idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | online 1-pass B/doc | offline compact / VACUUM B/doc | exhaustive B/doc |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,801,153** | **29.1** | **22.0** | **16.1** | **12.5** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,762,425** | **24.9** | **22.8** | — | — |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **1,646,904** | **35.7** | **29.2** | — | — |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 668,003 | 175.6 | — | 156.4 | — |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 580,046 | 262.2 | — | 231.4 | — |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **1,991,239** | **35.7** | **32.8** | **25.2** | **12.3** |
| Fast (`WAL OFF`) | TreeDB `BSON` | **2,002,002** | **36.5** | **34.2** | — | — |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,469,076** | **53.8** | **47.4** | — | — |
| Fast (`WAL OFF`) | SQLite native columns | 664,011 | 175.6 | — | 156.4 | — |
| Fast (`WAL OFF`) | SQLite JSON | 572,738 | 262.2 | — | 231.4 | — |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **909,918** | **24.4** | **22.0** | **16.1** | **12.5** |
| Durable (`WAL FULL`) | TreeDB `BSON` | **715,308** | **24.6** | **22.8** | — | — |
| Durable (`WAL FULL`) | TreeDB `JSON` | **496,278** | **35.7** | **29.2** | — | — |
| Durable (`WAL FULL`) | SQLite native columns | 273,673 | 175.6 | — | 156.4 | — |
| Durable (`WAL FULL`) | SQLite JSON | 198,689 | 262.2 | — | 231.4 | — |

### 1.2 `0`, `1`, and `2` Secondary-Index Summary (`1,000,000` docs)

| tier | idx | TreeDB `template-v1` docs/s | TreeDB `BSON` docs/s | TreeDB `JSON` docs/s | SQLite native docs/s | SQLite JSON docs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **3,387,534** | 515,198 | 708,717 | 1,117,568 | 1,423,488 |
| Relaxed | 1 | 874,126 | 542,005 | 672,495 | 880,282 | 796,178 |
| Relaxed | 2 | **1,801,153** | **1,762,425** | **1,646,904** | 668,003 | 580,046 |
| Fast | 0 | **7,102,273** | **7,107,321** | **7,704,160** | 1,144,689 | 1,428,571 |
| Fast | 1 | **2,667,378** | **2,746,498** | **2,500,625** | 893,655 | 789,889 |
| Fast | 2 | **1,991,239** | **2,002,002** | **1,469,076** | 664,011 | 572,738 |
| Durable | 0 | **1,903,674** | **2,034,174** | **2,130,379** | 733,138 | 800,641 |
| Durable | 1 | **1,416,631** | **1,541,307** | **1,275,022** | 598,802 | 513,084 |
| Durable | 2 | **909,918** | **715,308** | **496,278** | 273,673 | 198,689 |

- In `fast`, TreeDB reaches **7.10M–7.70M docs/s** at `idx=0` (**6.2x–6.7x** SQLite native), **2.50M–2.75M docs/s** at `idx=1`, and **1.99M–2.00M docs/s** at `idx=2` (`template-v1`/`BSON`).
- In `durable`, TreeDB `template-v1` reaches **1.90M docs/s** (`idx=0`), **1.42M docs/s** (`idx=1`), and **910k docs/s** (`idx=2`, **3.32x** SQLite `WAL FULL` native / **4.58x** SQLite JSON).
- Compacted (`exhaustive`) `template-v1` storage at `idx=2` is **12.3–12.5 B/doc** across all three tiers — **12.5x–12.7x smaller** than SQLite native `VACUUM` (`156.4 B/doc`) and **18.5x–18.8x smaller** than SQLite JSON `VACUUM` (`231.4 B/doc`).

---

## 2. Mongo API Full Sweep & Secondary-Index Scaling (`1,000,000` docs, standalone COW)

Measured via `scripts/mongo_gateway_compare.sh` with `1,000,000` documents, batch size `2,500`, `8` producers, standalone COW open mode, and an identical 32-field (`~1.0 KB` per doc) payload plus the `age_1` range index.

### 2.1 `InsertMany` Foreground Load Throughput (`driver-command-raw` & Native-Wire)

| tier | idx | TreeDB BSON (`driver-command-raw`) | TreeDB BSON (`native-wire`) | TreeDB JSON (`native-wire`) | TreeDB `template-v1` (`native-wire`) | MongoDB `v9.0.8` (`driver-command-raw`) | Raw Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **1,456,474** | **1,573,860** | **803,761** | **798,196** | 711,482 | **2.05x** |
| Relaxed | 1 | **1,305,834** | **1,387,688** | 299,329 | **662,286** | 499,543 | **2.61x** |
| Relaxed | 2 | **1,211,093** | **1,268,826** | 107,176 | 98,935 | 420,926 | **2.88x** |
| Relaxed | 4 | **985,791** | **938,690** | 122,754 | **467,493** | 269,381 | **3.66x** |
| Relaxed | 8 | **739,983** | **703,945** | 120,454 | **196,170** | 180,350 | **4.10x** |
| Relaxed | 16 | **282,675** | **109,446** | 86,987 | 75,571 | 102,252 | **2.76x** |
| Relaxed | 32 | **93,910** | **33,712** | *skipped (`#6697`)* | **40,769** | 33,590 | **2.80x** |
| Fast | 0 | **1,802,165** | **2,013,283** | **1,434,465** | **1,344,817** | 880,905 | **2.05x** |
| Fast | 1 | **1,623,438** | **1,791,441** | **1,260,735** | **1,037,401** | 528,274 | **3.07x** |
| Fast | 2 | **1,488,889** | **1,591,026** | **1,013,912** | **946,579** | 360,573 | **4.13x** |
| Fast | 4 | **1,182,039** | — | — | — | 293,159 | **4.03x** |
| Fast | 8 | **841,037** | — | — | — | 184,827 | **4.55x** |
| Fast | 16 | **373,913** | — | — | — | 102,964 | **3.63x** |
| Fast | 32 | **100,617** | — | *skipped (`#6697`)* | *skipped (`#6697`)* | 38,465 | **2.62x** |
| Durable | 0 | 152,135 | **830,320** | **277,345** | **443,398** | 276,859 | 0.55x (native 3.00x) |
| Durable | 1 | **794,348** | 155,877 | 169,626 | **669,332** | 345,083 | **2.30x** |
| Durable | 2 | **758,910** | 164,693 | **666,324** | 153,757 | 366,322 | **2.07x** |
| Durable | 4 | 139,953 | **674,706** | **519,979** | 124,605 | 274,903 | 0.51x (native 2.45x) |
| Durable | 8 | **604,037** | **570,276** | **169,206** | **363,885** | 121,675 | **4.96x** |
| Durable | 16 | **120,986** | **292,366** | *skipped (`#6697`)* | *skipped (`#6697`)* | 98,156 | **1.23x** |
| Durable | 32 | **70,370** | **107,670** | *skipped (`#6697`)* | *skipped (`#6697`)* | 44,444 | **1.58x** |

### 2.2 Storage Footprint (`1,000,000` docs, Physical `du` after `idx=0, 1, 2` Full Sweep + Maintenance)

| tier | idx | TreeDB `template-v1` | TreeDB `JSON` | TreeDB BSON (`raw`) | MongoDB `v9.0.8` | `template-v1` vs MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 / 1 / 2 | **128.8 / 142.3 / 146.7 MiB** | **128.6 / 146.1 / 155.0 MiB** | 336.9 / 347.7 / 349.7 MiB | 568.5 / 591.1 / 659.3 MiB | **4.2x–4.5x smaller** |
| Fast | 0 / 1 / 2 | **152.0 / 146.1 / 144.0 MiB** | **140.7 / 157.0 / 154.1 MiB** | 366.6 / 363.4 / 359.9 MiB | 587.2 / 603.0 / 593.0 MiB | **3.9x–4.1x smaller** |
| Durable | 0 / 1 / 2 | **107.0 / 97.9 / 105.9 MiB** | **98.7 / 112.8 / 104.6 MiB** | 231.4 / 226.6 / 232.1 MiB | 570.9 / 597.6 / 601.3 MiB | **5.3x–6.1x smaller** |

### 2.3 Concurrent Reads, Updates & Ping (`1,000,000` docs, `idx=0, 1, 2`)

- **Concurrent `_id` `findOne` (`r32`)**: TreeDB `driver-command-raw` hits **215.7k–248.2k ops/s** (**2.94x–3.42x** MongoDB `72.6k–74.1k`); TreeDB native-wire `template-v1` hits **668.3k ops/s** (`relaxed`, **9.10x** MongoDB) and **673.5k ops/s** (`fast`, **9.24x** MongoDB; `durable` `r16` **643.6k**, **9.36x** MongoDB).
- **Concurrent indexed `email` `findOne` (`r32`)**: TreeDB `driver-command-raw` hits **178.8k–188.5k ops/s** (**2.90x–3.08x** MongoDB `60.8k–61.8k`); native-wire BSON hits **326.1k–332.5k ops/s** (**5.36x–5.39x** MongoDB).
- **Concurrent indexed `age` range `limit=10` (`r32`)**: TreeDB `driver-command-raw` hits **237.3k–298.6k ops/s** (**5.48x–7.16x** MongoDB `41.5k–43.3k`); native-wire hits **410.6k–431.2k ops/s** (**9.49x–10.36x** MongoDB).
- **Concurrent `_id` `updateOne` (`1MM` full sweep)**: `relaxed` `w32` hits **131.0k–151.6k ops/s** (**2.25x–2.64x** MongoDB `57.4k–59.1k`); `fast` `w32` hits **144.1k–176.4k ops/s** (`raw`) and **198.6k ops/s** (`template-v1`, **3.31x** MongoDB); `durable` `w16` hits **6,010–6,981 ops/s** (**2.57x–2.90x** MongoDB `w1_j` `2,336–2,773`).
- **Reader/Writer Scaling (`250k` docs, `idx=0, 1, 2`)**:
  - `relaxed` `w=1..32`: strong overall scaling across all 4 TreeDB specs from **25.7k–37.4k** (`w=1`) to **78.2k–102.3k ops/s** (`w=32`, **1.42x–1.90x** MongoDB `53.7k–55.0k`; `driver-command-raw` shows a minor plateau at `w=4 → w=8` before climbing to peak at `w=32`).
  - `fast` `w=1..32`: scales from **29.9k–41.5k** (`w=1`) to **90.5k–113.3k ops/s** (`w=32`, **1.64x–2.11x** MongoDB `53.6k–55.3k`; `driver-command-raw` has a mild `w=4 → w=8` dip from `73.4k–75.3k` to `70.6k–71.4k` before climbing to `113.3k` at `w=32`), strictly faster than `relaxed` at every point.
  - `durable` `w=1..16`: monotonic scaling across all 4 TreeDB specs (including `template-v1`) from **401–559** (`w=1`) to **5,207–6,254 ops/s** (`w=16`, **3.58x–4.22x** MongoDB `w1_j` `1,454–1,593`).
- **Load Scaling (`250k` docs, `p=1..16`, `no_wal_fast`)**: `json` scales **1.60M -> 3.76M** (`idx=0`) and **527k -> 1.68M** (`idx=1`); `bson` scales **895k -> 3.21M** (`idx=0`) and **710k -> 2.62M** (`idx=1`); `template-v1` scales **759k -> 1.89M** (`idx=0`) and **578k -> 1.51M** (`idx=1`) vs. MongoDB `1.60M` (`idx=0`) and `718k` (`idx=1`).
- **No-op `ping` Control (`idx=0`, `c=64`)**: `driver-command-raw` sustains **912.6k–955.9k ops/s** (**3.84x–4.44x** MongoDB `215.5k–239.8k`); `native-wire-tcp` peaks at **1.28M–1.33M ops/s** at `c=16`.

---

## 3. Known Caveats & Tracked Follow-Ups

- **7/105 high-index load-only cells skipped (`#6697`)**: Under `1,000,000`-doc `idx=16` (`durable`) and `idx=32` (`relaxed`/`fast`/`durable`) load-only sweeps (8 concurrent producers × 2,500-doc batches), `json` and `template-v1` on `native-wire-tcp` hit `code 16: resource exhausted` (`relaxed` 34/35 passed including `template-v1` `idx=32`; `fast` 33/35 passed; `durable` 31/35 passed). All 45 full-workload `idx=0, 1, 2` cells, all `idx=4, 8` load-only cells, all `load_scaling` cells, and all `reader_writer_scaling` cells passed 100%. Tracked in [#6697](https://github.com/snissn/gomap/issues/6697).
- **`native-wire-tcp` `Ping c=32/64` >16-core contention & `relaxed` `load_scaling` variance (`#6698`)**: `native-wire-tcp` `Ping` drops from ~1.3M at `c=16` to ~205k–282k at `c=32/64` (while `driver-command-raw` stays at 912k–956k), and `relaxed` `json`/`template-v1` `load_scaling` shows periodic Command WAL / checkpoint variance at `p=1, 8, 16`. Tracked in [#6698](https://github.com/snissn/gomap/issues/6698).
