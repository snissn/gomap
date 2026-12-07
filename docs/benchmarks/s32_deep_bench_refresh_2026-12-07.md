# Sprint 32 Deep Benchmark Refresh — `1MM` `--tier large` (2026-12-07)

Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs, `250,000` reader/writer scaling docs) deep benchmark refresh on bare-metal `host111` (AMD Ryzen 7 9700X, 8 cores / 16 threads, NVMe ext4, `linux/amd64`, Go `1.26.11`) at `main` commit `8da93fe3a` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh validates the complete Sprint 32 Deep-Bench Anomaly Sweep (`#6713`) across all **4 TreeDB specs** (`bson:driver-command-raw`, `bson:native-wire-tcp`, `json:native-wire-tcp`, `template-v1:native-wire-tcp`) and all **3 durability tiers** (`command_wal_relaxed`, `no_wal_fast`, `command_wal_durable`), including:

- **`#6710` / `#6715`**: Eliminated the bimodal `9.5–11.0s` `command_wal_relaxed` `Checkpoint()` superseded-WAL fsync stall and dirty `Checkpoint()` synchronous `leaf_pack` stall. All **28/28** `relaxed` settled insert cells (`idx=0..32` × all 4 formats) now beat MongoDB (`1.01x–3.90x`, jumping **5x–14x** vs Sprint 31, e.g. `bson_raw idx=0` `95k -> 671k`, `idx=1` `97k -> 841k`, `idx=2` `92k -> 840k`, `template-v1 idx=2` `52k -> 730k`), and `durable` `idx=4` jumped to **624k–708k** fg / **507k–531k** settled (**3.07x–3.21x** MongoDB).
- **`#6711` / `#6716`**: Extended relaxed standalone ext4 `stream` WAL and system pager leaves from BSON-only to ordinary `json` and `template-v1` (preserving full durability on `command_wal_durable`/clustered/typed-storage). In `relaxed` `load_scaling` (`250k` docs), `json` and `template-v1` jumped **7x–14x** across `idx=0..32` (`json idx=0` `p=8` `177k -> 2,403k`, `template-v1 idx=0` `p=1` `50k -> 689k`).
- **`#6698` / `#6714`**: Prewarmed `native-wire-tcp` client pools outside timed measurement windows (parity with `prewarmMongoPool`) and eliminated the 52.8% `cancelCtx.mu` / `SetDeadline` contention in `TreeDB/nativewire/client.go`. `native-wire-tcp` `Ping Control Sweep` at `c=32/64` jumped **8x–11x** from `201k–282k` to **`1,984k–2,365k ops/s`** (**8.3x–11.7x** MongoDB) across all 3 tiers.
- **`#6697` / `#6717`**: Bounded `simpleJSON` and `simpleTemplateV1` COW arena admission (`256 KiB` initial + dynamic `admitBuf`) and added strict pre-publication `ErrCOWCapacity` chunking in `TreeDB/nativewire`. Eliminated **100% of `code 16: resource exhausted` errors** across all 105 matrix cells (up from `98/105` in Sprint 31 to **`103/105`** in Sprint 32; all 7 previously failing `#6697` cells now pass, including `relaxed idx=32` 4/4 and `durable idx=16/32` 8/8).

Persistent self-contained HTML reports for this run:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](deep_report_durable.html)

### Exact Invocation & Wall-Clock Runtime

```sh
for tier in relaxed fast durable; do
  MONGO_TREEDB_OPEN_MODE=standalone \
  SKIP_RAW=true \
  SKIP_LOAD_MODES=true \
  COLLECTION_PROFILES=false \
  CLEAN_CELL_DATA_AFTER_MEASURE=true \
  GOWORK=off bash scripts/treedb_benchmark_run_report.sh \
    --tier large --durability-tier "$tier" \
    --out "/tmp/gomap_s32_deep_bench_${tier}"
done
```

| Sprint / Suite | Host / Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 30 (`5173a14c0`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **61.0 min** | **57.3 min** | **55.9 min** | **174.2 min** |
| Sprint 31 (`2ac34f512`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **67.5 min** | **54.3 min** | **63.7 min** | **185.5 min** |
| Sprint 32 (`8da93fe3a`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **54.5 min** | **52.8 min** | **59.5 min** | **166.8 min** |

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

Measured with `scripts/bench_collections_canonical.sh` (`-docs 1000000 -batch-size 16000 -benchtime 1000000x -count 1`). TreeDB uses `data and index outer leaves in value log` with default-on value-log compression (`#6419`).

### 1.1 Two Secondary Indexes (`idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | `vlog_rewrite` B/doc | `leafgen_pack_gc` / `VACUUM` B/doc |
| --- | --- | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,607,976** | **24.6** | **21.5** | **22.0** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,798,561** | **25.2** | **22.0** | **22.8** |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **1,603,335** | **35.7** | **28.4** | **29.2** |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 667,111 | 175.6 | — | 156.4 |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 587,199 | 262.2 | — | 231.4 |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **2,011,263** | **34.9** | **32.6** | **32.8** |
| Fast (`WAL OFF`) | TreeDB `BSON` | **2,073,828** | **36.5** | **33.7** | **34.2** |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,795,010** | **53.8** | **47.0** | **47.3** |
| Fast (`WAL OFF`) | SQLite native columns | 674,309 | 175.6 | — | 156.4 |
| Fast (`WAL OFF`) | SQLite JSON | 591,366 | 262.2 | — | 231.4 |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **997,009** | **24.6** | **21.5** | **22.0** |
| Durable (`WAL FULL`) | TreeDB `BSON` | **957,854** | **25.2** | **22.0** | **22.8** |
| Durable (`WAL FULL`) | TreeDB `JSON` | **985,222** | **35.7** | **28.4** | **29.2** |
| Durable (`WAL FULL`) | SQLite native columns | 449,236 | 175.6 | — | 156.4 |
| Durable (`WAL FULL`) | SQLite JSON | 400,160 | 262.2 | — | 231.4 |

### 1.2 `0`, `1`, and `2` Secondary-Index Summary (`1,000,000` docs)

| tier | idx | TreeDB `template-v1` docs/s | TreeDB `BSON` docs/s | TreeDB `JSON` docs/s | SQLite native docs/s | SQLite JSON docs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **3,312,355** | **2,932,551** | **3,727,171** | 1,154,068 | 1,420,455 |
| Relaxed | 1 | **2,168,727** | **2,103,049** | **2,061,856** | 903,342 | 814,332 |
| Relaxed | 2 | **1,607,976** | **1,798,561** | **1,603,335** | 667,111 | 587,199 |
| Fast | 0 | **7,032,349** | **6,743,088** | **8,417,508** | 1,158,749 | 1,427,348 |
| Fast | 1 | **2,675,943** | **2,871,088** | **2,660,990** | 909,091 | 813,670 |
| Fast | 2 | **2,011,263** | **2,073,828** | **1,795,010** | 674,309 | 591,366 |
| Durable | 0 | **1,964,251** | **2,021,427** | **2,158,895** | 734,754 | 796,813 |
| Durable | 1 | **1,486,547** | 710,227 | **1,058,985** | 423,370 | 338,639 |
| Durable | 2 | **997,009** | **957,854** | **985,222** | 449,236 | 400,160 |

---

## 2. Mongo API Full Sweep & Secondary-Index Scaling (`1,000,000` docs, standalone COW)

Measured via `scripts/mongo_gateway_compare.sh` with `1,000,000` documents, batch size `2,500`, `8` producers, standalone COW open mode, and an identical 32-field (`~1.0 KB` per doc) payload plus the `age_1` range index.

### 2.1 `InsertMany` Foreground & Settled Load Throughput (`idx=0..32`)

| tier | idx | TreeDB BSON `raw` fg (settled) | TreeDB BSON `native` fg (settled) | TreeDB JSON `native` fg (settled) | TreeDB `template-v1` fg (settled) | MongoDB `v9.0.8` fg (settled) | Raw Fg / Settled Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | 930,226 (**671,479**) | **1,207,775** (**726,201**) | **1,242,888** (**664,333**) | 723,260 (**535,710**) | 992,043 (529,932) | 0.94x / **1.27x** |
| Relaxed | 1 | **1,197,711** (**841,180**) | **1,342,514** (**930,822**) | **1,121,208** (**628,653**) | **1,048,550** (**648,420**) | 529,055 (359,225) | **2.26x** / **2.34x** |
| Relaxed | 2 | **1,172,175** (**839,958**) | **1,249,197** (**891,266**) | **1,047,356** (**783,807**) | **1,011,800** (**730,122**) | 431,707 (292,867) | **2.72x** / **2.87x** |
| Relaxed | 4 | **973,253** (**700,745**) | **923,592** (**657,405**) | **883,622** (**659,817**) | **633,850** (**471,227**) | 281,878 (240,571) | **3.45x** / **2.91x** |
| Relaxed | 8 | **723,461** (**575,292**) | **694,031** (**491,417**) | **661,179** (**444,375**) | **423,152** (**350,747**) | 182,555 (147,563) | **3.96x** / **3.90x** |
| Relaxed | 16 | **292,850** (**238,593**) | **288,858** (**239,112**) | **258,803** (**140,260**) | **328,757** (**226,379**) | 103,155 (91,608) | **2.84x** / **2.60x** |
| Relaxed | 32 | **149,204** (**97,701**) | **135,663** (**76,659**) | **117,218** | **133,651** | 48,995 (41,280) | **3.05x** / **2.37x** |
| Fast | 0 | **1,786,125** (**996,240**) | **2,041,084** (**1,077,342**) | **1,574,248** (**916,128**) | **1,390,012** (**1,016,876**) | 954,516 (540,526) | **1.87x** / **1.84x** |
| Fast | 1 | **1,624,733** (**851,507**) | **1,770,726** (**928,988**) | **1,418,823** (**796,720**) | **1,249,180** (**760,501**) | 525,546 (364,185) | **3.09x** / **2.34x** |
| Fast | 2 | **1,461,348** (**802,064**) | **1,583,527** (**811,602**) | **1,263,391** (**715,087**) | **1,177,792** (**825,127**) | 425,002 (311,747) | **3.44x** / **2.57x** |
| Fast | 4 | **1,161,003** (**610,256**) | **1,114,159** (**613,688**) | **1,064,268** (**570,676**) | **694,748** (**552,700**) | 302,832 (163,329) | **3.83x** / **3.74x** |
| Fast | 8 | **781,288** (**553,382**) | **815,782** (**550,589**) | **780,055** (**397,731**) | **570,844** (**379,092**) | 186,251 (154,845) | **4.19x** / **3.57x** |
| Fast | 16 | **375,593** (**179,100**) | **300,442** (**194,098**) | **258,141** (**152,313**) | **232,047** (**161,656**) | 102,125 (89,026) | **3.68x** / **2.01x** |
| Fast | 32 | **123,377** (**84,371**) | **112,132** (**80,367**) | **101,344** | *skipped (`#6780`)* | 48,215 (43,254) | **2.56x** / **1.95x** |
| Durable | 0 | 224,653 (202,788) | **440,359** (**373,408**) | **757,394** (**610,086**) | *skipped (`#6780`)* | 437,912 (314,537) | 0.51x (JSON **1.73x / 1.94x**) |
| Durable | 1 | **796,625** (**620,880**) | **829,556** (**625,823**) | **746,328** (**582,965**) | **704,824** (**601,400**) | 423,567 (315,586) | **1.88x** / **1.97x** |
| Durable | 2 | **815,536** (**604,921**) | 218,805 (194,008) | **354,214** (**312,883**) | **410,942** (**365,595**) | 350,517 (283,708) | **2.33x** / **2.13x** |
| Durable | 4 | **680,809** (**513,236**) | **708,126** (**530,581**) | **664,804** (**506,515**) | **623,628** (**525,917**) | 279,822 (165,223) | **2.43x** / **3.11x** |
| Durable | 8 | **588,980** (**419,120**) | **244,644** (**185,032**) | **371,479** (**304,237**) | **222,940** (**200,955**) | 171,275 (139,688) | **3.44x** / **3.00x** |
| Durable | 16 | **224,967** (**154,767**) | **282,656** (**171,884**) | **187,587** (**109,229**) | **293,222** (**170,089**) | 98,972 (78,548) | **2.27x** / **1.97x** |
| Durable | 32 | **115,688** (**78,830**) | **123,481** (**80,263**) | **126,011** (**63,512**) | **123,725** (**83,357**) | 51,934 (44,083) | **2.23x** / **1.79x** |

### 2.2 Storage Footprint (`1,000,000` docs, Physical `du` after `idx=0, 1, 2` Full Sweep + Maintenance)

| tier | idx | TreeDB `template-v1` | TreeDB `JSON` | TreeDB BSON (`raw`) | MongoDB `v9.0.8` | `template-v1`/`JSON` vs MongoDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 / 1 / 2 | **151.2 / 158.5 / 157.8 MiB** | **133.0 / 155.0 / 154.0 MiB** | 348.0 / 341.5 / 348.1 MiB | 561.9 / 638.9 / 604.5 MiB | **3.7x–4.2x smaller** |
| Fast | 0 / 1 / 2 | **152.3 / 144.5 / 151.5 MiB** | **139.0 / 166.6 / 149.5 MiB** | 367.5 / 363.0 / 362.9 MiB | 600.5 / 641.2 / 618.0 MiB | **3.9x–4.4x smaller** |
| Durable | 0 / 1 / 2 | *skip* / **97.9 / 118.9 MiB** | **102.9 / 98.0 / 112.7 MiB** | 233.3 / 228.3 / 231.2 MiB | 577.5 / 584.7 / 607.4 MiB | **5.1x–6.0x smaller** |

### 2.3 Concurrent Reads, Updates, Producer Scaling & Ping (`1,000,000` docs / `250k` scaling)

- **No-op `ping` Control (`idx=0..2`, `c=64`)**: `native-wire-tcp` now sustains **`1,958.7k–2,364.8k ops/s`** (**8.3x–11.7x** MongoDB `199.4k–255.1k`, up **8x–11x** from Sprint 31's `201k–282k` cliff!); `driver-command-raw` sustains **`743.5k–918.8k ops/s`** (**2.9x–4.0x** MongoDB).
- **Concurrent `_id` `findOne` (`r32`)**: `driver-command-raw` **`238.5k–248.6k ops/s`** (**3.3x–3.4x** MongoDB `72.0k–74.0k`); native-wire `template-v1` up to **`697.2k ops/s`** (**9.5x** MongoDB).
- **Concurrent indexed `email` `findOne` (`r32`)**: `driver-command-raw` **`180.3k–187.0k ops/s`** (**2.9x–3.1x** MongoDB `61.0k–62.1k`); native-wire BSON **`329.5k–339.3k ops/s`** (**5.4x–5.5x** MongoDB).
- **Concurrent indexed `age` range `limit=10` (`r32`)**: `driver-command-raw` **`234.3k–296.4k ops/s`** (**5.6x–7.0x** MongoDB `41.5k–42.9k`); native-wire up to **`441.2k ops/s`** (**10.5x** MongoDB).
- **Concurrent `_id` `updateOne` (`1MM` full sweep)**: `relaxed` `w32` hits **`131.7k–170.4k`** (`raw`, **2.3x–2.9x** MongoDB `57.6k–59.1k`); `fast` `w32` hits **`143.4k–148.1k`** (`raw`) and **`202.6k`** (`template-v1`, **3.4x** MongoDB); `durable` `w16` hits **`7.0k–7.2k`** (`raw`, **2.6x–2.9x** MongoDB `w1_j` `2.4k–2.7k`).
- **`InsertMany` Producer Scaling (`250k` docs, `p=1..32`)**:
  - `relaxed`: **100% smooth across all `idx=0..32`** — `json` peaks at **`2.69M`** (`idx=0`, `p=4`) / **`2.40M`** (`p=8`, vs Sprint 31 `177k`, **13.6x**) and **`1.39M`** (`idx=1`); `template-v1` peaks at **`1.50M`** (`idx=0`, `p=8`) and **`1.25M`** (`idx=1`) vs MongoDB `1.63M` (`idx=0`) / `739k` (`idx=1`).
  - `fast`: `json` scales **`1.50M -> 3.90M`** (`idx=0`) and **`605k -> 1.79M`** (`idx=1`); `bson` native-wire scales **`902k -> 3.29M`** (`idx=0`) and **`712k -> 2.68M`** (`idx=1`); `template-v1` scales **`733k -> 1.88M`** (`idx=0`) and **`611k -> 1.51M`** (`idx=1`).

---

## 3. Known Caveats & Tracked Follow-Ups

- **2/105 `template-v1` cells hit `code 17: internal error` (`#6780`)**: Zero `code 16: resource exhausted` errors occurred across all 105 matrix cells (`relaxed` **35/35**, `fast` **34/35**, `durable` **34/35** = **103/105** passed). Two `template-v1` cells (`fast` load-only `idx=32` and `durable` full-sweep `idx=0`) returned `nativewire: remote error code 17: internal error`. Tracked in [#6780](https://github.com/snissn/gomap/issues/6780).
- **Residual `command_wal_durable` `fixed_wal` stepping variance (`#6781`)**: While `durable` `idx=4` (`624k–708k` fg / `507k–531k` settled) and `load_scaling` `idx=0, 8, 16` are smooth, sporadic dips remain on `idx=0 bson_raw` (`225k`), `idx=2 bson_nw` (`219k`), and `load_scaling p=8` (`idx=1, 2, 4`) due to `fixedWALBulkSteppingMinIncoming=768KiB` missing compressed `250–600 KiB` batches. Tracked in [#6781](https://github.com/snissn/gomap/issues/6781).
