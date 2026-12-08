# Sprint 33 Deep Benchmark Refresh — `1MM` `--tier large` (2026-12-07)
Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs, `250,000` reader/writer scaling docs) deep benchmark refresh on bare-metal `host111` (AMD Ryzen 7 9700X, 8 cores / 16 threads, Samsung SSD 990 EVO 2TB NVMe ext4, `552 GiB` free after safe build-cache cleanup, `linux/amd64`, Go `1.26.11`) at `main` commit `f5bca615b` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).
This refresh validates the complete Sprint 33 Wave 1 sweep (`#6788`) across all **4 TreeDB specs** (`bson:driver-command-raw`, `bson:native-wire-tcp`, `json:native-wire-tcp`, `template-v1:native-wire-tcp`) and all **3 durability tiers** (`command_wal_relaxed`, `no_wal_fast`, `command_wal_durable`), including:
- **`#6786` / `#6831`**: Gated `autoCheckpointLoop`'s periodic `intervalTicker` on dirty WAL age (`autoCheckpointDirtySinceUnixNano`) so a freshly dirty burst after an idle period is not interrupted mid-burst. In `command_wal_relaxed`, `idx=0` jumped **+41% to +50%** (`bson_raw`: `930k -> 1,311k`, `bson_native`: `1,208k -> 1,534k`, `template-v1`: `723k -> 1,087k`; settled `bson_native`: `726k -> 1,053k` = **`6.69x`** MongoDB, `template-v1`: `536k -> 801k` = **`5.08x`** MongoDB), restoring `idx=0 > idx=1` across all 4 formats with `autoChk=0`.
- **`#6780` / `#6821`**: Rebased `NativeJSONManager.DropCollection` onto the current `nativeEngineVersion` under `cow.appendMu` (`nativeJSONDropPlan`) and wrapped pre-publication `memtable.ErrCOWCapacity` with `ErrMutationNotAccepted`. Eliminated **100% of `code 17: internal error` failures** across all 105 matrix cells (both Sprint 32 failing `template-v1` cells — `fast idx=32` and `durable idx=0` — now pass cleanly, with `0` `code 16` and `0` `code 17` across the entire 3-hour run).
- **`#6781` / `#6818`**: Lowered `fixedWALBulkSteppingMinIncoming` to `128 KiB` (`4->16->64 MiB` for `>=512 KiB` frames), raised the ahead-reserve trigger to `75%` on `>=32 MiB` containers, and exposed `treedb.command_wal.fixed.*` rotation stats. Every `command_wal_durable` cell hit **`6/6` (100%) ahead-reserve claim rate** and `autoChk=0`, and `collections_sqlite` `durable idx=2` improved **+10%–+14%** (`template-v1` `997k -> 1,133k`, `bson` `958k -> 1,056k`). Telemetry also confirms that the alternating `~750k` (`5 ms/fdatasync`) vs `~200k` (`37–43 ms/fdatasync`) cells in `durable` are `host111`'s DRAM-less Samsung 990 EVO TurboWrite SLC cache folding across back-to-back cells.
- **Matrix coverage (`104/105`) & tracked follow-up (`#6872`)**: `relaxed` (`35/35`, `0` errors) and `fast` (`35/35`, `0` errors, **`28/28` settled wins vs MongoDB**) passed 100%; `durable` passed `34/35` with one rare `code 18: durability unavailable` on `docs_1000000_idx_1` `json (native-wire-tcp)` (tracked in `#6872`).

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
    --out "/tmp/gomap_s33_deep_bench_${tier}"
done
```
| Sprint / Suite | Host / Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 31 (`2ac34f512`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **67.5 min** | **54.3 min** | **63.7 min** | **185.5 min** |
| Sprint 32 (`8da93fe3a`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **54.5 min** | **52.8 min** | **59.5 min** | **166.8 min** |
| Sprint 33 (`f5bca615b`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **59.0 min** | **54.3 min** | **63.1 min** | **176.4 min** |

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

Measured with `scripts/bench_collections_canonical.sh` (`-docs 1000000 -batch-size 16000 -benchtime 1000000x -count 1`).

### 1.1 Two Secondary Indexes (`idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | `online_one_pass` / `VACUUM` B/doc | `full_leafgen_pack_gc` / `exhaustive` B/doc |
| --- | --- | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,264,862** | **24.4** | **22.0** | **12.5** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,514,463** | **29.6** | **22.8** | **13.9** |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **1,318,044** | **35.7** | **29.2** | **20.2** |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 656,599 | 175.6 | 156.4 | — |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 582,072 | 262.2 | 231.4 | — |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **2,012,882** | **35.7** | **32.8** | **25.1** |
| Fast (`WAL OFF`) | TreeDB `BSON` | **1,951,600** | **36.8** | **34.2** | **13.9** |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,950,458** | **53.8** | **47.3** | **20.5** |
| Fast (`WAL OFF`) | SQLite native columns | 668,449 | 175.6 | 156.4 | — |
| Fast (`WAL OFF`) | SQLite JSON | 586,854 | 262.2 | 231.4 | — |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **1,132,888** | **23.8** | **22.0** | **12.5** |
| Durable (`WAL FULL`) | TreeDB `BSON` | **1,055,743** | **24.9** | **22.8** | **13.7** |
| Durable (`WAL FULL`) | TreeDB `JSON` | **766,871** | **35.7** | **29.2** | **20.2** |
| Durable (`WAL FULL`) | SQLite native columns | 442,478 | 175.6 | 156.4 | — |
| Durable (`WAL FULL`) | SQLite JSON | 393,236 | 262.2 | 231.4 | — |

### 1.2 `0`, `1`, and `2` Secondary-Index Summary (`1,000,000` docs)

| tier | idx | TreeDB `template-v1` docs/s | TreeDB `BSON` docs/s | TreeDB `JSON` docs/s | SQLite native docs/s | SQLite JSON docs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **3,104,626** | **2,832,059** | **3,474,635** | 1,167,815 | 1,416,631 |
| Relaxed | 1 | **624,220** | **618,429** | **621,891** | 888,099 | 794,281 |
| Relaxed | 2 | **1,264,862** | **1,514,463** | **1,318,044** | 656,599 | 582,072 |
| Fast | 0 | **7,112,376** | **6,816,633** | **7,830,854** | 1,154,201 | 1,406,668 |
| Fast | 1 | **2,332,634** | **2,212,389** | **1,971,998** | 888,889 | 801,925 |
| Fast | 2 | **2,012,882** | **1,951,600** | **1,950,458** | 668,449 | 586,854 |
| Durable | 0 | **1,091,107** | **1,052,853** | **1,093,613** | 717,875 | 536,193 |
| Durable | 1 | **1,348,436** | **876,424** | **734,214** | 417,537 | 327,439 |
| Durable | 2 | **1,132,888** | **1,055,743** | **766,871** | 442,478 | 393,236 |

---

## 2. Mongo API Full Sweep & Secondary-Index Scaling (`1,000,000` docs, standalone COW)

### 2.1 `InsertMany` Foreground & Settled Load Throughput (`idx=0..32`)

| tier | idx | TreeDB BSON `raw` fg (settled) | TreeDB BSON `native` fg (settled) | TreeDB JSON `native` fg (settled) | TreeDB `template-v1` fg (settled) | MongoDB `v9.0.8` fg (settled) | Raw Fg / Settled Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | 1,310,564 (**550,480**) | 1,533,826 (**1,053,249**) | 1,254,438 (**436,422**) | 1,087,307 (**800,676**) | 795,584 (157,500) | 1.65x / **3.50x** |
| Relaxed | 1 | 1,261,079 (**887,220**) | 1,399,809 (**529,822**) | 1,131,284 (**230,324**) | 442,775 (**259,257**) | 516,067 (357,883) | 2.44x / **2.48x** |
| Relaxed | 2 | 1,186,692 (**451,841**) | 1,263,706 (**859,912**) | 1,026,098 (**385,382**) | 950,147 (**741,103**) | 434,788 (177,804) | 2.73x / **2.54x** |
| Relaxed | 4 | 979,026 (**391,156**) | 897,702 (**656,700**) | 881,249 (**655,751**) | 536,485 (**479,849**) | 282,341 (154,983) | 3.47x / **2.52x** |
| Relaxed | 8 | 722,552 (**304,751**) | 696,939 (**475,399**) | 674,773 (**572,198**) | 263,772 (**232,109**) | 184,953 (113,121) | 3.91x / **2.69x** |
| Relaxed | 16 | 243,374 (**124,236**) | 218,306 (**166,518**) | 111,303 (**74,987**) | 213,978 (**104,287**) | 102,990 (65,557) | 2.36x / **1.90x** |
| Relaxed | 32 | 43,511 (**37,041**) | 129,998 (**71,491**) | 83,681 (**52,158**) | 114,646 (**65,853**) | 49,398 (35,521) | 0.88x / **1.04x** |
| Fast | 0 | 1,767,484 (**1,005,026**) | 2,051,184 (**1,078,710**) | 1,563,406 (**915,427**) | 1,404,522 (**1,106,677**) | 952,135 (526,052) | 1.86x / **1.91x** |
| Fast | 1 | 1,622,831 (**554,023**) | 1,766,767 (**905,052**) | 1,413,184 (**796,129**) | 1,298,723 (**877,701**) | 462,976 (169,939) | 3.51x / **3.26x** |
| Fast | 2 | 1,480,995 (**774,043**) | 1,590,287 (**528,311**) | 1,255,572 (**700,509**) | 1,196,572 (**770,090**) | 415,569 (292,365) | 3.56x / **2.65x** |
| Fast | 4 | 1,205,617 (**490,744**) | 1,122,233 (**606,518**) | 1,039,574 (**559,895**) | 566,184 (**516,101**) | 292,369 (238,693) | 4.12x / **2.06x** |
| Fast | 8 | 832,936 (**358,096**) | 807,680 (**559,706**) | 780,897 (**399,985**) | 409,897 (**359,998**) | 173,162 (147,499) | 4.81x / **2.43x** |
| Fast | 16 | 220,740 (**184,782**) | 297,600 (**192,673**) | 283,748 (**152,369**) | 268,367 (**183,826**) | 103,707 (73,363) | 2.13x / **2.52x** |
| Fast | 32 | 104,955 (**67,307**) | 140,346 (**96,566**) | 123,623 (**58,440**) | 122,139 (**79,653**) | 34,463 (28,568) | 3.05x / **2.36x** |
| Durable | 0 | 803,972 (**631,127**) | 217,797 (**188,335**) | 238,064 (**217,070**) | 734,745 (**628,205**) | 577,955 (420,484) | 1.39x / **1.50x** |
| Durable | 1 | 293,647 (**249,883**) | 387,501 (**337,624**) | *(#6872)* | 717,275 (**616,549**) | 293,078 (145,750) | 1.00x / **1.71x** |
| Durable | 2 | 239,159 (**208,916**) | 741,481 (**566,035**) | 764,511 (**592,120**) | 676,615 (**574,015**) | 338,994 (278,754) | 0.71x / **0.75x** |
| Durable | 4 | 694,381 (**521,854**) | 190,597 (**164,492**) | 202,330 (**180,979**) | 599,521 (**514,325**) | 220,004 (191,431) | 3.16x / **2.73x** |
| Durable | 8 | 192,996 (**158,369**) | 585,731 (**408,887**) | 365,674 (**306,508**) | 247,848 (**211,947**) | 176,795 (149,035) | 1.09x / **1.06x** |
| Durable | 16 | 115,720 (**90,517**) | 282,599 (**179,743**) | 256,785 (**140,442**) | 130,865 (**97,156**) | 97,650 (86,364) | 1.19x / **1.05x** |
| Durable | 32 | 80,267 (**57,111**) | 127,641 (**91,825**) | 120,244 (**59,323**) | 73,699 (**46,208**) | 42,086 (34,377) | 1.91x / **1.66x** |

### 2.2 Concurrent Ping Control Sweep (`c=32` & `c=64`)

| tier | clients | TreeDB BSON `raw` | TreeDB BSON `native` | TreeDB JSON `native` | TreeDB `template-v1` | MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 32 | **564,869** (2.83x) | **2,155,721** (10.81x) | **1,865,566** (9.36x) | **2,083,801** (10.45x) | 199,392 |
| Relaxed | 64 | **791,665** (3.18x) | **2,013,673** (8.08x) | **1,972,630** (7.92x) | **2,029,756** (8.15x) | 249,142 |
| Fast | 32 | **587,809** (2.73x) | **2,065,573** (9.58x) | **2,308,367** (10.71x) | **2,149,256** (9.97x) | 215,577 |
| Fast | 64 | **755,862** (2.99x) | **2,282,809** (9.04x) | **2,271,439** (9.00x) | **2,351,064** (9.31x) | 252,438 |
| Durable | 32 | **769,721** (3.56x) | **2,246,034** (10.40x) | **2,140,723** (9.91x) | **2,175,522** (10.07x) | 216,024 |
| Durable | 64 | **731,407** (3.03x) | **2,273,545** (9.43x) | **2,082,662** (8.63x) | **2,320,890** (9.62x) | 241,201 |
