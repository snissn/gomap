# Sprint 36 Deep Benchmark Refresh — `1MM` `--tier large` (2026-12-11)

Full 3-tier `--tier large` (`1,000,000` primary docs, `800,000` raw engine keys, `250,000` adaptive producer-scaling docs, `250,000` reader/writer scaling docs) deep benchmark refresh on bare-metal `host111` (AMD Ryzen 7 9700X, 8 cores / 16 threads, Samsung SSD 990 EVO 2TB NVMe ext4, `linux/amd64`, Go `1.26.0`) at `main` commit `3534291fa` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh validates **all 63/63 (100%) recorded commands (`21/21` per tier, `0` warnings, `0` `code 16`, `0` `code 17`, `0` `code 18`, `0` panics)** across **all 7 report sections** (including **Raw TreeDB Engine** and **Mongo API Client-Mode Load Matrix**, with no `--skip-*` flags) in **155.7 min** total (8.2 min faster than Sprint 35's `163.9 min`), incorporating the Sprint 36 Secondary-Index Monotonicity (`#7058`, 13 PRs) and Wave 6 Durable Secondary-Index Optimization (`#7200`, 6 PRs: `#7215`, `#7213`, `#7210`, `#7216`, `#7217`, `#7249`) workstreams plus latest `main` improvements through `3534291fa`.

Persistent self-contained HTML reports for this run:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](https://github.com/snissn/gomap/blob/7ff64ec04d88b8b98fff139831c12a6267900801/docs/benchmarks/deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](https://github.com/snissn/gomap/blob/7ff64ec04d88b8b98fff139831c12a6267900801/docs/benchmarks/deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](https://github.com/snissn/gomap/blob/7ff64ec04d88b8b98fff139831c12a6267900801/docs/benchmarks/deep_report_durable.html)

### Exact Invocation & Wall-Clock Runtime

```sh
for tier in relaxed fast durable; do
  GOWORK=off bash scripts/treedb_benchmark_run_report.sh \
    --tier large --durability-tier "$tier" \
    --mongo-treedb-open-mode standalone \
    --timeout 240m \
    --title "TreeDB Deep Benchmark Report (${tier}, 1MM, main@3534291fa)" \
    --out "/tmp/w6_3tier_3534291fa/${tier}" \
    --persist-html "/tmp/w6_3tier_3534291fa/deep_report_${tier}.html"
done
```

| Sprint / Suite | Host / Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 33 (`f5bca615b`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **59.0 min** | **54.3 min** | **63.1 min** | **176.4 min** |
| Sprint 34 (`1cc623739`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **47.2 min** | **44.8 min** | **58.8 min** | **150.8 min** |
| Sprint 35 (`e20103db2`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **53.3 min** | **49.0 min** | **61.6 min** | **163.9 min** |
| **Sprint 36 (`3534291fa`)** | `host111` Ryzen 7 9700X, `1,000,000` docs | **50.3 min** | **47.3 min** | **58.2 min** | **155.7 min** |

---

## 1. Raw TreeDB Engine (`unified-bench`, `800,000` keys, `varlen_mixed`, `128 B` values)

| test | `wal_on_fast` (ckpt) | `wal_on_fast` (no ckpt) | `fast` (ckpt) | `fast` (no ckpt) |
| --- | ---: | ---: | ---: | ---: |
| Sequential Write | 1,349,626 | 176,495 | 3,840,851 | 3,661,958 |
| Random Write | 1,269,329 | 227,968 | 3,093,176 | 2,846,053 |
| Batch Write | 4,367,057 | 4,343,128 | 8,054,377 | **11,045,139** |
| Batch Random | 3,046,235 | 3,096,609 | 4,301,718 | 4,294,417 |
| Batch Delete | 3,666,948 | 3,166,314 | 4,579,974 | 3,684,832 |
| Random Read | 661,239 | 665,639 | 842,345 | 839,331 |
| Random Read Parallel | 4,710,520 | 4,384,622 | **10,973,314** | 9,994,892 |
| Random Read Parallel Acquire Snapshot | 5,959,882 | 4,058,928 | 6,472,768 | 5,732,903 |
| Full Scan | 9,982,638 | 10,648,636 | **12,322,924** | 9,025,777 |
| Prefix Scan | 2,229,982 | 3,571,776 | 3,261,558 | 1,963,583 |

---

## 2. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

| tier | engine / format | `idx=0` docs/s (`B/doc`) | `idx=1` docs/s (`B/doc`) | `idx=2` docs/s (`B/doc`) |
| --- | --- | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **3,500,175** (`22.7`) | **2,349,072** (`29.6`) | **1,681,237** (`39.1`) |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **3,531,073** (`23.9`) | **2,341,372** (`31.0`) | **1,386,001** (`41.0`) |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **4,056,795** (`24.7`) | **1,963,479** (`40.0`) | **1,370,802** (`58.0`) |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 1,174,260 (`100.0`) | 895,255 (`148.9`) | 651,890 (`175.6`) |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 1,438,849 (`146.3`) | 821,018 (`227.3`) | 578,035 (`262.2`) |
| Fast (`WAL OFF`) | TreeDB `BSON` | **8,474,576** (`19.4`) | **2,847,380** (`26.8`) | **1,542,734** (`36.8`) |
| Fast (`WAL OFF`) | TreeDB `JSON` | **8,084,074** (`19.4`) | **2,585,315** (`35.8`) | **1,402,131** (`53.8`) |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **7,593,014** (`17.9`) | **2,723,312** (`25.4`) | **1,808,973** (`35.2`) |
| Fast (`WAL OFF`) | SQLite native columns | 1,174,260 (`100.0`) | 920,810 (`148.9`) | 667,557 (`175.6`) |
| Fast (`WAL OFF`) | SQLite JSON | 1,409,642 (`146.3`) | 809,717 (`227.3`) | 585,138 (`262.2`) |
| Durable (`WAL FULL`) | TreeDB `JSON` | **2,720,348** (`14.9`) | **1,550,868** (`22.6`) | **948,767** (`35.7`) |
| Durable (`WAL FULL`) | TreeDB `BSON` | **2,594,707** (`14.4`) | **1,783,803** (`17.2`) | **1,168,361** (`25.2`) |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **2,473,411** (`13.8`) | **1,832,509** (`16.3`) | **1,333,156** (`24.1`) |
| Durable (`WAL FULL`) | SQLite native columns | 743,494 (`100.0`) | 579,374 (`148.9`) | 310,366 (`175.6`) |
| Durable (`WAL FULL`) | SQLite JSON | 806,452 (`146.3`) | 418,410 (`227.3`) | 206,526 (`262.2`) |

---

## 3. Mongo API `1MM` Insert Throughput vs Secondary Indexes (`idx=0..32`, fg & **settled**)

### 3.1 `command_wal_durable` vs MongoDB `v9.0.8` (`w1_j`) — **27/28 FG Wins**

| idx | TreeDB BSON `raw` fg (**settled**) | TreeDB BSON `native` fg (**settled**) | TreeDB JSON `native` fg (**settled**) | TreeDB `template-v1` fg (**settled**) | MongoDB `w1_j` fg (settled) | TreeDB / MongoDB (fg / **settled**) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 559,849 (**425,251**) | **824,753** (**564,577**) | 695,371 (**402,365**) | 804,459 (**643,461**) | 571,402 (434,622) | 0.98x–1.44x / **0.93x–1.48x** |
| 1 | 463,891 (**275,956**) | 780,700 (**531,933**) | **798,626** (**547,633**) | 753,046 (**644,906**) | 417,193 (299,714) | 1.11x–1.91x / **0.92x–2.15x** |
| 2 | 455,115 (**280,287**) | **750,555** (**512,236**) | 746,790 (**508,244**) | 682,029 (**618,284**) | 356,864 (286,135) | 1.28x–2.10x / **0.98x–2.16x** |
| 4 | 440,387 (**248,649**) | **549,768** (**444,835**) | 517,912 (**437,002**) | 443,651 (**402,010**) | 272,356 (229,496) | 1.62x–2.02x / **1.08x–1.94x** |
| 8 | 329,501 (**243,422**) | **469,554** (**397,030**) | 443,988 (**373,169**) | 357,360 (**316,132**) | 177,869 (134,522) | 1.85x–2.64x / **1.81x–2.95x** |
| 16 | **339,153** (**262,140**) | 330,426 (**278,550**) | 309,787 (**166,626**) | 198,604 (**124,519**) | 93,609 (70,782) | 2.12x–3.62x / **1.76x–3.94x** |
| 32 | 153,087 (**95,866**) | **185,635** (**95,470**) | 185,608 (**69,674**) | 98,061 (**48,251**) | 49,677 (36,231) | 1.97x–3.74x / **1.33x–2.65x** |

*Note on `host111` storage headroom during this run:* `/dev/nvme0n1p2` operated at `95%–96%` utilization (`86–94 GiB` free on the 2 TB DRAM-less Samsung 990 EVO NVMe), which increased `fdatasync` tail variance on the first TreeDB cell immediately following each Docker MongoDB container (`bson_raw` durable `idx=0..8` and `fast idx=16`). `bson_native` and `template-v1` were strictly monotonic across `idx=0..32` on `durable`, and `idx=16`/`idx=32` durable throughput jumped `1.5×–2.0×` over Sprint 35 (`178k → 339k` at `idx=16`, `114k → 186k` at `idx=32`).

### 3.2 `command_wal_relaxed` & `no_wal_fast` Highlights — **28/28 (100%) FG Wins Each**

- **`command_wal_relaxed` (`28/28` FG wins, `28/28` settled wins):** `bson_raw` strictly monotonic `1,650,498 > 1,480,231 > 1,374,174 > 1,147,408 > 778,114 > 359,688 > 173,293` (**`2.09x–4.99x`** MongoDB); `bson_native` strictly monotonic `1,884,037 > 1,647,942 > 1,508,924 > 1,227,975 > 812,113 > 377,158 > 203,743` (**`2.38x–5.87x`** MongoDB); `template-v1` `idx=0` settled **`1,135,706`** (`3.51x`) and `idx=32` fg **`278,713`** (**`8.03x`** MongoDB `34,719`).
- **`no_wal_fast` (`28/28` FG wins, `28/28` settled wins):** `bson_native` `idx=0` **`2,668,061`** (**`4.25x`** MongoDB `628,177`), `idx=4` **`1,567,434`** (**`5.54x`** MongoDB `283,050`), `bson_raw` `idx=32` **`325,389`** (**`6.18x`** MongoDB `52,687`).

---

## 4. Mongo API Client-Mode Load Matrix (`1,000,000` docs, `idx=0..2`)

| tier | `idx` | TreeDB BSON `driver-command-raw` | TreeDB BSON `native-wire-tcp` | TreeDB JSON `native-wire-inproc` | TreeDB BSON `native-wire-inproc` | MongoDB `driver-command-raw` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **4,737,994** (2.23x) | **4,791,853** | **5,682,586** | **5,262,878** | 2,126,666 |
| Relaxed | 1 | **3,446,049** (5.11x) | **3,366,866** | **2,930,835** | **3,481,827** | 673,993 |
| Durable | 0 | **1,438,356** (1.71x) | **1,488,608** | **1,475,289** | **1,511,403** | 838,879 |
| Durable | 2 | **1,720,776** (3.66x) | **1,667,050** | **1,507,934** | **1,740,063** | 470,120 |

---

## 5. Concurrent Ping Control Sweep (`c=32` & `c=64`, `idx=0`)

| tier | clients | TreeDB BSON `raw` | TreeDB BSON `native` | TreeDB JSON `native` | TreeDB `template-v1` | MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 32 | **922,249** (4.41x) | **2,102,919** (10.05x) | **2,113,229** (10.10x) | **2,221,669** (10.61x) | 209,297 |
| Relaxed | 64 | **928,410** (3.93x) | **2,255,851** (9.55x) | **1,877,907** (7.95x) | **2,331,210** (9.87x) | 236,236 |
| Durable | 32 | **675,353** (2.84x) | **2,214,989** (9.33x) | **2,086,900** (8.79x) | **2,014,819** (8.49x) | 237,424 |
| Durable | 64 | **791,731** (2.83x) | **2,312,156** (8.25x) | **2,152,610** (7.68x) | **2,115,867** (7.55x) | 280,217 |
