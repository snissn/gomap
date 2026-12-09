# Sprint 35 Deep Benchmark Refresh — `1MM` `--tier large` (2026-12-09)

Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs, `250,000` reader/writer scaling docs) deep benchmark refresh on bare-metal `host111` (AMD Ryzen 7 9700X, 8 cores / 16 threads, Samsung SSD 990 EVO 2TB NVMe ext4, `linux/amd64`, Go `1.26.0`) at `main` commit `e20103db2` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh validates the Sprint 35 Durable Insert Throughput & BSON Value-Log Compression PRs across all **4 TreeDB specs** (`bson:driver-command-raw`, `bson:native-wire-tcp`, `json:native-wire-tcp`, `template-v1:native-wire-tcp`) and all **3 durability tiers** (`command_wal_durable`, `command_wal_relaxed`, `no_wal_fast`), achieving **105/105 (100%) clean matrix cells (`0` `code 16`, `0` `code 17`, `0` `code 18`, `0` warnings)** in **163.9 min** total:

- **`#7022` (`b0cf8aa96`, Zstd `SpeedFastest` Command WAL v4):** Replaced S2 (LZ77-only) with pooled `zstd.SpeedFastest` in `EncodeCollectionInsertBatchByIDPayloadCompressedTo` (preserving legacy v3 S2 decode, fast `zstd.Header` FCS validation, and `0 allocs/op` WAL scan). Shrunk Command WAL **3.2×–4.6×** (`bson` `258.9 → 80.0 MB`, `template-v1` `232.1 → 61.7 MB`, `json` `244.9 → 51.4 MB`), lifting `command_wal_durable` to **28/28 (100%) settled insert wins** (up from 23/28 in Sprint 34, up to **5.03×** MongoDB `v9.0.8` `w1_j`) and **27/28 foreground wins** (up from 22/28).
- **`#7024` (`e20103db2`, BSON Retained Value-Log Block Grouping):** Added `valueLogPayloadLooksBSONDocument` to `valueLogPayloadLooksRetainedJSONLike` so BSON documents share the uncapped Zstd block grouping path (`k ≈ 255`) already used by JSON and `template-v1`, cutting BSON `value_vlog` in half (**`153.0 MB → 75.8 MB`**, ratio `0.134 → 0.064`), eliminating NVMe writeback queue-depth spikes, and lifting `relaxed` `idx=2` BSON collection insert **+23%** (`1,405k → 1,736k docs/s`) and `durable` `idx=2` BSON collection insert to **`1,115k docs/s`** (`4.18×` SQLite WAL FULL).

Persistent self-contained HTML reports for this run:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](deep_report_durable.html)

### Wall-Clock Runtime

| Sprint / Suite | Host / Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 33 (`f5bca615b`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **59.0 min** | **54.3 min** | **63.1 min** | **176.4 min** |
| Sprint 34 (`1cc623739`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **47.2 min** | **44.8 min** | **58.8 min** | **150.8 min** |
| Sprint 35 (`e20103db2`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **53.3 min** | **49.0 min** | **61.6 min** | **163.9 min** |

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`, `idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | `online_one_pass` / `VACUUM` B/doc | `full_leafgen_pack_gc` / `exhaustive` B/doc |
| --- | --- | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,759,324** | **24.9** | **22.0** | **11.9** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,736,111** | **29.6** | **22.8** | **14.1** |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **1,138,952** | **35.7** | **29.2** | **20.3** |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 653,168 | 175.6 | 156.4 | — |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 579,039 | 262.2 | 231.4 | — |
| Fast (`WAL OFF`) | TreeDB `BSON` | **1,801,477** | **41.0** | — | — |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **1,384,466** | **39.9** | — | — |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,371,178** | **53.8** | — | — |
| Fast (`WAL OFF`) | SQLite native columns | 669,344 | 175.6 | 156.4 | — |
| Fast (`WAL OFF`) | SQLite JSON | 578,035 | 262.2 | 231.4 | — |
| Durable (`WAL FULL`) | TreeDB `BSON` | **1,114,703** | **25.2** | **22.8** | **13.8** |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **854,701** | **24.4** | **22.0** | **11.9** |
| Durable (`WAL FULL`) | TreeDB `JSON` | **474,608** | **35.7** | **29.2** | **20.2** |
| Durable (`WAL FULL`) | SQLite native columns | 266,454 | 175.6 | 156.4 | — |
| Durable (`WAL FULL`) | SQLite JSON | 181,258 | 262.2 | 231.4 | — |

At `0` secondary indexes (`fast`, `WAL OFF`), TreeDB reaches **`7,818,608 docs/s`** (`JSON`, `19.4 B/doc`), **`7,112,376 docs/s`** (`template-v1`, `18.0 B/doc`), and **`6,706,908 docs/s`** (`BSON`, `19.4 B/doc`) vs SQLite native columns `1,149,029 docs/s` (`100.0 B/doc`).

---

## 2. Mongo API `1MM` Insert Throughput vs Secondary Indexes (`idx=0..32`, fg & **settled**)

### 2.1 `command_wal_durable` vs MongoDB `v9.0.8` (`w1_j`) — **28/28 (100%) Settled Wins, 27/28 FG Wins**

| idx | TreeDB BSON `raw` fg (**settled**) | TreeDB BSON `native` fg (**settled**) | TreeDB JSON `native` fg (**settled**) | TreeDB `template-v1` fg (**settled**) | MongoDB `w1_j` fg (settled) | TreeDB / MongoDB (fg / **settled**) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 562,588 (**453,192**) | 787,623 (**538,087**) | 679,317 (**523,194**) | 804,399 (**719,075**) | 580,925 (416,805) | 0.97x–1.38x / **1.09x–1.73x** |
| 1 | 746,140 (**591,049**) | 799,336 (**608,886**) | 785,613 (**621,761**) | 554,868 (**454,190**) | 256,561 (123,489) | 2.16x–3.12x / **3.68x–5.03x** |
| 2 | 686,774 (**517,503**) | 545,039 (**414,682**) | 756,338 (**590,181**) | 716,572 (**600,573**) | 218,410 (122,302) | 2.50x–3.46x / **3.39x–4.91x** |
| 4 | 389,295 (**295,273**) | 517,493 (**394,919**) | 569,221 (**422,868**) | 431,726 (**356,960**) | 273,909 (223,969) | 1.42x–2.08x / **1.32x–1.89x** |
| 8 | 474,291 (**335,551**) | 486,576 (**339,297**) | 429,785 (**300,112**) | 336,748 (**290,890**) | 162,675 (99,822) | 2.07x–2.99x / **2.91x–3.40x** |
| 16 | 178,705 (**114,601**) | 228,149 (**131,173**) | 223,146 (**119,734**) | 214,343 (**129,997**) | 97,507 (86,850) | 1.83x–2.34x / **1.32x–1.51x** |
| 32 | 113,768 (**76,181**) | 97,766 (**66,226**) | 91,202 (**52,061**) | 88,840 (**61,155**) | 45,136 (33,263) | 1.97x–2.52x / **1.57x–2.29x** |

### 2.2 `command_wal_relaxed` & `no_wal_fast` Highlights

- **`command_wal_relaxed` (`35/35`, `27/28` fg / `27/28` settled wins):** `idx=0` `bson_raw` `1,447,813` (`1.90x`) / `bson_native` `1,515,136` (`1,056k` settled, **`4.02x`**) / `json` `1,434,083` (`1,041k` settled, **`3.96x`**) / `template-v1` `1,415,642` (`1,095k` settled, **`4.17x`**); `idx=2` `json` **`5.15x`** settled (`828k` vs `161k`); `idx=8` up to **`4.05x`** fg (`754k` vs `186k`).
- **`no_wal_fast` (`35/35`, `28/28` fg / `28/28` settled wins — 100%):** `idx=0` `bson_native` **`2,004,659`** fg / **`1,405,824`** settled (**`2.57x`** MongoDB `546k`); `idx=1` up to **`3.31x`** fg (`1,717k`); `idx=2` up to **`3.72x`** fg (`1,558k`) / **`3.50x`** settled (`1,052k`); `idx=4` up to **`4.67x`** fg (`1,231k`) / **`5.02x`** settled (`662k`).

### 2.3 Concurrent Ping Control Sweep (`c=32` & `c=64`)

| tier | clients | TreeDB BSON `raw` | TreeDB BSON `native` | TreeDB JSON `native` | TreeDB `template-v1` | MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 32 | **900,620** (5.05x) | **2,191,399** (12.28x) | **2,083,410** (11.67x) | **2,064,134** (11.56x) | 178,512 |
| Relaxed | 64 | **892,492** (4.24x) | **2,205,682** (10.49x) | **2,025,317** (9.63x) | **1,990,277** (9.47x) | 210,272 |
| Fast | 32 | **690,984** (2.99x) | **2,251,774** (9.74x) | **2,025,707** (8.76x) | **2,039,298** (8.82x) | 231,272 |
| Fast | 64 | **903,650** (3.84x) | **2,186,871** (9.29x) | **2,254,222** (9.58x) | **2,259,380** (9.60x) | 235,359 |
| Durable | 32 | **948,442** (4.44x) | **2,340,089** (10.96x) | **2,060,327** (9.65x) | **2,135,293** (10.00x) | 213,594 |
| Durable | 64 | **869,587** (3.54x) | **2,112,481** (8.61x) | **2,051,883** (8.36x) | **2,230,701** (9.09x) | 245,390 |
