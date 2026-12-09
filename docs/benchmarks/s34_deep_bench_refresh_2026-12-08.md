# Sprint 34 Deep Benchmark Refresh — `1MM` `--tier large` (2026-12-08)

Full 3-tier `--tier large` (`1,000,000` primary docs, `106,000–250,000` adaptive producer-scaling docs, `250,000` reader/writer scaling docs) deep benchmark refresh on bare-metal `host111` (AMD Ryzen 7 9700X, 8 cores / 16 threads, Samsung SSD 990 EVO 2TB NVMe ext4, `linux/amd64`, Go `1.26.0`) at `main` commit `1cc623739` against Docker `mongo:latest` (`v9.0.8`) and SQLite (`sqlite_bench`).

This refresh validates the complete Sprint 34 Durable Perf & Reliability Sweep (`#6971`) across all **4 TreeDB specs** (`bson:driver-command-raw`, `bson:native-wire-tcp`, `json:native-wire-tcp`, `template-v1:native-wire-tcp`) and all **3 durability tiers** (`command_wal_relaxed`, `no_wal_fast`, `command_wal_durable`), achieving **105/105 clean matrix cells (`0` `code 16`, `0` `code 17`, `0` `code 18`, `0` warnings)** in **150.8 min** total (-25.6 min vs Sprint 33):

- **`#7014` / `#7015` (Hybrid `fixed → stream → fixed` Bulk Durable WAL):** Eliminated `2.1–2.6s` `ahead_wait` stalls and 2× NVMe zero-fill write amplification on bulk durable loads by rotating `>=32 KiB` bulk frames from the initial `4 MiB` `fixed` container to `bulk_pressure_stream` segments while returning to `4 MiB` `fixed` on forced/checkpoint rotations (zero regression on small durable `updateOne` `p50=2.21ms`, `w=16` `5,060 ops/s`). Eliminated `400–528 ms` p95 lock-convoy collapses in `durable` `InsertMany Producer Scaling` (`idx=2/4` now beat MongoDB at every producer count `p=1..16`; `p=16` jumped **2.3×–2.8×** with **4×–7×** lower p95) and lifted `durable` `idx=4..32` to 100% foreground wins (**1.47×–3.06×**) and up to **4.32×** settled wins.
- **`#6968` / `#7008` (Durable Group-Commit Coalescing):** Extended COW `runLeader` coalescing up to `1.5 ms` while `durableIntents > 0` with immediate drain wakeup.
- **`#6967` / `#7009` (Deferred Rotation `fdatasync`s under `ExternalCommandWAL`):** Deferred redundant background value-log/leaf-log rotation `fdatasync`s to `StableResourceSet.SyncThrough` / durability boundaries (`-54%` `fsync` time).
- **`#6969` / `#7010` (200× `native-wire-tcp` `tier1_find_and_modify` + Compact `template-v1` WAL):** Added direct `DocumentID` primary-key fast path for `FindAndModify`, lifting `native-wire-tcp` `tier1_find_and_modify` **226×–360×** (`relaxed` `bson` `77.3 -> 27,805 ops/s` = `1.03×` MongoDB, `fast` `bson` **`32,981 ops/s`** = **`1.26×`** MongoDB, `json` **`26,666 ops/s`** = **`1.02×`** MongoDB). Cut `template-v1` Command WAL bytes **-33%** (`TD1D` logging), lifting `relaxed idx=0` `template-v1` to **`1,447k`** fg / **`1,106k`** settled (**`3.46×`** MongoDB) and `relaxed idx=1` settled **+117%** (`259k -> 561k`, `1.49×` MongoDB).
- **`#6872` / `#7011` (`code 18` Elimination):** Fixed `prepareNativeEnginePhysicalBasisRefresh` handling of unflushed `DropCollection`/`CreateCollection`/`RenameCollection` catalog mutations, reaching **105/105 (100%)** clean matrix cells.

Persistent self-contained HTML reports for this run:

- [Relaxed WAL Deep Report (`command_wal_relaxed`)](deep_report_relaxed.html)
- [Fast No-WAL Deep Report (`no_wal_fast`)](deep_report_fast.html)
- [Durable WAL Deep Report (`command_wal_durable`)](deep_report_durable.html)

### Exact Invocation & Wall-Clock Runtime

| Sprint / Suite | Host / Scale | Relaxed | Fast | Durable | Total 3-Tier Runtime |
| --- | --- | ---: | ---: | ---: | ---: |
| Sprint 32 (`8da93fe3a`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **54.5 min** | **52.8 min** | **59.5 min** | **166.8 min** |
| Sprint 33 (`f5bca615b`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **59.0 min** | **54.3 min** | **63.1 min** | **176.4 min** |
| Sprint 34 (`1cc623739`) | `host111` Ryzen 7 9700X, `1,000,000` docs | **47.2 min** | **44.8 min** | **58.8 min** | **150.8 min** |

---

## 1. Indexed Collection Insert Workload (`1,000,000` docs, batch size `16,000`)

### 1.1 Two Secondary Indexes (`idx=2`)

| tier | engine / format | docs/sec | post-insert B/doc | `online_one_pass` / `VACUUM` B/doc | `full_leafgen_pack_gc` / `exhaustive` B/doc |
| --- | --- | ---: | ---: | ---: | ---: |
| Relaxed (`WAL NORMAL`) | TreeDB `template-v1` | **1,766,160** | **24.9** | **22.0** | **11.9** |
| Relaxed (`WAL NORMAL`) | TreeDB `BSON` | **1,405,481** | **29.6** | **22.8** | **13.8** |
| Relaxed (`WAL NORMAL`) | TreeDB `JSON` | **1,501,727** | **35.7** | **29.2** | **20.2** |
| Relaxed (`WAL NORMAL`) | SQLite native columns | 657,030 | 175.6 | 156.4 | — |
| Relaxed (`WAL NORMAL`) | SQLite JSON | 579,039 | 262.2 | 231.4 | — |
| Fast (`WAL OFF`) | TreeDB `template-v1` | **1,920,123** | **35.2** | **32.8** | **25.1** |
| Fast (`WAL OFF`) | TreeDB `BSON` | **2,057,190** | **36.3** | **34.2** | **13.8** |
| Fast (`WAL OFF`) | TreeDB `JSON` | **1,776,199** | **53.8** | **47.4** | **20.5** |
| Fast (`WAL OFF`) | SQLite native columns | 665,336 | 175.6 | 156.4 | — |
| Fast (`WAL OFF`) | SQLite JSON | 586,854 | 262.2 | 231.4 | — |
| Durable (`WAL FULL`) | TreeDB `template-v1` | **846,740** | **23.8** | **22.0** | **11.9** |
| Durable (`WAL FULL`) | TreeDB `BSON` | **851,789** | **24.6** | **22.8** | **13.8** |
| Durable (`WAL FULL`) | TreeDB `JSON` | **786,782** | **35.7** | **29.2** | **20.2** |
| Durable (`WAL FULL`) | SQLite native columns | 250,063 | 175.6 | 156.4 | — |
| Durable (`WAL FULL`) | SQLite JSON | 216,497 | 262.2 | 231.4 | — |

### 1.2 `0`, `1`, and `2` Secondary-Index Summary (`1,000,000` docs)

| tier | idx | TreeDB `template-v1` docs/s | TreeDB `BSON` docs/s | TreeDB `JSON` docs/s | SQLite native docs/s | SQLite JSON docs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | **3,516,174** | **3,374,958** | **3,961,965** | 1,177,856 | 1,430,001 |
| Relaxed | 1 | **2,423,655** | **2,364,625** | **2,198,769** | 916,590 | 802,568 |
| Relaxed | 2 | **1,766,160** | **1,405,481** | **1,501,727** | 657,030 | 579,039 |
| Fast | 0 | **7,183,908** | **6,605,020** | **7,830,854** | 1,145,869 | 1,416,431 |
| Fast | 1 | **2,403,846** | **2,628,812** | **2,513,826** | 909,918 | 816,993 |
| Fast | 2 | **1,920,123** | **2,057,190** | **1,776,199** | 665,336 | 586,854 |
| Durable | 0 | **1,581,778** | **1,314,233** | **1,690,331** | 711,744 | 800,000 |
| Durable | 1 | **1,030,397** | **1,135,074** | **1,028,066** | 381,534 | 272,628 |
| Durable | 2 | **846,740** | **851,789** | **786,782** | 250,063 | 216,497 |

---

## 2. Mongo API Full Sweep & Secondary-Index Scaling (`1,000,000` docs, standalone COW)

### 2.1 `InsertMany` Foreground & Settled Load Throughput (`idx=0..32`, 105/105 clean)

| tier | idx | TreeDB BSON `raw` fg (settled) | TreeDB BSON `native` fg (settled) | TreeDB JSON `native` fg (settled) | TreeDB `template-v1` fg (settled) | MongoDB `v9.0.8` fg (settled) | Raw Fg / Settled Ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 0 | 1,394,646 (**523,955**) | 1,510,954 (**1,065,842**) | 1,429,661 (**1,036,119**) | 1,446,679 (**1,105,683**) | 914,017 (319,690) | 1.53x / **1.64x** |
| Relaxed | 1 | 1,288,913 (**514,775**) | 1,410,750 (**549,358**) | 1,294,890 (**504,284**) | 714,714 (**561,360**) | 524,708 (376,365) | 2.46x / **1.37x** |
| Relaxed | 2 | 1,184,582 (**510,075**) | 1,260,630 (**470,383**) | 1,183,666 (**558,700**) | 1,214,687 (**542,513**) | 419,022 (303,233) | 2.83x / **1.68x** |
| Relaxed | 4 | 975,228 (**400,102**) | 1,038,592 (**401,672**) | 956,594 (**449,596**) | 537,894 (**413,305**) | 288,475 (129,055) | 3.38x / **3.10x** |
| Relaxed | 8 | 724,521 (**287,142**) | 741,863 (**264,440**) | 685,551 (**401,715**) | 540,959 (**328,774**) | 177,307 (98,272) | 4.09x / **2.92x** |
| Relaxed | 16 | 222,708 (**178,643**) | 298,425 (**193,431**) | 264,893 (**154,213**) | 295,545 (**195,080**) | 101,643 (73,917) | 2.19x / **2.42x** |
| Relaxed | 32 | 67,494 (**49,391**) | 75,925 (**60,442**) | 51,769 (**31,649**) | 105,323 (**65,267**) | 50,797 (42,798) | 1.33x / **1.15x** |
| Fast | 0 | 1,791,612 (**980,561**) | 1,996,286 (**1,059,788**) | 1,860,652 (**1,030,447**) | 1,629,071 (**1,076,582**) | 978,372 (518,436) | 1.83x / **1.89x** |
| Fast | 1 | 1,629,847 (**896,829**) | 1,696,457 (**911,796**) | 1,592,005 (**703,109**) | 1,472,226 (**867,284**) | 377,387 (159,693) | 4.32x / **5.62x** |
| Fast | 2 | 1,482,477 (**484,621**) | 1,559,914 (**818,726**) | 1,451,938 (**749,849**) | 1,333,716 (**832,416**) | 423,084 (312,387) | 3.50x / **1.55x** |
| Fast | 4 | 1,169,994 (**628,110**) | 1,224,788 (**648,598**) | 1,138,694 (**595,017**) | 731,849 (**590,062**) | 281,559 (148,717) | 4.16x / **4.22x** |
| Fast | 8 | 835,235 (**312,883**) | 809,594 (**318,760**) | 806,566 (**330,920**) | 442,768 (**310,376**) | 185,285 (92,947) | 4.51x / **3.37x** |
| Fast | 16 | 364,865 (**172,084**) | 314,154 (**146,350**) | 190,065 (**96,873**) | 210,162 (**138,224**) | 101,490 (61,088) | 3.60x / **2.82x** |
| Fast | 32 | 111,293 (**80,155**) | 99,827 (**67,206**) | 94,916 (**45,047**) | 111,104 (**61,234**) | 30,686 (27,576) | 3.63x / **2.91x** |
| Durable | 0 | 238,406 (**208,532**) | 783,458 (**631,809**) | 267,969 (**240,132**) | 793,487 (**702,292**) | 615,858 (442,630) | 0.39x / **0.47x** |
| Durable | 1 | 787,435 (**609,784**) | 250,605 (**213,504**) | 565,979 (**465,237**) | 357,378 (**329,770**) | 422,043 (214,050) | 1.87x / **2.85x** |
| Durable | 2 | 253,625 (**217,182**) | 277,677 (**235,151**) | 714,756 (**553,944**) | 354,004 (**325,926**) | 339,675 (285,053) | 0.75x / **0.76x** |
| Durable | 4 | 656,759 (**505,725**) | 647,613 (**444,160**) | 479,768 (**374,935**) | 648,497 (**541,622**) | 214,879 (125,494) | 3.06x / **4.03x** |
| Durable | 8 | 229,559 (**176,905**) | 287,012 (**200,243**) | 252,156 (**183,300**) | 286,163 (**233,590**) | 143,467 (124,333) | 1.60x / **1.42x** |
| Durable | 16 | 146,421 (**107,876**) | 155,372 (**133,868**) | 153,395 (**95,753**) | 179,479 (**125,505**) | 99,640 (69,359) | 1.47x / **1.56x** |
| Durable | 32 | 88,474 (**58,453**) | 92,701 (**62,455**) | 76,958 (**41,759**) | 91,871 (**62,900**) | 50,862 (45,384) | 1.74x / **1.29x** |

### 2.2 Durable `InsertMany` Producer Scaling (`250k` docs, `p=1..16`, `idx=0, 1, 2, 4`)

| idx | producers | TreeDB BSON `raw` (p95) | TreeDB BSON `native` (p95) | TreeDB JSON `native` (p95) | TreeDB `template-v1` (p95) | MongoDB `v9.0.8` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | **98,964** (12ms) | **94,252** (14ms) | **100,990** (13ms) | **96,389** (12ms) | 84,505 |
| 0 | 2 | **110,087** (34ms) | **176,859** (14ms) | **176,154** (14ms) | **145,466** (18ms) | 152,317 |
| 0 | 4 | **341,072** (15ms) | **271,518** (15ms) | **300,263** (15ms) | **244,329** (18ms) | 259,482 |
| 0 | 8 | **562,214** (17ms) | **476,507** (17ms) | **612,462** (16ms) | **470,976** (16ms) | 445,965 |
| 0 | 16 | **427,373** (76ms) | **358,828** (93ms) | **444,923** (57ms) | **434,199** (124ms) | 387,429 |
| 1 | 1 | **91,743** (14ms) | **89,081** (14ms) | **82,716** (16ms) | **90,013** (14ms) | 65,377 |
| 1 | 2 | **154,581** (15ms) | **156,492** (15ms) | **165,724** (14ms) | **159,383** (14ms) | 159,372 |
| 1 | 4 | **344,758** (15ms) | **277,373** (15ms) | **274,455** (15ms) | **258,715** (18ms) | 167,092 |
| 1 | 8 | **546,706** (17ms) | **480,810** (21ms) | **494,968** (21ms) | **476,755** (37ms) | 334,325 |
| 1 | 16 | **399,986** (62ms) | **289,354** (117ms) | **516,578** (45ms) | **271,016** (127ms) | 283,423 |
| 2 | 1 | **88,541** (14ms) | **81,940** (15ms) | **80,835** (16ms) | **80,883** (17ms) | 67,118 |
| 2 | 2 | **166,823** (13ms) | **139,633** (17ms) | **142,420** (16ms) | **132,421** (18ms) | 142,884 |
| 2 | 4 | **220,775** (33ms) | **208,908** (32ms) | **162,187** (47ms) | **184,959** (28ms) | 151,178 |
| 2 | 8 | **352,682** (47ms) | **413,709** (24ms) | **418,358** (22ms) | **397,798** (22ms) | 222,944 |
| 2 | 16 | **293,968** (89ms) | **474,652** (53ms) | **442,365** (60ms) | **353,559** (96ms) | 234,901 |
| 4 | 1 | **81,250** (16ms) | **79,856** (17ms) | **79,040** (16ms) | **80,941** (15ms) | 59,963 |
| 4 | 2 | **155,841** (15ms) | **162,183** (15ms) | **161,713** (15ms) | **140,564** (19ms) | 117,488 |
| 4 | 4 | **204,773** (26ms) | **192,116** (37ms) | **192,526** (32ms) | **180,467** (34ms) | 136,597 |
| 4 | 8 | **325,171** (51ms) | **341,800** (39ms) | **343,353** (35ms) | **360,709** (33ms) | 194,771 |
| 4 | 16 | **290,973** (78ms) | **206,196** (130ms) | **365,244** (51ms) | **318,534** (74ms) | 198,388 |

### 2.3 Concurrent Ping Control Sweep (`c=32` & `c=64`)

| tier | clients | TreeDB BSON `raw` | TreeDB BSON `native` | TreeDB JSON `native` | TreeDB `template-v1` | MongoDB `v9.0.8` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Relaxed | 32 | **581,679** (2.62x) | **2,174,589** (9.79x) | **2,140,253** (9.64x) | **2,114,736** (9.52x) | 222,082 |
| Relaxed | 64 | **768,978** (3.12x) | **2,092,861** (8.50x) | **1,902,208** (7.72x) | **2,384,350** (9.68x) | 246,308 |
| Fast | 32 | **728,812** (3.62x) | **2,369,828** (11.76x) | **2,351,783** (11.67x) | **2,180,445** (10.82x) | 201,484 |
| Fast | 64 | **744,533** (3.16x) | **2,058,906** (8.73x) | **1,934,310** (8.20x) | **1,999,771** (8.48x) | 235,817 |
| Durable | 32 | **586,657** (3.01x) | **2,190,811** (11.24x) | **2,051,114** (10.53x) | **2,276,973** (11.69x) | 194,852 |
| Durable | 64 | **745,776** (3.20x) | **2,094,834** (8.98x) | **2,106,539** (9.03x) | **1,968,824** (8.44x) | 233,365 |
