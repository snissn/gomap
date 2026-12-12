# TreeDB deep benchmarks · December 12, 2026

[Measured revision `ed5ec52c2`](https://github.com/snissn/gomap/commit/ed5ec52c2b6dfe87c622d9a82261bcf200090773) · [Durable HTML](deep_report_durable.html) · [Relaxed HTML](deep_report_relaxed.html) · [Fast HTML](deep_report_fast.html) · [Insert timings (CSV)](deep_bench_inserts_2026-12-12.csv)

We loaded one million documents into TreeDB and MongoDB 9.0.8 through
the same MongoDB driver. With durable writes and two extra indexes, the
load through the last client reply measured **1,057,058 vs 364,086
docs/s**. Counting the final flush, the rates were **738,415 vs 288,546 docs/s (2.56×)**.
The embedded JSON test with two indexes measured **1,016,673 docs/s**
for TreeDB and **207,211 docs/s** for SQLite with WAL and FULL sync.

TreeDB led in 20 of the 21 matched driver comparisons in each timing
window. MongoDB led with Durable and zero extra indexes. The full sweep
measured each configuration once. We [repeated the two-index Durable load](#repeating-durable-inserts)
to check how much the result varies. The three tiers change write guarantees.
Use a single row to compare the two engines and compare like timing windows.

[Compared with December 11](#change-since-december-11), TreeDB handled
more documents per second in 13 of 21 configurations through the last
reply. Only 5 improved when we counted the final flush. With two extra
indexes and 32 readers, ID lookups fell by 28–29% across all three
policies. The builds and drive conditions both changed.

## MongoDB API inserts

TreeDB ran in standalone mode. Both systems used `driver-command-raw`,
eight producers and 400 batches of 2,500 prebuilt documents. We kept
the 32 extra payload fields fixed. Every row includes the `_id` key and
the `age_1` range index. “Extra indexes” counts additions, starting with
unique `email` and then `city`. [Index definitions](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/cmd/mongo_gateway_bench/main.go#L4365-L4410)

TreeDB used compressed roots and asynchronous index flushing. The
[effective collection settings](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/cmd/mongo_gateway_bench/main.go#L4483-L4501)
included a 256,000-document flush threshold and up to four queued units.
A client can receive a reply while index work continues. The two timing
windows show how much work remains at the end of a load.

- **Reply** measures documents per second through the last client acknowledgement.
- **Settled** also counts TreeDB `FlushAll()` and `Checkpoint()` or MongoDB `fsync:1`. Both rates use the same inserts. [Timing code](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/cmd/mongo_gateway_bench/main.go#L3766-L3828)
- **Ratio** divides TreeDB throughput by MongoDB throughput for that window. Above 1× favors TreeDB.

Durable requests journal acknowledgement on MongoDB. Relaxed and Fast
use `w:1` with `j` [left unset](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/cmd/mongo_gateway_bench/main.go#L2020-L2046).
The generated HTML labels this as `j:false`. That label means the client
did not request a journal acknowledgement. MongoDB retains its normal
journaling behavior. Fast disables the TreeDB
write-ahead log, so persistence guarantees differ.

### Durable · `command_wal_durable` vs MongoDB `w:1, j:true`

| Extra indexes | TreeDB reply | MongoDB reply | Ratio | TreeDB settled | MongoDB settled | Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 412,415 | 558,289 | 0.74× | 263,020 | 397,866 | 0.66× |
| 1 | 395,071 | 201,527 | 1.96× | 245,738 | 113,122 | 2.17× |
| 2 | 1,057,058 | 364,086 | 2.90× | 738,415 | 288,546 | 2.56× |
| 4 | 264,097 | 165,153 | 1.60× | 226,226 | 97,621 | 2.32× |
| 8 | 255,585 | 142,766 | 1.79× | 216,856 | 86,297 | 2.51× |
| 16 | 418,076 | 91,310 | 4.58× | 231,658 | 64,349 | 3.60× |
| 32 | 138,206 | 46,861 | 2.95× | 84,182 | 42,422 | 1.98× |

### Relaxed · `command_wal_relaxed` vs MongoDB `w:1`

| Extra indexes | TreeDB reply | MongoDB reply | Ratio | TreeDB settled | MongoDB settled | Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,063,076 | 693,922 | 2.97× | 467,044 | 186,581 | 2.50× |
| 1 | 1,858,760 | 473,091 | 3.93× | 461,998 | 145,455 | 3.18× |
| 2 | 1,669,312 | 430,651 | 3.88× | 453,910 | 318,809 | 1.42× |
| 4 | 1,304,733 | 285,447 | 4.57× | 944,340 | 126,467 | 7.47× |
| 8 | 819,176 | 180,456 | 4.54× | 325,133 | 98,374 | 3.31× |
| 16 | 288,332 | 100,968 | 2.86× | 154,832 | 61,441 | 2.52× |
| 32 | 146,129 | 41,257 | 3.54× | 90,614 | 36,265 | 2.50× |

### Fast · `no_wal_fast` vs MongoDB `w:1`

| Extra indexes | TreeDB reply | MongoDB reply | Ratio | TreeDB settled | MongoDB settled | Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,600,222 | 966,333 | 2.69× | 1,325,194 | 543,796 | 2.44× |
| 1 | 2,229,521 | 442,939 | 5.03× | 1,192,847 | 138,607 | 8.61× |
| 2 | 2,005,790 | 413,321 | 4.85× | 478,628 | 301,516 | 1.59× |
| 4 | 1,626,448 | 288,056 | 5.65× | 355,293 | 126,524 | 2.81× |
| 8 | 963,284 | 184,764 | 5.21× | 561,047 | 96,952 | 5.79× |
| 16 | 349,672 | 98,276 | 3.56× | 171,126 | 58,636 | 2.92× |
| 32 | 124,614 | 48,408 | 2.57× | 63,179 | 40,692 | 1.55× |

### Where the time went

For two extra indexes, elapsed times below are client time plus final
flush time. Durations are in milliseconds, rounded independently.

| Policy | Extra indexes | TreeDB (ms) | MongoDB (ms) |
| --- | ---: | ---: | ---: |
| Durable | 2 | 946.0 + 408.2 = 1,354.3 | 2,746.6 + 719.0 = 3,465.7 |
| Relaxed | 2 | 599.0 + 1,604.0 = 2,203.1 | 2,322.1 + 814.6 = 3,136.7 |
| Fast | 2 | 498.6 + 1,590.7 = 2,089.3 | 2,419.4 + 897.1 = 3,316.6 |

For example, the relaxed TreeDB run with two extra indexes took 599 ms
to acknowledge and 1,604 ms to flush. The four-index load took longer
to acknowledge (766 ms) but flushed in 293 ms. That smaller flush explains
why the settled rate rose. A single run cannot establish that adding
indexes speeds up the load. The [CSV](deep_bench_inserts_2026-12-12.csv) records both intervals and
the measured rates for every client and format in the full sweep.

### Durable journal writes

The Durable run also recorded how often TreeDB synced its command log
during the load. These are [file sync counters](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/TreeDB/db/command_wal_stats.go#L339-L341)
from the [insert phase](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/cmd/mongo_gateway_bench/main.go#L3840-L3866) for
the same BSON driver calls. Sync time sums the durations of the calls.
It can overlap work by other writers and must **not** be added to reply
time. The last column is the separate final flush.

| Extra indexes | Sync calls | Total sync (ms) | Mean per sync (ms) | Reply (ms) | Flush (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 53 | 1,695.4 | 32.0 | 2,424.7 | 1,377.3 |
| 1 | 51 | 1,774.4 | 34.8 | 2,531.2 | 1,538.2 |
| 2 | 50 | 221.6 | 4.4 | 946.0 | 408.2 |
| 4 | 52 | 2,815.5 | 54.1 | 3,786.5 | 633.9 |
| 8 | 52 | 2,654.1 | 51.0 | 3,912.6 | 698.8 |
| 16 | 57 | 344.7 | 6.0 | 2,391.9 | 1,924.8 |
| 32 | 92 | 2,416.5 | 26.3 | 7,235.6 | 4,643.4 |

All TreeDB loads in the full sweep reported zero command log sync
errors. Relaxed and Fast recorded zero command log file syncs during
these inserts. Other files and the final checkpoint can still incur I/O.
The CSV leaves these TreeDB-specific counters empty for MongoDB.

### Change since December 11

The [December 11 reports](https://github.com/snissn/gomap/blob/7ff64ec04d88b8b98fff139831c12a6267900801/docs/benchmarks/s36_deep_bench_refresh_2026-12-11.md) measured [`3534291fa`](https://github.com/snissn/gomap/commit/3534291fa338df217253dddca26931408db214b8).
The [25 intervening commits](https://github.com/snissn/gomap/compare/3534291fa338df217253dddca26931408db214b8...ed5ec52c2b6dfe87c622d9a82261bcf200090773)
include work on the BSON command log, buffer ownership, index construction
and bulk merges. The report harness and MongoDB benchmark client were
unchanged. All 20 commands in each HTML report match the previous run
apart from output paths. The same drive started at 76% usage this time,
compared with 95–96% previously. Storage conditions can affect sync times.
One run per configuration cannot isolate the effect of each optimization.

The MongoDB baseline moved too. With one extra index, Durable TreeDB
fell from 275,956 to 245,738 docs/s including the final flush. MongoDB
fell from 299,714 to 113,122. TreeDB led that comparison despite its
own lower throughput.

Here are both engines with **two extra indexes and the final flush**.
Changes compare the same configuration across dates, with December 11
as the denominator. All rates are documents per second.

| Policy | Engine | Dec 11 settled | Dec 12 settled | Change |
| --- | --- | ---: | ---: | ---: |
| Durable | TreeDB | 280,287 | 738,415 | +163.4% |
| Durable | MongoDB | 286,135 | 288,546 | +0.8% |
| Relaxed | TreeDB | 674,370 | 453,910 | -32.7% |
| Relaxed | MongoDB | 171,748 | 318,809 | +85.6% |
| Fast | TreeDB | 663,124 | 478,628 | -27.8% |
| Fast | MongoDB | 294,361 | 301,516 | +2.4% |

The next table shows **TreeDB** at each index count, through the
last reply and including the final flush.

| Policy | Extra indexes | Dec 11 reply | Dec 12 reply | Change | Dec 11 settled | Dec 12 settled | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Durable | 0 | 559,849 | 412,415 | -26.3% | 425,251 | 263,020 | -38.1% |
| Durable | 1 | 463,891 | 395,071 | -14.8% | 275,956 | 245,738 | -11.0% |
| Durable | 2 | 455,115 | 1,057,058 | +132.3% | 280,287 | 738,415 | +163.4% |
| Durable | 4 | 440,387 | 264,097 | -40.0% | 248,649 | 226,226 | -9.0% |
| Durable | 8 | 329,501 | 255,585 | -22.4% | 243,422 | 216,856 | -10.9% |
| Durable | 16 | 339,153 | 418,076 | +23.3% | 262,140 | 231,658 | -11.6% |
| Durable | 32 | 153,087 | 138,206 | -9.7% | 95,866 | 84,182 | -12.2% |
| Relaxed | 0 | 1,650,498 | 2,063,076 | +25.0% | 879,268 | 467,044 | -46.9% |
| Relaxed | 1 | 1,480,231 | 1,858,760 | +25.6% | 616,866 | 461,998 | -25.1% |
| Relaxed | 2 | 1,374,174 | 1,669,312 | +21.5% | 674,370 | 453,910 | -32.7% |
| Relaxed | 4 | 1,147,408 | 1,304,733 | +13.7% | 587,792 | 944,340 | +60.7% |
| Relaxed | 8 | 778,114 | 819,176 | +5.3% | 436,899 | 325,133 | -25.6% |
| Relaxed | 16 | 359,688 | 288,332 | -19.8% | 203,854 | 154,832 | -24.0% |
| Relaxed | 32 | 173,293 | 146,129 | -15.7% | 108,980 | 90,614 | -16.9% |
| Fast | 0 | 2,191,251 | 2,600,222 | +18.7% | 668,885 | 1,325,194 | +98.1% |
| Fast | 1 | 1,947,455 | 2,229,521 | +14.5% | 737,450 | 1,192,847 | +61.8% |
| Fast | 2 | 1,773,084 | 2,005,790 | +13.1% | 663,124 | 478,628 | -27.8% |
| Fast | 4 | 1,421,485 | 1,626,448 | +14.4% | 595,526 | 355,293 | -40.3% |
| Fast | 8 | 893,605 | 963,284 | +7.8% | 438,306 | 561,047 | +28.0% |
| Fast | 16 | 258,582 | 349,672 | +35.2% | 176,266 | 171,126 | -2.9% |
| Fast | 32 | 325,389 | 124,614 | -61.7% | 129,468 | 63,179 | -51.2% |

### Repeating durable inserts

How typical was the two-index result? After the three complete runs, we
repeated **just the Durable insert workload** on the same machine, with
a freshly started MongoDB container for every pair. Six runs per TreeDB
build give the following medians in documents per second. The range shows
the slowest and fastest TreeDB run including the flush.

| TreeDB revision | Reply | Settled | Settled range | MongoDB settled | Mean sync (ms)¹ |
| --- | ---: | ---: | ---: | ---: | ---: |
| [`3534291fa`](https://github.com/snissn/gomap/commit/3534291fa338df217253dddca26931408db214b8) | 527,196 | 297,649 | 239,999–495,280 | 104,414 | 18.3 |
| [`ed5ec52c2`](https://github.com/snissn/gomap/commit/ed5ec52c2b6dfe87c622d9a82261bcf200090773) | 795,605 | 505,259 | 200,765–849,921 | 216,487 | 13.3 |
| [`d7df5f99a`](https://github.com/snissn/gomap/commit/d7df5f99acad0ab8695fcac9fd2c8ed8b7041e38) | 478,323 | 293,865 | 228,949–733,304 | 191,070 | 27.3 |

¹ For each million-document load we divided total sync time by the number of syncs.
The table shows the median of those six averages per build.

The [previous build](https://github.com/snissn/gomap/commit/3534291fa338df217253dddca26931408db214b8)
reached 297,649 docs/s in this check. The [report build](https://github.com/snissn/gomap/commit/ed5ec52c2b6dfe87c622d9a82261bcf200090773)
reached 505,259 (+69.7%). We also checked a [later revision](https://github.com/snissn/gomap/commit/d7df5f99acad0ab8695fcac9fd2c8ed8b7041e38)
that includes changes to checkpoint writeback. It reached 293,865 docs/s
(-41.8% against the report build). Only the middle revision produced
the three HTML reports.

The report build beat the previous build after the flush in 5 of the
six blocks. Compare those medians with the one-off change from 280,287
to 738,415 docs/s (+163.4%) in the full runs. The latter spans two days
with different amounts of free disk space.

The six report-build runs split into two groups. The three faster loads
sustained 697,801–849,921 docs/s with 4.5–4.9 ms per log sync. The other
three sustained 200,765–312,717 docs/s with 21.8–36.8 ms per sync.
The median falls between the groups. Even the unchanged MongoDB image
produced very different medians across the three sets of runs. These
results show substantial variation on this drive.

We ran six blocks of three builds in the orders A B C, C B A, B C A,
A C B, C A B, B A C (A, B and C follow the table). That places each
revision first, second and last twice. [All 18 pairs](deep_bench_durable_repeats_2026-12-12.csv) include
the measured times and raw JSON digests. Drive state can vary even between
adjacent pairs. The samples do not identify the effect of any one patch.

To repeat one pair, check out the revision and run the same
[comparison script](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/scripts/mongo_gateway_compare.sh)
with the MongoDB image below. The seven ping tests still precede the
load. This skips native transports and the later read and update sweeps.

```sh
TREEDB_OPEN_MODE=standalone TREEDB_MAINTENANCE=full TREEDB_PROFILE=command_wal_durable \
MONGO_WRITE_CONCERN=w1_j TREEDB_SPECS=bson:driver-command-raw \
MONGO_CLIENT_MODES=driver-command-raw BATCH_SIZE=2500 INSERT_PRODUCERS=8 \
MONGO_MAX_POOL_SIZE=128 MONGO_MAX_CONNECTING=32 PREBUILD_DOCUMENTS=true \
PHASE_MAX_DURATION=3s PHASE_MIN_OPS=1000 PHASE_HARD_MAX_DURATION=15s \
CELL_TIMEOUT=300s CLEAN_CELL_DATA_AFTER_MEASURE=true \
./scripts/mongo_gateway_compare.sh --docs 1000000 --indexes 2 \
  --doc-extra-index-fields 32 --reads 0 --range-reads 0 --updates 0 \
  --range-index --ping-sweep 1,2,4,8,16,32,64 --mongo-mode docker \
  --mongo-image mongo@sha256:f3ab7aaf2a3e69494655e418eb450569a0bb6a1a913c3dc624245a0000bfaf4b \
  --mongo-compact true --timeout 240m
```

### How long an insert batch took

Fast improved at the client reply through 16 extra indexes. At 32, it
fell from 325,389 to 124,614 docs/s. Some batches took much longer
before the final checkpoint even started. The 95th percentile rose
from 88 ms to 775 ms and the 99th percentile reached 2.55 s. The final
flush then added another 7.80 s to the 8.02 s client interval.

These are [individual batch times](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/cmd/mongo_gateway_bench/main.go#L8216-L8335)
in microseconds for TreeDB, measured over 400 calls of 2,500 documents
each. Eight producers overlapped, so the batch times do not add up to
the elapsed load time. The [CSV](deep_bench_inserts_2026-12-12.csv) includes the corresponding
MongoDB latencies and all index counts.

| Policy | Extra indexes | Dec 11 p95 | Dec 12 p50 | Dec 12 p95 | Dec 12 p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Durable | 2 | 98,563 | 17,446 | 25,809 | 34,347 |
| Durable | 16 | 83,195 | 41,555 | 77,222 | 105,912 |
| Durable | 32 | 453,429 | 64,857 | 364,082 | 1,981,239 |
| Relaxed | 2 | 22,574 | 11,131 | 18,876 | 22,733 |
| Relaxed | 16 | 91,864 | 30,024 | 75,591 | 1,656,528 |
| Relaxed | 32 | 509,949 | 31,089 | 914,190 | 1,893,848 |
| Fast | 2 | 17,668 | 9,281 | 15,635 | 19,761 |
| Fast | 16 | 84,943 | 29,896 | 68,947 | 1,211,336 |
| Fast | 32 | 87,847 | 33,806 | 775,359 | 2,553,417 |

### Other changes at two indexes

The first three operations for each policy use the same MongoDB driver as
the insert sweep and two extra indexes. Their rates are operations per
second. The last two rows cover the separate embedded collection test
with two secondary indexes, in documents per second. The change column
compares TreeDB against its own December 11 rate.

| Policy | Operation | TreeDB Dec 11 | TreeDB Dec 12 | Change | MongoDB Dec 11 | MongoDB Dec 12 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Durable | ID lookup, 32 readers | 194,733 | 138,570 | -28.8% | 76,667 | 76,250 |
| Durable | Age range, 32 readers | 242,070 | 241,399 | -0.3% | 41,682 | 42,070 |
| Durable | ID update, 16 writers | 6,922 | 6,637 | -4.1% | 2,441 | 2,383 |
| Durable | Embedded BSON insert | 1,168,361 | 887,311 | -24.1% | — | — |
| Durable | Embedded JSON insert | 948,767 | 1,016,673 | +7.2% | — | — |
| Relaxed | ID lookup, 32 readers | 196,828 | 139,608 | -29.1% | 75,825 | 75,110 |
| Relaxed | Age range, 32 readers | 241,107 | 240,975 | -0.1% | 41,622 | 41,322 |
| Relaxed | ID update, 16 writers | 143,146 | 141,535 | -1.1% | 59,760 | 59,753 |
| Relaxed | Embedded BSON insert | 1,386,001 | 1,814,553 | +30.9% | — | — |
| Relaxed | Embedded JSON insert | 1,370,802 | 1,633,987 | +19.2% | — | — |
| Fast | ID lookup, 32 readers | 194,693 | 140,944 | -27.6% | 76,145 | 75,223 |
| Fast | Age range, 32 readers | 239,213 | 242,604 | +1.4% | 41,531 | 41,181 |
| Fast | ID update, 16 writers | 170,369 | 173,505 | +1.8% | 60,271 | 59,706 |
| Fast | Embedded BSON insert | 1,542,734 | 1,998,801 | +29.6% | — | — |
| Fast | Embedded JSON insert | 1,402,131 | 1,824,485 | +30.1% | — | — |

## Reads, updates and filters

Both systems used the durable two-extra-index dataset and the same MongoDB driver.
With 32 readers, TreeDB handled 138,570 ID lookups/s at 379 µs p95 and
MongoDB handled 76,250 at 739 µs. The OR filter with negation produced
70 vs 2,519 ops/s and 131,398 vs 441 µs p95.

| Operation | TreeDB ops/s | MongoDB ops/s | TreeDB p95 (µs) | MongoDB p95 (µs) |
| --- | ---: | ---: | ---: | ---: |
| ID lookup, 1 reader | 28,108 | 26,814 | 89 | 46 |
| ID lookup, 32 readers | 138,570 | 76,250 | 379 | 739 |
| Email lookup, 1 reader | 24,971 | 25,353 | 93 | 48 |
| Email lookup, 32 readers | 120,370 | 62,175 | 448 | 869 |
| Age range, 1 reader | 31,590 | 23,006 | 35 | 50 |
| Age range, 32 readers | 241,399 | 42,070 | 240 | 1,208 |
| Update by ID, 1 writer | 464 | 341 | 2,313 | 6,545 |
| Update by ID, 16 writers | 6,637 | 2,383 | 2,513 | 8,732 |
| Email prefix | 11,452 | 15,400 | 156 | 73 |
| Array element match | 811 | 2,012 | 1,976 | 581 |
| Array and age filters | 165 | 145 | 7,515 | 9,709 |
| OR with negation | 70 | 2,519 | 131,398 | 441 |

The first eight rows use the concurrent phases, including the single-client
controls. The [Durable preset](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/scripts/treedb_benchmark_run_report.sh#L459-L473)
requests 4,000 concurrent writes per phase. Relaxed and Fast request
100,000. All three request 100,000 concurrent reads per phase.
Age ranges return up to ten documents. Updates change a field
outside the indexes. The last four rows use one client and up to 500
queries per phase. The harness caps steady-state phases at three seconds
after a minimum of 1,000 operations, with a 15-second hard limit.
Completed counts can differ. The harness [calculates p95](https://github.com/snissn/gomap/blob/ed5ec52c2b6dfe87c622d9a82261bcf200090773/cmd/mongo_gateway_bench/main.go#L8552-L8578)
from each operation’s call times and reports it in whole microseconds.

## Native TreeDB inserts

These clients use `native-wire-tcp`. Each cell gives **reply / settled**
in docs/s. This isolates the three TreeDB formats from the BSON driver
comparisons above.

| Policy | Extra indexes | BSON | JSON | template-v1 |
| --- | ---: | ---: | ---: | ---: |
| Durable | 0 | 1,493,376 / 929,109 | 1,144,297 / 780,063 | 288,671 / 245,862 |
| Durable | 1 | 1,349,700 / 874,342 | 360,093 / 245,679 | 995,261 / 802,569 |
| Durable | 2 | 373,699 / 233,954 | 1,017,267 / 686,625 | 320,603 / 238,021 |
| Durable | 4 | 503,555 / 377,560 | 363,100 / 281,814 | 246,094 / 220,597 |
| Durable | 8 | 310,994 / 220,694 | 364,676 / 227,691 | 223,863 / 189,213 |
| Durable | 16 | 303,149 / 160,879 | 207,278 / 117,162 | 156,767 / 106,790 |
| Durable | 32 | 94,503 / 63,042 | 122,439 / 51,453 | 91,575 / 46,434 |
| Relaxed | 0 | 2,825,484 / 633,169 | 2,008,779 / 1,080,296 | 1,513,386 / 985,086 |
| Relaxed | 1 | 2,258,048 / 1,168,104 | 1,737,636 / 426,953 | 1,378,891 / 961,500 |
| Relaxed | 2 | 2,124,388 / 442,191 | 1,551,650 / 1,102,932 | 1,074,638 / 425,937 |
| Relaxed | 4 | 1,593,187 / 1,051,462 | 1,114,477 / 636,690 | 454,212 / 408,244 |
| Relaxed | 8 | 908,932 / 331,234 | 683,483 / 219,022 | 531,485 / 273,622 |
| Relaxed | 16 | 209,426 / 138,994 | 188,753 / 98,967 | 259,949 / 132,920 |
| Relaxed | 32 | 165,425 / 71,447 | 87,068 / 36,469 | 140,290 / 74,721 |
| Fast | 0 | 4,024,454 / 1,601,095 | 2,425,866 / 871,825 | 1,891,181 / 1,325,331 |
| Fast | 1 | 3,012,682 / 1,427,442 | 2,290,454 / 1,210,929 | 1,611,542 / 1,100,944 |
| Fast | 2 | 2,701,786 / 1,290,685 | 1,831,813 / 1,026,913 | 1,446,276 / 954,782 |
| Fast | 4 | 2,024,708 / 446,208 | 1,480,835 / 1,054,334 | 1,160,799 / 516,321 |
| Fast | 8 | 1,086,938 / 472,317 | 902,547 / 342,237 | 371,255 / 316,528 |
| Fast | 16 | 287,990 / 151,872 | 259,102 / 121,728 | 364,122 / 150,102 |
| Fast | 32 | 173,637 / 96,170 | 90,882 / 45,079 | 121,160 / 63,394 |

## Embedded collections and SQLite

Each row loaded one million documents in batches of 16,000. The index
count belongs to the embedded collection test. The MongoDB sweep’s fixed
range index does not apply here. Values are **docs/s (post-insert bytes/doc)**.
SQLite used WAL with FULL, NORMAL and OFF synchronous settings for Durable,
Relaxed and Fast respectively. Storage is measured before optional
compaction or VACUUM.

| Policy | Indexes | TreeDB template-v1 | TreeDB BSON | TreeDB JSON | SQLite columns | SQLite JSON |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Durable | 0 | 2,363,507 (13.8) | 2,721,088 (14.4) | 2,630,887 (14.9) | 745,712 (100.0) | 810,373 (146.3) |
| Durable | 1 | 1,649,893 (16.3) | 1,740,947 (17.2) | 1,362,212 (22.6) | 349,650 (148.9) | 252,589 (227.3) |
| Durable | 2 | 1,261,193 (24.1) | 887,311 (25.4) | 1,016,673 (35.7) | 233,973 (175.6) | 207,211 (262.2) |
| Relaxed | 0 | 3,589,375 (22.8) | 3,641,661 (24.1) | 4,045,307 (24.7) | 1,195,600 (100.0) | 1,448,646 (146.3) |
| Relaxed | 1 | 2,335,357 (29.6) | 2,454,590 (31.0) | 2,248,201 (40.0) | 920,810 (148.9) | 814,332 (227.3) |
| Relaxed | 2 | 1,901,502 (39.4) | 1,814,553 (40.7) | 1,633,987 (58.0) | 654,022 (175.6) | 579,710 (262.2) |
| Fast | 0 | 7,535,795 (17.9) | 7,331,378 (19.4) | 8,103,728 (19.4) | 1,164,144 (100.0) | 1,408,252 (146.3) |
| Fast | 1 | 2,364,625 (25.4) | 2,292,526 (26.8) | 2,011,668 (35.8) | 904,159 (148.9) | 803,213 (227.3) |
| Fast | 2 | 2,064,836 (34.9) | 1,998,801 (36.5) | 1,824,485 (53.8) | 668,003 (175.6) | 583,771 (262.2) |

### Large collection appendix

TreeDB insert throughput in docs/s, zero secondary indexes. This separate
appendix skips SQLite and exhaustive compaction. The run records
`sqlite.skipped` and `exhaustive_compact_required`. One-pass maintenance
is partial, including in the million-document test. Only the larger
insert rates are compared here.

| Policy | Documents | template-v1 | BSON | JSON |
| --- | ---: | ---: | ---: | ---: |
| Durable | 5,000,000 | 1,188,213 | 1,783,167 | 1,411,433 |
| Relaxed | 10,000,000 | 2,008,839 | 1,901,864 | 2,139,037 |
| Fast | 10,000,000 | 5,820,722 | 5,109,862 | 9,250,694 |

## Raw key-value engine

The durable HTML file also contains a separate `unified-bench` run over
800,000 mixed-length keys and 128-byte values. The profiles in this section
are `wal_on_fast` and `fast`. “Checkpoint” means a checkpoint **between**
tests. Values are operations per second.

| Operation | WAL on, checkpoint | WAL on, no checkpoint | Fast, checkpoint | Fast, no checkpoint |
| --- | ---: | ---: | ---: | ---: |
| Sequential Write | 1,298,357 | 144,476 | 3,692,569 | 3,741,405 |
| Random Write | 1,207,164 | 205,357 | 3,095,976 | 2,905,316 |
| Dataset Write Random | 1,265,517 | 217,039 | 3,533,999 | 3,029,096 |
| Dataset Write Sorted | 176,871 | 47,251 | 2,966,263 | 2,679,405 |
| Batch Write | 4,359,681 | 4,137,425 | 9,191,328 | 10,883,249 |
| Batch Write Steady | 521,590 | 180,465 | 1,619,618 | 2,269,629 |
| Batch Random | 3,024,094 | 3,616,081 | 4,252,488 | 4,347,567 |
| Batch Delete | 3,852,556 | 2,978,354 | 3,917,697 | 3,456,163 |
| Batch Small Seq | 439,227 | 564,678 | 3,657,039 | 2,971,199 |
| Random Delete | 369,106 | 596,736 | 3,118,677 | 2,730,727 |
| Random Read | 661,015 | 658,053 | 830,387 | 823,669 |
| Random Read Parallel | 7,228,633 | 4,414,865 | 10,644,312 | 10,833,324 |
| Random Read Parallel Acquire Snapshot | 1,791,879 | 3,785,683 | 6,469,385 | 6,401,757 |
| Random Read Batch | 1,240,923 | 4,555,968 | 5,713,862 | 5,522,809 |
| Full Scan | 10,086,243 | 12,412,172 | 12,524,871 | 10,975,140 |
| Prefix Scan | 2,202,981 | 6,044,367 | 2,097,146 | 5,255,372 |

## Client paths and concurrency

### One-million-document client load

Here the harness removes the fixed age index and the 32 extra payload
fields. Each column gives foreground BSON docs/s with eight producers
and batches of 2,500. Both driver columns use `driver-command-raw`.
The last two columns use TreeDB’s native protocol over TCP or in process.

| Policy | Indexes | TreeDB driver | MongoDB driver | TreeDB TCP | TreeDB in process |
| --- | ---: | ---: | ---: | ---: | ---: |
| Durable | 0 | 2,277,033 | 720,038 | 2,326,707 | 2,142,061 |
| Durable | 1 | 1,769,703 | 524,354 | 1,815,229 | 2,043,283 |
| Durable | 2 | 1,514,505 | 362,820 | 1,465,904 | 1,641,987 |
| Relaxed | 0 | 5,733,396 | 2,124,126 | 6,099,813 | 6,410,396 |
| Relaxed | 1 | 4,025,698 | 675,541 | 4,179,325 | 4,270,079 |
| Relaxed | 2 | 3,260,000 | 510,277 | 3,168,500 | 3,237,077 |
| Fast | 0 | 6,832,489 | 2,120,840 | 7,165,382 | 7,693,752 |
| Fast | 1 | 4,575,199 | 657,418 | 4,761,980 | 4,958,456 |
| Fast | 2 | 3,640,565 | 501,005 | 3,430,483 | 3,618,917 |

### Producer scaling

The raw BSON driver sent batches of 1,000 with 32 extra payload fields and
no fixed age index. All rates are docs/s. Compare producer counts within one index count.
At two indexes the load is 250,000 documents. At 32 it is 106,000. The
durable sweep ends at 16 producers.

| Policy | Indexes | Producers | TreeDB reply | MongoDB reply | TreeDB settled | MongoDB settled |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Durable | 2 | 1 | 102,229 | 72,117 | 84,737 | 54,709 |
| Durable | 2 | 2 | 134,834 | 121,434 | 114,054 | 78,467 |
| Durable | 2 | 4 | 570,481 | 207,847 | 415,842 | 157,662 |
| Durable | 2 | 8 | 437,232 | 288,809 | 276,673 | 152,315 |
| Durable | 2 | 16 | 943,380 | 358,360 | 588,918 | 216,756 |
| Durable | 32 | 1 | 103,630 | 16,142 | 88,923 | 14,576 |
| Durable | 32 | 2 | 154,661 | 27,863 | 125,864 | 23,005 |
| Durable | 32 | 4 | 135,661 | 40,503 | 84,929 | 27,197 |
| Durable | 32 | 8 | 154,866 | 51,162 | 97,070 | 35,203 |
| Durable | 32 | 16 | 244,538 | 39,087 | 169,802 | 29,956 |
| Relaxed | 2 | 1 | 782,906 | 181,421 | 524,399 | 140,859 |
| Relaxed | 2 | 2 | 1,294,251 | 311,519 | 726,867 | 201,549 |
| Relaxed | 2 | 4 | 1,726,467 | 469,999 | 476,784 | 105,207 |
| Relaxed | 2 | 8 | 1,845,853 | 598,996 | 858,779 | 297,113 |
| Relaxed | 2 | 16 | 1,779,102 | 492,025 | 810,204 | 261,148 |
| Relaxed | 2 | 32 | 1,716,716 | 449,310 | 476,197 | 235,628 |
| Relaxed | 32 | 1 | 141,614 | 20,163 | 112,718 | 17,686 |
| Relaxed | 32 | 2 | 244,408 | 31,690 | 172,579 | 25,722 |
| Relaxed | 32 | 4 | 338,704 | 48,615 | 139,709 | 35,324 |
| Relaxed | 32 | 8 | 366,866 | 48,294 | 235,499 | 34,406 |
| Relaxed | 32 | 16 | 333,797 | 38,881 | 146,037 | 22,899 |
| Relaxed | 32 | 32 | 345,328 | 40,508 | 229,721 | 30,307 |
| Fast | 2 | 1 | 997,099 | 178,785 | 344,994 | 77,600 |
| Fast | 2 | 2 | 1,663,776 | 311,290 | 849,055 | 201,597 |
| Fast | 2 | 4 | 2,175,227 | 477,791 | 468,227 | 119,332 |
| Fast | 2 | 8 | 2,267,983 | 600,145 | 951,119 | 301,025 |
| Fast | 2 | 16 | 2,176,421 | 474,528 | 721,502 | 254,600 |
| Fast | 2 | 32 | 2,091,744 | 445,386 | 387,006 | 103,772 |
| Fast | 32 | 1 | 142,040 | 19,987 | 117,579 | 17,564 |
| Fast | 32 | 2 | 248,461 | 31,919 | 182,391 | 25,857 |
| Fast | 32 | 4 | 349,822 | 48,396 | 148,132 | 29,109 |
| Fast | 32 | 8 | 336,707 | 48,700 | 229,479 | 34,709 |
| Fast | 32 | 16 | 365,294 | 40,525 | 238,519 | 25,424 |
| Fast | 32 | 32 | 371,562 | 40,051 | 165,397 | 30,421 |

### Ping control

These are protocol round trips per second at zero extra indexes in the
million-document sweep. They measure client and server overhead without
a document lookup.

| Policy | Clients | TreeDB ping/s | MongoDB ping/s |
| --- | ---: | ---: | ---: |
| Durable | 32 | 683,317 | 217,950 |
| Durable | 64 | 922,955 | 265,256 |
| Relaxed | 32 | 588,035 | 213,544 |
| Relaxed | 64 | 758,821 | 229,694 |
| Fast | 32 | 508,299 | 212,648 |
| Fast | 64 | 791,959 | 235,393 |

## Coverage and checks

All three reports contain seven sections. All 63 commands succeeded, 21 per policy.
The HTML status table captures the first 20 because the last command
writes that file. We checked the renderer exit in each command log and
verified that the saved copy matched its output byte for byte.

The first four numeric columns count individual gateway runs, including
the MongoDB baselines. The last counts rows of phase comparisons. We
checked 1,360 raw gateway results against 6,812 comparison rows
across the three modes. The full sweeps alone cover 105 loads, with five
client and format combinations at each of seven index counts per mode.

| Policy | Full sweep | Client load | Producers | Readers and writers | Comparison rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Durable | 35 | 45 | 175 | 165 | 2,148 |
| Relaxed | 35 | 45 | 210 | 180 | 2,332 |
| Fast | 35 | 45 | 210 | 180 | 2,332 |

- Producer scaling uses batches of 1,000. The load is 250,000 documents
  through eight extra indexes, 205,000 at 16 and 106,000 at 32.
- Reader and writer scaling uses 250,000 documents and zero to two extra
  indexes. Readers scale from 1 to 32. The producer and writer sweeps stop
  at 16 for Durable and 32 for the other two modes.
- The scaling and client-load sections cover other client paths. Their
  peaks are excluded from the matched driver comparison.
- TreeDB uses full maintenance for zero to two extra indexes and
  checkpoint-only maintenance at four and above. At four or more extra
  indexes, MongoDB runs additional operations after the load. This makes
  the final disk usage figures unsuitable for a direct comparison.

### Profiling limits

Short phases sometimes ended before the CPU sampler recorded a sample.
The profiler also detects traces it cannot analyze. Treat those phases
as throughput measurements only. The last two columns count profiler
advisories. Each collection profile includes five checked artifacts.

| Policy | Files checked | Collection profiles | No CPU samples | Unanalyzed traces |
| --- | ---: | ---: | ---: | ---: |
| Durable | 853 | 12 | 16 | 4 |
| Relaxed | 905 | 12 | 16 | 4 |
| Fast | 905 | 12 | 16 | 4 |

The collection producer recorded zero route fallbacks in its production
path checks. Other counters, including cold builds and reads falling back
to `ReadAt`, were nonzero in the gateway runs. The collection appendix
limitations above still apply.

## Reproduce this run

Both systems ran on the same host in sequence. We used an AMD Ryzen 7 9700X (8 cores, 16 threads), a Samsung 990 EVO 2 TB
NVMe drive with ext4, Linux amd64 and Go 1.26.0 with cgo enabled. All runs
used a clean checkout of `ed5ec52c2b6dfe87c622d9a82261bcf200090773`.
The Docker image tagged `mongo:latest` was checked before each run and
reported MongoDB 9.0.8. Its digest was
`mongo@sha256:f3ab7aaf2a3e69494655e418eb450569a0bb6a1a913c3dc624245a0000bfaf4b`.

| Policy | Start UTC | End UTC | Seconds |
| --- | ---: | ---: | ---: |
| Relaxed | 18:10:02 | 19:04:33 | 3,271 |
| Fast | 19:04:34 | 19:55:15 | 3,041 |
| Durable | 19:55:16 | 20:56:35 | 3,679 |

From that revision, use a fresh output directory and the pinned MongoDB
image. The original run verified the local tag against that digest. This
equivalent command selects the digest directly.

```bash
set -eu
export GOWORK=off GOFLAGS=-p=2
unset GOMAXPROCS
out=$(mktemp -d)
for tier in relaxed fast durable; do
  bash scripts/treedb_benchmark_run_report.sh \
    --tier large --durability-tier "$tier" \
    --mongo-treedb-open-mode standalone \
    --mongo-image mongo@sha256:f3ab7aaf2a3e69494655e418eb450569a0bb6a1a913c3dc624245a0000bfaf4b \
    --timeout 240m \
    --title "TreeDB Deep Benchmark Report ($tier, 1MM, main@ed5ec52c2)" \
    --out "$out/$tier" \
    --persist-html "$out/deep_report_${tier}.html"
done
```

The repository updates the three HTML files in place. To recover this run later,
open this note in its December 12 revision before following the links. These
hashes identify those exact files. A rerun will produce different timestamps
and timings.

| File | SHA-256 |
| --- | --- |
| [deep_report_durable.html](deep_report_durable.html) | `92db373a04c82b0ef3cc58f1ff6f4d5170b3581da942f19b46f43c8b52ad5ce9` |
| [deep_report_relaxed.html](deep_report_relaxed.html) | `df9f5e6a84b90d3fb54a9faa426c94ae42779bb1bc3623fc7e616f6d446ce675` |
| [deep_report_fast.html](deep_report_fast.html) | `585d39381f6d25719cfed6057e19010e2ff35ee8433b3c3eeddeac1e36c3c9ab` |
