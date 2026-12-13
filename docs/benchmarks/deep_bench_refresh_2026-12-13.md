# TreeDB Deep Benchmark Refresh — December 13, 2026

This note records the December 13, 2026 three-tier deep benchmark run of
[`snissn/gomap`](https://github.com/snissn/gomap) at clean `main` revision
[`a42566b373226223857d56adb5befe034c04f7eb`](https://github.com/snissn/gomap/commit/a42566b373226223857d56adb5befe034c04f7eb)
(`a42566b37`), comparing TreeDB against MongoDB 9.0.8 (Docker) and SQLite WAL
across **Durable**, **Relaxed**, and **Fast** write policies on the same
bare-metal NVMe host.

All three standalone HTML reports are refreshed in place:

- [Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`, SQLite WAL / `FULL`)](deep_report_durable.html)
- [Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`, SQLite WAL / `NORMAL`)](deep_report_relaxed.html)
- [Fast (`no_wal_fast` vs. MongoDB `w:1`, SQLite WAL / `OFF`)](deep_report_fast.html)

Structured CSVs for all 105 million-document insert loads and the 6-run Durable
repeat check:

- [All 105 insert loads (CSV)](deep_bench_inserts_2026-12-13.csv)
- [Six Durable two-index repeat pairs (CSV)](deep_bench_durable_repeats_2026-12-13.csv)

## Summary of 1M BSON inserts (`driver-command-raw`)

Both engines received 1,000,000 BSON documents in 400 batches of 2,500 from 8
concurrent producers via the MongoDB driver (`driver-command-raw`). Every cell
retains `_id` and the `age_1` range index in addition to the listed extra
secondary indexes. **Foreground** stops at the last client acknowledgement;
**Settled** includes post-load `FlushAll()` + `Checkpoint()` (TreeDB) or
`fsync:1` (MongoDB).

### Durable (`command_wal_durable` vs. MongoDB `w:1, j:true`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 393,015 | 270,087 | 1.46× | 206,077 | 224,469 | 0.92× |
| 1 | 615,387 | 339,514 | 1.81× | 313,016 | 252,496 | 1.24× |
| 2 | 548,747 | 336,833 | 1.63× | 295,372 | 218,915 | 1.35× |
| 4 | 556,228 | 171,700 | 3.24× | 423,285 | 101,881 | 4.15× |
| 8 | 261,263 | 119,665 | 2.18× | 213,680 | 73,014 | 2.93× |
| 16 | 255,326 | 91,428 | 2.79× | 178,241 | 62,238 | 2.86× |
| 32 | 94,620 | 42,126 | 2.25× | 61,305 | 31,502 | 1.95× |

### Relaxed (`command_wal_relaxed` vs. MongoDB `w:1`)

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1,821,773 | 930,279 | 1.96× | 665,908 | 550,396 | 1.21× |
| 1 | 1,639,731 | 469,816 | 3.49× | 615,996 | 168,924 | 3.65× |
| 2 | 1,534,782 | 280,852 | 5.46× | 484,945 | 116,413 | 4.17× |
| 4 | 1,252,519 | 282,883 | 4.43× | 904,474 | 242,913 | 3.72× |
| 8 | 1,006,602 | 174,546 | 5.77× | 367,152 | 86,826 | 4.23× |
| 16 | 343,002 | 97,775 | 3.51× | 170,570 | 86,097 | 1.98× |
| 32 | 127,267 | 51,220 | 2.48× | 77,424 | 34,138 | 2.27× |

### Fast (`no_wal_fast` vs. MongoDB `w:1`)

Fast disables TreeDB's write-ahead log while MongoDB remains on `w:1` with
journaling enabled, so durability guarantees differ.

| Extra indexes | TreeDB foreground | MongoDB foreground | FG ratio | TreeDB settled | MongoDB settled | Settled ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,214,755 | 1,023,066 | 2.16× | 593,057 | 507,582 | 1.17× |
| 1 | 1,846,756 | 510,164 | 3.62× | 1,355,976 | 140,749 | 9.63× |
| 2 | 1,870,133 | 424,559 | 4.40× | 505,731 | 293,563 | 1.72× |
| 4 | 1,537,896 | 276,373 | 5.56× | 536,803 | 119,028 | 4.51× |
| 8 | 1,136,264 | 181,476 | 6.26× | 491,477 | 108,276 | 4.54× |
| 16 | 333,284 | 103,567 | 3.22× | 176,155 | 59,032 | 2.98× |
| 32 | 184,146 | 34,726 | 5.30× | 93,802 | 28,524 | 3.29× |

## Change since December 12

Compared with the [December 12 refresh](deep_bench_refresh_2026-12-12.md)
(`ed5ec52c2`), `a42566b37` incorporates Wave 3, Wave 4, and `#7408` fixes for
durable write-ahead log batching, raw BSON fast paths, partitioned Tier-2 scans,
and raw engine `BatchWrite` / `Iterator` hot paths:

- **Durable two-index repeat median:** TreeDB settled throughput rose **+50.8%**
  from 505,259 to **761,890 docs/s** (reply median **1,166,803 docs/s**,
  +46.7%), beating MongoDB's 218,049 docs/s repeat median by **3.49×**.
- **Durable BSON reads and Tier-2 filters (`idx=2`, `driver-command-raw`):**
  - `ID lookup · 32 readers`: **205,773** vs. 138,570 ops/s on Dec 12 (**+48.5%**, 2.69× MongoDB's 76,387).
  - `OR with negation`: **1,461** vs. 70 ops/s on Dec 12 (**20.9×** faster).
  - `Array element match`: **936** vs. 210 ops/s on Dec 12 (**4.46×** faster).
  - `Array and age filters`: **199** vs. 146 ops/s on Dec 12 (**+36.3%**, ahead of MongoDB's 152).
- **Raw TreeDB engine (`unified-bench`, 800k keys):**
  - `Batch Write` jumped **+50.7% to +53.3%** (`wal_on_fast` checkpoint: 4,359,681 → **6,570,287 ops/s**; `fast` no-checkpoint: 10,883,249 → **16,683,989 ops/s**).
  - `Full Scan` (`fast` checkpoint) reached **11,868,321 ops/s** and `Random Read (Parallel)` reached **10,946,854 ops/s**.
- **High-index Fast inserts (`idx=32`):** TreeDB foreground rose **+47.8%**
  (124,614 → **184,146 docs/s**, 5.30× MongoDB) and settled rose **+44.1%**
  (65,103 → **93,802 docs/s**, 3.29× MongoDB), with batch p95 dropping from
  775 ms to **107 ms**.
- **Single-sweep NVMe variance on Durable `idx=0..2`:** In the single full
  Durable run, `idx=0..2` followed `collections_fast_10m` directly and hit the
  Samsung 990 EVO's 19–24 ms/fsync TLC-folding regime (`206k / 313k / 295k`
  settled). Both TreeDB and MongoDB slowed during that window (MongoDB `idx=0`
  settled dropped from 398k on Dec 12 to 224k). The dedicated 6-run repeat check
  below quantifies both regimes on the exact same build.

### Repeating durable inserts

After the three full sweeps, we repeated **just the Durable two-index insert
workload** (`idx=2`, 1,000,000 BSON documents, `driver-command-raw`) six times
on `a42566b37`, starting a fresh MongoDB 9.0.8 container for every pair.
[All 6 pairs](deep_bench_durable_repeats_2026-12-13.csv) include exact timings,
sync counts, and raw JSON SHA-256 digests.

| Revision | TreeDB reply median | TreeDB settled median | TreeDB settled range | MongoDB settled median | MongoDB settled range | TreeDB mean sync (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [`a42566b37`](https://github.com/snissn/gomap/commit/a42566b373226223857d56adb5befe034c04f7eb) | 1,166,803 | 761,890 | 258,150–779,276 | 218,049 | 112,107–292,235 | 4.3 |

Five of the six runs hit the fast 4.2–4.4 ms/sync SLC regime (752,878–779,276
settled docs/s). Run 4 hit the 19.7 ms/sync TLC-folding regime (258,150 settled
docs/s vs. MongoDB's 112,107 docs/s in the same pair — still 2.30× faster).

### Embedded collections vs. SQLite (1M docs, 2 indexes)

| Policy | TreeDB template-v1 | TreeDB BSON | TreeDB JSON | SQLite native | SQLite JSON |
| --- | ---: | ---: | ---: | ---: | ---: |
| Durable (`command_wal_durable` / `WAL FULL`) | 1,045,478 | 1,115,698 | 653,168 | 257,599 | 217,865 |
| Relaxed (`command_wal_relaxed` / `WAL NORMAL`) | 1,792,115 | 1,413,028 | 1,373,061 | 666,223 | 573,723 |
| Fast (`no_wal_fast` / `WAL OFF`) | 2,042,067 | 1,978,631 | 1,830,831 | 662,691 | 573,723 |

## Reproduce this run

All three tiers ran sequentially on the same bare-metal Linux amd64 host: AMD
Ryzen 7 9700X (8 cores, 16 threads), 29 GiB RAM, Samsung 990 EVO 2 TB NVMe SSD
(ext4, 74–76% full at run starts), Go 1.26.0 with cgo enabled, and pinned
MongoDB 9.0.8 Docker image
`mongo@sha256:f3ab7aaf2a3e69494655e418eb450569a0bb6a1a913c3dc624245a0000bfaf4b`.
All three runs used an isolated clean checkout of
`a42566b373226223857d56adb5befe034c04f7eb` (`HEAD == origin/main`).

| Policy | Start UTC | End UTC | Seconds |
| --- | ---: | ---: | ---: |
| Durable | 19:03:03 | 20:03:53 | 3,650 |
| Relaxed | 21:08:27 | 21:56:11 | 2,864 |
| Fast | 22:23:46 | 23:09:13 | 2,727 |

```bash
set -eu
export GOWORK=off GOFLAGS=-p=2
unset GOMAXPROCS
out=$(mktemp -d)
for tier in durable relaxed fast; do
  bash scripts/treedb_benchmark_run_report.sh \
    --tier large --durability-tier "$tier" \
    --mongo-treedb-open-mode standalone \
    --mongo-image mongo@sha256:f3ab7aaf2a3e69494655e418eb450569a0bb6a1a913c3dc624245a0000bfaf4b \
    --timeout 240m \
    --title "TreeDB Deep Benchmark Report ($tier, 1MM, main@a42566b37)" \
    --out "$out/$tier" \
    --persist-html "$out/deep_report_${tier}.html"
done
```

| File | SHA-256 |
| --- | --- |
| [deep_report_durable.html](deep_report_durable.html) | `0e4ce537e4cd3772cd2e2e2a43f1d11b8c97aa046d0dc2dd39588bc9cd97ac08` |
| [deep_report_relaxed.html](deep_report_relaxed.html) | `d16f5a0417385f1fe7f77f525992194939e8e20debcbb96f9f8bee7ecff5a98f` |
| [deep_report_fast.html](deep_report_fast.html) | `00c93b3f10b488a2993622a09ec7600ac860c37b5208cad0ff9fc9c300af4f0d` |
