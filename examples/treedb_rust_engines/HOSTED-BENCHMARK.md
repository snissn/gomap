# Rust TreeDB vs redb and Fjall: hosted results

The same native Rust driver ran TreeDB via the unchanged #6104 Go/C binding, redb 5.0.1, and Fjall 3.1.13. The native Rust peers used a separate binary with no Go runtime. Both used Rust 1.100.1; the TreeDB archive used Go 1.26.0. The benchmark-only C companion handles deletes, mixed atomic batches, 4-KiB scans and TreeDB checkpoints. Point reads, pure puts and 128-byte scans use #6104.

Evidence: [exact hosted run](https://github.com/snissn/gomap/actions/runs/47254129728), [raw timing, crash and syscall artifact](https://github.com/snissn/gomap/actions/runs/47254129728/artifacts/15802593312), [committed summary and file checksums](hosted-results.json), and [Cargo lockfile](Cargo.lock).

## Scope and takeaway

- TreeDB led single updates, deletes and sustained mixed throughput at both widths. It did not lead reads: Fjall won 128-byte point reads; redb won 4-KiB point reads and both scan sizes. Fjall led initial 4-KiB batch load, while redb narrowly led 4-KiB batch updates.

- This was a block-backed /dev/sda1 ext4 filesystem, **mounted with nobarrier, data=writeback, and journal_async_commit**. Each engine acknowledged only after its selected sync path, and tracing observed their sync syscalls. **These write rates don't establish hardware-cache flush ordering or power-loss durability.** Killed-process reopen is a separate test, not a power-loss test.

- Each trial loaded 16,384 rows: **2 MiB at 128 B; 64 MiB at 4 KiB** before keys, index and WAL. GitHub [advertises 16 GB RAM](https://docs.github.com/en/actions/reference/runners/github-hosted-runners#standard-github-hosted-runners-for-public-repositories) for this public x64 Ubuntu label; the run did not record guest MemTotal. The larger raw dataset was below 0.5% of that advertised RAM. These are warm/cache-fitting results, not out-of-core reads.

- Three rotations per width, one caller, stock engine caches. Ranges start inclusively and request up to 64 rows. All timed reads return owned bytes. After load and mutations, 32,768 mixed operations are split into two verified windows. Four settle/close/reopen boundaries verify values and deleted-key misses. No forced compaction; disk measures each engine's ordinary state at the same lifecycle point.

## 128 B values

| Operation | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Synced batch load (rows) | 296,209 | 140,821 | 198,498 |
| Synced single updates | 10,990 | 3,033 | 5,059 |
| Synced 64-row updates (rows) | 405,539 | 133,560 | 193,440 |
| Warm point reads | 650,208 | 1,008,997 | 1,420,352 |
| Warm 64-row scans (rows) | 4,372,074 | 7,756,404 | 3,609,074 |
| Synced deletes | 11,349 | 2,614 | 5,191 |
| Atomic mixed batches (rows) | 447,954 | 215,975 | 199,632 |
| Mixed 90/8/2 (operations) | 81,722 | 29,113 | 47,381 |

Rows or operations per second, median of engine-call rates. Mixed end-to-end rates including byte generation and checks, TreeDB/redb/Fjall: **80,184 / 28,912 / 46,789 ops/s**.

| Operation | TreeDB p50 / p99 (µs) | redb p50 / p99 (µs) | Fjall p50 / p99 (µs) |
|---|---:|---:|---:|
| Synced batch load (rows) | 164.88 / 1482.02 | 433.44 / 877.64 | 290.97 / 440.49 |
| Synced single updates | 81.05 / 175.12 | 191.94 / 640.08 | 185.29 / 346.62 |
| Synced 64-row updates (rows) | 151.91 / 295.21 | 282.59 / 1675.04 | 319.77 / 530.39 |
| Warm point reads | 1.38 / 3.29 | 0.96 / 1.27 | 0.68 / 1.00 |
| Warm 64-row scans (rows) | 13.54 / 25.99 | 8.03 / 17.08 | 17.47 / 26.42 |
| Synced deletes | 80.87 / 205.06 | 192.81 / 1077.91 | 181.08 / 359.37 |
| Atomic mixed batches (rows) | 133.82 / 202.31 | 274.44 / 480.42 | 307.12 / 1079.39 |
| Mixed 90/8/2 (operations) | 3.65 / 104.43 | 1.39 / 246.01 | 1.63 / 225.55 |

Latency is per request, not per row; the shortest batch sample does not resolve a stable p99.

| Resource at final boundary | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Closed allocated disk (MiB) | 19.79 | 2.36 | 4.61 |
| Closed apparent disk (MiB) | 19.74 | 2.36 | 4.58 |
| Reopened RSS (MiB) | 125.25 | 6.86 | 12.43 |
| Process peak RSS (MiB) | 125.25 | 6.86 | 12.43 |
| Initial Open (ms) | 19.38 | 1.24 | 6.22 |
| Final settle (ms) | 31.75 | 0.00 | 0.00 |
| Final close (ms) | 1.39 | 0.87 | 2.75 |
| Final reopen (ms) | 24.18 | 0.18 | 57.64 |

## 4 KiB values

| Operation | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Synced batch load (rows) | 53,546 | 33,741 | 62,713 |
| Synced single updates | 8,675 | 2,462 | 3,805 |
| Synced 64-row updates (rows) | 55,846 | 60,272 | 57,032 |
| Warm point reads | 441,256 | 593,726 | 370,971 |
| Warm 64-row scans (rows) | 671,816 | 1,458,330 | 467,942 |
| Synced deletes | 11,695 | 2,699 | 5,283 |
| Atomic mixed batches (rows) | 107,977 | 62,673 | 84,446 |
| Mixed 90/8/2 (operations) | 62,007 | 25,582 | 33,010 |

Rows or operations per second, median of engine-call rates. Mixed end-to-end rates including byte generation and checks, TreeDB/redb/Fjall: **57,382 / 24,800 / 31,652 ops/s**.

| Operation | TreeDB p50 / p99 (µs) | redb p50 / p99 (µs) | Fjall p50 / p99 (µs) |
|---|---:|---:|---:|
| Synced batch load (rows) | 978.99 / 5353.27 | 1842.31 / 2957.63 | 987.40 / 1606.78 |
| Synced single updates | 103.54 / 305.28 | 230.01 / 907.44 | 246.10 / 496.84 |
| Synced 64-row updates (rows) | 982.28 / 2478.90 | 925.92 / 1804.21 | 1076.41 / 1567.37 |
| Warm point reads | 2.14 / 4.40 | 1.63 / 2.77 | 2.96 / 4.42 |
| Warm 64-row scans (rows) | 93.17 / 123.50 | 43.11 / 61.27 | 142.03 / 202.70 |
| Synced deletes | 79.24 / 177.86 | 208.39 / 932.47 | 180.59 / 342.51 |
| Atomic mixed batches (rows) | 558.83 / 1727.51 | 842.99 / 3218.89 | 735.90 / 960.49 |
| Mixed 90/8/2 (operations) | 5.04 / 133.08 | 2.10 / 291.52 | 2.21 / 345.36 |

Latency is per request, not per row; the shortest batch sample does not resolve a stable p99.

| Resource at final boundary | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Closed allocated disk (MiB) | 124.52 | 129.76 | 116.30 |
| Closed apparent disk (MiB) | 124.45 | 136.00 | 116.27 |
| Reopened RSS (MiB) | 193.28 | 117.60 | 95.08 |
| Process peak RSS (MiB) | 194.99 | 136.39 | 95.08 |
| Initial Open (ms) | 17.99 | 1.18 | 5.81 |
| Final settle (ms) | 30.97 | 0.00 | 0.00 |
| Final close (ms) | 2.30 | 6.13 | 3.72 |
| Final reopen (ms) | 83.16 | 0.20 | 87.12 |

14,064 live rows remain in every lane. Disk includes WAL and ordinary lifecycle files. Settle is a TreeDB checkpoint, redb’s already-durable immediate root (no extra write), or a Fjall journal sync (not compaction). RSS includes engine caches and the common harness, but not the Go runtime in either pure-Rust peer.

Separate 128-byte tracing observed TreeDB fsync and fdatasync, redb mainly fdatasync, and Fjall fsync. All six engine/width SIGKILL tests reopened in a fresh process and verified exact inserts, updates and removals after **four acknowledged sync requests per case**. These are OS-level checks, not guarantees on power loss.

A [same-binary replay on a separate default-barrier volume](DEFAULT-BARRIER-BENCHMARK.md) is a distinct control, not pooled with these results.
