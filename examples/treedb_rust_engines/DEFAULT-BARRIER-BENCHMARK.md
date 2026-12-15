# Rust TreeDB vs redb and Fjall: default-barrier replay

The same **byte-identical** SHA-256-verified executable pair from the [first hosted comparison](HOSTED-BENCHMARK.md) was exported from the draft [hosted replay build](https://github.com/snissn/gomap/actions/runs/47255158432) and executed on our separate Linux AMD EPYC 9V74 VM. Both widths again completed 18 total engine trials, 72 combined checked reopen boundaries and six fresh-process SIGKILL recovery cases. Identical logical data and ABI/sync rules; no Go runtime in the pure-Rust peer executable.

[Summary, executable hashes, mount and recovery](default-barrier-results.json) · [128 B per-call raw](default-barrier-raw-128.json.gz) · [4 KiB per-call raw](default-barrier-raw-4096.json.gz).

## What carried over

- TreeDB still led synced single updates, deletes, mixed atomic 64-row batches and sustained mixed throughput at both widths. Its mixed lead over redb narrowed to about **26% at 128 B** and **15% at 4 KiB**. TreeDB had the lowest mixed p99 at both widths on this host.

- The read tradeoff also held: Fjall led 128-byte points, redb led 4-KiB points and both range sizes. On 4-KiB records, Fjall led the initial batch load, and both peers beat TreeDB’s 64-row update rate.

- The small-record resource gap remained large. With 128-byte values redb closed around 2.37 MiB allocated versus TreeDB 19.79 MiB; reopened RSS was about 5.70 versus 128.17 MiB. For 4-KiB values disk allocations were much closer, while TreeDB still had higher reopened RSS than both peers.

- This is a different CPU/VM and block device, not a controlled A/B that isolates the effect of the mount flag. The effective kernel options before and after were **barrier, data=ordered, commit=5** on /dev/vdb ext4, with no nobarrier. [Linux documents barrier as ext4’s default](https://docs.kernel.org/admin-guide/ext4.html); the virtual backing device’s real power-loss behavior was not measured. Successful sync acknowledgments and process recovery are not hardware power-cut certification.

- The loaded values were **2 MiB and 64 MiB** before index, WAL and key bytes vs **9.73 GiB guest RAM** (largest workload below 0.65% of MemTotal). Thus this is still a warm/cache-fitting workload.

## 128 B values

| Operation | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Synced batch load (rows) | 264,417 | 83,002 | 117,489 |
| Synced single updates | 6,661 | 4,018 | 2,457 |
| Synced 64-row updates (rows) | 307,226 | 184,496 | 111,101 |
| Warm point reads | 847,577 | 1,248,906 | 1,776,279 |
| Warm 64-row scans (rows) | 5,703,646 | 9,519,419 | 3,925,351 |
| Synced deletes | 6,729 | 4,155 | 2,720 |
| Atomic mixed batches (rows) | 239,636 | 192,429 | 123,912 |
| Mixed 90/8/2 (operations) | 50,418 | 40,093 | 23,479 |

Throughput is the median of engine-call rates. Mixed wall rates (with the common byte oracle), TreeDB/redb/Fjall: **49,925 / 39,810 / 23,354 ops/s**.

| Operation | TreeDB p50 / p99 (µs) | redb p50 / p99 (µs) | Fjall p50 / p99 (µs) |
|---|---:|---:|---:|
| Synced batch load (rows) | 193.66 / 996.75 | 657.30 / 1576.19 | 514.84 / 910.55 |
| Synced single updates | 127.16 / 377.06 | 220.42 / 570.44 | 384.00 / 1225.76 |
| Synced 64-row updates (rows) | 197.22 / 469.34 | 322.95 / 1009.20 | 572.45 / 1243.34 |
| Warm point reads | 1.04 / 1.84 | 0.74 / 1.05 | 0.54 / 0.82 |
| Warm 64-row scans (rows) | 10.09 / 42.27 | 6.57 / 18.29 | 15.74 / 33.65 |
| Synced deletes | 129.54 / 343.53 | 213.86 / 467.07 | 345.32 / 751.51 |
| Atomic mixed batches (rows) | 177.43 / 1080.88 | 315.56 / 510.43 | 502.03 / 637.01 |
| Mixed 90/8/2 (operations) | 2.61 / 233.44 | 1.11 / 318.39 | 1.62 / 544.07 |

Latency is per request, not per row. Few mixed batches per trial mean the corresponding empirical p99 is not a stable tail estimate.

| Resource at final boundary | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Closed allocated disk (MiB) | 19.79 | 2.37 | 4.61 |
| Closed apparent disk (MiB) | 19.74 | 2.36 | 4.58 |
| Reopened RSS (MiB) | 128.17 | 5.70 | 11.05 |
| Process peak RSS (MiB) | 128.18 | 5.70 | 11.05 |
| Initial Open (ms) | 27.67 | 2.34 | 9.10 |
| Final settle (ms) | 51.05 | 0.00 | 0.10 |
| Final close (ms) | 1.63 | 1.25 | 2.74 |
| Final reopen (ms) | 41.23 | 0.17 | 55.53 |

## 4 KiB values

| Operation | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Synced batch load (rows) | 49,741 | 28,776 | 66,631 |
| Synced single updates | 4,899 | 3,635 | 2,529 |
| Synced 64-row updates (rows) | 59,789 | 69,572 | 66,471 |
| Warm point reads | 474,897 | 573,872 | 406,555 |
| Warm 64-row scans (rows) | 785,192 | 1,100,992 | 518,109 |
| Synced deletes | 5,474 | 4,061 | 2,607 |
| Atomic mixed batches (rows) | 96,561 | 75,788 | 77,047 |
| Mixed 90/8/2 (operations) | 38,428 | 33,515 | 21,854 |

Throughput is the median of engine-call rates. Mixed wall rates (with the common byte oracle), TreeDB/redb/Fjall: **36,782 / 32,395 / 21,349 ops/s**.

| Operation | TreeDB p50 / p99 (µs) | redb p50 / p99 (µs) | Fjall p50 / p99 (µs) |
|---|---:|---:|---:|
| Synced batch load (rows) | 1077.19 / 5394.48 | 1729.73 / 6184.72 | 904.74 / 2337.50 |
| Synced single updates | 176.97 / 627.91 | 249.25 / 625.93 | 375.44 / 715.91 |
| Synced 64-row updates (rows) | 895.32 / 4860.93 | 868.08 / 1755.28 | 868.84 / 2184.75 |
| Warm point reads | 1.87 / 3.43 | 1.67 / 2.21 | 2.40 / 3.85 |
| Warm 64-row scans (rows) | 64.59 / 276.57 | 52.44 / 124.66 | 123.05 / 199.22 |
| Synced deletes | 157.46 / 488.90 | 215.63 / 612.39 | 360.44 / 825.58 |
| Atomic mixed batches (rows) | 592.81 / 1088.72 | 786.99 / 1397.31 | 764.86 / 1534.38 |
| Mixed 90/8/2 (operations) | 4.27 / 274.90 | 2.27 / 363.33 | 2.73 / 567.21 |

Latency is per request, not per row. Few mixed batches per trial mean the corresponding empirical p99 is not a stable tail estimate.

| Resource at final boundary | TreeDB via C | redb | Fjall |
|---|---:|---:|---:|
| Closed allocated disk (MiB) | 124.52 | 129.76 | 116.30 |
| Closed apparent disk (MiB) | 124.45 | 136.00 | 116.27 |
| Reopened RSS (MiB) | 192.68 | 116.41 | 93.77 |
| Process peak RSS (MiB) | 192.85 | 135.24 | 93.77 |
| Initial Open (ms) | 26.04 | 2.30 | 9.27 |
| Final settle (ms) | 81.48 | 0.00 | 0.09 |
| Final close (ms) | 3.57 | 4.27 | 4.28 |
| Final reopen (ms) | 101.59 | 0.32 | 58.53 |

All six local crash checks verified the complete expected insert/update/delete state in a fresh process after four acknowledged sync operations and SIGKILL (no clean close). Local ptrace was disallowed, so syscall evidence is from the identical binaries’ [hosted traces](HOSTED-BENCHMARK.md), not separately observed on this volume. See [reproduction commands](README.md).
