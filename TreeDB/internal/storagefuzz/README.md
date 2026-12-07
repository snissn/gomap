# TreeDB `storagefuzz` Suite

`TreeDB/internal/storagefuzz` is TreeDB's stateful, oracle-backed fuzzing, crash-recovery, `-race` concurrency, fault-injection, and physical-maintenance verification harness. All tests exercise TreeDB through its public Go API and verify exact parity against an in-memory reference model (`Model`) and whole-history durability oracle (`HistoryOracle`).

## Target Bug Classes

### Wave 1
- **Public KV, Snapshot, Iterator & Compression Parity (`kv_test.go`, `FuzzStorageKV`):**
  - `Set`/`SetSync`/`Delete`/`DeleteSync`/`DeleteRange`, atomic `Batch` (`Write`/`WriteSync`), `Checkpoint`, `Close`/reopen, `AcquireSnapshot` point-in-time isolation, and forward/reverse `Iterator` parity.
  - All supported durability profiles (`ProfileCommandWALDurable`, `ProfileCommandWALRelaxed`, `ProfileNoWALFast`), memtable modes (`auto`, `skiplist`, `append_only`, `btree`, `hash_sorted`), semantic COW mode, multi-lane Command WAL fanout (`LargeLaneFanoutValueBytes` = 36 KiB), and all value-log compression systems (`Off`, `Block` with Snappy/LZ4/ZSTD, `Dict`, `Auto`, outer-leaf ZSTD).
- **Modeled Power-Loss Cuts & Damaged Formats (`crash_test.go`):**
  - Deterministic filesystem-cut replay using `durabilitycut`, `powerlossoracle`, and `powerlossreopen` across durable/relaxed/no-WAL profiles, verifying every cut reopens to a valid prefix/history state admitted by `HistoryOracle`.
  - Damaged-format and truncated-tail negative controls (`TestStorageDamagedFormat`).
- **Real OS Process Death (`crash_unix_test.go`):**
  - Spawns a real child process (`TestStorageProcessKillHelper`) and terminates it with `SIGKILL` at barrier and mid-operation boundaries, verifying crash recovery against `HistoryOracle`.
- **Concurrent `-race` Chaos, Linearizability & Goroutine Leak Detection (`race_test.go`, `leak_test.go`):**
  - Multi-worker concurrent writers, snapshot readers, iterators, checkpoints, and maintenance under `-race`, with a shared-key linearizability checker (`TestStorageRaceSmoke_LinearizabilityChecker`) and package-wide `goleak.VerifyTestMain` (`leak_test.go`).
- **Physical Maintenance Across All Codecs (`maintenance_test.go`):**
  - `ValueLogGC` and `ValueLogRewriteOnline` across every value-log codec (`off`, `snappy`, `lz4`, `zstd`, `dict`, `auto`), plus dedicated `CompactIndex` (no-WAL positive control), `VacuumIndexOnline` catch-up under concurrent writers, and `RunBackgroundStorageCompactionOnce` admission subtests.

### Wave 2
- **F1 — Deep COW (`cow_btree`/`cow_ordered`) & PITR Backup/Restore (`cow_pitr_test.go`, `cow_unix_test.go`):**
  - `TestCOWPressureEvictionFuzz`: asserts pressure-watermark COW generation rollover (`rollovers_total`) and drain handoff (`handoffs_total`) while a snapshot is pinned before explicit `Checkpoint()`, across `cow_btree` and `cow_ordered` on all 3 durability profiles.
  - `TestCOWConcurrentRaceChaos`: concurrent `-race` writers, forward/reverse/snapshot readers, and `Checkpoint`/`ValueLogGC` on `cow_btree` and `cow_ordered` with shared-key linearizability (`verifySharedLinearizability`), unified full-map iterator parity, and `goleak.VerifyNone`.
  - `TestCOWProcessKillSmoke` / `TestCOWProcessKillStress` (`//go:build linux || darwin`): real subprocess `SIGKILL` crash-reopen under tight COW pressure limits with double-reopen idempotence and post-recovery writes.
  - `TestPITRBackupRestoreFuzz` & `TestPITRBackupRestoreFailClosed`: stateful `db.ExportPITRBackup` / `db.RestorePITRBackup` across intermediate rewind LSNs, `BaseLSN`, and latest LSN, plus fail-closed checks for non-empty targets (`ErrPITRTargetNotEmpty`), out-of-range LSNs (`ErrPITRTargetLSNOutOfRange`), and physical occupied-frame WAL truncation/corruption (`ErrPITRChecksumMismatch` / `ErrPITRCorruptWAL`).
- **F1-enc — Encryption at Rest (`encryption_test.go`, `encryption_unix_test.go`, `TreeDB/collections/storagefuzz_encryption_test.go`):**
  - `TestStorageEncryptionSmoke` / `TestStorageEncryptionStress`: encrypted KV fuzz across all 3 durability profiles + `cow_btree` and compress-then-encrypt codecs (`Off`, `Block/Snappy`, `Block/LZ4`, `Block/ZSTD`, `Dict`, `Auto`) with `HistoryOracle` parity across clean/read-only reopens; ciphertext non-plaintext witnesses on `wal` and `value_vlog` files; encrypted `ValueLogRewriteOnline`, `ValueLogGC`, and `CompactIndex` maintenance; fail-closed negative controls (missing key, wrong key, unknown key ID, and occupied-frame payload byte-flip in `value_vlog` and `wal`); and concurrent `-race` chaos with `goleak.VerifyNone`.
  - `TestStorageEncryptionProcessKillSmoke` / `TestStorageEncryptionProcessKillStress` (`//go:build linux || darwin`): real subprocess `SIGKILL` crash-reopen with `EncryptionKeyRing` enabled, `HistoryOracle` durable prefix parity, double-reopen idempotence, and post-recovery encrypted writes + `ValueLogGC`.
  - `TestStorageCollectionsEncryptionSmoke` / `TestStorageCollectionsEncryptionStress` / `TestStorageCollectionsEncryptionKeyRotationSmoke` / `TestStorageCollectionsEncryptionKeyRotationStress`: encrypted `.tca` column-asset fuzz (`InsertBatch`, `Update`, `DeleteDocument`, `CompactStorage`, `PlanColumnAssetReachability`, `ColumnAssetGC` with full `.tca` file-set verification on Unix and dry-run on Windows), `.tca` non-plaintext witness, live in-place `v1 -> {v1,v2}` key rotation + `ColumnAssetRewrite(ForceRewriteAll: true)` + `{v2}`-only retirement with physical deletion of all pre-rotation `v1` `.tca` files on Unix, clean reopen parity, and fail-closed missing-key / wrong-key / retired-key / `.tca` payload tamper checks.
- **F2 — Stateful Collections & Index Fuzzer (`TreeDB/collections/storagefuzz_fuzz_test.go`, `FuzzStorageCollections`, `TestStorageCollectionsStress`):**
  - Coverage-guided fuzzing over `collections` document inserts/updates/deletes, secondary indexes, unique constraints, text queries, column-shredded assets, checkpoints, compaction, and reopen parity against an in-memory reference model, backed by a checked-in seed corpus under `TreeDB/collections/testdata/fuzz/FuzzStorageCollections/`.
- **F3 — `ENOSPC` / `EIO` Durability-Cut Fault Injection (`fault_inject_test.go`):**
  - `TestStorageFaultInjectSmoke` / `TestStorageFaultInjectStress`: serialized `durabilitycut.Install` injection of `syscall.ENOSPC` and `syscall.EIO` across Command WAL append/sync, outer-leaf append, grouped `value_vlog` dependency sync, index sync, publication seal write, and meta write/sync boundaries across all 3 profiles and `cow_btree`. Verifies false-green guards, fail-closed error propagation, `ErrRecoveryRequired` post-meta poisoning, `HistoryOracle` reopen parity, post-recovery writes, and `goleak.VerifyNone`.
- **F4 — Longer CI Fuzzing & Bare-Metal Qualification (`.github/workflows/ci-full-sweep.yml`):**
  - Runs `FuzzStorageKV` (`-fuzztime=60s`), `FuzzStorageCollections` (`-fuzztime=30s`), and `TREEDB_STORAGEFUZZ_STRESS=1` across all Wave 1 + Wave 2 stress suites on `CI: Full Matrix Sweep`.

### Wave 3
- **W3-1 — Encrypted PITR, Live Key Rotation & Encrypted `ENOSPC`/`EIO` Fault Injection (`encryption_pitr_test.go`, `encryption_fault_test.go`):**
  - `TestStorageEncryptionPITRSmoke` / `TestStorageEncryptionPITRStress`: encrypted `ExportPITRBackup` / `RestorePITRBackup` across canonical profiles (`ProfileCommandWALDurable`, `ProfileCommandWALRelaxed`) and codecs (`off`, `snappy`, `lz4`, `zstd`, `auto`), intermediate & latest LSN rewinds, non-plaintext archive witnesses, and 8 strict typed fail-closed controls (including wrapped `%w` crypto sentinels).
  - `TestStorageEncryptionKeyRotationSmoke` / `TestStorageEncryptionKeyRotationStress`: live multi-version `KeyRing` rotation (`v1 -> {v1,v2}` active `v2`), `ValueLogRewriteOnline` + `ValueLogGC(Strict)` + `CompactIndex`, `{v2}`-only retirement reopen with 100% parity, and `{v1}`-only/`nil`-keyring fail-closed proof.
  - `TestStorageEncryptionFaultInjectSmoke` / `TestStorageEncryptionFaultInjectStress`: `syscall.ENOSPC`/`syscall.EIO` injection via `durabilitycut.Install` under `Options.Encryption` (`BeforeMetaSync`, `AfterMetaSync`, post-append WAL sync `ErrRecoveryRequired` poison checks, `HistoryOracle` recovery, post-recovery encrypted writes, and `goleak`).
- **W3-2 — MVCC Snapshot-Isolation/GC & Collections Secondary-Index Parity (`TreeDB/mvcc/storagefuzz_mvcc_test.go`, `TreeDB/collections/storagefuzz_index_parity_test.go`):**
  - `TestStorageMVCCSmoke` / `TestStorageMVCCStress` / `TestStorageMVCCRaceStress`: stateful model-checked MVCC fuzzing across profiles × `{inline, pointers}`, pinned snapshot isolation across MVCC GC/prune, `CommitAtPrimaryOnly` data-generation retention across reopen, concurrent `-race` chaos, and `goleak`.
  - `TestStorageIndexParitySmoke` / `TestStorageIndexParityStress`: secondary-index parity fuzzing across `hybrid_text_v2_vector_scalar` (`text-v2` + `column_graph` vector + scalar + typed columns) and `column_shredded_scalar_assets` across CRUD/batches/`CompactStorage`/`ColumnAssetGC`/reopen/faults against an exact brute-force oracle.
- **W3-3 — Cross-Restart Torn / Partial-Write Tail Truncation (`truncation_test.go`, `TreeDB/collections/storagefuzz_tca_truncation_test.go`):**
  - `TestStorageTruncationSmoke` / `TestStorageTruncationStress` & `TestStorageTCATruncationSmoke` / `TestStorageTCATruncationStress`: systematic torn/partial-write mutations across WAL (`fixedWAL` + stream WAL), `value_vlog` grouped frames (uncompressed, compressed, and encrypted + CRC-repaired AEAD tamper), `index.db` dual meta slots, `format.json`, `leaf_vlog/manifest*.json`, and `.tca` column assets, asserting zero panics, strict checkpoint floors, positive WAL prefix-recovery witnesses, and typed fail-closed corruption errors.

### Wave 4
- **W4-1 — SQL Transactions & Concurrent MVCC (`TreeDB/sql/storagefuzz_sql_mvcc_test.go`, `#6670`):**
  - `TestStorageSQLMVCCSmoke` / `TestStorageSQLMVCCStress` / `TestStorageSQLMVCCRaceStress`: stateful SQL transaction lifecycle (`BEGIN`/`COMMIT`/`ROLLBACK`), RYOW, duplicate-key `ErrDocumentExists` preservation, empty-table aggregate parity, fail-closed guards (`SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT`, nested `BEGIN`, DDL-in-tx), concurrent `-race` MVCC transfers with synchronized snapshot-isolation + `ErrTxnConflict` barrier, and reopen parity across `ENGINE = row` and JSON tables.
- **W4-2 — Cluster 2PC & Change-Stream v2 Resume-Token Chaos (`TreeDB/mongo_gateway/storagefuzz_cluster_2pc_changestream_test.go`, `#6671`):**
  - `TestStorageCluster2PCChangeStreamSmoke` / `TestStorageCluster2PCChangeStreamStress` / `TestStorageCluster2PCChangeStreamRaceStress`: multi-shard 2PC Phase-1/Phase-2 fault chaos (including post-effect lost-ack faults), `pendingRecovery` convergence & TTL/capacity eviction, multi-group change-stream v2 composite resume-token chaos with independent canonical ordering oracle, provider-wide failover (`ErrClusterTxnSteppedDown` / `ErrChangeStreamClosed`), and concurrent `-race` atomicity & cursor cleanup verification.
- **W4-3 — Encrypted Multi-Node Raft + PITR Fault Chaos (`TreeDB/nativewire/storagefuzz_raft_pitr_enc_test.go`, `#6672`):**
  - `TestStorageRaftEncryptedPITRSmoke` / `TestStorageRaftEncryptedPITRStress` / `TestStorageRaftEncryptedPITRRaceStress`: 3-node encrypted HashiCorp Raft failover + lagging-follower snapshot replacement proof + historical/latest encrypted PITR export/restore parity, ciphertext non-plaintext scans across `wal/`, `value_vlog/`, `leaf_vlog/`, 12 fail-closed negative controls (missing/wrong keyring, tampered WAL AEAD tag with recomputed CRC32/SHA-256, truncated WAL, corrupt base), and concurrent `-race` chaos.

## Real Production Bugs Caught

- **`#6356`** (Wave 1, PR `#6363`): `skiplist` empty-shard rotation desynchronizing `db.queueRangeSpans` and dropping queued `DeleteRange` spans (key resurrection).
- **`#6450`** (Wave 2, PR `#6453`): `InsertBatch` and `ReplaceTypedSourceByID` returning `ErrMalformedTextIndexStorage` instead of `ErrDocumentExists` on duplicate IDs in `text-v2` collections.
- **`#6492`** (Wave 2, PR `#6504`): Two `TreeDB/caching` `DeleteRange` bugs (`ptr value entry index out of range` and `nowal_fast` extra surviving keys) surfaced by `CI: Full Matrix Sweep` stress runs.
- **`#6542`** (Wave 2 F1-enc, PR `#6544`): Reading empty values (`rawLen == 0`) stored in encrypted `value_vlog` grouped frames returned `valuelog: corrupt record` (`ErrCorrupt`).
- **`#6587`** (Wave 3 W3-1, PR `#6588`): `RestorePITRBackup` failed unconditionally on `ProfileCommandWALRelaxed` archives (`validateResolvedDurabilityProfile` conflict) and lost `%w` crypto error causes in `scanAndValidatePITRWALEntries`.
- **`#6591`** (Wave 3 W3-2, PR `#6593`): Single-threaded no-op `Update` after buffered `InsertBatch` on a CommandWAL typed-column collection failed with false `concurrent schema modification detected [diff=manifest_progress]`.
- **`#6597`** (Wave 3 W3-2, PR `#6598`): Immediate `Update` on a buffered document in a `text-v2` indexed collection failed with false `ErrMalformedTextIndexStorage` (`missing live text-v2 ordinal for delete`).
- **`#6684`** (Wave 4 W4-3, PR `#6687`): `filterCommandWALSegmentsForLegacyReplay` omitted `db.frameCipher`, breaking `Open(ReadOnly: true, CommandWAL: true, EncryptionKeyRing: ring)` and all encrypted Raft snapshots (`ExportRaftSnapshotV1`) with `crypto.ErrMissingKeyRing`.
- **`#6693`** (Encrypted `.tca` rotation, PR `#6700`): `ColumnAssetRewrite` published a `Set`-only delta over `BaseRoot: state.baseRoot` without tombstones for dropped `seg/<oldFileID>` segment-ownership markers (and `normalizeColumnManifestSegmentOwnership` aliased `records[:0]`), corrupting `ActiveManifest.Checksum` on disk.
- **`#6695`** (Wave 4 W4-2 audit, open): Overlapping `abortTransaction` during a failing multi-shard `commitTransaction` (`entry.committing == true`) can return false `ok: 1.0` while `pendingRecovery` still holds unresolved prepared shard locks.

## Running & Replaying Locally

Always run with `GOWORK=off` from the repository root:

```sh
# Fast PR smoke suite (includes checked-in FuzzStorageKV corpus, COW, PITR, fault injection)
GOWORK=off go test -trimpath -count=1 ./TreeDB/internal/storagefuzz

# Concurrent -race + maintenance + COW/PITR/fault-injection smoke
GOWORK=off go test -trimpath -race -count=1 -run '^TestStorage(RaceSmoke|MaintenanceSmoke|FaultInjectSmoke)|^Test(COW|PITR)' ./TreeDB/internal/storagefuzz

# Replay a specific deterministic KV seed across all three profiles
TREEDB_FUZZ_SEED=42 GOWORK=off go test -trimpath -count=1 -v -run '^TestStorageKVReplay$' ./TreeDB/internal/storagefuzz

# Replay checked-in FuzzStorageKV and FuzzStorageCollections corpora
GOWORK=off go test -trimpath -count=1 -run '^FuzzStorageKV$' ./TreeDB/internal/storagefuzz
GOWORK=off go test -trimpath -count=1 -run '^FuzzStorageCollections$' ./TreeDB/collections

# Run bounded coverage-guided native fuzzing (bare-metal qualification)
GOWORK=off go test -trimpath -run '^$' -fuzz '^FuzzStorageKV$' -parallel=1 -fuzztime=60s -fuzzminimizetime=5s ./TreeDB/internal/storagefuzz
GOWORK=off go test -trimpath -run '^$' -fuzz '^FuzzStorageCollections$' -parallel=1 -fuzztime=30s -fuzzminimizetime=5s ./TreeDB/collections
```

### Deep Stress Mode (`TREEDB_STORAGEFUZZ_STRESS=1`)

Deeper matrices are gated behind `TREEDB_STORAGEFUZZ_STRESS=1` (`TestStorageCutMatrix`, `TestStorageProcessKill`, `TestStorageRaceStress`, `TestStorageMaintenanceStress`, `TestStorageFaultInjectStress`, `TestStorageEncryptionStress`, `TestStorageEncryptionProcessKillStress`, `TestStorageCollectionsStress`, `TestStorageCollectionsEncryptionStress`, `TestCOWPressureEvictionFuzz`, `TestCOWConcurrentRaceChaos`, `TestCOWProcessKillStress`, `TestPITRBackupRestoreFuzz`):

```sh
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -count=1 -run '^TestStorage(CutMatrix|ProcessKill|MaintenanceStress|FaultInjectStress|EncryptionStress|EncryptionProcessKillStress|EncryptionPITRStress|EncryptionKeyRotationStress|EncryptionFaultInjectStress|TruncationStress)$|^Test(COWPressureEvictionFuzz|COWProcessKillStress|PITRBackupRestoreFuzz)$' ./TreeDB/internal/storagefuzz
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -count=1 -run '^TestStorageCollections(Stress|EncryptionStress|EncryptionKeyRotationStress)$|^TestStorage(IndexParityStress|TCATruncationStress)$' ./TreeDB/collections
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -count=1 -run '^TestStorageMVCCStress$' ./TreeDB/mvcc
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -count=1 -run '^TestStorageSQLMVCCStress$' ./TreeDB/sql
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -count=1 -run '^TestStorageCluster2PCChangeStreamStress$' ./TreeDB/mongo_gateway
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -count=1 -run '^TestStorageRaftEncryptedPITRStress$' ./TreeDB/nativewire
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -race -count=1 -run '^TestStorageRaceStress$|^TestCOWConcurrentRaceChaos$' ./TreeDB/internal/storagefuzz
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -race -count=1 -run '^TestStorageEncryptionStress$/^concurrent_race_chaos_stress$' ./TreeDB/internal/storagefuzz
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -race -count=1 -run '^TestStorageMVCCRaceStress$' ./TreeDB/mvcc
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -race -count=1 -run '^TestStorageSQLMVCCRaceStress$' ./TreeDB/sql
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -race -count=1 -run '^TestStorageCluster2PCChangeStreamRaceStress$' ./TreeDB/mongo_gateway
TREEDB_STORAGEFUZZ_STRESS=1 GOWORK=off go test -trimpath -race -count=1 -run '^TestStorageRaftEncryptedPITRRaceStress$' ./TreeDB/nativewire
```

### Checked-In Fuzz Corpora

- `TreeDB/internal/storagefuzz/testdata/fuzz/FuzzStorageKV/` contains compact, high-coverage Go fuzz corpus inputs generated by bare-metal `FuzzStorageKV` qualification.
- `TreeDB/collections/testdata/fuzz/FuzzStorageCollections/` contains checked-in Go fuzz corpus inputs for `FuzzStorageCollections`.
- Every `go test` run replays all checked-in corpus entries automatically as subtests.

## GitHub Actions CI Coverage Matrix

All `storagefuzz` verification runs directly on GitHub Actions CI (no separate nightly hosted soak):

| Workflow / Trigger | Platforms | What Runs |
| --- | --- | --- |
| **PR CI** (`.github/workflows/ci.yml`, Tier 1 surgical & `main_fast`) | Linux (`ubuntu-latest`); macOS/Windows when `TreeDB/internal/storagefuzz` itself is touched on OS-escalated paths | Automatically includes `./TreeDB/internal/storagefuzz` on Linux whenever core TreeDB storage or durability-testing paths change (all Wave 1 + Wave 2 smoke tests and checked-in `FuzzStorageKV` corpus). Touching `TreeDB/internal/storagefuzz` on PRs also runs Linux `-race`. |
| **Full Matrix Sweep** (`.github/workflows/ci-full-sweep.yml`, `[ci full]`, `ci:full` label, 8h schedule, `workflow_dispatch`) | Linux (`ubuntu-latest`), macOS (`macos-latest`), Windows (`windows-latest`) | Full `./TreeDB/internal/storagefuzz` package on Linux, macOS, Windows (shard 7), and Linux `-race` (`treedb-race`), plus `TREEDB_STORAGEFUZZ_STRESS=1` across Wave 1–4 (`./internal/storagefuzz`, `./collections` including `EncryptionKeyRotationStress`, `./mvcc`, `./sql`, `./mongo_gateway`, `./nativewire`, `-fuzz '^FuzzStorageKV$' -fuzztime=60s`, and `-fuzz '^FuzzStorageCollections$' -fuzztime=30s` on `treedb-ubuntu` shard 1; `-race` stress suites across `./internal/storagefuzz`, `./mvcc`, `./sql`, `./mongo_gateway`, and `./nativewire` on `treedb-race` shard 1). |

## Platform Notes

- **Windows (`ErrVacuumUnsupported` & parent-dir barriers):**
  - `VacuumIndexOnline` is unsupported on Windows; `maintenance_test.go` and `race_test.go` explicitly assert `errors.Is(err, treedbdb.ErrVacuumUnsupported)` rather than silently ignoring errors, and `runBackgroundStorageCompactionAdmission` seals value-log segments across a reopen so real value-log compaction work runs on Windows as well as Unix.
  - Modeled generic parent-directory barriers (`runModeledStableChildFreshRoot` in `crash_test.go`) skip on Windows because Windows does not support POSIX directory-fsync barrier modeling.
- **Unix-Only `SIGKILL` Crash Tests (`//go:build linux || darwin`):**
  - `crash_unix_test.go` (`TestStorageProcessKillSmoke`, `TestStorageProcessKill`, `TestStorageProcessKillHelper`), `cow_unix_test.go` (`TestCOWProcessKillSmoke`, `TestCOWProcessKillStress`, `TestCOWProcessKillHelper`), and `encryption_unix_test.go` (`TestStorageEncryptionProcessKillSmoke`, `TestStorageEncryptionProcessKillStress`, `TestStorageEncryptionProcessKillHelper`) are guarded by `//go:build linux || darwin` and exercise real `syscall.SIGKILL` process termination on Linux and macOS runners.
