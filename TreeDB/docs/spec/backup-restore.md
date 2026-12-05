# Backup and Restore Specification

This document defines the operator-visible backup and restore contract for
TreeDB directories once command WAL durable-at-ack is enabled.

## 1. Restorable Directory File Set

A complete restorable store backup includes:

- `index.db`;
- `format.json`, when present;
- `wal/commit-l<lane>-<seq>.log` needed for cached replay and future
  typed command-WAL replay;
- command-WAL cleanup metadata or manifest proof for omitted commit-log ranges,
  once command WAL cleanup metadata lands;
- `value_vlog/value-l<lane>-<seq>.log` referenced by roots, cached WAL,
  command WAL, snapshots/read views represented in the backup manifest, or
  external-ref protection metadata;
- `leaf_vlog/value-l<lane>-<seq>.log` and leaf-generation
  manifests/indexes when outer leaves are enabled;
- future typed external-ref payload files referenced by non-cleaned command WAL
  frames, once a separate authority contract activates them, plus future column
  files referenced by roots;
- value-log dictionaries and template compression definitions live inside
  `index.db` `SystemRootPageID` and backup/restore automatically with
  the store;
- future column-store directories: parts, manifests, filters, delete bitmaps,
  dictionaries, compression metadata, locator roots, and their cleanup
  manifests;
- backup manifest, if the backup was taken with a live WAL-snapshot barrier.

`LOCK` files and transient maintenance files such as `index.db.new`,
`index.db.bak`, and `index.db.new.ready` are not required in a clean backup. If
present, restore must run existing index-swap recovery before command WAL
recovery.

Copying only `index.db` is not a backup.

The typed `CommandEnvelope.ExternalRefs` section is currently dormant: V1 and
V2 reject every non-empty section before journal mutation. RawKV `SetRID`
commands instead use the active V2 `ExternalRefFenceV1` dependency closure.
The typed external-ref prepare, protection, restore, and quarantine steps below
describe a separate future activation, not authority accepted by current codecs.

### Document files or the WAL on a separate Linux mount

A flat store can have its document segments at `value_vlog` or
its command journal at `wal` on a separate filesystem. Keep both
filesystems mounted through checked Close, backup and verification of that
closed store. A copy constrained to one filesystem skips the mounted files.
Independent live snapshots require a TreeDB backup barrier spanning both.

Check the native store and the nested mount in the gateway or maintenance
process's own mount namespace before each writable Open. The example covers
one nested mount. Set `mounted_role` to the directory selected at provisioning
(`value_vlog` or `wal`). Read the expected filesystem UUIDs and directory
identities from the installation record outside the store. Run the checks in
the service launch shell and keep the mounts stable until checked Close.

```sh
set -eu
: "${store:?}" "${mounted_role:?}" "${store_uuid:?}" "${mounted_uuid:?}"
: "${store_dir_id:?}" "${mounted_dir_id:?}"  # decimal device:inode from stat
case "$mounted_role" in
    value_vlog|wal) mounted="$store/$mounted_role" ;;
    *) exit 1 ;;
esac
check_value() {
    expected=$1
    shift
    actual=$("$@") && test "$actual" = "$expected"
}
test "$store_uuid" != "$mounted_uuid" || exit 1
check_value "$store_uuid" findmnt --target "$store" -n -o UUID || exit 1
check_value "$store_dir_id" stat --format='%d:%i' -- "$store" || exit 1
check_value "$mounted_uuid" findmnt --mountpoint "$mounted" -n -o UUID || exit 1
check_value "$mounted_dir_id" stat --format='%d:%i' -- "$mounted" || exit 1
```

An absent mount, empty UUID or identity mismatch must stop the launch. With a
missing document dependency, recovery can select an older complete durable
root. With an empty directory covering the intended WAL, writable recovery can
also succeed at an earlier applied frontier and omit complete records still in
the original WAL. A successful Open or Close cannot establish that the
intended journal was present.

Writable recovery can truncate or remove a damaged relaxed suffix. To retain
a rollback point after an interrupted stop, verify the intended mounts and
take a complete, manifest-verified copy of the stopped store and its original
WAL before the first writable Open. Keep that copy outside the store. If the
gateway accepted writes on a substitute WAL, stop it and restore the store
and original WAL together from a verified cut preceding the divergence.
Reattaching the original WAL alone can silently skip different records at or
below the store's persisted applied LSN.

Linux device numbers can change at reboot, particularly for loop and
device-mapper volumes. TreeDB persists the device number as part of a file's
identity. If the same UUID returns on a different device number, keep the
gateway stopped. Reestablish the original device mapping, or restore from a
verified closed backup into the new layout. Updating the launch record alone
leaves the persisted dependencies bound to the original device.

For a restore onto new devices or inodes:

1. Verify the full closed backup against its source manifest. Extract both
   parts into their intended private destination mounts. Independently verify
   the intended destination filesystems and content, and record their UUIDs
   and directory identities outside the copy.
2. On the closed private copy, run `quicksilver_snapshot_restore "$store"`
   (from `cmd/quicksilver_snapshot_restore`). It calls
   `RebindDurableRootSnapshotLayoutWithContextV1` on the staged store directory.
   A failure can leave the staging copy partially rebound.
   Keep the original backup and start again from a fresh verified extraction.
3. Use the proposed destination identities for the pre-Open check. Compare
   typed readback against the expected backup cut and check Close. Install the
   verified destination identity record for subsequent launches only after
   those checks succeed.

### Paged vector projection closure

For schema7 local vector projections, the two directory roots are only the
entry points of the retained asset closure. Snapshot validation and GC traverse
every local directory child, source metadata reference and graph section with
the same error-aware visitor. Missing, mixed or corrupt children fail validation;
copying only the root assets is insufficient. Source-owner and ANN-owner scope
lists describe local coverage and never filter physical references during this
full traversal. Reader generation pins protect the transitive closure even when
a prepared domain outlives its source session.

The opt-in DPM2 dependency directory is also a COW root in `index.db`; preserve
both recoverable root slots and the required-format marker. Snapshot namespace
rebinding changes physical identity values in the staged private copy while
preserving logical keys and validating each selected root's page extent.
For both dependency layouts and both recoverable slots, dictionary and template
namespace parent identities and epochs are captured from the exact destination
parent handles using the same epoch derivation as fresh dictionary and template
authority.
Other producer namespace epochs, child resource generations, frontiers, root
coordinates and commit sequences remain unchanged.
Keeping the source namespace epoch would let recovery validate the copied
physical parent but cause a later dictionary or template resource merge to reject
fresh destination authority. Ordinary open still validates persisted identities without
rebinding; a byte-identical replacement remains an identity mismatch.
These local snapshot rules do not activate the dormant command-WAL external-ref
backup contract above. Schema7 destructive generation retirement remains
unsupported; pre-publication crash orphans use existing explicit maintenance GC.
See [storage format](storage-format.md) and [recovery](recovery.md).

## 2. Live Backup Support

A filesystem-level copy or snapshot of a live TreeDB root without a TreeDB
backup barrier is unsupported. A filesystem-level copy/snapshot of a live root
is supported only while a TreeDB backup barrier token is held, or after clean
close.

The backup barrier is backend-owned and coordinates the main DB, side stores,
command WAL, external-ref prepare guards, protected external refs, cleanup
metadata, and backup-retention pins.

### 2.1 Clean-Checkpoint Backup

Procedure:

1. `BeginBackupBarrier(mode=CleanCheckpoint)`.
2. Fence new command-WAL writers.
3. Wait for admitted command-WAL writes and, once activated, typed external-ref
   prepares.
4. Drain async collection publish and `FlushAll`.
5. Publish root descriptors and `AppliedLSN`.
6. Force backend checkpoint/meta durability boundary.
7. Write and fsync command-WAL cleanup metadata for cleanable ranges, if used.
8. Return a manifest with `command_wal_debt=0`.
9. Copy the manifest-listed root directory files or take a filesystem snapshot.
10. `EndBackupBarrier`.

If the checkpoint cannot publish `AppliedLSN` covering pre-cut command WAL,
`BeginBackupBarrier(mode=CleanCheckpoint)` must fail or return a manifest that
is not marked clean. It must not allow operators to infer that command WAL is
safe to omit.

### 2.2 WAL-Snapshot Backup

Procedure:

1. `BeginBackupBarrier(mode=WALSnapshot)`.
2. Fence command-WAL admission at a cut.
3. Once typed external refs are activated, wait for prepares before the cut to
   commit/protect or abort/classify.
4. Rotate/seal WAL, value-log, leaf-log, and any activated typed external-ref
   payload files needed by the cut, or record exact byte ranges plus checksums
   for active tails.
5. Fsync every manifest-listed WAL segment/range and activated typed
   external-ref payload to the selected durability boundary.
6. Write and fsync the backup manifest.
7. Release writers after the filesystem snapshot is taken, or keep manifest
   retention pins until `EndBackupBarrier` after file copy completes.
8. Restore validates and replays committed unapplied command WAL frames from the
   manifest.

The WAL-snapshot manifest includes root layout, file classes, exact
paths/ranges/sizes/checksums, `AppliedLSN`, cleaned commit-log ranges, command
WAL debt, side-store checkpoints, and backup token generation. The manifest
itself is a retention root until the barrier token is released.

## 3. Restore Validation

Restore/open validation before serving reads:

1. recover index swap artifacts;
2. load backup manifest if present;
3. discover commit-log command WAL segments and cleanup metadata;
4. treat missing commit-log segments as valid only when covered by durable cleanup
   metadata or by the backup manifest's cleaned-range proof;
5. once typed external refs are activated, rebuild their protected-ref index
   from all committed non-cleaned command WAL frames; current codecs instead
   reject every frame with a non-empty typed section;
6. for every complete typed command frame not covered by `AppliedLSN` plus
   cleanup:
   - validate frame checksum and command assertions;
   - validate command kind, scope, catalog/schema epochs, preconditions, and
     result assertions;
   - decode the canonical command payload;
   - after typed external-ref activation, compare declared refs to
     command-derived refs where applicable;
   - after activation, verify every required external ref exists, has expected
     size/checksum/class, and has dictionary/template/column dependency closure;
7. stop open before serving reads on any dormant non-empty typed external-ref
   section or, after activation, any missing or corrupt required external ref;
8. replay unapplied commands and publish recovered roots plus `AppliedLSN`
   atomically;
9. after activation, classify uncommitted prepared/final typed external-ref
   payload files;
10. quarantine, but do not immediately purge, files proven orphaned.

Backup/restore validation currently fails closed on every non-empty typed
command-WAL external-ref section. Active V2 recovery also fails closed on a
missing RawKV RID at or below the durable horizon; a missing RID strictly above
that horizon makes the relaxed suffix discardable. A restore may accept a
missing commit-log segment only when durable cleanup metadata or the backup
manifest proves the exact segment/range was safely cleaned.

## 4. Quarantine and Purge

After typed external-ref authority is activated, quarantine records must be
durable before those payload files are moved, hidden, or made unavailable for
normal recovery. A quarantine manifest records
source class, source registry path, `FileID`/part id, size, checksum,
classification reason, recovery generation, and the proof that no committed WAL,
published root, snapshot, read view, or backup manifest references the file.

Quarantined IDs remain reserved until purge is durable. Purge may run only
after a successful checkpoint/cleanup boundary or an explicit operator command.

## 5. Point-In-Time Recovery (PITR) Archive Format

`ExportPITRBackup` and `RestorePITRBackup` define a self-contained, immutable
PITR archive directory format backed by `pitr_manifest.json` (`format_version: 1`).

### 5.1 Archive Layout

A valid PITR archive directory contains:

- `pitr_manifest.json` — JSON manifest (`PITRManifest`, `format_version: 1`)
  recording `base_lsn`, `min_wal_lsn`, `max_lsn`, `created_at_unix_nano`, and
  the sorted `files` array (`PITRFileEntry`: `rel_path`, `size_bytes`, lowercase
  hex `sha256`, and `kind`).
- `index.db` (`kind: "index"`) — required base index image exported from an
  immutable `PhysicalSnapshotCutV1`.
- `index.db.primary` (`kind: "primary"`) — optional primary storage image exported
  from the same `PhysicalSnapshotCutV1` when primary storage is enabled.
- `format.json` (`kind: "format"`) — optional store format metadata copied from
  the source DB directory when present.
- `wal/commit-l<lane>-<seq>.log` (`kind: "wal"`) — Command WAL segment prefixes
  captured via `CaptureCommandWALSnapshotPrefix`.
- `value_vlog/*` (`kind: "value_vlog"`) — persistent value-log segments required
  by both the base snapshot cut and the archived Command WAL frames.
- `leaf_vlog/*` (`kind: "leaf_vlog"`) — persistent outer-leaf value-log segments
  when outer leaves in value log are enabled.

### 5.2 Export Barrier and Dependency Retention

`ExportPITRBackup` stages all files into a sibling temporary directory, fsyncs
each file and the staging directory, and atomically renames the staging
directory into the empty target `archiveDir`:

1. `CheckpointWithoutCommandWALCleanup` establishes a checkpointed base while
   retaining Command WAL history for point-in-time replay.
2. `CapturePhysicalSnapshotCutV1` captures an immutable physical cut of
   `index.db` (and `index.db.primary`), pinning referenced value-log segments until
   cut release. `BaseLSN` is read from `cut.StateToken().AppliedCommandLSN`
   rather than live mutable DB state.
3. Command WAL segment prefixes (`wal/`) and persistent value-log dependencies
   (`value_vlog/`, `leaf_vlog/`, and `column_assets/` (when present)) are captured together under one storage barrier
   (`maintenanceMu`, `teardownMu`, command-WAL admission/publish, and `writeMu`)
   so concurrent writes cannot append a Command WAL frame referencing an
   uncopied value-log RID.

### 5.3 LSN Semantics (`BaseLSN`, `MinWALLSN`, `MaxLSN`, `TargetLSN`)

- `BaseLSN`: `AppliedCommandLSN` of the captured `PhysicalSnapshotCutV1`.
- `MinWALLSN`: lowest Command WAL frame LSN present in the archive (`0` when no
  WAL frames are archived).
- `MaxLSN`: highest recoverable LSN in the archive (`max(BaseLSN, maxWALLSN)`).
- `TargetLSN` (`PITRRestoreOptions.TargetLSN`): inclusive replay target:
  - `TargetLSN == 0` restores to `Manifest.MaxLSN`.
  - `TargetLSN > Manifest.MaxLSN` fails closed with `ErrPITRTargetLSNOutOfRange`.
  - `TargetLSN >= Manifest.BaseLSN` restores `index.db` (and `index.db.primary`),
    `format.json`, `value_vlog/`, and `leaf_vlog/`, and `column_assets/` (when present), then replays archived
    Command WAL frames `BaseLSN+1..TargetLSN`.
  - `TargetLSN < Manifest.BaseLSN` requires complete Command WAL lineage
    starting at LSN `1` (`MinWALLSN == 1`); restore omits `index.db` /
    `index.db.primary`, opens a fresh index at LSN `0`, and replays frames
    `1..TargetLSN`.

### 5.4 Verification and Fail-Closed Restore Rules

`RestorePITRBackup` never mutates `archiveDir`, stages restoration into a fresh
temporary directory, and promotes it only after verification and replay succeed:

- Non-empty `targetDir` fails closed with `ErrPITRTargetNotEmpty`.
- Missing/unreadable manifest, unsupported `format_version`, empty `files`,
  missing `index.db`, duplicate or unsafe relative paths, `kind: "wal"` entries
  outside `wal/`, non-WAL entries inside `wal/`, or any unmanifested file or
  subdirectory in `archiveDir/wal/` fail closed with `ErrPITRInvalidArchive`.
- Before selecting a restore target, restore checks that `MaxLSN` equals the
  greater of the manifest's `BaseLSN` and the highest verified WAL frame LSN.
  With no WAL frames, `MaxLSN` must equal `BaseLSN`. A mismatch returns
  `ErrPITRInvalidArchive`, including for an explicitly requested prefix.
- Every manifest entry is verified for exact byte length and constant-time
  SHA-256 digest before restore proceeds (`ErrPITRChecksumMismatch` on mismatch).
- Command WAL validation scans only manifest-verified `kind: "wal"` segments
  and fails closed (`ErrPITRCorruptWAL`) on non-command segments, frame decode
  or checksum errors, non-monotonic or duplicate LSNs, lineage gaps, or a final
  restored `AppliedCommandLSN != TargetLSN`.
- Value-log scanning during PITR Command WAL replay wires the database
  dictionary lookup (`LookupSystemDictBytes`) so dictionary-compressed value-log
  frames resolve cleanly during replay.
