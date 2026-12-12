# Write Path and Durability

This document defines write semantics for TreeDB cached mode and backend mode.

An eligible ordinary one-shot native insert MAY reconstruct its complete private
plan once after an exact history-expiry refusal whose actual publication result
proves no assignment, uncertainty or logical installation. All synchronous
cancellation and Close checks MUST succeed first. Reconstruction releases the
old producer admission before fresh maintenance, capture, schema/duplicate
validation and staging. It MUST NOT replay an assigned or possibly accepted
request, rebase an explicit transaction, rerun a callback, or add a third attempt.
Asynchronous semantic retirement retains its existing ownership. Bounded history,
capacity and durable ACK requirements remain unchanged. Eligibility and diagnostic
timing are described in [the native API contract](../../collections/native_json_public.md).

An in-process native `Collection.InsertBatch` or `InsertBatchWithStats` on an
ordinary collection without column storage also MAY use that same single
reconstruction budget when private preparation of an active COW domain cannot
reserve the requested generation history. The typed refusal MUST identify the
exact generation and requested history, rule out other simultaneous hard-cap
denials, and fit the unchanged estimate on an empty native generation. Before
maintenance, the original private attempt and producer admission MUST close and
the original worker MUST complete the queued cleanup successfully. Under the
producer pressure lock, the current generation MUST still match the refusal and
its original projection MUST still require rollover. If the generation advanced
or the projection fits, the fresh attempt proceeds without that rollover.
Maintenance can capture and move the old tail, or materialize it through the
original physical publication and refund join. Held cuts retain their original
resources. The retry MUST capture again, require the same collection
incarnation and schema, validate all inputs and conflicts, and publish at most
one whole batch through the original WAL and COW path. Stock hard capacities,
advisory scheduling, and gateway/explicit transaction refusal behavior remain
in force.

The named public online value-log rewrite uses the original COW maintenance
owner when native semantics are active. Its ordinary physical publications
preserve entry revisions and applied command LSN; they do not represent a new
logical transaction or accepted-prefix cut. Older already-handed-off retirement
may complete independently. The operation reconciles append lanes and refreshes
the exact semantic basis under its existing flush fence before an overlapping
Close can dispose those resources, even when rewrite reports a partial-work
error. New admission after Close remains refused. This role does not authorize
other backend maintenance callbacks. See [value-log lifecycle](value-log-lifecycle.md).

Eligible private-COW handles with outer leaf logging and either the cache
journal enabled or ExternalCommandWAL active schedule one bounded leaf-generation
pack slice by default. ExternalCommandWAL disables the redundant cache journal.
Explicit loop disable, an explicitly false leaf-pack switch, restore/catch-up phases, and
the maintenance pause file retain their meanings. A slice retains `flushMu`
through selected-source handoff, copy and equivalent-basis adoption, without
setting the full cache maintenance admission fence. Only after an admitted
selection, exact source resolution and successful target namespace preflight,
the backend captures source FileIDs and stable identities from a retained
ValueLogSet. The original bound cache leaf owner validates every selected active
writer's exact identity under its lane lock before rotating any. Existing writer
rotation installs fresh shared-sequence successors only for those selected active
sources. Closed sources and unrelated lanes are unchanged; copying uses private
fresh-generation staging writers, never the selected source. The retained set
pins the witnessed physical sources through copy and publication. All physical
leaf emitters share the flush fence and borrow their writer only while holding
its lane lock; prepared payloads retain bytes, not old writer handles. Normal
private COW/WAL writers can continue. A failed or partially installed rotation
retains the existing writer reconciliation/error behavior and stops before packed
root publication. Mutable/frozen sources, revisions, command coverage,
and semantic descriptors survive through the original `installCOWBasis(..., nil)`
protocol. Nil-coverage physical adoption retains the original basis logical
sequence, independently of the visible cut's newer mutable or frozen suffix.
The authenticated backend role authorizes only equivalent physical packing;
it grants no new logical publication or callback authority.

After a successful pack or no-op plan, the same flush owner
attempts fallback convergence through the pre-pack basis's captured logical and
canonical endpoint before maintained GC. It reuses complete-cut owner-bound
publication and its accepted Snapshot handoff, appending no command and granting
no new logical coverage. Mutable suffixes remain visible and unconsumed; a newer
frozen suffix safely defers convergence to its checkpoint. Accepted pack errors
still reconcile the exact physical basis before returning; publication/custody
failures do not authorize GC. A later normal slice retries pending convergence
through the backend's existing predicate even when no new pack is selected.
An expired slice does not start fallback publication after joining accepted
custody, and receives no fresh post-pack timeout budget. Native I/O already in
flight and accepted handoffs still complete under their original owner.
Independent readers still retain exact source
files until released; unrelated current writers keep their own files. Convergence
and selected-source handoff do not bypass any root, reader or resource pin.

One pass selects at most two generations and 32MiB of live copying and attempts
at most one subsequent GC. Ordinary production uses the maintained input policy,
without imposing a maximum whole-database size on automatic packing or its GC.
Whole-store planning still scales with the retained roots and files; the slice
is not a hard memory or total-I/O quota. Explicit input-footprint limits remain
available to diagnostic callers. Declined
plans still reach GC so an ordinary later root advance or reader release can
permit retirement. Both recoverable roots, named roots, and exact reader/file
pins remain deletion authority; no root horizon is forced. No-progress passes
back off for 30 seconds. Generations exceeding the slice selection budget remain
visible debt rather than being copied without a bound. The five-second context
is cooperative: it does not bound native I/O, a pending handoff, checkpoint/Close
latency, or writers requiring a flush. Ordinary COW writers that do not require
those owners can proceed while copying. Snapshot/cut allocation or exact semantic
rebinding refusal after publication fails closed; an uncertain backend outcome
remains recovery-required. Copied/expected-reclaim bytes and GC logical retirement
are distinct from actual physical unlink/reclaimed bytes. This scheduling change
makes no performance, settled-memory, or qualification claim.

Ordinary typed INSERTs may append to a manifest-owned column asset segment under
the serialized command-publication context. Exact retained resource authority
must match the existing file and parent before writing; every batch retains its
file-sync/close boundary. Replay and compound source replacement use fresh
output. A private marker in the first committed manifest protects the whole
shared file, including retired gaps or an unacknowledged suffix, until the last
live reference retires. The marker grants no new logical asset authority and
never substitutes for reference integrity or exact GC pins. See the
[typed storage layout](storage-format.md) for the record and rotation rules.

In public command-WAL COW mode, a checkpoint with no dirty cached entries may
still republish the backend fallback root. That publication runs inside the
existing cache maintenance fence: admitted writers drain, the backend publishes,
and the cache captures the exact successor backend basis before writers resume.
Previously captured immutable cuts retain their original basis and values. The
same ordering applies to the final public checkpoint during `Close`.

Native collection commands opened through the public COW owner use the same
public command-WAL group coordinator as raw writes. Durable requests announce
before native producer serialization, without holding a public progress gate.
Registration appends through the original authenticated native staging guard and
installs one complete logical successor before waiting for the covering durable
ticket. Preparation and raw-publication gates end before that wait. An idle
singleton uses the captured-durable append class: it retains one original
canonical command/LSN, adds no collection timer or barrier frame, and performs one
physical command-file sync at final completion. Its append receipt does not claim
that the WAL is already stable. Queued requests retain the coordinator's shared
prefix completion; any root-neutral barrier frame adds no logical transaction.
The first durable registration reserves the epoch's potential barrier before
any durable participant appends. Capture takes that same slot for an actual
barrier or returns it when the sampled prefix already has enough WAL coverage.
Capacity refusal therefore occurs before the participant's canonical assignment.
No durable waiter acknowledges before its dependency-complete file and namespace
obligations succeed. Immediate logical visibility and WAL completion therefore do
not imply that the physical `AppliedCommandLSN` has advanced. Checkpoint or
recovery publishes that physical frontier. Direct backend constructors keep their
inline completion path, and already combined command groups keep their existing
path.

A failure after assignment retains the command identity and is ambiguous to an
ordinary collection caller, even if logical installation did not complete. The
exact successor may already be visible when final synchronization fails; that
failure gives no durable acknowledgement or durable-frontier credit. The handle
requires recovery and the caller must not retry the application callback. A
refusal before assignment has no such publication effect. If a checkpoint
captures a finite cut before a delayed group appends its root-neutral barrier,
optional fallback convergence may defer that proven suffix under the maintenance
writer fence. It does not change the captured cut or accept a different logical
or sealed identity.

## 0. Frozen Publication Contract

This section is normative for every production durability profile. It freezes
the target contract used by the deterministic power-loss oracle and by the
implementation tickets under [#1595](https://github.com/snissn/gomap/issues/1595).
The counterexamples in `TreeDB/power_loss_oracle_test.go` intentionally describe
gaps in the implementation at the time this contract was adopted; later tickets
convert those stable test names into positive conformance cases.

For every generation `N`:

```text
Recoverable(Meta[N]) =>
  Stable(IndexClosure[N]) &&
  Stable(FreelistGeneration[N]) &&
  Stable(ValueLogClosure[N]) &&
  Stable(OuterLeafClosure[N]) &&
  Stable(AuxiliaryAssetClosure[N]) &&
  Stable(RequiredDirectoryEntries[N]) &&
  Stable(PublicationSeal[N]) &&
  Stable(AppliedWALCoverage[N])
```

`PublicationSeal[N]` is the immutable `DurableRootRecordV1` page bound by the
selected meta, together with its `DependencyManifestV1` and COW closure. The
oracle's `before-publication-seal-write` and
`after-publication-seal-write` cuts bracket the exact root-record page write.
The record becomes stable only with the subsequent exact-index sync and becomes
recovery-selectable only after the alternate meta is written and synced. These
events describe ordered writes; they are not claims that an fsync happened.
This DATA seal/META order is unchanged. The temporarily supported explicit V6
PRIMARY format instead stages its opposite complete capsule and performs one
full-dirty PRIMARY file fence covering the capsule and newly sealed banks.
Its actual previous slot and current/parent closures stay intact, and recovery
independently validates every new physical operand before selection. Required
DATA and external-file fences remain separate; a pre-install validation or
completed frontier cannot cover the newly staged capsule. Post-install failure
is ambiguous and blocks further writes until reopen. See
[PRIMARY recovery](recovery.md#temporarily-supported-explicit-primary-capsule-recovery).

`Stable` means present in the modeled image after process-volatile file bytes
and unsynced namespace mutations have been discarded. `Write`, mapped dirtying,
and userspace `Flush` affect only volatile state. File sync promotes the covered
file bytes. Directory sync promotes creation, rename, and unlink of names in
that directory. A file sync cannot substitute for the required directory sync.

The pager's durable full-index barrier uses the same mapped-write policy as its
page-scoped barrier. On Linux, one data sync of the exact retained index file
covers dirty mapped pages; `fdatasync` retries interruption and falls back to
`fsync` when unavailable. It does not first issue `MS_SYNC` for each dirty chunk.
Other platforms retain the explicit mapped-range flush before file sync.
Flush-only `FlushDirtyChunksFrom` still flushes selected mapped ranges without
a file durability barrier, retaining lower chunks for the final sync. Failed
mapped or file sync restores all claimed dirty chunks for retry. These choices
preserve dependency-data, index, publication-seal and alternate-meta ordering,
including outstanding retained index handles after the pager closes; they grant
no new durability to `relaxed`, `command_wal_durable` or `no_wal_fast` acknowledgements.

Root-publication admission charges dependency bytes not fully covered by the
selected durable root's owned closure, plus the candidate's new COW index pages.
Credit requires matching physical identity, generation, digest, namespace and
logical obligations, with coverage of the complete byte/LSN/exact-RID frontier.
A mutable append may also receive credit for an exact durable byte prefix when
its frontier monotonically covers the durable frontier, it preserves every
existing obligation, and every new obligation lies wholly in the appended
suffix. An alias into the durable prefix, an incomparable exact-RID frontier,
or any other mismatch is conservatively charged in full. Producer
file sync and membership in an in-flight visible root do not establish durable
publication. The complete resource closure, pins and sync/validation sequence
remain unchanged. Pending candidates may conservatively charge overlapping new
bytes until their selected durable baseline advances; the soft/hard limits are
unchanged.

The fixed consequences are:

- A relaxed acknowledgement may lose a recent complete suffix after power
  loss. It may not create an incomplete recoverable root or a hole in replay.
- Recovery considers exactly the two alternating sealed meta generations,
  validates each bounded closure, selects the newest complete generation, and
  may fall back to the older complete generation.
- Until a newer sealed root supersedes it, every index page, freelist page,
  value-log record, outer-leaf record, auxiliary asset, command-WAL range, and
  directory entry needed by either recoverable generation remains intact.
- `visibleCommitSeq`, `durableCommitSeq`, and
  `oldestRecoverableCommitSeq` are distinct. Candidate visibility does not make
  a meta recoverable and cannot move the reclamation horizon.
- Reusing low freelist/manifest/record pages does not change this order. A
  capability-certified interval is reserved before output; both recoverable
  slots and snapshot horizons still prevent premature reuse. See the bounded
  placement and pre-visible failed-tail rules in `storage-format.md` (#4627).
- Composite and nested roots carry the deterministic transitive union of their
  child dependencies. Publication does not rediscover dependency closure by
  scanning filenames.
  Coordinator admission checks union compatibility and counts against the
  owned frozen entries without materializing another durable closure. It
  preserves identity, namespace and accumulated logical-reference conflicts;
  frontier validation remains at entry construction. Publication, sync,
  reachability and recovery retain the complete dependency union and pins.
- `Checkpoint`, clean `Close`, and every public `*Sync` operation are durable
  boundaries in every production profile. Command-WAL `*Sync` may stop at a
  stable complete frame closure without forcing a backend root; journal-free `*Sync`
  waits for a sealed root covering the call.
- For explicit `Checkpoint` in relaxed command-WAL mode
  (`command_wal_relaxed`) and explicit public `Checkpoint` in durable
  command-WAL mode (`command_wal_durable` via
  `CheckpointDeferringCommandWALCleanup`), when `durabilitycut` and
  checkpoint/WAL flush test hooks are inactive (and outside automatic
  checkpoints or column compactions), frontier capture records the
  command-WAL frontier without pre-rotating or fsyncing the active WAL segment
  prior to backend materialization; after releasing `writeMu`, it may kick
  asynchronous pre-initialization of the small default fixed-WAL checkpoint
  reserve (`PrepareFixedWALCheckpointReserve`) so reserve initialization
  overlaps with B-tree flush and `WaitThrough`, while backend flush still drains
  userspace WAL buffers and surfaces journal-local failures
  (`FlushCommandWAL(false)`). After backend publication crosses
  `WaitThrough(visibleCommitSeq)` so the durable root's `AppliedCommandLSN`
  durably covers the checkpoint frontier, checkpoint teardown closes the
  command-WAL prefix: if `durableAppliedLSN >= frontier` (under
  `command_wal_relaxed` or `command_wal_durable`, when `durabilitycut` and
  flush-failpoint hooks are inactive), the superseded active WAL segment rotates
  without re-fsyncing its contents immediately before cleanup unlinks it
  (`RotateCommandWALActiveSegment(false)`), while any un-synced new empty target
  retains `dirSyncPending` so the next explicit `Sync`, `CaptureSync`, or
  non-empty rotation persists its directory entry before acknowledging any frame
  on that segment. Under `command_wal_relaxed` specifically, when the caller
  enters via `CheckpointForImmediateCommandWALCleanup()` (used by public
  `treedb.DB.Checkpoint` and `db.CheckpointAndConvergeCommandWAL`, which
  immediately converge the fallback root slot and unlink covered WAL segments
  with a WAL directory sync before returning) and `durableAppliedLSN >= frontier`
  (with `durabilitycut` and flush-failpoint hooks inactive), teardown also skips
  fsyncing already-closed rotated WAL segments and their rotation namespaces in
  `syncCommandWALDependenciesWithRotationMode` while still syncing all non-WAL
  resource dependencies. Similarly, automatic deferred-cleanup prefix
  preparation (`PrepareCommandWALCoveredPrefixCleanup()` under
  `command_wal_relaxed` on single-lane journals, with `durabilitycut` and
  flush-failpoint hooks inactive) obtains `durableAppliedLSN` as the minimum
  `AppliedCommandLSN` across all non-empty recovery-selectable on-disk durable
  root slots under `durablePublishMu` (failing closed to `0` on pending,
  ambiguous, or inconsistent durable-root state) and calls
  `closeCommandWALCheckpointPrefixWithMode(..., deferCoveredRelaxedRotationSync=true, requireDurableAnchor=true)`:
  it skips fsyncing closed rotated WAL segments and their rotation namespaces
  whose `MaxLSN <= min(durableAppliedLSN, frontier - 1)` even when concurrent
  post-frontier writes advance `frontier > durableAppliedLSN`, while preserving
  all non-WAL dependency barriers and always syncing at least one later
  same-lane segment (either an uncovered closed rotated segment or the
  non-empty active segment containing `frontier`, never skipping active-segment
  sync when `requireDurableAnchor` is set) whose valid first frame has
  `firstLSN <= durableAppliedLSN + 1` so recovery has a durable upper-bound
  coverage proof if a crash occurs before deferred cleanup unlinks the skipped
  segments (see [recovery](recovery.md)). Multi-lane journals, direct
  `CheckpointWithoutCommandWALCleanup()` callers that retain closed WAL segments
  on disk (such as `ExportPITRBackup`), `durabilitycut`, flush-failpoint hooks,
  and all `command_wal_durable` checkpoints preserve full rotated-segment file
  barriers.
  If any concurrent post-frontier write advances
  `frontier > durableAppliedLSN` (or under `durabilitycut`, active test hooks,
  automatic checkpoints, column compactions, or direct cache-level durable
  `Checkpoint`), teardown falls back to synchronous prefix sync and rotation
  (`RotateCommandWALActiveSegment(true)`), which skips a redundant `fdatasync`
  on the superseded segment only when `journalFileSync` proves that exact
  segment sequence and flushed physical byte offset were already durably synced
  with no error (`!durabilitycut.Enabled()`, `!dirSyncPending`, and default sync
  hook) and avoids double-syncing the parent directory on fixed-container
  publication.
  In addition, under `command_wal_durable` (`ExternalCommandWAL` with strict
  sync), value-log and outer-leaf segment rotations defer predecessor-segment
  `fdatasync` and parent-directory `fsync` until the next durability barrier
  (`StableResourceSet.SyncThrough`, `Checkpoint`, `Close`, `Sync`, or
  `FlushValueLogExternalRefs`), tracking deferred rotation state independently
  of active-writer `vlogDirty`/`vlogSyncPending` flags so intervening
  synchronous appends on the successor segment cannot bypass predecessor sync
  before durable root publication (see
  [storage format](storage-format.md)).
  Under `command_wal_relaxed`, pressure-only COW materializations
  (`cowGenerationPressureMaterialization`, `cowReservationPressureMaterialization`,
  and `cowSynchronousPressureMaterialization`) follow the same pre-publication
  WAL deferral when `durabilitycut` and checkpoint test hooks are inactive: they
  drain userspace WAL buffers via `FlushCommandWAL(false)` without issuing an
  active-segment `fsync` or rotating/unlinking the WAL, relying on the durable
  root publication (`AppliedCommandLSN`) and command-WAL v2 recovery to skip
  frames `<= AppliedCommandLSN` and classify any un-fsynced relaxed suffix above
  the durable frontier.
  Newly rotated empty stream or fixed WAL segments that are already
  directory-synced record `cleanEmptySynced` so redundant empty-segment syncs
  are skipped until bytes are appended, while explicit barrier syncs on
  unrotated segments always execute their file sync.
- Durable-root publication tracks a live-session completion receipt for the
  currently selected durable slot (`dataCompletion`, never minted by reopen or
  rebuild). When `durabilitycut` is inactive and every dependency in a new
  durable-root candidate is already producer-certified (`ContentSynced` with a
  stable namespace) or matches an unchanged mutable-append outer-leaf/value-log
  handle and frontier already synced by that live-session parent slot
  (`DependenciesCoveredBy`), the transaction skips redundant dependency file
  re-fsyncs while preserving index data-before-meta sync ordering. When
  `durabilitycut` is inactive, deferred outer-leaf directory syncs
  (`syncPendingLeafLogDir`) may run concurrently with `index.db` data sync
  after page materialization (both joining strictly before any alternate meta
  write), and operational/stable leaf-generation manifest file syncs may run
  concurrently with pre-flushed external dependency file syncs (both joining
  strictly before the manifest rename). For an isolated same-root fallback
  convergence where the opposite meta slot is already durable at identical
  `UserRootPageID`, `SystemRootPageID`, `AppliedCommandLSN != 0`, and covered
  dependencies (`singleBarrierSameRootFallback`), the alternate record pages
  and alternate meta slot may be persisted in one full `index.db` sync because
  recovery validates the new record/freelist/manifest digests before selection
  and falls back to the intact opposite slot on any torn write.
- In fixed-container command-WAL mode when `durabilitycut` is inactive,
  captured durable-prefix syncs (`CommandWALCapturedPrefix.Sync`) may overlap
  pending rotated-segment parent-directory syncs (`wal`) concurrently
  with the active segment `fdatasync`, joining both barriers strictly before
  closing `commandWALDurableLSN` or acknowledging any caller; failure of either
  barrier poisons the handle (`ErrRecoveryRequired`) and retains retry debt.
  Checkpoint teardown may pre-scan read-only closed WAL segments concurrently
  with fallback root convergence, re-validating exact file identity and size
  before consuming cached scan results at cleanup.
- Value-log dictionary publication persists dictionary bytes (inline or 2 KiB
  inline chunks by default, or optional raw `dictID=0` `ValuePtr` records in
  `value_vlog/` lane `SystemValueLogLaneID`), content hash, frame group
  size `K`, leaf payload mode, and class/global current markers inside
  `index.db`'s `SystemRootPageID`. `SystemRootPageID` outer-leaf placement obeys
  `systemRootUsesOuterLeaves()` uniformly (pager leaves when
  `FreshSystemPagerLeaves=true`, or strictly non-dictionary `dictID=0` outer
  leaves in `leaf_vlog` when `FreshSystemPagerLeaves=false`). Direct/standalone
  publishers commit via `ApplySystemOps`; background value-log dictionary
  training stages updates in memory via `StageSystemOps` / `StagePublishDict`
  and piggybacks them atomically onto the next eligible user-root flush or
  checkpoint commit (`RootPublicationBuildGroup` in COW mode, excluding
  same-root fallback convergence, or serialized `Batch` in non-COW mode) with a
  bounded idle-coalesce flush fallback (`FlushStagedSystemOps`). Under
  journal-backed profiles (`command_wal_durable` and `command_wal_relaxed`,
  i.e., whenever command-WAL durability is active), staged dictionaries
  activate for foreground writers only after `index.db` has been synced through
  the piggybacked `CommitSeq` (and periodic `currentDictIDForClass` refreshes
  defer while unsynced system ops are pending, dispatching older sync waiters
  in commit order), ensuring no durable command-WAL record can reference an
  unpersisted dictionary; under `no_wal_fast`, activation occurs immediately
  upon piggybacked commit without an extra fsync. When a dictionary uses a `ValuePtr` in `value_vlog/`, the raw
  `dictID=0` record stays pending-GC pinned until publication or abandonment,
  is flushed and synced before a synced `index.db` commit, and value-log
  rewrite preserves `dictID=0, templateID=0` raw encoding for all
  `SystemRootPageID` pointers.
- A write or sync error after target-meta bytes may have been dirtied poisons
  the writable handle. Writes, publication, cleanup, GC, rewrite, and
  reclamation fail with the public recovery-required error until reopen.

### Additive outer-leaf dependency capture

For an ordinary outer-leaf apply, optimistic writes, serialized fallback, and
physical build groups capture the exact producer's created and current segment
inventory after apply and before final registration acknowledges created
segments. The apply-local delta records this physical membership separately
from logical `ValuePtr` counts. Capturing only current segments, or capturing
after acknowledgment, loses non-current segments when one apply rotates more
than once. Ordered-root publication uses the same inventory helper.

Reuse remains conditional on the existing apply evidence: fresh additive
publication may retain the predecessor's raw dependency superset, while
ordinary overwrite, delete, and range-delete evidence requires exact candidate
projection. Nil/untrackable deltas, pager-backed roots, and unchanged/no-op
publication retain their existing eligibility. A missing inventory falls back
to projection; inventory errors and unregistered required identities fail
closed. Registration still precedes stable handle/frontier capture, and all
required resource bytes and namespace entries are synced before recoverable
meta publication. Successful `*Sync`, `Checkpoint`, and clean `Close` retain
their durability guarantees.

Grouped ordered-root command-WAL batches also build these existing reference
deltas. A successful empty collection-descriptor census admits a pure cold
attachment when every grouped predecessor is zero, each produced root is
distinct and nonzero, and the new inline descriptors consume exactly those
outputs. Repeated descriptor references to one output count that root once.
Outputs must not alias the implicit user or old/new system roots. A census
error is not an empty census. Foreign or unused outputs, malformed or pointer
descriptors, overlapping descriptor ranges, unavailable required tracking or
producer evidence retain the existing projection/error path. Warm descriptor transitions
retain their existing bijective-coverage proof. This admission changes neither
registration and sync ordering nor destructive-maintenance authority.

### 0.1 Normative publication state machine

| State | Stable authority | Permitted next action | Failure rule |
|---|---|---|---|
| `visible` | last sealed complete meta; candidate is process-local | prepare a complete candidate and its transitive dependency set | discard private work; retain the old recovery horizon |
| `dependencies-stable` | old sealed metas plus synced dependency bytes and names | write/sync COW index, freelist, manifest, and seal pages, excluding meta | retain dependencies and retry; no new meta is recoverable |
| `sealed-candidate` | old sealed metas plus complete stable candidate closure | write the alternate meta exactly once | any error after target-meta dirtying poisons the handle |
| `meta-dirtied` | old sealed metas remain the only proven recovery authority | sync the target meta | any error poisons the handle; recovery validates both slots |
| `meta-stable` | newly synced, validated meta and its complete closure | advance `durableCommitSeq`, then the recovery/reclamation horizon when safe | cleanup still requires exact sealed coverage proof |
| `cleanup-eligible` | both recoverable metas and all pins remain protected | unlink only proof-covered WAL/assets, then sync deletion directories | a stale plan deletes nothing; unsynced unlink is not durable deletion |

The alternate meta slot is selected from the last successfully synced durable
meta slot, never from visible or candidate state. No dependency, directory,
index, meta, or durability wait occurs while DB/write/commit/root-build
serialization locks are held.

### 0.2 Normative mode and API matrix

`Collection.PrepareInsertBatchOwned` is private, identity-free work for an
eligible JSON semantic-stream insert. Its result is not a publication state,
command-WAL frame, or acknowledgment. Only `PreparedInsertBatch.Commit` enters
the ordinary ordered insertion/publication path; it preserves the selected
profile's WAL, asset-sync, recovery, and acknowledgment requirements in this
matrix. Abandoning preparation cannot advance the durable frontier or grant GC
authority over an asset.

Preparation enforces finite row, document, cursor, and schema limits before
the ordered publisher assigns an LSN. A resource-limit error must not be
retried through ordinary `InsertBatch` by a bounded caller; an unsupported
configuration may use ordinary insertion. The memory credit applies to
all request-owned source, prepared, WAL, typed, sidecar, pager, zipper,
value-log Manager, visible-install, and sealed-root publication work. The
prepared caller must retain that credit until `Commit` returns.

The prepared ordered publisher permits an installed value-log dictionary
lookup callback, but inspects every outer-leaf record prefix before decoding.
It rejects a dictionary-coded source before the callback or dictionary codec
cache can allocate. This guard applies to the pre-WAL root census and the
post-WAL read-only, caller-root, context-root, and system-root zipper paths.
Ordinary value-log decoding keeps its existing dictionary and multipart-frame
behavior.

`PreparedInsertBatch.Commit` therefore waits through sealed-root publication
for its exact commit sequence, including in command-WAL profiles where an
ordinary write may acknowledge after its command-frame boundary and before
root sealing. This stronger prepared completion boundary keeps the fixed
publisher credit live through resource and manifest cloning, seal COW
preparation, and allocator-debt prefix construction. It does not change the
ordinary acknowledgement column in the profile matrix below.

These canonical profiles define the current public surface. `bench_unsafe` is
explicitly outside the production guarantee.

| Profile | Ordinary acknowledgement | Public `*Sync` | `Flush` / `FlushAll` | `Checkpoint` and clean `Close` | Modeled power-loss result |
|---|---|---|---|---|---|
| `command_wal_durable` | waits for stable complete command-frame closure | same durable frame closure; root publication is not required | visibility/draining only | waits for a sealed complete root covering the captured frontier | every durable acknowledgement recovers; selected root is complete |
| `command_wal_relaxed` | may lead WAL and root sync | waits for stable complete command-frame closure | visibility/draining only | waits for a sealed complete root covering the captured frontier | may lose only a complete recent suffix; replay remains contiguous |
| `no_wal_fast` | may lead sealed-root publication | waits for a sealed complete root covering the call | visibility/draining only | waits for a sealed complete root covering the captured frontier | may lose only a complete recent suffix back to the last sealed root |
| `bench_unsafe` | benchmark-defined | benchmark-defined | benchmark-defined | benchmark-defined | no production guarantee |

All production profiles enable integrity checks. `Flush` never means file or
directory sync. There is no implicit relaxed downgrade for an explicit sync
request and no public fast-close/abort alias in this contract.

## 1. Durability Modes

The resolved profile owns `Options.Durability`; the durability enum alone is
not a public acknowledgement contract.

### 1.1 `DurabilityDurable` (`command_wal_durable`, default)

- Command WAL is enabled.
- Ordinary supported public acknowledgements wait for a stable,
  dependency-complete command-WAL prefix.
- Sync operations (`SetSync`, `WriteSync`, `DeleteSync`) use the same durable
  prefix boundary; they need not checkpoint the backend root per call.
- For foreground durable command-WAL ordered-root publications (outside explicit
  synchronous root finalization or recovery replay), once the authoritative
  Command WAL frame is durably synced, operational leaf-generation manifest
  replacement and advisory `.lenidx` persistence are deferred until a
  non-deferred synchronous root finalization, `Checkpoint`, `Close`, or admitted
  leaf-generation maintenance (`rootPublication` continues sealing roots
  asynchronously, and crash reopen reconciles unrecorded leaf-log segments and
  replays the durable Command WAL). When caller deltas are already materialized
  and no prepared-point limits or `durabilitycut` hooks are active, durable
  Command WAL append/sync may overlap with COW root apply under the same commit
  serialization locks, joining before error checks or visibility publication.
- Checkpoint and clean close publish a sealed complete root.

### 1.2 `DurabilityWALOnRelaxed` command-WAL relaxed / legacy compatibility

- With `CommandWAL=true`, ordinary command-WAL frames use relaxed
  acknowledgement, while explicit sync operations close and persist a durable
  V2 prefix before acknowledgement.
- Without command WAL, this is the legacy compatibility cached redo-journal
  mode with relaxed sync operations.
- Ordinary writes remain crash-consistent for process failure patterns and may
  be lost across power loss; a successful command-WAL explicit sync is durable.

### 1.3 Legacy compatibility `DurabilityWALOffRelaxed`

- Command WAL and the legacy compatibility cached redo journal are disabled.
- Value log remains enabled.
- Ordinary writes may acknowledge ahead of sealed-root publication.
- Explicit sync operations wait for a sealed complete root covering the call.
- `Flush` is a visibility/draining boundary. `Checkpoint` and clean `Close`
  wait for a sealed complete root covering their captured frontier.

This document owns the canonical durability-mode matrix. Other docs may
summarize these modes but should not maintain independent durability matrices.
Supported collection commands use this same profile matrix even when their
process-visible writes are buffered and root publication follows later. See
`collections-write-domain.md` for staging, visibility and replay coverage;
unsupported commands must fail before admission rather than weaken a durable
profile. `user-command-wal.md` owns command coverage and encoding. The older
collection root-delta WAL plan is deprecated historical context.

## 2. Value Placement (Inline vs Pointer)

### 2.1 Threshold selection

- Baseline inline threshold: 512 bytes (`page.DefaultInlineThreshold`).
- Cached-mode pointer threshold default: 512.
- `ValueLog.PointerThreshold > 0` overrides default.
- `ValueLog.ForcePointers=true` stores all values out-of-line.

### 2.2 Pointer hard cap behavior

If `ValueLog.MaxRetainedBytesHard` is set and retained bytes exceed the cap,
new large values stop using pointers until pressure drops.

## 3. Cached-Mode Write Pipeline

For each write batch, implementation conceptually performs:

1. Choose lane.
2. For eligible values, append to value log and build `ValuePtr` references.
3. If WAL enabled, append to the commit-log segment family. Pre-command-WAL
   directories use the legacy raw batch payload (inline or RID form);
   command-WAL directories use a `RawKVBatch` command frame payload.
4. Apply entries to mutable memtable.
5. Acknowledge caller based on sync mode and durability mode.

Journal and value-log writes are decoupled resources with separate rotation/sync paths.
The mutable-memtable installation above describes existing cached modes.
Explicit immutable COW mode uses the prepared sequence below and preserves the
selected profile's acknowledgement boundary.

The backend point-write combiner is work-conserving. After its first blocking
receive, it takes only requests already queued, in FIFO order, up to the existing
64-request limit, and immediately applies the collected batch. It does not wait
for speculative arrivals. Requests accumulated during apply remain queued for
the next bounded collection. This scheduling policy does not change request-owned
key/value or MVCC-input binding, direct queue-saturation fallback, publication
poison checks, or the underlying batch durability path. Any collected sync request
makes the entire batch use `WriteSync`; all collected callers receive its common
result. On observed stop, collected work is applied and remaining queued requests
receive the existing closed error. Completed request pointers are cleared from
the reusable local batch storage after result delivery.

### 3.1 Target raw-KV revision flow

Entry revisions are target native write metadata, not a separate write domain.

- Raw KV writes assign the next live-entry revision as part of the same logical
  mutation that installs the value/tombstone in the memtable or backend root.
- All raw-KV write paths draw revisions from one persisted revision domain. The
  hot path should be a scalar allocator/floor selected with the root metadata,
  not a second ordered-root write. Open, replay, profile changes, and Raft
  failover must seed the active allocator above the durable `MaxEntryRevision`;
  otherwise versioned mutation support fails closed before visibility.
- Cached mode must carry revisions through mutable memtables, queued memtables,
  flush iterators, merge iterators, and backend publication before versioned
  reads are advertised as supported.
- Backend-only mode must carry revisions through `batch.Entry`, zipper apply,
  leaf builders, and root publication without publishing an additional
  metadata root per user commit.
- Command-WAL mode records deterministic logical raw KV commands before
  visibility. Live apply and replay use the accepted command LSN as the
  mutation revision for every raw key touched by that command frame only when the
  command LSN allocator is seeded above the persisted revision floor. Otherwise
  the accepted command frame must carry one effective mutation revision for the
  raw keys it touches.
- Backend-only WAL-off raw writes use the backend commit sequence that publishes
  their root as the mutation revision only when that sequence is seeded above the
  persisted revision floor; otherwise the backend path must allocate from the
  shared revision domain before building/publishing the root.
- Cached WAL-off raw writes use a cached mutation sequence allocated before the
  mutable memtable entry becomes visible. That same revision is carried through
  queued memtables, flush/merge iterators, and backend publication; flush must
  not rewrite a snapshot-visible revision.
- Future Raft-applied raw writes use the Raft apply identity as the mutation
  revision, and any local command-WAL frame for that apply must carry or derive
  that same identity.
- Sync boundaries cover the value, revision, and local recoverability boundary
  together. When a backend root is published, the root tuple and any applied
  command boundary are selected with that value/revision effect. In cached
  WAL-on mode, `WriteSync` must not require backend root publication per point
  write; it covers the accepted WAL frame, value/revision payload, and memtable
  replay input until a later flush/checkpoint publishes roots. A crash must not
  recover a value without the matching revision or a revision without the
  matching value.
- Implementations must treat a sidecar-per-write revision tree as a rejected
  design for this target because it adds a second publish to the hot raw write
  path.

### 3.2 Commit Fence Metadata (WAL + Value Log)

For commit-log batches that carry sequence numbers (`Record.Seq > 0`), the
sequence acts as a durable commit fence:

- all records in a batch share one commit sequence (enforced by commit-log
  batch writer and validated during recovery replay),
- RID-backed records in that batch are only published during recovery when all
  referenced RIDs are present in the scanned value-log set,
- if any RID is missing (for example, partial/torn value-log flush), the whole
  fenced batch is skipped.

This prevents replaying partial pointer commits and avoids phantom pointer
visibility after crash recovery.

This skip behavior is specific to the existing pre-command-WAL cached key/value
commit log and its RID fence. The target user-command WAL replaces raw
`commitlog.Record` batches with `RawKVBatch` command frames, uses command LSN
ordering and applied-LSN checkpointing, and does not require compatibility
replay for old raw record batches after `command_wal_v2` activation. Complete
command frames whose dependencies or external refs are missing fail recovery
closed unless the command kind defines a formal idempotent skip rule.

`Options.JournalCompression` is not command-frame compression. Strict V2
command frames remain raw length/CRC-bounded segment records even when generic
commitlog compression is requested, so torn-tail inspection can classify the
frame identity, LSN, and durability class before replay. A compressed command
WAL therefore requires a dedicated payload-aware format and recovery proof;
turning on generic segment compression is intentionally rejected by strict V2
readers and is not a write-throughput optimization.

Command-WAL collection writes add a stronger visibility boundary for command kinds
that are `WAL-supported`: no collection read, scan, uniqueness check,
update/delete planner, or pending-state merge may observe a mutation before its
command WAL frame is committed/recoverable. Unsupported mutation kinds must be
classified as `WAL-rejected` or `WAL-off-only` in `user-command-wal.md`.

Raw public key/value writes are part of the command-WAL surface when a DB is
opened with `CommandWAL=true`: `Set`, `SetSync`, `Delete`, `DeleteSync`,
`DeleteRange`, `Batch.Write`, and `Batch.WriteSync` append typed `RawKVBatch`
command frames before publishing visibility. Public cached raw operations that
cannot be replayed as typed commands yet fail closed with
`ErrCommandWALRejected`; currently that includes callback-based `Update` and
`UpdateSync`.

Raw backend apply routes are also part of the span-native default-admission
support surface. Backend stats report `treedb.raw.span_native.route.<route>.*`
for point puts, point deletes, mixed point batches, range-delete batches, empty
batches, mixed range-delete batches, and close/checkpoint drains. Default-auto
admitted point routes may use span-native apply; unsupported backend rows fail
closed with named reasons such as `range_delete_barrier`, `below_threshold`,
`disabled`, `admission_policy_decline`, or `close_or_checkpoint`. Public
command-WAL `Update` and `UpdateSync` rejections are reported under
`treedb.raw.span_native.public.route.<route>.fallback.reason.command_wal_barrier.*`
because they return before a backend batch exists; backend
`treedb.raw.span_native.route.<route>.*` counters preserve
`command_wal_barrier` only for backend batches that exist but are explicitly
fenced by command-WAL publish or checkpoint applied-LSN boundaries.

The user-command WAL is a local crash-recovery log. Raft entries share typed
command-envelope payloads; consensus ordering and local recoverability remain
separate responsibilities. Raft collection executors establish prepared
operation ownership before local append and retain it through apply and frame
finalization or abort. Their already-drained staging and teardown guards remain
held through the callback; callback-local Append Options transfer that same-DB
capability once to the handle, without reacquiring raw or the global append
mutex. Finalize or Abort releases it exactly once. Ordinary local Append runs
registered raw-publish barriers before assignment, including catalog commands
and published foreign reservations. Unassigned pending-drain handoffs release
owned leases before draining and revalidate before assignment; queued requests never lend
their leases to a worker. See the [collection command-WAL locking contract](../../../docs/contracts/LOCKING.md#collection-command-wal-ownership).

### 3.3 Optional negative lookup publication coverage

With `NegativeLookupFilterBytes` enabled, optimistic and serialized backend
point apply reuse normalized `ApplyPlan` keys to set monotonic membership bits
before candidate installation. Logical grouped apply contributes keys from
every intermediate batch to the final candidate. Queued visible activation
carries only prepared coverage and existing index/base/candidate coordinates;
hashing stays outside its bounded, non-fallible in-memory publication swap.
Command-WAL combiners inherit these batch paths. Explicit current-root
command-WAL metadata publications bind the unchanged user root under the same
durable gate and carry an exact base/candidate coverage token with no mutation
keys. Arbitrary supplied-root candidates remain uncovered.

Coverage does not authorize durability, weaken dependencies, or change command
acknowledgement semantics. Failed/abandoned output may set extra bits safely.
Unknown root/index replacement publishes an uncovered view; descendants remain
exact until a complete reopen bootstrap. See the
[negative point lookup contract](contracts.md#251-optional-negative-point-lookup-coverage).

### 3.4 Explicit immutable COW installation

For `MemtableMode="cow_btree"`, final cached pointer/revision metadata is assigned
under existing prepared-command authority. All changed-shard private roots,
cut vectors and distinct resource leases are admitted before append. Canonical
RID resolution, payload encoding and dependency closure remain owned by the
existing backend intent. A pre-append finalizer verifies identical staged and
canonical metadata and attaches independent generation read leases, including
the self-contained materialized-RID case with a nil WAL external closure.

WAL custody is not transferred to cache readers. After append and release of
the WAL barrier, one already-prepared cut is installed without allocation,
rebase or root rebuilding. The `no_wal_fast` profile uses the same final metadata authority;
explicit sync releases writer/admission ownership before sealed-root Checkpoint.
Unsupported raw surfaces and raw capacity refusal stop before acceptance.
Native composite preparation uses the same owner and final installer: its admitted
internal finalizer may bind actual-LSN assets after assignment, and any failure
there retains original assigned custody and poisons continuation without a partial
install. Ordinary NoWAL native publication needs no canonical intent; typed
actual-LSN finalization remains a WAL operation. Post-append ambiguity/poison/reopen
rules are unchanged.

For eligible inline typed collection inserts, the complete canonical command
contains the input needed to rebuild the column assets. Private preparation
retains declared typed vectors and the noncolumn residual in the original native
state. It assigns no provisional LSN or asset generation. The original command
append assigns the actual LSN and aggregate member ordinal before one complete
raw-and-collection cut becomes visible. This route initially supports durable
command WAL, one top-level `int64` column owned by `typed_column_part`,
semantic-stream-v1 noncolumn retention, and no secondary indexes. The initial
route admits one typed insert member per transaction and one typed collection
per finite checkpoint cut; a second typed collection is refused before append
until that cut drains. Other layouts, operations, profiles and broader cohorts
require their own eligibility and lifecycle qualification.

Checkpoint materializes these typed sources through the captured prefix's
original build group, snapshot, finite reservation and resource closure. Each
source keeps its actual command identity; checkpoint progress cannot replace it.
The physical build installs primary, manifest, row-locator and retained-stream
roots together, preserving held cuts and any newer accepted suffix. Inline
replay uses the same canonical aggregate without appending another command.
External inputs absent from that aggregate still need preaccept resource closure.

Failure before complete logical installation retains original assigned custody
and exposes no member. A later accepted physical-build failure retains the
already complete logical cut and the original failed build and output authority,
fences further mutations, and installs no partial disk basis. It is terminal for
that owner; a fresh owner recovers the canonical suffix. A failed build cannot
be retried by replacing its ledger or refunding its original reservation.

For ordinary new public command-WAL stores in this mode, the main physical backend
uses the existing DATA root publication path. Foreground acknowledgement installs the
prepared C1 cut against its existing backend snapshot; it does not checkpoint
on acknowledgement. Dictionary and template stores have independent lifetimes
and default to DATA unless explicitly selecting or reopening PRIMARY. A newly acquired cut after checkpoint binds the exact
successor backend StateToken, while held cuts retain their original basis and values.

An explicit native standalone journal acknowledgement uses the forced
command-WAL prefix boundary only on the active durable owner's fixed writer.
That boundary retains the original owner until the captured journal and its
dependencies finish syncing. Other native configurations use a checkpoint.
In particular, relaxed ext4-stream retains the applied-root seal before ACK.

Checkpoint flushes one captured prefix against its captured backend basis,
streams bounded private chunks through one backend publication group and removes
only the proved-covered prefix at handoff. It retains the acceptance receipt
even if later waiting/cleanup reports an error. A permitted retry completes
handoff rather than reapplying the accepted prefix. Existing Applied-LSN,
dependency-prefix and sealed dual-meta boundaries govern durability and cleanup.
Explicit command-WAL checkpoint also converges the fallback DATA slot when
needed. The two slots must bind matching complete roots and applied command
coverage before cleanup; a matching LSN alone does not establish that proof.
Automatic COW command-WAL checkpoints also converge that captured prefix when
its accepted Snapshot remains the exact frozen boundary. They reuse the
complete-cut publication and Snapshot handoff at the same applied LSN, without
appending a command or consuming newer mutable raw or semantic writes. When
the frozen cut exactly matches the already sealed disk basis, fallback publication
drains the WAL buffer, checks journal health, and reuses that coverage. It
still seals the other DATA slot
and all of its storage dependencies. A newer
frozen suffix defers convergence to the next checkpoint. Covered-segment cleanup
remains on the existing worker after checkpoint admission is released, and still
checks both recovery slots, active generations, resource pins and namespace
durability before deleting a segment.
See [COW publication and lock ordering](cow-cache-publication.md).

The temporary explicit/persisted PRIMARY route retains its original capsule
constructor and promotion. Its fallback refresh compares complete directory
operands across distinct fixed slot addresses; matching LSNs alone are insufficient.

## 4. Backend Commit Model

Backend applies flushed operations through copy-on-write zipper merge.

Commit visibility sequence:

1. rewrite affected pages,
2. optionally sync page data,
3. write next meta page (`MetaPage0` or `MetaPage1` alternating),
4. optionally sync meta write,
5. publish new state (commit sequence, roots, value-log set).

Target conditional transactions use the same backend commit model for final
publication. The transaction body may perform reads and stage writes without
holding the final commit lock. Commit validation runs against the transaction's
snapshot/read-set token and the recent-write oracle immediately before publish.
The final validation, recent-write oracle update, and root/meta publication
must be one serialized commit/CAS boundary so two conflicting transactions
cannot both validate against the same pre-publish state. The transaction body
must remain outside that final serialized boundary.

## 5. API Durability Semantics

### 5.1 Non-sync APIs

- `Set`, `Delete`, `Batch.Write` follow the selected profile's ordinary ACK
  class. `command_wal_durable` covers a stable recoverable command-WAL prefix
  before memtable publication and return. `command_wal_relaxed` drains WAL
  userspace buffers to the kernel and publishes without forcing fsync; ACKed
  WAL bytes are not retained solely in userspace. Kernel draining is not a
  backend tree flush or checkpoint. Other relaxed profiles retain their
  documented profile-specific recovery boundaries.

### 5.2 Sync APIs

- `SetSync`, `DeleteSync`, `Batch.WriteSync`: in command-WAL profiles, a durable
  command-frame prefix; in `no_wal_fast`, a sealed complete root covering the
  call. Legacy profiles without command WAL retain their historical journal
  boundary semantics.

### 5.3 External-version MVCC commits

The opt-in `TreeDB/mvcc.Store.CommitAt` and `CommitGroupAt` validate encoded
puts/tombstones, duplicate physical keys and the discard floor before writing.
A single record uses optional public `Set` or `SetSync` capability; larger
publications and adapters without that capability use one raw TreeDB batch.
An oversized command-WAL `SetSync` selects the batch route before any append,
allowing compact persistent-value references. A point-write error is never
retried as a batch. A staging error closes the unwritten batch; a commit error
may be ambiguous as to whether the complete publication committed, but partial
visibility is forbidden.

- `CommitRelaxed` uses `Set` or `Batch.Write` and follows the selected profile's
  ordinary ACK class. On a relaxed command-WAL profile it is an atomic
  visibility and kernel-drained WAL boundary without forced fsync.
- `CommitDurable` uses `SetSync` or `Batch.WriteSync`. Production profiles
  support explicit durable opt-up even when ordinary ACKs are relaxed. In a
  command-WAL profile a nil return covers the stable recoverable WAL prefix
  and memtable publication, including required external payload dependencies;
  it does not force a backend-root checkpoint.
- After timestamp/mode and non-nil Store validation, empty mutation lists are
  no-ops: they do not access storage, probe the handle's open/durability state,
  or manufacture a sync boundary.

External timestamps are key bytes in the reserved MVCC subspace. They neither
select TreeDB's internal commit sequence nor invoke conditional transactions;
the caller owns conflict detection and timestamp assignment.

`AdvanceDiscardFloor` and `PruneVersions` accept the same relaxed/durable mode
split. Durable floor advancement publishes its metadata record with
`Batch.WriteSync`, including explicit opt-up on relaxed production profiles.
Durable pruning first re-writes and
syncs the already-published floor, then syncs each bounded delete batch. Thus a
recovered physical deletion cannot exist without a recovered floor that rejects
affected historical reads. Relaxed maintenance is atomic and ordered but has
only the configured relaxed crash boundary; a later checkpoint/close is needed
for a reopen guarantee. Repeating the current floor in durable mode is an
explicit durability upgrade and re-syncs the metadata; only the equal relaxed
advance is a no-op.

### 5.4 Collection API Durability

Collection mutators do not have separate `*Sync` Go methods. Their baseline
acknowledgement is profile-dependent, as defined in
`collections-write-domain.md` and the normative matrix in section 0.2. The
following guarantees apply to collection command kinds marked supported in
`command-wal-support-matrix.json`; unsupported operations must fail closed rather
than silently use a weaker flush-boundary guarantee:

- `DurabilityDurable`: ordinary supported collection/catalog mutator success
  waits for the typed command and all required external refs to form a stable,
  dependency-complete command-WAL prefix. It is power-loss durable without an
  immediate backend-root checkpoint.
- `DurabilityWALOnRelaxed`: in the command-WAL relaxed profile, ordinary
  collection/catalog success may lead the stable WAL frontier. A successful
  backend `DB.Checkpoint` or clean `DB.Close` waits for a sealed complete root
  covering its captured frontier, including required external dependencies.
  `Collection.Flush` and `CollectionManager.FlushAll` only drain visibility;
  neither establishes power-loss durability. Until a durable boundary covers
  them, recent ordinary acknowledgements may lose only a complete suffix.
- `DurabilityWALOffRelaxed`: under production `no_wal_fast`, ordinary success
  may lead sealed-root publication and an explicit sync waits for a sealed root
  covering the call. `Flush` and `FlushAll` remain visibility/drain operations;
  `Checkpoint` and clean `Close` are sealed-root boundaries. The separate
  `bench_unsafe` profile carries no production guarantee.

`Flush` and `FlushAll` publish roots and advance `AppliedLSN` when they cover
typed command frames. `Checkpoint` is the database-wide durability/cleanup
boundary. `Close` is a final admission-cut and safe-reopen boundary, not a
promise that every safe-to-delete WAL file was physically removed.

### 5.5 pgwire COPY acknowledgement

The standalone `treedb-pgwire -durability durable` configuration uses a classic
backend with `DurabilityDurable` and command WAL disabled. For a nonempty
`COPY FROM STDIN`, both simple and extended query protocols drain collection
writes and wait for a sealed root covering the inserted rows before sending
`CommandComplete`. If the rows were accepted and that barrier fails, the server
sends an `ErrorResponse` reporting an ambiguous commit outcome. Clients should
reconcile the rows before retrying.

Command-WAL and relaxed owners use their ordinary acknowledgement contract.
Empty COPY input returns a zero count without forcing a seal.

Streaming `COPY ... FROM STDIN (FORMAT json | ndjson | jsonl)` is a non-transactional
bulk-ingest path that commits each bounded `Collection.InsertBatch` as it fills
(default `256000` rows / `64 MiB`). On `CopyFail`, transport error, collection
incarnation change, or an invalid line under `ON_ERROR stop`, earlier committed
batches remain visible and the server returns an `ErrorResponse` whose message
includes `(committed N rows in earlier batches)` when `N > 0` so clients can
reconcile the accepted prefix before retrying. Transport EOF without `CopyDone`
does not process an unterminated trailing line.

## 6. Checkpoint Semantics

`DB.Checkpoint()` in cached mode is a forced durability/cleanup boundary.

Checkpoint ownership and writer admission are separate states:

- `flushMu` serializes checkpoint/flush ownership. `checkpointMu` and its
  condition variable serialize checkpoints and wake writers when an admission
  phase changes. The `checkpointing` state remains active for the entire
  operation.
- `writeMu` is held only for the frontier cut. While it is held, checkpoint
  rotates the non-empty mutable memtable into a stable queue, captures the
  queue frontier, and invokes the command-WAL cutover hook. The hook snapshots
  the maximum covered command LSN and rotates the active command-WAL segment.
- Once that hook has run, command-WAL point writes may enter the fresh mutable,
  command-WAL, and value-log generation while the captured frontier drains.
  Those post-cut writes remain visible in cached state but are not part of the
  active checkpoint's backend publication or `AppliedCommandLSN` boundary.
  Range-span writes remain gated through checkpoint drain because their atomic
  command append and span-layer publication still require `flushMu`; their wait
  is reported under `checkpoint_drain`, not as post-frontier admission.
- Cached redo-WAL mode, unsafe WAL-off mode, and external command-WAL mode
  without an installed cutover hook retain the full-checkpoint writer stop.
  They do not have the command-LSN/segment ownership proof needed for safe
  post-frontier admission. Maintenance also retains its full writer stop.

The active checkpoint then:

1. serialize with flush/checkpoint locks,
2. rotate non-empty mutable memtable into queue,
3. capture a stable queue/command-LSN frontier and rotate WAL ownership,
4. reopen command-WAL admission into the fresh post-cut generation when the
   cutover hook established that ownership,
5. flush only the captured frontier with sync intent,
6. publish roots and the covered `AppliedCommandLSN`,
7. force a backend boundary even if the queue was empty,
8. remove only WAL segments covered by that published boundary, and
9. run value-log retention checks and pruning while preserving active,
   retained, and command-WAL-protected references.

In backend-only mode, low-level `(*db.DB).Checkpoint()` seals previously
published backend state without advancing `CommitSeq`, while public
`(*treedb.DB).Checkpoint()` calls `(*db.DB).CheckpointAndConvergeCommandWAL()`
so command-WAL stores converge the alternate durable root slot and unlink
covered command-WAL segments immediately (matching cached command-WAL
`Checkpoint()`). For eligible private-COW stores, explicit public
`(*treedb.DB).Checkpoint()` may also run bounded, COW-idle-fenced ordinary
value-log rewrite, fallback convergence, and `ValueLogGC` after the checkpoint
cut (see [storage format](storage-format.md) and
[value-log lifecycle](value-log-lifecycle.md)).

With user-command WAL, `DB.Checkpoint()` is also a command-WAL boundary. The
short cutover gate closes admission for the checkpoint cut and waits for
in-flight commands admitted before the cut. The checkpoint then drains its
captured publish/write domains, publishes roots, advances durable `AppliedLSN`,
creates the backend durability boundary containing that `AppliedLSN`, and only
then reports a clean command WAL state or clean commit-log ranges. Reopening
admission after the cut does not relax `Checkpoint()` completion: success still
means the entire captured frontier, durability metadata, and covered-segment
cleanup completed. A publish or cleanup failure is returned to the caller, and
post-cut segments remain recovery-owned. Root publication and `AppliedLSN`
advancement must be atomic with respect to meta/root recovery: after any crash,
open must select either the old roots plus old `AppliedLSN` or the new roots
plus new `AppliedLSN`, never a split state. A future
checkpoint-without-publication mode must report command WAL debt and retain all
required WAL segments and external refs.

In COW mode, explicit checkpoint also joins the original accepted-custody
retirement through its captured logical/canonical endpoint. Physical durability
can complete before that retirement advances the sealed logical frontier; the
checkpoint joins both without extending coverage to post-cut writes. Idle
fallback convergence joins the corresponding exact basis before comparing the
frontiers. These joins preserve original cleanup failures and do not wait for
the separate semantic cleanup worker.

For a cached command-WAL checkpoint with no pending public frames, maintenance
may republish the selected roots with the same `AppliedCommandLSN` only when
the recovery-selectable fallback slot still has an older applied LSN. It writes
no command-WAL frame and does not advance the next LSN; it waits for the
fallback slot to converge before covered-segment cleanup can use that proof.
If the publication fails, cleanup remains fail-closed and the older fallback
continues to retain the required command-WAL coverage.

For automatic maintenance on the relaxed native semantic WAL stream, a
dedicated ext4 WAL volume can reuse the completed file sync for the exact
immutable segment sealed by a successful synchronous rotation. The checkpoint
must complete the preceding registration's sync first. The sealed registration
and its successor must still match the recorded rotation, and the sealed file's
sticky sync error is checked while the caller holds its pin. The live pagers and
resolved data roots must share a volume distinct from the WAL. The opened
column-assets root must be empty because a nested namespace can resolve to
another volume. Occupied or unreadable asset roots, changed writers or
registrations, a different debt order, and unproven layouts use the canonical
sync path. The active WAL and successor-directory barriers, applied-root
publication, and retirement checks still run.

The authoritative `AppliedLSN` must be selected by the same backend meta choice
as the roots whose effects it covers. The V1 storage target is the
in-page-marked meta-page field `AppliedCommandLSN`; the meta write must select
the roots, the command-WAL V1 marker, and `AppliedCommandLSN` together. A
post-commit sidecar, format-config marker, manifest, system-root-only update, or
stats update is not a valid source of recovery truth.

Stable split-leaf manifest replacement syncs the immutable revision file and
its retained parent, then syncs the separate compatibility file and its rename.
The exact immutable token carries the completed content and namespace frontiers
into the root publisher. When `durabilitycut` is disabled, flushing and syncing the
candidate's already-captured external dependency handles executes sequentially
before staging and syncing that replacement revision (both bound immutable
replacements and pre-enqueue operational manifest replacements on non-deferred
synchronous commits before a root inherits a manifest token); both barriers complete before
index data sync or any durable meta write (a dependency sync failure aborts
before creating the replacement manifest), avoiding same-directory journal and
directory-lock contention while recording a per-seal pre-sync flag separate from
published-parent coverage so the publisher skips redundant dependency syncs only
when `durabilitycut` is disabled without letting an unpublished seal claim
published-parent coverage.

On platforms with stable relative namespace support, uncaptured split-leaf
segment creation (`leaf_vlog/value-l*.log`) defers its parent-directory sync so
the same-directory manifest replacement sync covers both the new segment entry
and the immutable manifest revision; a fail-closed pre-meta barrier syncs
`leaf_vlog` whenever no manifest replacement covered the deferred creation
sequence. Writable `Open` seeds the `index.db` namespace creation proof so the
first publication revalidates the cached proof without performing an extra
parent-directory `fsync` during `Checkpoint()`. Periodic GC/checkpoint
persistence of the optional `vlog_ref_counts.meta` cache skips rewriting an
already-present valid empty V6 cache file when tracked ordinary `value_vlog`
counts remain empty and no ordinary `value_vlog` segments exist (while clean
`Close()` refreshes `CommitSeq` once for zero-scan reopen, and startup rebuild
scans run with `leafPageReadCache` disabled). Opportunistic checkpoint/close WAL cleanup
(`CleanupCommandWALCoveredSegmentsAtCheckpoint` and `Close`) checks closed
segment headers (and for fixed containers, the first extent witness at offset
4096) at cleanup frontier `0` to avoid scanning retained stream segments or
non-empty fixed containers when no potentially empty fixed-container candidate
exists (while still flushing any pending WAL deletion-directory sync debt), and
locked closed-stream scans reuse `CleanupReadBuffer` across closed stream
segments.

Once a root selects an immutable leaf manifest, ordinary inline and queued
successors check that authority against their captured external leaf resources.
A successor covered by the inherited revision reuses the token with no new
manifest write or sync. If a newly reached raw file lacks coverage, the shared
producer incorporates pending leaf registrations and persists the replacement
revision before the candidate can install or seal the new root. The successor
selects that exact revision together with its roots and `AppliedCommandLSN`.
The predecessor slot retains its own exact authority. Refusal before ownership
transfer abandons the replacement. A candidate retained for durability retry
or ambiguous recovery keeps its exact revision.

Under the user-command WAL target, `DB.Checkpoint()` success must cover command
WAL. A checkpoint that cannot publish `AppliedLSN` covering pre-cut command
frames must return an error or expose explicit command WAL debt through a new
API; it must not return `nil` and call the command WAL state clean.

Checkpoint/write coordination is observable without conflating unrelated
causes. `treedb.cache.write.wait.<reason>.*` reports totals, maximum/last
latency, count, fixed cumulative latency buckets, and p50/p95/p99 bucket upper
bounds for `frontier_cutover`, `checkpoint_drain`, and `maintenance`.
`treedb.cache.write.post_frontier_admission.count_total` counts point writes
admitted while an older command-WAL frontier remains active. The compatibility
aggregate `treedb.cache.write.wait_for_checkpoint.*` remains available.
Flush-lock and I/O ownership stay separate in
`treedb.cache.checkpoint.flushmu_wait_*` and
`treedb.cache.checkpoint.stage.<cutover|wal_rotate|value_log_flush|command_wal_publish|flush_all|backend_boundary|wal_cleanup>.*`.

## 7. Auto-Checkpoint Defaults (Cached Mode)

When WAL is enabled, public `treedb.Open` defaults to:

- `BackgroundCheckpointInterval = 30s`
- `BackgroundCheckpointIdleDuration = 2s`
- `MaxWALBytes = 2 GiB`

Automatic interval, idle, and size passes are maintenance triggers. In external
command-WAL mode they rotate and clean only the recovery-covered command-WAL
prefix; they do not publish the current visible root frontier. Legacy or
otherwise unwired backends fall back to a full checkpoint. Explicit
`Checkpoint`, sync, and close remain full durable barriers. The triggers bound
reclaimable WAL pressure, but uncovered segments may remain until a later
durable frontier covers them.

Idle eligibility rechecks the stored foreground-write timestamp, updated by COW
raw batches and native publication. Write notifications remain coalesced by
WAL byte growth; when the idle timer expires after an unnotified small write, the
worker rearms it for the remaining quiet duration and checks again at the next
expiry. A write arriving after that eligibility decision can still overlap
maintenance. Periodic, size, and explicit auto-checkpoint triggers do not require
write-idleness.

Activity timestamp publication is best effort: concurrent `noteWrite` callers
can store an older sampled time after a newer one. This existing limitation can
shorten the observed quiet interval; the idle check does not serialize writes
with maintenance. Monotonic activity publication and its foreground cost remain
part of the broader maintenance work in #1185.

The existing idle pressure minimum is `FlushThreshold / 16`, clamped to 1–32 MiB,
and successful automatic maintenance imposes a 10-second idle cooldown. A timer
expiry refused by those filters does not schedule another retry: a subsequent
existing worker event (for example, notified WAL growth that rearms the idle
timer, a periodic tick, or `TriggerAutoCheckpoint`) is required. Tiny bursts that
never cross the notification threshold need not arm the idle timer. These rules
do not change persistent value-log retention, GC, durability, or on-disk formats.

## 8. Profiles and Intent Bundles

The current public profile surface maps high-level intent to command-WAL-backed
durability/integrity bundles:

- `ProfileCommandWALDurable`: ordinary acknowledgements and explicit syncs wait
  for a durable dependency-complete command-WAL prefix. This is the recommended
  default server profile.
- `ProfileCommandWALRelaxed`: ordinary acknowledgements are relaxed; explicit
  syncs wait for a durable dependency-complete command-WAL prefix.
- `ProfileNoWALFast`: production no-WAL profile; ordinary acknowledgements are
  relaxed and explicit syncs wait for a sealed complete root.
- `ProfileBenchUnsafe`: benchmark/test-only ceiling with no durability promise
  and an explicit benchmark constructor/parser boundary.

All production profiles verify value-log integrity. `Open` makes their owned
durability and integrity fields immutable while preserving caller-owned tuning.

Deprecated raw cached-journal bundles remain available only for low-level
compatibility tests and forensic reproduction. Public servers, wrappers, and new
documentation should present the three canonical production profiles, and
benchmark documentation may additionally present the explicit unsafe ceiling.

## 9. Required Invariants

Implementations and refactors must preserve:

1. Legacy/benchmark WAL-off compatibility mode does not disable value-log
   pointer storage.
2. Pointer records remain readable across reopen and checkpoint.
3. Sync API semantics depend on durability mode exactly as above.
4. Checkpoint establishes a backend boundary and clears obsolete commit logs.
5. Target revision metadata is covered by the same visibility and durability
   boundary as its value.
6. Target conditional transaction conflict detection must not rely on
   persistent tombstones after all active transactions that can observe them
   have closed.

## 10. Compatibility Note (Pre-Alpha)

TreeDB is pre-alpha. WAL/value-log/index on-disk behavior may change between
versions without backward-compatibility guarantees.

### Assigned command-WAL asset capture borrowing

The bounded vector prepare executor acquires its stable generation pin before
raw admission. Its actual Append staging guard owns one teardown reader and
the raw publication mutex during materialization. Finalize/Abort invalidate the
borrower and release the original materialization owner before any requested
exact-seal wait. Prepared callbacks retain and transfer that DB-minted guard in
Append Options without reacquiring raw or the
global append mutex. Ordinary Append mints its typed guard after the existing
public barriers drain, retaining the actual raw-admission release as well.
DB-validated capture borrowers
identify that live DB/intent guard; they never acquire or release another
teardown reader. Producers finish before Finalize/Abort and cannot use a
released or expired borrower. Capture admitted by Append can finish after Close
queues its teardown writer; closing checks on later publication remain intact.

Startup replay owns the actual active replay LSN/token and an exact DB-minted
intent, rather than an assigned raw staging guard. It uses ordinary unheld-raw
publication and releases independent asset capture admission before native
root publication. Replay identity expires when the existing callback restores
its active frame state. No durable progress or recovery coverage is invented.

The [production and benchmark profile audit](no-wal-fast-audit.md) records public KV and
collection boundary coverage, persistent closure, both recoverable generations,
benchmark profile mapping, and the allocation consequences of explicit drains.

### Temporary explicit PRIMARY V6 constructor

The existing explicit/persisted PRIMARY path retains this constructor until
consumer migration and final representation removal. Ordinary new stores use DATA.

Selected V6 ordinary writes construct their independently immutable logical
directory under the existing durable-root transaction. Relaxed visibility and
later durable promotion use that same transaction. Relaxed ACK may still precede
durable slot selection. Explicit Checkpoint and a successful clean Close wait
for the complete sealed root. With command WAL enabled, WriteSync/Sync may
establish the durable command-prefix boundary before the sealed capsule frontier
advances; they do not promise a per-write Checkpoint or full memtable flush.

Promotion freshly selects the alternate capsule and actual current parent.
The slot acquires the original immutable logical root and independently owns
the dependency closure and capsule image charge. It does not enlarge any
already-admitted reader root's closure. Capture and physical-cut enumeration
include both slot closures and their parent-proof closures; overwrite and
terminal disposal consume each original edge once.
DATA and external/PRIMARY dependency obligations remain durable before capsule
installation, followed by the PRIMARY fence. A V6 publication may reuse the
completed parent's DATA sync only when an in-memory completion receipt binds
the same physical DATA identity and pager incarnation, the complete inherited
DATA-write prefix is empty, and every DATA projection and allocator operand
matches that selected parent. This path performs no DATA growth or page writes;
it retains the original DATA token's custody and all PRIMARY dependency,
namespace, capsule-body and fence barriers. Open/recovery starts without a
receipt, so the first publication syncs DATA. Missing or mismatched evidence
uses the ordinary DATA sync path. A receipt is installed only after successful
capsule publication; visibility alone grants no durability. Post-install
uncertainty preserves actual prior custody,
poisons publication, and refuses later writes until recovery. Durable report
finishes the ordinary transaction synchronously; this ordinary callback path is
not bounded native Accepted/Finish qualification.

## Online vacuum system preparation

Online vacuum prepares the rewritten system catalog from its pinned collection
basis before taking the writer cutover lock. At cutover, the original generation,
system-root and publication-epoch checks, together with the recoverable-root
capability check, determine whether that exact preparation can be installed.
A changed basis follows the existing bounded recapture/reclone path; the private
system pages, including reserved pages and allocator spills, are reclaimed before
rebuilding. No reservation is reset and no live or older-root page is reclaimed.
New external system leaves remain tracked for the final resource closure even
when a preparation is invalidated.

Pre-cutover mapped writeback includes the prepared system pages and earns no
durability credit. After successful preflush and its existing hook, each bounded
cutover attempt detaches and applies one additional private user delta while the
recorder remains active, before draining publication debt and the existing
before-cutover hook. Arrivals after that detach remain in the recorder for the
final gated residual. The pass reuses ordinary delta ordering, shared-page
retirement, outer-leaf flush and growth checks; dirt it creates is covered by the
unchanged final durability transaction. It does not validate the prepared catalog
or recoverable capability and does not loop to catch ongoing writers.

`LateCatchupPasses` and `LateCatchupMutations`/point/range counts describe detached
plans, including attempts later invalidated or canceled; `LateCatchupDuration`
measures their private drain/apply interval. `UserTailMutations`/point/range counts
continue to describe the actual gated residual across attempts. System-tree time
includes all preparation attempts outside the writer gate. The final bounded user tail, exact metadata/frontier binding,
resource/index/authority fences, namespace decision and runtime installation keep
their existing ordering and writer exclusion. This applies without depending on
WAL replay and does not combine DATA and PRIMARY authority or change ordinary ACKs.

## Capsule-format joint vacuum durability

The temporary explicit/persisted PRIMARY path retains this joint protocol.

Vacuum rebuilds private DATA/PRIMARY files, both eligible roots and their finite
parent closures against one genuine DATA generation. Each actual external
resource, DATA pages, PRIMARY banks and staging namespace are fenced before
installing/fencing the two complete capsules. COMMIT file and parent are then
synced before canonical replacement. DATA replacement, PRIMARY replacement
and COMMIT deletion each have a separate actual parent-directory barrier.

Replacement runtime and closures are prepared before COMMIT. Writer exclusion
spans canonical rebind, deletion/barrier and in-memory installation.
Post-COMMIT observer, cancellation, rename or barrier error retains custody
and poisons mutation; recovery rolls forward exact identities without rollback.

This maintenance protocol adds no fsync to ordinary relaxed no-WAL ACKs.
Command-WAL WriteSync may acknowledge the durable command before sealed capsule
frontier advances; explicit Checkpoint establishes the complete root boundary.
Vacuum preserves each slot's actual `AppliedCommandLSN` and revision frontier.
Ordinary maintenance is not a bounded native prune accounting witness.

### Typed floor input preserves ordinary ACK

The Store's exact floor metadata operation uses ordinary batch Write or WriteSync
with typed producer input. Ordinary command-WAL DURABLE ACK retains grouped
WAL/value-log prefix synchronization plus atomic memtable publication, without
forcing Checkpoint. Command-WAL RELAXED ACK retains kernel-drained WAL buffers
plus atomic memtable publication without fsync; it is not a userspace-only or
memtable-only ACK. NoWALFast retains its later Checkpoint/safe-Close durability
boundary. Neither floor metadata nor an ordinary ACK
certifies a completed maintenance source cut. Protected-floor issuance and
bounded native retirement are deferred from this ordinary prerequisite.

### Native deterministic collection apply

Eligible ordinary JSON deterministic create/insert/replace/delete commands keep
their existing canonical singleton frames unassigned until the original native
publication gate validates catalog/data dependencies. The same publisher appends,
records accepted custody and installs the complete logical cut. It then waits for
its admitted exact physical seal before deterministic result/progress persistence.
No-effect commands retain their original frame and logical successor. The request
sync flag controls command-WAL synchronization; it does not replace physical seal
completion. Legacy preassigned apply remains separate and is not accepted by the
native owner.

The cluster adapter's advisory preflight uses the same native captured row
staging and final unique-owner validation, releasing all private work before it
returns. Create preflight uses the same normalized metadata eligibility as apply.
Preflight does not assign, install, seal, persist results/progress or reserve a
future plan; apply captures again and validates catalog/data dependencies under
the original gate. Legacy preflight retains its existing admitted route.

A request-local, nonblocking/no-reentry post-append observer can report an error
after the original accepted receipt is recorded and before visibility. The
original assigned-failure path retains sparse custody, poisons publication and
requires recovery; result/progress are not persisted. Assignment does not prove
that the frame reached the physical WAL or completed synchronization. An
uncompleted assigned frame may or may not survive a crash; existing canonical
replay recovers it if retained. A frame covered by a completed durable cut must
survive and replay even if the caller did not receive an acknowledgment. The WAL
format, owner, startup replay route and assignment authority remain unchanged.

### Native immutable source import

The native source-only vector import keeps the existing format-14 canonical
command and cdir2/SIS2 completion. A successful call waits for the original
physical seal. Its captured build group may describe the exact retained asset
closure using synchronous replayable requirement streams plus bounded fresh
records; verification still uses the original selected metadata owner, complete
namespace requirements and original error custody. Stream readers are borrowed
only through finalization and dropped before the captured read is released.
No live ANN authority or new storage format is implied.

## Externally logged raw DATA materialization

The opt-in ExternalRecovery owner accepts only explicitly configured journal-disabled raw
DATA COW materialization. Its ordinary Apply return acknowledges materialization;
the caller owns durable command/decision authority. Its checkpoint certificate
retains the maintained publisher's exact root/dependencies with bounded descriptor
output. See [external recovery](external-recovery.md) for the semantic barrier,
publication order, retained roots, and unchanged standalone WriteSync contract.

### Captured command-WAL completion

Caller-owned logical MVCC builders preserve the configured ordinary ACK class.
`CommitRelaxed` inherits `ProfileCommandWALDurable` durability; it cannot downgrade
that profile. Submit retains the effective WAL sync requirement in the owned
batch through Complete, including physical sync errors. Public Write/WriteSync
metrics continue to describe the explicit API selected by the caller.

The ordinary public durable coordinator captures an idle singleton immediately
and collects queued writes through the maintained bounded window before
capturing one exact complete journal prefix. Uncontended ordinary cached writes
can register and capture under one exclusive public admission, with a demand
recheck after append; a newly announced intent joins that same append to pending
collection. This shares the existing ledger and retains all backend dependency
drains. COW installs its complete cut
and releases admission/raw guards before awaiting that physical prefix. Final
WAL sync uses retained file handles outside writer/publication/journal mutexes;
queued successors form the next collected epoch and need their own certificate.
Earlier external dependency and V2 marker-ordering waits remain serialized.
See [the durable write contract](command-wal-durable-write-contract.md#shared-captured-prefix-scheduler)
for lifecycle, allocation and boundary details. The acknowledgement guarantees
remain unchanged. Fresh production command-journal segments choose the existing
strict V2 stream/full-sync container on positively identified memory filesystems,
and initialized immutable extents on supported persistent or unknown filesystems.
The choice uses the actual opened file at creation; existing files and captured
handles keep their detected format. See [storage format](storage-format.md#initialized-command-wal-container-v3).

The configured logical command-WAL segment target is independent of initialized
physical capacity. Initial and forced/checkpoint successors start with at most
4,199,424 bytes of normal fixed reserve so point/OLTP durable writes stay on
fixed containers (`fdatasync` without `i_size`/journal metadata overhead). In
production journals, non-forced pressure or logical rotations split by
durability mode: durable writes (including group-commit durable participants
using deferred fixed flushes) stay on pre-initialized fixed containers grown
asynchronously via background ahead reserves up to the 64 MiB
(67,108,864-byte) physical budget so every group-commit `fdatasync` remains
data-only without ext4 `i_size`/`jbd2` metadata commits (falling back to
`bulk_pressure_stream` only when an atomic frame's required capacity exceeds
that budget); relaxed bulk writes (`CommandDurabilityRelaxed` without deferred
fixed flushes, frames `>= 32 KiB`) switch to append-only strict V2
stream/full-sync successors (`bulk_pressure_stream`) without initializing
multi-MiB zero-filled fixed reserves or spawning background ahead reserves;
subsequent forced checkpoint rotations (and logical rotations for small frames)
return to a fresh 4,199,424-byte fixed container. For small-frame fixed rotations and explicit
low-level fixed fixtures, physical pressure grows fresh reserves geometrically
up to the target's physical byte budget and the 64 MiB (67,108,864-byte) limit
for ahead reserves, and a larger atomic frame can require a larger reserve for
its own successor. A zero logical target still requires
physical-fit checks. A large configured target may get more physical WAL
rotations, each with the ordinary file and namespace obligations. Successor
preparation precedes installation; required file and namespace obligations
follow the existing policy and settle before durable ACK. Fixed-container
initialization itself is completely synced before publication. Capacity changes
and heterogeneous fixed/stream segment transitions do not change logical
frontiers, dependency closure, or ACK requirements.
Occupied published files retain their existing size and identity.


A fixed-container journal can initialize one unpublished pressure successor
behind current appends, using the same full reserve write/sync proof. The append
owner alone adopts a ready exact-plan/identity match through existing canonical
publication; it never uses the private diagnostic handle as its active resource.
A miss keeps synchronous preparation without waiting for worker readiness.
Forced resets, stale predictions and Close cancel adoption; exact cleanup and
actual worker join remain mandatory. A cancelled worker and synchronous reserve
may overlap, adding at most one extra 64 MiB reserve per eligible journal for
normal plans. Uncancellable kernel I/O may delay Close indefinitely. A real
background initialization/cleanup failure is retained and poisons the next
observing entry before LSN assignment; earlier independent prefix proofs remain
valid. No worker creates a token, changes a frontier, removes namespace debt or
permits an early ACK. See the [container resource and lifecycle contract](storage-format.md#initialized-command-wal-container-v3).

### Optional append-file writeback initiation

Selected metadata-owned, unsynced value-log and raw outer-leaf tokens with
static default operations initiate Linux `SYNC_FILE_RANGE_WRITE` during the
existing flush-all pass, using the retained file descriptor and the greatest
coalesced byte frontier. Manager read-only regular-file mappings may select the
hint, since Linux writeback operates on the mapping without requiring a writable
descriptor. Already-certified captures (`ContentSynced=true`), custom operations,
generic tokens, command WAL/external RID, index and PRIMARY resources do not
select it. Canonical recovered captures are already certified. Validation labels
alone do not exclude live manager captures that still require their full sync.
Zero bytes do nothing; unsigned frontiers that cannot fit a signed byte range
are rejected. EINTR retries; ENOSYS/EOPNOTSUPP leave the optional hint unavailable;
other errors remain flush errors. Other platforms use a no-op hint. WRITE-only
initiation can itself block under congestion.

Before launching parallel full dependency `stableio.SyncFile` calls in
`StableResourceSet.SyncThrough()` (or before overlapping dependency sync with
staged leaf-generation manifest sync), when `durabilitycut` is disabled,
eligible unsynced append-file tokens also execute a coordinated Linux
`SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER` writeback-completion
phase (`stableio.WaitWriteback` / `StableResourceSet.WaitWritebackThrough()`)
so delayed-allocation extent conversion finishes across all files before any
`fsync` enters ext4 JBD2.

This hint and writeback-wait phase provide no content, namespace, release,
retirement or ACK durability credit. Every original full dependency sync,
physical-sync observer, namespace barrier, index/materialization and
authority/meta ordering remains in force.
PRIMARY still performs its fresh full post-staging sync. A flush error prevents
index/materialization and meta publication through the existing error authority.
No additional asynchronous owner or disk-format change is introduced.

This is a behavior-preserving performance counterfactual with no intended public
behavioral RED. Focused selection and safety controls do not establish public
benefit; natural activation and complete lifecycle performance must be
qualified separately before promotion.
