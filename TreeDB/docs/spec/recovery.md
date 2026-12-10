# Recovery Specification

This document defines startup recovery behavior.

Ordinary new public and backend stores select the existing DATA recovery
implementation. Explicit `IndexPrimaryDirectory` and persisted PRIMARY arenas
temporarily retain the original PRIMARY attach/recovery and joint-swap paths;
final format refusal follows consumer migration. Supported public read-only
opens use the uncached `btree` role on either persisted representation; public
`ReadOnly+cow_btree` remains unsupported. Successful recovery independently
validates both slots, exact dependencies and required parent records. DATA
command-WAL startup and PRIMARY capsule startup initialize the same publication
coordinator and exact recovered snapshot before replay, synchronously until
post-replay readiness. Native multi-root replay uses that original owner.

Typed `column_graph` public serving admission is process-local: after ordinary
replay/open, explicitly call `EnsureColumnGraphServing` with positive limits.
Queries do not bootstrap/reconcile manifests. A failed ensure stays fail closed
for queries and new selected writes. See the [operational admission contract](typed-asset-maintenance-1788.md#explicit-typed-column_graph-serving-admission).

Recovery follows the immutable canonical profile selected at open:
`command_wal_durable`, `command_wal_relaxed`, or production no-WAL
`no_wal_fast`. `bench_unsafe` has no production recovery guarantee. Because
TreeDB is pre-alpha, persisted feature/profile conflicts fail closed with a
rebuild-required error; recovery does not infer a weaker hybrid contract.

Column GC's managed `command_wal_durable` optimization excludes an extra replay
candidate pin only when its generation is strictly below every compatible,
nonzero captured collection manifest. Actual assets referenced by any captured
root remain pinned. Missing or incompatible roots disable that optimization;
schema hash is not a collection incarnation ID. See
`recoverable-root-set-maintenance-3681.md` for the maintenance boundary.

Selected typed FP32 batch/fold output uses fresh existing-manager segments, not
cross-attempt generation-file appends. A failed source's delete/insert stages may
share one still-owned file, but normal replay writes into a new attempt's file.
Post-command-WAL publication failures still require normal reopen/recovery;
in-process retry is not authorized by this placement rule. Failed outputs are
retained safely, and exact fallback roots remain protected during subsequent
whole-segment GC. Process-cut tests cover complete cleanup after before-seal,
after-seal, and unsealed-suffix recovery, not physical power-loss qualification.
An abandoned zero-output file needs no fabricated asset ref: exact-identity
discovery can classify an unreferenced canonical regular empty file for existing
whole-segment GC. A live construction pin or changed post-plan frontier prevents
deletion; referenced-empty corruption and uncertain/nonregular entries remain
fail-closed. Explicit quarantine protects an empty file as well.

Optional negative point lookup coverage is process-local. The main backend
bootstraps it only after ordinary replay and replay finalizers finish; read-only
opens may scan their selected root without replaying it. A bounded scan failure
leaves exact reads available. Filter contents are never recovered from disk or
used as durability evidence. See [point lookup coverage](contracts.md#251-optional-negative-point-lookup-coverage).

## Standalone Mongo and native collection recovery

Standalone Mongo retains the public DB owner through gateway and collection
cleanup. Reopen selects the same immutable profile and recovers native collection
commands through the existing replay owner. A durable ACK (including an explicit
Mongo journal request) must recover the acknowledged documents, index effects,
authentication records and referenced persistent value-log dependencies. A
durable fixed-format journal fence or verified original-operation completion
can leave the applied root behind the synchronized prefix. Reopen replays the
covered commands and their captured dependencies. Each acknowledged overlapping
write requires coverage by its own completion or a later explicit fence.
A relaxed ext4-stream journal ACK completes the root checkpoint before replying.
The abrupt process exit controls exercise recovery after a process crash.

Logical collection/WAL BSON stays inline when the physical builder places large
root values in the value log. The physical projection retains the exact appended
file identities until published roots and captured reads release them; checkpoint,
GC and reopen must not rely on a foreground pointer absent from its captured
physical basis. Root-neutral durable barriers can advance canonical coverage
without creating a logical collection mutation.

Native catalog import validates the complete persisted catalog and each domain's
codec/eligibility. Unsupported layouts and feature/profile combinations fail
closed. This pre-alpha contract does not imply automatic migration of every
legacy collection catalog or fallback to a weaker cache/durability profile.

## Immutable COW cache recovery

`cow_btree` is a process-local cache selection, not a new persistent format or
WAL command kind. Its cuts, source generations and read leases are constructed
from accepted recovery state. Existing command scanning, RID resolution,
recorded revisions, dependency-prefix validation and sealed dual-meta selection
remain authoritative. Replay consumes recorded point metadata with normal WAL
suppression; it must not append replacement commands, assign unrelated revisions
or retry an ambiguous command through a different cache mode.

A COW flush's accepted-prefix receipt is process-local handoff authority. On
reopen, durable roots and Applied-LSN coverage determine replay/cleanup; an
in-memory receipt or visible cut does not prove durability. `no_wal_fast` recovery
continues to select a complete sealed root, and recent relaxed writes can be
absent. Value-log and dictionary assets referenced by the selected recovery
state remain persistent dependencies. Both selectable recovery slots and their
required immediate parents remain live even when their logical roots coincide.
WAL retirement uses the minimum selectable-root applied frontier together with
stable-prefix, lineage and physical-identity proofs; neither a visible maximum
nor a successful physical seal manufactures stable WAL coverage. Equivalent
pointer rewrite preserves the winning current revision and exact retained file
identity while old views retain their original read authority.

Qualification must select COW through actual public Open. Process-crash tests
and modeled stable-image/power-loss cuts are separate evidence classes; ordinary
close/reopen or baseline-cache recovery coverage cannot substitute for either.
See [COW cached publication](cow-cache-publication.md).

## 1. Recovery Entry Points

Recovery is executed during `Open` for read-write handles.

Current high-level order for non-collection cached WAL:

1. recover index metadata/root state,
2. reconcile identity-encoded value-log delete quarantines on read-write open,
3. discover value-log and commit-log segments from their canonical directories,
4. validate reachable value-log and split leaf-log records needed by replay,
5. replay cached commit logs if WAL mode permits,
6. expose recovered backend roots and memtables,
7. clean obsolete commit-log segments only after replay permits it.

User-command WAL recovery discovers command WAL segments, loads the
checkpointed `AppliedLSN`, validates V2 frames and required external refs,
repairs only the discardable suffix above the durable frontier, replays complete
commands with `LSN > AppliedLSN` through the deterministic command executor,
then checkpoints the recovered `AppliedLSN` before cleaning covered WAL.
Suffix repair preserves all complete bytes preceding the first discarded
frame in each segment. This includes frames already applied by the selected
root that an older recoverable root may still need. Only a segment with no
retained prefix can be removed by suffix repair.

A failed replay operation and failed physical teardown are distinct outcomes.
Open returns the operation error after verified clean teardown and releases its
original startup LOCK. Capture, handoff, physical-release, hook or incomplete
teardown refusals retain the original startup receipt and LOCK. A refused
coordinator handoff keeps the same runtime, exact resource arrays and containing
charge reachable; observing its error never retries release. Public Close still
returns both operational and cleanup errors.

The command-frame V2 scanner, durable-frontier classifier, and physical suffix
repair are the production `command_wal_v2` open path. Production append and
reopen therefore use the same strict V2 format; V1 directories require a
pre-alpha rebuild instead of entering a mixed-version mode.

V2 command segments are currently required to be uncompressed at the outer
commit-log segment layer. A terminal compressed record cannot expose a trusted
LSN/class prefix, so both complete and torn compressed V2 records fail closed
with `ErrCommandWALV2CompressedRecordUnsupported`. Production V2 command WAL
therefore keeps outer segment compression disabled unless a later format change
makes that identity prefix independently readable and authenticated.

For V2 recovery, scan every unapplied physical frame across all lanes and retain
its lane, segment sequence, byte start/end offsets, and source path. After
strict envelope, class, segment CRC, canonical external-RID fence, and dependency
validation, the highest complete durable command or
`DurablePrefixBarrierV1` establishes the durable frontier `H`.

- LSNs through `H` must be unique and contiguous from `AppliedLSN + 1`, and all
  referenced RIDs must exist. Any gap, duplicate, incomplete frame, corrupt
  fence, or missing dependency at or below `H` is corruption before mutation.
- Above `H`, no relaxed frame is replayed. A complete, contiguous relaxed tail
  and an allowed incomplete terminal relaxed frame form one discarded physical
  suffix. A gap, duplicate, non-terminal short read, or dependency defect that
  cannot be proven wholly above `H` fails closed.
- A later complete durable command or barrier raises `H`; therefore an earlier
  defect that otherwise looked discardable becomes corruption.

Before replay mutates backend state, physical repair processes the discarded
frames in reverse global-LSN order. It truncates and syncs later segments,
removes now-empty suffix segments, syncs the WAL directory, and truncates and
syncs the anchor segment last. Each stage is retryable. Recovery then replays
the validated complete prefix through `H` and publishes its `AppliedLSN` with
the resulting roots. Read-only recovery performs no mutation and returns
structured `ErrRecoveryRequired` diagnostics containing the durable frontier,
first discarded LSN, discarded frame/byte counts, missing-RID count, source
segment, repair stages, completed stage count, and directory-sync completion.

Target entry revisions are part of the same recovered command effect as the raw
KV value or tombstone. Recovery must not reconstruct revisions from a
post-commit sidecar whose durability can diverge from the selected root tuple.

Command effects and `AppliedLSN` are one recovered state. Open must select a
durable tuple equivalent to:

```text
(UserRootPageID, SystemRootPageID, AppliedLSN, CommitSeq, EntryRevision state, required value-log/leaf-log reachability)
```

If a crash leaves command effects without matching `AppliedLSN`, or
`AppliedLSN` without the command effects it claims, recovery must select the
previous tuple or fail closed. It must not repair the split by guessing.

Read-only opens do not run mutating recovery. If command WAL segments contain
committed unapplied commands, read-only open must fail with a
recovery-required error unless the caller explicitly requests a stale read-only
mode. Silent stale read-only open is incompatible with durable-at-ack command
semantics.

## Temporarily supported explicit PRIMARY capsule recovery

The existing explicit option and persisted arena use this maintained recovery
path. Ordinary new stores default to DATA; final PRIMARY removal remains pending.

For a checked V6 `index.db.primary` arena, Open decodes exactly the two fixed
complete three-page capsules. It independently validates each current root
and its embedded one-hop parent: complete capsule/directory integrity, actual
DATA allocator and system/base generation, physical component closure, exact
external-file identities and persistent value-log dependencies. Selection
uses descending valid commit order; corruption of the newest capsule selects
the valid older slot, with that older slot's own view and applied frontier.
If both eligible slots are invalid, Open fails. An embedded parent or older
bank record is never promoted into an additional recovery candidate.
DATA META pages supply no fallback authority in this selected format.

V6 publication may persist the new capsule and its newly sealed PRIMARY banks
in either order before their combined final file fence. Recovery therefore
validates both complete physical closures even when the new capsule itself is
intact. Missing or partial new bank data disqualifies that actual slot; it does
not disqualify the untouched previous slot and its independently retained data.
Before durable completion either a complete old or complete new state can be
selected; after a successful durable acknowledgement the new complete state
must survive. The embedded parent is still only a proof operand, never an
additional selectable authority. DATA and external-file durability remain
separate requirements, and other formats keep their existing write order.

Command-WAL replay preserves this selected physical authority. Open constructs
the same PRIMARY publication runtime and coordinator before replay, with the
ordinary scheduler dormant. Replay drives the existing Prepare/Publish/Report
engine synchronously through the original constructor and capsule publication.
The accepted command LSN, dependency closure and applied frontier remain one
publication; startup must not write a DATA-format seal using PRIMARY addresses.

The coordinator enters ordinary scheduling only after replay completes and the
selected visible snapshot, reachability tracker and command-WAL appender are
ready. An unfinished, failed or pending startup attempt blocks that transition.
Replay finalizers then use the ordinary publication path. DATA-only recovery
continues to initialize its publication runtime after recovery.

Arena bank recovery runs once at Open from the actual eligible slot and parent
closures. Open then constructs genuinely owned copied read roots. Live slot
reuse cannot change an old Snapshot or captured recoverable-root read operand.
Read-only opens validate without repairing slots. Restore rebinds both
independent capsules and all current/parent dependencies in unpublished
copies before namespace installation; plain filesystem copying does not
rebind external identities.

An uncertain live capsule install keeps prior reader/slot custody and refuses
subsequent writes with `ErrRecoveryRequired` until normal reopen. Deferred
physical cuts retain independent file/namespace ownership and captured fixed
images through slot reuse and DB.Close. Public Snapshot reads after owning
DB.Close remain outside the normal Snapshot lifetime contract.

## 2. Backend Index Recovery

### 2.1 New DB bootstrap

If page count is less than 2:

- allocate two meta pages,
- allocate empty user root leaf,
- allocate empty system root leaf,
- materialize the initial COW freelist, dependency manifest, and durable-root
  record,
- seal the first durable-meta slot and leave the alternate slot unsealed until
  the next successful publication.

Legacy non-empty meta bodies are not migrated in this pre-alpha format. Open
returns `ErrLegacyFormatRebuildRequired`; callers must rebuild the DB directory.

### 2.2 Existing DB bounded selection

- Read exactly the two fixed meta pages (`MetaPage0`, `MetaPage1`).
- Validate each page's checksum, type, durable-meta V1 header, scalar bounds,
  and meta-projection digest.
- Sort valid candidates by descending `CommitSeq`, with slot ID as the stable
  tie-breaker.
- Validate each candidate independently without scanning user/system B-trees or
  value-log contents:
  - load the exact durable-root-record page and verify both its page checksum
    and SHA-256 digest from the meta,
  - require its commit/durable sequences and projection digest to match the
    meta and its durable extent not to exceed the physical file,
  - load the checksummed COW freelist generation and verify its digest and
    recorded free/retired counts,
  - load the bounded dependency-manifest page chain and validate the exact
    external resource identities, digests, frontiers, reachability fields, and
    namespace obligations,
  - checksum and type-check the user and system root pages.
- Select the newest complete candidate while retaining the independently
  complete older slot as the one-generation fallback and ownership pin.

If the newest candidate is incomplete or corrupt, selection falls back to the
older complete slot. If neither slot is complete, open fails with
`ErrNoRecoverableMeta` and stable per-slot rejection reasons. Normal recovery
never follows the parent-record chain and never repairs a candidate by combining
fields or resources from the other slot.

For an opt-in `dependency_directory_v2` store, the version-2 durable-root record
selects the dependency B-tree instead of a contiguous V1 manifest. Recovery
streams the selected directory under that record's page extent, validates exact
physical identities and logical ownership/frontiers, and retains physical pins
and bounded summaries rather than a copied logical-obligation corpus. Point
lookups and streaming walks propagate missing/corrupt pages and bounded-depth
failures; an I/O or decoding error is never interpreted as logical absence.
Each fallback slot is independently validated against its own extent and root.
An incomplete newest directory therefore permits only a complete older slot,
never a mixture of their descriptors. Both slots and old readers retain shared
subtrees until their leases are released.

The required feature is checked before malformed root or WAL contents can be
inspected, including read-only and no-lock snapshot entry points. An unsupported
feature, a populated V1 store newly marked V2, or feature removal fails closed.
Normal startup performs no V1-to-V2 conversion or directory repair.

### 2.3 State install

From the chosen durable-root tuple:

- set active meta page id,
- install the user/system roots, applied command LSN, maximum entry revision,
  and commit/durable sequences from the same record,
- set the pager extent from `TotalPages`,
- install the selected COW freelist generation,
- retain the exact external-resource closures and auxiliary-page inventories
  for both independently complete slots.

Freelist and contiguous publication-auxiliary pages may occupy recycled low
page IDs (#4627). Parentage and recovery order come from the sealed records,
sequences and digests, not increasing physical page numbers. Both independently
complete slots and old snapshot horizons retain their existing protection.
The bounded placement search and failed-tail coverage rules are specified in
[storage-format.md](storage-format.md); reuse does not imply file shrink or
universal steady-state convergence.

## 3. WAL Segment Discovery

Before a writable value-log manager scans a segment directory, it reconciles
any same-parent delete intent named
`.<segment-name>.delete-<volume-id>-<object-id>`. If the quarantined file has
the encoded physical identity, recovery completes its deletion. If it has a
different identity and the canonical name is absent, recovery restores it. A
canonical and quarantined pair with conflicting identities, or malformed
quarantine contents, fails closed rather than guessing. Reconciliation runs
before segment handles become visible to publication or maintenance.

Commit-log segments are discovered from `<dir>/wal` by filename parsing.
Value-log segments are discovered from `<dir>/value_vlog`; split leaf-log
segments are discovered from `<dir>/leaf_vlog`.

The split-leaf generation manifest (`leaf_vlog/manifest.durable.<revision>.json`
on stable relative-namespace platforms such as Linux/macOS, or
`leaf_vlog/manifest.json` on compatibility platforms such as Windows) is
accepted only as one complete coherent version-2 document with a non-zero
`manifest_revision`. A failed stable replacement before the new immutable
revision is installed leaves the previous complete manifest authoritative and
removes the unpublished child. Once the new revision is installed, failure to
validate the destination identity or to stabilize the retained parent namespace
makes the outcome ambiguous: the live handle is poisoned and returns
`ErrRecoveryRequired`. Reopen may accept the complete old or complete new
document observed after the cut, but never an empty, truncated, malformed,
zero-revision, or unsupported-version document. Ambiguous cleanup is
handle-owned until close; recovery does not guess a temporary pathname to
unlink.

Because relaxed commits and foreground durable command-WAL ordered-root
publications (whose foreground durability is already established by the synced
Command WAL frame, outside explicit synchronous root finalization or recovery
replay) defer operational manifest persistence until a non-deferred synchronous
root finalization, `Checkpoint`, `Close`, or admitted mutating leaf-generation
maintenance (`LeafGenerationPack` or non-dry-run `LeafGenerationGC`), and defer
advisory `.lenidx` persistence until `Checkpoint`, `Close`, or admitted
`LeafGenerationPlan` / `LeafGenerationPack`, a process exit before flush can
leave newly created `leaf_vlog/value-l255-*.log` segments absent from the last
persisted operational manifest. On read-write reopen, TreeDB loads the last
complete manifest (the selected durable-root `manifest.durable.<revision>.json`
or, when absent, the highest persisted `manifest.durable.<revision>.json`,
falling back to `manifest.json` on compatibility platforms), reconciles any
unrecorded `leaf_vlog/value-l255-*.log` segments discovered on disk into the
manifest, persists the reconciled manifest so all reachable outer-leaf pointers
remain readable and accounted for by subsequent maintenance, and replays any
durable Command WAL frames past the selected root's `AppliedCommandLSN` so all
acknowledged durable commands recover completely. Advisory `.lenidx` files
omitted before exit are rebuilt on demand during planning. Durable-root
manifest authority bound into `DependencyManifestV1` is unaffected by this
operational deferral.

Before `command_wal_v2`, accepted patterns include:

- canonical commit log: `commit-l<lane>-<seq>.log`
- legacy accepted commit-log aliases: `commit-<seq>.log`, `wal-<seq>.log`
- legacy value-log aliases accepted only by explicit legacy parsers:
  `value-<seq>.log`, `vlog-<seq>.log`, and legacy mixed `wal/value-l*.log`
  names

After `command_wal_v2` activation, command WAL segments use only the shared
`commit-l<lane>-<seq>.log` family for required command replay. Old raw batch
payloads are unsupported in command WAL directories; activation must start from
a clean WAL state or an explicit rebuild.

Discovered command segments are sorted by `(lane, seq)` and replayed by command
LSN.

Typed command WAL frames use the same commit-log segment family as raw WAL. A
missing commit-log segment is acceptable only when covered by durable cleanup
metadata or backup-manifest proof that the segment's LSN range was safely
cleaned. A missing non-cleaned commit-log segment that may contain required
command frames is recovery corruption.

## 4. Replay Algorithm

Metadata-only update frames use `CollectionTypedMetadataByIDV1` (format 13,
collection update kind 102). Replay checks the collection/schema, sorted IDs and
metadata columns, and protected-field ownership before applying complete metadata
after-images through the metadata-only planner. It resolves preserved full-row
coordinates from the preceding authoritative snapshot; the WAL does not contain
physical pointers or unchanged vectors. Missing rows, incompatible schema, or
after-images changing content/vector/chunk linkage fail closed. A validated
metadata after-image requires valid UTF-8 and paired JSON surrogate escapes;
replay rejects lossy Unicode before decoding it. A validated
object replacement preserves literal keys inside its JSON value;
replay does not reinterpret them as dotted mutation paths. Validation descends
only where a protected ancestor prevents a whole-value mutation. Empty-object
additions remain real changes, and changed keys that cannot be addressed by a
public mutation fail closed; unchanged unusual keys may remain present. A
successfully replayed command publishes row locators, secondary indexes and `AppliedCommandLSN`
atomically. Repeated metadata updates flatten to one ordinary full-row reference.
Current and recovery manifests retain that row's assets until a fold replaces
them coherently; a fold raced by post-capture metadata must retry. Errors after
durable intent retain the normal commit-ambiguous/recovery-required fence, even
for a subsequent no-op request.

Collection insert/update frames may use `CollectionTypedBatchByIDV1` (payload format
11). Decode the accepted string/FP32 values and retained bytes separately,
validate the typed schema against the opened collection, and pass the typed
values into the normal collection planner. Do not reconstruct indexed values
from retained JSON: it may omit them, and a legacy trusted-vector caller may
have supplied an authoritative FP32 projection different from its document.
The explicit `LegacyProjection` flag preserves that insert API's retained-JSON
admission semantics; it is not inferred from a one-vector schema. General typed
batches use flags zero and their stricter residual-field ownership validation.
Unknown flag bits and legacy-origin update frames fail closed.
The existing collection replay handler and applied-LSN publication own this
operation; there is no independent typed-write journal or replay watermark.
Unsupported payload versions and schema mismatches fail before visible install.

Vector-index metadata that explicitly names the retired `native_runtime`
strategy, or omits a strategy where the persisted meaning is ambiguous, fails
closed during open and command replay. It is not converted to `column_graph`.
Pre-alpha data created by the retired implementation requires a fresh data
directory and re-ingestion. New requests that omit a strategy select
`column_graph` before metadata is persisted.

Atomic typed source replacements use kind `CollectionReplaceSourceByID` with
format 12 (`CollectionTypedSourceByIDV1`). Decode its canonical delete section
and typed batch section, reject different collection names or legacy projection
flags, validate the captured schema, and re-enter the same atomic source
publisher with the typed projection. Delete and insertion are never separate
commands or applied frontiers. Format 10 remains the legacy JSON/delete-only
source encoding; no new recovery log or watermark is introduced.

Standalone vector-partition live bindings use
`CollectionPersistPartitionLive` (kind 105) with the bounded collection/index
name payload shared by vector-index rebuild commands. Its replay handler is
carrier-only: it reads the exact active ready immutable manifest and restores or
publishes the matching empty live-overlay carrier from its existing router.
An ordinary prepared mutation on a cold collection handle restores any durable
carrier before buffered primary publication or command assignment, under schema
and exclusive native admission. This load-only step includes existing durable
live overlays and refuses stale or corrupt coverage before Append; an unprepared
ColumnGraph with no native carrier root remains a valid initialization input.
Physical Raft snapshots need no extra carrier Save or unrepresented local LSN.
Each later foreground or replayed command-WAL document mutation includes the
carrier's compact binding/revision/coverage metadata, its exact immutable
preparation completion, changed owner record, and
dirty native HNSW records from only the touched logical domains in the
mutation's ordered
document/column/locator/system-root publication. Replay never scans collection
rows, serializes untouched live domains, or folds or rebuilds a `column_graph`.
Missing, stale, or corrupt carrier coverage, or unavailable/mismatched active
manifest or router identity, fails closed.
The manifest source generation and the carrier's collection document-generation
coverage are independent clocks and are validated separately. A foreground or
replayed command-WAL document command advances its `AppliedCommandLSN` only in
the same publication that advances the carrier's revision and exact collection
document-generation coverage. A process loss before ordinary in-memory
reconciliation or an `Open` finalizer therefore cannot strand durable documents
behind stale carrier coverage, and a following checkpoint needs no extra
carrier command. The compact V3 metadata records the exact owner-record count
and a monotonic global domain-epoch high-water. Owner and domain epoch
descriptors select one complete durable generation of each record family;
stale epoch keys are ignored, active epochs must not exceed the high-water, and
missing or mixed active-epoch records fail recovery closed. Restored V1 inline
state marks every owner and domain dirty so its first compact V3 publication
materializes the complete overlay rather than only the first subsequently
touched records. The unsafe intermediate compact V2 format fails closed under
the pre-alpha format policy because it cannot prove retired-domain epoch
high-water.

Legacy raw redo-journal replay is skipped only when durability mode is
`DurabilityWALOffRelaxed`.

Otherwise:

### 4.1 Build RID map from value-log segments

- Scan each value-log segment with `valuelog.Reader`.
- Decode record stream and map `RID -> ValuePtr`.
- If duplicate RID is encountered, fail recovery.
- Truncated tail (`EOF` / `UnexpectedEOF`) is treated as tail stop for that segment.
- Dictionary references are validated during scan; missing dict causes recovery failure.

### 4.2 Read commit-log segments

- Before `command_wal_v2`, read raw batches from commit-log segments.
- After `command_wal_v2`, read typed V2 command frames from commit-log segments.
- Command frame ordering uses `LSN`; duplicate LSN is corruption.
- Old raw `commitlog.Record` batches in a command WAL directory fail closed.
- Truncated tail in commit log stops replay at partial tail safely.

The V2 rule is narrower: an incomplete terminal relaxed frame is discardable
only when it is strictly above `H`. An incomplete durable frame, a non-terminal
short read, or any incomplete frame at or below a later-established `H` fails
closed.

### 4.3 Apply batches or command frames to backend

Before `command_wal_v2`, each commit record maps to backend batch op:

- `OpDelete` -> `Delete(key)`
- `OpSetInline` -> `Set(key, value)`
- `OpSetRID` -> lookup `RID` in map, then `SetPointer(key, ptr)`

WAL fence mode implications:

- `rid_join`: pointer-eligible writes replay through `OpSetRID` and therefore
  depend on the RID map/fence rules above.
- `simple_inline`: pointer-eligible writes replay through `OpSetInline`; RID
  join is not required for those records.

Each replayed batch is committed with `WriteSync`.

After `command_wal_v2`, raw writes replay as `RawKVBatch` command frames through
the deterministic command executor. Recovery must publish command effects and
advance `AppliedLSN` in the same backend durability boundary. A restart during
replay must observe either the old root plus old `AppliedLSN`, or the new root
plus advanced `AppliedLSN`; it must not observe command effects without the
matching `AppliedLSN` or `AppliedLSN` without command effects.

The experimental native JSON composite route validates the entire selected
`CompositeMutationV1` payload before preparing members. It resolves each
collection's persisted incarnation and supported metadata from the original
startup Snapshot, and rejects unsupported members before publication. Its
registration requests `NeedsReplayLogSupport`; the existing recovery loop owns
the replay appender and leaf-page log, including their restoration and cleanup.
The handler preserves collection storage policy and builds raw, collection and
system effects within one existing `RootPublicationBuildGroup`. The final batch
retains the original DB-minted active replay intent/token and publishes all
effects with the one applied LSN. It does not create a recovery COW engine or
invoke independently publishing singleton handlers. The actual child-exit
control is `TestNativeJSONPublicRawTwoCollectionsAtomicTxn`; codec binding and
unsupported-member refusal are covered by
`TestSelectedCompositeBindsFinalRawRevisionWithoutChangingNativeMembers`.

Repeated JSON insert, update and delete members are reduced in their canonical
order against the collection's captured opening rows. Each intermediate uses
the same document preparation and scalar extraction as foreground staging,
before it replaces the staged row. A later delete cannot hide an invalid
indexed document. Unindexed JSON retains the maintained opaque-byte contract;
replay does not impose a stricter parser. Secondary and unique effects are
computed once from opening to final rows, so valid temporary unique collisions
may disappear before the final uniqueness check. Each physical root is built
once under the original startup Snapshot and build group, with one outer applied
LSN. `TestNativeJSONCompositeReplayValidatesErasedDocuments` covers intermediate
validation and accepted cancellations; `TestNativeExistingIndexedJSONOrderedRowsAtomicReplay`
covers staged reads, ordered CRUD, raw effects and an actual unapplied composite
suffix. Update callbacks execute only during foreground staging.

Native JSON singleton insert, update and delete registrations also request the
ordinary replay log support, including the leaf logger required by inherited
ordered-root storage policy. Foreground update/delete preparation uses its
original transaction's captured immutable plan. The fixed registration marker
only admits that command kind; direct registered or assigned native preparation
still refuses when no supported executor exists. Startup singleton replay uses
the ordinary deterministic executor and its canonical accepted final documents
or explicit IDs. It never reruns an update callback. Checkpoint/reopen coverage
and replay of an actual unapplied WAL suffix are distinct verification cases.

`CollectionRewriteTextIndex` (kind 108, payload format 18) registers with
`NeedsReplayLogSupport` and the native transaction-plan marker so both ordinary
and native COW (`cow_btree`) startup recovery route unapplied text-v2 rewrite
frames through the deterministic ordinary text-v2 rewrite executor. Replay
rejects mismatched payload formats, unknown flag bits, invalid versions, and
malformed lengths before mutating state, executes with the recorded
`TargetPostingsPerBlock`, `Force`, and `DisableTombstonePurge` flags under
unbounded budgets, and publishes either the rewritten ordered roots or a
`PublishCommandWALNoop` boundary when no rewrite work remains (for example,
replaying against an already-sealed zero-debt index) so `AppliedCommandLSN`
advances without stalling recovery.

`RawKVBatchV2` adds `SetMaterializedRID(RID, value)`. Recovery reuses an
existing RID only when its decoded value bytes match exactly. If the RID is
absent, recovery appends `value` under that exact RID and advances the allocator
past it. Conflicting bytes fail with a hard corruption error. Newly appended
records are synced before roots plus `AppliedLSN`; a crash after that append can
retry by matching and reusing the same RID. Legacy `SetRID` remains a lookup-only
operation with its external dependency fence.

Exact-RID repair can place a lower RID in a newer physical segment. Backend
replay and the public cached allocator therefore derive their RID high-water by
scanning every non-empty persistent value-log segment, not only each lane's
physical tail. Foreground allocation after recovery must remain above that
all-segment high-water.

For target versioned raw-KV entries, the replay executor assigns the same
revision contract as live apply from the persisted raw-KV revision domain.
Command-WAL replay uses the accepted command LSN as the mutation revision only
when that LSN stream was seeded above the durable revision floor; otherwise
replay uses the effective mutation revision carried by the accepted command
input. Future Raft replay uses the Raft apply identity if that identity is the
revision authority for the command. A replayed value without its revision, a
revision not reachable through the selected entry, a recovered revision below
the selected revision floor for a new mutation, or an unsupported/malformed
conditional raw KV frame is a recovery failure.

Replay publishes must advance `AppliedLSN` only over a contiguous LSN prefix.
If command LSN `N` is ready but a lower LSN is neither already applied nor part
of the same publish boundary, recovery must stop or fail closed rather than
publishing `N` out of order.

### 4.4 External-version MVCC publications

`TreeDB/mvcc.CommitAt` and `CommitGroupAt` use existing raw TreeDB recovery;
they add no independent timestamp log or recovery sidecar. One physical record
uses optional public `Set`/`SetSync`; larger publications and batch-only adapters
use `Batch.Write`/`Batch.WriteSync`. Every physical key carries its group's
caller timestamp, and every value carries a present-value or tombstone envelope.
Recovery replays or skips the complete underlying publication under the same
command-WAL frame or legacy batch fence rules described above.

A successful `CommitDurable` follows the selected profile's sync boundary. In
command-WAL profiles it covers a stable recoverable WAL prefix and memtable
publication, including required external payload dependencies, without forcing
a backend-root checkpoint. It is process-crash recoverable without `Close` or
`Checkpoint`; production profiles support this explicit durable opt-up.
`CommitRelaxed` follows the profile's ordinary ACK: `command_wal_relaxed` provides
atomic visibility and kernel-drained WAL without forced fsync, whereas
`no_wal_fast` has no WAL recovery boundary. A later successful
`Checkpoint`/safe `Close` establishes the profile's documented reopen boundary.
Empty mutation lists create no storage or durability boundary. Truncated WAL
tails may discard an incomplete final publication but must not publish a prefix. Malformed MVCC key/value records are not guessed or repaired:
`GetAt` reports them explicitly if they occupy the requested visible position.

The external-version discard floor uses the same raw atomic-batch recovery
path. A durable prune synchronizes that metadata record before synchronizing
any physical delete batch. Recovery may therefore observe the old unpruned
history, a partially pruned history with the new floor, or the completed prune;
it must never observe pruning without the floor. New reads at or below a
recovered nonzero floor fail. Pruning restart scans the recovered snapshot and
is idempotent. Oldest-first processing retains a value anchor and removes a
tombstone anchor only after all older versions have been removed, preventing
interrupted maintenance from resurrecting a deleted value.

### 4.5 Cleanup

After successful replay:

- replayed commit-log files are removed,
- value-log segments remain (they are persistent storage).

If replay fails, commit logs are not cleaned.

## 5. Error Handling Rules

Recovery must fail on:

1. both meta pages invalid,
2. no structurally valid root candidate,
3. missing RID for a commit-log RID record that is not covered by an allowed
   sequence-fence skip rule,
4. missing required dictionary bytes for compressed frame decode/validation,
5. hard corruption in non-tail portions.

Recovery may continue past:

- truncated tail records in final value/commit segments.
- pre-command-WAL cached key/value commit-log batches whose sequence-numbered
  RID fence is unsatisfied and whose replay rules explicitly skip the whole
  fenced batch.

Typed command WAL recovery is intentionally stricter than the current cached
key/value RID fence. A complete typed command frame with a missing required
external ref is a recovery error unless it is an incomplete terminal tail without
a valid commit marker. Recovery must not skip that complete command and continue
serving a state that claimed durable-at-ack semantics.

Typed command WAL decoder outcomes are part of the existing commit-log recovery
path, not a collection-specific recovery path:

| Outcome | Recovery behavior |
|---|---|
| `CompleteValid` | validate external refs and replay, or skip only by durable `AppliedLSN` |
| `CompleteCorrupt` | fail closed; a complete bad checksum/digest/closure is not a tail (except proven-covered relaxed non-active segments under the strict upper-bound repair rule below) |
| `TerminalIncompleteTail` | ignore only if terminal active segment and no later non-cleaned segment exists (or proven-covered relaxed non-active segment under the strict upper-bound repair rule below) |
| `NonTerminalShortRead` | fail closed (except proven-covered relaxed non-active segments under the strict upper-bound repair rule below) |
| `UnsupportedVersion` | fail closed; durable acknowledged writes may be present |
| `UnsupportedSkippableRecord` | skip only when record feature bits and cleanup metadata permit |
| `MissingSegment` | fail closed unless durable cleanup metadata covers the segment/range |
| `DuplicateLSN` | fail closed |
| `MaliciousLength` | fail closed before allocation |
| `MixedVersionSegment` | fail closed unless an explicit migration reader supports both versions |

#### Covered relaxed non-active tail repair (`readCommandWALV2PhysicalFramesWithRepair`)

Under `command_wal_relaxed`, automatic covered-prefix preparation
(`PrepareCommandWALCoveredPrefixCleanup`) may skip fsyncing closed rotated
relaxed WAL segments covered by all recovery-selectable durable root slots while
always syncing a later same-lane anchor segment whose valid first frame has
`firstLSN <= durableAppliedLSN + 1` (see
[write path and durability](write-path-and-durability.md) and
[storage format](storage-format.md)). Because a power loss can occur before
deferred cleanup unlinks those unsynced covered segments (or if cleanup declines
due to pins or stale proof), segment enumeration
(`listRecoverySegmentsWithOptions`) defers torn/corrupt `LogicalFileSize` errors
on command-WAL segments to V2 recovery rather than failing before `AppliedLSN`
is inspected.

Non-terminal short reads, incomplete frames, and corrupt trailing bytes in a
non-active segment still **fail closed** unless every one of the following
strict proof requirements holds:

1. **Relaxed provenance and applied-LSN bound**: `appliedLSN > 0`, every
   complete frame decoded prior to the damage in that segment has
   `CommandDurabilityRelaxed` and `LSN <= appliedLSN`, and any inspectable
   terminal-tail or incomplete-frame envelope also has
   `CommandDurabilityRelaxed` and `LSN <= appliedLSN`. A damaged non-active
   segment with zero decoded frames is eligible only when opening in the
   `command_wal_relaxed` profile.
2. **Strict same-lane upper-bound coverage proof**: A later segment in the
   **same lane** (`seq > candidate.seq`) MUST have a valid complete decoded
   first frame with `firstLSN <= appliedLSN + 1` (and strictly greater than any
   complete frame decoded in the damaged segment), monotonically proving every
   byte in the earlier segment is at or below `appliedLSN`. An empty successor
   segment or a later segment starting at `> appliedLSN + 1` provides no upper
   bound for unidentified trailing bytes and **fails closed**.
3. **Read-only safety and durable repair**: On `ReadOnly` open, any required
   covered-tail repair returns `ErrRecoveryRequired` without mutating storage.
   On writable open, `repairCommandWALV2CoveredRelaxedTails` truncates each
   proven-covered damaged segment to its validated `CompleteEnd` (or directly
   to `0` bytes when `CompleteEnd == 0` and a fixed-WAL container header or
   reserve is torn), syncs each repaired file, and syncs the WAL directory
   before journal open and covered-segment cleanup continue.

Read-only open must scan command WAL gates and committed typed frames. If
complete unapplied command WAL exists, read-only open fails with
recovery-required unless a future read-only replay overlay or explicitly stale
mode is implemented.

Every command WAL recovery skip, block, or hard failure must be assigned one
stable category:

| Category | Severity |
|---|---|
| `incomplete_tail` | safe skip only for terminal tail without durable commit marker |
| `already_applied_lsn` | safe skip when covered by durable `AppliedLSN` |
| `record_checksum_mismatch` | hard failure |
| `unsupported_wal_version` | hard failure unless explicitly skippable |
| `unsupported_command_kind` | hard failure unless explicitly skippable |
| `segment_gap_without_cleanup` | hard failure |
| `missing_required_external_ref` | hard failure |
| `corrupt_required_external_ref` | hard failure |
| `external_ref_closure_mismatch` | hard failure |
| `catalog_epoch_mismatch` | hard failure |
| `schema_epoch_mismatch` | hard failure |
| `precondition_failed` | hard failure unless the command kind defines an idempotent skip |
| `result_assertion_mismatch` | hard failure |
| `duplicate_lsn` | hard failure |
| `replay_publish_failure` | retryable recovery failure only before `AppliedLSN` is advanced |
| `cleanup_manifest_missing` | cleanup blocked; missing segment hard-fails open |
| `cleanup_manifest_corrupt` | cleanup blocked or hard-fails if needed for missing segment proof |
| `cleanup_failure` | safe leak/debt after checkpoint |
| `orphan_prepared_external_ref` | quarantine candidate when no committed WAL/root references it |
| `read_only_recovery_required` | read-only open failure |

`missing_required_external_ref`, `corrupt_required_external_ref`,
`external_ref_closure_mismatch`, catalog/schema mismatches, precondition
failures, and result assertion mismatches are hard recovery failures for complete
committed typed command WAL frames.

For strict command kinds, finding an existing effect while durable `AppliedLSN`
does not cover the command is also a hard failure. Idempotent skip is allowed
only for command kinds that specify proof, such as a stable command ID, payload
digest, document digest, matched/modified assertion, and catalog/schema guard.

Implementations must expose typed errors equivalent to:

```go
type CommandWALErrorCategory string

type CommandWALError struct {
    Category      CommandWALErrorCategory
    CommandID     string
    LSN           uint64
    Kind          string
    Scope         string
    SegmentID     string
    SegmentOffset uint64
    ExternalRef   *ExternalRefSummary
    Cause         error
}
```

The implementation must provide helpers equivalent to `IsIncompleteTail(err)`,
`IsRecoveryRequired(err)`, and `IsCommandWALCorruption(err)`. Error category
strings are metric suffixes and artifact fields; they must not be built from
arbitrary error messages.

Before recovery deletes, quarantines, rewrites, or marks clean any command WAL
segment range or external-ref file, it must write and fsync a forensic artifact.

Artifact directory:

```text
command_wal/recovery-artifacts/<unix_nano>-<pid>-<open_uuid>/
```

Required files:

- `recovery-report.json`;
- `segments.json`;
- `commands.json`;
- `external-refs.json`;
- `applied-lsn.json`;
- `cleanup-decisions.json`;
- `quarantine-manifest.json` when quarantine occurs.

The artifact directory, every required file, and the parent directory entry must
be fsynced before recovery performs the side effect that the artifact explains.
If artifact creation fails, recovery must leave WAL and external-ref files
untouched unless the failure is part of an explicit operator-approved destructive
repair.

Artifacts must not contain document payloads, raw user keys, raw index keys, raw
collection names, raw root names, or absolute host paths by default. They must
include metadata, checksums, digests, redacted names, segment ids, offsets,
lengths, `AppliedLSN`, and error categories sufficient to reconstruct:

- which command failed or was skipped;
- which external refs were required;
- which external refs were missing, corrupt, protected, released, or quarantined;
- current `AppliedLSN`;
- segment offset and checksum state;
- cleanup eligibility;
- `safe_to_restart`, `safe_to_backup`, `safe_to_compact`,
  `safe_to_delete_files`, and `requires_operator_action`.

Skipped commands must be auditable through a redacted `SkippedCommandRecord` in
the recovery artifact and CLI reports. Required skip categories are
`incomplete_tail`, `already_applied_lsn`, and `orphan_prepared_external_ref`.
Required fields are `skip_id`, `skip_category`, `command_id`, `lsn`, `kind`,
`scope`, `segment_id`, `segment_offset`, `record_length`,
`commit_marker_present`, `record_checksum_valid`, `external_ref_summaries`,
`applied_lsn_before`, and `applied_lsn_after`.

Command WAL recovery uses `LSN` as the dependency and skip key. There is no
separate collection sequence or `WALLSN` stream in the active target.

Read-write recovery must run command WAL replay before collection managers,
native-wire servers, or user handles can observe state derived from typed
commands. Read-only open must fail with recovery-required if unapplied committed
command WAL exists, unless an explicit stale read-only mode is added.

## 6. Restore and Backup-Manifest Validation

Restore/open validation before serving reads:

1. recover index swap artifacts;
2. load backup manifest if present;
3. discover commit-log command WAL segments and cleanup metadata;
4. validate missing commit-log segments only when covered by durable cleanup
   metadata or by the backup manifest's cleaned-range proof;
5. rebuild the protected external-ref index from all committed non-cleaned
   command WAL frames;
6. for every complete typed command frame not covered by `AppliedLSN` plus
   cleanup:
   - validate frame checksum and command assertions;
   - validate command kind, scope, catalog/schema epochs, preconditions, and
     result assertions;
   - decode the canonical command payload;
   - compare declared external refs to command-derived refs where applicable;
   - verify every required external ref exists, has expected size/checksum/class,
     and has dictionary/template/column dependency closure;
7. stop open before serving reads on any missing or corrupt required external ref;
8. replay unapplied commands and publish recovered roots plus `AppliedLSN`
   atomically;
9. classify uncommitted prepared/final external-ref files;
10. quarantine, but do not immediately purge, files proven orphaned.

Backup/restore validation must fail closed on missing required external refs. A
restore may accept a missing commit-log segment only when durable cleanup
metadata or the backup manifest proves the exact segment/range was safely
cleaned.

## 7. Read-Only Open

Read-only open must not perform mutating command WAL replay.

Read-only open also does not reconcile value-log delete quarantines. If any
recognized identity-encoded quarantine is present, both shared-lock and
no-lock read-only open return public `ErrRecoveryRequired` and leave the
canonical path, quarantine directory, and quarantined file unchanged. An
operator may preserve/copy the directory and then use a read-write open to run
the deterministic reconciliation.

Before exposing state, read-only open must scan command WAL segment metadata,
cleanup metadata, and `AppliedLSN` enough to determine whether any complete
committed typed command frame is not covered by the durable
`AppliedLSN`/cleanup boundary.

Default behavior:

- if dirty committed command WAL exists, return public `ErrRecoveryRequired`
  with a command-WAL recovery reason.

Read-only stale mode:

- a future explicit option may expose only checkpointed roots;
- the option name must include `Stale`;
- it must report command WAL debt;
- it must be rejected by backup, restore validation, and offline maintenance
  tools.

## 8. Offline Maintenance Preconditions

Offline value-log rewrite, offline index vacuum, and any offline compaction or
root rewrite must prove command WAL cleanliness before opening the DB read-only
as a maintenance source. Clean means no committed unapplied command WAL, no
uncleaned committed commit-log segment needed for recovery, no
active/incomplete prepare group whose committed/uncommitted status is
unclassified, and durable cleanup metadata for any missing segment.

Offline tools may alternatively run full read-write recovery first, then reopen
the clean directory for maintenance. They must not proceed using stale read-only
roots.

## 9. Post-Recovery Expectations

After successful open:

- recovered keys are queryable through normal API,
- replayed commit-log files are absent,
- value-log files used by pointers remain present,
- future writes proceed on freshly rotated active segments.

## 10. Recovery Invariants

1. Replay order for equal keys must honor commit sequence ordering semantics.
2. RID join (when present) must be exact; no synthetic value reconstruction is permitted.
3. Commit-log cleanup occurs only after successful replay.
4. Value-log segments are not deleted as part of normal replay cleanup.


## Draft source import V2 recovery

Format14 source import uses the existing command-WAL `CollectionReplaceSourceByID` executor and ordered root publication. The source directory, immutable row/proof records, primary rows, column assets, row locators, checkpoint and receipt share that publication. Exact retries compare the complete command receipt; changed retries, gaps and existing exact IDs refuse. Replay preserves the explicit input ordinal order even though the typed command payload sorts IDs. The completed source root is reconstructed from the fixed checkpoint.

An explicit `tcd2` source directory retains `SCL2` source bytes and Merkle nodes in the existing B-tree root, so verification does not require an old WAL segment or a later mutable document value. After checkpoint/reopen the public source reader verifies the requested local bytes against the expected completed snapshot. This local recovery path does not admit canonical source authority or enable schema7 ANN serving. Source-directory lifecycle/GC and cross-node source admission remain draft qualification work.


`SIS2` completion bindings and historical directory headers retain the original semantic root across later imports. Explicit V2 asset discovery participates in ordinary recoverable-root/GC protection, with fail-closed metadata budgets. Replay retains the same immutable source identity and exact rows even if physical segment packing differs. Destructive GC/held-source tests and race qualification remain required on each candidate; canonical source admission and owner-only paged ANN lifecycle are still gated.

### Colocated replace/delete original outcomes

Conditional replacement/deletion WAL replay uses the existing prepared source
owner and load-only durable live carrier restoration. An exact covered
SystemRoot outcome proves that its source/live publication already happened;
replay must not reinterpret original counts or reapply an old command against a
later postimage. A missing witness executes the original bounded WAL intent,
validates frozen counts, and atomically publishes source/live roots plus witness.
The FSM shortcut additionally fences its current DB, exact scope/command and
local durable coverage before bypassing catalog guard/source reapply. External
result/progress ordering remains required and an external result alone cannot
prove this original outcome. Metadata-only same-content/delete-missing cases
recover through the same publication seam. Test mapping and finite retention
bounds are in `vector-partition-raft-v1.md`; graceful reopen is not power-loss
qualification.

FSM open and snapshot restore fully recompute the versioned retained-outcome
summary before trusting it. Live apply/retry digests read only its fixed 56 bytes.
A production FSM local-coverage gap gets one dedicated exception: exactly one
unrecorded command LSN, with a fully verified original witness at that LSN. Open
admits recovery without creating a result/progress record. Apply must additionally
prove the exact original command/scope and actual FSM group/term/index before
crossing the existing gap/order fences. A different entry or an ordinary,
uncovered, multi-LSN gap still refuses. Recovery records external result and
progress in their existing order before success; no successful ACK is inferred
from the witness alone. `TestColocatedVectorMutationFSMCoveredRecoveryV1` exercises
real FSM open/apply at the publication/result/progress cuts for changed and
metadata-only operations.

### Committed leaf-manifest revision GC

Leaf revision reclamation refreshes its recoverable-root capture after the
segment GC phase publishes replacement manifests. Both meta-slot resource
closures remain physical retention authority even if their logical roots match.
Prepared and publication pins and held snapshot generation pins also prevent
reclamation. Completed revision deletion is reported only after the retained
parent directory sync; ambiguous deletion poisons the handle. Recovery does not
interpret leftover private `manifest.gc.*.tmp` evidence as an unreferenced
revision to delete. Further revision maintenance refuses that evidence pending
explicit recovery investigation.

Each ordinary successor of a root with exact leaf-generation authority carries
an immutable revision that covers its captured leaf resources. A rotation can
therefore leave the two slots with distinct revisions. Each slot retains its
own revision and digest for recovery. Planning can retain matching generations
from all captured revisions. Pending producer registrations and compatibility
replacements leave the revision selected by each slot unchanged.

## Joint DATA/PRIMARY capsule vacuum recovery

This existing protocol remains active for the temporary explicit/persisted
PRIMARY route. It does not change the ordinary new-store DATA default.

V6 vacuum fences the complete private pair, current/parent dependencies and
staging names before a checksummed `TDJCOM06` COMMIT in `index.db.new.ready`.
The decision binds retained directory, both physical identities, PRIMARY UUID
and actual DATA generation. It selects those files, not historical records.

Under LOCK, writable Open and offline vacuum inspect COMMIT before legacy
cleanup and writable pager Open. Resolve each committed file at its exact
canonical or staging name, validate at least one of the two complete eligible
capsules and parent closure, replace DATA then PRIMARY, and sync the parent
after each replacement. Recovery interruption is idempotent. Durably delete
the decision before admitting writers. Read-only refuses repair.

Invalid/truncated structured markers, unknown magic/version, bad checksums
or missing identities preserve all operands and return `ErrRecoveryRequired`.
They never enter legacy `.new`/`.bak` cleanup. Legacy accepts its actual exact
`ready\n` payload. Single-slot corruption preserves the exact other slot's
eligibility; embedded parents remain one-hop proofs.

Post-COMMIT errors poison mutation and retain unpublished root/dependency
custody with the exact generation through teardown. Reopen rolls forward
the committed pair. Process-exit cutpoint tests do not constitute device or
power-loss persistence qualification.


## Compressed allocator format gate

The active allocator uses physical generation/index/chunk version 2 and the
required freelist_patricia_v2 store feature. Open checks this marker before
index recovery or storage cleanup, even for read-only and IgnoreFormatConfig
opens. Only a new or zero-length index may receive the marker. Both durable-meta
candidates independently validate version 2; a version-1 allocator cannot become
a fallback when the newest candidate is corrupt. A valid version-2 older
candidate remains eligible for normal recovery. Pre-alpha version-1 stores
require rebuilding, not in-place migration.

Durable-root record retirement includes immediate recovery lineage. When a meta
slot is replaced, its dependency manifest is retired at that slot's own commit.
Its root record remains reachable through the actual commit of a surviving
successor that names it as parent. Commit sequences may jump between durable
seals; the boundary is the successor's recorded commit, not the old commit plus
one. The strict reuse boundary must preserve both selectable slots and their
immediate parent records until the replacement seal is durable.


V2 dependency-directory recovery and binding use the selected generation's
original metadata owner (the DATA identity registry or retained PRIMARY arena).
Actual publication refuses foreign or unowned resource sets before directory
construction. Unowned utility callers retain the generic diagnostic contract.
Physical-entry censuses, decoder scratch, retained directory keys, field
summaries, and changed-record batch capacity are admitted before allocation.
Logical records remain synchronous immutable borrows; changed keys still use
the existing COW zipper and both selectable roots retain their original leases.

Ordinary owned V2 binding validates only the selected physical directory records
and retains the original entry's immutable field commitments and logical count.
Recovery reconstructs those summaries by streaming the persisted logical records.
Cross-owner duplicate validation sorts an admitted array of borrowed delta-only
identities; it does not flatten retained logical history. Privately admitted
directory batches are disposed without pooling before their original charge is
refunded.

Native BSON collection replay uses the existing BSON document and scalar-index
validation under the captured collection schema. Each canonical intermediate
document is validated before ordered insert/update/delete reduction; a later
delete cannot erase malformed BSON or an unsupported indexed scalar. Update
replacements preserve the original BSON `_id`, as in ordinary foreground writes.
This activation uses existing command/member and BSON index formats.

## External recovery policy

Externally logged raw DATA owners restore current and previous certified meta
operands before backend startup can validate/pin their closures or reuse pages.
Uncertified incidental seals never advance application recovery. See
[external recovery](external-recovery.md#recovery-and-restore-interruption) for
identity checks, interrupted restore retry, and fail-closed frontier selection.


An accepted external peer install can span two physical data namespaces. Reopen
restores CURRENT's exact root in its namespace and independently restores the
previous certificate's root in its closed namespace; only CURRENT's namespace
receives a mutation owner. Receiver applications must resolve their durable
accepted-install intent and synchronize the external-log snapshot before normal
validation/replay/health. See the
[authorized transfer protocol](external-recovery.md#authorized-portable-snapshot-transfer).
