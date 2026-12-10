# TreeDB Behavioral Contracts

This document specifies externally-observable behavior expected by callers.

Status:

- Current shipped contract: sections that describe existing key/value, cached,
  read-only, and collection write-domain behavior are normative for current
  code.
- Target conditional raw-KV behavior is tracked by issue
  https://github.com/snissn/gomap/issues/3420 and its child stack. It is not
  current behavior until the named implementation and verification gates land.
- Supported collection commands follow the selected production profile's
  acknowledgement boundary in `write-path-and-durability.md` and
  `collections-write-domain.md`. In `command_wal_durable`, the complete command
  is recoverable before acknowledged write-domain visibility; root publication
  and `AppliedLSN` may follow later. See `command-wal-support-matrix.json` for
  supported entry points; planned commands in `user-command-wal.md` are not
  supported merely because they appear in that design.

The bounded R1 indexed-row capability and measurement contract is recorded in
[r1-indexed-row-contract.md](r1-indexed-row-contract.md). The supported ordinary
point and bounded index-range full-row behavior, caller-buffer ownership, and
captured prepared-view lifetime are specified in
[r1-row-reads.md](r1-row-reads.md). The benchmark contract retains the historical
residual-only range rejection as starting-source evidence.

Online value-log rewrite in an activated COW database uses a named,
owner-qualified physical maintenance path. The public operation retains its
checkpoint/protection/RID contract; a direct backend alias remains refused.
Admitted rewrite completion, including partial-work error reconciliation, joins
before overlapping Close disposes its original cache resources. WAL and on-disk
formats remain unchanged. The authority is not shared with generic callbacks,
pack, vacuum, or offline rewrite; see [value-log lifecycle](value-log-lifecycle.md).

For explicitly activated native collection handles, eligible BSON collections
share the ordinary scalar index DDL and deterministic document producer paths.
Scalar multikey JSON/BSON indexes use the maintained array/dotted-path extractor
and sorted distinct encoded values, with final whole-transaction unique ownership.
Range APIs return each document at its first matching encoded value; limits and
truncation count distinct live documents. Operation-local deduplication and
per-value encoding/extraction backing are admitted before allocation under the
original native budget. Compound/typed-array eligibility is unchanged.
Foreground staging for eligible single-valued indexes copies encoded values
and references from reusable validation scratch into immutable chunks owned by
the original transaction binding. The stage lease admits each rounded backing
before allocation and keeps earlier chunks charged through cleanup while staged
rows can borrow them. If admission refuses the bounded spare capacity, staging
tries the exact backing needed for the next row. A refused refill leaves the
staged rows and lease intact and fails the transaction before WAL acceptance.
`UpdateBSONSet` retains top-level field validation and `_id` preservation; its
canonical command contains the resulting full BSON replacement, using the
existing update payload format. Conditional callback and BSON-set batches decline
before canonical assignment when the captured schema has disallowed secondary
unique indexes or the maintained old/new encoder detects a unique-value change.
A decline returns zero-valued per-item results and `batched=false`; schema-based
declines do not invoke update callbacks. A numeric BSON type change with the same
BSONOrderedV2 key is not a unique-value change. Captured views retain their
original schema and BSON bytes across ordinary updates and index DDL. See
[`native_json_public.md`](../../collections/native_json_public.md) for the
explicit activation, eligibility and lifetime boundary. No frame format or
preassigned native publication authority is added.

For eligible native template-v1 collections, ordinary document mutation and
scalar index DDL share the maintained template record domain and compact primary
representation. Successful encoder learning is scoped to the original database
and collection. Captured JSON materializers resolve templates against their own
retained cut; later template allocation cannot reinterpret a held document.
Canonical replay validates every original member before final-row cancellation,
and publishes template and document/index roots together. No frame or template
format changes are introduced; specialized producer eligibility remains separate.

## 1. Key Model

- Raw KV keys and values are byte strings.
- The empty point key is a valid raw KV key and sorts before every non-empty key.
- A nil point key passed to raw KV point APIs is equivalent to the empty key.
- A nil raw KV value passed to `Set`/batch `Set` or an `Update` set intent is stored as a zero-length value.
- Key order is lexicographic (`bytes.Compare` semantics).
- The tree is ordered and range-addressable.
- Collection/document APIs may keep separate non-empty logical ID contracts.

### 1.1 Target external-timestamp MVCC key contract

The opt-in codec in `TreeDB/internal/mvcckey` establishes the physical ordering
contract for the external-version MVCC work tracked by
https://github.com/snissn/gomap/issues/3668. It is not a read/write MVCC engine
and does not change current raw KV behavior.

- Caller-assigned versions are nonzero `uint64` timestamps. Timestamp zero is
  rejected rather than remapped.
- Logical keys are arbitrary bytes, including empty and embedded zero bytes.
- Encoded order is logical key ascending and timestamp descending. Equal-key
  scans therefore encounter the newest version first.
- `EntryRevision` remains TreeDB's native current-entry validation token. It is
  not an external timestamp, historical version, or MVCC visibility boundary.
- Namespace, logical-prefix, and exact-logical-key/all-version bounds are
  half-open byte ranges suitable for TreeDB iterators. Bound construction is
  available in append-to-caller-buffer form.
- Exact-key bounds reject logical keys whose eventual timestamp-bearing key
  cannot fit the codec envelope. Logical-prefix bounds are prefix-sized and may
  therefore be valid even when a same-sized exact key is not encodable.
- The version-1 namespace is owned only by an MVCC layer that explicitly opts
  in. Existing raw APIs neither encode keys nor reject that range; a mixed-use
  owner must keep unrelated raw physical writes out of the reserved range.
- The codec format and internal Go API are pre-alpha. A format change may
  require rebuilding experimental DB directories rather than migration.

The opt-in `TreeDB/mvcc` package owns the first read/write use of this codec:

- `CommitAt(timestamp, mutations, mode)` rejects timestamp zero, invalid commit
  modes, oversized logical keys, and duplicate logical keys before creating a
  TreeDB batch. Nil and empty logical keys have the same duplicate identity.
- After timestamp/mode and non-nil Store validation, an empty mutation list is a
  no-op that does not access TreeDB or probe its durability/open state.
- Duplicate logical keys within one batch are rejected; they are not resolved
  by order-dependent last-write-wins behavior. Separate successful commits to
  the same logical key and timestamp address one physical version, so the later
  commit replaces the earlier version.
- All puts and tombstones in one call are stored through one TreeDB atomic
  batch. A storage error may be commit-ambiguous, but the batch is wholly
  visible or wholly absent, never partially visible.
- `CommitRelaxed` uses `Batch.Write` and promises atomic visibility without an
  fsync boundary. `CommitDurable` is accepted only when TreeDB is configured in
  `DurabilityDurable` mode and uses `Batch.WriteSync`.
- `GetAt(key, readTimestamp)` creates a physical lower bound at
  `(key, readTimestamp)` and seeks directly into the exact-key range. It returns
  the newest retained version whose timestamp is at most the read timestamp;
  it does not materialize the key's history.
- Read results distinguish absent, present, and tombstoned states. Malformed
  physical keys/value envelopes and underlying iterator/storage errors are
  returned explicitly. Storage failures wrap `ErrStorage` while retaining the
  underlying error for `errors.Is`/`errors.As`. Present values are caller-owned
  copies.

`Store.GetAt` prefers the optional `SeekGEVersionRange` capability. Its caller
contract is one Store owning the reserved namespace, with no raw writes there;
the codec alone does not authorize shared access. Cached reads use the shared
writer gate only for one canonical version range with no retained range spans.
Ordinary `SeekGE`, noncanonical bounds and range spans retain the exclusive
gate. Any observed physical node tombstone releases the shared attempt's view
and backend leases before a fresh exclusive attempt. MVCC tombstones are value
records and do not require that fallback. Results own their bytes.

For this capability, multi-record commits hold the existing Store floor lock
exclusively through batch publication; reads, single-record commits and version
snapshot acquisition share that lock. This prevents a reader from observing a
cached batch between shard applications. Batch-only adapters retain their
existing admission. A durable multi-record commit holds this fence during its
WAL acknowledgement, so independent multi-record commits through one Store
cannot form a concurrent durability group. Staging and validation precede the
fence. Qualified pruning holds the same Store lock exclusively through physical
pruning and lease cleanup.

The preceding shared-successor fence and source-selection rules apply to legacy
mutable producers. An explicit resolved `SupportsMVCCReadCut` capability qualifies
whole-call publication and error-returning `AcquireMVCCReadCut` capture. `Store`
resolves it once at construction; memtable names and successor-method presence
are not capability proofs. On that route, groups share floor admission through
`Write`/`WriteSync` and batch Close. Floor advancement still excludes admitted
commits until their ordinary acknowledgement completes. Group publication remains
all-or-none across shards and timestamps.

`GetAt` and `IterateVersions` validate the cached floor and pin one physical cut
under shared Store admission, then release that admission before successor seek,
iterator construction, value materialization, decoding or callbacks. Point reads
use the admitted snapshot's existing owned successor, including its optimized
empty-backend path. They do not capture another DB cut. The single snapshot owner
retains old same-timestamp bytes and excludes later historical inserts; an
application timestamp does not identify a physical publication cut. Independent
point calls capture independently fresh cuts. Capture/capacity/closed errors are
returned, never retried through an unqualified fallback. Old admitted cuts remain
valid through later floor advances until Close, subject to the existing DB Close
and physical-resource lifetime contract.

The legacy shared source-selection contract depends on these existing invariants:

- All physical versions of one logical key share a mutable shard. Writers
  select the current table while holding that shard's mutex; rotation freezes
  and replaces it under the same mutex. A previously admitted WAL/vlog writer
  cannot insert into a frozen old generation after a newer generation commits.
- A retained view keeps the captured mutable and immutable tables, their
  borrowed arenas and published-root leases alive through materialization.
  Frozen tables remain probed even after their queued units retire. Updates
  allocate fresh value bytes or replacement nodes; they do not overwrite a
  previously selected value. Canonical physical keys are at least 19 bytes,
  excluding append-only's inline 8-byte keys in reusable entry backing.
- Flush collection takes a global queue prefix, respecting lane and range
  barriers. Within a canonical run, physical keys publish in sorted order;
  queued sources retire only after all chunks succeed. Therefore a later
  backend snapshot cannot expose a new lower-priority eligible version while
  omitting its previously committed, earlier-sorting predecessor. Native
  grouped-root publication supplies a stronger all-at-once boundary.
- A selected old same-timestamp value can linearize before its concurrent
  replacement. An eligible successor newly observed in the backend can
  linearize when it became visible, because the source and publication order
  above covers its earlier eligible predecessors. Versions above the read
  timestamp fall outside the range.
- Pruning cannot recreate keys at/below its floor: commits reject them. It
  retains a live value anchor and deletes a tombstone anchor only after all
  older versions. Qualified pruning also holds the Store lock exclusively:
  ordering alone cannot exclude a retained old queue value combined with a
  later backend snapshot after its winning tombstone anchor has been deleted.
  Physical tombstone observations still take the exclusive retry.

The shared gate remains held until owned-byte materialization and lease cleanup
finish. Close, checkpoint, conditional/range writes and value-log maintenance
keep their existing exclusive fences and lock order.

Retained-version iteration and discard/pruning extend that opt-in owner:

- Exactly one `Store` owns one open TreeDB handle. Creating multiple `Store`
  values over the same handle is unsupported because floor caching and
  maintenance serialization are owner-local.
- `IterateVersions` pins one TreeDB snapshot. Forward order is logical key
  ascending then timestamp descending; reverse order is logical key descending
  then timestamp ascending. Prefix, inclusive logical lower bound, exclusive
  logical upper bound, and optional read-timestamp ceiling are combined without
  full-database materialization. Options are copied at open; `Entry` returns
  caller-owned keys and values, and tombstones remain explicit records. `EntryView`
  returns read-only borrowed key/payload slices valid until the next `Next`,
  `NextKey`, `Seek`, or `Close`. It reuses the current decoded version without copying or
  reading the payload again; advancing still materializes pointer values and
  reports their errors eagerly. Retained or mutable output must use `Entry`.
  `GetAt` transfers validated successor-owned payloads and copies borrowed
  iterator-fallback payloads before Close. Empty Present results retain nil Value.
  Transferred payloads retain their complete record backing allocation, including
  the envelope byte and allocator rounding; reducing slice capacity cannot
  reduce this GC retention. Iterator
  accounting reports physical versions visited, filtered/skipped, and returned.
- Forward `VersionIterator.NextKey` selects the next logical key under the
  original bounds and timestamp ceiling, keeping tombstones explicit. It skips
  older versions without materializing their values; inspected physical records
  remain validated, while seek-bypassed records are not counted or checked.
  Reverse use records `ErrNextKeyReverse`. Ordinary `Next` and `Seek` retain
  their existing direction and history semantics.
- `VersionIteratorOptions.ExactKey` intersects the other logical filters with
  one logical key. Nil disables this filter; a nonnil empty slice selects the
  empty key. Canonical codec bounds cover all its versions, including binary
  keys and codec-maximum keys, without a synthetic `key+NUL` upper bound. The
  codec limit does not guarantee a physical key fits a published TreeDB page.
  Oversized exact keys fail before copying that option. Valid options and owned
  results retain the existing floor, error and Close contracts.
- In mutable cache modes, canonical exact-version snapshot bounds select the existing frozen point-shard
  queue and published root when complete shard metadata is available. Snapshot
  cuts still rotate all populated mutable shards and retain the full snapshot
  owner. Span presence is captured during the existing immutable-view clone,
  avoiding a full-queue absence scan at iterator open. Retained range spans,
  missing queue/point metadata and a singleton
  published global root during upgrade use the generic iterator root. An initial
  absent published set keeps the existing backend snapshot fallback. Full-queue
  positional range spans are never attached to a filtered queue; newest-source
  duplicate precedence and physical delete filtering are unchanged.
  Explicit COW mode instead retains the already-published shard/source/backend
  cut without rotating shards; its raw read capability supports forward and reverse traversal.
- A nonzero global discard floor is the greatest timestamp that may be
  discarded, matching Badger managed-mode `SetDiscardTs` boundary semantics.
  Reads and read-timestamp scans at or below it are rejected; commits must be
  strictly above it. The floor advances monotonically and survives reopen.
- Pruning retains every version above the floor. At or below the floor it
  retains the newest value anchor required by later allowed reads and deletes
  older versions. When that anchor is a tombstone, the tombstone is deleted
  only after all older versions, so a crash cannot expose an older value;
  allowed reads then observe absence until a newer value exists.
- Pruning uses a reverse scan plus ordinary bounded delete batches. Batch size
  bounds one publication, not the entire pass. Durable mode re-syncs the floor
  before its first delete; interrupted runs are safe and idempotent. TreeDB
  snapshots acquired before floor advancement keep their pinned physical view
  until close.
- Floor advancement and pruning are serialized by one owner-local maintenance
  lock. COW pruning captures the original complete read cut under Store floor
  admission and releases foreground admission before constructing its iterator
  or deleting records. Every selected version is at/below the captured floor;
  concurrent allowed writes are strictly above it and cannot replace selected
  physical keys. Existing old cuts retain their original sources and pointers.
  Legacy successor producers combine retained tables with a later backend
  snapshot and keep their established exclusive Store fence through deletion
  and cleanup. Batch-only adapters retain release after floor/snapshot capture.
  The maintenance lock prevents floor advancement underneath either prune path.
- Successful prune accounting satisfies `Visited = Retained + Pruned`.
  `Skipped` is the subset of `Retained` with timestamps above the captured
  floor, not a disjoint outcome counter. Partial-error statistics report only
  deletes whose batches committed, so the success equality need not yet hold.

Dgraph-specific metadata, TTL, subscriptions, and conditional transactions
remain separate contracts. `TreeDB/mvcc` does not reinterpret `EntryRevision`
and does not perform conflict detection.

## 2. Read Contracts

### 2.1 `Get`

- `Get(key)` returns `(value, nil)` when key exists.
- `Get(nil)` is equivalent to `Get([]byte{})` for raw KV point reads.
- A present zero-length value returns a non-nil zero-length byte slice.
- `Get(key)` returns `(nil, nil)` when key is absent.
- Returned bytes are safe copies.

Backend point reads search the leaf once, then decode value/pointer flags and
entry revision without materializing the matched key on columnar-v2 and
columnar+prefix-v2 leaves. The search validates key bounds and prefix metadata;
the value decoder validates value/pointer and revision bounds. Other encodings
retain their full entry decoder. This preserves owned results, present-empty and
tombstone behavior, checksum policy, and snapshot/leaf-view lease lifetimes.
`GetEntry` and iterators still materialize keys when their caller needs them.

### 2.2 `GetMany` and `GetManyView`

- `GetMany(keys)` returns one entry per input key. Missing keys are returned as
  `nil` entries with no error. Returned value bytes are safe copies.
- `GetManyView(keys, fn)` calls `fn(index, key, value, found)` once for each
  input key unless an error stops the call. The callback order is unspecified,
  and DB-level implementations may invoke callbacks concurrently for large
  batches; callers that mutate shared state in the callback must synchronize it.
  `index` identifies the input key.
- `GetManyView` reports missing or tombstoned keys with `found=false` and
  `value=nil`. Present empty values have `found=true` and `len(value)==0`.
- `GetManyView` value slices are read-only views valid only until the callback
  returns. Callers must copy a value before retaining it, mutating it, passing it
  to another goroutine, or using it after the owning DB/snapshot/view operation
  advances or closes.
- `GetManyView` must not weaken `GetMany`: callers that need stable ownership
  must continue to use `GetMany` or copy inside the callback.

### 2.3 `GetUnsafe`

- Public `DB.GetUnsafe` currently aliases `Get` behavior (safe copy).
- Zero-copy reads are available through snapshot/iterator internals and the
  callback-scoped `GetManyView` API.

### 2.4 `Has`

- `Has(key)` returns `(true, nil)` only for a visible non-deleted key.
- Deleted/missing keys return `(false, nil)`.

### 2.5 Cached-mode visibility

When the cached layer is enabled (default `treedb.Open` behavior):

- Point reads (`Get`, `GetMany`, `Has`, `GetAppend`) MUST reflect writes buffered in memtables (mutable + queued), even if they have not been flushed to the backend B+Tree yet.
- Newer memtable entries MUST shadow older backend state ("newest wins"), including tombstones.

### 2.5.1 Optional negative point lookup coverage

`Options.NegativeLookupFilterBytes` enables an in-memory, fixed-size monotonic
membership filter for the main backend. Zero disables it. Enabled budgets are
8 bytes through 64 MiB, rounded down to whole 64-bit words. Dictionary/template
side stores do not inherit this main-store budget. No on-disk format changes.

- Cached point reads inspect visible mutable and queued buffers before backend
  selection. Close, poison, admission, snapshot registration and lifetime checks
  still precede any negative answer.
- Only the raw tree attached to a coherent captured main-root view may reject a
  point key. Existing index identity and base/candidate root and commit-sequence
  coordinates prove publication coverage. Arbitrary roots, range/prefix scans
  and successor searches retain exact lookup. Raw tree `Reset` and `SetRoot`
  clear prior coverage; attaching coverage again requires an explicit complete
  filter for the selected root.
- Every normalized point mutation key, including deletes and every intermediate
  grouped batch, enters the filter before its root becomes visible. Abandoned
  writes may leave bits set. Bits never clear, resize or rebuild per commit.
- Old snapshots share monotonic bits safely: later inserts may add false
  positives but cannot invalidate prior coverage. Tombstones are included in
  bootstrap so versioned reads preserve stored tombstone revisions.
- Startup performs one bounded keys-only scan after recovery and replay
  finalizers. An incomplete/error scan authorizes no negative answers. At most
  `floor(budget*8/10)` entries and `budget*64` key bytes are admitted; keys longer
  than 1024 bytes always use exact lookup, including valid larger keys.
- Unknown root/index replacement removes coverage from the new view and its
  descendants. Later point deltas cannot restore it; reopening may bootstrap
  complete coverage again. Metadata-only publication may preserve coverage when
  main-root identity and commit sequence are unchanged. Explicit command-WAL
  current-root metadata publication (including checkpoint fallback refresh) may
  advance the sequence while carrying the existing exact base/candidate token
  under the durable publication gate. Supplied root candidates remain uncovered,
  even when their numeric IDs happen to match the current roots.
- Saturation safely degrades to exact lookups. Ordinary missing-value, empty
  value, callback ownership and revision contracts remain unchanged.

### 2.5.2 Explicit immutable COW cache

`Options.MemtableMode="cow_btree"` (explicitly, or via Open-time
`Options.MemtableWorkload=MemtableWorkloadSemantic` / `OptionsForSemantic` when
`MemtableMode` is `""` or `"auto"` on a writable, non-backend-only open) and
explicit experimental `Options.MemtableMode="cow_ordered"` select the
[coherent COW cut contract](cow-cache-publication.md). These immutable modes
require Open-time selection: runtime `adaptive:cow_btree` and
`adaptive:cow_ordered` return `caching.ErrCOWUnsupported` before backend opening
or storage creation. Default raw-KV opens (`MemtableWorkloadDefault`, zero value)
continue resolving `""` and `"auto"` to `"adaptive"`. Ordinary mutable
`adaptive:<mode>` selectors remain supported. Snapshot capture pins one
complete shard/source/backend-basis cut without rotation, record copying or
history sorting. Owned point/versioned reads, presence/prefix queries,
successors and forward/reverse iterators all resolve through that cut, including when
the cache is empty. Public copies preserve empty-value and missing-key semantics.

Supported mutations are point Set/Delete, explicit sync variants and point
batches, including encoded MVCC groups and raw physical-delete replay.
Callback mutations, native range deletion and manual
backend/root bypass refuse before callbacks, WAL append, floor changes or
visible point effects. Mixed unsupported batches are not partially applied.
These are explicit-mode exceptions to the broader raw/iterator API below;
existing modes retain their current capabilities. COW supplies immutable
physical views, not additional MVCC conflict or timestamp semantics.

The [ordered logical-history representation](cow-ordered-logical-mvcc.md)
adds an optional Store producer reported by `SupportsLogicalMVCC`. Only original
Store-admitted operands enter its logical-key/numeric-timestamp index; raw KV
operations retain the physical COW tree. `cow_btree` keeps the qualified physical
codec route. The default remains adaptive, and selecting a production durability
profile does not select either COW representation. Application timestamps, native
entry revisions, complete publication sequence and WAL LSN remain independent.

Ordered floor pruning uses the existing checkpoint before capture and after any
physical delete-write attempt, with completion after batch/iterator/snapshot
cleanup even on an error outcome. Those drains are part of its cost; original
errors remain observable. Arbitrary physical deletes can retain masks until
handoff. Persistent value-log reclamation still requires the original reachability
and physical-resource owners; generation retirement does not authorize deletion.

Finite `COWMemtableLimits` govern generations, sources, views, concrete resource
identities and actual allocation capacities. An all-zero bundle selects finite
defaults; a partially specified or inconsistent bundle refuses. Refusal never
revokes an old view. Snapshot/iterator closure permits retained ownership to
drain. A public snapshot acquisition can fail under capacity/closed admission;
callers must check its returned handle.

DB Close denies new COW reads and waits for admitted reads before storage
teardown. Snapshot/iterator Close remains safe after DB Close, but subsequent
storage reads return a closed error. `GetManyView` callbacks run outside
read/writer/publication locks with admitted temporary value ownership; empty
input still observes closed-handle checks. Store floor admission remains required;
qualified COW groups, reads and managed-history pruning use the capture protocol
above. External timestamps remain explicit opt-in history; ordinary transactions
use complete engine views and do not acquire application timestamp semantics.

### 2.6 Target versioned entry reads

Target versioned entry APIs return the visible value together with an
`EntryRevision` suitable for cache validation and stale-read detection.

- `EntryRevision` is a monotonic token for a live raw-KV key. It advances when
  that key is overwritten or deleted and reinserted. Revision `0` is reserved
  for legacy/no-revision entries and must not be assigned to new raw mutations
  once versioned reads are advertised.
- `EntryRevision` is assigned from one persisted raw-KV revision domain for the
  directory. The active write authority may derive the mutation revision from the
  ordering source that makes the mutation visible: command-WAL LSN for
  command-WAL raw writes and replay, backend commit sequence for backend-only
  WAL-off raw writes, cached mutation sequence for cached WAL-off writes, and
  future Raft apply identity for consensus-applied raw writes. Those authorities
  are valid only when their allocator is seeded above the durable
  `MaxEntryRevision`/revision floor selected with the current roots, or when the
  accepted command carries an explicit effective mutation revision from that same
  domain. Cached mutation sequence is allocated before the memtable entry
  becomes visible and is later carried into backend publication. The revision is
  stored with the entry rather than recomputed by readers.
- Opening, replaying, restoring, or changing write profiles must not allow a
  later overwrite of a live key to receive a lower revision than an earlier
  visible value. If the implementation cannot prove the active authority is
  seeded above the persisted revision domain, versioned mutation support must
  fail closed before visibility.
- A snapshot reports the revision visible at the time that snapshot was
  acquired. Later writes do not mutate the revision observed through an older
  snapshot.
- Missing/tombstoned keys report the same not-found behavior as the matching
  existing point-read API and do not invent a live revision.
- Public safe-copy APIs return caller-owned key/value bytes. View APIs may
  return callback-scoped or iterator-scoped views, but revision metadata must
  not change the existing lifetime rules.
- Cached mode must include buffered memtable writes in versioned reads before
  the API is advertised as supported. Until then, public cached versioned reads
  must fail closed with a documented unsupported error rather than read only the
  backend root.
- Versioned reads must be a native read-path operation. Implementations must not
  require a second ordered-root lookup, a system-root sidecar lookup, or adapter
  private metadata storage to obtain the revision for the visible entry.

## 3. Write Contracts

### 3.1 Point ops

- `Set`, `Delete` are non-sync writes.
- `SetSync`, `DeleteSync` request sync durability boundary subject to durability mode.
- Point `Set`/`SetSync`/`Get`/`Has`/`Delete`/`DeleteSync`/`Update`/`UpdateSync` accept the empty key; nil point keys are canonicalized to the empty key.
- Point `Set`/`SetSync` and `Update`/`UpdateSync` set intents accept nil values and store them as zero-length values.
- `Update`, `UpdateSync` are single-key read-modify-write helpers. The callback
  receives the current value as a safe copy, or `nil` when the key is absent, and
  returns `Set`, `Delete`, or `Noop` intent through `UpdateResult`.
- Concurrent `Update`/`UpdateSync` calls for the same key on the same cached or
  backend `DB` handle are serialized around the read-modify-write sequence. This
  prevents lost updates for logical single-key mutations such as set-membership
  updates when competing writers use the update primitive.
- Point `Set`/`SetSync`/`Delete`/`DeleteSync` calls participate in the same
  single-key serialization on the same handle, but they remain unconditional
  writes. Batch writes and multi-key atomicity remain outside this contract.

### 3.2 Batches

- `NewBatch` accumulates operations.
- Batch `Set`, `Delete`, and `DeleteRange(start,end)` are applied in submission
  order as one atomic write unit.
- Batch point `Set`/`Delete` accept empty/nil point keys with the same point-key
  canonicalization as public raw KV point operations, and batch `Set` stores nil
  values as zero-length values.
- Batch `Replay` preserves empty keys and zero-length values.
- `DeleteRange` bounds are half-open `[start,end)`, with nil bounds unbounded.
  Empty concrete bounds remain concrete byte-string bounds; for example,
  `[nil, []byte{})` is empty because the end is exclusive and the empty key is
  the minimum key, while `[[]byte{}, end)` includes the empty key when `end` is
  greater than empty. Empty/reversed bounded ranges are no-ops.
- Cached batch `DeleteRange` uses a serialized materialization fallback and
  fails closed with `ErrBatchDeleteRangeTooLarge` if the bounded fallback cap is
  exceeded; the backend TreeDB path applies range deletes natively.
- `Write` follows the profile's ordinary ACK class: `command_wal_durable`
  covers a stable recoverable command-WAL prefix; `command_wal_relaxed` drains
  command-WAL buffers to the kernel and publishes without forcing fsync.
- `WriteSync` forces the profile's explicit durability boundary, including
  durable opt-up on a relaxed command-WAL profile. Neither command-WAL ACK
  class requires a per-call backend flush or checkpoint.

For WAL replay, commit-log batches are treated atomically at replay boundaries.

### 3.3 Target conditional raw-KV transactions

Target conditional transactions provide optimistic raw-KV commits with explicit
read/precondition validation.

- A transaction is created from a snapshot token that includes the commit
  sequence and root identity needed to validate its reads.
- `Get`, target versioned reads, and `Has` record point-read preconditions.
  Reading an absent key records an absent-key precondition.
- `Set` and `Delete` stage unconditional point mutations inside the
  transaction. Commit applies the staged mutations atomically only if all
  recorded preconditions still hold.
- If another committed write touches a key read by the transaction, commit
  returns `ErrConcurrentModification`. This includes overwrite, delete,
  absent-read insert, and insert/delete cycles that occur while the transaction
  is active.
- Disjoint concurrent transactions may both commit. The implementation may
  serialize the final root publish through the existing commit machinery, but it
  must not serialize the whole transaction body behind a coarse global
  transaction lock as the production design.
- Recent committed write fingerprints are retained only while active
  transactions can conflict with them. They are in-memory conflict-detection
  state, not persistent tombstones. The adaptive cache still advances its
  logical publication sequence when no conditional transaction is active,
  without copying those publications into conflict history. Transaction
  enrollment and opening snapshot capture exclude publication through the same
  write gate; an existing consumer keeps full bounded history (including ABA
  conflicts and expiry). Inactive writes do not reset the retained history or
  its coverage floor. COW uses its separate accepted-prefix journal.
- Range reads and `DeleteRange` must either participate in documented range
  guards or fail closed with a stable unsupported/conflict error. They must not
  silently under-detect conflicts.
- Command-WAL-backed transactions must append deterministic logical command
  frames before visibility. Recovery replay must produce the same value and
  revision contract as live apply by using the accepted command LSN as the
  mutation revision only when the command LSN stream is seeded above the durable
  raw-KV revision floor; otherwise the accepted command input must carry the
  effective mutation revision from the same persisted revision domain.

## 4. Range and Iterator Contracts

### 4.1 Ordering

- `Iterator(start, end)` yields ascending lexicographic keys.
- `ReverseIterator(start, end)` yields descending order over the same bound domain
  including qualified public COW snapshots and transaction overlays.

### 4.2 Bounds

- Range domain is half-open: `[start, end)`.
- `nil` start means unbounded lower bound.
- `nil` end means unbounded upper bound.
- Non-nil empty bounds are concrete empty byte-string bounds, not unbounded sentinels.
- If both bounds are non-nil and `start >= end`, iterator is immediately invalid.

### 4.3 Iterator lifetime

- Iterators are point-in-time views.
- `Key()`/`Value()` data is a read-only view valid only until the next
  `Next`, `Seek`, iterator `Close`, or owning snapshot `Close`.
- Callers must not retain or mutate `Key()`/`Value()` views across iterator movement.
- `KeyCopy`/`ValueCopy` provide caller-owned stable copies that may be retained after movement/close.
- Iterator must be closed.

### 4.4 Seek

- `Seek` never changes the iterator's original half-open `[start,end)` domain.
- On a forward iterator, `Seek(target)` selects the least visible key greater
  than or equal to `target`.
- On a reverse iterator, `Seek(target)` selects the greatest visible key less
  than or equal to `target`; a nil target selects the greatest key in the
  domain.
- Seeking before or after the domain clamps to the first eligible key or makes
  the iterator invalid, respectively. Tombstones and shadowed source versions
  are never exposed.

### 4.5 Cached-mode iterator semantics

When the cached layer is enabled:

- Iterators MUST include buffered memtable writes (queued + rotated mutable state) and be snapshot-isolated.
- Iterators merge multiple sorted sources: immutable memtables (newest first) + a backend snapshot.
- When the same key exists in multiple sources, the newest entry wins; tombstones suppress older versions of the key.
- `ReverseIterator` follows the same visibility rules but yields keys in descending order.

## 5. Snapshot Contracts

`db.DB.State()` is a shallow metadata observation. It does not retain the index
or the returned `ValueLogSet`, and copying that result creates no read lifetime.
Pointer-bearing reads, including `ValueReaderForState`, require the supplying
live Snapshot or an explicitly retained internal Set and index generation.
`Snapshot.State()` remains borrowed from that Snapshot's lifetime.

- Exported snapshot handles are single-use and MUST NOT be recycled: a closed
  alias stays closed after any later snapshot acquisition.
- Backend `DB.Get`, `GetAppend`, `GetVersioned`, and `GetVersionedAppend` use a
  private pooled one-shot guard. It runs the same coherent capture and release
  as an exported snapshot: publication/root-reuse locking, acquisition epochs,
  commit-sequence registration, value-log set and leaf-generation pins, and
  close/poison rejection all apply. Retry-on-missing-file reads release the first
  capture before refresh and recapture. Its pointer MUST NOT reach callers,
  callbacks, root readers, or iterators; only owned results or caller-buffer
  appends may escape. Release clears captured state, reader interfaces, and the
  tree pager and negative-filter reference before reuse. Public snapshots, batched callback reads, and
  iterators continue to acquire fresh exported handles.

- Snapshots are point-in-time readers and MUST be closed to release retention pressure.
- `Snapshot.Iterator` and `Snapshot.ReverseIterator` bind iterators to that
  snapshot's pinned view. Closing the snapshot immediately invalidates every
  outstanding bound iterator. After snapshot closure, iterator movement and
  seek are no-ops, accessors return no view, `Valid` is false, and `Error`
  returns `ErrClosed`; iterator `Close` remains idempotent. Physical snapshot
  reclamation is deferred until those invalidated iterators are closed, so a
  close racing `Next` or `Seek` cannot recycle their backing snapshot.
- Snapshot iterator creation racing snapshot closure either returns a fully
  registered iterator or fails with `ErrClosed`; it must not return an iterator
  backed by a recycled snapshot object.
- In cached mode, snapshots MUST include buffered memtable writes and MUST be snapshot-isolated (writes after snapshot acquisition are not visible through the snapshot).
- `Snapshot.Get` / `Snapshot.GetAppend` return `ErrKeyNotFound` for missing/tombstoned keys (unlike `DB.Get`, which returns `(nil, nil)` on miss).
- `Snapshot.Get` returns caller-owned bytes that remain valid after subsequent
  reads and snapshot closure. Present empty values return a non-nil empty slice.
  Cached `Get` shares the `GetAppend` visibility and published/backend append
  path, then detaches its result from pooled scratch. `GetAppend` is the
  recommended point-read API when callers can reuse their own destination;
  owned `Get` still allocates storage for positive results. Entry-only published
  readers and active range spans retain their existing entry lookup fallback.
  Diagnostic hit attribution follows `GetAppend`: with active range spans,
  published entries found by its cached lookup are counted as cached hits.
- Under the planned user-command WAL contract, collection scans and snapshots
  that can read pending collection-local state use a `CollectionReadView`. The
  view pins backend snapshot state, pending mutable/queued/publishing
  collection units, derived index views, and reachable external refs until the
  read closes.

## 6. Concurrency and Locking

The internal immutable memtable foundation has separate writer-private and
published read headers, owned immutable payloads and finite generation/view
admission. Old views survive replacement, physical deletion and budget Close.
Budget Close refuses fresh root Retain and external allocation leases. Caller
wrappers/scratch allocated before Prepare require an external lease first;
its full lifetime shares bounded in-flight admission and ends after cleanup.
Estimate/refusal and immutable lookup/seek allocate no key conversions in either
build. `treedb_safe` uses byte comparisons over rank search at O(log N * height),
preserving admission and ownership without unsafe byte/string borrowing.
Private cancellation has no visibility; resource callbacks run only after final
ownership release and outside publication/admission locks. The full internal
contract is [immutable memtable ownership](cow-memtable-ownership.md). This
foundation itself does not select a DB mode or change durability. The coherent
cached installer exposes its explicit mode under section 2.5.2 and
[COW cached publication](cow-cache-publication.md).

### 6.1 Process-level locking

- Read-write open acquires exclusive directory lock.
- Concurrent read-write opens on same DB directory are not allowed.

### 6.2 In-process concurrency

- Effective model is single-writer / multi-reader.
- Concurrent writers are serialized.
- Readers can run concurrently with writer via snapshot semantics.

## 7. Durability Contract Summary

Durability mode controls guarantees for sync calls:

- `DurabilityDurable`:
  - `*Sync` methods use fsync durability boundaries.
- `DurabilityWALOnRelaxed`:
  - In legacy/raw compatibility mode, WAL remains on, but `*Sync` is relaxed
    (no fsync boundary). In the current command-WAL relaxed profile, ordinary
    command frames remain relaxed while explicit sync APIs opt up to a durable
    V2 prefix.
- `DurabilityWALOffRelaxed`:
  - Production `no_wal_fast` supports authoritative data with volatile ordinary
    acknowledgement and durable explicit sync/checkpoint/clean-close boundaries.

Detailed semantics are in `TreeDB/docs/spec/write-path-and-durability.md`.

Collection APIs currently have a separate write-domain durability boundary:
acknowledged writes that remain in mutable, queued, or publishing
collection-local state are visible in-process but not durable-at-ack. That
current behavior is owned by `collections-write-domain.md`. The active target
for WAL-on durable-at-ack collection behavior is the user-command WAL contract
in `user-command-wal.md`; the older collection root-delta WAL plan is historical
context only.

### 7.1 Collection Write Acknowledgement Contract

Terms:

- `visible`: observable by collection reads, scans, secondary-index lookups,
  unique-index checks, update planners, delete planners, schema/index barriers,
  or pending-state merges in the serving process.
- `recoverable`: after process crash and read-write reopen, TreeDB can make the
  write visible without relying on pre-crash memory.
- `published`: root descriptors for the collection state have been committed to
  backend roots.
- `applied`: the backend durability boundary includes the published roots,
  required value-log/leaf-log/external-ref reachability, and `AppliedLSN` for
  the command LSN prefix.
- `fsynced`: the selected durable-mode fsync boundary has completed. Non-sync
  collection APIs do not imply fsync.

Current collection data mutators:

| Method | Current shipped contract |
|---|---|
| `Collection.Insert` / `InsertBatch` | Successful return means process-local visibility according to the path that executed it. Crash recovery is promised only after `Flush`, `FlushAll`, `Checkpoint`, `Close`, or a synchronous publish path covers the mutation. |
| `Collection.PrepareInsertBatchOwned` / `Collection.CommitPreparedInsertBatch` / `PreparedInsertBatch.Commit` | Preparation owns complete caller ID/document backings but has no visibility, LSN, asset, or durable acknowledgment. Supported on no-index semantic-stream typed-storage, hybrid HTAP (`ColumnRetainedPayloadFull` + `JSON`, configured via `NewProjectedColumnSidecarConfig`), and pure row-store (`json`, `template-v1`, `bson`) collections; `ConfigureRowGroupValueLog` applies `ForcePointers` and `PointerThreshold = 1` (grouped value-log row micro-blocks with pointer-only leaves) to the caller-provided `ValueLogOptions` generally, not only for prepared-insert collections. The caller keeps inputs unchanged until commit or abandon. `ErrPreparedInsertResourceLimit` is a fail-closed size, structural, or admission-precondition rejection (including pending buffered collection writes, which require draining buffered writes and preparing again rather than shrinking the batch); unsupported configurations return the distinct `ErrPreparedInsertIneligible`. `Commit` / `CommitPreparedInsertBatch` consumes the object once and verifies schema continuity (semantic-stream commits delegate through `insertBatchWithCommandWALIntentSchemaLocked`, while hybrid HTAP and row-store commits use their own ordered publish-and-retry path `prepRowRetryCommit` with the same command-WAL publication and acknowledgment guarantees); `Abandon` releases only private memory. The on-disk format, replay, and GC authority are unchanged. |
| `Collection.Update` / `UpdateBatch` | Successful return is process-local visibility until a public persistence boundary. Callback code is not durable replay input. |
| `Collection.Delete` / `DeleteBatch` | Successful return is process-local visibility until a public persistence boundary. |

Target user-command WAL mutators:

| Method family | Target command-WAL durable-at-ack contract | Benchmark/compatibility WAL-off relaxed contract |
|---|---|---|
| Insert by explicit ID | `CollectionInsertBatchByID` is one command frame with one LSN and all-or-nothing replay. Success/visibility waits for recoverable WAL plus normal-executor apply; checkpoint/cleanup later publishes roots plus `AppliedLSN`. | Process-local visibility until an explicit persistence boundary covers the batch. |
| Delete by explicit ID | `CollectionDeleteBatchByID` is one command frame with one LSN and all-or-nothing replay. Secondary-index deletes and tombstones are derived by the normal executor; checkpoint/cleanup later publishes roots plus `AppliedLSN`. | Process-local visibility until an explicit persistence boundary. |
| Declarative update by explicit ID | `CollectionUpdateByIDOps` logs canonical operators over resolved literal values. Resolver helpers run before WAL append and are never invoked during recovery. | Process-local visibility until an explicit persistence boundary. |
| Callback update by explicit ID | Callback identity is discarded before WAL append; the WAL logs final accepted replacements/no-ops or another stable replayable result. No Go callback is replayed. | Process-local visibility until an explicit persistence boundary. |
| Query-wide update/delete | Command-WAL durable-at-ack modes reject until a future command kind defines deterministic target ordering, preconditions, and result assertions. | May remain allowed only under benchmark/compatibility durability profiles that make no durable-at-ack claim. |

A target WAL-supported command may not return success or become owner-visible
from the WAL frame alone. V1 has no durable pending overlay: success/visibility
requires a recoverable command frame plus normal-executor apply. Checkpoint,
flush, close, synced ack, and recovery boundaries later publish roots, required
reachability metadata, and `AppliedLSN` in one backend durability boundary before
WAL cleanup. Unsupported command kinds must fail before staging, uniqueness
reservation, visible mutation, or external ref protection that would require
recovery.

Batch mutators are all-or-nothing at the command boundary. An ordinary
pre-commit error means no item from that batch became visible or recoverable. A
post-recoverable-frame failure must be reported as commit-ambiguous or
recovery-required for the whole command. Oversized WAL-on batches must be
rejected before LSN assignment unless the caller explicitly submits smaller
independent batches; implicit atomic splitting requires a future `CommandGroup`
protocol.

Collection catalog reads:

`CollectionManager.ListCollections` and `ListCollectionsBounded` return metadata
in collection-name order. Native managers read one complete captured logical
catalog, including pending collection creation and index DDL, and return owned
metadata copies. A positive native limit bounds the captured names inspected and
copied; the immutable directory's exact count determines truncation without
scanning additional schemas. Zero and negative limits are unbounded. The legacy
physical-catalog route retains its existing inspection budget, including deleted
entries. A native cut without an engine first uses the existing complete physical
catalog import; the listing limit does not bound that bootstrap construction.
Listing assigns no command identity or logical publication.

Collection metadata mutators:

`Collection.UpdateTypedMetadataByID` changes explicit existing IDs only, skipping
missing IDs and rejecting duplicates. It accepts non-overlapping `meta.*` paths,
requires non-null strings for declared scalar columns, and rejects content,
vector, text-indexed metadata and chunk-linkage changes. `expectedGeneration` is
the schema/index generation, not a document revision. Matched and modified counts
are separate; an unchanged admitted request creates no own WAL/publication. The
metadata batch is atomic with its scalar-index deltas. It retains canonical
content/vector authority without serializing or re-admitting unchanged vectors;
pinned readers see their original metadata and data. HTTP/native/Python use the
same operation without a vector parameter or automatic retry after ambiguous
commit. See the normalized-vector and storage-format contracts for cold reads
and fold costs.

| Method | Contract |
|---|---|
| `CollectionManager.CreateCollection` | WAL-off behavior publishes the catalog entry under the selected non-sync durability mode. Command-WAL behavior uses a `CatalogCreateCollection` frame and publishes the catalog root plus `AppliedCommandLSN` in one backend tuple. Retrying creation with identical metadata is idempotent; retrying with incompatible metadata fails without changing the existing collection. |
| `Collection.CreateIndex` and index-drop methods | These methods establish an index/schema barrier. They drain collection writes admitted before the barrier before taking the backfill/planning snapshot, or target a `CatalogMutation` command frame that carries descriptor changes atomically. A unique-index conflict is an ordinary pre-commit error and must not expose partial schema/index state. |

Barrier methods:

| Method | Contract |
|---|---|
| `Collection.Flush` | Publishes all pending collection write-domain state for that collection admitted before the flush cut and waits for in-flight async indexed publishing for that collection. It does not imply fsync unless composed with a sync/checkpoint boundary that requires fsync. Under command WAL, it may also serve as a publish boundary for commands admitted before the cut only if it advances `AppliedLSN` atomically with the roots. |
| `CollectionManager.FlushAll` | Applies the `Flush` contract to every collection write domain known to the manager at the flush cut. Future backend-owned command WAL services must use a global domain registry when the contract needs to cover all collection handles, not only one manager instance. |
| `DB.Checkpoint` | In WAL-free mode, drains acknowledged local writes and dirty native vector state from registered collection managers before sealing a backend root. Command WAL cleanup boundary: successful return may report clean only when every pre-cut command frame required for recovery is covered by durable roots plus `AppliedLSN`, and when cleanup metadata for omitted WAL ranges is durable. If publication/`AppliedLSN`/checkpoint coverage cannot be completed, `Checkpoint` must return an error unless a future result type explicitly exposes nonzero command WAL debt. |
| Document service `OptimizeIndex` after deferred inserts | Drains collection work, crosses `DB.Checkpoint`, then performs any debt-qualified vacuum and publishes query-ready vector assets. Once the checkpoint succeeds, accepted documents survive process crash even if later optimization fails; only a successful Optimize response promises a clean query-ready vector generation. |
| `DB.Close` | Establishes a close admission cut. Every collection write racing with the cut either fails before visible install with `ErrClosed` or is included in the close drain. If `Close` returns `nil`, every included successful collection mutation is visible after read-write reopen. Physical cleanup may remain a safe leak, but WAL/external refs needed for recovery must not be removed. |

Public durability errors:

- `ErrDurabilityUnavailable`: a requested durability boundary cannot be
  satisfied before a complete command frame becomes recoverable.
- `CommitAmbiguousError` / `ErrCommitAmbiguous`: the mutation may already be
  recoverable or committed. Callers must not blindly retry non-idempotent
  operations.
- `ErrRecoveryRequired`: read-only open found complete command WAL with
  `LSN > AppliedLSN` that requires mutating recovery before collection APIs can
  be served.

Retry guidance:

- TreeDB does not provide exactly-once mutation semantics without a durable
  idempotency key.
- After timeout, disconnect, or commit-ambiguous error, duplicate document ID or
  unique-index conflict can mean the prior attempt committed.
- Updates are safe to retry only when the update operation is idempotent,
  guarded by a version/compare predicate, or protected by a durable idempotency
  key.

Mongo gateway:

- Standalone absent/default, `{w: 1}`, `j: false`, and `wtimeout: 0`
  acknowledgements use the ordinary boundary of the configured durability
  profile. In particular, `command_wal_relaxed` and `no_wal_fast` do not gain a
  stronger promise from an ordinary acknowledgement.
- A successful standalone `j: true` acknowledgement on an active native durable
  fixed-format owner can reuse the assigned command's WAL completion for an
  eligible singleton BSON INSERT or changed exact-ID structured UPDATE. The
  original owner must verify assignment, a successful physical wait, and checked
  producer cleanup. Each qualifying coalesced member receives that completion
  for its own effect. A selected failure is terminal and reports the original
  error with any proved installed-mutation count.
- Uncovered requests use `CollectionManager.SyncForStandaloneWriteConcern`.
  The active native command-WAL durable owner with a fixed-format writer forces
  completion of the captured journal prefix and persistent dependencies before
  acknowledgement. Other native owners use the complete captured-prefix
  checkpoint, including relaxed ext4-stream where the applied root must cover
  the acknowledged prefix. A legacy manager first
  drains collection publishing, then completes `SyncCommandWALAppliedPrefix`
  when command WAL is enabled or `DB.Checkpoint` when it is disabled. The legacy
  command-WAL boundary syncs a relaxed suffix and publishes its durable-prefix
  barrier as a root-neutral contiguous applied command; an already-durable
  prefix is reused without another barrier or file sync. Because existing
  multi-item and DDL handlers can return a command
  error after a partial mutation, an uncovered `j: true` request closes this
  boundary even when the handler response is `ok: 0`. The original command
  error is preserved. This is a local crash/reopen boundary only; it does not
  imply replica commit, retryability, transactions, or a stronger read concern.
- Unsupported or malformed standalone concerns reject before mutation. A
  post-mutation failure to close the requested sync boundary reports an
  explicit uncertain `writeConcernError`; clients must apply the ambiguous
  retry guidance above.
- Standalone OP_MSG writes with `moreToCome` reject before dispatch with no
  response and no mutation, including crafted absent/default or `{w: 1}`
  commands as well as the normal `{w: 0}` shape. The connection remains usable.
- Ordered update/delete commands must document whether earlier items can remain
  applied after a later item error. If partial ordered semantics are intentional,
  responses must report the applied prefix; otherwise validation must complete
  before applying any item.
- Gateway collection auto-create and `createIndexes` inherit the collection
  metadata mutator contracts above.

## 8. Read-only Open Contract

When opened read-only:

- write operations must fail,
- no mutating recovery steps run,
- no background maintenance mutates on-disk state.
- if complete command WAL frames exist with `LSN > AppliedLSN`, read-only open
  must fail with `ErrRecoveryRequired` unless an explicit stale read-only mode is
  selected.
- stale read-only mode, if added, must be explicitly named stale, must report
  command WAL debt, and must be rejected by backup and offline maintenance entry
  points.

## 9. Collections Native Fast Path

Collections runtime code uses the native ordered-root publish path as the
default execution path. The historical oracle branch is an external comparison
artifact only; it is not a runtime selector or dependency in the collections
package.

Collection root physical policy is explicit per root:

- document/data roots are the production-mainline roots and benchmark defaults
  prioritize value-log-backed outer leaves,
- collection index-state roots follow the collection data-root policy,
- secondary index roots support both pager-backed fast mode and value-log-backed
  compressed mode,
- benchmark artifacts must label the storage-policy cell being measured.

Secondary indexes are typed. Every index definition must declare one of
`string`, `bool`, `int64`, or `double`; missing or unknown value types are
schema errors. Ordered secondary keys store the typed value component followed by
the document ID, so old untyped secondary-index metadata and key layouts are
intentionally incompatible with this format.

Native collection writes must publish primary, index-state, secondary, and root
descriptor updates through grouped ordered-root publish primitives. They must not
route the steady-state runtime path through oracle selectors, detached replay,
overlay state, or other translation-only hooks.

Indexed collection writes use collection-local write memtables by default.
Pending indexed writes are visible through the owning collection manager before
they are published to persisted roots. Primary reads, secondary index lookups,
unique checks, and update/delete planning must merge write-domain state with
explicit newest-to-oldest precedence: current mutable runs, queued immutable
flush units, in-flight async publishing units, then persisted roots.

`BufferedIndexedAsyncFlush` is enabled by default for indexed schemas. It is a
throughput feature, not a durable-at-ack mutation log. The current contract is
durability-boundary durable: callers may treat `Collection.Flush`,
`CollectionManager.FlushAll`, or backend `DB.Close` as collection write-domain
durability boundaries when those operations return successfully. Foreground or
background threshold publish may also move a subset of staged writes into
persisted roots, but completing such a publish must not be described as a
per-update durability guarantee for earlier acknowledgements. Acknowledged writes
that remain only in mutable, queued, or publishing write-domain state must not be
advertised as crash-durable.

Operations that need persisted roots as planning input, including schema/index
changes, must drain pending indexed write-domain state and wait for in-flight
async publish units before taking their planning snapshot.

Under the planned user-command WAL contract, command-WAL collection visibility
implies recoverability. No read, uniqueness check, update/delete planner, or
pending merge may observe a mutation before its typed command WAL frame is
committed/recoverable.

Detailed indexed collection write-domain semantics are in
`TreeDB/docs/spec/collections-write-domain.md`.

### Split-source insert first checkpoint

The authenticated fixed-peer insert-only split checkpoint binds an exact
canonical source operation to one distinct mutable ANN target. A successful
response proves durable source publication, target graph receipt and source
intent retirement, and returns an owned bounded visibility token. Strict
search carrying that token requires fresh current-DB/ACTIVE and real target
receipt quorum/applied fences before search and final response; unsupported
generic/fast/pinned paths refuse the token. Ambiguous completion preserves the
durable pending intent for retry rather than reporting an unproved success.
This fixed identity accepts one pending and at most 64 completed operations,
with no completed-outcome eviction. This is a bounded checkpoint, not general
indefinite write capacity. See [the split insert contract](vector-partition-split-source-insert-v1.md).

### Mixed colocated qualification diagnostics

Optional version1 `ColocatedAudit` on existing fixed-peer diagnostics is bounded
to 6..63 declared original outcomes and their final known IDs, with an optional
complete current source-vector `Population` expectation (524288 encoded plan
bytes). An outcome attachment requires exactly the declared current retained
outcome count and every original witness; a subset ledger cannot pass. A population-only
initial attachment requires empty outcome/final ledgers, zero highest new commit
and a positive applied floor; partial ledgers cannot downgrade. Its
current-FSM/ACTIVE/root/applied/physical-WAL/summary fences and prepared-owner
source/live proof are mandatory; stale or torn evidence is refused. Ordinary
serving/ordinary diagnostics and mutation formats are unchanged. The optional
population observation hashes every current primary/overlay ID and raw FP32
vector against independently retained full-oracle rows/count/digest; it proves
source vectors only, not full-document or reverse live-graph equality or a
distributed quiescence mechanism. All four RF4 voters must remain
live through audit acquisition; root owns stop/join/catchup and clean shutdown
verification. The mixed-window README and schema specify retained attempts,
causal prefixes, original retries, observation limits and failure consumption.
The [runtime specification](fixed-peer-tcp-runtime-v1.md) defines the supported
bounded projection, exact encoding, mandatory limits, source-record accounting,
and untimed admitted-scan cost. Qualification remains owned by #4250.

## V6 joint vacuum lifetime and failure boundary

Successful vacuum publishes one new visible commit while preserving the
independent older slot, revisions and command-WAL frontier. Both current roots
and their finite parent closures retain exact persistent ValuePtr dependencies.
Normal old Snapshots may survive replacement; independent physical cuts refuse
cutover with `ErrResourcePinned`. Cut export retains actual physical handles and
copied slot images through reuse and DB Close, without adding a normal Snapshot
read guarantee after owning DB Close.

Before COMMIT, failure may dispose only unpublished replacement custody. Once
decision creation may have persisted bytes, errors retain the exact pair,
root/dependency owners and remaining names, poisoning subsequent mutation with
`ErrRecoveryRequired`. Valid synced COMMIT is irrevocable. Its identity-bound
rollforward runs under LOCK before legacy cleanup; malformed markers refuse
without cleanup. Namespace rebind and synced decision deletion precede writer
admission. Ordinary relaxed and command-WAL ACK promises remain unchanged.

### Public raw COW transactions

The qualified public COW implementation follows [raw-cow-transactions.md](raw-cow-transactions.md):
one opening view, staged point effects and forward/reverse predicates, latest-root
R-union-W validation, bounded history with ErrTxnTooOld, and named open-iterator
mutation rejection. This implemented capability is separate from the legacy
conditional target text above and from managed external timestamps.

## Explicit external recovery owner

`OpenExternalRecovery` requires a durable external command/decision authority and
Apply-scoped mutation; Checkpoint requires the application semantic barrier.
Ordinary public Open and maintenance backend opens refuse the owner marker and
share fresh initialization ownership. See [external recovery](external-recovery.md)
for exact certificates, resource ownership and supported raw DATA capabilities.
This opt-in API does not redefine ordinary WriteSync.


External snapshot InstallCheckpoint requires explicit accepted-source authority,
receiver metadata, and a caller-owned full reader/queued-write drain. It replaces
the DB pointer after receiver CURRENT publication. A separate durable log must
persist accepted install intent before that publication and resolve it before
replay/health; see the
[transfer lifecycle contract](external-recovery.md#authorized-portable-snapshot-transfer).

## Borrowed row-store scans and field projection

`Collection.ScanBorrowedDocumentsFunc` and `Collection.ScanBorrowedDocumentsAfterFunc`
iterate live primary records in ID order with bounded limits without per-row
key/value cloning. `maxDocuments <= 0` and `fn == nil` return errors; early stop
(`fn` returning `(false, nil)`) returns `(false, nil)`, and `truncated == true`
is reported only when at least one additional live document exists beyond
`maxDocuments`. `BorrowedDocumentRecord.ID` and `BorrowedDocumentRecord.Document`
are borrowed views valid only until `fn` returns; callbacks must not mutate or
retain either slice and must not reenter `Collection`.

`Collection.NewRowFieldProjector` builds a single-goroutine-owned
`RowFieldProjector` that extracts dotted field paths directly from stored JSON,
`template-v1`, or BSON documents into caller-owned `[]ProjectedScalar` buffers.
`Extract` returns an error when `len(out) < len(paths)` or after `Close`.
`ProjectedScalar.Bytes` is a borrowed slice valid only until the next `Extract`
or `Close` call and while the input `doc` slice remains valid. On JSON
collections, `RowFieldProjectorOptions.RequiredRawJSONSubstrings` ignores empty
needles and fast-rejects a document (`matched == false`) only when a required
needle is absent and the raw JSON contains no backslash escape byte; on
`template-v1` and BSON collections the option is a no-op.

`Tree.PartitionKeyRanges` and `Snapshot.PartitionRootKeyRanges` partition a
half-open key interval `[start, end)` into at most `maxPartitions` contiguous,
non-empty `tree.KeyRange` slices by bounded BFS over internal routing pages
only (never reading outer-leaf / `leaf_vlog` pages). The union of returned
ranges covers every key in `[start, end)` exactly once, including keys sorting
strictly before the first separator `sep[0]`.

`Collection.ScanBorrowedDocumentsParallel` partitions a primary collection scan
over `[opts.StartID, opts.EndID)` across up to `opts.Workers` concurrent
goroutines (defaulting to `runtime.GOMAXPROCS(0)` when `opts.Workers <= 0`),
yielding live borrowed records through each worker's `next()` pull callback.
Borrowed `ID` and `Document` views remain valid only until the subsequent
`next()` call or `workerFn` return. Context cancellation or a worker error
cancels remaining partitions, and all worker goroutines and their iterators
exit before the shared snapshot closes. Collections using native JSON mode (`ProfileCommandWALDurable`) scan in
parallel on clean persisted cuts (no in-memory delta layers, no column
reconstruction, non-zero `baseRoot`, multiple partitions, and `Workers > 1`)
using pre-admitted per-worker native projection workspaces and value scratch
buffers. Native cuts with in-memory delta layers, column-reconstructed
documents, primary overlay roots, a single partition, or `Workers == 1` fall
back cleanly to a single worker (`workerID == 0`).

`RowFieldProjector.Clone` returns an independent single-goroutine projector
sharing the immutable path trie and, for `template-v1` collections, a
thread-safe shared template cache and reference-counted snapshot/native-read
lifetime while giving each worker its own zero-lock plan cache and scratch
buffers. Both the parent projector and every clone must be closed when
finished.

## First-class `CollectionEngine` presets, row-primary layout, projected column sidecars, and binary-row formats

`CollectionOptions.Engine` (`options.engine`) declares a collection's
first-class engine preset without changing the underlying `ColumnStoreConfig`
or engine storage format:

- `EngineDefault` (`""`, omitted): legacy backward-compatible metadata whose
  empty `DocumentFormat` defaults to `DocumentFormatJSON` and whose effective
  engine is inferred deterministically.
- `EngineDocument` (`"document"`) and `EngineRow` (`"row"`): row-primary
  collections (`PrimaryLayoutRow`). An omitted `DocumentFormat` defaults to
  `DocumentFormatTemplateV1` (explicit `"json"`, `"template-v1"`, and `"bson"`
  are preserved verbatim). Rejects `PrimaryLayoutColumnShredded` and enabled
  `ColumnStore` configurations with non-full `RetainedPayload`.
- `EngineColumn` (`"column"`): column-shredded analytical collection
  (`PrimaryLayoutColumnShredded`). Requires an enabled `ColumnStore` with
  non-full `RetainedPayload` (`"non-column"` or `"none"`), and rejects
  `PrimaryLayoutRow`, `ColumnSidecars`, and `RetainedPayload = "full"`.
- `EngineHybrid` (`"hybrid"`): row-primary HTAP collection (`PrimaryLayoutRow`)
  with projected typed column sidecars. An omitted `DocumentFormat` defaults to
  `DocumentFormatTemplateV1`. Requires `ColumnSidecars` or an enabled
  `ColumnStore` with `RetainedPayload = "full"`, and rejects
  `PrimaryLayoutColumnShredded`.
- `EngineVector` (`"vector"`): vector-oriented collection supporting either
  `PrimaryLayoutRow` (with or without projected `ColumnSidecars`) or
  `PrimaryLayoutColumnShredded` (with non-full `ColumnStore`), while rejecting
  internally conflicting layout/sidecar/typed-column combinations.

`ParseCollectionEngine` parses explicit engine names case-insensitively and
fails closed on empty strings, `"kv"`, and unknown names. Validated option
constructors (`NewDocumentCollectionOptions`, `NewRowCollectionOptions`,
`NewColumnCollectionOptions`, `NewHybridCollectionOptions`,
`NewVectorCollectionOptions`, and `CollectionOptionsForEngine`) build
canonical `CollectionOptions` for each preset. `CreateCollection` compares
`CollectionOptions.Engine` as part of schema equality so re-creating an
existing collection with a different explicit engine (for example
`EngineDocument` vs `EngineRow`) fails closed instead of succeeding as an
idempotent no-op. Unknown `options.engine` values fail closed before any
catalog or command-WAL write.

`InferCollectionEngine(meta)` and `StorageLayoutSummary.Engine` resolve the
effective engine with deterministic precedence:

1. Explicit `meta.Options.Engine` (normalized lowercase) when non-empty.
2. `PrimaryLayoutColumnShredded`: `EngineVector` if `len(meta.VectorIndexes) > 0`, else `EngineColumn`.
3. `HasColumnSidecars`: `EngineHybrid`.
4. `len(meta.VectorIndexes) > 0`: `EngineVector`.
5. Otherwise: `EngineDocument`.

`CollectionOptions.RowSchema` (`options.row_schema`) optionally declares an
immutable strict column schema on `EngineRow` and `EngineHybrid` collections
backed by `DocumentFormatTemplateV1`. Schema creation fails closed on empty
columns, duplicate/empty/dotted/NUL column names, unsupported `RowColumnType`
values, multiple primary keys, nullable primary keys, or incompatible engines
(`EngineDocument`, `EngineColumn`, `EngineVector`, `EngineDefault`).
`CreateCollection` compares `RowSchema` as part of schema equality so schema
mismatches fail closed.

Typed row APIs on `*Collection` (`InsertRowBatch`, `GetRow`, `PatchRow`) operate
directly on native slotted `TD1D` binary records (including 8-byte little-endian
`int64`/`uint64` and raw `bytes` kinds `13..15`); native scalar, string, raw
`bytes`, and `float32_vector` columns bypass JSON parsing, map allocation, and
base64 expansion across primary `TD1D` encoding and `BSONOrderedV2` index keys
(which use native binary tag `0x50`; only JSON materialization/export encodes
raw bytes as base64, while `RowColJSON` cells are decoded with `json.Decoder`
and encoded into `TD1D`):

- `InsertRowBatch(ids, rows)` validates all rows fail-closed before publishing
  through the standard collection index, sidecar, and Command-WAL path.
- `GetRow(id, dst)` decodes stored `TD1D` rows directly into caller-owned
  `[]RowValue`, returning `(dst[:0], false, nil)` when absent and copying byte
  slices so callers own the result safely after `GetRow` returns.
- `PatchRow(id, patches)` validates patched column names, types, and nullability
  fail-closed and delegates to slotted `TD1D` byte-splice patching
  (`UpdateTemplateV1Patch`), preserving secondary/unique index enforcement and
  Command-WAL durability.
- Generic `InsertBatch`, `UpdateTemplateV1Patch`, and `MutateDocument` writes on
  a `RowSchema` collection enforce the declared column names, nullability, and
  types fail-closed.

`CollectionOptions.PrimaryLayout` declares whether a collection stores full
primary documents in its primary B+Tree (`PrimaryLayoutRow = "row"`, the
default when unspecified) or stores declared columns primarily in shredded
typed column parts (`PrimaryLayoutColumnShredded = "column_shredded"`).

`CollectionOptions.ColumnSidecars` (`*ProjectedColumnSidecarsConfig`) attaches
projected typed column parts and aggregate metadata sidecars to a row-primary
collection without requiring callers to configure `ColumnStore` directly.
Metadata normalization validates that `PrimaryLayout` and `ColumnSidecars` do
not conflict with each other or with `ColumnStore` (rejecting
`PrimaryLayoutColumnShredded` with `ColumnSidecars` or with full retained
payload, and rejecting `PrimaryLayoutRow` with non-full retained payload), then
normalizes `ColumnSidecars` into the unified `ColumnStore` metadata with
`RetainedPayload = ColumnRetainedPayloadFull` and a `RetainedPayloadEncoding`
matching `DocumentFormat`:

- `DocumentFormatJSON` (default) -> `ColumnRetainedPayloadEncodingJSON` (`"json"`)
- `DocumentFormatTemplateV1` -> `ColumnRetainedPayloadEncodingTemplateV1` (`"template-v1"`)
- `DocumentFormatBSON` -> `ColumnRetainedPayloadEncodingBSON` (`"bson"`)

Explicit encoding mismatches on `ColumnRetainedPayloadFull` are rejected at
normalization time, while an empty `RetainedPayloadEncoding` defaults from
`DocumentFormat`. `Collection.StorageLayoutSummary()` reports the effective `Engine`,
`PrimaryLayout`, `DocumentFormat`, `HasColumnSidecars`, column and aggregate
counts, and retained-payload policy/encoding.

On row-primary collections with projected column sidecars across `json`,
`template-v1`, and `bson`:

- `Collection.Get(_id)` returns the full primary document directly (`JSON`,
  `TD1D`, or `BSON`) without column reconstruction.
- Secondary scalar `Indexes` coexist with `ColumnSidecars` on ordinary
  `InsertBatch`, `Insert`, `Update`, `Delete`, and Command-WAL replay.
- `PrepareInsertBatchOwned` supports parallel ingestion for `json`,
  `template-v1` (accepting raw JSON inputs, rejecting unbound `TD1D` inputs,
  extracting declared columns and encoding slotted `TD1D` + template records in
  parallel), and `bson` (validating and extracting declared `Int64`/`String`
  dotted paths directly from `bson.Raw`), committing primary rows, template
  roots, and typed column parts atomically.

`Collection.PrepareQueryReadyColumnGeneration` selects
`min(runtime.GOMAXPROCS(0), 4)` workers when `options.MaxWorkers <= 0` and the
effective `options.MaxInFlightBytes` is at least `256 MiB`, and keeps `1` worker
below `256 MiB` so tight-budget callers preserve exact per-worker bounds. If an
auto-selected parallel build hits a per-worker bound error, preparation
retries once with `MaxWorkers = 1` using the full in-flight budget. Explicit
`options.MaxWorkers > 0` values do not auto-retry.

`Collection.EnsureQueryReadyColumnGeneration` caches a collection-managed
`QRBG` base plus optional bounded `QRDG` deltas keyed by the current
recovery-authoritative snapshot identity, appends incremental deltas for
post-base inserts and tombstones for `Update`/`Delete` mutations within delta
bounds (rebuilding when bounds are exceeded), protects active runners with
reference-counted snapshot lifetimes, and releases all prepared leases and
cache entries on `CollectionManager.Close` (or explicit
`Collection.CloseQueryReadyColumnGenerationCache`); if runners are still active when a cached generation is retired or closed, asset release is deferred until the last runner lease closes.
`Collection.RunColumnAnalyticalQuery` executes analytical queries across
insert-only, post-base insert, and mutated collections via aggregate metadata
(insert-only only), pinned query-ready `QRBG`/`QRDG` execution, or parallel
`ScanBorrowedDocumentsParallel` + `RowFieldProjector` fallback when full
retained document payloads are available.

- **Projected typed-column scan integrity and sorted doc-ID projection**:
  `Collection.ScanProjectedColumnsParallel` (including its mutation-visibility
  asset cache) defaults an omitted `ReadIntegrity` to
  `ColumnAssetReadIntegrityCachedVerify`, while
  `Collection.QueryColumnMetadataAggregates` and late-materialized top-N
  columnar scans use fixed `ColumnAssetReadIntegrityCachedVerify`. `CachedVerify`
  caches verified segment checksums across up to `65536` `(root, asset ref,
  file identity)` slots under a shared `sync.RWMutex` read lock and skips
  re-hashing unchanged segments whose file identity `(dev, ino, size, mtime)`
  matches a prior verification in the current process. Callers of
  `ScanProjectedColumnsParallel` requiring per-read re-hashing against silent
  in-place bit-rot can pass `ColumnAssetReadIntegrityVerify` explicitly. When
  `IncludeDocIDs` is set on sorted `typed_column_part` collections, insert-only
  manifests (`MutationParts == 0`) map physical document IDs into sorted part
  row order via `RowLocators` (`LocatePrimaryID`), while mutated sorted
  manifests remain fail-closed (`ErrColumnQueryPlanUnsupported`).
- **SQL cold wide-table QRBG dispatch policy**: `tryExecQueryReadySQL` and
  `tryStreamQueryReadySQL` skip on-the-fly cold `QRBG` preparation when a
  collection declares at least `12` distinct columns (`schema.columnCount >= 12`),
  unless a prepared query-ready generation is already cached or a matching
  `AutoAggregateMetadata` rollup applies (`!schema.hasMutations`). Skipped
  queries fall back transparently to the generic columnar SQL executor.
- **Order-by document-ID tie-breaking under `OmitRowID`**:
  `query.QueryOptions.OmitRowID` suppresses `Row.ID` in materialized results
  without altering `ORDER BY` tie-breaking unless callers (such as `TreeDB/sql`)
  also set `query.QueryOptions.SkipOrderByDocIDTieBreak`.


### Online incremental vector serving and L2 / InnerProduct metrics (#6057)

`column_graph` float32 vector indexes support `VectorMetricCosine`,
`VectorMetricL2`, and `VectorMetricInnerProduct`. Higher-is-better
`VectorIndexSearchResult.Score` semantics match `SearchVectorsExact`
(`VectorSearchResult.Distance`) and break exact ties deterministically by
`(Score desc, ID asc)`:

- `VectorMetricCosine`: `Score = dot(q, v) / (||q|| * ||v||)` (`Distance = 1 - Score`); zero-magnitude vectors are rejected.
- `VectorMetricL2`: `Score = -||q - v||^2` (`Distance = ||q - v||^2`); zero-magnitude vectors are valid.
- `VectorMetricInnerProduct`: `Score = dot(q, v)` (`Distance = -dot(q, v)`); zero-magnitude vectors are valid.

Fresh vector mutations (`Insert`, `InsertBatch`, `Update`, `UpdateBatch`,
`Delete`, `DeleteBatch`) across `json`, `template-v1`, and `bson` collections
are immediately searchable without an offline rebuild cycle:

- Per-index online state is published lock-free via an immutable snapshot
  (`baseGraphGeneration`, base-ordinal tombstone bitset, and bounded contiguous
  `float32` delta buffer defaulting to `DefaultOnlineVectorDeltaMaxVectors = 4096`,
  configurable via `VectorIndexDefinition.OnlineDeltaMaxVectors`).
- Queries before any base `column_graph` is built serve directly from the online
  delta buffer (`VectorIndexSearchPathOnlineDelta`).
- Queries with a healthy base `column_graph` and post-build mutations traverse
  the base HNSW graph while skipping tombstoned base ordinals on result admission
  (still expanding tombstoned nodes so graph connectivity never degrades), score
  all live delta vectors with SIMD batch scoring, and merge deterministically
  into top-K (`VectorIndexSearchPathOnlineHybridHNSW`).
- Reopen durability rehydrates online delta and tombstone state deterministically
  from persisted primary documents and any persisted base `column_graph` without
  introducing a new Command WAL record type.
- Explicit corruption or asset mismatch (`VectorIndexReasonColumnGraphCorrupt`,
  `VectorIndexReasonColumnGraphAssetMismatch`) remains strictly fail-closed and
  never falls back to the online delta buffer.
- `Collection.CompactVectorIndex(ctx, indexName)` rebuilds a fresh immutable
  `column_graph` + `hnsw_search_pack` generation (or compacts dead slots in the
  delta arena when physical typed-column assets are not enabled), carries forward
  concurrent writes, invalidates prepared search caches, and clears covered
  deltas and tombstones. Automatic background compaction triggers when live delta
  count reaches `OnlineDeltaMaxVectors` or base tombstone ratio reaches `20%`,
  with cancellation and wait-group draining on `CollectionManager.Close`.

## Unified Secondary Indexes, Covering Index-Only Scans, and Indexed Row Queries (#6056)

- **Format-agnostic ordered compound and multikey secondary indexes**: `IndexValueBSONOrderedV2` with 1..4 ascending/descending `Components` is supported uniformly across `json`, `template-v1`, and `bson` collections on `CreateIndex` (with online backfill), `Insert`, `InsertBatch`, `Update`, `UpdateBatch`, `Delete`, `DeleteBatch`, `FindByCompoundIndexRange` (via `Prefix` or `PrefixValues`), reopen, and Command WAL replay. Compound `MultiKey` indexes permit at most one array-valued component per document per index and fail closed before mutation if a document supplies arrays for more than one component; emitted keys are deterministically deduplicated.
- **Sparse and partial-filtered indexes**: `Sparse` skips indexing documents where any indexed component is missing or null. `PartialFilter` indexes only documents matching every declared condition; updates atomically remove prior entries when a document ceases to match and insert entries when it starts matching (including `UpdateBSONSet` updates touching filter-only fields).
- **TTL expiration**: `Collection.PurgeExpiredTTL(ctx, now, maxDeletes)` scans TTL indexes (`ExpireAfterSeconds != nil`) for entries with timestamp `<= now - ExpireAfterSeconds` and deletes matching documents atomically through the collection delete path (updating primary and all secondary/text/vector/projected roots). `CollectionManager.StartTTLSweeper(interval)` runs an optional periodic background sweeper stopped cleanly by `StopTTLSweeper()` and `CollectionManager.Close()`.
- **Zero-row-read covering index-only scans**: `Collection.RunCoveringIndexQuery(ctx, req)` executes `COUNT(*)`, `MIN`, `MAX`, `DISTINCT`, and ordered prefix `GROUP BY` (with `COUNT` and optional `MIN`/`MAX` on a trailing component) by decoding values directly from secondary B+Tree keys across base and overlay roots at a single MVCC snapshot without reading the primary B+Tree or value log (`Diagnostics.PrimaryDocsRead == 0`). It fails closed on `MultiKey` indexes for `COUNT`/`GROUP BY` and on `Sparse`/`PartialFilter` indexes unless `AllowPartialOrSparse` is set or `QueryPartialFilter` matches the index filter.
- **Multi-index intersection and pointer-sorted row projection**: `Collection.EvaluateIndexPredicate(ctx, pred)` evaluates a secondary-index predicate (`eq`, `in`, `range`, or compound prefix+range) into a sorted deduplicated `SortedDocIDSet` supporting `IntersectSortedDocIDSets` (AND) and `UnionSortedDocIDSets` (OR). `Collection.QueryRowsWithIndexes(ctx, req)` evaluates 1..N predicates and resolves winning primary entries at the same MVCC snapshot, sorting external `page.ValuePtr` reads by `(FileID, Offset)` for sequential grouped-frame value-log reads before projecting fields through `RowFieldProjector` with optional `ResidualFilter` and `Limit`.

### 3-route cost-based filtered ANN, filtered hybrid search, and gateway/wire index DDL (#6058)

- **3-route cost-based filtered ANN** (`Collection.SearchVectorIndexFiltered` /
  `VectorIndexSearchOptions.AllowedDocIDs`): given `M` eligible live indexed
  vectors out of `N` total live vectors at the query snapshot, selects one of
  three routes recorded in `VectorIndexSearchStats.FilteredRoute` (and
  `HybridSearchStats.VectorFilteredRoute`):
  1. `FilteredVectorRouteExactBitmap` (`"exact_bitmap"`): selected when `M == 0`
     (immediate empty return), `M <= 4096`, or `N <= 4096`. Scores only the `M`
     eligible vectors via SIMD exact batch kernels across base `hnsw_search_pack`
     rows (skipping tombstones) plus the online delta buffer (`ScoreDeltaFiltered`)
     with zero HNSW hops and 100% recall.
  2. `FilteredVectorRouteBitmapGatedHNSW` (`"bitmap_gated_hnsw"`): selected when
     `M > 4096` and selectivity `s = M/N <= 0.35`. Traverses HNSW expanding all
     neighbors to preserve small-world connectivity while gating top-K result-heap
     admission on `allowBitmap.Contains(ordinal) && !tombstoneBitmap.Contains(ordinal)`
     using scaled `efSearch' = min(4096, max(efSearch, ceil(max(efSearch, topK) / max(s, 0.02))))`,
     merged with eligible online delta vectors (and topped up if needed so top-K
     never starves).
  3. `FilteredVectorRouteOversampledPostFilter` (`"oversampled_post_filter"`):
     selected when `M > 4096` and `s > 0.35`. Searches with adaptive oversampled
     `ef = min(4096, max(efSearch, ceil(topK / s * 1.75)))`, post-filters against
     `allowBitmap`, merges eligible online delta vectors, and seamlessly tops up
     via Route 2 / Route 1 if surviving hits `< min(topK, M)`.
  All three routes support `cosine`, `l2`, and `inner_product` metrics across
  `json`, `template-v1`, and `bson` collections.
- **Vector-bearing filtered hybrid search**: `Collection.SearchHybrid`,
  `documentservice.Service.SearchDenseVector` (`route=ann`),
  `documentservice.Service.SearchHybrid`, and `nativewire.Client.DenseVectorSearch`
  execute ordinary filtered ANN and filtered BM25F + 3-route ANN hybrid queries
  over one shared scalar allow-set and RRF fusion with deterministic
  `(Score desc, ID asc)` ordering.
- **Online gateway & wire index DDL**:
  - `mongo_gateway` enables vector (`cosine`, `l2`, `inner_product`), text
    (`"text"` / `treedbIndexType: "text"` with `weights` and `storePositions`),
    and extended secondary index options (`sparse`, `partialFilterExpression`,
    `expireAfterSeconds`) on both JSON and BSON collections across
    `createIndexes`, `listIndexes`, and `dropIndexes` (`collation` and `hidden`
    remain fail-closed).
  - `nativewire` exposes `CreateVectorIndex`, `DropVectorIndex`,
    `CreateTextIndex`, and `DropTextIndex`, preserves extended `IndexDefinition`
    options (`Sparse`, `PartialFilter`, `ExpireAfterSeconds`) across wire
    metadata commands, bumps catalog version, and invalidates
    `documentService.InvalidatePreparedSearchCache` on every DDL mutation.

## Parallel Parquet Ingest (`Collection.IngestFiles` and SQL `COPY FROM '*.parquet'`) (#7051)

- **Format support & auto-detection**: `Collection.IngestFiles` accepts
  `IngestFilesFormatParquet` (`"parquet"`) and auto-detects `.parquet`
  (case-insensitive) under `IngestFilesFormatAuto`. Because Parquet files are
  self-contained compressed containers, `.parquet` inputs are never wrapped in a
  gzip reader and `.gz` suffixes are never stripped for `.parquet` detection.
- **Row-group parallel fan-out**: Parquet files fan out at the row-group level
  across up to `IngestFilesOptions.Workers` parallel workers (including across
  multiple row groups of a single `.parquet` file). Each input file shares one
  read-only `*parquet.File` / `*os.File` handle with atomic row-group
  reference counting so file close runs once; on full completion of a file's row
  groups, `FilesProcessed` is incremented once and `BytesRead` accounts the full
  file size (even when leaf projection reads a subset of chunks). Partial,
  failed, or skipped files do not increment `FilesProcessed` or `BytesRead`.
- **Dual direct ingest fast paths**:
  - For `RowSchema` collections (`ENGINE = row` and `ENGINE = hybrid`), Parquet
    scalar columns decode directly into `[]RowValue` without JSON serialization
    (raw `[]byte` directly into `RowColBytes`, numeric `LIST` directly into
    `RowColFloat32Vector`, and nested `GROUP`/`LIST`/`MAP` values JSON-encoded
    for `RowColJSON`/`RowColString`/`RowColBytes` targets), enforcing `NOT NULL`
    and type constraints and honoring `OnError` (`stop` vs `ignore`).
  - For document and typed-column collections (`ENGINE = column`, `TemplateV1`,
    and schemaless JSON), Parquet rows encode directly into reusable per-worker
    `[]byte` arenas and feed the lock-free `prepareIngestColumnBatch` /
    `PrepareInsertBatchOwned` pipeline when eligible (JSON document format,
    non-`TemplateV1`, RLS disabled), falling back cleanly to `TemplateV1`
    encoding or `InsertBatchContext` otherwise. All Parquet physical and logical
    types (`BOOLEAN`, `INT32`/`INT64`/`INT96`, `FLOAT`/`DOUBLE` with `NaN`/±`Inf`
    mapped to `null`, `STRING`/`JSON`/`UUID`/`DATE`/`TIMESTAMP`/`TIME`/`DECIMAL`,
    raw binary `BYTE_ARRAY`/`FIXED_LEN_BYTE_ARRAY`, `NULL`, and nested `GROUP`,
    `LIST`, and `MAP`) are supported. Explicit top-level `_id` columns are
    preserved when present and non-null.
- **Column projection & SQL `COPY FROM`**: `IngestFilesOptions.ParquetColumns`
  (kept separate from `TSVColumns`) projects only the named top-level or nested
  dotted columns from each Parquet row group so unprojected leaf column chunks
  are not read or decoded. SQL `COPY <table> [(col1, col2, ...)] FROM
  '<path_or_glob>' [WITH] [(FORMAT parquet, ON_ERROR stop|ignore, WORKERS N,
  BATCH_SIZE M)]` supports explicit `FORMAT parquet` and `.parquet`
  auto-detection across `ENGINE = row`, `ENGINE = hybrid`, and `ENGINE = column`
  tables, validates explicit column lists against `RowSchema` and declared
  typed-column schemas (mapping declared column names to nested source paths),
  and preserves the fail-closed `ErrCopyFromFileDisabled` and
  `ErrCopyFromPathDenied` gates.

