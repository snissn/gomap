# TreeDB Storage Format

This document defines TreeDB's durable on-disk formats and local frame formats.
The native client/server wire protocol is owned by
`TreeDB/docs/spec/native-wire-protocol.md`.

TreeDB is pre-alpha; format compatibility between versions is not guaranteed.
That disclaimer does not permit fail-open handling of acknowledged durable
writes. Once a directory advertises a required storage feature such as
`command_wal_v2`, unsupported binaries must fail closed instead of serving,
cleaning, compacting, or rewriting the directory. Typed-column image,
descriptor, manifest, and schema evolution follows the fail-closed policy in
`typed-column-schema-evolution.md`.

## DATA default and temporary explicit PRIMARY support

Ordinary new stores select the existing DATA B-tree and dual durable-meta slots in
`index.db`, including `no_wal_fast` and `cow_btree`. The physical seal uses the
existing `DurableRootRecordV1`, dependency closure and freelist generation. COW
cache visibility is separate from that durable authority. Pointer-backed values
remain persistent value-log dependencies.

The existing `IndexPrimaryDirectory=true` option temporarily retains its PRIMARY
constructor for explicit callers. An existing `index.db.primary` arena selects
its original recovery path even when the option is false, including read-only
opens and joint DATA/PRIMARY swap recovery. There is no in-place conversion
between DATA and PRIMARY: selecting PRIMARY on a nonempty DATA store still
requires a rebuild. Final PRIMARY refusal and removal follow consumer migration;
this intermediate delivery does not claim that retirement. Both representations
retain their original dependency, two-root and immediate-parent validation.

## All-level vector-partition router identity

The global all-level spherical router uses model format
`treedb_vector_partition_router_v3`, document-ID prefix `router/krt-hnsw-v3/`,
and `VKR1` record version 3. A logical domain container has no persisted
representative; its emitted bucket centroids are independent depth-zero roots.
Root-to-node entries persist node ID, population, subtree budget and true
leaf/internal kind. Centers remain in the native HNSW FP32 plane; records bind
their canonical model digest.

Partition manifest binary version 6 stores 16-byte representative mappings:
source ordinal (8 bytes), logical domain (4), represented node (4). Source
ordinal is provenance, not uniqueness. Membership records remain 12 bytes.
Every partition-local asset descriptor also carries an explicit graph
variant. READY-promotion payload version 4 uses the same representative mapping
and graph-variant-bearing asset frame. Old versions fail closed and require an
asset rebuild; there is no mixed-format migration path.
Generation publication, reader pins and reachable asset/value-log retention
are unchanged. See [the router contract](vector-partition-v1-contract.md).

## `cosine_normalized_f32_v1` vector asset

The pre-alpha format for the opt-in normalized cosine representation is
specified in
[`cosine-normalized-f32-v1.md`](cosine-normalized-f32-v1.md). Collection
metadata version 7 persists the representation selector. Older metadata
versions cannot declare it.

The format has one permanent row-major, graph-ordinal normalized FP32 base
asset. HNSW topology references its durable identity and does not contain a
second FP32 vector section. Scalar-u8 codes are separate derived state. Replay,
reopen, fold, and rebuild preserve admitted canonical bytes without
renormalizing. Older binaries must fail closed on the new format.

Column manifest generation is not a command LSN or an incarnation identifier.
Managed writes advance it; physical maintenance can preserve it. A replay
candidate below all compatible captured root generations can be excluded only
under the managed durable continuity contract in
`recoverable-root-set-maintenance-3681.md`. This changes no disk format and never
overrides exact root-reference or stable file-identity protection.

The canonical production profiles are `command_wal_durable`,
`command_wal_relaxed`, and `no_wal_fast`; `bench_unsafe` is benchmark/test only.
The resolved profile is immutable at open. Main DB `format.json` version 4
persists exactly one canonical `durability_profile`. Public reopen, native
backend open, and offline maintenance must select the same profile. Version 4
without a profile, an unknown profile, an older unbound main-DB manifest, or a
selected/persisted mismatch returns the pre-alpha rebuild-required error rather
than attempting a mixed-profile or mixed-version mode. The gate is not disabled
by `IgnoreFormatConfig`. Internal side-store and low-level test manifests may
remain unbound version 2/3 files; they cannot open a version-4 main DB without an
explicit matching profile.

## 1. Top-Level Storage Objects

A TreeDB deployment uses:

- `index.db` (paged B+Tree index and metadata),
- commit-log segments under `wal/commit-l*.log`; future user-command WAL
  frames extend this same segment family rather than creating a second WAL file
  class,
- value-log segments under `value_vlog/value-l*.log`,
- optional split outer-leaf value-log segments under `leaf_vlog/value-l*.log`
  when `IndexOuterLeavesInValueLog` is enabled,
- transient, crash-persistent value-log delete intents beside a segment as
  `.<segment-name>.delete-<volume-id>-<object-id>/<segment-name>`, where the
  fixed-width hexadecimal ids identify the exact physical object being
  deleted,
- typed asset manager segments under
  `column_assets/<namespace>/assets/segments/segment-*.tca` for production
  typed-storage physical assets (`column_assets` remains the compatibility
  directory name),
- R3a/Raft apply metadata logs `apply-progress-v1.log` and
  `apply-results-v1.log` under the per-group Raft `apply/` metadata directory,
- optional single-group Raft provider state under
  `raftcluster/nodes/<node-id>/groups/<group-id>/` with separate `log/`,
  `stable/`, `apply/`, `snapshots/`, and `peers/<peer-id>/` directories,
- persistent value-log dictionary and template-definition metadata and payloads
  stored directly inside `index.db` `SystemRootPageID` (`dict/bytes/<id>`,
  `dict/chunk/<id>/<idx>`, `template/def/<id>`, `template/chunk/<id>/<idx>`,
  `template/fp/<fp>`, or raw `dictID=0` `ValuePtr` records in
  `value_vlog/` lane `SystemValueLogLaneID`), committed either directly
  via `ApplySystemOps` or piggybacked atomically onto user-root commits via
  `StageSystemOps` (activating only after `index.db` sync whenever command-WAL
  durability is enabled),
- an advisory, rebuildable per-segment value-log RID watermark cache
  `vlog_rid_watermark.json` in the DB root directory (alongside `format.json`
  and `vlog_health.json`, never inside `value_vlog/`, `leaf_vlog/`, or `wal/`).

### Value-Log RID Watermark Cache (`vlog_rid_watermark.json`)

To avoid scanning every byte of every `value_vlog` and `leaf_vlog` segment on
clean reopen just to seed the RID allocators (`TreeDB/caching` `nextRID` and
`TreeDB/db` `CommandWAL` `replayInlineAppender`), both layers share the same
advisory JSON cache at `<db-root>/vlog_rid_watermark.json`, atomically persisted
via temp-file + `fsync` + rename at the end of `Checkpoint()` and clean
`Close()` (and pruned on `ValueLogGC` segment deletion). Because the file is
purely advisory and rebuildable, write failures are ignored and never fail
`Checkpoint()`, `Close()`, or `ValueLogGC()`.

Schema (`version: 1`):

```json
{
  "version": 1,
  "max_rid": 12345,
  "segments": {
    "1": {
      "rel_path": "value_vlog/value-l0-000001.log",
      "size": 67108864,
      "mtime_ns": 1796853209123456789,
      "max_rid": 12345
    }
  }
}
```

- `segments` is keyed by the decimal `uint32` encoded value-log `fileID`
  (`(lane, seq)`).
- Snapshot ordering: persistence stats all non-empty `value_vlog`/`leaf_vlog`
  segments *before* reading `nextRID`, guaranteeing that every record already
  reflected in a segment's `(size, mtime_ns)` had already reserved its RID from
  `nextRID` prior to the write.
- Validation and scan fallback on `Open()`: a segment reuses its cached
  `max_rid` without reading segment bytes only when `version == 1`,
  `seg.lane != SystemValueLogLaneID`, `entry.max_rid > 0`, and
  `(rel_path, size, mtime_ns)` matches the on-disk segment exactly. Any missing,
  corrupt, version-mismatched, modified, newly created, or system-lane
  (`SystemValueLogLaneID`, lane `254`, whose records may carry explicit or
  independent system-allocator RIDs) segment is scanned directly, and
  `maxExistingRID = max(cached_max, scanned_max)`.

### Vector-partition manifests (`vector_partitions/`)

`vector_partitions/` is a persistent, Raft-snapshot-included namespace for M1
vector-partition metadata; it is not a WAL or cache. VPM1 remains the canonical
generation-manifest payload, but it is not published as a mutable standalone
file. Local lifecycle authority is an immutable VCP1, VCP2, or VCP3 checkpoint plus a
digest-chained VLC1 delta tail under the exact hashed identity:

```text
sha256(collection)-sha256(index).lifecycle.checkpoint.<20-digit-epoch>.vlc
sha256(collection)-sha256(index).lifecycle.epoch.<20-digit-epoch>.delta.<20-digit-sequence>.vlc
```

The highest checkpoint epoch is the sole authority; corruption never falls
back to a lower epoch. BUILD creates a new checkpoint epoch. READY,
LOCAL_ACTIVATE, DEACTIVATE, DELETE_PREPARE, RECLAIM_PROGRESS, and
DELETE_COMPLETE append immutable deltas until the bounded tail is compacted
into another checkpoint. A checkpoint contains the identity, generation floor
and high water, durable activation high water, at most two live generation
states, active/retired generation, last sequence/digest, embedded canonical
VPM1 manifests, and any VPR1 reclaim debt. The generation floor records the
first accepted generation; ordinary successors must be contiguous. Owner-local
scoped BUILD can skip an unhosted generation, and VCP3 retains canonical skipped
ranges so absence inside the floor/high-water interval proves deletion only
when the ID was not skipped. The activation high water
records the newest generation that ever held local activation authority
independently of the live pointers, so deletion and reclaim cannot make an
older prepared generation eligible for reactivation. The checkpoint is capped
at 30 MiB, its current tail at 4 MiB, the identity namespace at 64 MiB and
4,096 entries. Counts and lengths are checked before allocation.

An optional immutable owner-local BUILD uses VLC1 operation 8 and stores a
canonical VLS1 scope beside the unchanged global VPM1. VLS1 binds the hosted
group, router-host flag, and exact SHA-256 manifest and placement commitments;
it does not itself authorize serving. When any live generation has a scope,
the checkpoint is VCP2 and adds one bounded scope field per generation. VCP3
adds up to 4,096 skipped-generation ranges and retains them after all scoped
generations are deleted. There is no in-place range compaction: after 4,096
non-contiguous scoped BUILDs, another gapped scoped BUILD fails. Retire the
local generations, stop the node, and rebuild its local partition state from
trusted source assets and current catalog authority before accepting more
gapped generations; restoring the same capped checkpoint does not reset it.
Unscoped checkpoints remain byte-identical VCP1. The scope derives local
asset and reclaim references from the global placement, and rejects a physical
segment shared across hosted and foreign owners. A router-only BUILD with no
local assets can complete deletion directly; nonempty scoped generations keep
the VPR1 prepare/progress/physical-reclaim sequence. Restore validates only
the scoped hosted assets, including their bytes and digests, while retaining
the unchanged global manifest identity. Catalog authority and source-holder
verification are separate prerequisites before a scoped node may serve.
Full-local store/prepared reads and local activation reject scoped generations;
the scoped prepared API is local byte evidence only.
The placement commitment uses `VPD1` followed by the big-endian partition
count and, in partition-ID order, each big-endian partition ID, group-byte
length, and group bytes. Scope validation recomputes it from the complete
global manifest; a caller-supplied digest is never accepted by syntax alone.
Owner-local Stage requires a fresh fenced catalog BUILD record with the same
immutable pair, source, definition, generation, and complete owner set both
before and after local-byte verification. It stores only local preparation,
not a serving pointer. If the catalog moves after publication, the local
generation remains unservable until a fresh authority check. New Stage is
refused once the catalog record reaches ACTIVE; ordinary V1 publication stays
full-local and unchanged.

Every file is installed no-replace from an exact synchronized anonymous handle,
then the parent namespace is synchronized and reopened. Exact-byte retries are
idempotent; conflicting immutable names, physical aliases, symlinks, malformed
names, gaps, cross-identity payloads, or invalid transitions fail closed.
Superseded epochs may remain as zero-length audit stubs in a live store, but
Raft export includes only the highest checkpoint and its contiguous current
tail. The archive always carries an explicit `db/vector_partitions` directory,
including when it is empty. Restore rejects a missing directory, any extra
audit epoch, or legacy mutable authority. It reads the namespace in bounded
batches, applies the 4,096-entry cap to all names, and verifies the ranges,
CRC32 values, and SHA-256 digests of every locally derived asset referenced by
a non-deleting manifest before replacing the target namespace. An unscoped
manifest still requires its complete asset set.

The default VPM1 uses big-endian magic `0x56504d31` and wire version `6`, bounded
length-prefixed fields and lists, one (exactly one) router-asset frame,
canonical ordering, and an integrity digest. Version 6 has this fixed,
untagged order:

1. magic and `uint32` version;
2. eight `uint32`-length-prefixed UTF-8 strings: format, state, collection,
   index name, index-definition digest, integrity digest, balance policy, and
   ready-set digest;
3. six `uint64` values: source generation, source checksum, source schema
   hash, source row count, partition generation, and router generation,
   followed by the `uint32` physical-pack count, `uint32` logical-domain
   count, and counted `(domain_id, pack_id)` `uint32` pairs;
4. exactly one router asset;
5. counted physical-pack placement, disjoint-membership, overlap-membership,
   representative-membership, and partition-asset lists, in that order.

The bounded fixed-layout prepare checkpoint adds wire schema `8` only when
`PrepareOrigin` is present. It is the schema-6 sequence above followed by the
actual committed Raft term (`uint64`), index (`uint64`), and canonical lowercase
SHA-256 command digest (`uint32` length plus UTF-8 bytes). All three are required,
nonzero or nonempty, and included in the canonical integrity digest. This
origin is supported only for one inline physical partition and at most 512
source rows. It authenticates reuse of a command-owned staged BUILD/READY
manifest; it is not applied progress or a substitute for a covered durable FSM
result. Existing nil-origin manifests retain schema 6 byte-for-byte, including
their integrity digest. Paged schema 7 cannot carry this origin.

The draft #4808 paged codec adds wire schema `7` under the same magic. Its
header is magic, `uint32(7)`, and a big-endian `uint32` payload byte length;
the remaining bytes are one canonical JSON `VectorPartitionManifestV1`
envelope with format `vector_partition_paged_manifest_v2` and non-nil
`PagedRootV2`. The entire record is capped at 64 KiB. Inline source identity,
row/pack/domain counts, balance policy and membership/layout/asset lists must
be empty or zero. Global BUILD source-map/snapshot-set/graph-profile identity
is separate from local physical projection. The root binds exact placement
SHA-256 digest (there is no separate placement epoch), canonical independent `SourceOwners`/`ANNOwners`
sets (at most 128 each), and explicitly local source-shard, source-row,
ANN-domain, physical-pack and membership counts. Memberships include overlap;
they are not the source-row count. Source-only and ANN-only projections use a
zero asset and zero counts for the absent directory side. There is one combined
projection per collection/index/generation for all locally hosted groups.

The two immutable directory assets and every physical descendant are local
durable dependencies. VDP2 pages have magic `VDP2`, big-endian payload length,
and canonical version-2 JSON; each page is at most 64 KiB with at most 128
records or child references and fewer than 16 levels. Children bind generation,
strictly ordered first/last keys, exact descendant record count, and ordinary
asset SHA-256/checksum references. Source leaves retain sealed shard snapshot
descriptors; metadata leaves retain explicit logical-domain declarations,
source-scoped membership identities with home/overlap kind and persisted graph
ordinal, and graph asset references. Each domain declares one logical pack and
exact member count; section chunks remain physical assets of that pack. Source
identity preserves owner, shard, snapshot
revision/digest, ordinal and document revision. This adds no semantic Merkle
authority: local opens stream the complete canonical owner descriptor sequence
against the owner aggregate committed in BUILD before exposing selected rows.

Stage, snapshots and GC walk the entire local physical closure; owner scope
never filters reclamation. Prefix selection is only an open optimization.
Root/page JSON keys/order/whitespace and nil empty-list representation must
match canonical re-encoding; mixed formats, unknown fields, truncated/trailing
records, wrong child ranges/counts and digest changes are refused.

The schema-7 integrity digest is SHA-256 of the canonical envelope JSON with
its `IntegrityDigest` empty. Its ready digest binds format, collection/index
identity, generation, complete paged root and router identity in declared
field order. The prepared local producer writes unpublished source and ANN intent pages,
verifies complete committed owner streams and every source reference before
graph work, builds one bounded domain at a time, and atomically stages the
combined local roots. The explicit V7 Vamana pack binding omits legacy physical
row references; ordinal provenance lives in the local metadata directory. A
pinned local domain open validates the ordinal permutation and exact document
identity before ordinal-only traversal can return source-scoped results.
Each sequential owner-verification, graph-build or domain-open traversal reuses
only its current verified source chunk. Misses retain full directory, completed
snapshot and chunk-proof validation; hits still check cancellation and exact
owner/shard/snapshot/row identity. The state belongs to the traversal, retains no
reader or independent lease, and never becomes a session-wide cache. Its bound
is 256 rows and 8 MiB encoded bytes plus decoded row/slice/origin overhead;
returned rows own their mutable slices. Public point reads remain uncached.
Legacy publication, distributed activation/search, router and reclaim APIs
continue to refuse schema 7. A decoded root or local Stage is not READY or
distributed activation evidence.

A local build allocates at most two fresh private asset segments: temporary
ANN intent and final reachable output. Each bounded append syncs and releases
its producer authority. Intent readers close and the exact temporary segment
is removed before Stage. Ordinary failed/canceled builds remove unpublished
segments by captured parent/child identity and exact frontier; unresolved
rollback or publication outcomes retain authority and block further publication
until recovery. An installed-root retry repeats the idempotent lifecycle sync
before returning success. Process-crash leftovers are canonical unreferenced
segments reclaimed by explicit existing column-asset GC after reopen; build does
not run a hidden global GC. Repeated process crashes require this maintenance
and are not an automatic bounded-disk retry guarantee. Generic maintenance still
materializes the transitive reference closure; bounded build/open and local
failure cleanup do not invoke that path.

Schema-6 encoding and hashes remain unchanged; its nil `PagedRootV2` JSON
field is omitted. Old binaries refuse schema 7 at their version check.

Each placement is a `uint32` physical pack ID plus a length-prefixed group ID.
Disjoint and overlap memberships are 12-byte source-ordinal/physical-pack
pairs. Each 16-byte representative mapping is a source vector ordinal,
logical-domain ID, and durable represented-node ID; source provenance may
repeat within a domain, while the node ID distinguishes retained hierarchy
nodes. Every physical pack belongs to exactly one nonempty domain, while a
domain may require one or more packs. Every asset
descriptor is a physical pack ID; length-prefixed logical ID,
SHA-256 checksum, optional membership digest, and graph variant; a `uint64` byte length; and
a `ColumnAssetRef` containing length-prefixed kind/namespace, `uint64`
generation/part ID, `uint32` file ID, `uint64` offset/length, and `uint32`
CRC, in that order. Version 3 added the membership-digest string between the
asset checksum and byte length; version 4 adds the domain-pack mapping, and
version 5 extends each representative mapping from 12 to 16 bytes with the
represented-node ID, and version 6 adds the graph-variant string to every asset
frame. Router assets use an empty variant; partition-local assets require a
recognized explicit variant.
Native partition graph assets require that SHA-256 digest; it binds the
generation, partition, ordered authoritative stable IDs, and home/overlap
membership kinds. There are no optional tagged fields and this pre-alpha
decoder accepts only version 6; older directories require rebuild rather than
migration.

Production partition-local `hnsw_search_pack_v1` assets use wire version 6.
Version 6 retains the version-2 176-byte header and required membership digest,
fixes compatibility fields `M=32` (Vamana `R=64`) and
`ef_construction=256` (Vamana `L=256`), and contains one flat native
connectivity-preserving Vamana layer plus embedded normalized FP32 vectors.
The deterministic reachability pass swaps existing native edges and cannot
increase any row's degree. Separate repair graphs, auxiliary CSR,
external-vector references, and search-time ordinal reseeding are forbidden.
Versions 1 through 3 and 5 are historical offline formats; version 4 remains
the non-partitioned topology-only column-graph format. Production partition
opens require the explicit version-6 connectivity-preserving Vamana graph
variant and fail closed otherwise.

Local source-V2 preparation uses search-pack wire version 7. It retains the
version-6 Vamana profile and the 176-byte header, but all three legacy base
identity fields are zero and the four physical row-reference sections are
absent. The required membership digest binds the declared logical domain pack
and canonical source-row identities, including home/overlap roles. Graph ordinal
provenance resides in the immutable local metadata directory. V1 readers refuse
version 7; a V2 decode requires the exact expected semantic membership digest.
This local preparation format does not enable distributed V2 activation/search.

The non-partitioned `column_graph` pack uses wire version 4 for
`cosine_normalized_f32_v1`. Version 4 is topology-only: it omits the normalized
vector section and carries a checksum-covered digest of the authoritative
`normalized_vectors` asset's rewrite-stable logical/content identity: kind,
namespace, generation, part, length, and checksum. Physical file and offset are
excluded so ordinary column-asset relocation does not invalidate the topology
pack. Open binds that reference to the selected typed-column FP32 section,
checks row count, dimensions, representation and digest, and then exposes the
borrowed slice. Empty bases use a fixed empty-owner digest and have no
normalized-vector row asset. Versions 1 through 3 retain the legacy
embedded-vector layouts.

`hnsw_search_pack_v1` wire versions `1` and `4` include a required persisted
`document_id_hash` section (section kind `13`, `alignment = 8`), increasing the
accepted section count for versions `1` and `4` by one (partition-local wire
versions `2`, `3`, `5`, `6`, and `7` do not carry this section). The section
stores an 8-byte-aligned little-endian `uint64` open-addressed linear-probing
hash table mapping document IDs to 0-based pack ordinals so filtered ANN can
resolve `SortedDocIDSet` allow-lists directly against mmap'd OS-page-cache
memory with zero Go-heap sidecar allocation:

- **Capacity:** `0` slots when `rows == 0`; otherwise the smallest power of 2
  `>= max(16, rows + rows/2 + rows/6 + 1)` (load factor `<= 60%`).
- **Hash function:** 64-bit FNV-1a (seeded with `offset64 ^ uint64(len(id))`,
  mixing 8-byte little-endian words then trailing bytes) followed by the
  Murmur3 `fmix64` finalizer (`h ^= h >> 33; h *= 0xff51afd7ed558ccd; h ^= h >> 33; h *= 0xc4ceb9fe1a85ec53; h ^= h >> 33`).
- **Slot encoding:** `0` denotes an empty slot. Each occupied slot stores
  `(uint64(uint32(h >> 32)) << 32) | uint64(ord + 1)` where `ord` is the
  0-based pack ordinal; probing starts at `h & (cap - 1)` and advances linearly
  modulo `cap`, verifying exact doc ID bytes against `document_id_offsets` and
  `document_id_bytes` whenever the 32-bit tag matches.
- **Validation (fail-closed on open/decode):** section alignment (`8`), byte
  length (`cap * 8`), element count (`cap`), and section CRC32 must match; when
  `rows > 0`, every non-zero slot must have `1 <= uint32(slot) <= rows` and at
  least one empty (`0`) slot must be present so probing is guaranteed to
  terminate. Existing v1/v4 packs without section kind `13` are rejected on
  decode and require rebuild (pre-alpha format).

`hnsw_search_pack_v1` header metric codes at offset 48 support three float32
vector metrics: `1` (`cosine_normalized_dot`, persisting unit-normalized FP32
vectors), `2` (`l2`, persisting raw unnormalized FP32 vectors scored by
negative squared L2 distance), and `3` (`inner_product`, persisting raw
unnormalized FP32 vectors scored by inner product). The
`cosine_normalized_f32_v1` representation remains restricted to metric `1`
(`cosine`). Derived quantized score planes (`scalar_u8`, `rabitq_1bit`,
`brq_1bit`) support `Cosine`, `InnerProduct`, and `L2`: quantized codes store
unit-direction representations while `inv_norm_by_ordinal` persists true
reciprocal L2 norms (`1 / ||v||`, with `0` as the zero-vector sentinel only for
non-cosine metrics `InnerProduct` and `L2`; `Cosine` rejects zero vectors and
its inverse-norm loader rejects `0`). For
`Cosine`, `quantized_only` performs zero norm reads; for `InnerProduct` and
`L2`, quantized scoring reads `inv_norm_by_ordinal` for norm decomposition
(`||q||*||v||*c_hat` and `-max(0, ||q||^2 + ||v||^2 - 2*||q||*||v||*c_hat)`).

For M3 bounded-overlap manifests, the canonical balance-policy grammar is
`m3_bounded_overlap_v1:capacity=<u64>,budget=<u64>,realized=<u64>,unspent=<u64>`
followed by the optional suffix `,build_identity=<64-lowercase-hex-sha256>`.
The optional build identity binds the fixture, source graph, assignment, overlap, and index
construction configuration without adding a sidecar; because `BalancePolicy`
is covered by the VPM1 integrity digest, editing or relabeling that identity
invalidates the manifest. Readers accept the historical form without the
suffix, but evidence paths that require an authoritative build identity reject
its absence. Noncanonical field order, additional fields, invalid digests,
zero capacity, or accounting other than `budget = realized + unspent` fail
closed. TreeDB is pre-alpha, so new M3 evidence directories may require
rebuilding when this identity is required.

VRP1 (the READY promotion payload, distinct from the VPR1 reclaim payload)
uses ASCII magic `VRP1`, big-endian wire version `4`, and this fixed,
untagged order:

1. magic, `uint32` version, and `uint64` generation;
2. the 32-byte building-manifest SHA-256 digest;
3. `uint64` router generation and the 32-byte ready-manifest SHA-256 digest;
4. the length-prefixed ready-set digest;
5. a counted, canonically ordered list of 16-byte source-ordinal,
   logical-domain-ID, represented-node-ID mappings;
6. an asset list containing exactly one router asset encoded with the VPM1
   asset frame; and
7. a final 32-byte SHA-256 digest over all preceding bytes.

The payload is capped at 16 MiB. Generation/router identity, digests, mapping
order and bounds, the single router asset, trailing bytes, and canonical
re-encoding are validated before the promotion is applied. Version 2 added the
representative mapping needed to reconstruct the ready manifest exactly;
version 3 adds its durable represented-node ID; version 4 adds the graph variant
to the router asset frame (which must be empty for that nonlocal asset).
Current pre-alpha readers reject older VRP1 versions; rebuild old DB
directories instead of migrating in place.

VPR1 is the bounded, versioned, checksummed reclaim payload that retains
original and rewritten asset debt until physical GC completes. Pre-alpha
binaries reject old `.vpm`, `.active`, `.retired`, `.inactive`, and `.deleting`
authority; there is no fallback or migration path.

### Catalog/meta Raft lifecycle snapshot

The catalog/meta Raft FSM snapshot is canonical JSON format version 1 with an
8 MiB outer limit. It stores `format`, `applied_index`, the canonical catalog
`record`, the exact `last_command`, and an optional base64-encoded
`vector_partition_lifecycle` byte payload. When the vector-partition lifecycle
feature is enabled, that inner payload is itself canonical JSON format version
1 containing ordered `records`, `mutation_fences`, and
`collection_mutation_barriers` arrays.

The lifecycle payload permits at most 4,096 generation records, 4,096
per-index mutation fences, and 4,096 collection barriers. Each collection
barrier retains at most 64 completed operation identities. These inner bounds
are enforced before the complete base64-expanded outer snapshot is checked
against the 8 MiB limit. Restore rejects unknown fields, duplicate identities,
noncanonical ordering or encoding, catalog-identity mismatches, multiple active
generations for an index or serving name, and malformed barriers or fences. A
pending per-index fence must have exactly one matching unconfirmed invalidated
generation record at the same mutation epoch and cannot coexist with an active
generation. The snapshot is installed all-or-nothing; invalid lifecycle state
never publishes the catalog record or applied index.

The pre-alpha lifecycle `ACTIVATE` command includes the generation's
`ready_set_digest`. Both standalone activation and atomic cutover require it
to match the prepared record, so their retained command digest binds the READY
set. Older ACTIVATE command bytes are not accepted by this build; rebuild old
test databases rather than migrating their Raft logs or snapshots.

The snapshot may also carry a base64-encoded `replica_replacements` payload:
canonical JSON containing at most 128 group-ordered replacement BEGIN commands,
each capped at 24 KiB, within the same 8 MiB outer bound. A BEGIN binds the fixed
configuration digest, current catalog epoch/digest, operation ID, group, old
member and preauthorized new node/address. Exact retries preserve the original
applied authority; altered, duplicated, omitted or foreign commands refuse.
This developmental profile retains one pending command per group and refuses
catalog mutation while it is pending. BEGIN changes no catalog membership or
placement and is not snapshot-installation, tail-readiness or promotion proof.
A replacement state may additionally contain one optional bounded
owner_qualification receipt. Existing states omit it and retain their canonical
bytes. Its dedicated replica-replacement-owner-qualification-v1 command installs
only this first receipt at the existing marked add-intent phase. The record binds
query/result/ReadySet SHA-256 digests, original read-proof issuer/term/index,
independent target Raft applied index and durable semantic-tail identity. The
result digest covers ordered partition IDs and ordered neighbor IDs/scores only;
operational counters, memory observations and timings are excluded. Empty neighbor
lists have one canonical encoding. No query vectors or neighbors are persisted. Snapshot entry accounting reserves
one additional catalog entry, and known successors cannot erase or alter it.
Cold restore retains historical evidence without creating serving authority;
trusted backup/raw in-process provenance cannot prove the historical execution.
This pre-alpha metadata extension has no migration scaffolding.

Lifecycle-bearing fixed-peer replacement stays closed except the explicitly
capped immutable ANN-only owner preparation described below.

An inline-source lifecycle identity may additionally carry an `immutable`
object with lowercase SHA-256 `manifest_digest` and `placement_digest` fields.
Both fields must be present together. The manifest digest identifies the full
source-validated vector-partition manifest; the placement digest identifies
the exact hosted-domain placement against catalog authority. The pair is part
of the lifecycle identity in commands, records, and snapshots: a second BUILD
for the same index and generation with different immutable digests is a
conflict, including during snapshot restore. Existing mutable inline
identities omit `immutable` and retain their previous canonical JSON bytes.
This pre-alpha metadata extension has no migration path; an older binary may
refuse a snapshot containing the new field. The committed pair is an authority
binding for future owner-scoped preparation, not permission to serve without
verified local assets and an ACTIVE ready set.

Before a writable public open can succeed, TreeDB establishes the complete
directory dependency chain for the flat database directory and its `wal`,
`value_vlog`, `leaf_vlog`, and `column_assets` subdirectories. Missing
components are created in parent-first order. On platforms with parent-directory sync, the distinct parents of newly
created names are synchronized deepest-first, including the parent of a newly
created outer root. Windows uses its narrower exact-child creation persistence
primitive for each new component. Fully existing initialized layouts add no
creation sync; partial initialized layouts synchronize only the parents of
names created by that open. Until a backend `index.db` exists as initialization
proof, writable open conservatively synchronizes every ancestor edge from the
requested directories through the filesystem or volume root, deepest-first and
deduplicated. This closes intermediate edges left by a failed attempt even
though the proof alone cannot recover the original pre-existing boundary. Any
namespace sync failure aborts open, and an unavailable primitive returns the
typed `ErrNamespacePersistenceUnsupported` result rather than certifying the
layout.

The old collection root-delta WAL storage class (`wal/collection-l*.log`,
`collection_wal_v1`) is deprecated before becoming the active committed format.
It is retained in `collection-wal-durability-plan.md` as historical design
context. The active target is the user-command WAL: command frames ordered by
`LSN`, checkpointed by durable `AppliedLSN`, and defined in
`user-command-wal.md`. Exact command-frame bytes, checksums, segment metadata,
cleanup records, and golden encodings must be maintained here and mapped to
tests in `TreeDB/docs/spec/verification.md` as each milestone lands.

The experimental native JSON transaction route also accepts command kind 2
(`CompositeMutation`), system scope, payload format 17 (`CompositeMutationV1`),
inside the existing command frame. The payload starts with little-endian
`uint16` version 1 and member count. Each member has little-endian kind and
payload-format `uint16` fields, an incarnation `uint64`, payload-length `uint32`,
and that many payload bytes. There are at most 128 members; payload plus the
base command-frame header must fit 768 KiB. Existing outer frame limits still
apply. Members have no independent LSN, frame extensions or publication.

The currently active subset permits at most one raw `RawKVBatchV1` member
containing inline Set operations, and untyped JSON insert, update and delete
members for supported unindexed or scalar-indexed JSON collections. Repeated
members for the same captured collection retain their original operation order.
Raw incarnation is zero; collection incarnation is the persisted nonzero logical
catalog identity. The wider payload codec does not activate typed, external-RID,
nested or other unsupported composite members. Whole payload validation precedes
member application. Indexed intermediate documents must satisfy the captured
scalar schema even when a subsequent operation deletes them; uniqueness is
checked against the final collection state.
Foreground binds the final raw revision bytes into preadmitted outer capacity
before append, preserving native member bytes. See `recovery.md` for aggregate
replay. Singleton native JSON `UpdateBatch` and `DeleteBatch` use the existing
`CollectionUpdateBatchByID` and `CollectionDeleteBatchByID` command kinds and
payload formats. Update records contain accepted final documents, not application
callbacks. Composite members reuse these payloads and retain one outer LSN and
publication. This pre-alpha activation does not add a compatibility migration.

The operator restorable file set, live backup barrier, persistent PITR archive
format (`pitr_manifest.json`, `index.db`, optional `primary.db`, `format.json`,
`wal/`, `value_vlog/`, `leaf_vlog/`), and restore validation procedure are
defined in `TreeDB/docs/spec/backup-restore.md`. A live filesystem-level copy
without that barrier is unsupported once command-WAL external refs can exist.

Raft provider state is separate from the main DB. The local command WAL under
`wal/` is not a Raft log, and `value_vlog/` remains persistent
value storage managed by reachability-based GC and rewrite/compaction. The
single-group provider/storage boundary is defined in
`TreeDB/docs/spec/raftcluster.md`.

The identity-encoded delete-intent directory is recovery state, not another
value-log segment or an age-based retention mechanism. It may remain after an
interrupted unlink. A writable open reconciles it before exposing segments; a
read-only open never mutates it and reports `ErrRecoveryRequired`. Because
TreeDB is pre-alpha, this protocol has no compatibility migration scaffold.

### Mongo gateway authorization raw-KV records

When the standalone Mongo gateway authentication feature is used, it owns the
following reserved raw-KV keys. The `v1` component is the key-namespace version;
the current JSON payload version is independently `2`:

- `\x00mongo-gateway/auth/v1/synthetic-secret` stores the process-independent
  SCRAM synthetic-user secret;
- `\x00mongo-gateway/auth/v1/<auth-db>/<username>` stores one SCRAM verifier,
  where both identity components are unpadded base64url encodings of their
  UTF-8 bytes; and
- `\x00mongo-gateway/authorization/v1/catalog` stores the complete standalone
  role-assignment catalog.

The synthetic-secret record is JSON with integer `version` and base64 `secret`
fields. Version 2 requires exactly 32 decoded secret bytes. A version-2 verifier
record has `version`, `username`, `auth_db`, base64 `salt`, `iterations`, base64
`stored_key`, base64 `server_key`, `enabled`, and nonzero unsigned
`incarnation` fields. The stored and server keys are 32 decoded bytes, and the
incarnation changes on account drop/recreate but not password rotation.

The version-2 authorization record is JSON with `version` and a nonempty
`users` array. Each user entry has `username`, `auth_db`, nonzero unsigned `id`
(the verifier incarnation), and a `roles` array. Each role grant contains
`role`, plus optional `database` and `collection`; a collection requires its
database, and `serverAdmin` has server scope only. User entries and grants are
stored in canonical identity/role order with no duplicates. The catalog is
bounded to 4,096 users and 64 grants per user.

Only a missing authorization-catalog key denotes the pristine bootstrap state.
A persisted empty/null/malformed catalog, an unsupported payload version, or a
verifier/assignment incarnation mismatch fails closed. Version-1 verifier and
authorization payloads are deliberately not migrated; this pre-alpha format
requires rebuild or explicit offline repair.

Writes use the selected profile's synchronous raw-KV durability boundary.
Records too large for the inline index threshold are stored in TreeDB's
persistent ValueLog and the raw-KV entry stores the durable `ValuePtr`; the
ValueLog is not a WAL or temporary side store. Verifier and authorization
records remain separate durable writes, so user-management operations are
fail-closed but not rollback-atomic. A grant snapshot is published only after
the authorization record succeeds; ambiguous publication invalidates the
snapshot, and abandoned appended pointers release their pending GC pins.

## 1.1 Opt-in external-version MVCC key subspace

Issue [#3670](https://github.com/snissn/gomap/issues/3670) defines a pre-alpha,
opt-in physical-key codec for a later caller-assigned MVCC layer. The codec is
implemented in `TreeDB/internal/mvcckey`; existing raw TreeDB reads, writes,
`EntryRevision`, page formats, and command-WAL frames do not invoke it.

Version 1 physical keys use this byte layout:

```text
00 54 44 42 4d 56 43 43 01  escaped-logical-key  00 00  u64be(^timestamp)
|--------- "TDBMVCC" v1 ---------|                       |----- 8 bytes -----|
```

Encoding rules:

- logical keys are arbitrary byte strings, including the empty key;
- each logical `00` byte is escaped as `00 ff`; every other byte is copied;
- `00 00` terminates the escaped logical key;
- the caller-assigned timestamp is a nonzero `uint64`; zero is reserved and
  rejected;
- the timestamp suffix is the big-endian bitwise complement of the timestamp;
- malformed escapes, missing/truncated/extra suffix bytes, timestamp zero, and
  keys outside the exact versioned marker fail explicitly;
- the format envelope is at most `65535` encoded bytes and is checked before
  allocation. TreeDB's 4096-byte pages and the selected leaf/value shape may
  impose a smaller usable physical-key limit.

The escape is order-preserving. If one logical key is a prefix of another, its
`00 00` terminator sorts before either a copied nonzero extension byte or the
`00 ff` encoding of a zero extension byte. For equal logical keys,
`u64be(^timestamp)` sorts larger timestamps first. Physical byte order is
therefore `(logical key ascending, timestamp descending)`.

The marker reserves the half-open physical range
`[00 54 44 42 4d 56 43 43 01, 00 54 44 42 4d 56 43 43 02)` when the opt-in
layer owns a TreeDB keyspace. Logical-prefix bounds use the marker plus an
escaped, unterminated logical prefix. All-version bounds for one logical key use
the marker plus the escaped key and `00 00` terminator. The exclusive upper
bound is the lexicographic successor of that physical prefix. Exact-key bounds
enforce the same full-key size envelope as `Encode`; logical-prefix bounds are
limited only by their own encoded bound size.

The `TreeDB/mvcc` owner stores a one-byte record-kind envelope as the physical
value:

```text
01 <logical value bytes>   // present value; the payload may be empty
02                         // tombstone; trailing bytes are malformed
```

An empty physical value or unknown record-kind byte is malformed. Logical
tombstones are values in this reserved subspace rather than raw TreeDB delete
operations so historical deletion markers remain seekable. This record format,
like the key codec, is pre-alpha and may require rebuilding experimental DB
directories after a format change.

This namespace does not make raw TreeDB keys non-empty or silently reserve a
prefix in existing raw APIs. The MVCC owner must prevent unrelated raw writes
from entering its reserved physical range. The namespace marker makes MVCC
physical keys non-empty even when the logical key is empty.

The same opt-in owner stores its global discard floor under an explicit
metadata marker that cannot be mistaken for a physical-key codec version:

```text
00 54 44 42 4d 56 43 43 00 4d 01 64 66
|--------- "TDBMVCC" ---------| M v1 d  f
```

Its value is `01 u64be(discard_floor)`. A zero floor is represented by absence;
an encoded zero, unknown record version, or wrong record length is corruption.
The floor is the greatest external timestamp declared discardable. It is
monotonic and is persisted before physical version deletion starts. This
metadata key sorts outside the half-open version-1 scan namespace, so retained-
version iterators cannot surface it as a logical record. The zero marker plus
`M` identifies metadata and leaves nonzero codec version markers available for
future versioned-key formats.

## 1.2 Query-Ready Typed-Column Base Generation V5

A query-ready base generation (`QRBG` V5) is a rebuildable, non-authoritative
container for a snapshot-visible set of immutable typed-column part images plus
an optional persisted merged global string dictionary section (`QRGD` V1). It
is a local derived format: it is not an index root, WAL record, recovery
selector, primary document store, or GC/rewrite owner. Until the authoritative
asset-root lifecycle publishes this format, the embedded typed-column images
remain the recoverable source state and a missing QRBG may be rebuilt.

All integer fields are little-endian. The 128-byte header is:

```text
offset  size  field
0       4     magic = "QRBG" (bytes 51 52 42 47)
4       2     version = 5
6       2     reserved = 0
8       8     exact base generation (nonzero)
16      32    exact collection schema SHA-256 (nonzero)
48      4     part count
52      4     header CRC-32C
56      4     part-table CRC-32C
60      4     reserved = 0
64      8     payload offset
72      8     total container bytes
80      8     global-dict section offset (0 if absent)
88      8     global-dict section byte length (0 if absent)
96      4     global-dict section CRC-32C (Castagnoli)
100     28    reserved = 0
```

The header checksum is CRC-32C (Castagnoli) over all 128 header bytes with
bytes `[52,56)` zeroed. The table checksum is CRC-32C over exactly
`part_count * 144` bytes beginning at offset 128. When `global_dict_bytes > 0`,
the 8-byte-aligned `QRGD` V1 section begins at `global_dict_offset` after the
final part sidecar, stores per-string-column deduplicated global value tables
and per-part local-to-global remap arrays, and is verified by `global_dict_crc32c`.

Each 144-byte part-table entry is:

```text
offset  size  field
0       8     source generation
8       8     typed-column part ID
16      8     embedded image offset
24      8     embedded image byte length
32      8     row count
40      8     typed-column manifest byte length
48      16    XXH3-128 checksum of the complete embedded image (big-endian)
64      16    reserved = 0
80      8     signed primary-ID base, encoded as two's-complement uint64
88      1     primary-ID mode
89      7     reserved = 0
96      8     query-ready execution sidecar offset
104     8     query-ready execution sidecar byte length
112     16    XXH3-128 checksum of the complete execution sidecar (big-endian)
128     16    reserved = 0
```

Entries are strictly ordered by `(source generation, part ID)`. Source
generations are nonzero and cannot exceed the header's base generation;
duplicate identities are invalid. Entry row count, part ID, and manifest length
must exactly match the embedded typed-column image metadata.

Primary-ID mode `0` preserves the encoded row-locator primary IDs and requires
a zero base. Mode `1` requires the embedded primary IDs to be the exact dense
part-local domain `[0,row_count)` and translates them into the logical domain
as `primary_id_base + encoded_primary_id`; negative bases and signed overflow
are invalid. This lets insert-only source parts with independently numbered
local rows remain disjoint after reopen without rewriting their encoded
payloads. Base-plus-delta visibility and tombstones operate on the translated
logical IDs.

The payload begins at `payload_offset`, aligned to 4096 bytes. For each entry,
the embedded typed-column image begins at its section alignment and is followed
by an 8-byte-aligned query-ready execution sidecar. Bytes between the part
table, images, and sidecars must be zero. Ranges may not overlap or extend
beyond `total_container_bytes`; that field must equal the exact file length, so
unaccounted trailing bytes are invalid. The final sidecar (or the `QRGD`
section when `global_dict_bytes > 0`) ends at the end of the container. An empty
base is represented by a zero-entry table, 4096-byte
payload offset, zero padding, and total length equal to that payload offset.

### 1.2.1 Compact Range Row-Locator (`CRLR` V1 / `CRLD`)

In a collection `column/row-locator` root, dense contiguous insert-only batches
(at least 16 rows with no metadata-preserved coordinates and disjoint from
existing keys/ranges) may be stored as a single `CRLR` V1 entry instead of one
`CRL1` entry per row:

- **Key:** `\xff\xff\x00CRLR/` followed by `last_key` (ordered by `last_key`
  so a single `Seek("\xff\xff\x00CRLR/" || id)` locates the unique covering
  range in `O(log R)`).
- **Value:** 4-byte magic `"CRLR"`, 1-byte version `1`, 1-byte codec (`1` =
  optional prefix + 8-byte big-endian `uint64`; `2` = optional prefix +
  fixed-width zero-padded ASCII decimal `1..20` digits), 1-byte width, 1-byte
  reserved `0`, 4-byte BE `prefix_len`, `prefix` bytes, 8-byte BE `base_num`,
  4-byte BE `row_count`, 8-byte BE `generation`, 8-byte BE `part_id`, and
  8-byte BE `applied_command_lsn`.
- **Shadowing:** Exact-key `CRL1`/`CRL2` entries take precedence over `CRLR`
  for updates and re-inserts; a 4-byte `"CRLD"` value at the exact document ID
  shadows a deleted row within a `CRLR` range.

The execution sidecar (`QRXS` V1) is query-independent physical state, not a
stored operator or answer. Its 48-byte little-endian header is:

```text
offset  size  field
0       4     magic = "QRXS" (bytes 51 52 58 53)
4       2     version = 1
6       2     reserved = 0
8       8     row count
16      4     column count
20      4     reserved = 0
24      8     column-descriptor offset = 48
32      8     payload offset, aligned to 8 bytes
40      8     total sidecar bytes
```

Each 64-byte column descriptor is:

```text
offset  size  field
0       4     column-name offset
4       4     column-name byte length
8       1     kind: 1 = dictionary code, 2 = signed int64
9       1     fixed width: 1/2/4 for codes, 8 for int64
10      1     nullable/absence-bitmap flag: 0 or 1
11      1     reserved = 0
12      4     local dictionary cardinality; zero for int64
16      8     values offset
24      8     values byte length
32      8     absence-bitmap offset, or zero
40      8     absence-bitmap byte length, or zero
48      8     values plus absence bytes, excluding padding
56      8     reserved = 0
```

Descriptors and names are strictly sorted by column name; names and vector
ranges are contiguous in descriptor order except for required zero alignment
padding. Code vectors use the minimum width covering the local cardinality.
Int64 vectors are fixed-width little-endian values. An optional one-bit-per-row
bitmap records null/default absence. Logical primary-key columns are omitted.

Open requires the caller's expected generation and schema hash and fails closed
on either mismatch, an unsupported version, nonzero reserved bytes or padding,
checksum failure, malformed bounds/order, or an invalid embedded typed-column
manifest/layout. Successful file open uses a read-only mapping where supported.
Encoded source payloads, direct vectors, and absence bitmaps remain slices of
that mapping. Format validation must not require whole-part payload attachment,
re-encoding, or a query-shaped dictionary/rank/offset reconstruction.
File-backed views must be closed before their files are replaced or deleted.

### 1.2.2 Query-Ready Global Dictionary (`QRGD` V1)

When `global_dict_bytes > 0`, the 8-byte-aligned `QRGD` V1 section at
`global_dict_offset` stores deduplicated string dictionaries and per-part
local-to-global code remaps across all embedded parts. Its 16-byte little-endian
header is:

```text
offset  size  field
0       4     magic = "QRGD" (bytes 51 52 47 44)
4       2     version = 1
6       2     flags (bit 0 = 0x0001 lex_sorted; unknown bits fail closed)
8       4     column count
12      4     part count (must match QRBG part count)
```

When `flags & 0x0001` (`lex_sorted`) is set, each column's global string table
is strictly ordered by unsigned byte comparison (`bytes.Compare`), enabling
`O(log N)` zero-allocation binary-search lookup by value (with `""` at global
code `0` when present). Legacy sections with `flags == 0` remain readable via
linear scan; unknown flag bits fail closed.

The implementation and format tests are in
`TreeDB/internal/typedcolumn/query_ready_base.go` and
`TreeDB/internal/typedcolumn/query_ready_base_test.go`. The collection-level
ownership, lifecycle boundary, and performance contract are described in
`docs/architecture/query-ready-base-generation.md`.

## 1.3 Query-Ready Delta / Consolidated Base Envelope V1

A query-ready delta generation (`QRDG` V1) is a rebuildable, non-authoritative
envelope containing one QRBG V3 image and a sorted tombstone table. Kind `1`
represents one ordinary delta generation. Kind `2` represents a standalone,
bounded multipart replacement base produced by deterministic consolidation.
It is not an authoritative publication, recovery, or reclamation format.

All integer fields are little-endian. The 96-byte header is:

```text
offset  size  field
0       4     magic = "QRDG" (bytes 51 52 44 47)
4       2     version = 1
6       2     kind (1=delta, 2=consolidated base)
8       8     exact envelope generation (nonzero)
16      32    exact collection schema SHA-256 (nonzero)
48      4     tombstone count
52      4     header CRC-32C
56      4     tombstone-table CRC-32C
60      4     reserved = 0
64      8     embedded QRBG payload offset
72      8     total envelope bytes
80      8     embedded QRBG byte length
88      4     original-base part count
92      4     accumulated delta-derived part count
```

The header checksum is CRC-32C (Castagnoli) over all 96 header bytes with bytes
`[52,56)` zeroed. The tombstone checksum covers exactly
`tombstone_count * 16` bytes after the header. Each entry is `i64 primary_id`
followed by `u64 tombstone_generation`. Entries are strictly increasing by
primary ID and contain only the highest tombstone generation retained for that
ID; generations are nonzero and cannot exceed the envelope generation.

The embedded QRBG begins at a 4096-byte-aligned payload offset. Padding between
the tombstone table and payload is zero. The declared total and inner lengths
must account for the exact file length; corruption, truncation, trailing bytes,
or a malformed inner QRBG fail closed. Schema and generation identity must
match both the caller's expectation and the embedded QRBG.

Ordinary delta kind requires both lineage counts to be zero and every embedded
part source generation to equal the envelope generation. Consolidated-base
kind requires:

```text
original_base_part_count + accumulated_delta_part_count == embedded_part_count
```

Consolidation may preserve mixed historical source generations. Its output
generation is exactly the highest selected delta-prefix generation, or the
unchanged prior base generation if the prefix is empty. Repeated consolidation
carries forward tombstones and accumulated lineage; it cannot reset the
delta-derived count. A later physical base rewrite may define a new origin.

The implementation, fail-closed tests, and format mutations are in
`TreeDB/internal/typedcolumn/query_ready_delta.go` and
`TreeDB/internal/typedcolumn/query_ready_delta_test.go`. The visibility, bound,
dictionary-domain, performance, and lifecycle contract is in
`docs/architecture/query-ready-delta-generation.md`.

## 2. Index Page Basics

### 2.1 Fixed page size

- `PageSize = 4096` bytes.

### 2.2 Page header

All pages begin with a 16-byte header:

```text
u64 PageID
u32 Checksum   // CRC-32/IEEE over page with checksum bytes zeroed
u16 Flags      // low bits: page type; high bits: encoding flags
u16 Count      // entry count
```

Page types (`Flags` low bits):

- `0x01`: meta page
- `0x02`: freelist page
- `0x03`: internal page
- `0x04`: leaf page
- `0x05`: COW freelist generation page
- `0x06`: COW freelist index page
- `0x07`: COW freelist chunk page
- `0x08`: COW freelist reservation page
- `0x09`: dependency-manifest page
- `0x0a`: durable-root-record page

### 2.3 Checksum

- Checksum algorithm: CRC-32/IEEE.
- Verification may be cached unless `VerifyOnRead` forces every-read checks.

## 3. Durable Root Publication V1

The DATA-selector format keeps exactly two fixed meta pages, at page IDs 0 and 1. A meta page is
the single authoritative publication point for one independently recoverable
root generation. Roots, allocator state, the command-WAL frontier, and external
resource reachability live in immutable pages that the meta page binds by page
identity and SHA-256 digest.

For `no_wal_fast`, explicit sync and checkpoint boundaries drain registered
collection buffers before capturing the root. This changes no format bytes or
versions; see [the production and benchmark profile audit](no-wal-fast-audit.md) for the
volatile ordinary-ACK and durable boundary contracts.

The classic pgwire backend uses this same root publication for a nonempty durable
`COPY FROM STDIN`. The wire acknowledgement follows the seal covering the copied
rows and their persistent dependencies. See [pgwire COPY acknowledgement](write-path-and-durability.md#55-pgwire-copy-acknowledgement).

Cached batch `WriteSync` must finish this sealed-root boundary for both USER
leaf placements, including a direct backend bypass. Backend admission alone
is insufficient. Earlier queued writes and persistent pointer payloads are
covered before acknowledgement; ordinary `Write` remains relaxed.

This is a pre-alpha format cutover. A non-empty legacy meta body fails open with
`ErrLegacyFormatRebuildRequired`; recovery does not reinterpret or migrate it.

### 3.0 Explicit PRIMARY capsules V6 (temporary support)

Fresh stores explicitly selecting `IndexPrimaryDirectory` use `index.db.primary`;
existing arenas retain their checked format. Ordinary NoWAL and COW options no
longer implicitly select PRIMARY. Its checked arena header is `TDPRCAPB`, version
6; opening never relabels an older arena. This temporary maintained route keeps
its original constructor and recovery ownership pending final consumer migration
and representation removal. Native bounded-publication qualification remains open.

The PRIMARY file reserves local pages 0 through 7. Exactly two eligible fixed
capsules occupy local pages `[2,5)` and `[5,8)`; allocator banks begin at 8.
Each capsule is 12288 bytes: one metadata page and two canonical directory
pages. It contains the current complete root and, except for bootstrap, the
previous complete root's metadata and directory **by value**. Recovery never
follows another root record or scans old records for a replacement candidate.
The embedded parent is a one-hop durable-frontier proof, not a third eligible
recovery slot. A child also requires its parent's physical dependency closure.

| Capsule bytes | Meaning |
| --- | --- |
| `0:16` | Common page header, page type `0x0c`, physical capsule page ID and CRC |
| `16:24` | Magic `TDPRCAP6` |
| `24:28` | Little-endian version 6 and header size 128 |
| `28:30` | Slot index and embedded-parent presence |
| `32:48` | Exact PRIMARY arena UUID |
| `48:80` | SHA-256 of the complete capsule with CRC and digest fields cleared |
| `80:96` | Current commit sequence and durable sequence |
| `128:640` | Current root metadata |
| `640:1152` | Embedded parent metadata, or zero at bootstrap |
| `4096:8192` | Current independently complete directory |
| `8192:12288` | Embedded parent independently complete directory, or zero |

Canonical zero padding, page IDs, directory CRC/digests, arena identity,
sequences and contiguous durable parent frontier are validated together.
Root metadata binds the actual immutable DATA user/system roots, allocator
header/generation/extent/digest, revisions and applied command-WAL frontier,
and the exact dependency manifest or required V2 directory. Bank-only
publication does not relabel the retained DATA generation. The strict V1
freelist-generation/commit validator remains unchanged.

Directory codec V3 (`TDPRDIR3`) contains the exact sorted raw keys over the
materialized immutable DATA base. Empty keys are legal. Each canonical cell is
either a put with a checked immutable bank operand or inline absence with a
zero operand; partial zero operands and zero put operands are rejected.
Inline absence allocates no component page. Put components and dependency
metadata use distinct physical bank identities with checksums and digests.

Publication makes required DATA and external dependencies durable before
installing the alternate complete capsule. Newly sealed PRIMARY banks and that
capsule share one final full-dirty synchronization of the exact captured PRIMARY
file. The currently selected capsule and every byte of its current and parent
closures remain retained and unmodified through completion. A complete-looking
new capsule is eligible only when its entire physical closure validates; before
the final fence, recovery can select the previous slot or a completely persisted
new slot. This is the selected format's durable authority: DATA META pages 0 and 1
are not rewritten as a second selector. Ordinary `DurabilityNoWALFast` visibility
and ACK still may precede this sealed root; explicit Sync, Checkpoint and clean
Close require a complete eligible publication. A failure after capsule bytes
are installed is ambiguous, poisons later writes and requires reopen.

Readers use independently owned immutable copies of directory bytes. Their
RAM-only addresses never enter the physical extent, DATA freelist or recovery
selector. Actual current/A/B/parent readers and physical cuts retain their
component, DATA and persistent value-log closures. Deferred physical export
copies fixed capsule images under publication exclusion and exports those
captured images after slot reuse or owner Close. Snapshot installation rebinds
both current and embedded-parent closures in unpublished two-file copies;
read-only recovery never performs this mutation.

Online and offline vacuum rebuild `index.db.new` and
`index.db.primary.new` privately. Both eligible current roots and their finite
embedded parents bind one actual replacement DATA generation, preserving
revisions, command-WAL frontiers and exact persistent dependencies. DATA,
PRIMARY banks, external resources and staging names are fenced before COMMIT.

Exclusive V6 offline physical maintenance preserves each eligible slot's
logical commit sequence, ACK frontier, revisions, height and exact one-hop
parent. It rewrites both slots and their distinct proofs into the same genuine
new DATA generation and sealed PRIMARY pair. This does not invent a logical
transaction; the legacy non-V6 offline sequence increment remains separate.
Value-log maintenance must rewrite every such root's pointers before deleting
old segments. Its derived refcount cache is invalidated before COMMIT because
that cache is keyed only by the unchanged logical sequence.

The offline pair constructor captures the canonical source parent before
staging, validates both original file links, and creates exclusive children
relative to that same parent. Transferred-file Pager and capsule constructors
share initialization with the path constructors; their diagnostic names are
never reopen or cleanup authority. A failed owned constructor returns its
original disabled owning object when physical cleanup is incomplete. PRIMARY
is adopted into the ordinary index generation before DATA construction.
Predecision stage cleanup validates original identity through the retained
parent and never deletes a substituted child. The preadmitted operation-parent
scope survives private physical Close until the explicit final namespace
release. Failed parent cleanup retains the exact handle and charge; completed
parent cleanup cannot refund failed physical-generation control storage. This pair mechanism alone does
not certify the value/leaf writer's path-based initial creation, registration or
old-segment deletion; those consumers require their own exact-handle closure.
Windows relative replacement remains unsupported by the existing authority.

The immutable joint COMMIT occupies `index.db.new.ready`: magic `TDJCOM06`
(8 bytes), little-endian payload length (4), payload SHA-256 (32), then UTF-8
JSON (at most 4096 bytes; total at most 4140). Version 6 binds the retained
parent directory and both physical `StableIdentity` values, PRIMARY UUID,
replacement DATA generation reference and four fixed canonical/staging names.
It does not fingerprint whole capsules or make an embedded parent eligible.
The decision file and parent are synced before any replacement rename.

DATA replaces its canonical name and the parent is synced; PRIMARY follows
with its own parent barrier. The prepared runtime exists before COMMIT;
canonical namespace rebind and synced decision deletion finish under writer
exclusion before in-memory installation and writer admission. No `.bak`
selector or post-COMMIT rollback participates. Post-COMMIT ambiguity or
cancellation retains exact unpublished pair/root/dependency custody and
remaining names, poisons mutation and requires reopen.

Under LOCK, writable Open and offline vacuum recover COMMIT before legacy
cleanup or pager Open. Read-only refuses repair. Structured invalid,
truncated, unknown-version, checksum-invalid or identity-missing markers
fail closed without cleanup. Only exact legacy `ready\n` enters the legacy
DATA-only protocol. A corrupt capsule still falls back to the exact other
complete eligible slot.

Normal Snapshots retain their old physical pair across replacement.
Independent physical cuts block cutover because their namespace must not
rebind. Later cuts duplicate actual retained handles and export captured
DATA and PRIMARY after slot reuse or DB Close. Normal Snapshot reads gain
no guarantee after the owning DB closes.

### 3.1 Durable meta body V1

The 104-byte body after the common page header is:

| Body bytes | Encoding | Meaning |
| --- | --- | --- |
| `0:8` | bytes | magic `TDMETV1\0` |
| `8:10` | u16 LE | format version, `1` |
| `10:12` | u16 LE | projection version, `1` |
| `12:14` | u16 LE | body size, `104` |
| `14:16` | zero | reserved |
| `16:24` | u64 LE | `CommitSeq` |
| `24:32` | u64 LE | `DurableSeq` |
| `32:40` | u64 LE | `RootRecordPageID` |
| `40:72` | bytes | SHA-256 meta-projection digest |
| `72:104` | bytes | SHA-256 durable-root-record digest |

The projection digest hashes the magic, versions, body size, reserved bytes,
`CommitSeq`, `DurableSeq`, and `RootRecordPageID`. It deliberately excludes the
root-record digest: the root record stores the projection digest, its digest
then binds the record, and the meta stores that record digest without a hash
cycle.

`CommitSeq` is the latest visible commit covered by this root. `DurableSeq` is
the contiguous durable-publication generation within the current lineage. A
grouped publication may therefore advance `CommitSeq` by several commits while
advancing `DurableSeq` by exactly one.

### 3.2 Durable-root record V1

A durable-root record is one checksummed `0x0a` page. Bytes `16:384` are:

| Page bytes | Encoding | Meaning |
| --- | --- | --- |
| `16:24` | bytes | magic `DROOTV1\0` |
| `24:26` | u16 LE | version, `1` |
| `26:28` | u16 LE | header size, `384` |
| `28:32` | zero | reserved |
| `32:40` | u64 LE | `CommitSeq` |
| `40:48` | u64 LE | `DurableSeq` |
| `48:56` | u64 LE | user root page ID |
| `56:64` | u64 LE | system root page ID |
| `64:72` | u64 LE | durable total-page extent |
| `72:80` | u64 LE | maximum entry revision |
| `80:88` | u64 LE | applied command-WAL LSN |
| `88:96` | u64 LE | last commit height |
| `96:128` | four u64 LE | COW freelist header, generation, commit, and high-water IDs |
| `128:160` | bytes | SHA-256 COW freelist digest |
| `160:176` | two u64 LE | freelist free and retired counts |
| `176:192` | two u64 LE | dependency-manifest first page and byte length |
| `192:200` | two u32 LE | dependency-manifest entry and page counts |
| `200:232` | bytes | SHA-256 dependency-manifest digest |
| `232:248` | two u64 LE | parent record page ID and commit sequence, or zero |
| `248:280` | bytes | parent record digest, or zero |
| `280:312` | bytes | meta-projection digest |
| `312:344` | bytes | SHA-256 durable-root-record digest |
| `344:384` | zero | reserved |

Bytes `384:4096` are zero. The record digest is SHA-256 over the complete page
with both the common page checksum and record-digest fields cleared. The common
page checksum is then computed normally. The optional parent tuple identifies
the previous independently recoverable generation. Recovery reads at most that
one parent record, verifies its exact page/commit/digest binding and contiguous
durable-publication sequence, and rejects a child whose applied command-WAL LSN regresses
below the parent's frontier. The live publisher separately proves contiguous
command-WAL coverage before encoding the child. Recovery never follows the
parent recursively, so this lineage check does not authorize an unbounded
recovery walk.

`AppliedCommandLSN` and `MaxEntryRevision` are therefore selected with the
exact roots that contain their effects. No sidecar, format marker, or padded
meta bytes may supply either value independently.

### 3.3 Dependency manifest V1

The manifest is a deterministic payload split across contiguous checksummed
`0x09` pages. Each page uses this 96-byte header:

| Page bytes | Encoding | Meaning |
| --- | --- | --- |
| `16:24` | bytes | magic `DPMPGV1\0` |
| `24:26` | u16 LE | version, `1` |
| `26:28` | u16 LE | header size, `96` |
| `28:32` | u32 LE | zero-based page index |
| `32:36` | u32 LE | page count |
| `36:40` | u32 LE | manifest entry count |
| `40:48` | u64 LE | complete payload byte length |
| `48:56` | u64 LE | next page ID, or zero |
| `56:88` | bytes | SHA-256 complete-payload digest |
| `88:92` | u32 LE | this page's payload length |
| `92:96` | zero | reserved |
| `96:4096` | bytes | payload chunk, then zero padding |

The payload begins with `DPMANV1\0`, version `1`, header size `16`, and an
entry count. Each entry is length-prefixed and canonically sorted by its encoded
bytes. It binds the resource kind and logical lane; resource ID and diagnostic
path; platform/volume/object/generation identity; resource generation and
digest; durable byte/LSN/RID frontiers; root reachability fields; logical
obligations; and, when present, the retained-parent namespace identity and
create/rename obligation. Duplicate or conflicting entries fail closed.

Manifest validation is bounded by its declared 64 MiB maximum, byte length,
page count, contiguous page IDs, per-page checksums, complete-payload digest,
and deterministic re-encoding. The selected manifest is the exact external
resource closure that must remain present for that root generation.

In-memory assembly can retain immutable normalized entry encodings through an
owned reference slice. These metadata references do not retain physical pins
or replace live resource validation. For cached entries, canonical V1 bytes
are streamed from these encodings for digest calculation and page
materialization, without a second contiguous payload copy. The public cold
constructor instead assembles one contiguous canonical payload and discards
its temporary entry encodings. Sink pages remain independently owned, and
entry accessors return independent deep copies.

Recovery decodes the two physical meta slots independently and attempts
checksum-valid candidates in descending commit order. Two byte-identical metas
for the same commit count as one recoverable generation, not two; the second is
rejected as a mirror so the next normal alternate-slot publication restores a
distinct fallback. Two different roots claiming the same commit sequence are a
split-brain format error and both are rejected. Recovery does not rewrite or
repair either slot while opening.

Raft snapshot installation is the explicit relocation exception. Archive
extraction recreates external files with target-replica identities, so the
installer rebinds each side-store index first, then re-encodes the main slots'
manifests with those final side-store identities. Rebind mutates a synced
sibling copy of each index and installs it with an atomic rename plus exact
parent-directory sync only after both rebound metas are stable; a failure
before that install leaves the original index unchanged. On Windows,
`RebindDurableRootSnapshotLayoutWithRemotePathsV1` gates on
`StableNamespaceCreationSupported()`, opens local snapshot dependency files
with `O_RDWR` so `FlushFileBuffers` succeeds on each rebound file, and tolerates
`ErrNamespacePersistenceUnsupported` on directory-handle `SyncStableNamespace`
(where `FlushFileBuffers` on a directory handle returns `ERROR_ACCESS_DENIED`
without volume-level privileges, relying on NTFS file-handle flush metadata
persistence for unpublished staging directories); POSIX platforms continue to
require exact parent-directory sync and fail closed on any error. Root-record lineage
and meta digests are updated, but both distinct generations are preserved. The
scratch copy is then opened through normal bounded recovery, and any later file
replacement still fails exact identity validation. An ordinary filesystem copy
does not perform this rebind and remains unrecoverable when a selected manifest
binds copied external dependencies.

### 3.3.1 Opt-in dependency directory V2

The required format feature `dependency_directory_v2` selects an ordinary COW
B-tree in `index.db` for the exact external-resource closure. Enable it only
before a new store is initialized and while its WAL is clean. Populated V1
stores are refused; there is no migration. Required-feature validation precedes
root and WAL decoding in read-write, read-only and no-lock snapshot opens,
including `IgnoreFormatConfig`. Removing the feature from an existing store is
refused. Stores without it retain the V1 record and manifest encoding.

With this feature, the durable-root record version is `2`; its magic and common
layout remain unchanged. Bytes `176:184` hold the directory root page ID,
`184:192` its physical-descriptor count, and `192:200` its logical-obligation
count, all u64 LE. Bytes `200:232` are zero. A record contains exactly one closure
representation. The directory uses normal tree pages, checksums and traversal
bounds, limited by that record's `TotalPages`. It is not a Merkle source proof.

Physical keys have prefix `1` and bind kind, logical lane, resource ID and
resource generation independently of host file identity. Their values contain
the canonical physical descriptor and exact logical count. Logical keys have
prefix `2` and use the globally unique logical-obligation identity; values bind
the physical owner and remaining exact obligation metadata. Strings are length
prefixed and integers use the codec's little-endian representation; encoded key
order is not the in-memory logical-obligation comparator. Duplicate logical
identities cannot be hidden under different physical owners. Decode rejects
noncanonical encodings, invalid ownership, unsupported pointer/tombstone flags,
missing owner records and count mismatches.

Publication applies admitted additions, removals and changed physical descriptors
to the visible predecessor before freezing its allocator. Coalesced publication
syncs the physical union of admitted members but seals the latest member's exact
directory. A physical-only union is not a logical closure and cannot supply
logical enumeration, proofs or manifests. Directory roots retain their index
file and root-registration leases. Both recoverable meta slots and retained
readers protect shared subtrees; changed paths retire through the existing COW
freelist rather than treating directory pages as one contiguous allocation.

Rebuild and vacuum stream the directory as a third root. Snapshot rebinding
first validates both slots in a private staged index copy, then changes only
fixed-width physical identity values in its leaves and recomputes checksums.
Logical keys, record sizes, page layout, slot identity and lineage remain bound;
a size-changing rewrite is refused. Live mapped tree pages are never modified
by this maintenance-only operation.

### 3.4 Publication order and ownership

One synchronous publication executes in this order:

1. validate the candidate and capture its exact dependency closure,
2. flush and sync those external dependencies,
3. materialize the COW freelist, dependency manifest, and durable-root record,
4. sync the exact candidate index file through its retained handle,
5. write the alternate meta slot exactly once,
6. sync that exact meta page through the same stable index handle,
7. install visible state and only then advance frontiers or release overwritten
   generation ownership.

A COW checkpoint that republishes the same sealed basis to the alternate slot
reuses its existing command-WAL coverage. The new publication still performs
the index data sync (step 4), single alternate meta write (step 5), and
meta-page sync (step 6) in strict data-before-meta order for that slot.

Step 2 (external dependency sync) may be elided for a candidate only when all
of the following live-session coverage conditions hold:

- `durabilitycut` is inactive and the runtime has no pending or ambiguous
  candidate (`pending == nil` and `len(ambiguous) == 0`),
- the currently selected durable slot carries a live-session completion receipt
  (`dataCompletion`, minted only by a completed in-process publication and never
  by reopen or rebuild) matching the candidate's exact pager, incarnation
  generation, and stable file identity, and
- `DependenciesCoveredBy` proves every entry in the candidate's dependency
  closure is already durably synced: either via its own producer
  `ContentSynced` frontier certificate (with a validated stable namespace) or as
  a mutable-append outer-leaf/value-log segment whose exact physical handle,
  compatible stable namespace, and already-synced frontier in that live-session
  parent slot cover the candidate frontier (`ResourceIndex` and any grown,
  rotated, or uncertified resource always decline).

Whenever any of those conditions is absent or invalidated (including after
reopen or rebuild, with pending/ambiguous state, on pager/incarnation/identity
mismatch, when any dependency grows or rotates, or under active
`durabilitycut`), publication falls back to executing the full step 2
dependency sync barrier before step 3. In both covered and fallback paths,
steps 4 through 6 (index sync, alternate meta write, and meta sync) always
execute.

Preparation derives the dependency-manifest reference directly from its
immutable payload and reserved page interval. It does not encode disposable
pages to obtain that reference. Actual materialization still writes the complete
V1 stream with the same page checksums and publication barriers (with step 2
subject to the live-session dependency-coverage conditions above).

Dependency, index, and meta syncs run outside DB, write, commit, and root-build
locks. The narrow root-reuse admission fence remains exclusively held: it is
not a root-construction lock, and it prevents a new reader from capturing the
old visible generation after reuse eligibility has been sampled. The fence is
released only after the durable root, allocator generation, and visible root
agree. A failure before the target meta is first mutated leaves the prior meta
authoritative and retains exact candidate ownership for retry. From the first
target-meta mutation onward, an error is ambiguous and poisons the live handle;
the process must reopen and run bounded selection.

When an ordinary root brings in an outer-leaf file absent from its inherited
manifest, the publisher captures the successor manifest and exact retained files
before releasing construction locks. The publication sequencer preserves the
predecessor, successor commit sequence, and operational manifest during the
replacement syncs and until visibility. Reader admission stays open during
those manifest syncs.

If the staged manifest omits a retained packed leaf file, the ordinary
publisher scans the final user and system roots, including collection roots.
It may omit the pack's exact dependency from the successor only after the scan
proves that the successor cannot reference it. Scan failures and missing
coverage for reachable packs fail publication. Each older slot retains its own
immutable manifest and dependency tokens for recovery.

When an online index rebuild publishes both durable slots (`MetaPage0ID` for
the older recoverable slot and `MetaPage1ID` for the newest successor via
`appendRebuiltDurableRootV1`), pages owned exclusively by the rebuilt older
slot (`older.pages` and any replaced dependency directory pages) are retired in
the successor's COW freelist with `LastReachableCommitSeq == older.CommitSeq`.
Before recording any retirement, the publisher MUST collect every pager page
reachable from the successor (`next.UserRootPageID`, `next.SystemRootPageID`,
all pager-backed collection roots referenced by `next.SystemRootPageID`, and
the successor's dependency directory) and MUST exclude every
successor-reachable page from the retirement set. While `MetaPage0ID` remains a
recoverable slot, `LastReachableCommitSeq == older.CommitSeq` keeps those
retired older-only pages protected in `FreelistRetired` so they cannot be
reused; once a subsequent durable commit or fallback refresh supersedes
`MetaPage0ID`, freelist capability pruning promotes them to `FreelistFree` for
normal allocation reuse.

During DATA-only online vacuum (`primary == nil`, `primaryReadRoots[olderSlot] == 0`),
when the captured older durable slot already matches the visible root
(`vacuumOlderRecordMatchesVisible` and `vacuumOlderRecordMatchesStateToken`) and
no user delta, tail mutation, or concurrent root divergence occurs before
cutover (`canShareOlder` and `!olderSharedInvalid` in `vacuum_online.go`),
`MetaPage0ID` and `MetaPage1ID` MAY share the single rebuilt
`(UserRootPageID, SystemRootPageID)` trees with `older.pages == nil` so none of
the shared tree pages are retired. Even when sharing rebuilt root pages, each
slot MUST still retain its own distinct `CommitSeq`, `DurableRootRecordV1`,
cloned `StableResourceSet`, and immutable dependency manifest or dependency
directory so fallback recovery to `MetaPage0ID` remains independently valid.

Pack publication acquires the same sequencer before registering promoted files
in the value-log set. It binds one immutable manifest covering the promoted
files and any late SYSTEM leaf appends before accepting the root. The pack
keeps the value-log visibility fence and publication sequencer through
pre-acceptance rollback so another publication cannot pin tentative files.

The active stable-I/O adapters are explicit and fail closed:

| Platform | Mapped/index file barrier | Namespace barrier | Contract result |
| --- | --- | --- | --- |
| Linux | `fdatasync` for pager index publication; `fsync` for general stable files | `fsync` on the retained directory handle | supported when the syscalls succeed |
| FreeBSD, NetBSD, OpenBSD | aligned `msync(MS_SYNC)`, then `fsync` on the retained file | `fsync` on the retained directory handle | supported when the syscalls succeed |
| Darwin | aligned `msync(MS_SYNC)`, then `F_FULLFSYNC` on the retained file | `fsync` on the retained directory handle | unsupported errors are typed and fail before activation |
| Windows | `FlushViewOfFile`, then `FlushFileBuffers` on the retained file | append-only create/open uses `NtCreateFile` relative to a delete-sharing retained parent and `FlushFileBuffers` on the exact child; rename, remove, and generic parent-directory sync are unsupported | create-only obligations are supported; broader namespace mutation returns a typed unsupported result |
| Other targets | no asserted stable-file primitive | no asserted stable-namespace primitive | typed unsupported result; durable-root activation is rejected |

These are ordering primitives, not evidence that a particular device honored
volatile-cache persistence. Deterministic oracle events describe the requested
barriers and the resulting modeled stable image.

- New `command_wal_v2` directories start with `AppliedCommandLSN=0`.
- Updating `AppliedCommandLSN` without selecting the roots that contain those
  command effects is invalid.
- Selecting roots that contain command effects without the matching
  `AppliedCommandLSN` is invalid for durable root publish/checkpoint state.
- Required feature validation must fail closed before full `command_wal_v2`
  execution is enabled if a command-WAL directory is opened by code that decodes
  only the 60-byte pre-command-WAL meta body.
- `format.json` must use version 3 or newer when `required_features` contains
  `command_wal_v2`; putting required features in version 2 is invalid because
  older binaries would ignore unknown JSON fields and fail open.
- Meta-page tests cover `AppliedCommandLSN` encode/decode, durable-meta
  magic/version/body gating, alternating meta pages, paired root/frontier
  selection, and checksum validation over the complete durable body.

## 3.1.1 R3a Apply Metadata Logs

Durable R3a apply stores persist metadata beside the future Raft node state, not
inside `index.db`, `wal/`, or the value log. For the single-group Raft layout the
directory is:

```text
raftcluster/nodes/<node-id>/groups/<group-id>/apply/
```

The default file names are:

- `apply-progress-v1.log` for `raftapply.ApplyProgressStore`;
- `apply-results-v1.log` for `raftapply.ApplyResultStore`.

The parent path is intentionally narrow so the #3044 storage boundary can place
it under the node/group directory without changing the record format. These
files are part of the local Raft group storage set for backup/restore purposes,
but they are not part of the local command WAL and are not consensus-log bytes.
They record the applied-index and idempotency/result replay metadata that lets a
later Raft FSM recover after restart.

Each file starts with a 20-byte header:

```text
bytes[8] Magic     = "TDBR3A1\n"
u32      Version   = 2
u16      Kind      = 1 for progress, 2 for results
u16      HeaderLen = 20
u32      HeaderCRC = CRC-32/IEEE over bytes 0..15
```

Each appended frame has a 16-byte header followed by the payload:

```text
bytes[4] Magic      = "R3AF"
u16      Kind       = file kind
u16      Version    = 2
u32      PayloadLen
u32      FrameCRC   = CRC-32/IEEE over the first 12 header bytes plus payload
bytes    Payload
```

Progress payload:

```text
u64       ApplyTerm
u64       ApplyIndex
bytes[32] CommandDigestV1
u64       AppliedCommandLSN
bytes[32] LogicalDigestV1 // logical DB digest at this apply boundary
```

Result payload:

```text
u64       ApplyTerm
u64       ApplyIndex
bytes[32] CommandDigestV1
u64       AppliedCommandLSN
u64       HasExpectedCatalogVersion // 0 or 1; zero guard itself is valid
u64       ExpectedCatalogVersion    // original deterministic entry guard
u64       IdempotencyKeyLen
bytes     IdempotencyKey
u64       ResultStatusLen
bytes     ResultStatus
bytes[32] ResultCommandDigest
u64       DeterministicErrorCodeLen
bytes     DeterministicErrorCode
i64       AffectedCount
i64       MatchedCount
bytes[32] ResultDigest   // LogicalDigestV1 bytes when apply succeeded
bytes[32] ProgressLogicalDigestV1 // logical digest to repair missing progress
```

The v2 result record preserves the original catalog guard along with the
entry digest. An exact idempotent retry can reconstruct the original entry
after the current catalog version advances; a missing guard never authorizes
that replay. V2 decoders still accept a result payload without `MatchedCount`
by treating it as zero. File and frame v1 headers are not opened by the v2
reader; this pre-alpha format change requires rebuilding old group directories.

Open-time recovery scans complete frames and rebuilds in-memory lookup indexes.
Frame truncation, checksum mismatch, unsupported file or frame versions, kind
mismatches, malformed payloads, same-`ApplyEntryID` different-digest conflicts,
same-idempotency different-digest conflicts, non-increasing progress indexes,
and term-regressing progress records MUST fail closed. Gaps between progress
indexes MAY represent committed non-command Raft log entries. A duplicate
same-`ApplyEntryID`/same-digest frame MAY be treated as an idempotent append
retry and ignored after the first record.

Accepted records are appended after the store interface's preflight checks pass.
By default each accepted frame is fsynced before the in-memory store state is
advanced; test and benchmark code may explicitly disable that sync to isolate
CPU/allocation costs. New-file header creation also fsyncs the file and, where
supported, the parent directory. TreeDB is pre-alpha, so later binaries may
reject older metadata versions instead of migrating them.

## 3.2 Collection Document Payloads

### Native catalog incarnation records

The native immutable catalog implementation reserves these
ordinary system-tree keys:

- `collections/native/v1/next-incarnation`: next unused logical collection ID.
- `collections/native/v1/incarnation/<collection-name>`: the live name's ID.

Both values are exactly 16 bytes: ASCII `NCI1` at offsets 0–3, a kind byte
at offset 4 (`0` for an incarnation, `1` for the next counter), three zero
reserved bytes, and a nonzero big-endian `uint64` at offsets 8–15. Unknown
versions, wrong kinds, nonzero reserved bytes, zero IDs and truncated values
are invalid. These IDs are independent of physical root page IDs and WAL LSNs.

Creation consumes the current counter and advances it in the same complete
catalog publication as the metadata and name record. Rename moves the name
record without changing its ID. Drop removes the name record without reducing
the counter; recreating the same name gets a fresh ID. A counter equal to the
maximum `uint64` represents exhaustion and refuses further creation before
admission. Existing catalogs without identity records require an explicit
opening decision; a reader must not invent IDs from physical page IDs.

The standalone Mongo opener now selects the native immutable catalog through
the ordinary collection facade. It validates the whole catalog before serving
requests and refuses existing catalogs without these identity records, or with
unsupported domains. It never invents identities, converts an old directory in
place, or silently falls back to a different producer. For this pre-alpha
cutover, preserve the old directory, export through the binary that created it,
and reingest into a fresh directory with the new binary. There is no automatic
cross-version migration guarantee; see `docs/API_STABILITY.md`.

### 3.2.1 BSON-ordered scalar secondary-index keys (v2)

An index whose persisted metadata selects `bson-ordered-v2` is valid only for a
BSON collection. Metadata version 6 stores an optional ordered `components`
list of one through four `{field,direction}` members; direction is exactly `1`
or `-1`. An explicit ordered definition persists `components`. A field-only
legacy definition omits `components` on disk and a decoder treats it as one
ascending component named by `field`.
Its ordered-root entry key is the concatenation of those frozen BSON v2 scalar
components followed by one explicit BSON v2 document-ID suffix. The components
are the self-delimiting `0xb2` ascending or `0x4d` descending encodings defined
in `bson-index-key-codec-v2.md` (including the native binary `0x50` component
tag used for `TD1D` `templateV1KindBytes` / `[]byte` values, distinct from
UTF-8 string `0x30`); the suffix has its own marker, zero escaping,
and terminator. It is not a scalar component and does not participate in scalar
ordering. The suffix makes otherwise equal compound scalar keys unique per
document.

Missing fields and BSON null have distinct scalar components. Numerically equal
Int32, Int64, Double, and Decimal128 values have the same scalar component.
Unsupported BSON scalar values fail before a document or index mutation is
published. Compound components reject arrays rather than expanding multikey
entries. Unique indexes consequently treat equal normalized numeric values
as conflicts, while missing and null follow their distinct-key policy.

The persisted index `value_type` metadata, not a byte prefix or any inference
from entry bytes, selects both component and document-ID decoding and the range
bound construction. A v2 decoder never falls back to the legacy typed format,
and a legacy decoder never attempts v2 bytes. Wrong collection document format,
unknown value type, malformed/truncated v2 component or suffix, invalid escape,
or metadata/key mismatch MUST fail closed at create/open/recovery or query time
before returning a partial index result. Existing typed-v1 index metadata and
bytes remain on their legacy path.

Collection document payload encodings are defined separately in
`TreeDB/docs/spec/collections-document-formats.md`. In particular,
template-v1 collections store compact `TD1D` primary documents and persist the
template ID map in the collection-local `<collection>/templates` ordered root.

Column-store collections using the non-column retained-payload policy default to
`semantic-stream-v1`. Insert-batch publication stores compact semantic-stream
locators in the primary collection root and writes retained scalar streams into
the collection-local retained semantic-stream side root. Explicit
`retained_payload_encoding: "template-v1"` remains a supported compatibility
encoding for non-column retained payloads.

Semantic-stream-v1 retained payload bytes are durable ordered-root values. All
integer varints below use Go `binary.PutUvarint` encodings.

Primary collection root value (compact `crss2loc\0` format, default for live writes):

```text
bytes[9]   Magic = "crss2loc\0"
u64 BE     BlockID = monotonic non-zero per-collection side-root block ID
uvarint    Row = zero-based row ordinal inside that block
```

Legacy primary collection root value (`crss1loc\0`, retained for backward-compatible reads and local-scratch materialization):

```text
bytes[9]   Magic = "crss1loc\0"
bytes[32]  BlockKey = SHA-256 of the stored side-root block value bytes
uvarint    Row = zero-based row ordinal inside that block
```

Retained semantic-stream side root:

```text
Root name: <collection>/retained/semantic-stream-v1
Key:       u64 BE BlockID (8 bytes for crss2loc\0) or SHA-256 BlockKey (32 bytes for crss1loc\0)
Value:     StoredBlock
```

Live collection writes allocate 8-byte big-endian `uint64` block IDs from a
collection-wide atomic counter shared across all open handles and managers for
the same `(DB, collection)` pair. On first write or prepared-insert allocation
after reopen, the counter is lazily seeded with an `O(log N)` reverse-iterator
seek for the maximum existing 8-byte key in `<collection>/retained/semantic-stream-v1`,
ensuring strictly monotonic, collision-free block IDs across reopens,
concurrent handles, prepared batches, updates, and compaction while coexisting
cleanly with legacy 32-byte `crss1loc\0` entries. Blocks contain at most 2048
retained documents; single-row insert/update batches still produce one
side-root block and one primary locator per retained document.

Column-store publications also atomically maintain a mutation-safe physical row
locator root:

```text
Root name: <collection>/column/row-locator
Key:       exact primary document ID bytes
Value:
  bytes[4]   Magic = "CRL1"
  u64 BE     typed asset generation
  u64 BE     typed asset part ID
  u64 BE     zero-based row index
  u64 BE     applied command LSN
```

The value is exactly 36 bytes. Insert and replace publications co-publish the
primary root, typed manifest, and locator root so one snapshot cannot observe a
primary value with a locator from another generation. Delete publications write
an ordered-root tombstone for the document ID. Column asset compaction
atomically republishes the manifest and all live locators because it rewrites
their physical generation and row coordinates. Unknown magic, the wrong value
length, an overflowing row index, or invalid physical coordinates fail closed.

Metadata-only typed updates use `CRL2`: the same first 36 bytes (magic `CRL2`)
identify the current metadata row, followed by four big-endian u64 fields naming
the preserved full-row generation, part, row index and LSN. Total size is 68
bytes. The preserved generation and LSN must precede the metadata row. Repeated
updates retain one ordinary full row, never a chain of metadata rows. Scoring
uses the preserved coordinates; current materialization uses the metadata row.
Readers continue to accept CRL1. Fold emits ordinary full rows and CRL1 locators.

Raw side-root block value:

```text
bytes[9]  Magic = "crss1blk\0"
uvarint   RowCount
uvarint   PathCount

repeated PathCount times:
  uvarint   SegmentCount
  repeated SegmentCount times:
    uvarint   SegmentByteLength
    bytes     UTF-8 JSON object path segment
  uvarint   EntryCount
  repeated EntryCount times:
    uvarint   RowDelta
    uvarint   ValueByteLength
    bytes     Raw retained JSON scalar/object/array bytes for that path row
```

Paths are sorted by their dot-joined path key. Entries within each path are
sorted by row; the first `RowDelta` is the absolute row and subsequent
`RowDelta` values are deltas from the previous row. Retained root documents must
be JSON objects after declared column paths are removed.

Stored side-root block value:

```text
bytes[9]  Magic = "crss1blk\0"
...       Raw block body above
```

or, when compression is enabled, smaller than the raw block, and the raw block
is within the implementation compression limit:

```text
bytes[9]  Magic = "crss1zst\0" | "crss1lz4\0" | "crss1snp\0" | "crss1mlz\0"
uvarint   DecodedRawBlockByteLength
bytes     Compressed payload for the complete raw "crss1blk\0" block:
            - "crss1zst\0": standard ZSTD frame
            - "crss1lz4\0": raw LZ4 block (`lz4.CompressBlock` / `lz4.UncompressBlock`)
            - "crss1snp\0": Snappy block (`snappy.Encode` / `snappy.Decode`)
            - "crss1mlz\0": MinLZ block (`minlz.Encode(..., minlz.LevelFastestSIMD)` / `minlz.Decode`)
```

Stored-block codec selection follows `ColumnStoreConfig.TypedColumnSectionCompression`
(defaulting to ZSTD `crss1zst\0`; explicit `lz4` selects `crss1lz4\0`, `snappy`
selects `crss1snp\0`, `minlz` selects `crss1mlz\0`, and `none` stores raw `crss1blk\0`).
If the compressed wrapper is not strictly smaller than the raw block (or the raw block
exceeds the compression limit), encoders fall back to storing the raw `crss1blk\0` block.

Decoders must accept raw `crss1blk\0` blocks and all four compressed wrappers
(`crss1zst\0`, `crss1lz4\0`, `crss1snp\0`, and `crss1mlz\0`). Every compressed wrapper
decodes to one complete raw `crss1blk\0` block, and the decoded byte length must exactly
match `DecodedRawBlockByteLength`. For `crss1mlz\0`, decoders must pre-validate the
compressed payload via `minlz.IsMinLZ(payload)` before allocating decode output and fail
closed if the header is invalid, if the payload is not a MinLZ block (rejecting Snappy/S2
fallback frames), or if the claimed decoded length does not equal
`DecodedRawBlockByteLength` (preventing OOM DoS on malformed headers).

## 3.3 Collection Text Index Root Payloads

Collection text-index roots are ordinary ordered roots whose keys and values are
stored inline in B-tree leaves or, when the root storage policy selects it, as
existing value-log/split-leaf-log pointer-backed leaf values. Text roots do not
own a separate physical file class or GC domain.

The explicit-v1 text root payload contract is documented in
`collection-text-search.md`. The default-v2 production contract, v1 compatibility
boundary, and rollout rules are documented in `collection-text-v2-contract.md`;
this section records the canonical durable key/value bytes that have landed for
the M2 posting-block family. All integer varints below are Go `binary.PutUvarint` encodings unless
noted otherwise.

Text-v2 posting-block root name:

```text
<collection>/text-v2-posting-blocks/<indexName>
```

Posting-block keys sort by term, then first ordinal, then block identity:

```text
u8  KeyVersion = 2
u8  KeyKind    = 0x21  // text-v2 posting block
uvarint TermLen
bytes Term[TermLen]
u64 BlockStartOrdinalBE
u64 BlockIDBE
```

`BlockStartOrdinalBE` and `BlockIDBE` are non-zero. The key prefix through the
term bytes is the range-scan prefix for a single term. `BlockStartOrdinalBE` is
the first document ordinal stored in the value. `BlockIDBE` is non-zero and lets
future delta/micro-block writers and rewrite tooling publish multiple ordinary
root records for the same high-document-frequency term without rewriting one
large value per mutation.

Posting-block values contain scoring postings only; positions and offsets are
absent and belong to a separate positions lane if enabled by a later format.

```text
u8      ValueVersion  = 2
uvarint FormatVersion = 1
u8      BlockKind     // 1=sealed, 2=delta, 3=micro
u8      Flags         // bit 0 (0x01): has inline tight summary (MinFieldLength + MinDocumentID); all other bits 0
uvarint BlockStartOrdinal
uvarint BlockID

// exact summary / upper-bound metadata
uvarint FirstOrdinal
uvarint LastOrdinal
uvarint DocCount
uvarint MaxTermFrequency
uvarint FieldCount
uvarint MaxFieldTermFrequency[FieldCount]
u8      UpperBoundKind // 1=BM25F lane maxima
// optional tight summary extension (present iff Flags & 0x01 != 0)
uvarint MinFieldLength[FieldCount] // element-wise min field token length across block entries
uvarint MinDocumentIDLen
bytes   MinDocumentID[MinDocumentIDLen] // lexicographically smallest document ID across block entries
uvarint EntryCount

// repeated EntryCount times
uvarint OrdinalDelta  // from previous ordinal; previous starts at BlockStartOrdinal-1
uvarint Generation
u8      EntryFlags    // currently 0
uvarint TermFrequency
uvarint FieldTermFrequency[FieldCount]

u32 PayloadCRC32BE // IEEE CRC-32 over all preceding value bytes, including ValueVersion
```

`ValueVersion=1` blocks from the M2/M4 pre-M5 format did not carry the trailing
checksum. Current decoders can still read them for exact exhaustive validation,
but M5 block-max skipping requires the checksum-protected `ValueVersion=2`
payload before trusting summary bytes for skip decisions.

Required validation/fail-closed invariants:

- `FormatVersion`, `ValueVersion`, key version, known kinds, and zero flags must
  be checked before use.
- `BlockStartOrdinal`, `BlockID`, `FirstOrdinal`, `LastOrdinal`, `DocCount`,
  `EntryCount`, and every entry `Generation`/`TermFrequency` are non-zero.
- key `(BlockStartOrdinal, BlockID)` must match the value identity.
- `FirstOrdinal == BlockStartOrdinal`, ordinals are strictly increasing, and a
  builder must reject duplicate document ordinals globally before splitting
  postings into blocks so duplicates cannot straddle block boundaries.
- `DocCount == EntryCount` and must not exceed the implementation maximum
  posting count per block.
- `FieldCount` is the text index field count. Every posting has exactly that
  many field-frequency lanes, and the lane sum equals `TermFrequency`.
- `PayloadCRC32BE` must match the preceding value bytes before a reader may use
  summary metadata for block-max skip decisions.
- `MaxTermFrequency`, `MaxFieldTermFrequency`, first/last ordinal, and doc count
  must exactly summarize the decoded entries.
- `UpperBoundKind=1` records per-field lane maxima that are admissible BM25F
  upper-bound inputs for non-negative BM25F weights. When `Flags & 0x01 != 0`,
  the summary also carries admissible lower bounds `MinFieldLength[FieldCount]`
  and `MinDocumentID` across the block's entries (including any subsequently
  superseded/tombstoned entries, so lower bounds over the superset remain sound
  for upper-bound tightening and equal-score tie-break skipping without reading
  norm or doc-map blocks). Legacy blocks with `Flags == 0` omit these fields
  and fall back to norm/doc-map block lookups. A future scorer that cannot
  compute/validate an admissible block bound for a query must treat the block as
  unskippable and score exhaustively.
- Unsupported versions, checksum mismatches, flags, kinds, malformed varints,
  trailing bytes, key/value identity mismatches, field-count mismatches, corrupt
  summaries, or status generation/ordinal bounds violations make the root
  corrupt for text-v2 inspection and must fail closed.

Text-v2 optional positions root name:

```text
<collection>/text-v2-positions/<indexName>
```

The positions root is format-only unless the text index was created with
`StorePositions=true`. It remains an ordinary ordered root using the text index
root storage policy; inline values and value-log pointer-backed values are
managed by normal TreeDB root/value-log maintenance. Posting scoring blocks do
not contain positions or offsets.

Position keys identify one current-or-historical document ordinal and term:

```text
u8  KeyVersion = 2
u8  KeyKind    = 0x22  // text-v2 position/detail payload
u64 OrdinalBE
uvarint TermLen
bytes Term[TermLen]
```

Position values are versioned and fail closed. New writers use value version 2;
readers still accept legacy value version 1 for pre-alpha fixtures.

Version 2 omits the duplicate term string already present in the position key,
retains an independent key/value term binding via the exact term length plus a
40-bit SHA-256 fingerprint, and delta-codes strictly increasing positions:

```text
u8      ValueVersion  = 2
uvarint FormatVersion = 1
uvarint Ordinal
uvarint Generation
uvarint TermLen
bytes[5] TermFingerprint40  // first 5 bytes of SHA-256(term)
uvarint FieldEntryCount

// repeated FieldEntryCount times, sorted by field index
uvarint FieldIndex
uvarint FieldTermFrequency
uvarint PositionCount
uvarint FirstPosition
uvarint PositionDelta[PositionCount-1]
uvarint OffsetCount
repeated OffsetCount: uvarint Start, uvarint End
```

Legacy version 1 values include the full term string and absolute positions:

```text
u8      ValueVersion  = 1
uvarint FormatVersion = 1
uvarint Ordinal
uvarint Generation
uvarint TermLen
bytes   Term[TermLen]
uvarint FieldEntryCount

// repeated FieldEntryCount times, sorted by field index
uvarint FieldIndex
uvarint FieldTermFrequency
uvarint PositionCount
uvarint Positions[PositionCount]
uvarint OffsetCount
repeated OffsetCount: uvarint Start, uvarint End
```

Validation invariants:

- key/value ordinal and term must match, and ordinal/generation must be non-zero
  and within the text-v2 status snapshot;
- field indexes are strictly increasing and within the index field list;
- `FieldTermFrequency` is non-zero, `PositionCount == FieldTermFrequency`, and
  positions are strictly increasing within each field;
- offsets are absent when `StoreOffsets=false`, or have exactly one
  non-negative `end >= start` offset per position when `StoreOffsets=true`;
- detailed/compact materialization validates only returned final results, while
  score-only search does not read this lane.

Unsupported versions, malformed varints, trailing bytes, missing final-result
payloads for positions-enabled indexes, generation/key/value mismatches, field
frequency mismatches with the scoring posting, corrupt positions/offsets, or
entries present for an index without `StorePositions` make the text-v2 positions
lane corrupt and must fail closed when inspected or when detailed materialization
needs the affected payload.

### Text-v2 generations status record

Each text-v2 index persists one canonical status record in
`<collection>/text-v2-generations/<indexName>` at key:

```text
u8  KeyVersion = 2
u8  KeyKind    = 0x01  // text-v2 status
```

Status value encoding (all integer varints are Go `binary.PutUvarint`):

```text
u8      ValueVersion  = 1
uvarint FormatVersion = 1
uvarint RootGeneration
uvarint StatsGeneration
uvarint DocMapGeneration
uvarint NormGeneration
uvarint TermGeneration
uvarint NextOrdinal
uvarint LiveDocuments
uvarint DeletedDocuments
uvarint SealedPostingBlocks
uvarint MicroPostingBlocks
uvarint DeltaPostingBlocks
uvarint StalePostings
```

Validation invariants:

- `ValueVersion`, `FormatVersion`, and trailing bytes are validated strictly;
- `RootGeneration` and all component generations are non-zero, and no component
  generation may exceed `RootGeneration`;
- `NextOrdinal` is non-zero and `LiveDocuments + DeletedDocuments <= NextOrdinal - 1`;
- `SealedPostingBlocks + MicroPostingBlocks + DeltaPostingBlocks` must not
  overflow `uint64`;
- `StalePostings` tracks the exact count of obsolete posting entries remaining
  in `<collection>/text-v2-posting-blocks/<indexName>` (counting each unique
  term across all fields of an updated or deleted document once);
- full storage inspection (`TextIndexStorageStats`) fails closed with
  `ErrTextIndexStorageCorrupt` if scanned sealed/micro/delta posting-block
  counts disagree with status; full rewrite planning (`RewriteTextIndex`)
  additionally fails closed if scanned stale postings disagree with
  `StalePostings`.

### Text-v2 rewrite/merge records

Text-v2 rewrite/merge maintenance does not introduce another durable file or GC
format. `Collection.RewriteTextIndex` publishes ordinary ordered-root deltas to
existing v2 roots:

- old posting-block keys are deleted or overwritten in
  `<collection>/text-v2-posting-blocks/<indexName>`;
- retained live postings are written as sealed posting-block values with the
  same key/value format above;
- term `PostingBlockCount` values are updated or removed in
  `<collection>/text-v2-terms/<indexName>`;
- deleted-document docID/docmap/norm tombstones can be removed from their normal
  roots after stale postings are gone;
- `<collection>/text-v2-generations/<indexName>` receives a new status record
  with an advanced root/term and, when tombstones are purged, docmap/norm
  generation, exact post-rewrite sealed/micro/delta posting-block counts, and
  `StalePostings = 0`.

Consequently, old inline values or `value_vlog`/leaf-log pointer-backed payloads
are reclaimed only by normal TreeDB reachability and maintenance after snapshots
that can still see the old roots have released. There is no text-block GC
manifest, side file, or asset namespace.

## 4. Value Pointer Encoding (`page.ValuePtr`)

Base struct:

```text
u64 Offset
u32 Length
u32 FileID
```

Semantics:

- `FileID` identifies the value-log segment.
- `Offset` points to `record_start + 4` (immediately after record CRC field).
- `Length` stores record length hint plus packed flags.

The decoded record-length hint is measured from `Offset`: it excludes the
four-byte leading CRC. The same unit applies when a zero hint is resolved from
the record header. A physical record occupies this decoded length plus four
bytes; storage maintenance must include that CRC when comparing live bytes
with physical file or chunk sizes. This distinction does not change the encoding.

Leaf-generation reachability accounts for lengths from the live tree pointer or
from its snapshot-retained leaf record. The record-length index held by the
writer and its persisted `.lenidx` output do not affect the plan. A missing
or unreadable referenced leaf source remains a planning error. A plan can
reuse a checked extent from its retained physically sealed file when validating
later references to that file. Physically writable sources still use the
original readability barrier and a fresh extent check on a physical read.

### 4.1 FileID layout

`FileID` uses a marker bit and packed segment id:

- bit 31 set => value-log pointer (`IsValueLogFileID=true`),
- remaining 31 bits encode `(lane, seq)`:
  - lane bits: 8
  - sequence bits: 23

Limits:

- max lane id: 255
- max seq per lane: 8,388,607

### 4.2 `Length` bit packing

Flags:

- compressed marker bit: `0x80000000`
- grouped marker bit: `0x40000000`

Grouped pointer sub-index bits:

- low portion: bits `29..26`
- extra bit: bit `31` contributes one sub-index bit
- high portion: bits `25..24`
- top portion: bit `23`
- total encoded sub-index range: `0..255`

Record-length hint:

- grouped pointers keep a best-effort 23-bit record-length hint.
- max encodable grouped record length hint: `0x007fffff`.
- if record is larger, hint is set to zero and reader uses record header length fields.

### 4.3 Packed on-disk `ValuePtr`

Some leaf encodings optionally store packed pointer payloads:

```text
u32 Offset32
u32 Length
u32 FileID
```

- Packed size: 12 bytes.
- Requires offset to fit in `u32`.

## 5. Leaf Page Encodings

All leaf pages use slotted-page mechanics (header + directory + payload heap).

Leaf encoding flags in page header:

- `0x8000`: leaf prefix compression enabled
- `0x4000`: leaf columnar encoding enabled
- `0x2000`: prefix v2 compact header enabled
- `0x1000`: packed `ValuePtr` payload enabled
- `0x0400`: columnar v2 layout enabled
- `0x0040`: native per-entry `EntryRevision` metadata enabled

Entry flags in payload (node flags) include inline/pointer/tombstone semantics.

### 5.1 Plain leaf entry

```text
u16 KeyLen
u32 ValueLen        // ignored for pointer entries
u8  EntryFlags
bytes Key
bytes Value | ValuePtr(16) | PackedValuePtr(12)
u64 EntryRevisionLE // present only when page flag 0x0040 is set
```

### 5.2 Prefix-compressed leaf v1

```text
u16 SharedPrefixLen
u16 SuffixLen
u32 ValueLen
u8  EntryFlags
bytes KeySuffix
bytes Value | Pointer
u64 EntryRevisionLE // present only when page flag 0x0040 is set
```

### 5.3 Prefix-compressed leaf v2

```text
u8 SharedPrefixLen8
u8 SuffixLen8
u8 EntryFlags
(optional) u16 SharedPrefixLen16 + u16 SuffixLen16 when both 8-bit lengths are 0xFF
(optional) uvarint ValueLen for inline non-tombstone values
bytes KeySuffix
bytes Value | Pointer
u64 EntryRevisionLE // present only when page flag 0x0040 is set
```

Notes:

- Pointer/tombstone entries omit inline value length field.
- Restart interval for prefix reconstruction: 16 entries.

### 5.4 Columnar leaf encodings

Columnar v1 stores a compact per-entry header and keeps the key after the
entry's visible value/pointer bytes:

```text
u16 KeyLen
u32 ValueLen        // ignored for pointer entries
u8  EntryFlags
bytes Value | ValuePtr(16) | PackedValuePtr(12)
bytes Key
u64 EntryRevisionLE // present only when page flag 0x0040 is set
```

Columnar v2 stores per-entry metadata in top-of-page columns:

```text
u16 KeyOff[Count]
u16 ValOff[Count]
u8  Flags[Count]
u64 RevisionLE[Count] // present only when page flag 0x0040 is set
bytes ValueBlob
bytes KeyBlob
```

### 5.5 Columnar + prefix v2

```text
u16 KeyOff[Count]
u16 ValOff[Count]
u8  Flags[Count]
u16 PrefixLen[Count]
u64 RevisionLE[Count] // present only when page flag 0x0040 is set
bytes ValueBlob
bytes KeySuffixBlob
```

Keys reconstruct using previous key prefix within restart blocks. Point search
may compare the final eight bytes numerically when the target and restart key
have equal lengths of at least eight bytes and identical bytes before that
suffix. Every decoded successor must preserve that common prefix and key length:
its prefix length reaches the suffix boundary, is no longer than the previous
key, and its encoded suffix exactly completes the key. A length or prefix change
restarts the generic lexicographic scan; malformed directory/prefix bounds still
fail as corruption. Prefix bytes are arbitrary, including binary and long keys.
This is an in-memory search optimization; the stored encoding is unchanged.

After successful search on the same immutable node, value-only point access can
read `ValOff`, `Flags`, and optional `RevisionLE` without reconstructing the key.
Value and pointer lengths and revision bounds retain their existing validation.
Key-bearing views still reconstruct into node-owned scratch with their existing
lifetimes.

### 5.6 Target raw-KV entry revisions

Target entry revisions are native entry metadata for raw key/value leaves.
They are enabled per leaf by page header flag `0x0040`. When the flag is clear,
all entries in that page decode as revision `0`. When the flag is set, every
entry in the page carries one fixed-width little-endian `u64` revision:

- plain, legacy-prefix, prefix-v2, and columnar-v1 leaf entries store the
  revision directly after the visible key/value or pointer bytes for that entry;
- columnar-v2 leaves store `RevisionLE[Count]` immediately after `Flags[Count]`;
- columnar+prefix-v2 leaves store `RevisionLE[Count]` immediately after
  `PrefixLen[Count]`.

- A live raw-KV entry may carry an `EntryRevision` token. Older entries without
  revision metadata decode as revision `0` until the format gate requires
  revision support. Revision `0` is a legacy/no-revision sentinel and is not a
  valid assignment for new mutations once versioned reads are advertised.
- Revision metadata must be stored with the visible entry data path. A per-write
  system-root sidecar, separate persistent revision map, or adapter-private
  metadata tree is not an accepted storage format for this feature.
- The stored revision is the mutation revision assigned from the directory's
  shared raw-KV revision domain. The active write authority may use command-WAL
  LSN, backend commit sequence, cached mutation sequence, or future Raft apply
  identity only if that source is seeded above the durable revision floor
  selected with the current roots. Leaf readers decode the stored token; they do
  not infer it from page position, file offset, or a second root.
- The format must persist the raw-KV revision floor/`MaxEntryRevision` in the
  same root/meta selection that publishes the entries covered by it. This is
  directory metadata, not a per-write sidecar tree.
- Inline values and value-log pointer entries must both carry revisions without
  exposing revision bytes through ordinary `Get`, iterator, or `GetMany` value
  APIs.
- Tombstones and range deletes must hide older revisions. A delete followed by a
  reinsert creates a later live revision.
- Leaf split, rebuild, prefix compression, columnar encoding, packed-pointer
  encoding, bulk/cold build, compact/vacuum, and split leaf-log storage must
  preserve revision metadata for live entries.
- Readers must validate revision metadata bounds before slicing or allocating.
  Unsupported revision encodings, impossible lengths, truncated metadata, and
  inconsistent pointer/value layout fail closed as page corruption.
- The revision lookup path for a visible entry must be the same leaf/memtable
  lookup that found the value. A second ordered-root lookup is not allowed for
  the target API because it regresses raw write/read performance.

## 6. Internal Page Encodings

Internal encoding flags:

- `0x8000`: prefix-compressed restart-point internal page stream enabled
  (`internalPrefixCompressedFlag`; shares bit with `leafPrefixCompressedFlag`,
  disjoint by `PageType`; enabled by default in production profiles)
- `0x1000`: compact child reference encoding enabled alongside `0x8000`
  (`internalCompactChildRefsFlag`; shares bit with `leafPackedValuePtrFlag`,
  disjoint by `PageType`; enabled by default in production profiles)
- `0x0800`: base-delta enabled (mutually exclusive with `0x8000` and `0x0080`)
- `0x0200`: delta width `u16` (otherwise `u32`, only with `0x0800`)
- `0x0100`: exact fence bounds persisted (only with `0x0800`)
- `0x0080`: leaf-log child references (`internalLeafLogRefsFlag`; combinable
  with `0x8000` and `0x1000`)

### 6.1 Plain internal entry

```text
u16 KeyLen
u64 ChildPageID
bytes Key
```

### 6.2 Base-delta internal entry

```text
u16 SuffixLen
u16|u32 ChildDelta
bytes KeySuffix
```

With footer payload:

```text
bytes lowFence
bytes highFence
bytes sharedPrefix
u16 lowLen
u16 highLen
u16 prefixLen
u64 baseChildID
```

Child page id reconstructs as `baseChildID + ChildDelta`.

### 6.3 Leaf-Log Child Refs (IndexOuterLeavesInValueLog)

When `Options.IndexOuterLeavesInValueLog` is enabled, the default B+Tree leaf
placement is persistent value-log records. Roots with a pager leaf policy
store their leaf pages in `index.db`. Internal pages still live in
`index.db`.

Internal pages that point at leaf-log records use an explicit child-ref entry
layout:

```text
u16 keyLen
u32 fileID
u64 offset
u32 recordLengthHint
u16 subIndex
bytes key
```

Notes:

- Roots remain normal pager page IDs; a single leaf-log leaf is represented by a
  one-child internal root page.
- `recordLengthHint` is best-effort. A zero hint means readers should consult
  the value-log record header.
- `subIndex` identifies the leaf page within a grouped value-log frame.
- Current builders keep leaf-log children on internal pages that contain only
  leaf-log child refs. Base-delta page-child encoding is disabled for these
  pages.

### 6.4 Prefix-Compressed Internal Pages (`0x8000` / `0x1000`)

When `Options.IndexInternalPrefixCompression` is enabled (default in production
profiles), non-empty internal pages use `0x8000` (`internalPrefixCompressedFlag`)
with a restart-point directory, a forward-growing key-before-childRef entry
stream, optional compact child-reference metadata (`0x1000`,
`internalCompactChildRefsFlag`), and a 4-byte footer tail:

```text
[0..16)                  PageHeader (Flags includes 0x8000; optionally 0x1000 and/or 0x0080)
[16..streamStart)        Restart directory: numRestarts * u16 LE stream byte offsets
[streamStart..streamEnd) Forward-growing entry stream
[streamEnd..metaStart)   Free gap bytes (live-byte accounting reports FreeSpace = metaStart - streamEnd)
[metaStart..4092)        Compact child-ref metadata section (metaSize bytes; 0 when 0x1000 is clear)
[4092..4096)             Footer tail: u16 LE streamEnd, u16 LE metaSize
```

Restart interval and stream bounds:

- `internalPrefixRestartInterval = 16`.
- `numRestarts = ceil(count / 16)` (0 when `count == 0`).
- `streamStart = 16 + numRestarts * 2`, `metaStart = 4092 - metaSize`.
- Each restart directory entry `r` stores the `u16 LE` byte offset of entry
  `r * 16` within `[streamStart, streamEnd)`.

Entry stream format (key stored before child reference to allow binary search on
restart points and early-exit prefix scans without decoding child refs):

- Restart entry (`i % 16 == 0`):
  `uvarint(keyLen) || keyBytes[keyLen] || childRef`
- Non-restart entry (`i % 16 != 0`):
  `uvarint(sharedLen) || uvarint(suffixLen) || suffixBytes[suffixLen] || childRef`
  where `sharedLen` is the byte prefix shared with entry `i-1`.

Child reference encoding (`childRef`):

- **Uncompressed child refs (`0x1000` clear, `metaSize == 0`)**:
  - Page child (`0x0080` clear): fixed `u64 LE childPageID` (8 bytes).
  - Leaf-log child (`0x0080` set): fixed 18-byte `LogRecordRef` (`u32 fileID`,
    `u64 offset`, `u32 recordLengthHint`, `u16 subIndex`).
- **Compact page child refs (`0x1000` set, `0x0080` clear)**:
  - Metadata section (`metaSize == 8`): `u64 LE baseChildID` (minimum child page
    ID on the page).
  - Restart entry (`i % 16 == 0`): `uvarint(childPageID - baseChildID)`.
  - Non-restart entry (`i % 16 != 0`):
    `uvarint(zigzag64(int64(childPageID) - int64(prevChildID)))`.
- **Compact leaf-log child refs (`0x1000` set, `0x0080` set)**:
  - Metadata section (`metaSize == 2 + numFiles * 4`): `u16 LE numFiles`
    followed by `numFiles` `u32 LE fileID` entries forming a page-local file-ID
    table.
  - Per-entry decode state (`prevOffset`, `prevLenFlags`, `prevLen24`) resets to
    `0` at every restart entry (`i % 16 == 0`).
  - Encoded entry: `u8 tag` followed by optional fields in order:
    - `tag & 0x0F`: inline file table index `0..14`; `0x0F` indicates a
      following `uvarint(fileIdx)`.
    - `tag & 0x10`: if set, `uvarint(subIndex)` follows (otherwise `0`).
    - `tag & 0x20`: if set, `u8 lenFlags` (upper 8 bits of `RecordLengthHint`)
      follows (otherwise reuses `prevLenFlags`).
    - `tag & 0x40`: if set, `uvarint(len24)` (lower 24 bits of
      `RecordLengthHint`, `<= 0x00FFFFFF`) follows (otherwise reuses
      `prevLen24`).
    - Offset: `uvarint(offset)` at restart entries, or
      `uvarint(zigzag64(int64(offset) - int64(prevOffset)))` at non-restart
      entries.

Validation rules:

- Any page with `metaStart < 16`, `streamEnd > metaStart`,
  `streamStart > streamEnd`, mismatched `metaSize`, out-of-range restart
  offsets, varint key/suffix lengths exceeding remaining stream bytes,
  `sharedLen > len(prevKey)`, or out-of-range `fileIdx` fails closed with
  `ErrCorruptedNode`.

The `system_pager_leaves` required feature is a fresh-store choice. New
`command_wal_relaxed` or `no_wal_fast`, unclustered MongoDB gateway stores with
ordinary document formats (`bson`, `json`, or `template-v1`, without typed
storage) select it.
`Options.FreshSystemPagerLeaves` also selects it when creating a TreeDB store
with `IndexOuterLeavesInValueLog`. In this layout the system
tree's leaves are ordinary pager pages in `index.db`. User and collection
roots keep their own storage policy. Value pointers within system leaves keep
the same format and durability dependencies.

System publication, WAL replay, index vacuum, and value-log rewrite use the
persisted system-leaf policy. Online leaf-generation packing also uses it
when staging and publishing updated collection descriptors. Packing external
collection leaves in a store with pager-backed system leaves therefore keeps
those descriptors in `index.db`. Stores without the feature continue to append
outer system leaves to `leaf_vlog` when outer-leaf mode is enabled. Vacuum
flushes and registers those appends before resource capture. Older binaries
reject the required feature before modifying an opted-in store.

The optional `relaxed_standalone_ext4_wal_stream` format field records a
creation policy for fresh native standalone gateway stores with ordinary
document formats (`bson`, `json`, or `template-v1`, without typed storage)
opened with `command_wal_relaxed` on Linux ext4. The same gateway role uses stream WAL
segments when the opened segment is on an identified ext4 mount. Existing
occupied segments are opened according to their physical container, and data
and namespace synchronization follow the selected segment's existing rules.
The field can be ignored by readers that support both WAL containers.

## 7. Value-Log Record Format

Each value-log record is:

```text
u32 CRC32
u8  Version         // currently 1
u8  Flags           // bit0 = grouped record
u16 Reserved
u64 RID             // 0 for grouped container record
u32 ValueLen
bytes Payload[ValueLen]
```

`Offset` in `ValuePtr` points to header byte after CRC (`Version`).

### 7.1 Grouped payload frame format

When grouped flag is set, payload starts with frame header:

```text
u8  FrameVersion    // currently 1
u8  FrameFlags      // bit0 = compressed, bit1 = encrypted
u8  K               // 1..255
u8  Reserved        // codec id: for dictID=0 block codec; for dictID!=0: 0=ZSTD, 2=LZ4
u64 DictID
u64 RID[K]
u32 Offsets[K+1]
bytes FramePayload
```

- `Offsets` are monotonic and define raw value slices.
- `FrameFlags` bit 0 (`FrameFlagCompressed = 1 << 0`) indicates compressed
  `FramePayload`; bit 1 (`FrameFlagEncrypted = 1 << 1`) indicates AEAD-encrypted
  `FramePayload` (compress-then-encrypt: on write, optional compression runs
  before encryption; on read, decryption runs before decompression).
- Encrypted `FramePayload` layout is `[u32 LE key_id || nonce (12B) || ciphertext || tag (16B)]`
  (32 bytes overhead for AES-256-GCM). Full AEAD AAD binds `key_id` plus the
  canonical value-log identity:
  `u32 LE key_id || "vlog" (4B) || u32 LE file_id || u64 LE frame_offset`,
  where `frame_offset` is the record start byte offset (at `CRC32`).
  Readers must fail closed on missing key ring, unknown `key_id`, or AEAD
  authentication failure.
- `DictID` selects dictionary for dict-compressed payloads.
- For compressed non-dictionary block frames (`DictID=0`), `Reserved` stores
  the block codec id:
  - `1`: Snappy
  - `2`: LZ4
  - `3`: Zstandard
  - `4`: Zstandard 4-lane byte-plane split (`BlockCodecZSTDByteSplit4`).
    Given `rawLen = Offsets[K]`, an empty payload (`rawLen == 0`) requires an
    empty `FramePayload`, and `0 < rawLen < 4` is invalid. For `rawLen >= 4`,
    let `elems = rawLen / 4` and `tail = rawLen % 4`; `FramePayload` is:
    ```text
    u8    Flags             // bits 0..3 = plane_mask (bit p = 1 iff plane p is ZSTD-compressed)
                            // bit 4     = rot1 (1 iff each LE u32 was rotated left 1 bit before splitting)
                            // bits 5..7 = reserved (must be 0)
    Plane[0..3]             // 4 planes in MSB-first order: plane 0 (MSB) .. plane 3 (LSB)
    bytes Tail[rawLen % 4]  // raw trailing bytes when rawLen is not a multiple of 4 (0..3 bytes)
    ```
    - Each `Plane[p]` (`p = 0, 1, 2, 3`) is encoded according to bit `p` of `Flags`:
      - If `Flags & (1 << p) != 0` (compressed plane): `u32 LE comp_len`
        followed by `comp_len` bytes of a standard Zstandard frame that
        decompresses to exactly `elems` bytes.
      - If `Flags & (1 << p) == 0` (uncompressed passthrough): `elems` raw bytes
        directly with no length prefix.
    - Reconstruction (unsplit) writes each 4-byte element `i` (`0 <= i < elems`)
      at `raw[4*i : 4*i+4]`:
      - When `rot1 == 0`: `raw[4*i] = p3[i]`, `raw[4*i+1] = p2[i]`,
        `raw[4*i+2] = p1[i]`, `raw[4*i+3] = p0[i]`.
      - When `rot1 == 1`: form `u = (u32(p0[i])<<24) | (u32(p1[i])<<16) | (u32(p2[i])<<8) | u32(p3[i])`,
        rotate right by 1 bit (`rotl32(u, -1)`), and write `u` as little-endian
        `u32` (grouping all 8 IEEE-754 float32 exponent bits into plane 0).
    - If `tail > 0`, the final `tail` bytes of `FramePayload` are copied verbatim
      to `raw[rawLen-tail : rawLen]`.
    - Readers must fail closed if reserved flag bits (`0xE0`) are non-zero, any
      plane length exceeds the remaining payload, any compressed plane
      decompresses to a length other than `elems`, or trailing bytes do not
      match `tail` exactly.
  - `5`: MinLZ (`BlockCodecMinLZ`).
    `FramePayload` is a single MinLZ block encoded at `minlz.LevelFastestSIMD`
    (maximum raw block size `minlz.MaxBlockSize` = 8 MiB; larger raw frames fall
    back to uncompressed storage).
    - Given `rawLen = Offsets[K]`, an empty payload (`rawLen == 0`) requires an
      empty `FramePayload`.
    - Before allocating decode output or invoking `minlz.Decode`, readers must
      validate the block header via `minlz.IsMinLZ(FramePayload)` and fail
      closed with corruption if the header is invalid, if the payload is not a
      MinLZ block (rejecting Snappy/S2 fallback frames), or if the claimed
      decoded length does not equal `rawLen` exactly (preventing OOM DoS on
      malformed headers).
    - Readers must also fail closed if `minlz.Decode` returns an error or
      produces a decoded length other than `rawLen`.
- For compressed dictionary frames (`DictID!=0`), `Reserved` selects the
  dictionary codec:
  - `0`: Zstandard dictionary compression (default / backwards-compatible)
  - `2`: LZ4 dictionary compression (`CompressBlockWithDict` / `UncompressBlockWithDict`
    using the `DictID` dictionary bytes as prefix history; raw length comes from `Offsets[K]`)
  Readers must fail closed on unknown non-zero codec ids.

Raw grouping policy changes do not change this frame encoding. Ordinary raw
batches protected by the cached journal or public command WAL cap K by the
largest encoded value and the configured normalized
block byte target; see [durable raw-frame read cost](value-log-lifecycle.md#13-durable-raw-frame-read-cost).
Single oversized values, WAL-off benchmark ingest and dedicated split-leaf lanes retain
their respective policies. Readers still verify the complete persisted record
CRC before selecting a subvalue.

Ordinary cached user-value batches selected for non-dictionary block compression
under `Compression=auto` and `AutoPolicy=balanced` also cap each frame at 32 KiB
of decoded value payload. The writer uses the actual encoded value lengths,
preserves the selector's K ceiling, and allows an oversized value as a singleton.
RID/offset tables and record headers are outside this payload bound. Prepared
workers and direct appends use the same contiguous frame boundaries, including
when compression is rejected and the frame is stored raw.

Recognized retained JSON/template/semantic streams, template-enabled lanes,
dedicated leaf-log lanes, explicit block/dictionary modes, size/throughput
policies and selected raw batches retain their existing grouping policies.
This is an ingestion policy: existing files and maintenance rewrite, which can
group up to 4 MiB of raw payload, retain their formats and remain readable.
See [compressed grouping tradeoffs](value-log-lifecycle.md#10-ordinary-compressed-frame-read-cost).

For native COW flushes, `PrepareBuild` may encode value-log frames referencing
a newly trained staged bootstrap dictionary (`DictID != 0`) before that
dictionary is visible in `SystemRootPageID` on prior snapshots, because the
accompanying `RootPublicationBuildGroup` commits both the referencing
collection roots and the staged system-B-tree dictionary operations
(`dict/bytes/<id>`, active dictionary id) in one atomic backend commit. If
execution is interrupted before that backend commit completes, no durable root
references those trailing value-log frames and reopen ignores them cleanly;
once committed and checkpointed, reopen resolves `DictID` from `SystemRootPageID`.

### 7.2 Compact split-leaf payload format

When TreeDB writes outer leaf pages into the split `leaf_vlog` directory, it
may store them in a compact canonical payload format instead of persisting the
entire raw `4096`-byte page image. This format is used only for split
`leaf_vlog` segments, not for generic lane-255 value-log files in `value_vlog`.

Compact payload layout:

```text
u8  Magic[8]        // 8a 4c 46 50 47 01 91 3c
u16 PrefixLenLE
u16 SuffixLenLE
bytes Prefix[PrefixLen]
bytes Suffix[SuffixLen]
```

Semantics:

- `Prefix` is the live byte range from the start of the page through the end of
  the top metadata/directory region.
- `Suffix` is the live byte range from the first heap byte through the end of
  the page.
- The bytes between them are the free gap of the slotted page and are omitted
  from the stored payload.

Reconstruction rules:

- decoder allocates a full `4096`-byte page buffer,
- copies `Prefix` at the start,
- copies `Suffix` at the end,
- zero-fills the omitted middle gap.

Encoding rules:

- only valid leaf pages may use this compact format,
- the canonical compact encoding zero-fills the omitted gap and recomputes the
  page checksum before storing `Prefix` and `Suffix`,
- if compact encoding is not smaller than the raw page, TreeDB stores the raw
  page payload instead.

#### Split-leaf generation manifest

The split-leaf generation manifest is a version-2 JSON document stored under
`leaf_vlog/`. In addition to the current/next generation IDs and generation
records, it contains the required non-zero `manifest_revision`. The revision
identifies the immutable physical manifest replacement, not merely the logical
current generation: every successful rewrite increments it, including GC,
reconcile, and offline-vacuum rewrites that leave `current_generation_id`
unchanged.

Version 1 and version-2 documents with a zero revision are deliberately
incompatible in this pre-alpha format. Open fails with the typed incompatible
manifest error; TreeDB does not infer a revision or migrate the file in place.
Empty, truncated, malformed, or structurally invalid documents also fail open.

On platforms with retained-directory relative operations (Linux/macOS,
`leafGenerationManifestStable`), stable replacement persists only immutable
`leaf_vlog/manifest.durable.<revision>.json` revisions (it does not create or
maintain `leaf_vlog/manifest.json`). Each replacement creates the new immutable
revision file via `O_CREATE|O_EXCL` relative to the retained `leaf_vlog`
directory, writes and syncs it through its exact handle, verifies the linked
child is the same physical object, and syncs that exact parent directory once.
The returned stable resource token binds the SHA-256 digest of the exact
version-2 bytes and uses `manifest_revision` as its immutable generation.
Durable-root publication consumes that exact stable token in
`DependencyManifestV1`. On compatibility platforms without retained-directory
relative operations (such as Windows, `leafGenerationManifestCompatibility`),
TreeDB persists `leaf_vlog/manifest.json` via temporary file creation and
rename. Independent durable-root dependency syncs
(`StableResourceSet.SyncThrough`), distinct directory namespace stabilizations
(`StabilizeStableNamespaceTokens`), and multi-segment advisory `.lenidx`
rebuild syncs may execute concurrently across distinct handles/directories when
`durabilitycut` is disabled, preserving deterministic error ordering and strict
sequential execution when `durabilitycut` is enabled. When `durabilitycut` is
disabled and a successor requires a stable leaf-generation manifest replacement
(either an immutable bound revision or an operational manifest replacement on a
synchronous commit before a root inherits a manifest token), the producer
flushes and syncs the candidate's already-captured external dependency handles
sequentially before staging and syncing the replacement manifest revision;
both barriers complete before index data sync or any durable meta write (and a
dependency sync failure aborts before creating the replacement manifest),
avoiding same-directory journal/directory-lock contention while recording a
per-seal pre-sync flag separate from published-parent coverage so the publisher
skips redundant dependency syncs only when `durabilitycut` is disabled without
letting an unpublished seal claim published-parent coverage.

When destructive `LeafGenerationGC` runs with `DetachSealedCurrentWriters=true`
(enabled by `CompactStorage` `leaf-generation-gc` and `settle-leaf-generation-gc`
passes) or when `CompactStorage` seals the current writable generation without a
replacement rewrite writer, any multi-lane leaf-log worker parked on a sealed
generation flushes, syncs when strict sync is enabled, closes its handle, drops
matching sealed entries from pending created-segment registration, demotes the
segment from current-writable tracking, and clears its active path without
creating an empty successor file. Dry-run inspection never mutates or detaches
writer lanes; see [value-log lifecycle §5.1](value-log-lifecycle.md#51-periodic-whole-generation-leaf-reclamation).

On platforms with stable relative namespace support, uncaptured split-leaf
segment creation (`leaf_vlog/value-l*.log`) may defer its parent-directory
`fsync` and notify the backend so the same-directory manifest replacement
`fsync(leaf_vlog)` satisfies both entries; if a publication or checkpoint does
not run manifest replacement after a deferred leaf segment creation (or a
concurrent rotation advances past the sampled sequence), a fail-closed
pre-meta barrier syncs `leaf_vlog` before index/meta durability. Direct
stable-resource leaf capture continues to certify creation namespaces before
recording proofs. Writable `Open` also seeds the `index.db` namespace creation
proof on stable relative-namespace platforms so the first durable root
publication reuses and revalidates that proof without paying a directory sync
on the checkpoint path.

Under `ExternalCommandWAL` with strict sync (`command_wal_durable`), value-log
and outer-leaf segment rotations (`rotateValueLogMuHeldToSeqCapture`) flush
user-space buffers and defer the closed segment's `fdatasync` and parent
directory `fsync` rather than blocking background flush/rotation on immediate
device syncs:
- Captured outer-leaf rotations (`RotateToWithStableResources(..., false, ...)`)
  record `contentSynced=false` on the closed token so `StableResourceSet.SyncThrough`
  persists the closed segment once before durable root publication.
- Uncaptured value-log and leaf-log rotations (`RotateToWithSync(..., false)`)
  record the closed `(fileID -> path)` in the lane's deferred-sync map and mark
  deferred directory sync (or `NoteLeafLogDirSyncPending()` for leaf-log lanes)
  plus an independent atomic `vlogDeferredRotationSyncPending` flag so clean
  active-writer flags (for example after an intervening synchronous append on
  the successor segment) never mask pending rotated segments.
- Every durability boundary (`Checkpoint`, `Close`, `Sync`, `syncValueLogLane`,
  `detachLeafLogAppendLaneMuHeld`, and `FlushValueLogExternalRefs`) drains all
  pending deferred rotated segments and directory syncs fail-closed before any
  durable root publication or external-reference command-WAL acknowledgement.

An ordinary successor may reuse its inherited revision while the candidate's
external leaf files are covered by it. A successor that needs a new raw file
selects the replacement revision in its own dependency closure. The alternate
slot retains the immutable revision and digest it already selected.

Sealed segments may also have a rebuildable `.lenidx` length index.
The writer omits a fresh index with no entries. If an index already exists,
the writer replaces it even when the new table is empty.
An index save failure after publication may reach the configured `NotifyError`
callback. The published leaf and manifest remain authoritative, and `Close`
succeeds when its storage and cleanup operations succeed. An error reading a
raw leaf segment while rebuilding that index remains a storage error.

On relaxed (`!sync`) commits and on foreground durable command-WAL ordered-root
publications (where foreground durability is already established by the synced
Command WAL frame, outside explicit caller-requested synchronous root
finalization or recovery replay) whose durable root does not require a bound
manifest revision replacement, TreeDB updates the in-memory leaf-generation
manifest immediately and defers synchronous persistence of the operational
manifest replacement until the next non-deferred synchronous root finalization
(such as a non-command-WAL synchronous commit, explicit synchronous root
publish, or recovery replay sync), `Checkpoint`, `Close`, or admitted mutating
leaf-generation maintenance (`LeafGenerationPack` or non-dry-run
`LeafGenerationGC`). Advisory `.lenidx` persistence is likewise deferred until
`Checkpoint`, `Close`, or admitted `LeafGenerationPlan` / `LeafGenerationPack`.
Durable-root publication that binds `ResourceOuterLeafManifest` keeps its
synchronous immutable revision replacement path unchanged.

A prepared immutable revision may be abandoned only while no recoverable meta
slot can name it. Vacuum retains prepared revisions on failure because a
replacement-meta write may already have made them recoverable. For a proven
unpublished revision, cleanup releases its durable resource ownership. It
verifies the exact physical identity before deletion and restores
the prior compatibility view only when the view still names the abandoned
revision. A later view wins. Any ambiguous restore or cleanup poisons the live
handle rather than guessing.

Committed immutable revisions are reclaimed by `LeafGenerationGC` separately
from leaf-log segments. After any GC manifest replacements, GC captures fresh
current and both recoverable-root resource closures. The existing identity
registry excludes prepared and published resources; held snapshot generation
pins conservatively retain every matching revision. The current compatibility
revision is always retained. GC validates the complete exact-parent revision
inventory before deletion; it never selects revisions by age or a fixed count.
For destructive `LeafGenerationGC` calls that explicitly opt in via
`LeafGenerationGCOptions{ConvergeFallback: true}` (`!opts.DryRun`, writable
handle, `!nativeSemanticActive` unless authenticated with `db.privateCOWOwner`
through `SettleCompactStorageAfterReadBasisRefreshForPrivateCOW` under the COW
maintenance writer fence, serialized under `maintenanceMu`), if an
initial pass leaves unpinned dead generations in `retiring` solely because of
an older recoverable fallback root, GC converges the alternate durable meta
slot onto the current root using the existing durable publication path before
retrying reclamation, and refreshes conservative outer-leaf slot pins when
deleted records remain unpruned (and awaits bounded in-flight unpinned zombie
unlinks via `RemoveUnpinnedZombies` before pruning deleted manifest records);
ordinary backend `LeafGenerationGC`
(`ConvergeFallback: false`) retains existing fallback roots, and dry-run,
read-only, unauthenticated native-semantic backend `LeafGenerationGC`, and active
snapshot-pin exclusions remain unchanged so fallback recovery and held readers
stay valid. Separately, the cached private-COW leaf-maintenance slice (for
eligible command-WAL and NoWAL private-COW stores when not opted out, such as
outside `OpenExternalRecovery`) may perform exact-endpoint fallback convergence
under `flushMu` before or between maintained GC passes while preserving mutable
suffixes, newer frozen suffixes, and held readers (see
[value-log lifecycle](value-log-lifecycle.md#51-periodic-whole-generation-leaf-reclamation)). When
`VacuumIndexOffline` swaps a rebuilt `index.db` under the exclusive database
lock, it may also prune settled 0-logical-byte fixed command-WAL containers
once the replacement index is durably synced, while conservatively retaining
any non-empty or unvalidated WAL segments.
The existing generation-maintenance scheduler invokes this same whole-generation
collector independently of value rewrite and experimental leaf packing. This
changes collection scheduling, not manifest bytes, reachability rules, or deletion
authority. Independent cached leaf writers share a sequence reservation allocator;
a higher sequence reserved by another writer does not alone require rotation.
Unreserved external advances and explicit compaction retain their collision fences.
See [periodic leaf reclamation](value-log-lifecycle.md#51-periodic-whole-generation-leaf-reclamation)
for admission, retry cadence, observability and scan-cost limits.

Deletion uses an exact-parent private rename, validates the moved physical
identity, then unlinks and syncs that retained directory before committing the
delete lease. A rebound canonical name is preserved. An ambiguous identity,
namespace observation, or deletion sync poisons the live handle. Private
`manifest.gc.<sequence>.tmp` evidence left by an interrupted operation refuses
further revision reclamation instead of being treated as disposable by age.
The persistent version-2 JSON and dependency-manifest formats are unchanged.

`ManifestRevisionsTotal`, `ManifestRevisionsProtected`,
`ManifestRevisionsEligible`, `ManifestRevisionsDeleted`,
`ManifestRevisionBytesEligible`, and `ManifestRevisionBytesDeleted` report
revision files separately from segment counters. Deleted counts mean completed
durable unlink, including its directory sync. Dry-run reports eligibility and
performs no revision namespace mutation. Compatibility-only stores report
`ManifestRevisionGCUnsupported=true`, preserve legacy segment GC, and delete no
revision files. Losing required capabilities in a stable store returns an error.
These counters do not independently establish a storage bound.

Platforms without a retained-parent relative rename capability fail the
strict stable operation before creating a temporary file. The compatibility
replacement path returns no stable token; durable-root publication must not
accept it as certifying the strict namespace durability contract and fails
closed when that namespace obligation is required.

When vacuum appends system leaves, stable-manifest mode prepares one expanded
immutable revision before writing replacement metas and replaces inherited
manifest tokens in both replacement closures. Each closure independently binds
its physical leaf resources; an older exact revision cannot stand in for newly
appended files. This applies even when appends use an already-known file.

Compatibility-mode vacuum is allowed only when neither replacement closure
inherits an exact outer-leaf-manifest token. It persists the expanded
compatibility view before replacement metas and retains the physical leaf
resources without claiming an exact manifest token.

### 7.3 Typed Asset Manager, TCPA Typed-Row Assets, and Typed-Column Parts

Production typed-storage physical data is stored in typed asset manager segments
under the compatibility `column_assets` directory. These assets are
value-log-shaped durable payloads, but they are not ordinary row `value_vlog`
values and they are not split-leaf `leaf_vlog` records. Manifest/control roots
can live in B-tree/root metadata; typed-row payloads, typed-column part payloads,
and derived accelerator payloads such as marks, dictionaries, locators, and
aggregate metadata belong under the isolated typed asset manager namespace.

A collection namespace such as `events/column-assets` maps to:

```text
Dir/maindb/column_assets/events/column-assets/
  assets/segments/segment-000001.tca
  assets/indexes/
  prepared/
  quarantine/
  tmp/
```

Segment file names use `segment-%06d.tca`. Durable manifest part records
store typed `ColumnAssetRef` values containing kind, namespace, generation,
part id, segment file id, offset, length, and checksum. When encryption at rest
is enabled for the database directory, each `.tca` asset block is sealed after
encoding into an envelope:

```text
bytes Magic[4]      // "TCAE"
u8    Version       // 1
u32   KeyID         // little-endian active key id
bytes Nonce[12]     // random 96-bit AEAD nonce
bytes Ciphertext[]  // encrypted asset payload
bytes Tag[16]       // 128-bit AEAD authentication tag
```

Full AEAD AAD for `.tca` blocks is
`u32 LE key_id || "tca\x00" (4B) || u64 LE asset_id || u64 LE block_offset`,
where `asset_id` is the zero-extended segment `file_id` and `block_offset` is
`ColumnAssetRef.Offset`. `ColumnAssetRef.Length` and `ColumnAssetRef.Checksum`
cover the stored physical envelope span (37 bytes larger than the decrypted
asset payload for AES-256-GCM); readers verify the physical checksum, open and
authenticate the AEAD envelope, and fail closed if no key ring is configured.

Part record version 3
and newer carries a `part_role` lifecycle value: `base`, `delta`, or
`tombstone`; version 1/2 part records omit `part_role`. Part record version 4
appends a SortKey trailer after `part_role`: `u64 column_count`, then for each
column a manifest string column name and manifest string direction (currently
empty/ascending only). Version 1/2/3 part records have no SortKey trailer. Only
`tcs1_typed_column_part` records may publish a non-empty SortKey; readers and
rewrite tooling must preserve or skip this trailer by version.
Current part refs may use `tcs1_part_image` for compatibility typed-row/TCPA
assets or `tcs1_typed_column_part` for sectioned typed-column payloads,
including scalar columns plus vector/list/adjacency payload sections described
below.
`base` parts are complete insert/base spans, `delta` parts carry update rows
layered over the older visible set, and `tombstone` parts are typed-row delete
assets with no matching typed-column payload. GC/rewrite must enumerate these
refs from manifest/control roots and snapshots; it must not scan row documents
to discover typed-storage assets.

By default (`ColumnAssetGCOptions.TruncateUnpublishedTails: false`), `ColumnAssetGC`
deletes only wholly-reclaimable canonical segments from a complete reachability
plan and fails closed with `ErrColumnAssetReachabilityIncomplete` whenever any
segment has unknown bytes. When callers explicitly opt in via
`ColumnAssetGCOptions.TruncateUnpublishedTails: true` (ignored on `DryRun`) and
initial planning fails closed solely due to `unknown_segments > 0` (zero
uncertain refs, missing segments, out-of-bounds refs, quarantine mismatches,
unconvertible pins, or incomplete pin state), `ColumnAssetGC` may recover
strictly trailing unpublished append bytes `[maxRefEnd..segment.bytes)` before
re-planning whole-segment GC only when all of the following hold:

- exact relative-namespace authority is supported (otherwise fail closed with
  `ErrNamespacePersistenceUnsupported`);
- no older reader snapshot is pinned (or in flight) below the plan's commit
  sequence before recoverable-root capture;
- every `Unknown` segment is a canonical regular `.tca` file with valid captured
  `(parentIdentity, childIdentity)`, not actively writer-owned or quarantined,
  with `0 < maxRefEnd < segment.bytes`, zero interior gaps across `[0..maxRefEnd)`
  after deterministic zero-padding, and zero recoverable-root, historical
  captured-base, or replay refs extending past `maxRefEnd`;
- under the storage-mutation barrier, recoverable-root capture, segment write
  lock, and an exclusive `IdentityPinRegistry.BeginTruncateAt(..., maxRefEnd)`
  frontier lease (rejecting truncation if any live `StableResourceSet` or active
  segment appender pins bytes beyond `maxRefEnd`), revalidation confirms
  recoverable roots, committed root witness, exact `(parentIdentity,
  childIdentity)`, child link validity, and exact `fileSize == segment.bytes`
  before fd-based `ftruncate(fd, maxRefEnd)`, `fsync(fd)`, and parent directory
  sync.

See [`typed-asset-maintenance-1788.md`](typed-asset-maintenance-1788.md) and
[`typed-column-lifecycle-1954.md`](typed-column-lifecycle-1954.md) for the
maintenance reachability and pre-publish stable cleanup contracts.

Compatibility typed-row physical part payloads use the `TCPA` envelope:

```text
u32      Magic = "TCPA"
u16      Version
string   Collection
string   Namespace
u64      Generation
u64      PartID
u64      AppliedCommandLSN
string   Operation        // insert, update, or delete
u64      SchemaHash
u64      ColumnCount
u64      RowCount
columns  declared column descriptors
rows     versioned row payloads
```

Version 9 is the metadata-only update row encoding. Each row has its ID and
false deleted flag, then four u64 preserved-full-row coordinates (generation,
part, row index, LSN). The header retains the complete row-asset schema; only
required string columns whose paths begin with `meta.` have value payloads.
Other values, including content and vectors, are absent, not null, and resolve
through the preserved ordinary row. The existing active/recovery manifests keep
those referenced assets reachable. A fold that races with newer metadata retries
before removing its captured assets. This pre-alpha extension has no migration:
old binaries reject v9/CRL2 databases.

Supported `TCPA` versions are `4`–`10`. Pre-alpha `TCPA` versions `1`–`3` are
rejected fail-closed (`unsupported column physical asset version`) with no
in-place migration; rebuild or export/import the collection from an older
pre-alpha binary if upgrading.

Version 4+ generic row payloads are:

```text
bytes    RowID
bool     Deleted
values   declared column values when Deleted=false
```

Insert/update rows must have `Deleted=false` and exactly one value per declared
`typed_row_asset` column in the row asset. Delete/tombstone rows must have
`Deleted=true` and zero column values. For layouts with `typed_column_part`
owners, a `TCPA` row asset is still published for row IDs/tombstones and any
row-owned fields; the matching `tcs1_typed_column_part` for the same non-delete
generation contains authoritative scalar, fixed-dimension `float32_vector`,
Issue #1930 dense numeric vector, and non-null variable-width `uint32_list`
typed-column values keyed by row index.

Version 7 has a compact row-locator encoding for the common
`typed_column_part` case where the row asset has zero row-owned columns and all
row ids in the part have the same byte width:

```text
string   RowEncoding = "fixed_id"
u64      RowIDWidth
bytes    RowID[RowCount]    // contiguous fixed-width row ids
```

V7 stores no per-row length prefixes and no per-row deleted flags. Insert/update
parts are all live rows; delete/tombstone parts are all deleted rows. Assets with
row-owned columns, mixed-width row ids, or legacy payloads continue to use the
generic row payload.

Version 8 extends that zero-row-owned-column case for dense 8-byte big-endian
unsigned document id ranges:

```text
string   RowEncoding = "dense_id_range"
u64      BaseRowID
```

The row id for row index `i` is synthesized as `BaseRowID + i` encoded as
8-byte big-endian `uint64`. V8 stores no per-row id bytes and derives deleted
state from the asset operation, matching the V7 live/delete all-rows contract.

Version 10 extends that zero-row-owned-column fixed-width row-id case with
block-granular ZSTD compression (8,192 rows per block by default, clamped to
`RowCount` for smaller parts and bounded so each decoded block stays within the
64 MiB decoder cap):

```text
string   RowEncoding = "fixed_id_blocks_zstd"
u64      RowIDWidth
u64      BlockRows
u64      BlockCount
u64      BlockEndOffsets[BlockCount]   // strictly increasing cumulative byte ends into Payload; last == len(Payload)
bytes    Payload                       // BlockCount concatenated ZSTD-compressed blocks
```

Each compressed block `b` in `Payload` decompresses to exactly
`blockRowCount(b) * RowIDWidth` raw contiguous row-id bytes, where
`blockRowCount(b) = min(BlockRows, RowCount - b*BlockRows)`. Encoders emit V10
only when `RowCount > 0` and total V10 encoded bytes are strictly smaller than
V7 `"fixed_id"` (`len(v10) < len(v7)`); incompressible or tiny parts fall back
to V7 `"fixed_id"`. Deleted state is derived from the asset operation, matching
the V7/V8 all-rows contract. Readers fail closed on invalid `RowIDWidth`,
`BlockRows`, `BlockCount`, non-monotonic or out-of-bounds `BlockEndOffsets`,
trailing bytes, corrupt ZSTD frames, or decoded block byte-length mismatches.

Latest-visible readers resolve document identity from the typed-row
row/tombstone assets first, then read the typed-column part for the winning
non-deleted generation+row. Readers validate namespace, generation, part id,
schema hash, declared column descriptors, length, role, operation, and checksum
before accepting an asset ref.

Exact aggregate metadata assets use `ColumnAssetRef.Kind =
tcs1_aggregate_metadata` and the `TCAM` envelope:

```text
u32      Magic = "TCAM"
u16      Version
string   Collection
string   Namespace
u64      Generation
u64      PartID
u64      AppliedCommandLSN
u64      SchemaHash
string   AggregateName
string   GroupColumn
string   ValueColumn
u64      PredicateCount
preds    declared exact predicate coverage
u64      Rows
u64      EntryCount
entries  grouped aggregate entries
```

Version 1 assets did not carry predicate coverage. Version 2 adds exact
predicate coverage for equality and bounded string `IN` predicates. Version 3
keeps the v2 predicate encoding and permits grouped `count` metadata with an
empty `ValueColumn`; `min`/`max` metadata still requires a value column. Version
4 adds an `Hour` field to each entry for `group-hour-count` metadata. Each
version 4 entry stores `Group`, `Hour`, `Count`, `Min`, and `Max`; grouped
count entries use `Hour=0`, populate `Count`, and leave `Min`/`Max` at zero.
Grouped-hour count entries populate `Group`, `Hour`, and `Count`.

Version 5 preserves the exact uncompressed header through `Rows (u64)` and
`EntryCount (u64)` so count bounds and identity/schema/predicate checks execute
before touching or decompressing payload bytes, followed by a framed compact
payload envelope:

```text
u8       PayloadCodec     (0 = raw_v5_compact, 1 = minlz_v5_chunked)
u32      UncompressedLen  (big-endian; 0 < UncompressedLen <= 256 MiB, EntryCount <= UncompressedLen/5)
u32      CompressedLen    (big-endian; exact remaining byte count)
bytes    PayloadBytes     (CompressedLen bytes)
```

When `PayloadCodec == 0`, `PayloadBytes` is the raw compact payload
(`CompressedLen == UncompressedLen`). When `PayloadCodec == 1`, `PayloadBytes`
is a sequence of framed MinLZ chunks until `CompressedLen` is consumed: each
chunk is a big-endian `u32` `chunkCompressedLen` followed by `chunkCompressedLen`
bytes encoded with `minlz.LevelFastestSIMD`. Encoders emit chunks of at most
`4 MiB` uncompressed (`<= minlz.MaxBlockSize = 8 MiB`) and compress adaptively
only when `UncompressedLen >= 512` bytes and total framed compressed bytes are
strictly less than `UncompressedLen * 9 / 10`. Decoders validate every chunk
with `minlz.IsMinLZ`, enforce `0 < decodedLen <= minlz.MaxBlockSize`, and
require the exact sum of decoded chunk lengths to equal `UncompressedLen`
before allocating the decode buffer.

The uncompressed version 5 payload (`UncompressedLen` bytes) contains:

```text
uvarint  StringCount              (<= EntryCount; 0 iff EntryCount == 0)
strings  StringCount entries      each: uvarint(byteLen) + UTF-8 bytes
entries  EntryCount entries       each:
           uvarint(groupIdx)      (< StringCount)
           u8(hour)               (< 24)
           uvarint(count)         (> 0)
           svarint64(min)         (zigzag-encoded)
           svarint64(maxDelta)    (zigzag-encoded; max = int64(uint64(min) + uint64(maxDelta)))
```

Trailing bytes in either the outer envelope or the uncompressed payload fail
closed. Readers remain backward-compatible with `TCAM` versions 1 through 4 and
only accept an asset when collection, namespace, generation, part id, schema
hash, aggregate name, predicate coverage, group column, value column where
required, and aggregate kind match the requested physical query.

Typed-column part descriptor column type codes are currently:

| Code | Type string | Notes |
| ---: | --- | --- |
| 1 | `int64` | Signed integer scalar and default float bit-pattern carrier. |
| 2 | `low_cardinality_code` | String dictionary code carrier. |
| 3 | `bool` | Boolean bitpack/RLE carrier. |
| 4 | `float32_vector` | Fixed-dimension dense little-endian `float32` rows. |
| 5 | `adjacency_list` | Legacy/consumer-specific dense or explicit offsets-list adjacency compatibility. |
| 6 | `float32` | Native raw little-endian IEEE-754 scalar. |
| 7 | `float64` | Native raw little-endian IEEE-754 scalar. |
| 8 | `uint32_list` | Generic non-null offsets/value list primitive added by #1985. |
| 9 | `bytes` | Generic non-null opaque byte payload primitive added by #2010. |
| 10 | `int8` | #1929 non-null raw primitive scalar. |
| 11 | `uint8` | #1929 non-null raw primitive scalar. |
| 12 | `int16` | #1929 non-null raw primitive scalar. |
| 13 | `uint16` | #1929 non-null raw primitive scalar. |
| 14 | `int32` | #1929 non-null raw primitive scalar. |
| 15 | `uint32` | #1929 non-null raw primitive scalar. |
| 16 | `uint64` | #1929 non-null raw primitive scalar. |
| 17 | `float16` | #1929 storage-only raw IEEE binary16 bit payload. |
| 18 | `bfloat16` | #1929 storage-only raw bfloat16 bit payload. |
| 19 | `uint8_vector` | #1930 non-null row-major raw `uint8` dense vector. |
| 20 | `int8_vector` | #1930 non-null row-major raw `int8` dense vector. |
| 21 | `uint16_vector` | #1930 non-null row-major little-endian `uint16` dense vector. |
| 22 | `int16_vector` | #1930 non-null row-major little-endian `int16` dense vector. |
| 23 | `uint32_vector` | #1930 non-null row-major little-endian `uint32` dense vector; not adjacency. |
| 24 | `int32_vector` | #1930 non-null row-major little-endian `int32` dense vector. |
| 25 | `uint64_vector` | #1930 non-null row-major little-endian `uint64` dense vector. |
| 26 | `int64_vector` | #1930 non-null row-major little-endian `int64` dense vector. |
| 27 | `float16_vector` | #1930 non-null row-major little-endian raw IEEE binary16-bit dense vector. |
| 28 | `bfloat16_vector` | #1930 non-null row-major little-endian raw bfloat16-bit dense vector. |
| 29 | `float64_vector` | #1930 non-null row-major little-endian IEEE-754 `float64` dense vector. |
| 30 | `fixed_bytes` | #1931 fixed row-byte payload for `byte_vector`. |
| 31 | `packed_bit_vector` | #1931 packed 1-bit unsigned code vector. |
| 32 | `packed_uint2_vector` | #1931 packed 2-bit unsigned code vector. |
| 33 | `packed_uint4_vector` | #1931 packed 4-bit unsigned code vector. |

`uint32_list` descriptors must use `raw_uint32_offsets_list` encoding,
`fixed_width_elements=0`, and uncompressed split offsets/value sections. `bytes`
descriptors must use `raw_bytes_offsets`, `fixed_width_elements=0`, and
uncompressed split offsets/value sections whose values bytes are exact opaque
payload bytes rather than text. Primitive scalar descriptors must use their
matching `raw_*` encoding and `fixed_width_elements=0`; their `column_data`
sections may request Snappy, LZ4, or plain Zstandard compression while
individual codec blocks record the actual kept compression, including raw
keep-if-smaller fallback.
Dense numeric vector descriptors added
by #1930 must use their matching raw vector encoding (`raw_uint8_vector`,
`raw_int8_vector`, `raw_uint16_vector`, `raw_int16_vector`,
`raw_uint32_vector`, `raw_int32_vector`, `raw_uint64_vector`,
`raw_int64_vector`, `raw_float16_vector`, `raw_bfloat16_vector`, or
`raw_float64_vector`), positive `fixed_width_elements`/`elements_per_row`, and
uncompressed row-major payload sections (`rows * elements_per_row * width`
bytes). Fixed-byte descriptors added by #1931 must use `raw_fixed_bytes`,
positive `fixed_width_elements`/`bytes_per_row`, `bits_per_element=0`, and
uncompressed row-major payload sections (`rows * bytes_per_row` bytes). Packed
code descriptors added by #1931 must use their matching raw packed encoding
(`raw_packed_bit_vector`, `raw_packed_uint2_vector`, or
`raw_packed_uint4_vector`), positive `fixed_width_elements`/`elements_per_row`,
matching `bits_per_element` (`1`, `2`, or `4`), zero unused high padding bits in
the final byte of each row, and uncompressed row-major payload sections
(`rows * ceil(elements_per_row * bits_per_element / 8)` bytes). Readers must
fail closed on unknown type codes rather than guessing a payload shape.
Current typed-column image version 4 (`TCIM`, little-endian magic `0x4d494354`)
uses a 32-byte manifest header:

```text
Offset  Size  Field
0       4     u32 magic = 0x4d494354 ("TCIM")
4       2     u16 version = 4
6       2     u16 flags
8       8     u64 part_id
16      8     i64 row_count
24      4     u32 manifest_bytes
28      4     u32 section_count
```

In `flags` (bytes `[6:8]`), bits `[1:0]` (mask `0x0003`) record the persisted
AutoCodec profile tag used to encode the part image; bits `[15:2]` (`0xfffc`)
are reserved zero:

- `0` (`0x0000`): untagged / non-AutoCodec image (writers without AutoCodec
  continue writing `0x0000` byte-for-byte).
- `1` (`0x0001`): `speed` (`AutoCodecSpeed`).
- `2` (`0x0002`): `balanced` (`AutoCodecBalanced`).
- `3` (`0x0003`): `density` (`AutoCodecDensity`).

`ParseColumnPartImage` and `ParseColumnPartImageManifest` decode this tag from
the 32-byte header without reading section payloads. When compaction targets
AutoCodec (`auto` / `tiered_auto_codec`), parts whose header profile tag does
not match the target L1 profile (including untagged `0` legacy parts and L0
`speed` parts) or whose `column_data` section carries a legacy codec outside
`{none, minlz, zstd}` are scheduled for one-time recompression; once written
with the target profile tag, subsequent compactions treat the part as converged
without re-triggering compaction.

Directory entries carry per-section `raw_bytes` metadata for compressed
sections. Durable section compression codes are `0` = none, `1` = Snappy,
`2` = LZ4, `3` = plain Zstandard, and `5` = MinLZ. The `zstd_dict` code (`4`)
is not a supported durable section codec and readers must fail closed when it
appears. Row-locator, dictionary, and pruning-metadata sections may use Snappy,
LZ4, plain Zstandard, or MinLZ (including via AutoCodec, which persists only
concrete `none`, `minlz`, or `zstd` codes) when the raw length is within the
section-specific decoder cap. Readers validate the declared raw byte count
before decompression; zstd decoders are additionally configured with a maximum
decoded-size/cap tied to that declared `raw_bytes` value so corrupt frames fail
closed before unbounded growth.

The `row_locator_contiguous` physical encoding value (`37`),
`dictionary_dense` physical encoding value (`38`), `row_locator_runs` physical
encoding value (`44`), and `row_locator_compact` physical encoding value (`45`)
are durable TCIM section encodings. They must appear only on their matching
section kinds and must not be advertised as declared-column payload codecs or
direct-view certification targets.

`row_locators` sections with encoding `0` use the legacy raw payload:

```text
u32 count
repeated count times:
  i64 primary_id
  u64 part_id
  u32 part_row
  u32 granule_ordinal
  u32 row_in_granule
  u32 reserved_zero
```

`row_locators` sections with encoding `row_locator_contiguous` use exactly 32
bytes:

```text
u32 magic = 0x54434c52  // "RLCT" little-endian bytes
u16 version = 1
u16 reserved_zero
u64 part_id
u64 row_count
i64 base_primary_id
```

Readers validate the payload length, magic, version, reserved field, descriptor
part id, descriptor row count, section row count, primary-id range, and granule
row coverage, then synthesize one locator for each descriptor row:
`primary_id = base_primary_id + part_row`. Sparse primary IDs, mismatched
part IDs, mismatched row counts, invalid descriptor granules, unsupported
encodings, or unsupported compression fail closed.

`row_locators` sections with encoding `row_locator_runs` (`44`) encode
piecewise-contiguous primary-ID runs in physical `part_row` order using a
32-byte header followed by `run_count * 24` bytes:

```text
u32 magic = 0x4e524c52  // "RLRN" little-endian bytes
u16 version = 1
u16 reserved_zero
u64 part_id
u64 row_count
u64 run_count
repeated run_count times:
  u64 part_row_start
  u64 row_count
  i64 base_primary_id
```

Readers validate payload alignment (`32 + run_count * 24` bytes), magic,
version, reserved field, descriptor part id, descriptor/section row counts,
positive per-run row counts, exact contiguous monotonic `part_row` coverage of
`[0, row_count)`, no `int64` primary-ID overflow within any run, no overlapping
or duplicate primary IDs across runs, and descriptor granule coverage before
synthesizing per-row locators:
`primary_id = base_primary_id + (part_row - part_row_start)`. Empty parts must
have `run_count == 0`; non-empty parts must have `1 <= run_count <= row_count`.

`row_locators` sections with encoding `row_locator_compact` (`45`) encode
arbitrary physical-row-ordered primary IDs using a 24-byte header followed by
`row_count * 8` bytes:

```text
u32 magic = 0x50434c52  // "RLCP" little-endian bytes
u16 version = 1
u16 reserved_zero
u64 part_id
u64 row_count
repeated row_count times:
  i64 primary_id          // primary_id for part_row = 0..row_count-1
```

Readers validate exact payload length (`24 + row_count * 8` bytes), magic,
version, reserved field, descriptor part id, descriptor/section row counts,
duplicate primary IDs, and descriptor granule coverage before synthesizing
per-row locators.

Writers select `row_locator_contiguous` for a single contiguous run,
`row_locator_runs` when piecewise-contiguous runs are strictly smaller than
both `row_locator_compact` and legacy raw encoding `0`, `row_locator_compact`
when strictly smaller than legacy raw encoding `0` (all non-empty parts with
contiguous descriptor granules), and otherwise fall back to legacy encoding `0`.
All four encodings support optional whole-section compression when configured
and strictly smaller than uncompressed, and readers continue accepting legacy
encoding `0`.

`dictionaries` sections with encoding `0` use the legacy raw payload:

```text
u32 dictionary_count
repeated dictionary_count times:
  str dictionary_name     // u32 byte length followed by UTF-8 bytes
  u32 entry_count
  repeated entry_count times:
    i64 code
    str value             // u32 byte length followed by UTF-8 bytes
```

`dictionaries` sections with encoding `dictionary_dense` support two versioned
layouts sharing the `0x54434944` (`"DICT"`) magic header:

**Version 1 (monolithic dense):**

```text
u32 magic = 0x54434944  // "DICT" little-endian bytes
u16 version = 1
u16 reserved_zero
u32 dictionary_count
repeated dictionary_count times:
  str dictionary_name
  u32 entry_count
  repeated entry_count times:
    str value
```

Dense dictionary codes are implied by entry ordinal (`0..entry_count-1`).
Readers validate the magic, version, reserved field, duplicate dictionary names,
duplicate values, declared low-cardinality cardinality, and descriptor code
coverage before the dictionary is trusted. Writers may use version 1
`dictionary_dense` only for dense code maps and only when the final stored
payload is smaller than the raw candidate after the configured section
compression policy.

**Version 2 (per-column indexed blocks):**

When `ColumnPartImageOptions.PerColumnDictionaryBlocks` is enabled, writers
persist `dictionaries` with encoding `dictionary_dense`, outer section
compression `none` (`RawBytes == Length`), and `version = 2`. By default,
`TreeDB/collections` publication (`typed_column_publication.go`) enables
`PerColumnDictionaryBlocks: true` when publishing `typed_column_part` images
with 2 or more non-metadata data dictionary columns, while single-dictionary-column
parts remain on the version 1 monolithic layout to avoid per-column index
overhead:

```text
u32 magic = 0x54434944  // "DICT" little-endian bytes
u16 version = 2
u16 reserved_zero
u32 dictionary_count
repeated dictionary_count times:          // uncompressed per-column index table
  str dictionary_name                     // u32 byte length followed by UTF-8 bytes
  u32 entry_count
  u16 flags                               // bit 0 = dense (1); bits 1..15 must be 0
  u16 codec                               // typedcolumn.Compression wire code
  u64 offset                              // byte offset from start of dictionary section
  u64 compressed_len                      // stored block byte length
  u64 raw_len                             // uncompressed block byte length
repeated dictionary_count times:          // contiguous independently compressed blocks
  bytes block_payload[compressed_len]
```

- **Per-column block encoding (`flags`):**
  - `flags & 1 != 0` (dense): uncompressed block payload contains `entry_count`
    length-prefixed UTF-8 strings (`str value`) with implied codes
    `0..entry_count-1`.
  - `flags & 1 == 0` (sparse/raw): uncompressed block payload contains
    `entry_count` `(i64 code, str value)` pairs, allowing dense and sparse
    columns to coexist in one indexed dictionary section.
- **Per-column compression (`codec`):** Each column block is independently
  compressed with one of `none`, `snappy`, `lz4`, `zstd`, or `minlz` (empty
  blocks with `raw_len == 0` use `codec = none` and `compressed_len = 0`).
- **Offset and validation semantics (fail closed):** Readers MUST validate the
  magic, `version == 2`, `reserved_zero == 0`, unknown `flags` bits (`flags &^ 1 == 0`),
  supported `codec`, duplicate `dictionary_name`, host-`int` bounds,
  `compressed_len == raw_len` when `codec == none`,
  `0 < raw_len <= maxCompressedDictionarySectionRawBytes` and `compressed_len > 0`
  when `codec != none`, minimum entry-size bounds (`entry_count * 4 <= raw_len`
  for dense, `entry_count * 12 <= raw_len` for sparse), contiguous in-order
  non-overlapping block offsets starting immediately after the index table and
  covering the exact section length with zero trailing bytes, and declared
  low-cardinality column presence and `entry_count` cardinality against the
  uncompressed index table before decompressing any block. Selective readers
  (such as `DictionariesForModes`, `DictionaryEntriesForColumnInto`, and
  `DictionaryValuesAtCodes`) decompress only requested column blocks and verify
  exact decompressed length, duplicate values/codes, and zero trailing bytes
  within each decoded block.

Version 1 row payloads omitted the `Deleted` flag and represented only live
insert/update rows:

```text
bytes    RowID
values   declared column values
```

M12C and later decoders may read version 1 as `Deleted=false` for pre-v2 assets.
Writers emit version 2.

Dictionary-code derived sidecars referenced by
`ColumnAssetRef.Kind = tcs1_dictionary_codes` use asset magic `TCDC`. Version 2
keeps the manifest-style big-endian header, collection/namespace/generation,
schema, column identity, dictionary strings, cardinality, and row-count fields,
but the row-code payload is no longer a manifest `uint32` stream. Writers add
deterministic zero padding after the dictionary strings until the row payload is
4-byte aligned, then emit exactly `row_count * 4` bytes of little-endian `uint32`
local dictionary codes. Segment writers also prefix-pad dictionary-code assets so
`asset_ref.offset + payload_offset` is 4-byte aligned for mmap direct-view
consumers. Readers fail closed on non-zero payload padding, payload-length or
row-count mismatch, absolute misalignment, codes outside dictionary cardinality,
checksum mismatch when requested, or unsupported versions. Version 1
big-endian/manifest row-code payloads are intentionally rejected by current
pre-alpha readers; rebuild old DB directories instead of migrating in place.

Dense int64 value derived sidecars referenced by
`ColumnAssetRef.Kind = tcs1_int64_values` use asset magic `TCI8`. Version 2
keeps the manifest-style big-endian header, collection/namespace/generation,
schema, column identity, column index, and row-count fields, then adds
zero padding until the row-value payload is 8-byte aligned. Writers then emit
exactly `row_count * 8` bytes of little-endian two's-complement `int64` values.
Segment writers prefix-pad int64 value assets so `asset_ref.offset +
payload_offset` is 8-byte aligned for mmap direct-view consumers. Readers fail
closed on non-zero payload padding, payload-length or row-count mismatch,
absolute misalignment, checksum mismatch when requested, schema/ref/column
mismatch, or unsupported versions. Version 1 big-endian/manifest row-value
payloads are intentionally rejected by current pre-alpha readers; rebuild old DB
directories instead of migrating in place.

Sectioned typed-column part payloads are `TreeDB/internal/typedcolumn` part
images referenced by `ColumnAssetRef.Kind = tcs1_typed_column_part`. When a
collection SortKey is fully owned by `typed_column_part`, uses supported
ascending non-null bool/int64/string columns, and has at most
`typedColumnPartSortKeyMaxColumns == 8` columns, the typed-column image
descriptor SortKey and the v4 manifest part SortKey trailer must match exactly.
String SortKey columns rely on part-local dictionary codes only when those codes
are assigned in logical bytewise-ascending order and the dictionary metadata
certifies that collation. Each typed-column image stores a `sort_key_marks`
section with one validated mark per granule. Mark prefixes record lower and
exclusive-upper bounds in the same logical/certified ordered code space as the
persisted SortKey; readers reject corrupt/stale mark counts, row counts,
ordinals, prefix widths, and invalid bounds rather than pruning silently. Mixed-
owner SortKeys fall back to the synthetic `__treedb_primary_id` order and publish
no typed-column SortKey trailer; typed-column-owned unsupported, nullable,
descending, or wider-than-8 SortKeys fail closed.
The durable Issue `#1755` scalar path represents bool, int64, float32,
double/float64, and string fields. Int64 typed-column fields use `delta_varint`
by default, and also support `double_delta_varint` and `delta_bitpack`
(`EncodingDeltaBitpack`, Issue `#6456`): a versioned frame-of-reference bitpacked
delta stream consisting of a 9-byte header (`version = 1` uint8 + `firstValue`
int64 LE) followed by `ceil(max(rows-1, 0) / 128)` blocks, each carrying a 9-byte
header (`bitWidth` uint8 in `0..64` + `minDelta` int64 LE) and
`ceil(blockRows * bitWidth / 8)` bytes of LSB-first packed unsigned offsets
`uint64(delta_i - minDelta)` (0 payload bytes when `bitWidth == 0`, unused high
bits in the final byte must be zero, fail-closed on invalid version, `bitWidth > 64`,
non-zero padding bits, or truncated/trailing bytes). Numeric typed-column fields
(`int32`, `uint32`, `int64`, `uint64`, `float32`, `float64`) also support `pco`
(`EncodingPCO`, Issue `#6459`): a self-contained PCO v1 numeric stream beginning
with `version = 1` (uint8), `flags` (uint8: low 3 bits `dtype` in `0..5`, bits
3..5 `mode` in `0..3` for Classic / IntMult / FloatMult / FloatQuant, high 2
bits must be zero), and `uvarint(rows)` (capped at `MaxRows = 1<<20`), followed
by mode parameters, optional 1st/2nd-order delta headers, binned 12-bit tANS
state tables, and bit-packed offsets (fail-closed on version/dtype/row mismatch,
reserved flag bits, malformed tANS tables, or truncated/trailing bytes). A non-null scalar
`typed_column_part` field that explicitly sets
`fixed_width_encoding: "little_endian"` uses an uncompressed native raw
little-endian payload: `raw_int64` for `int64` (`rows * 8` bytes),
`raw_float32` for `float32` (`rows * 4` IEEE-754 bits), or `raw_float64` for
`double`/`float64` (`rows * 8` IEEE-754 bits). Issue #1929 adds non-null
primitive scalar payloads `raw_int8`, `raw_uint8`, `raw_int16`, `raw_uint16`,
`raw_int32`, `raw_uint32`, `raw_uint64`, `raw_float16`, and `raw_bfloat16` with
matching type codes above. Issue #1930 adds non-null dense numeric vector
payloads `raw_uint8_vector`, `raw_int8_vector`, `raw_uint16_vector`,
`raw_int16_vector`, `raw_uint32_vector`, `raw_int32_vector`,
`raw_uint64_vector`, `raw_int64_vector`, `raw_float16_vector`,
`raw_bfloat16_vector`, and `raw_float64_vector` with matching vector type codes
above. Issue #1931 adds `raw_fixed_bytes`, `raw_packed_bit_vector`,
`raw_packed_uint2_vector`, and `raw_packed_uint4_vector` payloads with matching
fixed/packed type codes above. Multi-byte primitive scalar and dense vector
values are little-endian;
`float16` and `bfloat16` are raw 16-bit bit payloads, not arithmetic codecs.
Native scalar float payloads preserve raw bits exactly, including NaN payloads
and signed zero. The legacy
raw-`int64` float bit-pattern carrier remains a compatibility/fallback layout
when native fixed-width encoding is not selected and must not be treated as a
native scalar float direct-view payload. Issue `#1756` adds fixed-dimension
`float32_vector` fields as uncompressed row-major little-endian dense `float32`
sections whose element count per row is `vector_dims`. Issue `#6531` adds
opt-in cold lossless byte-split vector encodings `byte_split_float32_vector`
(`EncodingByteSplitFloat32Vector`, width `W = 4`), `byte_split_float16_vector`
(`EncodingByteSplitFloat16Vector`, width `W = 2`), and
`byte_split_bfloat16_vector` (`EncodingByteSplitBFloat16Vector`, width `W = 2`)
for `float32_vector`, `float16_vector`, and `bfloat16_vector` granules while
keeping default `raw_*_vector` encodings uncompressed (`CompressionNone`) for
hot `mmap_direct` serving. Before optional block compression (`CompressionNone`,
`CompressionLZ4`, or `CompressionZSTD`, with `not_smaller` fallback to
`CompressionNone`), a byte-split granule transposes `N = rows * elements_per_row`
little-endian elements into `W` contiguous byte planes of length `N` bytes each:
`[e0_b0..e(N-1)_b0 | e0_b1..e(N-1)_b1 | ... | e0_b(W-1)..e(N-1)_b(W-1)]` (exact
uncompressed length `N * W` bytes, capped at `256 MiB` per granule), preserving
every bit pattern (`-0.0`, subnormals, `±Inf`, and NaN payloads) losslessly and
failing closed on length mismatch, corruption, truncation, or unsupported
compression. Issue `#1783` adds
fixed-degree `adjacency_list` fields as uncompressed row-major little-endian
dense `uint32` sections whose element count per row is `adjacency_degree`;
that dense layout remains fallback/compatibility. Issue #1914 selected the #1901
variable-list compatibility path as an explicit `ColumnStoreValueAdjacencyList`
layout extension selected by `adjacency_layout: "uint32_offsets_list"` and the
internal encoding `raw_uint32_offsets_list`. Issue #1989 quarantines that
consumer-specific selector; the primary `uint32_list` path uses the reusable
physical mechanics:

```text
offsets []uint64  // row_count + 1, little-endian
values  []uint32  // flattened uint32 values, little-endian
```

The serialized image stores one canonical column-wide offsets section and one
column-wide values section per offsets-list column. For multi-block parts, block
payloads may use block-local offsets internally, but the image writer publishes a
single global `row_count + 1` offsets array by dropping duplicate block starts and
adding cumulative value bases; readers reconstruct block-local fallback payloads
from those global sections. The offsets-list mechanics validate exact offsets
count, `offsets[0] == 0`, monotonic offsets, final offset equal to the value
count, exact offsets/value byte lengths, Go `int` range before slicing,
little-endian identity, and separate section metadata/checksums for offsets
(8-byte elements) and values (4-byte elements). The `bytes` / `raw_bytes_offsets`
primitive uses the same `uint64` sentinel offsets shape, but its values section is
an arbitrary byte stream; final offset is a byte length, empty byte slices are
equal adjacent offsets, and NUL/non-UTF-8 bytes are preserved without string
semantics. #1915 adds the safe writer and
fallback reader into owned Go slices; #1916 adds certified direct-view readers
for paired offsets/value handles, and #1917 wires that variable adjacency reader
through typed-column adapters. #1918 recorded durable `column_graph` layer-0
adjacency sources as `raw_uint32_offsets_list` typed-column assets during
physical graph rebuilds, and later graph-source work extended manifests to record
per-layer sources. Those `column_graph` source records are legacy compatibility,
not the target datastore primitive; current primary adjacency uses `uint32_list`
vector-index state. #1984 defines `uint32_list` semantics in
`typed-column-uint32-list-semantics.md`, #1985 adds the generic runtime
primitive implementation, and #1986/#1988 own vector-index state/search
consumption.

The `column_graph` manifest keeps the row graph asset ref for compatibility and
controlled fallback. Exact returned document IDs live in vector-index
`document_ids` state when that state validates; legacy graph row ID bytes are
fallback only. The historical `#1989`-quarantined `TCGA`/`TCGL` manifest
trailers have been removed: decoders now reject any `TCGA`/`TCGL` trailing
bytes fail-closed (`trailing bytes in column vector graph manifest record`).
Pre-alpha databases with legacy `TCGA`/`TCGL` trailers must rebuild the vector
index (`RebuildVectorIndex`) or re-ingest/export-import. New graph builds leave
these `TCGA`/`TCGL` fields empty and publish typed-column `uint32_list`
vector-index state instead.

Issue #1986 adds a separate vector-index state control record under
`\x06vector-index-state/v1/index/<index_name>` with magic `TVIS`. Version `2`
stores the logical record directly (`1` is still accepted for pre-alpha
compatibility). When that representation exceeds the reserved inline manifest
budget, version `3` stores the decoded v2 byte length followed by a Snappy block
containing the complete v2 record. Writers cap both the decoded representation
and the final v3 envelope and reject a state that still cannot fit inline;
readers validate the declared and Snappy decoded lengths before allocation.
The logical record stores index identity, row count, base manifest identity,
expected adjacency layer count, and typed-column asset refs by logical type plus
physical encoding. Its asset roles include adjacency (`uint32_list` over
`raw_uint32_offsets_list`), inverse norms (`float32` over `raw_float32`,
persisting true reciprocal L2 norms `1 / ||v||` in `inv_norm_by_ordinal` across
`Cosine`, `InnerProduct`, and `L2`, with `0` as the zero-vector sentinel only
for `InnerProduct` and `L2` because `Cosine` rejects zero vectors and its
inverse-norm loader rejects `0`),
optional normalized vectors (`float32_vector` over `raw_float32_vector`), row
references (`int64` over `raw_int64`), exact returned document IDs (`bytes`
over `raw_bytes_offsets`), quantized code assets (`quantized_codes` role), and
scalar_u8 per-granule alpha metadata (`quantized_alpha` role) when selected.
Legacy scalar_u8 score planes use `byte_vector` over `raw_fixed_bytes` with
asset IDs `quantized/<name>/codes`; per-granule-alpha scalar_u8 uses config-hash
asset IDs `quantized/<name>/scalar_u8/<hash>/codes` plus
`quantized/<name>/scalar_u8/<hash>/alpha` with logical type `scalar_u8_alpha`
and physical encoding `raw_float32_uint32`. Declared `rabitq_1bit` v1 score planes
use `packed_bit_vector` over `raw_packed_bit_vector` with asset IDs
`quantized/<name>/packed_codes`; opt-in `rabitq_1bit_fastscan` v1 score planes
use the same durable `packed_bit_vector` / `raw_packed_bit_vector` format with
asset IDs `quantized/<name>/rabitq_1bit_fastscan/packed_codes` and build
in-memory 32-vector transposed FastScan blocks at prepared-asset open time;
prototype `brq_1bit` v1 score planes use asset
IDs `quantized/<name>/brq_1bit/packed_codes`. Declared `float16` v1 score planes
use `float16_vector` over `raw_float16_vector` with asset IDs
`quantized/<name>/float16/codes`; declared `bfloat16` v1 score planes use
`bfloat16_vector` over `raw_bfloat16_vector` with asset IDs
`quantized/<name>/bfloat16/codes` (unit-normalized for `Cosine`, raw
unnormalized for `InnerProduct` and `L2`); declared `fp8_e4m3` v1 score planes
(alias `fp8`) use `byte_vector` over `raw_fixed_bytes` (plus a `float32` /
`raw_float32` per-vector `fp8_scale` side column) with asset IDs
`quantized/<name>/fp8_e4m3/codes` (4× smaller codes than FP32, unit-normalized
for `Cosine`, raw unnormalized for `InnerProduct` and `L2`); declared `sq4` v1
score planes use `packed_uint4_vector` over `raw_packed_uint4_vector` (plus
`float32` / `raw_float32` per-vector `sq4_min` and `sq4_scale` side columns for
FWHT-rotated asymmetric `[min, max]` reconstruction `min + scale * q`,
`q in [0..15]`, using exact-dimension 2-round orthogonal rotation
`dc_preserving_perm_fwht2_exact_v1`, seed `0x7371346677687401`, config-hashed in column
paths and `CodecDescriptor`) with asset IDs
`quantized/<name>/sq4/codes` (8× smaller codes than FP32, unit-normalized for
`Cosine`, raw unnormalized for `InnerProduct` and `L2`). The vector-index-state checksum
includes the control record, but the record's base checksum excludes
vector-index derived records so stale-state checks compare against authoritative
collection data. See `vector-index-state-manifest.md` and
`vector-index-row-ref-state-1993.md` for validation and fail-closed rules.

For `cosine_normalized_f32_v1`, a nonempty state requires exactly one
`normalized_vectors` asset with the canonical asset ID and raw-float32-vector
encoding, exactly one topology-v2 search-pack state asset, and no inverse-norm
asset. The normalized asset reference is the selected typed-column physical
owner, not a second graph copy. Empty state requires only the topology pack and
forbids row-backed normalized-vector or inverse-norm assets. Legacy
representations reject the topology-v2/external-vector asset shape.

New graph rebuilds include the optional `row_refs` asset
`base_row_ref/ordinal_by_physical_row`: N raw-int64 graph ordinals sorted by
forward `(generation, part_id, row_index)` coordinates, adding `8*N` payload
bytes. Open validates ordinal bounds and strict physical-coordinate ordering;
reverse lookup also checks applied LSN. Existing four-coordinate base readers
remain valid without this asset. Internal filtered overlays require it. Its
identity, checksum, alignment and handle lifetime use the existing typed row-ref
asset contract; no new log or datastore is introduced.

As of the #1895 pre-alpha format update, newly written `typed_column_part` images
carry a writer-built `layout_contract` section. The contract may mark only raw
non-null uncompressed `raw_int64`, native `raw_float32`, native `raw_float64`,
Issue `#1929` raw primitive scalar sections, fixed-dimension `raw_float32_vector`,
Issue `#1930` raw dense numeric vector sections, explicit
`raw_uint32_offsets_list`, and explicit `raw_bytes_offsets`
typed-column payload sections as
`DirectViewCertified`; the adapter-internal
`__treedb_primary_id` row-locator column is not a declared-value direct-view
certification target. The contract records section/block offsets, lengths,
checksums, element size, endian, length multiple, row count, fixed elements per
row, and null/default exclusion. For `raw_uint32_offsets_list` and
`raw_bytes_offsets`, the contract records global offsets/value section identity
and leaves generic per-block combined payload offsets empty because the two
sections are discontiguous. Image
padding bytes are deterministic zero bytes
and are included in serialized-image byte accounting. When a typed-column-part
asset contains an active direct-view-certified candidate, the column asset segment
writer/appender also emits deterministic zero prefix padding as needed so the
absolute storage addresses (`asset_ref.offset + section/block payload offset`)
satisfy the declared alignment; this segment prefix padding is outside the asset
payload/checksum but is part of segment file size and appender offset accounting.
Scalar-u8 vector-index `quantized_codes` images use 64-byte section alignment and
64-byte segment placement to align the payload base. Rows remain contiguous, so
each fixed-width code row begins on a cache-line boundary only when its
dimension/byte stride is divisible by 64. Other dimensions retain base alignment
without a per-row guarantee or reader fallback. Other typed-column images retain
the 8-byte default. Readers continue to accept legacy 8-byte images; physical
asset rewrite preserves 64-byte placement when the source ref is 64-byte
aligned, and reachability accounting recognizes the deterministic zero prefix
inserted for either alignment.
Old or manually constructed typed-column assets without a valid layout contract,
or refs whose absolute offsets are misaligned, fail closed in certified/prepared
paths. TreeDB is pre-alpha, so rebuilding old DB directories is preferred over
on-disk migration scaffolding for this format change.

Nullable scalar typed-column support uses nullable int64 carrier granules for
bool, int64, float32, double/float64, and low-cardinality string fields. A
nullable scalar column uses the `nullable_int64` encoding. Each granule payload
contains a fixed header, the encoded non-null/non-default carrier values, and
two row-aligned bitmaps:

- the null bitmap marks rows whose JSON path was present with an explicit
  `null`; these rows have no stored int64 payload value and reconstruct as
  explicit JSON null;
- the default/missing bitmap marks rows whose declared path was omitted from the
  source document; these rows have no stored int64 payload value and reconstruct
  by omitting that path from the retained-payload document; and
- rows with neither bit set are present/non-null and consume one encoded carrier
  payload value in row order (`0/1` bools, int64s, float bit patterns, or string
  dictionary codes).

Null and default/missing bits are mutually exclusive. Granule metadata stores
`NullCount` and `DefaultCount`; the two counts must be non-negative and must not
exceed the row count (`DefaultCount <= Rows-NullCount`). Decoders must fail
closed on invalid count metadata, truncated or incorrectly-sized bitmaps, rows
marked both null and default/missing, or stored-value underflow/overflow. Min/max
metadata, when present, covers only stored present/non-null carrier values; null
and default/missing rows contribute no value, and all-null/all-missing blocks
omit min/max. Future native nullable scalar encodings may reuse the same
explicit-null versus missing bitmap model only after their per-type payload
format is specified.

Nullable/missing typed-column codecs are allocation-budgeted hot paths and carry
a positive optimization expectation, not only a no-regression gate. When changing
encoding, decode, scan, or reconstruction merge loops, implementations should
actively remove existing avoidable allocations and obvious local overhead in the
same touched path when the cleanup is bounded, testable, and evidenced. These
loops must use compact bitmaps/default metadata plus caller-owned scratch and
must target 0 allocs/op after setup when benchmarking the core typed-column loop
separately from document materialization. Touched inner loops must be measurably
no worse, and preferably better, on `B/op` and `allocs/op`. Implementations must
not add per-row heap wrappers, maps, interface values, closures, or string/byte
conversions in these loops; if benchmarks or profiles expose allocations in
touched functions, the PR must fix them or explicitly list why they are out of
scope with a linked follow-up recommendation. Any remaining allocation requires
baseline-versus-final `B/op` and `allocs/op` evidence plus allocation profile/top
evidence before it is accepted or explicitly deferred. Checksum, lifetime,
schema, null/missing, and fail-closed validation must not be weakened to meet the
allocation budget.

Production `float32_vector`, `uint32_list`, and `adjacency_list`
nullable/missing support remains staged and fail-closed. Authoritative
`uint32_list` typed-column fields are non-null in v1 and reject adjacency-degree
or adjacency-layout selectors; empty lists are represented by equal adjacent
offsets. Authoritative dense `adjacency_list` typed-column fields must be
non-nullable, must declare positive `adjacency_degree`, and must fail closed when
any source row length, schema descriptor, or asset payload length disagrees with
that fixed degree. The adjacency offsets-list selector is also non-nullable, must
not declare `adjacency_degree`, and uses the #1915/#1916 concrete encoding for
safe publication/reopen/fallback reconstruction and adapter direct reads.

## 8. Commit-Log Segment Format

Commit-log file is a sequence of segments.

Segment envelope:

```text
u32 LengthField      // bit31 = compressed, bit30 = encrypted, bits0..29 = payload length
u32 CRC32(payload_stored)
bytes PayloadStored[Length]
```

Length field bit assignments:

- `segmentFlagCompressed = 1 << 31`
- `segmentFlagEncrypted = 1 << 30`
- `segmentLenMask = ^(segmentFlagCompressed | segmentFlagEncrypted)` (30-bit max stored length)

If compressed flag is set (and unencrypted):

```text
u32 RawLen
bytes ZstdCompressedRawPayload
```

If encrypted flag is set (compress-then-encrypt):

```text
u32   KeyID         // little-endian active key id
bytes Nonce[12]     // random 96-bit AEAD nonce
bytes Ciphertext[]  // encrypted payload (starts with u32 RawLen || ZstdCompressedRawPayload when bit31 is also set)
bytes Tag[16]       // 128-bit AEAD authentication tag
```

`CRC32` covers `PayloadStored` (the stored ciphertext when encrypted). Full AEAD
AAD binds `key_id` plus the canonical WAL identity:
`u32 LE key_id || "wal\x00" (4B) || u32 LE lane_id || u32 LE segment_id || u64 LE offset`,
where `offset` is the segment header's byte offset in the WAL stream. Encrypted
command-WAL writers select stream WAL segments rather than fixed-capacity
containers, and readers fail closed on missing key ring, unknown `key_id`, or
AEAD authentication failure.

Compression is only kept when it is a strict size win.

### 8.1 Legacy Pre-Command-WAL Raw Commit Batch Payload Format

This is the legacy pre-command-WAL raw payload format. It is not a compatibility
target for `command_wal_v2`. Command-WAL raw key/value writes are
encoded as `RawKVBatch` command frames and this payload may be removed from
normal open/recovery code.

```text
u8  Version          // currently 1
u32 RecordCount
Record[RecordCount]
```

Record format:

```text
u8  Op               // 0=set RID, 1=set inline, 2=delete
u16 KeyLen
u32 ValueLen
u64 RID
u64 Seq
bytes Key[KeyLen]
bytes Value[ValueLen]
```

Validation rules:

- `OpSetRID`: `RID != 0`, `ValueLen == 0`.
- `OpSetInline`: `RID == 0`.
- `OpDelete`: `RID == 0`, `ValueLen == 0`.

## 9. Command WAL Typed Frame Format

The active format for collection and catalog durability is the user-command WAL
defined in `user-command-wal.md`. It extends the existing commit-log segment
family instead of defining a new collection WAL file class. Typed command WAL
frames must live in `wal/commit-l<lane>-<seq>.log` as the only WAL payload
format once `command_wal_v2` is enabled.

The current raw commit-log record schema is superseded, not retained as a
compatibility payload. Raw KV writes become `RawKVBatch` command frames. New
collection and catalog commands must use typed command payloads inside the
shared commit-log frame stream; they must not be encoded as physical root deltas
and must not create `wal/collection-l*.log` files.

The commit-log physical segment header remains unchanged:

```text
u32 StoredLenAndFlags
u32 StoredCRC32
bytes StoredPayload[StoredLenAndFlags & lenMask]
```

`StoredPayload`, after optional existing zstd decompression, is a command frame:

```text
bytes[4] Magic              // "TCW1"
u16      Version            // 1
u16      MinReaderVersion   // reader must support at least this version
u16      CommandKind
u16      Scope
u64      FeatureFlags       // low 32 bits are critical in PR1
u64      LSN
u64      CatalogEpoch
u64      SchemaEpoch
u64      BaseAppliedLSN
u16      PayloadFormat
u16      DurabilityClass   // 1=durable, 2=relaxed
u32      PayloadLen
u32      ExternalRefsLen
u32      PreconditionsLen
u32      ResultAssertionsLen
bytes Payload[PayloadLen]
bytes ExternalRefs[ExternalRefsLen]
bytes Preconditions[PreconditionsLen]
bytes ResultAssertions[ResultAssertionsLen]
```

Production append, scan, and reopen use frame version 2 when the
`command_wal_v2` required feature is active. There is no mixed V1/V2 append
mode. A strict V2 reader that encounters V1 returns a pre-alpha
rebuild-required error, and an unsupported version fails closed. The old
`command_wal_v1` required-feature spelling is rejected with the same rebuild
requirement rather than opening a directory under partially upgraded rules.

The active V2 boundary forbids the commit-log segment-level compressed flag.
A torn compressed segment exposes only compressed bytes after `RawLen`, so its
LSN and durability class cannot be authenticated before deciding whether it is
above the durable frontier. Strict V2 readers therefore return
`ErrCommandWALV2CompressedRecordUnsupported` for both complete and terminal
compressed records. Production V2 journals disable outer segment compression;
a later format may enable it only after introducing and verifying framing that
keeps the required terminal identity prefix uncompressed.

V2 keeps the 72-byte envelope above and assigns the former reserved header
field at bytes `[54,56)` to a little-endian durability class:

| Value | Durability class | Recovery meaning |
|---:|---|---|
| 1 | Durable V2 frame class | this complete valid frame raises the durable frontier |
| 2 | Relaxed V2 frame class | eligible for suffix discard only above the durable frontier |

Zero and unknown classes are corruption. Encoders validate the class and all
semantic fields before mutating caller-owned destination storage.
An uncompressed active terminal tail is classifiable only when frame bytes
`[0,56)` persist the complete V2 identity, LSN, and durability class. A shorter
tail fails closed with `ErrCommandWALV2TailIdentityUnavailable` joined with
`ErrCorrupt`; recovery must not infer a missing class or LSN from write intent.

The journal assigns each LSN and retains its dependency debt under the same
serialization boundary. A relaxed append flushes dependency bytes to visibility
but does not issue stable file or namespace syncs. Its ordered debt entry pins
the exact dependency handles, required byte/RID frontiers, and any rotated
command-WAL file and successor-name obligations. A later durable command or
barrier deterministically coalesces debt through its assigned prefix, syncs the
exact files, stabilizes the retained namespaces, appends the durable V2 frame,
and then syncs the command WAL. That successful final WAL sync advances the
in-memory durable WAL LSN and releases covered debt. A successful synced
publication of an already-appended relaxed staged command publishes one
contiguous applied range through the new durable barrier LSN; it must not leave
the barrier below the durable frontier but above `AppliedCommandLSN`. A
successful synced checkpoint cleanup may also advance and release through the
already-durable `AppliedCommandLSN`: durable root coverage has superseded those
command frames,
and cleanup may already have deleted their segments. Cleanup or directory-sync
failure retains the debt; a later barrier must never reopen a deleted segment
through an obsolete rotation token. A failure before a durable frame append
retains the debt for retry; a failure after append or during the final WAL sync
is commit-ambiguous and poisons the open handle with `ErrRecoveryRequired`.

Every V2 command envelope containing a `RawKVBatch` payload with at least one
`SetRID` operation has exactly one `ExternalRefFenceV1` precondition. Frames
without `SetRID` have no RID fence, including `RawKVBatchV2` frames whose
pointer operations are all `SetMaterializedRID`. Its payload is:

```text
u32 UniqueRIDCount
bytes[32] SHA256(sorted unique u64-le RIDs concatenated in order)
```

Decode recomputes this fence from the canonical decoded `RawKVBatch` payload
before any RID lookup. Missing, duplicate, malformed, count-mismatched, or
digest-mismatched fences are corruption. The stable V1 fixtures remain under
`TreeDB/internal/commitlog/testdata/command_wal_v1_*.hex`; V2 fence and barrier
fixtures use the corresponding `command_wal_v2_*.hex` names.

V2 also reserves command kind `300`, system scope, and payload format `8` for
`DurablePrefixBarrierV1`. It is a durable, empty/no-op frame whose LSN advances
the recovery frontier without carrying a user mutation.

#### Multi-lane `CommandJournalPool` durability boundaries

When a store opens multiple command-WAL lanes through `CommandJournalPool`, all
configured lanes (`0..Lanes-1`) share a single directory-wide `JournalOwner`
lock and monotonic global LSN allocator while writing to independent per-lane
segment files:

- **Cross-lane payload emission and barrier sealing:** In multi-lane mode,
  concurrent payload frames on all lanes are emitted with durability class
  `CommandDurabilityRelaxed` so recovery can never observe a durable frame on
  one lane ahead of an unsynced lower-LSN frame on another lane. A durable
  request synchronizes its own lane, waits/synchronizes every unsynced
  predecessor lane (and any retained closed/unconfigured recovered segment
  handles), quiesces concurrent appends, and seals the contiguous prefix by
  appending and syncing a coalesced `DurablePrefixBarrierV1` frame on lane 0.
- **Shared-owner rotation synchronization:** Durable rotations (and rotations
  without stable resource capture or under durability-cut observation) on
  shared-owner lanes inside `CommandJournalPool` synchronize rotated segments
  and their parent directory namespace immediately during rotation
  (`syncRotation=true`, `deferRotationNamespace=false`). Relaxed appends on
  stable-resource-capturing shared-owner lanes (`CaptureStableResources=true`,
  `CommandDurabilityRelaxed`, `!syncWrite`, `!observe`) may defer the rotated
  segment's `msync`/`fsync` and parent directory namespace sync by handing a
  duplicated handle (plus any pending Darwin/BSD async `msync` barrier) into
  `CommandJournalPool`'s retained closed-segment set (`closedHandles` /
  `pendingRotatedPaths`, bounded to `maxPendingDeferredRotatedHandles` open
  descriptors by draining the oldest retained handles during relaxed-only
  workloads) and re-tagging that lane's unsynced LSNs to the
  closed segment path. Every durable barrier (`ensureContiguousDurableFrontier`,
  `FlushObserved(true)`, `SyncRecoveredClosedSegments`, `SyncDirtyLanesThroughCurrent`,
  `CaptureContiguousDurableBarrier`, and durable appends) awaits and syncs all
  retained closed segments via the platform persistence barrier
  (`stableio.SyncFile`) and their parent directory before sealing a durable
  frontier or emitting a durable frame, poisoning the pool fail-closed on any
  sync failure.
- **Descriptor-bound recovery:** Pool open enumerates segment names without
  pathname size skipping, opens every segment through the retained stable parent
  handle, decodes strictly with V2 frame validation, rejects duplicate LSNs,
  non-contiguous LSN holes above `InitialLSN`, incomplete tails, and active
  legacy payloads, retains `O_RDWR` handles for unsynced closed/unconfigured
  suffix segments, and verifies each opened active lane writer's physical
  identity against the scanned descriptor (allowing Linux zero-byte empty
  segments to promote cleanly to initialized fixed-WAL containers).

Current command kinds:

| Value | Kind | Scope | Payload format | Status |
|---:|---|---|---|---|
| 1 | `RawKVBatch` | raw KV | `RawKVBatchV1` or `RawKVBatchV2` | typed raw key/value command batch |
| 100 | `CollectionInsertBatchByID` | collection | `CollectionInsertBatchByIDV1` or `CollectionTypedBatchByIDV1` | deterministic collection insert/upsert-by-id batch |
| 101 | `CollectionDeleteBatchByID` | collection | `CollectionDeleteBatchByIDV1` | deterministic collection delete-by-id batch |
| 102 | `CollectionUpdateBatchByID` | collection | `CollectionUpdateBatchByIDV1` or `CollectionTypedBatchByIDV1` | deterministic collection update/replace-by-id batch |
| 103 | `CollectionRebuildVectorIndex` | collection | `CollectionRebuildVectorIndexV1` | deterministic collection vector-index rebuild command |
| 104 | `CollectionReplaceSourceByID` | collection | `CollectionReplaceSourceByIDV1` or `CollectionTypedSourceByIDV1` | atomic explicit delete-and-reinsert source command |
| 105 | `CollectionPersistPartitionLive` | collection | `CollectionRebuildVectorIndexV1` | deterministic standalone partition-live carrier publication; never authorizes a collection-row or column-graph rebuild |
| 108 | `CollectionRewriteTextIndex` | collection | `CollectionRewriteTextIndexV1` | deterministic collection text-v2 index rewrite/merge maintenance command |
| 109 | `CollectionTxnBatch` | collection | `CollectionTxnBatchV1` | deterministic atomic multi-document/multi-collection legacy transaction batch |
| 200 | `CatalogCreateCollection` | catalog | `CatalogCreateCollectionV1` | deterministic catalog create-collection command; old placeholder name is an alias only |
| 202 | `CatalogDropCollection` | catalog | `CatalogDropCollectionV1` | deterministic catalog drop-collection command; tombstones collection metadata and registered roots |
| 203 | `CatalogRenameCollection` | catalog | `CatalogRenameCollectionV1` | deterministic catalog rename-collection command; re-keys collection metadata and registered roots under target name (optionally dropping an existing target) |
| 300 | `DurablePrefixBarrier` | system | `DurablePrefixBarrierV1` | active V2 empty durable-frontier record used by explicit sync with no user mutation |

Current payload format IDs:

| Value | Payload format |
|---:|---|
| 1 | `RawKVBatchV1` |
| 2 | `NativeWireDeterministic` |
| 3 | `CollectionInsertBatchByIDV1` |
| 4 | `CollectionDeleteBatchByIDV1` |
| 5 | `CollectionUpdateBatchByIDV1` |
| 6 | `CatalogCreateCollectionV1` |
| 7 | `CollectionRebuildVectorIndexV1` |
| 8 | `DurablePrefixBarrierV1` |
| 9 | `RawKVBatchV2` |
| 10 | `CollectionReplaceSourceByIDV1` |
| 11 | `CollectionTypedBatchByIDV1` |
| 12 | `CollectionTypedSourceByIDV1` |
| 13 | `CollectionTypedMetadataByIDV1` |
| 18 | `CollectionRewriteTextIndexV1` |
| 19 | `CatalogDropCollectionV1` |
| 20 | `CatalogRenameCollectionV1` |
| 21 | `CollectionTxnBatchV1` |

Format 19 (`CatalogDropCollectionV1`) is accepted only for catalog drop kind
202 (`CommandScopeCatalog`). Its payload is the raw non-empty UTF-8 collection
name bytes (empty or whitespace-only payloads fail closed as corrupt). Replay
tombstones the collection's system metadata, incarnation marker, and registered
root entries; replaying a drop for an already-absent collection publishes an
idempotent no-op boundary that advances `AppliedCommandLSN`.

Format 20 (`CatalogRenameCollectionV1`) is accepted only for catalog rename kind
203 (`CommandScopeCatalog`). Its little-endian binary payload is:

- `u16 version` (must equal `1`; unknown versions fail closed with `ErrCommandWALUnsupportedVersion`)
- `u8 flags` (bit `0` = `dropTarget`; unknown flag bits fail closed as corrupt)
- `u32 from_len`
- `u32 to_len`
- `from_len` bytes of source collection name (non-empty, non-whitespace UTF-8)
- `to_len` bytes of target collection name (non-empty, non-whitespace UTF-8, must differ from `from`)

Truncated payloads, trailing bytes, empty/whitespace names, or `from == to` fail
closed as corrupt. Replay atomically moves the source collection's metadata,
incarnation marker, document generation, and registered root/overlay entries to
`to`, tombstoning `from` (and any replaced target entries when
`dropTarget=true`); replaying a rename whose source is already absent publishes
an idempotent no-op boundary that advances `AppliedCommandLSN`. Collections with
typed-column storage or vector indexes (whose immutable binary manifest and
physical asset headers embed the source collection name) fail closed with
`ErrRenameCollectionUnsupported` before any catalog mutation or WAL append.

Format 13 is accepted only for collection update kind 102. Its little-endian
payload is u16 version 1, u64 schema hash, u32 column count, u32 row count, then
u32-length-prefixed collection, sorted metadata column names, and sorted unique
rows. Each row contains ID, retained JSON after-image, and one string after-value
per column. Zero metadata columns is valid; zero rows is not. It contains no
content/vector values or physical coordinates. Replay resolves IDs against the
preceding authoritative snapshot and uses the metadata publication planner,
never a full typed replacement. Duplicate IDs/columns, bad ordering or UTF-8,
truncation, trailing bytes, schema mismatch and invalid after-images fail closed.

`RawKVBatchV1` and `RawKVBatchV2` share this payload framing:

```text
u16 Version        // 1
u32 OpCount
Op[OpCount]

Op:
u8  Op             // 1=set, 2=delete, 3=set-by-value-log-RID, 4=delete-range,
                   // 5=set-by-materialized-value-log-RID (V2 only)
u32 KeyLen          // for delete-range: StartLen, or 0xffffffff for nil/unbounded
u32 ValueLen        // for delete-range: EndLen, or 0xffffffff for nil/unbounded
bytes Key[KeyLen]   // omitted when delete-range StartLen is 0xffffffff
bytes Value[ValueLen] // omitted when delete-range EndLen is 0xffffffff
```

`SetMaterializedRID` encodes `ValueLen >= 8`, followed by a non-zero
little-endian `u64 RID` and the exact logical value bytes. `RawKVBatchV1`
rejects this operation. `RawKVBatchV2` recovery either reuses an existing record
whose RID and bytes both match or appends the bytes under that exact RID before
publishing the pointer. A present RID with different bytes is corruption.
Materialized RID operations are self-contained and do not enter the external
RID fence; `SetRID` operations in the same V2 payload retain the normal fence
and stable dependency closure. Live encoding selects V2 only through an
explicit directly durable or durable-prefix-participant append mode and only
within the shared 64 KiB/value, 1 MiB/frame, and 256-operation bounds. An
ordinary relaxed append and a reusable intent with no declared final durability
boundary use V1 even if pointer entries retain logical value bytes. A grouped
participant's envelope remains individually relaxed; its later durable-prefix
barrier is the acknowledgement boundary that stabilizes the preceding frame.

Grouped public native collection publications use that same existing barrier record and
frame encoding. Their mutation frame keeps its own LSN; group completion may add
a root-neutral canonical LSN without changing the logical transaction sequence.
There is no additional native WAL format or native durability coordinator.
An uncontended native request may instead use the existing synchronous mutation
envelope directly, without an extra barrier frame. An explicit standalone
journal fence on a native durable fixed writer uses the existing forced prefix
completion and persistent dependency ordering. An eligible standalone request
can acknowledge from its own verified completion using those same frames and
dependency rules. The relaxed ext4-stream ACK continues to publish its applied
root through the checkpoint path.

A `RawKVBatch` command frame is one atomic command: one frame, one `LSN`, and
all contained operations decode as one batch. Delete operations require
`ValueLen=0`. Delete-range operations use half-open `[start,end)` semantics;
nil start/end bounds are unbounded and are encoded with the `0xffffffff` length
sentinel. Malformed delete-range payloads (for example bounded `start >= end` or
extra bytes after a nil-bound sentinel) fail closed as corrupt. Public APIs treat
empty or reversed range deletes as no-ops and do not emit dangerous command-WAL
mutations for them.

Target raw KV entry revisions do not require per-operation sequence fields in
`RawKVBatchV1`: one mutation revision applies to all raw keys touched by the
frame. That revision is the command frame `LSN` when the LSN allocator is seeded
above the persisted raw-KV revision floor; otherwise the command/envelope must
carry one effective mutation revision from the same domain. Target conditional
raw KV transactions should express point-read preconditions and replay result
assertions through the existing `CommandEnvelope.Preconditions` and
`CommandEnvelope.ResultAssertions` extension areas when that is sufficient. A
new raw KV payload version is allowed only if #3423 proves the envelope
extensions cannot encode the required deterministic guard data without
compromising decode speed or replay correctness.

Writers may use compact all-zero set payload variants when every operation is a
set with the same non-empty zero-filled value length:

```text
u16 Version        // 2
u32 OpCount
u32 ValueLen
ZeroOp[OpCount]

ZeroOp:
u32 KeyLen
bytes Key[KeyLen]
```

Version 3 is the same compact zero-set payload with a narrower per-key length
field and is valid only when every key length fits in `u16`:

```text
u16 Version        // 3
u32 OpCount
u32 ValueLen
ZeroOp[OpCount]

ZeroOp:
u16 KeyLen
bytes Key[KeyLen]
```

Readers expand version 2 and version 3 entries to ordinary `RawKVBatch` set
operations with a zero-filled `Value[ValueLen]`; the command frame still carries
payload format `RawKVBatchV1`.

`CatalogCreateCollectionV1` payload:

```text
u16 Version        // 1
u32 CollectionNameLen
u32 MetadataLen
bytes CollectionName[CollectionNameLen]
bytes Metadata[MetadataLen] // canonical collection metadata JSON or TMZ1 ZSTD envelope
```

Persisted collection metadata values (in both the system-tree catalog and
`CatalogCreateCollectionV1` command-WAL payloads) are encoded as canonical JSON
when `len(rawJSON) <= 2048` bytes. When `len(rawJSON) > 2048` bytes and ZSTD
compression (`SpeedDefault`) produces a strictly smaller payload, the metadata
is stored in a `TMZ1` envelope:

```text
bytes Magic[4]     // ASCII "TMZ1"
bytes ZstdFrame[]  // standard ZSTD frame encoding canonical collection metadata JSON
```

Decoders detect the 4-byte `"TMZ1"` prefix (plain JSON always begins with `'{'`)
and enforce a strict `1 MiB` (`1 << 20` bytes) maximum decoded size, failing
closed on corrupt or oversized frames.

The payload name and decoded metadata name must match. Replay is idempotent only
when an existing catalog entry has identical normalized metadata; incompatible
metadata fails closed before advancing `AppliedCommandLSN`.

Collection vector-index declarations are stored in the canonical collection
metadata JSON under top-level `vector_indexes`. The current collection metadata
JSON version is `7`. Version 5 introduced persisted `scalar_u8_calibration`,
version 6 introduced compound-index components, and version 7 adds
`vector_indexes[].representation`, including `cosine_normalized_f32_v1`.
Quantized score-plane
declarations, when present, live under `vector_indexes[].quantized_indexes` and
are declarations only until matching derived assets are built and loaded; explicit
quantized query modes must fail closed when those assets are absent or stale.

### Vector-index metadata and live-overlay carriers

New vector-index declarations use `column_graph`; omitted strategy on a new
request normalizes to that strategy. Persisted metadata that declares the
retired `native_runtime` strategy, or whose omitted strategy has an ambiguous
legacy meaning, is rejected during open and replay. Pre-alpha data using the
retired format requires a fresh data directory and re-ingestion; it is not
silently migrated or reinterpreted as ColumnGraph.

The collection document generation is stored as a big-endian `uint64` at
`collections/document-generation/<collection>`; an absent key is generation
zero. Successful document mutations advance it with their primary publication.
Physical root remapping and vector-index-only publication do not advance it.

For a standalone ready vector-partition generation, `meta` may also contain the
optional `partition_live` object. Native roots write version `3`; version `1`
is the earlier inline snapshot representation accepted by the pre-alpha restore
path and fully materialized as V3 on its first compact publication. The unsafe
intermediate compact version `2` is rejected because it did not retain
inactive-domain epoch high-water. A `column_graph` index stores the object in
an otherwise graph-empty `<collection>/vector-index/<index_name>` live-overlay
carrier; immutable column-graph/router/search-pack assets remain the base and
are not copied into that root. The live object is part of one
atomic vector-index snapshot, not a sidecar or a second mutation log. The object
persists the immutable partition binding (index-definition digest, source
identity, partition generation, pack-to-domain mapping, and canonical
representatives covering every mapped domain) separately from the mutable live
revision and exact collection document-generation coverage. The immutable
source generation and collection document generation are separate clocks and
are never compared numerically. The V3 object also persists the cutover count,
the exact owner-record count (including tombstones), one active owner epoch,
one active epoch for every nonempty logical-domain delta, and a monotonic global
domain-epoch high-water that survives domain retirement, generation rebind, and
reopen. Owner values live at
`partition_live/owner/<20-digit epoch>/<stable ID>`. Domain-native records live
at `partition_live/domain/<20-digit domain>/<20-digit epoch>/<native key>` and
use the ordinary `meta`, `node/`, `edge/`, `tomb/`, and `doc/` encodings. A
normal mutation rewrites compact `meta`, the changed owner key, and only dirty
native records from touched domains. It does not rewrite unchanged owners or
untouched domain graphs. Cutover advances the relevant epoch and emits the new
complete owner or domain record set; old epochs are unreachable garbage and a
later domain incarnation always receives an epoch above every retired epoch.

Open validates the supported tag, exact parent source coverage, bounded owner and node
counts, complete domain mappings and representatives, canonical unique owners,
nondecreasing domain/vector representative order, no nested live overlays, and
a bidirectional match between every nondeleted owner and every current delta
row. V3 additionally requires the exact external owner-record cardinality and
nonzero unique active epoch descriptors no greater than the persisted global
high-water, and loads only records in those epochs. Missing, duplicate,
orphaned, cross-domain, mixed-epoch, stale, or malformed live
state fails closed as an invalid vector-index snapshot; it is never repaired by
scanning immutable packs on the search path. A newly published immutable
partition generation replaces the old live object with an empty binding in one
durable snapshot. This is a pre-alpha format addition: V1 inline roots have the
bounded one-time materialization above; other old experimental directories may
require rebuild, and no broader migration format is provided.

Column-enabled collection metadata is stored inside the canonical collection
metadata JSON under `options.column_store`. It is production-facing
control-plane state, not a sidecar hint. Current normalized fields are:

- `enabled`: column storage is enabled for the collection.
- `columns`, `sort_key`, and `aggregate_metadata`: declared projection schema,
  analytical ordering, and aggregate metadata definitions. Aggregate metadata
  definitions may include exact string predicate coverage; metadata assets are
  only eligible for matching physical queries with identical predicate, group,
  value, hour-bucketing where applicable, and aggregate shape.
- `retained_payload` and `reconstruction`: how non-column row bytes and column
  values reconstruct full documents. The current default retained-payload policy
  is `non-column`.
- `asset_manager`: the typed column asset manager. Current production metadata
  requires `kind="value-log"` and an isolated namespace.
- `manifest_root`: descriptor for the collection system root that owns the
  active column manifest identity record. The root name must be
  `<collection>/column/manifest`, and its storage policy must match
  `control_root_storage_policy`.
- `active_manifest`: published column manifest identity
  `{generation, format, version, checksum}`. Current format is `tcs1`, version
  `1`.
- `recovery_authoritative_manifest` and
  `recovery_authoritative_applied_command_lsn`: the manifest generation and
  command stream boundary considered safe for recovery. When `active_manifest`
  is present, the recovery-authoritative identity must also be present and must
  match it until a later format explicitly supports split active/recovery
  generations; the applied command LSN must also be present and non-zero.
- `profile_support`: current production default is `durable-only`.
  `benchmark-relaxed` is permitted only for explicit benchmark/experimental
  use under relaxed durability modes.
- `typed_column_compression`: declared typed-column block compression policy.
  Current production default is `lz4`; `none` is an explicit isolation policy,
  `snappy` and `minlz` are opt-in codecs, and unsupported codecs fail closed
  during metadata normalization. Durable typed-column granule/section/stats
  compression wire codes (`typedcolumn.Compression`, `uint8`) are:
  - `0`: `none` (uncompressed)
  - `1`: `snappy`
  - `2`: `lz4`
  - `3`: `zstd`
  - `4`: `zstd_dict` (deferred)
  - `5`: `minlz` (`minlz.Encode(..., minlz.LevelFastestSIMD)`, retained only
    when strictly smaller than raw; decoders must pre-validate
    `minlz.IsMinLZ(payload)` and exact `decodedLen == rawBytes` before
    allocating decode output and invoking `minlz.Decode`, failing closed on
    invalid/non-MinLZ/mismatched-length payloads).
- `typed_column_section_compression`: whole-image section compression policy for
  eligible `tcs1_typed_column_part` sections. Empty/default selects `zstd` when
  `typed_column_compression` is also defaulted; otherwise it follows the
  explicit typed-column compression policy (`none`, `snappy`, `lz4`, `minlz`, or
  `zstd`). Current production default is `zstd`; unsupported section codecs fail
  closed.
- `locator`: current default strategy is `side-index`.
- `schema_hash`: normalized hash of stable column schema/config fields used for
  cache identity invalidation. Manifest generation and recovery LSN are not
  schema-hash inputs.

Issue `#1753` added `TreeDB/internal/typedcolumn` as the transplanted
`experiments/colgranule` typed-column data plane. Issues `#1754`/`#1755` connect
it to production collection metadata for opt-in scalar `typed_column_part`
owners; issue `#1756` adds fixed-dimension `float32_vector` dense sections. The
transplant and adapter boundaries are documented in `typed-column-transplant.md`
and `typed-column-adapter.md`; closeout evidence and #1736 COW-maintenance
handoff facts are recorded in `typed-storage-closeout-1758.md`.

Typed-column part images optionally embed a `column_stats` section (`TCST`,
section version `1`, envelope version `1`; see `typed-column-stats.md`). For
integer stats (`int64_count_sum_min_max_v1`), payload version `1` stores
part-level and per-block counts, checked `int64` sums (`sum_valid`, `sum`), and
`min`/`max`. Payload version `2` (`Int64StatsPayloadVersionV2 = 2`, written when
128-bit sums are populated) extends the v1 wire payload by appending part-level
and per-block signed 128-bit sums (`has_sum128` `u8`, `sum128_lo` `u64` LE,
`sum128_hi` `i64` LE) after the v1 block array. Decoders accept both payload
versions `1` and `2`, validate that the 128-bit sum of all blocks equals the
part-level 128-bit sum when present, and fail closed on unknown versions or
validation mismatches.

As of issue `#2297`, normalized column-store metadata records production
typed-column compression policy. The default policy requests `lz4` for
supported typed-column block families and `zstd` for eligible typed-column image
sections whose raw length can be validated from existing metadata, including
dictionary and pruning metadata sections. Compression is kept only when it is a
strict stored-size win; unsupported field/layout families remain uncompressed
unless a benchmark override explicitly forces them, in which case writers fail
closed. `none` disables the production policy for isolation when set on both the
block and section policies and is part of the schema hash.
Plain zstd (`zstd`) is a production-supported whole-image section codec and a
decode-supported typed-column block codec for internal benchmark-relaxed storage
experiments. Public production metadata still rejects
`typed_column_compression=zstd`; production-default block writers continue to
choose `lz4` unless configured otherwise with supported production values. Zstd
dictionary mode (`zstd_dict`) is deferred and unsupported for typed-column
blocks, image sections, and public metadata.

Readers must fail closed for a column-enabled collection when:

- active manifest metadata is missing required recovery-authoritative metadata,
- active and recovery-authoritative identities disagree,
- the manifest root descriptor does not match the collection system root name/policy,
- manifest identity format/version/checksum fields are invalid,
- the recovery-authoritative applied command LSN is zero while an active manifest
  is present, or
- a durable-only column collection is opened under a relaxed durability mode.

For typed-column parts specifically, readers and maintenance planners must reject
unsupported image versions, descriptor versions, manifest identity versions,
schema-hash drift, field-owner/value-type mismatches, `vector_dims` and
fixed-width layout mismatches, and kind/generation/part/checksum/range mismatches
from headers, descriptors, manifest identities, or refs whenever possible. They
must fail closed before full payload decode or per-row allocation when those
compact records already prove the format unsupported. Rebuild benchmark and
experiment directories rather than relying on implicit migrations during the
pre-alpha period; future migration tooling requirements are owned by
`typed-column-schema-evolution.md`.

`CollectionInsertBatchByIDV1` payload:

```text
u16 Version        // 1 (raw), 3 (S2-compressed version-1 body), 4 (Zstd-compressed version-1 body), 5 (MinLZ-compressed version-1 body), 6 (Zstd-compressed lossless BSON-columnar body), or 7 (MinLZ-SIMD-compressed lossless BSON-columnar body)

// Version 1 (raw):
u32 CollectionLen
u32 DocumentCount
bytes Collection[CollectionLen]
Document[DocumentCount]

Document:
u32 IDLen
u32 DocumentLen
bytes ID[IDLen]
bytes Document[DocumentLen]

// Version 3 (legacy S2-compressed, retained for read compatibility; version 2 is
// reserved by colocated vector mutation envelopes):
u32 UncompressedLen // canonical version-1 payload byte length (10 <= UncompressedLen <= 128 MiB)
bytes S2Block[...]  // S2 block decoding to an exact version-1 payload (non-recursive)

// Version 4 (Zstd-compressed; active default compressed encoder for large
// multi-document insert batches >=16 KiB and <=128 MiB when compression reduces
// total payload size by at least 12.5%, minimizing fdatasynced NVMe WAL volume):
u32 UncompressedLen  // canonical version-1 payload byte length (10 <= UncompressedLen <= 128 MiB)
bytes ZstdFrame[...] // Zstd frame decoding to an exact version-1 payload (non-recursive)

// Version 5 (MinLZ-compressed; retained for decode/replay compatibility):
u32 UncompressedLen   // canonical version-1 payload byte length (10 <= UncompressedLen <= 8 MiB)
bytes MinLZBlock[...] // MinLZ block decoding to an exact version-1 payload (non-recursive)

// Version 6 (Zstd-compressed lossless BSON-columnar; fallback for columnar
// bodies exceeding 8 MiB minlz.MaxBlockSize and retained for replay compatibility):
u32 UncompressedLen   // exact uncompressed columnar body byte length (12 <= UncompressedLen <= 128 MiB)
bytes ZstdFrame[...]  // Zstd frame decoding to inner columnar header (InnerVersion=1, Collection, DocumentCount, FieldSpecs, IDsColumn, FieldColumns)

// Version 7 (MinLZ-SIMD-compressed lossless BSON-columnar; active default
// encoder for large uniform-schema BSON multi-document insert batches >=16 KiB
// whose columnar body is <=8 MiB, across both command_wal_durable and
// command_wal_relaxed when compression reduces total payload size by >=12.5%
// vs raw version 1; non-BSON, heterogeneous, or unsupported-type batches fall
// back cleanly to version 4):
u32 UncompressedLen   // exact uncompressed columnar body byte length (12 <= UncompressedLen <= 8 MiB)
bytes MinLZBlock[...] // MinLZ LevelFastestSIMD block decoding to inner columnar header (InnerVersion=1)
```

Decoders and validators reject version-3, version-4, version-5, version-6, and
version-7 payloads whose `UncompressedLen` is below the format header minimum
(10 bytes for versions 3–5; 12 bytes for versions 6–7) or exceeds `128 MiB`
(`ErrRecordTooLarge` above `128 MiB`), whose version-5/7 `UncompressedLen`
exceeds `8 MiB` (`minlz.MaxBlockSize`) or whose version-5/7 body fails
pre-allocation `minlz.IsMinLZ` header/length validation, whose decoded length
does not match `UncompressedLen`, whose compressed block/frame fails to decode,
whose decoded version-3/4/5 body does not begin with `Version == 1`, or whose
decoded version-6/7 columnar body has an invalid inner version, unsupported BSON
field type, embedded NUL key byte, truncated/trailing bytes, or reconstructed
version-1 payload length exceeding `128 MiB`.

`CollectionUpdateBatchByIDV1` uses the same canonical payload layout as
`CollectionInsertBatchByIDV1`; each document is the final accepted replacement
for the listed ID after user callbacks or declarative updates have resolved.

`CollectionTypedBatchByIDV1` carries accepted typed values separately from
retained JSON. It is a logical command payload in the existing journal, not a
physical typed-asset image or a second collection log. Integers and FP32 bits
are little-endian:

```text
u16 Version        // 1
u64 SchemaHash     // nonzero declared typed-storage schema hash
u32 ColumnCount     // positive
u32 DocumentCount   // positive; empty API batches do not emit typed frames
u8 Flags           // bit 0=LegacyProjection; other bits must be zero
u32 CollectionLen
bytes Collection[CollectionLen]
Column[ColumnCount]
Document[DocumentCount]

Column:            // strictly increasing lexical field name
u32 NameLen
bytes Name[NameLen]
u8 Type            // 1=string, 2=float32_vector
u32 Dimensions     // zero for strings; positive for vectors

Document:          // strictly increasing nonempty ID
u32 IDLen
bytes ID[IDLen]
u32 RetainedLen
bytes Retained[RetainedLen]
Value[ColumnCount] // descriptor order

StringValue:
u32 ByteLen
bytes String[ByteLen] // valid UTF-8

VectorValue:
u32 Float32Bits[Dimensions]
```

The fixed header is 23 bytes: flags are at offset 18 and the collection length
starts at offset 19. `LegacyProjection` identifies the existing trusted FP32
insert API and preserves its retained-document admission semantics. It requires
exactly one FP32 vector descriptor and is valid only for insert kind `100`.
Flags zero selects the general typed-batch admission contract; replay must not
infer the originating API from the schema alone.

The payload has no null/missing values or implicit numeric conversion. Unknown
versions/types/flag bits, zero row/column counts, invalid dimensions, duplicate
or unsorted descriptors/IDs, nonfinite vectors, invalid UTF-8 string values,
truncated lengths, and trailing bytes fail closed. The
append validator scans the payload without constructing typed rows; the owning
decoder validates bounds before allocating row/value buffers. Collection
admission additionally checks the configured schema and field ownership. A
schema hash is not a new collection-incarnation identifier and does not permit
unsupported drop/recreate operations or raw catalog replacement.

Insert kind `100` and update kind `102` share this typed payload format.
An update payload contains only accepted final replacements, not arbitrary
callbacks or an instruction to read indexed values from retained JSON. Missing
update IDs retain the collection API's no-op behavior and are not turned into
inserts by replay.

`CollectionDeleteBatchByIDV1` payload:

```text
u16 Version        // 1
u32 CollectionLen
u32 IDCount
bytes Collection[CollectionLen]
ID[IDCount]

ID:
u32 IDLen
bytes ID[IDLen]
```

Collection batch payloads require a non-empty collection name and non-empty
document IDs. Encoders canonicalize entries by strictly increasing document ID
before writing the payload, and decoders reject duplicate or out-of-order IDs.

`CollectionReplaceSourceByIDV1` contains exactly one canonical delete payload
and one canonical insert payload for the same collection:

```text
u32 DeletePayloadLen
bytes CollectionDeleteBatchByIDV1[DeletePayloadLen]
bytes CollectionInsertBatchByIDV1[remaining payload]
```

The frame is one logical source replacement. Recovery applies its delete set
and complete parent/child document set through the same atomic multi-root
publisher; it never exposes the nested operations as separate applied LSNs.

`CollectionTypedSourceByIDV1` (format 12, same command kind 104) uses the same
outer length framing, but its remaining section is `CollectionTypedBatchByIDV1`
instead of an insert-JSON payload. The canonical delete and typed sections must
name the same collection. The typed section must have flags zero and at least
one inserted row; its version, schema hash, ordering, lengths and carrier
validation remain unchanged. Unknown versions and malformed sections fail
closed. Delete-only typed source calls use format 10 with no inserted documents;
there is no indexed insertion payload to reconstruct. One frame and one applied
LSN cover both sets, including same-ID delete/reinsert; insertion wins.

`CollectionRebuildVectorIndexV1` payload:

```text
u16 Version        // 1
u32 CollectionLen
u32 IndexNameLen
bytes Collection[CollectionLen]
bytes IndexName[IndexNameLen]
```

The collection and index names must be non-empty. The command payload names the
logical rebuild request only; it does not carry vector graph bytes, physical root
deltas, or a vector-only sidecar file. Normal execution and replay re-enter the
collection vector-index rebuild path for the named index. For `column_graph`
indexes, that path publishes inverse norms, HNSW adjacency, base row references,
returned document IDs, and declared quantized code score planes as vector-index
state assets, and records vector-index control identity in the `TVIS` state
record. Quantized assets use role `quantized_codes`; scalar_u8 assets use asset
ids `quantized/<name>/codes` with `byte_vector` / `raw_fixed_bytes`, while
`rabitq_1bit` v1 assets use asset ids `quantized/<name>/packed_codes`,
opt-in `rabitq_1bit_fastscan` v1 assets use asset ids
`quantized/<name>/rabitq_1bit_fastscan/packed_codes`, and
prototype `brq_1bit` v1 assets use asset ids
`quantized/<name>/brq_1bit/packed_codes` with `packed_bit_vector` /
`raw_packed_bit_vector`, `float16` v1 assets use asset ids
`quantized/<name>/float16/codes` with `float16_vector` / `raw_float16_vector`,
`bfloat16` v1 assets use asset ids `quantized/<name>/bfloat16/codes` with
`bfloat16_vector` / `raw_bfloat16_vector`, `fp8_e4m3` v1 assets use asset
ids `quantized/<name>/fp8_e4m3/codes` with `byte_vector` / `raw_fixed_bytes`
plus a per-vector `fp8_scale` (`float32` / `raw_float32`) side column, and
`sq4` v1 assets use asset ids `quantized/<name>/sq4/codes` with
`packed_uint4_vector` / `raw_packed_uint4_vector` plus per-vector `sq4_min` and
`sq4_scale` (`float32` / `raw_float32`) side columns storing FWHT-rotated
(`dc_preserving_perm_fwht2_exact_v1`) asymmetric 4-bit codes with the rotation config
hash embedded in the typed-column schema identity so unrotated/mismatched assets
fail closed. Query modes that select quantized assets fail closed
when matching state is absent or stale. Old
adjacency-source refs are `#1989-quarantined` compatibility. Current graph
manifests may still contain row graph refs and legacy layer-source trailer refs
for compatibility; new derived-state refs belong in vector-index state. Replay
outcomes that are defined no-ops, such as a strategy/config drift status that no
longer requires a
physical rebuild, must still publish a no-op command-WAL boundary and advance
`AppliedCommandLSN`. Corrupt payloads, unsupported payload versions, and
undefined replay outcomes fail closed before advancing `AppliedCommandLSN`.

`CollectionRewriteTextIndexV1` payload (command kind `CollectionRewriteTextIndex` = 108, scope `collection`, payload format 18):

```text
u16 Version                // 1
u16 Flags                  // bit 0: Force, bit 1: DisableTombstonePurge (bits 2..15 reserved, must be 0)
u32 TargetPostingsPerBlock // 0 uses default target postings per sealed block
u32 CollectionLen          // non-zero
u32 IndexNameLen           // non-zero
bytes Collection[CollectionLen]
bytes IndexName[IndexNameLen]
```

The collection and index names must be non-empty, unknown flag bits fail closed
with `ErrCorrupt`, unsupported versions fail closed with
`ErrCommandWALUnsupportedVersion`, and lengths must consume the payload exactly
(no truncation or trailing bytes). Transient budgets (`MaxTerms`,
`MaxPostingBlocks`, `MaxPostings`, `MaxDuration`), `DryRun`, and maintenance
policy thresholds are evaluated before appending any WAL frame; dry-run,
zero-debt fast-skip, below-threshold, budget-exhausted, and no-op runs append
zero command-WAL frames. When a concrete rewrite applies, replay re-executes
the logical text-v2 rewrite deterministically with the recorded options and
unbounded budgets, publishing either the resulting ordered-root deltas or a
no-op command-WAL boundary (`AppliedCommandLSN` advancement) if no rewrite work
remains.

`CollectionTxnBatchV1` payload (command kind `CollectionTxnBatch` = 109, scope `collection`, payload format 21):

```text
u16 Version                      // 1
u32 CollectionCount              // >= 1
CollectionBatch[CollectionCount]

CollectionBatch:
u32 CollectionNameLen            // non-zero
bytes CollectionName[CollectionNameLen]
u32 PutCount                     // PutCount + DeleteCount >= 1
Put[PutCount]
u32 DeleteCount                  // PutCount + DeleteCount >= 1
Delete[DeleteCount]

Put:
u32 DocIDLen                     // non-zero
bytes DocID[DocIDLen]
u32 DocLen                       // >= 0 (0 preserves an empty non-nil document)
bytes Doc[DocLen]

Delete:
u32 DocIDLen                     // non-zero
bytes DocID[DocIDLen]
```

Format 21 (`CollectionTxnBatchV1`) is accepted only for command kind 109
(`CommandKindCollectionTxnBatch`) with `CommandScopeCollection`; scope or format
mismatches fail closed with `ErrCorrupt`. All integer fields are little-endian.
Unsupported payload versions (anything other than `1`) fail closed with
`ErrCommandWALUnsupportedVersion`. `CollectionCount` must be at least 1, each
`CollectionNameLen` and every put/delete `DocIDLen` must be non-zero, and each
`CollectionBatch` must contain at least one put or delete
(`PutCount + DeleteCount >= 1`). `DocLen == 0` is valid and decodes as an empty
non-nil document (`[]byte{}`) rather than a deletion tombstone. Overflow,
truncation, or trailing bytes fail closed with `ErrCorrupt`. Read-only or
zero-net-mutation transactions append zero `CollectionTxnBatch` frames on live
commit. On crash-recovery replay, the handler opens a single transaction over
the replay `CollectionManager`, stages all decoded per-collection puts and
deletes, and commits them in one atomic multi-collection COW B+Tree and system
catalog publication bound to the replayed command-WAL intent (or publishes a
no-op command-WAL boundary advancing `AppliedCommandLSN` if no net mutations
remain).

Command kind `CollectionPersistPartitionLive` (105) deliberately reuses this
bounded name payload, but its semantics are narrower than kind 103. Replay may
restore or publish only the `partition_live` carrier for the exact active ready
manifest and its already-published router representatives. It must not scan
collection rows, fold column assets, or rebuild either a native graph or a
`column_graph`. Missing or mismatched manifest/router identity fails recovery
closed. The first empty carrier command establishes the durable binding;
checkpoint recovery loads and validates that carrier before applying any later
ordinary collection mutation command. Each foreground or replayed command-WAL
document command derives compact carrier metadata plus the changed owner and
dirty touched-domain records before publication and includes that delta in the
same ordered root group as the document,
typed-column, locator, and system-root updates. The command's durable
`AppliedCommandLSN`, exact live revision, and collection document-generation
coverage therefore become visible atomically; there is no post-replay carrier
frame, collection scan, or serialization of untouched logical domains. A later
checkpoint fences that already-atomic root group.

`ExternalRefs`, `Preconditions`, and `ResultAssertions` are length-delimited
sections so PR1 can harden framing before replay uses them. The PR1 external-ref
section starts with `u32 Count`; each ref is:

```text
u16 Class          // 1=value-log, 2=leaf-log, 3=payload file
u16 Flags
u32 PathLen
u64 FileID
u64 Offset
u64 Length
bytes[32] Digest
bytes Path[PathLen]
```

The typed `ExternalRefs` layout remains reserved and inert: current V1 and V2
encoders and decoders reject every non-empty section with
`ErrCommandWALUnsupportedExternalRef`. RawKV `SetRID` instead uses the active V2
`ExternalRefFenceV1` precondition plus exact-handle dependency debt and is not
disabled by this quarantine. Activating the general typed section still
requires its resource producers, sync/recovery ownership, and deletion policy
to land atomically.

Precondition and result-assertion sections each start with `u32 Count`; every
entry is:

```text
u16 Type
u16 ReservedZero
u32 PayloadLen
bytes Payload[PayloadLen]
```

Readers must fail closed on:

- old raw `commitlog.Record` payloads when reading as command WAL;
- unsupported required frame versions;
- unknown command kinds;
- unknown critical flags;
- malformed section lengths before allocating section-owned objects;
- corrupt complete physical segment CRC;
- duplicate command `LSN` during segment scan.

Activation must begin from a clean WAL state or an explicit rebuild. The command
WAL implementation does not need to replay old raw batch segments in command WAL
directories.

`AppliedLSN` is the durable checkpoint proof for typed command frames. It is
metadata for the same commit-log sequence stream, not a collection-specific
applied marker. Recovery skips typed command frames with `LSN <= AppliedLSN`
and replays complete frames with higher LSNs through the deterministic command
executor before serving reads.

The V1 physical storage target for `AppliedLSN` is the in-page-marked meta-page
field named `AppliedCommandLSN`, encoded by the command-WAL meta extension in
Section 3.1 at body offset 68 / page offset 84. `MaxEntryRevision` is encoded
in the same selected meta body only when the revision-extension marker at body
offset 76 is present. These fields must be selected atomically with the roots
that contain the corresponding command effects. PR1 may document a blocking
reason to revisit this before PR2 starts, but storage-format
implementation must not proceed with both meta-page and system-root storage as
live options. A sidecar cleanup file, manifest, stats record, format-config
marker, or post-commit maintenance record is not authoritative state for
recovery.

The deprecated collection root-delta WAL format (`collection_wal_v1`,
`wal/collection-l*.log`, `WALLSN`, `CollectionSeq`, and collection root-delta
frames) is not an active storage target. Its detailed design is preserved only
in `collection-wal-durability-plan.md` as historical analysis for external-ref,
crash-recovery, checkpoint, and fail-closed risks.

## 10. File Naming Conventions

Current canonical names:

- commit log: `wal/commit-l<lane>-<seq>.log`
- value log: `value_vlog/value-l<lane>-<seq>.log`
- split leaf log: `leaf_vlog/value-l<lane>-<seq>.log`

Recovery parser may accept historical value-log and commit-log file names before
`command_wal_v2` activation. Once command WAL is enabled, command frames use the
shared `commit-l<lane>-<seq>.log` segment family and old raw batch payloads are
unsupported.

## 10.1 Retained Vector-Partition Benchmark Sidecars

Two JSON files may sit at the root of a *retained* M3 benchmark database
directory (one produced with `-m3-persist-db`). They are not engine structures:
no TreeDB read or write path consults them, and an ordinary database never
contains them. They are documented here because they are immutable on-disk
files inside a database directory, and because the second one is required for
that directory to reopen through the benchmark's retained-variant path.

- `vector_partition_variant_v1.json` — the retained variant descriptor,
  `m3_persistent_variant_descriptor_v6`, capped at 1 MiB. Carries the build
  identity, source/artifact/router identities, overlap accounting, partition
  loads, and (for byte-bounded builds) the logical-domain/physical-pack shard
  plan, the SHA-256 of the generation record, and that record's byte length.
- `vector_partition_shard_generation_v1.json` — the shard generation record,
  `treedb_vector_partition_shard_generation_v1` schema 1, capped at 256 MiB.
  Carries the byte-bounded plan, the overlap config, the full realized
  membership list, its SHA-256, and the membership-derived per-pack
  home/overlap/total row and byte summaries. Roughly 5 MB at 100k rows and
  15 MB at 250k rows with the selected 0.2 overlap ratio.
  Graph-aware home construction additionally carries optional `home_packing`:
  the fixed policy, canonical parent SHA-256, exact request SHA-256, and
  SHA-256 of the physical home array in parent ordinal order. The array itself
  is not duplicated: it is reconstructed from the `Home` memberships.
  Decode checks its digest, nonempty packs and exact within-domain home-load
  bound; retained admission also binds the parent and selected adapter to the
  variant descriptor. M0 revalidates the full parent/request before reuse.
  Absence is the legacy ordinal-control record, never new solver evidence.

Both are written once with `O_EXCL` and `fsync`, and are never rewritten in
place; a rebuild uses a fresh directory. The pair is fail-closed on reopen: a
variant descriptor carrying a non-zero `shard_plan` must be accompanied by a
generation record whose file SHA-256 equals the descriptor's
`shard_generation_digest`, whose plan equals the descriptor's plan, and whose
membership-derived accounting matches the descriptor's ratio, capacity,
per-partition loads, realized overlap, and source row count. A descriptor with
no plan must carry neither digest nor size. Deleting or editing either file
makes the directory fail to reopen rather than reopening with unverified
evidence.

For a byte-bounded build, every encoded pack must have one canonical planned
summary and a positive actual asset size no greater than that summary's
conservative byte envelope. Construction checks this after encoding and before
manifest/router publication; retained M8 admission checks it again against the
immutable manifest and shard-generation record. Missing, duplicate, unplanned,
zero-byte, or over-envelope packs fail closed.

An explicit logical-domain plan stores `logical_domains`, `packs_per_domain`,
domain capacities, and physical pack capacities. Membership selection remains
in graph-domain space; the retained generation record stores the deterministic
physical destinations. The ready manifest must carry the same physical
`PartitionCount`, logical `DomainCount`, and a complete contiguous
`DomainPacks` mapping. The router uses that mapping to merge all owned packs
back into one logical-domain input.

Unknown schema versions fail closed. TreeDB is pre-alpha: retained benchmark
databases from earlier descriptor versions are rebuilt, not migrated.

## 11. Storage Compaction Lifecycle

`DB.CompactStorage` is the canonical online storage compaction entry point. It
does not introduce a new on-disk format; it coordinates the existing storage
objects above into one lifecycle:

1. establish a durable checkpoint boundary,
2. rewrite live value-log records into new `value_vlog` segments,
3. run reachability-based value-log GC,
4. pack live split outer-leaf pages into new `leaf_vlog` generations,
5. run leaf-generation GC,
6. vacuum/rewrite `index.db`,
7. run settle GC passes,
8. delete untracked zero-byte `value_vlog` segment files,
9. audit the remaining storage debt.

Applied compaction is serialized with other backend maintenance for the full
multi-phase sequence. Planning mode reports debt without mutating storage and is
safe for read-only opens.

Index-vacuum planning uses bounded pager metadata: total/user page span,
freelist reclaimable pages, and collection-root span. The phase report is one of
`planned`, `not_required`, `succeeded`, `deferred`, `unsupported`, or `failed`
and carries whether work was required plus its reason. A successful online
replacement rebuilds every recovery-selectable root under one
`RecoverableRootSet`, atomically rebinds the live runtime, and is followed by a
checkpoint. Index-only replacement does not rewrite or retire persistent value
or leaf-log files. Completion flags remain false while required index or other
storage-domain debt remains. After releasing the leaf-generation guard,
CompactStorage performs one bounded leaf-GC settle and one debt-driven final
index replacement so work created by earlier maintenance phases is not hidden.

In cached mode, public maintenance wrappers checkpoint first, protect cached
value-log paths, reserve rewrite RIDs from the live cached allocator, and
reconcile cached split value-log writers after backend maintenance so later
writes advance past backend-created `value_vlog`/`leaf_vlog` segments instead of
reusing segment file names.

For typed-storage collections under `Collection.CompactStorage` /
`CollectionManager.CompactStorage` on platforms with stable relative namespace
authority:
1. Logical typed-storage compaction writes its output into a fresh isolated
   segment rather than appending back into the shared segment `file_id=1`,
   preventing superseded prefix bytes from turning the shared segment into an
   `Unknown` segment that fail-closes reachability GC.
2. When `CompactStoragePlan` observes an incomplete reachability plan with
   `Segments.Unknown > 0` where at least one `Unknown` segment still carries
   live protected bytes on a non-native collection with live rows (and no
   integrity/completeness hazards such as uncertain refs, missing segments,
   out-of-bounds refs, quarantine mismatches, or unconvertible pins exist), it
   reports typed-storage rewrite debt and `CompactStorage` evacuates only the
   live manifest refs out of the unknown segment into a fresh isolated segment
   via streaming raw-byte `ColumnAssetRewrite` (`O(max single asset)` memory,
   without materializing collection rows into RAM).
3. Whenever typed-storage compaction, mixed-segment rewrite, vector-index
   rebuild, or dry-run eligible GC ran, `CompactStorage` advances the durable
   fallback root (`AdvanceColumnAssetDurableFallback`) before destructive
   reclamation so the previous durable meta slot releases superseded segments.
   If the post-advance candidate-aware dry run is still incomplete solely due
   to untracked dead prefixes in evacuated segments, `CompactStorage` retries
   whole-segment reclamation without partial `CandidateRefs` only when
   `Plan.Sources.PinnedRefs == 0` and no active snapshot predates
   `Plan.PlanCommitSeq`.
4. In typed-asset reachability planning (`PlanColumnAssetReachability`,
   `ColumnAssetGC`, and `ColumnAssetRewrite`), an absent on-disk segment
   referenced exclusively by reclaimable `CandidateRefs` (with zero active or
   recovery manifest, pending, prepared, quarantine, owned, snapshot-pinned,
   mapped-resource-pinned, or uncertain references) is treated as already
   reclaimed rather than a missing segment (`missing_segments`). Any absent
   segment still referenced by a protected, owned, or uncertain source
   (including recovery-authoritative manifest refs or `CandidateRefs` promoted
   to snapshot-pinned while an older snapshot is active) continues to fail
   closed with `ErrColumnAssetReachabilityIncomplete`.

# Freelist Generation V1 (active durable-root allocator format)

`TreeDB/freelist.FreelistGenerationV1` is the immutable allocator view bound by
the active two-meta durable-root recovery path. It is encoded as 4096-byte pager
pages using the normal page header and CRC32 convention. Page types `0x05`
through `0x08` are reserved for the generation header, radix index, state
chunk, and candidate reservation record. `DurableRootRecordV1` binds the exact
generation header identity, counts, high-water boundary, and digest.

The current physical allocator format is **version 2**, while exported Go API
names retain their V1 suffix. Fresh stores require the freelist_patricia_v2
feature in format.json before index creation. A nonempty index without that
marker is refused before storage recovery or cleanup, including read-only and
ignored-format-config opens. The marker cannot be removed or retroactively
added to a nonempty store. Physical version-1 generations are not accepted as
either durable-slot candidate; rebuild pre-alpha directories instead of migrating.

The sparse state tree is a canonical compressed Patricia tree over 56-bit
chunk numbers (256 page IDs per chunk). Mutable and physical branches use the
same topology. A branch stores its first differing nibble depth (0..13), its
right-aligned shared prefix, and at least two ordered child edges; each child
is another branch or a direct state chunk. Unary branches and leaf index
wrappers do not exist. An empty tree uses one depth-zero empty branch sentinel.
A single chunk is the root itself, so a one-chunk mutation emits one chunk,
only the actual changed branching ancestors, one or more reservation pages,
and one generation header. Unchanged subtrees retain page identities and bytes.

Index version 2 uses an 80-byte header: nibble depth at byte 28, empty-root
sentinel flag at byte 29, 32-byte entry size at bytes 30:32, generation ID at
32:40, free/retired/minimum-retirement summaries at 40:64, shared prefix at
64:72, and zero reserved bytes at 72:80. Entries retain child identity, CRC,
summaries, and a kind byte (0 branch, 1 chunk). Generation header byte 29
selects the root kind. Generation, index, and chunk version fields are 2;
reservation-chain version remains 1 with unchanged digest semantics.
A chunk contains a 256-bit free bitmap and 256 retirement sequences. Free means
bitmap bit 1 and sequence 0; retired means bit 0 and sequence nonzero; live or
reserved means both zero. Reservation pages form a contiguous ordered chain so
fragmented transactions are not bounded by one page.

The generation header binds its exact root page identity and CRC; every index
entry recursively binds its child page CRC. The header also binds the
reservation chain digest, generation/parent identity, commit sequences, high-water
boundary, and free/retired summaries with SHA-256. The reservation chain binds
a 128-bit candidate identity and canonical extents for reused data pages,
appended data pages, target metadata pages, and replaced metadata pending
retirement. Its SHA-256 covers every ordered chain page, including page IDs and
successor links. Every decoder validates the pager ID/type/CRC, magic/version,
canonical zero tail, chain order and cardinality, sorted entries, acyclic page
graph, bounds below high-water, summary counts, and semantic digest.

Freelist metadata first attempts a bounded reusable interval: at most four
free radix chunks, each containing 256 page bits, are inspected. The interval
search starts from a transient next-chunk hint in the existing reservation
ledger, shared with auxiliary placement. A completed failed search proposes the
successor of its last observed chunk; success keeps its chunk to preserve COW
locality. The proposal applies only if the initial hint is unchanged. An attempt
wraps at most once without revisiting a chunk. This avoids repeatedly starting
at the same fragmented prefix. The hint is not persisted or rolled
back and grants no ownership or reuse authority; reopening may reset placement.
The selected interval
must fit in one chunk and leave that chunk nonempty, so clearing the chosen
bits cannot change the already computed COW path size. Ordered auxiliary
publication pages use the same bounded contiguous-hole search. Fragmented,
oversized, or contended requests retain the candidate-owned high-water tail
fallback; this is not a complete free-extent search or a universal plateau
guarantee. Before any metadata page is written, the process reservation ledger
atomically owns the candidate's complete contiguous metadata range as well as
its data-page allocations. A competing candidate skips an owned tail range;
its durable reservation record classifies the skipped prefix as abandoned
append space instead of silently treating those page IDs as its own data or
metadata. A candidate transaction is single-use once materialization begins:
after any page-sink failure, retry starts from the immutable base rather than
reusing a partially assigned COW tree. Once the first metadata write is
attempted, ordinary abandonment cannot release its reservation. Pre-visible
failure or rollback can release reused metadata holes, which were already
certified free in the staged transaction by the reuse capability (they may
still be retired in its immutable base); they are not burned append space. Tail
failure converts the
complete reserved tail into process-owned burned space; a later candidate skips
it, records the skipped range as abandoned append space, and releases the
process reservation only after that replacement record is durably published.
If burned tail ownership extends beyond the transaction's high-water, reusable
metadata placement is rejected under the ledger claim lock. The existing tail
fallback starts beyond the checked ends of all ledger-owned burned intervals,
including those beyond an abandoned earlier reservation. Its original minimum
still determines the skipped-prefix coverage before publication; a retry
cannot leave its logical extent behind a failed physical write merely because
it found a low free interval. Eligible reuse resumes after coverage publishes.
Replaced parent header,
reservation-chain, chunk, and index pages are recorded with the parent's commit
sequence and imported as retired state by the next candidate; they are not
recursively inserted into the generation that replaces them. Reused metadata
is removed from the candidate free bitmap, encoded as target metadata rather
than data, and sorted with the other reservation extents. Both generation and
reference high-water retain the complete logical extent when placement is
lower. Reuse avoids some extension; physical file shrink still requires the
existing vacuum/rewrite mechanism. Issue #4627 additionally qualifies real
durable-slot and process-failure integration before sustained-workload claims.

Pages enter the free set only through an explicit recovery capability. Their
`lastReachableCommitSeq` must be strictly before the oldest recoverable root,
every snapshot pin, and the retained history floor. Visible, retryable,
poisoned, and shutdown candidates retain ownership until confirmed durable
publication. Reopen reconstructs surviving ownership from the selected
generation and its durable reservation record; elapsed time, `KeepRecent`, and
the visible commit sequence alone never grant reuse.

## Captured typed graph base control (M3)

The current synchronous rebuild of a supported single typed `column_graph`
atomically publishes `collections/typed-graph-base/v1/<collection>` with its
graph manifest and one nonrecursive set of independent captured index roots.
The descriptor namespace retains `/v1/`, but the control contains `TGBA`,
little-endian uint16 version 2, uint16 root count,
uint32 metadata byte length, and canonical normalized collection metadata.
The decoder limits the entire record to 128 KiB and the root count to 64 before
decoding metadata. Root IDs remain ordinary root descriptors so physical
maintenance can remap them; the control contains no page IDs or nested aliases.
Version 1 controls are rejected: their shared mutable pager pages do not provide
the independent-root ownership required here. No migration is supplied.

Initial capture copies raw primary, scalar, locator, and manifest index entries
into independent native B-trees. Persistent value pointers, entry revisions,
and immutable typed/leaf-log assets are shared without resolving or regenerating
their payloads. Subsequent capture replaces each prior independent tree through
the ordinary delta publisher, including tombstones for old-only keys. This lets
normal COW retirement reclaim superseded captured pages instead of orphaning an
entire tree on every capture. Descriptor enumeration alone does not supply
mutable COW-fork semantics; this is a collections ownership rule, not a general
engine alias-retirement repair.

The initial capture safety ceilings are 8,000,000 total old/new index records and
512 MiB of encoded keys plus inline values or persistent pointers and entry
headers. Pre-WAL checks include conservative graph/header growth from the actual
built layer count and string lengths; the final prepared manifest is checked
again. These are not measured operational capacity, heap, or disk limits.
Publication owns additional batch/tree-build scratch and runs under its existing
writer lock; capture is not constant-space streaming publication. Public mutable
admission composes the separate physical-output and fold resource gates through
[`EnsureColumnGraphServing`](typed-asset-maintenance-1788.md#explicit-typed-column_graph-serving-admission).

Producer admission is stricter than this corruption bound: the control key plus
encoded value must fit `page.PageSize - page.PageHeaderSize - 256` bytes, and
each alias descriptor must meet the same inline bound. Before command-WAL
admission, rebuild checks the maximum-width future manifest identities and LSN,
including initially absent identities; installation rechecks the actual bytes.
Schema changes remove the control and aliases with real tombstones. Exact
publication obligations and maintenance reachability include the captured
manifest closure; unchanged-base append certification remains available.
Exact column publication requirements are scoped by reachability field **and
logical asset namespace**, including declared empty scopes. Recapturing one
collection replaces only that collection's obligations; other namespaces stay
retained, even when their obligations share one physical resource token.
The shared closure API retains legacy whole-field scopes, but rejects overlap
between whole-field and namespace-local scopes for the same field. Namespace
identifiers are nonempty opaque logical IDs, not filesystem basenames. This is
an in-memory publication contract, not an on-disk format change. Namespace-local
replacement uses exact filtering and validation rather than the whole-field
complete-final mutation certificate; the existing true append-only proof is
unchanged. Missing or stale obligations inside the declared scopes fail closed.
Descriptor removal does not itself retire every page of an independent captured
tree. The supported command-WAL profile rejects scalar/text schema changes and
unlogged vector create/drop publication before capture cleanup. Reopening with
WAL disabled does not bypass the persisted command-WAL requirement. Future
schema/drop support must atomically reclaim the independent native roots;
external typed-asset GC is not native index-page reclamation. Mutation and
recapture retirement requirements are unchanged.

Synchronous rebuild capture is not mutable graph serving. The internal physical
fold additionally writes compacted assets at the real captured generation T,
with a fresh row part and typed part 2, and preserves post-T records under the
current U manifest header. Its separately checksummed captured manifest and
independent native roots describe T, not the current U scalar/primary authority.
For the supported non-column-retained typed FP32 schema, an ordinary INSERT
can append row metadata and aligned typed images to a previously owned segment.
Selection runs inside the serialized command-publication context and requires
an exact live logical obligation and independently retained physical authority.
The existing file is opened without creation; its inode, parent, name and
minimum durable frontier must match before any write. Its physical tail plus
the pending batch must fit the private 16 MiB target. Otherwise the still-unwritten
handle is released and the existing allocator creates a fresh O_EXCL segment.
A single larger batch gets one fresh segment. Every batch still closes and
syncs its output before publication. Compound source replacement, replay,
maintenance and prebuilt outputs retain their fresh-output behavior; the two
stages of one compound source attempt may share that attempt's prepared file.

Eligible isolated typed producers mark their file in its first committed
manifest with the private key `\x06column-manifest/v1/segment-ownership/` followed
by the four-byte big-endian file ID. The value has magic `TCMO`, version 1, a
complete real asset-reference witness, its end offset, and a graph/state witness
flag. It is included in the ordinary manifest checksum. Generic prepared assets
cannot acquire ownership implicitly. Normalization retains a marker only while
its file has final live references and selects a maximum-end witness from those
references, including retained sidecars and graph/state records. That minimum
live frontier may decrease when the highest reference retires; it is not a
physical size or a reclaimable-byte boundary.

Reachability binds each marker to the exact snapshot's recovery-selectable root
and its stable physical resource. All real logical references still undergo
normal validation, including bounds checks. The entire matching physical file
is protected while any reference remains, including retired gaps and an
unacknowledged append suffix. Those bytes are neither parsed as assets nor
claimed reclaimable. Removing the final reference removes the marker in the
same manifest publication; existing exact GC can reclaim the whole file only
when captured/fallback/reader/construction pins also allow deletion. Older
manifests retain their own references and ownership records.

Insert-only typed collections with declared aggregate metadata may additionally
persist a generation-level consolidated aggregate rollup record under the
private key `\x07column-manifest/v1/aggregate-rollup/` followed by the aggregate
name (sorting after `\x06` segment-ownership markers and before `\x11` V2 source
directory nodes). The big-endian value has magic `TCMR` (`0x54434d52`), version
`1`, the aggregate name, `covered_generation`, `covered_part_count` (`>= 2`),
`covered_rows`, `covered_parts_digest` (xxHash64 over strictly sorted
`(generation, part_id, rows)` of the covered per-part aggregate metadata
records), and the `ColumnAssetRef` + byte length of a single consolidated `TCAM`
asset encoded with `PartID = 1 << 62` (`columnAggregateMetadataConsolidatedPartID`)
and `Generation = covered_generation`. It is included in the ordinary manifest
checksum, durable closure, reachability, segment-ownership witness set, and
asset rewrite remapping. Insert-only appends retain valid `TCMR` records so
queries read the consolidated `TCAM` plus only post-consolidation delta parts;
non-insert mutations (`Update`/`Delete`), compaction of covered generations, or
removed aggregate definitions drop the record. Rollup eligibility fails closed
to per-part `TCAM` execution on any coverage, row-sum, or digest mismatch, while
a corrupted payload in a validated consolidated `TCAM` asset fails closed with a
decode error.

The reused allocator uses IDs 2 through 1,048,575, excluding legacy file 1 and
the direct-view reserved band. Its high-water cache is only a hint. On exhaustion,
the existing sorted listing finds an absent low-band ID; exclusive creation
rechecks occupancy, including nonregular entries. Exact GC must release old
files before reuse: numeric file IDs are not incarnation identities. Logical
generation/part/checksum and exact physical reader/deletion identities remain
unchanged. Fully occupied capacity still fails closed. No new free-ID store or
incarnation scheme is introduced.
Installation uses the existing column-asset rewrite maintenance publisher and
does not add a logical WAL command. Graph construction occurs outside collection
admission, but current-root validation, locator merging and native root building
do not. Process cuts before the fold seal recover the prior captured base;
cuts after its explicit checkpoint recover the new base, with acknowledged
post-T data preserved in either case. This is not power-loss qualification;
public mutable serving additionally requires explicit admission above. Name-only rebuild
replay reconstructs a logically equivalent typed base. Process-crash tests hold
the publication seal until acknowledged rebuild returns, then use normal Open;
they do not simulate physical power loss. A raw snapshot alone does not retain
unopened typed assets after their recoverable roots retire. An explicit graph
owner lease protects that closure. Public graph searcher acquisition now takes
the existing DB-root storage barrier from snapshot capture through validated
mapping and whole-manifest lease registration. The lease includes lazily fetched
document fields and lasts through searcher Close; no query-time manifest scan is
added. Registration reuses the validated selected graph/TVIS objects and ordinary
asset-reference decoders, not durable-publication obligation normalization. The
fresh reference slice transfers to the immutable lease/registry; public pin
inputs and ref-report outputs remain defensive copies. Other index refs are
retained too, preserving the whole-manifest ownership boundary.
Shared quantized workers borrow their searcher's lease. The exact buffered
pack-only owner has no retained snapshot or lazy document consumer and retains
its mapped physical pack handle instead. Low-level partition readers do not
reacquire the non-reentrant barrier.

A zero-byte CSR adjacency values section has no positive physical extent. Typed
asset reachability resolves that specific pin only to an existing, validated,
positive offsets-section pin with matching physical identity and scope; it never
fabricates an extent or ignores an unknown/malformed pin. This rare cold path
scans active pins for the companion and does not add a second registry.


#### Draft bounded source snapshot V2 primitives

The explicit V2 source identity binds collection scope, stable canonical ShardID, immutable snapshot revision, shard-local ordinal namespace, source-map epoch/digest, schema and index-definition digests, float32 little-endian encoding, dimensions, row count and rows per chunk. Snapshot revision and document revision are separate fields. Optional retained legacy ordinals also bind their original collection/index/source identity. None of these content hashes independently grants source authority.

Chunks contain at most 256 rows and 8 MiB of encoded bytes, with IDs capped at 4096 bytes and Merkle proofs at 64 sibling hashes. `SCK2` contains the admitted snapshot digest, chunk index, complete contiguous rows and proof. The decoder owns its returned bytes, checks lengths before row/vector allocation, and verifies actual IDs, row revisions and vector bytes against the expected snapshot identity. Hash inputs use domain-separated V2 encodings. A valid chunk proof does not establish complete ANN-domain membership.

`SAC2` is a fixed 2124-byte streaming-import checkpoint: semantic source header digest, processed chunk count, 64 accumulator slots and a domain-separated checksum. Occupancy follows the binary chunk count. Its checksum detects corruption; it is not an authority certificate. The explicit importer publishes checkpoint, exact range receipt and rows in the same durable root transaction. The codecs do not enable schema7 publication or grant source authority.


Draft command-WAL payload format14 (`CollectionReplaceSourceByID`) encloses bounded V2 import metadata and the existing typed-row payload. Metadata binds the immutable source descriptor, source group/token range, index/vector column, chunk index, explicit original ID order, document revisions and legacy source provenance. The typed payload remains canonical in ID order. Range receipts hash the full command, including retained and non-vector typed values. The collection publishes source progress and receipt entries inside the same existing system-root transaction as row/column roots. Format10/12 behavior is unchanged. Format14 does not grant source-authority admission. Its complete command frame is capped at 768 KiB, including the fixed frame header and every metadata/typed-payload byte; metadata is capped at 64 KiB. Public import preflight caps raw input at 512 KiB before typed projection.

The draft import progress representation stores a raw fixed-size `SAC2` checkpoint separately from an immutable canonical binding record (maximum 3000 bytes) and a 32-byte range receipt. All records publish in the same system-root transaction as the rows. This avoids JSON/base64 inflation overflowing a 4 KiB tree leaf; a semantic hosted failure at `0b4e822` established the need. A completed root is recomputed from the validated checkpoint instead of duplicating a full descriptor inside the progress value.


#### Explicit incremental source directory V2

Only the explicit V2 source importer creates `tcd2`, manifest version 2, in the existing collection column-manifest B-tree root. It refuses a pre-existing TCS1 manifest instead of migrating it. Default TCS1 encoding is unchanged. Older binaries reject the new format/version. Legacy mutation methods refuse it before appending a WAL command, and legacy full-scan/build readers refuse before dereferencing its records.

The fixed 2252-byte `TCD2` header retains generation, row/part counts, local applied LSN, collection/schema/source-map identity, a 64-hash append frontier, semantic directory digest and full-header checksum. The semantic digest excludes local WAL position, physical part count, B-tree page IDs and physical asset addresses. Each directory leaf binds the canonical source chunk digest, immutable binding and complete command receipt. The existing row/typed-column asset codecs remain unchanged; fresh asset-reference records, directory frontier, immutable source records and source Merkle nodes append in the same ordered root publication as primary rows and row locators. Ordinary Get uses exact locator/part lookups on this explicit path.

`SCL2` retains a bounded immutable source leaf before whole-snapshot sealing. Its row framing is shared with `SCK2`, but it carries the leaf digest and no serving proof. It cannot be decoded as an authenticated serving chunk. Source bytes are split into 2048-byte B-tree records, with a bounded length/digest record and immutable subtree hashes keyed by level and index. Existing COW-root reachability protects these records; they are not a separate filesystem sidecar. Snapshot readers reconstruct only the requested leaf and at most 64 sibling hashes, then verify actual IDs, revisions and FP32 bytes against the caller's independently admitted snapshot root. Import completion, durable retry and checkpoint reopen do not confer catalog authority by themselves.

The existing stable-resource append certification protects prior physical assets. Its exact full-manifest fallback remains visible in import diagnostics; any use defeats a bounded per-import metadata claim and requires further qualification. Draft #4816 / #4808 now derives completed owner inputs through production preparation, binds their semantic commitments in catalog BUILD, and supports local paged source/ANN build, atomic Stage and prepared domain open. Focused cancellation, append/Stage failure, exact cleanup, crash-orphan GC and teardown ownership checks pass for the local producer. End-to-end performance and growth qualification and current-head hosted checks remain gates. Distributed schema7 activation/search and destructive generation retirement remain explicitly refused.


At import completion, `SIS2` stores the completed snapshot digest, directory generation and semantic directory root (76 bytes) in that same system-root publication. A source reader validates the immutable seal against the retained historical directory header; later imports cannot substitute their current root for the original completion binding. This is a local commitment, not source-group authority.

The directory retains one bounded active-segment ownership witness. Appends reuse an existing segment only through the existing retained-resource selector and exact parent/child identity/frontier checks; segments rotate at the existing 16 MiB limit. This reduces physical-file churn without changing pin, WAL or replay authority. The V2 GC consumer reads only asset-reference prefixes, validates complete header part/row coverage, and uses the existing recoverable-root, replay and deletion guards. Discovery refuses beyond one million asset metadata records or 64 MiB (or tighter caller bounds) before deletion. Immutable source bytes/proof pages remain protected by COW root snapshots. Legacy scan/build APIs remain refused.

Public import diagnostics count actual directory reads, fallback reads, source rows/leaf bytes/proof-node writes and command payload bytes. Constant directory reads do not imply constant total storage work: DPM V1 still serializes retained logical obligations, while the opt-in DPM2 path updates a COW dependency directory. Public benchmarks distinguish changed directory key/value bytes and COW pages from total encoding/validation work, allocations and retained memory. Passing the changed-byte/page bounds alone does not establish the remaining end-to-end performance and growth gates.

#### Prepared source input in the catalog BUILD record

Paged source input uses the existing replicated vector-partition lifecycle
BUILD record. Its comparable identity has source format `2`, zero legacy source
scalars, and source-map epoch/digest, semantic owner snapshot-set root, graph
profile digest and placement digest. V1 omits the new discriminator and zero
V2 value, preserving its canonical encoding.

BEGIN carries at most 128 owner aggregates. Each contains a catalog group,
exact assigned shard count, semantic snapshot-set digest and local completion
evidence digest. Source owners are independent of ANN readiness groups. The
trusted preparation boundary opens completed durable imports, verifies stored
source-map intervals and exact owner coverage, and hashes canonical shard-ID
order. The semantic root excludes local directory generations, physical layout
and WAL positions. An exact retry with different replica-local completion
evidence keeps the original committed preparation record.

BEGIN also carries at most 128 ANN-owner commitments: owner group, exact domain
and membership counts, and the digest of its complete canonical semantic stream.
Their canonical root is `PlacementDigest`; the owner set exactly matches ANN
readiness groups independently of source owners. The stream orders domain IDs
then source-owner/shard/ordinal membership, binds each domain's declared logical
pack ID and count, and includes source snapshot revision/digest, document
revision and home/overlap role. Physical pages and graph section boundaries do
not contribute to this identity. A trusted planner supplies the complete stream;
self-consistent caller hashes are insufficient. Local graph construction must
resolve each intended member through verified source pages bound to the same
BUILD before using it. The pack codec alone does not establish that proof.

A local owner can prepare without hosting other source owners. The local
all-owner BEGIN convenience path explicitly refuses unavailable remote owners;
it does not implement distributed source preparation transport or claim source
imports have source-group quorum commitment. Catalog apply checks deterministic
identity and known groups without filesystem reads. Paged distributed activation
and search remain refused, including forged active lifecycle records. Durable
local preparation alone does not authorize serving.

### Replica replacement seed and receiver records (developmental)

P5's bounded replacement substrate retains one current operation per catalog
Raft group. The existing catalog snapshot carries either its canonical BEGIN
or its canonical `replica-replacement-advance-v1` JSON value.
BEGIN may carry optional `owner_preparation`, the complete immutable lifecycle
identity bound to its exact catalog epoch/digest. Ordinary BEGIN omits the field
and retains its bytes. The marker persists through receiver and catalog records
and independently caps authority at `add-intent`; decoding canonical JSON does
not itself grant promotion or serving authority. Cold/forward snapshot import
requires the exact ACTIVE ANN-only owner and rejects erased or changed caps.
A lifecycle-feature-enabled incoming snapshot with pending replacements requires
immutable ACTIVE evidence even if both marker and lifecycle records were erased;
no pending replacement leaves ordinary empty cold imports unchanged. Advance phases are
`seeded`, `installed`, and `add-intent`; adjacent advances and exact retries are
accepted, while changing the BEGIN or selected seed is refused. A replacement
command is capped at 24 KiB and the existing total catalog snapshot limit still
applies. These records bind authority and intent; applying them does not prove
that a remote receiver installed bytes or durably applied a tail.

The seed reuses a native HashiCorp `FileSnapshotStore` snapshot, retained in one
operation-owned store so ordinary snapshot retention cannot silently select a
newer artifact. Its identity includes the native basename ID, version, term,
index, exact configuration index/digest, archive length/SHA-256, and TreeDB
snapshot manifest. Native IDs containing path separators, dot/dotdot, or NUL
are rejected before opening. Native `Open` performs a synchronous CRC pass;
caller cancellation does not release operation ownership while that call is
still running. Retained archive bytes and temporary copy bytes count against
replacement admission separately from the ordinary native snapshot store.

The snapshot manifest's `last_included_term`/`last_included_index` identify the
native installed Raft prefix C. When a committed configuration entry follows
the last durable TreeDB command D, manifest version 2 additionally records
`applied_command_term`/`applied_command_index` for D (strictly before C).
`applied_command_lsn` and `logical_digest_v1` always describe D; no command or
WAL progress is invented for the configuration-only gap. Version 1 retains
the original single boundary, where C equals D. Native snapshot metadata,
seed identity and prejoin truncation use C; installed FSM verification and
semantic tail proof use D. The native FSM records configuration entries for
snapshot-index advancement without mutating TreeDB command state. Readers
validate the versioned boundary relationship and reject malformed or older
unknown formats; pre-alpha directories may be rebuilt rather than migrated.
`RecoveryStatusV1` reports command-state readiness and uses D as its default
tail target; it does not by itself prove a leader read. Ordinary leader read
fences require quorum and current-term commit evidence, then accept a missing
compacted log only within a verified installed D-to-C snapshot interval.
Retained-log holes, unknown boundaries, and commands after C still refuse or
wait for durable command progress.

The receiver uses `replacement-receiver-v1.json` in its existing Raft group
control directory, outside the TreeDB directory replaced during installation.
Canonical JSON is capped at 16 KiB and binds the exact BEGIN, seed, and one of
`prepared`, `installing`, `installed`, or `add-intent`. The fixed temporary name
is written and synced, renamed relative to a retained parent, and the parent
is synced. A failed publication poisons the open owner until reopen. Its
counted lock's actual file identity must match that retained parent's lock
entry; a rebound pathname cannot authorize writes to another directory.
Operation IDs are logical strings and never enter receiver filenames.

Before enrollment, both normal Raft RPCs and the heartbeat fast path are
quarantined. The exact seed owns its install fence through native completion
and durable native/FSM verification, including a lost client response. Restart
rechecks a cached installed receipt before allowing enrollment. An unresolved
installation without a matching recoverable snapshot remains unready.
Persisting `add-intent` permanently closes prejoin installation and rejects
native snapshots at or below the seed index; later ordinary native snapshots
retain the normal transport path. This is required because the pinned native
installer does not independently reject an older incoming applied index.

These helpers and focused provider tests are a developmental checkpoint.
The following runtime paths provide public seeded enrollment and guarded
promotion and retirement for the supported profile. Lifecycle-bearing
replacement and shard-sized recovery measurements remain required before a
complete P5 claim. Lifecycle-bearing fixed-peer replacement fails closed except
the capped immutable ANN-only owner preparation described above.

#### Replacement prejoin runtime checkpoint (developmental)

The supported fixed-peer replacement profile admits a preauthorized node from
`Nodes`; it does not enroll a new global identity or change lifecycle epochs.
The catalog coordinates BEGIN, a production-derived retained native seed,
verified installation, and add intent. The target has no bootstrap path. Its
native transport quarantines ordinary requests and the heartbeat fast path
until installation has completed and add intent is durable. A permanent seed
index floor rejects delayed seed snapshots after ordinary replication opens.
Lifecycle-bearing fixed-peer replacement admits only the capped immutable
ANN-only `owner_preparation` profile described above; other lifecycle-bearing
profiles remain closed. Preparation does not qualify promotion, old-voter
retirement, completion, or serving cutover.

Short control requests poll one native phase worker per hosted group. A caller
cancellation does not release a running native call or create a second retry
worker. Runtime shutdown cancels it and closes transport, then waits for its
actual return before closing provider and storage. Filesystem and native CRC
calls, and an arbitrary blocked reader, remain cooperatively cancellable rather
than forcibly interruptible; operation lifetime is not a hard shutdown bound.

One operation-owned native `FileSnapshotStore` retains the seed separately from
automatic snapshot retention. Its directory name is the digest of canonical
BEGIN, with only one unresolved operation allowed across the catalog. Native metadata,
manifest and archive bytes derive the seed commitment on recovery. Missing,
partial or conflicting retention refuses rather than selecting another seed.
The existing FSM file/byte/staging/lifetime ceilings are reused; the source plus
additional retained archive count toward the staging ceiling, and the extra
copy requires available disk before copying. Retained seeds remain persistent
operation debt until a strictly newer committed BEGIN permits bounded cleanup
of the prior completed operation, as described below. These are
admission ceilings and developmental tests, not measured shard capacity.

Creating seed work acquires the existing node-wide snapshot/stream-buffer
budget once; polling acquires no additional lease, and saturation does not
cache a terminal operation result. The replacement-specific snapshot call waits
for the native future's actual completion, including its deferred FSM release.
After all native reads and copy calls return, known FSM cleanup debt retains the
lease through the existing snapshot owner. Idle cleanup releases it immediately;
concurrent capture completion and handoff serialize on the same owner slot.

An opaque native failure has a stricter boundary. The pinned native snapshot
sink marks itself closed before flushing, syncing and closing its file, and the
native snapshot loop can discard cancellation-cleanup errors. Therefore an
unsuccessful submitted native future, retained-copy Close, or retained-copy
Cancel with unknown cleanup retains the poisoned seed owner and node budget.
The one recognized exception is HashiCorp Raft 1.7.3's exact configuration-index
refusal before `SnapshotStore.Create`, after the FSM carrier has released. It
returns a typed retryable read-barrier refusal without poisoning the seed owner.
Close reports the original unresolved failure; another Cancel returning nil is
not evidence of cleanup. This hard failure requires **process restart** to clear
possible native handles. Persistent partial seed artifacts remain explicitly
unready after restart and cannot be silently replaced. Cancellation observed
after a positively successful native future is distinct and uses normal cleanup
handoff. These refusal rules bound retries; they do not promise automatic
recovery from arbitrary native filesystem failures.

For a fresh seed, the source compares the latest committed Raft configuration
index with its actual TreeDB command snapshot boundary before caching a worker.
Configuration-only retirement can leave that boundary behind indefinitely on
an idle group. Such a second replacement refuses until a real committed
TreeDB command advances the boundary; waiting or issuing a Raft barrier is
not sufficient. An exact already-retained seed is inspected and reused before
this fresh-seed check. Configuration-aware snapshot boundaries remain an open
requirement for idle sequential replacement.


#### Replacement durable-tail promotion checkpoint (developmental)

After native seeded enrollment, the catalog coordinator derives a current-term
leader fence and asks the actual target about its installed seed and durable
command prefix. The bounded tail record binds group, leader, term, raw committed
index, configuration index, command term/index, command digest, deterministic
result, and the progress logical digest for that log position. The latter can
differ from an idempotent operation's original result digest. Both FSMs require
matching durable result/progress records and their own command-WAL coverage;
replica-local LSNs are never compared as semantic identity. Configuration and
no-op indices are not substituted for a command index.

Only the coordinator's production reads can commit `promote-intent`; generic
caller-supplied phase advancement refuses that phase. The native mutation
boundary independently reads committed intent, re-proves a fresh target tail,
and requires exact original voters plus the authorized nonvoter. `AddVoter`
uses the nonzero observed configuration index as its CAS. Ambiguous completion
is reconciled against committed native membership before recording `promoted`.
The immutable proof remains in the one current per-group operation and survives
catalog snapshot/replay. Retries restore operation-authorized peer connections
and the target's durable receiver owner before inspecting membership; they do
not demote or re-enroll an already promoted voter.

Every runtime catalog submission, including seeded advancement and promotion,
uses the same node/group proposal and four-times-payload byte admission. Native
configuration inspection retains its existing bounded scan and deadline; it is
control-path work, not a constant-time operation. Promotion retains the old voter
and leaves catalog members and placements unchanged. It does not complete the
replacement, clean retained seed debt, qualify lifecycle-bearing replacement,
or establish growing-shard performance capacity.


#### Replacement current roster and retirement (developmental)

The catalog permits one nonterminal replacement globally. Exact BEGIN retries
remain idempotent; a second operation refuses before native side effects. Each
group retains only its current operation, bounded current peer roster, and last
terminal result. Completion atomically substitutes the authorized new member for
the old member in the ordinary catalog install command, advancing its epoch and
retaining placements. The resulting LastCommand is the exact ordinary install
command. There is no epoch alias or operation history. A newer committed catalog
snapshot may supersede missed completed operations; same-epoch pending identity
or immutable seed, tail, and native-result mutations refuse.

Retirement rechecks the promoted target's durable command prefix before committing
remove intent and again before native removal. The native configuration CAS is
nonzero. If the old replica is leader, it transfers leadership to the target
first. Native quorum commitment and the exact final voter/address set are
required; ambiguous outcomes reconcile against the immutable recorded native
configuration index. The old replica need not be online for completion.

Fresh quorum-fenced current roster authority controls restart, readiness,
transport identities, and ordinary forwarding. A prior dynamic survivor can
reopen from its durable receiver record after a later BEGIN replaces the catalog
operation; its original seed floor remains enforced. Retired replicas cannot
report ready or accept routed group writes. Startup reads the bounded durable
receiver record once for unhosted configured groups and retains an unopened
marker in the existing data inventory. Thus a formerly dynamic replica cannot
become a fresh gateway after restart or after its removal record is compacted;
only fresh current-membership authority can reopen that marker. Peer removal closes existing tracked
streams and rejects handshakes that began under the previous identity generation.
Ordinary forwarding reuses dispatcher-validated current member IDs rather than
adding another catalog round trip for each command.

The single seed namespace stores a bounded canonical `owner-v1.json` before
native seed bytes, with a fixed temporary filename and file/parent sync. A newer
committed BEGIN may reclaim the old digest directory only when group/config
identity matches, its epoch is strictly greater, and the prior actual worker and
cleanup ownership have finished. Deletion and parent sync precede owner
replacement; interrupted cleanup remains retryable under the old owner. Missing
or malformed ownership alongside bytes, symlinks, same-epoch substitution, active
work, and unresolved cleanup debt refuse. Full BEGIN authorization and worker
publication share the same mutex, including receiver verification, so stale
requests cannot occupy a newer operation's slot.

This completion slice remains a developmental checkpoint until its focused
normal/race and separate-process recovery gates pass. It does not enable
lifecycle-bearing replacement or establish growing-shard/foreground performance
capacity; those P5 obligations remain open.

### Bounded split-source insert checkpoint metadata

The pre-alpha split-source insert checkpoint adds native system records under
the versioned `vector_partition_split_insert_v1:` prefix. Each fixed
collection/index/generation/source/target/catalog identity holds one pending
canonical source intent and at most 64 sorted completed semantic outcomes;
target records hold graph-only durable receipts and no canonical document
copy. Each collection retains at most 64 fixed identity keys, counting SYSTEM
tombstones. A new identity exceeding that bound refuses before WAL append and
again at atomic root publication; an existing identity consumes no additional
slot. The record is bounded to 384 KiB and published in the same ordered native
root transaction as its row or graph change. Records that exceed the key-aware
empty-leaf capacity use existing persistent value-log pointers; dependency sync,
root reference tracking and reachability GC use the ordinary publication path.
Whole-SYSTEM reconstruction preserves those pointers. Command kind 106 / payload format
15 replays these phases and advances applied WAL coverage atomically. Older
binaries need not accept this added format; no migration support is promised.
See [the split insert contract](vector-partition-split-source-insert-v1.md) for
the fixed lifetime capacity and local-WAL versus consensus trust boundary.

### PRIMARY constructor certificates and the shared V6 codec

The selected ordinary V6 producer takes a constructor-owned read-directory
certificate under the arena lock. It checks the exact sealed bank's CRC, digest,
address and private publication claim before transfer. The certificate borrows
the bank's owned physical image and canonical directory view; it never borrows
caller scratch and adds no independent reference or lifetime registry.

A DATA certificate binds the exact retained pager, immutable freelist generation,
base operand and sequence, and system root. Construction charges the real
generation classification, mapping reads, CRC/type/address checks and hashes.
Directory-only ordinary publications reuse this proof. Actual DATA materialization
or a changed base/system identity reconstructs it. The runtime's existing
index/generation and slot owners supply physical retention; this certificate
grants neither durability nor post-owner-close access.

Ordinary publication and the typed constructor API use one capsule codec core.
The typed path consumes these exact certificates, freshly binds record sequence,
freelist counts, command frontier and revision, verifies the retained parent's
complete image and one-hop frontier, then copies/checksums/hashes both physical
directory operands and the complete capsule. Its returned typed view records the
metadata actually encoded. Preparation, materialization and commit reuse that
owned view rather than decode freshly constructed bytes again. Recovery still
decodes and independently validates both eligible physical slots and each
current/parent resource closure; no historical selector or parent promotion is
introduced.

Required DATA and external files retain their separate durability and namespace
obligations. V6 capsule publication stages the opposite capsule without fencing,
then uses a fresh captured PRIMARY token to synchronize all dirty PRIMARY bank
and capsule mappings and the retained file once. On platforms requiring mapped
flushes, flushing only the capsule span is insufficient. The previous actual
slot and both of its physical closures remain intact until completion; the
existing selector rejects a partially persisted newer closure.

An immutable validation certificate grants no completed durability credit. The
fresh PRIMARY token cannot import a pre-install synced frontier. Failure after
the first possible capsule store remains ambiguous and prevents another slot
overwrite until reopen. Namespace completion remains required before durable
completion. Other publication formats retain their existing ordering. Relaxed
ordinary ACK remains a visible publication; explicit durable operations retain
the existing seal boundary. No format, selector or default DATA routing changes.

### Nativewire collection metadata physical schema (version 6)

Collection metadata without ColumnStore retains the exact version-5 encoding,
including its existing vector-index and calibration field sequence.
Metadata with a physical column configuration uses version 6: the complete
version-5 field sequence (with version set to 6), then one unsigned-varint length
and that many UTF-8 JSON bytes encoding ColumnStoreConfig. JSON and normalized
JSON are each limited to 16 KiB; the schema declares 1 through 32 columns.
These are bounded wire checkpoint limits, not storage-engine column limits.

The shared collections decoder rejects unknown fields, trailing JSON, disabled
or invalid schemas, and invalid ownership/types/dimensions/manager configuration.
It uses the existing collection normalization/defaults on every wire path.
Create validation additionally rejects caller-supplied active/recovery manifests,
recovery applied LSN and physical mutation count before real Raft Append.
Metadata responses retain those legitimate durable fields. Encoding errors
propagate through existing client/server error returns. No collection-owned
local WAL encoding, immutable initialization intent or configuration marker changes.

### Colocated original mutation outcomes

SystemRoot keys under `vector_colocated_outcome_v1:<SHA256(collection)>:` hold
`attempt:<SHA256(exact-attempt-bytes)>` outcomes and one `usage` record. Outcome
values are exactly 144 bytes: LE u64 version 1, 32-byte scope digest, 32-byte
command digest, then LE u64 catalog guard, actual FSM term/index, coverage,
revision, original matched/affected counts, collection publication ordinal and
local AppliedCommandLSN. The ordinal starts at 1 and advances once per retained
outcome. `usage` is exactly 56 bytes: LE u64 version 1, count, aggregate key/value
bytes including itself, and a 32-byte ordered SHA-256 chain.

For each publication, hash the bytes `gomap:colocated-outcome-record:v1` followed
by NUL, LE u64 key length, complete SystemRoot attempt key, and complete outcome
with its final physical LSN replaced by eight zero bytes. Chain from 32 zero
bytes by hashing `gomap:colocated-outcome-chain:v1` followed by NUL, previous
32-byte chain, then the new 32-byte record hash. The summary/witness conditional
SystemRoot delta shares source/live publication; no-op cases keep source/live
roots unchanged. The previous summary must match before publication.

Live apply/retry logical digests read only the fixed summary. FSM open/restore
and immutable snapshot logical verification recompute the full bounded witness
set in publication-ordinal order, reject duplicate/gapped/out-of-range ordinals,
malformed keys/values, uncovered LSNs and count/bytes/chain disagreement, then hash
the identical summary. Verification retains at most 65,536 32-byte hashes
(2 MiB), rather than all witness bytes. Physical LSN is validated for durable
coverage and excluded from replica hashing. No ApplyResult format change or
migration scaffold is introduced.
Conditional collection WAL payload v2 is specified in `user-command-wal.md`.
Old binaries reject this pre-alpha extension; rebuild experimental directories.

V6 ordinary promotion acquires the existing immutable logical read root.
The selected slot separately owns its dependency-bank closure and capsule image
charge, including independent current and parent closure edges. Promotion does
not add dependencies to logical reader roots or allocate a duplicate logical RAM
image. Recovery reconstructs both eligible capsule directories and embedded
parents with the same separate closure custody. The physical three-page capsule
encoding and eligibility rules are unchanged; RAM root addresses are never
physical file offsets or recovery eligibility.

Every queued ordinary PRIMARY publication constructs an independently owned
logical directory before dependency capture. A system-only publication copies
its existing directory; a bulk/manual DATA-root builder, including CompactIndex,
wraps its actual new DATA root through the same owned construction boundary.
PRIMARY bank IDs retire through their original physical closure and never enter
the DATA freelist. This uses the existing format and does not add a recovery or
native capability variant.


### Derived value-log reference cache V6

`vlog_ref_counts.meta` remains an optional scan cache, not durable-root or
reclamation authority. V6 stores `TVREFCNT`, version 6, CommitSeq, a 116-byte
physical tuple, the sorted count entries (uint32 file ID, uint64 count), and a
CRC32 covering every preceding byte. Integers use little-endian encoding.
The tuple contains an explicit uint32 DATA-only (0) or DATA/PRIMARY (1) form,
two 48-byte stable identities, and the 16-byte PRIMARY UUID. Each identity
contains a zero-padded 16-byte platform, volume ID, 16-byte object ID, and
physical generation. DATA-only caches require an empty PRIMARY identity and
zero UUID; paired caches require the actual PRIMARY stable identity and UUID.

Load matches both CommitSeq and the physical pair captured from the same
original Snapshot generation. V5, malformed tuples, checksum failures, or a
foreign physical pair miss and rebuild through the existing full scan.
Process-local index-generation IDs are not persisted. A completed scan never
receives identities captured from a later current generation. No atomic-file
rename persistence assumption can make an old physical pair eligible. Because `vlog_ref_counts.meta` tracks only ordinary `value_vlog` segments
(excluding `leaf_vlog`), once a valid empty V6 cache file is already present on
disk, periodic GC/checkpoint persistence (`persistValueLogRefTrackerBestEffort`)
skips rewriting and syncing it while tracked counts remain empty and no ordinary
`value_vlog` segments exist (retaining dirty state so clean `Close` refreshes
`CommitSeq` once for zero-scan reopen); any stale, corrupt, non-empty, or
non-empty-to-empty transition is still rebuilt or refreshed normally, and
startup rebuild scans during `Open` run with `leafPageReadCache` disabled so
maintenance scans do not warm or seed read-miss probation state in the
leaf-page cache.

Native scalar JSON index DDL uses catalog command kind **201**, payload format
**17**, payload version **1**. It records the collection incarnation and prior/next
canonical metadata, with physical roots reconstructed by one original replay
build group. Kind **200** retains its create-collection meaning; collection
metadata and page formats are unchanged. See the native scalar index catalog
transition in [user-command-wal.md](user-command-wal.md) for the exact payload.

Native deterministic JSON apply reuses the existing catalog-create and by-ID
insert/update/delete singleton command kinds and payload encodings. Native
assignment and exact physical-seal completion introduce no on-disk format or
sidecar; see [write-path-and-durability.md](write-path-and-durability.md#native-deterministic-collection-apply).

## External recovery owner format V2

The opt-in V2 external owner uses immutable bounded root descriptors and exact
inode/namespace bindings rather than copied images. See
[external recovery](external-recovery.md#v2-certificate-and-retained-root) for the
marker, CURRENT, certificate and retained-root encodings and size bounds. V1
prototype owner directories require rebuilding; no migration is provided.


External recovery V2 certificates bind a `data_directory` relative namespace.
Local certificates initially select `working`; an authorized portable install
selects a final `materialized-*` namespace. The previous certificate can name a
different, closed physical namespace until retirement. Portable tar transfer and
receiver identity rebinding are specified in
[external recovery](external-recovery.md#authorized-portable-snapshot-transfer).

External-recovery certificate, root descriptor and CURRENT encodings are unchanged
by the stable-image observation seam. Their replacement protocol synchronizes
the exact metadata file before rename and the containing directory afterward;
restore synchronizes both selected meta slots before backend Open. The modeled
recovery coverage and limits are described in [external recovery](external-recovery.md#modeled-stable-image-recovery).

### Initial ordinary DATA dependency closure

The dependency-manifest encoding is unchanged. Its raw outer-leaf entries must
include every file referenced by the selected root, including noncurrent files
created during its first apply. File registration and current-writer membership
are ownership evidence, not a complete root dependency inventory. The initial
ordinary DATA publication can derive exact membership from its bound apply
receipt and a proven empty user/system predecessor; otherwise it uses the
maintained final-root scanner. No directory-discovery recovery fallback repairs
an incomplete manifest.

The raw census is distinct from conservative producer inventory: additive
ordinary publications also retain captured created/current leaf-file identities
(including empty lanes) as physical obligations, without counting them as raw
edges or logical ValuePtrs. Exact destructive receipts remove that superset.
Ordered multi-root publications retain their separately proven descriptor/delta
projection; their pager-backed index layout does not imply ordinary DATA role.

## Initialized command-WAL container v3

Fresh production command-journal segments select their container once, using
filesystem information from the actual opened file. Positively identified
`tmpfs` or `ramfs` uses the existing stream container with strict V2 frames and
full-file synchronization: preinitialized capacity provides no persistent
file-growth advantage on those filesystems. Supported persistent filesystems,
unknown filesystems, and classification errors retain the initialized
fixed-capacity container. Platforms without fixed-container publication retain
the stream fallback described below. The same policy applies to both rotation
routes and newly created empty successors; it does not depend on the command,
workload, benchmark, profile, concurrency, or timing.

Existing file contents are inspected before creation policy is considered.
An occupied stream or fixed file keeps its detected format and corresponding
sync primitive, including when reopened on another filesystem. Database open may start a
fresh active sequence; that new segment follows creation policy while historical
segments keep their detected formats. Captured handles retain their actual
format through rotation. Selection does not convert files or
change strict frame validation, dependency closure, durable-prefix advancement,
or acknowledgement semantics. Explicit low-level fixed-container creation
remains available for physical-format controls; platform support does not mean
that every automatically created file uses that format.

The fixed-capacity container wraps unchanged length/CRC-bounded V2 frames. Its
pre-alpha format version is separate from the inner command frame version.
Intact stream segments remain readable; no migration is performed.

The 4096-byte container header starts with `TDBWAL\x03\x00`, a random 16-byte
segment identity, physical capacity, and a CRC32C. Bytes `[40:48]` store an
optional 8-byte little-endian `relaxedFrontier` physical offset (`0` for
pwrite-only segments, or a 32-byte aligned offset in `[4096, capacity]`
atomically published after each `MAP_SHARED` relaxed extent write). Recovery
enforces fail-closed integrity checks for all extents strictly below
`relaxedFrontier` (`pos < relaxedFrontier`) and rejects any extent crossing
`relaxedFrontier`, while treating a damaged or incomplete extent starting at
`pos == relaxedFrontier` as an unacknowledged interrupted relaxed write
(discarding it and marking the reserve tail dirty). Before a resumed writer or
`TruncateLogicalFile` permits further appends on a dirty relaxed tail, the
discarded reserve suffix is zeroed and synced in two phases (payload suffix
first, then the witness at `pos`) and any stale nonzero `relaxedFrontier` is
reconciled to the recovered physical frontier before starting a new `MAP_SHARED`
extent. On Darwin and BSD platforms, dirty `MAP_SHARED` pages are flushed with
page-aligned `msync(MS_SYNC)` before any durable `fsync`/`F_FULLFSYNC` barrier
or synchronous segment rotation; relaxed (`!syncCurrent`) segment rotations may
detach the closed predecessor's `MAP_SHARED` region and run `msync(MS_SYNC)` +
`munmap` asynchronously, while requiring every durable barrier (`Sync`,
`CaptureSyncInto`, the rotated segment's stable-resource `SyncThrough`, `Close`,
or a subsequent synchronous rotation) to await completion and propagate any
`msync` error before reporting durability. All other reserved
header bytes (`[36:40]` and `[48:4096]`) and unused capacity are initialized to
zero. Creation writes every reserved byte,
fully syncs a private `.wal-initialize-*` file, and atomically publishes the
complete container over the still-empty canonical segment before appending
frames. Supported Unix publication uses retained-parent rename and directory
sync; the reopened replacement is checked against the initialized physical identity.
Windows does not expose this retained-parent atomic publication contract, so
fresh Windows segments retain the original stream format and full-file sync.
Existing V3 containers remain readable on Windows; subsequent rotation creates
a stream successor. Direct fixed-container initialization fails with typed
`ErrNamespacePersistenceUnsupported` before changing canonical bytes or handles.
This selection is automatic and adds no durability option. Private initialization
names are ignored by recovery. A process stop during reserve writes therefore
leaves either the original empty canonical segment or a complete initialized
container, never an accepted magic prefix with a short reserve. A sparse
truncate or unwritten preallocation is insufficient. An installed empty
container that cannot hold the incoming frame rotates to a larger successor;
its existing header/reserve are never grown in place. A validated empty,
not-yet-installed successor may be replaced through the same atomic publication.
Accepted-container corruption continues to fail closed without an initialization
recovery exception.

Each immutable extent contains one unchanged command frame, with 96-byte start
and end witnesses. Padding places each end witness on a 64-byte boundary;
subsequent starts follow the preceding 96-byte end witness. Witnesses bind the
container identity, physical start/end, logical stream start/length, first/last
LSN, data checksum, and their own checksum. Padding is zero. The end witness is
redundant framing evidence; it does not establish a durable LSN. Appending a
successor never overwrites a predecessor's data or positive end witness. This
uses the existing POSIX sync model: completed sync persists preceding writes,
and a later write can tear only its own byte range. Extents with this padding
can share a physical sector/page; this format does not claim protection against
sector-wide collateral damage to adjacent acknowledged bytes.

Opening scans the complete reserve and validates occupied extents. Zero bytes
at a candidate boundary do not establish EOF until all remaining capacity is
verified unused. A damaged start, unknown occupied suffix, hole, checksum
failure, overlap, or inconsistent identity/order fails closed. A torn redundant
end witness may be reconstructed only from valid independent start bounds and
complete V2 frame CRC/identity/order validation. An intact but mismatched end
witness is corruption. Reconstruction never discards a valid frame or promotes
framing into durability authority. Existing V2 durable class, continuity,
external dependencies, and durable-prefix barriers remain authoritative.

Validation reads sequentially through a bounded 64 KiB buffer on the exact
retained descriptor and captured container capacity. It reuses payload scratch
only within that scan; returned frame identities and the validated extent index
do not borrow those bytes. Logical replay uses its own bounded read-ahead buffer
limited to the captured occupied physical prefix. Sequential extent traversal
is constant time per extent; arbitrary logical seeks use the validated index.
Neither buffer changes the full reserve scan, frame validation, captured prefix,
or the reader's ownership of its descriptor.

A relaxed native pressure-only materialization (`cowGenerationPressureMaterialization`,
`cowReservationPressureMaterialization`, or `cowSynchronousPressureMaterialization`)
under `command_wal_relaxed` does not rotate or unlink the active command WAL.
When `durabilitycut` and checkpoint test hooks are inactive, it drains userspace
WAL buffers via `FlushCommandWAL(false)` without blocking concurrent producers on
an active-segment `fsync`, relying on the durable root publication
(`AppliedCommandLSN`) and command-WAL v2 recovery (which skips frames
`<= AppliedCommandLSN` and applies its existing relaxed-tail classification above
the durable frontier). When `durabilitycut` or checkpoint test hooks are active,
a relaxed native generation-pressure seal retains the captured-sync path: it
flushes the active file under command-journal ownership and retains that exact
file through its later data sync (`SyncPrivateCOWGenerationWAL`). Appends can
proceed during that sync, segment rotation leaves the pin on the captured file,
and Close joins its release. Only the captured COW cut can advance DATA coverage.
The operation creates no new durable command identity or namespace proof.

A fully validated, frame-free fixed container may be reclaimed by covered-prefix
cleanup through the same root, replay-lineage, active-generation, pin and exact
file-identity guards as occupied segments. Its logical debit is zero; its actual
physical reserve remains subject to namespace persistence accounting. An empty
stream or an unvalidated/damaged container does not establish this eligibility.

Writer/reader/recovery positions are logical stream offsets. Stable-resource
byte frontiers are physical immutable extent ends, never physical capacity.
Exclusive startup suffix repair copies the original header and retained complete
extent prefix into a private file at the original capacity, fully writes zero
reserve for the discarded suffix, and full-syncs that file before atomically
replacing the canonical name through its retained parent and syncing the parent.
Interrupted private writes leave the original classifiable container unchanged;
after rename, the canonical image is a complete repair. No in-place multi-write
erasure or repair marker changes the reserve validator. Unsupported atomic
publication refuses fixed-container repair before mutation; native stream
fallback retains ordinary truncation.

Repair transfers its caller's owned file handle to the actual canonical
replacement, including after an ambiguous namespace-sync error. It closes the
old owned descriptor only after a replacement is open. A failed reopen leaves
the old descriptor live for caller cleanup; both production callers abort on
error. Independently retained handles, snapshots, and resource tokens keep the
unchanged original inode and its bytes. This operation is limited to cold
recovery before writer construction: it cannot update a live writer's buffered
state or frontiers. A validated already-repaired logical end needs no new file.
Ordinary journal construction persists its namespace before admitting appends,
including when retry sees an already-published replacement.

Linux syncs initialized WAL
content with `fdatasync`; initialization, namespace persistence, all non-WAL
resources, and portable fallback retain the full stable-file sync primitive.

WAL pressure and closed-segment debt count logical command bytes. Cleanup
footprint statistics count physical file bytes, including initialized reserve;
removing a segment debits its logical size from debt and its physical size from
the retained footprint. When the backend owns the external command WAL, the
cache does not import those files as cache-owned redo segments or count them a
second time toward checkpoint pressure.

Logical rotation and physical reservation have separate budgets. The journal
preserves `CommandWALSegmentTargetBytes` when no smaller positive
`WALMaxSegmentBytes` is configured; zero disables logical size rotation unless
clamped by a positive `WALMaxSegmentBytes`, in which case the effective logical
rotation target is `min(CommandWALSegmentTargetBytes, WALMaxSegmentBytes)` (or
`WALMaxSegmentBytes` when `CommandWALSegmentTargetBytes <= 0`). A positive
target bounds nonempty logical segments, while a legal atomic frame may exceed
that target in an otherwise empty segment (and rotates immediately after).
Neither case disables physical-capacity checks, including conservative space
for buffered frames. For `WALMaxSegmentBytes` values in `[64 KiB, 64 MiB)`,
`commitlog.EffectiveMaxFrameSize` preserves the default 64 MiB per-frame safety
cap during both writes and recovery so a single large batch can flush into a
fresh segment and rotate immediately instead of failing with
`ErrRecordTooLarge`; values `< 64 KiB` (strict test limits) or `>= 64 MiB`
remain exact per-frame caps.

Fresh journals and forced/checkpoint successors start with at most the existing
4,199,424-byte reserve. Physical-capacity pressure doubles the next fresh
reserve, capped by the configured target's physical byte budget and the
64 MiB (67,108,864-byte) ahead-reserve limit. A logical-only rotation retains
the current reserve within the same bounds. Forced boundaries reset it to the
small initial reserve. Reserving a larger-than-capacity atomic frame can exceed
the normal ceiling. Large logical targets may therefore get more physical
rotations. Only unpublished fresh successors can change size.

A journal with an actual fixed container may prepare one pressure successor
once its flushed physical occupancy reaches half capacity, or one small initial
(`Cbase`) forced/checkpoint successor when an explicit checkpoint requests
`PrepareFixedWALCheckpointReserve`. It uses the same
header, complete zero-fill and full-file synchronization under an unpublished
`.wal-ahead-<32 lowercase hex>` name. The journal owns at most one worker and one extra
reserve of at most 64 MiB (requesting a checkpoint reserve cancels any active
pressure reserve and starts the small `Cbase` reserve only after the previous
worker finishes disposal); standalone Writers remain synchronous. Preparation
neither creates a canonical segment nor reserves an LSN or certifies content.
At rotation, only a ready exact generation, rotation-reason (`pressure` vs
`forced`), retained-parent/current-file identity,
size-plan and frame-fit match may replace that rotation's newly created empty
canonical successor through the existing rename, directory-sync (or deferred
`dirSyncPending` on forced `!syncCurrent && !observe` checkpoint rotation) and
canonical reopen sequence. Existing occupied or pre-existing empty successors
are not replaced by ahead material. New active tokens still have unsynced
content.

An in-flight or stale prediction never makes append wait for worker readiness:
the ordinary synchronous path remains available. Its initialization can overlap
a cancelled ahead reserve, so for normal plans up to 64 MiB the current,
synchronous successor and extra reserve can total 192 MiB of file lengths.
Only the extra 64 MiB is new; this is a per-journal bound, not a filesystem quota,
and oversized atomic-frame exceptions can exceed the normal successor bound.
Initialization buffers can overlap but append buffers are not shared with the
worker. Forced/checkpoint resets discard predictions and retain small reserves.
The first real preparation or exact cleanup error poisons the next observing
entry before LSN assignment; an unused cancellation itself is not an error.
Close cancels adoption and joins the worker and captured users while retaining
owner/parent custody. Kernel I/O cannot be cancelled here, so a permanently
stalled operation can permanently delay Close. Exclusive reopen removes at most
one exact-name private orphan through retained-parent/no-follow validation before
starting another; foreign entries, multiplicity or cleanup failures fail closed.
This shifts reserve work and can waste or contend on it; it changes no extent
framing, sync obligations, capacity policy or claimed performance result.

Precisely, let `H=4096`, `W=96`, `A=64`, and `align` round upward to `A`.
For a positive logical target `T`, the normal reserve budget is
`B=min(align(H+T+2*W+(A-1)),67,108,864)`. A nonpositive target uses
`B=67,108,864`. The initial/reset reserve is `Cbase=min(4,199,424,B)`.
Physical pressure selects `min(B,2*min(Cold,B))`, where `Cold` is the previous
header-declared capacity. Logical-only rotation keeps at least `Cbase`, capped
by `B`. A frame of `F` logical bytes requires
`Cframe=align(align(H+W+F)+W)`, so its fresh successor uses the larger of the
normal reserve and `Cframe`. This exact atomic-frame exception grants no growth
above `B` to later successors. All arithmetic is checked before file creation
or mutation.

Reopen keeps each occupied file's actual header-declared capacity and format,
even when the configuration changes. Rotation checks that capacity before
acceptance and initializes the complete successor before installing it. No
occupied published file is resized or reinitialized. Initialization/rotation
cost and reserved disk space are part of operational cost, not a measured
steady-state append improvement. The default ceiling is a resource policy: lazy
growth can increase initialized reserve, cold recovery scanning, and unused tail
space up to 64 MiB per normal container. It changes neither per-frame geometry
nor durability fences and does not establish a measured latency improvement.
Mutable append hooks and rotation callbacks invalidate borrowed frame sizing.
Both codecs refresh validation and sizing after those boundaries; a rotated
frame that no longer fits the installed physical capacity is refused before
LSN assignment. Already-created rotation resources retain their existing pending
custody. Refusal does not loop callbacks or resize a pinned successor.
The backend method `CleanupCommandWALCoveredPrefix` can capture handles to
sealed WAL files under journal append exclusion. The deferred automatic
checkpoint calls this method after releasing writer admission. Direct callers
use the same scan. For a canonical single-lane inventory with at least two
sealed predecessors, it selects up to eight of the oldest predecessors.
When each selected file uses the active file's format, it releases append
exclusion to validate sealed frames and, for fixed containers, their complete
reserves. It then reacquires exclusion to verify the prefix and validate the
remaining inventory. It checks sealed streams' size and modification time
against the captured handles. Ineligible inventories, `CleanupCommandWALCoveredSegments`, synchronous
checkpoint and Close use the locked cleanup validation path (reusing one read-ahead
`CleanupReadBuffer` across closed stream segments while fixed-container
`loadFixedWAL` validates extent and inner frame CRCs in a single pass via exact
CRC-32 IEEE combination and serves `ReadValidatedCommandFrameLSN` from those
validated frame summaries without weakening extent, frame, footer,
`MaxSegmentSize`, or zero-reserve validation). For closed non-active segments
freshly created and sealed in the current process (`inProcess == true` from
creation through rotation, never pre-existing before `Open()`), `CommandJournal`
captures an immutable `SealedCommandWALSegmentSummary` on rotation (bounded FIFO
cache of 256 entries per lane, evicted on unlink and cleared on `Close()`). In
single-lane/multi-lane background pre-scan and synchronous locked cleanup, a
closed segment may skip disk payload reads and CRC32 re-scans only when all
fail-closed hit predicates hold: a cached summary exists for `(lane, seq)`,
`rootpublication.SamePhysicalIdentity(identity, summary.Identity)` matches the
opened descriptor, `info.Size() == summary.FileSize` (plus `info.ModTime()`
equality for stream segments), `summary.ContiguousLSNs == true`,
`db.frameCipher == nil`, `db.testCommandWALCleanupHooks == nil`, and
`!durabilitycut.Enabled()`. On any miss, pre-open/reopened segment,
size/identity/mtime mismatch, non-contiguous LSN range, or inside
`CleanupCommandWALCoveredPrefix`, cleanup falls back cleanly to the full disk
frame scan; cached hits still pass through the exact same
`WithCleanupScanSnapshot` lineage proof, identity revalidation, delete-lease,
and unlink steps. When opportunistic checkpoint/close
cleanup (`CleanupCommandWALCoveredSegmentsAtCheckpoint` or `Close`) observes
cleanup frontier `0`, it inspects closed non-active segment headers (and for
fixed containers, the first extent witness at offset 4096) under append
exclusion and skips full frame scanning when no potentially empty
fixed-container segment is present (since stream segments and non-empty fixed
containers can never be reclaimed at frontier `0`), while still flushing any
pending WAL deletion-directory sync debt; explicit
`CleanupCommandWALCoveredSegments` always executes the cleanup validation path
(using verified in-process sealed summaries where eligible and full disk scans
otherwise).
Cleanup releases append exclusion before publication revalidation and never
flushes buffered commands as a maintenance side effect.

An interrupted relaxed extent can retain an explicit incomplete-frame identity
only when its start bounds/checksum and stable V2 identity validate and its end
witness is still exactly initialized zero reserve. The reader continues through
all later positive extents. The existing global V2 horizon classifier rejects
incompleteness covered by any later durable barrier and can discard only an
identified relaxed suffix above that horizon. An intact end witness plus bad
data, or any nonzero torn end plus bad data, remains corruption. Full valid V2
data with a torn end still follows the narrow reconstruction rule above. This
qualified prefix-cut model does not promise repair for every reordered or
full-length corrupt write; transport framing never authorizes blanket CRC
fallback.

Successor capacity and its full initialization sync complete before installing
its writer state or issuing resource/namespace tokens. An initialization error
before LSN reservation still poisons the writer; restoring I/O cannot permit a
later append to acknowledge bytes under a stale container identity. A failed
fresh successor that has never been installed or received a frame is removed
through its validated exact parent/name and the parent is synced on Unix.
Windows supports child-based creation persistence, without advertising durable
rename/removal. There the validated fresh handle is truncated to a canonical
empty legacy segment and fully synced before close; ordinary recovery can
initialize that empty successor again. Any neutralization error remains part of
the poisoned writer's failure and cannot authorize a later ACK. Its descriptor
is then closed; the predecessor descriptor remains owned until journal close.
Existing successors are never removed by this failure cleanup. If cleanup or
its namespace sync also fails, the error is retained and prior-prefix recovery
availability is not claimed. An empty active file resized in place has no
accepted frame; failure there remains fail-stop without unlinking that active
file.

Deferred physical snapshots freeze each command-WAL file's validated occupied
extent boundary while apply admission is excluded. Export reads only that
immutable prefix through its retained exact handle, emits the captured header,
and synthesizes zeroes for the original initialized reserve. Later source
appends, rotations, empty-segment resizing, and pathname replacement therefore
cannot enter the captured cut. Legacy stream files retain their captured EOF.
Export preserves physical capacity and never mutates source bytes or relaxes the
read-only applied-LSN check. Snapshot disk admission still counts full capacity.

### Private COW leaf-pack source retirement and recovery-slot convergence

Automatic private COW leaf packing can replace physical roots without changing
`AppliedCommandLSN` or entry revisions. After selection and target preflight, its
original cache leaf owner compares selected canonical FileIDs and exact retained
source-handle identities to current writers before rotating selected active
sources through the existing writer/registrar. Closed sources and unrelated
lanes are unchanged. Source handles remain retained through copying into fresh
private generations. This is a producer handoff, not deletion authority. After adopting the exact replacement
Snapshot, the original cache flush owner may converge the recovery fallback on
that already-applied logical cut through the existing complete-cut publisher.
No command frame or on-disk encoding is added. A concurrent visible suffix is
not part of this physical basis, and a newer frozen suffix defers convergence.
Both recoverable roots retain authority until convergence succeeds; reader,
prepared-publication and current-writer pins continue to govern physical source
unlink. See [write path and durability](write-path-and-durability.md) and
[value-log lifecycle](value-log-lifecycle.md).

### Private COW checkpoint value-log reclamation and public command-WAL fallback convergence

For eligible writable private-COW handles (`COWMode() == true`), explicit public
`(*treedb.DB).Checkpoint()` may reclaim dead ordinary `value_vlog` segments
after the checkpoint cut and command-WAL cleanup complete, subject to all of the
following rules:

1. **Eligibility and opt-outs**: Reclamation is disabled during
   `durabilitycut.Enabled()`, `MaintenancePhaseRestore`,
   `MaintenancePhaseCatchUp`, when `TREEDB_DISABLE_VLOG_GENERATION_LOOP`,
   `TREEDB_DISABLE_VLOG_GENERATION_CHECKPOINT_KICK`, or
   `TREEDB_DISABLE_VLOG_GENERATION_GC` is set, or when `bgVac.runMu.TryLock()`
   is contended by another full-scan maintenance call. A constant-time
   zero-allocation gate (`ValueLogPointerDecrements()` +
   `lastCheckpointValueLogMayHaveUnreferenced`) returns immediately on
   insert-only workloads and idle repeat checkpoints without scanning segments.
2. **Debt thresholds and bounded work**: When `ValueLogSealedDebt()` reports
   `>= 1 MiB` of unreferenced sealed segments or new pointer decrements with
   `>= 32 MiB` sealed (`>= 2` sealed segments) / `>= 64 MiB` total ordinary
   `value_vlog` bytes, checkpoint runs a bounded (`15s` context) sequence:
   optional active-lane rotation (rotating lanes `>= 1 MiB` when aggregate
   active `value_vlog` bytes are `>= 16 MiB`), sparse `ValueLogRewritePlan` /
   `ValueLogRewriteOnline` (`MinSegmentStaleRatio=0.35`,
   `MinSegmentStaleBytes=512 KiB`), durable fallback-slot convergence
   (`refreshPublicCommandWALCheckpointFallback` in command-WAL mode,
   `RefreshCOWNoWALCheckpointFallback` in NoWAL mode),
   `PruneRetainedValueLogsForMaintenance`, `ValueLogGC`, and a trailing
   `PruneRetainedValueLogsForMaintenance`.
3. **Writer fencing and COW-idle safety**: Both
   `RotateActiveValueLogLanesIfCOWIdle` and `RunBackendMaintenanceIfCOWIdle`
   execute strictly under the COW maintenance fence (`maintenanceActive` +
   `flushMu` + drained `writeMu`) and abort as a safe no-op if
   `cowHasNoUnflushedWritesLocked()` observes any unflushed raw or semantic COW
   writes. Active snapshots, recoverable roots, and reader pins retain their
   normal unlink protection.
4. **Backend vs. public command-WAL checkpoint convergence**: Direct
   `(*db.DB).Checkpoint()` preserves its no-`CommitSeq`-advance contract and
   leaves fallback-slot convergence to explicit callers. Direct
   `(*db.DB).CheckpointWithoutCommandWALCleanup()` preserves full rotated-WAL
   file sync barriers for callers that retain closed WAL segments on disk (such
   as PITR backup export). Public uncached `(*treedb.DB).Checkpoint()`, cached
   `(*treedb.DB).Checkpoint()`, and explicit
   `(*db.DB).CheckpointAndConvergeCommandWAL()` callers establish the checkpoint
   boundary via `CheckpointForImmediateCommandWALCleanup()` (which under
   `command_wal_relaxed` skips fsyncing already-covered closed rotated WAL
   segments immediately before unlinking them, while keeping non-WAL dependency
   barriers intact), overlap closed-segment pre-scan with
   `RefreshCommandWALCheckpointFallback()`, and remove covered command-WAL
   segments immediately with a WAL directory sync before returning. Automatic
   deferred-cleanup prefix preparation (`PrepareCommandWALCoveredPrefixCleanup()`
   under `command_wal_relaxed` on single-lane journals, with `durabilitycut` and
   flush-failpoint hooks inactive) reads `durableAppliedLSN` as the minimum
   `AppliedCommandLSN` across all non-empty recovery-selectable on-disk durable
   root slots under `durablePublishMu` (failing closed to `0` whenever root
   publication is pending, ambiguous, or inconsistent) and skips fsyncing closed
   rotated WAL segments and their rotation namespaces whose
   `MaxLSN <= min(durableAppliedLSN, frontier - 1)` even when concurrent
   post-frontier writes advance `frontier > durableAppliedLSN`, while preserving
   all non-WAL dependency barriers and always syncing at least one later
   same-lane segment (an uncovered rotated segment or the non-empty active
   segment containing `frontier`) whose valid first frame has
   `firstLSN <= durableAppliedLSN + 1` as a durable recovery upper-bound anchor
   (see [recovery](recovery.md) and
   [write path and durability](write-path-and-durability.md)). Multi-lane
   journals, `command_wal_durable`, `CheckpointWithoutCommandWALCleanup()`, and
   `durabilitycut` retain full rotated-segment sync barriers. No on-disk format
   or command frame encoding changes.

### `SystemRootPageID` dictionary and template garbage collection

Dictionaries (`dict/bytes/<id>`, `dict/chunk/<id>/<idx>`, `dict/hash/<sha256>`,
`dict/k/<id>`, `dict/leafmode/<id>`) and templates (`template/def/<id>`,
`template/chunk/<id>/<idx>`, `template/fp/<fp>`) stored in `SystemRootPageID`
are persistent compression metadata and may be reclaimed only by
`DB.SystemMetadataGC` once unreachable:

1. **Reachability and CRC-verified scanning**: `SystemMetadataAudit` and
   `SystemMetadataGC` capture the bounded `RecoverableRootSet` under
   `maintenanceMu` and scan all on-disk ordinary `value_vlog` and `leaf_vlog`
   segments (excluding raw lane-254 `SystemValueLogLaneID` segments, which carry
   only `dictID=0, templateID=0` payloads). Both dict-only and full template
   scans verify every record's CRC32C and outer header invariants (including
   nonzero RID on ungrouped records) so corruption fails closed rather than
   omitting live references.
2. **Protection roots**: A definition is retained if referenced by any scanned
   segment, targeted by `dict/current` or `dict/current/*`, present in
   `stagedSystemOps`, listed in caller-supplied `ProtectedDictIDs` /
   `ProtectedTemplateIDs`, or within the bounded session-recent grace window
   (`KeepRecentPublishedDicts` / `KeepRecentPublishedTemplates`, capped at
   `MaxKeepRecentPublishedSystemMetaIDs`; values above the cap are rejected).
3. **Snapshot-bound commit guard and staging serialization**: Destructive
   deletion binds its commit guard directly to the inventoried stable
   snapshot's `(CommitSeq, SystemRootPageID)` and holds `systemMetaPublishMu`
   exclusively across staged-op re-verification, `SystemRootPageID` deletion
   publication, and in-memory cache eviction (`systemDictCache`,
   `systemTemplateCache`, `valuelog.EvictDictCodecs`, and
   `valuelog.Manager.EvictTemplateDefs`). `StageSystemOps` acquires
   `systemMetaPublishMu` shared and rejects staging `dict/current*` or
   `template/fp/*` activations whose target definitions are absent from both the
   staged batch and `SystemRootPageID`; direct `ApplySystemOps` similarly
   validates `dict/current*` and `template/fp/*` target existence atomically
   against `baseSystemRoot` inside `writeMu`. On intervening commits, GC retries
   once and otherwise fails closed (`AbortedStale=true`) with zero deletions.
4. **Lane-254 pointer reclamation**: Deleting a `FlagPointer` dictionary or
   template entry updates `valueLogRefTracker` via `CollectOldPointerRefs`. Once
   both dual-meta slots advance past the pre-GC `SystemRootPageID`, subsequent
   `ValueLogGC` reclaims any now-unreferenced lane-254 segment automatically.
5. **Public wrapper and `CompactStorage` integration**: The root `treedb.DB`
   wrappers (`SystemMetadataAudit`, `SystemMetadataGC`) automatically merge
   active cached dictionary IDs and recent template IDs inside the maintenance
   fence and evict deleted template IDs from `template.Engine` after commit.
   `DB.CompactStorage` runs a `system-metadata-gc` phase after value-log and
   leaf-generation GC (chaining a follow-up `value-log-gc` pass when pointer
   entries were deleted).

### Collection Template-V1 Slotted Document Records

Collections configured with `DocumentFormat="template-v1"` store primary-root
documents as compact `TD1D` records referencing collection-local numeric
template IDs in `<collection>/templates`. Objects with 4 or more fields (and
all root documents in collections declaring `options.row_schema` with 1 or more
columns) use slotted encoding: root `TD1D` documents carry a leading `0x00`
sentinel byte immediately after `"TD1D"` followed by `uvarint(root_id)`,
`uvarint(meta)`, a `(field_count-1)` little-endian `uint16`/`uint32` offset
table, and concatenated field values; nested objects with 4 or more fields use
value kind `12` (`templateV1KindSlottedObject`) with the same `meta` +
offset-table layout.

In addition to JSON-compatible value kinds `4..12`, `TD1D` supports three
backward-compatible native binary scalar kinds:

- `13` (`templateV1KindInt64`): 8-byte little-endian `int64` (exact 64-bit
  integer precision without `float64` truncation or ASCII parse/format).
- `14` (`templateV1KindUint64`): 8-byte little-endian `uint64`.
- `15` (`templateV1KindBytes`): `uvarint(len)` followed by raw binary bytes
  (stored verbatim with zero base64 expansion, and indexed in `BSONOrderedV2`
  secondary indexes using the dedicated `0x50` native-binary tag defined in
  [bson-index-key-codec-v2.md](bson-index-key-codec-v2.md); JSON
  materialization encodes as a standard base64 JSON string only when JSON text
  is requested).

See [collections-document-formats.md](collections-document-formats.md) for the
complete wire and storage specification, including arbitrary non-NUL UTF-8 field
names and backward compatibility with unslotted `TD1D` and `kind = 9` objects.

### Collection Engine Preset, Primary Layout, and Projected Column Sidecar Metadata

Collection metadata under `options` supports an explicit `engine` field
(`CollectionOptions.Engine`, JSON key `"engine"`, omitted when empty):

- `""` (omitted, legacy compatibility default): preserves legacy behavior
  (empty `document_format` resolves to `"json"`; effective engine is inferred
  by `InferCollectionEngine` in order: `column_shredded` + vector indexes ->
  `"vector"`, `column_shredded` -> `"column"`, column sidecars -> `"hybrid"`,
  vector indexes -> `"vector"`, otherwise `"document"`).
- `"document"` (`EngineDocument`) / `"row"` (`EngineRow`): defaults empty
  `primary_layout` to `"row"` and empty `document_format` to `"template-v1"`
  (preserving explicit `"json"`, `"template-v1"`, or `"bson"`). Rejects
  `primary_layout: "column_shredded"` or enabled `column_store` with non-full
  `retained_payload`.
- `"column"` (`EngineColumn`): defaults empty `primary_layout` to
  `"column_shredded"`. Requires enabled `column_store` with non-full
  `retained_payload` (`"non-column"` or `"none"`); rejects `primary_layout: "row"`,
  `options.column_sidecars`, and `retained_payload: "full"`.
- `"hybrid"` (`EngineHybrid`): defaults empty `primary_layout` to `"row"` and
  empty `document_format` to `"template-v1"`. Requires `options.column_sidecars`
  or enabled `column_store` with `retained_payload: "full"`; rejects
  `primary_layout: "column_shredded"`.
- `"vector"` (`EngineVector`): permits `"row"` (with or without projected
  sidecars) or `"column_shredded"` (with non-full `column_store`), rejecting
  internally conflicting layout/sidecar/typed-column flags.
- Any other value (including `"kv"`): rejected fail-closed during metadata
  normalization before catalog or command-WAL mutation.

Collection metadata under `options` also supports an optional `row_schema`
field (`CollectionOptions.RowSchema`, JSON key `"row_schema"`, omitted when
nil) declaring an immutable ordered list of strict typed columns (`int64`,
`uint64`, `float64`, `bool`, `string`, `bytes`, `json`, `float32_vector`, each
with `nullable`, optional single `primary_key`, optional `auto_increment`,
optional `array_element_type`, and optional `generated_expr` metadata). `options.row_schema`
is permitted only on `EngineRow` and `EngineHybrid` collections using
`DocumentFormat="template-v1"`, and is rejected fail-closed on `EngineDocument`,
`EngineColumn`, `EngineVector`, `EngineDefault`, or non-`template-v1` document
formats.

Over `nativewire`, collection metadata carrying non-empty `options.engine`,
non-empty `options.primary_layout`, non-nil `options.row_schema`, or non-nil
`options.column_sidecars` is encoded using collection metadata wire version `7`
(canonical command-WAL catalog payload), while legacy metadata without v7
fields retains existing `v5`/`v6` wire encoding.

`StorageLayoutSummary` exposes the effective `engine` (`StorageLayoutSummary.Engine`)
alongside `primary_layout`, `document_format`, `has_column_sidecars`, column
and aggregate counts, and retained-payload policy/encoding.

Collection metadata under `options` also supports an explicit `primary_layout` field:

- `""` (omitted, legacy compatibility default): row-primary unless a shredded
  typed-column layout (`retained_payload: "non-column"` or `"none"`) is
  configured under `options.column_store`.
- `"row"` (`PrimaryLayoutRow`): full primary documents live in the collection
  primary B+Tree (`<collection>/data`), optionally accompanied by projected
  typed column sidecars (`retained_payload: "full"`). Conflicts with non-full
  `retained_payload` policies.
- `"column_shredded"` (`PrimaryLayoutColumnShredded`): declared columns are
  stored in shredded typed column parts with non-full `retained_payload`
  (`"non-column"` or `"none"`). Conflicts with `retained_payload: "full"` or
  `options.column_sidecars`.

Callers may declare projected sidecars via `options.column_sidecars`
(`columns`, `sort_key`, `aggregate_metadata`, `profile_support`), which
normalizes into the unified persisted `options.column_store` metadata with
`retained_payload: "full"` and clears `options.column_sidecars` before
persistence so on-disk catalog metadata stays single-sourced and idempotent on
reopen.

When `retained_payload: "full"` is active, `retained_payload_encoding` maps
1:1 to `options.document_format` (defaulting automatically when empty and
failing closed on mismatch):

- `""` / `"json"` (`DocumentFormatJSON`) -> `"json"` (`<collection>/data` holds
  full UTF-8 JSON documents).
- `"template-v1"` (`DocumentFormatTemplateV1`) -> `"template-v1"`
  (`<collection>/data` holds full `TD1D` primary rows referencing
  `<collection>/templates`, published atomically with typed column parts and
  recovered cleanly on reopen).
- `"bson"` (`DocumentFormatBSON`) -> `"bson"` (`<collection>/data` holds full
  `bson.Raw` primary rows, with typed column parts extracted directly from BSON
  paths and recovered cleanly on reopen).


## Unified Secondary Index Metadata and V2 Key Format (#6056)

Collection metadata persists the following optional fields on each `IndexDefinition` entry:

- `components` (`[]IndexComponent`, 1..4 ordered `{field, direction}` entries where `direction` is `1` ascending or `-1` descending) with `value_type: "bson-ordered-v2"` is supported across all row document formats (`json`, `template-v1`, and `bson`). Each component is encoded into the self-delimiting, lossless, order-preserving v2 component representation (`0x02` ascending marker, bit-complemented for descending) followed by the `0x01` escaped document-ID suffix.
- `sparse` (`bool`, optional): when `true`, documents where any indexed component is missing or null emit zero entries in that secondary index root.
- `partial_filter` (`*IndexPartialFilter`, optional): persists an AND conjunction of `{field, op, value, values}` scalar conditions (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `exists` over string, int64/float64 numeric, and bool). Documents failing the filter emit zero entries in that secondary index root.
- `expire_after_seconds` (`*int64`, optional, `>= 0`): declares a single-field, non-unique, non-multikey, non-bool TTL secondary index whose stored key values represent timestamps (`bson.DateTime`, `bson.Timestamp` where expiration uses `T` as unix seconds while increment `I` distinguishes ordered keys only, `int64` unix seconds or unix milliseconds, `float64` or `bson.Decimal128` unix seconds, or RFC3339/RFC3339Nano strings).


## Collection Change-Stream Persistent History (`collections/changestream/`)

When durable change-stream history retention is enabled via `CollectionManager.EnableChangeStreamHistory(maxEvents)` (default `4096` events when `maxEvents <= 0`), committed collection mutations and retention metadata are persisted in the TreeDB system B+Tree (`SystemRootPageID`) under the `collections/changestream/` key namespace.

### Resume token encoding (`v1`)

Each committed change event is identified by a monotonic `ChangeResumeToken` `(LSN, OpIndex)`:

- **Binary form (13 bytes):**
  - Byte `0`: version byte (`0x01`).
  - Bytes `1..8`: `LSN` (`uint64`, big-endian).
  - Bytes `9..12`: `OpIndex` (`uint32`, big-endian, 0-based event index within the committed batch/transaction).
- **Hex form (26 lowercase hex characters):** lowercase hex encoding of the 13-byte binary token. Both binary and hex forms preserve exact lexicographical commit order.

### System-KV key layout

- `collections/changestream/meta`: UTF-8 JSON metadata record tracking retention state:
  - `historyPersist` (`bool`, optional): when `true`, durable change-stream history retention is enabled and `CollectionManager` restores capture and persisted history on open before admitting mutations.
  - `lastLsn` (`uint64`): highest committed LSN observed by the change-stream hub.
  - `lastCommandWalLsn` (`uint64`, optional): highest Command WAL LSN covered by the persisted change-stream state when Command WAL is enabled.
  - `lastToken` (`{"lsn": uint64, "opIndex": uint32}`): highest committed resume token.
  - `trimmedThrough` (`{"lsn": uint64, "opIndex": uint32}`): highest resume token evicted or invalidated due to retention trimming or a capture gap.
  - `maxEvents` (`int`): configured bounded retention window.
- `collections/changestream/ev/<tokenHex>`: UTF-8 JSON event record keyed by the 26-character lowercase hex `v1` resume token so range scans over `collections/changestream/ev/` iterate in exact commit order:
  - `token` (`{"lsn": uint64, "opIndex": uint32}`): event resume token.
  - `operationType` (`string`): `"insert"`, `"update"`, `"replace"`, `"delete"`, or `"drop"`.
  - `collection` (`string`): logical collection name.
  - `documentId` (`[]byte`, JSON base64, omitted when empty): raw primary document ID bytes (omitted for `"drop"`).
  - `fullDocument` (`[]byte`, JSON base64, omitted when empty): captured document payload bytes.
  - `priorDocument` (`[]byte`, JSON base64, omitted when empty): pre-update document payload bytes captured on `"update"` events (materialized to JSON for `"template-v1"` collections) for computing `updateDescription` diffs.
  - `documentFormat` (`string`, omitted when empty): collection document format (`"json"`, `"template-v1"`, or `"bson"`).
  - `clusterTime` (`string`, RFC3339Nano UTC): commit timestamp.
  - `committedLsn` (`uint64`): committed LSN associated with the mutation.

### Retention, capture-gap invalidation, and reopen guarantees

- **Bounded retention and eviction:** When retained events exceed `maxEvents`, the oldest events are evicted from memory and deleted from `collections/changestream/ev/`, `trimmedThrough` advances to the highest evicted token, and the updated `collections/changestream/meta` record is persisted atomically in the same system batch.
- **Capture-gap invalidation (fail-closed):** If durable history persistence is disabled and the last active watcher closes, capture disables, `trimmedThrough` advances to `lastToken`, and any retained history is cleared/evicted so subsequent `Watch` calls with `ResumeAfter`/`StartAfter` at or before `trimmedThrough` (or beyond `lastToken`) fail closed with `ErrChangeStreamHistoryLost` (Mongo gateway code `286`).
- **Persistence and reopen:** On open, `CollectionManager` checks `collections/changestream/meta` via a single point lookup; if `historyPersist` is `true`, it immediately loads `collections/changestream/meta` and scans `collections/changestream/ev/` from `SystemRootPageID` in key order, restoring `historyPersist`, `lastLsn`, `lastCommandWalLsn`, `lastToken`, `trimmedThrough`, `maxEvents`, and the ordered replay window and activating change-stream capture before admitting any post-reopen mutations. When `collections/changestream/meta` is absent or `historyPersist` is `false`, capture remains inactive on open to preserve the zero-overhead inactive write path.
- **Command-WAL crash-recovery invalidation (fail-closed):** When Command WAL is enabled (`ProfileCommandWALDurable`) and `collections/changestream/meta` is loaded after reopen, `CollectionManager` compares the recovered Command WAL high-water LSN (`CommandWALNextLSN() - 1`) against `lastCommandWalLsn`. If the recovered Command WAL LSN is strictly greater than `lastCommandWalLsn` (indicating an abrupt crash where Command WAL replayed mutations after the last durably persisted change-stream metadata), `CollectionManager` advances `lastLsn`, `lastToken`, `trimmedThrough`, and `lastCommandWalLsn` to cover the recovered LSN, clears the in-memory replay buffer, deletes stale `collections/changestream/ev/` records, and persists the invalidated `collections/changestream/meta` record so resuming from pre-crash tokens fails closed with `ErrChangeStreamHistoryLost`. Clean `Close()` flushes `lastCommandWalLsn` to the current Command WAL LSN so normal checkpoint/close/reopen cycles (including non-event catalog WAL frames) resume without false-positive invalidation.

## RowSchema Ordered Primary-Key `_id` Encoding (#6576)

Collection metadata persists an optional boolean `ordered_primary_key_ids` on `options.row_schema` (`collections.RowSchema.OrderedPrimaryKeyIDs`). When `true` (automatically set by SQL `CREATE TABLE ... PRIMARY KEY` for non-`_id` primary-key columns), every document's primary B+Tree `_id` key is canonically encoded from the declared `primary_key` column via `collections.EncodeRowPrimaryKeyID`:

- `int64`: 16-byte fixed-width lowercase ASCII hex of `uint64(v) ^ (1 << 63)` (`MinInt64` -> `"0000000000000000"`, `0` -> `"8000000000000000"`, `MaxInt64` -> `"ffffffffffffffff"`).
- `uint64`: 16-byte fixed-width lowercase ASCII hex of `v` (`0` -> `"0000000000000000"`, `MaxUint64` -> `"ffffffffffffffff"`).
- `float64`: 16-byte fixed-width lowercase ASCII hex of IEEE-754 order-preserving bits (canonicalizing `-0.0` to `+0.0`, rejecting `NaN`/`Inf`; negative values invert all bits, non-negative values flip the sign bit).
- `string`: non-empty raw UTF-8 bytes.
- `bytes`: non-empty raw bytes.
- `bool`: `"false"` or `"true"`.

All encodings are valid UTF-8 (for string/numeric/bool types), injective, and strictly order-preserving under `bytes.Compare`. When `ordered_primary_key_ids` is `true`, all write paths (`TreeDB/sql` `INSERT`, `TreeDB/pgwire` `COPY FROM STDIN`, and native `Collection.InsertRowBatch` / `Collection.PatchRow`) enforce the invariant fail-closed so the SQL planner and DML fast paths can safely rewrite `WHERE <pk_col> = / BETWEEN / >= / <` and `ORDER BY <pk_col>` directly onto `_id` seeks (`RoutePrimaryKeyRange`). Pre-existing pre-alpha numeric-PK tables created with legacy ASCII decimal `_id` strings do not have `ordered_primary_key_ids: true` and must be rebuilt to use the ordered primary-key encoding.

## SQL SERIAL Auto-Increment Metadata & Sequence Persistence (#6653)

`options.row_schema.columns[]` (`collections.RowColumnDef`) supports an optional boolean `auto_increment` flag (`json:"auto_increment,omitempty"`). `ValidateRowSchema` enforces fail-closed that `auto_increment: true` is permitted only on non-nullable integer columns (`int64` or `uint64`); SQL `CREATE TABLE` and `ALTER TABLE ADD COLUMN` reject `SERIAL`/`SMALLSERIAL`/`BIGSERIAL` fail-closed on engines without a strict `RowSchema` (`document`, `column`, `vector`, or non-`template-v1` `hybrid`) and when combined with explicit `NULL`.

To preserve monotonic `SERIAL` high-water marks across row deletions and database restarts, `TreeDB/sql` persists per-column sequence counters in an internal reserved JSON collection named `_treedb_sql_sequences` (hidden from `ListTables` / `SHOW TABLES` and rejected fail-closed for direct user DDL/DML, matching `_treedb_sql_views`):

- **Document ID:** `<len(table)>:<tableName>:<columnName>` (length-prefixed so schema-qualified names such as `s.t` cannot collide across table/column boundaries).
- **Document payload (JSON):** `{"table":"<tableName>","column":"<columnName>","value":<int64>}`.
- **Persistence & reopen semantics:** Every auto-generated value and every explicit insert value exceeding the current high-water mark durably updates the column's `_treedb_sql_sequences` record. On first use after reopen, the counter initializes from `max(persisted, live_column_max)` so deleting the highest-numbered rows never causes previously issued IDs to be reused.
- **Reset semantics:** Sequence records are cleared only on `DROP TABLE` (including automatic cleanup of connection-owned `TEMP` tables), `TRUNCATE TABLE`, or column-scoped initialization during `ALTER TABLE ... ADD COLUMN ... SERIAL` (which initializes only the newly added column to the backfilled row count while preserving all existing columns' counters).

## SQL Array Column Metadata (`array_element_type`) (#6894)

`options.row_schema.columns[]` (`collections.RowColumnDef`) supports an optional string `array_element_type` field (`json:"array_element_type,omitempty"`) recording the canonical PostgreSQL element type name (such as `"INT4"`, `"TEXT"`, `"FLOAT8"`, `"BOOL"`, `"BYTEA"`, `"JSON"`) for SQL array columns (`INT[]`, `TEXT[][]`, `INT ARRAY`, etc.). `ValidateRowSchema` enforces fail-closed that non-empty `array_element_type` is permitted only on `type: "json"` columns. Array payloads are stored as canonical JSON arrays in `RowColJSON` (with `BYTEA[]` leaves hex-encoded as `\x...` strings on disk and decoded back to `KindBytes` on read), persisted via `nativewire` v7 / catalog JSON metadata across restarts, and formatted in PostgreSQL array text format (`{...}`) on SQL `SELECT`/`RETURNING`.

## SQL Stored Generated Column Metadata (`generated_expr`) (#6986)

`options.row_schema.columns[]` (`collections.RowColumnDef`) supports an optional string `generated_expr` field (`json:"generated_expr,omitempty"`) recording the canonical SQL generation expression for `GENERATED ALWAYS AS (<expr>) STORED` columns. `ValidateRowSchema` enforces fail-closed that `generated_expr` is non-whitespace when set and cannot be combined with `auto_increment: true`. Generated column values are computed and materialized on `INSERT`, `UPDATE`, `ON CONFLICT DO UPDATE`, and `ALTER TABLE ADD COLUMN` backfill, stored inline in the row's `template-v1` payload alongside regular columns, and persisted across restarts via `nativewire` v7 / catalog JSON metadata.

## Experimental browser backing storage

The [browser Worker example](../../../examples/treedb_browser/README.md) runs the
existing TreeDB index, value log, and WAL formats on a browser-local filesystem.
Its OPFS inode names and namespace journal are an adapter format, not a POSIX
database directory. Its buffering is not shared-backed mmap; dirty index bytes
are transferred at the existing pager fences. See the example for its limited
write, recovery, and compatibility claims.

## Object-Storage Snapshot Manifest & Disk Block Cache (`TreeDB/objstore`)

`TreeDB/objstore` defines a zero-external-SDK persisted snapshot format and
local range-block cache for serving read-only TreeDB snapshots over HTTP/S3/R2
or local filesystem backends with zero local `.log` or `.tca` files.

### `SnapshotManifest` JSON layout and versioning

Published manifests are UTF-8 JSON documents with additive fields compatible
with `TreeDB/readonly` WASM/OPFS `release/manifest.json` conventions:

- `schema_version` (`int`, required): currently `1`. Readers fail closed on unknown versions.
- `snapshot_id` (`string`, required): safe path-component snapshot identifier (defaults to `<YYYYMMDDTHHMMSSZ>-<meta_sha256[:12]>`).
- `created_at_utc` (`string`): RFC3339 UTC publication timestamp.
- `meta_file` (`string`, required): prefix-relative key of the metadata archive (`snapshots/<snapshot_id>/meta.tar.zst`).
- `meta_sha256` (`string`, required): 64-character lowercase hex SHA-256 of `meta_file`.
- `meta_bytes` (`int64`, required, `> 0`): exact byte length of `meta_file`.
- `block_size` (`int64`): recommended byte-range block alignment (defaults to `131072` / `128 KiB`).
- `remote_segments` (`[]RemoteObjectRef`, optional): immutable `value_vlog/*.log` and `leaf_vlog/*.log` segments.
- `remote_column_assets` (`[]RemoteObjectRef`, optional): immutable `column_assets/**/*.tca` typed-column / vector-graph asset files.

Each `RemoteObjectRef` records:
- `path`: DB-relative slash path (e.g. `value_vlog/value-l0-000001.log`, `leaf_vlog/value-l255-000001.log`, or `column_assets/<ns>/assets/segments/segment-000001.tca`).
- `object_key`: content-addressed immutable object key under the backend prefix: `objects/<sha256[:2]>/<sha256>/<base>`.
- `bytes`: exact immutable byte length.
- `sha256`: 64-character lowercase hex SHA-256 of the object bytes.
- `etag` (`string`, optional): backend ETag captured at publish time when available.

### Metadata archive (`.tar.zst`) and excluded runtime files

- `meta.tar.zst` packages the full non-`.log` / non-`.tca` TreeDB metadata tree (such as `index.db`, `format.json`, manifests, and `lenidx`) as a deterministic PAX tar archive (entries sorted lexicographically by slash-relative path, zeroed timestamps, mode `0644`) compressed with single-threaded zstd (`zstd.WithEncoderConcurrency(1)`).
- Local runtime/ephemeral paths excluded from publication: `wal/`, `LOCK`, `INIT.LOCK`, `.objstore_valid.json`, and `*.tmp`.
- Extraction rejects absolute paths, `..` traversal, non-regular/non-directory tar members (such as symlinks or devices), and enforces an `8 GiB` total unpacked byte ceiling.

### Publication, open ordering, and integrity checks

1. **Publish (`PublishSnapshot`):**
   - Runs `d.Checkpoint()` (when `d != nil`) to establish a quiesced durable boundary.
   - Builds deterministic `meta.tar.zst` and computes `meta_sha256` / `meta_bytes`.
   - Uploads each immutable `.log` and `.tca` object to `objects/<sha256[:2]>/<sha256>/<base>` with `Stat` + byte-size deduplication.
   - Uploads `snapshots/<snapshot_id>/meta.tar.zst`.
   - Publishes the immutable versioned manifest `snapshots/<snapshot_id>/manifest.json` **before** atomically updating the mutable pointer `manifest.json`.
   - **Incremental publish (`PublishIncrementalSnapshot`) and `SealedSegmentsSince`:** `PublishIncrementalSnapshot` accepts a prior `*SnapshotManifest` (`prev`), still scans the local directory inventory and captures `meta.tar.zst` first, and then `Stat`s each `.log`/`.tca` file after metadata capture. When `prev`'s versioned manifest is fetched and verified matching at the target `(backend, prefix)` and a local file matches `prev`'s `RemoteObjectRef` byte length, `mod_time_unix_nano`, and file identity (`os.SameFile` when in-process), `PublishIncrementalSnapshot` reuses that `RemoteObjectRef` (taking the destination's `ETag`) without re-hashing or re-uploading the payload, publishing only new/grown objects plus the new `meta.tar.zst` and manifests in the same order. Unchecked reuse assumes the destination retains all objects referenced by `prev`'s versioned manifest; callers targeting destinations without retention guarantees should pass `prev == nil` or set `PublishOptions.VerifyPriorObjects = true`. `SealedSegmentsSince` is a standalone metadata-only helper that partitions unchanged vs. new/grown `.log`/`.tca` paths using the same local file-identity check (it is not called by `PublishIncrementalSnapshot`).
2. **Open (`OpenRemoteSnapshot` / `OpenRemoteBackend`):**
   - Fetches and validates `manifest.json`.
   - Checks the local validity marker `.objstore_valid.json` (`{"snapshot_id", "meta_sha256", "manifest_sha256"}`). Existing local index metadata is reused only when all three fields match.
   - On miss or mismatch: deletes any stale `.objstore_valid.json`, downloads `meta_file`, verifies exact `meta_bytes` and `meta_sha256` before unpacking into a sibling staging directory, runs `db.RebindDurableRootSnapshotLayoutWithRemotePathsV1(ctx, stageDir, "", remotePathSet)`, and swaps the staged directory into `localIndexDir`.
   - Wires `Options.ValueLog.RemoteSegments` and `Options.RemoteColumnAssets` into read-only `treedb.Open` / `treedb.OpenBackend`.
   - Writes `.objstore_valid.json` via atomic temporary-file rename **only after open succeeds**; on open failure, readers are closed and no validity marker is left behind.
3. **HTTP 206 Range verification (`HTTPBackend.GetRangeVerified`) & Zero-Dep SigV4 (`SigV4Transport` / `NewS3SigV4Backend`):**
   - Forces `Accept-Encoding: identity` on all Range GETs (overriding any caller-supplied `Accept-Encoding`).
   - Requires HTTP `206 Partial Content`, empty or `identity` `Content-Encoding`, and a valid `Content-Range: bytes <start>-<end>/<total>` with `start == offset` and `total == expectedSize`.
   - Enforces `ETag` consistency across reads (pinning the first observed ETag when not supplied by the manifest).
   - Returns `ErrRemoteSnapshotStale` on HTTP `404`, HTTP `416`, non-`206`, `Content-Range` mismatch, `ETag` drift, or short/mismatched body length **before** populating RAM or disk caches.
   - **Parallel Range prefetching (`PrefetchConcurrency` & `CachedRangeReaderAt.PrefetchRange`):** `RangeReaderOptions.PrefetchConcurrency` and `OpenOptions.PrefetchConcurrency` bound concurrent HTTP `206` Range GET workers (default `DefaultPrefetchConcurrency = 24` when `<= 0`, capped at `64`; set `1` for strictly serial fetches). `(*CachedRangeReaderAt).PrefetchRange(ctx, offset, length)` and multi-block `(*CachedRangeReaderAt).ReadAt` calls coalesce contiguous uncached blocks (targeting `2 MiB`, capped at `16` blocks per GET unless `PrefetchBlocks` requests a wider span) and fan out up to `PrefetchConcurrency` parallel Range GETs into the RAM and CRC-32C disk caches while preserving per-block singleflight deduplication and `ErrRemoteSnapshotStale` fail-closed verification. Cold remote `.tca` HNSW search-pack opens check for an optional `PrefetchRange(context.Context, int64, int64) error` interface on the registered `remotecolumn` `io.ReaderAt` to warm the vector/graph byte range in parallel before hydrating the pack.
   - **Parallel exact small-range batching (`CachedRangeReaderAt.ReadRanges`):** `(*CachedRangeReaderAt).ReadRanges(ctx, offsets, lengths, dst)` provides a pure-stdlib signature (duck-typable by `TreeDB/collections` without importing `TreeDB/objstore`) for reading arbitrary small byte ranges without `128 KiB` block amplification. Ranges whose covering blocks are already resident in `RAMCache` are copied directly with zero origin calls; remaining misses are sorted by offset, coalesced across gaps `<= 4 KiB` up to `64 KiB` per span (keeping single larger ranges intact), and fetched via bounded parallel verified HTTP `206` Range GETs (`max(PrefetchConcurrency, 24)` capped at `32`, or `1` when `PrefetchConcurrency == 1`) while preserving `ErrRemoteSnapshotStale` fail-closed validation across worker cancellation.
   - `SigV4Transport` and `NewS3SigV4Backend` sign `PUT`/`GET`/`HEAD`/`DELETE` requests using pure-stdlib AWS Signature Version 4 (`crypto/hmac` + `crypto/sha256`, zero external SDK dependencies) for private AWS S3 Standard, AWS S3 Express One Zone, Cloudflare R2, Latitude.sh Object Storage, and MinIO buckets. `HTTPBackend.Delete` and `FSBackend.Delete` provide idempotent cleanup for retired remote objects reported by `ValueLogRewriteStats.RetiredRemoteSegmentPaths`.
4. **AWS S3 Express One Zone Backend (`NewS3ExpressBackend` / `S3ExpressConfig`):**
   - Resolves the directory-bucket endpoint `https://<Bucket>.s3express-<AZID>.<Region>.amazonaws.com` (automatically extracting `<AZID>` from the `--<azid>--x-s3` bucket suffix when `AZID` is empty, or honoring an explicit `EndpointURL`).
   - Exchanges IAM credentials via pure-stdlib `GET <EndpointURL>/?session` (`x-amz-create-session-mode: ReadWrite|ReadOnly`, SigV4 `Service: "s3"`) and parses `<CreateSessionResult>` XML via `encoding/xml` with zero external SDK dependencies and zero background goroutines.
   - Caches active session credentials under a mutex + singleflight refresh guard, proactively refreshing `RefreshBefore` (default `45s`) prior to `Expiration`, and signs object requests with SigV4 `Service: "s3express"` plus `x-amz-s3session-token` (never sending `X-Amz-Security-Token` on S3 Express object requests).
   - On HTTP `403`, invalidates the cached session, refreshes once via `CreateSession`, and retries replayable requests (`GET`/`HEAD`/`DELETE`, or `PUT` when `req.GetBody != nil`) once.
5. **Content-Addressed Snapshot Mirror (`MirrorSnapshot` / `MirrorOptions` / `MirrorStats`):**
   - Fetches and validates the source snapshot manifest (`manifest.json` or `MirrorOptions.ManifestKey`) from `src` and collects all immutable content-addressed objects (`RemoteSegments`, `RemoteColumnAssets`) plus `MetaFile` (`meta.tar.zst`).
   - Mirrors objects with bounded worker concurrency (`MirrorOptions.Concurrency`, default `8`): skips objects already present on `dst` with matching byte size (and matching SHA-256 when `VerifyDestination` is enabled); otherwise fetches from `src`, verifies exact byte length and SHA-256 before writing to `dst`, and refreshes destination-side ETags in the mirrored manifest.
   - Performs atomic cutover by publishing the immutable versioned manifest `snapshots/<snapshot_id>/manifest.json` before updating the moving pointer `manifest.json` on `dst` **only after** every referenced object and metadata archive are durably present on `dst`.

### Persistent `DiskRangeBlockCache` binary layout

Cached blocks are addressed strictly by `(segmentSHA256, blockSize, blockIdx)`
(never by relative path) so cross-rebuild filename reuse and differing block
alignments cannot alias or poison cached bytes:

- **On-disk path:** `<cacheDir>/<sha256[:2]>/<sha256>/b<blockSize>/blk-<blockIdx>.bin`
- **Binary record layout:**
  - Bytes `0..3`: 4-byte ASCII magic/version header `"TDB1"`.
  - Bytes `4..7`: little-endian `uint32` CRC-32C (Castagnoli) checksum over bytes `8..end`, computed via `TreeDB/internal/crc.ChecksumCastagnoli`.
  - Bytes `8..end`: raw immutable block payload bytes.
- **Durability and corruption handling:** Writes use an atomic temporary-file rename in the block's parent directory. On read, any file that is missing, shorter than 8 bytes, has a mismatched magic header, or fails CRC-32C verification is removed best-effort and treated as a cache miss so the caller falls back cleanly to a verified remote Range fetch.
- **Direct contiguous Range pass-through (`DisableDataCache`):** When `OpenOptions.DisableDataCache` or `RangeReaderOptions.DisableDataCache` is `true`, both `RAMCache` and `DiskCache` are disabled (suppressing default `SharedRangeBlockCache` allocation while keeping `meta.tar.zst` / split metadata cached locally) and `CachedRangeReaderAt.ReadAt` bypasses fixed `BlockSize` slicing to issue a single contiguous verified HTTP 206 `Range` GET for `[off, off+want)`. `RangeReaderStats.OriginBytesRead` records exact origin bytes fetched separately from logical `BytesRead`, and `ResetStats()` clears per-query counters across readers, handles, and split sets.

### Multi-Split Coordinator Manifest (`splitset.json`)

`TreeDB/objstore` coordinates `N` immutable remote splits under a shared object-storage prefix via an atomic, versioned UTF-8 JSON manifest published to `<prefix>/splitset.json` by `PublishSplitSetManifest`:

- `schema_version` (`int`, required): currently `1` (`SplitSetManifestSchemaVersion`).
- `set_id` (`string`, required): safe single-component identifier (defaults to `<YYYYMMDDTHHMMSSZ>-<sha256(splits)[:12]>`).
- `created_at_utc` (`string`, required): RFC3339 UTC publication timestamp.
- `total_rows` (`uint64`): total row count across all splits (auto-summed from `splits[*].row_count` when omitted).
- `total_bytes` (`int64`): total byte size across all splits (auto-summed from `splits[*].total_bytes` when omitted; must be `>= 0`).
- `splits` (`[]SplitDescriptor`): ordered list of immutable split descriptors, each containing:
  - `split_id` (`string`, required): unique, safe single-component identifier (no `/` or `..`).
  - `prefix` (`string`, optional): split sub-prefix relative to the split-set `<prefix>`.
  - `manifest_key` (`string`, optional): safe relative path to the split's `SnapshotManifest` (for example `"manifest.json"`).
  - `row_count` (`uint64`), `min_timestamp` (`int64`), `max_timestamp` (`int64`): split cardinality and inclusive timestamp bounds (`min_timestamp <= max_timestamp` whenever either is non-zero) used by `SplitSetHandle.PruneSplits`.
  - `services` (`[]string`, optional) and `custom_meta` (`map[string]string`, optional): split-level pruning metadata.
  - `total_bytes` (`int64`, `>= 0`) and `meta_bytes` (`int64`, optional, `>= 0`).
  - `assets` (`[]RemoteObjectRef`, optional): split-scoped immutable remote assets (validated for safe relative `path`, unique `path`, valid `object_key`, `bytes >= 0`, and 64-hex `sha256`).

Prefix/key resolution and split opening (`OpenSplitSet` / `SplitEntry.Open`):

- **Prefix and object-key resolution:** Each split's effective object prefix is `joinPrefixKey(setPrefix, split.prefix)` (or `setPrefix` when `split.prefix` is empty). `split.manifest_key` and every `split.assets[*].object_key` resolve relative to that split prefix. When a non-empty `localCacheDir` is supplied, split metadata hydrates under `<localCacheDir>/<split_id>`.
- **Snapshot vs. asset-only interpretation:**
  - **Snapshot split (`manifest_key != ""` or `len(assets) == 0`):** `SplitEntry.Open` requires a non-empty `localCacheDir` and opens the split via `OpenRemoteSnapshot` (or `OpenRemoteBackend` when `SplitSetOpenOptions.OpenBackend` is `true`), defaulting `manifest_key` to `"manifest.json"` when empty. Any `split.assets` entry already mounted by the snapshot's `RemoteColumnAssets` reuses the existing `*CachedRangeReaderAt` (indexed under both its normalized `path` and `object_key`); any additional `split.assets` entries are opened via `OpenRemoteAssetReader` with the same cache / `DisableDataCache` settings.
  - **Asset-only split (`manifest_key == ""` and `len(assets) > 0`):** `SplitEntry.Open` skips snapshot metadata hydration (no `manifest.json` fetch and no `localCacheDir` required) and opens a `*CachedRangeReaderAt` for each `split.assets` entry directly under the split prefix.

## Hybrid Cold-Remote / Hot-Local Read-Write Mode (`AllowHybridRemoteReadWrite`)

When `Options.ReadOnly` is `false`, mounting `Options.ValueLog.RemoteSegments`
or `Options.RemoteColumnAssets` is rejected fail-closed unless
`Options.ValueLog.AllowHybridRemoteReadWrite` is explicitly set to `true`.

- **Pre-WAL-replay remote wiring:** Mounted `RemoteSegments` (`value_vlog/*.log`
  and `leaf_vlog/*.log`) and `RemoteColumnAssets` (`column_assets/**/*.tca`) are
  registered before command-WAL or primary-capsule recovery replay runs, so WAL
  replay, typed-column reads, and durable-root selection resolve cold remote
  pointers deterministically across reopens.
- **Persistent per-lane `FileID` and per-namespace `.tca` allocation floors:**
  For every value-log/leaf-log lane with mounted remote segments, local segment
  allocation advances strictly past the maximum remote sequence in that lane
  (`valuelog.EncodeFileID(lane, seq)`, failing closed with
  `valuelog.ErrSegmentIDRange` at `maxSegmentSeq`, `(1<<23)-1`). Similarly, for
  every typed-column asset namespace with mounted remote `.tca` files, local
  `.tca` segment allocation starts strictly above the highest mounted remote
  `.tca` segment ID so new local `.tca` segments never collide with mounted
  remote `.tca` files.
- **Fail-closed remote `.tca` immutability:** Any mutation or rewrite path that
  attempts to modify or delete a mounted remote `.tca` segment fails closed with
  `ErrRemoteColumnAssetImmutable`.
- **Remote dependency & leaf-generation admission:** Durable-root dependency
  validation admits mounted remote `value_vlog`, `leaf_vlog`, and
  `column_assets/**/*.tca` entries without requiring local files on disk, and
  leaf-generation manifest reconciliation preserves mounted remote `leaf_vlog`
  FileIDs alongside local files.
- **Immutable remote maintenance boundary:** See
  [value-log lifecycle](value-log-lifecycle.md#hybrid-cold-remote-immutable-maintenance-exclusions).
- **Local-only background compaction and Band-2 `bloatRatio` accounting:**
  `CompactStorageUsage` and background storage maintenance (`bgStorageMaintain`)
  exclude mounted immutable remote `value_vlog`/`leaf_vlog` segments and remote
  `.tca` column sidecar assets from both total storage bytes and reclaimable
  debt. Band-2 `bloatRatio` is therefore computed strictly over local mutable
  bytes (`index.db`, local `value_vlog`/`leaf_vlog`, and local `.tca` assets):
  deleting or superseding cold remote keys never spins Band 2 or invalidates the
  0-I/O clean latch, while local hot churn still crosses Band 2 and reclaims
  local mutable segments once local bloat exceeds threshold without diluting
  local ratios by the size of the remote cold store.
- **Object-store hydration (`objstore.OpenHybridSnapshot`):**
  `objstore.OpenHybridSnapshot(ctx, localDir, backend, prefix, opts)` hydrates
  verified snapshot metadata (`meta.tar.zst`) into `localDir`, rebinds
  durable-root identities with remote paths, mounts immutable remote `.log` and
  `.tca` assets read-only through shared RAM and optional CRC-32C disk block
  caches, and opens TreeDB with `ReadOnly: false` and
  `ValueLog.AllowHybridRemoteReadWrite: true`. A hybrid validity marker
  (`.objstore_valid.json` with `"hybrid": true` and each mounted remote
  segment/asset's exact `path`, `object_key`, `bytes`, and `sha256` identity) is
  written only after `treedb.Open` succeeds:
  - Reopening the same `localDir` against the same snapshot preserves all local
    hot writes, WAL state, and local segments in place.
  - Attempting to open a different snapshot into an already-initialized hybrid
    `localDir` (or opening a hybrid `localDir` read-only in place via
    `OpenRemoteSnapshot`) fails closed without overwriting local data.
  - Calling `objstore.PublishIncrementalSnapshot` on a hybrid `localDir` with
    the base (or descendant) `prev` manifest carries forward all mounted
    immutable remote segments/assets from `prev` (without re-uploading them)
    alongside newly created local hot `.log`/`.tca` segments, failing closed if
    `prev` omits any mounted remote object or does not match its recorded
    `object_key`/`bytes`/`sha256` identity.

## Multi-Group Raft 2PC Coordinator & Participant Logs

Cross-shard two-phase commit (`TreeDB/internal/raftcluster`) persists
coordinator decisions (`TwoPCCoordinatorStore`) and per-shard participant
prepare state (`Shard2PCParticipant` when `PrepareLogPath` is configured) in
append-only, CRC32-checksummed JSONL WAL files.

### Envelope format and integrity

Every line is a newline-terminated JSON object:

```json
{"op":"<op>","payload":<canonical-json-object>,"crc32":<uint32-ieee>}
```

- `crc32` is the IEEE CRC-32 checksum (`hash/crc32.ChecksumIEEE`) computed over
  the exact raw JSON bytes of `payload`.
- **Torn-tail recovery vs. fail-closed mid-file corruption:** On open, lines are
  replayed sequentially from offset `0`. A truncated final line at EOF (missing
  trailing `\n`, incomplete JSON, or mismatched tail `crc32`) is truncated back
  to the last valid line boundary. Any malformed envelope, unknown `op`, or
  `crc32` mismatch before EOF fails closed with `ErrTwoPCCorruptLog`.

### Coordinator decision log (`TwoPCCoordinatorStore`)

- `op: "decision"` — payload `TwoPCRecord` (`txn_id`, `decision` `1=abort` /
  `2=commit`, `participants[]` with `group_id`/`term`/`prepare_lsn`/`commit_token`,
  `resolved`, `created_at`, `updated_at`). `RecordDecision` appends and calls
  `file.Sync()` (`fsync`) before returning. Re-recording the same decision for
  an existing `txn_id` is idempotent; recording a conflicting decision fails
  closed with `ErrTwoPCConflictingDecision`.
- `op: "resolve"` — payload `{"txn_id","updated_at"}`. `MarkResolved` appends
  and calls `file.Sync()` once all participants converge so resolved
  transactions are excluded from `PendingRecoveries()` after restart.

### Participant prepare log (`Shard2PCParticipant`)

- `op: "prepare"` — payload `{"txn_id","receipt","writes","unique_lock_cols","prepared_at"}` (primary per-key locks are reconstructed losslessly on replay from base64-encoded binary `writes[].document_id` bytes; `unique_lock_cols` lists collection names with active unique-index prepare reservations).
  `Prepare` resolves each write's deterministic Phase-2 Raft command kind
  (`resolved_op`: insert vs. replace vs. delete) once against live shard state,
  appends the prepare record, and calls `file.Sync()` **before** returning the
  Phase-1 `Shard2PCPrepareReceipt`. Because `resolved_op` is persisted, retries
  after partial Phase-2 failures emit identical Raft command bytes and
  idempotency digests.
- `op: "commit"` — payload `{"txn_id","commit_token","updated_at"}`. Appended
  and `fsync`ed after Phase-2 Raft commit succeeds and per-key prepare locks are
  released, keeping post-restart `Commit` calls idempotent and rejecting late
  `Abort` calls with `ErrTwoPCAlreadyCommitted`.
- `op: "abort"` — payload `{"txn_id","updated_at"}`. Appended and `fsync`ed on
  explicit `Abort` or stale-lock expiry (`AbortStalePrepared`), releasing
  per-key locks and preventing late `Prepare`/`Commit` for aborted transactions.

### Durability boundary and background recovery

- On log creation, `OpenTwoPCCoordinatorStore` and `OpenShard2PCParticipant`
  `fsync` the log's parent directory (and any newly created ancestor
  directories) on POSIX filesystems before returning so newly created directory
  entries survive power loss.
- Phase-1 prepare is not acknowledged until the participant's `"prepare"` line
  is `fsync`ed to disk.
- Phase-2 commit begins only after the coordinator's `"decision"` (`commit`)
  line is `fsync`ed to disk.
- On restart, `OpenTwoPCCoordinatorStore` and `OpenShard2PCParticipant` replay
  their respective logs to reconstruct unresolved decisions, in-doubt prepared
  writes, per-key locks, commit tokens, and monotonic LSN/token counters.
  `TwoPCRecoveryReaper` then asynchronously drives every unresolved
  `PendingRecoveries()` entry to convergence across participants and records
  `"resolve"`.

## Columnar Inverted-Index Asset (`text-v3` / `T3IX`)

Immutable columnar inverted-index `.tca` assets (`TreeDB/collections/text_v3_*.go`,
issue #6719) store sorted term lexicons, contiguous posting lists, and optional
contiguous position lists in a single append-once binary file designed for cold
object-storage HTTP `Range` reads over `io.ReaderAt` with zero per-`(ordinal, term)`
B+Tree keys. All multi-byte fixed-width integers are little-endian.

### Overall Layout

```text
+--------------------------------------------------+
| Header (16 B)                                    |  offset 0
+--------------------------------------------------+
| Contiguous Postings Section                      |  [postingsOff, postingsOff+postingsLen)
+--------------------------------------------------+
| Contiguous Positions Section (optional, 0 B off) |  [positionsOff, positionsOff+positionsLen)
+--------------------------------------------------+
| Block-Indexed Front-Coded Lexicon Section        |  [lexiconOff, lexiconOff+lexiconLen)
+--------------------------------------------------+
| Per-Lexicon-Block Filter Section (optional)      |  [lexFilterOff, lexFilterOff+lexFilterLen)
+--------------------------------------------------+
| Footer (variable, CRC32C-protected)              |  [footerOff, footerOff+footerLen)
+--------------------------------------------------+
| Fixed Trailer (24 B, CRC32C-protected)           |  [size-24, size)
+--------------------------------------------------+
```

### Header (16 bytes, offset `0`)

| Offset | Size | Field | Value / Notes |
| --- | --- | --- | --- |
| `0` | 4 | `magic` | ASCII `"T3IX"` |
| `4` | 4 | `version` | `uint32(1)` |
| `8` | 4 | `flags` | Bit `0` (`0x1`): `hasPositions`; Bit `1` (`0x2`): `zstdLexicon` (mutually exclusive with `minlzLexicon`); Bit `2` (`0x4`): `zstdPositions` (requires `hasPositions`, mutually exclusive with `minlzPositions`, `chunkedMinlzPositions`, and `bitPack256Positions`); Bit `3` (`0x8`): `footerHotTerms`; Bit `4` (`0x10`): `posBlockSkip` (requires `hasPositions`, mutually exclusive with `bitPack256Positions`); Bit `5` (`0x20`): `minlzLexicon` (mutually exclusive with `zstdLexicon`); Bit `6` (`0x40`): `minlzPositions` (requires `hasPositions`, mutually exclusive with `zstdPositions`, `chunkedMinlzPositions`, and `bitPack256Positions`); Bit `7` (`0x80`): `chunkedMinlzPositions` (requires `hasPositions`, mutually exclusive with `zstdPositions`, `minlzPositions`, and `bitPack256Positions`); Bit `8` (`0x100`): `lexBlockFilter` (per-lexicon-block charmask + bigram/trigram bloom filter section); Bit `9` (`0x200`): `bitPack256Positions` (requires `hasPositions`, mutually exclusive with `zstdPositions`, `minlzPositions`, `chunkedMinlzPositions`, and `posBlockSkip`); all other bits reserved (must be `0`, unknown bits fail closed) |
| `12` | 4 | `reserved` | `uint32(0)` (non-zero fails closed) |

### Contiguous Postings Section

Terms are serialized in ascending lexicographical byte order. Each term occupies
one contiguous byte range `[PostingsOff, PostingsOff+PostingsLen)` (fetched in a
single `ReadAt`), containing 128-doc blocks:

- `numBlocks` (`uint32`)
- `numBlocks` fixed 9-byte skip entries: `(maxDoc uint32, docCount uint8 [1..128], byteLen uint32)`
- `numBlocks` block payloads concatenated in order. Each block begins with a
  1-byte `mode`:
  - `0..32`: LSB-first bitpacked deltas (`ceil(docCount * mode / 8)` bytes;
    `mode == 0` encodes consecutive docIDs in 1 byte).
  - `0xFF`: `docCount` uvarint-encoded deltas (selected when smaller than bitpacking).
  - Delta encoding: for block `0`, `base = 0`; for block `b > 0`,
    `base = prevBlock.maxDoc + 1`. `delta[0] = docID[0] - base`, and
    `delta[j] = docID[j] - docID[j-1] - 1` for `j >= 1`.

### Contiguous Positions Section (when `hasPositions` is set)

Aligned 1:1 with the sorted terms and their 128-doc posting blocks. Each term
occupies one contiguous byte range `[PositionsOff, PositionsOff+PositionsLen)`
(fetched in a single `ReadAt` or batched via `ReadPositionsBatch`):

- When `zstdPositions` (`flags & (1<<2)`) or `minlzPositions` (`flags & (1<<6)`)
  is set, each term's slice begins with a 1-byte codec tag:
  - `0` (`raw`): remaining bytes are the raw uncompressed position payload below
    (used for payloads `< 128` bytes, payloads exceeding the codec decode/block
    cap — `256 MiB` for ZSTD, `min(256 MiB, minlz.MaxBlockSize = 8 MiB)` for
    MinLZ — or when compression does not shrink the payload).
  - `1` (`zstd`, valid only when `zstdPositions` is set): remaining bytes are a
    standard ZSTD frame decompressing to the position payload below (used for
    compressible payloads in `[128 B, 256 MiB]`).
  - `2` (`minlz`, valid only when `minlzPositions` is set): remaining bytes are
    a MinLZ block (`minlz.Encode(..., minlz.LevelFastestSIMD)` / `minlz.Decode`)
    validated with `minlz.IsMinLZ` and capped at `256 MiB` before allocation.
  - Any other codec tag, codec mismatch against the header flag, or corrupt
    compressed frame fails closed with `ErrTextV3Corrupt`.
- When `chunkedMinlzPositions` (`flags & (1<<7)`) is set, each term's slice is
  split into independent `4096`-document chunks (`numChunks = ceil(docFreq / 4096)`,
  each covering up to `32` contiguous 128-doc posting blocks) so sparse phrase
  queries (`ReadPositionsForDocIndices` / `ReadPositionsBatchForDocIndices`) can
  fetch and decompress only the referenced chunks:
  - Byte `0`: outer codec tag `3` (`chunkedMinlz`).
  - `numChunks` (`uint32` LE, must equal `ceil(docFreq / 4096)`).
  - `chunkEndOffsets` (`numChunks` `uint32` LE entries): strictly increasing
    cumulative byte end-offsets relative to the start of the chunk data area
    (`1 + 4 + numChunks*4`), with `chunkEndOffsets[numChunks-1]` equal to the
    remaining slice length.
  - `numChunks` independently encoded chunk payloads. Each chunk begins with a
    1-byte per-chunk codec tag (`0` = raw uncompressed chunk payload, used when
    `< 128 B`, `> min(256 MiB, minlz.MaxBlockSize)`, or incompressible; `2` =
    MinLZ block encoded with `minlz.LevelBalancedSIMD`, validated with
    `minlz.IsMinLZ` and capped at `256 MiB` before allocation). Each decoded
    chunk has the exact uncompressed position payload layout below for its
    `chunkDocs` documents (`min(4096, docFreq - c*4096)`).
  - Any unknown codec tag, invalid `numChunks` / `chunkEndOffsets`, or corrupt
    MinLZ chunk fails closed with `ErrTextV3Corrupt`.
- When `bitPack256Positions` (`flags & (1<<9)`) is set (mutually exclusive with
  `posBlockSkip` and all other position compression flags), each term's slice is
  split into self-contained `256`-document BitPacked chunks
  (`numChunks = ceil(docFreq / 256)`) with zero LZ decompression CPU and O(1)
  direct random access for single-position chunks:
  - Byte `0`: outer codec tag `4` (`bitPack256`).
  - `numChunks` (`uint32` LE, must equal `ceil(docFreq / 256)`).
  - When `numChunks == 1` (`docFreq <= 256`), `chunkEndOffsets` is omitted so
    the header is `5` bytes (`dataBase = PositionsOff + 5`, chunk `0` length =
    `PositionsLen - 5`). When `numChunks > 1`, `chunkEndOffsets` (`numChunks`
    `uint32` LE strictly increasing cumulative byte end-offsets relative to
    `5 + numChunks*4`, each chunk >= `2` bytes, final entry equal to remaining
    slice length) follows.
  - Each chunk begins with a 2-byte header `[countBits:1B][posBits:1B]`
    (`0..32` bits each, LSB-first bit order matching postings bitpacking):
    - `countBits == 0`: every doc in the chunk has count `1` (`0` bytes for
      counts), followed by `ceil(chunkDocs * posBits / 8)` bytes of bitpacked
      positions (`0` bytes when `posBits == 0`, giving a 2-byte `[0, 0]` chunk).
      Doc `i`'s position sits at bit offset `uint64(i) * uint64(posBits)`.
    - `countBits > 0`: `ceil(chunkDocs * countBits / 8)` bytes of bitpacked
      `count - 1` values, followed by `ceil(totalPos * posBits / 8)` bytes of
      bitpacked non-decreasing position deltas (`pos[0]`, then
      `pos[j] - pos[j-1]` without `- 1`, preserving duplicate positions).
  - Any unknown codec tag, truncated/invalid header, bit width `> 32`,
    non-monotonic `chunkEndOffsets`, payload length mismatch, or uint32
    position overflow fails closed with `ErrTextV3Corrupt`.
- When `zstdPositions`, `minlzPositions`, `chunkedMinlzPositions`, and
  `bitPack256Positions` are all clear, the slice is the raw uncompressed
  position payload directly (100% backward-compatible with `flags=0/1`).
- Uncompressed position payload layout:
  - `numBlocks` (`uint32`, must match the term's posting `numBlocks`)
  - `numBlocks` per-block `byteLen` (`uint32`) entries enabling O(1) jump to block
    `docIndex / 128`
  - `numBlocks` block payloads. When `posBlockSkip` (`flags & (1<<4)`) is set
    (enabled automatically by `TextV3Writer` whenever `StorePositions` is true),
    each block with `blockDocs` documents (`1..128`) begins with
    `numSub - 1` little-endian `uint32` sub-block byte offsets (where
    `numSub = ceil(blockDocs / 16)`, i.e. `0..7` entries for 16-doc sub-blocks)
    relative to the start of the block's document data, enabling O(1) jump to
    sub-block `(docIndex % 128) / 16` before decoding at most 15 documents. When
    `posBlockSkip` is clear, block payloads omit the sub-block offset header and
    remain 100% readable for backward compatibility.
  - Each document in the block encodes `tf` (`uvarint`, `>= 1`) followed by `tf`
    non-decreasing delta-encoded positions (`pos[0]` as `uvarint`,
    `pos[k] - pos[k-1]` as `uvarint`).

### Block-Indexed Front-Coded Lexicon Section

Sorted terms are grouped into blocks of up to `lexiconBlockSize` terms
(`1..65535`, recorded in the footer; default `64`, or `256` when `zstdLexicon`
or `minlzLexicon` is enabled via `CompressLexicon` / `CompressLexiconMinLZ`):

- Uncompressed lexicon block layout:
  - `count` (`uint16`, `1..lexiconBlockSize`)
  - `count` front-coded entries:
    - `sharedPrefixLen` (`uvarint`, `0` for entry `0`), `suffixLen` (`uvarint`),
      `suffix` bytes
    - `docFreq` (`uvarint`), `postingsOff` (`uvarint`), `postingsLen` (`uvarint`)
    - If `hasPositions`: `positionsOff` (`uvarint`), `positionsLen` (`uvarint`)
- When `zstdLexicon` (`flags & (1<<1)`) is set, each lexicon block stored on
  disk is a ZSTD-compressed frame of the above front-coded block (and
  `blockLen` in the footer is the compressed byte length); corrupt ZSTD frames
  fail closed with `ErrTextV3Corrupt`.
- When `minlzLexicon` (`flags & (1<<5)`) is set, each lexicon block stored on
  disk is a MinLZ block (`minlz.Encode(..., minlz.LevelFastestSIMD)` /
  `minlz.Decode`) validated with `minlz.IsMinLZ` and capped at `256 MiB` before
  allocation; corrupt MinLZ payloads fail closed with `ErrTextV3Corrupt`.
- When both `zstdLexicon` and `minlzLexicon` are clear, blocks are stored
  uncompressed.

### Per-Lexicon-Block Filter Section (when `lexBlockFilter` is set)

When `lexBlockFilter` (`flags & (1<<8)`) is set (enabled via
`TextV3WriterOptions.BuildLexiconBlockFilter` when `numLexiconBlocks > 0`), an
optional filter section occupies `[lexFilterOff, lexFilterOff+lexFilterLen)`
immediately after the lexicon section (`lexFilterOff == lexiconOff+lexiconLen`
and `lexFilterOff+lexFilterLen == footerOff`; empty-lexicon assets have
`lexFilterLen == 0`):

- 5-byte section header:
  - Byte `0`: `codec` (`0` = raw uncompressed fallback for payloads `< 128 B`,
    `> min(256 MiB, minlz.MaxBlockSize)`, or incompressible; `2` = MinLZ block
    encoded with `minlz.LevelFastestSIMD`).
  - Bytes `1..4`: `rawLen` (`uint32` LE, must equal `numLexiconBlocks * 24` and
    be `<= 256 MiB` before allocation).
- Payload: raw or MinLZ-compressed array of `numLexiconBlocks` fixed 24-byte
  (192-bit) entries in ascending lexicon block order:
  - Bytes `0..7` (`uint64` LE `charMask`): bits `0..25` for ASCII `'a'..'z'`,
    bits `26..35` for `'0'..'9'`, bits `36..39` for `'-'`, `'_'`, `'.'`, `'/'`,
    and bit `40` as a catch-all bit for all other byte values.
  - Bytes `8..15` (`uint64` LE `bigramBloom`): 2 hash bits per 2-byte window
    `t[i:i+2]` across all terms in the block.
  - Bytes `16..23` (`uint64` LE `trigramBloom`): 2 hash bits per 3-byte window
    `t[i:i+3]` across all terms in the block.
- `TextV3Reader` lazily loads and decodes the filter array once on first
  filtered scan (`ScanLexiconFiltered`, used by `TextV3Infix`, `TextV3Suffix`,
  and `TextV3Regexp`) via `sync.Once`, failing closed with `ErrTextV3Corrupt`
  on any unknown codec, size mismatch, or corrupt MinLZ payload.

### Footer and Trailer (CRC32C)

- **Footer** (`[footerOff, footerOff+footerLen)`): fixed 72-byte header
  (`version uint32`, `flags uint32`, `docCount uint32`, `termCount uint32`,
  `postingsOff/Len uint64`, `positionsOff/Len uint64`, `lexiconOff/Len uint64`,
  `lexiconBlockSize uint32`, `numLexiconBlocks uint32`), followed by
  `numLexiconBlocks` sparse index entries (`firstTermLen` uvarint + `firstTerm`,
  `blockOff` relative to `lexiconOff` uvarint, `blockLen` uvarint, `termCount`
  uvarint), followed optionally when `footerHotTerms` (`flags & (1<<3)`) is set
  by a ZSTD-compressed hot-term lexicon table (`compressedLen uint32` +
  `compressedLen` ZSTD frame bytes), followed optionally when `lexBlockFilter`
  (`flags & (1<<8)`) is set by `(lexFilterOff uint64 LE, lexFilterLen uint64 LE)`.
  The decompressed hot-term table stores
  `hotCount` (`uint32`, `<= termCount`) followed by `hotCount` strictly sorted
  front-coded entries in the same field layout as a lexicon block
  (`sharedPrefixLen`, `suffixLen`, `suffix`, `docFreq`, `postingsOff`,
  `postingsLen`, plus `positionsOff`, `positionsLen` when `hasPositions` is set).
  `OpenTextV3Reader` decodes the hot-term table once into memory (validating all
  bounds fail-closed) so `LookupTerm` and `LookupTermsBatch` resolve hot terms
  with 0 `ReadAt` calls and fall back to the sparse lexicon block index on miss.
- **Trailer** (last 24 bytes):
  - `[0:8]` `footerOff` (`uint64`)
  - `[8:12]` `footerLen` (`uint32`)
  - `[12:16]` `footerCRC32C` (`uint32`, Castagnoli CRC-32C over `[footerOff, footerOff+footerLen)`)
  - `[16:20]` `trailerCRC32C` (`uint32`, Castagnoli CRC-32C over `trailer[0:16] || trailer[20:24]`)
  - `[20:24]` `magic` (`"T3IX"`)
- **Fail-closed open:** `OpenTextV3Reader` reads up to the trailing 64 KiB (and
  the 16-byte header if the file exceeds 64 KiB), validates header/trailer magic,
  version, flags, reserved field, both CRC32C checksums, and all section/block
  bounds, returning `ErrTextV3Corrupt` on any mismatch. If the entire lexicon
  fits within the initial 64 KiB tail read, it is retained immutably in memory
  for zero-`ReadAt` `LookupTerm` calls; otherwise `LookupTerm` performs at most
  one `ReadAt` for the target lexicon block.

## Typed-Column Tiered Compression, Opt-In L0 Write Buffer, and QueryReady L1 Metadata

- **Tiered Compression (`TypedColumnTieredCompression` / `TieredMinLZToZSTD`):**
  When enabled on typed-storage configuration, hot L0 `.tca` parts seal with
  `TypedColumnCompressionMinLZ` for fast SIMD ingest while L0-to-L1 compaction
  recompresses merged L1 parts with `TypedColumnCompressionZSTD`.
- **Tiered AutoCodec (`TypedColumnTieredAutoCodec` / `TieredAutoCodec`):**
  When enabled on typed-storage configuration, hot L0 `.tca` parts seal under
  `AutoCodecSpeed` (fast MinLZ-first selection, stamped with TCIM header flag
  `1 = speed`) while L0-to-L1 compaction recompresses per column under
  `AutoCodecBalanced` (or configured `auto_codec_profile`: `balanced`, `speed`,
  or `density`, stamped with TCIM header flag `2 = balanced` or `3 = density`).
  Each eligible column probes its first compressible granule and locks its
  concrete wire codec (`minlz` or `zstd`) for the part while preserving valid
  per-granule `none` fallback on incompressible granules; persisted TCIM
  headers and sections carry only existing concrete wire codecs with no format
  version bump.
- **Opt-In L0 Columnar Write Buffer (`TypedColumnL0BufferConfig`):**
  - `InsertBatchColumnarBuffered` accumulates multiple small insert batches in
    process memory up to `WriteBufferRows` (default `1<<20`) or
    `WriteBufferBytes` (default `64<<20`) before sealing a single L0 `.tca`
    part via `InsertBatch`.
  - **Durability boundary:** buffered rows remain in process memory (and are
    not crash-durable across sudden process termination) until sealed by a
    threshold flush, explicit `FlushColumnarBuffer()`,
    `WithColumnarReadSnapshot()`, `DB.Checkpoint()` (via the command-WAL raw
    publish barrier `PendingDrain`, including in-flight flushes), or
    `CollectionManager.Close()`. Once flushed, rows are committed through the
    standard `CommandWAL` + `value_vlog` + `.tca` durability path.
  - Writes attempted after collection/manager close fail closed with
    `ErrClosed`. Permanently rejected batches are never retained in the buffer;
    valid prior coalesced batches are committed individually in FIFO order.
- **Background L0-to-L1 Compaction + Eager `ColumnAssetGC`:**
  `StartBackgroundColumnCompaction` merges uncompacted L0 generations (including
  oversized MinLZ parts requiring ZSTD recompression) and immediately invokes
  `ColumnAssetRewrite` + `ColumnAssetGC` once superseded `.tca` segments are
  unpinned by active snapshots.
- **Unified QueryReady L1 Metadata (`AutoAggregateMetadata`):**
  Compacted L1 `typed_column_part` assets persist `HasMinMax` zone maps
  (`ColumnStats`) and `auto_aggregate_metadata` (`auto_count_by_<dict_col>`)
  directly on compaction so reopened DBs answer metadata-direct and grouped
  aggregates without a rebuild pass.

## Immutable Columnar Split Asset (`ColumnSplit` / `T3CS`)

`TreeDB/collections/column_split_tca.go` defines an immutable, lazy-projected
typed-column split asset (`.tcs`) optimized for object storage (`io.ReaderAt`
HTTP 206 Range GETs) and direct composition with `T3IX` (`TextV3`) inverted
indexes.

### File Layout

```text
+--------------------------------------------------+
| Header (16 bytes)                                |
+--------------------------------------------------+
| Column 0 AutoCodec Blocks [0 .. numBlocks-1]     |
| Column 1 AutoCodec Blocks [0 .. numBlocks-1]     |
| ...                                              |
| Column C-1 AutoCodec Blocks [0 .. numBlocks-1]   |
+--------------------------------------------------+
| AutoCodec-Encoded Binary Footer (CRC32C covered) |
+--------------------------------------------------+
| Trailer (24 bytes, CRC32C + magic "T3CS")        |
+--------------------------------------------------+
```

### Header (16 bytes, offset `0`)

| Offset | Size | Field | Value / Notes |
| --- | --- | --- | --- |
| `0` | 4 | `magic` | ASCII `"T3CS"` |
| `4` | 4 | `version` | `uint32(1)` |
| `8` | 4 | `flags` | Reserved (`uint32(0)`, unknown bits fail closed) |
| `12` | 4 | `reserved` | `uint32(0)` (non-zero fails closed) |

### Column Block Encodings (Routed Through Shared `AutoCodec`)

Rows are grouped into fixed-size blocks of `blockRows` (default `4096`, max
`1<<20`) and written contiguously per column so projecting a subset of columns
fetches only those columns' block byte ranges. Every block's raw payload is
encoded through `EncodeAutoBlock` (`Raw = 0`, `MinLZ = 1`, `ZSTD = 2`) with
configurable writer-level and per-column `AutoCodecProfile` overrides
(`AutoCodecSpeed`, `AutoCodecBalanced`, `AutoCodecDensity`), and decoded
fail-closed via `DecodeAutoBlock` (enforcing `DefaultAutoCodecMaxDecodeBytes`):

1. `ColumnSplitInt64` (`1`): zigzag-encoded uvarint initial value followed by
   zigzag-encoded uvarint wraparound-safe deltas (`int64(uint64(v[i]) - uint64(v[i-1]))`);
   footer records per-block `[MinInt64, MaxInt64]` zone maps and optional
   bucketized `[]TextV3DocRun` (`Bucket = uint32(uint64(floorDiv(v, BucketDiv)) - uint64(BaseBucket))`)
   keyed by signed `int64` `BaseBucket` (emitted only when the bucket span fits
   within `1,000,000` dense buckets) so arbitrary int64 timestamps avoid
   `uint32` overflow, negative truncation, or sparse-span OOM.
2. `ColumnSplitUint8` (`2`): packed raw bytes (`rowsInBlock` bytes); footer
   records per-block `[MinUint8, MaxUint8]` bounds and optional `[]TextV3DocRun`.
3. `ColumnSplitDictString` (`3`): per-split lexicographically sorted dictionary
   stored in the footer with 1-, 2-, or 4-byte little-endian ID blocks (`1` byte
   for `<= 256` entries, `2` bytes for `<= 65536`, `4` bytes otherwise); footer
   records per-block `[MinDictID, MaxDictID]` zone maps, optional `[]TextV3DocRun`
   for zero-`ReadAt` `TextV3Reader.GroupByCountRLE` / `GroupByCountRLEPair`,
   optional `PartitionRanges` (`DictID`, `[MinDoc, MaxDoc]`, optional int64
   `[MinKey, MaxKey]` from `PartitionKeyColumn`), and optional companion uint8
   per-dict-ID `[Min, Max]` bounds (`BoundsUint8Column`).
4. `ColumnSplitString` (`4`) / `ColumnSplitBytes` (`5`): 1-byte block encoding
   mode (`0` = plain `uvarint(len) || bytes`; `1` = automatic lower-hex nibble
   packing `uvarint(len/2) || nibbles` when all non-empty values in the block
   are even-length lowercase `[0-9a-f]` hex strings/bytes, unless disabled via
   `DisableHexPack`).
5. `ColumnSplitStringMap` (`6`): per-block sorted key dictionary (`numKeys` +
   length-prefixed keys) followed by per-row sorted `(keyID, value)` pairs.

### Footer, Trailer, and Fail-Closed Open

- **Footer (`[footerOff, footerOff+footerLen)`):** `[codec:1B][rawLen:4B LE]`
  followed by the `AutoCodec`-encoded binary schema, dictionaries, block
  descriptors (`Offset`, `Length`, `RawLen`, `Codec`, per-block Castagnoli
  `CRC32C` over encoded block bytes, and type-specific zone maps), RLE run
  tables (validated for strictly increasing deltas and exact `[0, rowCount)`
  coverage), partition ranges, and companion uint8 bounds. Encoded footer and
  encoded block sizes are capped at `64 MiB` before allocation, section counts
  are bounded against remaining footer bytes prior to allocation, and every
  block's `CRC32C` is verified before decoding (catching bit flips even in
  `AutoBlockCodecRaw` blocks). Any checksum mismatch, trailing bytes, or
  out-of-range offsets/IDs fail closed with `ErrColumnSplitCorrupt`.
- **Trailer (last 24 bytes):** matches `T3IX` geometry verbatim:
  - `[0:8]` `footerOff` (`uint64` LE)
  - `[8:12]` `footerLen` (`uint32` LE)
  - `[12:16]` `footerCRC32C` (`uint32` LE, Castagnoli CRC-32C over footer bytes)
  - `[16:20]` `trailerCRC32C` (`uint32` LE, Castagnoli CRC-32C over `trailer[0:16] || trailer[20:24]`)
  - `[20:24]` `magic` (`"T3CS"`)
- **Single-read open & lazy projection:** `OpenColumnSplitReader` reads at most
  the trailing 64 KiB in a single `ReadAt` when the footer fits (and validates
  the offset-0 header when `size <= 64 KiB`). `ColumnSplitSession` provides
  per-query block caching, coalesced parallel block prefetch
  (`PrefetchColumnBlocks`, `PrefetchDocIDs`), zero-`ReadAt` zone-map tightening
  (`TightenDocRangeInt64`, `TightenDocRangeUint8`, `TightenDocRangeDict`,
  `BuildMonotonicSlices`), and zero-allocation typed point getters once cached.

### Parquet-to-SplitSet Builder (`objstore.BuildSplitSetFromParquet`)

`TreeDB/objstore/parquet_split_builder.go` ingests `.parquet` glob patterns in
parallel (projecting only requested columns, inferring the `ColumnSplit` schema
automatically when `ParquetSplitBuildOptions.Schema` is omitted), applies
optional global `SortKeys` and/or per-split `WithinSplitSortKeys` (supporting
`BucketDiv` int64 floor-bucket clustering such as 1-minute buckets), partitions
rows into immutable splits, emits content-addressed SHA-256 assets (`cols.tcs`,
optional cold `extra.tcs` for `ColdColumns` with optional `ColdBlockRows`, and
optional `text_v3.tca` for `TextIndexColumn` in identical sorted docID order) to
any `objstore.Backend`, populates `SplitDescriptor` pruning metadata
(`MinTimestamp`, `MaxTimestamp`, `Services`, and optional `CustomMeta`), and
atomically publishes `<prefix>/splitset.json` via `PublishSplitSetManifest`.
When `SortKeys` is empty, `BuildSplitSetFromParquet` runs in bounded-RAM
streaming mode—scanning lightweight row-group metadata up front, partitioning
contiguous row slices across splits, and keeping at most `Concurrency` splits
resident in memory at a time while applying `WithinSplitSortKeys` per split.


