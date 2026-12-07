# TreeDB MongoDB Gateway

This package contains the small MongoDB-compatible gateway used to expose TreeDB
collections to MongoDB clients.

The standalone server can be run directly from this directory-level entrypoint:

```sh
GOWORK=off go run ./TreeDB/mongo_gateway/server.go \
  -addr 127.0.0.1:27017 \
  -dir /tmp/treedb-mongo-gateway \
  -profile command_wal_durable \
  -document-format bson
```

`GOWORK=off` keeps `go run` from resolving the gateway library through a parent
workspace that replaces `github.com/snissn/gomap` with another checkout.

Equivalent Makefile targets from the repository root:

```sh
make build-mongo-gateway
make run-mongo-gateway
```

Useful Makefile overrides:

```sh
MONGO_GATEWAY_ADDR=127.0.0.1:27018 \
MONGO_GATEWAY_DIR=/tmp/treedb-mongo-gateway-dev \
MONGO_GATEWAY_PROFILE=command_wal_durable \
make run-mongo-gateway
```

The server prints a MongoDB URI when it starts. MongoDB clients should connect
with direct/single-server mode when their driver supports it, for example:

```text
mongodb://127.0.0.1:27017/?directConnection=true
```

## UPDATE coalescing

The standalone gateway batches queued updates to the same collection by default.
Add `-update-coalescing-batch 1` to the gateway command to run eligible
single-document updates directly. Supported write concerns apply in both modes.
The standalone gateway rejects `w:0` before applying a write. See the
[compatibility matrix](COMPATIBILITY.md#test-backed-matrix).

With 16 clients and a 95% READ / 5% UPDATE BSON workload using
`command_wal_relaxed` and `w:1` with journal unspecified, bypassing the batch
queue reduced UPDATE p99.9 by 2–13% across two six-million-operation pairs.
Mixed throughput changed by −3.4% and +1.3%, and UPDATE p99.99 moved in both
directions. Compare the flag with the default under your own client mix and
write concern before adopting it. [Paired benchmark results](https://github.com/snissn/gomap/issues/5485#issuecomment-7063715948)

## BSON projection

Find projections support inclusion or exclusion, with the usual independent
root `_id` selector. Dotted paths traverse nested documents and reconstruct
their parents; array traversal, paths rooted at `_id.`, malformed paths and
over-depth paths reject. See [the compatibility table](COMPATIBILITY.md) for
the supported subset.

Flat selectors reuse the compiled field set and walk BSON elements directly,
avoiding temporary projection trees. Applied projections preserve field order
and raw BSON values in an owned result. Dotted selectors retain the document
traversal path; input rejected by the stricter flat iterator also uses that
decoder to preserve existing malformed-input results and errors. Cursor field
maps and command strings retain their existing admission charges.

Request metadata uses the existing bounded BSON iterator. Common projection
selectors use caller-owned scratch for up to 16 elements, with ordinary append
spill for wider selectors; retained selector keys remain owned strings. Command
readConcern scanning retains only the first value and duplicate status before
checking its semantics. Structural scan failures use the legacy element parser
so malformed envelopes retain their original acceptance and error precedence.
Row selection compares borrowed key bytes, and returned BSON remains an owned
copy. Transient element scratch and readConcern scan state are not retained
across requests; compiled cursor selector keys retain their existing lifetime.

The compile-and-apply benchmark covers ten binary 100-byte fields with and
without `_id`, one-field
inclusion, one-field exclusion and dotted fallback:

```sh
GOWORK=off go test ./TreeDB/mongo_gateway -run '^$' \
  -bench '^BenchmarkProjectionCompileAndApply$' -benchmem -count=5
```

These helper measurements describe projection work only. Public-driver
comparisons use the workload and evidence contract in
[the MongoDB benchmark record](../../docs/benchmarks/ycsb_mongodb_treedb_current.md).

For a short public point-read comparison, the maintained benchmark uses a
warmed 16-row fixture with ten binary 100-byte fields, both standalone profiles,
one or 16 official-driver clients, and projected/unprojected requests:

```sh
GOWORK=off go test ./TreeDB/mongo_gateway -run '^$' \
  -bench '^BenchmarkStandalonePointProjection$' -benchmem -count=5
```

Setup, connection warmup, exact BSON checks and checked shutdown are outside
timing. `B/op` and `allocs/op` cover the driver, gateway and background Go work
in the same process. This read-only hot-fixture benchmark is separate from the
100k-row mixed YCSB workload and final MongoDB-relative qualification.

## Insert request buffer lifetime

The standalone opener binds insert-buffer reuse to its own native collection
manager. After a synchronous insert completes, native staging and the canonical
command image own their inputs, so the next OP_MSG or OP_QUERY read may overwrite
the server's request body. Coalesced commands wait for their individual completion.
A general/legacy server, a replaced collection manager, or a routed server keeps
the conservative insert exclusion. The retained-buffer size cap and direct
buffered-message whitelist are unchanged; insert is still excluded from the
bufio.Peek path. Configuration must not be mutated concurrently with serving.

A finite native wire-to-ACK allocation comparison uses prebuilt ~1KB BSON
requests; fixture construction, checkpoint and checked Close are outside timing:

```sh
GOWORK=off go test ./TreeDB/mongo_gateway -run '^$' \
  -bench '^BenchmarkStandaloneInsertReadBufferReuse$' \
  -benchmem -benchtime=1000x -count=3
```

Its whole-process B/op and allocs/op include gateway and background Go work.
These local measurements do not establish public Load throughput or sustained
mixed-workload benefit; use the maintained qualification harness for those.

## BSON value placement

The relaxed, unclustered gateway defaults ordinary BSON collections to Pager
data roots. The persisted Pager policy stores the tree leaves on pager pages.
BSON values use the ordinary value-size policy. Small documents can be inline
in pager leaves, and larger documents use value-log pointers.
Existing inline values and pointers remain readable together when the gateway
opens an older store. Individual writes use the current placement policy.
Upgrade gateway binaries and native-wire metadata clients before creating
Pager collections. Older gateways reject Pager during catalog startup
validation if it is added to a store created before the new layout.

Other collection storage policies, column and vector collections, secondary
indexes, and system records keep their existing value placement rules. The write
concern determines when the gateway acknowledges a write.

## Storage memory admission

The standalone opener owns the shared immutable COW database for its full
lifetime, including authentication writes and collection reads. Its Mongo
budget has finite 1 GiB in-flight, 512 MiB per-generation, and 2 GiB
total/retired allocation limits; the core COW defaults remain unchanged. Half
the in-flight allowance is reserved for physical maintenance. The producer allowance covers overlapping BSON,
canonical command and immutable images for ordinary 16 MiB documents and batches
within the 48 MB wire envelope. Scalar BSON index preparation sizes its work from
referenced fields; an unrelated large payload does not require a whole-document
decoder. Insert coalescing also bounds aggregate bytes by the wire envelope.

These are engine-owned allocation charges, not preallocated memory or a process
RSS limit. Array/index shapes, concurrent preparation and retained read views
still consume capacity and can refuse before acceptance. Library callers can
supply a complete `StandaloneOptions.COWMemtableLimits` bundle; explicit smaller
limits are respected.

On an active native durable fixed WAL, an eligible singleton BSON INSERT or
changed exact-ID structured UPDATE on an existing collection can acknowledge
`j: true` from its own assigned command's verified WAL completion. Concurrent
requests can share the gateway write boundary, and the existing coalescers can
share one command among the writes that actually participated in it. An
uncovered request takes its own journal fence. Relaxed ext4-stream
requests retain exclusive admission and acknowledge `j: true` after the applied
root checkpoint.

If a request's selected completion fails, the gateway returns
`writeConcernError` and preserves counts for any mutation it proved installed.
Clients should treat durability as uncertain when deciding whether to retry.

The default also selects the native immutable catalog. Startup validates the
complete catalog and refuses legacy directories missing logical incarnation
records or containing unsupported native domains. This is a pre-alpha format
cutover: preserve the old directory, export using its original binary, and
reingest into a fresh directory with the new binary. See
[API stability](../../docs/API_STABILITY.md#on-disk-format-compatibility) for the
cross-version policy. Startup errors preserve their underlying I/O, capacity or
compatibility cause.

### Reclaiming an over-limit standalone value-log inventory

A relaxed, unclustered BSON database may have more value-log files than the
default 256-resource COW limit, including empty successors left by earlier
maintenance. A default restart can still succeed because recovery starts from
the durable inventory. Verify typed reads and the process exit after checked
shutdown. A successful restart alone gives no evidence that files were reclaimed.

For a compatible database on its original filesystem and inodes, stop all
gateway instances, preserve a recovery backup using an identity-aware procedure,
and open the directory exclusively for maintenance. Use the Go API for this
one-time resource override. The stock gateway CLI uses the ordinary limit.
The example uses 512 for a tested 257-file inventory. The count must cover the retained value-log resources,
including any leaf resources. Preserve the other standalone limits and the
original storage profile. This procedure assumes the ordinary standalone
`command_wal_relaxed` BSON format.

```go
import (
    "context"
    "errors"

    treedb "github.com/snissn/gomap/TreeDB"
    _ "github.com/snissn/gomap/TreeDB/collections" // Register collection WAL replay.
)

func reclaimValueLog(ctx context.Context, dir string) (stats treedb.ValueLogGCStats, err error) {
    opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
    opts.MemtableMode = "cow_btree"
    opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
    opts.COWMemtableLimits.MaxResources = 512
    opts.FreshSystemPagerLeaves = true
    opts.FreshRelaxedStandaloneWALStream = true

    db, err := treedb.Open(opts)
    if err != nil {
        return stats, err
    }
    defer func() { err = errors.Join(err, db.Close()) }()
    return db.ValueLogGC(ctx, treedb.ValueLogGCOptions{Mode: treedb.ValueLogGCModeStrict})
}
```

Check the strict GC result and Close error before restarting. Strict GC
checkpoints and uses the engine's reachability checks. Leave the files in place
for the engine to assess, including empty files. After Close, confirm that the
physical inventory is below the default limit. Start the ordinary gateway with
its original limits and verify typed reads and checked Close again. Keep the
store offline if an operation fails or the inventory remains over the limit.
This one-time operation reclaims unreachable segments. A stock writer can
create new successors during later maintenance.

## Transport policy

Plaintext is deliberately limited to loopback listeners. A standalone listener
on `0.0.0.0`, `::`, or another non-loopback address must use `-tls-cert-file`
and `-tls-key-file`, or explicitly select `-allow-insecure-remote`; the latter
prints a warning and is only appropriate for controlled development networks.
The gateway accepts TLS 1.2 or 1.3, performs each handshake before processing a
MongoDB message, and bounds it with `-tls-handshake-timeout` (10 seconds by
default). It never prints key material or raw certificates in startup status.
Library users can obtain the selected mode and certificate expiry with
`TransportStatus`, and handshake counts plus cumulative/max nanosecond timing
with `TransportMetrics`; neither exposes client identities or certificate/key
contents. The executable capability manifest identifies the supported policy;
each compatibility-differential artifact additionally records its effective
TreeDB listener mode (the bundled harness is `plaintext-loopback`).

```sh
GOWORK=off go run ./TreeDB/mongo_gateway/server.go \
  -addr 0.0.0.0:27017 -dir /var/lib/treedb-mongo \
  -tls-cert-file /etc/treedb/tls/server.pem \
  -tls-key-file /etc/treedb/tls/server-key.pem \
  -tls-min-version 1.2
```

Clients should use normal certificate validation, for example a URI with
`tls=true` plus their trusted CA configured in the driver. Client certificate
verification is optional and uses `-tls-ca-file -require-client-cert`; it is a
transport check only, not MongoDB authentication or authorization.

## In-process connection ownership

`ServeConn` owns its cursor and authentication lifecycle. In-process callers
that dispatch a long-lived logical connection with `ServeOneWithOwner` or
`ServeOneWithOwnerBuffered` must call `ReleaseOwner(owner)` when it closes and
before reusing that owner value; this removes both retained cursors and the
connection-bound authenticated identity. Owner values must be nonzero;
`ReleaseOwner(0)` is a harmless no-op. `ReleaseOwner` is idempotent and safe to
call concurrently.

<!-- mongo-capability-summary:begin -->
## Executable capability summary

Manifest: `treedb.mongo-gateway.capability-manifest/v1/sha256:e41553ba164da80e0596bebb6dda52948fb552d590038141515ffb653f7a1be4`

| Surface | Status | Boundary |
|---|---|---|
| Standalone CRUD | supported subset | Explicit-ID CRUD plus bounded multi-update/delete and ordered or unordered insert/update/delete batches; a positive maxTimeMS shortens the shared five-second command deadline; per-document atomicity only, never a transaction. |
| Standalone write concern | supported subset | Absent/default and w:1 use the selected profile's ordinary acknowledgement boundary; j:true closes a real command-WAL or checkpoint sync boundary. Unacknowledged, replica, and interruptible-timeout semantics reject before mutation. |
| Aggregation, count, and distinct | supported subset | Bounded standalone subsets only. Positive maxTimeMS shortens the command context deadline on aggregate, count, and distinct and maps expiry to MaxTimeMSExpired (code 50). Resumable $changeStream pipelines stream insert/update/replace/delete/drop/dropDatabase/rename events from retained in-memory change history (with durable history opt-in) and fail with ChangeStreamHistoryLost (code 286) when resume history is no longer retained (including after the last watcher closes without durable change-stream history). Explain reports stable primary, secondary, compound_index_scan, bounded-scan, and adaptive_candidate_selection vocabulary for find, count, distinct, and aggregate pipelines whose planner prefix is match/sort/skip/limit; later match or sort stages reject rather than being misreported as find-plan work. Writes, routed reads, and unsupported verbosity reject. |
| Administrative diagnostics | supported subset | Standalone-only subset: serverStatus exposes standard numeric opcounters plus bounded gateway command metrics, connection/cursor counters, and a read-only command-WAL inventory when standalone-owned; top emits Mongo-shaped namespace total.time/count only. dbStats and collStats cap live documents at MaxFindScanDocuments; diagnostics separately caps total primary-source work (tombstones and merged-run/shadow work included) at twice that value. dbStats shares both budgets across its collections and, after exact exhaustion, admits only metadata-proven empty trailing collections. Physical/logical byte totals and unsupported fields are omitted rather than estimated. Routed cluster submitters implementing ClusterTwoPCMetricsProvider serve serverStatus including metrics.treedb.twoPC; other routed submitters and local-metadata diagnostics reject before local observation. |
| Logical sessions | supported subset | Driver-interoperability metadata only; no transaction or causal-session semantics. |
| Transport security | supported subset | Loopback plaintext remains available; non-loopback standalone listeners require TLS unless an explicit insecure override is selected. Password authentication refuses plaintext non-loopback listeners. TLS 1.2+ with bounded handshakes is supported. |
| Scalar indexes | supported subset | Standalone find/count/distinct and initial aggregate match/sort prefixes can select ordered BSON v2 indexes with one through four ascending or descending components for canonical equality prefixes, bounded $in fanout, and one range suffix. A compatible one-term sort streams index order (or its complete reverse); multi-term sorts use the bounded in-memory Mongo comparator before skip/limit because missing and null can occupy distinct physical BSON-v2 runs. All other shapes use their existing bounded scan path, while a supplied missing, malformed, incompatible, or unsupported hint rejects before data reads. Every planned scan is capped by MaxFindScanDocuments and direct scalar work is capped at 64 physical entries per allocated result slot; materialized BSON is capped by MaxCursorRetainedBytes. Explicit treedbValueType remains the legacy homogeneous single-field ascending path. Ordered BSON v2 compound and descending definitions reject multikey metadata before catalog mutation; sparse, partial, TTL, collation, and hidden options also reject before catalog mutation. |
| Authentication and authorization | supported subset | Standalone SCRAM-SHA-256 identities use versioned durable account incarnations plus read, readWrite, dbAdmin, userAdmin, and serverAdmin grants, spilling growing records to TreeDB's persistent ValueLog, with pre-execution command checks, filtered catalog visibility, incarnation-bound sessions and cursors, and last-admin safeguards. Drop/recreate revokes the prior incarnation while password rotation preserves it. Cluster/routed protected commands fail closed without authoritative resource binding; SCRAM-SHA-1 and external identity providers remain unavailable. |
| Transactions and retryable writes | not implemented | Transaction markers reject and commitTransaction is unavailable. |
| Replica set and sharding | not implemented | Standalone hello metadata does not advertise replica-set or sharded-server behavior. |
<!-- mongo-capability-summary:end -->

This summary and the factual table in `COMPATIBILITY.md` are generated from the
same versioned executable capability manifest. Regenerate both with:

```sh
GOWORK=off go test ./TreeDB/mongo_gateway \
  -run TestMongoCompatibilityMatrixDocumentationUpToDate \
  -update-mongo-capability-docs
```

The manifest identity is also exposed by `buildInfo` and emitted by benchmark
reports so stored compatibility evidence can be tied to the exact declared
surface.

## Standalone authorization policy

Enabling authentication also enables fail-closed per-command authorization.
The first verifier created in an empty catalog is the bootstrap
`serverAdmin`; subsequent users receive no privileges until durable grants are
assigned. A non-empty catalog with no usable administrator does not
auto-escalate a new verifier; trusted tooling reports that offline repair is
required. The built-in roles are deliberately bounded: `read` permits data
reads, `readWrite` adds mutations, `dbAdmin` owns collection/index metadata and
DDL, `userAdmin` owns user management within its scope, and `serverAdmin` owns
the full standalone server. Grants may be server-, database-, or
collection-scoped. A collection-scoped `userAdmin` may manage and observe only
identities whose non-empty current and requested grants stay inside that
collection; empty grant sets require database scope. A server-scoped
`userAdmin` may grant non-administrator server roles, but only `serverAdmin`
may grant `serverAdmin`. Every user mutation rechecks the actor and target's
current/requested grants while holding the same backend catalog lock.
Missing and protected out-of-scope `updateUser`/`dropUser` targets return the
same generic denial to every narrower `userAdmin`; only `serverAdmin`, which can
manage every valid current grant, receives explicit user-not-found results for
an unknown identity. Out-of-scope identities do not expose duplicate-user
results, and an orphan-verifier collision is visible only to `serverAdmin`.

Authorization runs before collection/index lookup, route resolution, cursor
creation, or mutation. Catalog lists are filtered, retained cursors are bound
to the durable account incarnation that created them, and grant revocation is
observed at the next command boundary. Dropping and recreating the same
`(authDB, username)` generates a new incarnation, revokes stale authenticated
connections, and prevents a new login from resuming an old cursor. Password
rotation preserves the incarnation, so already authenticated connections keep
their identity; verifier disable applies to subsequent authentication attempts.
The catalog rejects malformed
durable records on reopen and prevents disabling, demoting, or dropping the
last enabled server administrator. Routed/cluster protected commands reject
when the gateway lacks an authoritative resource binding.
User-management commands reject transaction markers, standalone `w:0`, and
OP_MSG `moreToCome` before durable mutation. Wire `createUser` publishes the
requested verifier and exact roles under one catalog lock and never invokes
trusted bootstrap escalation. A mixed `updateUser` rotates the verifier before
publishing roles: if the second durable write fails, the old credential is
invalid while the new credential retains the old grants. These multi-record
operations are fail-closed but not rollback-atomic. Growing versioned verifier
and grant records use TreeDB's persistent ValueLog with durable pointer
publication; it is independent of the redo WAL. A failed
or ambiguous grant publication invalidates the immutable authorization
snapshot so the next protected command reloads durable state or denies closed.
The version-2 verifier and grant payloads require a nonzero account incarnation;
legacy version-1 records fail closed and, in this pre-alpha format, require a
database rebuild or explicit offline repair rather than online migration.
`AuthorizationMetrics` reports only low-cardinality allowed/denied totals; it
does not expose secrets or query/document payloads.

## Explain contract

`queryPlanner` is selector-only and always reports `namespace`, `winningPlan`
(`stage`, optional `indexName`, `residualFilter`, and `inMemorySort` when
applicable), `usableIndexes`, `rejectedIndexes`, `scanBounds`, `sort`,
`maxScanDocuments`, and `cursorWork`. Scan bounds use field/operator/type,
cardinality, inclusivity, and fixed privacy-safe value fingerprints; literal
filter values and TreeDB storage addresses are never returned. `executionStats`
adds `nReturned`, gateway-owned `candidateDocumentsExamined`,
`candidateDocumentsMaterialized`, `cursorDocumentsMaterialized`, `scanCap`,
and `executionTimeMillis`. A capped execution returns the same planner plus
`truncated: true` and `rejectionReason: scan_cap_exceeded`; other fail-closed
execution errors retain the planner with `truncated: false` and a stable
rejection reason. These gateway-owned counters are not MongoDB
`totalDocsExamined` metrics and include bounded adaptive candidate work.
When `winningPlan.stage` is `adaptive_candidate_selection`, `candidatePlans`
is additionally present: each entry has gateway-owned `stage`, `indexName`,
and `field` values for an executable candidate probe. It is omitted for all
other planner stages.

## Differential compatibility fixtures

`cmd/mongo_gateway_compat_diff` compares a deliberately small set of declared
standalone shapes with a reference MongoDB. It is compatibility evidence for
those fixtures, not a full MongoDB conformance claim. Fixture files are
versioned canonical Extended JSON in
`cmd/mongo_gateway_compat_diff/fixtures`; the runner decodes them to BSON and
preserves BSON type and field order in emitted observations.

The explain fixture proves the cross-target wire invariant that a nested
`explain`/`find` command over the seeded collection is accepted and returns a
successful command envelope. It deliberately ignores `queryPlanner`: MongoDB's
planner document is implementation-specific and the gateway publishes its own
stable vocabulary, which is specified and tested by the gateway contract tests
rather than claimed as MongoDB planner parity.

The version-1 fixture contract is intentionally unauthenticated: it has one
shared seed/command flow and no per-target authentication bootstrap. Therefore
it does not claim differential evidence for SCRAM identities or authorization
policy. Adding an unauthenticated authorization fixture would be misleading,
while enabling authentication only on one target would turn setup differences
into false compatibility results. Authorization compatibility is instead
covered by the executable capability-matrix probe, official-driver tests, and
the role, mutation-boundary, list-filtering, cursor-ownership, persistence, and
cluster fail-closed package tests. A future authenticated differential contract
must bootstrap equivalent users and grants independently on both targets.

Every fixture capability ID is checked against the consumed executable manifest
before it runs: `supported` fixtures must map to a supported/support-subset
row, and `rejected` fixtures must map to a rejected/not-implemented row.
`--smoke` selects only fixture files explicitly marked `"smoke": true`; the
bundled full set also covers supported read, write, aggregate, distinct, and
metadata shapes. Post-command state enumerates every collection in the fixture
database in collection-name order, retaining each collection's natural document
order and deterministic collection/index metadata. It is a bounded mutation
witness, not a claim to snapshot every MongoDB catalog option or view attribute.
The runner never sorts
documents to make a disagreement disappear.

`ignore_fields` applies only to command/cursor replies, while
`ignore_state_fields` applies only to supported-case state comparison; neither
is applied to the exact pre/post state proof required for a rejected fixture.
`normalize_fields` replaces only a declared nondeterministic
value (such as an ObjectID or BSON timestamp) while retaining its BSON type and
path. `normalize_response_envelope_order` is a separate, explicit opt-in for
top-level command-reply envelope keys such as `ok` and `n`.
`normalize_cursor_envelope_order` is a separate opt-in for cursor transport
keys (`id`, `ns`, `firstBatch`/`nextBatch`), while the initial raw reply and
every raw `getMore` reply remain attributable. Nested BSON and cursor-document
order remains significant. `normalize_cursor_namespace` normalizes only the
database prefix of `cursor.ns`, retaining its collection or `$cmd` suffix.
Rejected fixtures require an exact TreeDB error code, a successful reference
command, and unchanged bounded captured state: collections, natural documents,
and index specifications.

Ordinary package tests do not require Docker or a reference server. To run the
local smoke suite, use the wrapper, which starts the pinned `mongo:7.0.14`
image and writes `result.json`, `result.md`, and `result.tsv`:

```sh
scripts/mongo_gateway_compat_diff.sh --smoke --out /tmp/mongo-gateway-compat-diff
```

Omit `--smoke` to run the full diagnostic fixture set. Full mode exits 1 for a
compatibility mismatch and intentionally retains the differing BSON path, type,
and value in the artifacts; it may expose known gateway gaps. This is evidence,
not a claim that every declared shape is already identical to MongoDB.

For an externally managed reference, provide its URI explicitly:

```sh
GOWORK=off go build -o /tmp/mongo_gateway_compat_diff ./cmd/mongo_gateway_compat_diff
/tmp/mongo_gateway_compat_diff \
  -reference-uri 'mongodb://127.0.0.1:27017/?directConnection=true' \
  -out /tmp/mongo-gateway-compat-diff
```

Artifacts include `result.json`, concise `result.md`/`result.tsv`, the
capability-manifest identity, pinned reference image,
observed reference `buildInfo` version/git identity, normalized TreeDB and
reference responses/state, and per-fixture duration. Fixture-scoped reply
`ignore_fields` and state `ignore_state_fields` are omitted from their
respective normalized artifacts. Error messages remain visible for diagnosis, but
equality compares error code and labels so permitted implementation wording
does not hide semantic differences. A missing reference exits with status 3
and a `reference-unavailable` artifact state, distinct from a compatibility
mismatch (status 1).

Cluster submitter mode does not turn this gateway into a sharded Mongo server.
For token/ring placement, exact `_id` equality finds are mapped to one catalog
token but fail closed before local observation because the gateway does not yet
have a production owner-proof/collection-store identity binding. Nativewire's
public token/ring read path is disabled for the same reason. Non-shard-key and
secondary-index reads remain non-scatter route rejections. All token/ring
mutations fail closed until authoritative collection and index metadata is
bound to the exact owner route proof; a gateway-local indexless copy is not
authoritative for a remote owner. Routed `listCollections`, `listDatabases`,
and `listIndexes` also fail closed instead of returning gateway-local metadata.
Collection-placement mutations remain supported. See
[`COMPATIBILITY.md`](COMPATIBILITY.md#cluster-tokenring-read-and-index-policy)
for the exact policy, counters, and internal-scaffold limitation.

The separate opt-in public latency/resource diagnostic uses a held collection
read, preallocated latency slots and sampled heap/RSS/file/debt counters. Run
each cell in a fresh process; failed/incomplete results remain failures with
null quantiles. See the [public harness instructions](../../cmd/mongo_gateway_bench/README.md) for commands and
measurement boundaries. `StandaloneServer.Stats` exposes its owning TreeDB's
COW and maintenance diagnostics with existing lifecycle admission.
