# Mongo Gateway Compatibility Matrix

Status: current compatibility inventory and gap harness for issue #1493,
including MongoDB desktop-client metadata and DDL gaps from issue #1473.

TreeDB's Mongo gateway is a deliberately small MongoDB-compatible subset. It is
intended to let common MongoDB drivers exercise TreeDB collection workloads and
to make TreeDB-vs-MongoDB benchmarks comparable. It is not a claim of full
MongoDB server compatibility.

## Harness

The executable matrix is:

```sh
GOWORK=off go test ./TreeDB/mongo_gateway -run TestMongoCompatibilityMatrix -count=1
```

That test seeds a BSON-backed gateway collection and probes representative
supported and rejected paths. Broader protocol coverage lives in the existing
server and official-driver tests:

```sh
GOWORK=off go test ./TreeDB/mongo_gateway -run 'TestServer(OfficialGoDriver|Find|Index|Update|Insert|Cursor)|TestMongoCompatibilityMatrix' -count=1
```

The matrix is a gap finder, not a conformance certification. A row marked
`supported subset` means the named shape works, but MongoDB's full semantics for
that command or operator are intentionally out of scope.

## Test-Backed Matrix

This table is generated from the versioned capability manifest in
`capability_manifest.go`. Do not edit the generated block by hand; update the
manifest and its executable probe, then regenerate all factual capability docs
with:

```sh
GOWORK=off go test ./TreeDB/mongo_gateway \
  -run TestMongoCompatibilityMatrixDocumentationUpToDate \
  -update-mongo-capability-docs
```

`TestMongoCompatibilityMatrixDocumentationUpToDate` fails if this table or the
gateway README summary drifts from the manifest. `TestMongoCompatibilityMatrix`
fails if any capability ID is duplicated, lacks an executable probe, or has
an extra probe outside the manifest.

The BSON/storage matrix below is likewise generated from canonical rows in
`capability_manifest.go`; it separates native ordered-BSON scalar support from
bridge-only regex/code limitations.

<!-- mongo-compatibility-matrix:begin -->
| Category | Feature | Status | Capability ID |
|---|---|---|---|
| wire | hello command | supported | `wire.hello-command` |
| wire | OP_COMPRESSED (zstd, snappy, zlib) | supported subset | `wire.op-compressed` |
| wire | ping command | supported | `wire.ping-command` |
| wire | connectionStatus command (#1473) | supported subset | `wire.connectionstatus-command` |
| wire | hostInfo command (#1473) | supported subset | `wire.hostinfo-command` |
| wire | buildInfo command (#1473) | supported subset | `wire.buildinfo-command` |
| crud | insert explicit _id | supported | `crud.insert-explicit-id` |
| crud | find by _id equality | supported | `crud.find-by-id-equality` |
| query | indexed equality and range predicates | supported subset | `query.indexed-equality-and-range-predicates` |
| query | $in on indexed scalar fields | supported subset | `query.in-on-indexed-scalar-fields` |
| query | bounded BSON v2 compound and descending index planning | supported subset | `query.compound-descending-bson-v2-planner` |
| query | top-level $or expressions | supported subset | `query.top-level-or-expressions` |
| query | projection, sort, skip, and limit | supported subset | `query.projection-sort-skip-and-limit` |
| query | bounded $ne/$nin/$exists, field $not, and top-level $nor | supported subset | `query.negative-existence-and-top-level-nor` |
| query | bounded $regex, $elemMatch, $size, $type, $all, and $mod predicates | supported subset | `query.tier2-regex-array-and-type-predicates` |
| cursor | getMore and killCursors | supported | `cursor.getmore-and-killcursors` |
| read concern | local/available readConcern maps to local_stale | supported subset | `read-concern.local-available-readconcern-maps-to-local-stale` |
| read concern gap | majority, linearizable, and snapshot readConcern | rejected | `read-concern-gap.majority-linearizable-and-snapshot-readconcern` |
| write concern | standalone absent/default, w:1, and journal acknowledgement (#4060) | supported subset | `write-concern.standalone-w1-and-journal` |
| write concern gap | standalone w:0, replica acknowledgement, and positive wtimeout | rejected | `write-concern-gap.unacknowledged-replica-and-timeout` |
| crud | updateOne $set by _id | supported subset | `crud.updateone-set-by-id` |
| crud | delete by _id | supported subset | `crud.delete-by-id` |
| metadata | listCollections | supported subset | `metadata.listcollections` |
| metadata | listDatabases | supported subset | `metadata.listdatabases` |
| metadata | create collection | supported subset | `metadata.create-collection` |
| metadata | drop and dropDatabase | supported subset | `metadata.drop-and-dropdatabase` |
| metadata | renameCollection admin command | supported subset | `metadata.renamecollection` |
| session | logical session handshake and endSessions | supported subset | `session.logical-session-handshake-and-endsessions` |
| session | startSession, refreshSessions, and listCommands | supported subset | `session.startsession-refreshsessions-and-listcommands` |
| metadata | createIndexes, listIndexes, and dropIndexes (ordered BSON scalar v2: one to four components, asc/desc) | supported subset | `metadata.createindexes-listindexes-and-dropindexes` |
| document | native BSON storage mode | supported subset | `document.native-bson-storage-mode` |
| query | bounded document-only dotted projection and sort | supported subset | `query.bounded-document-only-dotted-projection-and-sort` |
| update subset | natural-order arbitrary-filter update, delete, and findAndModify | supported subset | `update-subset.natural-order-arbitrary-filter-update-delete-and-findandmodify` |
| update | exact _id upsert | supported subset | `update.exact-id-upsert` |
| crud | bounded multi insert, update, and delete with ordered or unordered indexed batch errors | supported subset | `crud.bounded-multi-write-and-batch-ordering` |
| update | $inc | supported subset | `update.inc` |
| update | $unset | supported subset | `update.unset` |
| update | nested $set/$unset/$inc and bounded array modifiers (no numeric array-index paths) | supported subset | `update.nested-set-unset-inc-and-bounded-array-modifiers-no-numeric-array-index-paths` |
| update | positional $ and $[] array updates for $set/$inc/$unset | supported subset | `update.positional-array-operators` |
| update | ReplaceOne by exact _id | supported subset | `update.replaceone-by-exact-id` |
| index | BSON v2 index without treedbValueType | supported subset | `index.bson-ordered-v2-without-treedbvaluetype` |
| read command | aggregate match/project/sort/skip/limit/count | supported subset | `read-command.aggregate-match-project-sort-skip-limit-count` |
| read command | server-side aggregate ($group, $unwind, computed $addFields/$project, same-DB $lookup, $vectorSearch, $search, explain treedbQueryRoute) | supported subset | `read-command.aggregate-server-side-query-ir` |
| read command | $changeStream resumable change streams | supported subset | `read-command.changestream-resumable` |
| diagnostics | bounded standalone serverStatus | supported subset | `diagnostics.serverstatus` |
| diagnostics | namespace-scoped top command counters | supported subset | `diagnostics.top` |
| diagnostics | bounded standalone dbStats and collStats | supported subset | `diagnostics.dbstats-and-collstats` |
| read command | count filter/skip/limit | supported subset | `read-command.count-filter-skip-limit` |
| read command | distinct top-level field with filter | supported subset | `read-command.distinct-top-level-field-with-filter` |
| read command | explain queryPlanner and executionStats for bounded standalone read plans | supported subset | `read-command.explain-bounded-read-plans` |
| read command | maxTimeMS on aggregate/count/distinct | supported subset | `read-command.maxtimems-on-aggregate-count-distinct` |
| update subset | findAndModify exact _id no-match | supported subset | `update-subset.findandmodify-exact-id-no-match` |
| transaction gap | transactions and retryable writes | not implemented | `transaction-gap.transactions-and-retryable-writes` |
| security | SCRAM-SHA-256 authentication | supported subset | `security.authentication-scram-sha-256` |
| security | durable built-in role authorization (#4059) | supported subset | `security.authorization-built-in-roles` |
| security | TLS transport and safe remote listen (#4057) | supported subset | `security.transport-tls-and-safe-remote-listen` |
| cluster gap | replica-set and sharding advertisement | not implemented | `cluster-gap.replica-set-and-sharding-advertisement` |
<!-- mongo-compatibility-matrix:end -->

For a naive TreeDB-vs-MongoDB throughput smoke that connects to both targets and
fails on unsupported gateway operations:

```sh
scripts/mongo_gateway_compat_smoke.sh
```

The smoke wrapper defaults to a small BSON-backed driver workload and writes the
usual compare bundle with `report.md`, `summary.tsv`, `matrix.tsv`, and raw JSON
phase output. Use an already-running MongoDB instead of Docker with:

```sh
MONGO_MODE=external MONGO_URI=mongodb://127.0.0.1:27017 scripts/mongo_gateway_compat_smoke.sh
```

The underlying `mongo_gateway_compare.sh` harness is the larger benchmark path;
the smoke script is only the sprint-friendly supported/unsupported and naive
throughput check.

## Status Keys

| Status | Meaning |
|---|---|
| `supported` | Covered by the gateway and exercised by tests. |
| `supported subset` | Covered for the listed narrow shape; broader MongoDB semantics remain gaps. |
| `rejected` | Explicitly rejected to avoid silent semantic drift. |
| `not implemented` | Command/operator is not handled by the gateway. |
| `benchmark-only` | Available in benchmark helpers, not part of the Mongo compatibility surface. |

## Cluster Token/Ring Read And Index Policy

The standalone compatibility rows below do not imply sharded Mongo behavior.
When a cluster route provider reports `token` or `ring` placement, the current
policy is deliberately narrower:

- an exact single-predicate `_id` equality `find` is encoded with the same
  primary-key bytes and `DocumentIDTokenV1` function as nativewire, and the
  catalog is allowed to resolve exactly one owner;
- the Mongo gateway then returns a stable `NotWritablePrimary` route rejection
  before opening or reading the local collection, because it does not yet wire
  that owner target to a structurally bound owner Raft proof and collection
  store;
- non-`_id` filters, secondary-index equality/range reads, `_id` `$in`, scans,
  and other possible scatter shapes remain query-route rejections. There is no
  default scatter or global result coordination;
- all token/ring document mutations fail before cluster submission until
  authoritative collection and index metadata is structurally bound to the
  exact owner route proof. Gateway-local collection metadata is not
  authoritative for a remote owner, including when it reports no indexes;
- `listCollections`, `listDatabases`, and `listIndexes` fail closed in routed
  cluster mode instead of returning gateway-local metadata; and
- `createIndexes` and `dropIndexes` remain local-mutation rejections in cluster
  mode. No sharded secondary-index DDL or global unique-index claim is made.

Nativewire recognizes one `get_many` document ID and resolves its catalog owner,
but its public token/ring read path also fails closed before invoking a
coordinator or observing local collection state. It records:

```text
treedb.native_wire.cluster_read_route.requests_total
treedb.native_wire.cluster_read_route.errors_total
treedb.native_wire.cluster_read_route.unsupported_total
treedb.native_wire.cluster_read_route.owner_store_unbound_total
```

The static in-process `GroupRoutedReadIndexCoordinator` is internal downstream
scaffolding. It validates owner selection and read-index-before-apply ordering,
but has no structural binding to the serving `CollectionManager`, so it does
not enable public reads. Its synthetic benchmark is not an enabled read-path,
storage, network, quorum, or production horizontal-scale measurement; no
enabled-path latency claim is made.

## Command And Wire Matrix

| Area | Surface | Status | Harness / evidence | Current gap |
|---|---|---|---|---|
| Wire | `OP_QUERY` `isMaster` / legacy handshake | `supported subset` | `TestServerHandlesQueryHello`, official-driver tests | Handshake fields are minimal. |
| Wire | `OP_MSG` body command | `supported` | `TestServerHandlesMsgPing`, `TestMongoCompatibilityMatrix` | Exhaustive wire flag coverage is not a goal. |
| Wire | `OP_MSG` document sequence for inserts | `supported` | `TestServerInsertAndFindByID` | Document sequences are only accepted where the command supports them. |
| Wire | `OP_COMPRESSED` | `supported subset` | `TestMongoCompatibilityMatrix`, wire compression tests | Supports zstd, snappy, and zlib wire compression negotiation. |
| Command | `hello` / `isMaster` | `supported subset` | `TestMongoCompatibilityMatrix`, official-driver tests | Minimal server metadata only. |
| Command | `connectionStatus` | `supported subset` | `TestMongoCompatibilityMatrix`, `TestSCRAMSHA256EstablishesConnectionIdentityAndGatesCommands`, authorization tests | Returns the authenticated connection identity plus its effective built-in roles and safe privilege/resource projections; unauthenticated calls return an empty `authInfo` projection. |
| Command | `hostInfo` | `supported subset` | `TestMongoCompatibilityMatrix`, `TestServerHandlesHostInfo` | Returns minimal local runtime and OS metadata only. |
| Command | `buildInfo` | `supported subset` | `TestMongoCompatibilityMatrix`, `TestServerHandlesBuildInfo` | Returns minimal MongoDB-compatible gateway version/build metadata only. |
| Command | `ping` | `supported` | `TestMongoCompatibilityMatrix` | None for MVP. |
| Command | `insert` / `insertMany` helper path | `supported subset` | `TestMongoCompatibilityMatrix`, `TestServerOfficialGoDriverBasicCRUD`, `TestStandaloneServerOfficialGoDriverWriteConcernW1AndJournaled` | Standalone absent/default, `{w: 1}`, `j: false`, and `wtimeout: 0` use the configured profile's ordinary acknowledgement boundary. `j: true` closes the explicit TreeDB sync boundary described below. Cluster submitter mode remains authoritative: absent/default and `{w: 1}` request visible ack, `{w: "majority"}` requests Raft-committed proof, and unsupported options reject before submit. |
| Command | `find` | `supported subset` | `TestMongoCompatibilityMatrix`, find planner tests | Query language is intentionally limited. |
| Command | `getMore` / `killCursors` | `supported subset` | `TestMongoCompatibilityMatrix`, cursor tests | Server cursor state is in-memory only. |
| Command option | `readConcern` on `find`, `aggregate`, `count`, `distinct`, `getMore`, `listCollections`, `listDatabases`, and `listIndexes` | `supported subset` / `rejected` | `TestMongoReadConcernAcceptsLocalStaleReadSurfaces`, `TestMongoReadConcernRejectsStrongLevelsBeforeServingData`, `TestMongoAggregateCountDistinctRejectUnsupportedSurface`, `TestMongoCompatibilityMatrix` | Absent/empty, `{level: "local"}`, and `{level: "available"}` are accepted and map to local_stale reads. `majority`, `linearizable`, `snapshot`, cluster-time fields, unknown options, malformed documents, bad `level` types, and duplicate `level` are rejected before serving data. |
| Command | `update` / `updateOne` helper path | `supported subset` | `TestMongoCompatibilityMatrix`, update tests, `TestMongoFirstWriteConcurrentUpdateUpserts`, `TestMongoFirstWriteLateExistingMutationsWait`, `TestMongoFirstWriteUnrelatedColdMutationsDoNotWait`, `TestMongoFirstWriteStalePendingNamespaceDoesNotWait` | Exact `_id` retains its direct path. Supported non-`_id` filters select the first natural-order match within the scan cap and recheck at mutation; non-`_id` upsert fails closed. Competing in-process first-write upserts serialize collection creation and its first mutation after an initial miss; unrelated namespaces do not share the mutation gate, and existing-collection duplicate handling is unchanged. |
| Command | `delete` / `deleteOne` helper path | `supported subset` | `TestMongoCompatibilityMatrix`, CRUD tests | Exact `_id` accepts legacy limit `0` or `1`; supported non-`_id` filters require `limit: 1`, select natural order, and recheck before deletion. |
| Command | `listCollections` | `supported subset` standalone; `rejected` in routed cluster mode | `TestMongoCompatibilityMatrix`, metadata tests, `TestMongoRoutedMetadataReadsFailClosedBeforeLocalCatalogObservation` | Minimal filtering and response fields; routed mode has no authoritative catalog binding. |
| Command | `create` | `supported subset` | `TestMongoCompatibilityMatrix`, `TestServerCreateCollectionCommand` | Creates a plain TreeDB collection catalog entry; existing collections are treated as idempotent no-op success with a response note instead of MongoDB `NamespaceExists`; capped collections and other MongoDB collection options are rejected. |
| Command | `createIndexes` | `supported subset` | `TestMongoCompatibilityMatrix`, metadata tests, compound planner tests | Ordered BSON scalar v2 accepts one through four ascending/descending key components without `treedbValueType`; the explicit `treedbValueType` path remains single-field ascending. Standalone `find` can select compatible BSON-v2 definitions; routed mode rejects before local observation. |
| Command | `listIndexes` | `supported subset` standalone; `rejected` in routed cluster mode | `TestMongoCompatibilityMatrix`, metadata tests, `TestMongoRoutedMetadataReadsFailClosedBeforeLocalCatalogObservation` | Emits TreeDB-specific `treedbValueType` only when local metadata is authoritative. |
| Command | `dropIndexes` | `supported subset` | `TestMongoCompatibilityMatrix`, metadata tests | No broad collection/database DDL surface. |
| Command | `aggregate` | `supported subset` standalone; `rejected` in cluster mode | `TestMongoCompatibilityMatrix`, `TestMongoReadCommandsAggregateCountDistinct`, `TestStandaloneServerOfficialGoDriverAggregateCountDistinct`, `TestMongoChangeStream_*` | Ordered initial `$match` plus a compatible top-level compound `$sort`, top-level inclusion/exclusion `$project`, `$skip`, `$limit`, and `$count` stages, plus server-side Query IR stages (`$group`, `$unwind`, computed `$addFields`/`$project`, same-DB `$lookup`, `$vectorSearch`, `$search`) and resumable `$changeStream` pipelines are supported standalone with bounded materialization and normal cursors. Positive `maxTimeMS` shortens the command context deadline and maps expiry to `MaxTimeMSExpired` (code 50). Write/output stages and other unsupported options fail closed. |
| Command | `serverStatus` | `supported subset` standalone; `rejected` routed | diagnostics direct-wire/official-driver tests | Numeric `opcounters`, bounded `metrics.treedb.commands`, connections/cursors, and standalone command-WAL inventory only; unavailable fields are omitted. |
| Command | `top` | `supported subset` standalone; `rejected` routed | diagnostics direct-wire/official-driver tests | Mongo-shaped namespace `total.time` (microseconds) and `total.count` only. |
| Command | `dbStats`, `collStats` | `supported subset` standalone; `rejected` routed | diagnostics direct-wire/official-driver tests | Exact catalog/document/index counts only within MaxFindScanDocuments; dbStats shares one request budget across collections. Byte/storage totals are omitted. |
| Command | `count`, `countDocuments`, `estimatedDocumentCount` | `supported subset` standalone; `rejected` in cluster mode | `TestMongoCompatibilityMatrix`, `TestStandaloneServerOfficialGoDriverAggregateCountDistinct` | `count` supports the shared filter subset, non-negative skip/limit, and positive `maxTimeMS` deadline shortening (`MaxTimeMSExpired` code 50); `CountDocuments` uses the bounded aggregate count shape; `EstimatedDocumentCount` uses the proper count command. Unsupported options fail closed. |
| Command | `distinct` | `supported subset` standalone; `rejected` in cluster mode | `TestMongoCompatibilityMatrix`, `TestMongoDistinctTopLevelArrayNumericEqualityAndOrder` | Top-level fields, optional shared filters, positive `maxTimeMS` deadline shortening (`MaxTimeMSExpired` code 50), scalar/array flattening, missing/null handling, stable BSON numeric equality, and first-seen ordering are supported within document/value and Decimal128 work bounds. Dotted fields and other unsupported options fail closed. |
| Command | `findAndModify` | `supported subset` | `TestFindAndModifyReturnsAtomicBeforeAndAfterImages`, `TestFindAndModifyInsertConflictAppliesToExistingDocument`, `TestMongoFirstWriteConcurrentFindAndModifyUpserts`, `TestStandaloneServerOfficialDriverConcurrentFirstWriteFindAndModifyUpserts`, `TestStandaloneServerOfficialGoDriverFilterWrites`, `TestMongoNegativePredicatesShareReadAndFilterWriteConsumers`, `TestMongoCompatibilityMatrix` | Exact `_id` retains its direct path; supported non-`_id` filters select natural order and recheck at mutation. Replacement and the shared dotted `$set`/`$unset`/`$inc`, `$setOnInsert`, bounded `$push`, and bounded `$addToSet` modifier subset are available; pre-image by default, `new:true` post-image, optional document-only dotted `fields`, and exact-`_id` upsert. `$setOnInsert` applies only to insertion. Competing in-process first-write upserts serialize collection creation and its first mutation after an initial miss. A same-`_id` upsert losing the initial insert retries as an update only for `ErrDocumentExists`, returning `updatedExisting: true` without `upserted`; other duplicate conflicts fail. Cluster/routed, remove, sort, positional/array-filter paths, and transaction/retry markers are rejected. |
| Command | `drop`, `dropDatabase`, `renameCollection` | `supported subset` standalone; `rejected` in cluster mode | `TestDropAndDropDatabaseCommands`, `TestDropAndDropDatabaseWriteConcern`, `TestRenameCollectionCommand`, `TestMongoCompatibilityMatrix` | `drop` and `dropDatabase` remove collections and evict cached handles/cursors with writeConcern support. `renameCollection` runs against `$db: "admin"`, supports same-DB and cross-DB namespace renames with optional `dropTarget`, preserves secondary/text indexes, evicts cached handles/cursors, and rejects typed-column/vector collections with `CommandNotSupported` (code 115). |
| Command | logical sessions / `endSessions` | `supported subset` | `TestMongoCompatibilityMatrix`, `TestServerOfficialGoDriverLogicalSession` | Advertises `logicalSessionTimeoutMinutes` and accepts `endSessions`; session IDs are accepted for driver compatibility only. |
| Command | transactions / retryable writes | `supported subset` standalone; `rejected` in cluster mode | `TestMongoTxn_*`, `TestMongoGatewayTransaction_*`, `TestWaveDPhasesEndToEnd` | Standalone COW MVCC multi-document/multi-collection transactions (`startTransaction`, `autocommit: false`, `commitTransaction`, `abortTransaction`, `endSessions` abort cleanup) and `lsid`/`txnNumber` retryable write deduplication/replay are supported. Cluster/routed transactions, overlay-root transactions, legacy `template-v1` transactions, and DDL inside transactions fail closed. |
| Command | cluster-mode `hello` primary advertisement | `supported subset` | `TestClusterHelloReflectsAdmissionWritablePrimary` | Uses cluster admission status to avoid advertising writable primary on followers or unavailable admission. |
| Command | SCRAM-SHA-256 authentication / built-in authorization | `supported subset` | `TestSCRAMSHA256EstablishesConnectionIdentityAndGatesCommands`, `TestAuthorizationEverySupportedCommandHasExplicitPrivilege`, `TestAuthorizationDropRecreateRevokesStaleConnectionAndCursor`, role/cursor/admin/reopen tests, official-driver SCRAM and authorization tests | Versioned scoped `read`, `readWrite`, `dbAdmin`, `userAdmin`, and `serverAdmin` grants authorize supported standalone commands before protected observation or mutation. Durable account incarnations bind sessions and cursors: drop/recreate revokes the prior identity while password rotation preserves it. Version-2 verifier/grant payloads require a nonzero incarnation; legacy version-1 state fails closed and requires a pre-alpha rebuild or offline repair. Growing records use TreeDB's persistent ValueLog with durable pointer publication. Lists are scope-filtered, user mutations recheck actor and target grants under the catalog lock, the last usable server administrator is protected, unusable non-empty catalogs require offline repair, and unbound routed access fails closed. Multi-record create/update operations use fail-closed partial-success ordering rather than rollback atomicity. No external identity mapping or distributed role catalog is claimed. |

## Desktop Client Check

On 2026-08-01, MongoDB Compass 1.49.12 on macOS 26.2 was tested against the
gateway at commit `03e7a26e56100964f14f603f0248a1a6ccc50a68`, using
`mongodb://127.0.0.1:27130/?directConnection=true`. Compass refreshed the
database tree, listed the database, opened `compass_e2e.docs`, and rendered
three BSON documents.

This certifies only the tested connection-and-browse flow, not full Compass or
MongoDB compatibility. The optional Compass Performance view remains
non-blocking for basic connection and browsing: `top`, `serverStatus`,
`dbStats`, and `collStats` now provide the bounded standalone subsets described
below; its `currentOp` aggregate pipeline still uses an unsupported stage.

## Query Matrix

| Surface | Status | Harness / evidence | Current gap |
|---|---|---|---|
| `_id` equality | `supported` standalone; `rejected` for cluster token/ring | `TestMongoCompatibilityMatrix`, `TestClusterRoutePreflightMongoShardKeyFindMapsTokenThenFailsClosed` | Cluster mode resolves the single token but has no structural owner-proof/collection-store identity binding, so it does not serve local data. |
| `_id` `$in` | `supported subset` | find planner tests | No full query planner cost model. |
| Indexed scalar equality | `supported subset` | `TestMongoCompatibilityMatrix` | Requires single-field TreeDB secondary index. |
| Indexed scalar `$in` | `supported subset` | `TestMongoCompatibilityMatrix` | Null/missing has special scan behavior. |
| Indexed scalar ranges `$gt`, `$gte`, `$lt`, `$lte` | `supported subset` | `TestMongoCompatibilityMatrix` | Range behavior is typed by `treedbValueType`. |
| Top-level `$and` | `supported subset` | `TestMongoCompatibilityMatrix` | Planner flattens supported subexpressions only. |
| Top-level `$or` | `supported subset` | `TestMongoCompatibilityMatrix`, direct-wire and official-driver `$or` tests | One or more document branches using equality, range, `$in`, and `$and`; sibling predicates are ANDed. `$or` uses the bounded scan fallback; no index union. |
| `$ne`, `$nin`, `$exists` | `supported subset` | `TestMongoNegativeAndExistsPredicatesRespectMissingNullAndDottedValues`, `TestMongoNegativeQueryWorkCapsRejectBeforeCursorOrMutation` | Negative/existence predicates remain residual. `$ne:null` requires a non-null existing value; other `$ne` and `$nin` include missing. `$nin` choices and boolean branch/predicate work have explicit caps. |
| `$nor`, field `$not` | `supported subset` | `TestMongoTopLevelNorCombinesWithSiblingPredicates`, `TestMongoNegativeAndExistsPredicatesRespectMissingNullAndDottedValues`, `TestMongoNegativePredicateRejectsNestedAndDuplicateOperators` | Top-level `$nor` and single-inner-predicate field `$not` are bounded and residual. Nested `$not`, array traversal, malformed paths, duplicate operators, and over-cap boolean work reject before observation or mutation. |
| Tier 2 query predicates (`$regex`/`$options`, BSON `TypeRegex`, `$elemMatch`, `$size`, `$type`, `$all`, `$mod`) | `supported subset` | `TestTier2RegexSemanticsAndIndexPushdown`, `TestTier2ElemMatchSizeTypeAllMod`, `TestTier2SharedConsumersAndCursorGetMore`, `TestTier2OfficialGoDriverEndToEnd`, `TestMongoCompatibilityMatrixTier2Predicates` | RE2 `$regex` supports `i`/`m`/`s` options with a bounded sharded compiled cache and anchored case-sensitive literal prefix pushdown (`^literal...`) onto secondary indexes. `$elemMatch` enforces bounded depth and global predicate budgets. Unsupported regex flags/PCRE constructs, invalid `$type`/`$size`/`$mod`/`$all` operands fail closed with `BadValue`. Shared across `find`, `count`, `distinct`, `aggregate` `$match`, `updateMany`/`deleteMany`, and `findAndModify`. |
| Text/geospatial predicates | `not implemented` | Unsupported operators reject or command is absent | Out of MVP scope. |
| Dotted predicates into nested documents | `supported subset` | dotted predicate and array-boundary tests | Negative/existence paths, projection, and sort traverse nested documents only; array traversal rejects. No multikey query or index compatibility claim. |
| BSON document/array equality | `supported subset` | `TestRawValuesEqualHandlesDeepNestedBSON`, `TestRawValuesEqualHandlesWideBSON`, `TestDocumentMatchesPlanBoundsDecimal128EqualityWork`, `TestServerQueryAndFilterWriteRejectOverBudgetDecimal128Equality` | Query `$eq`/`$in` equality shares a per-candidate budget of 1,024 potential finite Decimal128 normalizations across predicates and `$or` branches; an over-budget candidate returns `BadValue`. Byte-identical numeric encodings use the exact-value fast path. |
| Projection include/exclude fields | `supported subset` | `TestMongoCompatibilityMatrix`, `TestMongoDottedProjectionRebuildsParentsAndFailsClosedOnArrays` | Cannot mix include/exclude except `_id`; dotted inclusion reconstructs requested document parents and nested `_id` remains ordinary. Dotted array traversal and malformed/over-depth paths reject. |
| Document-field sort | `supported subset` | `TestMongoCompatibilityMatrix`, `TestMongoDottedSortIsStableAndReportsBoundedMaterialization`, compound planner tests | One or more top-level or document-only dotted terms are accepted. A compatible one-term BSON-v2 compound index order (or its complete reverse) streams with stable `_id` ties. Multi-term and all other supported sorts use bounded in-memory Mongo sorting before pagination, because missing/null values can occupy distinct physical index runs. Dotted array traversal rejects. |
| `skip`, `limit`, `batchSize`, `singleBatch` | `supported subset` | cursor and find planner tests | Behavior is bounded by gateway scan/message limits. |
| Aggregate pipeline | `supported subset` | `TestMongoReadCommandsAggregateCountDistinct`, Query IR & `$changeStream` tests, official-driver tests | Bounded standalone stages: `$match`, `$project`, `$sort`, `$skip`, `$limit`, `$count`, `$group`, `$unwind`, computed `$addFields`/`$project`, same-DB `$lookup`, `$vectorSearch`, `$search`, and resumable `$changeStream`, with positive `maxTimeMS` support; no write/output stages. |
| Count / distinct | `supported subset` | `TestMongoAggregateCountDistinctEnforceScanBounds`, official-driver tests | Both use bounded reads; estimated count is exact rather than metadata-fast, and distinct is top-level only. |
| Collation | `not implemented` | Not parsed | String comparison is binary/default TreeDB behavior. |

## Update And Delete Matrix

| Surface | Status | Harness / evidence | Current gap |
|---|---|---|---|
| Single-document `updateOne` / `ReplaceOne` | `supported subset` | `TestMongoFilterWritesSelectOneAcrossUpdateDeleteAndFindAndModify`, `TestMongoFilterWritesScanCapFailsWithoutMutation`, `TestMongoFilterUpdateSupportedLogicalFilters`, and driver update tests | Standalone only. Exact `_id` retains its direct fast path; equality, range, `$in`, `$and`, and top-level `$or` select the first natural-order match within the scan cap and recheck before mutation. |
| Ordered/unordered insert, update, and delete command batches | `supported subset` | `TestMongoInsertBatchOrderedAndUnorderedStableIndices`, `TestMongoMultiWriteOrderedAndUnorderedStableIndices`, official-driver bounded multi-write test | Commands preparse every item; structural/unsupported items reject before mutation. Runtime item failures return `ok:1` with stable `writeErrors` indices. Ordered stops at the first error; unordered continues within the shared command budget. Per-document atomicity only; no transaction. |
| `multi: true` update and `limit: 0` delete | `supported subset` | `TestMongoMultiWriteUpdateManyDeleteManyAndParseBeforeExecute`, `TestMongoFilterUpdateManyRechecksPredicateAfterDeterministicDrift`, `TestMongoMultiWriteMaxTimeMSBoundsCommandDeadline` | Natural-order selection is bounded command-wide by examined documents, retained targets, error entries, and a five-second deadline; a positive `maxTimeMS` can only shorten that deadline. Each retained target is predicate-rechecked immediately before its atomic mutation. Native BSON insert batches are one non-interruptible checked granule. Pipelines, collation, hints, positional/array updates, transactions, retryable writes, and routed multi-document writes reject. |
| Exact-`_id` `upsert: true` | `supported subset` | `TestMongoCompatibilityMatrix`, direct-wire and driver upsert tests | Modifier and replacement upserts return `n: 1`, `nModified: 0`, and typed `upserted` entries; cluster/routed upserts are rejected. |
| Nested update modifiers | `supported subset` | `TestMongoMutationNestedOperators`, `TestMongoMutationSetOnInsertOnlyAppliesToInsertion`, `TestMongoMutationRejectsWideStoredBSONBeforeDecode`, `TestMongoMutationRejectsDeepCodeWithScopeBeforeDecode`, `TestMongoMutationSharesDecodeBudgetAcrossOperands`, `TestMongoMutationAddToSetRejectsExpensiveDecimal128ComparisonsBeforeMutation`, `TestMongoMutationAddToSetChargesNestedDecimal128LeavesBeforeMutation`, `TestMongoMutationAddToSetSharesDecimal128BudgetAcrossTargets`, `TestMongoMutationAddToSetChargesDecimal128LeavesOnBothSides`, `TestStandaloneServerOfficialGoDriverFilterWrites`, `TestMongoMutationCommandWALValueLogPointersReopen`, `TestMongoCompatibilityMatrix` | Dotted `$set`, `$unset`, `$inc`, `$setOnInsert`, and scalar or at-most-256-item `$each` forms of both `$push` and BSON-equality `$addToSet` are shared by exact-ID and supported filter writes. `$addToSet` membership deduplicates numeric NaNs, unlike query equality. An update targets at most 256 fields; each dotted path and raw BSON container nesting, including CodeWithScope scope documents and the constructed result, have at most 100 levels; one slow mutation's stored document and all decoded operands together admit at most 65,536 raw elements and 16 MiB of raw BSON; `$addToSet` duplicate work is capped per mutation at 65,536 comparisons, 8 MiB of worst-case BSON value bytes, and 1,024 potential Decimal128-normalizing leaf comparisons. `$setOnInsert` applies only when an exact-ID upsert inserts; empty operator specifications and empty `$each` are no-ops. `_id`, numeric array-index components, positional/array-filter paths, empty path segments, ancestor/descendant conflicts, pipelines, unsupported modifiers, excessive BSON nesting, and over-budget slow decoded documents reject before mutation. `$inc` supports int32/int64/double only; null/non-numeric targets reject. |
| Cluster/routed generic, replacement, and upsert updates | `rejected` | cluster submitter tests | Only existing standalone semantics are supported; cluster accepts its native BSON `$set` route only. |
| Single-document `delete` | `supported subset` | `TestMongoFilterWritesSelectOneAcrossUpdateDeleteAndFindAndModify`, `TestMongoFilterWritesScanCapFailsWithoutMutation`, and direct-wire delete tests | Exact `_id` accepts legacy limit `0` or `1`; supported non-`_id` filters require `limit: 1`, use natural-order selection, and recheck before deletion. |

## BSON And Storage Matrix

<!-- mongo-bson-storage-matrix:begin -->
| Surface | Status | Harness / evidence | Current gap |
|---|---|---|---|
| _id as TreeDB primary key | `supported` | CRUD tests | _id array rejected; exact Mongo key ordering is scoped to gateway encoding. |
| Auto-generated _id | `supported subset` | insert tests | Generated ObjectId is gateway-local. |
| Native BSON collection storage | `supported subset` | TestMongoCompatibilityMatrix, BSON storage tests | Preferred current gateway storage path. |
| JSON / template-v1 bridge storage | `supported subset` | update/materializer tests | Some BSON types are rejected before JSON bridge storage. |
| BSON string, bool, int32/int64, double, null, ObjectId | `supported` | CRUD/find tests | Ordered BSON scalar v2 indexing accepts supported scalar values without treedbValueType; legacy homogeneous indexes require it. |
| Decimal128, date, timestamp in native BSON ordered-v2 indexes | `supported subset` | TestMongoCompoundPlanScalarSortMatchesBoundedComparator, TestMongoCompoundPlanDecimal128SortMatchesBoundedComparator, TestCompareRawValuesScalarOrderMatchesBSONV2Codec | Compatible one-term BSON-v2 sort selection is supported standalone; legacy treedbValueType indexes remain limited to string, bool, int64, and double. |
| Arrays and nested documents | `supported subset` | document validation and dotted predicate tests | No multikey index compatibility claim. |
| Binary and other non-JSON BSON types | `supported subset in native BSON mode` | TestMongoCompatibilityMatrix covers binary insert in BSON mode | JSON/template bridge rejects unsupported BSON types. |
| Regex and code | `storage-format dependent` | native BSON storage and bridge-rejection tests | Native BSON may retain unindexed values; JSON/template bridge and regex/code query or index semantics remain unavailable. |
<!-- mongo-bson-storage-matrix:end -->

## Index Matrix

| Surface | Status | Harness / evidence | Current gap |
|---|---|---|---|
| Built-in `_id_` index metadata | `supported subset` | `listIndexes` tests | Backed by primary key, not a user-created secondary index. |
| Single-field ascending secondary index | `supported subset` standalone; token/ring reads and all token/ring writes are rejected | `TestMongoCompatibilityMatrix`, `TestClusterRoutePreflightMongoRejectsNonShardAndSecondaryIndexReads`, token/ring mutation policy tests | Cluster mode has no owner-bound shard-local index metadata or scatter policy. |
| Unique single-field secondary index | `supported subset` standalone; token/ring reads and all token/ring writes are rejected | metadata/update tests, token/ring mutation policy tests, `TestClusterSubmitterRejectsIndexDDLNoLocalMutation` | Global unique coordination and owner-bound index metadata are not implemented. |
| Supported `treedbValueType` values | `supported subset` | metadata tests | `string`, `bool`, `int64`, `double`. |
| Ordered BSON scalar v2 compound index (one through four components) | `supported subset` standalone; token/ring reads and all token/ring writes are rejected | `TestCreateAndListCompoundDescendingBSONIndex`, compound planner tests, `TestMongoCompatibilityMatrix` | Standalone planner selects canonical top-level `$and` equality/`$in` prefixes plus at most one range suffix when ordering is compatible. Arrays/multikey metadata reject; unsupported query shapes fall back to bounded scan or reject when hinted. |
| Ordered BSON scalar v2 descending index | `supported subset` standalone; token/ring reads and all token/ring writes are rejected | `TestCreateAndListCompoundDescendingBSONIndex`, compound planner tests, `TestMongoCompatibilityMatrix` | Standalone planner selects compatible direct or complete-reverse order with stable `_id` ties. Hashed, text, wildcard, and geospatial indexes remain unavailable. |
| Automatic legacy scalar type inference for indexes | `rejected` | `TestMongoCompatibilityMatrix` covers missing `treedbValueType` on the legacy path | Ordered BSON scalar v2 is the default BSON index format; legacy homogeneous types must be declared explicitly. |

## Durability And Transactions

| Surface | Status | Current gap |
|---|---|---|
| Mongo `writeConcern` | `supported subset` standalone; cluster submitter contract preserved | Standalone accepts absent/empty, `{w: 1}`, boolean `j`, and `wtimeout: 0`. Ordinary acknowledgement follows the selected profile: `command_wal_durable` already returns after its durable command-frame boundary, while `command_wal_relaxed` and `no_wal_fast` promise only their configured ordinary visible boundary. `j: true` first drains collection publishing, then closes a dependency-complete contiguous applied-prefix boundary for command-WAL profiles or calls `Checkpoint` for `no_wal_fast`. A relaxed suffix orders persistent value-log dependencies, appends and syncs a durable-prefix barrier, and publishes the barrier as a root-neutral applied command; an already-durable prefix is reused without another barrier or file sync. The boundary is also closed before returning an `ok: 0` handler response because multi-item and DDL commands can fail after a partial mutation; the original command error remains authoritative, while a sync failure adds explicit durability uncertainty. `w: 0`, `w: "majority"`, numeric `w > 1`, tags, positive `wtimeout`, deprecated `wtimeoutMS`, unknown fields, and malformed shapes reject before collection creation or mutation. Any standalone write OP_MSG with `moreToCome` receives no reply but is rejected before dispatch without mutation, including crafted absent/default or `{w: 1}` commands as well as `{w: 0}`; the connection remains usable. Positive timeouts fail closed because the current TreeDB sync boundary is not interruptible. A post-mutation sync failure returns code 64 `writeConcernError`, `TreeDBWriteConcernUncertain`, and explicit mutation/durability uncertainty fields while preserving the command's original `ok` status. Diagnostics expose per-concern requests, logical writes, visible/journal acknowledgements, completed physical sync boundaries, acknowledgement/sync nanoseconds, timeout/malformed/unsupported rejections, and classified sync failures. |
| Mongo `readConcern` | `supported subset` / `rejected` | Absent/empty, `{level: "local"}`, and `{level: "available"}` map to local_stale reads; stronger levels, cluster-time fields, unknown options, malformed documents, and duplicate `level` are rejected before serving data. |
| Logical sessions | `supported subset` | Advertised for driver compatibility; `lsid` is accepted, bound to the authenticated principal (when auth is enabled), and tracks per-session high-water `txnNumber` plus one active transaction per session. `endSessions` aborts open transactions and cleans up session state. The gateway presents as standalone and does not advertise a replica-set `setName` or causal-consistency `clusterTime` gossip. |
| Multi-document transactions (Wave D1 / Wave D+ / Wave E) | `supported subset` standalone, single-owner cluster, and cross-shard 2PC (`ClusterMultiShardTxnProvider`) | Standalone single-node COW MVCC and single-owner cluster (`ClusterSingleOwnerProvider`) multi-document, multi-collection ACID transactions via `startTransaction: true`, `autocommit: false`, `commitTransaction`, and `abortTransaction`. When `ClusterSubmitter` implements `ClusterMultiShardTxnProvider`, cross-shard transactions spanning `>= 2` Raft groups resolve target groups via `ResolveRouteGroup`, stage per-shard writes without mutating local collections for foreign shards, and execute deterministic 2PC (`PrepareShardTransaction` -> durable `RecordCoordinatorDecision(DecisionCommit)` -> `CommitShardTransaction`). Any Phase-1 prepare failure/conflict records best-effort `DecisionAbort`, aborts all prepared participants, and returns the mapped Mongo error (`WriteConflict`, `NotWritablePrimary`, `TransactionCoordinatorSteppedDown`). Cross-shard transactional `update` and `delete` fail closed with `BadValue` before staging unless the filter is an exact single `_id` equality predicate (no extra predicate fields or query operators). Ambiguous coordinator `DecisionCommit` or Phase-2 commit outcomes retain retry state, return `UnknownTransactionCommitResult`, and idempotently re-drive `RecordCoordinatorDecision` (when pending) and `CommitShardTransaction` for uncommitted participants on subsequent `commitTransaction` retries until convergence to `ok: 1`. Submitters lacking both providers continue to fail closed with `BadValue`. |
| Official `mongo-driver/v2` `WithTransaction` auto-retry (Wave F3) | `supported subset` (multi-shard 2PC) | `TestDriverE2E_WithTransactionAutoRetry_TransientAndUnknownCommitResult` verifies official `mongo-driver/v2` `sess.WithTransaction` over real TCP against `mongogateway.Server`: Phase-1 `WriteConflict` (`TransientTransactionError`) re-runs the callback and commits atomically on retry, while ambiguous Phase-2 commit failures (`UnknownTransactionCommitResult`) retry `commitTransaction` without re-running writes until convergence. |
| Cross-shard RYW reads & non-exact-`_id` filters (Wave F3) | `supported subset` (`ClusterMultiShardQueryProvider`) | `TestDriverE2E_CrossShardRYW_FindAggregateCountUpdateManyDeleteMany` verifies cross-shard read-your-writes `find` (filter/projection/sort/skip/limit), `count`, `aggregate` (`$match`, `$project`, `$sort`, `$skip`, `$limit`, `$count`, and `CountDocuments` `$group`), and non-exact-`_id` `UpdateMany`/`DeleteMany` over an RYW shard snapshot with first-read OCC baselines that trigger `WriteConflict` on concurrent external mutations. Submitters without `ClusterMultiShardQueryProvider` fail closed with `BadValue`. |
| Retryable writes / idempotency (Wave D1) | `supported subset` standalone; `rejected` in cluster mode | Standalone `lsid`/`txnNumber` retryable-write deduplication and idempotent replay for single-statement mutations (`insert`, `update`, `delete`, `findAndModify`) as well as idempotent `commitTransaction`/`abortTransaction` retries, enforced with bounded outcome caches and per-session `txnNumber` high-water marks. Cluster/routed retryable writes fail closed. |

## Change Streams (Wave D2)

| Surface | Status | Harness / evidence | Current gap |
|---|---|---|---|
| `$changeStream` (collection and database `aggregate: 1`) | `supported subset` standalone, single-owner cluster, and multi-group merge (`ClusterMultiGroupChangeStreamProvider`) | `TestMongoChangeStream_*`, `TestCluster*`, `TestMongoCompatibilityMatrix`, `TestWaveDPhasesEndToEnd` | Resumable `$changeStream` backed by the Command WAL and live commit hub. Emits `insert`, `update`, `replace`, `delete`, `drop`, `dropDatabase`, and `invalidate` events with `postBatchResumeToken` (`_data`), transaction commit-only visibility, downstream `$match`/`$project` stages, default 1s `getMore` await (`maxTimeMS` override), and `killCursors`/server-close wakeup. When `ClusterSubmitter` implements `ClusterMultiGroupChangeStreamProvider`, multi-group streams perform a deterministic k-way merge ordered by `(ClusterTimeUnixNano, CommittedLSN, GroupID, OpIndex)`, emit canonical v2 composite resume tokens (`groupID -> 13-byte ChangeResumeToken`) in `_id._data` and `postBatchResumeToken`, advance `postBatchResumeToken` on empty batches, and transparently reconnect per-shard streams on leader failover. Passing a v2 composite token to a standalone or single-owner stream fails closed with `InvalidResumeToken` (code 260); submitters lacking both providers fail closed with `BadValue`. |
| Resume tokens (`resumeAfter`, `startAfter`) | `supported subset` | `TestMongoChangeStream_ResumeAfterAndStartAfter`, `TestMongoChangeStream_HistoryLostError286` | Supports `resumeAfter` and `startAfter` (including post-invalidate resume after `drop`/`dropDatabase`). Trimmed or out-of-horizon tokens fail closed with `ChangeStreamHistoryLost` (code 286); malformed tokens fail closed with `InvalidResumeToken` (code 260). |
| Official `mongo-driver/v2` multi-group `db.Watch()` (Wave F3) | `supported subset` | `TestDriverE2E_MultiGroupChangeStream_WatchUpdateLookupAndResumeAfterFailover` | Verified over real TCP with `db.Watch` and `options.ChangeStream().SetFullDocument(options.UpdateLookup)` across multiple shard groups, validating LSN-ordered delivery, `updateLookup` `fullDocument` population, `cs.ResumeToken()` capture, and `SetResumeAfter(token)` zero-drop/zero-duplicate resumption across simulated shard leader failover. |
| `fullDocument` and `updateDescription` | `supported subset` | `TestMongoChangeStream_FullDocumentUpdateLookup`, `TreeDB/collections/change_stream_test.go` | Supports `fullDocument: "default"` and `fullDocument: "updateLookup"` plus recursive dotted `updateDescription` (`updatedFields` and `removedFields`). `fullDocumentBeforeChange`, `startAtOperationTime`, and cluster-wide (`admin` `allChangesForCluster`) streams are not implemented. |

## Distributed Catalog Binding And PITR (Wave D3)

| Surface | Status | Harness / evidence | Current gap |
|---|---|---|---|
| Routed-cluster catalog binding (`ExpectedCatalogVersion`) | `supported subset` (Raft/nativewire layer) | `TreeDB/nativewire/routed_catalog_binding_test.go`, `TreeDB/internal/raftcluster/routed_read_test.go` | Request-only `ExpectedCatalogVersion` fail-closed guards are enforced across `GroupRoutedSubmitter`, `SingleGroupSubmitter`, `GroupRoutedReadIndexCoordinator`, and `/v1/group-read-proof`, with zero-alloc `ValidateCatalogRouteMetadata` / `ValidateRoutedCatalogBindingV1`. Mongo gateway token/ring reads and mutations remain fail-closed until end-to-end gateway-to-owner collection binding is wired. |
| Point-In-Time Recovery (`ExportPITRBackup` / `RestorePITRBackup`) | `supported` (TreeDB `db` API) | `TreeDB/db/pitr_backup_test.go`, `TreeDB/nativewire/raft_failover_snapshot_pitr_chaos_test.go` | Exports consistent physical snapshot cuts with SHA-256 manifests (`BaseLSN`, `MinWALLSN`, `MaxLSN`) and Command-WAL prefixes, and restores fail-closed into empty target directories replaying WAL frames strictly up to `TargetLSN`. Exposed via the Go `TreeDB/db` API rather than a Mongo wire command. |

## Multi-Shard Cluster Server CLI (`cmd/treedb-cluster-server`, Wave G3)

`cmd/treedb-cluster-server` is the standalone multi-shard Raft + durable 2PC cluster server binary built on `mongogateway.OpenClusterBootstrap`.

| Surface | Status | Details |
|---|---|---|
| Execution modes (`-mode`) | `supported` | `serve` (default: starts cluster, emits a single-line JSON `{"event":"ready",...}` readiness record on stdout, and shuts down cleanly on `SIGINT`/`SIGTERM`), `validate` (validates quickstart flags and/or JSON config and prints `{"valid":true,...}`), and `version` (prints binary/Go build metadata as JSON). |
| Quickstart & override flags | `supported` | `-config`, `-data-dir` (default `/tmp/treedb-cluster-server`), `-profile` (default `command_wal_durable`), `-mongo-addr` (`127.0.0.1:27017`), `-native-addr` (`127.0.0.1:7100`), `-metrics-addr` (`127.0.0.1:9100`), `-shards` (`2`), `-replicas` (`1`), `-routes` (comma-separated `db.coll=groupID`), `-in-memory-transport`, `-reaper-interval` (`100ms`), `-orphan-abort-age` (`30s`), `-disable-reaper`, `-leader-election-timeout` (`15s`), and optional `-pprof`. Explicitly passed CLI flags override values from `-config` while unset flags preserve JSON config values. |
| JSON config (`-config`) | `supported` | Bounded read (`<= 8 MiB`) with strict `DisallowUnknownFields()` decoding matching `mongogateway.ClusterBootstrapConfig`. Duration fields (`reaper_interval`, `orphan_abort_age`, `leader_election_timeout`) accept human-readable Go duration strings (e.g. `"100ms"`, `"30s"`) or non-negative integer nanoseconds. |
| HTTP `/healthz` & `/readyz` | `supported` | Served on `-metrics-addr`. `/healthz` returns `200 OK` (`{"ok":true}`) when the HTTP listener is up; `/readyz` returns `200 OK` with `ClusterBootstrapStatus` when all shards have elected leaders and no 2PC coordinator/participant is fenced (`503 Service Unavailable` otherwise). |
| HTTP `/metrics/twopc` & `/metrics` | `supported` | `/metrics/twopc` returns JSON `TwoPCClusterMetrics` (coordinator decisions/pending recoveries/fenced state, per-shard participant prepared/locked/committed/aborted stats, and recovery reaper stats). `/metrics` exposes Prometheus text format (`text/plain; version=0.0.4`), including `treedb_twopc_coordinator_*`, `treedb_twopc_participant_*`, `treedb_twopc_reaper_*`, and `treedb_cluster_shard_*`. |
| Mongo `serverStatus` `metrics.treedb.twoPC` | `supported` | When backed by a `ClusterTwoPCMetricsProvider` submitter (including `cmd/treedb-cluster-server`), `serverStatus` includes `metrics.treedb.twoPC` with live coordinator, participant, and recovery reaper counters. |

## Benchmark-Only Surfaces

| Surface | Status | Notes |
|---|---|---|
| `cmd/mongo_gateway_bench -client-mode direct` | `benchmark-only` | Bypasses Mongo wire/driver to measure collection-engine ceiling. |
| `raw-wire` and `raw-wire-tcp-pipeline` modes | `benchmark-only` | Estimate gateway/server ceiling without official driver CRUD helper overhead. |
| `fastclient` package | `benchmark-only` | Narrow raw BSON helper for focused benchmark paths. |
| `scripts/mongo_gateway_compat_smoke.sh` | `benchmark-only` | Sprint-friendly TreeDB-vs-Mongo smoke wrapper around `mongo_gateway_compare.sh`; nonzero exit means the compared workload failed. |
| `cmd/mongo_gateway_bench -wave-d-phases` | `benchmark-only` | End-to-end Wave D Mongo wire benchmark suite (`wave_d_txn_transfer`, `wave_d_retryable_replay`, `wave_d_change_stream_e2e`). |

## Next Gap-Closing Candidates

1. Decide whether aggregate-backed `currentOp` is worth implementing; basic
   connection and browsing do not depend on it.
2. Decide whether unsupported filters should always fail closed or allow bounded
   scans behind a feature flag.
3. Add stronger readConcern modes only after a documented TreeDB
   snapshot/causal-read boundary exists; durable standalone acknowledgement
   does not imply a stronger readConcern or replica majority.
4. Add metadata-fast estimated counts and index-assisted distinct only when the
   collection metadata/index contracts can preserve the documented bounded
   semantics.
5. Extend `$changeStream` with `fullDocumentBeforeChange` / `startAtOperationTime`
   and wire routed-cluster owner collection binding into the Mongo gateway.
