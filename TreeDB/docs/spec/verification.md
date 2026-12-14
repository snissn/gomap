# TreeDB Verification Matrix

This document maps specification invariants to existing tests and harnesses.

## Raw durable transaction group admission

`TestPublicRawCOWTxnGroupPressurePreAdmitsBothSlots` uses a real grouped
pair of ordinary durable raw transactions to build installed prefix pressure.
At exactly one free ordinary entry, stock rejects the next raw transaction
before assignment at its possible group-marker reservation. The reclaimed
path checks that it held neither entry when entering the original DATA
checkpoint, then verifies the old seal, one new raw mutation with its original
WAL group, held cut and fresh reopen. A separate all-uninstalled pressure case
must refuse cleanly, with no new assignment and no leaked entry; releasing
the fixture's reservations restores legitimate progress. The internal
`TestReserveAcceptedOrdinaryPairIsAllOrNothing` checks the shared fixed free
list and untouched separate maintenance entry.
`TestPublicRawCOWTxnGroupPressureReturnsPreappendReservations` injects a
real pre-append refusal, checks both entries are returned and no frame or
logical update was assigned, then verifies a fresh successful commit and
reopen. `TestRawTxnRefreshWaitKeepsExistingAdmissionFence` deterministically
holds and clears the original checkpoint fence and checks idle sticky
refresh, the post-frontier lane, terminal publication readiness, and Close;
no waiter retains the write lease while the checkpoint drains.

## Internal-page prefix compression and compact child references

- `TreeDB/node/internal_prefix_test.go` verifies restart-point prefix
  compression (`0x8000`) and compact child-reference encoding (`0x1000`) for
  both page children and leaf-log children (including page-local file-ID tables),
  `Node.FreeSpace()` live-byte accounting, repeated `Builder.Finish()`
  idempotence, cross-encoding `AddInternalLeafLogChildFromNode`, 32-byte
  headroom reservation from the 4th entry onward, fixed key scratch bounds, and
  fail-closed rejection of overflowed varint lengths.
- `TreeDB/internal_index_compression_bench_test.go` covers
  `TestInternalIndexCompressionDefaultEnabled`,
  `TestInternalIndexCompressionProfileOverrides`, and
  `TestInternalIndexCompressionReopenCompactChildRefs` (writes multi-level
  leaf-log and upper internal pages with compact child refs, closes and reopens
  the database, and verifies every key resolves).
- `TreeDB/db/leaf_generation_pack_internal_split_test.go` exercises child-ref
  delta expansion during `leafRefRewriteCtx.rewriteNode`, staged publication
  (`cloneLeafGenerationPackStagedNode`), and online vacuum cloning
  (`vacuumCloneCtx.cloneNode`) when remapped child IDs exceed single-page
  capacity and require splitting and root propagation.

## Leaf-generation planning after reopen

`TestLeafGenerationPlan_ReopensWithUnusableAdvisoryIndex` writes and seals real
leaf generations, closes the owners and changes only the optional `.lenidx`
file. After reopen, it checks every value and exact live accounting, including
when the hint is missing, malformed, truncated or names a different segment.
Its same-ID wrong-length case also tests a reference with no inline length at
the production scan seam. The scan resolves that reference against the retained
source and returns an error if that source is unavailable or fails I/O.
`TestLeafGenerationPlan_NoInlineLengthUsesRetainedSource` reads an older
ungrouped record through the retained file while the compatibility writer
scans a different file at the canonical path. It checks accounting against
the retained record and requires the original file error after its close.

## Standalone shared COW delivery

- `TestStandaloneColdCreateSurvivesUnrelatedNativePublication` parks one cold
  implicit Mongo CREATE at the existing pre-admission hook, accepts one disjoint
  public insert, then releases the original request exactly once. It requires
  actual state/sequence/LSN movement, exact target ACK/readback and census,
  CREATE-plus-row append-before/append-after/cut-swap deltas of two, sequence and
  LSN deltas of two, checked original shutdown and fresh reopen. Native COW does
  not emit `AfterLogicalMVCCStaging`; that observed counter stays zero. The
  baseline RED classifies the exact outward BadValue basis-mismatch sentinel and
  proves zero target assignment/install effects. This controlled cause does not
  retrospectively attribute an earlier retained YCSB failure.
- `TestNativeCreatePreservesPhysicalRebase` crosses a real cold public vacuum
  and a published-state public checkpoint. The fixed arms require actual paired
  pager/system-root/collection-root movement as appropriate, unchanged logical
  sequence and nextLSN during maintenance, one original CREATE acknowledgement,
  current physical provenance, exact seed/pending values, full admission refund,
  checked Close and fresh reopen. No forced state or new runtime hook is used.
- `TestNativeCreateOriginalCatalogConflict` stages the original plan, accepts a
  same-name or disjoint-name catalog CREATE, and requires original catalog OCC
  refusal with zero assignment/append/install. `TestNativeCreateAssignedFailureDoesNotRetry`
  checks the existing postappend failure boundary: one assigned command, preserved
  error and ambiguous completion, no second attempt. Keep the existing CREATE
  status/refusal/syntax, replay/idempotence/incompatibility and private-cleanup
  controls in normal and race coverage.
  The refusal control checks the immediate error, LSN and namespace census,
  then uses `JoinNativeSemanticCleanupForTest` to join the existing fixed worker
  frontier before checking strict no-growth receipt counts. Consumed, unassigned
  cancellation queues original partial-State and sparse-custody cleanup; this
  test seam performs no checkpoint, retry, budget change or retained-cut release.
  `TestCOWSemanticCleanupForTestJoinGuards` checks unsupported/nil handles and
  refusal from an active cleanup callback before any self-join can occur.

- `TestNativeOrdinaryInsertHistoryExpiry` pauses an ordinary public BSON insert
  across real disjoint writes until its opening is below the retained history
  floor. It requires one fresh reconstruction and one target WAL assignment,
  exact returned ID/content, unchanged held old reads, checkpoint, checked
  original Close and fresh-owner reopen. The companion
  `TestNativeInsertHistoryExpiry*` controls cover direct manager/index/template/
  ordinary graph routes, finite exhaustion, fresh duplicates, explicit transaction
  and other typed exclusions, receipt/cleanup failures and actual postappend
  ambiguity. Injected controls are distinct from the genuine-eviction witness.
  `TestNativeOrdinaryInsertHistoryExpiryValidatedFloat32Projection` combines
  genuine eviction with the public trusted float32 projection route and checks
  exact vector bits before checkpoint, from physical assets after checkpoint,
  and after fresh reopen, including a signed-zero negative control.
  `TestNativeInsertHistoryExpiryPrivateCancellation` checks direct private-state
  cancellation failures independently of lower-layer and transaction-Close
  failures: no retry, unchanged command-WAL frontier, exactly-once original custody release,
  preserved error causes and a subsequent healthy public write/checkpoint.
  Its synthetic descriptor failure does not simulate physical I/O failure.

- `TestNativeOrdinaryProjectedGenerationPressure` uses the canonical
  100,000-document BSON fixture at both 1,000- and 16,000-document batch sizes with
  the stock standalone COW limits. Under the non-delete node bound, 1,000-document
  batches fit inside the single 64 MiB generation without a below-watermark
  projected refusal, while 16,000-document batches trigger generation refusal below
  the advisory watermark and automatic rollover; both verify one
  sequence/LSN/COW publication per acknowledged batch, exact returned IDs,
  held-read values, separately checked checkpoint, original Close, full live
  and reopen payload census, and empty original budget and pins.
  `TestNativeOrdinaryProjectedGenerationControls` checks that oversized requests
  and the validated, gateway and explicit transaction paths reject before
  assignment, joins original refunds, proves a stale receipt skips physical
  rollover, and checks intervening duplicate and schema changes on a fresh
  attempt. Existing actual postappend and recovery tests retain their scope.

- `TestMutationUpdateBSONSetConcurrentFields` parks one native-wire singleton
  update after its initial read. A second connection commits a change to a
  different field on the same document. Both clients must report one match and
  one modification. After a checkpoint and checked close, a fresh connection
  reads both field values from the reopened database.

- `TestNativeBSONSetRetrySameRow` checks the two replacement images in the
  command WAL, the old document in a held read view, and the combined document
  after reopen. The WAL-off case checks two logical publications and zero WAL
  appends. `TestNativeBSONSetRetryRejectsCatalogChange` exercises schema changes
  before refusal and between attempts, including an index created and dropped
  between attempts.

- `TestCOWNativeBSONSetConflictIncludesAcceptedCancelError` checks a failed
  reservation cancellation. `TestNativeBSONSetRetryRequiresCleanPreassignmentRefusal`
  checks that cleanup failures and assigned or uncertain outcomes prevent a retry.
  `TestNativeBSONSetRetryAfterActualAppend` injects a failure after a real
  command append and verifies one frame and its recovered document on reopen.

- `TestCOWNativewireInsertResultIDParity` exercises Client -> Server -> public
  shared COW insertion for JSON/BSON with returned and omitted IDs under all
  three production profiles. It checks native BSON binary bytes, caller-buffer
  reuse, malformed/mixed input rejection, duplicates, checkpoint, checked close
  and fresh reopen. `TestCollectionNativewireInsertBatchNoResultIDsCopiesInputID`
  retains collection-level COW BSON ID/document ownership and legacy controls.
- `TestCOWNativewireBSONInsertCombiner` and
  `TestCOWNativewireBSONCombinerPrepublicationFallback` preassemble deterministic
  groups, check exact member outcomes, response omission, journal attempts and
  retained rows/indexes. `TestNativeInsertFinalPreparationOutcomeBoundary`
  independently checks private unique rejection: no journal append, logical
  sequence advance, checkpoint-authority change or rows/index effects; ordinary
  calls receive the not-accepted marker and apply owners do not.
- `TestInsertBatchCombinerFallbackPreservesExistingConflict` retains independent
  legacy member outcomes for existing ID/unique conflicts in buffered runs,
  overlay roots and persisted roots. `TestBufferedInsertConflictOutcomeBoundary`
  independently checks unchanged journal frames/assignment, roots and buffered
  publication state with zero durability events; an already appended intent
  never receives permission to replay.
- `TestCOWNativewireBSONCombinerUnprovenErrorNoRetry` injects an unmarked real
  command-WAL preappend failure: no member replay or insertion occurs and the
  decoded wire error remains non-retryable internal error.
  `TestCOWNativewireBSONCombinerAmbiguousNoRetry` cuts real durable command-WAL
  completion after file sync in a child, retains one group assignment, ambiguous
  member errors, the recovery-required write fence and prior frame contents,
  then recovers both indexed rows exactly once without a rescuing child close.
- `TestNativeServerCOWMemoryOptions` covers the full standalone native
  budget tuple across profile, storage owner and CLI mode. On Linux,
  `TestNativeServerCommandCOWMaintenanceCapacity` checks the actual owner's
  startup reservation. `TestNativeServerCommandRejectsUnknownCOWMemoryBeforeOpen`
  checks rejection before directory creation.
  `TestNativeServerCommandVisiblePrefixSyncedBoundarySurvivesHardExit`
  recovers the relaxed auto owner's synced prefix and index under compact.
- `TestStandaloneSharedCOWCollectionLifecycle` and
  `TestStandaloneSharedCOWCrashReopen` exercise ordinary startup, indexed BSON
  mutation/read, authentication and explicit journal ACK across all three
  production profiles, including an actual child-process exit without cleanup.
- `TestStandaloneRelaxedExt4StreamJournalAckCrashReopen` checks the applied-root
  frontier at acknowledgement. The official-driver fixed journal fence and
  SIGKILL controls verify typed BSON recovery without a cache checkpoint.
  `TestNativeJournalPrefix` cases check selected ownership, captured dependencies,
  terminal sync failures and the lifetime of an in-flight fence.
- `TestStandaloneNativeSharedBoundaryHeldSyncExactACK` and the coalesced INSERT
  and BSON SET receipt controls hold the actual WAL sync and verify assignment,
  member-specific outcomes, and ACK ordering. The held-sync failure and
  no-op controls verify terminal error propagation and fresh-fence fallback.
  `TestStandaloneNativeSharedBoundaryCrashReopen` and
  `TestStandaloneNativeUpdateJournalCrashReopen` verify typed recovery after a
  process kill. The focused Close controls join held completion and check the
  original owner teardown.
- `TestStandaloneLargeIndexedBSON`,
  `TestStandaloneExplicitCOWBudgetRefusesBeforeAssignment` and
  `TestMongoInsertCoalescerBoundsBytes` cover advertised document size, explicit
  finite admission and independent byte-bounded groups.
- `TestMongoMultiWriteOrderedAndUnorderedStableIndices`,
  `TestMongoInsertBatchOrderedAndUnorderedStableIndices` and
  `TestStandaloneServerOfficialGoDriverCompoundPlanner` use ordinary standalone
  construction in all three profiles; the driver control includes hinted
  descending compound reads, cursor batches, count/distinct and aggregation.
- `native_command_wal_solo_test.go` and `native_command_wal_group_test.go` preserve
  captured-singleton/group eligibility, one actual singleton file sync and
  canonical command, per-command identities, post-producer completion and
  assigned-failure custody. A held actual final file fence prevents a successful
  ACK and durable-frontier advance. Failure after logical install retains the
  exact visible successor with ambiguous error and poisons later writes;
  preassignment and preinstall refusal controls retain their separate behavior.
  Native logical sequence assertions are separate from physical applied and
  canonical barrier LSNs.
- `TestNativeCommandWALDurableGroupOwnsBarrierAtCapacity` protects the final
  ordinary accepted slot before allowing either real native command to ACK.
  It observes canonical assignment, stable WAL coverage, retained visibility,
  checkpoint retirement and typed reopen. `TestPublicCOWDurableGroupBarrierRefusalAndRefund`
  checks clean preassignment refusal, unused reservation cleanup and the idle
  one-frame path. `TestPublicCOWDurableGroupAfterRelaxedReplay` proves a
  public durable boundary for a session whose recovered opening is ahead of
  the classified WAL frontier. `TestPublicCOWDurableGroupOwnsBarrierForRelaxedTail`
  installs a real relaxed participant beyond an idle marker before capture
  and proves the reserved barrier closes the extended endpoint.
- `TestNativeCollectionPressureDrainsBeforeOpening` holds a public collection
  read across repeated automatic handoffs, checks old visibility and reopen, and
  requires the original allocator to reach zero after final release/close.
- `native_named_domain_replacement_test.go` covers named-root omission, empty
  replacement, both scan directions, old captures, source-generation and graph
  interpretation guards, physical handoff and final allocation release.
- `BenchmarkStandalonePublicIndexedUpdate` is the uninstrumented actual-opener,
  official-driver ACK/allocation comparison. The opt-in
  `TestStandalonePublicResourceDiagnostic` separately observes preallocated
  request latency, held reads, heap/RSS, file bytes, deferred work and close.
  Run each resource cell in a fresh process to avoid inherited Go arenas/RSS.
  Missing counters and failed/incomplete samples are not fabricated success.

These controls define their exercised surfaces; they do not qualify every
text/hybrid/typed consumer or replace source-bound public performance evidence.


`TestManagerRefreshDuringRetiredSegmentUnlink` exercises actual close-before-
unlink and failed-unlink ownership without scheduler timing. Refresh discovers
new live segments while excluding the closed zombie. Companion tests preserve
different-path ID conflicts and closed-live-handle errors.
`TestManagerRefreshRetiredSegmentRejectsReboundPath` completes a real failed
unlink and rollback, proves unchanged-identity refresh with the closed handle,
then replaces the pathname. Refresh and retirement retry must report a resource
conflict while preserving the replacement's bytes/identity and zombie ownership.
`TestManagerRefreshRetiredSegmentRejectsSpecialPath` exercises failed-unlink
rollback followed by a FIFO, a link to the original inode, and a link to a FIFO.
Refresh and retirement retry must refuse promptly while retaining the special
entry and zombie ownership; the failed-test path unblocks and joins a legacy
FIFO open before reporting the regression.
`TestManagerRefreshRetiredSegmentRejectsDirectoryPath` exercises directory
rebounds in the primary and additional scan directories. Refresh and retirement
retry must refuse without changing the directory or its sentinel, retain zombie
ownership, and release the manager lock. Removing the replacement restores benign
missing-path refresh; restoring the original file permits retirement to complete.
`TestManagerRetirementIdentityNilRegistryReplacement` and
`TestManagerRetirementIdentityNilRegistryDirectory` repeat those real failed-
unlink cases without an external pin registry. The direct preexisting-replacement
test covers all four explicit removal APIs; the quarantine-replacement test
creates a new canonical file after close and proves its bytes and identity survive.
`TestManagerDirectRetirementPostPreflightReplacement` pauses each of the four
real removal APIs at Close's existing cache lock after immutable identity
admission, substitutes a valid segment before quarantine rename, then unblocks
and joins the operation. With and without the registry, conflict must retain
the original zombie and observation, exclude it from snapshots, refuse repeated
refresh and retry, and preserve replacement bytes and inode. Restoring the
original permits cleanup. Companion portable tests retain ownership on ordinary
failed unlink, preserve missing-path retry and Force's refcount behavior, and
protect a different current owner during successful old-file finalization. The
same-pointer case first proves public eviction refuses the admitted operation,
then privately replaces the quarantined owner with balanced zombie and registry
bookkeeping to exercise the finalizer comparison. Both registry modes preserve
the replacement observation, bytes and physical identity and balance the old
admission. Parent lifetime checks retain a successful Stat during an active
borrow and require an invalid descriptor plus released, nil, zero-borrow state
after joined cleanup, independently of platform-specific closed-Stat errors.
`TestRetirementParentDeletedWindows` checks actual delete-pending empty-directory
proof against live/nonempty directories, regular files, closed/nil handles and
unrelated errors. Permission or query failures never imply absence.
`TestManagerDirectRetirementCloseJoinsAdmission` pauses actual direct removal
and final-Release cleanup after the closed flag, and requires Manager.Close to
join physical removal and ownership completion with and without a registry.
`TestManagerDirectRetirementJoinsExternalClose` requires physical deletion to
wait for actual File.Close or EvictSegment handle cleanup. The queued-removal
test admits two real nil-registry direct calls, pauses the first unlink, then
publishes a successor after that unlink succeeds but before the deletion mutex
is released. The second call must observe the first File's completed deletion,
return success without canonical access, and preserve the successor's bytes
without another unlink. Its test-only admission
barrier is fixed before the calls and runs outside manager and cleanup locks.
`TestManagerRetirementIdentityCaptureFailure` requires failed identity capture to
leave both zombie transitions and all four removal APIs before their state change.
`TestManagerRetirementAdmissionBlocksEviction` pauses all four direct removal
APIs, final Release and a real retry worker before their first parent borrow,
with and without registry pins. Eviction must refuse while the exact owner and
unused parent remain retained; successful unlink joins and balances admission.
`TestManagerInactiveZombieAllowsEviction` proves that an inactive zombie remains
evictable while its persistent segment stays on disk.

Retirement state tests balance repeated marking, ownership removal, eviction and
Close, preserve successful absence when the parent directory disappears, and race
pinned registry-identity reads against retirement publication. Nil-registry special-
path tests retain FIFO and symlink refusal without a blocking open.
`TestManagerRetirementSymlinkParentSupported` covers primary/additional symlink
segment directories with and without the pin registry: final Release closes the
handle, failed unlink restores it, unchanged Refresh succeeds, and retry deletes
it. Direct removal covers all four APIs. Child-refusal and alias-rebound tests
preserve regular, directory, symlink and FIFO replacements, original resources,
zombie ownership and lock release; FIFO failure paths unblock and join. Matching
quarantine recovery also works through a configured parent alias. These Unix
fixtures retain exact-child no-follow validation rather than resolving child links.
`TestManagerSymlinkParentRetirementAliasDisappears` pauses real Close after
destructive admission, removes the configured alias, and requires all four APIs
with and without a registry to refuse while retaining the owner and original
physical bytes. Restoring the alias permits retry.
`TestManagerSymlinkParentRetirementAliasReboundHardlink` uses the same real Close
pause, then redirects the alias to a foreign parent containing a hard link to
the original inode. All four APIs and both registry modes preserve both links
and the owner on refusal; restoring the original parent permits its deletion
without removing the foreign link. Separate retired retry,
physical-parent rename/replacement, true physical absence and post-rename cut
fixtures prove the exact-parent absence boundary and deterministic recovery.
Initial capture through an empty rebound alias must preserve the live owner,
open handle and optional registry observation without modifying that directory.
`TestManagerDirectRetirementParentLifetime` checks release on deletion, eviction
and manager Close, and delays release until an admitted eviction borrow joins.
The existing external-Close joining assertions remain unchanged: eviction must
keep parent authority borrowable until actual handle cleanup completes. Quarantine
normal and recovery operations use one post-Close identity-checked operation root;
failed-unlink hooks wrap its supplied removal rather than reopen a diagnostic path.
`TestManagerSymlinkParentRetirementQuarantineRedirect` substitutes an intermediate
quarantine directory with a relative link to a foreign sibling directory, at the
real canonical-unlink cut or the failed-removal hook. Both registry modes require
foreign bytes and identity to survive, the original target to be removed or
restored as appropriate, honest ownership completion, and a valid rollback retry.
`TestManagerSymlinkParentRetirementQuarantineRecoveryRedirect` checks that recovery
restores the unexpected captured child and refuses redirected directory cleanup.
Normal and recovery child operations retain the nested quarantine root and exact
directory handle; cross-parent rename/link never re-resolve that intermediate
name. `TestManagerSymlinkParentRetirementCrossParentHandles` moves the captured
quarantine and installs an unrelated real directory at its old name, then checks
retained-handle rename, no-replace link collision, successful rollback link and
foreign-sentinel preservation without requiring symlink privileges.
Existing portable startup and partial-rollback recovery cases exercise
directory opening and cross-parent operations on Windows as well as Unix.
`BenchmarkManagerRefreshLiveSegment` reports ns/op, B/op and allocs/op for warmed
directory refresh; segment creation, manager open and cleanup are outside the timer.

Immutable memtable foundation: `TestCOWOwnedHeadersAndBytes` covers old header
identity, caller/output alias attempts and legacy arena poison/reset isolation;
`TestCOWPrivatePreparationCancelAndResourceOwnership` covers private cancellation,
preallocated publication and independently retained exact-once resource owners.
`TestCOWSplitDeleteBatchHeightAndMetadata`, `TestCOWDependencyLayoutContract`,
`TestCOWDependencyReserveWitness`, `TestCOWBatchReserveWitness` and
`TestCOWRebalanceCapacityHistoryWitness` bind allocation reserves to dependency
layout, split/rebalance/capacity and batch-height boundaries.
`TestCOWConcurrentTraversalAndClose`, `TestCOWBudgetCloseKeepsExistingViews` and
`TestCOWSuccessorAndChargedCursorAdapter` cover concurrent traversal/lifetime and
allocation-free successor dispatch. `TestCOWLimitsAndRefusal`,
`TestCOWFiniteReplacementHistoryAndResume` and `TestCOWRetainedGenerationPlateau`
cover finite admission, cumulative replacement history, pinned residency and
release/resumption. `BenchmarkCOWPrepareReplace`, `BenchmarkCOWCapture` and
`BenchmarkCOWScan` witness internal N/2N preparation/capture/output costs; the
[capture commands and scope](cow-memtable-ownership.md) keep these distinct from
future integrated DB lifecycle qualification.
`TestCOWRetainCloseRace` covers shutdown refusing fresh root ownership;
`TestCOWCursorGeometricStackWitness` and `TestCOWPointerAllocationCharge` bind
discarded stack backings and GC allocation headers to the reservation proof.
`TestCOWExternalAdmissionLifetimeAndRefusal` and
`TestCOWExternalAdmissionSharesPrepareAndRetirementBounds` cover external storage
admission before allocation, finite shared capacity, overflow, concurrent Close
and shutdown control lifetime. `BenchmarkCOWExternalLease` reports its wrapper
allocation/admission cost. `TestCOWDeferredCleanupRemainsChargedAndCopiesDrainOnce`
keeps deferred callbacks/storage charged through copy-safe cleanup.
`TestCOWLargeKeyAdmissionAndReadAllocations` and
`TestCOWByteLookupAcrossLevels` cover conversion-free pre-admission estimation,
refusal, owned-key replacement/removal, reads/ranges/cursor seeks and three-level
ordering in both default and `treedb_safe` builds. `BenchmarkCOWLargeKeyLookup`
reports the safe-build rank-search cost and zero key-conversion allocations;
[build-tag commands and scope](cow-memtable-ownership.md) bind the comparator.
`TestCOWSmallBatchDeltaL0L1OracleAndBudget` covers small-batch (2–63 key) L0/L1
front-buffer routing, singleton-after-batch L0 transitions, `Estimate` parity,
`RawBatchPredictionUpperBound`, and L1 overflow flush to the main B-tree.

## Opt-in ordered logical MVCC qualification

`cow_ordered` shares the immutable COW qualification below. The
[ordered specification's witness table](cow-ordered-logical-mvcc.md#activation-and-validation)
binds grouped/backfilled history, admission, exact allocation receipts, retained
cuts, physical masks, floor-prune boundaries, durable prefix handoff, pointer
reopen, GC and rewrite controls to their maintained test files.
`TestCOWOrderedOptInPreservesAdaptiveDefault` checks all three production
profiles through public Open, batch Write, Get, Checkpoint and reopen: default
and explicit adaptive selection stay adaptive, `cow_btree` remains physical,
and only explicitly selected `cow_ordered` advertises and activates the typed
history route before checkpoint drains its overlay counts.

The import also changes shared COW preparation, ordinary command-WAL payload
ownership and generic forward merging. Include original `cow_btree` public/cache
contracts, `TestPublicCommandWALPayloadTail*` and full merging tests; ordered-only
test names do not cover those surfaces. Run full internal memtable, cowbtree,
merging, mvccadmission and MVCC packages, plus affected public/cache contracts,
in default, actual `-tags=treedb_safe` and separate `-race` modes. These are distinct
modes, not a combined safe-plus-race claim. Required CI retains the broader
repository checks.

Preserve exact source, commands, toolchain and result scope for reused evidence.
The selected prototype's focused public/cache checks and full internal/MVCC
checks do not establish a full public or repository suite pass. Fresh integration
checks bind the reconciled head. Public 500k raw-KV comparisons and managed
historical-MVCC comparisons exercise different routes; both require actual-mode
activation evidence and separate natural versus instrumented observations.

## Native COW JSON load and checkpoint regression

`TestSpanNativeApplyBaseDeltaLeftEdgePartialStitch` checks partial rewrites of
scratch-backed base-delta internal separators, including a non-nil empty left
edge. `TestCOWNativewireJSONLoadCheckpointReopen` sends concurrent JSON inserts
through public native-wire clients and a `cow_btree` native semantic owner,
checks acknowledged values and complete enumeration, checkpoints, checks
close errors and reopens all three production profiles. Its deterministic
4,096-row shape also passes with the unfixed production code: it is lifecycle
coverage, not a reduced public RED. No deterministic smaller public RED has
been established. The retained 100,000-row public reproduction and the
focused zipper RED/GREEN are separate evidence; see issue #5333 for their
source bindings, recipes, and limitations. The opt-in
`scripts/cow_json_load_regression.py` builds pinned sources and the retained
client protocol overlay, checks public load counts and checked server close,
then verifies every expected key on a fresh reopen; see its accompanying
documentation for nondeterminism and the historical client-close limitation.
`TestCOWNativewireJSONSyncedACKProcessExitRecovery` exits the owner process without
close after synced ACKs and verifies the recovered documents. It covers process
exit recovery; it does not independently witness the checkpoint sync completing
before each reply.
`TestCOWNativewireJSONDurableVisibleACKWALReplay` separately observes replay of
unapplied command WAL frames after ordinary durable-profile visible ACKs and an
unclean exit. The wire and owner checkpoint error-propagation tests exercise
real maintenance capacity refusal;
the owner test also checks final-close failure and durable value recovery.
These controls do not extend ordinary ACK guarantees for the
`command_wal_relaxed` or `no_wal_fast` profiles.

`TestNativeJSONScalarStateReuseAcrossGrowthAndReopen` keeps earlier scalar rows
staged through successive backing growth, replacement and deletion. It checks
public document and ordered index contents before and after checkpoint, checked
close and fresh reopen for JSON and BSON. Its public duplicate-ID and unique
conflicts leave the neighboring row unpublished. `TestNativeJSONScalarStateCopyPartialAdmission`
uses the original finite stage budget to exercise exact-size fallback and a
refused refill. The refused update leaves the prior staged row and sequence
intact. The failed commit publishes neither the staged row nor its indexes, and
checked close balances the budget.

## Immutable COW cache qualification

Exact-cut cold native catalog controls:
`TestCOWNativeCatalogProjectionOriginalCutLifetime` checks single initialization,
unchanged published authority, successor separation, refusal and partial-error
cleanup, held readers, closed-capture refusal and terminal original-budget zero.
`TestNativeColdCatalogProjectionReuse` checks concurrent reuse through sibling
managers, old/current document and schema isolation, checkpoint, reopen and
owner Close with zero retained receipts. The catalog remains derived from the
same original cut; these controls do not qualify performance or default adoption.

```sh
go test -race -count=1 ./TreeDB/caching ./TreeDB/collections \
  -run '^(TestCOWNativeCatalogProjectionOriginalCutLifetime|TestNativeColdCatalogProjectionReuse)$'
```

Bounded COW ZSTD decoder controls:
`TestCOWBoundedDecoder*` covers original-receipt retention, definition provenance,
frame reuse and caller-buffer detachment, real allocation refusal, finite quantum
and overflow handling, phase-only cleanup, exact output and concatenated-frame
limits, plus decode/Close serialization. The operation-refusal fixture first
proves that its exact frame needs additional retained storage before applying
pressure. `TestCOWNativeDictionaryUsesBoundedOriginalReceipt` checks actual
captured dictionary dispatch and same-receipt reuse. Preserve the original
`TestCOWNativeValueWorkspaceAdmissionAndLifetime` output-admission and held-reader
controls, and `TestCOWSuccessorFreshDictionaryLaneRefundsBeforeLocalTraversal`
warm local-decoder handoff/refund controls; extra budget must not mask decoder
storage discarded between reads.

```sh
go test -race -count=1 ./TreeDB/internal/valuelog -run '^TestCOWBoundedDecoder'
go test -race -count=1 ./TreeDB/caching \
  -run '^(TestCOWNativeDictionaryUsesBoundedOriginalReceipt|TestCOWNativeValueWorkspaceAdmissionAndLifetime|TestCOWSuccessorFreshDictionaryLaneRefundsBeforeLocalTraversal)$'
```

These controls require the compression dependency's bounded reader and explicit
frame-rebind support. Focused results do not establish dependency landing,
public sustained-read resource or performance acceptance, or default adoption.
The original first mixed request after fresh reopen and sustained public workload
remain separate lifecycle and qualification evidence.

Paired native read lifecycle controls:
`TestCOWNativeIdleDictionaryDecoderLifetime` checks a real dictionary decoder,
nonblocking busy refusal, detach-before-refund, reconstruction on the same capture
and final original-budget zero. `TestNativeOrdinaryColumnGraphPackEndsConstructionPromise`
checks successful pack construction ends its temporary promise while warm reuse,
fetch and cache/owner Close preserve custody. Run both component controls and the
mapped/heap handle owner controls separately from the original public lifecycle:

```sh
go test -count=1 ./TreeDB/caching ./TreeDB/collections \
  -run '^(TestCOWNativeIdleDictionaryDecoderLifetime|TestNativeOrdinaryColumnGraphPackEndsConstructionPromise)$'
go test -race -count=1 ./TreeDB/internal/mappedresource
go test -race -count=1 ./TreeDB/documentservice \
  -run '^(TestOrdinaryColumnGraphNativeService4096|TestOrdinaryColumnGraphNativeColdHybrid4096)$'
```

Keep both legacy/native roles in the original 4096-row service test and the first
mixed request after reopen in the cold test; no warm-up or filtered-exact request
substitutes for that read. These controls establish lifecycle assertions only.
Public performance, original finite admission, recovery and retained-resource
qualification remain separate gates; retain source-bound failures and nulls.

Ordinary ColumnGraph captured-prefix handoff controls (#5338):

| Control | Required evidence |
| --- | --- |
| `TestNativeOrdinaryGraphAcceptedAcrossCapturedManifestBuild` | A real accepted graph suffix and assigned LSN while the original captured build is held; actual changed-manifest handoff; unchanged held cuts, recipe and receipt identity; all acknowledged rows; original graph completion, checked Close and fresh reopen. Sequential and unchanged-manifest cases are negative controls. The process-exit case verifies the exact acknowledged manifest and rows without an extra pre-exit checkpoint or Close. |
| `TestNativeOrdinaryColumnGraphRecipeAcrossCapturedHandoff`, `TestNativeOrdinaryGraphHandoffKeepsOriginalPromiseAcrossSuccessors` and `TestNativeOrdinaryGraphHandoffFromEmptyManifest` | Private-header advancement authenticates the same original primary/manifest build, schema, basis and prepared producer codec policies; rejects foreign or stale proofs and unproven physical rewrites; retains the immutable recipe and original source-capacity promise through successive, graph-only-prefix and initially empty-manifest handoffs. These are guard controls, not substitutes for the public witness. |
| `TestNativeGraphPreparationRejectsChangedCapturedSources` and `TestNativeGraphPreparationRefreshRetainsCleanupFailure` | The preparation guard distinguishes physical-basis drift from a logical document-generation conflict. The error classifier permits only exclusively stale leaves through wrapping and joins, preserving mixed cleanup errors. These component assertions do not establish a public interleaving during preparation or execution of its one-refresh branch. |
| `TestNativeOrdinaryGraphPreassignmentSourceChangesHaveNoEffect` | Stages a graph with the original census/admission/canonical payload, then performs a real public checkpoint or logical row insertion before committing it. The original refusal has no assigned/uncertain/installed/accepted result, no WAL sequence advance and no changed recipe or logical publication. After original transaction cleanup, a fresh public rebuild must complete with all rows and checked owner/resource cleanup. This staged control does not directly schedule the automatic wrapper's second attempt; its maximum-two-attempt policy remains source-reviewed. |
| `TestOrdinaryColumnGraphNativeColdHybrid4096` | Original durable 4096/128 geometry, original first Optimize and first cold Hybrid order, stable cold/warm ranks and pack reuse, plus complete retained input comparisons after Optimize, explicit checkpoint and fresh reopen. |
| `TestOrdinaryColumnGraphNativeOptimizeCrashReopen` | Original process exit after successful public Optimize, with exact acknowledged manifest identity, full documents, scalar/text and vector/Hybrid serving from a fresh owner. This is separate from clean Close and from power-loss qualification. |
| `TestOrdinaryColumnGraphNativeCloseRetainsCheckpointFailure` | A maintained fault after the actual final META write on a durable ordinary owner; the original first Close preserves the injected cause, recovery-required sentinel and notification without retry. A fresh process owner recovers every acknowledged ordinary document and the final raw marker. |
| `TestNativeMaterializeDiagnosticRetainsOriginalCatalogFailure` and `TestNativeTypedDiagnosticMarksDeltaOrderAndKeepsFailure` | Original terminal error identity, `errors.Is`/`errors.As` causality, stage discriminator, borrowed-input release and no physical replay or retryable reclassification. |

Private leaf-pack physical handoff controls cover the separate physical
relocation path; they do not replace the captured-prefix controls above:

| Control | Required evidence |
| --- | --- |
| `TestPrivateCOWLeafPackPreservesAcceptedOrdinaryGraphLaptopDiagnostic` | Original concrete native backend, public native target/filler writes, a real partly-live leaf pack and actual manifest relocation; assigned, installed, consumed and WAL-stable graph acceptance before cache adoption; original graph completion, exact acknowledged contents, held old reads, checked Close and reopen. The callback must still be held after graph acknowledgement; both original operations join before qualification. This instrumented graph-only control is not a joined dictionary witness and remains distinct from the historical CI interleaving. |
| `TestLeafGenerationPackPrimaryNormalizationKeepsAcceptedTransition` | Natural SYSTEM-only pack on an explicitly PRIMARY-backed owner, an unchanged decoded DATA base, actual accepted normalized roots and exact producer transition in both success and accepted-error cases; once-only original Close outcome is distinct from completed physical cleanup. |
| `TestCOWLeafPackCombinedRefreshKeepsBothAuthorities` and the `TestCOWMaintenanceDictionary*` controls | The same installed BEFORE/AFTER snapshot pair and optional dictionary reader reach both live/frozen physical refreshes with the leaf-pack transition; mismatched authority refuses, nil scope remains absent, and unwind/partial edges preserve original errors and cleanup custody. These component controls are not public joined dictionary/graph evidence. |
| `TestLeafGenerationPackTransitionFollowsPrivateAcceptance` and `TestLeafGenerationPackTransitionUnownedPublicationHasNoAuthority` | Exact original backend/index/snapshot endpoints, actual accepted install and accepted-error outcome, allocation-free validation, retained old values, and rejection of closed/foreign/reversed/intervening bases. Unowned, declined and preacceptance outcomes cannot mint leaf-pack authority. |
| `TestNativeLeafPackGraphRefreshPreservesCompleteSourceAndOldViews`, `TestNativeLeafPackGraphRefreshRejectsStaleSource` and `TestNativeLeafPackGraphRefreshKeepsReplacementAndRequiresProof` | Privately admitted header advancement preserves recipes, original capacity, every older source and old views; successive transitions and partial-admission refunds; stale/schema/unassigned/zero/unsupported source rejection and unchanged full-replacement zero base. These are component guards, not public overlap evidence. |

Keep the existing private-pack concurrent-WAL/held-cut, accepted-error, GC
convergence, fallback and deferred-fallback controls. Run affected controls in
normal and race modes, retain every failed attempt and require actual named
test execution with no skips. Source review alone is not passing execution.

`TestNativeColdBootstrapPreservesPhysicalRebase` covers a separate cold-import
boundary. After real close/reopen, it stages one original native transaction,
performs one public online vacuum, and proves physical pager/root movement with
unchanged logical identity before committing exactly once. It checks the accepted
catalog pairing, subsequent physical refresh, held old views, acknowledged values,
command identity, checked original Close and fresh reopen. Cold/no-move and
published/move arms are controls. A cold unrelated raw-write/checkpoint arm must
also compose despite advanced applied LSN. This deterministic defect does not
identify the missing guard from the historical intermittent service failure.

Run the component controls and the public subprocess/lifecycle controls normally
and with the race detector. Keep each source-bound command, exit status and
original failure output. Authored coverage is not an execution result, a passing
guard control does not establish the public overlap, and a public overlap result
does not retrospectively attribute the unobserved #5332 refusing guard. Preserve
the original accepted-build failure-custody, publication-cut, finite-admission
and recovery-required controls alongside this table.

```sh
go test -count=1 ./TreeDB/collections \
  -run '^(TestNativeOrdinaryGraphAcceptedAcrossCapturedManifestBuild|TestNativeOrdinaryColumnGraphRecipeAcrossCapturedHandoff|TestNativeOrdinaryGraphHandoffKeepsOriginalPromiseAcrossSuccessors|TestNativeOrdinaryGraphHandoffFromEmptyManifest|TestNativeGraphPreparationRejectsChangedCapturedSources|TestNativeGraphPreparationRefreshRetainsCleanupFailure|TestNativeOrdinaryGraphPreassignmentSourceChangesHaveNoEffect|TestNativeMaterializeDiagnosticRetainsOriginalCatalogFailure|TestNativeTypedDiagnosticMarksDeltaOrderAndKeepsFailure|TestNativeOrdinaryGraphDiagnosticDistinguishesStaleBasis)$'
go test -count=1 ./TreeDB/documentservice \
  -run '^(TestOrdinaryColumnGraphNativeService4096|TestOrdinaryColumnGraphNativeColdHybrid4096|TestOrdinaryColumnGraphNativeOptimizeCrashReopen|TestOrdinaryColumnGraphNativeCloseRetainsCheckpointFailure)$'
```

`BenchmarkOrdinaryColumnGraphNativeLifecycle4096` is a separate public successful
lifecycle cost control. It holds native durable mode, 4096 documents, 128 per
request, one writer and original finite limits fixed. It records elapsed time,
allocation bytes/counts and phase-boundary process heap samples for seed,
Optimize and explicit Checkpoint, plus the existing COW publication/handoff,
checkpoint and finite-accounting counters. Complete documents, serving, graph
completion, original Close, physical-pin cleanup and fresh reopen are validated
outside the timed phases. A post-Close GC sample includes the retained expected
input and process/runtime caches; it is not a per-graph retained-heap estimate.
Use a freshly compiled binary and process for each fixed `-benchtime=1x` sample;
measure process peak RSS externally, compare the identical benchmark overlay
against an exact source-bound baseline, and retain failed samples as failures.
This control neither forces the captured overlap nor establishes a speedup.

The [#5338 execution and review record](../evidence/native-columngraph-handoff-5338/README.md)
retains original command output, source bindings, cost observations and unresolved
validation failures. Its local partial race output is distinguished from the
completed hosted race checks; neither replaces required current-head CI.

`TestCOWSuccessorBasisWorkspaceReuseAndCutOwnership` covers opportunistic
successor scratch reuse across short-lived cuts, owned output, checkpoint
handoff and final basis/DB teardown. `TestCOWSuccessorBasisWorkspaceFiniteAdmission`
covers refusal and retry without unadmitted backing.
`TestCOWSuccessorBasisWorkspaceDoesNotWaitForSharedBlockDecoder` holds only the
generic decoder mutex while a cold compressed successor reads. The unchanged
`TestCOWRetainedReadersOwnPhysicalScratch` also holds the basis mutex and checks
point, successor and iterator progress through their independent paths. The
dictionary-leaf fixture includes successor fallback on the exact caller cut.
`TestCOWSuccessorWorkspacePublicGetAtAndHistory` exercises resolved public
`no_wal_fast/cow_ordered` GetAt with real checkpointed inline/pointer histories,
concurrent readers and checkpoint handoffs, plus exact-key and prefix iterators.
The associated diagnostic benchmark and predeclared A/B boundary are documented
in [successor workspace diagnostics](../benchmarks/cow-successor-workspace-5214.md).


`TestCOWPhysicalLeafCacheActivationAndCapturedCuts` exercises actual COW public
point and owned successor reads of real logged leaves, then the same captured
native entry path. Enabled/disabled and raw/Snappy fixtures retain old/current
owned outputs across checkpoint; existing cache counters prove hits without new
read-side stores. `TestCOWPhysicalLeafCacheRequiresVerifiedRecordAndInspection`
requires the first write-origin entry to undergo full record CRC verification,
keeps failed verification untrusted, checks exact captured file/identity and
scratch, and preserves record inspection even after a verified cache hit.
`TestCOWWarmSeekUsesMappedLeafInspection` warms a real reopened dictionary
leaf. A checked public seek then records one verified decoded-cache hit and one
mapped inspection. `TestCOWWarmSeekRetainsMappedLeafAcrossCheckpoint` exercises
the old mapping through a held cut after publication of a newer value. The
corruption controls exercise the same pinned record on deliberately unmapped
fixtures. `TestCOWLeafInspectionNoMappingUsesReadAt` covers budget denial and
disabled writable mapping, including on Windows.
`TestCOWLeafInspectionTruncatedRecord` writes short fixtures before opening them
and checks positional error parity, including the full read of a short payload
and a writable remap whose address range crosses EOF.
`TestLeafPageReadCacheVerifiedRecordUpgradeExistingOnly` covers byte mismatch,
maintenance disablement, eviction, caller isolation and no miss population.
The existing raw/native workspace lifetime and pointer checkpoint/maintenance
controls continue to cover decoder policy, original admission, retained bases,
Close and cleanup. These controls do not replace original public mixed-workload
performance or durable-version correctness qualification.


Dictionary leaf cache policy is covered at three levels.
`TestSnapshotDictionaryPolicyCredit` and
`TestLeafPageDictionaryPolicyDoesNotSynthesizeCredit` check complete successful
decode certificates, componentwise caller limits, zero/partial policy refusal,
overwrite/reset and bounded
slot accounting. `TestCOWNativePackedDictionaryCompatibleCachePolicy` and
`TestCOWNativeDictionaryCacheBidirectionalPolicyAndConstruction` exercise real
maintained packed dictionaries with 64 MiB canonical and 512 MiB native limits.
The latter uses a genuinely smaller physical construction owner and two real
dictionary segments: compatible warm owned-page copies avoid dictionary capture;
a forced-cold stricter policy refuses that owner's insufficient resource bound.
Construction resource counts are not reusable decoded-page policy dimensions.

`TestStandaloneNativeDictionaryCachePolicy` writes 100,000 actual BSON documents
through `OpenStandaloneServer(command_wal_relaxed)`, with the maintained 8 MiB
leaf generation size knob to bound fixture preparation. After original-owner
sync and checked Close, `OpenBackend` performs real public maintenance planning
and packing with side-store dictionary publication. Two standalone reopen cycles
identify the collection root, exact target leaf in a newly packed file and
nonzero dictionary, then assert public `Collection.Get` cache hits, exact BSON and
independent owned output. All maintenance precedes the read assertions. This is
activation/correctness coverage; it makes no performance or memory claim.
Real generation packing tests skip on platforms without exact retained-parent
namespace and cross-parent no-replace promotion support; such skips do not
qualify dictionary cache activation.

`TestOrdinaryLeafRotationRetainsExactManifestThroughReopen` uses ordinary
public cached BSON writes after a maintained pack. It proves a non-idle leaf
rotation and ties the reached row's raw pointer to both physical slots, their
immutable manifest identities and digests, and the first public plan after
reopen. It also checks zero dry-run deletions, agreement of backend and cache
authority after that call, the typed BSON payload, and checked Close.
`TestOrdinaryLeafManifestPublicationRoutes` checks queued and inline publication
after a pack. It checks producer refusal, queued activation refusal and exact
namespace rollback, inline pre-meta retry, predecessor-slot retention, and
unchanged-revision reuse without new manifest syncs on a steady write.

`TestOrdinaryLeafManifestWALRefusalStopsNextWriter` refuses manifest sync after
the raw command frame has been appended. It exercises both optimistic and
serialized batches on both publication routes. In the serialized case a
separate observer acquires the durable gate while the writer is still in
cleanup and verifies that the handle already requires recovery. Reopen replays
the single assigned command.

`TestInlineLeafManifestCompatibilityFollowsDurableOutcome` exhausts retries
before the meta write, then checks that Close restores the predecessor's
compatibility manifest. It also checks recovery of the successor when durable
publication completed before visible installation failed.

The [COW publication contract](cow-cache-publication.md) requires evidence from
actual public `MemtableMode="cow_btree"` dispatch in all three production
profiles. Internal foundation/read-owner checks alone do not qualify the mode.
`cow_cache_contract_test.go` keeps the cache dirty and checks capture rotation
counters and pinned visibility. `cow_public_contract_test.go` exercises public
owned reads/successors/iterators, early capability refusals, point batches,
explicit sync and checkpoint/close/reopen. Acceptance must bind their results
to the tested source; a gated Open is a failing route, not a passing skip.

Additional integration gates are:

- Deterministic preparation/preappend/preswap barriers across two shards, final
  staged/live/frame/replayed RID/revision identity and concurrent accepted writers.
- Reader progress during private preparation and durability pauses; `no_wal_fast` sync
  and checkpoint/admitted-writer/flush lock progression.
- Captured-prefix chunking, one final backend publication, late history/same-ts
  writes and physical tombstones; accepted-plus-error and handoff-admission
  refusal keep the exact receipt and retry only handoff.
- Actual forced-pointer/dictionary producers, old read cuts across GC/rewrite,
  partial preparation cancellation and deferred exact-once unlocked cleanup.
- Snapshot/iterator Next/Seek/Close and DB-close races, finite pending batches,
  read workspace/codec backing, retention plateau/refusal/drain/resume.
- Direct COW process-crash cuts and separately labeled modeled stable-image
  power-loss cuts around dependency sync, index/seal/meta publication and reopen.

Construction tests in `caching/cow_*_test.go`,
`internal/valuelog/cow_*_test.go`, `internal/dictdb/read_definition_test.go`,
`db/bounded_read_owner_test.go` and `tree/owned_iterator*_test.go` provide focused
mechanism witnesses. Reconcile their hashes with each candidate's changed
inputs; earlier packets do not certify later checkpoint/public/recovery edits.

```sh
GOWORK=off go test ./TreeDB -run '^TestCOW' -count=1
GOWORK=off go test -race ./TreeDB -run '^TestCOW' -count=1
```

Cost evidence compares identical N/2N dirty fixtures at fixed shard/source limits
in append_only, btree and COW, with the same production profile and instrumentation.
Include acquisition/read/release, changed-operation preparation, returned-record
scans, B/op/allocs, tails, checkpoint/sync and pinned/retired/drained memory.
Retain source/toolchain/module/binary/host/seed identities and anomalous runs.
Report no RSS quota, whole-process zero-allocation or production speedup from
internal reserve/lookup witnesses. C4 owns sustained public qualification and
any recommendation to promote the mode.

## External MVCC COW read admission witnesses

`TestC3COWStoreReadersProgressDuringPreparedGroup` retains the actual public
Store/group-writer preswap window across all three production profiles and
inline/forced-pointer values. GetAt and IterateVersions finish on the old cut
before writer release; the fresh complete-group/history oracle follows. Its
bounded functional observation is not an ops/sec measurement.

`TestC3CapturedCutMaterializesOutsideFloorAdmission` pauses point seek or iterator
construction after capture, applies same-ts replacement, late history and a
logical tombstone, then advances the floor before resuming. Forced-pointer cases
also checkpoint, rewrite and GC while the Store read cut remains pinned.
`TestC3GroupAdmissionCapabilityAndACK` discriminates resolved atomic capability
from broad legacy successor-method presence and verifies floor exclusion through
the admitted write. `TestC3ReadCutFailureAndClose` and
`TestC3ReadCutCapacityRefusalHasNoFallback` preserve admission/storage/Close errors,
release pinned ownership and resume after finite refusal.

`TestManagedHistoryFloorAdvancePreservesOpenCut` covers all three production
profiles with inline/forced-pointer records, out-of-order timestamps, an old
iterator through floor advancement/deletion/checkpoint, later writes above the
floor, and reopen. `TestManagedHistoryTombstoneAnchorCrashOrder` terminates a
process after floor persistence and each single-record durable deletion,
verifies the anchor survives until hidden values are gone, and resumes pruning.
`TestManagedHistoryPruneCapturedCutReleasesAdmission` pauses reverse iterator
construction after capture and requires a foreground write ACK before release.
These replace the former COW prune refusal witness; they do not establish a
bounded duration for a whole pass or a Q32 primitive-work limit.

`TestC3COWSuccessorFallbackCompletesBeforeQueuedDBClose` exercises physical
tombstone and retained disk fallback with inline/pointer values. Its captured
source pause or held-admission helper seam proves actual DB Close queued its
exclusive read gate before allowing the internal merge to finish. Bounded joins
and final zero retained cut/charge receipts cover the synchronous merge lifetime.

Run the changed package and public COW contract/lifetime/race tests on frozen
inputs. The [standalone benchmark](../benchmarks/cow-c3-read-5076/README.md)
compares the identical fixture on baseline/candidate with matched profiles,
inline/pointer values and legacy controls. Its ordinary concurrent calls measure
bounded call overlap; the preswap test establishes phase-specific read progress.
Neither substitutes for full C3 maintenance or sustained C4 qualification.

## Additional implementation witnesses

`TestOuterLeafOrdinaryAdditiveProducerInventory` covers ordinary optimistic,
forced serialized, and physical build-group publication with multiple real
within-apply rotations and an empty current lane. It requires zero fresh-load
candidate scans, inclusion and stable frontiers for created/current identities
before registration consumes them, unchanged logical pointer counts, exact
projection for overwrite/delete/range-delete, retained snapshot bytes, and
checkpoint/clean-close/reopen pointer bytes.
`TestBuildValueLogRefDeltaProducerInventoryErrors` rejects created/current
snapshot errors while preserving pager/untrackable eligibility. Existing
`TestOuterLeafCommitFailsClosedWhenReportedSegmentCannotRegister`,
`TestOuterLeafPointerCommitFailsClosedForUnreportedSegmentWithoutRefreshScan`,
`TestDurableRootPublicationRejectsUnregisteredCanonicalValueLogPath`,
`TestDurableRootRecoveryRetainsAndReplacesBothSlotDependencyClosures`,
`TestLeafGenerationGC_DryRunRetainsOlderRecoverableRootGeneration`,
`TestLeafGenerationGC_RetiresPinnedGenerationUntilSnapshotCloses`,
`TestCompactStoragePrunesDeletedLeafGenerationsAfterGuardRelease`,
`TestBackgroundStorageCompaction_SmallReclaimToBand0WithResidualDebtDoesNotBackoff`,
`TestVlogGenerationPeriodicGC_RespectsQuietWindowAndEmptyPrecheck`, and
`TestValueLogGC_IncrementalParityWithFullScan` retain ownership of registration,
recovery-slot, pin, and GC safety checks. The tests establish correctness and
path selection; same-harness native sync-load and ordinary guardrails remain
required for performance acceptance.

Prepared no-index JSON semantic-stream insertion is covered by
`TestPreparedInsertOverlapsOrderedCommit` (batch N+1 prepares while N is held
before publication, with no early acknowledgment),
`TestPreparedInsertSortedValuesAndReopen` (caller-order IDs, sorted retained
and typed values, caller-buffer reuse, one-shot commit, durable reopen),
`TestPreparedInsertAbandonBoundsAndLateConflict` (oversized admission,
abandonment, duplicate precedence, and authoritative late conflict),
`TestPreparedInsertCheckpointBeforeCommitAndReopen` (private prepare across a
sibling ordinary write, checkpoint, and durable reopen),
`TestPreparedInsertValueLogBlockPointerSurvivesReopenAndGC` (persistent block
pointer and GC reachability), `TestPreparedInsertCrashRecoveryCuts` (observed
WAL sync before durable acknowledgment and WAL/asset/applied-LSN cuts during
commit, plus queued root-installation cuts under checkpoint),
`TestPreparedInsertFallsBackBeforeUnboundedDeclaredRowExtraction` (unsupported
scalar type uses ordinary insertion), and
`TestPreparedInsertRejectsMismatchedCapturedSchema` (commit-time catalog
validation), and `TestPreparedInsertThreeAggregateSpecsRemainEligible`
(the JSONBench five-column, three-metadata-spec target stays on the prepared
path without assigning a part identity).
`TestPreparedInsertNearRowLimitHighEntropy` (fixed 16,384-row high-entropy fixture within the 10 MiB source-slot budget),
`TestPreparedInsertRejectsTypedPrebuildWithoutCredit`, and
`TestPreparedInsertLongIDsRejectCommitReserveBeforeWAL` exercise bounded
admission and assert resource rejection before LSN
assignment (`TestIngestFiles_LargeBatchPreparedAndPipelinedSeal` additionally exercises prepared batches above 16K rows with pipelined seal receipts; parallel Parquet ingest and SQL `COPY FROM '*.parquet'` are verified in `TreeDB/collections/ingest_parquet_test.go` and `TreeDB/sql/copy_from_parquet_test.go` across row, hybrid, typed-column, and document collections, covering type/nesting parity, decimal/INT96 bounds, leaf-level projection, 8-row-group parallel `-race` scaling, bounded open-file cleanup, reopen durability, and fail-closed SQL security gates). The stream quota tests cover rare-path growth and compressed/raw
block capacity. These focused tests establish the checked limits; the strict
incremental-byte envelope still requires the encoder and typed/aggregate
allocation-site audit described in the prepared-insert memory gate.
`BenchmarkPreparedInsertPublicPath` compares ordinary, prepared serial, and
one-ahead public insertion with the real WAL/publication path. These tests do
not replace the JSONBench real-data load and query comparison.

Within-domain physical home packing: `TestDomainHomePackingKeepsCommunitiesV1`
is the interleaved-community regression; `TestHomePackingBoundResponseAndRetainedReuseV1`
checks bound requests, hostile responses, exact capacity and persisted homes
across overlap variants. `TestHomePackingPinnedKaHIPV1` optionally executes the
pinned native solver, including repeatability and empty/single-pack cases.
`TestM0MaterializeByteBoundedMembershipReopensDisposableClone` retains non-striped homes
through materialization/reopen. `BenchmarkDomainHomePackingV1` compares the
100K-row packing/validation allocation boundary, excluding the separately
measured solver and serving. These are construction checks, not qualification
of the real-data serving improvement required by #4775/#4753.

The global all-level spherical router is distinguished from the historical
leaf-only model by `TestRouterGlobalBudgetRetainsInternalCenters`,
`TestRouterGlobalBudgetDegenerateUnderfill`,
`TestRouterGlobalBudgetApportionment` and
`TestRouterGlobalBudgetCanonicalSiblingQuotaIdentity`. These cover retained
parents, repeated provenance, global conservation, structural underfill and
canonical sibling/quota identity across clustering seeds.
`TestVectorPartitionRouterV3HierarchyBudgetAndDurableNodeIdentity` exercises
actual published records/reopen, roots-first scoring, atomic child-group budget
stops, typed pre-score exhaustion with no partial routes, and charged exact
scans. `TestVectorPartitionRouterV3ConcurrentPinnedSearch` checks shared-owner
search.
Existing manifest/lifecycle, live-index and production public-backend tests
continue to own checkpoint/reopen, source changes, pin/deletion and stable-ID
merge behavior. These are correctness tests, not scaling qualification.

`TestCollectionVectorIndexCloseCosineRerankIsStableWithFilterAndLiveDelta`
proves that materialized FP32 cosine reranking preserves close-vector order and
filtered/unfiltered distance parity, with zero distance for an identical live
delta.
The vectorops cosine tests and `TestVectorIndexCosineCloseVectorsRetainDistanceAndDiversity`
cover normalized-difference arithmetic, scale, close-vector ordering and graph
construction diversity.

Point FP32 reconstruction: `TestTypedColumnPointFetchDoesNotExpandFP32Part`
checks four public results against 128/1024-row parts without whole-column FP32
union expansion. `TestTypedColumnPointFP32OwnershipAndBounds` checks constant
requested-row decoder allocations, owned results, overwritten source bytes, and
invalid row/payload/locator rejection. `TestTypedColumnPointReadAtRetainsVectorsAcrossGenerations`
forces real read-at scratch reuse across base/replacement generations and checks
deletion. Descriptor/primary-ID setup is still part-sized; these are not whole
public-request constant-allocation claims.

Complete current source-vector diagnostics: `TestColocatedAuditPopulationOnlyDecodeV1`
is a capability-absence semantic red against the predecessor decoder.
`TestFixedPeerColocatedAuditCurrentAuthorityV1` exercises initial and final
population attachments through authenticated diagnostics on all four real Raft
voters, retains legacy six-witness compatibility, and refuses actual extra,
missing and same-count stale vectors outside the witness IDs. Its concurrent
follower-apply test refuses changed-state receipts without an FSM/admission lock
cycle. `TestVectorSourcePopulationCurrentProjectionV1` covers current inserts,
deletes, replacements, fixed-D column projection, signed zero, exact inspection
exhaustion, bounds/overflow and cancellation; `TestVectorSourcePopulationRetainedJSONV1`
covers inline retained JSON and invalid/missing/nonfinite/zero-cosine vectors,
including exact source-record and total-byte bounds.
`TestVectorSourcePopulationDirectoryV2` requires real pointer-backed current
primary entries and exact descriptor-plus-vector bytes, with one-byte and
physical-work refusal controls. `TestVectorSourcePopulationJSONPointerRefusesV1`
refuses non-column JSON pointers before value-log payload decoding.
`TestVectorSourcePopulationEmptyV1` proves an empty typed collection without
requiring an unused manifest or asset.
`TestVectorPopulationPhysicalIteratorCancellationV1` cancels skipped tombstone
work before a visible callback exists. `TestPeerPopulationAuditPreMarshalBoundV1`
checks conservative encoded accounting and oversized/partial-plan refusal.
Existing `TestBufferedRootRunsIterator*`, `TestTypedColumnPoint*` and
`TestVectorFromJSONFieldMissingAndInvalid` remain affected helper controls.
`BenchmarkPopulationLegacyColocatedPlanGuardV1/{validate,decode}` uses the
retained six-original-outcome/four-ID plan with no population attachment; it
guards only existing admission/decoding work, while the real-Raft legacy audit
control above covers authenticated current-FSM behavior.

`BenchmarkVectorSourcePopulationProofV1/{512x128,10000x128}` reports scan time,
B/op, allocs/op, charged source/asset bytes and physical inspection units.
This is explicitly untimed diagnostic overhead, not serving speedup or capacity
qualification; #4250 owns actual all-voter resource/lifecycle acceptance.

`TestTypedGraphPublicFoldControlRootPolicy` uses the public command-WAL durable
opening helper with native leaf generation enabled. Default, fast, and compressed
control policies cover fold followed by an ordinary typed replacement, exact
held/current full fetch, and ordinary wrapper close/reopen/re-Ensure.

`TestTypedGraphPublicEmptyLifecycle` exercises empty Ensure, filtered/unfiltered
search, insert, delete-all/fold, held-owner fetch, ordinary reopen/re-ensure and
reinsert with identical M2/M16 schemas and zero canonical-row reconstruction.
The internal empty prepared-cache seam still rejects without retaining a holder;
public empty cutover releases its obsolete keeper without closing held owners.
`TestTypedGraphPublicEmptyFoldLateKeeper` pauses a nonempty fold's captured-cache
build across a second empty fold and checks the late keeper is also released.
`TestPreparedSearchInvalidationReplacementBuild` checks exact-old invalidation
neither waits for nor removes a newer building entry, while broad invalidation
still waits for installation and closes the replacement.

`TestColumnAssetLifecycleIdentityUsesImmutableCatalog` verifies that pin and
registry admission and snapshots use one immutable catalog identity rather than
mutable handle metadata. Concurrent typed upsert and Dense reads after vacuum
are covered by `TestServiceTypedFreshUpsertConcurrentDenseAfterColumnGraphBuildAndVacuum`.

`TestColumnAssetLifecycleSharedCopyBudgetCountsRecords` checks the common
pre-copy budget across input refs, pin records, and registry records, including
exact fit and exhausted-budget rejection. `TestTypedGraphPublicFinalWarmBarrierCancellation`
checks cancellation while the final Ensure/Fold warmer waits on the actual
storage barrier. `TestTypedGraphCapturedCacheCanceledWaiterPreservesBuilder`
checks that a canceled coalesced waiter leaves the other builder's keeper valid.
`TestTypedGraphColdManifestScanCancellation` cancels on the second periodic
context check in a real multi-interval manifest preflight and preserves the
existing over-budget error translation.
`TestPreparedSearchBuilderBarrierCancellation` holds the actual storage barrier
while public warm/buffered callers build exact and quantized prepared state,
then checks cancellation, cache cleanup, and healthy nil-context retry.
`TestVectorPartitionStorageReadBarrierConcurrentReadersAndWriterExclusion`
verifies shared concurrent read-owner barrier admission, writer preference,
queued-writer reader cancellation, and `tryVectorPartitionStorageBarrier`
exclusion. `TestDenseNormalizedV4RouteIdentitySQ4RoundTrip` and
`TestDenseScorePlaneV2SQ4RoundTripAndLegacyRejection` cover normalized-v4 SQ4
(`QuantizedVectorCodecSQ4`, codec tag `2`, `(dimension + 1) / 2` byte
accounting) across route identity and diagnostic v2 score-plane proofs while
preserving legacy v1 `scalar_u8`-only validation.

Explicit typed graph serving: `TestTypedGraphPublicSameOwnerServing` covers public
ensure, typed mutation, same-owner filtered search/full fetch, fold, independent
manager and normal reopen. `TestTypedGraphPublicServingPressureAndOptions` covers
owner lifetime, unsupported controls and fail-closed missing metadata;
`TestTypedGraphPublicEnsureCancellationAndFailedAdmission` covers held-barrier
cancellation and rejected writes after partial setup. `BenchmarkTypedGraphPublicServing`
includes public acquisition/filter/search/full fetch/Close with a live suffix and
tombstone at 128/1024 rows. It is bounded diagnostic evidence, not final Minima
throughput qualification. `TestTypedGraphLifecyclePublicMutationAndReopen`'s
`serving_crash_reopen` cases enable public Ensure before acknowledged
insert/replace/delete/reinsert, exit without Close/Flush, then ordinary-open and
re-ensure for filtered/unfiltered same-owner search/full fetch. Indexed canonical
JSON extraction stays zero; the old unconfigured compatibility cases remain.
`TestTypedGraphPublicEnsureStaleCapturedKeeper` pauses after captured resources
exist but before cache installation, interleaves another handle's public fold,
and checks conflict, exact keeper accounting/pin release, accepted suffix and
held old-view readability. These do not prove power-loss or foreground fold
availability. See [serving admission](typed-asset-maintenance-1788.md#explicit-typed-column_graph-serving-admission).

`TestTypedGraphPublicFoldPublicationAvailability` exercises public filtered
search/full fetch and replacement after physical install but before checkpoint,
including an old held view. `TestTypedGraphPublicFoldPostInstallAckCrash` blocks
publication seal writes, acknowledges a public replacement after fold install,
exits without Close, and proves ordinary replay from the pre-fold base plus latest
same-owner filtered full fetch with zero indexed JSON extraction.
`TestTypedGraphPublicFoldPostCaptureSuffixAndDebt` covers replacement, delete,
reinsert and a growing-base insert during construction, exact logical/pending
costs and unchanged attempted-output debt at install.
`TestTypedGraphPublicHealthyEnsureConcurrentOwner` forces acquisition between
drain and storage capture while unchanged Ensure holds schema admission.
`TestTypedGraphPublicFoldStateInstallConflictFencesWrites` injects a derived-state
CAS conflict after physical apply, asserts public write rejection, then explicit
Ensure recovery. These are deterministic correctness gates, not latency targets
or power-loss qualification.

`TestTypedGraphFoldRetiresSiblingKeepers` exercises warmed idle handles from the
same and separate managers, keeper release after fold, independent old-view
fetch, and refreshed public search. `TestLeafGenerationPackRelocationFollowsAcceptance`
forces actual collection-root packing through success, a pre-acceptance error,
and an accepted meta-wait error; it checks exactly-once relocation completion,
the visible root coordinates, and value preservation before fail-closed error
handling. These are lifetime/publication tests, not memory-peak evidence.
`TestTypedGraphPublicEnsureLateSiblingKeeper` pauses the first, still-unregistered
sibling warm across a nonempty fold, checks exact keeper-accounting release and
held-reader preservation, and keeps a same-base suffix-only control warmed.
`TestTypedGraphPublicFoldReclaimsWholeGenerationsWithoutPack` observes actual
whole-dead generation files and a no-op pack, requires public Fold to remove
those files, and checks current filtered search/materialization plus reopen.
The `TestLeafGenerationMaintenanceLimits*` cases reject oversized directory,
pager, manifest, and recoverable-snapshot inputs before indexing/GC work, inject
growth between plan and actual pack snapshot, and retain successful admitted
packing/GC plus reopen coverage. They verify per-phase footprint admission, not
a cumulative I/O quota.

`TestLeafGenerationPackAllocatorsUseInstalledSequenceAuthority` records the
floor-39 split-allocation regression and requires pack and live reservations to
produce 40 then 41 from one authority. The repeated db and caching allocator
tests require unique, monotonic, in-range reservations under concurrency and
retain exhaustion behavior. `TestCommandWALLeafOwnerSharesPackSequenceAuthority`
and `TestCommandWALLeafOwnerStablePrepareSharesSequenceAuthority` require the
production replay-inline owner to share the same authority with ordinary and
stable pack preparation, including the existing CommandWAL RID namespace.
`TestLeafGenerationPackSharedAuthorityInterleavesLiveChildAndReopens`
pauses at deterministic copy completion, creates a live lane-255 child, then
checks distinct IDs, unchanged live-child identity, successful no-replace
promotion, value readability, checkpoint, and clean reopen. The unsupported
owner tests install through the normal record-length/lane wrappers and require
both ordinary copy and stable preparation to fail before their staging-directory
creation seams are called. Existing promotion-authority tests continue to own
collision identity and no-replace cleanup coverage.

`TestRecoverableColumnAssetReplayStrictFloor` checks exact excluded identities,
strict equality retention, namespace mismatch, and disabled-floor behavior.
`TestRecoverableColumnAssetReplayFloorUnknownAuthority` checks missing/zero and
incompatible authority plus WAL-off rejection. `TestTypedGraphWorkEpochRepeatedMaintenance`
exercises eight real typed write/fold/GC cycles, reads every captured fallback
asset afterward, and reopens the same native directory with an unapplied typed
replacement command. These are bounded maintenance/replay gates, not a claim of
whole-database storage plateau or public mutable Minima activation.

`TestPrepareColumnPhysicalAssetRowsTypedGenerationPlacement` checks isolated
same-generation insert/update/delete/retry outputs, typed-image alignment, one
close/sync epoch, and rejection of an out-of-range deletion generation.
`TestPrepareTypedAssetFailedPrefixRetry` retains failed sync bytes unchanged while
retrying into a fresh file. `TestTypedSourceSecondStageOutputFailure` checks
second-stage failure preserves the old row/root and normal replay atomically
installs a separate output with complete reachability. `TestTypedGraphFoldProcessCut`
also requires complete bounded cleanup after each real process cut and reopen.
`TestTypedGraphWorkEpochEmptyDeniedOutput` proves actual fold byte denial before
first write leaves unchanged authority and can renew after zero-byte cleanup.
`TestColumnAssetGCEmptyConstructionPin` protects a live creator then reclaims
after release; `TestColumnAssetGCEmptyReferencedOrChanged` rejects referenced
emptiness and post-plan growth. `TestColumnAssetGCEmptyNonregularAndQuarantine`
preserves directories, symlinks, unknown names, and explicit empty quarantine.

Allocator tests `TestColumnAssetAllocatorReusesExhaustedHint` and
`TestColumnAssetAllocatorSmallCompleteBoundary` cover cold/exhausted hints and
fully occupied bounded ID selection. `TestColumnAssetAllocatorReusesOnlyAfterReaderAndExactGC`
holds a mapped reader, performs exact cleanup after release, then reuses the ID
at the same generation with checksum rejection of a stale ref.
`TestColumnAssetAllocatorHoleCollisionAndConcurrent` covers occupied nonregular
entries and concurrent exclusive creation. These are not public serving qualification.

Existing generic
producer tests keep their prior file placement and sync expectations. The eight
real maintenance cycles also assert equal-width retained column bytes stay below
the warm-cycle ceiling (further reclamation may shrink them) and cross-generation
mixed row debt stays bounded; pager/WAL growth is separate.

## Minima native-path contract (#4615)

`TestTypedGraphContiguousProjectionWorkspace` checks the internal synchronous
borrow, capped slice capacity, unchanged input, fixed allocation count, and
unchanged noncontiguous/reordered/error behavior. Allocation-only checks follow
the existing non-race convention; semantic checks still run under race.
`TestTypedGraphFoldConstructionWorkspaceAdmission` rejects overflow/degree,
planning and reciprocal logical workspace excess before graph allocation, while
admitting the existing 16K/M16 limits without treating EF as an allocation count.
These checks do not certify a process-wide heap bound or activate public serving.

`minima-native-execution.md` defines the target, not current mutable graph
support. `TreeDB/cmd/treedb_rag_benchmark/minima_bounded_test.go` and the existing
`TestMinima` suite check versioned bounded fixtures, frozen full-manifest
compatibility, rejection of measured native proof, and diagnostic-only
qualification boundaries, completed lifecycle evidence, and process-lifetime
high-water consistency. Native semantic counter validation belongs with its
actual producers in #4619; M0 cannot qualify any native proof. The Python `test_minima*runner.py` suites and
`scripts/bench_minima_qualification_test.sh` cover actual runner and bounded
process execution. The runbook records their commands.

Existing collection command-WAL indexed staging, typed-column replay without
checkpoint, and mutation-asset tests establish reuse boundaries. They do not
certify the future typed Minima overlay; #4616–#4619 must add typed admission,
replay, snapshot, fold/crash and public-route tests as those features land.

`TestStableLogicalObligationNamespace*` checks empty namespace replacement on a
shared physical token, unrelated-namespace retention, scope normalization and
copy ownership, malformed/overlapping scopes, missing/stale obligations, and
declining the whole-field completeness certificate. The DB
`TestCaptureDurableRootNamespaceScopeCannotBypassAppendFallback` covers empty
namespace registration alongside append evidence. The service
`TestServiceColumnGraphCrossCollectionClosure` exercises A→B→A rebuilds with a
held read view, current full fetch and ordinary reopen. The existing deferred
maintenance lifecycle/manager/crash tests remain regression gates.

`TestVectorIndexRebuildDrainsRawBarriersBeforeMutation` covers ordinary and
normalized, empty and populated rebuild capture/publication without barriers
under mutation ownership. `TestVectorIndexRebuildCheckpointPublicationHandoff`
forces checkpoint raw ownership during construction, proves unrelated raw
writes are not blocked by construction, and checks unchanged-source publication,
changed-source rejection and ordinary reopen. Normalized public search after
reopen additionally requires supported prepared-holder/namespace authority.
`TestVectorIndexRebuildReleasesRawWhileMutationIsBusy` forces mutation contention
at capture and final publication; unrelated raw commands must still progress.
`TestVectorIndexRebuildTextV2DocMapRace5921` verifies physical-rewrite handling
and fail-closed boundaries: text-v2 docmap-only online value-log rewrites during
construction and in the pre-`writeMu` window (`case3a`, `case3d`, plus
`installTypedGraphFold` refresh in `case3e`), bounded retry and exact-identity
owned-segment cleanup on physical primary rewrites (`case3b`, `case3f`), bounded
retry exhaustion without CommandWAL frame append (`case3c`), logical-write
rejection between retry attempts (`case3g`), and fail-closed non-retry rejection
for concurrent logical inserts/updates/deletes (`case4`).

### Internal mutable graph consumer (#4617)

`TestTypedGraphOverlay*` covers checked base/current lineage, insert/replacement/
delete visibility, cumulative physical bounds and the still-gated public route.
`TestTypedGraphInverse*` covers the optional mapped inverse, coordinate/LSN
validation, corruption and handle lifetime. `TestTypedGraphLocatorVisitorOwnership`
checks the shared borrowed lookup boundary and unchanged owning public results.
`TestTypedGraphReadOwnerDoesNotWaitForImmediatePublication` checks admission and
public search while an immediate writer is paused before publication, including
cold/stale local entries and a cold sibling handle.
`TestTypedGraphReadOwnerReusesExactLocalCatalog` proves warm owner and public
normalized SQ8/full-fetch calls do not persistently reload the catalog.
`TestTypedGraphReadOwnerRejectsStaleOrIncompleteLocalCatalog` covers pager,
system-root, commit, missing-base/roots and base-schema invalidation with a
single cold repair.
`TestTypedGraphReadOwnerCatalogMatchesPublishers` separately compares current
roots and captured base metadata/root maps to direct persistent loading after
initial build, upsert, delete, fold and rebuild.
`TestTypedGraphReadOwnerRetriesPublicationChangedDuringCapture`,
`TestTypedGraphReadOwnerInstallationGapWaiters`, and
`TestTypedGraphReadOwnerCloseWakesPublicationWaiter` cover coherent capture,
publication-gap notification, cancellation, and Close without polling or spins.
`TestTypedGraphPreparedFilterFinalIntersectionAndBounds` preserves complete
512/513/1,000/4,096/4,097 classification and large-leaf/small-intersection behavior;
`TestTypedGraphPreparedFilterDispersedQuality` supplies a separate 50,000-row
exact-oracle/ANN-recall engine diagnostic, not final Minima qualification.

`TestTypedGraphBaseFilter*` covers immutable predicate ownership, bounded current
binding, eligibility transitions, shadow overfetch, new IDs, output from the
current pin, closure and independent readers during publication. The separate
representative suffix residency test reports logical payload and signed GC heap
measurements without equating them. `BenchmarkTypedGraphBaseFilterBindingBoundaries`
separates cold setup, bounded binding, warm query and actual new-pin reads;
write/ack and final materialization are explicitly excluded from that benchmark.
Existing `TestNativeScalarPlanCache*` remains an affected guardrail for shared
scalar scanning. The maintained admission tests keep the suffix experimental
and distinguish the already-supported base-only prepared-pack route.

No public mutable serving/fold/crash readiness follows from these tests. M3 owns
installation and bounded lifecycle; M4/M5 own the final application evidence.

### Typed indexed-write substrate (#4616)

The collection `TestTypedMinima*` tests exercise an 8-D FP32 typed column,
three typed-row strings, two scalar indexes, and text postings:

- `TestTypedMinimaAdmissionValidation`: mismatched carriers/counts, invalid
  strings/vectors, duplicate IDs, and retained-field overlap reject.
- `TestTypedMinimaInsertAndReplay`: unsorted batch IDs, reconstructed output,
  scalar/text parity, and zero column-publication document extraction through
  command-WAL replay.
- `TestTypedMinimaGenericMutations`: existing update and delete APIs maintain
  indexes immediately after typed admission, without an explicit caller flush.
- `TestTypedMinimaReplacementReplayAndNoop`: replacement/no-op semantics,
  reusable caller buffers, changed scalar/text values, and typed update replay.
- `TestTypedMinimaInFlightPublicationMutation`: replace/delete while an asset
  publication is paused; old text postings must not survive the mutation.
- `TestTypedMinimaUniqueAdmission`: duplicate unique values and conflicting
  replacements reject without changing the prior indexed row.
- `TestTypedMinimaAdHocRuntimeAdmission`: separately registered document-based
  vector runtimes reject typed admission rather than introducing a JSON path.
- `TestTypedMinimaUnsupportedScalarSibling`: the new retained-payload/scalar
  capability does not broaden unsupported sibling storage layouts.
- `TestTypedMinimaReplaySemanticValidation`: schema and typed-value mismatches
  fail replay projection validation.
- `TestTypedMinimaVectorOnlyReplay`: vector-only schemas with no index, multiple
  indexes, or a column name distinct from its field path survive replay rather
  than being misclassified as the legacy single-index projection API.
- `TestTypedMinimaCrashAndPublicationCuts`: explicit `command_wal_durable`
  admission, subprocess exit after acknowledgement, pre-append failure, and
  post-sync ambiguity followed by normal reopen. Assigned command LSNs must be
  accounted for even when the append call returns an error.
- `TestTypedMinimaCatalogPostSyncAmbiguity`: collection creation classifies a
  post-sync failure using the actual published intent and recovers on reopen.
- `TestTypedMinimaAmbiguousMutationNotRetried`: commit ambiguity takes precedence
  over a wrapped retryable mutation error, preventing duplicate execution.

The frame-copy replay fixtures preserve a checkpointed catalog and replay subsequent
command frames through normal open. They prove command replay, not modeled or
physical power-loss survival. The subprocess exit case is `process-crash`
evidence; neither it nor an injected sync cut is physical power-loss proof.
Typed vector authority and asset readback do not
by themselves prove mutable prepared-graph serving or the Minima service route;
those remain #4617–#4619 gates.

## 0. Durability Evidence Taxonomy

Durability evidence uses exactly one of these labels:

| Label | What it proves | What it does not prove |
|---|---|---|
| `clean-reopen` | data is readable after an orderly close and normal public reopen | crash or power-loss survival |
| `process-crash` | data is readable after abrupt process termination while the OS/kernel remains alive | loss of volatile kernel/device state |
| `modeled-power-loss` | a deterministic stable-only image, with volatile bytes and unsynced directory mutations discarded, is accepted or rejected through normal public `Open` as specified | physical block-device behavior outside the model |
| `block-device-power-loss` | the guarded device fault harness removed volatile device writes and recovered through normal public open | behavior on devices/configurations outside the recorded harness |

`os.Exit`, SIGKILL, subprocess termination, and failure to call `Close` are
`process-crash` evidence. They are never described as power-loss evidence.

### 0.1 Deterministic stable/volatile oracle

`TreeDB/internal/powerlossoracle` is shared test infrastructure. It maintains
separate process-visible and stable bytes, inode-aware names, file-sync
promotion, and directory-sync promotion for create/rename/unlink. `Crash`
discards volatile state. `MaterializeStable` writes only stable bytes reachable
through stable directory entries. Materialization necessarily creates new host
file IDs, so the model carries the captured file and directory identities into
that image through a scoped, test-only physical-object adapter. The adapter is
keyed by the recreated object's native identity, not by pathname: retained
handles and aliases follow the object, while a later path replacement does not
inherit the old identity. `internal/powerlossreopen.Stable` installs that view,
passes the directory to normal public read-write or read-only `treedb.Open`,
then releases it after close; it does not invoke recovery internals.

The canonical cut-point enumeration command is:

```sh
GOWORK=off go test ./TreeDB -run '^TestPowerLossOracleEnumerateCutPoints$' -v -count=1
```

Failure output includes `seed=3674` and the stable cut-point name. The command
enumerates cuts before/after dependency append, userspace flush, dependency
file sync, new-file directory sync, index-data sync, durable-root-record write,
meta write/sync, applied-LSN advancement, WAL/asset unlink, and deletion
directory sync. The stable identifiers `before-publication-seal-write` and
`after-publication-seal-write` bracket the exact `DurableRootRecordV1` page
write. The following index sync makes that record and its COW closure stable;
only the later alternate-meta write and sync make it recovery-selectable.

The full-index mapped-write barrier uses the pager's existing platform policy:
Linux requires one retained-file data barrier rather than a preceding `MS_SYNC`
per dirty chunk; flush-only and non-Linux mapped-range fences remain required.
`pager.TestDirtyChunkSyncRetainsFlushAndRetriesStableFileBarrier` checks selective
flush bookkeeping without a file barrier, exact retained-file identity, one file
barrier per durable attempt, restoration after a failed barrier, and byte readback
after retry. Existing `TestSyncIndexDataWithStableFile*`,
`TestSyncPagesWithStableFileUsesPinnedIdentityAfterPathReplacement` and
`TestFlushDirtyChunksFromRetainsLowerChunksForFinalSync` cover retained handles
after close, nil-target cut ordering, path replacement and final dirty drainage.
These guards do not count mapped syscalls or prove physical power-loss survival.
An external Linux syscall comparison must show durable dirty-chunk `msync` calls
on the prior source and none on the revised source, while flush-only calls still
issue them. The crash-image oracle, platform CI and matched unprofiled load and
checkpoint campaigns remain separate acceptance gates.

`db.TestRebindDurableRootSnapshotV1PreservesBothSlotsAndExactTargetIdentity`
proves that ordinary copied dependencies fail before explicit snapshot rebind,
a cut immediately before the first rebound-meta write leaves the installed
index byte-for-byte unchanged, both distinct slots recover afterward, the older
slot remains usable when the newest meta is corrupt, and a later byte-identical
dependency replacement is still rejected.
`db.TestDurableRootPublicLayoutDictionaryDependencyReopenAndNewestSlotFallback`
proves that a main DB resolves a transitive dictionary identity against the
public sibling `dictdb` layout and falls back when only the newest slot's exact
dependency identity is replaced. `raftfsm.TestRaftSnapshotV1*` exercises rebind
through the production archive installer, including value-log pointers and side
stores.

### 0.2 Bounded adversarial crash-image generation

`powerlossoracle.GenerateVariants` expands a registered cut into a bounded,
deterministic set of legal partial writebacks. The committed limit is 256
images per cut. Generation fails closed when a requested family is unknown,
inapplicable, silently omitted, or would exceed that limit. Logical resource
IDs, cut occurrence, family, and format boundary determine stable variant IDs
and seeds; host paths and input/map iteration order do not. Stable ID ordering
also gives balanced deterministic sharding through `ShardVariants`. Every
generated variant carries one of the ledger result categories, and generation
fails when an applicable family has no declared expected result.

The registered families cover the synced baseline, target-meta-only and
one-missing-dependency ordering controls, file-data/directory-namespace
mismatches for newly created names, complete writeback, old-live-page reuse,
and torn format-aware ranges. The generator recognizes meta, root-record,
freelist, and index-page labels, rejects unknown labels, duplicate selectors,
and ranges outside actual declared changes. The current public-Open integration
witness exercises a real changed meta checksum boundary. Freelist and
index-page labels have generator coverage only unless a production cut
registers their corresponding changed bytes. The #3679 publication-seal event
now exposes the root record's exact index-file page range as such a production
boundary. A witness must register that range in its `CutSpec` before claiming
public-reopen coverage for a torn root-record image.

Every generated image used by the integration witnesses is materialized and
passed to normal public `Open`. A single image can be replayed without a host
path by copying its exact `TREEDB_POWERLOSS_CUT_ID`,
`TREEDB_POWERLOSS_VARIANT_ID`, and `TREEDB_POWERLOSS_SEED` values into the
recorded test command. `TreeDB/testdata/power_loss_counterexamples.json` is the
machine-readable invariant ledger. Schema v2 separately records the declared
contract result, the observed public-Open result, and any allowed exact named
invariant or typed `errors.Is`/`errors.As` sentinel. Replay package, test, cut,
variant, and seed are structured fields from which the shell command is
generated. A code-owned real-witness registry is checked bidirectionally, so an
entry cannot disappear or be added only in JSON. Validation also fails when
requested family coverage or the maximum changes. A resolved entry remains in
the retained inventory with observed equal to expected and no known violation.

The focused generator and ledger command is:

```sh
GOWORK=off go test ./TreeDB/internal/powerlossoracle ./TreeDB -run 'GenerateVariants|ReplaySelector|CounterexampleLedger|AdversarialNewFileNamespaceMismatch|CounterexampleNewMetaMissingClosure' -v -count=1
```

Verbose output reports generated image count, generation runtime, peak
materialized temporary-image bytes, family coverage, and committed-fixture
shard balance. These measurements bound test-harness cost; they are not
production throughput evidence.

`TestProductionWitnessRegistryExactlyMatchesCanonicalPolicy` is the independent
producer-side coverage gate for DUR-03 #3677. Its handwritten 16-row registry
points to package-local tests that execute the real producer-owned capture
paths; a separate literal 20-row registry keeps adjacent, rebuildable, legacy,
and separate-durability fields negative. `TestAllKindAuthorityGeneratesStableTargetAndAllButOneVariants`
maps the same 16 fields independently into the #3717 generator and proves the
deterministic 19-image shape: synced baseline, target-meta-only, sixteen
one-missing-dependency images, and full writeback. That generator test does not
materialize or reopen those 19 images through public `Open` and does not by
itself prove that a root candidate consumes the captured resource sets; the
#3679 publication and public-open integration witnesses own that proof.

### 0.3 Counterexample-to-conformance map

Counterexamples use real production calls and bytes. Every generated image is
classified through normal public open/read as an exact old root, new root,
suffix discard, typed sentinel, or successful-open named corruption. A model
invariant such as missing namespace durability may coexist with an old-root
public outcome; the ledger keeps those facts orthogonal. Known deviations pass
only when the exact registered witness reproduces its structured violation, so
they do not keep the branch red while the production graph is in progress.
Later children update these stable test names rather than duplicating them.

| Stable scenario | Current counterexample | Positive-conformance owner |
|---|---|---|
| `TestPowerLossOracleCounterexampleNewMetaMissingClosure` | resolved: DATA publication writes target meta after its closure is stable; explicit V6 PRIMARY stages capsule and banks before their combined file fence, with DATA and external-file dependencies already stable; incomplete candidates fall back | DUR-09 #3679 |
| `TestPowerLossOracleCounterexampleRecoverablePageReuse` | resolved for synchronous publication: the root-reuse admission fence prevents reuse from racing older-root capture, and both durable slots retain their exact COW generations | DUR-04 #3678 and DUR-09 #3679; maintenance horizon remains DUR-08 #3681 |
| `TestPowerLossOracleCounterexampleRelaxedCommandFrameMissingRID` | relaxed command-WAL external-RID replay applies a checksum-valid frame with a missing RID | DUR-05 #3718 |
| `TestPowerLossOracleCounterexampleSourceDeletionBeforeStableCoverage` | resolved for activation: cleanup retains the command-WAL source until AppliedCommandLSN coverage is stable; complete cleanup convergence remains downstream | DUR-06 #3680; convergence remains DUR-07 #3682 and DUR-08 #3681 |
| `TestPowerLossOracleCounterexampleChunkedSyncIntermediateRoot` | resolved: cached Checkpoint and sync boundaries publish only the complete final root, never an intermediate chunk | DUR-06 #3680 |

`TestPowerLossOracleFixtureInventoryReopensStableOnly` covers inline values,
`ValueLog.PointerThreshold=1` forced pointers, forced outer leaves, combined
value pointers plus outer leaves, multi-lane value-log configuration, and
segment rotation. Every fixture is checkpointed, captured, materialized from
stable state only, and reopened through normal public read-only `Open`.

Publication metadata reuse (#4627) has additional production DB witnesses:

- `TestDependencyManifestV1DeterministicMultiPageRoundTrip` checks that reference
  preparation allocates no pages and matches actual materialization, including
  the last legal page interval, rejected overflow, and a partial sink failure.
  `TestDependencyManifestV1ReferenceEmptyAndNil` distinguishes a valid manifest
  with no entries from an uninitialized manifest and preserves nil-sink errors.
- `TestStableResourceSetDependencyManifestEncodingReusesRetainedEntries` bounds
  cached assembly allocations to payload/reference storage, and
  `TestStableResourceSetDependencyManifestSurvivesCoalescingAndRelease` checks
  immutable metadata after coalescing and last-pin release. The multi-page
  round trip also checks constructor/accessor ownership and normalization errors.
- `TestDurableRootMetadataReuseLowPlacementAndFallback4627` holds an old
  snapshot through publication, verifies bounded-fixture high-water stability
  and low metadata/auxiliary placement, decodes both slots, and reopens the
  exact older slot after corrupting the newest meta.
- `TestDurableRootMetadataReuseMultipageManifest4627` reuses a two-page,
  24-dependency manifest and verifies all values after ordinary and fallback
  reopen.
- `TestDurableRootMetadataReuseProcessCut4627` exits without `Close` before a
  reused seal write and after acknowledged publication, then validates the
  old/new tuple and both retained slots. This is process death, not a substitute
  for the power-loss oracle's stable-writeback permutations.
- Freelist-level `4627` tests cover capability-derived free capacity, observed
  auxiliary claim races, arbitrary-sink rollback, real pager failed-tail gaps,
  low placement sizing and bounded search starvation. They do not prove every
  workload plateaus: requests larger than a fitting chunk retain tail fallback.
- Metadata sizing rejects impossible runs without allocating and leaves a
  losing claimant's staged state intact. Emission retains the freshly copied
  selected path but isolates dirty siblings; success and partial-write failure
  tests verify retained branches' identities, checksums and contents unchanged.
- The vacuum M0 fixture manufactures explicit retired user-tree debt with
  fixed append-only compactions, recorded in its parameters. Its minimum 50%
  reclaimable-page and 40% shrink checks must not depend on metadata leakage.
- `TestWriteRebuiltDurableRootsV1ExcludesSuccessorReachablePages` verifies that
  `appendRebuiltDurableRootV1` structurally excludes every page reachable from
  the successor's user root, system root, collection roots, and dependency
  directory from `older.pages` retirement while still retiring strictly
  older-only pages at `older.CommitSeq`.
- `TestVacuumIndexOnlineRebuiltSlotRetirementAndFallbackRecovery` covers online
  vacuum rebuilt-slot retirement and identical-slot root sharing across four
  recovery states: (1) distinct-slot fallback protection after corrupting
  `MetaPage1ID` (fallback `MetaPage0ID` recovers user and collection data with
  retired older-only pages protected in `FreelistRetired`), (2) post-supersede
  promotion from `FreelistRetired` to `FreelistFree` and physical page reuse
  across subsequent commits and clean reopen, (3) shared-slot fallback recovery
  after identical-slot DATA online vacuum and `MetaPage1ID` corruption (valid
  independent `DurableRootRecordV1`, freelist, and manifest/directory), and (4)
  crash recovery between final sync (`index.db.new` + `index.db.new.ready`) and
  index file swap for the shared-slot path (pre-swap rollback to original
  `index.db`, mid-swap roll-forward to the shared-slot replacement, and fallback
  reopen after `MetaPage1ID` corruption).

Pure scenario-validator unit tests under
`TreeDB/internal/powerlossoracle/scenario_test.go` cover durable acknowledgement
loss, relaxed non-suffix loss, invalid selected roots, and key-state mismatch.

The oracle asserts complete old-or-new roots, full dependency/pointer closure,
freelist/live-page disjointness, contiguous command replay, durable
acknowledgement survival, relaxed suffix-only loss, and no early source
deletion. Production packages do not import the oracle model. They emit only
coarse durability-boundary events through `internal/durabilitycut`; when no test
observer is installed the seam is an atomic load and nil branch, with path
collection skipped.

## 1. Pointer Durability and Reopen

Invariant:
- Value pointers survive close/reopen and still resolve correctly.

Coverage:
- `TreeDB/reopen_verify_test.go`:
  - `TestReopenVerify_WALOn_Checkpoint`
  - `TestReopenVerify_WALOn_WriteSync`
  - `TestReopenVerify_WALOn_Checkpoint_CompressionModes`
  - `TestReopenVerify_WALOff_NoJournal`
  - `TestReopenVerify_IndexColumnarLeaves`
  - `TestReopenVerify_AdaptiveLeafEncoding_MixedEncodingPages`
  - `TestReopenVerify_InternalBaseDelta_WALOn_Checkpoint`
  - `TestValuePlacement_PerDomainThreshold_ReopenDurability`

- `TreeDB/caching/vlog_compression_off_grouped_test.go`:
  - `TestVlogCompressionOff_ChooseRawWriteK_UsesGroupedFrames` verifies
    compression-off raw grouping across WAL-off benchmark/ingest (`MaxFrameK`,
    4 MiB payload ceiling for 256 KiB values, `limits.MaxRecordSize` clamp,
    explicit `valueLogDictCurrentK` override), live `leaf_vlog` cap, durable
    byte-target sizing, and external command-WAL mode.
  - `TestVlogCompressionOff_LargeBatchRespectsMaxRecordSize` writes 128 × 1 MiB
    values with WAL disabled and `ValueLogCompressionOff` and verifies readback
    without `valuelog.ErrRecordTooLarge`.
  - `TestVlogCompressionOff_GroupedFrames_ReopenGCCompactVerify` exercises
    grouped uncompressed frames across reopen, `ValueLogGC`, `CompactStorage`,
    and `IntegrityVerify` corruption detection for both `leaf_vlog` and
    forced-pointer `value_vlog`.
- `TreeDB/caching/vlog_raw_read_amplification_test.go`:
  - `TestValueLogRawFrames_DurableSizingAndFallback` checks persisted raw grouping
    for ordinary and queued planners, small/mixed/oversized values, configured
    byte targets, explicit off and auto raw selection, missing-dictionary and
    writer-capability fallback, exact reads after writer close/reopen, and
    checksum rejection of changed persisted payloads. It also characterizes the
    separate auto block-bootstrap rejection policy, which can persist raw frames
    exceeding the chooser-selected raw byte target.
- `TreeDB/caching/vlog_compression_selector_test.go`:
  - `TestChooseValueLogRawWriteK_ExternalCommandWAL` applies the byte bound when
    external command-WAL durability disables the cached journal.
  - `TestChooseValueLogRawWriteK_WALOffRawPolicyUnchanged` preserves ingest K.
  - `TestChooseValueLogRawWriteK_LiveLeafLogCapsGroupedFramesForColdReads`
    preserves the dedicated leaf-lane cap.
  - `TestVlogCompressionSelector_AutoIncludesAndSelectsMinLZ` verifies
    `BlockCodecMinLZ` candidacy and Pareto selection in `ValueLogCompressionAuto`.
  - `TestVlogCompressionSelector_MinLZAdaptive16KiBDictCutoff` verifies the
    16 KiB adaptive dictionary-preference cutoff against fast no-dict MinLZ.

- `TreeDB/raw_frame_command_wal_test.go`:
  - `TestPublicCommandWALRawFrames_DurableGrouping` uses the public command-WAL
    durable profile, syncs a forced-pointer 4 KiB raw batch, checks persisted
    records hold one value per frame, and verifies exact values after reopen.
  - `TestPublicCompressedFrames_OrdinaryGroupingReopen` checks mixed-size
    auto/balanced frames through ordinary public writes, checkpoint, close and
    reopen in command-WAL durable and no-WAL fast profiles, including owned
    rereads and oversized singletons.
- `TreeDB/caching/vlog_block_read_amplification_test.go`:
  - `TestValueLogBlockFrames_BoundedOrdinaryPayload` checks actual decoded-byte
    bounds, pointer order and emitted-K counters through direct, worker-prepared
    and queued ordinary block paths, including raw compression rejection.
  - `TestValueLogBlockFrameBoundary` covers exact/empty/mixed/oversized payloads
    and K ceilings; `TestValueLogBlockRawLimitEligibility` preserves excluded
    leaf/template/retained and explicit compression-policy paths.
  - `TestAppendValueLog_RestoresWriterPolicyAfterBoundedHandoff` injects a
    competing same-lane policy change at a variable-span handoff and checks the
    resumed batch's mode/codec/keep policy and pointer order. The fake writer
    controls the interleaving; this is not a physical scheduler timing proof.

## 2. Recovery Coherence

Invariant:
- Open-time recovery replays commit logs coherently and cleans replayed logs.

Coverage:
- `TreeDB/recovery_spec_test.go`:
  - `TestCrashRecovery_WALReplayIsCoherent`
  - `TestCrashRecovery_DeleteRangeReplaysCorrectKeys`
  - `TestCrashRecovery_DurabilityTiers`
  - `TestRecovery_RIDJoinReplaysValueLog`
  - `TestRecovery_MultiLaneOrdering`
  - `TestRecovery_PartialCommitBatchIgnored`
  - `TestRecovery_TruncatedCommitLogRecord`
  - `TestRecovery_TruncatedValueLogRecord`
  - `TestRecovery_MissingDictFails`

Evidence label: `process-crash` for subprocess/`os.Exit` cases and
`clean-reopen` for orderly reopen cases. These tests are not
`modeled-power-loss` evidence.

## 2.1 Active Command-Frame V2 Recovery Boundary

Invariant:

- V2 durability class and canonical RID-fence bytes decode strictly; V1,
  unknown classes/versions, malformed fences, and complete dependency defects
  fail closed.
- Complete and terminal compressed V2 segment records fail closed with the
  typed unsupported-compression error; a torn compressed payload is never
  interpreted as an uncompressed identity header.
- The highest complete durable frame or barrier establishes the horizon.
  Defects through it cause no mutation; only one relaxed suffix above it is
  discardable.
- Physical repair is reverse-LSN, directory durable before anchor truncation,
  retryable at every registered cut, and read-only inspection is non-mutating.
- Production command-WAL append and reopen use only V2 when
  `command_wal_v2` is active; V1 requires a pre-alpha rebuild.

Coverage:

- `TreeDB/internal/commitlog/command_frame_v2_test.go`
- `TreeDB/internal/commitlog/testdata/command_wal_v2_*.hex`
- `TreeDB/db/command_wal_v2_classification_test.go`
- `TreeDB/db/command_wal_v2_physical_test.go`

The physical suffix-repair test captures real stable models immediately before
and after the first non-anchor dependency-file sync, then materializes both
through #3717 `powerlossoracle.CutSpec` stable variant IDs and retries from a
fresh directory scan. Separate deterministic cuts cover non-anchor sync,
unlink, deletion-directory sync, and final anchor sync. This is crash-model
unit evidence for the physical repair boundary. Public activation coverage is
provided by the command-WAL durable-prefix tests.

## 2.2 Publication Readability

Invariant:
- Published commit state exposes roots, system-root collection catalog metadata,
  value-log pointers, snapshots, and `AppliedCommandLSN` as a readable state
  tuple. Bounded pre-commit catalog EOF is retriable; post-commit readability
  failure is commit-ambiguous.
- The #2026 local closeout state is final after #3382: collection catalog
  publication/readability, forced-pointer value-log readability, current-writable
  value-log read barriers, nativewire forced-pointer publication, and external
  nativewire YCSB diagnostic evidence are covered locally. Distributed HA,
  read-index/snapshot/rejoin, and routing/fanout remain owned by #3044, #3045,
  and #3046.

Coverage:
- `TreeDB/docs/spec/publication-readability-3245.md`
- `TreeDB/collections/publication_readability_test.go`:
  - `TestCollectionCatalogEOFInsertBatchPreCommitRetryUsesCatalogLoadFaults`
  - `TestCollectionCatalogEOFInsertBatchRetryExhaustionIncludesCatalogContext`
  - `TestCollectionCatalogEOFInsertBatchPostCommitReturnsCommitAmbiguous`
  - `TestCollectionCatalogRootEOFInsertBatchPostCommitReturnsCommitAmbiguous`
  - `TestCollectionCatalogCachedForcedPointersReadableFromFreshSnapshot`
  - `TestCollectionCatalogCurrentWritableValueLogReadBarrier`
- `TreeDB/caching/vlog_current_segment_readbarrier_test.go`:
  - `TestCachedModeValueLogPointerReadBarrierResolvesBackendRootRead`
- `TreeDB/nativewire/forced_pointer_readability_test.go`:
  - `TestNativewireYCSBForcedPointerPublicationReadability`
  - `TestNativewireYCSBCurrentWritableValueLogReadBarrier`
- `docs/benchmarks/nativewire_ycsb_closeout_2026-06-30.md`:
  - current-head external 100k and 1M nativewire load evidence with zero
    `INSERT_ERROR`.
- `docs/benchmarks/nativewire_ycsb_insert_error_classification_2026-06-30.md`:
  - diagnostic gate with `TREEDB_YCSB_LOG_ERRORS=1`, `-p silence=false`, empty
    stderr, zero raw matches for `INSERT_ERROR`, `EOF`, `ambiguous`, `panic`,
    `fatal`, `ERROR`, and `Failed`, and classification of the invalid
    intermediate artifact as non-current TreeDB publication evidence.
- `scripts/nativewire_ycsb_diagnostic.sh`:
  - reusable diagnostic gate that exits nonzero on detected load failures,
    `INSERT_ERROR`, or raw error-scan matches.

## 3. Value-Log Reachability GC

Invariant:
- Fully unreferenced segments are removable; referenced segments are preserved.

Coverage:
- `TreeDB/db/vlog_gc_test.go`:
  - `TestValueLogGC_RemovesUnreferencedSegment`
- `TreeDB/db/vlog_gc_publication_lock_order_test.go`:
  - `TestValueLogGCDefersForPrivatePublicationAndLaterReclaims` drives public GC
    and private grouped publication through opposing preparation/durable gates;
    it requires conservative refusal, complete publication, retained candidate
    bytes, and physical reclamation by a later real GC pass. The same test
    deadlocks on the original `f906b8a2` implementation.
- `TreeDB/db/recoverable_root_prepared_mutation_test.go`:
  - `TestRecoverableRootSetPreparedMutationRetainsEveryValidation` checks busy
    durable authority and each original captured-basis validation independently.
- `TreeDB/external_recovery_leaf_maintenance_test.go`:
  - `TestExternalRecoveryLeafMaintenanceRetainsAndReclaimsExactCuts` covers
    repeated checkpoint publication with journaling disabled alongside background
    reclamation.
- `TreeDB/ordinary_leaf_manifest_gc_public_test.go`:
  - `TestOrdinaryLeafPublicationAfterUnreachableGenerationGC` drives native
    BSON updates, a held reader, pack retirement and a rotating writer. It
    requires exact successor coverage, the older slot's retained pack and
    manifest, and checked close and reopened reads.
- `TreeDB/db/ordinary_leaf_manifest_test.go`:
  - `TestOrdinaryLeafManifestReachabilityAndOwnership` verifies fail-closed
    coverage for a reachable pack and releases candidate pins after a refusal.
- `TreeDB/db/durable_root_tracker_repair_test.go`:
  - `TestDurableRootCandidateScanRepairsReferenceTracker`
  - `TestDurableRootCandidateScanColdCollectionAttachmentRepairsInvalidTracker`
  - `TestDurableRootCandidateScanAbortPreservesReferenceTracker`
  - `TestDurableRootCandidateScanRejectsMismatchedEvidence`
  - `TestDurableRootCandidateScanDoesNotApplyDeltaTwice`
  - Covers exact empty/nonempty counts, candidate identity, activation ordering,
    reopen, and avoiding repeated fallback scans on subsequent ordinary writes.
- `TreeDB/db/ordered_root_cold_descriptor_test.go`:
  - `TestPublishOrderedRootCommandWALColdBatchDescriptorsAvoidCandidateScan`
    exercises the non-context command-WAL batch route with produced outer leaves,
    external value pointers, descriptor aliases, exact full-scan counter parity,
    checked Close and reopened reads.
  - `TestPublishOrderedRootCommandWALBatchReferenceDeltaWarmRetargetAndAbort`
    checks pointer-count replacement, no redundant warm scan, unchanged live
    counters/roots/sequence after activation failure, and recovery-required refusal
    of a same-handle command-WAL retry.
  - `TestOrderedRootColdDescriptorCoverage` and
    `TestOrderedRootColdDescriptorDeltaGuards` reject unknown output closure,
    implicit root aliases, pointer/malformed descriptors and overlapping ranges.

## 4. Value-Log Rewrite Correctness

Invariant:
- Offline rewrite preserves values while reducing/replacing old segments.
- Physical segment/chunk live bytes include each live record's CRC exactly
  once. All-live sealed outputs have no CRC-only rewrite debt; real dead-record
  spans and recoverable-root retention remain distinguishable.

Coverage:
- `TreeDB/db/vlog_physical_live_bytes_test.go`:
  - `TestValueLogPhysicalLiveBytes_FileSpanOracle`: actual file spans for
    ordinary/grouped, hinted/header-fallback and mixed live/dead records,
    direct maintenance projection, chunk accounting and exhaustive admission.
  - `TestValueLogPhysicalLiveBytes_MemoizedProtectedRoots`: one physical frame
    shared across roots and repeated memoized scans, preserving dedupe counts.
  - `TestValueLogPhysicalLiveBytes_ExhaustiveRolloverReopen`: forced small
    output rollover, retained-root debt, durable-horizon settling, exhaustive
    convergence and checksum-verified reopen.
- `TreeDB/db/vlog_rewrite_test.go`:
  - `TestValueLogRewriteOffline_RewritesAndShrinks`

## 5. Leaf Encoding Density and Regressions

Invariant:
- Prefix/packed/columnar optimizations do not silently regress key density beyond guardrails.

Coverage:
- `TreeDB/node/leaf_density_test.go`:
  - `TestLeafPrefixCompression_IncreasesPageDensity_PointerEntries`
  - `TestLeafPackedValuePtr_IncreasesPageDensity_PointerEntries`
  - `TestLeafPrefixCompression_IncreasesPageDensity_InlineEntries`
  - `TestLeafColumnarPrefixCompression_IncreasesPageDensity_PointerEntries`
  - `TestLeafColumnar_DoesNotReducePageDensity_PointerEntries`
  - `TestLeafColumnarPrefixPacked_PointerDensityWithinTolerance`
  - `TestLeafAdaptiveEncoding_DensityFixture_HighPrefixInline`
  - `TestLeafAdaptiveEncoding_DensityFixture_PointerLowPrefix`
  - `TestLeafBuilder_AdaptiveEncoding_HeuristicDeterminism`
  - `BenchmarkLeafPageDensity`

## 6. Durability/Profile Defaults

`TreeDB/pgwire/copy_durability_test.go` exercises the standalone server's classic
backend through a loopback PostgreSQL client. `TestPGWire_DocumentCopyRootAcknowledgement`
checks physical metadata sync before `CommandComplete` for simple document COPY
and extended row COPY, an ambiguous `ErrorResponse` on an injected seal failure,
and relaxed completion while the metadata write is held.
For both durable successes, the test materializes the stable image captured at
metadata sync, reopens it read-only before closing the original store, and reads
the copied row by key.

`TreeDB/pgwire/copy_json_test.go` verifies streaming `COPY ... FROM STDIN (FORMAT json | ndjson | jsonl)`
into `template-v1` and raw JSON document collections, including q1–q5 style
aggregation queries over COPY-loaded Bluesky fixtures, `ON_ERROR ignore`/`stop`
across JSON and template-v1 encoder errors, duplicate/escaped `_id` handling,
mid-stream collection drop/recreate incarnation checks, `CopyDone` enforcement
for unterminated final lines, and committed-prefix reporting on stop-mode errors.

Authoritative production `no_wal_fast` boundaries (#4980) are covered by
`TestNoWALFastBoundaryDrainsAcknowledgedCollectionBuffers` (separate managers,
indexed/unindexed buffers, checkpoint/maintenance, point/batch/conditional/no-op
sync and clean close reopened from the existing power-loss oracle),
`TestNoWALCheckpointWaitsForIndexedAsyncPublisher`,
`TestCollectionVectorIndexNativeRootCheckpointPersistsDirtyGraph`,
`TestNoWALSyncBarrierDrainAndFailure` (observer/drain outside teardown and failed
drain prevents the later mutation), and
`TestNoWALFastPublicNoopSyncSealsEarlierWrites`.
`TestNoWALReadOnlyConditionalSyncValidatesAfterDrain` preserves read conflicts.
`TestNoWALSyncBarrierDoesNotChasePostDrainWrites` and
`TestNoWALCheckpointCoversPriorCollectionWritesWithoutChasingRefill` bound the
registered-hook frontier. `TestNoWALCheckpointBoundsActiveIndexedAsyncFrontier`
checks prepared-worker completion and durable pre-entry ACKs;
`TestNoWALIndexedAsyncDrainDefersSiblingWorkAndResumesAfterLastWaiter` checks
sibling exclusion, overlapping drains, and deferred work resumption.
`TestNoWALVolatileCollectionAckDoesNotImplyGlobalOrdinaryPrefix` documents the
autonomous-seal limitation across independently buffered ordinary ACKs.
`TestApplyProfile_FastAndExplicitUnsafeCeiling` verifies the benchmark production
fast/explicit unsafe mapping and integrity/mmap resolution.
See [the no-WAL audit](no-wal-fast-audit.md) for source boundaries and existing
reopen/GC/closure-oracle qualification. These checks make no throughput claim.


Invariant:
- Durability modes and profile bundles map to expected policy knobs.

Coverage:
- `TreeDB/vlog_default_threshold_test.go`
- `TreeDB/profiles_test.go`
- `TreeDB/unsafe_options_test.go`
- `TreeDB/force_value_log_test.go`:
  - `TestValuePlacement_PerDomainThreshold_Respected`
- `TreeDB/db/api_test.go`:
  - `TestValuePlacement_PerDomainThreshold_DefaultFallback`

### 6.1 Command-WAL durable-write ordering and syscall ledger

Invariant:
- external value-log bytes pass their required durability boundary before the
  command frame; the complete command frame passes the command-WAL file-sync
  boundary before cached publication; and an empty `WriteSync` covers pending
  value-log lanes before its command-WAL barrier.
- logical append/flush/sync counters remain distinguishable from actual writer
  `write`/`writev`, file-sync, and directory-sync hook counts.

Coverage:
- `TreeDB/db/command_wal_raw_test.go`:
  - `TestFlushCommandWALBarrierOrdersExternalRefsBeforeCommandWAL`
- `TreeDB/db/command_wal_recovery_test.go`:
  - `TestCommandWALCrashAfterFrameBeforeRootPublishRecovers`
- `TreeDB/command_wal_public_test.go`:
  - `TestPublicCommandWALStateShapedDurabilityLedger`
  - `TestPublicCommandWALBatchWriteSyncExternalRefOrderingPhaseStats`
  - `TestPublicCommandWALPointerEmptyWriteSyncSweepsPriorUnsyncedWrite`
  - `TestPublicCommandWALWriteThenDirtyWriteSyncDurabilityLedger`
  - `BenchmarkPublicCommandWALDurableTinyBatchWriteSync`
- `TreeDB/caching/value_log_appender_test.go`:
  - `TestCachingValueLogExternalRefFlusherSyncsRotatedSegments`
  - `TestCachingValueLogExternalRefFlusherAccountsForRotatedCommandFrameSegment`
- `TreeDB/internal/commitlog/commitlog_test.go` and
  `TreeDB/internal/valuelog/valuelog_test.go`:
  deterministic file/directory sync-hook count and rotation tests.

## 7. Maintenance/Compaction Behavior

Invariant:
- Index rewrite/vacuum paths preserve data and handle pinned snapshots safely.
- Online vacuum can skip replacement only for the initial publication of an
  index initialized on this open. A successful call can leave the index in
  place. Only publication of a replacement counts as completed work.
- Online/offline vacuum preserves configured system-leaf placement and binds
  appended leaf resources and their manifest authority in each replacement slot.
- Full storage compaction preserves value visibility, removes reachable debt only
  through the documented lifecycle, serializes backend maintenance phases, and
  keeps cached-mode value-log writers from reusing backend-created segments.

Coverage:
- `TreeDB/db/compact_index_test.go`
- `TreeDB/db/compact_index_sequential_alloc_test.go`
- `TreeDB/db/vacuum_online_swap_test.go`
- `TreeDB/db/vacuum_online_pristine_test.go`
  - `TestVacuumIndexOnlinePristine` checks repeated no-write checkpoints on
    DATA and PRIMARY, actual replacement after a write and after deletion,
    and the value on reopen.
  - `TestVacuumIndexOnlinePristineRejectsRecoveredFallback` rejects a single
    slot recovered after damage to the newer slot.
  - `TestVacuumIndexOnlinePristineCompactStorageRequiresReplacement` keeps
    the two-slot requirement for the CompactStorage index vacuum phase.
- `TreeDB/background_vacuum_test.go` covers successful calls and zero completed
  replacements in `TestVacuumIndexOnlinePristineAccounting`.
- `cmd/unified_bench/main_test.go` checks both scheduled vacuum rows in
  `TestRunBenchmark_VacuumBetweenTests_Smoke`.
- `TreeDB/db/vacuum_system_leaf_policy_test.go`: system catalog warm writes,
  exact manifest membership, and offline swap recovery.
- `TreeDB/db/compact_storage_test.go`
  - `TestCompactStorageHoldsMaintenanceLockAcrossPhases`
- `TreeDB/db/compact_storage_audit_test.go`
  - shared-walk call counts, snapshot-basis revalidation, structural reuse,
    grouped pointer accounting, and legacy planner parity
- `TreeDB/db/leaf_page_read_cache_evict_7153_test.go`
  - stale segment eviction without backing-page fragmentation, full backing
    release on `CompactStorage`, and write-side cache skip for compact
    leaf-page logs
- `TreeDB/internal/valuelog/grouped_frame_cache_budget_7153_test.go`
  - shared grouped-frame cache budget deduplication across layered managers and
    immediate zombie segment cache eviction blocking re-admission
- `TreeDB/caching/grouped_frame_cache_share_7153_test.go`
  - `caching.DB` shared backend grouped-frame cache budget propagation and
    post-`Checkpoint` cache clearing
- `TreeDB/compact_storage_test.go`
  - `TestCompactStorageFullPacksLeafGenerationDebtOffline`
  - `TestCompactStorageCachedDeletesZeroByteValueLogFiles`
- `TreeDB/compact_storage_persistence_test.go`
  - `TestCompactStorageExhaustiveCommandWALRandom4KOffline`: dependency-free
    public durable command-WAL fixture with 32-byte keys, random 4-KiB values,
    synced spread updates, cached-owner close/reopen, and exclusive backend
    Exhaustive compaction with synced phases. Both the 20,000-key characterization
    and original 100,000-key size run two maintenance/GC passes and verify every
    final value plus 10,000 missing keys through independent read-only opens.
    The smaller case also checks partial-phase failure, cleanup, and retry when
    packed dictionary authority is unavailable. Both sizes reproduced the original
    missing leaf-log failure ([#4886 evidence](https://github.com/snissn/gomap/issues/4886#issuecomment-5944232852)).
    On supported Linux, ordinary PR tests run both sizes. PR race repeats the
    20,000-key case; main push, merge-group and manual **TreeDB: vet+test**
    runs also race the 100,000-key case. To run both locally, use
    `go test -race ./TreeDB -run '^TestCompactStorageExhaustiveCommandWALRandom4KOffline$' -count=1`.
    `-short` skips the original size.
- `TreeDB/production_authority_matrix_test.go`
  - `TestProductionAuthorityExecutableCompositeOmissionMatrix` binds the literal
    authority registry to five subprocess witnesses and fails if an invocation
    fails or skips its witness. Required ordinary PR tests still run the complete
    driver. The extra PR root-race invocation is omitted because its subprocesses
    are ordinary, uninstrumented Go tests; the dictdb, templatedb, valuelog, and
    dedicated collections race suites independently run all five witnesses under
    race instrumentation. The unrelated root-race tests are unchanged. Main,
    merge-group, manual TreeDB CI and direct local runs retain the full driver
    replay. No witness or registry assertion was removed.
- `TreeDB/side_store_lookups_test.go`
  - read-only dictionary owners retain lookups without writes; stable capture
    succeeds on supported owners and returns typed namespace refusal without
    authority on reopened read-only Windows owners
- `TreeDB/db/leaf_generation_pack_authority_test.go`
  - dictionary closure lifetime, rollback after partial install, and post-install
    failure cleanup
- `TreeDB/db/leaf_generation_pack_direct_dest_test.go`
  - `TestLeafGenerationPackDirectDestination_PublishAndRollback`: Mode B
    direct-in-destination `O_CREAT|O_EXCL` publication, `LeafGenerationGC`
    reclamation, `CompactStorageFull`, pre-promotion abort orphan cleanup,
    publish-conflict retry cleanup, and reopen key/value parity (run natively on
    `darwin` and with forced `!crossParentMove` on Linux)
- `TreeDB/compact_storage_cached_internal_test.go`
  - `TestCompactStorageCachedAdvancesWritersPastBackendSegments`

## 8. Required Checks for Format/Behavior Changes

When changing on-disk format, replay behavior, or pointer lifecycle:

1. update `TreeDB/docs/spec/storage-format.md` and any affected spec sections,
2. update/add tests in the corresponding invariant section above,
3. run relevant package tests, minimum:
   - `go test ./TreeDB/...`
4. for leaf-encoding work, run:
   - `go test ./TreeDB/node -run '^$' -bench BenchmarkLeafPageDensity -benchmem -count=1`

## 9. Documentation Terminology Integrity

Invariant:
- TreeDB docs consistently describe persistent value-log storage and avoid
  legacy alternate value-store terminology.

Coverage:
- `TreeDB/docs/docs_lint_test.go`:
  - docs terminology lint test

## 10. Cached Reads Include Cached Writes

Invariant:
- In cached mode, snapshots and iterators include writes buffered in memtables and are snapshot-isolated (writes after acquisition are not visible).

Coverage:
- `TreeDB/snapshot_cached_writes_test.go`:
  - `TestAcquireSnapshot_IncludesCachedWrites`
  - `TestAcquireSnapshot_IncludesCachedWrites_ValuePointers`
- `TreeDB/caching/snapshot_test.go`:
  - `TestIteratorSnapshotIsolation`
  - `TestSnapshotGet_PublishedAppendOwnsResultWithoutEntryProbe`: published
    owned reads use one append lookup without an entry pre-read; empty, small,
    and larger-than-scratch results survive caller mutation, later reads and close.
  - `TestSnapshotGet_BackendPublishedMissSkipsEntryProbe`: published backend
    misses use one append lookup without materializing a leaf entry.
  - `TestSnapshotGet_NilReceiverReturnsClosed`: owned nil-receiver reads retain
    `ErrClosed`, distinct from append's nil-receiver miss behavior.
  - `TestSnapshotGetAppend_RootBoundPublishedMissDoesNotFallbackToDefaultRoot`:
    both owned and append reads preserve the pinned root on a miss.
- `TreeDB/caching/snapshot_pool_test.go`:
  - `TestAcquireSnapshot_CachedPathConcurrentAcquireCloseWithWrites`: alternating
    owned and append reads with concurrent acquisition, closure and queued writes.
- `TreeDB/caching/snapshot_owned_read_bench_test.go`:
  - `BenchmarkSnapshotPublishedOwnedRead`: warmed published outer-leaf reads
    through a cached snapshot with an unrelated queued write; owned `Get` and
    reused-destination `GetAppend` allocation costs exclude setup/checkpoint.
    This microbenchmark does not qualify the concurrent generic workload.
- `TreeDB/caching/iterator_cached_writes_test.go`:
  - `TestIterator_IncludesCachedWrites_SnapshotIsolated`
  - `TestIterator_IncludesCachedWrites_ValuePointers`
- `TreeDB/caching/reverse_iterator_cached_writes_test.go`:
  - `TestReverseIterator_IncludesCachedWrites_SnapshotIsolated`
- `kvstore/adapters/treedb/read_snapshot_cached_writes_test.go`
- Unified-bench correctness guardrail: `cmd/unified_bench/read_snapshot_guardrail_test.go` and `BenchConfig.ReadRequireHit`
- `TreeDB/caching/memtable_adaptive_test.go`:
  - `TestAdaptiveMemtableMode_EarlyRotationKeepsSampling`: snapshot, iterator,
    and ordinary rotations retain low-data observation, reach mixed/sequential
    selection, and stop sampling after a sufficient append-only choice.
  - `TestAdaptiveMemtableMode_ExplicitModesDoNotObserve`: fixed modes never
    enable adaptive observation or change mode during rotation.
  - `TestAdaptiveMemtableMode_StartsSamplingWithoutByteWarmup`: small flush
    thresholds and adaptive aliases start observation before any decision.
- `TreeDB/caching/memtable_adaptive_public_bench_test.go`:
  - `BenchmarkAdaptiveMVCCSnapshotCommandWAL`: public MVCC commits and early
    snapshots under relaxed/durable command-WAL profiles, with explicit-mode
    controls, allocation counts, selection proof, and WAL counters.

## 10.1 Target Conditional Raw KV Revisions And Transactions

This section owns the planned verification gates for the target native
conditional raw-KV feature tracked by
https://github.com/snissn/gomap/issues/3420. The feature is not complete until
entry revisions, command-WAL recovery, and conditional transactions are all
implemented on the native raw write/read path.

Invariant:
- Raw KV entry revisions are first-class metadata on the visible entry path.
  They are carried through memtables, batch entries, leaf construction, command
  WAL replay, recovery, and future Raft apply semantics with the value or
  tombstone.
- All write paths share one persisted raw-KV revision domain. Tests must prove
  cached, backend-only, command-WAL, reopen/replay, and future Raft authorities
  seed above the durable revision floor or fail closed before versioned
  visibility.
- A sidecar-per-write metadata tree is rejected for this feature because it
  creates a second hot-path lookup/write and an independent durability boundary.
- Conditional transactions validate recorded point-read preconditions against
  committed intervening writes and commit disjoint writes without serializing
  whole transaction bodies behind a coarse global lock.
- Unsupported range reads and `DeleteRange` inside conditional transactions fail
  closed until deterministic range guards are implemented.

Required coverage:
- `TestRawKVEntryRevisionMonotonicSetOverwriteDeleteReinsert`
- `TestRawKVVersionedSnapshotRevisionStable`
- `TestRawKVEntryRevisionVisibleThroughCachedMemtable`
- `TestRawKVEntryRevisionSurvivesReopenAndCommandWALReplay`
- `TestRawKVEntryRevisionPreservedByLeafRebuildAndCompaction`
- `TestConditionalTxnConflictsOnExistingReadOverwrite`
- `TestConditionalTxnConflictsOnExistingReadDelete`
- `TestConditionalTxnConflictsOnAbsentReadInsert`
- `TestConditionalTxnConflictsOnAbsentReadInsertDeleteCycle`
- `TestConditionalTxnAllowsDisjointConcurrentCommit`
- `TestConditionalTxnRejectsUnsupportedRangeGuard`
- `TestConditionalTxnCommandWALReplayMatchesLiveRevisionContract`
- `TestAdapterReadinessUsesNativeRevisionsAndConditionalConflicts`
- `TestAdapterReadinessCommandWALReopenPreservesRevisionAndFailsClosedConditional`
- `TestResolveOptionsRejectsUnsupportedAdapterFeatures`
- `TestOpenRejectsUnsupportedAdapterFeaturesBeforeCreatingDB`

Required performance evidence:
- `BenchmarkGetVersioned`
- `BenchmarkConditionalTxnReadSet1`
- `BenchmarkConditionalTxnReadSet10`
- `BenchmarkConditionalTxnReadSet100`
- `BenchmarkConditionalTxnReadSet10000`
- Raw write baseline comparison showing entry revision metadata does not add a
  second ordered-root write or lookup per operation.
- Implemented backend benchmarks live in
  `TreeDB/db/conditional_kv_contract_bench_test.go`; they exercise native
  conditional reads and commits and report allocation evidence.

## 10.2 External-Version MVCC Key Codec

Invariant:

- The opt-in external-version codec round-trips arbitrary logical bytes and
  orders physical keys by logical key ascending, timestamp descending.
- Timestamp zero, wrong namespace versions, malformed escapes,
  missing/truncated/extra suffixes, and encoded keys above the uint16 envelope
  fail explicitly before the caller can persist an ambiguous key.
- Namespace, logical-prefix, and exact-key/all-version half-open bounds contain
  exactly their intended version-1 physical keys.
- The codec remains separate from raw TreeDB operations and from
  `EntryRevision`; adding it does not alter existing raw key encoding or the
  on-page entry-revision domain.

Coverage:

- `TreeDB/internal/mvcckey/codec_test.go`:
  - arbitrary-byte and timestamp-extreme round trips;
  - randomized order equivalence against the `(key asc, timestamp desc)`
    oracle;
  - namespace, logical-prefix, and all-version bound membership;
  - malformed/truncated/wrong-version rejection;
  - exact maximum-size acceptance and one-byte-over rejection.
- `TreeDB/internal/mvcckey/codec_fuzz_test.go`:
  - `FuzzRoundTrip`;
  - `FuzzDecodeNeverPanics`.
- `TreeDB/internal/mvcckey/codec_bench_test.go`:
  - `BenchmarkEncode` and `BenchmarkDecode` for allocating and reusable-buffer
    paths;
  - `BenchmarkLogicalPrefixBounds`.

The codec is a new opt-in path, so its performance gate is absolute cost and
allocation behavior rather than a before/after raw-TreeDB result. Existing raw
benchmarks must remain unchanged because no current raw API calls this package.

## 10.3 External-Version MVCC Commit and Point Read

Invariants:

- one `CommitAt` call atomically publishes records at one nonzero caller
  timestamp, with deterministic pre-write duplicate rejection; a singleton
  can use `Set`/`SetSync`, while larger publications use one TreeDB batch;
- puts, empty values, and historical tombstones remain distinguishable;
- `GetAt` returns the newest retained version at or below the read timestamp by
  a direct bounded seek, without collecting version history;
- durable commits use the profile's explicit sync opt-up and survive a process
  crash; relaxed command-WAL ACKs include kernel drain without forced fsync,
  and checkpoint/safe close establishes the profile's later reopen boundary;
- storage failures may leave the whole batch present or absent but never leave
  a visible prefix; malformed records fail with `ErrMalformedRecord`, while
  storage errors wrap `ErrStorage` and their underlying cause;
- raw TreeDB and `EntryRevision` paths do not invoke this opt-in layer.

Coverage:

- `TreeDB/mvcc/mvcc_test.go`:
  - golden overwrite/tombstone/read-before/exact/between/max histories and
    repeated commits at one physical timestamp;
  - multi-key atomicity, duplicate/nil-empty-key rejection, and validation
    before storage write;
  - injected pre-commit, post-commit, and staging failures proving all-or-none
    visibility;
  - malformed envelope and underlying closed-storage errors;
  - durable/relaxed mode gates, checkpoint plus close/reopen, and durable child
    process crash recovery without `Close`;
  - deterministic randomized comparison with an in-memory MVCC oracle;
  - concurrent readers under the race detector.
- `TreeDB/mvcc/mvcc_bench_test.go`:
  - single and 32-key `CommitAt` versus an equivalent direct TreeDB batch;
  - `GetAt` versus an equivalent direct bounded seek at version depths 1, 8,
    and 64, including allocation counts.
- `TreeDB/caching/point_successor_mvcc_test.go` deterministically pauses backend
  snapshot acquisition to check concurrent readers/point writers, retained
  exclusive fences, generic/fallback admission, same-timestamp replacement,
  rotation and partial one-record backend publication. A WAL-admitted writer
  paused before shard apply cannot insert into the rotated generation. A
  physical-delete retry must acquire a fresh view. The raw-delete schedule
  demonstrates why codec shape alone cannot qualify the shared capability.
- `TreeDB/internal/memtable/mvcc_successor_alias_test.go` checks minimum and long
  canonical key aliases across replacement/growth for every table mode; run it
  under the race detector. The minimum key length excludes append-only inline
  entry-slot key backing, which can be pooled during growth.
- `TreeDB/mvcc/point_read_concurrency_test.go` checks Store group admission at
  relaxed and durable public batch publication boundaries. Existing pruning,
  floor, forced-pointer reopen and snapshot suites also exercise the capability.

For lock attribution, observe `treedb.cache.point_successor.mvcc_shared_total`
and the `mvcc_{noncanonical,range_span,physical_delete}_fallbacks_total` counters
alongside existing mutable/queue/backend probe and hit counters. Mutex holder
delay and block waiter delay require matched timed windows and sampling rates;
neither is CPU time or a production latency acceptance measurement. Keep
profile-option changes outside production benchmark acceptance binaries.

The raw regression gate uses unchanged existing point/batch benchmarks from the
same base and head. Because `TreeDB/mvcc` is opt-in and not called by raw APIs,
any repeatable raw-path regression or allocation increase attributable to a
changed row-owning binary blocks closeout.

## 10.4 Retained-Version Iteration and Safe Pruning

Invariants:

- forward scans order `(logical asc, timestamp desc)` and reverse scans order
  `(logical desc, timestamp asc)` while honoring prefix, logical bounds, and a
  read-timestamp ceiling;
- iterators pin one snapshot, copy options and returned bytes, exclude the
  discard metadata key, and surface tombstones plus exact
  visited/skipped/retained accounting;
- the persisted floor is the greatest discardable timestamp: reads at or below
  it and commits at or below it fail, while the floor never moves backward;
- pruning is streaming/bounded, retains the newest value anchor at/below the
  floor, and removes a tombstone only after older versions cannot resurrect;
- durable floor-first interruption can be reopened and resumed idempotently;
  pinned pre-prune snapshots remain readable under the race detector;
- a qualified prune paused after snapshot capture blocks foreground point
  reads and snapshot acquisition until physical deletion completes; batch-only
  adapters retain nonblocking reads/commits/snapshot capture. Floor advancement
  stays serialized, and previously pinned snapshots stay readable.

Coverage:

- `TreeDB/mvcc/versions_test.go` covers directional golden histories, binary
  keys, seek, copied ownership, prefix/bound/read-time filters, tombstones,
  floor rejection/regression, value and tombstone anchors, reopen,
  interrupted-batch restart, idempotence, and concurrent snapshot readers.
- `TreeDB/mvcc/ownership_test.go` checks borrowed inspection without additional
  Value calls or allocations, owned Entry independence through movement/Close,
  owned payload transfer on both successor capabilities, borrowed iterator
  poisoning at Close, eager storage/malformed-envelope errors, and public
  ordinary/forced-pointer output survival after mutation, replacement,
  checkpoint and DB Close. Close clears the decoded borrowed current/key buffer,
  preserving raw Error forwarding, statistics and cleanup-error behavior.
- `TreeDB/mvcc/exact_key_test.go` compares exact-key reads with an unchanged
  generic scan filtered after consuming owned entries: both directions, nonexact
  ceilings, seek, empty/binary keys, logical tombstones, empty values, bounds,
  pinned commit/checkpoint/floor behavior and storage/malformed-record errors.
  It checks codec-maximum bounds without claiming oversized physical keys fit
  a published page. Canonical snapshot sources deterministically drop from nine
  to two on the eight-shard fixture. Malformed/incomplete/oversized timestamp
  suffixes retain `VersionAffinityPrefix`, so stored malformed records cannot
  escape fail-closed decoding through source selection.
- `TreeDB/caching/snapshot_exact_key_test.go` checks newest physical-duplicate
  precedence, physical tombstones, and full-source fallbacks for missing point
  roots, missing queue IDs, retained positional spans and global-root upgrade.
  The public MVCC range-delete test verifies the real full-queue barrier path.
- The same suite pauses prune iterator creation after snapshot capture and
  separately checks qualified foreground fencing and batch-only nonblocking
  reads/commits/iterator acquisition. It verifies old pinned views, completed
  pruning and subsequent durable commits. The cached successor suite reproduces
  retained queue/live40 plus a later backend snapshot after logical tomb80
  deletion, demonstrating why the Store prune fence is necessary.
- `TreeDB/mvcc/mvcc_bench_test.go` compares all-version scans with physical
  encoded-key scans with the same owned key/value output across key counts
  `{64,256}`, version depths `{1,8,32}`, and both directions. Filtered scans use
  depth 16/read timestamp 8 and cover all 128 keys plus all, 100, 10, and 1 of
  512 keys (100%, 19.5%, 1.95%, and 0.195% selectivity). Pruning uses depth 16:
  64-key cases cover 3/16 and 11/16 discard densities, while 256-key cases
  cover 3/16, 7/16, and 11/16. The matrix reports useful/skipped rates,
  bytes/op, allocs/op,
  prune throughput, physical bytes per pruned version, delete-batch write
  amplification, and inspected retained physical bytes/versions per operation
  (`inspected_retained_physical_bytes/op`, `inspected_retained_versions/op`).
  Retained counters include the inspected value anchor and first above-floor
  record; ordered reverse seek bypasses the remaining retained tail. These
  counters measure neither all surviving history nor filesystem reclamation.
- `TestManagedHistoryPruneSkipsRetainedTail` holds eligible work fixed at 32 keys,
  floor 12 and 352 deletes/11 batches while depth grows from 16 to 64. It requires
  416 inspected, 64 retained, 32 skipped records in both cases through the actual
  public native COW/backend route. Persisted pointers, binary/prefix/empty keys,
  out-of-order arrival, all reopened survivors and a retained tombstone, old-cut
  reads through checkpoint, shutdown custody and original-owner release remain
  correctness gates. The separate opt-in measurement reports actual public phase
  cost and memory; counter reduction alone does not establish a speedup.
- `TestPruneRetainedTailInspectionBoundary` checks that malformed eligible values,
  the first above-floor value and a malformed exact-lower key still fail closed.
  It verifies inspected-byte accounting and that an uninspected malformed tail
  remains stored and fails on a subsequent direct read. The existing storage
  error test covers first reads both below and above the floor. This explicitly
  narrows prune's corruption coverage from the prior full-history scan, without
  changing ordinary read validation or the complete survivor oracle.

`BenchmarkVersionIterationExactKey` is the bounded M0 diagnostic for the
public all-version posting-read path, activated through `ExactKey` after M1:
128 populated logical keys over eight
shards, a binary/NUL target, and depths 1/8/64 with non-exact read timestamps.
Its FrozenQueue and PublishedRoot rows exclude fixture creation and checkpoint;
Interleaved includes eight singleton replacements (one per populated shard)
per completed read and holds physical history cardinality constant. All rows
time and charge iterator open, explicit seek, owned `Entry` consumption,
validation/accounting and close. Useful versions are consumed once; the current
physical visited/retained counters include the first version examined at both
open and seek. The benchmark reports these work counters without asserting
their values, allowing equivalent optimized reads to reduce work. Observed and
unobserved rows separately report B/op and allocs/op.
`TestVersionIterationExactKeyFixture` checks the result oracle and verifies cached
versus backend-only public routing. Codec maximum-length coverage remains in
`internal/mvcckey/codec_test.go`; this fixture does not claim every codec-sized
key fits a published TreeDB page.

`SetIteratorDebug` is disabled by default. `TestAcquireSnapshotDebugAccounting`
proves direct cached snapshot calls/cuts are separate from DB.Iterator cuts,
counts all replaced shards plus the newly enqueued frozen records and memtable
`Size()` byte estimates, and checks disabled accounting. Snapshot iterators reuse
`iterator.sources_total` and process-lifetime source/queue maxima; these now
aggregate DB.Iterator and cached Snapshot.Iterator sources. Their separate
`snapshot.iterator_calls_total` denominator counts successful cached iterator
construction. A checkpointed public backend-only snapshot bypasses both cached
entry points, so it correctly records zero cached sources and zero cuts; the
benchmark separately records one public iterator open per completed read.
Source-open counts include empty sources, not only winning sources. Debug cuts
perform O(shards) Len/Size reads of newly frozen tables and atomic additions
under the existing lock, without payload copies, clock sampling or stack walks.
Process heap end gauges and sampled process-lifetime maxima include setup and
unrelated process state; they are not retained-heap deltas or per-operation peaks.
Flush units, apply batches and entries use distinct denominators and stop before
cleanup/checkpoint drain, so outstanding debt remains visible in the end queue.
These diagnostic rows and optional Go profiles cannot establish matched Dgraph
performance acceptance; M0 consumes the accepted #4862 matrix after exact
runtime/harness/workload closure checks and publishes lane decisions separately.

Measurement boundary:

- `BenchmarkMVCCOwnership` measures public GetAt and exact-key iterator
  inspection versus owned collection at widths 8/16/4096/32768 and depths
  1/8/64, with ordinary and forced-pointer routing. Owned collection charges
  its output slice and every Entry copy; borrowed inspection validates the same
  metadata and payload endpoints before movement. Baselines without EntryView
  use Entry, with dispatch once per opened iterator. Both iterator rows include
  identical clock samples for first-entry latency; total ns/op includes complete
  consumption and Close. Existing Filtered rows never call Entry and serve only
  as traversal guards. Ordinary large values may use automatic value pointers.
- Opt-in `TestMVCCRetainedOwnedOutputs` retains 4096 public GetAt results of
  each width after store closure and two GCs, validates every output, and holds
  them through heap measurement with KeepAlive. Use one selected subtest per
  fresh process, identical fixture source on both binaries, and report raw
  HeapAlloc/HeapObjects plus equal payload bytes. Size-class/header retention
  can increase despite lower allocation traffic; no cap-based GC claim or noisy
  CI heap threshold is made. This diagnostic does not establish throughput.

- scan fixtures are built before `ResetTimer`; scan time and allocations cover
  iterator open, owned decode/copy, traversal, accounting, and close;
- filtered fixtures are also outside the measurement and cover the same MVCC
  iterator lifecycle with prefix/read-time rejection included;
- pruning rebuilds its fixture and advances the floor with the timer stopped on
  every iteration because pruning is destructive. Timed bytes, allocations,
  and throughput cover only `PruneVersions`; DB close is also outside the
  measurement. The floor and prune use relaxed mode so the benchmark measures
  version selection and bounded delete publication rather than fsync latency.

The bounded matrix smoke is `GOWORK=off go test ./TreeDB/mvcc -run '^$' -bench
'BenchmarkVersionIteration|BenchmarkPruneVersions' -benchmem -benchtime=1x
-count=1`. Omit `-benchtime=1x` for measurements. Existing raw `BenchmarkScan`
is compared on the same base/head with ten samples; because the MVCC path is
opt-in, its acceptable raw-path regression is at most 5% with no allocation
increase.

## 10.5 Dgraph MVCC Public Conformance and Closeout

Invariants:

- downstream conformance uses only exported `TreeDB`, `mvcc`, and `mvcctest`
  APIs; Dgraph-specific envelopes do not become generic TreeDB contracts;
- one committed golden public trace covers binary-key codec effects, atomic
  commit/read-at, empty values, tombstones, all-version order, durable reopen,
  discard floor, and pruning;
- deterministic randomized and concurrent traces remain reproducible from
  fixed seeds and bounded operation counts;
- the Dgraph module pin is an exact merged-main gomap commit containing the
  closeout, never a worker branch or floating main;
- raw-path and MVCC evidence name the tested commit, host, Go toolchain,
  commands, sample count, and artifact location; relaxed and durable rows are
  never compared as equivalent acknowledgement classes.

Coverage:

- `TreeDB/mvcc/mvcctest` provides the closure-based downstream harness and
  TreeDB adapter helper; `TreeDB/mvcc/conformance_external_test.go` proves the
  suite from outside the implementation package and the harness example
  compiles against the public surface.
- `TreeDB/internal/mvcckey/testdata/codec_v1_golden.json` pins the internal
  pre-alpha codec bytes and order independently from the public behavioral
  trace; existing codec property/fuzz tests continue to cover larger domains.
- Existing MVCC tests retain direct fault-injection and abrupt-child-exit
  coverage that a generic in-process adapter factory cannot express.
- `scripts/mvcc_raw_path_gate.sh` is the <=5% raw-path base/head gate. Its
  machine-readable report distinguishes raw measured `PASS`/`FAIL` from
  per-row attribution and aggregate acceptance. The checker attributes every
  row to the SHA-256 relation of its owning `db`, `caching`, or `treedb`
  benchmark binary. A failed row with byte-identical base/head owner remains
  reported but is non-attributable; a failed changed-owner row remains
  threshold-enforced. Mixed evidence can receive aggregate `EQUIVALENT` only
  if every changed-owner row passes. Missing, malformed, duplicated, or
  mismatched binary evidence fails closed and cannot override a failed
  measurement.
  Raw and adapter gates require balanced even AB/BA sample counts and default
  to eight samples per revision. The raw-gate timing verdict uses the median
  per-pair candidate/base relative delta; base/head timing medians remain
  reported as context. Its raw batch-write row pins 1,000 iterations per
  sample and measures bounded eight-write foreground groups under a fixed
  100 ms coordinator delay. Publisher execution and checkpoint drains remain
  outside the timed/allocation interval, and an unexpected publisher call
  during a group fails the benchmark instead of contaminating the sample.
- The `performance-observation-only` PR label is the narrow exception for a
  ticket whose frozen performance class explicitly replaces the raw-path
  percentage budget with matched observational fixtures. CI still runs the
  exact base/head gate, uploads its artifacts, and reports its measured verdict;
  only threshold enforcement becomes non-blocking. The linked ticket and PR
  must document the accepted performance class and replacement evidence.
  `scripts/mvcc_closeout_matrix.sh` runs the pinned CommitAt, GetAt,
  all-version, and pruning depth/durability matrix and captures CPU, peak RSS,
  normalized storage footprint, `B/op`, and `allocs/op`.
- `TreeDB/docs/spec/dgraph-mvcc-readiness-3673.md` is the supported/unsupported
  capability and measurement-boundary closeout; its artifact index records the
  exact measured commit and compact results.

## 11. Collections Native Fast Path

Invariant:
- Collections use the native ordered-root publish path by default.
- The runtime collections package has no oracle-path selector and no detached
  replay or overlay translation hook.
- Collection benchmark defaults measure the production-mainline storage cell:
  data roots with outer leaves in the value log and secondary indexes in pager
  leaves unless explicitly overridden.
- Indexed collection writes use collection-local write memtables by default.
  Buffered writes are visible through the owning manager before root publish,
  but the async indexed flush path is flush-boundary durable, not
  durable-at-ack.
- Flush barriers and schema/index changes drain pending indexed write-domain
  state and wait for in-flight async publishing units before planning from
  persisted roots.

Coverage:
- `TreeDB/collections/native_default_test.go`:
  - `TestCollectionsRuntimeHasNoOracleOrTranslationSelectors`
- `TreeDB/collections/bench_test.go`:
  - `TestBenchmarkCollectionStoragePolicyDefaultsProductionMainline`
- `TreeDB/db/ordered_root_publish_test.go`:
  - `TestPublishOrderedRootGroup_UsesPerRootStoragePolicy`
  - `TestPublishOrderedRootDeltaGroupWithSystemBuilder_UsesPerRootStoragePolicy`
- `TreeDB/collections/api_test.go`:
  - `TestCollectionSingleInsertMatchesSingleItemBatch`
  - `TestCollectionSingleInsertRejectsUniqueConflictAtomically`
  - `TestCollectionSingleDocumentReopenUsesPersistedRootDescriptors`
  - `TestCollectionIndexedWriteMemtablesReadUniqueAndFlush`
  - `TestCollectionIndexedFlushUnitCloseFlushesRotatedState`
  - `TestCollectionIndexedWriteMemtablesAsyncAutoFlushDrainsOnFlush`
  - `TestCollectionIndexedWriteMemtablesAsyncPublishingUnitsParticipateInReadsAndUniqueChecks`
  - `TestCollectionIndexedWriteMemtablesAsyncBackpressureWaitsForPublishingUnit`
  - `TestCollectionIndexedWriteMemtablesFlushWaitsForPublishingUnits`
  - `TestCollectionIndexedWriteMemtablesCreateIndexWaitsForPublishingUnits`
  - `TestCollectionIndexedWriteMemtablesAsyncPublishRetargetsMutableRuns`
  - `TestCollectionIndexedWriteMemtablesAsyncUpdateAndDeleteDrainCorrectly`

Benchmark verification for collection cutover must include the full storage
matrix:

- `data_outer=true,index_outer=false` (production-mainline priority),
- `data_outer=true,index_outer=true` (fully compressed),
- `data_outer=false,index_outer=false` (fast/control),
- `data_outer=false,index_outer=true` (low-priority compatibility cell).

## 11.1 Collection Text Search Metadata, Storage, And Analyzer

Invariant:
- Collection text index metadata persists through reopen, root names/policies are
  stable, versioned postings/text-state/text-stats encodings fail closed on
  malformed data, CreateTextIndex drains buffered writes across collection
  managers before taking its backfill snapshot, insert/delete/update/batch paths
  maintain postings/text-state/text-stats across flush/checkpoint/reopen,
  DropTextIndex clears metadata/root descriptors, the simple analyzer is
  deterministic, and SearchText uses bounded postings scans plus BM25F-style
  ranking with top-K-bounded document fetch and fail-closed truncation/storage
  counters.

Coverage:
- `TreeDB/collections/text_index_test.go`:
  - `TestTextAnalyzerSimpleFixtures`
  - `TestCollectionTextIndexMetadataValidateAndReopen`
  - `TestCollectionTextIndexMetadataRejectsInvalidDefinitions`
  - `TestCollectionTextRootNames`
  - `TestCollectionTextRootStoragePolicies`
  - `TestCollectionTextIndexedWritesMaintainStorageAndSearchRanks`
- `TreeDB/collections/text_storage_test.go`:
  - `TestTextStorageCodecsRoundTripAndFailClosed`
  - `TestCollectionCreateTextIndexBackfillsReopensAndReportsStorage`
  - `TestCollectionDropTextIndexClearsMetadataRootsAndWriteGuard`
  - `TestCreateTextIndexFlushesBufferedWritesFromOtherManagers`
  - `TestCreateTextIndexMaintainsWritesFromStaleHandles`
  - `TestTextIndexStorageStatsFailsClosedOnMalformedRoot`
  - `BenchmarkCreateTextIndexBackfill`
- `TreeDB/collections/text_maintenance_test.go`:
  - `TestTextIndexMaintenanceInsertMaintainsPostingsStateStats`
  - `TestTextIndexMaintenanceDeleteRemovesPostingsAfterFlushReopen`
  - `TestTextIndexMaintenanceUpdateRemovesOldAndAddsNewTerms`
  - `TestTextIndexMaintenanceBatchInsertUpdateDelete`
  - `TestTextIndexMaintenanceBufferedCreateFlushCheckpointReopen`
- `TreeDB/collections/text_search_m4_test.go`:
  - `TestSearchTextSingleTermRankedSearchM4`
  - `TestSearchTextANDOROperatorsM4`
  - `TestSearchTextLiteralModeM4`
  - `TestSearchTextFieldWeightAffectsRankingM4`
  - `TestSearchTextMissingIndexUnsupportedSyntaxAndTruncationM4`
  - `TestSearchTextSeesUnflushedTextIndexedInsertM4`
  - `TestSearchTextTombstonedPostingsConsumeScanBudgetM4`
  - `TestSearchTextFailClosedWrapsStorageCorruptionM4`
  - `TestSearchTextTopKBoundsDocumentFetchM4`
  - `TestSearchTextReopenParityM4`
  - `BenchmarkSearchTextM4`
- `TreeDB/collections/hybrid_text_candidates_test.go`:
  - `TestSearchHybridTextCandidatesLexicalOptions4766`
- `TreeDB/collections/text_v2_blockmax_test.go` and
  `text_v2_position_validation_4558_test.go`:
  - block-max fallback and final-attribution posting budgets remain monotonic
    and fail closed without exceeding the explicit cap
- `TreeDB/collections/text_v2_status_counters_test.go`:
  - `TestTextV2StatusCountersLifecycle5828`,
    `TestTextV2StatusValueCodecCountersAndOverflow5828`,
    `TestTextV2StatusCrossFieldDedupAndUpdateToEmptyMaintenance5828`,
    `TestTextV2MaintainBufferedUnflushedWriteNotMissed5828`,
    `TestTextV2MaintainZeroDebtFastSkipAndOverrides5828`,
    `TestTextV2RewriteDisableTombstonePurgeCounters5828`,
    `TestTextV2StatusCounterCorruptionFailClosed5828`,
    `TestTextV2StatusNonPrimaryRolloutAndV1Unaffected5828`,
    `TestTextV2StatusCountersNativeCOWAndReopen5828`
  - `BenchmarkTextIndexStatusO1`, `BenchmarkTextIndexStorageStatsFullScan`,
    `BenchmarkMaintainTextIndexZeroDebtSkip`
- `TreeDB/collections/text_v2_phrase_blockmax_test.go`:
  - `TestTextV2PhraseHighDFBlockMaxLateHits`,
    `TestTextV2PhraseHighDFBlockMaxSpreadHitsAndPruningProof`,
    `TestTextV2PhraseBlockMaxRepeatedTerm`,
    `TestTextV2PhraseBlockMaxThreeTermAndStopwordGap`,
    `TestTextV2PhraseBlockMaxTieBreakAcrossBlockBoundaries`,
    `TestTextV2PhraseBlockMaxScalarPrefilter`,
    `TestTextV2PhraseBlockMaxMidScanFallback`,
    `TestTextV2PhraseBlockMaxFailClosedParity`,
    `TestTextV2PhraseBlockMaxNativeCOWHighDF`,
    `TestTextV2PhraseBlockMaxCanonicalScoreOrderParity`,
    `TestTextV2PhraseBlockMaxBoundedSidecarCache`, and
    `BenchmarkTextV2PhraseHighDFBlockMax` (streaming Block-Max WAND phrase
    intersection, score-before-position pruning, high-DF default
    `CandidateLimit` serving, exact legacy-oracle parity, monotonic mid-scan
    fallback, fail-closed limits, and native COW parity)
- `TreeDB/internal/commitlog/command_frame_test.go`:
  - `TestCommandWALFormatV1CollectionRewriteTextIndex`
- `TreeDB/collections/text_v2_command_wal_rewrite_test.go`:
  - `TestTextV2CommandWALRewriteAndMaintain5829`,
    `TestTextV2CommandWALUnappliedReplayAndNoop5829`,
    `TestTextV2CommandWALZeroWALFramesOnNoopAndBudget5829`,
    `TestTextV2CommandWALReplayOptionsFidelity5829`,
    `TestTextV2CommandWALUnifiedLexicalAndVector5829`,
    `TestTextV2CommandWALNativeCOW5829`,
    `TestTextV2CommandWALConcurrentSearchDuringRewrite5829`
  - `BenchmarkTextV2RewriteCommandWAL`
- `TreeDB/documentservice/rag_parity_test.go`:
  - `TestHTTPLiteralAndBoundedFilteredLexicalSearch4766`
  - `TestHTTPBooleanOperatorConflictParity4766`
  - `BenchmarkHTTPFilteredLexicalSearch4766`

## 11.2 Raft Placement Route Preflight

Invariant:
- Catalog-backed route preflight converts validated placement decisions to
  request-only cluster route metadata, supports collection and single-token
  token/ring targets, classifies token batches, and fails closed before submit
  for token/ring multi-ID writes until split/fanout exists.
- Once route metadata is present, the single-group submitter treats the target
  group as binding and rejects group mismatches before command preflight,
  commit-source invocation, or local apply. Route metadata remains excluded
  from deterministic entry bytes and command digests.

Coverage:
- `TreeDB/internal/raftplacement/route_test.go`:
  - `TestRouteCollectionDecisionIncludesGroupMetadata`
  - `TestRouteTokenDecisionIncludesPartitionAndGroupMetadata`
  - `TestRouteDocumentTokenPreservesCollectionModeAndRoutesTokenModes`
  - `TestRouteTokenBatchClassifiesDocumentTokens`
  - `TestRouteTokenBatchFailsClosed`
- `TreeDB/nativewire/cluster_submitter_test.go`:
  - `TestCatalogRouteResolverRoutesResolvedCatalog`
  - `TestClusterRoutePreflightTokenPlacementSingleIDMutationCommands`
  - `TestClusterRoutePreflightTokenPlacementRejectsMultiID`
  - `TestRaftClusterSubmitterRouteGroupMismatchRejectsBeforeLocalMutation`
  - `TestClusterSubmitterRequestOnlyFieldsDoNotAlterDeterministicEntry`
- `TreeDB/mongo_gateway/cluster_submitter_test.go`:
  - `TestClusterRoutePreflightMongoTokenPlacementSingleIDWrites`
  - `TestClusterRoutePreflightMongoTokenPlacementRejectsMultiIDWrites`
  - `TestClusterSubmitterConcreteBridgeRouteGroupMismatchNotWritablePrimary`
- `TreeDB/internal/raftcluster/submit_test.go`:
  - `TestSingleGroupSubmitterRejectsRouteGroupMismatchBeforePreflightCommitApply`
  - `TestSingleGroupSubmitterAllowsMatchingRouteGroup`
  - `TestSingleGroupSubmitterPreservesNoRouteMetadataBehavior`
- `TreeDB/internal/raftentry/contract_test.go`:
  - `TestDigestV1StabilityAcrossMetadataAndApplyEntryID`

## 11.5 Planned User-Command WAL Durability Gate

This section owns the canonical planned test matrix for the user-command WAL
implementation track. Design documents may list invariants, but named tests,
fault classes, fuzz targets, benchmark artifact fields, and acceptance evidence
are maintained here.

The detailed TDD execution plan is tracked in
https://github.com/snissn/gomap/issues/1529. That issue owns implementation
sequencing and PR task breakdown. This section owns the durable verification
requirements that the ticket and implementation PRs must satisfy.

### 11.5.1 Normative Coverage Matrix

In this matrix, `AppliedLSN` names the logical command stream boundary.
`AppliedCommandLSN` is used only when the test or statement specifically refers
to the V1 in-page-marked meta-page storage field.

| Normative statement | Owner section | Required test/evidence | Status |
|---|---|---|---|
| WAL-supported command visibility implies process-crash recoverability. | `user-command-wal.md` normal write path | `TestCommandWALInsertAckRecoverableBeforeCheckpoint`, `TestCommandWALDeleteAckRecoverableBeforeCheckpoint`, `TestCommandWALReplaceAckRecoverableBeforeCheckpoint` | planned |
| V1 has no durable pending overlay; process visibility requires recoverable WAL plus normal-executor install. | `collections-write-domain.md` durability boundary | `TestCommandWALFrameDurableBeforeExecutorInstallNotVisible`, `TestCommandWALVisibleAckRecoverableBeforeCheckpoint` | planned |
| Pre-frame failures are ordinary not-committed failures and leave no visible state. | `user-command-wal.md` normal write path | `TestCommandWALPreFrameValidationFailureLeavesNoMutation`, `TestCommandWALExternalRefPrepareFailureRejectsBeforeVisibility` | planned |
| Post-recoverable-frame failures are commit-ambiguous or recovery-required, not retryable not-committed errors. | `user-command-wal.md` replay idempotency, `native-wire-protocol.md` ack policy | `TestCommandWALPostFramePublishFailureCommitAmbiguous`, `TestNativeWireCommandWALPublishFailureCommitAmbiguous` | planned |
| Logical `AppliedLSN` is selected atomically with roots and stored in V1 as `AppliedCommandLSN`. | `user-command-wal.md` checkpoint and cleanup, `storage-format.md` command WAL target | `TestCommandWALRootsAndAppliedCommandLSNPublishAtomically`, model split-state rejection proof | planned |
| `AppliedLSN` advances only over a contiguous command LSN prefix. | `user-command-wal.md` publish boundary | `TestCommandWALAppliedLSNContiguousPrefixOnly`, `TestCommandWALOutOfOrderPublishRejected` | planned |
| Complete frames with missing required external refs fail closed. | `user-command-wal.md` recovery | `TestCommandWALMissingExternalRefFailsRecovery`, `TestCommandWALCorruptExternalRefFailsRecovery` | planned |
| Terminal incomplete tails are ignored only when no complete commit marker exists. | `recovery.md` decoder outcomes | `TestCommandWALTerminalShortHeaderIgnored`, `TestCommandWALTruncatedCompleteFrameFailsClosed` | planned |
| Unknown required versions, command kinds, and critical flags fail closed. | `storage-format.md` command WAL target | `TestCommandWALUnknownRequiredVersionFailsClosed`, `TestCommandWALUnknownRequiredKindFailsClosed`, `TestCommandWALUnknownCriticalFlagFailsClosed` | planned |
| Old raw `commitlog.Record` payloads are unsupported after command WAL activation. | `storage-format.md` command WAL target | `TestCommandWALFeatureGateRejectsLegacyRawPayload` | planned |
| Batch commands are one command frame, one LSN, and all-or-nothing. | `user-command-wal.md` batch atomicity | `TestCommandWALRawKVBatchOneLSNAtomic`, `TestCommandWALCollectionInsertBatchOneLSNAtomic`, `TestCommandWALOversizedBatchRejectsBeforeLSN` | planned |
| Callback update APIs never replay Go callback code. | `user-command-wal.md` update API categories | `TestCommandWALCallbackUpdateLogsFinalReplacement`, `TestCommandWALRecoveryDoesNotInvokeCallback` | planned |
| Resolver helpers are resolved before WAL append. | `user-command-wal.md` update API categories | `TestCommandWALSetNowStoresResolvedLiteral`, `TestCommandWALRecoveryDoesNotInvokeResolver` | planned |
| Catalog/schema barriers cannot race lower unapplied commands. | `collections-write-domain.md` barrier semantics | `TestCollectionCommandWALCreateCollectionDrainsRecoveredLowerLSN`, `TestCollectionCommandWALRejectsCatalogIndexMutations` | PR6 coverage for create collection and rejected index DDL; index command support remains future |
| Read-only open fails when mutating command replay would be required. | `recovery.md`, `contracts.md` read-only open | `TestCommandWALReadOnlyOpenWithUnappliedFrameFailsRecoveryRequired` | planned |
| Backup/restore either includes needed WAL/external refs or has durable cleanup proof. | `backup-restore.md` restore validation | `TestCommandWALBackupManifestRestoresUnappliedCommands`, `TestCommandWALRestoreMissingRequiredFrameFailsWithoutCleanupProof` | planned |
| Native-wire deterministic command schemas align with local command WAL payload schemas. | `native-wire-protocol.md`, `user-command-wal.md` Raft/native-wire relationship | `TestCommandWALNativeWireAlignmentManifestCoverage`, `TestNativeWireAndLocalCommandDigestStable` | planned |
| Raft/local recoverability is not reported before local command WAL publish and `AppliedLSN`. | `native-query-raft-roadmap.md` local apply layering | `TestRaftApplyDoesNotReportRecoverableBeforeCommandWALAppliedLSN` | future |
| R3a durable apply metadata preserves applied progress, idempotency/result replay, and logical digests across reopen and fails closed on corrupt metadata. | `storage-format.md` R3a apply metadata logs, `native-query-raft-roadmap.md` local apply layering | `TestDurableApplyStoresCloseReopenPreservesApplyProgressIdempotencyAndResult`, `TestDurableApplyStoresIdempotencyDuplicateSameDigestAndDifferentDigest`, `TestDurableApplyStoresFailClosedOnTruncatedAndCorruptMetadata`, `TestDurableApplyStoresLogicalDigestIndependentOfMetadataFiles` | implemented |
| Collection-level Raft placement resolves each placed `{database,catalog,collection}` to exactly one group and fails closed for unplaced collections, duplicate placements, unknown groups/features, and invalid leader hints. Token/ring catalog placements validate partition coverage, exactly-one-ID token routes resolve one partition/group, token batches classify single-token, same-partition, same-group, and fanout-required cases, adapters reject multi-ID token/ring writes before submit until explicit split/fanout execution exists, and single-group submit admission rejects mismatched route group metadata before preflight/commit/apply. | `raftplacement.md` #3046 first slice, token-partition catalog slice, token-batch preflight slice, and route-binding admission slice | `TestValidateResolvesCollectionLevelPlacements`, `TestValidateRejectsInvalidCatalog`, `TestValidateFeatureFloorFailsClosed`, `TestResolveFailsClosedForUnplacedCollection`, `TestValidateAcceptsTokenRingCatalogPlacements`, `TestValidateRejectsInvalidTokenRingCatalogPlacements`, `TestValidateRejectsDuplicateCollectionAcrossTokenAndCollectionPlacement`, `TestRouteTokenDecisionIncludesPartitionAndGroupMetadata`, `TestRouteTokenBatchClassifiesDocumentTokens`, `TestRouteTokenBatchFailsClosed`, `TestClusterRoutePreflightTokenPlacementRejectsMultiID`, `TestClusterRoutePreflightMongoTokenPlacementRejectsMultiIDWrites`, `TestSingleGroupSubmitterRejectsRouteGroupMismatchBeforePreflightCommitApply`, `TestRaftClusterSubmitterRouteGroupMismatchRejectsBeforeLocalMutation`, `TestClusterSubmitterConcreteBridgeRouteGroupMismatchNotWritablePrimary` | implemented |
| Simulation-only token-ring plans cover the uint64 token space exactly once, assign each virtual partition to a known catalog group, and fail closed for empty plans, invalid or duplicate partition IDs, unknown groups, invalid ranges, gaps, overlaps, and incomplete coverage. | `raftplacement.md` #3046 token-ring simulation slice | `TestPlanTokenRingDistributesVirtualPartitions`, `TestPlanTokenRingRejectsInvalidInputs`, `TestValidateTokenRingPlanRejectsInvalidPlans`, `TestValidateTokenRingPlanSortsAndProtectsResolvedPlan` | implemented |

### 11.5.2 Milestone Test Slices

PR 1: typed commit-log frames and feature gate:

- `TestCommandWALFormatGoldenV1EmptySegment`;
- `TestCommandWALFormatGoldenV1RawKVBatch`;
- `TestCommandWALFormatGoldenV1CollectionInsertBatchByID`;
- `TestCollectionBatchBSONColumnarV7AndV6RoundTripAndExactBytes`, `TestCollectionBatchBSONColumnarV6FallbackOnHeterogeneousOrNestedOrJSON`, `TestCollectionBatchBSONColumnarV7AndV6RejectCorruptionFailClosed`, and `TestCollectionCommandWALBSONColumnarV6ReplayDurable` (Command WAL payload version 7 BSON-columnar MinLZ SIMD and version 6 Zstd round-trip, v4 fallback, fail-closed corruption/preallocation rejection, and durable WAL crash-reopen replay);
- `TestCommandWALFormatGoldenV1CatalogCreateCollection`;
- `TestCommandWALFormatRejectsUnsupportedRequiredVersion`;
- `TestCommandWALFormatRejectsUnknownRequiredKind`;
- `TestCommandWALFormatRejectsUnknownCriticalFlag`;
- `TestCommandWALFormatSkipsUnknownNonCriticalExtensionOnlyWhenAllowed`;
- `TestCommandWALFormatRoundTripExternalRefs`;
- `TestCommandWALFormatRejectsMalformedLengthBeforeAllocation`;
- `TestCommandWALFormatRejectsFrameCRCMismatch`;
- `TestCommandWALFeatureGateRejectsLegacyRawPayload`;
- `TestCommandWALFeatureGateRequiresCleanLegacyWALBeforeActivation`;
- `TestCommandWALRequiredFeatureFailsClosedUntilExecutionEnabled`;
- `TestCommandWALNoCollectionSegmentFamilyCreated`;
- `TestCommandWALTerminalShortHeaderIgnored`;
- `TestCommandWALDuplicateLSNFailsClosed`;
- `TestCommandWALDuplicateLSNAcrossSegmentsFailsClosed`;
- `TestCommandWALRawKVBatchOneLSNAtomic`;
- `TestCommandWALRawKVBatchPreservesEmptySetValue`;
- `TestCommandWALExistingCoverageInventoryMapsLegacyWALTests`;
- `TestCommandWALLegacyRawEncodingTestsHaveTypedFrameEquivalents`.

PR 2: shared journal ownership and `AppliedCommandLSN` plumbing:

- `TestCommandJournalAllocatesContiguousLSNs`;
- `TestCommandJournalSeedsLSNFromExistingFrames`;
- `TestCommandJournalSeedsLSNFromExistingSegmentFamily`;
- `TestCommandJournalSeedsLSNFromExistingLanes`;
- `TestCommandJournalTruncatesTerminalTailBeforeAppend`;
- `TestCommandJournalTruncatesActiveTerminalTailPerLane`;
- `TestCommandJournalRejectsNonActiveTerminalTail`;
- `TestCommandJournalConcurrentAppendsSerializeFrameOrder`;
- `TestCommandJournalRejectsIndependentMutableOwner`;
- `TestJournalOwnerRollbackMaxLSNClearsExhausted`;
- `TestCommandJournalUsesCommitSegmentFamily`;
- `TestCommandJournalValidationFailureDoesNotConsumeLSN`;
- `TestCommandJournalUnsupportedVersionDoesNotConsumeLSN`;
- `TestCommandJournalAppendFailureRollsBackLSN`;
- `TestCommandJournalOversizedFrameDoesNotConsumeLSN`;
- `TestCommandJournalSegmentTargetRotatesBeforeLSNReservation`;
- `TestCommandJournalDeterministicStressReopenAcrossLanesAndTails`;
- `FuzzCommandWALDecodeFrame`;
- `FuzzCommandWALRawKVBatchPayload`;
- `TestMetaPageBodyAppliedCommandLSNRoundTrip`;
- `TestMetaPageBodyFullLegacyDecodeIgnoresReservedAppliedCommandLSNBytes`;
- `TestMetaPageBodyLegacyDecodeDefaultsAppliedCommandLSN`;
- `TestCommandWALAppliedCommandLSNMetaFieldRoundTrip`;
- `TestCommandWALAppliedCommandLSNAlternatingMetaPages`;
- `TestCommandWALLegacyMetaDecodeIgnoresReservedAppliedLSNBytes`;
- `TestCommandWALRootsAndAppliedCommandLSNPublishAtomically`;
- `TestCommandWALPublishHelperRejectsRootsWithoutAppliedLSN`;
- `TestCommandWALAppliedLSNContiguousPrefixOnly`;
- `TestCommandWALAppliedLSNContiguousPrefixMatchesModelStress`;
- `TestCommandWALCheckpointCleanupDeletesOnlyCoveredSegments`;
- `TestCommandWALCheckpointCleanupRetainsActiveCoveredSegment`;
- `TestCommandWALSegmentMaxLSNStreamsFrames`;
- `TestCommandWALSegmentMaxLSNFailsClosedOnNonIncreasingLSN`;
- `TestCommandWALOpenFailsClosedOnCorruptTypedSegmentEvenWhenCovered`;
- `TestCommandWALOpenFailsClosedOnNonActiveTerminalTailEvenWhenCovered`;
- `TestCommandWALOpenFailsClosedOnTypedTailWithHigherLegacyRawSegment`;
- `TestCommandWALOpenAllowsActiveTypedTailWithHigherPartialLegacyAliasSegment`;
- `TestCommandWALOpenAllowsActivePartialFirstFrameTail`;
- `TestCommandWALOpenFailsClosedOnNonActivePartialFirstFrameTail`;
- `TestCommandWALReadOnlyOpenWithUnappliedFrameFailsRecoveryRequired`;
- `TestCommandWALReadOnlyOpenAllowsFramesCoveredByAppliedLSN`;
- `TestCommandWALWriteOpenSkipsCoveredFramesBeforeLegacyReplay`;
- `TestCommandWALWriteOpenRejectsUnappliedFramesUntilDispatcher`;
- `TestCommandWALWriteOpenRejectsFirstUnappliedFrameUntilDispatcher`;
- `TestCommandWALWALOffOpenRejectsUnappliedFramesUntilDispatcher`;
- `TestCommandWALBackupManifestShapeIncludesAppliedLSNAndRanges`.

PR 3: recovery dispatcher and raw KV command conversion:

- `TestCommandWALRawSetDeleteBatchReplaysThroughNormalExecutor`;
- `TestCommandWALRIDFencePreservedForRawKVBatch`;
- `TestCommandWALCrashAfterFrameBeforeRootPublishRecovers`;
- `TestCommandWALCrashDuringRootPublishSelectsOldTupleOrNewTuple`;
- `TestCommandWALCrashAfterRootAppliedLSNBeforeCleanupSkipsFrame`;
- `TestCommandWALRawSetReplayRePointersWhenThresholdDrops`;
- `TestCommandWALRawEmptyBatchAdvancesAppliedLSNAsNoop`;
- `TestCommandWALRecoveryCrashDuringReplayResumesFromAppliedLSN`;
- `TestCommandWALStrictCommandEffectWithoutAppliedLSNFailsClosed`;
- `TestCommandWALIdempotentSkipRequiresDigestProof`;
- `TestCommandWALExistingRawReplayTestsMappedToRawKVBatch`;
- `TestCommandWALExistingRIDFenceTestsMappedToExternalRefFence`.

PR3 implementation evidence:

- `RawKVBatch` is the first replayable command kind for direct backend
  command-WAL mode.
- Read-write recovery dispatches typed frames, replays raw KV commands through
  the normal backend batch executor, and publishes roots plus
  `AppliedCommandLSN` in one finalize boundary.
- Clean read-write reopens still run covered-segment cleanup, so a prior crash
  after root plus `AppliedCommandLSN` publication but before cleanup converges
  on the next open even when no frames need replay.
- Explicit `CommandWAL` activation first fails closed on dirty legacy WAL,
  then persists `command_wal_v2` after replay preconditions are clear and
  before opening the command journal, so a process cannot acknowledge typed
  frames without a durable required-feature gate.
- Raw KV `SetRID` command entries preserve the existing value-log RID fence by
  requiring the referenced RID to be present in scanned value-log segments
  before recovery can publish the command.
- `RawKVBatchV2` materialized-RID entries carry exact RID plus value bytes.
  Codec tests reject them under V1; recovery tests prove exact creation,
  crash/retry reuse, matching existing-RID reuse, conflict failure, and
  checkpoint/reopen readability. Public reopen tests also prove that a lower
  exact RID repaired into a newer segment cannot lower the cached foreground
  allocator below an older segment's high-water. Bounded forced-pointer `Batch.WriteSync`
  proves one command-WAL file sync and zero value-log file syncs, while the
  frame-cap and 257-total-operation cases prove whole-batch `SetRID` fallback
  and its dependency fence; the 256-operation boundary remains eligible.
- Pointer-backed raw KV command writes resolve the source RID directly from
  value-log pointer metadata instead of scanning whole value-log segments.
- Inline-only raw KV replay does not depend on value-log RID scanning. Recovery
  builds the RID map and replay value-log appender only when a pending frame
  contains `SetRID`, the current value-placement policy requires
  re-pointerizing a logged `set`, or value-log-backed leaf pages require a
  replay appender.
- Raw KV `set` replay that exceeds the current inline threshold is
  re-pointerized through the existing replay value-log appender, and the
  appended value-log bytes are synced before roots plus `AppliedCommandLSN` are
  published.
- Empty `RawKVBatch` frames are explicit no-op command frames: they publish the
  current roots with the frame LSN so command-stream contiguity remains exact.
- Command WAL with benchmark/compatibility WAL-off durability fails closed,
  including after `command_wal_v2` is persisted, because command-WAL mode requires a
  recoverable command frame before root visibility.
- Command journal flush/sync failures and post-append root publication failures
  poison the open handle so no later write can create a durable LSN gap before
  reopen recovery.
- Once a command frame has been appended, later flush/sync failures are
  commit-ambiguous rather than definitely-not-committed: recovery may replay
  the frame after close and read-write reopen.
- `RawKVBatch` frames that reference value-log RIDs require the external ref to
  reach the same fresh-process recovery boundary before the frame is appended;
  non-sync writes do not add a power-loss fsync guarantee, while sync writes
  sync external refs before the command frame.
- Operators and callers must treat a poisoned command-WAL handle as
  recovery-required: close the handle and reopen read-write before issuing more
  writes. The poisoned state is intentionally not cleared by an in-process
  retry.
- Public cached-mode command WAL writes remain fail-closed until the cached
  writer is converted to the shared typed command journal. This prevents mixed
  legacy raw records in `command_wal_v2` directories.
- Strict split-state detection for non-idempotent command kinds remains a
  required gate before collection/catalog commands can be marked
  `WAL-supported`; raw KV `set`/`delete` replay uses absolute deterministic
  assignments and never skips over missing LSNs without contiguous proof.

PR 4: collection insert/delete by explicit ID:

- `TestCollectionCommandWALInsertBatchByIDStagesAppliedLSNUntilFlush`;
- `TestCollectionCommandWALInsertBatchByIDReplayRecoversUnappliedFrame`;
- `TestCollectionCommandWALInsertBatchByIDReplayTemplateV1StoredDocument`;
- `TestCollectionCommandWALInsertBatchByIDReplayAdvancesEmptyFrame`;
- `TestCollectionCommandWALDeleteBatchByIDReplayIgnoresMissingIDs`;
- `TestCollectionCommandWALDeleteBatchByIDReplayAdvancesMissingOnlyFrame`;
- `BenchmarkCollectionCommandWALInsertBatchByID`;
- `BenchmarkCollectionCommandWALDeleteBatchByID`;
- acceptance artifact:
  `artifacts/command-wal/pr4/acceptance.json`.

PR 5: collection update by explicit ID:

- `TestCommandWALFormatGoldenV1CollectionUpdateBatchByID`;
- `TestCommandWALCollectionPayloadDecodeBoundsCountBeforeAllocation`;
- `TestCollectionCommandWALUpdateByIDPublishesAppliedLSN`;
- `TestCollectionCommandWALUpdateByIDReplayRecoversUnappliedFrame`;
- `TestCollectionCommandWALUpdateByIDIndexedPublishesSecondaryRoots`;
- `BenchmarkCollectionCommandWALUpdateBatchByID`;
- acceptance artifact:
  `artifacts/command-wal/pr5/acceptance.json`.

PR 6: catalog mutation commands:

- `TestCommandWALFormatGoldenV1CatalogCreateCollection`;
- `TestCollectionCommandWALCreateCollectionPublishesAppliedLSN`;
- `TestCollectionCommandWALCreateCollectionReplayRecoversUnappliedFrame`;
- `TestCollectionCommandWALCreateCollectionReplaySameMetadataIdempotent`;
- `TestCollectionCommandWALCreateCollectionReplayIncompatibleMetadataFailsClosed`;
- `TestCollectionCommandWALCreateCollectionDrainsRecoveredLowerLSN`;
- `TestCollectionCommandWALRejectsCatalogIndexMutations`;
- `BenchmarkCollectionCommandWALCreateCollection`;
- `BenchmarkCollectionCommandWALRejectedIndexDDL`;
- acceptance artifact:
  `artifacts/command-wal/pr6/acceptance.json`.

PR 6.5: collection/catalog command-WAL performance polish:

- consolidated benchmark evidence:
  `artifacts/command-wal/pr6_5/collection-catalog-performance-summary.md`;
- acceptance artifact:
  `artifacts/command-wal/pr6_5/acceptance.json`;
- default-ready collection throughput follow-up:
  `https://github.com/snissn/gomap/issues/1584`;
- PR9 raw KV default cutover evidence must not be used to claim collection
  command-WAL default readiness until every supported collection lane clears
  strict `>1.01x` command-WAL versus benchmark WAL-off throughput.

PR 7: matrix enforcement and drift tests:

- `TestCommandWALSupportMatrixIsWellFormed`;
- `TestCommandWALSupportMatrixCoversCollectionMutators`;
- `TestCommandWALSupportMatrixCoversMongoMutationHandlers`;
- `TestCommandWALSupportMatrixCoversNativeWireMutationCommands`;
- `TestCommandWALSupportMatrixDocumentsRejectedCommandsWithPublicError`;
- `TestCommandWALRejectedErrorDistinctFromUnsupported`;
- `TestMetadataUnsupportedCatalogCommandsReturnUnsupportedFeature`;
- `TestCommandWALNoActiveCollectionWALImplementationDrift`;
- `TestCommandWALDocsRejectActiveCollectionWALReferencesOutsideDeprecatedDoc`;
- `TestCommandWALDocsRequireAppliedCommandLSNAsV1Target`;
- `TestCommandWALDocsRequireBatchAtomicityText`.

PR 8: native-wire/Raft alignment closeout:

- `TestCommandWALNativeWireAlignmentManifestCoverage`;
- `TestNativeWireAndLocalCommandDigestStable`;
- `TestNativeWireAckFlushedRequiresRootPublishAndAppliedLSN`;
- `TestNativeWirePostFramePublishFailureCommitAmbiguous`;
- `TestRaftApplyDoesNotReportRecoverableBeforeCommandWALAppliedLSN`;
- `TestRaftCommandEntryAndLocalCommandPayloadUseSharedCanonicalSchema`.

### 11.5.3 Crash and Fault-Injection Matrix

Every WAL-supported command kind must run through a shared fault-injection
harness. The harness must be deterministic and must record the injected point,
expected public error, expected reopen behavior, and expected cleanup debt.

Required cut points:

| Cut point | Expected result |
|---|---|
| before validation completes | ordinary user error; no frame, no visibility |
| after external-ref prepare starts but before protection | no frame; orphan prepare classified after recovery |
| after external-ref protection but before frame append | no frame; protected ref released or quarantined by recovery artifact |
| after partial frame header | terminal tail ignored only for active tail; sealed/nonterminal segment fails |
| after partial first frame in newest command segment | active tail is ignored/truncated; older partial first-frame tails fail closed |
| after active command segment tail with higher canonical legacy raw WAL file present | legacy raw WAL files do not affect typed command active-tail selection |
| after active command segment tail with higher partial legacy alias WAL file present | legacy alias WAL files do not affect typed command active-tail selection |
| after complete frame before WAL sync boundary | relaxed modes follow their advertised boundary; durable mode must not acknowledge |
| after complete recoverable frame before command apply | read-write recovery replays; read-only open fails recovery-required |
| during command apply before root publish | copy-on-write partial pages are unreachable; recovery replays |
| after root publish attempt before meta selection | recovery selects old tuple or fails closed; no split state is served |
| after roots plus logical `AppliedLSN` selected before response | command is committed; API returns commit-ambiguous if response cannot be built |
| after roots plus logical `AppliedLSN` before WAL cleanup | recovery skips covered frames and cleanup resumes idempotently |
| during cleanup metadata write | cleanup is retried or leaked; missing frames are never tolerated without proof |
| during recovery replay before publish | next open resumes from previous `AppliedLSN` |
| during recovery replay after publish before cleanup | next open skips covered frames and resumes cleanup |

Required command/data combinations:

- raw set/delete/batch with inline values;
- raw set batch with value-log RID/external-ref fence;
- collection insert/delete single item;
- collection insert/delete batch with duplicate/conflict/no-op items;
- collection replacement update from callback output;
- declarative update with resolver literals;
- catalog create collection and create index once supported;
- command payload external refs for oversized logical payload bytes;
- generated external files for future column-store apply outputs.

Dedicated WAL sealed-file sync reuse has focused controls for exact ordered
registrations and canonical fallback
(`TestSealedDebtOnlyOriginalOrderedRegistrations`), incomplete rotation proof
and sticky errors (`TestSealedDebtRefusesUnprovedCutAndPreservesStickyError`),
and rejecting both top-level and nested column assets that can share the WAL
volume (`TestCommandWALDedicatedVolumeRejectsSharedColumnAssets`).

### 11.5.4 Model, Property, and Fuzz Testing

Required state-machine models:

| Model | Required properties |
|---|---|
| command LSN prefix model | `AppliedLSN` is contiguous; no higher LSN can publish while a lower LSN is uncovered unless in the same publish boundary |
| root/meta tuple model | selected state is old roots plus old `AppliedLSN` or new roots plus new `AppliedLSN`; split states fail closed |
| strict replay idempotency model | strict commands never skip on generic already-exists evidence; idempotent skip requires declared proof |
| batch atomicity model | one user batch maps to one command LSN; item-level failure before frame leaves no visible item; post-frame failure is whole-command ambiguous |
| external-ref retention model | prepared/protected refs cannot be GCed before frame abort or root reachability handoff |
| read-only open model | complete unapplied command frames require recovery; stale modes are explicit and rejected by maintenance/backup |

Required fuzz targets:

- `FuzzCommandWALDecodeFrame`;
- `FuzzCommandWALDecodeNoPreChecksumAlloc`;
- `FuzzCommandWALDecodeExternalRefs`;
- `FuzzCommandWALDecodePayloadByKind`;
- `FuzzCommandWALRecoveryOrdering`;
- `FuzzCommandWALUnknownFieldsAndCriticalFlags`;
- `FuzzCommandWALPathCanonicalizeExternalRefs`;
- `FuzzCommandWALValuePtrExternalRefs`;
- `FuzzNativeWireCommandToLocalCommandPayload`;
- `FuzzCommandWALBatchAtomicityModel`.

Required fuzz properties: no panic, bounded allocation, no root publish on
invalid bytes, no file deletion/quarantine from invalid bytes, deterministic
error class for identical input, no skip of complete corrupt frames, no
advancement of `AppliedLSN` without command effects, and no command effects
without matching `AppliedLSN`.

### 11.5.5 Hardening Fixtures and Negative Tests

Required decoder and bounds tests:

- `TestCommandWALMaxEncodedFrameRejectsBeforeAlloc`;
- `TestCommandWALFrameLengthOverflowRejects`;
- `TestCommandWALVarintOverflowRejects`;
- `TestCommandWALExternalRefCountLimitRejects`;
- `TestCommandWALDuplicateExternalRefConflictingChecksumRejects`;
- `TestCommandWALUnknownRequiredExternalRefClassFatal`;
- `TestCommandWALUnknownOptionalExternalRefClassCannotCleanup`;
- `TestCommandWALBadFrameCRCCompleteRecordFailsOpen`;
- `TestCommandWALTerminalShortHeaderIgnored`;
- `TestCommandWALTruncatedActiveTailIgnoredOnlyWithoutCommitMarker`;
- `TestCommandWALTruncatedSealedSegmentFailsOpen`;
- `TestCommandWALMiddleCorruptionBlocksLaterLSN`;
- `TestCommandWALMissingLSNBlocksHigherLSN`;
- `TestCommandWALNoAllocBeforeChecksumForHugeExternalRefCount`;
- `TestCommandWALNoAllocBeforeChecksumForHugeStringLength`;
- `TestCommandWALCompressedRawLenBombRejectsBeforeDecode`;
- `TestCommandWALOffsetSizeOverflowRejects`;
- `TestCommandWALUint64ToInt64OffsetOverflowRejects`;
- `TestCommandWALLimitsMaxRecordSizeDisabledDoesNotDisableCommandCap`.

Required identity and catalog tests:

- `TestCommandWALDropRecreateSameNameDifferentUIDRejectsOldCommand`;
- `TestCommandWALRootUIDKindGenerationMismatchRejects`;
- `TestCommandWALSchemaEpochMismatchRejects`;
- `TestCommandWALCatalogEpochMismatchRejects`;
- `TestCommandWALIndexDefinitionDigestMismatchRejects`;
- `TestCommandWALCollectionNameNeverUsedAsReplayIdentity`;
- `TestNativeWireCatalogGuardV1CanonicalizesStableIDs`;
- `TestNativeWireNameDropRecreateRaceDeterministicGuardFailure`;
- `TestRaftMetadataIDsDeterministicAcrossReplicas`.

Required local-file safety tests for external refs and recovery artifacts:

- `TestCommandWALOpenRejectsSymlinkDBRoot`;
- `TestCommandWALOpenRejectsSymlinkWALDir`;
- `TestCommandWALOpenRejectsWorldWritableWALDir`;
- `TestCommandWALOpenRejectsGroupWritableClassRoot`;
- `TestCommandWALExternalRefOpenRejectsSymlinkComponent`;
- `TestCommandWALExternalRefOpenRejectsSymlinkFinalFile`;
- `TestCommandWALExternalRefCleanupDoesNotFollowSymlink`;
- `TestCommandWALExternalRefCleanupRejectsHardlink`;
- `TestCommandWALPreparedRenameRejectsCrossDevice`;
- `TestCommandWALLockfileRejectsSymlink`;
- `TestCommandWALCorruptErrorRedactsCollectionName`;
- `TestCommandWALMissingExternalRefErrorRedactsRelativePathUnlessAdmin`;
- `TestCommandWALDuplicateKeyErrorRedactsDocumentID`;
- `TestNativeWireErrorRedactsDocuments`;
- `TestCommandWALMetricsUseUIDAndHashesNotNames`;
- `TestCommandWALForensicToolRawOutputRequiresExplicitFlag`.

### 11.5.6 Maintenance, Backup, Restore, and Offline Preconditions

Required tests:

- `TestCommandWALValueLogGCSkipsProtectedExternalRef`;
- `TestCommandWALValueLogRewriteSkipsProtectedExternalRef`;
- `TestCommandWALCompactStorageAbortsOnCommandWALDebt`;
- `TestCommandWALExternalRefPrepareGuardBlocksGCWindow`;
- `TestCommandWALLeafGenerationGCKeepsPendingLeafRef`;
- `TestCommandWALVacuumOnlinePublishesOrRejectsDirtyWAL`;
- `TestCommandWALBackupBarrierCleanCheckpointRestoresWithoutWALDebt`;
- `TestCommandWALBackupBarrierWALSnapshotRestoresUnappliedCommand`;
- `TestCommandWALFilesystemBackupWithoutBarrierUnsupported`;
- `TestCommandWALBackupIncludesValueLeafDictTemplateAndColumnExternalRefs`;
- `TestCommandWALRestoreFailsWhenCommandMissingExternalPayload`;
- `TestCommandWALRestoreAcceptsMissingCleanedSegmentOnlyWithCleanupManifest`;
- `TestReadOnlyOpenRejectsUnappliedCommandWAL`;
- `TestReadOnlyOpenAllowsCleanCommandWAL`;
- `TestReadOnlyStaleModeReportsDebtAndIsRejectedByMaintenance`;
- `TestOpenReadOnlyNoLockRejectsDirtyCommandWALForOfflineRewrite`;
- `TestValueLogRewriteOfflineRejectsDirtyCommandWAL`;
- `TestVacuumIndexOfflineRejectsDirtyCommandWAL`;
- `TestOfflineMaintenanceRejectsUnclassifiedPreparedExternalRefs`;
- `TestOfflineMaintenanceAllowsCleanedCommandWALWithManifest`;
- `TestCommandWALCheckpointPublishesAppliedLSNBeforeCleanup`;
- `TestCommandWALCleanupRequiresDurableCheckpointBoundary`;
- `TestCommandWALSegmentCleanupDecodesEveryFrame`;
- `TestCommandWALCleanupDeferredStreamScan` verifies that eligible sealed-stream
  validation lets appends and rollover proceed, and that single-predecessor and
  mixed-format inventories use the locked scan;
- `TestCommandWALCleanupDeferredClosedStreamRejectsLateDamage` verifies that a
  change to a sealed stream after validation prevents retirement;
- `TestCommandWALCleanupDoesNotReleaseProtectionBeforeReachabilityHandoff`;
- `TestCommandWALPreparedUncommittedExternalFilesQuarantinedAfterRestore`;
- `TestCommandWALQuarantinePurgeRequiresCheckpoint`.

### 11.5.7 Observability, Tooling, and Acceptance Artifacts

Every completed milestone must write
`artifacts/command-wal/<milestone>/acceptance.json`. The artifact must include:

- branch, commit, Go version, platform, durability mode, sync policy, and command
  support matrix version;
- list of passed unit tests, fuzz targets, race tests, model tests, and crash
  harness scenarios;
- golden fixture digests and re-encode-identical proof;
- benchmark commands, inputs, and pass/fail thresholds;
- metrics schema version and emitted metric names;
- known unsupported command kinds and their public error behavior;
- cleanup debt, oldest unapplied LSN, and external-ref retained-byte summaries.

Required golden fixture families:

- empty command WAL segment;
- `RawKVBatch` with inline set/delete;
- `RawKVBatch` with value-log external refs;
- `CollectionInsertBatchByID`;
- `CollectionDeleteBatchByID`;
- `CollectionReplaceBatchByID`;
- `CollectionUpdateByIDOps` with resolved literals;
- catalog mutation placeholder or explicit WAL-on rejection fixture;
- command-payload external ref;
- cleanup record and segment metadata;
- unknown critical extension rejection;
- unknown noncritical extension skip;
- unsupported version fail-closed;
- malformed length, frame CRC, and commit marker corruption.

Required non-mutating CLI tooling:

- `treemap command-wal health --dir <db> --json` reports `db_dir_hash`,
  `format_version`, `generated_at_unix_nano`, `overall_state`,
  `safe_to_restart`, `safe_to_backup`, `safe_to_compact`,
  `requires_recovery`, `requires_operator_action`, `metrics`, `segments`,
  `pending_commands`, `protected_external_refs`, `cleanup_debt`, `gc_blockers`,
  `last_recovery`, and `errors`.
- `treemap command-wal safe-delete --dir <db> --json --dry-run` classifies files
  without mutation. Per-file fields are `file_id`, `relative_path`, `path_hash`,
  `class`, `bytes`, `status`, `safe_to_delete`, `delete_reason`,
  `blocking_reason`, `blocking_command_ids`, `blocking_lsn_ranges`,
  `blocking_external_ref_ids`, `blocking_snapshot_ids`, `requires_checkpoint`,
  `requires_recovery`, and `requires_quarantine`.
- `treemap command-wal command --dir <db> --command-id <id> --json` and
  `treemap command-wal command --dir <db> --lsn <n> --json` map one command to
  `command_id`, `lsn`, `kind`, `scope`, `segment_id`, `segment_offset`,
  `catalog_epoch`, `schema_epoch`, `payload_digest`, `external_refs`,
  `result_assertions`, `applied_lsn_state`, `replay_state`, and `cleanup_state`.
- `verify --dir <db> --read-only --command-wal --external-refs --json` verifies
  command WAL external-ref closure without mutation. JSON fields include
  `command_wal_checked`, `roots_checked`, `external_refs_declared`,
  `external_refs_canonical`, `external_refs_present`, `external_refs_missing`,
  `external_refs_corrupt`, `external_ref_closure_errors`, `applied_lsn_errors`,
  `cleanup_manifest_errors`, and `result`.
- `treemap command-wal classify --dir <db> --json` parses command WAL segment
  headers, frames, decoder outcomes, error categories, external-ref summaries,
  and redacted command summaries. The existing `wal_classify` value-log-oriented
  command must either be renamed to `vlog_classify` or kept explicitly
  documented as value-log-only to avoid operator confusion.

Required safe-delete statuses are `safe_cleaned_segment`, `pending_command_wal`,
`protected_external_ref`, `orphan_prepared_external_ref`,
`missing_required_external_ref`, `corrupt_required_external_ref`,
`cleanup_manifest_required`, `snapshot_pinned`, and `unknown_unclassified`.

The command WAL verification mode is read-only by default. Any repair, vacuum,
cleanup, or quarantine mutation must require an explicit mutating flag such as
`--repair`, `--vacuum-index`, or a future `--mutate`.

Required metric prefix: `treedb.command_wal.`. Required metrics include:
`append_ns/doc`, `bytes/doc`, `commands/sec`, `external_refs/doc`,
`pending_bytes`, `applied_lsn_lag`, `gc_protected_external_ref_bytes`,
`cleanup_ns/segment`, `recovery_commands/sec`, `recovery_payload_bytes/sec`,
`recovery_external_refs/sec`, `recovery_peak_heap_bytes`, `allocs/doc`, and
`bytes_allocated/doc`.

Resource-budget benchmark artifacts must include `durability_mode`,
`sync_policy`, `segment_size_bytes`, `command_kind`, `batch_docs`,
`doc_size_bytes`, `payload_format`, `external_ref_classes`, `collection_count`,
`backend`, `go_version`, and `commit`. Phase timings must include validate,
resolve helpers, callback execution, external-ref prepare, WAL encode, WAL
append, WAL sync, executor apply, root publish, `AppliedLSN` publish, checkpoint,
cleanup, and recovery replay.

The benchmark gate fails when required columns are missing, when formula-derived
bytes/doc is exceeded by more than 10 percent, or when an absolute ceiling from
resource accounting is exceeded, even when relative `benchstat` regression
thresholds pass. Required harnesses may use `cmd/collection_workload_bench`,
`cmd/collection_bench_matrix`, `cmd/collection_bench_report`, or an equivalent
`cmd/unified_bench` command WAL suite that emits the same schema.

Docs lint should enforce the observability contract once command WAL
implementation starts. Required lint checks:

- `user-command-wal.md` owns the active command support matrix;
- active specs outside `collection-wal-durability-plan.md` do not describe
  `wal/collection-l*.log`, `internal/collectionwal`, `CollectionSeq`, `WALLSN`,
  or collection applied watermarks as active implementation targets;
- `storage-format.md` names `AppliedCommandLSN` as the V1 storage target;
- `recovery.md` contains the stable recovery error category table;
- `verification.md` contains the required `treemap command-wal health`,
  `safe-delete`, `command`, `classify`, and `verify --command-wal` command names;
- the operator runbook states include `clean`, `pending`, `recovery_required`,
  `corrupt`, and `cleanup_debt`.

Production persistent column-store writes may start only after this command WAL
verification gate links to green typed-frame, `AppliedCommandLSN`, collection
command, catalog barrier, external-ref, backup/restore, and read-only-open
evidence.

### Public raw KV command-WAL cutover evidence

The first PR9 public cutover gate is:

- `TestPublicCommandWALRawKVWritesUseTypedFrames`

The historical strict PR9 performance gate is parity-plus. Its recorded point
`Set`, focused `Batch.Write`, `unified_bench` batch-write, and incompressible
value-log auto/off acceptance lanes must each report candidate throughput
strictly greater than `1.01x` of the relevant baseline. Any required lane in
that immutable acceptance artifact at or below `1.01x` is a failing gate,
including sub-parity results such as `0.80x`; those results may be recorded only
as failing evidence, not accepted evidence.

The current hosted incompressible value-log gate supersedes that lane's live
methodology under #3861/#3863 without rewriting the historical PR9 artifact.
`batch_write` measures front-end ingest before deferred value-log and leaf-log
publication, so the live gate uses `batch_write_steady` and profiles every exact
timed row. It publishes every raw wall-throughput ratio for diagnosis, but the
blocking pair ratio is off CPU sample seconds divided by auto CPU sample
seconds. The geometric mean of every fixed, order-balanced CPU-efficiency pair
must be strictly greater than `0.93x` on AMD EPYC 7763 runners or AMD EPYC
9V74 runners. Every other or unknown CPU model retains a threshold
strictly greater than `0.95x`. The evidence records the CPU model and selected
threshold, plus wall ratios, CPU sample seconds, and CPU-efficiency ratios.
Missing, ambiguous, or shorter-than-`0.25s` CPU profiles fail closed; rows are
never retried, selected, or discarded. One
favorable sample cannot override a mostly failing sample set. Each pair must
also keep the sum of the `total=` fields reported for `maindb/value_vlog` and
`maindb/leaf_vlog` less than or equal to `1.02x`. The checker separately
requires raw user values in both rows, block-compressed leaves in auto, and
uncompressed leaves in off; CPU-efficiency headroom cannot hide a broken
compression mode.

The same strict parity-plus rule applies to every historical command-WAL acceptance artifact
with a required performance gate: a passing status must have `>` throughput-gate
semantics, explicit `1.01x` minimum ratio thresholds, and recorded comparative
throughput ratios above that bar. Historical or diagnostic results below that
bar must be labeled as failing evidence.

This test must prove public `treedb.Open` can open a read-write
`command_wal_v2` handle, route raw KV writes through typed `RawKVBatch` command
frames, expose mode proof through stats, reopen without explicit backend-only
APIs, and recover final set/delete state. Mode proof must include cheap live
accepted/covered command-frame counters so benchmark artifacts do not require
diagnostic WAL segment scans. It is intentionally narrower than the future
cached typed-frame path: while this gate is active,
`treedb.write_path.mode=command_wal_cached` is the expected proof that public
command-WAL writes did not use the cached legacy redo journal.

Bounded-growth command-WAL evidence includes
`TestPublicCommandWALCheckpointCleansCoveredCommandJournalSegment`, which proves
checkpoint rotation and covered-segment cleanup, and
`TestPublicCommandWALAutoCheckpointUsesCommandWALBytes`, which proves
command-WAL cached mode feeds total command-WAL segment bytes into the
size-triggered auto-checkpoint loop while the legacy cached redo journal is
disabled. `TestCOWWriteAcknowledgesWhileWALByteSampleContended` holds the
journal lock during WAL cleanup after the write has appended. It verifies
visibility and acknowledgement while cleanup is held, a size checkpoint after
release without another write, and checked Close and reopen.

Post-frontier admission evidence includes
`TestCachingDB_CheckpointExternalCommandWALAdmitsAfterFrontierCut`, which latches
the pre-cut, post-cut, and pre-drain phases and proves that only the captured
frontier reaches the first backend boundary;
`TestCachingDB_CheckpointDrainRetainsWriterGateWithoutCommandWALCutover`, which
keeps cached redo-WAL, unsafe WAL-off, and hookless external-WAL modes blocked
through the drain; and
`TestPublicCommandWALAutoCheckpointOverlapAdmitsPostFrontierWrites`, which
admits concurrent public `Write` and `WriteSync` calls while checkpoint publish
remains latched. `TestPublicCommandWALCheckpointPostFrontierRangeWritesWaitForDrain`
proves that DB-level and pure-batch range spans instead wait for the full drain,
append no command frame while checkpoint publish is latched, record one
`checkpoint_drain` wait, and do not increment point-write admission.
Publish-error retry and crash/reopen cleanup coverage live in
`TestPublicCommandWALCheckpointPostFrontierAdmissionPropagatesPublishError` and
`TestPublicCommandWALCheckpointPostFrontierGenerationSurvivesCrashReopen`; the
latter forces value-log pointers, crashes after covered command-WAL cleanup,
replays the fresh post-cut segment, and verifies both values again after
`ValueLogGC`.

Deferred document-vector finalization is covered by
`TestServiceDeferredVectorBuildOptimizeCheckpointCrashReopen`, which exits
without close after successful Optimize and verifies the document and clean
query-ready vector generation on reopen.

## 12. Collections Document Formats

Invariant:
- Template-v1 collections persist their hash-to-numeric-ID template map in the
  collection-local `<collection>/templates` TreeDB ordered root.
- Template-v1 primary documents store compact `TD1D` bytes with numeric
  template IDs and resolve templates from the current batch or from the
  persisted template root.
- Secondary indexes, deletes, reopens, and index backfills use the template root
  instead of JSON parsing.

Coverage:
- `TreeDB/collections/template_v1_test.go`:
  - `TestTemplateV1CollectionInsertBatchIndexesAndTemplateRoot`
  - `TestTemplateV1CollectionReopenFindAndDelete`
  - `TestTemplateV1EncoderLearnsIDsAfterInsertBatch`
  - `TestTemplateV1EncoderLearnsExistingTemplateIDFromHashInsert`
  - `TestTemplateV1EncoderRejectsLearnedIDsAcrossCollections`
  - `TestTemplateV1StoredDocsRequireScopedEncoderInsert`
  - `TestTemplateV1EncoderAllowsSameCollectionHandleReuse`
  - `TestTemplateV1EncoderResetClearsLearnedIDs`
  - `TestTemplateV1EncoderConvertsNestedRootShapeObjectsWithLearnedIDs`
  - `TestTemplateV1EncoderLearnsBufferedTemplateIDs`
  - `TestTemplateV1EncoderReusesPersistedTemplateRoot`
  - `TestTemplateV1EncoderResetEmitsTemplateAgain`
  - `TestTemplateV1CreateIndexBackfillsFromTemplateRoot`
  - `TestTemplateV1MultiKeyIndex`
  - `TestTemplateV1NestedIndexExtraction`
- `TreeDB/collections/template_v1_stream_test.go`:
  - `TestEncodeTemplateV1DocumentJSONStreamParity`
  - `TestEncodeTemplateV1DocumentJSONStreamMalformed`
  - `TestTemplateV1EncoderEncodeDocumentJSON`
  - `TestTemplateV1EncoderCopyDoesNotLeakLearnedIDs`
  - `TestEncodeTemplateV1DocumentJSONDepthBoundary`
  - `TestEncodeTemplateV1DocumentJSONDeepNestedLargeString`
  - `TestEncodeTemplateV1DocumentJSONCallerOwnedOutputAndPoolSafety`
  - `BenchmarkEncodeTemplateV1DocumentJSON`
- `TreeDB/collections/overhead_bench_test.go`:
  - `BenchmarkCollectionOverheadPlanIndexedTemplateV1`
  - `BenchmarkCollectionOverheadIndexStateTemplateV1Extraction`

## 12.5 Typed-Column Schema Evolution and Migration Policy

Invariant:
- During pre-alpha, typed-column image, descriptor, manifest, and schema changes
  may reject existing DB directories rather than migrate them.
- Unsupported typed-column versions and schema/layout mismatches fail closed from
  headers, descriptors, manifest identities, or refs where possible before full
  payload decode or per-row allocation.
- Hot typed-column format/schema changes report baseline-versus-final `B/op` and
  `allocs/op` evidence or explicitly document a benchmarked fallback.

Coverage:
- Policy owner: `TreeDB/docs/spec/typed-column-schema-evolution.md`.
- Existing fail-closed coverage is distributed across typed-column adapter,
  publication, vector dense-section, int64 scan, and typed-asset maintenance
  tests in `TreeDB/collections` and `TreeDB/internal/typedcolumn`.
- Future format-version or schema-semantic changes must add targeted negative
  tests for unsupported image/descriptor versions, schema-hash mismatch,
  owner/value-type/vector-dim/fixed-width metadata mismatch, and manifest
  identity/ref mismatch in the package that owns the changed decoder.

## 12.6 Typed-Column Optimized-Consumer Capability Matrix

Invariant:
- Every current collection logical value type constant, `typedcolumn.ColumnType`,
  and `typedcolumn.Encoding` has an optimized-consumer tier entry or explicit
  compatibility/experimental classification.
- Graph-search-relevant typed-column state points to the generic tier matrix,
  with healthy current-format graph search requiring `mmap_direct` unless #2044
  admits a weaker tier with benchmark, allocation, and memory evidence.

Coverage:
- Policy owner: `TreeDB/docs/spec/typed-column-optimized-consumer-capabilities.md`.
- Docs lint: `TreeDB/docs/column_store_capability_matrix_test.go` fails when a
  new logical type, physical type, or encoding is added without matrix coverage,
  or when graph-search-relevant rows lose #2044/#2046 links.

## 12.7 Prepared Typed-Column Graph-Search Runtime Views

Invariant:
- Every current graph-search state role has a documented canonical persisted
  typed-column format, owner/state role, certification boundary, prepared runtime
  shape, hot-loop boundary, fallback/fail-closed rule, graph-row fallback
  prohibition, counters, tests, and benchmark evidence plan.
- Future typed-column graph-search dependencies cannot enter the healthy
  current-format path until their optimized runtime state is documented in the
  #2044 admission table, runtime enforcement fails closed, counters/tests exist,
  and #2037-style benchmarks prove no unaccepted material regression.

Coverage:
- Policy owner: `TreeDB/docs/spec/typed-column-graph-search-prepared-views.md`.
- Docs lint: `TreeDB/docs/graph_search_prepared_views_test.go` verifies the
  current base-vector, adjacency, inverse-norm, row-ref, and document-ID rows,
  the future type admission gate, graph-row fallback prohibition, and owner-doc
  links.
- The #2044 readiness/admission table is verified separately below; reusable
  certifier implementation remains owned by #2046; benchmark matrix evidence
  remains owned by #2037.

## 12.8 Graph-Search Typed-Column Optimized-State Admission Gate

Invariant:
- Every current graph-search optimized-state role has a readiness/admission row
  with status, #2047 tier, owner or manifest role, prepared runtime shape,
  hot-loop boundary, fallback/fail-closed rule, counters/tests, and benchmark or
  admission evidence fields.
- Current healthy base-vector, HNSW adjacency, inverse-norm, row-ref, and
  document-ID roles require `mmap_direct` unless the admission table explicitly
  admits a weaker tier with benchmark, allocation, memory, and wall-time
  evidence.
- Vector-index state roles added to `column_vector_index_state_manifest.go`
  cannot bypass the table; legacy graph-row and adjacency compatibility rows
  must remain fallback-only or fail closed.

Coverage:
- Policy owner: `TreeDB/docs/spec/typed-column-graph-search-admission.md`.
- Docs lint: `TreeDB/docs/graph_search_admission_test.go`:
  - `TestDocs_GraphSearchTypedColumnAdmissionGate`
  - `TestDocs_GraphSearchAdmissionCoversVectorIndexStateRoles`
  - `TestDocs_GraphSearchAdmissionHealthyRowsRequireMmapDirect`
  - `TestDocs_GraphSearchAdmissionLinkedFromOwners`
- Runtime prepared-view implementation remains owned by #2038/#2040/#2041 and
  combined routing remains owned by #2045; this section enforces the documented
  admission gate and fail-closed readiness fields.

## 12.9 Graph-Search Benchmark Truth Matrix

Invariant:
- Benchmark rows that compare graph-search source paths must carry stable labels
  for mode, timing boundary, concurrency, and fixture so legacy/direct graph-row
  controls, current TVIS/base typed-column routing rows, and combined prepared
  typed-column rows are not confused.
- After #2045/#2043, supported prepared typed-column rows are admission and
  fallback-readiness evidence, not final performance promotion by themselves.
  The `current_tvis_base_typed_column` label is retained for continuity and
  proves current-format routing selects the combined prepared view; it is not an
  unprepared hot-loop source route in healthy current-format readers. The matrix
  must call out non-apples-to-apples topology/search-work differences such as
  the #2043 612-versus-3340 visited_edges/search finding.
- Supported rows report `ns/op`, `ops/sec`, `B/op`, `allocs/op`, graph rows,
  candidates/search, edges/search, result/document counters, and direct/fallback
  typed-column source counters.
- The #2091 topology-parity benchmark must keep vectors, synthetic adjacency,
  query ordinal/order, `topK`, `efSearch`, filters, and timing boundary identical
  across the legacy graph-row/direct compatibility reader and the no-physical-row
  current prepared typed-column reader; parity tests must assert equal
  search-work counters and equivalent results before the benchmark evidence is
  used for #2035 promotion decisions.
- The #1979 batchability benchmark must be opt-in (`benchmark_debug`) and must
  report neighbor tile distribution, score-batch histograms, scored-versus-skipped
  neighbors, already-visited skips, layer-0 versus upper-layer work,
  frontier/top-k operation counts, visited-mark hits/misses, exact-mode candidate
  order summaries, `ns/op`, `ops/sec`, `B/op`, and `allocs/op` without changing
  traversal semantics or fixture topology.
- The #2103 promotion gate must prove that default gathered/indexed scoring is
  selected only for healthy eligible prepared typed-column search, that explicit
  scalar/default/indexed prepared results match, and that legacy graph-row/direct
  or non-prepared fallback routes keep default scalar scoring and existing
  fallback/source counters.

Coverage:
- Policy owner: `TreeDB/docs/spec/typed-column-graph-search-benchmark-matrix.md`.
- Code/test owners:
  - `TreeDB/collections/vector_graph_search_truth_matrix_2037_test.go`:
    `TestVectorGraphSearchTruthMatrixRows2037` freezes row labels and supported-row
    semantics; `TestVectorGraphSearchTruthMatrixMetricContract2037` freezes the
    required report-counter vocabulary.
  - `TreeDB/collections/column_vector_graph_topology_parity_2091_test.go`:
    `TestColumnVectorGraphSearchTopologyParity2091` freezes the #2091
    topology/search-work/result parity gate, and
    `BenchmarkColumnVectorGraphSearchTopologyParity2091` emits the equal-work
    graph-only and result-ID rows.
  - `TreeDB/collections/column_vector_graph_batchability_1979_test.go`:
    `TestColumnVectorGraphNativeSearchBenchmarkDebugCounters1979` checks #1979
    counter reconciliation, skip buckets, layer work, frontier/top-k counts, and
    exact-mode candidate-order summaries; `BenchmarkColumnVectorGraphSearchBatchability1979`
    emits the opt-in batchability/control-flow rows.
  - `TreeDB/collections/column_vector_graph_promotion_2103_test.go`:
    `TestColumnVectorGraphPreparedDefaultIndexedScoring2103`,
    `TestColumnVectorGraphNonPreparedDefaultScoringRemainsScalar2103`, and
    `TestColumnVectorGraphLegacyDefaultScoringRemainsScalar2103` freeze the
    default-gating decision; `BenchmarkColumnVectorGraphSearchPromotion2103`
    emits the default/scalar/indexed promotion rows.

## 12.10 Quantized Vector Score Planes

Invariant:
- Exact/default `column_graph` search remains authoritative float32-vector
  scoring unless callers explicitly select a named quantized score plane.
- `quantized_only` returns estimated legacy scalar_u8, explicit
  per-granule-alpha scalar_u8, pure-Go `rabitq_1bit`, or prototype `brq_1bit`
  scores from the selected named score plane. `Cosine` performs zero exact
  vector or norm reads; `InnerProduct` and `L2` read `inv_norm_by_ordinal` for
  norm decomposition without reading exact FP32 vectors. Omitted
  `scalar_u8_calibration` on newly declared `scalar_u8` indexes defaults to
  `per_granule_alpha` (`max_abs`); `{"mode":"legacy"}` is the explicit legacy
  path, and persisted metadata or historical JSONL imports that omit the field
  retain legacy v1 behavior.
- `quantized_rerank` uses the selected quantized traversal over the normalized
  `ef_search` candidate pool, trims to `QuantizedRerankCandidates`, exact-reranks
  only that shortlist by graph ordinal, and returns exact metric scores
  (`Cosine`, `InnerProduct`, or negative squared `L2`).
- Missing, stale, mismatched, unsupported, or unprepared quantized assets fail
  closed with no hidden exact fallback.
- Public hybrid `quantized_rerank` uses the same admitted scalar-u8 traversal
  and authoritative FP32 rerank under one captured owner. Exact remains the
  default; selected requests use fixed source budgets, truthful typed-exact or
  typed-HNSW receipts, bounded final fetch, and zero output-vector bytes unless
  embeddings are explicitly requested.

Coverage:
- Policy owner: `TreeDB/docs/spec/quantized-vector-index.md`.
- Runtime tests:
  - `TreeDB/collections/column_vector_graph_quantized_asset_test.go` covers
    scalar_u8 asset build/prepare/reopen, per-granule-alpha metadata
    build/persist/reopen/reference-code validation, quantized_only score
    semantics, quantized_rerank exact shortlist ranking, normalized `ef_search`
    traversal before trim, multiple quantized indexes, concurrency, and
    fail-closed asset validation.
  - `TreeDB/collections/column_vector_graph_rabitq_quantized_asset_test.go`
    covers `rabitq_1bit` asset build/prepare/reopen, pure-Go scorer parity,
    lower-level and collection buffered quantized search, exact-read guardrails,
    cache/lifecycle behavior, allocation guardrails, and fail-closed asset
    validation.
  - `TreeDB/collections/column_vector_graph_brq_quantized_asset_test.go` covers
    `brq_1bit` definition normalization, asset build/prepare/reopen, oracle
    parity, lower-level buffered quantized search, exact-read guardrails,
    allocation guardrails, BRQ counters, and fail-closed asset validation.
  - `TreeDB/collections/column_vector_graph_quantized_metric_parity_test.go`
    covers quantized metric parity (`Cosine`, `InnerProduct`, `L2`) across
    `scalar_u8`, calibrated per-granule-alpha `scalar_u8`, `rabitq_1bit`, and
    `brq_1bit` in `quantized_only` and `quantized_rerank` modes, including
    Recall@10 on non-unit-norm datasets, zero-vector/zero-query edge cases,
    filtered exact-bitmap, online-delta, reopen persistence, calibrated small-query
    stability, and exact-only subnormal rebuild/search compatibility (#6499).
  - `TreeDB/collections/vector_index_search_test.go` covers public exact,
    quantized_only, quantized_rerank, searcher buffer, and missing-name behavior.
  - `TreeDB/collections/typed_graph_hybrid_test.go` covers coherent selected
    hybrid ownership across concurrent publication, response ownership, scalar
    strategies, and independent filter budgets.
  - `TreeDB/documentservice/typed_hybrid_test.go` covers public service/HTTP
    selection, truthful selective/empty routing, cancellation, omitted
    embeddings, and invalid field/asset combinations. The Python client model,
    HTTP, and integration tests cover request serialization and receipt decode.
  - `TreeDB/internal/quantizedasset/quantized_asset_test.go` covers prepared
    ordinal readers, mixed row-count granule metadata roles, role/schema
    validation, footprint metrics, and scorer-shaped allocation benchmarks.
- Benchmarks:
  - `BenchmarkColumnGraphScalarU8QuantizedScorePlanes1926` reports exact vs
    `quantized_only` vs `quantized_rerank` `ns/op`, `ops/sec`, `B/op`,
    `allocs/op`, recall@K, candidate/rerank counts, code bytes, exact vector/norm
    bytes, fallback counters, and asset bytes/vector on one fixture.
  - `BenchmarkVectorIndexSearcherColumnGraphScalarU8QuantizedAlphaSearchWithBuffer2414`
    and `BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphScalarU8QuantizedAlpha2415`
    report explicit per-granule-alpha scalar_u8 lower-level/collection rows and
    `quantized_score_codec_scalar_u8_alpha/search` counters for the #2845 gate.
  - `BenchmarkColumnGraphScalarU8QuantizedRebuildStorage1926` reports rebuild
    cost and storage/asset bytes for exact assets versus legacy and
    per-granule-alpha scalar_u8 assets, including alpha metadata bytes,
    alpha distribution, and code-boundary rate for calibrated rows.
  - `BenchmarkVectorIndexSearcherColumnGraphRabitQQuantizedSearchWithBuffer2451`,
    `BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphRabitQQuantized2452`,
    and `BenchmarkColumnGraphRabitQQuantizedRebuildStorage2450` report pure-Go
    RaBitQ lower-level/collection buffered search, c=1/c=8 concurrency rows,
    logical code bytes/vector, actual asset bytes/vector, exact-read counters,
    recall@K, and storage overhead for #2454 closeout.
  - `BenchmarkVectorIndexSearcherColumnGraphBRQQuantizedSearchWithBuffer2481`
    and `BenchmarkColumnGraphBRQQuantizedRebuildStorage2481` report prototype
    BRQ lower-level buffered search, BRQ-specific counters, exact-read
    guardrails, logical code bytes/vector, asset bytes/vector, recall@K, and
    rebuild/storage overhead.
  - `BenchmarkTypedGraphHybridPublicRoutes4767` compares exact and selected
    SQ8+rerank on the same unfiltered admitted hybrid fixture and reports route,
    quantized/rerank/packed work, fused candidates, final fetches, embedding
    output bytes, `ns/op`, `B/op`, and `allocs/op`.

## 13. Native Wire Protocol

Invariant:
- Native-wire v1 code that advertises protocol support must enforce frame,
  section, command-schema, feature-negotiation, and deterministic command-entry
  rules from `TreeDB/docs/spec/native-wire-protocol.md`.
- Protocol implementation work must keep schema IDs, codec constants, golden
  fixtures, fuzz targets, parity tests, deterministic-entry tests, benchmark
  labels, and observability counters aligned with
  `TreeDB/docs/spec/native-wire-implementation-guidelines.md`.

Coverage:
- `TreeDB/internal/nativewire/schema_test.go`:
  - command-header golden fixture,
  - command-schema validation for required sections, duplicate singleton
    sections, unknown critical sections, and unsupported command versions.
- `TreeDB/internal/nativewire/codec_test.go`:
  - frame-header golden fixture and malformed/unsupported header rejection,
  - section and byte-vector round trips,
  - byte-vector length-mismatch rejection.
- `TreeDB/internal/nativewire/fuzz_test.go`:
  - fuzz targets for frame-header, section-envelope, byte-vector decoding, and
    command-schema validation.
- `TreeDB/internal/nativewire/deterministic_test.go`:
  - deterministic-entry golden fixture and transport-field independence,
  - deterministic-entry rejection for missing distributed guards.
- `TreeDB/internal/nativewire/bench_test.go`:
  - nativewire benchmark cases for every command schema marked
    `BenchmarkRequired`,
  - reusable section and byte-vector decode scratch tests,
  - allocation guard tests for warmed frame, command-header, section,
    byte-vector, schema-validation, and deterministic-entry paths,
  - `BenchmarkNativewire...` coverage for frame headers, command headers, byte
    vectors, request body section encoding/decoding, decode+validate, and
    deterministic-entry encoding.

Collection metadata V7 coverage:
- `TreeDB/nativewire/text_metadata_v7_test.go`:
  - `TestTextMetadataV7PublicCreateListReopen` checks real client/server
    Create/List and durable reopen through the ordinary shared COW factory,
    across JSON/BSON/template-v1 and explicit text V1/V2, with complete text
    declaration and catalog equality.
  - `TestTextMetadataV7CanonicalCodecAndDeterministicCreate` checks exact V7
    catalog-payload bytes, deterministic re-encoding and deterministic-entry
    admission. The opaque section 107 registry contract and existing ID/entry
    goldens stay unchanged.
  - `TestTextMetadataV7InvalidDeclarationsHaveNoEffects` and
    `TestTextMetadataV7HostilePayloadsHaveNoEffects` cover unsupported semantic
    declarations and malformed, unknown, duplicate, trailing, mismatched and
    bounded payloads without catalog-version or WAL-LSN effects.
- `TreeDB/internal/raftapply/text_metadata_v7_test.go`:
  - `TestCreateCollectionMetaV7LowersFullTextDeclaration` checks full V7
    declaration lowering and malformed-envelope rejection.
- Existing `TestCollectionMetaNilColumnStoreExactV5Bytes`,
  `TestCollectionMetaPhysicalV6RoundTripAndCreateValidation`,
  `TestMetadataDurableColumnStoreExceedsCreateBounds` and
  `TestMetadataOversizedColumnStoreBytesRefusesCreate` remain compatibility and
  column-authority controls.

Focused selectors are `go test ./TreeDB/nativewire -run TestTextMetadataV7`
and `go test ./TreeDB/internal/raftapply -run TestCreateCollectionMetaV7`.
Affected-package qualification also includes collections, internal/nativewire,
internal/raftentry, internal/raftapply and nativewire. These controls map the
metadata change; they do not substitute for current-head runtime evidence,
live distributed qualification or final product performance gates.

The original R0 codec entries above do not alone establish server parity;
current server changes also require their mapped public lifecycle controls.

# Vector partition M1 verification

M1 verification covers canonical bounded codec round-trip, typed asset
verification, active/retired lifecycle, fail-closed reachability, Raft snapshot
archive inclusion, and column-asset GC eligibility after durable retirement.
It does not claim ANN query serving. Reader pins cover only this generation's
local cleanup lifecycle; they do not imply a query-serving or cluster-cutover
contract.

# Vector partition owner-scoped search-plan verification

The schema-7 path uses a bounded root and immutable owner/domain directory
pages. `TestVectorPartitionDirectoryPageV2OwnerSelectionAndRefusals` checks
owner selection and missing, corrupt, misbound or incorrectly ordered pages;
`TestVectorPartitionDirectoryPageV2StreamingWriterTails` covers bounded writer
tails. The `TestVectorPartitionPagedRoot*V2` cases cover the 64 KiB root codec,
mixed inline/paged refusal, identity/digest bindings, copied root lifetime,
legacy runtime/reclaim refusal and count-independent root decode allocation.

`TestVectorPartitionPagedSourceSessionV2VerifiesCompletedOwner` exercises
completed durable source imports, owner-bound source verification, source-only
Stage, reopen and session lifetime. Its current-chunk and concurrent-traversal
subtests check verified chunk reuse and replacement, complete identity matching,
cancellation, independently owned returned rows and traversal-local state under
the race detector. `TestANNOwnerCommitmentV2BindsExactCanonicalIntent`
checks the semantic domain/member commitment independently of physical page
layout. `TestVectorPartitionPagedGraphV2BuildStageReopen` exercises the combined
source/ANN producer, exact retry, one colocated graph per domain, reopened local
search and source provenance. `TestPrepareVectorPartitionSourcesV2UsesCompletedDurableOwnerImports`
reaches these producers from the applied Raft BUILD identity and actual local
hosting. Unsupported stable lifecycle namespace platforms must refuse before
creating the store or retaining producer pins.

The source-only producer refuses nodes that also require local ANN output.
The combined producer consumes source and ANN input once, verifies complete
owner commitments, builds one bounded domain through the existing Vamana core,
and stages the complete local closure. Local domain readers retain an
independent generation pin after their parent source session closes. These
checks do not admit distributed activation/search; those schema-7 paths remain
refused pending the P3 contract. Destructive schema-7 generation retirement
also remains refused before tombstone or lifecycle mutation.

The older `TestVectorPartitionOwnerSearchOpenPlan*V2` and
`TestOwnerGenerationSource*V2` cases retain intermediate owner-plan and legacy
public-open coverage. Their constructor allocation benchmark excludes V1
manifest acquisition/decoding and cannot establish bounded paged public open.
Full #4808 acceptance requires complete public build/open growth and resource
measurements, partial-build failure cleanup, snapshot/GC protection and
current-head platform/race checks. The producer uses separate private segments
for temporary intent and final output, with exact-identity cleanup for ordinary
failures. It requires an active recovery-authoritative source directory before
writing pages, so existing explicit column-asset GC can reclaim crash orphans.
Repeated crashes without that maintenance can still accumulate disk usage.

The `TestVectorPartitionPagedPrivateSegmentV2*` cases exercise process-crash
orphan GC, rebound-child refusal, retained parent-sync debt, constructor failure
recovery, changed frontiers and colliding write-lock stripes during shutdown.
The combined graph case checks selected snapshot closure and active-reader GC
protection, including corrupt transitive graph sections. Focused cleanup,
race, native preparation and storage-name checks passed on the retained
cleanup6 checkpoint. The legacy ConditionalTxn guard passed eight alternating
matched pairs after optional resource metadata became lazy: 152662.5 to 152662
bytes/op, with 281 allocations/op unchanged. Enabled DPM2 imports retain a
measured incremental 218 allocations for continuous imports and 310 after
reopen at the small32 boundary; these costs are separate from the passing
canonical-directory growth bound and remain subject to allocation review.

The call-local chunk repair at `f7edce49b` passed focused and race checks plus
three independent matched processes for each of five public build/open cases.
The 1024-row build median fell from 239.09 to 50.64 ms and 193.08 to 42.67 MB;
cold open with 256 local rows fell from 27.69 to 2.61 ms and 23.80 to 2.88 MB.
All five measured cases improved. `BenchmarkVectorPartitionPagedProjectionV2`
also separates fixture setup, global-map admission, build/Stage, cold open,
reused-session domain open and warmed local search. Remote fixture entries
represent admitted semantic metadata, not distributed storage preparation.
The complete matched matrix uses 32/256/1024 local rows, 0/1024/8192 remote
metadata entries and three independent alternating processes per arm/case.
All 216 build/open/search processes and 18 separate map-admission processes
pass. All 36 stage time medians and all 27 build/open allocation medians
improve; warmed local search remains 160 bytes and two allocations per call
in every cell. Global map admission still grows with remote metadata; its
8192-entry candidate median is 2.68 ms, 4.28 MB and 81788 allocations.
Fixture setup metrics exclude retained session/domain preparation in warm
cases; whole-process RSS and heap observations include it.

Process RSS improves in 34 of 36 cells, but warmed search with 32 local rows
and 1024 remote entries consistently rises from a 50344 KiB median to 62392
KiB (+24%). This real process-peak increase remains in the original matrix.
Three paired phase diagnostics locate the excess during the second fixture's
import, before its changed build/open paths: live heap and heap-in-use are
essentially equal, while anonymous resident memory differs. File-backed
residency is similar, and queries add approximately 127 KiB in both arms.
The candidate has lower RSS in all three single-fixture runs. These observations
support sensitivity to preceding fixture allocation/GC history; they do not
isolate the complete page-residency mechanism or establish a long-running RSS
plateau. No forced GC or fixture-lifetime adjustment replaces the original
measurement.

Component performance review accepts the build/open gains with this measured
RSS limitation; it makes no universal resident-memory improvement claim. The
unchanged-production phase packet retains 74 authenticated receipts and 18
successful exits at `growth-rss2` under the P2 evidence root, with manifest
`4317f88aef8cd4d8f63f19a7c4c669cb05fde701350c8480861e035dc189ef0b`.
Current-head platform checks and mature review remain required. These
small-fixture results do not establish P2 readiness or distributed capacity.

`TestSourceShardMapDocumentTokenIdentityV2` pins exact-byte token vectors;
`TestSourceShardMapBoundImmutableLookupV2` and
`TestSourceShardMapRefusesIdentityCoverageDriftV2` exercise immutable lookup,
wrong-shard refusal, epoch/collection/digest drift and complete range coverage.
`TestSourceShardMapSameTokenRangeDoesNotAliasIDsV2` checks exact-ID duplicate
semantics and caller input lifetime. `BenchmarkSourceShardMapResolveDocumentIDV2`
measures the enabled token/lookup cost; map validation does not grant catalog
authority or persist import progress.

`TestVectorPartitionLegacyByteCompatibilityProbeV2` uses only schema-6 APIs
and the same fixture on the candidate and exact D0 base; the scoped owner-local
workflow compares binary, JSON, integrity and ready digests. The workflow also
records exact-head Go version, focused/race checks and constructor benchmarks.

# Vector partition V1 correctness and approximation verification

The snapshot-bound V1 admission contract has disjoint exact and ANN gates. The
production-path exact-union gate opens every generation-pinned persistent pack
and requires canonical FP32 stable-ID and score-bit parity with the canonical
source oracle; it does not use the historical float64/modulo fixture oracle as
the V1 production gate. Partition-local HNSW remains recall-qualified
approximate even when every partition is probed. Documentation admission pins
the public identity/route/asset error taxonomy and the IDs/scores-only,
all-or-error, mutation-invalidation boundary.

Coverage and commands:

- `cmd/treedb_vector_partition_bench/m8_production_assets_test.go`:
  `TestM8ProductionMultiGroupAssetsCheckedIn10kCISmokeV1` proves the
  generation-pinned exact union against the canonical source oracle, including
  FP32 score bits, stable-ID ties, and dedupe.
- `cmd/treedb_vector_partition_bench/main_test.go`:
  `TestPartitionLocalHNSWStageIsRecallQualifiedNotExact` prevents the
  all-partition HNSW result label from drifting into an exact claim.
- `TreeDB/docs/vector_partition_raft_v1_test.go`:
  `TestDocsVectorPartitionV1CorrectnessAndApproximationContract` admits the
  frozen V1 specification and this verification entry.

```sh
GOWORK=off go test -count=1 ./cmd/treedb_vector_partition_bench -run 'Test(M8ProductionMultiGroupAssetsCheckedIn10kCISmokeV1|PartitionLocalHNSWStageIsRecallQualifiedNotExact)'
GOWORK=off go test -count=1 ./TreeDB/docs -run TestDocsVectorPartitionV1CorrectnessAndApproximationContract
```

The #4775 domain-graph storage gate is
`TestVectorPartitionDomainPackSectionsOpenWithoutReassemblyV1`,
`TestVectorPartitionDomainPackMaterializesOneChunkedSearcherV1`, and
`TestVectorPartitionDomainPackRejectsOneByteOversizeRecordV1`. Together they
compare an unchunked and forced-split V6 graph through the same traversal and
canonical top-10 path, require an in-frontier cross-chunk edge, prove one
searcher plus truthful chunk receipts for a multi-pack domain, and reject
missing, duplicate, mixed-generation, canceled and indivisible inputs without
mapped-handle leaks. Manifest, coordinator and M8 tests separately require
canonical gap-free IDs, co-location and one domain anchor/search/partial.

```sh
GOWORK=off go test ./TreeDB/collections ./TreeDB/nativewire ./cmd/treedb_vector_partition_bench \
  -run 'Test(VectorPartitionDomainPack|VectorPartitionCoordinator|M8LocalSearchFanoutIsOneGraphPerDomain)' -count=1
```

# Vector partition standalone live-delta verification

The #4324 extension keeps one immutable partition generation bound to the
registered collection `VectorIndex` while acknowledged standalone mutations
publish one atomic live revision and exact source coverage. Verification must
prove mutation visibility and shadowing, one delta search per logical domain,
fail-closed persistence/recovery, bounded reconciliation, request-wide proof
identity, and unchanged replicated-lifecycle behavior. A passing route reports
zero request-path full rebuilds and zero exact fallbacks; base/delta candidate
work and returned-result contribution remain separately attributable.

Coverage:

- `TreeDB/collections/vector_index_partition_live_v1_test.go` covers insert,
  replacement, delete, A-to-B-to-A movement, stale-base exclusion before HNSW
  top-k admission, atomic pinned revisions, repeated-update capacity cutover,
  byte-cap reclaim for single and batch replacements, true unreclaimable-cap
  rejection, pinned-view retirement, publication-barrier immutable-generation
  rebind, monotonic retired-domain epochs across native-root reopen, missing-
  tombstone rejection, V1-to-V3 complete materialization, public-mutation/
  rollback exclusion, snapshot corruption, first-binding durability,
  checkpoint/close/reopen, and command-WAL replay.
  The focused `TestVectorIndexPartitionLive*` family is the canonical local
  lifecycle gate.
- `TestVectorPartitionLiveColdPreparedMutationLoadsDurableOverlayV1` verifies
  an ordinary cold manager restores an acknowledged durable overlay before the
  next actual prepared Append and preserves both owners and the exact durable
  preparation completion through warm publication, cold publication and reopen,
  with zero graph rebuilds. `TestFixedPeerVectorInitializationLiveOverlaySnapshotTailRecoveryV1`
  acknowledges an actual live insert before a real provider snapshot and retains
  the fixture's tail, exact-retry, close/reopen, visibility and strict-search
  checks. It also checks each voter retains its exact local durable completion
  before the snapshot and after tail recovery, and activates serving under the
  existing current-DB/catalog guards. It does not add snapshot persistence commands.
- The V2-focused structural and concurrency gates
  `TestVectorIndexPartitionLiveNativeDeltaTouchesOnlyChangedRecordsV2`,
  `TestVectorIndexPartitionLiveReplayCandidateSynchronizesSharedOwnersV2`,
  `TestVectorIndexPartitionLiveReplayDomainTransactionRollbackRetryV2`,
  `TestVectorIndexPartitionLiveReplayHandoffBlocksOrdinaryPinV2`, and
  `TestVectorIndexPartitionLiveReplayAcceptedFailureInvalidatesV2` prove that a
  mutation emits only compact metadata, one changed owner, and dirty records
  from touched domains; speculative graph edits remain invisible; rollback is
  byte-for-byte deterministic; handoff blocks new pins until the new view is
  complete; and accepted handoff failure invalidates the carrier.
- `TreeDB/collections/vector_partition_persistent_searcher_v1_test.go` proves
  only standalone live generation opens build and charge the stable-ID
  eligibility map; immutable and replicated generation opens retain their
  prior heap/load behavior.
- `TreeDB/nativewire/vector_partition_live_production_v1_test.go` composes a
  real collection generation source, two production shard services, and the
  public coordinator. One logical domain spans two packs and two groups but is
  assigned and searched once. The fixture covers immediate insert/update/
  delete/domain movement, stale-nearest exclusion, warm pack reuse, cold
  post-mutation authority reload, unrelated DB publication, live-identity
  mismatch, checkpoint/close/reopen recovery, and zero exact-fallback/request-
  rebuild counters. The focused production gates are
  `TestVectorPartitionLiveProductionCoordinatorMutationAndColdReloadV1` and
  `TestVectorPartitionLiveProductionCheckpointCloseReopenV1`.

The namespace-backed persistence fixtures are platform-gated; Linux CI is the
authoritative runtime gate. Darwin still compiles them and reports a skip.

`BenchmarkVectorPartitionLiveProductionCoordinatorV1` is a bounded enabling
fixture, not final H-C, paid, or service-capacity evidence. It compares the
same production topology at one and 1,024 live owners with the identical fixed
one-update/one-search sequence. The old snapshot-invalidation path is a
correctness baseline, not a throughput comparison cell. The benchmark measures
the expected first result as recall@1 rather than requiring approximate HNSW to
be exact; lower recall remains visible capacity evidence while execution errors,
fallbacks, and request-path rebuilds fail the run. It also reports `ns/op`,
`B/op`, `allocs/op`, p99 search latency,
achieved writes/searches, base/delta candidate work and result contribution,
logical domains, selected packs, live owner/delta size, cutovers, observed
storage bytes, response-reported pack-heap footprint per operation, reachable
process heap while the live fixture remains open, and exact-fallback,
request-rebuild, and error counts. Use the fixed iteration count and three
repetitions for comparable local results; Linux is required for execution.
The profiling commands record CPU, allocation, and mutex-contention profiles;
the in-benchmark reachable-process-heap metric is the live-fixture retention
observation, while `/usr/bin/time -v` records peak RSS. Neither the allocation
profile nor response pack footprint is presented as retained overlay growth.
These bounded local profiles do not replace the H-C qualification owned by
#4249.

`TestM8ScalingComparisonCompleteBlocksV1`,
`TestM8ScalingComparisonIdentityAndPackingV1` and
`TestM8ScalingLogicalUnionV1` check five complete comparison blocks, failed-row
retention, frozen identity/settings and unchanged logical membership across
physical packing. `TestM8WholeCollectionPopulationV1` and
`TestM8WholeCollectionAdmissionV1` cover complete ordinary-reference outcomes
and refusal before output creation. On Linux,
`TestM8WholeCollectionReadOnlyPublicPathV1` verifies persisted-source reopen,
ordinary public search with worker-owned buffers at c1/c32, path counters,
truth-ID recall, error retention and unchanged source identity. These are
measurement-apparatus checks, not final qualification; the ordinary HNSW
in-process reference is not a same-algorithm/native-TCP comparator. See the
[comparison runbook](../performance/vector-partition-m8.md#fixed-cross-report-comparisons-and-ordinary-reference-4753).

`TestVectorPartitionLiveSelectedLifecycleV1` adds a bounded selected-product
component gate:512 procedural768D rows, approximate routing, selected Vamana
immutable packs and the native HNSW delta, TCP mutations/shard requests, and
independent concurrent readers/writer. It validates canonical truth against
the actual revision/coverage, acknowledged-write freshness, exact physical
pack expansion and every terminal attempt. Insert/delete/domain movement,
metadata-only updates, cold sources, checkpoint-backed durable-ack crash,
reopen and active-generation GC are checked separately, including native
document visibility. A quiesced full-source/partition/router replacement absorbs
the overlay; a held old-generation reader pin fences deletion, and repeated
reclamation plus physical absence and reopened new-generation searches are
checked. Deletion must be observable in the initial ANN result, and cross-domain
movement uses verified live owners, not inferred approximate-router winners.
`TestVectorPartitionLiveLifecycleReceiptRejectsV1` provides hostile population,
freshness, route and current-vector/tombstone score controls.
`TestVectorPartitionLiveBoundedTruthV1` compares the unchanged-top-K plus touched
delta oracle with a complete scan, including ties, replacements and deletions.
See the [component gate runbook](../performance/vector-partition-m8.md#selected-product-standalone-lifecycle-component-gate-4753)
for receipts and the opt-in pinned100K/768D real fixture. The default procedural
corpus and test read proof do not establish real-data scale or replicated/public
live serving. The maintenance-window replacement is not automatic online fold;
adding the real-fixture path does not by itself earn a retained real-data pass.

```sh
GOWORK=off go test -count=1 ./TreeDB/collections -run 'TestVectorIndexPartitionLive|TestVectorPartitionHNSWExcludesMoreThanTopKBeforeAdmission|TestVectorPartitionSearcherExcludesStaleBeforeTopK'
GOWORK=off go test -count=1 ./TreeDB/nativewire -run 'Test(VectorPartitionLiveProduction|VectorPartitionCoordinator|VectorPartitionShardSearch|CollectionVectorPartitionGenerationSource)'
GOWORK=off go test -race -count=1 ./TreeDB/collections -run 'Test(VectorIndexPartitionLive|VectorPartitionHNSWExcludesMoreThanTopKBeforeAdmission)'
GOWORK=off go test -race -count=1 ./TreeDB/nativewire -run 'Test(VectorPartitionLiveProduction|VectorPartitionCoordinator|VectorPartitionShardSearch)'
GOWORK=off go test ./TreeDB/nativewire -run '^$' -bench '^BenchmarkVectorPartitionLiveProductionCoordinatorV1$' -benchmem -benchtime=20x -count=3
PROFILE_DIR=$(mktemp -d /tmp/gomap_4324_profiles_XXXXXX)
GOWORK=off go test -c -o "$PROFILE_DIR/nativewire.test" ./TreeDB/nativewire
for CELL in live_overlay_1_id_update_search_1_to_1 live_overlay_1024_ids_update_search_1_to_1; do
  /usr/bin/time -v "$PROFILE_DIR/nativewire.test" -test.run '^$' -test.bench "^BenchmarkVectorPartitionLiveProductionCoordinatorV1/$CELL$" -test.benchmem -test.benchtime=20x -test.count=1 -test.cpuprofile "$PROFILE_DIR/$CELL.cpu.pprof" -test.memprofile "$PROFILE_DIR/$CELL.alloc.pprof" -test.mutexprofile "$PROFILE_DIR/$CELL.mutex.pprof"
done
```

`BenchmarkVectorIndexPartitionLiveIncrementalPublicationV2` is the bounded
publication microbenchmark for #4720. Both cells replace one stable ID in one
logical domain; only the pre-existing owner count differs (one versus 1,024).
It reports the root-delta record count and bytes in addition to `ns/op`, `B/op`,
and `allocs/op`. The timed path includes persistence acknowledgement through
the maintained O(1) byte/mutation state, then rolls the speculative transaction
back so all operations start from the identical durable base. The expected
result is dirty-neighborhood scaling: the 1,024-owner cell must not serialize,
allocate, or rescan the full owner table or domain graph. It is enabling local
evidence, not service capacity.

```sh
GOWORK=off go test ./TreeDB/collections -run '^$' -bench '^BenchmarkVectorIndexPartitionLiveIncrementalPublicationV2$' -benchmem -benchtime=20x -count=3
```

# Vector partition M6 coordinator verification

M6 verification requires one exact M1/M4 generation per request, deterministic
grouping and chunking, a fixed-size fanout pool, bounded not-leader retry,
effective wall-clock deadline propagation, strict M5 response/read-proof
validation, stable-ID dedupe, deterministic top-k, and all-or-error
cancellation with every started worker joined. Caller, coordinator, and M5
byte/count ceilings must all pass before a successful response is published.

Coverage:

- `TreeDB/nativewire/vector_partition_coordinator_v1_test.go` covers
  deterministic grouping/chunking/dedupe/merge, all-partition parity and stable
  ties, short live corpora, mixed-generation rejection before dispatch,
  corrupt proofs/partials, bounded redirects, terminal sibling cancellation
  with no partial response, actual response-byte/candidate enforcement,
  deadline propagation/clamping, wall-clock cancellation/join, and the
  concurrent-request cap.
- `cmd/treedb_vector_partition_bench/main_test.go` covers the genuine M4/M6
  composition and local-simulation labels, bounded 1M-vector M6 preflight, and
  explicit source-HNSW-degree control with its legacy default.
- `TreeDB/docs/vector_partition_raft_v1_test.go` pins the M6 spec, evidence
  boundary, exact measured-head provenance, and retained-record hashes.

The accepted 1M-vector row is an all-partition correctness row using an
in-process M5-contract simulation and synthetic read proof. It is not network,
production Raft, or M8 evidence. See
`TreeDB/docs/performance/vector-partition-m6.md`.

## M8 opt-in graph-quality attribution (#4744)

`cmd/treedb_vector_partition_bench/m8_coverage_cost_test.go` checks the top-10
mask DP against exhaustive subsets, additive physical costs, simultaneous-budget
counterexamples, checked bounds, cancellation and owned scratch/results.
`m8_no_coarsening_test.go` checks all-pack nearest-member reduction, eligibility
empties, ties, duplicate route rejection and nested actual truth masks.

`m8_quality_integration_test.go` exercises real persisted local packs and fresh
prepared owners, exact canonical-union parity, DP/legacy-oracle parity across
probe counts, trace/ordinary result-and-work parity, replay identity, physical
pack expansion, CLI/child propagation, selected/missing/forged evidence, and
work/memory rejection. These tests preserve the existing public serving policy;
they are not a 100K/250K scaling result, fresh holdout, or Raft qualification.

`m8_quality_replay_review_test.go` verifies that schema-valid forged static
quality evidence in failed-coverage rows is rejected after independent asset
reopen, and that canceled trace preparation does not publish a cache.
`TreeDB/collections/vector_partition_trace_ids_test.go` covers cancellation
before and during the offline ID copy, reader-pin release, retry, and ownership
of returned IDs after close. The shared `BenchmarkM8RouterOrdinaryPathV1` measures
unchanged router-only work as the stacked policy diagnostic's control; it is not
full partition-search or service QPS.

`cmd/treedb_vector_partition_bench/fixture_query_offset_test.go` verifies CLI and
manifest query-range admission, zero-offset manifest bytes/checksum/cache
compatibility, unchanged corpus generation, fresh query ordinals and identities,
and negative/overflow/legacy rejection. The calibration builder test also checks
offset-aware selected queries and retained-source truth parity, with invalid
ranges rejected before corpus allocation. These are provenance/correctness
checks, not an observed fresh-holdout or baseline performance result.

`m8_report_replay_test.go` checks required independent pins before I/O, frozen
fixture/query-offset and argv identities before expensive work, dirty or mixed
source/executable/variant rejection, canonical root containment, escaping
symlinks, report digest and bounded/trailing-JSON rejection. The command reuses
the real production profile, command/executable, truth-anchor, transcript,
resource and retained-asset/attribution verifiers; these boundary tests do not
substitute for a complete successful replay of real retained artifacts. Its
`REPLAY_ACCEPTED_NOT_QUALIFICATION` result does not assert a campaign or baseline
acceptance and does not modify historical `validate-qualification`.

## R reference-topology correction (#4773)

`TreeDB/internal/vectorpartition/router_all_levels_test.go` verifies that a
logical domain is an unrepresented container whose depth-zero nodes are genuine
bucket centroids, and that residual quota is assigned only to splittable
buckets. `router_test.go` covers the deterministic sampled initializer, the
bounded forest-work proof, v3 defaults, and forged build-metadata rejection.
`TreeDB/collections/vector_partition_router_v1_test.go` preserves build,
publication, reopen, pin, and strict old-record rejection across the corrected
multi-root topology. These are product and format gates, not retained
qualification evidence.

## L canonical partition-local HNSW (#4774)

`TestVectorIndexCanonicalInsertPreservesUpperSearchSetForDescent` and
`TestVectorIndexConstructionSearchDescendsWithFullSeedSet` cover full bounded
SEARCH-LAYER descent across construction levels. The local-searcher exact/HNSW
tests cover deterministic public rescoring, non-excluded exact work, and strict
combined score budgets. The version-5 pack test rejects disconnected ordinal
reseeding. Run:

```sh
GOWORK=off go test -count=1 ./TreeDB/collections -run 'Test(VectorIndexCanonicalInsertPreservesUpperSearchSetForDescent|VectorIndexConstructionSearchDescendsWithFullSeedSet|VectorPartitionLocalSearcherV1(ExactStableIDsAndPins|HNSWCanonicalizesFP32TieOrder|PinnedExactPackScanV1)|ColumnHNSWCanonicalPartitionPackDoesNotReseedDisconnectedRowsV5)'
```

Manifest mutation, READY-promotion round trip, explicit graph-variant identity,
and persistent-searcher reopen/corruption tests own VPM1 v6, VRP1 v4, canonical
pack v5, and recovery fail-closed behavior. Live-delta stale-ID exclusion stays
under the standalone live-delta commands above. Shard/coordinator tests cover
score-budget transport, per-query accounting even without optional statistics,
cross-partition exhaustion, and corrupt or over-budget responses. Run:

```sh
GOWORK=off go test -count=1 ./TreeDB/collections -run 'Test(VectorPartitionManifestV1BinaryMutationAndResealMatrix|VectorPartitionReadyPromotionV1CanonicalRoundTripAndReconstruction|VectorPartitionLocalGraphVariantIdentityFailsClosedV1|VectorPartitionPersistentLocalSearcherReopenCorruptionAndPinsV1)'
GOWORK=off go test -count=1 ./TreeDB/nativewire -run '^TestVectorPartition'
```

The M8 schema-7 producer/replay tests bind the manifest graph variant, full
configured population, local score calls and caps, retained identity pins, and
the `REPLAY_ACCEPTED_NOT_QUALIFICATION` boundary. They are harness-readiness
gates only; the preregistered structured-250K retained run and explicit issue
receipt remain the scaling qualification.

```sh
GOWORK=off go test -count=1 ./cmd/treedb_vector_partition_bench -run 'Test(M3ConfiguredPartitionLocalHNSWBuildsCanonicalPacks|M8RetainedGraphVariantUsesManifestIdentityV1|M8ProductionReportRejectsUnexercisedDataGroupV1|ReplayM8Report)'
```

## V connectivity-preserving partition-local Vamana (#4787)

`vector_partition_vamana_v1_test.go` covers both frozen passes, construction
search, outgoing replacement, reciprocal insertion, overflow pruning, alpha
boundary, deterministic ties, candidate cap, current-neighbor union, and the
degree-preserving entry-reachability pass, including an alternate-source case
where the preferred reverse boundary would disconnect a reachable row.
Version-6 pack tests pin that exact one-layer R64/L256 profile identity and
corruption rejection. The ordinary materialize/publish/search/checkpoint/reopen,
recovery, pin, GC, score-budget, and stable-ID tests run through this Vamana
profile because it is the default; M18 HNSW remains an explicit offline
historical variant.

```sh
GOWORK=off go test -count=1 ./TreeDB/collections -run 'Test(VectorPartitionVamana|ColumnVamanaConnectivityPreservingPartitionPackV6|VectorPartitionLocalLayer0ReachabilityRepair|VectorPartitionLocalDefaultMaterializationVariantV1|VectorPartitionPersistentLocalSearcherReopenCorruptionAndPinsV1)'
GOWORK=off go test -count=1 ./cmd/treedb_vector_partition_bench -run 'Test(M0MaterializeVariantV1OnlyAcceptsProductionVariants|M8RetainedGraphVariantUsesManifestIdentityV1|ReplayM8Report)'
```

Acceptance still requires the immutable exact-head structured250K P2/EF96
concurrency-1 and concurrency-32 retained cells. Unit and CI coverage are not
qualification evidence.

## M bounded graph, pack bytes, and retained membership feasibility (#4775)

`TreeDB/internal/vectorpartition` tests bind recursive current-bucket pivot
sampling to the seed, repetition, and canonical bucket membership while
preserving deterministic artifacts and input-order invariance. M3 shard tests
reject zero, duplicate, incomplete, or over-envelope materialized packs before
publication. The M8 feasibility tests compare the existing joint DP with an
independent `P<=2` enumerator, charge complete expanded physical-pack ownership,
bind the whole query population into the work plan, publish immutable evidence,
and replay from the exact retained truth/membership/pack assets. Stale truth or
shard-generation identity fails closed.

```sh
GOWORK=off go test -count=1 ./TreeDB/internal/vectorpartition -run 'Test(RecursivePivotSampling|BuildCanonicalizesInput)'
GOWORK=off go test -count=1 ./cmd/treedb_vector_partition_bench -run 'Test(M3ActualShardPackBytes|M8Membership|M8RetainedMembershipFeasibility)'
```

## M8 same-candidate router policy diagnostics (#4745)

`TreeDB/collections/vector_partition_router_policy_reduce_test.go` checks the
hybrid golden across all 720 permutations and all probe prefixes, unique
representative voting, conflicting duplicate rejection, nearest-width exact
voting, deterministic ties, set/sequence identity, refusal receipts and owned
prefix buffers. The digest-byte golden protects the documented encoding during
allocation minimization.

`vector_partition_router_policy_diagnostic_test.go` covers the real persisted
router's shared candidate path, ordinary-result/work parity, unchanged ordinary
counters, independent owner reopening, invalid selection, cancellation, close,
concurrent readers and result ownership. The ordinary collector is shared, not
reimplemented in a benchmark-only approximate search.

`cmd/treedb_vector_partition_bench/m8_router_policy_experiment_test.go` covers
explicit CLI/config/child selection, full-population coverage refusals, cached
probe versus EF identity, actual physical pack cost, flags/source/query/candidate
replay and independently reopened retained report verification. Work and byte
preflight include actual retained model sizes. Failure receipts cannot be dropped
or replaced by successful-only averages. These tests do not select a production
policy, establish 100K/250K scaling, or release the graph-before-Raft gate.

- Router-policy cache-hit work, dimension-sized scratch and overflow admission:
  `TestM8RouterPolicyResourcePlanChargesEveryPopulationRecheck`,
  `TestM8RouterPolicyResourcePlanChargesQueryScratchAndRejectsOverflow`.
- Cancellation within nearest-width sorting and without partial policy results:
  `TestVectorPartitionRouterPolicyNearestWidthSortCancellation`,
  `TestVectorPartitionRouterPolicyReductionCancellationNoPartial`.
- Combined representative admission and typed full-512-query receipt bytes:
  `TestM8RouterPolicyRepresentativeCombinedAdmissionV1`,
  `TestM8PlannedRouterPolicyReceiptSizeV1`. These source checks preserve the
  original 200M work and 64MiB diagnostic caps; they are not policy outcomes.

- Optional complete identity-neutral pack digest admission and split parity:
  `TestM0ReadCaptureRequiresCleanBuildIdentity`,
  `TestM0CaptureSplitPairRejectsLeakage`. Missing historical hashes do not prove
  full geometry. Empty-ordinal geometry controls do not qualify as locality traces.

## Atomic typed source replacement (#4768)

`TestTypedSourceEmptyReplacementIsAdmittedNoop` proves that the collection
primitive performs normal typed/WAL admission while leaving WAL, root, and
sequence unchanged for an empty scope. Existing `TestTypedSource*` coverage
continues to own atomic publication, failure, replay, delete-only, and graph
visibility semantics.

`TestServiceReplaceSourceByIDLifecycle` exercises the public HTTP/service 5→2→0
lifecycle across lexical, scalar, dense, and hybrid visibility, including an
explicit graph build/ensure boundary. `TestTypedSourceReplaceEmptyCarrierAndRegistry`
pins command 67/v1, the canonical zero-live carrier, required sections, and
LocalOnly deterministic-entry rejection. Python codec/client tests pin one
HTTP/native request, fail-closed capability use, response counts, and structured
ambiguous/recovery errors. `BenchmarkTypedSourceReplacement` and
`BenchmarkTypedUpsertDecode` remain the bounded core/decoder performance gates;
no separate application harness is introduced.

## Typed metadata-only update (#4769)

`TestCollectionTypedMetadataPayloadGoldenRoundTrip` and its corruption suite pin
format 13's canonical metadata after-images, owned decoding, truncation/bounds,
and absence of vector-dimension-dependent bytes. Collection tests own atomic
old-or-new replay/publication, no-op, missing-ID, repeated-update, reopen/fold,
and preserved scoring/vector authority.

`TestTypedMetadataNormalizedColdFoldRaceAndGC4769` covers normalized SQ8 scoring
across base/suffix metadata updates, cold reopen, racing fold rejection/retry,
column/value-log GC, pinned old metadata, and subsequent replacement/deletion.
`TestTypedMetadataWALRecovery4769` injects a durable-intent failure and verifies
the recovery fence and replay. Invalid-batch and protected-afterimage tests
reject partial/prohibited updates. `TestTypedMetadataDimensionIndependentPayload4769`
compares batches 1/32/128 at 8/768 dimensions without vector-bearing plan values.

`BenchmarkTypedMinimaMetadataMutation` and `BenchmarkServiceTypedMetadataMutation`
measure core and service admission/publication separately on the existing typed
fixtures, including WAL payload, row assets and request JSON bytes. These are
bounded local diagnostics (`-benchtime=10x -count=3`), not serving-throughput
qualification. Setup/ingestion is untimed; no new benchmark driver is required.

`TestTypedMetadataUpdatePublicLifecycle` exercises the public service shape and
exact matched/modified counts without vector input.
`TestTypedMetadataUpdateGoldenBoundsAndRegistry` pins command 68/v1, the bounded
strict JSON request, sections 142/143, independent capability advertisement,
and LocalOnly deterministic-entry rejection. Python unit/integration tests pin
one HTTP or negotiated native request, no fallback, no vector carrier,
structured ambiguous/recovery errors, and unchanged content/vector retrieval.

`TestProductionRetrievalSourceAndACLFilterLifecycle4765` is the parent graph's
small integrated service/HTTP acceptance fixture: literal filtered AND BM25,
selected SQ8 plus packed canonical reranking, default vector-free responses,
atomic source shrink, ACL-filter visibility changes without vector input, and
reopen. BM25, dense and hybrid agree on the caller-filtered live set; stale chunks
do not return. This proves metadata eligibility filtering, not an independent
server-side authorization policy. Small selective allow-sets retain their
truthful typed-exact route.
This fixture lives with the final metadata child, not in a separate harness PR.


Draft source-snapshot V2 checks in `internal/vectorpartition/source_snapshot*_v2_test.go` compare the bounded streaming Merkle accumulator with a separate small-fixture tree, exercise checkpoint resume at every chunk, reject changed identities, missing/reordered/duplicate rows, corrupt/truncated codec bytes and excessive row/ID lengths, preserve original-source ordinal provenance, and decode a bounded local chunk when the declared global source row count reaches uint64 maximum. The scoped owner-local workflow runs these tests repeatedly and under race instrumentation, and records chunk verification/decode allocations. These checks establish the source codec, not whole-path boundedness. Public import and paged producer coverage is mapped separately; whole-path memory, failure cleanup and performance acceptance remain required by #4808.
## Sparse catalog runtime

| Invariant | Test / harness |
| --- | --- |
| Nonvoting, storage-free ingress reaches production durable remote ownership without wrong-group mutation | `TestSparseCatalogNonVoterIngressRoutesWithVerifiedProofV1` |
| More than 32 inventory nodes do not enlarge catalog voting or local hosting | `TestSparseCatalogConfigAcceptsMoreThan32NodesWithThreeVotersV1` |
| Oversized inventory/metadata/local hosting refuses before stores open | `TestSparseCatalogResourceBoundsRefuseBeforeOpeningV1` |
| Stable cluster identity never waives exact persisted topology | `TestSparseCatalogExplicitIdentityRequiresExactReopenV1` |
| Missing, conflicting, future and stale metadata refuse; consumer publication/read authority refuses; epoch refresh reacquires authority | `TestSparseCatalogConsumerRejectsTamperedRouteV1` |
| Nonvoting data owner survives exact restart/catalog leader failover, then refuses fresh writes after authority loss | `TestSparseCatalogNonVoterDataOwnerFailoverAndAuthorityLossV1` |
| Global client admission is independent and bounded | `TestSparseCatalogClientAdmissionIsBoundedAndIndependentV1` |
| Saturated ingress/forward capacity cannot force nested authoritative read RPCs | `TestSparseCatalogSaturationPreservesAuthoritativeReadProgressV1` |
| Closing a runtime interrupts an already accepted idle Raft connection without waiting for a remote node to close | `TestSparseCatalogRuntimeCloseInterruptsIdleRaftConnectionV1` and sparse catalog race tests |
| Matched all-voter baseline/candidate and enabled consumer cost with process resources | `BenchmarkSparseCatalogRemoteOwnerCreateV1`, `.github/workflows/sparse-catalog-qualification.yml` |

The 40-node inventory case is configuration/control-plane evidence, not 40 live
machines. These local cases do not close distributed ANN, authentication, EC2
failure-domain, or horizontal-scaling qualification in #4805/#4250/#3983.

Source-map V2 pure token/coverage/codec checks live in `internal/sourcepartition`; `raftplacement` separately checks every referenced group against its resolved catalog. `TestSourceShardMapCanonicalCodecAndPriorDigestV2` freezes the pre-extraction V2 digest and refuses unknown, duplicate, changed or noncanonical encoded content. Collection-side validation of a map is not publication or source-root authority.


Draft `TestVectorPartitionSourceImportAtomicResumeAndReplayV2` exercises public typed source import, exact and changed retry, source ordinal order across sorted typed WAL payloads, checkpoint/reopen and source-root equality. `TestVectorPartitionSourceImportRejectsGapDuplicateAndWrongOwnerV2` covers nonowner/group refusal and durable cross-range exact-ID uniqueness. `TestVectorPartitionSourceImportPublicationBoundaryV2` injects before/after-publication failure to require rows/progress/receipt atomicity and unambiguous exact retry. `TestCollectionSourceImportPayloadV2` covers bounded payload sections, truncation, frame registry and allocation-free envelope validation. The immutable source seal and paged source session consume this durable progress. Full acceptance still requires current-head hosted success and measured public owner-only build/open bounds.


Draft incremental source-directory coverage adds `TestVectorPartitionSourceImportUsesIncrementalDirectoryV2` (actual public-path semantic red before implementation), `TestVectorPartitionSourceImportRetainsAuthenticatedBytesAfterCheckpointV2`, `TestVectorPartitionSourceImportBoundsBeforeWALV2`, `TestVectorPartitionSourceImportRefusesLegacyMutationBeforeWALV2`, and `TestCollectionSourceImportCompleteCommandBudgetV2`. Persistent proof nodes and SCL2 rows are compared with an independent complete test tree across partial/power-of-two shapes. `BenchmarkVectorPartitionSourceImportDirectoryV2` uses the same public import with 32 versus 1024 prior chunks, reports allocation and actual directory/fallback record reads, and must not be interpreted as EC2 qualification. Directory reads alone do not establish whole-call resource bounds; public owner-load/build, source/graph lifetime and failure cleanup have separate gates.


`TestVectorPartitionSourceImportRetainedSealAndGCV2` exercises a completed source reader held across another source revision, checkpoint, immutable seal reopen and destructive asset GC. The V2 lifecycle reader verifies the retained source directory before asset reclamation; platforms without stable relative namespaces refuse destructive GC while retaining reader/reopen coverage. `BenchmarkVectorPartitionSourceImportDirectoryV2` now reports source leaf bytes/rows, directory and fallback reads, selected DPM stream bytes/items, encoded dependency bytes and whole-call allocations. Existing logarithmic COW work and full retained dependency serialization must be analyzed separately; no constant whole-call or distributed readiness claim follows from constant directory reads.


The opt-in `dependency_directory_v2` required format feature activates a third
COW B-tree for physical descriptors and globally keyed logical obligations on
new stores. `TestDependencyDirectoryV2RequiredFeature*` covers populated-V1 and
dirty-WAL refusal, feature removal refusal, and read-write/read-only/no-lock
reopen. `TestDependencyDirectoryV2UnknownRequiredFeaturePrecedesStorageDecode`
requires unsupported-feature refusal before malformed root or WAL decoding,
including `IgnoreFormatConfig`. Selected-root page bounds and ordinary page
checksums protect directory traversal; the directory is not a Merkle commitment.

`TestVectorPartitionSourceImportDependencyEncodingDoesNotScaleWithHistoryV2`
requires persisted DPM2 and nonzero changed-record-byte and COW-page counters
across public import plus checkpoint at 32 and 1024 prior chunks, including
reopen and coalesced imports. Changed-record bytes include changed keys/values
and deletion keys, not all descriptor comparison or binding work. No-op
publication leaves mutation/page counters unchanged. Allocation, CPU and
retained-memory comparisons remain separate performance gates.

`TestDependencyDirectoryV2SealRecoveryBothSlotsAndCorruptFallback`,
`TestDependencyDirectoryV2OldReaderSlotsAndSharedSubtreeReclamation` and
`TestDependencyDirectoryV2RebuildPreservesBothSlots` cover streaming recovery,
both fallback slots, retained readers and shared-page reachability.
`TestRebindDurableRootSnapshotV1PreservesBothSlotsAndExactTargetIdentity` covers
V1 and DPM2 staged snapshot rebinding: only fixed-width physical identity values
change in the validated private copy; logical keys, page layout, both slots and
lineage remain intact and affected page checksums are recomputed.

## Authenticated fixed-peer transport and operations (#4813)

Listener ownership through bootstrap (#4929):

- `TestFixedPeerFixtureRetainsBootstrapListenersV1` checks every advertised
  control, catalog/data Raft, public-vector and hosted-shard role across the
  shared fixture inventory. Its unchanged witness fails against the released
  allocator and passes with retained reservations.
- Linux-only `TestFixedPeerListenerOutboundCollisionControlV1` records the actual
  outbound local/remote addresses, owning PID and Linux socket inode for the released
  control, then verifies its bind failure and retained-reservation rejection.
  Darwin permits this source-port/listener pairing; the common all-role competing
  bind witness remains the portable ownership control.
- `TestFixedPeerListenerOwnershipFailureCleanupV1` covers invalid configuration,
  persisted manifest refusal, a nil supplied listener, partial bind failure and
  drain refusal. Existing subprocess, restart, replacement, standby, security,
  sparse-catalog and multi-owner lifecycle tests exercise the same ownership seam.
  Unix fixtures transfer held sockets; Windows subprocess builders select sockets
  in their eventual child before publishing each address. Neither introduces a
  release/rebind gap between fixture selection and runtime ownership.
  Reserved cold shard sockets do not authenticate or serve until backend
  authority checks succeed; observation still cannot warm the backend or READY.
- `TestFixedPeerDormantListenerTemporaryAcceptRefusalV1` injects a wrapped
  temporary Accept error then requires real TCP refusal to recover; its unchanged
  witness fails against the exited baseline pump with a bound, blackholed socket.
  `TestFixedPeerDormantListenerInterruptsAcceptBackoffV1` reaches the 1s backoff
  cap, then checks prompt exact-socket takeover/Close, pump exit and one owned
  socket close.
- `TestFixedPeerDormantListenerRefusalTakeoverV1` repeats prompt cold refusal,
  exact-socket takeover, pump termination and cleared-deadline serving.
  `TestFixedPeerDormantListenerFailureCleanupV1` checks close and interrupted
  takeover close the socket exactly once and release the address.
  `TestFixedPeerConsumedListenerCleanupV1` and
  `TestFixedPeerListenerChildStartFailureCleanupV1` check consumed-transport
  rejection/close and failed child startup cleanup. The Windows-only
  `TestFixedPeerWindowsStagedListenerOwnershipV1`,
  `TestFixedPeerWindowsUnactivatedListenerCleanupV1`,
  `TestFixedPeerWindowsStagedConfigFailureCleanupV1` and
  `TestFixedPeerWindowsStagedProtocolErrorCleanupV1` cover continuous child
  ownership, activation, exact-address restart and cancellation/config failure.
  Cross-compilation alone does not establish Windows runtime coverage.

Windows staged reply sharing (#4929):

- `TestFixedPeerWindowsReplyReadSharesRenameHandleV1` holds a DELETE-access handle
  on each published allocation/activation reply. It requires the former standard
  reader to fail with `ERROR_SHARING_VIOLATION` and the actual shared-delete
  `fixedPeerWindowsWaitReplyV1` reader to decode the same reply while the handle
  remains held, repeated 20 times. This control requires native Windows execution;
  a Linux copy of the staging protocol provides protocol coverage only.

Reproduce focused controls with
`GOWORK=off go test ./TreeDB/nativewire -run '^Test(FixedPeerFixtureRetainsBootstrapListeners|FixedPeerListener.*|FixedPeerDormantListener.*)V1$' -count=3 -v`,
and repeat with `-race`. `BenchmarkFixedPeerTCPRuntimeStartupV1` measures the
public opener with identical base/head harnesses; the existing
`BenchmarkFixedPeerTCPRemoteOwnerCreateV1` covers the ordinary steady-state path.
Port/directory allocation and close are outside the startup timer, and the
remote-owner benchmark reports parent/client allocations rather than child
process allocations.
`TestFixedPeerDormantListenerResourceBoundsV1` reports temporary goroutine,
descriptor and allocation costs for 32 dormant wrappers with raw socket setup
excluded (descriptor deltas are unknown when the platform cannot measure them).
Production cold roles additionally hold one socket per configured dormant role
from bootstrap instead of allocating it only on activation. The identical
base/head `TestFixedPeerColdRoleBootstrapResourceV1` audit measures the public
opener for one cold immutable owner after fixture setup has released its sockets;
it reports actual cold socket occupancy and total startup FD/goroutine/heap/allocation
counts. These Go process-global allocation figures include background startup
work, and syscall descriptor counts are platform dependent. Consumption leaves
the ordinary serving path unchanged. The copied sparse benchmark keeps three
private config/open/start callbacks with standalone base defaults,
installed only by candidate test helpers so held fixture sockets reach children.
This setup bridge runs outside the unchanged timed measurement body.

- `TreeDB/nativewire/peer_*_test.go`, `fixed_peer_security_v1_test.go` and
  `vector_partition_global_connection_budget_v1_test.go`: actual TLS/control,
  Raft, snapshot, native/shard boundaries; identity/group denial; bounded sockets,
  bytes and proposal/snapshot lifetimes; hot-group/cold-group progress; cancellation;
  quorum-backed readiness, drain, immutable configuration and paired-root loss.
- `TreeDB/nativewire/vector_partition_fixed_peer_authenticated_shard_v1_test.go`:
  private authenticated immutable shard topology, wrong certificate/group and
  plaintext refusal, plus an environment-gated two-host asset/search proof.
- `cmd/treedb-fixed-peer/operations_test.go`: plaintext refuses by default and
  executable identity mismatch refuses before stores/network work.
- `scripts/treedb_peer_ec2_test.py`: failure-domain/capacity/cost refusal,
  provider inventory checks, exact plan/change-set execution, wrong-tag refusal,
  partial-provision cleanup and idempotence. Fake-provider contract tests do not
  establish live AWS service acceptance.
- `.github/workflows/peer-security-qualification.yml`: exact-head focused/race
  gates, existing retained M8 resources, replicated TLS writes/shutdown, and
  equivalent public plaintext/TLS allocation/process-resource measurements.
- [Fixed-peer operations](../operations/fixed-peer-ec2.md) and
  [evidence](../evidence/peer-security-4813/README.md) distinguish generic substrate
  conformance from #4250 multi-host performance and #3983 fault evidence.

## Immutable ACTIVE replacement authority continuity (#4811)

`TestCatalogReplicaReplacementActiveImmutableRebindAndRestoreV1` checks
catalog epoch/digest rebinding of an immutable ACTIVE record, unchanged READY
receipts, a new ready-set digest, exact retry, and pending/final snapshot replay.
`TestCatalogReplicaReplacementRefusesPendingMutationAndBuildingV1` checks the
pending-mutation, BUILDING, and source-group guards. The existing
`TestCatalogReplicaReplacementSerialCompletionSnapshotAndNextV1` checks that
ordinary feature activation over older completed replacement evidence refuses
both as a command and a forward snapshot. These are authority-only checks;
ordinary fixed-peer vector replacement remains unavailable.

`TestCatalogOwnerPreparationIdentityAndPhaseCapV1` covers unmarked owner,
changed/incomplete identity, source-group refusal, allowed preparation phases,
exact retry, accessor alias isolation, cold restore, both marker/ACTIVE evidence
erasure refusal (empty snapshot without pending replacement stays valid), and direct/forward-import
promotion/removal refusals with retained or erased markers.
`TestCatalogCompletedReplacementHistoryAllowsLaterOwnerBindingSnapshotV1`
completes an unrelated ordinary replacement with lifecycle support already
enabled, then commits a new immutable ACTIVE index that uses that group and
checks exact cold/known snapshot replay. Completed ordinary history grants no
owner preparation authority; marked history retains its permanent phase cap.
`TestCatalogPendingReplacementSnapshotRequiresCompleteBeginAdmissionV1` uses
real pre-BEGIN lifecycle/mutation commands and verifies atomic cold/known refusal
for a pending ordinary replacement combined with BUILDING or mutable ACTIVE
state, a pending fence/barrier, or incompatible canonical/token placement.
The genuine ordinary pending control remains admissible; completed histories
remain covered separately.
`TestImmutableOwnerReplacementPreparationCapabilityV1` is the baseline-compatible
real-Raft capability producer: the baseline refuses at public replacement BEGIN
before seed/install, whereas the candidate must install and enroll only a nonvoter.
`TestImmutableOwnerReplacementInstalledAssetsTailAndRestartV1` checks actual current-DB
hosted scope/assets, post-enrollment semantic tail, restart/exact BEGIN binding,
unchanged static configuration, old voter retention, and no topology, public listener,
READY, or public hits. `TestImmutableOwnerReplacementValidTailWithoutHostedAssetRefusesV1`
retains native semantic tail progress while removing a declared hosted asset and
requires cutoff/tail refusal; promotion remains closed independently. These
preparation checks do not prove completed replacement or serving cutover. The
installed-assets fixture logs BEGIN/native-install/nonvoter preparation time,
native snapshot and hosted segment bytes, then three warmed semantic-tail calls.
Its process-global allocation counters include the caller, all five in-process
Raft servers, and background work; they provide no per-node allocation or RSS
attribution. There is no working old owner baseline, and race instrumentation
is diagnostic only. Healthy status/search implementation files are unchanged.
No stable performance or scaling claim is made.


`TestImmutableOwnerReplacementPrivateSourceWarmV1` checks explicit private
initialization after the genuine installed-seed DB swap, generation/searcher
cache reuse, fresh semantic-tail admission, nonvoter/old-voter membership,
typed public/phase/identity/authentication refusals, exact authenticated target
tail-read success with wrong-node/unmarked refusal, cold restart, and retirement
after a hosted file disappears between actual worker completion and polling,
or after an actual native snapshot DB replacement. The existing source authority
test seam blocks an actual cached worker; runtime Close cancels it, waits for its
return, and closes the private cache.
Status/readiness and public listeners remain cold. The pending operation's
existing lifecycle freeze prevents a legal ACTIVE replacement; this test does
not fabricate one. Cold/cache timing and process-global allocations are bounded
diagnostics including the caller, five Raft runtimes, background work and control
polls. Source Stats count cached searchers: exactly one cold partition miss
per hosted domain and one cached hit per domain, with generation/partition misses
unchanged on reuse. This fixture's one hosted domain covers two physical packs;
its first pack ID opens the domain root and all physical sections. Hosted physical
pack count is reported separately. Verified declared hosted artifact bytes deduplicate
identical namespace/file/offset/length references; they are not retained memory.
These diagnostics are neither per-node overhead nor a throughput/comparative claim.
`TestCatalogReplicaReplacementSnapshotRejectsExcessInvalidationRevisionsV1`
requires exact reducer revision distance across a compacted snapshot.
`TestCatalogReplicaReplacementSnapshotRejectsForgedNewActiveReadyV1` and
`TestCatalogReplicaReplacementSnapshotRejectsNewActiveBeforeConfirmedFenceV1`
reject direct ACTIVE READY/source forgeries while accepting genuine cutover
and confirmed-fence controls. `TestCatalogReplicaReplacementSnapshotAcceptsCleanedIntermediateCutoverV1`
preserves legitimate A-to-B-to-C catch-up with cleaned B; it does not establish
durable activation provenance for arbitrary intermediate histories.
The one-step forward snapshot test also rejects a self-canonical extra
terminal record and confirmed fence. Same-epoch preparation tests accept
committed STAGED-to-PREPARED progress but reject a rewrite of locally known
READY evidence. The genuine compacted PREPARED-to-cleanup control remains
accepted with the inherited terminal-provenance limit described in the
protocol spec.
The collection-barrier snapshot tests accept valid post-completion mutations,
reject unwitnessed epoch jumps and stale receipts without mutating authority,
and cover empty authority maps and the bounded receipt window.
`TestCatalogReplicaReplacementPendingRefusesNewCollectionMutationV1` refuses a
new BEGIN before barrier debt while retaining exact BEGIN/CONFIRM retries.
`TestCatalogReplicaReplacementSnapshotReservesEveryPhaseV1` accepts genuine
known/unknown same-epoch phase catch-up and anchored completion, while refusing
one missing applied entry across every mandatory phase and post-completion
BEGIN/CONFIRM. These refusals preserve the local exported snapshot.
`TestCatalogReplicaReplacementSnapshotAcceptsLegacyAdmittedBarrierConfirmationV1`
models already-owned old-producer barrier debt explicitly and retains exact
BEGIN retries, owned CONFIRM, completed catch-up, and applied-entry budgets.
Cold and known snapshots combining pending replacement and barrier debt refuse
without authority mutation. The current reducer refuses the old
BEGIN-after-replacement sequence; these controls establish neither migration
nor an actual data outcome.
Known-lifecycle budget tests accept the genuine six-entry ACTIVE-to-ABSENT
history and reject its one/five-entry snapshots without authority mutation.
Known records require the sum of their revision advances, including independent
commands within the same Index. A pure-reducer-proved two-record atomic cutover
shares one entry; both compacted suffixes must validate even when ACTIVATE's
digest has been overwritten. Accounting is conditioned on retained overlap
proofs, not an unconditional mathematical lower bound. Discounts start from
locally ACTIVE predecessors; tight budgets can refuse multiple compacted
cutovers through already locally PREPARED candidates whose further overlaps
cannot be proved. Incoming-only and erased history retain provenance limits.
Existing ordinary cleanup, incoming-only A-to-B-to-C cutover, and mixed
65-barrier catch-up remain positive controls.
`TestCatalogSnapshotKnownPreparationCleanupReachabilityV1` uses real BUILDING,
STAGED, and PREPARED abort/cleanup producers and refuses skipped terminal
revisions or forged final command digests without authority mutation.
`TestCatalogSnapshotKnownPreparationServingCatchupV1` retains genuine preparation
through activation, invalidation, confirmation, retirement, and completed cleanup.
`TestCatalogSnapshotIndependentSameIndexLifecycleBudgetV1` refuses two independent
same-index commands in one applied entry.
`TestCatalogSnapshotCompactedCutoverIndependentSuffixBudgetV1` preserves atomic
cutover sharing while charging independent commands on both resulting records.
`TestCatalogSnapshotMixedLifecycleBarrierProgressV1` accepts genuine mutation and
direct-invalidation epoch-jump producers, and refuses short mixed budgets and
forged confirmed maximum-epoch barriers. ABSENT's erased READY receipts are not
authenticated by these checks. These are snapshot-admission correctness tests;
they make no runtime replacement or quantitative performance claim.
The compacted-cutover test also refuses activation without predecessor
retirement even when the forged snapshot offers spare applied entries; its
predecessor is independently invalidated and confirmed, so canonical decoding
alone does not refuse the forgery.
`TestCatalogSnapshotLegacyAmbiguousCutoverBudgetV1` uses an admitted legacy
source-alias producer: unchanged history remains valid, but ambiguous
Index+generation pairs deterministically receive no atomic-entry discount.
Repeated genuine terminal INSTALL controls retain an unchanged PREPARED source
alias and a genuine incoming-only BEGIN that supplies the spare applied entry.
Exact candidate identity permits catch-up; eligible serving suffix selection
ignores preparation aliases and refuses competing terminal aliases. Canonical
source-epoch, final-digest, missing atomic retirement and ambiguous predecessor
negatives preserve the admission trust checks.
`TestCatalogSnapshotInitialActivationServingNameGuardV1` refuses a canonical
confirmed terminal candidate below an unchanged ACTIVE source watermark, while
accepting genuine invalidation/confirmation/retirement followed by initial
activation and a later confirmed mutation. It also refuses a genuinely produced
older unconfirmed predecessor substituted into that final confirmed snapshot,
with spare applied entries and a fresh canonical-decoding precondition.
Known-predecessor supersession chains retain bounded provenance limits; these
checks do not authenticate all erased activation ordering.
`TestCatalogSnapshotMixedBarrierInvalidationOrderingV1` uses real producers
before each canonical short-budget refusal. It covers late invalidations above
the final barrier or between its first retained BEGIN and final epoch, a jump
below the retained window that still leaves an evicted entry to charge,
multiple earlier/later known invalidations, new pending BEGINs, and locally
pending confirmation displaced by later receipts. Genuine invalidation before
many barriers and a pending-only barrier retain positive controls. Only
invalidation epochs strictly below the earliest new retained BEGIN are
compatible jump floors; the maximum qualifying candidate is used rather than
the final maximum. This bounds a possible reducer history and does not
authenticate actual erased ordering or command counts.

## Fixed-peer immutable multi-owner serving, bounded profile (#4809)

`TestMultiOwnerTCPDomainSearchUsesOnlyHostedAssetsV1` starts real separate
source-holder, ingress-router, and two owner-leader processes with the catalog
and source-data leaders co-located. `TestMultiOwnerTCPDomainSearchWithSeparateCatalogAndSourceLeadersV1`
uses verified peer credentials and puts the catalog leader on ingress while
the source-data leader remains on the full-source holder. These tests check a
multi-chunk domain, disjoint hosted-only files and zero source rows at serving
nodes, real catalog BUILD/owner Stage/READY/PREPARE/ACTIVE, public strict-search
IDs and scores against the existing local live coordinator on the same prepared
generation with no intervening writes, one HNSW traversal per selected domain,
no partial result when a selected owner is unavailable, and owner restart on
the same generation. The separate-leader test also rejects a credentialed
non-catalog caller before BUILD; source-holder focused tests cover current FSM
source binding, stale identity/catalog proof, cancellation, and bounded
attestation size. `TestFixedPeerImmutableDefinitionAndMutationRefusalV1`
checks the durable index epoch/incarnation admission and mutation refusal.

The owner-only catalog-consumer prerequisite for #4811 has the following
additional verification mapping. Source-holder BUILD and the public ingress
router remain catalog voters; only the configured immutable owner `owner-b`
is excluded from `Catalog.Peers` before genesis.

| Test | Covered boundary |
| --- | --- |
| `TestMultiOwnerTCPDomainSearchWithCatalogConsumerOwnerV1` | Four real processes complete BUILD/Stage/READY/PREPARE/ACTIVE and public strict-search parity with hosted-only owner assets, zero serving-source rows, no owner-local catalog files, and no local catalog applied index or raft group. After a positive direct-owner request, cached and cold quorum loss refuse candidates and READY; cold status/readiness observation does not authenticate or serve the reserved shard endpoint. Explicit lifecycle recovery restores serving after restart. |
| `TestMultiOwnerTCPDomainSearchWithCatalogConsumerInvalidationV1` | The same initial positive consumer setup uses the existing in-flight invalidation control: public strict search refuses invalidated results, and the already-warm consumer refuses candidates and READY under the previous ready digest. |
| `TestFixedPeerImmutableVectorCatalogDecisionBindsIdentityAndReadyV1` | Fresh decisions bind configured catalog/index/source/manifest/placement/owner identity and complete READY evidence. Negative controls retain strict voter requirements for mutable, router and non-owner configurations, and reject absent or mismatched credentials before local stores are opened. |
| `TestFixedPeerImmutableOwnerReadCostV1/voter` and `/consumer` | The same bounded sampler observes owner status and public two-owner search: ten measured operations per loop, parent allocations/bytes/wall time, and existing child process resource logs. Consumer capability has no working old baseline. Parent allocations do not measure child/server allocations; child CPU/RSS cover the whole correctness/recovery case, not isolated steady reads. These samples do not establish a stable latency, throughput, or recall qualification. |

`TestFixedPeerTCPSnapshotRestoreTracksCurrentCatalogVersionV1` also checks
`authority_unavailable` when snapshot restore replaces the owner-bound FSM DB;
the cold consumer status control requires `topology_unavailable` before Warm.

The retained tests-only baseline consumer control fails at the runtime
constructor with `fixed-peer vector runtime requires local catalog authority`,
before genesis or Ensure/Stage; this is capability refusal, not a lifecycle
Stage failure. Its unchanged voter control passes. Consumer admission uses a
fresh authenticated quorum-backed catalog read without a local vote or cached
authority grant. Public strict search retains its final ACTIVE/current-DB
check after remote results; private owner requests use fresh admission and the
current-DB boundary without an additional post-search catalog barrier. This
prerequisite does not complete #4811 snapshot, replacement, or transfer gates.

`TestMultiOwnerTCPAcceptedModelFreshIndexEpochV1` reuses the four-process,
hosted-only public flow with a fresh deterministic 64-row, 768-dimension source,
three packs, two domains and two owners. Before collection creation it declares
index epoch 1 and the accepted source definition parameters: cosine, float32,
column_graph, M16, EfConstruction128 and EfSearch128. It checks the persisted
epoch and exact definition digest, the distinct historical epoch-zero digest,
and the canonical connectivity-preserving Vamana R64/L256/alpha1.2 graph marker.
Its query uses TopK4, Probes2 and EfSearch8. This is fresh-fixture public TCP
parity coverage; it does not qualify the retained epoch-zero 100K/D16/P64
fixture, historical P5/EfSearch96/TopK10 recall, a 95% quality threshold, or
performance. Historical fixture builders and accepted bytes remain unchanged.

`TestMultiOwnerTCPAcceptedModelScaledCorrectnessV1` retains that explicit
index-epoch-1 source definition and canonical model, with a fresh deterministic
1,024-row, 768-dimension source, three packs, two domains and two owners in four
real processes. The two domain populations are 683 and 341, both above L256.
Its 32 declared source-document queries use ordinals `(37 + 29*q) % 1024` for
`q=0..31`, TopK10, Probes2, EfSearch96 and MergeEntries32. Every query checks
public IDs/scores against the same-generation native reference and exact
selected-domain/group/RPC counters with no exact scan. One representative query
covers nonrouter refusal, owner loss without partial results, and owner reopen
parity. Hosted-only inventory and zero serving-source rows remain required.
This is public correctness parity, not held-out recall, retained 100K/D16/P64 or
historical P5 qualification, a 95% quality threshold, or performance/latency
qualification. Historical source builders and accepted assets remain unchanged.

These real TCP fixtures also require nonzero native router scoring and exact
public/native router score-call, candidate and edge counter parity on every
query. `TestVectorPartitionWireV1RoundTrip` checks distinct multibyte router
counters, all existing stage timings, and refusal of every truncated response
prefix through the shared strict/fast/pinned response codec.

Run the 4-row baseline, 64-row fixture and scaled fixture together in normal and
race modes on the reviewed candidate:

```sh
GOWORK=off go test -count=1 ./TreeDB/nativewire -run '^TestMultiOwnerTCP(DomainSearchUsesOnlyHostedAssetsV1|AcceptedModelFreshIndexEpochV1|AcceptedModelScaledCorrectnessV1)$'
GOWORK=off go test -race -count=1 ./TreeDB/nativewire -run '^TestMultiOwnerTCP(DomainSearchUsesOnlyHostedAssetsV1|AcceptedModelFreshIndexEpochV1|AcceptedModelScaledCorrectnessV1)$'
```

Current-FSM-DB restore and stale shard-response tests cover bound-handle
invalidation separately. Run the focused nativewire selectors on the exact
candidate with:

```sh
GOWORK=off go test -count=1 ./TreeDB/nativewire -run 'Test(MultiOwnerTCPDomainSearchUsesOnlyHostedAssetsV1|MultiOwnerTCPAcceptedModelFreshIndexEpochV1|MultiOwnerTCPDomainSearchWithSeparateCatalogAndSourceLeadersV1|MultiOwnerTCPDomainSearchWithCatalogLeaderOnSourceFollowerV1|FixedPeerImmutableDefinitionAndMutationRefusalV1|FixedPeerTCPSnapshotRestoreTracksCurrentCatalogVersionV1|VectorPartitionShardSearchRejectsDBReplacementBeforeResponseV1)$'
```

This bounded profile uses loopback vector listeners with peer credentials;
cross-host authenticated vector sockets are not qualified. A stale-ACTIVE and
corrupt-owner fault matrix, scoped
reclaim/reopen breadth, and matched enabled-path latency/CPU/alloc/RSS and
catalog-RPC measurements remain #4809 acceptance work. Local-vs-TCP ID/score
parity is not a holdout-recall or throughput result.

## Accepted-disjoint public qualification harness (#4809)

`TestMultiOwnerTCPAcceptedDisjointGeometryV1` reuses the existing fixture and
four-process public helpers with 64 rows, 768 dimensions, 64 placements and
16 whole domains across two owners. Two queries use P5, EfSearch96, TopK10,
MergeEntries256 and exact centroid routing with ScoreBudget256, while exact
vector-row scans remain forbidden. Native/public parity, selected counters,
hosted-only assets, nonrouter refusal, selected-owner loss without partial
results and same-generation owner reopen exercise the larger geometry. The
existing three-pack/two-domain wrappers retain P2, two groups/two RPCs and their
1e-5 score tolerance.

`TestVectorPartitionLiveRetainedGeometryV1` preserves the strict selected
20-percent-overlap default and its negatives, and separately checks explicit
`graph-disjoint-v1` admission at 100K/D16/P64 with zero overlap. The mutable
lifecycle caller binds the default recipe before opening a DB; fixture JSON
cannot widen it. `TestFixedPeerTCPRuntimeConfigFileV1` checks private 0600 child
configuration transport above the inline environment limit, at the existing
8 MiB cap, and refusal of malformed, trailing or oversized JSON.

`TestMultiOwnerTCPAcceptedDisjointRetained100KV1` is an opt-in harness requiring
a root-approved fresh epoch-one M3 copy and pinned descriptor, queries and
truth through `GOMAP_SELECTED_LIVE_FIXTURE`. It binds the actual definition and
manifest integrity to the accepted source/assignment/graph recipe, then uses
the existing owner-separated materializer once to produce a new global
generation and router. Source M16/128/128 is distinct from local compatibility
32/256 and canonical Vamana R64/L256/alpha1.2. Its 512 previously examined
queries use the parameters above, with at most 16 public warm queries, exact
ID/order/float32-score and algorithm-counter parity, unique IDs and pinned
recall >=0.95. Original source/assignment identities and fresh owner-separated
asset/READY/router identities are recorded separately. Historical epoch-zero
bytes remain checksum-only. Adding this harness establishes no 100K pass,
held-out recall or performance claim; expensive collection requires its own
reviewed recipe, resource limits and allocation.

### Retained-copy snapshot installation

`TestVectorPartitionRetainedSnapshotInstallV1` creates two forced-pointer
values, checkpoints and closes the source, proves that ordinary recovery
rejects a plain copy, then exercises the retained caller's explicit staged-copy
install and reads both values across reopen. It checks invalid pins, an original
source path, changed pathsets, symlinks and unsafe file-list paths, and verifies
that the original bytes remain unchanged. An actual hardlinked source tree is
refused before mutation, preserving both original and staged bytes; regular
file/hash equality alone is insufficient. Real dictionary/template side-store
copies are refused before mutation, with every copied byte unchanged. The existing
`db.TestRebindDurableRootSnapshotV1PreservesBothSlotsAndExactTargetIdentity`
retains the two-slot, interrupted-install, fallback and later-replacement proof.

The accepted retained caller requires `SnapshotFiles` (the pristine copied
file-path/SHA-256 JSON map), `SnapshotFilesSHA256`, and the root-selected input
pin `GOMAP_SELECTED_LIVE_FIXTURE_SHA256`. Input, descriptor, tools, queries and
truth are pinned before the shared opener verifies every copied file and
explicitly rebinds the staged snapshot. Shared input admission and installation
require every opened file to be regular with exactly one hardlink on the existing
namespace-supported platforms; other platforms fail closed. This input is flat-only;
`dictdb` and `templatedb` entries are refused before rebind or open. Public
root/`maindb` side-store layouts use their existing layout-aware opener elsewhere.
Ordinary Open remains strict; readers and replacement-build callers never
install a snapshot. The legacy retained caller keeps its existing behavior
unless installation is explicitly requested.

The enclosing driver proves the closed original and copy are byte-identical
before installation; rebind intentionally changes the staged index. Later
checks bind collection/source/definition/manifest semantics and the fresh
owner-separated generation, rather than demanding that the installed index
remain identical to the original. A reused build retains its original builder
head, executable, recipe and receipts, separately from the current caller
head. No prior failed caller is reclassified as passing by this installation.

The operation-owned endpoint checkpoint is mapped to
`TestImmutableOwnerReplacementPrivateEndpointV1`: preauthorized Nodes-only
address, fresh exact marked preparation, shared cold/cached domain source,
credentialed probe, NONVOTER strong-search NOT_LEADER/no hits, unchanged old-voter
endpoint, wrong-node/unmarked refusal, restart cold, hosted-asset refusal and
genuine current-DB swap retirement. It grants no public readiness or promotion.
Normal cold/cache diagnostics include all five Raft nodes, caller allocations,
background work and control polling; they do not measure per-node allocations
or establish a throughput comparison.

The historical qualification receipt checkpoint maps to
TestImmutableOwnerReplacementHistoricalQualificationReceiptV1 using the same
five-node authenticated native-snapshot/nonvoter/private-ANN fixture: genuine
private execution before the first receipt commit, two overlapping identical
commands returning the same receipt with one ANN cache hit and one catalog entry,
cancellation of an actual blocked waiter, nil/empty live-domain owned-byte retry,
conflicting query, external raw catalog-publish and generic advance refusal,
permanent nonvoter/unready behavior and cold restart requiring fresh explicit
preparation/qualification. TestCatalogOwnerQualificationReceiptIsHistoricalAndAtomicV1
covers dedicated-command idempotency, generic FSM injection refusal, known
receipt conflict/erasure atomicity, bounded cold restore, invalid ACTIVE/issuer
and phase-cap refusals, accessor ownership and one extra snapshot-entry budget,
including byte-atomic known restore refusal at unchanged AppliedIndex and
successful install with exactly one additional entry. The real fixture refuses
retained-result byte exhaustion before ANN/cache hits or commit and checks
release after successful submission.
TestReplacementOwnerQualificationReceiptRequestAdmissionV1 covers caller
capacity refusal before catalog work, later discovery refusal and cancellation
with no request/byte lease leak; it is semantic admission evidence, not ANN
or quorum evidence.
TestReplacementOwnerQualificationResultDigestIgnoresTelemetryV1 binds only
ordered partitions and neighbor IDs/scores; counters, timing and memory changes
leave the digest unchanged. TestReplacementOwnerQualificationReceiptGateCancellationV1
checks canceled admission cleanup and reuse of the bounded producer gate.
The fixture logs one enabled overlapping-qualification-plus-commit elapsed/ops-per-second
and aggregate MemStats sample across the caller, five Raft nodes and background
work. It is diagnostic, has no before/after throughput claim, and does not measure
isolated server allocations or retained ANN residency. Existing ordinary
healthy search/status implementation remains unchanged.

The ordinary immutable-owner recovery checkpoint maps to
`TestImmutableOwnerOrdinaryServingRecoversCurrentFSMDBV1`. The genuine pre-change
red is explicit lifecycle Warm refusing the original owner's stale startup DB
after native provider recovery. The candidate obtains a new ordinary M5 ANN
response with local ReadIndex after Warm, then performs another actual native
snapshot installation: cold health/status/ensure refuse, an old response paused
at its captured final guard returns no partials after a second successful Warm,
and the retired source cannot reopen. Missing hosted assets refuse Warm;
startup-only Stage remains stale. With the actual root barrier held, registered
construction is canceled or joined by concurrent Close without installing
serving state; the test does not assert entry into the barrier wait.
`TestImmutableOwnerWarmCatalogReadCloseV1` blocks a real mTLS catalog read on an
already warm owner and proves Close cancels and joins that initial authority
request, releases request/byte admission and leaves no serving state or tracker.
`TestImmutableVectorBackendAuthorityReadCloseV1` blocks the router's subsequent
ACTIVE read after the topology initializer's first fence;
`TestMutableVectorBackendLifecycleReadCloseV1` blocks a genuine authenticated
lifecycle request before initial activation. Both require authority I/O outside
`initMu`, cancellation and join by Close, no late backend installation, and
request/byte lease release. A waiter observed entering the occupied-slot select
can cancel without clearing the builder's ownership. The same initialization
slot covers topology and backend construction; mutable cached backend returns
retain their existing path. Already committed catalog work is not rolled back
by cancellation.
Existing private replacement quorum, operation and asset controls remain in the
shared fixture, with recovery disabled in all existing wrappers. This is
ordinary owner recovery only; replacement NONVOTER/add-intent remains unready.
Healthy-path cost comparison uses the unchanged voter/consumer
`TestFixedPeerImmutableOwnerReadCostV1` sampler on baseline and candidate,
including public strict search's captured-backend guard lock. Its fixed ten
samples report caller/global allocation and wall-time diagnostics; child CPU/RSS
cover the whole fixture and cannot establish server allocations, ANN residency
or stable throughput. No measurements are claimed before root execution.

The private ANN qualification checkpoint maps to
`TestImmutableOwnerReplacementPrivateANNQualificationV1`: genuine authenticated
leader-issued ReadIndex plus separate target FSM/Raft applied progress, cold/cache
parity with the original owner's unchanged leader-bound M5 shard route, one logical
two-pack domain graph traversal and zero exact fallback, ordinary NONVOTER
NOT_LEADER/no hits, exact BEGIN/wrong-node/unmarked refusal, warm-cache leader
quorum loss, restart, missing hosted assets and genuine current-DB swap refusal.
The legal ACTIVE invalidation producer remains blocked by pending preparation;
no artificial ACTIVE transition is used as evidence.
`TestReplacementPrivateANNFrameDiscriminatorsV1` checks distinct framing and
ordinary dispatcher refusal; the real fixture also checks public coordinator
proof refusal. `TestReplacementPrivateANNLateAdmissionClearsResponseV1` uses the
existing deterministic service fixture to prove final admission discards all
partials and releases its generation pin. `TestReplacementPrivateANNRequestAdmissionV1`
checks pre-dial byte-exhaustion refusal, request-lease release after pre-catalog authentication refusal,
and canceled admission through the existing shared transport fixture.
`TestReplacementPrivateANNServiceRejectsMutableShapeV1` rejects non-basic or
live/strict private requests before authority, proof or generation access.
`TestReplacementPrivateANNReceiveValidationV1` sends authenticated direct frames
without the exported client: shape and BEGIN-inclusive caller-budget refusals,
exact augmented-budget handoff and configured frame bounds leave no result or
transport lease. Its accepted boundary uses a refusal-only callback and claims
no operation authority or ANN success.
`TestReplacementPrivateANNResponseValidationV1` rejects missing or malformed
partitions, exact fallback, incoherent counters/chunks, invalid neighbors,
wrong proof identity and exceeded byte/work budgets through the shared coordinator
payload validator. Its authenticated controlled-catalog cases accept a previous
replacement issuer from the committed roster and reject removed startup peers,
stale BEGIN, wrong phase, missing seed, missing authority and unanchored peers. These are transport
and semantic controls, not fabricated owner promotion or additional quorum
evidence. The admission test also rejects a private BEGIN frame that exceeds
the caller's ordinary-body byte limit before authority lookup or dial.
Coherent empty partitions remain legal; private requests
require immutable identities and basic statistics. These checks grant no public
readiness or promotion. Per-request time/MemStats diagnostics include the caller, all five
Raft nodes, TLS, authority checks, ANN and background work; they are individual
observations, not server allocations, isolated ANN cost or a throughput comparison.

## Bounded split-source insert checkpoint

The semantic envelope and raw-route refusal are covered by
TestSplitVectorInsertSemanticEnvelopeV1 and
TestFixedPeerEntryRouteRejectsRawSplitCommandV1. The two authenticated
split-source tests cover canonical source storage, target projection without
canonical bytes, exact duplicates, the 64-outcome lifetime ceiling, strict
visibility fences, wrong producer identity, automatic pending replay after
reopen, idle retry without network work, and shutdown while foreground work
owns the mutation lock. Coupled catalog/target quorum loss refuses cached
receipts and watermark hits; the source fixture has one voter.
TestFixedPeerCloseRetiresUnusedAuthenticatedSelfDialV1 deterministically races
an authenticated speculative self-dial with a returned HTTP connection, then
checks graceful Close and complete resource release. TestFixedPeerAuthenticatedControlSocketCleanupOrderV1
characterizes the caller-first fixture ownership requirement. Existing
TestPeerSecurityDrainNativeVectorSelfFanoutV1 and
TestPeerSecurityShutdownTimeoutAndForcedCloseV1 retain admitted-work and bounded
shutdown-error coverage.
TestVectorPartitionSplitSourceInsertLegacyRefusedBeforeMutationV1 and
TestSplitInsertVisibilityWireOwnedAndBoundedV1 cover unsupported legacy
routing and bounded owned wire extensions.

TestSplitVectorInsertApplyRecoveryV1 covers source/project/clear after local
WAL append and after publication. TestSplitVectorInsertTargetStoredResultRecoveryV1
covers result-before-progress replay without another frame.
TestSplitVectorInsertSourcePublicationProcessExitV1 bypasses Close at the
existing accepted-source publication hook. TestSplitVectorInsertTerminalTailRecoveryV1
preserves a complete source intent before an incomplete next frame and refuses
a corrupt applied durable prefix. These checks do not establish power-loss
safety, independent quorum-loss qualification, or indefinite writes. Target
and clear crash cuts remain apply-boundary/reopen controls.

`TestDependencyStableRequiresExactPrefixAndNamespace` distinguishes unrelated
volatile suffixes from unstable/corrupt/short required prefixes, absent names,
changed physical identities and missing/rebound parent namespaces. It refuses
unsupported LSN/RID manifest frontiers. The actual-cut enumerator derives each
sealed generation's closure from its checksummed V1 manifest, while preserving
newest-complete-root, command-frame replay, ACK and RO/RW key-state checks.


### Fixed-peer vector initialization prerequisite (#4250)

`TestFixedPeerVectorInitializationJSONIdentityV1` is the retained semantic red
contract: on ef22 it compiles and fails because JSON discards the intent.
`TestFixedPeerVectorInitializationCloneDigestAndValidationV1` checks canonical
identity, caller-owned map isolation, malformed/coexisting mode refusal, and
canonical membership. `TestFixedPeerVectorInitializationRootIdentityV1` checks
paired-root binding, unchanged reopen, mutation/removal/retrofit refusal, and
unmarked nonempty root refusal. `TestFixedPeerVectorInitializationSixNodeLayoutV1`
checks refusal of unsupported two-group initialization while retaining ordinary
six-node config validation. `TestFixedPeerVectorInitializationRefusesReplicaReplacementV1`
checks the shared BEGIN and authority guards, including direct preparation,
removal, completion, and reconciliation before replacement publication.
`TestFixedPeerVectorInitializationRealRaftCreateIngestReopenV1` starts a tiny
fresh authenticated RF3 cluster, commits a real catalog and indexed collection
create plus a fresh document insert, observes the document and actual applied
progress on all three replicas, and reopens matching roots. It also checks
initializing status, non-readiness, bound reserved listeners that refuse traffic, and refused
vector operations before and after reopen. This is not cluster qualification
or proof of serving activation. Existing nil-intent runtime/security/readiness
regressions and `BenchmarkSparseCatalogConfigV1/Nodes4Groups2` cover the ordinary
configuration path; startup overhead should be compared at the exact base/head.


The Prepare convergence/resume witness is
`TestFixedPeerVectorInitializationRealRaftPrepareSourceConvergenceV1`.
It cancels after a genuine committed-applied source acknowledgment, observes
that actual prefix on all voters with no preparation completion, then resumes
the identical request. It retains the transient source-mismatch reread,
partial completion resume, changed-source refusal before append, completed
command/asset/source disagreement refusals, cancellation, and actual durable
completion controls. Private reply interception controls observations; it
does not establish scheduler-induced follower lag.
`TestSingleGroupSubmitterStalePrepareRequiresKnownReplayV1` separately checks
the shared stale-guard gate with exact source/prepare entries, unknown keys,
changed source/operation, malformed entries, missing idempotency authority,
and ordinary stale mutations. Its preflight is a deterministic stand-in;
the native fixture supplies the real FSM/Raft witness. These tests do not
establish performance, RF4 qualification, or broader readiness.

### Bounded RF4 initialization (#4944)

`TestFixedPeerVectorInitializationRF4LayoutV1` first validates the ordinary
four-voter authenticated single-group configuration, then checks initialization
admission and identical normalized identity from all four node configs. On the
original RF3-only source it fails at initialization admission after the ordinary
control passes. `TestFixedPeerVectorInitializationRF4RosterBoundsV1` keeps valid
ordinary one/two/five/six-node controls while refusing those initialization
sizes, and refuses incomplete RF4 catalog/data/address rosters or missing
authentication. Existing RF3 identity, scope, source-bound, endpoint, two-group
six-node and replacement refusal tests remain required.

`TestFixedPeerVectorInitializationRF4RealRaftPrepareServingSnapshotTailV1`
reuses the RF3 real fixture with four actual catalog/data voters: production
create/ingest, all-voter source rebuild/prepare, restart and strict search,
fresh insert/exact retry, provider snapshot-plus-tail reopen and retained
current-DB guard. Its terminal lower-FSM replacement remains quiescent after
all-voter prefix observation and provider shutdown. Unsupported publication
platforms retain pre-Append refusal assertions; they do not prove RF4 serving.
`TestFixedPeerVectorFixtureRF4RealRaftV1` runs the public initialize/qualify
client across four real peers, requiring readiness from all four after reopen.

The offline command `python3 scripts/treedb_fixed_cluster_2host_test.py` checks
RF3 2+1 and RF4 2+2 orchestration, immutable per-host images, exact roster checks,
container caps, graceful exit checks and fail-stop behavior. It launches no
SSH/Docker operation and is not two-host runtime evidence. Actual RF4 evidence
requires four resident SERVER containers, two on each host, pinned source,
binary/image/config identities, fresh roots, cross-host private shards, full
initialize/reopen/search/insert/retry/readiness receipts and owned teardown.

Use existing `BenchmarkSparseCatalogConfigV1/Nodes4Groups2` for a matched
baseline/candidate ordinary config/client guardrail. The additional
`BenchmarkFixedPeerVectorInitializationClientV1/RF3` and `/RF4` measure only
public config normalization, credential loading and NewClient/Close; certificate
and socket/root fixture setup are untimed. Compare RF3 on the same base/head
harness, then candidate RF3 versus RF4 for incremental B/op and allocs/op.
Neither benchmark measures election, preparation or four-daemon RSS. Retain
actual container footprint separately. These are proposed checks until executed
on the final integrated source; no 100K, sustained mutation, throughput or
physical-host failure acceptance follows. That original packet qualified only
three prepared rows and a bounded ordinary insert population; #4956 extends
preparation admission and the optional public probe as documented below. RF4
quorum3 cannot survive either host loss in 2+2.


## Dataset checkpoint (#4956)

The existing initializer/qualifier optionally consumes a frozen dataset; empty
`-dataset` preserves the three-row fixture. The shared preparation envelope is
16,384 rows / 32 MiB actual FP32+IDs / 1,024-byte individual IDs, enforced before
owned source materialization. The initial packet counts 10,000 unchanged128D
rows plus three separated oracle anchors. See
[the preparation contract](fixed-cluster-vector-prepare-v1.md#dataset-preparation-admission-4956)
for exact input eligibility, stream/chunk identities, UNKNOWN/fail-stop behavior,
restart proofs and allocation evidence gates. The real Raft dataset tests cover
unchanged RF4 reopen, lost committed second-chunk reply and eligible same-count
corpus replacement refusal before public search/write. Manifest origin boundary
coverage admits16,384, refuses16,385 and preserves the other origin constraints.
These are proposed checks until root executes the exact final candidate; the
failed staged packet did not establish a corpus-identity causal red.
The optional65-new-ID public
probe plans reconciliation of historical64 ordinary-write qualification claims.
Its retained trial08 corpus run failed after10 attempts; actual unpaced >64
completion remains pending #4958. It changes no split identity capacity and
establishes no sustained throughput or broad mutation/recall guarantee.
#4250/#4810 remain open.


## Ordinary owner admission progress (#4958)

`TestFixedPeerVectorWaitingSearchPrecedesNextWriterRealRaftV1` retains a real
prepared owner, observes a contended reader through a test-only context's Done
boundary, then submits the next actual public ordinary insert. On the unchanged
source it failed because that writer acknowledged commit8 before the waiting
reader acquired admission. The fix registers intent only after read contention
and retires it on admission or cancellation; later writers wait before their
existing RWMutex exclusive queue. The existing
`TestFixedPeerVectorOwnerSearchAdmissionRealRaftV1` retains genuine native shard
plans, concurrent reader pins and committed/applied publication exclusion.
Existing ordinary-owner recovery tests retain cold-initialization safety.

Focused admission checks also cover canceled reader intent cleanup, canceled
intent-waiting writer progress, cancellation after a queued writer acquires the
mutex, and a later reader not preempting an already queued writer. Uncontended
search and mutation admission must allocate zero times. The identical overlay
`fixed_peer_vector_admission_bench_v1_test.go` compares old/candidate admission
cost using `BenchmarkFixedPeerVectorAdmissionUncontendedV1/{search,mutation}`;
setup is excluded and its results do not measure Raft or whole public latency.
Root executes the exact formatted candidate in normal/race modes before these
checks can be treated as passing evidence.

Driver deadline tests admit explicit600s total/60s RPC limits without changing
logical request bytes, stable hashes or tiny default population, and reject
invalid bounds before input/network work. The larger limits do not themselves
prove admission fairness. Retained trial08's unpaced198-operation plan failed
with8 successes/1 failed search/1 UNKNOWN mutation/188 unissued, leaving actual
>64 ordinary growth pending a reviewed frozen fresh packet at that point.
Fresh trial10 subsequently passed all 198 attempts on the unchanged
10,000-row/128D corpus: 65 distinct ordinary inserts, one identical retry and
132 native searches, with verified client-call overlap and all four voters
applied through commit 154. No failed, UNKNOWN or unissued operations occurred;
all four servers stopped exit 0 without OOM and their stores remain preserved.
The independently reviewed sealed archive is
`91333f496872113c8b1942c173a43218810eaf0322921677e6cd53086814aa17`.
Its daemon retains source `47aa6ab` / ELF `1a9c7061` and its phase-renewal driver retains
source `f231933` / ELF `940752c0`; later ancestry-only integration does not relabel them.
This qualifies bounded ordinary growth and native client-call overlap, not
sustained throughput, representative recall, broad mutation support, whole-host
failure tolerance or unobserved whole-lifetime resource peaks. Write-phase cost
attribution and broader resource qualification remain open with #4959/#4250.


### Changing-top10 mixed harness (#4997)

`TestMixedChangingTop10ConservativeCompatibleRecallV2` is a retained semantic
regression: a whole response valid against two populations has recall1 at the
baseline and recall0.9 after a tail replacement; validation must report0.9.
The unchanged exported admission still refuses the changed corpus. Profile
planning independently checks all seven full-population canonical oracles,
immutable exports, deterministic six-original hashes, actual membership changes,
future/stale/mixed postimage refusals and strict fallback rejection.
`TestMixedChangingTop10PostJoinRecallV2` tightens the online prefix range using
actual invocation/ACK intervals, checks compatible masks, reuses retained recall
scalars and verifies recomputed aggregate mean/query counts, including cancellation.
Existing UNKNOWN, retry identity, token visibility, retention and invariant-profile
controls remain required. These are authored controls until root normal/race
execution is attached; no runtime recall or full-source population result follows
from source inspection. See command README for validation/retention benchmarks,
allocation boundaries and the optional external population attachment distinction.


### Bounded sustained mixed harness and complete outcome audit (#5021)

`TestMixedSustainedAdmissionV1` rejects the superseded58/300s/5s/3s proposal
and admits the revised48/300s/6s/3s declaration and feasible maximum63 count.
`TestMixedCumulativeRPCBudgetV1` checks every serial write-plus-visibility
budget, strict equality, both spacing-dominant and RPC-dominant schedules, and
refusal before input/network access. Six/60s with3s RPCs remains feasible;
omitted or explicit six with the shared10s RPC default correctly refuses.
The ordinary60s read-window ceiling remains a separate control.
`TestMixedSustainedMaximumPlanV1` independently reconstructs all64 native
canonical prefixes, checks distinct original keys and alternating changed
replacements of surviving A, and preserves the original six operations.
`TestMixedSustainedPrefixBit63V1` checks bit63, all64 compatibility bits and
range/overflow/duplicate/missing-oracle refusals.
`TestMixedSustainedCLIAndBoundsV1` refuses explicit zero/non-mixed options and
identical extended vector directions, and verifies the exact uint64 encoding
fits the unchanged per-prefix retention allowance. Existing conservative
recall, exact postjoin recomputation, canceled calls, retry identity, visibility
and final-slot controls remain required. The UNKNOWN control exercises six and
58 originals with one and four independent readers and retains every unissued
original after the first ambiguous result.

`TestFixedPeerColocatedAuditVariableLengthCurrentAuthorityV2` uses the existing
real four-voter fixture with63 committed originals and complete all-voter
witness/population proofs. A first-witness omission keeps the final source and
floor unchanged so rejection isolates the exact retained-count requirement.
The six-outcome current-authority control remains separate.
`TestColocatedAuditSustainedBoundsV1` checks matching pre-marshal count/byte
bounds, repeated original refusal and cancellation using explicitly synthetic
local admission inputs, which are not runtime authority. The attachment registry
is unchanged: no opcode, binary section or WAL-format extension is introduced.

Compare identical base/candidate `BenchmarkMixedPrefixValidationGuardV1`,
`BenchmarkMixedRetainedCallV1`, `BenchmarkWindowRetainedCallGuardV1` and
`BenchmarkPopulationLegacyColocatedPlanGuardV1/{validate,decode}` with B/op and
allocs/op. Candidate `BenchmarkMixedSustained58V1/{plan,validate-all-compatible}`
measures bounded native-oracle setup and worst compatible-prefix validation on
the documented small128D fixture; it is not a10K serving benchmark.
`BenchmarkColocatedAuditSustained58V1/{validate,decode}` times complete synthetic
58-outcome encoded ledger/token validation, excluding authenticated transport,
current-FSM witness lookup and source scans. Exact tooling, fixture/source
identity, commands, isolation and raw results must accompany measured claims.
These58-outcome synthetic costs remain conservative source guardrails, not
relabelled48-write runtime evidence. Actual48-outcome audit/resource costs and
all49 native truths remain fresh qualification obligations.
See command README for allocation ownership and planned operational bounds;
source controls alone establish no sustained service result.

### Selected PRIMARY capsule construction witnesses

`TestPrimaryCapsuleOrdinaryAuthorityAndExactFallbackV6` proves actual unchanged
NoWALFast selection, no DATA META rewrite, copied old-reader visibility and
exact prior-commit fallback after newest-capsule corruption.
`TestPrimaryCapsulePostInstallFenceFailureRetainsCustodyV6` injects uncertainty
after actual installation, checks retained prior custody, and requires later
Set and SetSync to return ErrRecoveryRequired without changing either fixed
capsule image. `TestPrimaryCapsuleCapturedRecoverableReadRootsSurviveSlotReuseV6`
holds actual A/B/parent Snapshot views through repeated fixed-slot reuse.
`TestOwnedFinishFirstCallbackCloseRefusesBeforeHooksV6` exercises the actual DB
publisher's charged transient caller scope and FIRST Close refusal before hook
or teardown admission. The ordinary report releases the same constructed
transaction synchronously. Native private-cursor transfer and finite charged
retirement are deferred.

`TestPrimaryCapsuleVacuumCutRefusesBeforeNamespaceMutationV6` checks retained
physical-cut exclusion without replacing successful-vacuum/crash gates.
Actual restore/rebind and deferred physical-cut tests exercise captured fixed
images and independently retained physical closures. These focused witnesses
are not original 33/80, 4096, whole32-record/1MiB, semantic materialization-rank,
command-WAL route, power-loss or performance qualification.


### Shared ordinary V6 constructor boundary witnesses

The explicit PRIMARY combined-fence controls use the existing V6 selector and
physical closure ownership. With `treedb_test`,
`TestCommitAtDurablePrimarySinglePhysicalFenceV6` observes the actual retained
PRIMARY file fence through the public durable MVCC commit path; the same test
source can run against the earlier two-fence publisher as a causal control.
`TestPrimarySingleCutV6PersistedImages` checks staged physical bytes before any
final fence or Close, then reopens complete and partially persisted capsule/bank
images while requiring the acknowledged old slot's bytes to stay intact.
`TestPrimarySingleCutV6HeldFenceExactPrefixAndSlotReuse` checks no early ACK or
durable-frontier advance, disjoint successor preparation, exact completed prefix,
old-reader retention and repeated slot reuse.
`TestPrimarySingleCutV6PostStageFailures` checks ambiguous failure and overwrite
refusal; `TestPrimarySingleCutV6FinalFenceUsesCapturedFile` substitutes the pathname
and checks that the actual content fence still uses the retained original file.
`TestPrimaryCapsuleStageAllDirtyStableFenceV6` checks dirty bank and capsule chunks,
failure restoration and the full-dirty file operation. Linux execution does not
establish non-Linux mapped-flush runtime coverage; that path reuses the maintained
platform synchronization core. These controls address explicit PRIMARY, not
default DATA routing or Dgraph throughput qualification.

`TestPrimarySharedTransactionV6ReusesExactDataCertificate` exercises the actual
unchanged NoWALFast ordinary path: directory-only durable writes reuse one DATA
certificate, a real oversized-key DATA materialization replaces it, and a held
old Snapshot remains readable. `TestPrimarySharedTransactionV6FreshOwnedDirectoryRefusal`
checks fresh owned-image corruption refusal, under-admitted private-claim
refusal, and once-only transfer without losing the private root.

`TestPrimarySharedTransactionV6TypedCodecOwnedOperandAndRefusal` uses an actual
relaxed ordinary visible member and its retained durable parent. It checks
corrupt-parent, mismatched fresh record revision and under-admitted destination
refusal, and compares the shared codec's typed metadata with raw recovery decode.
The next ordinary durable write preserves the earlier relaxed member. The codec
case charges five distinct operands; this is component cost, not whole publication.

These witnesses preserve the existing independent A/B fallback, post-install
uncertainty/overwrite refusal and copied-reader tests. They do not establish
32-record/1MiB public fit, finite immutable preparation after changed DATA,
protected-floor semantic proof, same-Request materialization rank, atomic native
Accepted transfer or Finish completion. Generic pre-capsule dependency/index sync,
actual DB/common/public admission and retirement remain part of the whole cost.
The current disjoint subtotal remains over the original record cap; no original
33/80, 4096 or performance qualification is claimed.

### Ordinary owned construction and promotion witnesses

TestPrimaryOwnedPromotionV6ConstructorSurvivesVisibilityAndPromotion checks
that an ordinary copied root is already owned by the existing transaction,
aborts that private constructor, then publishes two independent relaxed roots
before selecting any new durable capsule. Their visible members retain the
same constructor transactions through promotion and once-only ordinary Finish.
Missing-parent and pre-codec admission refusals preserve constructor custody.

TestPrimaryOwnedPromotionV6DefaultMaterializationReaderAndCut uses unchanged
NoWALFast outer-leaf defaults and forced persistent value pointers. It exercises
two relaxed writes, explicit checkpoint, real oversized-key DATA materialization,
both physical value/leaf parents, repeated capsule slot reuse, an old reader and
a captured physical cut. The cut exports after DB.Close. Its namespace lock and
the old Snapshot are released before reopening; this adds no normal Snapshot
read-after-DB.Close promise.

TestPrimaryOwnedPromotionV6RoutingEmission checks retained, streamed and
discarded exact-key routing census bounds at the shared emission point. Actual
recursive reads and touched counts agree, and the plan remains non-exact for
physical span execution.

TestPrimaryPromotionSharesImmutableLogicalRootV6 checks that promotion
acquires the original logical root while owning a separate dependency closure.
TestPrimarySlotCustodyBothSlotsOverwriteAndReopenV6 exercises both slots,
retained old readers, overwrite and recovery with that custody. The original
TestPrimarySharedTransactionV6SinglePublicationOwner still checks live
transaction identity and rejects a second publication owner; its borrowed
candidate expires after successful Finish clears the original construction.

TestSelectedResourceReleaseCallbackCanInspectOriginalSetV6 covers selected
imports and same-owner clones whose actual physical callback inspects the
released Set. The callback runs without its Set mutex; public views reject the
consumed wrapper, concurrent continuation preserves the active original
release, and duplicate release does not replay the callback. Original physical
failure and recovery-selector controls retain their sticky cleanup receipt.

These focused normal/race witnesses also retain the existing exact older-slot
fallback and post-install uncertainty/overwrite-refusal gates. They do not prove
a complete native 32-record/1MiB return, private Accepted transfer, typed ordinary
callback replacement, protected-floor issuance, or same-Request progress through
materialization. Ordinary full directory construction still validates all 49
physical class slots. Constructor/state/slot/parent references, dependency sync,
retirement queues and callbacks remain real charged obligations; their distinct
ownership cannot be removed for budget fit.

### Joint DATA/PRIMARY vacuum component witnesses

`TestPrimaryJointVacuumV6DefaultOuterLeafMaterializationReaderAndCut` uses
unchanged NoWALFast options, forced persistent values, real DATA materialization
and both leaf/value physical parents. An old reader survives replacement; a
later cut exports DATA and PRIMARY after slot reuse and DB Close.
`TestPrimaryJointVacuumV6PointersAndIndependentFallback` covers manifest and
required-V2 closures, exact prior-slot recovery and pointer survival.

`TestPrimaryJointVacuumV6UncleanPublicationAndRecovery` exits subprocesses
without DB.Close at 18 publication and 12 recovery phases around COMMIT, both
direct renames, each directory barrier and deletion. Subsequent Open finishes
the same pair and accepts later writes. These are process-interruption tests,
not power-loss/device-flush measurements.

`TestPrimaryJointVacuumV6PostCommitRecoveryAndCustody` inspects real retained
unpublished selection/runtime, copied root, both handles and physical closure.
Observer/cancellation failures poison later writes. Malformed-marker tests
compare all canonical/staging/decision bytes after writable/read-only/offline
refusals. The committed-pair corruption test damages either actual capsule
while COMMIT remains, requiring the exact other slot.

The post-publication retirement-error case injects failure after the new pair is
installed. It checks the new published owner, the independently retained old
pointer reader, writer poison and exact clean-Open recovery without COMMIT replay.

The command-WAL/revision case Checkpoints each acknowledged command to establish
two complete eligible frontiers; production ACK routing is unchanged. Saved V5
fixtures use the production V5 initializer and preserve same-arena, failure,
independent-slot and bank-reuse assertions. Legacy ready uses actual `ready\n`.

Focused normal/race checks and package compilation qualify this ordinary
maintenance component only. Original 33/80/4096, whole native 32-record/1MiB cost,
protected-floor/materialization rank, owned Accepted/once-ACK/finite Finish,
power-loss and performance remain unqualified.

### Ordinary producer-input witnesses

TestCommitCombinerQueuedStopOwnsQualifiedInput checks queued-stop key lifetime
and refuses an originally mismatched input. Ordinary Store point, batch and
typed floor routes retain command-WAL and relaxed ACK behavior. Request/Capture,
protected semantic issuance, native Accepted/Finish and same-Request progress
are deferred; component results do not qualify those APIs.

### Ordinary PRIMARY allocation and maintenance closure

The [source/caller inventory](../design/ordinary-primary-allocation-5111.md)
separates all nineteen allocation/lifetime groups from their final qualification
receipts. `TestRegistryKeyPayloadRefusalPreservesBacking` checks refusal before
rehash/key allocation. `TestPrimaryPrivateClaimWrapperAdmissionAndTerminalRelease`
isolates wrapper admission using real reused bank capacity.
`TestPrimaryScratchRefusalAndExactAliasRefund` checks scratch refusal and alias
scrub; `TestPrimaryRuntimeBackingGrowthScrubsOldAliasesAndRefusesOverflow`
checks actual replacement capacity and original member custody.

`TestPrimarySnapshotPhysicalOwnerSurvivesDBCloseAndLastRead` exercises ordinary
and bounded captures with the real paired governor, active read and original
last-read finalizer. `TestPrimaryOneShotFailedCleanupPreservesOriginalSnapshot`
checks the exact failed original object rather than a copied error alone.
`TestPrimaryCompactIndexMaterializationAndRollback` exercises actual CompactIndex,
pre-publication refusal/retry, selected PRIMARY output, old reader and reopen.
Existing public materialization/vacuum/cut/provider/dictionary tests remain
independent obligations; these component witnesses do not replace whole-route
normal/race, current-head CI/review or retained performance gates.

`BenchmarkPublishPrimaryDurableRootV1` is the opt-in variant of the existing
complete synchronous publication benchmark. It uses actual SetSync/WriteSync,
sets `IndexPrimaryDirectory`, asserts selected PRIMARY output and reports separate
arena/registry retained metadata and DATA/PRIMARY extents after the timed work.
Setup is outside the timer. It introduces no performance threshold and grants
no acceptance until the matched source/harness packet is frozen and measured.

## Public raw COW transaction verification

The public gates are TestPublicTxnNoOvertakeAfterAppendBeforeInstall,
TestPublicCOWTxnDisjointCommitsPreserveBoth, TestPublicCOWTxnEmptyRangePhantom,
TestPublicCOWTxnMutationWithOpenIteratorRejected, TestPublicCOWTxnABAWriteSkewAndBlindOverlap,
TestPublicCOWTxnStagedOverlayRangeDeleteAndChildren, TestPublicCOWTxnRangeBoundsAndDisjointProgress,
and TestPublicCOWTxnEmptySyncAndOpeningView. Internal shared history tests include
TestTxnJournalPartialEvictionFloor and native-range/key-ownership/retention controls.
Public promotion also requires applicable COW grouping, race, pointer reopen,
accepted-error and Close gates and performance evidence as specified by P1.


Additional P1 lifetime and lock-order gates:
`TestPublicCOWTxnSnapshotRejectsReusableHandle`,
`TestPublicCOWTxnCheckpointAdmissionLockOrder`,
`TestPublicCOWTxnHigherLevelBarrierFailsEligibility`,
`TestPublicCOWTxnAcceptedErrorPoisonsBeforeLaterAcceptance`,
`TestPublicCOWTxnSyncReopen`, and
`TestPublicCOWTxnAllPointProducersShareHistory`.

P1 reverse/range and fallback gates: `TestPublicCOWTxnReverseOverlaySeekAndLifetime`,
`TestPublicCOWTxnReverseFullPredicateAfterSeekAndEarlyClose`,
`TestPublicCOWTxnAllFFPrefixUnboundedPredicate`,
`TestCOWTxnRangeUnionPreservesDomains`,
`TestHistoryNewerSuffixAcrossWrapAndSharedSequences`,
`TestHistorySortedChunkQueriesMatchLinearReferenceAcrossWrap`,
`TestHistoryBarrierReasonsOnlyAdvanceOnInstall`, and
`TestPublicCOWTxnCapacityBarrierReportsAcceptedFallbackAndAbort`.
`BenchmarkPublicCOWTxn` reports enabled point/range/reverse costs with old retained
history and newer unrelated point chunks; it has no unsupported-baseline speedup
comparator. See both benchmark READMEs for the exact fresh-process capture.

## Native JSON collection boundary

`TestNativeExistingIndexedJSONPublicLifecycle` uses the existing public
CollectionManager/Collection API on the native COW owner in durable command WAL,
relaxed command WAL and production NoWAL profiles. It covers scalar equality and
unique indexes, batch unique-owner handoff, duplicate-final-owner refusal before
LSN advance, delete/reuse, an old captured view, checkpoint/reopen and original
resource drain. `TestNativeExistingIndexedJSONInsertCapturedReplay` separately
covers indexed insertion and actual unapplied singleton/composite WAL suffixes;
its NoWAL case uses an explicit checkpoint rather than claiming WAL recovery.
`TestNativeExistingIndexedJSONCRUDSingletonReplay` separately verifies accepted
final update documents and delete IDs in an actual two-frame unapplied WAL
suffix, exact replay counters and surviving primary/equality values. Its NoWAL
case likewise proves only the explicit checkpoint/reopen boundary.

`TestNativeExistingIndexedJSONOrderedRowsAtomicReplay` exercises one captured
transaction with scalar/unique updates, delete and same-ID reinsertion, staged
reads and caller-owned output, a canceled temporary unique collision, and raw
Set/Get. It checks final duplicate refusal before LSN advance, old-view isolation,
one outer frame/LSN, exact primary/equality values and final resource drain.
Durable and relaxed WAL children leave a real unapplied composite suffix;
NoWAL covers the explicit checkpoint/reopen boundary. The backend startup control
`TestNativeJSONCompositeReplayValidatesErasedDocuments` requires refusal of
erased invalid indexed intermediates while preserving unindexed opaque bytes
and valid canceled unique collisions.

These controls cover the selected JSON subset. Typed/BSON/template, multikey and
compound indexes, schema/rename/drop, prepared and assigned
apply paths require their own supported executors and caller migration. Current
unsupported operations must retain their preaccept refusal. A passing JSON
lifecycle does not establish full collection migration or performance acceptance.

## Native local indexes and direct text construction

The focused controls below distinguish concrete allocation/ownership closure
from full query or DDL migration. Run them on the exact candidate, alongside the
affected existing lifecycle, corruption, replay and race suites:

- `TestNativeLocalIDIndexCollisionBoundaryAndPresence` covers full-key equality,
  copied-key custody, absent versus empty sets and 896/897/4096/4097 boundaries.
  `TestNativeLocalIDIndexOriginalReceiptGrowthRefusal` checks real finite-parent
  refusal before growth, preservation of successful prefixes and final refund.
  Scanner/sentinel and fusion/adaptive parity controls keep the public lookup
  limit and truncation semantics intact.
- `TestNativeScalarPlanReusePublicLifecycle`,
  `TestNativeScalarPlanReuseHeldGenerationAndSchema`,
  `TestNativeScalarPlanReuseOptionalRefusalAndBound` and
  `TestNativeScalarPlanReuseRetainedCardinalityBoundary` exercise runtime-owned
  clones, captured identity, optional retention and the original slot/byte limits.
  The cardinality control includes 896, 897 and 4096 IDs; it is not a new cutoff.
- `TestNativeTextDeterministicTermConstruction`,
  `TestNativeTextConstructorOriginalLeaseRefusal`,
  `TestNativeTextNestedConcreteAnalysisParity` and
  `TestNativeTextPublicConstructorUnion897` cover term/state parity, combined
  pre-effect cell/lane admission, nested selection and public V1/V2 mutation
  construction. They do not certify sibling query/DDL map accounting.
- `TestCOWNativeConstructionWorkspaceWatermarks`,
  `TestCOWNativeConstructionWorkspaceCurrentIdentity` and
  `TestNativeTypedProducerPressureSeparatesSharedWorkspace` distinguish advisory
  fixed-workspace scheduling from unchanged exact admission and independent
  pressure operands. `TestNativeCollectionVacuumShutdownLifecycle` covers the
  original owned vacuum guard, held reads and shutdown while unowned native
  staging remains rejected.

These are correctness and resource-lifetime controls, not performance or default
acceptance. Keep the original public 4096-document query workload, fixed request
shape, 4096-ID lookup/4097th-entry sentinel, durability, caps and cleanup oracles
when measuring the affected paths. Retain failed attempts and distinguish focused
results from owning-package/race results and the parent performance gates.

## Complete COW prefix, original custody and sealed completion

The lower native seam is independently testable while unmigrated collection
producers retain their existing barriers. Passing these controls does not claim
that every collection producer uses native immutable descriptors.

The publication source guard supplements the typed writer inventory and catches
its covered alias/escape regressions. It is not a sound analysis of arbitrary Go
or proof of the same-prefix contract. Its callgraph check finds a path to the
publisher; it does not prove call ordering, argument identity or publication on
every successful path. Scalar field-address aliases require explicit review.
Custody hashes bind the reviewed method/observer surface and detect drift; they
do not prove that surface correct. Review the exact runtime's complete-basis
comparison, accepted-cut binding, retained-generation handoff and published-state
writes alongside the discriminating controls below. A checker PASS cannot replace
that review, recovery/race evidence or public performance gates.

| Obligation | Source-supported controls |
|---|---|
| Exact complete basis and accepted handoff | `TestCheckpointRejectsMixedSystemRoot`, `TestCheckpointRejectsPublishedSemanticSystemRoot`, `TestAcceptedSnapshotReceiptRetainsCandidateTuple`, `TestDelayedHandoffUsesAcceptedGeneration`, `TestCOWCheckpointRealAcceptedReportedErrorRetainsPrefixAndDoesNotReplay` |
| Original native assignment custody and safe fence | `TestCOWNativeAssignedFailureRetainsOriginalAssetWithoutRawNeighbors`, `TestCOWNativeBridgeKeepsUnconvertedProducerFence`, `TestCOWNativeWALExactRequestRequiresOriginalAdmission` |
| NoWAL visibility versus explicit seal; same bounded journal | `TestCOWNativeNoWALBridgeMinimalJournalAndExactSync`, public raw transaction namespace/history controls |
| Untouched refusal versus terminal materialization | `TestCOWNativeBuildCapacityBeforeAndAfterOriginalAssetMutation` uses an actual partial file before its terminal capacity error |
| Real destruction, notification and concurrent Close | `TestCOWPublicSemanticDestructorAndNotificationCloseGuard` includes actual original file close and failed directory unlink; `TestCloseBorrowsAdmittedTeardownGuard` checks borrowed teardown admission |
| Maintenance headroom and retained physical views | `TestMinimumCapacityCheckpointMakesProgress`, `TestRetainedViewMaintenanceRefreshAndClose`, `TestMaintenanceDrainUsesOriginalRetiredGeneration`, `TestCOWPublicSelectedSourceRewriteKeepsOldCuts` |
| Automatic selected-source retirement | `TestPrivateCOWLeafAutomaticSourceRetirement` uses ordinary WAL writes, the real periodic pack entry and original GC, no held reader or setup rotation, exact source inode witnesses, no extra checkpoint/GC, and reopen. `TestPrivateCOWLeafPackConvergesBeforeGCAndUnlinksAfterReaderRelease` retains the independent old-reader and already-closed-source controls. |
| Finite small-budget recovery and retained reuse | `TestCOWPublicSmallBudgetAcceptedPrefixDrainsAndReopens`, `TestCOWAcceptedPrefixRepeatedDrainReuse`, `TestCOWPublicRetainedHistoryFixture` use actual checkpoint/reopen or canonical appends, held pointer bytes and final original-owner accounting. The retained benchmark remains construction-only until reviewed. |
| Pre-`flushMu` semantic cleanup join before explicit and accepted-prefix pressure checkpoints | `TestCOWJoinSemanticCleanupFrontierContextCancellation` verifies context-cancelable cleanup joins without interrupting the cleanup worker; `TestCOWAcceptedPressureCheckpointJoinsPendingSemanticCleanupBeforeFlushMu` verifies both `joinCOWAcceptedOrdinaryPressureCheckpoint` and `joinRawTxnPressureCheckpoint` drain already-queued semantic cleanup before acquiring `flushMu` |

Run the affected lower lifecycle suites and compile the complete TreeDB tree:

```sh
GOWORK=off go test ./TreeDB/... -run '^$' -count=1
GOWORK=off go test ./TreeDB/internal/rootpublication ./TreeDB/caching ./TreeDB/db -count=1
GOWORK=off go test ./TreeDB -run 'Test(COW|PublicCOW|MinimumCapacityCheckpointMakesProgress|RetainedViewMaintenanceRefreshAndClose)' -count=1
```

Prepared collection and deterministic apply controls also exercise real canonical
frames, held physical seal workers, another writer and Close. Their accepted
proof must be captured before original materialization release; result and
progress become observable only after the exact request seal. Run the applicable
`collections`, `internal/raftapply` and `internal/commandwalapply` tests and race
controls when changing that boundary. Both recovery slots, parent/WAL lineage,
corrupt-newest fallback, selected-source revisions and physical identity pins
remain required affected backend coverage; an in-memory prefix test is not a
replacement for them.

`BenchmarkCOWPublicDirtyCost` is a bounded public before/after diagnostic. Bind
baseline/candidate heads, unchanged harness blob, binaries, toolchain, profiles,
fixed operation counts and host noise; use fresh alternating paired processes.
Report ordinary ACK, capture/read/release and dirty Checkpoint separately, with
bytes/objects, latency tails, admitted peak and actual final Close zero-debt
observations. Fixture construction and final Close are excluded from benchmark
timers. These measurements do not establish sustained throughput, full-drain
latency or unsupported native-baseline speedups. Retained qualification requires
the reviewed/landed harness and frozen product source.

The semantic rollover controls cover distinct owned active/captured edges,
private cancellation and partially prepared successors after Close, plus a real
native-only logical prefix whose empty raw frontier still requires finite
checkpoint capacity recovery. Maintenance lifetime controls pressure the actual
reserved child budget, observe the original distinct PRIMARY/registry owners,
and separately prove real maintenance publication can progress while producer
headroom is exhausted. These controls do not activate unconverted collections.

### Explicit cached batch sync in `no_wal_fast` (#5189)

- `TestNoWALBatchWriteSyncSealsBeforeReturn`: both USER leaf placements, ordinary
  relaxed batch control, completed meta-sync witness, sealed visible root, forced
  pointer payload, and stable-image public reopen before source DB close.
- `TestBatchWALOffBypassSyncBoundaryAndReuse`: ordinary/explicit/reused batches,
  strict and relaxed low-level durability options, and the retained backend-stream
  state; explicit sync uses checkpoint rather than backend sync under cache leases.
- `TestBatchWALOffBypassSyncPropagatesWriteAndBoundaryErrors`: no checkpoint after
  write failure, propagated checkpoint failure, and original caller cleanup states.
- `TestBatchWriteSync_WALOffSmallNonOverlappingSealsQueuedWrites` covers earlier
  queued writes; `TestBatchWrite_WALOffLargeNonOverlappingBypassesAsPointers`
  preserves ordinary bypass non-overlap and pointer-operation assertions.

### Externally logged raw DATA ownership (#5208)

- Public retained-root control: bounded certificate output, unchanged physical
  inode, forced-pointer exact recovery through newer working seals and GC.
- Current/previous closure control: both slots reacquired before writes, repeated
  seals, value rewrite/GC, reopen and prior-root selectability in both leaf placements.
- Restore controls: torn meta byte states, interruption before sync and idempotent
  retry, active-writer refusal and inode/namespace replacement refusal.
- Initialization controls: racing ordinary/external public opens and deterministic
  invalid-configuration lock release; existing process-crash certificate cuts.
- See [external recovery](external-recovery.md) for supported scope and limits.


- `TestExternalRecoveryTransfer*`: exact requested public export during successor
  Apply, distinct receiver identity and metadata, rejected/truncated/traversal
  inputs, physical pointer replacement and namespace retirement, poisoned
  publication/reopen, and process crash cuts around CURRENT.
- These engine controls do not prove application reader draining, Raft snapshot
  acceptance or durable cross-store install intent; those require consumer tests.

## Captured public WAL epoch controls

- `TestPublicCOWCapturedPrefixAppendInstallAndExactACK`: default public COW
  successor installation during blocked final sync, exact ACKs, pointer rotation
  and clean reopen. Its rotation observation targets the final captured sync,
  not earlier serialized V2 dependency syncs.
- `TestPublicDurableDefaultBlockedSyncCollectsSuccessorEpoch`: ordinary durable
  Set on btree/cow_ordered with inline, materialized-RID, and external-pointer
  values, first blocked sync, four successor appends, two exact epochs and exactly
  two physical WAL syncs.
- `TestPublicCOWCapturedPrefixExternalDependencyWaitBoundary`: a successor
  announces intent before cache admission while an earlier V2 external-reference
  dependency sync is blocked; canonical appends wait until that dependency is
  stable. This records the remaining earlier-phase serialization limitation.
- `TestPublicCOWCapturedPrefixFailureWakesSuccessorAndPoisons`: reused capture
  storage, ambiguity, waiter release and subsequent recovery-required refusal.
- `TestCapturedDurableMutationWaitsForPhysicalPrefixAndRelaxedTailPromotion`:
  emitted marker versus certified W, single-use target and relaxed suffix.
- `TestCapturedSyncPinsPrefixAcrossAppendRotationAndClose`,
  `TestCapturedSyncSharedSegmentProgressAndOutOfOrderRelease`, and
  `TestCapturedSyncFinalLegalLSN`: retained exact identity, independent physical
  syncs, rotations, last legal LSN and Close joining all pins.

### Logical rotation and physical command-WAL capacity

- `TestCommandJournalPreservesLogicalRotationTarget` keeps the configured
  logical target, including zero and a large positive target, independent of
  the fixed container's initial physical reserve.
- `TestFixedWALCheckedPhysicalGeometry` checks capacity, alignment and overflow
  before file creation or mutation. `TestCommandJournalZeroTargetStreamDoesNotRotate`
  keeps zero-target stream journals free of logical size rotations.
- `TestFixedWALPhysicalBoundaryZeroTargetAndReopen` requires fixed-container
  capacity checks even when logical rotation is disabled.
- `TestFixedWALDemandGrowthAndForcedReset` exercises both rotation routes,
  bounded pressure growth, the target-derived ceiling and a small forced
  successor. `TestFixedWALOversizedFrameCapacityDoesNotAmplify` permits one
  legal atomic frame without granting later unbounded growth.
- `TestFixedWALPressureAdoptsAtAheadCap` checks that ordinary and stable-resource
  appends adopt the exact private 64 MiB reserve at the first capped pressure
  rotation and at the next pressure rotation. It syncs captured predecessor
  prefixes and checks the LSN after Close and reopen.
  `TestFixedWALPressureCapPreservesAtomicFrame` checks a frame larger than the
  ceiling and a later return to the normal bound.
- `TestFixedWALBulkStreamPolicy`, `TestFixedWALBulkPressureSteppingAndAheadAdoption` (72 KiB bulk stepping `4 -> 16 -> 32 -> 64 MiB`), `TestProductionHybridFixedToStreamRotationAndReopen`, and `TestProductionDurableBulkStaysFixedWithAheadAdoption` verify the durability-split bulk rotation policy: relaxed bulk rotations switch to `bulk_pressure_stream` without fixed ahead reserves, durable bulk writes within the 64 MiB physical budget remain on pre-initialized fixed containers with `dataOnlySync` and early ahead-reserve adoption, and oversized atomic durable frames above the physical budget fall back to stream.
- `TestFixedWALReopenLargerTargetRotatesAtPhysicalCapacity` and
  `TestFixedWALReopenPhysicalCapacityIncludesBufferedFrames` preserve occupied
  header capacity and include accepted, buffered frames in the fit decision.
- `TestCommandJournalMutableRotationSizeBeforeLSN` covers V1/V2 and both rotation
  routes: callback growth beyond actual capacity returns no assigned LSN or new
  pending bytes, preserves the predecessor and retains existing token custody;
  growth that still fits succeeds. `TestCommandJournalBeforeAppendMutableSizeReprepares`
  requires fresh sizing after mutable append hooks for both codecs.

These geometry controls supplement the existing initialization, corruption,
captured-resource, namespace, failure and public pointer/reopen controls. They
do not replace those durability proofs or establish performance acceptance.

Buffered fixed-WAL validation and replay additionally use
`TestFixedWALScanAcrossBuffersAndSeeks` for mixed frame sizes across read-ahead
boundaries, retained payload ownership and logical seeks;
`TestFixedWALScanRejectsCorruptionBeyondReadAhead` for later start/payload/padding
damage and nonzero reserve beyond the first buffer; and
`TestFixedWALStreamPartialPhysicalReadKeepsEOF` for the original partial-read
count and EOF identity after physical truncation of a captured prefix.

The `TestCommandWALCleanupEmptyFixed*` families cover first-frame rotation,
including an oversized first atomic command, positive empty-container validation,
active/generation protection, pins and pathname replacement, physical accounting
and namespace-sync debt. Reader reopen checks retain uncovered values and LSNs;
they do not substitute for crash recovery. The unchanged public
`TestPublicCommandWALCheckpointReleasesCoveredRotationDebtBeforeNextBarrier`
requires checkpoint cleanup to reclaim every covered predecessor, including a
validated frame-free reserve.

`TestNativeScalarForwardForegroundReadScope` checks a native view enters and ends
the observer on its existing backend, and a closed view starts no scope.
The provisional ordinary no-vector V2 Keyword composite reuse is covered by
`TestNativeScalarForwardPublicLifecycle` (actual public cold/warm activation,
concurrent borrowers, cancellation/foreground callbacks, mutation, held capture
and final parent Close zero), `TestNativeScalarForwardPublicPhysicalReuse`
(checkpointed storage-call reduction with unchanged result and distinct predicate),
`TestNativeScalarForwardOptionalRefusalAndBound` (real shared-parent pressure,
original admission/owned-receipt and accepted scratch-charge accounting, refusal
propagation or independent validated construction according to actual admission,
fallback, full retained backing, independent clones and 64-slot non-eviction), and
`TestNativeScalarForwardPublicSchemaAndPhysicalRefresh` (DDL, held old state,
physical replacement and dropped declaration).
`TestNativeScalarForwardHeldParentRefusal` separately holds a real finite parent
full with controlled original receipts: optional and uncached work must refuse,
valid provenance must borrow without admission, and releasing only the same
blocker must restore the same original admission. The deterministic
`TestNativeScalarForwardOriginalAdmissionRefusal` callback control isolates the
five provenance guards. `TestCOWSemanticRefundChangesAdmissionAfterFullSnapshot`
checks an exact original-owner cleanup refund in a controlled caching fixture;
it does not reproduce the original public fixture's schedule.
`TestNativeScalarForwardOriginalCleanupAdmission` instead reuses that public
fixture with the exact superseded engine's original flush-worker destruction
and refund. It preserves the full snapshot and optional-miss comparisons before
release, requires a complete owner/admission ledger and independent successful
construction, and checks original manager/owner Close and final budget zero.
Its constructed schedule tests the old refusal oracle, not the unobserved
historical macOS schedule. The source-bound
execution evidence and unresolved #5339 historical cause are recorded in
[native-hybrid-read.md](native-hybrid-read.md#scalar-forward-pressure-assertion-and-delivered-controls-2026-10-31).
Existing `TestNativeTextV2ForwardIdentity*`, `TestNativeHybridPublicScalarPhysicalWork`,
`TestNativeScalarPlanReuse*` and `TestNativeScalarPlanCache*` retain their original
forward-corruption, source-work and HNSW cache oracles. The frozen baseline RED
controls are separate from candidate-focused and unchanged original Keyword
B/A/A/B public evidence; no helper result replaces performance qualification.

### Optional append writeback controls (#5417)

`stableio/TestBeginWritebackRangeAndErrors` covers zero/overflow, EINTR, optional
unavailability, real errors and allocation-free hint bookkeeping. Linux
`TestBeginWritebackLinuxReadOnlyAndClosed` exercises actual descriptor errors.
`rootpublication/TestStableResourceSetWaitWritebackThroughAndTwoPhaseSync` covers
coordinated 2-phase writeback wait before parallel `SyncThrough` with zero
durability credit; `rootpublication/TestStableResourceBeginWritebackSelectionAndFullSync` covers
static default selection/exclusion, no durability credit and unchanged physical
sync observers. `TestStableResourceWritebackCoalescedImportClonePinnedFrontier`
checks greatest-frontier forwarding and retained identity through import/clone
after diagnostic-path replacement. Linux valuelog
`TestStableValueLogWritebackReadOnlyManagerRetainsFullSync` uses actual read-only
descriptors to check manager capture with contentSynced=false, successful hint
and the retained full sync. Already-certified recovery, generic and WAL
exclusions are covered by the rootpublication selection test.
`db/TestExecuteDurableRootStorageTransactionFlushFailurePreventsPublication`
checks the existing pre-meta flush error boundary. Existing dependency, namespace,
recovery, pointer-reopen and GC controls remain required. These tests do not
prove public-path activation frequency or a performance improvement.

### Durable async reservation and generation pressure controls (#5370)

`caching/TestCOWDurableSoftReservationPressureOverlapsForegroundWrite`,
`caching/TestCOWDurableSoftReservationPinnedReaderAvoidsFlushStorm`,
`caching/TestCOWDurableHardReservationPressureRemainsSynchronous`,
`caching/TestCOWContendedSynchronousPressureSkipsRedundantSecondDrain`,
`caching/TestCOWDurableSoftReservationBackgroundErrorReachesCheckedClose`, and
`caching/TestCOWDurableGenerationPressureUsesStandardWALFlush` verify durable
soft-reservation background drainage (`[3/4, 7/8)` of `MaxInFlightBytes`),
pinned-reader floor backoff, hard-ceiling (`>= 7/8`) synchronous fallback,
contended `flushMu` no-double-drain re-check, error propagation to checked
`Close`, and durable generation-pressure sealing through the ordinary
`FlushCommandWAL` path. `collections/TestNativeOrdinaryGenerationAdmittedCohort`
and `collections/TestNativeOrdinaryGenerationProgress` retain ordinary
generation relief and automatic physical basis progress under durable mode.

### Simple text analyzer token-length bound controls (#5826)

`collections/TestSimpleTextAnalyzerMaxTokenBytesBoundaries`,
`collections/TestSimpleTextAnalyzerUTF8Boundaries`,
`collections/TestSimpleTextAnalyzerOversizedBlobsOrdinaryAndNativeCOW`,
`collections/TestSimpleTextAnalyzerPhraseGapAndOversizedQuery`,
`collections/TestSimpleTextAnalyzerOptionsValidationAndPersistence`,
`collections/TestExtractTextSnippetsOversizedTokens`, and
`collections/BenchmarkSimpleTextAnalyzerOversizedBlob` cover the
`TextAnalyzerSimple` token-length bound (`DefaultSimpleTextMaxTokenBytes = 256`,
`MaxSimpleTextMaxTokenBytes = 1024`), first-rune and mid-token UTF-8 boundary
handling without latching oversized state onto subsequent tokens, O(1) skip
allocation behavior on 64 KiB blobs, 4 KiB/64 KiB/473 KiB contiguous-blob
ingestion and `CreateTextIndex` backfill on ordinary and native COW
(`cow_btree`) V1/V2 collections, phrase position-gap preservation (`Slop: 0`
vs `Slop: 1` and embedded oversized query tokens), oversized-only query and
snippet handling, `MaxTokenBytes` persistence across reopen with empty
`StopWords`, and identical fail-closed rejection of invalid `MaxTokenBytes`
and oversized stopwords across both ordinary and admitted native COW paths.

### Streaming QRBG and order-preserving QRGD V1 controls (#6014)

`typedcolumn/TestQueryReadyStreamingEmitToReadWriterAtByteParityAndReopen`,
`typedcolumn/TestQueryReadyGlobalDictLexSortedAndZeroAllocFindValue`,
`typedcolumn/TestQueryReadyGlobalDictLoserTreeDeterminismNullableAndUnsortedFallback`,
`typedcolumn/TestQueryReadyGlobalDictRejectsOutOfOrderLexSortedAndDuplicateRawCodes`,
`typedcolumn/TestQueryReadyStreamingSparseSkippedColumnByteParity`,
`typedcolumn/TestQueryReadyStreamingRepeatedShortStringsWorkspaceBound`,
`typedcolumn/TestQueryReadyStreamingFilePeakEstimateCoversHighCardinalityHeapDelta`,
`typedcolumn/TestQueryReadyStreamingPlanTenMillionScaleAdmitsUnderDefaultOneGiB`,
`collections/TestWriteColumnAssetStreamToManagerChecksumParityAndRollback`,
`collections/TestPrepareQueryReadyColumnGenerationAdmitsStreamingBudgetBelowInMemoryPeak`,
and `collections/TestQueryReadyBuildStreamingCancelDuringFinalLoadCleansUpAsset`
verify `QRGD` V1 `lex_sorted` (`0x0001`) header flag emission and open-time
strict lexical-order validation, zero-allocation `O(log N)` binary-search
`findValue`, legacy `flags == 0` backward-compatible linear lookup, fail-closed
rejection of unknown flag bits and duplicate raw dictionary codes, exact
byte-for-byte parity between buffered `Emit` and streaming `EmitToReadWriterAt`
(including reopen and skipped sparse columns), live capacity reservation across
high-cardinality and repeated short-string inputs, streaming `.tca` checksum
parity and rollback/cleanup on mid-stream or post-stream cancellation, and
public `PrepareQueryReadyColumnGeneration` admission under streaming budgets.

### Parallel query-ready preparation defaults and auto mutable analytical queries (#6046)

`collections/query_ready_auto_test.go`
(`collections/TestPrepareQueryReadyColumnGenerationDefaultWorkersByBudget`,
`collections/TestRunColumnAnalyticalQueryInsertOnlyAllSixShapes`,
`collections/TestRunColumnAnalyticalQueryPostBaseIncrementalInsert`,
`collections/TestRunColumnAnalyticalQueryUpdateAndDeleteWithReopen`,
`collections/TestRunColumnAnalyticalQueryFullPayloadFallback`,
`collections/TestRunColumnAnalyticalQueryRowFallbackGroupCountDistinctContract`,
`collections/TestRunColumnAnalyticalQueryConcurrentWithGenerationReplacement`,
and `collections/TestRunColumnAnalyticalQueryPrimaryLayoutRowFormatsMatrix`)
verifies budget-gated default worker selection for
`PrepareQueryReadyColumnGeneration`, collection-managed
`EnsureQueryReadyColumnGeneration` caching and cleanup on
`CollectionManager.Close`, incremental `QRDG` delta updates and bound-exceeded
full `QRBG` rebuilds, post-`Update`/post-`Delete` tombstone parity across DB
reopen, concurrent generation replacement safety, and parallel borrowed row
fallback parity on full-payload collections.

### Parallel borrowed primary scans on clean NativeJSONRead cuts (#6035)

`collections/row_scan_parallel_native_test.go`
(`collections/TestScanBorrowedDocumentsParallel_NativeCommandWAL_ParityBoundsTombstonesAndTemplateClone`,
`collections/TestScanBorrowedDocumentsParallel_NativeCommandWAL_MemoryLayersFallback`,
`collections/TestScanBorrowedDocumentsParallel_NativeCommandWAL_ContextCancellation`,
and `collections/BenchmarkScanBorrowedDocumentsParallel_NativeCommandWAL`)
verifies `-race` parity between `Workers=1` and `Workers=8` across inline and
value-log-backed `DocumentFormatJSON` and `DocumentFormatTemplateV1` cuts
(including concurrent `RowFieldProjector.Clone()` template resolution),
`StartID`/`EndID` bounds, persisted tombstones, single-worker fallback when
in-memory delta layers are present, and prompt context/error cancellation.


### Online incremental vector serving and L2 / InnerProduct metrics (#6057)

`collections/vector_online_serving_test.go`
(`collections/TestOnlineVectorMetricsExactScoreParity`,
`collections/TestOnlineVectorRecallAt10AcrossMetricsAndCompaction`,
`collections/TestOnlineVectorFormatsJSONTemplateV1BSON`,
`collections/TestOnlineVectorTombstoneConnectivity`,
`collections/TestOnlineVectorAutoCompactionAndConcurrentWritesRace`, and
`collections/TestOnlineVectorWaveB3FilterHooks`) verifies exact score and
tie-breaking parity against `SearchVectorsExact` for `cosine`, `l2`, and
`inner_product` (including zero vectors for `l2`/`inner_product`), `recall@10 >= 0.95`
before compaction, after compaction, after online updates/deletes/inserts, and
across DB reopen, immediate mutation visibility across `json`, `template-v1`,
and `bson` collections, tombstone-preserving HNSW graph connectivity under 50%
base deletion, concurrent read/write/auto-compaction race safety and clean
shutdown under `-race`, fail-closed preservation on corrupt/mismatched assets,
and filtered-ANN delta/tombstone helper hooks.

## Unified Secondary Indexes, Covering Queries, and Indexed Row Scans (#6056)

- `TreeDB/collections/secondary_index_b1_test.go`:
  - `TestCompoundOrderedIndexAcrossAllFormats`: verifies 1..4 asc/desc compound indexes across `json`, `template-v1`, and `bson` through `CreateIndex` backfill, `Insert`, `InsertBatch`, `UpdateBatch`, `DeleteBatch`, `FindByCompoundIndexRange`, and reopen.
  - `TestCompoundMultiKeySingleAndDualArrayAcrossFormats`: verifies single-array compound multikey deduplication and fail-closed rejection before mutation when multiple components are array-valued across all three formats.
  - `TestSparseAndPartialFilterIndexesAcrossFormats`: verifies `Sparse` and `PartialFilter` (`eq`, `gte`, `in`, `exists`) on insert, update transitions into/out of filter match, and reopen across all three formats.
  - `TestTTLExpirationAndSweeperAcrossFormats`: verifies TTL metadata validation, `PurgeExpiredTTL` across `bson.DateTime`, unix seconds/millis, and RFC3339 strings with `maxDeletes` truncation, and `CollectionManager.StartTTLSweeper` / `Close()` lifecycle.
  - `TestCoveringIndexQueryAcrossFormats`: verifies zero-row-read `COUNT`, `MIN`, `MAX`, `DISTINCT`, and `GROUP BY` (`PrimaryDocsRead == 0`) plus fail-closed guards for `MultiKey` and `Sparse`/`PartialFilter` across all three formats.
  - `TestIndexedRowQueryIntersectionUnionAndPointerSort`: verifies `EvaluateIndexPredicate`, `IntersectSortedDocIDSets`, `UnionSortedDocIDSets`, and `QueryRowsWithIndexes` (AND/OR, `ResidualFilter`, `Limit`, `RowFieldProjector`, and value-log pointer sorting) across all three formats.

### 3-route cost-based filtered ANN, filtered hybrid search, and gateway/wire index DDL (#6058)

- `TreeDB/collections/filtered_vector_test.go`
  (`TestFilteredVectorPlannerRouteSelection`,
  `TestFilteredVector3RoutesCompactedBaseAndDelta`,
  `TestFilteredVectorAllFormatsAndMetrics`, `TestFilteredHybridBM25FAnd3RouteANN`):
  verifies route selection thresholds (`M=0`, `M<=4096`, `N<=4096`, `s<=0.35`,
  `s>0.35`), all three routes over compacted `hnsw_search_pack` + tombstones +
  live delta across `cosine`/`l2`/`inner_product`, all three formats
  (`json`/`template-v1`/`bson`), and filtered BM25F + 3-route ANN RRF fusion.
- `TreeDB/documentservice/ordinary_columngraph_native_filters_test.go`,
  `TreeDB/documentservice/shared_cow_write_refusal_test.go`,
  `TreeDB/nativewire/dense_vector_search_test.go`, and
  `cmd/treedb-document-service/process_test.go`:
  verify ordinary filtered ANN, filtered Hybrid, and wire `DenseVectorSearch`
  with scalar filters succeed with exact filtered results and route telemetry.
- `TreeDB/mongo_gateway/index_ddl_b3_test.go`
  (`TestMongoGatewayOnlineVectorTextAndExtendedSecondaryIndexDDL`) and
  `TreeDB/nativewire/index_ddl_b3_test.go`
  (`TestNativeWireOnlineVectorTextAndExtendedSecondaryIndexDDL`):
  verify full online vector, text, and extended secondary index DDL round-trips
  across JSON/BSON collections, `listIndexes`, `dropIndexes`, catalog version
  bumps, and prepared search cache invalidation.

### Strict `RowSchema`, `EngineRow`, and native `TD1D` scalar/bytes kinds `13..15` (#6173)

- `TreeDB/collections/row_schema_test.go`
  (`TestTemplateV1KindTagValuesMatchSpec`, `TestRowSchemaValidationAndNormalization`,
  `TestEngineRowTypedRoundTripAndPrecision`, `TestEngineRowPatchRowAndSecondaryIndexes`,
  `TestEngineRowGenericPatchAndMutationValidationFailClosed`,
  `TestEngineRowAndHybridPreparedInsertBatchOwnedEnforcesRowSchema`,
  `TestEngineHybridNullableSidecarDirectTD1DNullAndMissingFlags`,
  `TestRowSchemaDirectTD1DColumnExtractionParityAndBounds`,
  `TestEngineRowReopenValueLogGCAndCrashRecovery`,
  `TestEngineRowBufferedFastPathCommandWALCrashReplay`):
  verifies exact `TD1D` value kind tags `4..15` (`int64=13`, `uint64=14`,
  `bytes=15`), strict `RowSchema` enforcement across `InsertRowBatch`,
  `GetRow`, `PatchRow`, `PrepareInsertBatchOwned`, `UpdateTemplateV1Patch`, and
  `MutateDocument`, reopen/ValueLogGC durability, and Command-WAL crash replay
  of buffered fast-path `TD1D` batches.
- `TreeDB/collections/template_v1_patch_test.go`
  (`TestTemplateV1PatchMinMaxUint64ExactComparison`,
  `TestTemplateV1PatchInt64Uint64JSONNumberAndMulIdentity`):
  verifies exact unsigned `$min`/`$max` comparisons above `math.MaxInt64`, exact
  JSON-number equality against `int64`/`uint64` slots, and `$mul` by `1.0`
  integer preservation.
- `TreeDB/nativewire/metadata_test.go` (`TestCollectionMetaV7RowSchemaRoundTrip`)
  and `TreeDB/query/row_schema_query_test.go`:
  verify `nativewire` v7 `RowSchema` round-trips and `TreeDB/query` execution
  over `EngineRow` native `TD1D` kinds.

### Mongo Gateway Query IR Tier-2 `$match` Operators and `$lookup` Snapshot Consistency (#6221)

- `TreeDB/query/query_tier2_lookup_snapshot_test.go`
  (`TestMongoTier2Expr_TypeModAllElemMatch`, `TestMongoTier2_LateMaterializedTopN`,
  `TestLookupChunkedSnapshotConsistency`, `TestQueryRawBSONDocElemMatchAndAllDecimal128`,
  `TestQueryTier2ReviewFixesRound22`):
  verifies native Query IR evaluation for `MONGO_TYPE`, `MONGO_MOD`, `MONGO_ALL`,
  and `MONGO_ELEM_MATCH` (raw BSON exact types including `regex`/`decimal`,
  canonical array index spelling rejecting leading zeros, dotted array-leaf
  traversal, projected nested `$elemMatch` subtrees, scan-only raw BSON without
  full-doc retention, and nil-arg rejection) plus single-snapshot consistency
  across local and foreign `$lookup` collections.
- `TreeDB/mongo_gateway/aggregate_query_ir_tier2_test.go`
  (`TestAggregateQueryIR_Tier2MatchOperators`,
  `TestAggregateQueryIR_Tier2LateMaterializedTopN`,
  `TestAggregateTier2ReviewRegression_TypeLongTopN_EmptyElemMatch_AllNull`,
  `TestAggregateTier2ReviewFixesRound22`):
  verifies end-to-end `$match` (`$type`, `$mod`, `$all`, `$elemMatch`) parity
  with `find`, late-materialized Top-N exact winner materialization counts,
  computed `$project` with raw-BSON `$type`, and positional index termination.

## Experimental js/wasm verification

See the [browser Worker replay](../../../examples/treedb_browser/README.md) for
Chromium CRUD and range ordering, an exclusive mount, checkpoint and clean
reopen, and acknowledged command-WAL writes surviving forced Worker termination.
The browser scope does not change the native verification matrix or establish
power-loss guarantees for OPFS.

### Typed-Column Tiered Compression, Opt-In L0 Write Buffer, and Background L0-to-L1 Compaction (#6958)

- `TreeDB/collections/column_store_tiered_compact_test.go`
  (`TestTieredCompactConfigNormalizationAndValidation`,
  `TestTieredCompactMinLZL0ToZSTDL1CodecAndSizeReduction`,
  `TestL0BufferMultiBatchFlushCheckpointCloseAndReopenDurability`,
  `TestTieredCompactBackgroundL0ToL1AndEagerGCConcurrentReads`,
  `TestL0BufferRejectsWritesAfterClose`,
  `TestL0BufferRejectedBatchDoesNotPoisonValidBufferedRows`,
  `TestTieredCompactBackgroundRecompressesPartLargerThanTargetRows`):
  verifies `TieredMinLZToZSTD` hot L0 MinLZ to compacted L1 ZSTD codec and size
  reduction, `HasMinMax` zone-map and `auto_aggregate_metadata` persistence
  across reopen without rebuild, opt-in L0 write buffer threshold/snapshot/
  checkpoint/close/reopen durability, post-close write rejection, non-poisoning
  batch failure isolation, oversized MinLZ part background recompression, and
  concurrent reads + snapshot pins during background L0-to-L1 compaction and
  eager `ColumnAssetGC`.

### Immutable `ColumnSplit` (`T3CS`) Asset and `objstore.BuildSplitSetFromParquet` (#7062)

- `TreeDB/collections/column_split_tca_test.go`
  (`TestColumnSplit_AllSixTypesRoundTripAndBounds`,
  `TestColumnSplit_EmptySplitRoundTrip`,
  `TestColumnSplit_RepeatedFinishPreservesDictIDs`,
  `TestColumnSplit_AddRowFailureIsAtomic`,
  `TestColumnSplit_Int64ExtremeValuesAndBucketBaseSafety`,
  `TestColumnSplit_Int64SparseBucketSpanOmitsRLE`,
  `TestColumnSplit_RLEGroupByParityWithTextV3`,
  `TestColumnSplit_ZoneMapTighteningAndMonotonicSlices`,
  `TestColumnSplit_LazyProjectionByteCountingAndCoalescedPrefetch`,
  `TestColumnSplit_CorruptAndTruncatedFailClosed`,
  `TestColumnSplit_RawBlockCRC32CDetectsCorruption`,
  `TestColumnSplit_FooterCapsBlockCountAndRLERunCoverageFailClosed`,
  `TestColumnSplit_ConcurrentReadsRace`, and
  `BenchmarkColumnSplitAutoCodec`):
  verifies round-trip parity across all 6 typed-column encodings (`Int64`,
  `Uint8`, `DictString` 1/2/4-byte IDs, `String`, `Bytes`, `StringMap`) routed
  through shared `AutoCodec`, idempotent repeated `Finish`/`WriteTo` dictionary
  serialization, atomic `AddRow` failure rollback, `BaseBucket` overflow/
  negative-timestamp and dense-cap safety for bucketized `Int64` RLE runs,
  zero-`ReadAt` `TextV3Reader.GroupByCountRLE` / `GroupByCountRLEPair` parity,
  zero-`ReadAt` zone-map tightening and monotonic slice construction, 2-of-16
  lazy column projection byte-counting with single-read 64 KiB tail open and
  coalesced parallel block prefetch, automatic lower-hex nibble packing,
  zero-allocation cached point reads, per-block CRC32C verification on Raw and
  compressed blocks, bounded footer/block/count caps and RLE coverage
  fail-closed checks (`ErrColumnSplitCorrupt`), and `-race` concurrent reads.
- `TreeDB/objstore/parquet_split_builder_test.go`
  (`TestParquetSplitBuilder_EndToEndOTel16Col`,
  `TestParquetSplitBuilder_AutoInferredSchemaAndTimePruning`,
  `TestParquetSplitBuilder_ValidationErrors`,
  `TestParquetSplitBuilder_Int96RepresentabilityAndBounds`,
  `TestParquetSplitBuilder_UnsignedIntBounds`,
  `TestParquetSplitBuilder_StreamingWithinSplitClusteredSortColdBlockRowsAndCustomMeta`,
  `TestParquetSplitBuilder_RejectsBareRepeatedAndNestedMapValues`,
  `TestParquetSplitBuilder_EmptyPartitionAndUnsetTimestampPruning`,
  `TestHTTPBackendPut_Rejects202Accepted`,
  and `BenchmarkBuildSplitSetFromParquet`):
  verifies end-to-end parallel Parquet ingestion with `SkipPageIndex` /
  `SkipBloomFilters` and bounded open file descriptors, multi-key global
  `SortKeys` and bounded-RAM streaming per-split `WithinSplitSortKeys`
  (`BucketDiv` clustering), hot `cols.tcs` + cold `extra.tcs` (`ColdBlockRows`)
  + `text_v3.tca` generation, `CustomMeta` propagation, SHA-256 asset upload
  and atomic `splitset.json` publication, `OpenSplitSet`
  (`DisableDataCache=true`) with `PruneSplits` (including empty partition values
  and unset `TimestampColumn` retention), `TextV3` phrase/infix/RLE group-by
  queries, cold row materialization, auto-inferred schemas, bare-repeated and
  nested-map rejection, unsigned integer overflow checks (`UINT64` > `MaxInt64`),
  `INT96` nanosecond range representability checks, and `HTTPBackend.Put`
  rejection of non-durable HTTP 202 responses.

### Columnar Scan, Parallel Merge, Global Distinct, and Cold Wide-Table SQL Dispatch (#7114)

- `TreeDB/collections/column_projected_scan_opt_test.go`
  (`TestScanProjectedColumnsParallel_SortedInsertOnlyDocIDsAndMutationFailClosed`,
  `TestScanProjectedColumnsParallel_SelectiveDictionaryModesAndValuesByCode`):
  verifies sorted insert-only `IncludeDocIDs` row remapping via `LocatePrimaryID`,
  fail-closed rejection (`ErrColumnQueryPlanUnsupported`) once mutations are
  present, selective `DictionaryModes` (`ValuesByCode` for projected string
  columns plus `Forward` for string `ZonePredicates`), and non-nullable +
  nullable dictionary decoding with granule-level zone pruning.
- `TreeDB/collections/document_row_index_cache_test.go`
  (`TestColumnAssetRowIndexCacheBoundedExactKeyResidency`,
  `TestColumnAssetVerifiedChecksumCacheConcurrentReplacement`):
  verifies `65536`-slot bounded residency and `-race` concurrent read/write
  replacement under `sync.RWMutex`.
- `TreeDB/query/exec_columnar_opt_test.go`
  (`TestColumnarOptimizations_MaxScanMetaAggGlobalDistinctParallelMergeAndOmitRowID`):
  verifies metadata-direct global aggregates with large/small `MaxScanDocs`,
  the 64-shard pointer-free global `COUNT(DISTINCT int64)` fast path (non-null,
  nullable, empty table, `MaxScanDocs`, `MaxMemoryBytes`), parallel binary-tree
  `arenaGroupTable` merges with post-merge `commitMemory()` before
  `releaseMemory()`, pre-evaluation batch `MaxScanDocs` enforcement (preventing
  over-budget expression errors such as division/mod by zero), pair-hash
  `COUNT(DISTINCT)` `MaxScanDocs` enforcement, and `OmitRowID` vs
  `SkipOrderByDocIDTieBreak` tie-breaking parity.
- `TreeDB/sql/query_ready_dispatch_test.go`
  (`TestQueryReadySQLSkipsColdWideTableQRBG`):
  verifies that cold tables with `>= 12` declared columns skip on-the-fly QRBG
  builds in both `QueryContext` and `StreamSelectParams` (0 QRBG cache activity)
  while a 6-column table with 12 distinct name/path lookup aliases still uses
  the QueryReady cache.

### Typed-Column Int64 Stats v2, Global Sort-Merged Compaction, and Column Engine (#7115)

- `TreeDB/internal/typedcolumn/stats_test.go`
  (`TestColumnStatsInt128SumOverflowRoundTrip`):
  verifies `Int64StatsPayloadVersionV2 = 2` wire round-trip for overflowing
  64-bit integer sums (`HasSum128`, `Sum128Lo`, `Sum128Hi`), backwards
  compatibility with v1 payloads, preserved strict `int64` `SumValid`/`CanAnswer`
  contracts, and fail-closed block-to-part 128-bit sum consistency validation.
- `TreeDB/query/exec_columnar_meta_test.go`
  (`TestColumnarMetadataAggs_OverflowInt64AvgAndDateMinMax`,
  `TestColumnarExplainAndStats_PartsTotalAndPruned`):
  verifies metadata-only `AVG(UserID)` on overflowing 64-bit sums, dictionary-backed
  string `MIN`/`MAX` (`EventDate`, nullable `OptDate`), and populated
  `PartsTotal`/`PartsPruned`/`RowsExamined` counters.
- `TreeDB/collections/column_store_compaction_global_sort_test.go`
  (`TestColumnStoreCompactGlobalSortMerge_DisjointZoneMapsAndParity`,
  `TestColumnStoreCompactGlobalSortMerge_SkewedKeysBoundedMemoryBudget`,
  `TestCompactSortBucketIncrementalEstimatedBytes`):
  verifies 3-phase global sort-merged L0→L1 compaction (with and without
  primary-key index), execution of multi-pass capped fan-in intermediate run
  merges under a tight staging budget, parity of incremental vs recomputed
  bucket byte estimates, selective sort-key predicate pruning (`PartsPruned > 0`),
  and full row parity across clean reopen after `AdvanceColumnAssetDurableFallback`
  + `ColumnAssetGC`.
- `cmd/clickbench_treedb/main_test.go`
  (`TestClickBenchColumnEngineOmitPKCompact43QueriesAndParity`):
  verifies 43/43 ClickBench query execution and parity for `-engine column` with
  `-omit-pk-index` and `-compact`, including 105-column `Q23 SELECT *`.

### Parallel Insert-Only Compaction Window Builds (#7188)

- `ColumnStoreCompactOptions` defaults for insert-only merge waves
  (`MergeInsertOnlyParts=true`):
  - `MaxWindowWorkers` (`<= 0`): auto-derives concurrency from
    `runtime.GOMAXPROCS(0)`, capped by `len(waveCandidates)` and
    `max(1, floor(memBudget / maxWindowEstBytes))`.
  - `WindowMemoryBudgetBytes` (`<= 0`): auto-derives
    `min(host_ram / 4, GOMEMLIMIT / 3)` floored at `256 MiB` (fallback `4 GiB`
    when neither `/proc/meminfo` nor `GOMEMLIMIT` is available); explicit
    positive values bypass the `256 MiB` auto floor.
  - Per-wave prepared disk budget scales to
    `min(4 GiB, windowWorkers * 512 MiB)` (preserving `512 MiB` when
    `windowWorkers == 1`), and per-wave non-range primary row locator memory is
    bounded to `512 MiB` using pre-dispatch pessimistic reservations reconciled
    against actual prepared disk and fallback locator bytes.
- `TreeDB/collections/column_store_compaction_merge_test.go`
  (`TestDetectHostMemoryBytes`,
  `TestResolveInsertOnlyMergeWindowBudgetAndWorkers`,
  `TestColumnPrimaryRowLocatorRangeFromDeclaredRowsAndExpand`,
  `TestColumnStoreCompactInsertOnlyMerge_ParallelWindowsParity`,
  `TestColumnStoreCompactInsertOnlyMerge_ParallelCancelErrorAndBudget`,
  `BenchmarkColumnStoreCompactInsertOnlyMerge_SerialVsParallel`):
  verifies `/proc/meminfo` parsing, memory-budget/worker-cap resolution,
  direct CRLR detection and single-arena expansion parity, bit-exact logical
  asset/generation/CRLR/TCAM/query/reopen parity between `MaxWindowWorkers=1`
  and `MaxWindowWorkers=4` across `RangeLocators`, `OverlappingNonRangeLocators`,
  and `OmitPrimaryKeyIndex`, zero leaked stable pins on mid-wave context
  cancellation or injected worker prepare errors, deterministic multi-wave
  splitting under tight locator-fallback and prepared-disk budgets, and
  multi-core speedup on multi-window ZSTD compaction.

### Autonomous Typed-Storage Convergence Lifecycle (#7240)

- `TreeDB/collections/typed_column_auto_convergence_e2e_test.go`
  (`TestTypedColumnAutoConvergenceConfigNormalizationAndSchemaHash`,
  `TestTypedColumnAutoConvergenceDisabledByDefaultNeverStarts`,
  `TestTypedColumnAutoConvergenceEndToEndZeroManualIntervention`,
  `TestTypedColumnAutoConvergenceReopenResumesWithoutWrites`,
  `TestTypedColumnAutoConvergenceMultiHandleAndDropRenameRaceClean`,
  and `BenchmarkTypedColumnAutoConvergenceBlueskyShape`):
  verifies declarative `TypedStorageAutoCompactionConfig` normalization,
  deep-copy/equality, schema-hash stability for disabled/nil defaults,
  fail-closed rejection of negative tuning values, `DefaultAutoConvergenceTypedStorageConfig()`
  preset defaults (`TypedColumnTieredAutoCodec` + `AutoAggregateMetadata` +
  `AutoCompaction`), idempotent single-controller startup across `OpenCollection`,
  `InsertBatch`, `PreparedInsertBatch.CommitWithSealReceipt`, `Collection.IngestFiles`,
  and `InsertBatchColumnarBuffered`, read-only and WAL-replay exclusion,
  end-to-end zero-manual-intervention convergence (L0 `AutoCodecSpeed` -> L1
  per-column `AutoCodecBalanced` mixed `minlz`/`zstd`/`none` codecs, automatic
  `TCMR` rollup materialization with `SegmentFileCacheMisses == 1` on cold
  reopen queries, eager `.tca` superseded-segment reclamation with zero
  reclaimable waste, and zero post-convergence spinning), reopen-driven
  convergence without new writes, and `-race`-clean teardown across sibling
  handles, `DropCollection`, and `RenameCollection` on both `CollectionManager`
  and `NativeJSONManager`.

### Authenticated Standalone COW CompactStorage Settle & Held-Reader Retention (#7273)

- `TreeDB/compact_storage_cow_test.go`
  (`TestCompactStorageFullStandaloneCOWReclaimsLeafVlogAndSurvivesReopen`,
  `TestCompactStorageFullStandaloneCOWSettleAuthAndHeldReaderRetentionAndReopen`):
  verifies that `SettleCompactStorageAfterReadBasisRefreshForPrivateCOW` rejects
  `nil` and foreign `*transactionowner.Owner` handles with
  `ErrNativeSemanticUnsupported`, that authenticated `CompactStorage(Full)`
  post-refresh settle converges stale durable meta-slot `StableResourceSet` pins
  and reclaims dead `leaf_vlog` generations deterministically across both
  `command_wal_relaxed` and `no_wal_fast`, that resources needed by a held
  reader remain readable while obsolete slot pins are released, and that close
  plus reopen recovers all live documents and secondary indexes cleanly.
