package db

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/snissn/gomap/TreeDB/freelist"
	"github.com/snissn/gomap/TreeDB/internal/collectionwal"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/lockfile"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/template"
	"github.com/snissn/gomap/TreeDB/zipper"
)

func wrapReadOnlyValueLogRecoveryError(err error) error {
	if errors.Is(err, rootpublication.ErrRecoveryRequired) {
		return errors.Join(err, ErrRecoveryRequired)
	}
	return err
}

func openReadOnly(opts Options) (result *DB, retErr error) {
	if _, err := validateFreelistTopologyGateV2(opts.Dir); err != nil {
		return nil, err
	}
	if err := applyReadOnlyDefaults(&opts); err != nil {
		return nil, err
	}
	requiresDependencyDirectory, err := requiredFormatFeatureEnabled(opts.Dir, RequiredFeatureDependencyDirectoryV2)
	if err != nil {
		return nil, err
	}
	systemPagerLeaves, err := requiredFormatFeatureEnabled(opts.Dir, RequiredFeatureSystemPagerLeaves)
	if err != nil {
		return nil, err
	}
	NormalizeFlushAdmissionOptions(&opts)
	if err := ensureNoLegacyMixedWALValueSegments(opts.Dir); err != nil {
		return nil, err
	}
	var lock *lockfile.Lock
	lockPath := filepath.Join(opts.Dir, "LOCK")
	if l, err := lockfile.AcquireShared(lockPath); err == nil {
		lock = l
	} else if !(errors.Is(err, os.ErrNotExist) || errors.Is(err, lockfile.ErrUnsupported)) {
		return nil, err
	}
	if err := collectionwal.RequireCleanForReadOnlyOpen(opts.Dir); err != nil {
		_ = lock.Close()
		return nil, err
	}

	valueLogIdentityPins := rootpublication.NewIdentityPinRegistry()
	registryTransferred := false
	defer func() {
		if !registryTransferred {
			valueLogIdentityPins.Close()
		}
	}()
	if handled, err := recoverPrimaryJointSwapWithRegistryV6(opts.Dir, true, valueLogIdentityPins, lock); handled || err != nil {
		if !recoveryCleanupOwnsLockV6(err, lock) {
			err = errors.Join(err, lock.Close())
		}
		return nil, errors.Join(err, ErrRecoveryRequired)
	}
	idxPath := filepath.Join(opts.Dir, indexFileName)
	if _, err := os.Stat(idxPath); err != nil {
		_ = lock.Close()
		return nil, err
	}

	db := &DB{dir: opts.Dir, readOnly: true, valueLogIdentityPins: valueLogIdentityPins, ownedFinishGuardV6: &OwnedCallbackCloseGuard{}}
	gen, err := newStartupIndexGeneration(db, lock)
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	defer func() {
		if result != nil && retErr == nil {
			gen.finishStartupSuccess()
		} else {
			metadata, charge, err := gen.finishStartupFailure(retErr, true)
			gen = nil
			retErr = err
			if metadata != nil && charge != 0 {
				metadata.RemovePending(charge)
			}
		}
	}()
	p, err := pager.OpenReadOnlyWithOptions(idxPath, opts.ChunkSize, pager.OpenOptions{
		MmapPopulate:   opts.PagerMmapPopulate,
		PrefetchOnRead: opts.PagerPrefetchOnRead,
	})
	if err != nil {
		return nil, err
	}
	gen.pager = p
	p.SetVerifyOnRead(opts.VerifyOnRead)

	var frameCipher *crypto.FrameCipher
	if opts.EncryptionKeyRing != nil {
		var fcErr error
		frameCipher, fcErr = crypto.NewFrameCipher(opts.EncryptionKeyRing)
		if fcErr != nil {
			return nil, fcErr
		}
	}

	layout := resolveStorageLayout(opts.Dir)
	vm, err := valuelog.NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry(layout.valueVLogDir, valueLogIdentityPins)
	if err != nil {
		return nil, wrapReadOnlyValueLogRecoveryError(err)
	}
	dirCipherRegistered := false
	if frameCipher != nil {
		vm.SetCipher(frameCipher)
		crypto.RegisterDirCipher(opts.Dir, frameCipher)
		dirCipherRegistered = true
	}
	dirCipherTransferred := false
	defer func() {
		if dirCipherRegistered && !dirCipherTransferred {
			crypto.UnregisterDirCipher(opts.Dir)
		}
	}()
	gen.startupManager, db.valueLogManager = vm, vm
	if err := vm.AddScanDirForBoundedRecovery(layout.leafVLogDir); err != nil {
		return nil, wrapReadOnlyValueLogRecoveryError(err)
	}
	vm.SetDisableReadChecksum(opts.ValueLog.ReadIntegrity == IntegritySkipChecksums)
	vm.SetCurrentWritableMmapEnabled(opts.ValueLog.CurrentWritableMmap)
	applyValueLogGroupedFrameCacheOptions(vm, opts.ValueLog)
	vm.SetMultiCurrentWritableLane(valuelog.ReservedLeafLogLaneID, opts.IndexOuterLeavesInValueLog)
	dictLookup := opts.ValueLog.DictLookup
	if dictLookup == nil {
		dictLookup = db.LookupSystemDictBytes
	}
	vm.SetDictLookup(dictLookup)
	vm.SetTemplateLookup(opts.ValueLog.TemplateLookup, opts.ValueLog.TemplateDecodeOptions)
	if err := registerRemoteValueLogSegments(vm, opts.Dir, opts.ValueLog.RemoteSegments); err != nil {
		return nil, err
	}
	remoteColAssets, remoteColUnregs, err := registerRemoteColumnAssets(opts.Dir, opts.RemoteColumnAssets)
	if err != nil {
		return nil, err
	}
	remoteColTransferred := false
	defer func() {
		if !remoteColTransferred {
			for _, unreg := range remoteColUnregs {
				if unreg != nil {
					_ = unreg()
				}
			}
		}
	}()

	alloc := freelist.New(p, 0)
	alloc.SetPreferAppend(opts.PreferAppendAlloc)
	alloc.SetFreelistRegion(opts.FreelistRegionPages, opts.FreelistRegionRadius)

	z := zipper.New(p, alloc)
	gen.allocator, gen.zipper = alloc, z

	adaptiveCtrl, inlineThreshold := resolveInlineThresholdAndAdaptive(opts)
	*db = DB{
		dependencyDirectoryRequiredFeature: requiresDependencyDirectory,

		readOnly:                       true,
		resolvedProfile:                opts.ResolvedProfile,
		deprecatedProfileAlias:         opts.DeprecatedProfileAlias,
		durability:                     opts.Durability,
		valueLogManager:                vm,
		frameCipher:                    frameCipher,
		valueLogIdentityPins:           valueLogIdentityPins,
		lock:                           lock,
		adaptive:                       adaptiveCtrl,
		flushAdmission:                 FlushAdmissionDecisionForOptions(opts),
		keepRecent:                     opts.KeepRecent,
		valueLogCompression:            opts.ValueLog.Compression,
		valueLogAutoPolicy:             opts.ValueLog.AutoPolicy,
		valueLogBlockCodec:             opts.ValueLog.BlockCodec,
		valueLogDictLookup:             dictLookup,
		valueLogDictCurrentForClass:    opts.ValueLog.DictCurrentForClass,
		valueLogDictLeafPayloadMode:    opts.ValueLog.DictLeafPayloadMode,
		valueLogDictPut:                opts.ValueLog.DictPut,
		valueLogDictSetCurrentForClass: opts.ValueLog.DictSetCurrentForClass,
		valueLogDictSetLeafPayloadMode: opts.ValueLog.DictSetLeafPayloadMode,
		valueLogDictPublishRewriteLeaf: opts.ValueLog.DictPublishRewriteLeaf,
		valueLogDomainThresholds:       NormalizeValueLogDomainThresholds(opts.ValueLog.DomainInlineThresholds),
		leafPrefixCompression:          opts.LeafPrefixCompression,
		indexColumnarLeaves:            opts.IndexColumnarLeaves,
		indexPackedValuePtr:            opts.IndexPackedValuePtr,
		indexInternalBaseDelta:         opts.IndexInternalBaseDelta,
		indexInternalPrefixCompression: opts.IndexInternalPrefixCompression,
		indexInternalCompactChildRefs:  opts.IndexInternalCompactChildRefs,
		indexShortestSeparators:        opts.IndexShortestSeparators,
		indexOuterLeavesInValueLog:     opts.IndexOuterLeavesInValueLog,
		indexSystemLeavesInPager:       systemPagerLeaves,
		indexAdaptiveLeafEncoding:      opts.IndexAdaptiveLeafEncoding,
		leafFillTargetPPM:              opts.LeafFillTargetPPM,
		internalFillTargetPPM:          opts.InternalFillTargetPPM,
		piggybackCompaction:            !opts.DisablePiggybackCompaction,
		maintenanceOpsPerCoalesce:      opts.MaintenanceOpsPerCoalesce,
		dir:                            opts.Dir,
		columnAssetRootDir:             layout.columnAssetDir,
		remoteColumnAssets:             remoteColAssets,
		remoteColumnUnregisters:        remoteColUnregs,
		chunkSize:                      opts.ChunkSize,
		walMaxSegmentBytes:             opts.WALMaxSegmentBytes,
		commandWALSegmentTargetBytes:   opts.CommandWALSegmentTargetBytes,
		commandWAL:                     opts.CommandWAL,
		commandWALStatsScan:            opts.CommandWALStatsScan,
		preferAppendAlloc:              opts.PreferAppendAlloc,
		freelistRegionPages:            opts.FreelistRegionPages,
		freelistRegionRadius:           opts.FreelistRegionRadius,
		policy: WritePolicy{
			InlineThreshold: inlineThreshold,
			FlushThreshold:  opts.FlushThreshold,
		},

		idxAll:      map[uint64]*indexGen{gen.id: gen},
		idxNext:     gen.id + 1,
		snapPool:    NewSnapshotPool(),
		notifyError: opts.NotifyError,
	}
	registryTransferred = true
	db.initializeLeafGenerationManifestStore(layout.leafVLogDir, valueLogIdentityPins)
	db.idx.Store(gen)
	gen.startupConstructed = true
	dirCipherTransferred = true

	gen.zipper.SetFillTargets(opts.LeafFillTargetPPM, opts.InternalFillTargetPPM)
	gen.zipper.SetPiggybackCompaction(!opts.DisablePiggybackCompaction)
	gen.zipper.SetOuterLeavesInValueLog(opts.IndexOuterLeavesInValueLog)
	db.leafPageReadCache = newLeafPageReadCache(configuredLeafPageReadCacheEntries(opts.LeafPageReadCacheEntries))
	gen.zipper.SetLeafPageReader(db.leafPageReader(vm))
	gen.zipper.SetMaintenanceOpsPerCoalesce(opts.MaintenanceOpsPerCoalesce)

	if err := db.attachPrimaryArenaV5(gen, opts); err != nil {
		return nil, err
	}
	if err := db.recover(); err != nil {
		return nil, err
	}
	db.defaultTemplateDecodeOpts = normalizeTemplateDecodeOptions(opts.ValueLog)
	if opts.ValueLog.TemplateLookup == nil && (opts.ValueLog.TemplateMode != template.TemplateOff || db.hasSystemTemplateDefs(p, vm)) {
		vm.SetTemplateLookup(db.LookupSystemTemplateDef, db.defaultTemplateDecodeOpts)
	}
	db.seedEntryRevisionFloor()
	if err := requireNoUnappliedCommandWALFrames(opts.Dir, db.meta.AppliedCommandLSN, opts.WALMaxSegmentBytes, db.frameCipher); err != nil {
		return nil, err
	}
	if err := requireNoLegacyCachedRedoJournalReplay(opts.Dir, db, opts.WALMaxSegmentBytes); err != nil {
		return nil, err
	}
	if db.commandWAL {
		db.cacheCommandWALRequiredFeatureStats()
	}
	if opts.IndexOuterLeavesInValueLog {
		manifest, selectedExact, err := db.loadSelectedDurableLeafGenerationManifest()
		if err == nil && !selectedExact {
			manifest, err = loadOrCreateLeafGenerationManifestWithStoreAndRemote(layout.leafVLogDir, db.meta.CommitSeq, true, db.leafGenerationManifestStore, db.valueLogManager)
		}
		if err != nil {
			return nil, err
		}
		db.leafGenerationManifest = manifest
	}

	initialState := &DBState{
		primaryRoot:                db.primaryCurrentRootV5(),
		CommitSeq:                  db.meta.CommitSeq,
		RootPageID:                 db.meta.UserRootPageID,
		SystemRootPageID:           db.meta.SystemRootPageID,
		AppliedCommandLSN:          db.meta.AppliedCommandLSN,
		MaxEntryRevision:           page.EntryRevision(db.meta.MaxEntryRevision),
		ValueLogSet:                vm.CurrentSetNoRefresh(),
		LeafGenerations:            db.currentLeafGenerationView(),
		LeafGenerationStateVersion: db.leafGenerationStateVersion,
	}
	db.state.Store(initialState)
	db.publishSnapshotView(gen, initialState, vm, nil)

	// No WAL replay, no background workers in read-only mode.
	db.bootstrapNegativeFilter(opts.NegativeLookupFilterBytes)
	remoteColTransferred = true
	dirCipherTransferred = true
	return db, nil
}

func registerRemoteColumnAssets(dbDir string, assets []RemoteColumnAsset) (map[string]remoteColumnAssetEntry, []func() error, error) {
	if len(assets) == 0 {
		return nil, nil, nil
	}
	entries := make(map[string]remoteColumnAssetEntry, len(assets))
	unregs := make([]func() error, 0, len(assets))
	cleanup := func() {
		for _, unreg := range unregs {
			if unreg != nil {
				_ = unreg()
			}
		}
	}
	for _, asset := range assets {
		if asset.Reader == nil {
			cleanup()
			return nil, nil, fmt.Errorf("treedb: remote column asset %q has nil Reader", asset.Path)
		}
		if asset.Size < 0 {
			cleanup()
			return nil, nil, fmt.Errorf("treedb: remote column asset %q has negative size %d", asset.Path, asset.Size)
		}
		cleanRel := filepath.ToSlash(filepath.Clean(strings.TrimSpace(asset.Path)))
		if cleanRel == "" || cleanRel == "." || strings.HasPrefix(cleanRel, "/") || strings.HasPrefix(cleanRel, "../") || strings.Contains(cleanRel, "/../") || !strings.HasPrefix(cleanRel, columnAssetDirName+"/") {
			cleanup()
			return nil, nil, fmt.Errorf("treedb: invalid remote column asset path %q (must be relative under %s/)", asset.Path, columnAssetDirName)
		}
		if _, dup := entries[cleanRel]; dup {
			cleanup()
			return nil, nil, fmt.Errorf("treedb: duplicate remote column asset path %q", cleanRel)
		}
		absPath := filepath.Clean(filepath.Join(dbDir, filepath.FromSlash(cleanRel)))
		unreg := remotecolumn.Register(absPath, asset.Size, asset.Reader, asset.Closer)
		unregs = append(unregs, unreg)
		entries[cleanRel] = remoteColumnAssetEntry{
			reader: asset.Reader,
			size:   asset.Size,
		}
	}
	return entries, unregs, nil
}

func registerRemoteValueLogSegments(vm *valuelog.Manager, dbDir string, segs []RemoteValueLogSegment) error {
	for _, seg := range segs {
		fileID := seg.FileID
		if fileID == 0 {
			parsed, ok := valuelog.ParseSegmentFileID(seg.Path)
			if !ok {
				return fmt.Errorf("treedb: invalid remote value-log segment path %q", seg.Path)
			}
			fileID = parsed
		}
		if seg.Reader == nil {
			return fmt.Errorf("treedb: remote value-log segment %d (%q) has nil Reader", fileID, seg.Path)
		}
		if seg.Size < 0 {
			return fmt.Errorf("treedb: remote value-log segment %d (%q) has negative size %d", fileID, seg.Path, seg.Size)
		}
		lane, _ := valuelog.DecodeFileID(fileID)
		baseDir := ValueLogDirPath(dbDir)
		if lane == valuelog.ReservedLeafLogLaneID {
			baseDir = LeafLogDirPath(dbDir)
		}
		canonicalPath := valuelog.SegmentPath(baseDir, fileID)
		if seg.Path != "" {
			cleanRel := filepath.ToSlash(filepath.Clean(seg.Path))
			expectedRel, err := durableDiagnosticPathV1(dbDir, canonicalPath)
			if err != nil {
				return err
			}
			if cleanRel != expectedRel && filepath.Base(cleanRel) != filepath.Base(canonicalPath) {
				return fmt.Errorf("treedb: remote value-log segment %d path %q does not match canonical %q", fileID, seg.Path, expectedRel)
			}
		}
		if err := vm.RegisterRemoteReadOnlySegment(fileID, canonicalPath, seg.Size, seg.Reader, seg.Closer); err != nil {
			return err
		}
	}
	return nil
}

func validateHybridRemoteSegmentSeqHeadroom(vm *valuelog.Manager) error {
	if vm == nil {
		return nil
	}
	for lane, maxSeq := range vm.RemoteMaxSeqByLane() {
		if maxSeq == ^uint32(0) {
			return fmt.Errorf("treedb: hybrid remote segment lane %d seq %d has no local headroom: %w", lane, maxSeq, valuelog.ErrSegmentIDRange)
		}
		if _, err := valuelog.EncodeFileID(lane, maxSeq+1); err != nil {
			return fmt.Errorf("treedb: hybrid remote segment lane %d seq %d has no local headroom: %w", lane, maxSeq, err)
		}
	}
	return nil
}

func openReadOnlyNoLock(opts Options) (*DB, error) {
	return openReadOnlyNoLockWithRegistryV6(opts, nil, nil)
}
func openReadOnlyNoLockWithRegistryV6(opts Options, valueLogIdentityPins *rootpublication.IdentityPinRegistry, lock *lockfile.Lock) (result *DB, retErr error) {
	if _, err := validateFreelistTopologyGateV2(opts.Dir); err != nil {
		return nil, err
	}
	if valueLogIdentityPins == nil {
		valueLogIdentityPins = rootpublication.NewIdentityPinRegistry()
	}
	registryTransferred := false
	defer func() {
		if !registryTransferred {
			valueLogIdentityPins.Close()
		}
	}()

	if err := applyReadOnlyDefaults(&opts); err != nil {
		return nil, err
	}
	requiresDependencyDirectory, err := requiredFormatFeatureEnabled(opts.Dir, RequiredFeatureDependencyDirectoryV2)
	if err != nil {
		return nil, err
	}
	systemPagerLeaves, err := requiredFormatFeatureEnabled(opts.Dir, RequiredFeatureSystemPagerLeaves)
	if err != nil {
		return nil, err
	}
	NormalizeFlushAdmissionOptions(&opts)
	if err := ensureNoLegacyMixedWALValueSegments(opts.Dir); err != nil {
		return nil, err
	}
	if err := collectionwal.RequireCleanForReadOnlyOpen(opts.Dir); err != nil {
		return nil, err
	}
	if handled, err := recoverPrimaryJointSwapWithRegistryV6(opts.Dir, true, valueLogIdentityPins, lock); handled || err != nil {
		return nil, errors.Join(err, ErrRecoveryRequired)
	}
	idxPath := filepath.Join(opts.Dir, indexFileName)
	if _, err := os.Stat(idxPath); err != nil {
		return nil, err
	}

	db := &DB{dir: opts.Dir, readOnly: true, valueLogIdentityPins: valueLogIdentityPins, ownedFinishGuardV6: &OwnedCallbackCloseGuard{}}
	gen, err := newStartupIndexGeneration(db, lock)
	if err != nil {
		return nil, err
	}
	defer func() {
		if result != nil && retErr == nil {
			gen.finishStartupSuccess()
		} else {
			metadata, charge, err := gen.finishStartupFailure(retErr, false)
			gen = nil
			retErr = err
			if metadata != nil && charge != 0 {
				metadata.RemovePending(charge)
			}
		}
	}()
	p, err := pager.OpenReadOnlyWithOptions(idxPath, opts.ChunkSize, pager.OpenOptions{
		MmapPopulate:   opts.PagerMmapPopulate,
		PrefetchOnRead: opts.PagerPrefetchOnRead,
	})
	if err != nil {
		return nil, err
	}
	gen.pager = p
	p.SetVerifyOnRead(opts.VerifyOnRead)

	var frameCipher *crypto.FrameCipher
	if opts.EncryptionKeyRing != nil {
		var fcErr error
		frameCipher, fcErr = crypto.NewFrameCipher(opts.EncryptionKeyRing)
		if fcErr != nil {
			return nil, fcErr
		}
	}

	layout := resolveStorageLayout(opts.Dir)
	vm, err := valuelog.NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry(layout.valueVLogDir, valueLogIdentityPins)
	if err != nil {
		return nil, wrapReadOnlyValueLogRecoveryError(err)
	}
	dirCipherRegistered := false
	if frameCipher != nil {
		vm.SetCipher(frameCipher)
		crypto.RegisterDirCipher(opts.Dir, frameCipher)
		dirCipherRegistered = true
	}
	dirCipherTransferred := false
	defer func() {
		if dirCipherRegistered && !dirCipherTransferred {
			crypto.UnregisterDirCipher(opts.Dir)
		}
	}()
	gen.startupManager, db.valueLogManager = vm, vm
	if err := vm.AddScanDirForBoundedRecovery(layout.leafVLogDir); err != nil {
		return nil, wrapReadOnlyValueLogRecoveryError(err)
	}
	vm.SetDisableReadChecksum(opts.ValueLog.ReadIntegrity == IntegritySkipChecksums)
	vm.SetCurrentWritableMmapEnabled(opts.ValueLog.CurrentWritableMmap)
	applyValueLogGroupedFrameCacheOptions(vm, opts.ValueLog)
	vm.SetMultiCurrentWritableLane(valuelog.ReservedLeafLogLaneID, opts.IndexOuterLeavesInValueLog)
	dictLookup := opts.ValueLog.DictLookup
	if dictLookup == nil {
		dictLookup = db.LookupSystemDictBytes
	}
	vm.SetDictLookup(dictLookup)
	vm.SetTemplateLookup(opts.ValueLog.TemplateLookup, opts.ValueLog.TemplateDecodeOptions)
	if err := registerRemoteValueLogSegments(vm, opts.Dir, opts.ValueLog.RemoteSegments); err != nil {
		return nil, err
	}
	remoteColAssets, remoteColUnregs, err := registerRemoteColumnAssets(opts.Dir, opts.RemoteColumnAssets)
	if err != nil {
		return nil, err
	}
	remoteColTransferred := false
	defer func() {
		if !remoteColTransferred {
			for _, unreg := range remoteColUnregs {
				if unreg != nil {
					_ = unreg()
				}
			}
		}
	}()

	alloc := freelist.New(p, 0)
	alloc.SetPreferAppend(opts.PreferAppendAlloc)
	alloc.SetFreelistRegion(opts.FreelistRegionPages, opts.FreelistRegionRadius)

	z := zipper.New(p, alloc)
	gen.allocator, gen.zipper = alloc, z

	adaptiveCtrl, inlineThreshold := resolveInlineThresholdAndAdaptive(opts)
	*db = DB{
		dependencyDirectoryRequiredFeature: requiresDependencyDirectory,

		readOnly:                       true,
		resolvedProfile:                opts.ResolvedProfile,
		deprecatedProfileAlias:         opts.DeprecatedProfileAlias,
		durability:                     opts.Durability,
		valueLogManager:                vm,
		frameCipher:                    frameCipher,
		valueLogIdentityPins:           valueLogIdentityPins,
		adaptive:                       adaptiveCtrl,
		flushAdmission:                 FlushAdmissionDecisionForOptions(opts),
		keepRecent:                     opts.KeepRecent,
		valueLogCompression:            opts.ValueLog.Compression,
		valueLogAutoPolicy:             opts.ValueLog.AutoPolicy,
		valueLogBlockCodec:             opts.ValueLog.BlockCodec,
		valueLogDictLookup:             dictLookup,
		valueLogDictCurrentForClass:    opts.ValueLog.DictCurrentForClass,
		valueLogDictLeafPayloadMode:    opts.ValueLog.DictLeafPayloadMode,
		valueLogDictPut:                opts.ValueLog.DictPut,
		valueLogDictSetCurrentForClass: opts.ValueLog.DictSetCurrentForClass,
		valueLogDictSetLeafPayloadMode: opts.ValueLog.DictSetLeafPayloadMode,
		valueLogDictPublishRewriteLeaf: opts.ValueLog.DictPublishRewriteLeaf,
		valueLogDomainThresholds:       NormalizeValueLogDomainThresholds(opts.ValueLog.DomainInlineThresholds),
		leafPrefixCompression:          opts.LeafPrefixCompression,
		indexColumnarLeaves:            opts.IndexColumnarLeaves,
		indexPackedValuePtr:            opts.IndexPackedValuePtr,
		indexInternalBaseDelta:         opts.IndexInternalBaseDelta,
		indexInternalPrefixCompression: opts.IndexInternalPrefixCompression,
		indexInternalCompactChildRefs:  opts.IndexInternalCompactChildRefs,
		indexShortestSeparators:        opts.IndexShortestSeparators,
		indexOuterLeavesInValueLog:     opts.IndexOuterLeavesInValueLog,
		indexSystemLeavesInPager:       systemPagerLeaves,
		indexAdaptiveLeafEncoding:      opts.IndexAdaptiveLeafEncoding,
		leafFillTargetPPM:              opts.LeafFillTargetPPM,
		internalFillTargetPPM:          opts.InternalFillTargetPPM,
		piggybackCompaction:            !opts.DisablePiggybackCompaction,
		maintenanceOpsPerCoalesce:      opts.MaintenanceOpsPerCoalesce,
		dir:                            opts.Dir,
		columnAssetRootDir:             layout.columnAssetDir,
		remoteColumnAssets:             remoteColAssets,
		remoteColumnUnregisters:        remoteColUnregs,
		chunkSize:                      opts.ChunkSize,
		walMaxSegmentBytes:             opts.WALMaxSegmentBytes,
		commandWALSegmentTargetBytes:   opts.CommandWALSegmentTargetBytes,
		commandWAL:                     opts.CommandWAL,
		commandWALStatsScan:            opts.CommandWALStatsScan,
		preferAppendAlloc:              opts.PreferAppendAlloc,
		freelistRegionPages:            opts.FreelistRegionPages,
		freelistRegionRadius:           opts.FreelistRegionRadius,
		policy: WritePolicy{
			InlineThreshold: inlineThreshold,
			FlushThreshold:  opts.FlushThreshold,
		},

		idxAll:      map[uint64]*indexGen{gen.id: gen},
		idxNext:     gen.id + 1,
		snapPool:    NewSnapshotPool(),
		notifyError: opts.NotifyError,
	}
	registryTransferred = true
	db.initializeLeafGenerationManifestStore(layout.leafVLogDir, valueLogIdentityPins)
	db.idx.Store(gen)
	gen.startupConstructed = true
	dirCipherTransferred = true

	gen.zipper.SetFillTargets(opts.LeafFillTargetPPM, opts.InternalFillTargetPPM)
	gen.zipper.SetPiggybackCompaction(!opts.DisablePiggybackCompaction)
	gen.zipper.SetOuterLeavesInValueLog(opts.IndexOuterLeavesInValueLog)
	db.leafPageReadCache = newLeafPageReadCache(configuredLeafPageReadCacheEntries(opts.LeafPageReadCacheEntries))
	gen.zipper.SetLeafPageReader(db.leafPageReader(vm))
	gen.zipper.SetMaintenanceOpsPerCoalesce(opts.MaintenanceOpsPerCoalesce)

	if err := db.attachPrimaryArenaV5(gen, opts); err != nil {
		return nil, err
	}
	if err := db.recover(); err != nil {
		return nil, err
	}
	db.defaultTemplateDecodeOpts = normalizeTemplateDecodeOptions(opts.ValueLog)
	if opts.ValueLog.TemplateLookup == nil && (opts.ValueLog.TemplateMode != template.TemplateOff || db.hasSystemTemplateDefs(p, vm)) {
		vm.SetTemplateLookup(db.LookupSystemTemplateDef, db.defaultTemplateDecodeOpts)
	}
	db.seedEntryRevisionFloor()
	if err := requireNoUnappliedCommandWALFrames(opts.Dir, db.meta.AppliedCommandLSN, opts.WALMaxSegmentBytes, db.frameCipher); err != nil {
		return nil, err
	}
	if err := requireNoLegacyCachedRedoJournalReplay(opts.Dir, db, opts.WALMaxSegmentBytes); err != nil {
		return nil, err
	}
	if db.commandWAL {
		db.cacheCommandWALRequiredFeatureStats()
	}
	if opts.IndexOuterLeavesInValueLog {
		manifest, selectedExact, err := db.loadSelectedDurableLeafGenerationManifest()
		if err == nil && !selectedExact {
			manifest, err = loadOrCreateLeafGenerationManifestWithStoreAndRemote(layout.leafVLogDir, db.meta.CommitSeq, true, db.leafGenerationManifestStore, db.valueLogManager)
		}
		if err != nil {
			return nil, err
		}
		db.leafGenerationManifest = manifest
	}

	initialState := &DBState{
		primaryRoot:                db.primaryCurrentRootV5(),
		CommitSeq:                  db.meta.CommitSeq,
		RootPageID:                 db.meta.UserRootPageID,
		SystemRootPageID:           db.meta.SystemRootPageID,
		AppliedCommandLSN:          db.meta.AppliedCommandLSN,
		MaxEntryRevision:           page.EntryRevision(db.meta.MaxEntryRevision),
		ValueLogSet:                vm.CurrentSetNoRefresh(),
		LeafGenerations:            db.currentLeafGenerationView(),
		LeafGenerationStateVersion: db.leafGenerationStateVersion,
	}
	db.state.Store(initialState)
	db.publishSnapshotView(gen, initialState, vm, nil)

	db.bootstrapNegativeFilter(opts.NegativeLookupFilterBytes)
	remoteColTransferred = true
	dirCipherTransferred = true
	return db, nil
}

func applyReadOnlyDefaults(opts *Options) error {
	if _, err := resolveLeafPageReadCacheEntries(opts.LeafPageReadCacheEntries); err != nil {
		return err
	}
	if opts.ChunkSize == 0 {
		// Open() applies the same default before dispatching to read-only mode.
		// openReadOnlyNoLock callers bypass that path, but the pager cannot map an
		// existing non-empty index with a zero chunk size.
		opts.ChunkSize = defaultChunkSize
	}
	return nil
}
