package db

import (
	"context"
	"math"
	"sync"
)

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

// StorageMaintenanceHook is an optional higher-layer callback invoked by
// TreeDB's background storage auto-maintainer to perform debt-gated compaction
// (for example, CollectionManager folding root overlays, compacting fragmented
// typed-storage parts, and reclaiming superseded .tca segments).
type StorageMaintenanceHook func(ctx context.Context) (compacted bool, err error)

type storageMaintenanceHookEntry struct {
	id   uint64
	name string
	fn   StorageMaintenanceHook
}

// CollectionMaintenancePlan summarizes higher-layer (e.g., CollectionManager)
// storage maintenance debt independently of core TreeDB storage compaction.
type CollectionMaintenancePlan struct {
	HasPendingOverlays     bool
	StructuralDebt         bool
	HasHiddenPinnedDebt    bool
	ReclaimableBytes       int64
	ColumnAssetsTotalBytes int64
}

// StorageMaintenanceCoordinatorHook is a 2-phase higher-layer maintenance hook
// coordinated by the outer TreeDB background storage maintenance controller.
// Unlike legacy StorageMaintenanceHook, coordinator hooks ONLY plan and execute
// higher-layer work (root overlay folding, typed-storage .tca compaction/GC);
// the outer controller remains the single executor of (*treedb.DB).CompactStorage.
type StorageMaintenanceCoordinatorHook struct {
	HasDirtyState             func() bool
	PlanCollectionMaintenance func(ctx context.Context) (CollectionMaintenancePlan, error)
	RunCollectionMaintenance  func(ctx context.Context) (didWork bool, err error)
}

type storageMaintenanceCoordHookEntry struct {
	id   uint64
	name string
	hook StorageMaintenanceCoordinatorHook
}

// PublishedWriteBytes returns the cumulative published backend write bytes
// observed across commits since DB open.
func (db *DB) PublishedWriteBytes() uint64 {
	if db == nil {
		return 0
	}
	return db.publishedWriteBytes.Load()
}

// SetWriteVolumeObserver registers (or clears, when fn == nil) a lightweight
// observer notified after successful backend commit publications.
func (db *DB) SetWriteVolumeObserver(fn func(deltaBytes int64)) {
	if db == nil {
		return
	}
	if fn == nil {
		db.writeVolumeObserver.Store(nil)
		return
	}
	db.writeVolumeObserver.Store(&fn)
}

func (db *DB) observePublishedWriteBytes(delta int64) {
	if db == nil || delta <= 0 {
		return
	}
	db.publishedWriteBytes.Add(uint64(delta))
	if fnPtr := db.writeVolumeObserver.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(delta)
	}
}

// HasLegacyStorageMaintenanceHooks reports whether any legacy opaque
// StorageMaintenanceHook is currently registered.
func (db *DB) HasLegacyStorageMaintenanceHooks() bool {
	if db == nil {
		return false
	}
	db.storageMaintenanceHooksMu.Lock()
	has := len(db.storageMaintenanceHooks) > 0
	db.storageMaintenanceHooksMu.Unlock()
	return has
}

// StorageMaintenanceCoordinatorEpoch returns a monotonic epoch incremented
// whenever a coordinator hook is registered or unregistered, allowing outer
// controllers to invalidate clean latches on late hook registration.
func (db *DB) StorageMaintenanceCoordinatorEpoch() uint64 {
	if db == nil {
		return 0
	}
	return db.storageMaintenanceCoordEpoch.Load()
}

// RegisterStorageMaintenanceCoordinatorHook registers a 2-phase higher-layer
// maintenance coordinator hook on the backend DB. The returned function
// unregisters the hook idempotently.
func (db *DB) RegisterStorageMaintenanceCoordinatorHook(name string, hook StorageMaintenanceCoordinatorHook) func() {
	if db == nil || db.readOnly {
		return func() {}
	}
	if hook.HasDirtyState == nil && hook.PlanCollectionMaintenance == nil && hook.RunCollectionMaintenance == nil {
		return func() {}
	}
	db.storageMaintenanceHooksMu.Lock()
	if db.closing.Load() {
		db.storageMaintenanceHooksMu.Unlock()
		return func() {}
	}
	db.nextStorageMaintenanceHookID++
	id := db.nextStorageMaintenanceHookID
	db.storageMaintenanceCoordHooks = append(db.storageMaintenanceCoordHooks, storageMaintenanceCoordHookEntry{
		id:   id,
		name: name,
		hook: hook,
	})
	db.storageMaintenanceCoordEpoch.Add(1)
	db.storageMaintenanceHooksMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			db.storageMaintenanceHooksMu.Lock()
			removed := false
			for i := range db.storageMaintenanceCoordHooks {
				if db.storageMaintenanceCoordHooks[i].id == id {
					db.storageMaintenanceCoordHooks = append(
						db.storageMaintenanceCoordHooks[:i],
						db.storageMaintenanceCoordHooks[i+1:]...,
					)
					removed = true
					break
				}
			}
			if removed {
				db.storageMaintenanceCoordEpoch.Add(1)
			}
			db.storageMaintenanceHooksMu.Unlock()
		})
	}
}

// HasDirtyStorageMaintenanceCoordinatorHooks performs a fast 0-I/O check across
// all registered coordinator hooks for dirty higher-layer state.
func (db *DB) HasDirtyStorageMaintenanceCoordinatorHooks() bool {
	if db == nil || db.readOnly || db.closing.Load() {
		return false
	}
	db.storageMaintenanceHooksMu.Lock()
	if len(db.storageMaintenanceCoordHooks) == 0 {
		db.storageMaintenanceHooksMu.Unlock()
		return false
	}
	hooks := append([]storageMaintenanceCoordHookEntry(nil), db.storageMaintenanceCoordHooks...)
	db.storageMaintenanceHooksMu.Unlock()

	for _, h := range hooks {
		if h.hook.HasDirtyState != nil && h.hook.HasDirtyState() {
			return true
		}
	}
	return false
}

// PlanStorageMaintenanceCoordinatorHooks aggregates collection-layer debt plans
// from all registered coordinator hooks without mutating storage.
func (db *DB) PlanStorageMaintenanceCoordinatorHooks(ctx context.Context) (CollectionMaintenancePlan, error) {
	var total CollectionMaintenancePlan
	if db == nil || db.readOnly || db.closing.Load() {
		return total, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return total, err
	}
	db.storageMaintenanceHooksMu.Lock()
	if len(db.storageMaintenanceCoordHooks) == 0 {
		db.storageMaintenanceHooksMu.Unlock()
		return total, nil
	}
	hooks := append([]storageMaintenanceCoordHookEntry(nil), db.storageMaintenanceCoordHooks...)
	db.storageMaintenanceHooksMu.Unlock()

	var seenDomain map[string]struct{}
	for _, h := range hooks {
		if h.hook.PlanCollectionMaintenance == nil {
			continue
		}
		if h.name != "" {
			if seenDomain == nil {
				seenDomain = make(map[string]struct{}, len(hooks))
			}
			if _, dup := seenDomain[h.name]; dup {
				continue
			}
			seenDomain[h.name] = struct{}{}
		}
		if db.closing.Load() {
			return total, nil
		}
		if err := ctx.Err(); err != nil {
			return total, err
		}
		plan, err := h.hook.PlanCollectionMaintenance(ctx)
		if err != nil {
			return total, err
		}
		if plan.HasPendingOverlays {
			total.HasPendingOverlays = true
		}
		if plan.StructuralDebt {
			total.StructuralDebt = true
		}
		if plan.HasHiddenPinnedDebt {
			total.HasHiddenPinnedDebt = true
		}
		if plan.ReclaimableBytes > 0 {
			total.ReclaimableBytes = saturatingAddInt64(total.ReclaimableBytes, plan.ReclaimableBytes)
		}
		if plan.ColumnAssetsTotalBytes > 0 {
			total.ColumnAssetsTotalBytes = saturatingAddInt64(total.ColumnAssetsTotalBytes, plan.ColumnAssetsTotalBytes)
		}
	}
	return total, nil
}

// RunStorageMaintenanceCoordinatorHooks executes higher-layer maintenance across
// all registered coordinator hooks. Returns didWork=true only if at least one
// hook performed real collection-layer maintenance work.
func (db *DB) RunStorageMaintenanceCoordinatorHooks(ctx context.Context) (bool, error) {
	if db == nil || db.readOnly || db.closing.Load() {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	db.storageMaintenanceHooksMu.Lock()
	if len(db.storageMaintenanceCoordHooks) == 0 {
		db.storageMaintenanceHooksMu.Unlock()
		return false, nil
	}
	hooks := append([]storageMaintenanceCoordHookEntry(nil), db.storageMaintenanceCoordHooks...)
	db.storageMaintenanceHooksMu.Unlock()

	anyWork := false
	for _, h := range hooks {
		if h.hook.RunCollectionMaintenance == nil {
			continue
		}
		if db.closing.Load() {
			return anyWork, nil
		}
		if err := ctx.Err(); err != nil {
			return anyWork, err
		}
		didWork, err := h.hook.RunCollectionMaintenance(ctx)
		if didWork {
			anyWork = true
		}
		if err != nil {
			return anyWork, err
		}
	}
	return anyWork, nil
}

// RegisterStorageMaintenanceHook registers a higher-layer debt-gated storage
// maintenance hook on the backend DB. The returned function unregisters the
// hook idempotently.
func (db *DB) RegisterStorageMaintenanceHook(name string, hook StorageMaintenanceHook) func() {
	if db == nil || hook == nil || db.readOnly {
		return func() {}
	}
	db.storageMaintenanceHooksMu.Lock()
	if db.closing.Load() {
		db.storageMaintenanceHooksMu.Unlock()
		return func() {}
	}
	db.nextStorageMaintenanceHookID++
	id := db.nextStorageMaintenanceHookID
	db.storageMaintenanceHooks = append(db.storageMaintenanceHooks, storageMaintenanceHookEntry{
		id:   id,
		name: name,
		fn:   hook,
	})
	db.storageMaintenanceHooksMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			db.storageMaintenanceHooksMu.Lock()
			for i := range db.storageMaintenanceHooks {
				if db.storageMaintenanceHooks[i].id == id {
					db.storageMaintenanceHooks = append(
						db.storageMaintenanceHooks[:i],
						db.storageMaintenanceHooks[i+1:]...,
					)
					break
				}
			}
			db.storageMaintenanceHooksMu.Unlock()
		})
	}
}

// RunStorageMaintenanceHooks executes all registered storage maintenance hooks
// sequentially. It returns compacted=true if any hook performed compaction.
func (db *DB) RunStorageMaintenanceHooks(ctx context.Context) (bool, error) {
	if db == nil || db.readOnly || db.closing.Load() {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	db.storageMaintenanceHooksMu.Lock()
	hooks := append([]storageMaintenanceHookEntry(nil), db.storageMaintenanceHooks...)
	db.storageMaintenanceHooksMu.Unlock()

	anyCompacted := false
	for _, h := range hooks {
		if h.fn == nil {
			continue
		}
		if db.closing.Load() {
			return anyCompacted, nil
		}
		if err := ctx.Err(); err != nil {
			return anyCompacted, err
		}
		compacted, err := h.fn(ctx)
		if compacted {
			anyCompacted = true
		}
		if err != nil {
			return anyCompacted, err
		}
	}
	return anyCompacted, nil
}

type statsProviderEntry struct {
	id uint64
	fn func(map[string]string)
}

// RegisterStatsProvider registers a higher-layer stats callback on the backend
// DB so direct backenddb.DB.Stats() callers observe higher-layer telemetry
// (such as treedb.bg_storage_compact.*). The returned function unregisters the
// provider idempotently.
func (db *DB) RegisterStatsProvider(fn func(map[string]string)) func() {
	if db == nil || fn == nil {
		return func() {}
	}
	db.statsProvidersMu.Lock()
	if db.closing.Load() {
		db.statsProvidersMu.Unlock()
		return func() {}
	}
	db.nextStatsProviderID++
	id := db.nextStatsProviderID
	db.statsProviders = append(db.statsProviders, statsProviderEntry{
		id: id,
		fn: fn,
	})
	db.statsProvidersMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			db.statsProvidersMu.Lock()
			for i := range db.statsProviders {
				if db.statsProviders[i].id == id {
					db.statsProviders = append(
						db.statsProviders[:i],
						db.statsProviders[i+1:]...,
					)
					break
				}
			}
			db.statsProvidersMu.Unlock()
		})
	}
}

func (db *DB) appendRegisteredStats(out map[string]string) {
	if db == nil || out == nil {
		return
	}
	db.statsProvidersMu.Lock()
	if len(db.statsProviders) == 0 {
		db.statsProvidersMu.Unlock()
		return
	}
	providers := append([]statsProviderEntry(nil), db.statsProviders...)
	db.statsProvidersMu.Unlock()

	for _, p := range providers {
		if p.fn != nil {
			p.fn(out)
		}
	}
}
