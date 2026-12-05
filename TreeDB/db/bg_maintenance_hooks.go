package db

import (
	"context"
	"sync"
)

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
