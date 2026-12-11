package db

import (
	"context"
	"sync"
)

type bgStorageMaintenanceContextKey struct{}

// WithBackgroundStorageMaintenanceContext marks ctx as executing inside the
// background storage maintenance worker so nested collection maintenance calls
// do not deadlock waiting for the worker's own run lock.
func WithBackgroundStorageMaintenanceContext(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, bgStorageMaintenanceContextKey{}, true)
}

// IsBackgroundStorageMaintenanceContext reports whether ctx is executing
// inside a background storage maintenance cycle.
func IsBackgroundStorageMaintenanceContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(bgStorageMaintenanceContextKey{}).(bool)
	return v
}

// BeginBulkIngest marks a bulk multi-file ingest or long-running column
// maintenance operation (such as asset rewrite or compaction) active on db and
// returns an idempotent release function. While one or more scopes are active,
// automatic background index.db vacuums and background storage maintenance
// defer until they complete so background compaction does not rewrite index.db
// mid-operation or remap physical root IDs underneath maintenance preflight
// checks. Explicit / forced VacuumIndexOnline and
// RunBackgroundStorageCompactionOnce calls remain unaffected.
func (db *DB) BeginBulkIngest() func() {
	if db == nil {
		return func() {}
	}
	db.bulkIngestActive.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			if db.bulkIngestActive.Add(-1) == 0 {
				if fnPtr := db.bulkIngestEndObserver.Load(); fnPtr != nil && *fnPtr != nil {
					(*fnPtr)()
				}
			}
		})
	}
}

// BulkIngestActive reports whether at least one BeginBulkIngest scope is active.
func (db *DB) BulkIngestActive() bool {
	return db != nil && db.bulkIngestActive.Load() > 0
}

// SetBulkIngestEndObserver registers (or clears, when fn == nil) a lightweight
// callback invoked whenever the last active BeginBulkIngest scope exits.
func (db *DB) SetBulkIngestEndObserver(fn func()) {
	if db == nil {
		return
	}
	if fn == nil {
		db.bulkIngestEndObserver.Store(nil)
		return
	}
	db.bulkIngestEndObserver.Store(&fn)
}

// SetBackgroundStorageMaintenanceIdleWaiter registers (or clears, when fn == nil)
// a fence callback used by long-running maintenance operations (such as
// typed-storage compaction) to wait for any already-in-flight background storage
// maintenance or background index vacuum cycle to finish before snapshotting
// base roots.
func (db *DB) SetBackgroundStorageMaintenanceIdleWaiter(fn func(context.Context) error) {
	if db == nil {
		return
	}
	if fn == nil {
		db.bgStorageMaintIdleWaiter.Store(nil)
		return
	}
	db.bgStorageMaintIdleWaiter.Store(&fn)
}

// WaitBackgroundStorageMaintenanceIdle waits until any already-in-flight
// background storage maintenance (or background index vacuum) cycle completes,
// respecting ctx cancellation. Callers must hold BeginBulkIngest() first so no
// new autonomous background maintenance cycle starts while waiting.
func (db *DB) WaitBackgroundStorageMaintenanceIdle(ctx context.Context) error {
	if db == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fnPtr := db.bgStorageMaintIdleWaiter.Load(); fnPtr != nil && *fnPtr != nil {
		return (*fnPtr)(ctx)
	}
	return nil
}
