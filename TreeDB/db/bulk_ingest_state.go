package db

import "sync"

// BeginBulkIngest marks a bulk multi-file ingest or long-running column
// maintenance operation (such as ColumnAssetRewrite or ColumnStoreCompact)
// active on db and returns an idempotent release function. While one or more
// scopes are active, automatic background index.db vacuums defer until they
// complete so background compaction does not rewrite index.db mid-operation or
// remap physical root IDs underneath maintenance preflight checks. Explicit /
// forced VacuumIndexOnline calls remain unaffected.
func (db *DB) BeginBulkIngest() func() {
	if db == nil {
		return func() {}
	}
	db.bulkIngestActive.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			db.bulkIngestActive.Add(-1)
		})
	}
}

// BulkIngestActive reports whether at least one BeginBulkIngest scope is active.
func (db *DB) BulkIngestActive() bool {
	return db != nil && db.bulkIngestActive.Load() > 0
}
