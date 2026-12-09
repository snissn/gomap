package db

import "sync"

// BeginBulkIngest marks a bulk multi-file ingest operation active on db and
// returns an idempotent release function. While one or more bulk ingests are
// active, automatic background index.db vacuums defer until ingest completes so
// they do not repeatedly rewrite index.db mid-load.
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
