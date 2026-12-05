package redisserver

import (
	"errors"
	"fmt"
	"strings"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/kvstore"
	treedbadapter "github.com/snissn/gomap/kvstore/adapters/treedb"
)

// OpenEngine opens the configured backend and returns a kvstore wrapper.
func OpenEngine(cfg Config) (kvstore.DB, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Engine)) {
	case "", "treedb":
		return openTreeDB(cfg)
	default:
		return nil, fmt.Errorf("unknown engine: %s", cfg.Engine)
	}
}

func openTreeDB(cfg Config) (kvstore.DB, error) {
	if cfg.Dir == "" {
		return nil, errors.New("db dir required")
	}
	profile, ok := treedb.ParsePublicProfile(cfg.TreeDBProfile, treedb.ProfileCommandWALDurable)
	if !ok {
		return nil, fmt.Errorf("unsupported TreeDB profile %q; allowed: %s", cfg.TreeDBProfile, treedb.ProfileFlagHelp)
	}
	opts := treedb.OptionsFor(profile, cfg.Dir)
	opts.FlushThreshold = cfg.TreeDBFlushThreshold
	opts.ValueLog.PointerThreshold = cfg.TreeDBValueLogThreshold
	opts.JournalLanes = cfg.TreeDBWriteLanes
	opts.MemtableShards = cfg.TreeDBMemtableShards
	db, err := treedb.Open(opts)
	if err != nil {
		return nil, err
	}
	return treedbadapter.WrapNamed(db, "TreeDB"), nil
}

// Optional interfaces used by admin commands.
type checkpointer interface{ Checkpoint() error }
type compactor interface{ Compact() error }
type clearer interface{ Clear() error }

// treeDBCompactor adapts TreeDB's compaction API to the compactor interface.
type treeDBCompactor struct {
	db *treedb.DB
}

func (c *treeDBCompactor) Compact() error {
	if c == nil || c.db == nil {
		return errors.New("treedb compactor unavailable")
	}
	return c.db.CompactIndex()
}

func treeDBCommandWALEnabled(db *treedb.DB) bool {
	if db == nil {
		return false
	}
	stats := db.Stats()
	return stats["treedb.command_wal.enabled"] == "true"
}
