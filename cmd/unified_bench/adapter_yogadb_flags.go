package main

import "flag"

var (
	yogaDBNoSync          = flag.Bool("yogadb-nosync", false, "YogaDB: disable MEMWAL/VLOG fsync on ordinary writes (OmitMemWalFsync)")
	yogaDBCacheMB         = flag.Int("yogadb-cache-mb", 1024, "YogaDB: interval cache size in MiB (<=0 uses YogaDB default 32 MiB)")
	yogaDBDeferAllowReads = flag.Bool("yogadb-defer-allow-reads", false, "YogaDB: defer db.AllowReads() until first read/single-key op instead of calling immediately on open")
)
