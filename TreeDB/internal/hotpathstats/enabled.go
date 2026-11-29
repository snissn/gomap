//go:build treedb_hot_path_stats

package hotpathstats

// Enabled is true when built with `-tags treedb_hot_path_stats`, compiling in
// optional hot-path diagnostic counters and timing hooks.
const Enabled = true
