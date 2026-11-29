//go:build !treedb_hot_path_stats

package hotpathstats

// Enabled is false in default builds so the Go compiler dead-code-eliminates
// optional hot-path diagnostic counters and timing hooks with zero runtime
// branch or atomic overhead. Build with `-tags treedb_hot_path_stats` to
// compile them in.
const Enabled = false
