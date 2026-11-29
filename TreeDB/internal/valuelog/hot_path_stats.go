package valuelog

import "github.com/snissn/gomap/TreeDB/internal/hotpathstats"

// HotPathStatsCompiledIn mirrors hotpathstats.Enabled so callers in and
// outside valuelog can dead-code-eliminate diagnostic counters and timing
// hooks at compile time in default builds.
const HotPathStatsCompiledIn = hotpathstats.Enabled
