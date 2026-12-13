package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/kvstore"
)

// testAllocMetrics captures per-(test, DB) Go heap allocation deltas measured
// via runtime.ReadMemStats around each benchmark test execution.
type testAllocMetrics struct {
	TotalAllocBytes uint64  `json:"total_alloc_bytes"`
	Mallocs         uint64  `json:"mallocs"`
	Ops             int     `json:"ops"`
	BytesPerOp      float64 `json:"bytes_per_op"`
	AllocsPerOp     float64 `json:"allocs_per_op"`
}

// dbMemoryReport captures end-of-run post-GC Go heap and OS RSS metrics for a DB.
type dbMemoryReport struct {
	HeapAllocBytes uint64 `json:"heap_alloc_bytes"`
	HeapInuseBytes uint64 `json:"heap_inuse_bytes"`
	LiveRSSBytes   uint64 `json:"live_rss_bytes,omitempty"`
	LiveRSSValid   bool   `json:"live_rss_valid,omitempty"`
	PeakRSSBytes   uint64 `json:"peak_rss_bytes,omitempty"`
	PeakRSSValid   bool   `json:"peak_rss_valid,omitempty"`
	Isolated       bool   `json:"isolated,omitempty"`
}

// dbCompactionReport captures before/after disk usage and duration for -compact-after-run.
type dbCompactionReport struct {
	Supported   bool    `json:"supported"`
	BeforeBytes uint64  `json:"before_bytes"`
	AfterBytes  uint64  `json:"after_bytes"`
	CompactMs   float64 `json:"compact_ms"`
}

// parseProcStatusKB parses a Linux /proc/self/status kB field (e.g. "VmRSS:" or "VmHWM:")
// and converts it to bytes.
func parseProcStatusKB(data []byte, field string) (uint64, bool, error) {
	prefix := []byte(field)
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		line := sc.Bytes()
		if !bytes.HasPrefix(line, prefix) {
			continue
		}
		fields := bytes.Fields(line)
		if len(fields) < 2 {
			return 0, false, fmt.Errorf("parse %s line: %q", field, string(line))
		}
		kb, err := strconv.ParseUint(string(fields[1]), 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("parse %s value: %w", field, err)
		}
		return kb * 1024, true, nil
	}
	if err := sc.Err(); err != nil {
		return 0, false, err
	}
	return 0, false, fmt.Errorf("%s not found in /proc/self/status", field)
}

func computeTestAllocMetrics(before, after runtime.MemStats, ops int) testAllocMetrics {
	var allocBytes uint64
	if after.TotalAlloc >= before.TotalAlloc {
		allocBytes = after.TotalAlloc - before.TotalAlloc
	}
	var mallocs uint64
	if after.Mallocs >= before.Mallocs {
		mallocs = after.Mallocs - before.Mallocs
	}
	m := testAllocMetrics{
		TotalAllocBytes: allocBytes,
		Mallocs:         mallocs,
		Ops:             ops,
	}
	if ops > 0 {
		m.BytesPerOp = float64(allocBytes) / float64(ops)
		m.AllocsPerOp = float64(mallocs) / float64(ops)
	}
	return m
}

func testUsesWriteValuePool(testName string) bool {
	switch testName {
	case "sequential_write", "random_write", "batch_write", "batch_write_steady",
		"batch_random", "batch_small_seq", "update_fork_choice", "dataset_update_fork_choice":
		return true
	default:
		return false
	}
}

func testUsesWriteDatasets(testName string) bool {
	switch testName {
	case "dataset_write_random", "dataset_write_sorted", "dataset_read_random":
		return true
	default:
		return false
	}
}

func estimateTestOpCount(testName string, cfg BenchConfig, opsPerSec float64, actualOps int, batchDeleteRange map[string]map[string]batchDeleteRangeReport, dbName string) int {
	if math.IsNaN(opsPerSec) || math.IsInf(opsPerSec, 0) || opsPerSec <= 0 {
		return 0
	}
	if actualOps > 0 {
		return actualOps
	}
	switch testName {
	case "batch_delete_range":
		if perDB := batchDeleteRange["batch_delete_range"]; perDB != nil {
			if rep, ok := perDB[dbName]; ok && rep.AffectedKeys > 0 {
				return rep.AffectedKeys
			}
		}
		return cfg.Keys
	case "full_scan", "full_scan2", "prefix_scan", "prefix_scan2":
		return 0
	case "random_read_parallel", "random_read_parallel_acquire_snapshot":
		return cfg.Keys * resolveReadWorkers(cfg.ReadWorkers)
	case "update_fork_choice", "dataset_update_fork_choice":
		total := cfg.Keys
		if cfg.BatchSize <= 1 {
			const maxSyncOps = 20_000
			if total > maxSyncOps {
				total = maxSyncOps
			}
		}
		return total
	default:
		return cfg.Keys
	}
}

func captureProcessMemoryReport(isolated bool) dbMemoryReport {
	runtime.GC()
	runtime.GC()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	liveRSS, liveOK, _ := currentRSSBytes()
	peakRSS, peakOK, _ := peakRSSBytes()

	return dbMemoryReport{
		HeapAllocBytes: ms.HeapAlloc,
		HeapInuseBytes: ms.HeapInuse,
		LiveRSSBytes:   liveRSS,
		LiveRSSValid:   liveOK,
		PeakRSSBytes:   peakRSS,
		PeakRSSValid:   peakOK,
		Isolated:       isolated,
	}
}

func captureEndOfRunMemoryUsage(instances []*DBInstance, capture func(isolated bool) dbMemoryReport) map[string]dbMemoryReport {
	memoryUsage := make(map[string]dbMemoryReport, len(instances))
	if len(instances) == 0 || capture == nil {
		return memoryUsage
	}
	isolatedMem := len(instances) == 1
	// Capture process-wide memory once before closing any DB instance so all
	// shared-process rows reflect the exact same end-of-run process state
	// regardless of DB iteration order.
	snapshot := capture(isolatedMem)
	for _, inst := range instances {
		if inst == nil || inst.Wrapper == nil {
			continue
		}
		memoryUsage[inst.Wrapper.Name()] = snapshot
	}
	return memoryUsage
}

func orderedReportDBNames[T any](instances []*DBInstance, m map[string]T) []string {
	ordered := make([]string, 0, len(m))
	seen := make(map[string]struct{}, len(m))
	for _, inst := range instances {
		if inst == nil || inst.Wrapper == nil {
			continue
		}
		name := inst.Wrapper.Name()
		if _, ok := m[name]; !ok {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		ordered = append(ordered, name)
		seen[name] = struct{}{}
	}
	extras := make([]string, 0, len(m)-len(seen))
	for name := range m {
		if _, ok := seen[name]; !ok {
			extras = append(extras, name)
		}
	}
	sort.Strings(extras)
	return append(ordered, extras...)
}

func formatAlignedTable(headers []string, rows [][]string, rightAlign map[int]bool) string {
	allRows := make([][]string, 0, len(rows)+1)
	allRows = append(allRows, headers)
	allRows = append(allRows, rows...)

	widths := make([]int, len(headers))
	for _, row := range allRows {
		for i, cell := range row {
			if i < len(widths) && len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}

	var sb strings.Builder
	for rowIdx, row := range allRows {
		for i, cell := range row {
			if i > 0 {
				sb.WriteString("  ")
			}
			if rowIdx > 0 && rightAlign[i] {
				sb.WriteString(fmt.Sprintf("%*s", widths[i], cell))
			} else {
				sb.WriteString(fmt.Sprintf("%-*s", widths[i], cell))
			}
		}
		sb.WriteByte('\n')
		if rowIdx == 0 {
			for i, w := range widths {
				if i > 0 {
					sb.WriteString("  ")
				}
				sb.WriteString(strings.Repeat("-", w))
			}
			sb.WriteByte('\n')
		}
	}
	return sb.String()
}

func renderCompactionReportString(instances []*DBInstance, reports map[string]dbCompactionReport) string {
	if len(reports) == 0 {
		return ""
	}
	names := orderedReportDBNames(instances, reports)
	headers := []string{"DB", "Supported", "Pre-Compact", "Post-Compact", "Saved", "Compact (ms)"}
	rows := make([][]string, 0, len(names))
	for _, name := range names {
		r := reports[name]
		supported := "no"
		saved := "-"
		compactMs := "-"
		if r.Supported {
			supported = "yes"
			compactMs = fmt.Sprintf("%.1f", r.CompactMs)
			if r.BeforeBytes > 0 {
				pct := (float64(r.BeforeBytes) - float64(r.AfterBytes)) * 100.0 / float64(r.BeforeBytes)
				saved = fmt.Sprintf("%.1f%%", pct)
			} else {
				saved = "0.0%"
			}
		}
		rows = append(rows, []string{
			name,
			supported,
			formatBytes(r.BeforeBytes),
			formatBytes(r.AfterBytes),
			saved,
			compactMs,
		})
	}
	return formatAlignedTable(headers, rows, map[int]bool{2: true, 3: true, 4: true, 5: true})
}

func renderMemoryUsageString(instances []*DBInstance, reports map[string]dbMemoryReport) string {
	if len(reports) == 0 {
		return ""
	}
	names := orderedReportDBNames(instances, reports)
	headers := []string{"DB", "HeapAlloc", "HeapInuse", "LiveRSS", "PeakRSS", "Mode"}
	rows := make([][]string, 0, len(names))
	for _, name := range names {
		r := reports[name]
		liveStr := "N/A"
		if r.LiveRSSValid {
			liveStr = formatBytes(r.LiveRSSBytes)
		}
		peakStr := "N/A"
		if r.PeakRSSValid {
			peakStr = formatBytes(r.PeakRSSBytes)
		}
		mode := "shared"
		if r.Isolated {
			mode = "isolated"
		}
		rows = append(rows, []string{
			name,
			formatBytes(r.HeapAllocBytes),
			formatBytes(r.HeapInuseBytes),
			liveStr,
			peakStr,
			mode,
		})
	}
	return formatAlignedTable(headers, rows, map[int]bool{1: true, 2: true, 3: true, 4: true})
}

func renderTestAllocsString(instances []*DBInstance, finalTestOrder []string, displayNames map[string]string, allocs map[string]map[string]testAllocMetrics) string {
	if len(allocs) == 0 {
		return ""
	}
	dbNames := make([]string, 0, len(instances))
	seenDB := make(map[string]struct{}, len(instances))
	for _, inst := range instances {
		if inst == nil || inst.Wrapper == nil {
			continue
		}
		name := inst.Wrapper.Name()
		if _, dup := seenDB[name]; dup {
			continue
		}
		dbNames = append(dbNames, name)
		seenDB[name] = struct{}{}
	}
	if len(dbNames) == 0 {
		for _, perDB := range allocs {
			for dbName := range perDB {
				if _, ok := seenDB[dbName]; !ok {
					dbNames = append(dbNames, dbName)
					seenDB[dbName] = struct{}{}
				}
			}
		}
		sort.Strings(dbNames)
	}
	if len(dbNames) == 0 {
		return ""
	}

	headers := make([]string, 0, len(dbNames)+1)
	headers = append(headers, "Test")
	headers = append(headers, dbNames...)
	rightAlign := make(map[int]bool, len(dbNames))
	for i := range dbNames {
		rightAlign[i+1] = true
	}

	testOrder := finalTestOrder
	if len(testOrder) == 0 {
		for t := range allocs {
			testOrder = append(testOrder, t)
		}
		sort.Strings(testOrder)
	}

	rows := make([][]string, 0, len(testOrder))
	for _, testName := range testOrder {
		perDB := allocs[testName]
		if len(perDB) == 0 {
			continue
		}
		label := displayNames[testName]
		if strings.TrimSpace(label) == "" {
			label = testName
		}
		row := make([]string, len(dbNames)+1)
		row[0] = label
		for i, dbName := range dbNames {
			m, ok := perDB[dbName]
			if !ok || m.Ops <= 0 {
				row[i+1] = "-"
				continue
			}
			row[i+1] = fmt.Sprintf("%.0f B/op, %.1f allocs/op", m.BytesPerOp, m.AllocsPerOp)
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return ""
	}
	return formatAlignedTable(headers, rows, rightAlign)
}

// --- Process isolation (-isolate-db-processes) ---

type isolatedBenchInstanceMeta struct {
	Name                         string                         `json:"name"`
	DisplayName                  string                         `json:"display_name"`
	Dir                          string                         `json:"dir,omitempty"`
	TreeDBVlogCompressionMode    treedb.ValueLogCompressionMode `json:"treedb_vlog_compression_mode,omitempty"`
	TreeDBVlogCompressionModeSet bool                           `json:"treedb_vlog_compression_mode_set,omitempty"`
}

// stubBenchDB satisfies kvstore.DB for merged BenchRun.Instances produced by
// -isolate-db-processes so all table/markdown/artifact renderers work unchanged.
type stubBenchDB struct {
	name string
}

func (s *stubBenchDB) Name() string               { return s.name }
func (s *stubBenchDB) Close() error               { return nil }
func (s *stubBenchDB) Get([]byte) ([]byte, error) { return nil, kvstore.ErrUnsupported }
func (s *stubBenchDB) Set([]byte, []byte) error   { return kvstore.ErrUnsupported }
func (s *stubBenchDB) Delete([]byte) error        { return kvstore.ErrUnsupported }

type isolatedBenchRunPayload struct {
	Instances                 []isolatedBenchInstanceMeta                  `json:"instances"`
	TestOrder                 []string                                     `json:"test_order"`
	DisplayNames              map[string]string                            `json:"display_names,omitempty"`
	Results                   map[string]map[string]*float64               `json:"results,omitempty"`
	CheckpointDurations       map[string]map[string]time.Duration          `json:"checkpoint_durations,omitempty"`
	CheckpointSettleDurations map[string]map[string]time.Duration          `json:"checkpoint_settle_durations,omitempty"`
	CheckpointTreeDBStats     map[string]map[string]map[string]string      `json:"checkpoint_treedb_stats,omitempty"`
	VacuumDurations           map[string]map[string]time.Duration          `json:"vacuum_durations,omitempty"`
	VacuumIndexBytes          map[string]map[string][2]uint64              `json:"vacuum_index_bytes,omitempty"`
	TreeDBDiskUsage           map[string]treeDBDiskUsage                   `json:"treedb_disk_usage,omitempty"`
	TreeDBVlogRewrite         map[string]treeDBVlogRewriteReport           `json:"treedb_vlog_rewrite,omitempty"`
	TreeDBPerf                map[string]map[string]treeDBPerfMetrics      `json:"treedb_perf,omitempty"`
	TreeDBStats               map[string]map[string]string                 `json:"treedb_stats,omitempty"`
	DiskUsage                 map[string]dirDiskUsage                      `json:"disk_usage,omitempty"`
	BatchDeleteRange          map[string]map[string]batchDeleteRangeReport `json:"batch_delete_range,omitempty"`
	CompactionReport          map[string]dbCompactionReport                `json:"compaction_report,omitempty"`
	MemoryUsage               map[string]dbMemoryReport                    `json:"memory_usage,omitempty"`
	TestAllocs                map[string]map[string]testAllocMetrics       `json:"test_allocs,omitempty"`
}

func encodeBenchRunForIsolation(run BenchRun) isolatedBenchRunPayload {
	instances := make([]isolatedBenchInstanceMeta, 0, len(run.Instances))
	for _, inst := range run.Instances {
		if inst == nil {
			continue
		}
		display := inst.Name
		if inst.Wrapper != nil && inst.Wrapper.Name() != "" {
			display = inst.Wrapper.Name()
		}
		instances = append(instances, isolatedBenchInstanceMeta{
			Name:                         inst.Name,
			DisplayName:                  display,
			Dir:                          inst.Dir,
			TreeDBVlogCompressionMode:    inst.TreeDBVlogCompressionMode,
			TreeDBVlogCompressionModeSet: inst.TreeDBVlogCompressionModeSet,
		})
	}
	var results map[string]map[string]*float64
	if len(run.Results) > 0 {
		results = make(map[string]map[string]*float64, len(run.Results))
		for testName, perDB := range run.Results {
			m := make(map[string]*float64, len(perDB))
			for dbName, val := range perDB {
				if math.IsNaN(val) || math.IsInf(val, 0) {
					m[dbName] = nil
				} else {
					v := val
					m[dbName] = &v
				}
			}
			results[testName] = m
		}
	}
	return isolatedBenchRunPayload{
		Instances:                 instances,
		TestOrder:                 run.TestOrder,
		DisplayNames:              run.DisplayNames,
		Results:                   results,
		CheckpointDurations:       run.CheckpointDurations,
		CheckpointSettleDurations: run.CheckpointSettleDurations,
		CheckpointTreeDBStats:     run.CheckpointTreeDBStats,
		VacuumDurations:           run.VacuumDurations,
		VacuumIndexBytes:          run.VacuumIndexBytes,
		TreeDBDiskUsage:           run.TreeDBDiskUsage,
		TreeDBVlogRewrite:         run.TreeDBVlogRewrite,
		TreeDBPerf:                run.TreeDBPerf,
		TreeDBStats:               run.TreeDBStats,
		DiskUsage:                 run.DiskUsage,
		BatchDeleteRange:          run.BatchDeleteRange,
		CompactionReport:          run.CompactionReport,
		MemoryUsage:               run.MemoryUsage,
		TestAllocs:                run.TestAllocs,
	}
}

func writeIsolatedBenchRunJSON(path string, run BenchRun) error {
	payload := encodeBenchRunForIsolation(run)
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal isolated result: %w", err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return fmt.Errorf("write isolated result %q: %w", path, err)
	}
	return nil
}

func readIsolatedBenchRunJSON(path string) (isolatedBenchRunPayload, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return isolatedBenchRunPayload{}, fmt.Errorf("read isolated result %q: %w", path, err)
	}
	var payload isolatedBenchRunPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return isolatedBenchRunPayload{}, fmt.Errorf("unmarshal isolated result %q: %w", path, err)
	}
	return payload, nil
}

func mergeIsolatedBenchRuns(baseCfg BenchConfig, payloads []isolatedBenchRunPayload) BenchRun {
	merged := BenchRun{
		Config:                    baseCfg,
		DisplayNames:              make(map[string]string),
		Results:                   make(map[string]map[string]float64),
		CheckpointDurations:       make(map[string]map[string]time.Duration),
		CheckpointSettleDurations: make(map[string]map[string]time.Duration),
		CheckpointTreeDBStats:     make(map[string]map[string]map[string]string),
		VacuumDurations:           make(map[string]map[string]time.Duration),
		VacuumIndexBytes:          make(map[string]map[string][2]uint64),
		TreeDBDiskUsage:           make(map[string]treeDBDiskUsage),
		TreeDBVlogRewrite:         make(map[string]treeDBVlogRewriteReport),
		TreeDBPerf:                make(map[string]map[string]treeDBPerfMetrics),
		TreeDBStats:               make(map[string]map[string]string),
		DiskUsage:                 make(map[string]dirDiskUsage),
		BatchDeleteRange:          make(map[string]map[string]batchDeleteRangeReport),
		CompactionReport:          make(map[string]dbCompactionReport),
		MemoryUsage:               make(map[string]dbMemoryReport),
		TestAllocs:                make(map[string]map[string]testAllocMetrics),
	}

	seenTests := make(map[string]struct{})
	for _, p := range payloads {
		for _, meta := range p.Instances {
			merged.Instances = append(merged.Instances, &DBInstance{
				Name:                         meta.Name,
				Wrapper:                      &stubBenchDB{name: meta.DisplayName},
				Dir:                          meta.Dir,
				TreeDBVlogCompressionMode:    meta.TreeDBVlogCompressionMode,
				TreeDBVlogCompressionModeSet: meta.TreeDBVlogCompressionModeSet,
			})
		}
		for _, t := range p.TestOrder {
			if _, ok := seenTests[t]; !ok {
				seenTests[t] = struct{}{}
				merged.TestOrder = append(merged.TestOrder, t)
			}
		}
		for k, v := range p.DisplayNames {
			merged.DisplayNames[k] = v
		}
		for testName, perDB := range p.Results {
			dst := merged.Results[testName]
			if dst == nil {
				dst = make(map[string]float64, len(perDB))
				merged.Results[testName] = dst
			}
			for dbName, valPtr := range perDB {
				if valPtr == nil {
					dst[dbName] = math.NaN()
				} else {
					dst[dbName] = *valPtr
				}
			}
		}
		for label, perDB := range p.CheckpointDurations {
			dst := merged.CheckpointDurations[label]
			if dst == nil {
				dst = make(map[string]time.Duration, len(perDB))
				merged.CheckpointDurations[label] = dst
			}
			for dbName, d := range perDB {
				dst[dbName] = d
			}
		}
		for label, perDB := range p.CheckpointSettleDurations {
			dst := merged.CheckpointSettleDurations[label]
			if dst == nil {
				dst = make(map[string]time.Duration, len(perDB))
				merged.CheckpointSettleDurations[label] = dst
			}
			for dbName, d := range perDB {
				dst[dbName] = d
			}
		}
		for label, perDB := range p.CheckpointTreeDBStats {
			dst := merged.CheckpointTreeDBStats[label]
			if dst == nil {
				dst = make(map[string]map[string]string, len(perDB))
				merged.CheckpointTreeDBStats[label] = dst
			}
			for dbName, snap := range perDB {
				dst[dbName] = snap
			}
		}
		for label, perDB := range p.VacuumDurations {
			dst := merged.VacuumDurations[label]
			if dst == nil {
				dst = make(map[string]time.Duration, len(perDB))
				merged.VacuumDurations[label] = dst
			}
			for dbName, d := range perDB {
				dst[dbName] = d
			}
		}
		for label, perDB := range p.VacuumIndexBytes {
			dst := merged.VacuumIndexBytes[label]
			if dst == nil {
				dst = make(map[string][2]uint64, len(perDB))
				merged.VacuumIndexBytes[label] = dst
			}
			for dbName, b := range perDB {
				dst[dbName] = b
			}
		}
		for dbName, u := range p.TreeDBDiskUsage {
			merged.TreeDBDiskUsage[dbName] = u
		}
		for dbName, r := range p.TreeDBVlogRewrite {
			merged.TreeDBVlogRewrite[dbName] = r
		}
		for testName, perDB := range p.TreeDBPerf {
			dst := merged.TreeDBPerf[testName]
			if dst == nil {
				dst = make(map[string]treeDBPerfMetrics, len(perDB))
				merged.TreeDBPerf[testName] = dst
			}
			for dbName, m := range perDB {
				dst[dbName] = m
			}
		}
		for dbName, s := range p.TreeDBStats {
			merged.TreeDBStats[dbName] = s
		}
		for dbName, u := range p.DiskUsage {
			merged.DiskUsage[dbName] = u
		}
		for testName, perDB := range p.BatchDeleteRange {
			dst := merged.BatchDeleteRange[testName]
			if dst == nil {
				dst = make(map[string]batchDeleteRangeReport, len(perDB))
				merged.BatchDeleteRange[testName] = dst
			}
			for dbName, rep := range perDB {
				dst[dbName] = rep
			}
		}
		for dbName, rep := range p.CompactionReport {
			merged.CompactionReport[dbName] = rep
		}
		for dbName, rep := range p.MemoryUsage {
			merged.MemoryUsage[dbName] = rep
		}
		for testName, perDB := range p.TestAllocs {
			dst := merged.TestAllocs[testName]
			if dst == nil {
				dst = make(map[string]testAllocMetrics, len(perDB))
				merged.TestAllocs[testName] = dst
			}
			for dbName, m := range perDB {
				dst[dbName] = m
			}
		}
	}
	return merged
}

func validateIsolateDBProcessesConfig(cfg BenchConfig, profileDirPath, suite string) error {
	if !cfg.IsolateDBProcesses {
		return nil
	}
	var conflicts []string
	if strings.TrimSpace(suite) != "" {
		conflicts = append(conflicts, "-suite")
	}
	if strings.TrimSpace(profileDirPath) != "" {
		conflicts = append(conflicts, "-profile-dir")
	}
	if strings.TrimSpace(cfg.BlockProfile) != "" {
		conflicts = append(conflicts, "-blockprofile")
	}
	if strings.TrimSpace(cfg.MutexProfile) != "" {
		conflicts = append(conflicts, "-mutexprofile")
	}
	if strings.TrimSpace(cfg.TraceProfile) != "" {
		conflicts = append(conflicts, "-trace")
	}
	if len(conflicts) > 0 {
		return fmt.Errorf("-isolate-db-processes cannot be combined with %s: suites and global process-level profile/trace artifacts require single-process mode or separate per-DB runs", strings.Join(conflicts, ", "))
	}
	return nil
}

func buildIsolatedChildArgs(parentArgs []string, singleDB string, resultJSONPath string, keys int, seedUsed int64) []string {
	valueFlagsToStrip := map[string]bool{
		"dbs":                  true,
		"exclude-dbs":          true,
		"isolated-result-json": true,
		"keycounts":            true,
		"keyscale":             true,
		"keys":                 true,
		"format":               true,
		"seed":                 true,
	}
	boolFlagsToStrip := map[string]bool{
		"isolate-db-processes": true,
		"progress":             true,
	}

	out := make([]string, 0, len(parentArgs)+7)
	for i := 0; i < len(parentArgs); i++ {
		arg := parentArgs[i]
		if !strings.HasPrefix(arg, "-") || arg == "-" || arg == "--" {
			out = append(out, arg)
			continue
		}
		trimmed := strings.TrimLeft(arg, "-")
		name := trimmed
		hasEq := false
		if eqIdx := strings.IndexByte(trimmed, '='); eqIdx >= 0 {
			name = trimmed[:eqIdx]
			hasEq = true
		}
		if boolFlagsToStrip[name] {
			continue
		}
		if valueFlagsToStrip[name] {
			if !hasEq && i+1 < len(parentArgs) {
				i++
			}
			continue
		}
		out = append(out, arg)
	}
	out = append(out,
		"-dbs="+singleDB,
		"-keys="+strconv.Itoa(keys),
		"-seed="+strconv.FormatInt(seedUsed, 10),
		"-isolate-db-processes=false",
		"-progress=false",
		"-isolated-result-json="+resultJSONPath,
	)
	return out
}

func runIsolatedDBBenchmarks(cfg BenchConfig, parentArgs []string) (BenchRun, error) {
	exe, err := os.Executable()
	if err != nil {
		return BenchRun{}, fmt.Errorf("isolate-db-processes: resolve executable: %w", err)
	}
	return runIsolatedDBBenchmarksWithRunner(cfg, parentArgs, func(dbName string, childArgs []string, _ string) error {
		settleFilesystem(*settleBeforeDB)
		fmt.Fprintf(os.Stderr, "[isolate-db-processes] running %s in isolated child process...\n", dbName)
		cmd := exec.Command(exe, childArgs...)
		var stdoutBuf bytes.Buffer
		cmd.Stdout = &stdoutBuf
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			extra := strings.TrimSpace(stdoutBuf.String())
			if extra != "" {
				return fmt.Errorf("%w (stdout: %s)", err, extra)
			}
			return err
		}
		return nil
	})
}

// settleFilesystem syncs all filesystems and waits d. This dramatically
// reduces the test cross-talk/the variance in benchmark timing
// caused by the filesystem (e.g. ext4)
// still doing work from the big cleanup invoked when the previous DB's
// directory is deleted; while the filesystem is still freeing it,
// the next DB's fsyncs wait behind that work: on ext4, a durable batch
// write measured about a third slower for its first few seconds.
func settleFilesystem(d time.Duration) {
	if d <= 0 {
		return
	}
	fmt.Fprintf(os.Stderr, "[isolate-db-processes] sync and settle %v before the next DB...\n", d)
	syncFilesystems()
	time.Sleep(d)
}

func runIsolatedDBBenchmarksWithRunner(cfg BenchConfig, parentArgs []string, runChild func(dbName string, childArgs []string, resultPath string) error) (BenchRun, error) {
	if err := validateIsolateDBProcessesConfig(cfg, "", ""); err != nil {
		return BenchRun{}, err
	}
	dbNames := resolveDBs(cfg.DBsArg, cfg.DBsExcludeArg)
	var err error
	dbNames, err = applyCompressionVariants(dbNames, cfg.DBsExcludeArg)
	if err != nil {
		return BenchRun{}, err
	}
	if len(dbNames) == 0 {
		return BenchRun{}, fmt.Errorf("no DBs selected")
	}

	payloads := make([]isolatedBenchRunPayload, 0, len(dbNames))
	for _, dbName := range dbNames {
		tmpFile, err := os.CreateTemp("", "unified-bench-isolated-"+sanitizeProfileSegment(dbName)+"-*.json")
		if err != nil {
			return BenchRun{}, fmt.Errorf("isolate-db-processes (%s): temp file: %w", dbName, err)
		}
		resultPath := tmpFile.Name()
		_ = tmpFile.Close()
		defer func(p string) { _ = os.Remove(p) }(resultPath)

		childArgs := buildIsolatedChildArgs(parentArgs, dbName, resultPath, cfg.Keys, cfg.SeedUsed)
		if err := runChild(dbName, childArgs, resultPath); err != nil {
			return BenchRun{}, fmt.Errorf("isolate-db-processes (%s): %w", dbName, err)
		}
		payload, err := readIsolatedBenchRunJSON(resultPath)
		if err != nil {
			return BenchRun{}, fmt.Errorf("isolate-db-processes (%s): %w", dbName, err)
		}
		payloads = append(payloads, payload)
	}
	return mergeIsolatedBenchRuns(cfg, payloads), nil
}
