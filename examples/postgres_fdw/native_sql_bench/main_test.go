package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestNativeSQLBenchSmoke(t *testing.T) {
	cfg := config{
		dir:          t.TempDir(),
		table:        "native_t",
		rows:         400,
		iterations:   20,
		reps:         1,
		payloadBytes: 128,
		mixed:        true,
	}

	var buf bytes.Buffer
	if err := runBenchmark(context.Background(), cfg, &buf); err != nil {
		t.Fatalf("runBenchmark smoke failed: %v", err)
	}

	seenOps := make(map[string]int)
	sc := bufio.NewScanner(&buf)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Fatalf("line %d invalid JSON: %v (%s)", lineNo, err, string(line))
		}
		if got, _ := rec["engine"].(string); got != engineName {
			t.Fatalf("line %d engine=%q want %q", lineNo, got, engineName)
		}
		op, _ := rec["op"].(string)
		if op == "" {
			t.Fatalf("line %d missing op: %s", lineNo, string(line))
		}
		seenOps[op]++

		switch op {
		case "LOAD_BATCH_INSERT":
			if rows, _ := rec["rows"].(float64); int(rows) != cfg.rows {
				t.Fatalf("LOAD_BATCH_INSERT rows=%v want %d", rec["rows"], cfg.rows)
			}
			if rowsS, _ := rec["rows_s"].(float64); rowsS <= 0 {
				t.Fatalf("LOAD_BATCH_INSERT rows_s=%v want > 0", rec["rows_s"])
			}
		case "disk_footprint":
			if b, _ := rec["bytes"].(float64); b <= 0 {
				t.Fatalf("disk_footprint bytes=%v want > 0", rec["bytes"])
			}
			if wb, _ := rec["wal_excluded_bytes"].(float64); wb <= 0 {
				t.Fatalf("disk_footprint wal_excluded_bytes=%v want > 0", rec["wal_excluded_bytes"])
			}
		case "mixed_rw":
			if rq, _ := rec["read_qps"].(float64); rq <= 0 {
				t.Fatalf("mixed_rw read_qps=%v want > 0", rec["read_qps"])
			}
			if wq, _ := rec["write_qps"].(float64); wq <= 0 {
				t.Fatalf("mixed_rw write_qps=%v want > 0", rec["write_qps"])
			}
		default:
			if qps, _ := rec["qps"].(float64); qps <= 0 {
				t.Fatalf("op %s qps=%v want > 0", op, rec["qps"])
			}
			if p50, _ := rec["p50_us"].(float64); p50 < 0 {
				t.Fatalf("op %s p50_us=%v want >= 0", op, rec["p50_us"])
			}
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scanner err: %v", err)
	}

	wantCounts := map[string]int{
		"LOAD_BATCH_INSERT": 1,
		"disk_footprint":    1,
		"point":             2, // 1c + 4c
		"hot":               2,
		"range8":            2,
		"range128":          2,
		"secondary":         2,
		"secondary_keyonly": 2,
		"update":            2,
		"mixed_rw":          1,
	}
	for op, want := range wantCounts {
		if got := seenOps[op]; got != want {
			t.Fatalf("op %q count=%d want %d (all=%v)", op, got, want, seenOps)
		}
	}
}
