package treedb_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"runtime/pprof"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
)

func buildCompactStorageWorkloadDB(tb testing.TB, numKeys, passes int, includeLarge bool) (string, *treedb.DB) {
	tb.Helper()
	dir := tb.TempDir()
	db, err := treedb.Open(treedb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}

	const batchSize = 1000
	smallBuf := make([]byte, 400)
	largeBuf := make([]byte, 2400)

	for pass := 0; pass < passes; pass++ {
		for start := 0; start < numKeys; start += batchSize {
			end := start + batchSize
			if end > numKeys {
				end = numKeys
			}
			b := db.NewBatch()
			for i := start; i < end; i++ {
				var key [24]byte
				copy(key[:], "edge:node:graph:")
				binary.BigEndian.PutUint64(key[16:], uint64(i))
				if pass == passes-1 && i%10 == 0 {
					if err := b.Delete(key[:]); err != nil {
						tb.Fatalf("Delete: %v", err)
					}
					continue
				}
				buf := smallBuf
				if includeLarge && i%4 == 0 {
					buf = largeBuf
				}
				n := copy(buf, fmt.Sprintf(`{"id":%d,"pass":%d,"kind":"call_edge","file":"src/pkg/mod_%03d/handler_%04d.go","sym":"HandleRequest_%05d","meta":"`, i, pass, i%100, i%1000, i))
				x := uint64(i*1315423911 + pass*2654435761)
				for j := n; j < len(buf)-2; j++ {
					x = x*6364136223846793005 + 1442695040888963407
					buf[j] = byte('a' + (x>>56)%26)
				}
				buf[len(buf)-2] = '"'
				buf[len(buf)-1] = '}'
				if err := b.Set(key[:], buf); err != nil {
					tb.Fatalf("Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				tb.Fatalf("Batch.Write: %v", err)
			}
			if err := b.Close(); err != nil {
				tb.Fatalf("Batch.Close: %v", err)
			}
		}
		if err := db.Checkpoint(); err != nil {
			tb.Fatalf("Checkpoint pass %d: %v", pass, err)
		}
	}
	return dir, db
}

func runCompactProfile(t *testing.T, name string, numKeys, passes int, includeLarge bool) {
	t.Helper()
	_, db := buildCompactStorageWorkloadDB(t, numKeys, passes, includeLarge)
	defer func() { _ = db.Close() }()

	if profPath := os.Getenv("COMPACT_CPU_PROFILE"); profPath != "" {
		f, err := os.Create(profPath + "_" + name + ".pprof")
		if err != nil {
			t.Fatalf("create profile: %v", err)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			_ = f.Close()
			t.Fatalf("StartCPUProfile: %v", err)
		}
		defer func() {
			pprof.StopCPUProfile()
			_ = f.Close()
		}()
	}

	start := time.Now()
	stats, err := db.CompactStorage(context.Background(), treedb.CompactStorageOptions{})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}

	var beforeTotal, afterTotal int64
	for _, u := range stats.Before {
		if u.Name == "total" {
			beforeTotal = u.Bytes
		}
	}
	for _, u := range stats.After {
		if u.Name == "total" {
			afterTotal = u.Bytes
		}
	}
	var sumPhaseNanos int64
	for _, p := range stats.Phases {
		sumPhaseNanos += p.WallTimeNanos
		t.Logf("[%s] PHASE %-42s %8.2f ms skipped=%v", name, p.Name, float64(p.WallTimeNanos)/1e6, p.Skipped)
	}
	unaccountedMs := float64(elapsed.Nanoseconds()-sumPhaseNanos) / 1e6
	t.Logf("[%s] SUMMARY wall=%.2f ms phases=%.2f ms audits/setup=%.2f ms before=%.2f MB after=%.2f MB fully_compacted=%v",
		name,
		float64(elapsed.Nanoseconds())/1e6,
		float64(sumPhaseNanos)/1e6,
		unaccountedMs,
		float64(beforeTotal)/(1<<20),
		float64(afterTotal)/(1<<20),
		stats.FullyCompacted,
	)
}

func TestCompactStorageProfileWorkload(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping profile workload in short mode")
	}
	t.Run("LeafHeavy_150k", func(t *testing.T) {
		runCompactProfile(t, "LeafHeavy_150k", 150000, 4, false)
	})
	t.Run("Mixed_80k", func(t *testing.T) {
		runCompactProfile(t, "Mixed_80k", 80000, 4, true)
	})
}
