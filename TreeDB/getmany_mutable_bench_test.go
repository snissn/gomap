package treedb

import (
	"fmt"
	"testing"
)

func BenchmarkGetMany64MutableMemtables(b *testing.B) {
	modes := []struct {
		name   string
		mode   string
		shards int
	}{
		{"adaptive_default", "", 0},
		{"btree_4shards", "btree", 4},
		{"hash_sorted_4shards", "hash_sorted", 4},
	}
	val := make([]byte, 200)
	for i := range val {
		val[i] = byte(97 + (i % 26))
	}
	for _, m := range modes {
		dir := b.TempDir()
		opts := Options{Dir: dir, MemtableMode: m.mode, MemtableShards: m.shards}
		db, err := Open(opts)
		if err != nil {
			b.Fatalf("Open %s: %v", m.name, err)
		}
		batch := db.NewBatch()
		for i := 0; i < 10000; i++ {
			k := fmt.Sprintf("n:%08d", i)
			if err := batch.Set([]byte(k), val); err != nil {
				b.Fatal(err)
			}
		}
		if err := batch.Write(); err != nil {
			b.Fatal(err)
		}
		_ = batch.Close()

		keys := make([][]byte, 64)
		for i := 0; i < 64; i++ {
			keys[i] = []byte(fmt.Sprintf("n:%08d", (i*151)%10000))
		}

		b.Run(m.name+"/GetMany_64", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				res, err := db.GetMany(keys)
				if err != nil || len(res) != 64 {
					b.Fatalf("GetMany: err=%v len=%d", err, len(res))
				}
			}
		})
		b.Run(m.name+"/GetLoop_64", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				for _, k := range keys {
					v, err := db.Get(k)
					if err != nil || len(v) == 0 {
						b.Fatalf("Get: err=%v", err)
					}
				}
			}
		})
		_ = db.Close()
	}
}
