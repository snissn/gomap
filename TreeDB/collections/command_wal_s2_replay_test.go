package collections

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCollectionCommandWALS2BatchReplayDurableAndRelaxed(t *testing.T) {
	for _, tc := range []struct {
		name       string
		durability backenddb.DurabilityMode
	}{
		{name: "durable", durability: backenddb.DurabilityDurable},
		{name: "relaxed", durability: backenddb.DurabilityWALOnRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openDB := func() *backenddb.DB {
				d, err := backenddb.Open(backenddb.Options{
					Dir:                    dir,
					CommandWAL:             true,
					Durability:             tc.durability,
					DisableBackgroundPrune: true,
				})
				if err != nil {
					t.Fatalf("Open(%s): %v", tc.name, err)
				}
				return d
			}

			d := openDB()
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "users",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
				},
				Indexes: []IndexDefinition{
					{Name: "email", Field: "email", Unique: true, ValueType: IndexValueString},
					{Name: "city", Field: "city", ValueType: IndexValueString},
				},
			}); err != nil {
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("users")
			if err != nil {
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}
			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("initial Checkpoint: %v", err)
			}

			const count = 400
			ids := make([][]byte, count)
			docs := make([][]byte, count)
			for i := 0; i < count; i++ {
				ids[i] = []byte(fmt.Sprintf("u/%06d", i))
				docs[i] = []byte(fmt.Sprintf(
					`{"_id":"u/%06d","email":"u%06d@example.com","city":"city-%02d","active":true,"note":"compressible-wal-replay-padding-0123456789abcdef"}`,
					i, i, i%8,
				))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = d.Close()
				t.Fatalf("InsertBatch: %v", err)
			}
			// Verify the WAL segment on disk contains a version-4 Zstd-compressed
			// CollectionInsertBatchByID frame before closing.
			if tc.durability == backenddb.DurabilityWALOnRelaxed {
				if err := d.FlushCommandWAL(false); err != nil {
					_ = d.Close()
					t.Fatalf("FlushCommandWAL: %v", err)
				}
			}
			walDir := filepath.Join(dir, "wal")
			entries, err := os.ReadDir(walDir)
			if err != nil {
				_ = d.Close()
				t.Fatalf("ReadDir(wal): %v", err)
			}
			wantVersion := uint16(4)
			if tc.durability == backenddb.DurabilityWALOnRelaxed {
				wantVersion = 1
			}
			foundFrame := false
			for _, ent := range entries {
				if ent.IsDir() || filepath.Ext(ent.Name()) != ".log" {
					continue
				}
				r, err := commitlog.NewReaderWithOptions(filepath.Join(walDir, ent.Name()), commitlog.Options{})
				if err != nil {
					continue
				}
				for {
					env, rerr := r.ReadCommandFrameV2()
					if rerr != nil {
						break
					}
					if env.Kind == commitlog.CommandKindCollectionInsertBatchByID &&
						env.PayloadFormat == commitlog.PayloadFormatCollectionInsertBatchByIDV1 &&
						len(env.Payload) >= 6 &&
						binary.LittleEndian.Uint16(env.Payload[0:2]) == wantVersion {
						foundFrame = true
					}
				}
				_ = r.Close()
			}
			if !foundFrame {
				_ = d.Close()
				t.Fatalf("expected version %d CollectionInsertBatchByID frame in WAL for %s", wantVersion, tc.name)
			}

			// Copy the live DB directory before Close() so the copy has the
			// uncheckpointed S2-compressed WAL frame and reopen must replay it.
			crashDir := t.TempDir()
			if err := filepath.WalkDir(dir, func(path string, de os.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				rel, err := filepath.Rel(dir, path)
				if err != nil || rel == "." {
					return err
				}
				if de.Name() == "LOCK" || strings.HasSuffix(de.Name(), ".lock") {
					return nil
				}
				dst := filepath.Join(crashDir, rel)
				if de.IsDir() {
					return os.MkdirAll(dst, 0700)
				}
				srcFile, err := os.Open(path)
				if err != nil {
					return err
				}
				defer srcFile.Close()
				dstFile, err := os.Create(dst)
				if err != nil {
					return err
				}
				_, copyErr := io.Copy(dstFile, srcFile)
				closeErr := dstFile.Close()
				if copyErr != nil {
					return copyErr
				}
				return closeErr
			}); err != nil {
				_ = d.Close()
				t.Fatalf("copy crashDir: %v", err)
			}

			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened, err := backenddb.Open(backenddb.Options{
				Dir:                    crashDir,
				CommandWAL:             true,
				Durability:             tc.durability,
				DisableBackgroundPrune: true,
			})
			if err != nil {
				t.Fatalf("Open crashDir (%s): %v", tc.name, err)
			}
			defer reopened.Close()
			rmgr := NewCollectionManager(reopened)
			rcol, err := rmgr.OpenCollection("users")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			for i := 0; i < count; i++ {
				got, err := rcol.Get(ids[i])
				if err != nil {
					t.Fatalf("Get %s after reopen: %v", ids[i], err)
				}
				if !bytes.Equal(got, docs[i]) {
					t.Fatalf("doc %s mismatch after reopen", ids[i])
				}
			}
			// Verify secondary index lookup after replay.
			foundIDs, err := rcol.FindByIndex("email", "u000123@example.com")
			if err != nil {
				t.Fatalf("FindByIndex(email): %v", err)
			}
			if len(foundIDs) != 1 || !bytes.Equal(foundIDs[0], []byte("u/000123")) {
				t.Fatalf("FindByIndex(email) got=%q want=[u/000123]", foundIDs)
			}
		})
	}
}

func TestCollectionCommandWALBSONColumnarV6ReplayDurable(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "bson_users",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "email", Field: "email", Unique: true, ValueType: IndexValueString},
			{Name: "city", Field: "city", ValueType: IndexValueString},
		},
	}); err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bson_users")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("initial Checkpoint: %v", err)
	}

	const count = 400
	cities := []string{"austin", "boston", "chicago", "denver", "miami", "seattle", "newyork", "atlanta"}
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("b/%06d", i)
		city := cities[i%len(cities)]
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "email", Value: fmt.Sprintf("b%06d@example.com", i)},
			{Key: "city", Value: city},
			{Key: "age", Value: int64(20 + i%50)},
			{Key: "active", Value: i%2 == 0},
			{Key: "tags", Value: bson.A{city, fmt.Sprintf("bucket-%02d", i%16)}},
			{Key: "profile", Value: bson.D{{Key: "rank", Value: int32(i)}, {Key: "bio", Value: "compressible-v6-replay-padding-0123456789abcdef"}}},
		})
		if err != nil {
			_ = d.Close()
			t.Fatalf("bson.Marshal(%d): %v", i, err)
		}
		ids[i] = []byte(id)
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = d.Close()
		t.Fatalf("InsertBatch: %v", err)
	}

	walDir := filepath.Join(dir, "wal")
	entries, err := os.ReadDir(walDir)
	if err != nil {
		_ = d.Close()
		t.Fatalf("ReadDir(wal): %v", err)
	}
	foundV6 := false
	for _, ent := range entries {
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".log" {
			continue
		}
		r, err := commitlog.NewReaderWithOptions(filepath.Join(walDir, ent.Name()), commitlog.Options{})
		if err != nil {
			continue
		}
		for {
			env, rerr := r.ReadCommandFrameV2()
			if rerr != nil {
				break
			}
			if env.Kind == commitlog.CommandKindCollectionInsertBatchByID &&
				env.PayloadFormat == commitlog.PayloadFormatCollectionInsertBatchByIDV1 &&
				len(env.Payload) >= 6 &&
				binary.LittleEndian.Uint16(env.Payload[0:2]) == 7 {
				foundV6 = true
			}
		}
		_ = r.Close()
	}
	if !foundV6 {
		_ = d.Close()
		t.Fatalf("expected version 7 BSON-columnar MinLZ CollectionInsertBatchByID frame in WAL")
	}

	// Copy the live DB directory before Close() so the copy relies on WAL
	// replay of the uncheckpointed v6 frame on reopen.
	crashDir := t.TempDir()
	if err := filepath.WalkDir(dir, func(path string, de os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil || rel == "." {
			return err
		}
		if de.Name() == "LOCK" || strings.HasSuffix(de.Name(), ".lock") {
			return nil
		}
		dst := filepath.Join(crashDir, rel)
		if de.IsDir() {
			return os.MkdirAll(dst, 0700)
		}
		srcFile, err := os.Open(path)
		if err != nil {
			return err
		}
		defer srcFile.Close()
		dstFile, err := os.Create(dst)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(dstFile, srcFile)
		closeErr := dstFile.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	}); err != nil {
		_ = d.Close()
		t.Fatalf("copy crashDir: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := backenddb.Open(backenddb.Options{
		Dir:                    crashDir,
		CommandWAL:             true,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open crashDir: %v", err)
	}
	defer reopened.Close()
	rmgr := NewCollectionManager(reopened)
	rcol, err := rmgr.OpenCollection("bson_users")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	for i := 0; i < count; i++ {
		got, err := rcol.Get(ids[i])
		if err != nil {
			t.Fatalf("Get %s after reopen: %v", ids[i], err)
		}
		if !bytes.Equal(got, docs[i]) {
			t.Fatalf("doc %s mismatch after reopen", ids[i])
		}
	}
	foundIDs, err := rcol.FindByIndex("email", "b000234@example.com")
	if err != nil {
		t.Fatalf("FindByIndex(email): %v", err)
	}
	if len(foundIDs) != 1 || !bytes.Equal(foundIDs[0], []byte("b/000234")) {
		t.Fatalf("FindByIndex(email) got=%q want=[b/000234]", foundIDs)
	}
	cityIDs, err := rcol.FindByIndex("city", "austin")
	if err != nil {
		t.Fatalf("FindByIndex(city): %v", err)
	}
	if len(cityIDs) != count/len(cities) {
		t.Fatalf("FindByIndex(city=austin) count=%d want %d", len(cityIDs), count/len(cities))
	}
}
