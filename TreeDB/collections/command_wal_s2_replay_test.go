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
			// Verify the WAL segment on disk contains a version-5 MinLZ-compressed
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
			wantVersion := uint16(5)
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
