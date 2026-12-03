package collections

import (
	"errors"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

func TestDropCollectionAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := backenddb.Options{Dir: dir}
	db, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)

	meta := &CollectionMeta{
		Name:    "app.items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte("\x05\x00\x00\x00\x00")); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	dropped, err := mgr.DropCollection("app.items")
	if err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	if !dropped {
		t.Fatalf("expected dropped=true")
	}

	droppedAgain, err := mgr.DropCollection("app.items")
	if err != nil {
		t.Fatalf("DropCollection second call: %v", err)
	}
	if droppedAgain {
		t.Fatalf("expected dropped=false for missing collection")
	}

	if _, err := mgr.OpenCollection("app.items"); err == nil {
		t.Fatalf("expected OpenCollection to fail after DropCollection")
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db2, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	mgr2 := NewCollectionManager(db2)
	if _, err := mgr2.OpenCollection("app.items"); err == nil {
		t.Fatalf("expected dropped collection to stay absent after reopen")
	}
	// Recreating the same collection name must succeed cleanly.
	if _, err := mgr2.CreateCollection(meta); err != nil {
		t.Fatalf("recreate after drop: %v", err)
	}
}

func TestDropCollectionCommandWALRecoveryWithoutCheckpoint(t *testing.T) {
	t.Run("UnappliedCommandWALTailReplay", func(t *testing.T) {
		dir := t.TempDir()
		if err := saveCollectionCommandWALFormat(dir); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		meta := CollectionMeta{
			Name:    "app.ephemeral",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
		writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, meta))
		writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCatalogDropCollection, commitlog.PayloadFormatCatalogDropCollectionV1, []byte(meta.Name))
		// Idempotent replay of a second drop for an already-absent collection must still advance AppliedCommandLSN.
		writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogDropCollection, commitlog.PayloadFormatCatalogDropCollectionV1, []byte(meta.Name))

		reopen := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopen.Close() }()
		if got := reopen.State().AppliedCommandLSN; got != 3 {
			t.Fatalf("AppliedCommandLSN=%d, want 3", got)
		}
		mgr := NewCollectionManager(reopen)
		if _, err := mgr.OpenCollection(meta.Name); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("expected ErrCollectionNotFound after WAL replay drop, got %v", err)
		}
	})

	t.Run("LiveDurableDropReopenWithoutCheckpoint", func(t *testing.T) {
		dir := t.TempDir()
		if err := saveCollectionCommandWALFormat(dir); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		db := openCollectionCommandWALDB(t, dir)
		mgr := NewCollectionManager(db)
		meta := &CollectionMeta{
			Name:    "app.live_drop",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("k1"), []byte("\x05\x00\x00\x00\x00")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		dropped, err := mgr.DropCollection(meta.Name)
		if err != nil {
			t.Fatalf("DropCollection: %v", err)
		}
		if !dropped {
			t.Fatalf("expected dropped=true")
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopen := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopen.Close() }()
		mgr2 := NewCollectionManager(reopen)
		if _, err := mgr2.OpenCollection(meta.Name); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("expected ErrCollectionNotFound after reopen, got %v", err)
		}
	})
}
