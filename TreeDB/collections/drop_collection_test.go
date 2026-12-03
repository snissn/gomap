package collections

import (
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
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
