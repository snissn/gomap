package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func encodeRenameTestDoc(t *testing.T, format DocumentFormat, jsonText string) []byte {
	t.Helper()
	switch format {
	case DocumentFormatTemplateV1:
		raw, err := EncodeTemplateV1DocumentJSON([]byte(jsonText))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return raw
	case DocumentFormatBSON:
		var doc bson.D
		if err := bson.UnmarshalExtJSON([]byte(jsonText), false, &doc); err != nil {
			t.Fatalf("UnmarshalExtJSON: %v", err)
		}
		raw, err := bson.Marshal(doc)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return raw
	default:
		return []byte(jsonText)
	}
}

func decodeRenameTestDocField(t *testing.T, format DocumentFormat, raw []byte, field string) any {
	t.Helper()
	var jsonBytes []byte
	switch format {
	case DocumentFormatBSON:
		var err error
		jsonBytes, err = bson.MarshalExtJSON(bson.Raw(raw), false, false)
		if err != nil {
			t.Fatalf("MarshalExtJSON: %v", err)
		}
	default:
		jsonBytes = raw
	}
	var m map[string]any
	if err := json.Unmarshal(jsonBytes, &m); err != nil {
		t.Fatalf("json.Unmarshal(%q): %v", string(jsonBytes), err)
	}
	return m[field]
}

func TestRenameCollectionMultiFormatWithSecondaryIndexes(t *testing.T) {
	formats := []DocumentFormat{
		DocumentFormatBSON,
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}
	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			opts := backenddb.Options{Dir: dir, DisableBackgroundPrune: true}
			db, err := backenddb.Open(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(db)

			srcMeta := &CollectionMeta{
				Name:    "app.users_old",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "dept_1", Field: "dept", ValueType: IndexValueString},
				},
			}
			if _, err := mgr.CreateCollection(srcMeta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			srcCol, err := mgr.OpenCollection(srcMeta.Name)
			if err != nil {
				t.Fatalf("OpenCollection src: %v", err)
			}
			doc1 := encodeRenameTestDoc(t, format, `{"name":"alice","dept":"eng"}`)
			doc2 := encodeRenameTestDoc(t, format, `{"name":"bob","dept":"sales"}`)
			if _, err := srcCol.InsertBatch([][]byte{[]byte("u1"), []byte("u2")}, [][]byte{doc1, doc2}); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			if err := mgr.RenameCollection("app.users_old", "app.users_new", false); err != nil {
				t.Fatalf("RenameCollection: %v", err)
			}

			if _, err := mgr.OpenCollection("app.users_old"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("OpenCollection old err=%v, want ErrCollectionNotFound", err)
			}

			dstCol, err := mgr.OpenCollection("app.users_new")
			if err != nil {
				t.Fatalf("OpenCollection new: %v", err)
			}
			got1, err := dstCol.Get([]byte("u1"))
			if err != nil || got1 == nil {
				t.Fatalf("Get u1: got=(%q, %v)", got1, err)
			}
			if format == DocumentFormatTemplateV1 {
				if !bytes.HasPrefix(got1, []byte("TD1D")) || !bytes.Contains(got1, []byte("alice")) {
					t.Fatalf("template-v1 u1 unexpected bytes: %q", got1)
				}
			} else if name := decodeRenameTestDocField(t, format, got1, "name"); name != "alice" {
				t.Fatalf("u1 name=%v, want alice", name)
			}

			// Verify secondary index works after rename.
			ids, err := dstCol.FindByIndex("dept_1", "eng")
			if err != nil {
				t.Fatalf("FindByIndex dept_1=eng: %v", err)
			}
			if len(ids) != 1 || !bytes.Equal(ids[0], []byte("u1")) {
				t.Fatalf("FindByIndex dept_1=eng got %q, want [u1]", ids)
			}

			// Insert another document post-rename and verify indexed read.
			doc3 := encodeRenameTestDoc(t, format, `{"name":"carol","dept":"eng"}`)
			if _, err := dstCol.Insert([]byte("u3"), doc3); err != nil {
				t.Fatalf("Insert post-rename: %v", err)
			}
			ids, err = dstCol.FindByIndex("dept_1", "eng")
			if err != nil {
				t.Fatalf("FindByIndex post-rename: %v", err)
			}
			if len(ids) != 2 {
				t.Fatalf("FindByIndex post-rename got %d ids (%q), want 2", len(ids), ids)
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
			if _, err := mgr2.OpenCollection("app.users_old"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("after reopen OpenCollection old err=%v, want ErrCollectionNotFound", err)
			}
			dstCol2, err := mgr2.OpenCollection("app.users_new")
			if err != nil {
				t.Fatalf("after reopen OpenCollection new: %v", err)
			}
			ids2, err := dstCol2.FindByIndex("dept_1", "eng")
			if err != nil {
				t.Fatalf("after reopen FindByIndex: %v", err)
			}
			if len(ids2) != 2 {
				t.Fatalf("after reopen FindByIndex got %d ids, want 2", len(ids2))
			}
		})
	}
}

func TestRenameCollectionDropTargetAndErrors(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)

	// Validation & missing source errors.
	if err := mgr.RenameCollection("", "dst", false); err == nil {
		t.Fatalf("expected error for empty from")
	}
	if err := mgr.RenameCollection("src", "", false); err == nil {
		t.Fatalf("expected error for empty to")
	}
	if err := mgr.RenameCollection("same", "same", false); err == nil {
		t.Fatalf("expected error for from == to")
	}
	if err := mgr.RenameCollection("missing", "dst", false); !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("missing source err=%v, want ErrCollectionNotFound", err)
	}

	// Create source and target with different indexes and documents.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "app.src",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{{Name: "k_1", Field: "k", ValueType: IndexValueString}},
	}); err != nil {
		t.Fatalf("CreateCollection src: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "app.dst",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{{Name: "old_idx", Field: "old", ValueType: IndexValueString}},
	}); err != nil {
		t.Fatalf("CreateCollection dst: %v", err)
	}
	srcCol, _ := mgr.OpenCollection("app.src")
	dstCol, _ := mgr.OpenCollection("app.dst")
	if _, err := srcCol.Insert([]byte("s1"), []byte(`{"k":"from_src"}`)); err != nil {
		t.Fatalf("insert src: %v", err)
	}
	if _, err := dstCol.Insert([]byte("d1"), []byte(`{"old":"from_dst"}`)); err != nil {
		t.Fatalf("insert dst: %v", err)
	}

	// dropTarget=false must fail with ErrCollectionExists and preserve both collections.
	if err := mgr.RenameCollection("app.src", "app.dst", false); !errors.Is(err, ErrCollectionExists) {
		t.Fatalf("dropTarget=false err=%v, want ErrCollectionExists", err)
	}
	if _, err := srcCol.Get([]byte("s1")); err != nil {
		t.Fatalf("src lost doc after failed rename: %v", err)
	}
	if _, err := dstCol.Get([]byte("d1")); err != nil {
		t.Fatalf("dst lost doc after failed rename: %v", err)
	}

	// dropTarget=true must overwrite target cleanly without leaking target docs or indexes.
	if err := mgr.RenameCollection("app.src", "app.dst", true); err != nil {
		t.Fatalf("RenameCollection(dropTarget=true): %v", err)
	}
	if _, err := mgr.OpenCollection("app.src"); !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("src after overwrite err=%v, want ErrCollectionNotFound", err)
	}
	newDst, err := mgr.OpenCollection("app.dst")
	if err != nil {
		t.Fatalf("OpenCollection dst after overwrite: %v", err)
	}
	if raw, err := newDst.Get([]byte("s1")); err != nil || raw == nil {
		t.Fatalf("Get s1 from overwritten dst: (%q, %v)", raw, err)
	}
	if raw, err := newDst.Get([]byte("d1")); err != nil || raw != nil {
		t.Fatalf("expected old target doc d1 to be absent after dropTarget=true rename, got (%q, %v)", raw, err)
	}
	ids, err := newDst.FindByIndex("k_1", "from_src")
	if err != nil || len(ids) != 1 || !bytes.Equal(ids[0], []byte("s1")) {
		t.Fatalf("FindByIndex k_1 got (%q, %v), want ([s1], nil)", ids, err)
	}
	if oldIDs, err := newDst.FindByIndex("old_idx", "from_dst"); err == nil && len(oldIDs) > 0 {
		t.Fatalf("expected old target index old_idx to return no results, got %q", oldIDs)
	}
	for _, idx := range newDst.Meta().Indexes {
		if idx.Name == "old_idx" {
			t.Fatalf("expected old target index old_idx to be absent from metadata, got %+v", newDst.Meta().Indexes)
		}
	}

	// Edge case: empty source overwriting non-empty target must not inherit target's old data.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "app.empty_src",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection empty_src: %v", err)
	}
	if err := mgr.RenameCollection("app.empty_src", "app.dst", true); err != nil {
		t.Fatalf("RenameCollection empty -> non-empty: %v", err)
	}
	emptyDst, err := mgr.OpenCollection("app.dst")
	if err != nil {
		t.Fatalf("OpenCollection dst after empty overwrite: %v", err)
	}
	if raw, err := emptyDst.Get([]byte("s1")); err != nil || raw != nil {
		t.Fatalf("expected s1 to be gone after empty source overwrote dst, got (%q, %v)", raw, err)
	}
}

func TestRenameCollectionDurabilityModesAndWALReplay(t *testing.T) {
	modes := []struct {
		name           string
		commandWAL     bool
		durability     backenddb.DurabilityMode
		needCheckpoint bool
	}{
		{
			name:       "command_wal_durable",
			commandWAL: true,
			durability: backenddb.DurabilityDurable,
		},
		{
			name:       "command_wal_relaxed",
			commandWAL: true,
			durability: backenddb.DurabilityWALOnRelaxed,
		},
		{
			name:           "no_wal_fast",
			commandWAL:     false,
			durability:     backenddb.DurabilityWALOffRelaxed,
			needCheckpoint: true,
		},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			dir := t.TempDir()
			if mode.commandWAL {
				if err := saveCollectionCommandWALFormat(dir); err != nil {
					t.Fatalf("saveCollectionCommandWALFormat: %v", err)
				}
			}
			opts := backenddb.Options{
				Dir:                    dir,
				Durability:             mode.durability,
				DisableBackgroundPrune: true,
			}
			db, err := backenddb.Open(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(db)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "app.live_src",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				Indexes: []IndexDefinition{{Name: "tag_1", Field: "tag", ValueType: IndexValueString}},
			}); err != nil {
				t.Fatalf("CreateCollection src: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "app.live_dst",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			}); err != nil {
				t.Fatalf("CreateCollection dst: %v", err)
			}
			srcCol, _ := mgr.OpenCollection("app.live_src")
			dstCol, _ := mgr.OpenCollection("app.live_dst")
			if _, err := srcCol.Insert([]byte("k1"), encodeRenameTestDoc(t, DocumentFormatBSON, `{"tag":"alpha","v":1}`)); err != nil {
				t.Fatalf("insert src: %v", err)
			}
			if _, err := dstCol.Insert([]byte("old"), encodeRenameTestDoc(t, DocumentFormatBSON, `{"v":999}`)); err != nil {
				t.Fatalf("insert dst: %v", err)
			}
			if err := mgr.RenameCollection("app.live_src", "app.live_dst", true); err != nil {
				t.Fatalf("RenameCollection: %v", err)
			}
			if mode.needCheckpoint {
				if err := db.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}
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
			if _, err := mgr2.OpenCollection("app.live_src"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("reopen src err=%v, want ErrCollectionNotFound", err)
			}
			reopenedDst, err := mgr2.OpenCollection("app.live_dst")
			if err != nil {
				t.Fatalf("reopen dst: %v", err)
			}
			raw, err := reopenedDst.Get([]byte("k1"))
			if err != nil || raw == nil {
				t.Fatalf("reopen Get k1: (%q, %v)", raw, err)
			}
			if tag := decodeRenameTestDocField(t, DocumentFormatBSON, raw, "tag"); tag != "alpha" {
				t.Fatalf("reopen k1 tag=%v, want alpha", tag)
			}
			if oldRaw, err := reopenedDst.Get([]byte("old")); err != nil || oldRaw != nil {
				t.Fatalf("reopen expected overwritten target doc old to be absent, got (%q, %v)", oldRaw, err)
			}
			ids, err := reopenedDst.FindByIndex("tag_1", "alpha")
			if err != nil || len(ids) != 1 || !bytes.Equal(ids[0], []byte("k1")) {
				t.Fatalf("reopen FindByIndex tag_1 got (%q, %v), want ([k1], nil)", ids, err)
			}
		})
	}

	t.Run("UnappliedCommandWALTailReplay", func(t *testing.T) {
		dir := t.TempDir()
		if err := saveCollectionCommandWALFormat(dir); err != nil {
			t.Fatalf("saveCollectionCommandWALFormat: %v", err)
		}
		srcMeta := CollectionMeta{
			Name:    "app.wal_src",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: []IndexDefinition{{Name: "k_1", Field: "k", ValueType: IndexValueString}},
		}
		dstMeta := CollectionMeta{
			Name:    "app.wal_dst",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}
		srcInsertPayload, err := commitlog.EncodeCollectionInsertBatchByIDPayload(srcMeta.Name, []commitlog.CollectionDocument{
			{ID: []byte("d1"), Document: []byte(`{"k":"v1"}`)},
		})
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload src: %v", err)
		}
		dstInsertPayload, err := commitlog.EncodeCollectionInsertBatchByIDPayload(dstMeta.Name, []commitlog.CollectionDocument{
			{ID: []byte("stale"), Document: []byte(`{"k":"old"}`)},
		})
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload dst: %v", err)
		}
		renamePayload, err := commitlog.EncodeCatalogRenameCollectionPayload(srcMeta.Name, dstMeta.Name, true)
		if err != nil {
			t.Fatalf("EncodeCatalogRenameCollectionPayload: %v", err)
		}

		writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, srcMeta))
		writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, srcInsertPayload)
		writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, dstMeta))
		writeCollectionCommandWALFrame(t, dir, 4, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, dstInsertPayload)
		writeCollectionCommandWALFrame(t, dir, 5, commitlog.CommandKindCatalogRenameCollection, commitlog.PayloadFormatCatalogRenameCollectionV1, renamePayload)
		// Idempotent replay of a second rename when source is already gone must still advance AppliedCommandLSN.
		writeCollectionCommandWALFrame(t, dir, 6, commitlog.CommandKindCatalogRenameCollection, commitlog.PayloadFormatCatalogRenameCollectionV1, renamePayload)

		reopen := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopen.Close() }()
		if got := reopen.State().AppliedCommandLSN; got != 6 {
			t.Fatalf("AppliedCommandLSN=%d, want 6", got)
		}
		mgr := NewCollectionManager(reopen)
		if _, err := mgr.OpenCollection(srcMeta.Name); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("src after WAL replay err=%v, want ErrCollectionNotFound", err)
		}
		dstCol, err := mgr.OpenCollection(dstMeta.Name)
		if err != nil {
			t.Fatalf("dst after WAL replay: %v", err)
		}
		if raw, err := dstCol.Get([]byte("d1")); err != nil || raw == nil {
			t.Fatalf("Get d1 after WAL replay: (%q, %v)", raw, err)
		}
		if raw, err := dstCol.Get([]byte("stale")); err != nil || raw != nil {
			t.Fatalf("expected stale target doc to be absent after WAL replay, got (%q, %v)", raw, err)
		}
		ids, err := dstCol.FindByIndex("k_1", "v1")
		if err != nil || len(ids) != 1 || !bytes.Equal(ids[0], []byte("d1")) {
			t.Fatalf("FindByIndex after WAL replay got (%q, %v), want ([d1], nil)", ids, err)
		}
	})
}

func TestNativeJSONManagerRenameCollection(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	if mgr.nativeJSON == nil {
		_ = owner.Close()
		t.Fatalf("expected nativeJSON manager to be active on ProfileDurable")
	}
	nm := mgr.nativeJSON

	if _, err := nm.CreateCollection(CollectionMeta{
		Name:    "native.src",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{{Name: "k_1", Field: "k", ValueType: IndexValueString}},
	}); err != nil {
		_ = owner.Close()
		t.Fatalf("CreateCollection src: %v", err)
	}
	if _, err := nm.CreateCollection(CollectionMeta{
		Name:    "native.dst",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		_ = owner.Close()
		t.Fatalf("CreateCollection dst: %v", err)
	}
	if err := nm.InsertBatch("native.src", [][]byte{[]byte("n1")}, [][]byte{[]byte(`{"k":"hello"}`)}); err != nil {
		_ = owner.Close()
		t.Fatalf("InsertBatch src: %v", err)
	}
	if err := nm.InsertBatch("native.dst", [][]byte{[]byte("stale")}, [][]byte{[]byte(`{"k":"bye"}`)}); err != nil {
		_ = owner.Close()
		t.Fatalf("InsertBatch dst: %v", err)
	}

	if err := nm.RenameCollection("native.missing", "native.dst", false); !errors.Is(err, ErrCollectionNotFound) {
		_ = owner.Close()
		t.Fatalf("missing err=%v, want ErrCollectionNotFound", err)
	}
	if err := nm.RenameCollection("native.src", "native.dst", false); !errors.Is(err, ErrCollectionExists) {
		_ = owner.Close()
		t.Fatalf("conflict err=%v, want ErrCollectionExists", err)
	}
	if err := nm.RenameCollection("native.src", "native.dst", true); err != nil {
		_ = owner.Close()
		t.Fatalf("RenameCollection(dropTarget=true): %v", err)
	}

	got, err := nm.Get("native.dst", []byte("n1"))
	if err != nil || string(got) != `{"k":"hello"}` {
		_ = owner.Close()
		t.Fatalf("Get native.dst n1 = (%q, %v), want {\"k\":\"hello\"}", got, err)
	}
	if _, err := nm.Get("native.src", []byte("n1")); err == nil {
		_ = owner.Close()
		t.Fatalf("expected Get native.src to fail after rename")
	}
	if _, err := mgr.OpenCollection("native.src"); !errors.Is(err, ErrCollectionNotFound) {
		_ = owner.Close()
		t.Fatalf("OpenCollection native.src err=%v, want ErrCollectionNotFound", err)
	}

	if err := mgr.Close(); err != nil {
		_ = owner.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	owner2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = owner2.Close() }()
	backend2, err := owner2.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopen NativeSemanticBackend: %v", err)
	}
	mgr2 := NewCollectionManager(backend2)
	defer func() { _ = mgr2.Close() }()
	if _, err := mgr2.OpenCollection("native.src"); !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("reopen native.src err=%v, want ErrCollectionNotFound", err)
	}
	dstCol, err := mgr2.OpenCollection("native.dst")
	if err != nil {
		t.Fatalf("reopen native.dst: %v", err)
	}
	if raw, err := dstCol.Get([]byte("n1")); err != nil || string(raw) != `{"k":"hello"}` {
		t.Fatalf("reopen Get n1 = (%q, %v)", raw, err)
	}
	if raw, err := dstCol.Get([]byte("stale")); err != nil || raw != nil {
		t.Fatalf("reopen expected stale doc absent, got (%q, %v)", raw, err)
	}
	ids, err := dstCol.FindByIndex("k_1", "hello")
	if err != nil || len(ids) != 1 || !bytes.Equal(ids[0], []byte("n1")) {
		t.Fatalf("reopen FindByIndex got (%q, %v), want ([n1], nil)", ids, err)
	}
}

func TestRenameCollectionRejectsColumnAndVectorCollections(t *testing.T) {
	makeTypedMeta := func(name string) CollectionMeta {
		var meta CollectionMeta
		raw := fmt.Sprintf(`{"name":%q,"options":{"document_format":"json","column_sidecars":{"columns":[{"name":"ts","path":"ts","owner":"typed_column_part","value_type":"int64"}]}}}`, name)
		if err := json.Unmarshal([]byte(raw), &meta); err != nil {
			t.Fatalf("json.Unmarshal meta: %v", err)
		}
		return meta
	}

	t.Run("LegacyManager_TypedColumn", func(t *testing.T) {
		dir := t.TempDir()
		if err := saveCollectionCommandWALFormat(dir); err != nil {
			t.Fatalf("saveCollectionCommandWALFormat: %v", err)
		}
		opts := backenddb.Options{Dir: dir, DisableBackgroundPrune: true}
		db, err := backenddb.Open(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)
		meta := makeTypedMeta("events")
		if _, err := mgr.CreateCollection(&meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("events")
		if err != nil {
			t.Fatalf("OpenCollection events: %v", err)
		}
		if _, err := col.Insert([]byte("e1"), []byte(`{"ts":42}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := mgr.RenameCollection("events", "renamed_events", false); !errors.Is(err, ErrRenameCollectionUnsupported) {
			t.Fatalf("RenameCollection err=%v, want ErrRenameCollectionUnsupported", err)
		}
		// Source collection and data must remain completely intact, and target must not exist.
		if _, err := mgr.OpenCollection("renamed_events"); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("OpenCollection renamed_events err=%v, want ErrCollectionNotFound", err)
		}
		stillOpen, err := mgr.OpenCollection("events")
		if err != nil {
			t.Fatalf("OpenCollection events after rejected rename: %v", err)
		}
		if raw, err := stillOpen.Get([]byte("e1")); err != nil || string(raw) != `{"ts":42}` {
			t.Fatalf("Get e1 after rejected rename = (%q, %v)", raw, err)
		}
	})

	t.Run("NativeJSONManager_TypedColumn", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open treedb: %v", err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()
		if mgr.nativeJSON == nil {
			t.Fatalf("expected nativeJSON manager to be active")
		}
		if _, err := mgr.nativeJSON.CreateCollection(makeTypedMeta("native_events")); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		if err := mgr.nativeJSON.InsertBatch("native_events", [][]byte{[]byte("e1")}, [][]byte{[]byte(`{"ts":99}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := mgr.nativeJSON.RenameCollection("native_events", "native_renamed", false); !errors.Is(err, ErrRenameCollectionUnsupported) {
			t.Fatalf("RenameCollection err=%v, want ErrRenameCollectionUnsupported", err)
		}
		if _, err := mgr.OpenCollection("native_renamed"); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("OpenCollection native_renamed err=%v, want ErrCollectionNotFound", err)
		}
		if got, err := mgr.nativeJSON.Get("native_events", []byte("e1")); err != nil || string(got) != `{"ts":99}` {
			t.Fatalf("Get native_events e1 after rejected rename = (%q, %v)", got, err)
		}
	})

	t.Run("VectorIndexedCollection", func(t *testing.T) {
		dir := t.TempDir()
		db, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)
		meta := &CollectionMeta{
			Name:    "vec_docs",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			VectorIndexes: []VectorIndexDefinition{
				{Name: "emb_idx", Field: "emb", Dimensions: 4, Metric: VectorMetricCosine},
			},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection vec_docs: %v", err)
		}
		if err := mgr.RenameCollection("vec_docs", "vec_docs_renamed", false); !errors.Is(err, ErrRenameCollectionUnsupported) {
			t.Fatalf("RenameCollection vec_docs err=%v, want ErrRenameCollectionUnsupported", err)
		}
		if _, err := mgr.OpenCollection("vec_docs_renamed"); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("OpenCollection vec_docs_renamed err=%v, want ErrCollectionNotFound", err)
		}
		if _, err := mgr.OpenCollection("vec_docs"); err != nil {
			t.Fatalf("OpenCollection vec_docs after rejected rename: %v", err)
		}
	})
}

func TestRenameCollectionConcurrentWithInFlightNativeCheckpoint(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	if mgr.nativeJSON == nil {
		_ = owner.Close()
		t.Fatalf("expected nativeJSON manager to be active")
	}

	var typedMeta CollectionMeta
	if err := json.Unmarshal([]byte(`{"name":"typed_anchor","options":{"document_format":"json","column_sidecars":{"columns":[{"name":"ts","path":"ts","owner":"typed_column_part","value_type":"int64"}]}}}`), &typedMeta); err != nil {
		_ = owner.Close()
		t.Fatalf("json.Unmarshal typedMeta: %v", err)
	}
	if _, err := mgr.nativeJSON.CreateCollection(typedMeta); err != nil {
		_ = owner.Close()
		t.Fatalf("CreateCollection typed_anchor: %v", err)
	}
	if _, err := mgr.nativeJSON.CreateCollection(CollectionMeta{
		Name:    "docs_src",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{{Name: "k_1", Field: "k", ValueType: IndexValueString}},
	}); err != nil {
		_ = owner.Close()
		t.Fatalf("CreateCollection docs_src: %v", err)
	}

	if err := mgr.nativeJSON.InsertBatch("typed_anchor", [][]byte{[]byte("t1")}, [][]byte{[]byte(`{"ts":1}`)}); err != nil {
		_ = owner.Close()
		t.Fatalf("InsertBatch typed_anchor: %v", err)
	}
	if err := mgr.nativeJSON.InsertBatch("docs_src",
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"k":"alpha","v":1}`), []byte(`{"k":"beta","v":2}`)},
	); err != nil {
		_ = owner.Close()
		t.Fatalf("InsertBatch docs_src: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var holdOnce sync.Once
	restore := setColumnPhysicalAssetPreparationAfterPrepareTestHook(func(ColumnPublishPreparedAssets) error {
		holdOnce.Do(func() {
			close(entered)
			<-release
		})
		return nil
	})
	defer restore()

	ckptErrCh := make(chan error, 1)
	go func() {
		ckptErrCh <- owner.Checkpoint()
	}()

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		close(release)
		_ = owner.Close()
		t.Fatalf("timed out waiting for checkpoint to pause at typed-asset preparation")
	}

	renameErrCh := make(chan error, 1)
	go func() {
		renameErrCh <- mgr.RenameCollection("docs_src", "docs_dst", false)
	}()

	// RenameCollection must wait for the in-flight checkpoint rather than racing
	// ahead while the build holds docs_src's captured rootKey.
	select {
	case err := <-renameErrCh:
		close(release)
		_ = owner.Close()
		t.Fatalf("RenameCollection completed while checkpoint was still paused (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)

	if err := <-ckptErrCh; err != nil {
		_ = owner.Close()
		t.Fatalf("first Checkpoint: %v", err)
	}
	if err := <-renameErrCh; err != nil {
		_ = owner.Close()
		t.Fatalf("RenameCollection: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		_ = owner.Close()
		t.Fatalf("second Checkpoint: %v", err)
	}
	if err := mgr.Close(); err != nil {
		_ = owner.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	owner2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = owner2.Close() }()
	backend2, err := owner2.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopen NativeSemanticBackend: %v", err)
	}
	mgr2 := NewCollectionManager(backend2)
	defer func() { _ = mgr2.Close() }()

	if _, err := mgr2.OpenCollection("docs_src"); !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("reopen docs_src err=%v, want ErrCollectionNotFound", err)
	}
	dstCol, err := mgr2.OpenCollection("docs_dst")
	if err != nil {
		t.Fatalf("reopen docs_dst: %v", err)
	}
	if raw, err := dstCol.Get([]byte("d1")); err != nil || string(raw) != `{"k":"alpha","v":1}` {
		t.Fatalf("reopen Get d1 = (%q, %v)", raw, err)
	}
	if raw, err := dstCol.Get([]byte("d2")); err != nil || string(raw) != `{"k":"beta","v":2}` {
		t.Fatalf("reopen Get d2 = (%q, %v)", raw, err)
	}
	ids, err := dstCol.FindByIndex("k_1", "alpha")
	if err != nil || len(ids) != 1 || !bytes.Equal(ids[0], []byte("d1")) {
		t.Fatalf("reopen FindByIndex got (%q, %v), want ([d1], nil)", ids, err)
	}
}
