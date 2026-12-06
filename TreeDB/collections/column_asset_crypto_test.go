package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
)

func testTCAKeyRing(t *testing.T, keyID uint32, seed byte) *crypto.StaticKeyRing {
	t.Helper()
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed + byte(i)
	}
	ring, err := crypto.NewSingleKeyRing(keyID, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	return ring
}

func testTCAFrameCipher(t *testing.T, keyID uint32, seed byte) *crypto.FrameCipher {
	t.Helper()
	fc, err := crypto.NewFrameCipher(testTCAKeyRing(t, keyID, seed))
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func testTCAAssetManagerConfig(namespace string) *ColumnAssetManagerConfig {
	return &ColumnAssetManagerConfig{
		Kind:              ColumnAssetManagerValueLogShaped,
		IsolatedNamespace: true,
		Namespace:         namespace,
	}
}

func TestColumnAssetEncryptionBlockAndManager(t *testing.T) {
	fc := testTCAFrameCipher(t, 1, 0x61)
	plain := []byte("sensitive-column-asset-block-payload-987654321")

	// Zero-overhead nil cipher path.
	same, err := SealColumnAssetBlock(nil, 1, 0, plain)
	if err != nil || !bytes.Equal(same, plain) {
		t.Fatalf("SealColumnAssetBlock(nil) = %q, %v", same, err)
	}

	// Sealed block round-trip + AAD binding.
	sealed, err := SealColumnAssetBlock(fc, 7, 4096, plain)
	if err != nil {
		t.Fatalf("SealColumnAssetBlock: %v", err)
	}
	if bytes.Contains(sealed, []byte("sensitive-column-asset")) {
		t.Fatalf("plaintext leaked in sealed .tca block")
	}
	got, err := OpenColumnAssetBlock(fc, 7, 4096, sealed)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("OpenColumnAssetBlock = %q, %v", got, err)
	}
	if _, err := OpenColumnAssetBlock(nil, 7, 4096, sealed); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("OpenColumnAssetBlock(nil) err=%v want ErrMissingKeyRing", err)
	}
	if _, err := OpenColumnAssetBlock(fc, 7, 8192, sealed); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("OpenColumnAssetBlock(wrong offset) err=%v want ErrAuthFailed", err)
	}
	if _, err := OpenColumnAssetBlock(fc, 8, 4096, sealed); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("OpenColumnAssetBlock(wrong fileID) err=%v want ErrAuthFailed", err)
	}

	// Manager round-trip via RegisterColumnAssetCipher.
	rootDir := t.TempDir()
	RegisterColumnAssetCipher(rootDir, fc)
	defer UnregisterColumnAssetCipher(rootDir)

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("enc_test_ns")
	ref, err := writeColumnPhysicalAssetToManager(rootDir, cfg, plain, 1, 1)
	if err != nil {
		t.Fatalf("writeColumnPhysicalAssetToManager: %v", err)
	}
	assetPath, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	onDisk, err := os.ReadFile(assetPath)
	if err != nil {
		t.Fatalf("ReadFile(.tca): %v", err)
	}
	if bytes.Contains(onDisk, []byte("sensitive-column-asset")) {
		t.Fatalf("plaintext leaked in .tca segment file on disk")
	}

	readBack, err := readColumnPhysicalAssetFromManager(rootDir, ref)
	if err != nil {
		t.Fatalf("readColumnPhysicalAssetFromManager: %v", err)
	}
	if !bytes.Equal(readBack, plain) {
		t.Fatalf("readBack=%q want %q", readBack, plain)
	}

	// Unregister cipher -> fail closed with ErrMissingKeyRing.
	UnregisterColumnAssetCipher(rootDir)
	if _, err := readColumnPhysicalAssetFromManager(rootDir, ref); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("read without cipher err=%v want ErrMissingKeyRing", err)
	}
}

func TestColumnAssetEncryptionBatchedAppendKindsAndReservedPayload(t *testing.T) {
	fc := testTCAFrameCipher(t, 2, 0x73)
	rootDir := t.TempDir()
	RegisterColumnAssetCipher(rootDir, fc)
	defer UnregisterColumnAssetCipher(rootDir)

	cfg := *testTypedStorageCompatibilityConfig(ColumnRetainedPayloadNone)
	cfg.AssetManager = testTCAAssetManagerConfig("enc_batch_reserved_ns")

	appender, err := newColumnPhysicalAssetSegmentAppender(rootDir, cfg, columnAssetM12ASegmentFileID)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetSegmentAppender: %v", err)
	}

	plain1 := []byte("batched-append-kind-secret-alpha-111111")
	plain2 := []byte("batched-append-kind-secret-beta-2222222")
	refs, err := appender.appendKinds([]columnPhysicalAssetAppendItem{
		{payload: plain1, kind: ColumnAssetKindTCS1PartImage, generation: 1, partID: 1},
		{payload: plain2, kind: ColumnAssetKindTCS1TypedColumnPart, generation: 1, partID: 2},
	})
	if err != nil {
		_ = appender.close()
		t.Fatalf("appendKinds: %v", err)
	}
	if len(refs) != 2 {
		_ = appender.close()
		t.Fatalf("appendKinds refs=%d want 2", len(refs))
	}

	reservedPlain := []byte("PATCHED-reserved-payload-secret-gamma-333333")
	reservedRef, err := appender.appendKindWithReservedPayload(
		int64(len(reservedPlain)),
		ColumnAssetKindTCS1TypedColumnPart,
		1,
		3,
		typedColumnPartDirectViewAssetAlignment,
		func(p *columnAssetReservedPayload) error {
			if _, err := p.Write([]byte("XXXXXXX")); err != nil {
				return err
			}
			if _, err := p.Write(reservedPlain[7:]); err != nil {
				return err
			}
			return p.Backpatch(0, reservedPlain[:7])
		},
	)
	if err != nil {
		_ = appender.close()
		t.Fatalf("appendKindWithReservedPayload: %v", err)
	}
	if err := appender.close(); err != nil {
		t.Fatalf("appender.close: %v", err)
	}

	assetPath, err := columnAssetSegmentPath(rootDir, reservedRef)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	onDisk, err := os.ReadFile(assetPath)
	if err != nil {
		t.Fatalf("ReadFile(.tca): %v", err)
	}
	for _, needle := range [][]byte{
		[]byte("batched-append-kind-secret"),
		[]byte("reserved-payload-secret"),
	} {
		if bytes.Contains(onDisk, needle) {
			t.Fatalf("plaintext %q leaked in .tca segment file on disk", needle)
		}
	}

	got1, err := readColumnPhysicalAssetFromManager(rootDir, refs[0])
	if err != nil || !bytes.Equal(got1, plain1) {
		t.Fatalf("read(refs[0]) = %q, %v; want %q", got1, err, plain1)
	}
	got2, err := readColumnPhysicalAssetFromManager(rootDir, refs[1])
	if err != nil || !bytes.Equal(got2, plain2) {
		t.Fatalf("read(refs[1]) = %q, %v; want %q", got2, err, plain2)
	}
	gotReserved, err := readColumnPhysicalAssetFromManager(rootDir, reservedRef)
	if err != nil || !bytes.Equal(gotReserved, reservedPlain) {
		t.Fatalf("read(reservedRef) = %q, %v; want %q", gotReserved, err, reservedPlain)
	}

	UnregisterColumnAssetCipher(rootDir)
	if _, err := readColumnPhysicalAssetFromManager(rootDir, reservedRef); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("read(reservedRef) without cipher err=%v want ErrMissingKeyRing", err)
	}
}

func TestColumnAssetEncryptionTypedCollectionInt64AndDictionaryQuery(t *testing.T) {
	dir := t.TempDir()
	ring := testTCAKeyRing(t, 5, 0x91)
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		EncryptionKeyRing:      ring,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open encrypted DB: %v", err)
	}
	defer func() { _ = d.Close() }()

	cfg := testTypedStorageCompatibilityConfig(ColumnRetainedPayloadFull)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "enc_events",
		Options: CollectionOptions{
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns:           cfg.Columns,
				AggregateMetadata: cfg.AggregateMetadata,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	col, err := mgr.OpenCollection("enc_events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const (
		secretTagA = "classified-dictionary-tag-alpha"
		secretTagB = "classified-dictionary-tag-beta"
		baseTimeUS = int64(1_700_000_000_000_000)
	)
	ids := make([][]byte, 24)
	docs := make([][]byte, 24)
	for i := range ids {
		tag := secretTagA
		if i%3 == 0 {
			tag = secretTagB
		}
		ids[i] = []byte(fmt.Sprintf("ev_%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"time_us":%d,"tag":%q}`, baseTimeUS+int64(i)*3_600_000_000, tag))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after insert: %v", err)
	}

	// Query dictionary column (exercises decodeColumnDictionaryCodesAssetHeader).
	dictRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "tag",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery(dict GroupCount): %v", err)
	}
	counts := make(map[string]int, len(dictRes.Groups))
	for _, g := range dictRes.Groups {
		counts[g.Key] = g.Count
	}
	if counts[secretTagA] != 16 || counts[secretTagB] != 8 {
		t.Fatalf("dict GroupCount=%v want {%s:16, %s:8}", counts, secretTagA, secretTagB)
	}

	// Query int64 column (exercises decodeColumnInt64ValuesAssetPayload).
	int64Res, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryHourCount,
		ValueColumn: "time_us",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery(int64 HourCount): %v", err)
	}
	var totalRows int
	for _, g := range int64Res.Groups {
		totalRows += g.Count
	}
	if totalRows != 24 {
		t.Fatalf("int64 HourCount totalRows=%d want 24 (groups=%+v)", totalRows, int64Res.Groups)
	}

	// Verify raw .tca segment files on disk exist and contain zero plaintext.
	var tcaCount int
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(path) != ".tca" {
			return nil
		}
		tcaCount++
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, needle := range [][]byte{
			[]byte(secretTagA),
			[]byte(secretTagB),
			[]byte("classified-dictionary-tag"),
		} {
			if bytes.Contains(raw, needle) {
				t.Fatalf("plaintext %q leaked in .tca file %s", needle, path)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
	if tcaCount == 0 {
		t.Fatalf("expected at least one .tca segment file under %s", dir)
	}
}

func TestColumnAssetEncryptionRewrite(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	ring := testTCAKeyRing(t, 4, 0x91)

	d, err := backenddb.Open(backenddb.Options{
		Dir:               dir,
		CommandWAL:        true,
		EncryptionKeyRing: ring,
	})
	if err != nil {
		t.Fatalf("Open(encrypted command WAL): %v", err)
	}
	defer func() { _ = d.Close() }()

	cfg := testTypedStorageCompatibilityConfig(ColumnRetainedPayloadFull)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "enc_rewrite_events",
		Options: CollectionOptions{
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns:           cfg.Columns,
				AggregateMetadata: cfg.AggregateMetadata,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	col, err := mgr.OpenCollection("enc_rewrite_events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("e1"), []byte("e2"), []byte("e3")}, [][]byte{
		[]byte(`{"time_us":1,"tag":"classified-rewrite-like","did":"did-secret-1"}`),
		[]byte(`{"time_us":2,"tag":"classified-rewrite-post","did":"did-secret-2"}`),
		[]byte(`{"time_us":3,"tag":"classified-rewrite-like","did":"did-secret-3"}`),
	}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	beforeRefs := columnManifestAssetRefsForCollectionM12A(t, d, col)
	if len(beforeRefs) == 0 {
		t.Fatal("manifest refs empty, test requires live physical assets")
	}

	effectiveCfg := *cfg
	effectiveCfg.AssetManager = &ColumnAssetManagerConfig{
		Kind:              ColumnAssetManagerValueLogShaped,
		IsolatedNamespace: true,
		Namespace:         beforeRefs[0].Namespace,
	}
	// 1) Direct copyColumnAssetRewriteRefs must succeed on encrypted .tca assets
	//    even though resealing uses a fresh nonce and changes ciphertext checksum.
	remap, err := col.copyColumnAssetRewriteRefs(context.Background(), effectiveCfg, beforeRefs)
	if err != nil {
		t.Fatalf("copyColumnAssetRewriteRefs(encrypted): %v", err)
	}
	func() {
		defer remap.releaseStableResources()
		if len(remap.newRefs) != len(beforeRefs) {
			t.Fatalf("copyColumnAssetRewriteRefs newRefs=%d want %d", len(remap.newRefs), len(beforeRefs))
		}
		for _, oldRef := range beforeRefs {
			newRef, ok := remap.byOldRef[oldRef]
			if !ok {
				t.Fatalf("missing remap for %+v", oldRef)
			}
			if oldRef.Length != newRef.Length {
				t.Fatalf("encrypted rewrite changed length old=%d new=%d", oldRef.Length, newRef.Length)
			}
			oldPlain, err := readColumnPhysicalAssetFromManager(d.ColumnAssetRootDir(), oldRef)
			if err != nil {
				t.Fatalf("read oldRef: %v", err)
			}
			newPlain, err := readColumnPhysicalAssetFromManager(d.ColumnAssetRootDir(), newRef)
			if err != nil {
				t.Fatalf("read newRef: %v", err)
			}
			if !bytes.Equal(oldPlain, newPlain) {
				t.Fatalf("decrypted payload mismatch after encrypted rewrite copy")
			}
		}
	}()

	// 2) Full end-to-end ColumnAssetRewrite on a mixed encrypted segment.
	candidate, err := writeColumnPhysicalAssetToManager(d.ColumnAssetRootDir(), effectiveCfg, []byte("dead-encrypted-candidate-payload"), 3, 99)
	if err != nil {
		t.Fatalf("writeColumnPhysicalAssetToManager(candidate): %v", err)
	}
	if candidate.FileID != beforeRefs[0].FileID {
		t.Fatalf("candidate file_id=%d live file_id=%d, test requires mixed segment", candidate.FileID, beforeRefs[0].FileID)
	}
	stats, err := col.ColumnAssetRewrite(context.Background(), ColumnAssetRewriteOptions{
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetRewrite(encrypted): %v", err)
	}
	if stats.RefsRemapped != len(beforeRefs) {
		t.Fatalf("ColumnAssetRewrite RefsRemapped=%d want %d", stats.RefsRemapped, len(beforeRefs))
	}

	// Verify queries still read back exact logical values after rewrite.
	res, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "tag",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery after encrypted rewrite: %v", err)
	}
	counts := make(map[string]int, len(res.Groups))
	for _, g := range res.Groups {
		counts[g.Key] = g.Count
	}
	if counts["classified-rewrite-like"] != 2 || counts["classified-rewrite-post"] != 1 {
		t.Fatalf("GroupCount after rewrite = %v want {classified-rewrite-like:2, classified-rewrite-post:1}", counts)
	}

	// Verify zero plaintext in all .tca files on disk.
	var tcaCount int
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(path) != ".tca" {
			return nil
		}
		tcaCount++
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, needle := range [][]byte{
			[]byte("classified-rewrite-like"),
			[]byte("classified-rewrite-post"),
			[]byte("did-secret-"),
		} {
			if bytes.Contains(raw, needle) {
				t.Fatalf("plaintext %q leaked in .tca file %s", needle, path)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
	if tcaCount == 0 {
		t.Fatalf("expected at least one .tca file under %s", dir)
	}
}
