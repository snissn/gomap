package collections

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestEncodePreparedColumnPublishedMeta_TMZ1CompressedEnvelope(t *testing.T) {
	// Reproduce Codex's >2 KiB compressible metadata case (3 Int64 columns with
	// 707-byte paths) and verify encodePreparedColumnPublishedMeta unwraps TMZ1,
	// patches manifest progress, and re-encodes as a valid TMZ1 envelope.
	longPrefix := strings.Repeat("segment_", 88)
	base := CollectionMeta{
		Name: "prepared_wide",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				ProfileSupport:  "benchmark-relaxed",
				Columns: []ColumnStoreColumn{
					{Name: "c1", Path: longPrefix + "c1", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "c2", Path: longPrefix + "c2", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "c3", Path: longPrefix + "c3", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}
	normalizedBase, err := normalizeCollectionMeta(base)
	if err != nil {
		t.Fatalf("normalize base: %v", err)
	}
	rawBase, err := encodeNormalizedCollectionMeta(normalizedBase)
	if err != nil {
		t.Fatalf("encode base: %v", err)
	}
	if !bytes.HasPrefix(rawBase, collectionMetaZstdMagic[:]) {
		t.Fatalf("expected TMZ1 compressed base metadata, got prefix %q (len=%d)", rawBase[:min(4, len(rawBase))], len(rawBase))
	}

	updated := copyCollectionMeta(normalizedBase)
	cfgCopy := updated.Options.ColumnStore.copy()
	id := ColumnManifestIdentity{Generation: 2, Format: columnManifestFormatTCS1, Version: columnManifestIdentityVersion, Checksum: 12345}
	cfgCopy.ActiveManifest = &id
	cfgCopy.RecoveryAuthoritativeManifest = &id
	cfgCopy.RecoveryAuthoritativeAppliedCommandLSN = 99
	updated.Options.ColumnStore = &cfgCopy
	updated, err = normalizeCollectionMeta(updated)
	if err != nil {
		t.Fatalf("normalize updated: %v", err)
	}

	published, err := encodePreparedColumnPublishedMeta(rawBase, normalizedBase, updated)
	if err != nil {
		t.Fatalf("encodePreparedColumnPublishedMeta failed on TMZ1 metadata: %v", err)
	}
	if !bytes.HasPrefix(published, collectionMetaZstdMagic[:]) {
		t.Fatalf("expected TMZ1 compressed published metadata, got len=%d", len(published))
	}
	decoded, err := decodeCollectionMeta(published)
	if err != nil {
		t.Fatalf("decodeCollectionMeta(published): %v", err)
	}
	if !sameCollectionMeta(decoded, updated) {
		t.Fatalf("decoded published metadata mismatch: got=%+v want=%+v", decoded.Options.ColumnStore, updated.Options.ColumnStore)
	}
	if decoded.Options.ColumnStore.ActiveManifest == nil || decoded.Options.ColumnStore.ActiveManifest.Generation != 2 || decoded.Options.ColumnStore.RecoveryAuthoritativeAppliedCommandLSN != 99 {
		t.Fatalf("unexpected manifest progress after decode: %+v", decoded.Options.ColumnStore)
	}
	_ = fmt.Sprint(len(published))
}
