package collections

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestEncodeCollectionMetaEnvelope_RejectsOversized(t *testing.T) {
	oversized := bytes.Repeat([]byte("x"), collectionMetaZstdMaxDecodedBytes+1)
	if _, err := encodeCollectionMetaEnvelope(oversized); err == nil {
		t.Fatal("expected error for metadata exceeding collectionMetaZstdMaxDecodedBytes")
	}
}

func TestEncodePreparedColumnPublishedMeta_TMZ1CompressedEnvelope(t *testing.T) {
	// Reproduce >2 KiB compressible metadata (3 Int64 columns with 707-byte
	// paths) and verify encodePreparedColumnPublishedMeta unwraps TMZ1, patches
	// manifest progress, and re-encodes as a valid TMZ1 envelope.
	longPrefix := strings.Repeat("segment_", 88)
	rawOpts, err := json.Marshal(map[string]any{
		"document_format": "json",
		"primary_layout":  "column_shredded",
		"column_store": map[string]any{
			"enabled":          true,
			"retained_payload": "non-column",
			"profile_support":  "benchmark-relaxed",
			"columns": []map[string]any{
				{"name": "c1", "path": longPrefix + "c1", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "c2", "path": longPrefix + "c2", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "c3", "path": longPrefix + "c3", "value_type": "int64", "owner": "typed_column_part"},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal opts: %v", err)
	}
	var opts CollectionOptions
	if err := json.Unmarshal(rawOpts, &opts); err != nil {
		t.Fatalf("unmarshal opts: %v", err)
	}
	normalizedBase, err := normalizeCollectionMeta(CollectionMeta{Name: "prepared_wide", Options: opts})
	if err != nil {
		t.Fatalf("normalize base: %v", err)
	}
	rawBase, err := encodeNormalizedCollectionMeta(normalizedBase)
	if err != nil {
		t.Fatalf("encode base: %v", err)
	}
	if !bytes.HasPrefix(rawBase, collectionMetaZstdMagic[:]) {
		t.Fatalf("expected TMZ1 compressed base metadata, got len=%d", len(rawBase))
	}

	// Build updated metadata with manifest progress via JSON round-trip.
	plainBase, err := decodeCollectionMetaEnvelope(rawBase)
	if err != nil {
		t.Fatalf("unwrap base: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(plainBase, &doc); err != nil {
		t.Fatalf("unmarshal plainBase: %v", err)
	}
	optsMap := doc["options"].(map[string]any)
	csMap := optsMap["column_store"].(map[string]any)
	manifest := map[string]any{
		"generation": 2,
		"format":     columnManifestFormatTCS1,
		"version":    columnManifestIdentityVersion,
		"checksum":   12345,
	}
	csMap["active_manifest"] = manifest
	csMap["recovery_authoritative_manifest"] = manifest
	csMap["recovery_authoritative_applied_command_lsn"] = 99
	updatedJSON, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal updated: %v", err)
	}
	updated, err := decodeCollectionMeta(updatedJSON)
	if err != nil {
		t.Fatalf("decode updated: %v", err)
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
		t.Fatalf("decoded published metadata mismatch")
	}
}
