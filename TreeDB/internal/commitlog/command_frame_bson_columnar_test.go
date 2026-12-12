package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func makeBSONColumnarTestDocs(t *testing.T, n int) []CollectionDocument {
	t.Helper()
	cities := []string{"austin", "boston", "chicago", "denver", "miami", "seattle", "newyork", "atlanta"}
	docs := make([]CollectionDocument, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("doc-%08d", i)
		oid := bson.ObjectID{byte(i), byte(i >> 8), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		dec, _ := bson.ParseDecimal128(fmt.Sprintf("%d.%02d", i, i%100))
		d := bson.D{
			{Key: "_id", Value: id},
			{Key: "email", Value: fmt.Sprintf("user-%08d@example.com", i)},
			{Key: "city", Value: cities[i%len(cities)]},
			{Key: "age", Value: int64(18 + (i % 70))},
			{Key: "rank", Value: int32(i)},
			{Key: "active", Value: i%2 == 0},
			{Key: "score", Value: float64(i%1000) / 10.0},
			{Key: "oid", Value: oid},
			{Key: "bin", Value: bson.Binary{Subtype: 0x04, Data: []byte(fmt.Sprintf("b%04d", i%1024))}},
			{Key: "dt", Value: bson.DateTime(1700000000000 + int64(i)*1000)},
			{Key: "ts", Value: bson.Timestamp{T: uint32(1700000000 + i), I: 1}},
			{Key: "nilv", Value: nil},
			{Key: "dec", Value: dec},
			{Key: "tags", Value: bson.A{cities[i%len(cities)], fmt.Sprintf("bucket-%02d", i%32)}},
			{Key: "profile", Value: bson.D{{Key: "rank", Value: int32(i % 1000)}, {Key: "bio", Value: "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}},
			{Key: "payload", Value: fmt.Sprintf("record-%08d-%s-payload-padding-0123456789", i, cities[i%len(cities)])},
		}
		for k := 3; k < 20; k++ {
			d = append(d, bson.E{
				Key:   fmt.Sprintf("idx_f%02d", k),
				Value: fmt.Sprintf("v%02d-%08d", k, (i*31+k*17)%100000),
			})
		}
		raw, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("bson.Marshal(%d): %v", i, err)
		}
		docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
	}
	return docs
}

func TestCollectionBatchBSONColumnarV7AndV6RoundTripAndExactBytes(t *testing.T) {
	for _, count := range []int{256, 600} {
		t.Run(fmt.Sprintf("n=%d", count), func(t *testing.T) {
			docs := makeBSONColumnarTestDocs(t, count)
			rawV1, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
			if err != nil {
				t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
			}
			v4 := encodeCollectionInsertBatchZstdTo(nil, rawV1, len(rawV1))

			// Default encoder emits v7 (BSON-columnar MinLZ SIMD).
			dst := make([]byte, 0, len(rawV1)+64)
			compV7, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(dst, "orders", docs)
			if err != nil {
				t.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
			}
			if got := binary.LittleEndian.Uint16(compV7[:2]); got != collectionBatchPayloadVersionBSONColumnarMinLZ {
				t.Fatalf("payload version=%d want %d (v7 BSON-columnar MinLZ)", got, collectionBatchPayloadVersionBSONColumnarMinLZ)
			}
			if len(compV7) >= len(rawV1)/2 {
				t.Fatalf("expected v7 BSON-columnar (%d B) to achieve >2x compression vs raw (%d B)", len(compV7), len(rawV1))
			}

			// v6 (BSON-columnar Zstd) remains supported for encode fallback and replay compatibility.
			compV6, ok := tryEncodeCollectionInsertBatchBSONColumnarZstdTo(nil, "orders", docs, len(rawV1))
			if !ok {
				t.Fatalf("tryEncodeCollectionInsertBatchBSONColumnarZstdTo returned ok=false")
			}
			if got := binary.LittleEndian.Uint16(compV6[:2]); got != collectionBatchPayloadVersionBSONColumnarZstd {
				t.Fatalf("v6 version=%d want %d", got, collectionBatchPayloadVersionBSONColumnarZstd)
			}
			if len(compV6) >= len(v4) {
				t.Fatalf("expected v6 BSON-columnar (%d B) to be smaller than v4 Zstd (%d B)", len(compV6), len(v4))
			}

			for _, tc := range []struct {
				name string
				buf  []byte
			}{
				{name: "v7", buf: compV7},
				{name: "v6", buf: compV6},
			} {
				if err := validateCollectionInsertBatchByIDPayload(tc.buf); err != nil {
					t.Fatalf("validateCollectionInsertBatchByIDPayload(%s): %v", tc.name, err)
				}
				decoded, err := DecodeCollectionInsertBatchByIDPayload(tc.buf)
				if err != nil {
					t.Fatalf("DecodeCollectionInsertBatchByIDPayload(%s): %v", tc.name, err)
				}
				if decoded.Collection != "orders" || len(decoded.Documents) != len(docs) {
					t.Fatalf("%s decoded collection=%q len=%d want orders/%d", tc.name, decoded.Collection, len(decoded.Documents), len(docs))
				}
				for i := range docs {
					if !bytes.Equal(decoded.Documents[i].ID, docs[i].ID) {
						t.Fatalf("%s doc[%d] ID mismatch: got %q want %q", tc.name, i, decoded.Documents[i].ID, docs[i].ID)
					}
					if !bytes.Equal(decoded.Documents[i].Document, docs[i].Document) {
						t.Fatalf("%s doc[%d] BSON byte mismatch (got len=%d want len=%d)", tc.name, i, len(decoded.Documents[i].Document), len(docs[i].Document))
					}
				}
			}
		})
	}
}

func TestCollectionBatchBSONColumnarV6FallbackOnHeterogeneousOrNestedOrJSON(t *testing.T) {
	// 1. Heterogeneous BSON (different field in last doc) -> falls back to v4 Zstd.
	docs := makeBSONColumnarTestDocs(t, 128)
	extraDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "doc-99999999"}, {Key: "other", Value: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	docs[len(docs)-1] = CollectionDocument{ID: []byte("doc-99999999"), Document: extraDoc}
	comp, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "orders", docs)
	if err != nil {
		t.Fatalf("heterogeneous encode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(comp[:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("heterogeneous version=%d want %d (v4 fallback)", got, collectionBatchPayloadVersionZstd)
	}
	decoded, err := DecodeCollectionInsertBatchByIDPayload(comp)
	if err != nil || len(decoded.Documents) != len(docs) || !bytes.Equal(decoded.Documents[len(docs)-1].Document, extraDoc) {
		t.Fatalf("heterogeneous decode failed: err=%v len=%d", err, len(decoded.Documents))
	}

	// 2. Unsupported BSON type (Regex 0x0B) -> falls back cleanly to v4 Zstd.
	regexDocs := make([]CollectionDocument, 256)
	for i := range regexDocs {
		id := fmt.Sprintf("r-%06d", i)
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "pattern", Value: bson.Regex{Pattern: "^foo.*", Options: "i"}},
			{Key: "body", Value: fmt.Sprintf("regex-payload-padding-0123456789-%06d", i)},
		})
		if err != nil {
			t.Fatal(err)
		}
		regexDocs[i] = CollectionDocument{ID: []byte(id), Document: raw}
	}
	compRegex, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "regex", regexDocs)
	if err != nil {
		t.Fatalf("regex encode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(compRegex[:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("regex version=%d want %d (v4 fallback)", got, collectionBatchPayloadVersionZstd)
	}
}

func TestCollectionBatchBSONColumnarV7AndV6RejectCorruptionFailClosed(t *testing.T) {
	docs := makeBSONColumnarTestDocs(t, 64)
	rawV1, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
	if err != nil {
		t.Fatal(err)
	}
	compV7, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "orders", docs)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint16(compV7[:2]); got != collectionBatchPayloadVersionBSONColumnarMinLZ {
		t.Fatalf("v7 version=%d want 7", got)
	}
	compV6, ok := tryEncodeCollectionInsertBatchBSONColumnarZstdTo(nil, "orders", docs, len(rawV1))
	if !ok || binary.LittleEndian.Uint16(compV6[:2]) != collectionBatchPayloadVersionBSONColumnarZstd {
		t.Fatalf("expected valid v6 payload")
	}

	for _, tc := range []struct {
		name string
		comp []byte
	}{
		{name: "v7", comp: compV7},
		{name: "v6", comp: compV6},
	} {
		// Truncated header
		if _, err := DecodeCollectionInsertBatchByIDPayload(tc.comp[:4]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s truncated header err=%v want ErrCorrupt", tc.name, err)
		}
		// Too-small UncompressedLen (< 12)
		tooSmall := append([]byte(nil), tc.comp...)
		binary.LittleEndian.PutUint32(tooSmall[2:6], 11)
		if _, err := DecodeCollectionInsertBatchByIDPayload(tooSmall); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s small uncompressedLen err=%v want ErrCorrupt", tc.name, err)
		}
		if err := validateCollectionInsertBatchByIDPayload(tooSmall); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s validate small uncompressedLen err=%v want ErrCorrupt", tc.name, err)
		}
		// Oversized UncompressedLen (> 128 MiB) -> ErrRecordTooLarge
		tooBig := append([]byte(nil), tc.comp...)
		binary.LittleEndian.PutUint32(tooBig[2:6], uint32(collectionBatchS2MaxDecodedBytes+1))
		if _, err := DecodeCollectionInsertBatchByIDPayload(tooBig); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("%s oversized uncompressedLen err=%v want ErrRecordTooLarge", tc.name, err)
		}
		if err := validateCollectionInsertBatchByIDPayload(tooBig); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("%s validate oversized uncompressedLen err=%v want ErrRecordTooLarge", tc.name, err)
		}
		// Corrupted compressed body
		badBody := append([]byte(nil), tc.comp...)
		badBody[len(badBody)-1] ^= 0xff
		if _, err := DecodeCollectionInsertBatchByIDPayload(badBody); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s corrupted body err=%v want ErrCorrupt", tc.name, err)
		}
		if err := validateCollectionInsertBatchByIDPayload(badBody); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s validate corrupted body err=%v want ErrCorrupt", tc.name, err)
		}
	}
	// v7 UncompressedLen > minlz.MaxBlockSize (8 MiB) -> ErrCorrupt before allocation.
	overBlock := append([]byte(nil), compV7...)
	binary.LittleEndian.PutUint32(overBlock[2:6], uint32((8<<20)+1))
	if _, err := DecodeCollectionInsertBatchByIDPayload(overBlock); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("v7 over MaxBlockSize decode err=%v want ErrCorrupt", err)
	}
	if err := validateCollectionInsertBatchByIDPayload(overBlock); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("v7 over MaxBlockSize validate err=%v want ErrCorrupt", err)
	}
	// Corrupted inner version
	badInner := make([]byte, 32)
	binary.LittleEndian.PutUint16(badInner[0:2], 99)
	if _, _, err := decodeCollectionInsertBatchBSONColumnarToRaw(badInner); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad inner version err=%v want ErrCorrupt", err)
	}
	if err := validateCollectionInsertBatchBSONColumnar(badInner); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validate bad inner version err=%v want ErrCorrupt", err)
	}

	// Inflated DocumentCount in a tiny body must fail closed BEFORE allocating.
	inflated := make([]byte, 0, 32)
	inflated = binary.LittleEndian.AppendUint16(inflated, collectionBatchBSONColumnarInnerVersion)
	inflated = binary.LittleEndian.AppendUint32(inflated, 1)          // colLen
	inflated = binary.LittleEndian.AppendUint32(inflated, 0x7fffffff) // huge docCount
	inflated = binary.LittleEndian.AppendUint16(inflated, 1)          // fieldCount
	inflated = append(inflated, 'c')                                  // collection
	inflated = append(inflated, 0x08)                                 // bool field
	inflated = binary.LittleEndian.AppendUint16(inflated, 1)          // keyLen
	inflated = append(inflated, 'a')                                  // key
	if _, _, err := decodeCollectionInsertBatchBSONColumnarToRaw(inflated); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("inflated docCount decode err=%v want ErrCorrupt", err)
	}
	if err := validateCollectionInsertBatchBSONColumnar(inflated); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("inflated docCount validate err=%v want ErrCorrupt", err)
	}
}
