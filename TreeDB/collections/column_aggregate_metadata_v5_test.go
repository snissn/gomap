package collections

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/minio/minlz"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/page"
)

func tcamV57101TestConfig(tb testing.TB) ColumnStoreConfig {
	tb.Helper()
	cfg, err := normalizeColumnStoreConfig("events", &ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{
			{Name: "event", Path: "commit.collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
	})
	if err != nil {
		tb.Fatalf("normalizeColumnStoreConfig: %v", err)
	}
	cfg.RecoveryAuthoritativeAppliedCommandLSN = 100
	return *cfg
}

func tcamV57101RefForBytes(cfg ColumnStoreConfig, gen, partID uint64, raw []byte) ColumnAssetRef {
	return ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1AggregateMetadata,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: gen,
		PartID:     partID,
		FileID:     1,
		Offset:     0,
		Length:     int64(len(raw)),
		Checksum:   page.Checksum(raw),
	}
}

func tcamV57101EncodeLegacyVersion(tb testing.TB, version uint16, asset columnAggregateMetadataAsset) []byte {
	tb.Helper()
	var b bytes.Buffer
	writeManifestUint32(&b, columnAggregateMetadataAssetMagic)
	writeManifestUint16(&b, version)
	writeManifestString(&b, asset.Collection)
	writeManifestString(&b, asset.Namespace)
	writeManifestUint64(&b, asset.Generation)
	writeManifestUint64(&b, asset.PartID)
	writeManifestUint64(&b, asset.AppliedCommandLSN)
	writeManifestUint64(&b, asset.SchemaHash)
	writeManifestString(&b, asset.AggregateName)
	writeManifestString(&b, asset.GroupColumn)
	writeManifestString(&b, asset.ValueColumn)
	if version >= 2 {
		writeManifestUint64(&b, uint64(len(asset.Predicates)))
		for _, predicate := range asset.Predicates {
			kind := columnPhysicalQueryPredicateKindOrDefault(predicate.Kind)
			writeManifestString(&b, predicate.Column)
			writeManifestString(&b, string(kind))
			if kind == ColumnPhysicalQueryPredicateInList {
				writeManifestUint64(&b, uint64(len(predicate.Values)))
				for _, value := range predicate.Values {
					writeManifestString(&b, value)
				}
			} else {
				writeManifestUint64(&b, 1)
				writeManifestString(&b, predicate.Value)
			}
		}
	}
	writeManifestUint64(&b, uint64(asset.Rows))
	writeManifestUint64(&b, uint64(len(asset.Entries)))
	for _, entry := range asset.Entries {
		writeManifestString(&b, entry.Group)
		if version >= 4 {
			writeManifestUint64(&b, uint64(entry.Hour))
		}
		writeManifestUint64(&b, uint64(entry.Count))
		writeManifestUint64(&b, uint64(entry.Min))
		writeManifestUint64(&b, uint64(entry.Max))
	}
	return b.Bytes()
}

func tcamV57101EncodeWithRawEnvelope(tb testing.TB, asset columnAggregateMetadataAsset, codec uint8, uncompressedLen, compressedLen uint32, payload []byte) []byte {
	tb.Helper()
	var b bytes.Buffer
	writeManifestUint32(&b, columnAggregateMetadataAssetMagic)
	writeManifestUint16(&b, columnAggregateMetadataAssetVersion)
	writeManifestString(&b, asset.Collection)
	writeManifestString(&b, asset.Namespace)
	writeManifestUint64(&b, asset.Generation)
	writeManifestUint64(&b, asset.PartID)
	writeManifestUint64(&b, asset.AppliedCommandLSN)
	writeManifestUint64(&b, asset.SchemaHash)
	writeManifestString(&b, asset.AggregateName)
	writeManifestString(&b, asset.GroupColumn)
	writeManifestString(&b, asset.ValueColumn)
	writeManifestUint64(&b, uint64(len(asset.Predicates)))
	for _, predicate := range asset.Predicates {
		kind := columnPhysicalQueryPredicateKindOrDefault(predicate.Kind)
		writeManifestString(&b, predicate.Column)
		writeManifestString(&b, string(kind))
		if kind == ColumnPhysicalQueryPredicateInList {
			writeManifestUint64(&b, uint64(len(predicate.Values)))
			for _, value := range predicate.Values {
				writeManifestString(&b, value)
			}
		} else {
			writeManifestUint64(&b, 1)
			writeManifestString(&b, predicate.Value)
		}
	}
	writeManifestUint64(&b, uint64(asset.Rows))
	writeManifestUint64(&b, uint64(len(asset.Entries)))
	_ = b.WriteByte(codec)
	writeManifestUint32(&b, uncompressedLen)
	writeManifestUint32(&b, compressedLen)
	_, _ = b.Write(payload)
	return b.Bytes()
}

func tcamV57101ParseEnvelopeOffset(tb testing.TB, raw []byte) (version uint16, codec uint8, uncompressedLen, compressedLen uint32, payloadOffset int) {
	tb.Helper()
	cur := manifestCursor{raw: raw}
	if magic := cur.u32(); magic != columnAggregateMetadataAssetMagic {
		tb.Fatalf("bad magic 0x%08x", magic)
	}
	version = cur.u16()
	cur.stringBytes()
	cur.stringBytes()
	cur.u64()
	cur.u64()
	cur.u64()
	cur.u64()
	cur.stringBytes()
	cur.stringBytes()
	cur.stringBytes()
	if version >= 2 {
		predCount := cur.u64()
		for i := uint64(0); i < predCount; i++ {
			cur.stringBytes()
			cur.stringBytes()
			valCount := cur.u64()
			for j := uint64(0); j < valCount; j++ {
				cur.stringBytes()
			}
		}
	}
	cur.u64() // rows
	cur.u64() // entryCount
	if cur.err != nil {
		tb.Fatalf("header parse failed: %v", cur.err)
	}
	if version < 5 {
		return version, 0, 0, 0, cur.pos
	}
	if len(raw)-cur.pos < tcamV5PayloadEnvelopeSize {
		tb.Fatalf("short v5 envelope: remaining=%d", len(raw)-cur.pos)
	}
	codec = raw[cur.pos]
	cur.pos++
	uncompressedLen = cur.u32()
	compressedLen = cur.u32()
	if cur.err != nil {
		tb.Fatalf("envelope parse failed: %v", cur.err)
	}
	return version, codec, uncompressedLen, compressedLen, cur.pos
}

func tcamV57101BuildDIDEntries(n int) []columnAggregateMetadataEntry {
	const baseTime = int64(1735689600000000)
	const alphabet = "abcdefghijklmnopqrstuvwxyz234567"
	entries := make([]columnAggregateMetadataEntry, n)
	var buf [32]byte
	copy(buf[:], "did:plc:")
	for i := 0; i < n; i++ {
		// Deterministic realistic base32 24-char Bluesky DID suffix.
		x := uint64(i)*0x9e3779b97f4a7c15 + 0x243f6a8885a308d3
		for j := 0; j < 24; j++ {
			buf[8+j] = alphabet[x&31]
			x = (x >> 5) ^ (x * 0x5851f42d4c957f2d)
		}
		minVal := baseTime + int64(i)*137
		delta := int64(0)
		if i%3 == 0 {
			delta = int64((i % 1024) * 1000)
		}
		entries[i] = columnAggregateMetadataEntry{
			Group: string(buf[:]),
			Hour:  0,
			Count: 1 + (i % 7),
			Min:   minVal,
			Max:   minVal + delta,
		}
	}
	return entries
}

func tcamV57101BuildQ3GroupHourEntries(groups []string) []columnAggregateMetadataEntry {
	entries := make([]columnAggregateMetadataEntry, 0, len(groups)*24)
	for gIdx, g := range groups {
		for h := 0; h < 24; h++ {
			entries = append(entries, columnAggregateMetadataEntry{
				Group: g,
				Hour:  h,
				Count: 100 + gIdx*17 + h*3,
			})
		}
	}
	return entries
}

func tcamV57101BuildQ1Entries() []columnAggregateMetadataEntry {
	return []columnAggregateMetadataEntry{
		{Group: "app.bsky.feed.like", Count: 50000},
		{Group: "app.bsky.feed.post", Count: 12000},
		{Group: "app.bsky.feed.repost", Count: 9500},
		{Group: "app.bsky.graph.follow", Count: 18000},
	}
}

func tcamV57101AssertRoundTrip(
	t *testing.T,
	cfg ColumnStoreConfig,
	asset columnAggregateMetadataAsset,
	agg ColumnAggregateMetadata,
	req ColumnPhysicalQueryRequest,
	raw []byte,
) {
	t.Helper()
	ref := tcamV57101RefForBytes(cfg, asset.Generation, asset.PartID, raw)
	got, err := decodeColumnAggregateMetadataAsset(raw, ref, cfg, asset.Collection, asset.AggregateName)
	if err != nil {
		t.Fatalf("decodeColumnAggregateMetadataAsset: %v", err)
	}
	want := asset
	if want.Entries == nil {
		want.Entries = make([]columnAggregateMetadataEntry, 0)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded asset mismatch\ngot rows=%d entries=%d\nwant rows=%d entries=%d", got.Rows, len(got.Entries), want.Rows, len(want.Entries))
	}

	acc := newColumnPhysicalQueryMetadataAccumulator(req.Kind)
	rows, entryCount, planMismatch, err := decodeColumnAggregateMetadataAssetInto(raw, ref, cfg, asset.Collection, agg, req, acc)
	if err != nil {
		t.Fatalf("decodeColumnAggregateMetadataAssetInto: %v", err)
	}
	if planMismatch {
		t.Fatalf("unexpected planMismatch=true")
	}
	if rows != asset.Rows || entryCount != len(asset.Entries) {
		t.Fatalf("streaming counts=(rows=%d, entries=%d) want=(%d, %d)", rows, entryCount, asset.Rows, len(asset.Entries))
	}
	if acc.entries != len(asset.Entries) {
		t.Fatalf("acc.entries=%d want %d", acc.entries, len(asset.Entries))
	}
}

func TestColumnAggregateMetadataV5RoundTripAndCompression(t *testing.T) {
	cfg := tcamV57101TestConfig(t)

	t.Run("v5_header_and_empty_entries", func(t *testing.T) {
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        2,
			PartID:            1,
			AppliedCommandLSN: 10,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q1_empty",
			GroupColumn:       "event",
			Rows:              0,
			Entries:           nil,
		}
		raw, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode empty v5: %v", err)
		}
		version, codec, uncompLen, compLen, payloadOff := tcamV57101ParseEnvelopeOffset(t, raw)
		if version != 5 {
			t.Fatalf("version=%d want 5", version)
		}
		if codec != tcamV5CodecRaw {
			t.Fatalf("codec=%d want %d", codec, tcamV5CodecRaw)
		}
		if uncompLen != 1 || compLen != 1 || payloadOff+1 != len(raw) {
			t.Fatalf("empty envelope uncomp=%d comp=%d off=%d len=%d", uncompLen, compLen, payloadOff, len(raw))
		}
		if size := columnAggregateMetadataEncodedSize(asset); size != len(raw) {
			t.Fatalf("columnAggregateMetadataEncodedSize=%d want exact %d", size, len(raw))
		}
		agg := ColumnAggregateMetadata{Name: "q1_empty", GroupColumn: "event", Kind: ColumnAggregateCount}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "event", AggregateMetadataName: "q1_empty"}
		tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, raw)
	})

	t.Run("group_hour_count_string_dedup", func(t *testing.T) {
		groups := []string{
			"app.bsky.feed.post",
			"app.bsky.feed.repost",
			"app.bsky.feed.like",
		}
		entries := tcamV57101BuildQ3GroupHourEntries(groups)
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        3,
			PartID:            1,
			AppliedCommandLSN: 20,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q3_group_hour",
			GroupColumn:       "event",
			ValueColumn:       "time_us",
			Rows:              10000,
			Entries:           entries,
		}
		rawV5, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode q3 v5: %v", err)
		}
		rawV4 := tcamV57101EncodeLegacyVersion(t, 4, asset)
		version, codec, uncompLen, compLen, payloadOff := tcamV57101ParseEnvelopeOffset(t, rawV5)
		if version != 5 {
			t.Fatalf("version=%d want 5", version)
		}
		// Inspect uncompressed payload to verify StringCount == 3 (deduplicated from 72 entries).
		var payload []byte
		if codec == tcamV5CodecRaw {
			payload = rawV5[payloadOff : payloadOff+int(compLen)]
		} else {
			scratch := &tcamV5DecodeScratch{}
			payload, err = decompressTCAMV5PayloadMinLZ(rawV5[payloadOff:payloadOff+int(compLen)], uncompLen, scratch)
			if err != nil {
				t.Fatalf("decompress q3 payload: %v", err)
			}
		}
		pos := 0
		stringCount, ok := readTCAMV5Uvarint(payload, &pos)
		if !ok || stringCount != uint64(len(groups)) {
			t.Fatalf("stringCount=%d ok=%v want %d", stringCount, ok, len(groups))
		}
		if len(rawV5)*3 >= len(rawV4) {
			t.Fatalf("expected >=3x reduction on Q3 GroupHourCount: v4=%d v5=%d", len(rawV4), len(rawV5))
		}
		if size := columnAggregateMetadataEncodedSize(asset); len(rawV5) > size {
			t.Fatalf("len(rawV5)=%d exceeds upper bound=%d", len(rawV5), size)
		}
		agg := ColumnAggregateMetadata{Name: "q3_group_hour", GroupColumn: "event", Column: "time_us", Kind: ColumnAggregateGroupHourCount}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", AggregateMetadataName: "q3_group_hour"}
		tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, rawV5)
	})

	t.Run("high_cardinality_10k_did_compression", func(t *testing.T) {
		entries := tcamV57101BuildDIDEntries(10_000)
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        4,
			PartID:            2,
			AppliedCommandLSN: 30,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q5_did_span",
			GroupColumn:       "did",
			ValueColumn:       "time_us",
			Rows:              40_000,
			Entries:           entries,
		}
		rawV5, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode 10k did v5: %v", err)
		}
		rawV4 := tcamV57101EncodeLegacyVersion(t, 4, asset)
		version, codec, uncompLen, compLen, _ := tcamV57101ParseEnvelopeOffset(t, rawV5)
		if version != 5 {
			t.Fatalf("version=%d want 5", version)
		}
		if codec != tcamV5CodecMinLZChunked {
			t.Fatalf("codec=%d want %d (minlz_v5_chunked)", codec, tcamV5CodecMinLZChunked)
		}
		if int(compLen) >= int(uncompLen)*9/10 {
			t.Fatalf("compressed=%d did not beat 10%% savings threshold over uncompressed=%d", compLen, uncompLen)
		}
		ratio := float64(len(rawV4)) / float64(len(rawV5))
		t.Logf("10k DID Q5 sizes: v4=%dB v5_uncompressed_payload=%dB v5_encoded=%dB ratio=%.2fx", len(rawV4), uncompLen, len(rawV5), ratio)
		if ratio < 2.0 {
			t.Fatalf("compression ratio=%.2fx want >= 2.0x (v4=%d v5=%d)", ratio, len(rawV4), len(rawV5))
		}
		agg := ColumnAggregateMetadata{Name: "q5_did_span", GroupColumn: "did", Column: "time_us", Kind: ColumnAggregateMin}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "q5_did_span"}
		tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, rawV5)
	})

	t.Run("tiny_asset_uncompressed_codec0", func(t *testing.T) {
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        5,
			PartID:            1,
			AppliedCommandLSN: 40,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q1_tiny",
			GroupColumn:       "event",
			Rows:              89500,
			Entries:           tcamV57101BuildQ1Entries(),
		}
		raw, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode tiny v5: %v", err)
		}
		version, codec, uncompLen, compLen, _ := tcamV57101ParseEnvelopeOffset(t, raw)
		if version != 5 || codec != tcamV5CodecRaw {
			t.Fatalf("version=%d codec=%d want (5, %d)", version, codec, tcamV5CodecRaw)
		}
		if uncompLen != compLen || uncompLen >= tcamV5MinCompressBytes {
			t.Fatalf("tiny payload uncomp=%d comp=%d want equal and < %d", uncompLen, compLen, tcamV5MinCompressBytes)
		}
		if size := columnAggregateMetadataEncodedSize(asset); size != len(raw) {
			t.Fatalf("unique uncompressed tiny asset encodedSize=%d want exact %d", size, len(raw))
		}
		agg := ColumnAggregateMetadata{Name: "q1_tiny", GroupColumn: "event", Kind: ColumnAggregateCount}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "event", AggregateMetadataName: "q1_tiny"}
		tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, raw)
	})

	t.Run("incompressible_payload_falls_back_to_codec0", func(t *testing.T) {
		// Construct >= 512B payload of high-entropy non-repeating bytes so MinLZ
		// cannot achieve 10% savings and adaptively selects codec=0.
		entries := make([]columnAggregateMetadataEntry, 32)
		state := uint64(0xdeadbeefcafebabe)
		nextByte := func() byte {
			state ^= state << 13
			state ^= state >> 7
			state ^= state << 17
			return byte(state)
		}
		for i := range entries {
			var g [24]byte
			for j := range g {
				g[j] = 0x21 + (nextByte() % 90)
			}
			minVal := int64(state)
			nextByte()
			maxVal := int64(state)
			entries[i] = columnAggregateMetadataEntry{
				Group: string(g[:]),
				Hour:  i % 24,
				Count: 1 + int(nextByte()),
				Min:   minVal,
				Max:   maxVal,
			}
		}
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        6,
			PartID:            1,
			AppliedCommandLSN: 45,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q5_incompressible",
			GroupColumn:       "did",
			ValueColumn:       "time_us",
			Rows:              1000,
			Entries:           entries,
		}
		raw, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode incompressible v5: %v", err)
		}
		_, codec, uncompLen, compLen, _ := tcamV57101ParseEnvelopeOffset(t, raw)
		if uncompLen < tcamV5MinCompressBytes {
			t.Fatalf("expected uncompLen >= %d, got %d", tcamV5MinCompressBytes, uncompLen)
		}
		if codec != tcamV5CodecRaw || compLen != uncompLen {
			t.Fatalf("expected fallback to codec=0 for incompressible payload, got codec=%d uncomp=%d comp=%d", codec, uncompLen, compLen)
		}
		agg := ColumnAggregateMetadata{Name: "q5_incompressible", GroupColumn: "did", Column: "time_us", Kind: ColumnAggregateMin}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "q5_incompressible"}
		tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, raw)
	})

	t.Run("multi_chunk_over_8mib_minlz_roundtrip", func(t *testing.T) {
		// Build > 8 MiB uncompressed payload (> minlz.MaxBlockSize = 8 MiB) so
		// encoder must emit >= 3 framed chunks of <= 4 MiB each.
		// 120k entries * ~80B string + entry varints ≈ 10+ MiB uncompressed.
		const count = 120_000
		prefix := "did:plc:long-namespace-prefix-for-multi-chunk-minlz-verification-"
		entries := make([]columnAggregateMetadataEntry, count)
		for i := 0; i < count; i++ {
			minVal := int64(1735689600000000) + int64(i)*1000
			entries[i] = columnAggregateMetadataEntry{
				Group: fmt.Sprintf("%s%08d", prefix, i),
				Hour:  0,
				Count: 1 + (i % 5),
				Min:   minVal,
				Max:   minVal + int64(i%500),
			}
		}
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        7,
			PartID:            3,
			AppliedCommandLSN: 50,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q5_multichunk",
			GroupColumn:       "did",
			ValueColumn:       "time_us",
			Rows:              count * 2,
			Entries:           entries,
		}
		raw, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode >8MiB v5: %v", err)
		}
		version, codec, uncompLen, compLen, payloadOff := tcamV57101ParseEnvelopeOffset(t, raw)
		if version != 5 || codec != tcamV5CodecMinLZChunked {
			t.Fatalf("version=%d codec=%d want (5, %d)", version, codec, tcamV5CodecMinLZChunked)
		}
		if int(uncompLen) <= minlz.MaxBlockSize {
			t.Fatalf("uncompLen=%d must exceed minlz.MaxBlockSize=%d to test multi-chunk framing", uncompLen, minlz.MaxBlockSize)
		}
		// Count framed chunks directly.
		compPayload := raw[payloadOff : payloadOff+int(compLen)]
		chunks := 0
		for pos := 0; pos < len(compPayload); {
			cLen := int(binary.BigEndian.Uint32(compPayload[pos:]))
			pos += 4 + cLen
			chunks++
		}
		if chunks < 3 {
			t.Fatalf("chunk count=%d want >= 3 for >8MiB payload at 4MiB chunk size", chunks)
		}
		t.Logf(">8MiB multi-chunk TCAM v5: uncomp=%dB comp=%dB chunks=%d ratio=%.2fx", uncompLen, compLen, chunks, float64(uncompLen)/float64(compLen))
		agg := ColumnAggregateMetadata{Name: "q5_multichunk", GroupColumn: "did", Column: "time_us", Kind: ColumnAggregateMin}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "q5_multichunk"}
		tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, raw)
	})

	t.Run("extreme_int64_min_max_lossless", func(t *testing.T) {
		entries := []columnAggregateMetadataEntry{
			{Group: "min_to_max", Hour: 0, Count: 2, Min: math.MinInt64, Max: math.MaxInt64},
			{Group: "max_to_min", Hour: 1, Count: 3, Min: math.MaxInt64, Max: math.MinInt64},
			{Group: "min_eq_min", Hour: 2, Count: 1, Min: math.MinInt64, Max: math.MinInt64},
			{Group: "max_eq_max", Hour: 3, Count: 1, Min: math.MaxInt64, Max: math.MaxInt64},
			{Group: "neg_one_zero", Hour: 23, Count: 5, Min: -1, Max: 0},
			{Group: "zero_neg_one", Hour: 12, Count: 4, Min: 0, Max: -1},
			{Group: "wide_signed", Hour: 7, Count: 9, Min: -1234567890123456789, Max: 1234567890123456789},
			{Group: "zero_zero", Hour: 0, Count: 1, Min: 0, Max: 0},
		}
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        8,
			PartID:            1,
			AppliedCommandLSN: 55,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q5_extremes",
			GroupColumn:       "did",
			ValueColumn:       "time_us",
			Rows:              26,
			Entries:           entries,
		}
		raw, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode extremes v5: %v", err)
		}
		agg := ColumnAggregateMetadata{Name: "q5_extremes", GroupColumn: "did", Column: "time_us", Kind: ColumnAggregateMin}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "q5_extremes"}
		tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, raw)
	})

	t.Run("backward_compat_v1_v2_v3_v4_fixtures", func(t *testing.T) {
		for _, ver := range []uint16{1, 2, 3, 4} {
			ver := ver
			t.Run(fmt.Sprintf("v%d", ver), func(t *testing.T) {
				asset := columnAggregateMetadataAsset{
					Collection:        "events",
					Namespace:         cfg.AssetManager.Namespace,
					Generation:        9,
					PartID:            uint64(ver),
					AppliedCommandLSN: 60,
					SchemaHash:        cfg.SchemaHash,
					AggregateName:     "min_time_us",
					GroupColumn:       "did",
					ValueColumn:       "time_us",
					Rows:              10,
					Entries: []columnAggregateMetadataEntry{
						{Group: "did:plc:alpha", Hour: 0, Count: 4, Min: 100, Max: 500},
						{Group: "did:plc:beta", Hour: 0, Count: 6, Min: -50, Max: 999},
					},
				}
				if ver >= 2 {
					asset.Predicates = []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					}
				}
				if ver >= 4 {
					asset.Entries[1].Hour = 19
				}
				rawLegacy := tcamV57101EncodeLegacyVersion(t, ver, asset)
				agg := ColumnAggregateMetadata{
					Name:        "min_time_us",
					GroupColumn: "did",
					Column:      "time_us",
					Kind:        ColumnAggregateMin,
					Predicates:  asset.Predicates,
				}
				req := ColumnPhysicalQueryRequest{
					Kind:                  ColumnPhysicalQueryGroupInt64Span,
					GroupColumn:           "did",
					ValueColumn:           "time_us",
					Predicates:            asset.Predicates,
					AggregateMetadataName: "min_time_us",
				}
				tcamV57101AssertRoundTrip(t, cfg, asset, agg, req, rawLegacy)
			})
		}
	})

	t.Run("header_checks_precede_payload_decompression", func(t *testing.T) {
		asset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        10,
			PartID:            1,
			AppliedCommandLSN: 65,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q5_corrupt_payload",
			GroupColumn:       "did",
			ValueColumn:       "time_us",
			Rows:              1000,
			Entries:           tcamV57101BuildDIDEntries(250),
		}
		raw, err := encodeColumnAggregateMetadataAsset(asset)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		_, codec, _, compLen, payloadOff := tcamV57101ParseEnvelopeOffset(t, raw)
		if codec != tcamV5CodecMinLZChunked {
			t.Fatalf("expected compressed codec=1, got %d", codec)
		}
		corrupt := append([]byte(nil), raw...)
		// Destroy every compressed byte so MinLZ decompression would fail if reached.
		for i := payloadOff; i < payloadOff+int(compLen); i++ {
			corrupt[i] = 0xAA
		}
		ref := tcamV57101RefForBytes(cfg, asset.Generation, asset.PartID, corrupt)
		wrongSchemaCfg := cfg
		wrongSchemaCfg.SchemaHash++
		if _, err := decodeColumnAggregateMetadataAsset(corrupt, ref, wrongSchemaCfg, asset.Collection, asset.AggregateName); err == nil || !strings.Contains(err.Error(), "schema_hash") {
			t.Fatalf("decodeColumnAggregateMetadataAsset err=%v want schema_hash mismatch before decompression", err)
		}
		agg := ColumnAggregateMetadata{Name: "q5_corrupt_payload", GroupColumn: "did", Column: "time_us", Kind: ColumnAggregateMin}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "q5_corrupt_payload"}
		if _, _, _, err := decodeColumnAggregateMetadataAssetInto(corrupt, ref, wrongSchemaCfg, asset.Collection, agg, req, nil); err == nil || !strings.Contains(err.Error(), "schema_hash") {
			t.Fatalf("decodeColumnAggregateMetadataAssetInto err=%v want schema_hash mismatch before decompression", err)
		}
		wrongColReq := req
		wrongColReq.GroupColumn = "event"
		if _, _, mismatch, err := decodeColumnAggregateMetadataAssetInto(corrupt, ref, cfg, asset.Collection, agg, wrongColReq, nil); err == nil || !mismatch {
			t.Fatalf("decodeColumnAggregateMetadataAssetInto wrong column mismatch=%v err=%v want planMismatch before decompression", mismatch, err)
		}
	})

	t.Run("fail_closed_malformed_and_adversarial", func(t *testing.T) {
		baseAsset := columnAggregateMetadataAsset{
			Collection:        "events",
			Namespace:         cfg.AssetManager.Namespace,
			Generation:        11,
			PartID:            1,
			AppliedCommandLSN: 70,
			SchemaHash:        cfg.SchemaHash,
			AggregateName:     "q5_fuzz",
			GroupColumn:       "did",
			ValueColumn:       "time_us",
			Rows:              10,
			Entries: []columnAggregateMetadataEntry{
				{Group: "did:plc:one", Hour: 2, Count: 3, Min: 10, Max: 20},
				{Group: "did:plc:two", Hour: 4, Count: 7, Min: 30, Max: 40},
			},
		}
		validRaw, err := encodeColumnAggregateMetadataAsset(baseAsset)
		if err != nil {
			t.Fatalf("encode baseAsset: %v", err)
		}
		_, _, baseUncompLen, _, basePayloadOff := tcamV57101ParseEnvelopeOffset(t, validRaw)
		validPayload := append([]byte(nil), validRaw[basePayloadOff:]...)

		// Build a valid single MinLZ chunk for baseAsset's payload.
		compBuf := make([]byte, minlz.MaxEncodedLen(len(validPayload)))
		compChunk, err := minlz.Encode(compBuf, validPayload, minlz.LevelFastestSIMD)
		if err != nil {
			t.Fatalf("minlz.Encode validPayload: %v", err)
		}
		framedChunk := binary.BigEndian.AppendUint32(nil, uint32(len(compChunk)))
		framedChunk = append(framedChunk, compChunk...)

		// Helper to build a raw v5 payload with a single crafted entry.
		makeRawPayload := func(stringCount uint64, strs []string, entriesFunc func([]byte) []byte) []byte {
			var p []byte
			p = binary.AppendUvarint(p, stringCount)
			for _, s := range strs {
				p = binary.AppendUvarint(p, uint64(len(s)))
				p = append(p, s...)
			}
			if entriesFunc != nil {
				p = entriesFunc(p)
			}
			return p
		}

		// Asset with 0 entries for string-count != 0 test.
		emptyAsset := baseAsset
		emptyAsset.Entries = nil

		// Asset with 1 entry for payload-level validation tests.
		oneAsset := baseAsset
		oneAsset.Entries = baseAsset.Entries[:1]

		badPayloadTrailing := append(append([]byte(nil), validPayload...), 0x00)
		compTrailingBuf := make([]byte, minlz.MaxEncodedLen(len(badPayloadTrailing)))
		compTrailingChunk, err := minlz.Encode(compTrailingBuf, badPayloadTrailing, minlz.LevelFastestSIMD)
		if err != nil {
			t.Fatalf("minlz.Encode trailing: %v", err)
		}
		framedTrailing := binary.BigEndian.AppendUint32(nil, uint32(len(compTrailingChunk)))
		framedTrailing = append(framedTrailing, compTrailingChunk...)

		corruptMinLZBody := append([]byte(nil), framedChunk...)
		corruptMinLZBody[len(corruptMinLZBody)-1] ^= 0xff

		cases := []struct {
			name string
			raw  []byte
		}{
			{
				name: "invalid_codec_2",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, 2, baseUncompLen, uint32(len(validPayload)), validPayload),
			},
			{
				name: "invalid_codec_255",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, 255, baseUncompLen, uint32(len(validPayload)), validPayload),
			},
			{
				name: "uncompressed_len_zero",
				raw:  tcamV57101EncodeWithRawEnvelope(t, emptyAsset, tcamV5CodecRaw, 0, 0, nil),
			},
			{
				name: "zip_bomb_over_256mib_cap",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, maxTCAMV5UncompressedPayloadBytes+1, uint32(len(framedChunk)), framedChunk),
			},
			{
				name: "zip_bomb_200mib_claimed_tiny_chunk",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, 200<<20, uint32(len(framedChunk)), framedChunk),
			},
			{
				name: "entry_count_exceeds_uncompressed_div_5",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecRaw, 9, 9, make([]byte, 9)),
			},
			{
				name: "outer_truncated_by_1",
				raw:  validRaw[:len(validRaw)-1],
			},
			{
				name: "outer_trailing_byte",
				raw:  append(append([]byte(nil), validRaw...), 0x42),
			},
			{
				name: "codec0_compressed_len_mismatch",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecRaw, baseUncompLen+1, uint32(len(validPayload)), validPayload),
			},
			{
				name: "codec1_empty_payload",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen, 0, nil),
			},
			{
				name: "codec1_truncated_chunk_header",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen, 2, []byte{0x00, 0x01}),
			},
			{
				name: "codec1_zero_chunk_len",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen, 4, []byte{0, 0, 0, 0}),
			},
			{
				name: "codec1_truncated_chunk_body",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen, uint32(len(framedChunk)-1), framedChunk[:len(framedChunk)-1]),
			},
			{
				name: "codec1_non_minlz_chunk",
				raw: func() []byte {
					junk := []byte{0, 0, 0, 8, 0xff, 0xff, 0xff, 0xff, 0xde, 0xad, 0xbe, 0xef}
					return tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen, uint32(len(junk)), junk)
				}(),
			},
			{
				name: "codec1_corrupt_minlz_body",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen, uint32(len(corruptMinLZBody)), corruptMinLZBody),
			},
			{
				name: "codec1_decoded_sum_mismatch_short",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen+1, uint32(len(framedChunk)), framedChunk),
			},
			{
				name: "codec1_decoded_sum_mismatch_over",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, baseUncompLen-1, uint32(len(framedChunk)), framedChunk),
			},
			{
				name: "empty_entries_nonzero_string_count",
				raw: func() []byte {
					p := makeRawPayload(1, []string{"a"}, nil)
					return tcamV57101EncodeWithRawEnvelope(t, emptyAsset, tcamV5CodecRaw, uint32(len(p)), uint32(len(p)), p)
				}(),
			},
			{
				name: "nonzero_entries_zero_string_count",
				raw: func() []byte {
					p := makeRawPayload(0, nil, func(b []byte) []byte {
						return append(b, 0, 0, 1, 0, 0)
					})
					return tcamV57101EncodeWithRawEnvelope(t, oneAsset, tcamV5CodecRaw, uint32(len(p)), uint32(len(p)), p)
				}(),
			},
			{
				name: "string_count_exceeds_entry_count",
				raw: func() []byte {
					p := makeRawPayload(2, []string{"a", "b"}, func(b []byte) []byte {
						return append(b, 0, 0, 1, 0, 0)
					})
					return tcamV57101EncodeWithRawEnvelope(t, oneAsset, tcamV5CodecRaw, uint32(len(p)), uint32(len(p)), p)
				}(),
			},
			{
				name: "group_idx_out_of_range",
				raw: func() []byte {
					p := makeRawPayload(1, []string{"a"}, func(b []byte) []byte {
						return append(b, 1, 0, 1, 0, 0) // groupIdx=1 >= StringCount=1
					})
					return tcamV57101EncodeWithRawEnvelope(t, oneAsset, tcamV5CodecRaw, uint32(len(p)), uint32(len(p)), p)
				}(),
			},
			{
				name: "hour_24_out_of_range",
				raw: func() []byte {
					p := makeRawPayload(1, []string{"a"}, func(b []byte) []byte {
						return append(b, 0, 24, 1, 0, 0) // hour=24
					})
					return tcamV57101EncodeWithRawEnvelope(t, oneAsset, tcamV5CodecRaw, uint32(len(p)), uint32(len(p)), p)
				}(),
			},
			{
				name: "count_zero",
				raw: func() []byte {
					p := makeRawPayload(1, []string{"a"}, func(b []byte) []byte {
						return append(b, 0, 0, 0, 0, 0) // count=0
					})
					return tcamV57101EncodeWithRawEnvelope(t, oneAsset, tcamV5CodecRaw, uint32(len(p)), uint32(len(p)), p)
				}(),
			},
			{
				name: "trailing_bytes_in_raw_payload",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecRaw, uint32(len(badPayloadTrailing)), uint32(len(badPayloadTrailing)), badPayloadTrailing),
			},
			{
				name: "trailing_bytes_in_minlz_payload",
				raw:  tcamV57101EncodeWithRawEnvelope(t, baseAsset, tcamV5CodecMinLZChunked, uint32(len(badPayloadTrailing)), uint32(len(framedTrailing)), framedTrailing),
			},
			{
				name: "truncated_string_bytes",
				raw: func() []byte {
					// StringCount=1, strLen=100, only 5 bytes follow.
					p := []byte{1, 100, 'a', 'b', 'c', 'd', 'e'}
					return tcamV57101EncodeWithRawEnvelope(t, oneAsset, tcamV5CodecRaw, uint32(len(p)), uint32(len(p)), p)
				}(),
			},
		}

		agg := ColumnAggregateMetadata{Name: "q5_fuzz", GroupColumn: "did", Column: "time_us", Kind: ColumnAggregateMin}
		req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "q5_fuzz"}

		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				ref := tcamV57101RefForBytes(cfg, baseAsset.Generation, baseAsset.PartID, tc.raw)
				if _, err := decodeColumnAggregateMetadataAsset(tc.raw, ref, cfg, baseAsset.Collection, baseAsset.AggregateName); err == nil {
					t.Fatalf("decodeColumnAggregateMetadataAsset(%s) unexpectedly succeeded", tc.name)
				}
				acc := newColumnPhysicalQueryMetadataAccumulator(req.Kind)
				if _, _, _, err := decodeColumnAggregateMetadataAssetInto(tc.raw, ref, cfg, baseAsset.Collection, agg, req, acc); err == nil {
					t.Fatalf("decodeColumnAggregateMetadataAssetInto(%s) unexpectedly succeeded", tc.name)
				}
			})
		}
	})
}

func tcamV57101CountMinLZChunks(tb testing.TB, compPayload []byte) int {
	tb.Helper()
	chunks := 0
	for pos := 0; pos < len(compPayload); {
		if len(compPayload)-pos < 4 {
			tb.Fatalf("truncated TCAM v5 minlz chunk header at pos=%d len=%d", pos, len(compPayload))
		}
		cLen := int(binary.BigEndian.Uint32(compPayload[pos:]))
		pos += 4
		if cLen <= 0 || cLen > len(compPayload)-pos {
			tb.Fatalf("invalid TCAM v5 minlz chunk length=%d at pos=%d remaining=%d", cLen, pos, len(compPayload)-pos)
		}
		pos += cLen
		chunks++
	}
	return chunks
}

func tcamV57101InspectOnDiskAssets(
	t *testing.T,
	d *backenddb.DB,
	col *Collection,
	wantCount int,
	wantCodec uint8,
	minChunks int,
	maxChunks int,
) {
	t.Helper()
	refs := aggregateMetadataRefs1786(columnManifestAssetRefsForCollectionM12A(t, d, col))
	if len(refs) != wantCount {
		t.Fatalf("on-disk aggregate metadata refs=%d want %d", len(refs), wantCount)
	}
	colCfg := *col.Meta().Options.ColumnStore
	cache, err := newColumnPhysicalAssetReadCacheWithIntegrity(d.ColumnAssetRootDir(), colCfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer func() { _ = cache.close() }()

	for i, ref := range refs {
		raw, err := cache.read(ref, nil)
		if err != nil {
			t.Fatalf("read on-disk TCAM asset[%d] ref=%+v: %v", i, ref, err)
		}
		version, codec, uncompLen, compLen, payloadOff := tcamV57101ParseEnvelopeOffset(t, raw)
		if version != 5 {
			t.Fatalf("asset[%d] version=%d want 5", i, version)
		}
		if codec != wantCodec {
			t.Fatalf("asset[%d] codec=%d want %d (uncomp=%d comp=%d)", i, codec, wantCodec, uncompLen, compLen)
		}
		if wantCodec == tcamV5CodecRaw {
			if uncompLen != compLen {
				t.Fatalf("asset[%d] raw codec uncomp=%d != comp=%d", i, uncompLen, compLen)
			}
			continue
		}
		if compLen >= uncompLen {
			t.Fatalf("asset[%d] compressed codec comp=%d >= uncomp=%d", i, compLen, uncompLen)
		}
		chunks := tcamV57101CountMinLZChunks(t, raw[payloadOff:payloadOff+int(compLen)])
		if chunks < minChunks || (maxChunks > 0 && chunks > maxChunks) {
			t.Fatalf("asset[%d] minlz chunk count=%d outside [%d, %d] (uncomp=%d comp=%d)", i, chunks, minChunks, maxChunks, uncompLen, compLen)
		}
	}
}

func tcamV57101AssertAggregateMetadataDiagnostics(t *testing.T, label string, diag ColumnPhysicalQueryDiagnostics, wantRows int) {
	t.Helper()
	if diag.StorageSource != ColumnPhysicalQueryStorageSourceAggregateMetadata || diag.FallbackReason != ColumnPhysicalQueryFallbackNone {
		t.Fatalf("%s: StorageSource=%q FallbackReason=%q want (%q, %q)", label, diag.StorageSource, diag.FallbackReason, ColumnPhysicalQueryStorageSourceAggregateMetadata, ColumnPhysicalQueryFallbackNone)
	}
	assertAggregateMetadataTypedColumnDiagnostics1786(t, diag, wantRows)
}

func tcamV57101RunDiskReopenCase(
	t *testing.T,
	rowCount int,
	didCardinality int,
	wantCodec uint8,
	minChunks int,
	maxChunks int,
	overrideChunkSize int,
) {
	t.Helper()
	prevChunkSize := tcamV5MinLZChunkSize
	if overrideChunkSize > 0 {
		tcamV5MinLZChunkSize = overrideChunkSize
		defer func() { tcamV5MinLZChunkSize = prevChunkSize }()
	}

	d := openTypedColumnInt64ScanDB(t)
	dbClosed := false
	defer func() {
		if !dbClosed {
			_ = d.Close()
		}
	}()

	cfg := testColumnStoreConfig(nil)
	cfg.Columns = []ColumnStoreColumn{
		{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "collection", Path: "collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
	}
	cfg.SortKey = nil
	cfg.AggregateMetadata = []ColumnAggregateMetadata{
		{Name: "did_count", Kind: ColumnAggregateCount, GroupColumn: "did"},
		{Name: "min_time_us", Kind: ColumnAggregateMin, GroupColumn: "did", Column: "time_us"},
		{Name: "max_time_us", Kind: ColumnAggregateMax, GroupColumn: "did", Column: "time_us"},
		{Name: "did_hour_count", Kind: ColumnAggregateGroupHourCount, GroupColumn: "did", Column: "time_us"},
	}

	col := createAggregateMetadataCollection1786(t, d, cfg)
	collectionName := col.Meta().Name

	const baseTimeUS = int64(1_735_689_600_000_000)
	collectionsList := []string{
		"app.bsky.feed.post",
		"app.bsky.feed.like",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
	}
	ids := make([][]byte, rowCount)
	docs := make([][]byte, rowCount)
	for i := 0; i < rowCount; i++ {
		ids[i] = []byte(fmt.Sprintf("evt_%06d", i))
		didIdx := i % didCardinality
		hour := ((i / didCardinality) + (didIdx % 5)) % 24
		ts := baseTimeUS + int64(hour)*columnPhysicalQueryHourUS + int64(i*137)
		coll := collectionsList[i%len(collectionsList)]
		did := fmt.Sprintf("did:plc:tcamv5reopen%012d", didIdx)
		docs[i] = []byte(fmt.Sprintf(`{"did":"%s","time_us":%d,"kind":"commit","collection":"%s"}`, did, ts, coll))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	tcamV57101InspectOnDiskAssets(t, d, col, len(cfg.AggregateMetadata), wantCodec, minChunks, maxChunks)

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	dir := d.Dir()
	if err := d.Close(); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}
	dbClosed = true

	// Restore default chunk size before reopen so decoding proves independence
	// from encoder chunk-size configuration.
	tcamV5MinLZChunkSize = prevChunkSize

	reopened, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("reopen DB: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection(collectionName)
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}

	tcamV57101InspectOnDiskAssets(t, reopened, reopenedCol, len(cfg.AggregateMetadata), wantCodec, minChunks, maxChunks)

	queries := []struct {
		name string
		req  ColumnPhysicalQueryRequest
	}{
		{
			name: "count",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           "did",
				AggregateMetadataName: "did_count",
			},
		},
		{
			name: "min",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupMinInt64,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "min_time_us",
			},
		},
		{
			name: "max",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupMaxInt64,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "max_time_us",
			},
		},
		{
			name: "span",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupInt64Span,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "min_time_us",
			},
		},
		{
			name: "group_hour_count",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupHourCount,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "did_hour_count",
			},
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			scanReq := tc.req
			scanReq.AggregateMetadataName = ""
			scanRes, err := reopenedCol.RunColumnPhysicalQuery(scanReq)
			if err != nil {
				t.Fatalf("baseline scan RunColumnPhysicalQuery(%s): %v", tc.name, err)
			}
			if scanRes.Diagnostics.StorageSource == ColumnPhysicalQueryStorageSourceAggregateMetadata || scanRes.Diagnostics.RowsScanned != rowCount {
				t.Fatalf("baseline scan diagnostics=%+v want full scan over %d rows", scanRes.Diagnostics, rowCount)
			}

			metaRes, err := reopenedCol.RunColumnPhysicalQuery(tc.req)
			if err != nil {
				t.Fatalf("reopened metadata RunColumnPhysicalQuery(%s): %v", tc.name, err)
			}
			if !reflect.DeepEqual(metaRes.Groups, scanRes.Groups) {
				t.Fatalf("reopened RunColumnPhysicalQuery(%s) groups mismatch: got %d groups want %d groups", tc.name, len(metaRes.Groups), len(scanRes.Groups))
			}
			tcamV57101AssertAggregateMetadataDiagnostics(t, "reopened direct "+tc.name, metaRes.Diagnostics, rowCount)

			runner, err := reopenedCol.PrepareColumnPhysicalQuery(tc.req)
			if err != nil {
				t.Fatalf("reopened PrepareColumnPhysicalQuery(%s): %v", tc.name, err)
			}
			defer func() { _ = runner.Close() }()
			for run := 0; run < 2; run++ {
				prepRes, err := runner.Run()
				if err != nil {
					t.Fatalf("reopened prepared Run(%s, run=%d): %v", tc.name, run, err)
				}
				if !reflect.DeepEqual(prepRes.Groups, scanRes.Groups) {
					t.Fatalf("reopened prepared Run(%s, run=%d) groups mismatch: got %d groups want %d groups", tc.name, run, len(prepRes.Groups), len(scanRes.Groups))
				}
				tcamV57101AssertAggregateMetadataDiagnostics(t, fmt.Sprintf("reopened prepared %s run %d", tc.name, run), prepRes.Diagnostics, rowCount)
			}
		})
	}
}

func TestColumnAggregateMetadataV5DiskReopenRawCompressedAndMultiChunk(t *testing.T) {
	t.Run("raw_codec0", func(t *testing.T) {
		tcamV57101RunDiskReopenCase(t, 16, 4, tcamV5CodecRaw, 0, 0, 0)
	})

	t.Run("compressed_single_chunk_codec1", func(t *testing.T) {
		tcamV57101RunDiskReopenCase(t, 750, 500, tcamV5CodecMinLZChunked, 1, 1, 0)
	})

	t.Run("compressed_multi_chunk_codec1", func(t *testing.T) {
		tcamV57101RunDiskReopenCase(t, 1200, 1000, tcamV5CodecMinLZChunked, 3, 0, 4096)
	})
}

func BenchmarkColumnAggregateMetadataV5Encoding(b *testing.B) {
	cfg := tcamV57101TestConfig(b)

	type benchDataset struct {
		name  string
		asset columnAggregateMetadataAsset
		agg   ColumnAggregateMetadata
		req   ColumnPhysicalQueryRequest
	}
	datasets := []benchDataset{
		{
			name: "HighCard10k_Q5",
			asset: columnAggregateMetadataAsset{
				Collection:        "events",
				Namespace:         cfg.AssetManager.Namespace,
				Generation:        1,
				PartID:            1,
				AppliedCommandLSN: 10,
				SchemaHash:        cfg.SchemaHash,
				AggregateName:     "q5_did_span",
				GroupColumn:       "did",
				ValueColumn:       "time_us",
				Rows:              40_000,
				Entries:           tcamV57101BuildDIDEntries(10_000),
			},
			agg: ColumnAggregateMetadata{Name: "q5_did_span", GroupColumn: "did", Column: "time_us", Kind: ColumnAggregateMin},
			req: ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "q5_did_span"},
		},
		{
			name: "LowCard_Q1",
			asset: columnAggregateMetadataAsset{
				Collection:        "events",
				Namespace:         cfg.AssetManager.Namespace,
				Generation:        1,
				PartID:            2,
				AppliedCommandLSN: 10,
				SchemaHash:        cfg.SchemaHash,
				AggregateName:     "q1_event_count",
				GroupColumn:       "event",
				Rows:              89_500,
				Entries:           tcamV57101BuildQ1Entries(),
			},
			agg: ColumnAggregateMetadata{Name: "q1_event_count", GroupColumn: "event", Kind: ColumnAggregateCount},
			req: ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "event", AggregateMetadataName: "q1_event_count"},
		},
		{
			name: "LowCard_Q3_GroupHour",
			asset: columnAggregateMetadataAsset{
				Collection:        "events",
				Namespace:         cfg.AssetManager.Namespace,
				Generation:        1,
				PartID:            3,
				AppliedCommandLSN: 10,
				SchemaHash:        cfg.SchemaHash,
				AggregateName:     "q3_group_hour",
				GroupColumn:       "event",
				ValueColumn:       "time_us",
				Rows:              20_000,
				Entries:           tcamV57101BuildQ3GroupHourEntries([]string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}),
			},
			agg: ColumnAggregateMetadata{Name: "q3_group_hour", GroupColumn: "event", Column: "time_us", Kind: ColumnAggregateGroupHourCount},
			req: ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", AggregateMetadataName: "q3_group_hour"},
		},
	}

	for _, ds := range datasets {
		ds := ds
		rawV4 := tcamV57101EncodeLegacyVersion(b, 4, ds.asset)
		rawV5, err := encodeColumnAggregateMetadataAsset(ds.asset)
		if err != nil {
			b.Fatalf("encode v5 %s: %v", ds.name, err)
		}
		refV4 := tcamV57101RefForBytes(cfg, ds.asset.Generation, ds.asset.PartID, rawV4)
		refV5 := tcamV57101RefForBytes(cfg, ds.asset.Generation, ds.asset.PartID, rawV5)

		b.Run(ds.name+"/v4_encode", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out := tcamV57101EncodeLegacyVersion(b, 4, ds.asset)
				if len(out) != len(rawV4) {
					b.Fatalf("unexpected v4 length %d", len(out))
				}
			}
			b.ReportMetric(float64(len(rawV4)), "encoded_bytes")
		})

		b.Run(ds.name+"/v5_encode", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := encodeColumnAggregateMetadataAsset(ds.asset)
				if err != nil {
					b.Fatalf("encode v5: %v", err)
				}
				if len(out) != len(rawV5) {
					b.Fatalf("unexpected v5 length %d", len(out))
				}
			}
			b.ReportMetric(float64(len(rawV5)), "encoded_bytes")
		})

		b.Run(ds.name+"/v4_decode_into", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				acc := newColumnPhysicalQueryMetadataAccumulator(ds.req.Kind)
				if _, _, _, err := decodeColumnAggregateMetadataAssetInto(rawV4, refV4, cfg, ds.asset.Collection, ds.agg, ds.req, acc); err != nil {
					b.Fatalf("decode v4: %v", err)
				}
			}
			b.ReportMetric(float64(len(rawV4)), "encoded_bytes")
		})

		b.Run(ds.name+"/v5_decode_into", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				acc := newColumnPhysicalQueryMetadataAccumulator(ds.req.Kind)
				if _, _, _, err := decodeColumnAggregateMetadataAssetInto(rawV5, refV5, cfg, ds.asset.Collection, ds.agg, ds.req, acc); err != nil {
					b.Fatalf("decode v5: %v", err)
				}
			}
			b.ReportMetric(float64(len(rawV5)), "encoded_bytes")
		})
	}
}
