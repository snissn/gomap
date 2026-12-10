package collections

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
)

func makeCollectionsAutoCodecNumericBlock(size int) []byte {
	out := make([]byte, size)
	state := uint64(0x5555555512345679)
	for off := 0; off < size; {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		code := uint32(state)
		run := 3 + int((state>>32)&7)
		for k := 0; k < run && off+4 <= size; k++ {
			binary.LittleEndian.PutUint32(out[off:off+4], code)
			off += 4
		}
	}
	return out
}

func makeCollectionsAutoCodecLogBodyBlock(size int) []byte {
	templates := []string{
		`{"level":"info","service":"checkout-api","region":"us-east-1","event":"order.authorized","payment_provider":"stripe","currency":"USD","retry_count":%d,"latency_ms":%d,"message":"Successfully authorized customer payment intent after fraud score verification and inventory reservation check."}`,
		`{"level":"warn","service":"search-gateway","region":"eu-central-1","event":"query.slow_shard","index":"catalog_products_v4","shards_queried":16,"retry_count":%d,"latency_ms":%d,"message":"Shard range scan exceeded soft deadline budget while merging scored postings from cold object store tier."}`,
		`{"level":"error","service":"feed-ingester","region":"us-west-2","event":"stream.backpressure","partition":"firehose-%d","queue_depth":%d,"message":"Consumer checkpoint lag crossed high watermark threshold; pausing upstream partition fetch until memtable flush completes."}`,
		`{"level":"info","service":"profile-hydrator","region":"ap-northeast-1","event":"cache.refresh","namespace":"actor_profiles","batch_size":%d,"latency_ms":%d,"message":"Hydrated cold profile batch from durable columnar projection and published updated read-through cache entries."}`,
		`{"level":"warn","service":"billing-worker","region":"us-east-1","event":"invoice.retry","provider":"adyen","attempt":%d,"latency_ms":%d,"message":"Transient gateway timeout while capturing recurring subscription invoice; scheduled exponential backoff retry job."}`,
		`{"level":"info","service":"relay-dispatch","region":"eu-west-1","event":"webhook.delivered","subscriber":"partner-sync","status_code":200,"attempt":%d,"latency_ms":%d,"message":"Delivered signed webhook event envelope over pooled TLS connection with strict idempotency header verification."}`,
		`{"level":"debug","service":"catalog-indexer","region":"us-west-2","event":"segment.sealed","generation":%d,"rows":%d,"message":"Sealed immutable columnar part image with dictionary encoding, zone-map bounds, and adaptive block compression."}`,
		`{"level":"error","service":"session-router","region":"sa-east-1","event":"auth.token_expired","issuer":"identity-core","skew_ms":%d,"latency_ms":%d,"message":"Rejected bearer access token whose expiration timestamp preceded clock skew tolerance window during edge handoff."}`,
		`{"level":"info","service":"ledger-sync","region":"us-east-1","event":"checkpoint.committed","epoch":%d,"bytes_written":%d,"message":"Persisted atomic manifest root pointer and verified write-ahead log replay checksum across all active shards."}`,
		`{"level":"warn","service":"edge-proxy","region":"eu-central-1","event":"rate_limit.triggered","bucket":"tenant-burst","remaining":%d,"latency_ms":%d,"message":"Applied token bucket throttling to high-volume API client and attached Retry-After response header metadata."}`,
		`{"level":"info","service":"media-transcoder","region":"us-west-2","event":"blob.uploaded","codec":"av1","frame_count":%d,"latency_ms":%d,"message":"Uploaded content-addressed media segments to regional object storage with verified SHA-256 digest manifest."}`,
		`{"level":"info","service":"metrics-collector","region":"ap-northeast-1","event":"rollup.flushed","series":%d,"latency_ms":%d,"message":"Flushed one-minute histogram rollups to compressed time-series blocks without triggering write amplification."}`,
	}
	var buf bytes.Buffer
	buf.Grow(size + 512)
	for i := 0; buf.Len() < size; i++ {
		fmt.Fprintf(&buf, templates[i%len(templates)]+"\n", i%17, 10+(i*13)%950)
	}
	return append([]byte(nil), buf.Bytes()[:size]...)
}

func TestAutoCodecWireStabilityAndPublicAPI(t *testing.T) {
	if AutoBlockCodecRaw != 0 {
		t.Fatalf("AutoBlockCodecRaw=%d want 0", AutoBlockCodecRaw)
	}
	if AutoBlockCodecMinLZ != 1 {
		t.Fatalf("AutoBlockCodecMinLZ=%d want 1", AutoBlockCodecMinLZ)
	}
	if AutoBlockCodecZSTD != 2 {
		t.Fatalf("AutoBlockCodecZSTD=%d want 2", AutoBlockCodecZSTD)
	}
	if AutoBlockCodecRaw.String() != "raw" || AutoBlockCodecMinLZ.String() != "minlz" || AutoBlockCodecZSTD.String() != "zstd" {
		t.Fatalf("unexpected codec strings: %q %q %q", AutoBlockCodecRaw, AutoBlockCodecMinLZ, AutoBlockCodecZSTD)
	}
	if AutoCodecBalanced != 0 || AutoCodecSpeed != 1 || AutoCodecDensity != 2 {
		t.Fatalf("unexpected profile enum values: %d %d %d", AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity)
	}
	if AutoCodecBalanced.String() != "balanced" || AutoCodecSpeed.String() != "speed" || AutoCodecDensity.String() != "density" {
		t.Fatalf("unexpected profile strings: %q %q %q", AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity)
	}

	tiny := []byte("short-collections-autocodec-block")
	random64k := make([]byte, 64<<10)
	if _, err := rand.Read(random64k); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	numeric64k := makeCollectionsAutoCodecNumericBlock(64 << 10)
	logBody64k := makeCollectionsAutoCodecLogBodyBlock(64 << 10)

	cases := []struct {
		name      string
		raw       []byte
		profile   AutoCodecProfile
		wantCodec AutoBlockCodec
	}{
		{name: "tiny_balanced", raw: tiny, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecRaw},
		{name: "random_balanced", raw: random64k, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecRaw},
		{name: "random_speed", raw: random64k, profile: AutoCodecSpeed, wantCodec: AutoBlockCodecRaw},
		{name: "numeric_balanced", raw: numeric64k, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecMinLZ},
		{name: "numeric_speed", raw: numeric64k, profile: AutoCodecSpeed, wantCodec: AutoBlockCodecMinLZ},
		{name: "log_balanced", raw: logBody64k, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecZSTD},
		{name: "log_density", raw: logBody64k, profile: AutoCodecDensity, wantCodec: AutoBlockCodecZSTD},
	}

	var encBuf, decBuf []byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			codec, encoded, err := EncodeAutoBlock(encBuf[:0], tc.raw, AutoCodecOptions{Profile: tc.profile})
			if err != nil {
				t.Fatalf("EncodeAutoBlock: %v", err)
			}
			encBuf = encoded[:0]
			if codec != tc.wantCodec {
				t.Fatalf("codec=%s want %s (stored=%d raw=%d)", codec, tc.wantCodec, len(encoded), len(tc.raw))
			}
			decoded, err := DecodeAutoBlock(decBuf[:0], codec, len(tc.raw), encoded, 0)
			if err != nil {
				t.Fatalf("DecodeAutoBlock: %v", err)
			}
			decBuf = decoded[:0]
			if !bytes.Equal(decoded, tc.raw) {
				t.Fatalf("round-trip mismatch")
			}
		})
	}

	// Fail-closed checks on public API.
	for _, badCodec := range []AutoBlockCodec{AutoBlockCodec(3), AutoBlockCodec(255)} {
		if _, err := DecodeAutoBlock(nil, badCodec, 16, make([]byte, 16), 0); err == nil {
			t.Fatalf("expected error for unsupported AutoBlockCodec %d", badCodec)
		}
	}
	if _, _, err := EncodeAutoBlock(nil, logBody64k, AutoCodecOptions{Profile: AutoCodecProfile(42)}); err == nil {
		t.Fatal("expected error for unsupported AutoCodecProfile")
	}
	_, zstdPayload, err := EncodeAutoBlock(nil, logBody64k, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("prepare zstd payload: %v", err)
	}
	if _, err := DecodeAutoBlock(nil, AutoBlockCodecZSTD, len(logBody64k), zstdPayload, 1024); err == nil {
		t.Fatal("expected error when rawLen exceeds maxDecodeBytes")
	}
	if _, err := DecodeAutoBlock(nil, AutoBlockCodecZSTD, len(logBody64k), zstdPayload[:len(zstdPayload)/2], 0); err == nil {
		t.Fatal("expected error for truncated zstd payload")
	}

	// Concurrent -race safety on public API.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var eBuf, dBuf []byte
			for iter := 0; iter < 16; iter++ {
				tc := cases[(id+iter)%len(cases)]
				codec, encOut, err := EncodeAutoBlock(eBuf[:0], tc.raw, AutoCodecOptions{Profile: tc.profile})
				if err != nil {
					errCh <- err
					return
				}
				eBuf = encOut[:0]
				decOut, err := DecodeAutoBlock(dBuf[:0], codec, len(tc.raw), encOut, 0)
				if err != nil {
					errCh <- err
					return
				}
				dBuf = decOut[:0]
				if !bytes.Equal(decOut, tc.raw) {
					errCh <- fmt.Errorf("worker %d mismatch on %s", id, tc.name)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent public AutoCodec failed: %v", err)
		}
	}
}

func TestAutoCodecCompressionPolicyNormalizationAndDefaultInvariance(t *testing.T) {
	if TypedColumnCompressionPolicyAuto != "auto" {
		t.Fatalf("TypedColumnCompressionPolicyAuto=%q want %q", TypedColumnCompressionPolicyAuto, "auto")
	}

	// Default policy must stay unchanged (lz4/zstd) with invariant SchemaHash.
	defaultCfg := testColumnStoreConfig(nil)
	defaultNorm, err := normalizeColumnStoreConfig("events", defaultCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(default): %v", err)
	}
	if defaultNorm.CompressionPolicy != TypedColumnCompressionPolicyDefault {
		t.Fatalf("default CompressionPolicy=%q want empty", defaultNorm.CompressionPolicy)
	}
	if defaultNorm.TypedColumnCompression != ColumnStoreTypedColumnCompressionLZ4 {
		t.Fatalf("default TypedColumnCompression=%q want %q", defaultNorm.TypedColumnCompression, ColumnStoreTypedColumnCompressionLZ4)
	}
	if defaultNorm.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionZSTD {
		t.Fatalf("default TypedColumnSectionCompression=%q want %q", defaultNorm.TypedColumnSectionCompression, ColumnStoreTypedColumnCompressionZSTD)
	}

	// Explicit "auto" policy normalizes cleanly, is idempotent, and distinguishes SchemaHash.
	autoCfg := testColumnStoreConfig(nil)
	autoCfg.CompressionPolicy = TypedColumnCompressionPolicyAuto
	autoNorm, err := normalizeColumnStoreConfig("events", autoCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(auto): %v", err)
	}
	if autoNorm.CompressionPolicy != TypedColumnCompressionPolicyAuto {
		t.Fatalf("auto CompressionPolicy=%q want %q", autoNorm.CompressionPolicy, TypedColumnCompressionPolicyAuto)
	}
	if autoNorm.SchemaHash == defaultNorm.SchemaHash {
		t.Fatalf("auto policy SchemaHash=%x should differ from default=%x", autoNorm.SchemaHash, defaultNorm.SchemaHash)
	}
	renorm, err := normalizeColumnStoreConfig("events", autoNorm)
	if err != nil {
		t.Fatalf("re-normalizeColumnStoreConfig(auto): %v", err)
	}
	if !columnStoreConfigEqual(autoNorm, renorm) {
		t.Fatalf("auto policy re-normalization was not idempotent")
	}

	// Invalid policy still fails closed.
	badCfg := testColumnStoreConfig(nil)
	badCfg.CompressionPolicy = TypedColumnCompressionPolicy("auto_bogus")
	if _, err := normalizeColumnStoreConfig("events", badCfg); err == nil {
		t.Fatal("expected unsupported CompressionPolicy to fail closed")
	}
}
