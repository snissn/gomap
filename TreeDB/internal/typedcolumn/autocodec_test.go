package typedcolumn

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/minio/minlz"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
)

// makeAutoCodecNumericBlock builds a 64 KiB repetitive/RLE-like uint32 numeric
// block representative of fast-scan columnar numeric/ID pages where MinLZ
// compresses strongly (~19% of raw) while ZSTD stays within < 12% of MinLZ.
func makeAutoCodecNumericBlock(size int) []byte {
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

// makeAutoCodecLogBodyBlock builds a 64 KiB rich English/JSON log body block
// of structured microservice log records where ZSTD's FSE/Huffman coding beats
// MinLZ by >= 12%.
func makeAutoCodecLogBodyBlock(size int) []byte {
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

func makeAutoCodecRandomBlock(tb testing.TB, size int) []byte {
	tb.Helper()
	out := make([]byte, size)
	if _, err := rand.Read(out); err != nil {
		tb.Fatalf("crypto/rand.Read: %v", err)
	}
	return out
}

func TestAutoCodecAdmissionMatrix(t *testing.T) {
	tiny := bytes.Repeat([]byte("hello-tiny-block-"), 10) // 170 B < 256 B
	random64k := makeAutoCodecRandomBlock(t, 64<<10)
	numeric64k := makeAutoCodecNumericBlock(64 << 10)
	logBody64k := makeAutoCodecLogBodyBlock(64 << 10)

	// Sanity-check the log body fixture actually yields >= 12% ZSTD advantage over MinLZ.
	minlzLog, err := minlz.Encode(nil, logBody64k, minlz.LevelFastestSIMD)
	if err != nil {
		t.Fatalf("minlz.Encode(logBody64k): %v", err)
	}
	zstdEnc, err := getAutoCodecZstdEncoder(false)
	if err != nil {
		t.Fatalf("getAutoCodecZstdEncoder: %v", err)
	}
	zstdLog := zstdEnc.EncodeAll(logBody64k, nil)
	putAutoCodecZstdEncoder(false, zstdEnc)
	if !autoCodecMeetsSavings(len(zstdLog), len(minlzLog), DefaultAutoCodecBalancedZSTDExtraSavingsRatio) {
		t.Fatalf("log fixture zstd=%d minlz=%d did not beat minlz by >= 12%%", len(zstdLog), len(minlzLog))
	}

	t.Run("empty_payload_raw", func(t *testing.T) {
		for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity} {
			var st autoCodecEncodeStats
			codec, out, err := encodeAutoBlock(nil, nil, AutoCodecOptions{Profile: prof}, &st)
			if err != nil {
				t.Fatalf("profile=%s: %v", prof, err)
			}
			if codec != CompressionNone || len(out) != 0 {
				t.Fatalf("profile=%s: got codec=%s len=%d want none/0", prof, codec, len(out))
			}
			if st.minlzTrials != 0 || st.zstdTrials != 0 || st.zstdProbes != 0 {
				t.Fatalf("profile=%s: empty payload should skip compressors, got %+v", prof, st)
			}
		}
	})

	t.Run("tiny_payload_raw", func(t *testing.T) {
		for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity} {
			var st autoCodecEncodeStats
			codec, out, err := encodeAutoBlock(nil, tiny, AutoCodecOptions{Profile: prof}, &st)
			if err != nil {
				t.Fatalf("profile=%s: %v", prof, err)
			}
			if codec != CompressionNone {
				t.Fatalf("profile=%s: got codec=%s want none", prof, codec)
			}
			if !bytes.Equal(out, tiny) {
				t.Fatalf("profile=%s: raw payload mismatch", prof)
			}
			if st.minlzTrials != 0 || st.zstdTrials != 0 || st.zstdProbes != 0 {
				t.Fatalf("profile=%s: tiny payload should skip compressors, got %+v", prof, st)
			}
		}
	})

	t.Run("random_64k_raw_fast_reject", func(t *testing.T) {
		for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed} {
			var st autoCodecEncodeStats
			codec, out, err := encodeAutoBlock(nil, random64k, AutoCodecOptions{Profile: prof}, &st)
			if err != nil {
				t.Fatalf("profile=%s: %v", prof, err)
			}
			if codec != CompressionNone {
				t.Fatalf("profile=%s: got codec=%s want none", prof, codec)
			}
			if !bytes.Equal(out, random64k) {
				t.Fatalf("profile=%s: random raw mismatch", prof)
			}
			if st.minlzTrials != 1 || st.zstdTrials != 0 || st.zstdProbes != 0 {
				t.Fatalf("profile=%s: expected MinLZ fast-reject without ZSTD trial, got %+v", prof, st)
			}
		}

		// Density probes 4 KiB sample and still fast-rejects full ZSTD on random data.
		var st autoCodecEncodeStats
		codec, out, err := encodeAutoBlock(nil, random64k, AutoCodecOptions{Profile: AutoCodecDensity}, &st)
		if err != nil {
			t.Fatalf("density random: %v", err)
		}
		if codec != CompressionNone || !bytes.Equal(out, random64k) {
			t.Fatalf("density random: got codec=%s len=%d want none/%d", codec, len(out), len(random64k))
		}
		if st.minlzTrials != 1 || st.zstdProbes != 1 || st.zstdTrials != 0 {
			t.Fatalf("density random: expected 4 KiB probe fast-reject without full ZSTD, got %+v", st)
		}
	})

	t.Run("repetitive_numeric_64k_minlz", func(t *testing.T) {
		for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed} {
			var st autoCodecEncodeStats
			codec, out, err := encodeAutoBlock(nil, numeric64k, AutoCodecOptions{Profile: prof}, &st)
			if err != nil {
				t.Fatalf("profile=%s: %v", prof, err)
			}
			if codec != CompressionMinLZ {
				t.Fatalf("profile=%s: got codec=%s (len=%d) want minlz", prof, codec, len(out))
			}
			if prof == AutoCodecSpeed && st.zstdTrials != 0 {
				t.Fatalf("speed profile should skip ZSTD trial when MinLZ <= 60%% of raw, got %+v", st)
			}
			decoded, err := DecodeAutoBlock(nil, codec, len(numeric64k), out, 0)
			if err != nil {
				t.Fatalf("DecodeAutoBlock(%s): %v", prof, err)
			}
			if !bytes.Equal(decoded, numeric64k) {
				t.Fatalf("DecodeAutoBlock(%s): round-trip mismatch", prof)
			}
		}
	})

	t.Run("log_body_64k_zstd", func(t *testing.T) {
		for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecDensity} {
			codec, out, err := EncodeAutoBlock(nil, logBody64k, AutoCodecOptions{Profile: prof})
			if err != nil {
				t.Fatalf("profile=%s: %v", prof, err)
			}
			if codec != CompressionZSTD {
				t.Fatalf("profile=%s: got codec=%s (len=%d) want zstd", prof, codec, len(out))
			}
			decoded, err := DecodeAutoBlock(nil, codec, len(logBody64k), out, 0)
			if err != nil {
				t.Fatalf("DecodeAutoBlock(%s): %v", prof, err)
			}
			if !bytes.Equal(decoded, logBody64k) {
				t.Fatalf("DecodeAutoBlock(%s): round-trip mismatch", prof)
			}
		}
	})

	t.Run("deterministic_selection", func(t *testing.T) {
		for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity} {
			for _, payload := range [][]byte{tiny, random64k, numeric64k, logBody64k} {
				c1, out1, err := EncodeAutoBlock(nil, payload, AutoCodecOptions{Profile: prof})
				if err != nil {
					t.Fatalf("first encode (%s): %v", prof, err)
				}
				c2, out2, err := EncodeAutoBlock(nil, payload, AutoCodecOptions{Profile: prof})
				if err != nil {
					t.Fatalf("second encode (%s): %v", prof, err)
				}
				if c1 != c2 || !bytes.Equal(out1, out2) {
					t.Fatalf("non-deterministic encode (%s): c1=%s c2=%s", prof, c1, c2)
				}
			}
		}
	})

	t.Run("density_upgrades_moderate_zstd_gain", func(t *testing.T) {
		// Build a 16 KiB block with 3-byte repeated trigrams separated by
		// high-entropy 4th bytes: MinLZ compresses it, Balanced keeps MinLZ
		// (< 12% ZSTD advantage), while Density upgrades to ZSTD (>= 3% gain
		// with SpeedBetterCompression).
		trigramBlock := make([]byte, 16<<10)
		state := uint64(0x9e3779b97f4a7c15)
		trigrams := [][3]byte{
			{'A', 'B', 'C'}, {'a', 'b', 'c'}, {'0', '1', '2'}, {'x', 'y', 'z'},
			{'M', 'N', 'O'}, {'p', 'q', 'r'}, {'S', 'T', 'U'}, {'g', 'h', 'i'},
		}
		for i := 0; i+4 <= len(trigramBlock); i += 4 {
			state ^= state << 13
			state ^= state >> 7
			state ^= state << 17
			tg := trigrams[(state>>8)&7]
			trigramBlock[i] = tg[0]
			trigramBlock[i+1] = tg[1]
			trigramBlock[i+2] = tg[2]
			trigramBlock[i+3] = byte(state)
		}
		balCodec, _, err := EncodeAutoBlock(nil, trigramBlock, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			t.Fatalf("balanced trigram block: %v", err)
		}
		if balCodec != CompressionMinLZ {
			t.Fatalf("balanced trigram block: got codec=%s want minlz", balCodec)
		}
		denCodec, denOut, err := EncodeAutoBlock(nil, trigramBlock, AutoCodecOptions{Profile: AutoCodecDensity})
		if err != nil {
			t.Fatalf("density trigram block: %v", err)
		}
		if denCodec != CompressionZSTD {
			t.Fatalf("density trigram block: got codec=%s want zstd", denCodec)
		}
		decoded, err := DecodeAutoBlock(nil, denCodec, len(trigramBlock), denOut, 0)
		if err != nil || !bytes.Equal(decoded, trigramBlock) {
			t.Fatalf("density trigram block decode failed: err=%v", err)
		}
	})
}

func TestAutoCodecRoundTripBufferReuseAndRace(t *testing.T) {
	fixtures := []struct {
		name string
		raw  []byte
	}{
		{name: "empty", raw: []byte{}},
		{name: "tiny", raw: []byte("tiny-payload-under-256-bytes")},
		{name: "random_64k", raw: makeAutoCodecRandomBlock(t, 64<<10)},
		{name: "numeric_64k", raw: makeAutoCodecNumericBlock(64 << 10)},
		{name: "log_body_64k", raw: makeAutoCodecLogBodyBlock(64 << 10)},
	}
	profiles := []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity}

	// Sequential buffer reuse on single encode/decode scratch buffers.
	encDst := make([]byte, 0, minlz.MaxEncodedLen(64<<10))
	decDst := make([]byte, 0, (64<<10)+zstdDecodeFastSlack)
	for _, prof := range profiles {
		for _, fx := range fixtures {
			codec, encoded, err := EncodeAutoBlock(encDst[:0], fx.raw, AutoCodecOptions{Profile: prof})
			if err != nil {
				t.Fatalf("EncodeAutoBlock(%s/%s): %v", prof, fx.name, err)
			}
			if cap(encoded) > cap(encDst) {
				encDst = encoded[:0]
			}
			decoded, err := DecodeAutoBlock(decDst[:0], codec, len(fx.raw), encoded, 0)
			if err != nil {
				t.Fatalf("DecodeAutoBlock(%s/%s, codec=%s): %v", prof, fx.name, codec, err)
			}
			if cap(decoded) > cap(decDst) {
				decDst = decoded[:0]
			}
			if !bytes.Equal(decoded, fx.raw) {
				t.Fatalf("round-trip mismatch for %s/%s (codec=%s)", prof, fx.name, codec)
			}
		}
	}

	// Verify steady-state zero allocations when reusing dst buffers.
	if !queryReadyTestRaceEnabled {
		for _, tc := range []struct {
			name string
			prof AutoCodecProfile
			raw  []byte
		}{
			{name: "random_balanced", prof: AutoCodecBalanced, raw: fixtures[2].raw},
			{name: "numeric_speed", prof: AutoCodecSpeed, raw: fixtures[3].raw},
			{name: "numeric_balanced", prof: AutoCodecBalanced, raw: fixtures[3].raw},
			{name: "log_balanced", prof: AutoCodecBalanced, raw: fixtures[4].raw},
		} {
			eDst := make([]byte, 0, minlz.MaxEncodedLen(len(tc.raw)))
			dDst := make([]byte, 0, len(tc.raw)+zstdDecodeFastSlack)
			// Warm pools once.
			codec, encOut, err := EncodeAutoBlock(eDst[:0], tc.raw, AutoCodecOptions{Profile: tc.prof})
			if err != nil {
				t.Fatalf("warm encode %s: %v", tc.name, err)
			}
			if _, err := DecodeAutoBlock(dDst[:0], codec, len(tc.raw), encOut, 0); err != nil {
				t.Fatalf("warm decode %s: %v", tc.name, err)
			}
			encAllocs := testing.AllocsPerRun(50, func() {
				var err error
				codec, encOut, err = EncodeAutoBlock(eDst[:0], tc.raw, AutoCodecOptions{Profile: tc.prof})
				if err != nil {
					t.Fatalf("encode %s: %v", tc.name, err)
				}
			})
			if encAllocs != 0 {
				t.Fatalf("%s encode allocs/op = %.1f, want 0", tc.name, encAllocs)
			}
			decAllocs := testing.AllocsPerRun(50, func() {
				out, err := DecodeAutoBlock(dDst[:0], codec, len(tc.raw), encOut, 0)
				if err != nil || len(out) != len(tc.raw) {
					t.Fatalf("decode %s: err=%v len=%d", tc.name, err, len(out))
				}
			})
			if decAllocs != 0 {
				t.Fatalf("%s decode allocs/op = %.1f, want 0", tc.name, decAllocs)
			}
		}
	}

	// Concurrent encode/decode under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			eBuf := make([]byte, 0, minlz.MaxEncodedLen(64<<10))
			dBuf := make([]byte, 0, (64<<10)+zstdDecodeFastSlack)
			for iter := 0; iter < 24; iter++ {
				fx := fixtures[(id+iter)%len(fixtures)]
				prof := profiles[(id*3+iter)%len(profiles)]
				codec, encOut, err := EncodeAutoBlock(eBuf[:0], fx.raw, AutoCodecOptions{Profile: prof})
				if err != nil {
					errCh <- fmt.Errorf("worker %d encode %s/%s: %w", id, prof, fx.name, err)
					return
				}
				decOut, err := DecodeAutoBlock(dBuf[:0], codec, len(fx.raw), encOut, 0)
				if err != nil {
					errCh <- fmt.Errorf("worker %d decode %s/%s: %w", id, prof, fx.name, err)
					return
				}
				if !bytes.Equal(decOut, fx.raw) {
					errCh <- fmt.Errorf("worker %d mismatch %s/%s", id, prof, fx.name)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent autocodec test failed: %v", err)
		}
	}
}

func TestAutoCodecOverlappingDecodeBuffers(t *testing.T) {
	cases := []struct {
		name      string
		raw       []byte
		profile   AutoCodecProfile
		wantCodec Compression
	}{
		{name: "raw_tiny", raw: []byte("overlapping-raw-payload"), profile: AutoCodecBalanced, wantCodec: CompressionNone},
		{name: "minlz_ascii_4k", raw: bytes.Repeat([]byte{'A'}, 4096), profile: AutoCodecSpeed, wantCodec: CompressionMinLZ},
		{name: "minlz_numeric_64k", raw: makeAutoCodecNumericBlock(64 << 10), profile: AutoCodecSpeed, wantCodec: CompressionMinLZ},
		{name: "zstd_log_64k", raw: makeAutoCodecLogBodyBlock(64 << 10), profile: AutoCodecBalanced, wantCodec: CompressionZSTD},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Give encoded buffer ample capacity so naive dst[:0] reuse would
			// write directly over payload if overlap were not detected.
			encBacking := make([]byte, 0, len(tc.raw)+minlz.MaxEncodedLen(len(tc.raw))+zstdDecodeFastSlack)
			codec, encoded, err := EncodeAutoBlock(encBacking[:0], tc.raw, AutoCodecOptions{Profile: tc.profile})
			if err != nil {
				t.Fatalf("EncodeAutoBlock: %v", err)
			}
			if codec != tc.wantCodec {
				t.Fatalf("codec=%s want %s", codec, tc.wantCodec)
			}
			origEncoded := append([]byte(nil), encoded...)

			// Overlapping dst == encoded[:0] must succeed without corrupting payload.
			got, err := DecodeAutoBlock(encoded[:0], codec, len(tc.raw), encoded, DefaultAutoCodecMaxDecodeBytes)
			if err != nil {
				t.Fatalf("DecodeAutoBlock(overlapping encoded[:0]): %v", err)
			}
			if !bytes.Equal(got, tc.raw) {
				t.Fatalf("DecodeAutoBlock(overlapping encoded[:0]): mismatch")
			}
			if !bytes.Equal(encoded, origEncoded) {
				t.Fatalf("DecodeAutoBlock(overlapping encoded[:0]) mutated input payload")
			}

			// Overlapping dst starting before payload (partial prefix overlap) must also succeed.
			prefixed := make([]byte, 16+len(origEncoded), 16+len(tc.raw)+zstdDecodeFastSlack)
			copy(prefixed[16:], origEncoded)
			payloadSub := prefixed[16 : 16+len(origEncoded)]
			gotPrefix, err := DecodeAutoBlock(prefixed[:0], codec, len(tc.raw), payloadSub, DefaultAutoCodecMaxDecodeBytes)
			if err != nil {
				t.Fatalf("DecodeAutoBlock(prefix overlap): %v", err)
			}
			if !bytes.Equal(gotPrefix, tc.raw) {
				t.Fatalf("DecodeAutoBlock(prefix overlap): mismatch")
			}

			// Separate-buffer decode remains 0 allocs/op.
			if !queryReadyTestRaceEnabled {
				sepDst := make([]byte, 0, len(tc.raw)+zstdDecodeFastSlack)
				if _, err := DecodeAutoBlock(sepDst[:0], codec, len(tc.raw), origEncoded, DefaultAutoCodecMaxDecodeBytes); err != nil {
					t.Fatalf("warm separate decode: %v", err)
				}
				allocs := testing.AllocsPerRun(50, func() {
					out, err := DecodeAutoBlock(sepDst[:0], codec, len(tc.raw), origEncoded, DefaultAutoCodecMaxDecodeBytes)
					if err != nil || len(out) != len(tc.raw) {
						t.Fatalf("separate decode: err=%v len=%d", err, len(out))
					}
				})
				if allocs != 0 {
					t.Fatalf("separate-buffer decode allocs/op = %.1f, want 0", allocs)
				}
			}
		})
	}
}

func TestAutoCodecFailClosedDecodeAndOptionsValidation(t *testing.T) {
	numeric64k := makeAutoCodecNumericBlock(64 << 10)
	logBody64k := makeAutoCodecLogBodyBlock(64 << 10)

	minlzCodec, minlzPayload, err := EncodeAutoBlock(nil, numeric64k, AutoCodecOptions{Profile: AutoCodecSpeed})
	if err != nil || minlzCodec != CompressionMinLZ {
		t.Fatalf("prepare minlz payload: codec=%s err=%v", minlzCodec, err)
	}
	zstdCodec, zstdPayload, err := EncodeAutoBlock(nil, logBody64k, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil || zstdCodec != CompressionZSTD {
		t.Fatalf("prepare zstd payload: codec=%s err=%v", zstdCodec, err)
	}
	snappyPayload := s2.EncodeSnappy(nil, numeric64k)

	// Malicious MinLZ header advertising 1 GiB decoded length.
	var oomHdr [binary.MaxVarintLen64 + 4]byte
	n := binary.PutUvarint(oomHdr[:], 1<<30)
	minlzOOMPayload := append([]byte{0x00}, oomHdr[:n]...)

	// ZSTD compression bomb: 1 MiB of zeros compressed to tiny payload, decoded
	// with declared rawLen=16 so WithDecodeAllCapLimit must reject it.
	zstdEnc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	zstdBombPayload := zstdEnc.EncodeAll(make([]byte, 1<<20), nil)
	_ = zstdEnc.Close()

	// Unsupported codecs must fail closed.
	for _, badCodec := range []Compression{CompressionSnappy, CompressionLZ4, CompressionZSTDDict, Compression(255)} {
		if _, err := DecodeAutoBlock(nil, badCodec, len(numeric64k), snappyPayload, 0); err == nil {
			t.Fatalf("expected error for unsupported codec %s", badCodec)
		}
	}

	failCases := []struct {
		name     string
		codec    Compression
		rawLen   int
		payload  []byte
		maxBytes int
	}{
		{name: "negative_raw_len", codec: CompressionNone, rawLen: -1, payload: []byte("abc"), maxBytes: 0},
		{name: "negative_max_decode", codec: CompressionNone, rawLen: 3, payload: []byte("abc"), maxBytes: -1},
		{name: "oversized_raw_len_raw", codec: CompressionNone, rawLen: 1024, payload: make([]byte, 1024), maxBytes: 512},
		{name: "oversized_raw_len_minlz", codec: CompressionMinLZ, rawLen: len(numeric64k), payload: minlzPayload, maxBytes: 1024},
		{name: "oversized_raw_len_zstd", codec: CompressionZSTD, rawLen: len(logBody64k), payload: zstdPayload, maxBytes: 1024},
		{name: "raw_len_mismatch_short", codec: CompressionNone, rawLen: 10, payload: []byte("12345"), maxBytes: 0},
		{name: "raw_len_mismatch_long", codec: CompressionNone, rawLen: 3, payload: []byte("12345"), maxBytes: 0},
		{name: "minlz_empty_nonzero", codec: CompressionMinLZ, rawLen: 16, payload: nil, maxBytes: 0},
		{name: "minlz_empty_zero", codec: CompressionMinLZ, rawLen: 0, payload: nil, maxBytes: 0},
		{name: "minlz_truncated", codec: CompressionMinLZ, rawLen: len(numeric64k), payload: minlzPayload[:len(minlzPayload)/2], maxBytes: 0},
		{name: "minlz_corrupt_ff", codec: CompressionMinLZ, rawLen: len(numeric64k), payload: bytesRepeat(0xff, len(minlzPayload)), maxBytes: 0},
		{name: "minlz_wrong_raw_len", codec: CompressionMinLZ, rawLen: len(numeric64k) + 1, payload: minlzPayload, maxBytes: 0},
		{name: "minlz_snappy_frame", codec: CompressionMinLZ, rawLen: len(numeric64k), payload: snappyPayload, maxBytes: 0},
		{name: "minlz_oom_varint", codec: CompressionMinLZ, rawLen: len(numeric64k), payload: minlzOOMPayload, maxBytes: 0},
		{name: "zstd_empty_nonzero", codec: CompressionZSTD, rawLen: 16, payload: nil, maxBytes: 0},
		{name: "zstd_empty_zero", codec: CompressionZSTD, rawLen: 0, payload: nil, maxBytes: 0},
		{name: "zstd_truncated", codec: CompressionZSTD, rawLen: len(logBody64k), payload: zstdPayload[:len(zstdPayload)/2], maxBytes: 0},
		{name: "zstd_corrupt_ff", codec: CompressionZSTD, rawLen: len(logBody64k), payload: bytesRepeat(0xff, len(zstdPayload)), maxBytes: 0},
		{name: "zstd_wrong_raw_len_small", codec: CompressionZSTD, rawLen: len(logBody64k) - 7, payload: zstdPayload, maxBytes: 0},
		{name: "zstd_wrong_raw_len_large", codec: CompressionZSTD, rawLen: len(logBody64k) + 7, payload: zstdPayload, maxBytes: 0},
		{name: "zstd_bomb_cap_limit", codec: CompressionZSTD, rawLen: 16, payload: zstdBombPayload, maxBytes: 0},
	}

	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeAutoBlock(nil, tc.codec, tc.rawLen, tc.payload, tc.maxBytes); err == nil {
				t.Fatalf("expected fail-closed error for %s", tc.name)
			}
		})
	}

	// Invalid encode options must fail closed.
	invalidOpts := []struct {
		name string
		opts AutoCodecOptions
	}{
		{name: "unknown_profile", opts: AutoCodecOptions{Profile: AutoCodecProfile(99)}},
		{name: "negative_min_bytes", opts: AutoCodecOptions{MinCompressBytes: -1}},
		{name: "negative_min_savings", opts: AutoCodecOptions{MinSavingsRatio: -0.1}},
		{name: "one_min_savings", opts: AutoCodecOptions{MinSavingsRatio: 1.0}},
		{name: "nan_min_savings", opts: AutoCodecOptions{MinSavingsRatio: math.NaN()}},
		{name: "negative_extra_savings", opts: AutoCodecOptions{ZSTDExtraSavingsRatio: -0.1}},
		{name: "one_extra_savings", opts: AutoCodecOptions{ZSTDExtraSavingsRatio: 1.0}},
		{name: "nan_extra_savings", opts: AutoCodecOptions{ZSTDExtraSavingsRatio: math.NaN()}},
		{name: "negative_max_decode", opts: AutoCodecOptions{MaxDecodeBytes: -1}},
	}
	for _, tc := range invalidOpts {
		t.Run("opts/"+tc.name, func(t *testing.T) {
			if _, _, err := EncodeAutoBlock(nil, logBody64k, tc.opts); err == nil {
				t.Fatalf("expected error for invalid options %s", tc.name)
			}
		})
	}
}

func BenchmarkAutoCodec(b *testing.B) {
	const blockSize = 64 << 10
	datasets := []struct {
		name string
		raw  []byte
	}{
		{name: "random_64k", raw: makeAutoCodecRandomBlock(b, blockSize)},
		{name: "numeric_64k", raw: makeAutoCodecNumericBlock(blockSize)},
		{name: "log_body_64k", raw: makeAutoCodecLogBodyBlock(blockSize)},
	}

	for _, ds := range datasets {
		b.Run(ds.name, func(b *testing.B) {
			for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity} {
				b.Run("auto_"+prof.String()+"/encode", func(b *testing.B) {
					dst := make([]byte, 0, minlz.MaxEncodedLen(len(ds.raw)))
					codec, sample, err := EncodeAutoBlock(dst[:0], ds.raw, AutoCodecOptions{Profile: prof})
					if err != nil {
						b.Fatalf("warm encode: %v", err)
					}
					storedLen := len(sample)
					b.SetBytes(int64(len(ds.raw)))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						var enc []byte
						codec, enc, err = EncodeAutoBlock(dst[:0], ds.raw, AutoCodecOptions{Profile: prof})
						if err != nil {
							b.Fatalf("EncodeAutoBlock: %v", err)
						}
						storedLen = len(enc)
					}
					b.StopTimer()
					_ = codec
					b.ReportMetric(float64(storedLen), "stored_B")
					b.ReportMetric(float64(storedLen)*100.0/float64(len(ds.raw)), "ratio_%")
				})

				b.Run("auto_"+prof.String()+"/decode", func(b *testing.B) {
					codec, encoded, err := EncodeAutoBlock(nil, ds.raw, AutoCodecOptions{Profile: prof})
					if err != nil {
						b.Fatalf("prepare encode: %v", err)
					}
					dst := make([]byte, 0, len(ds.raw)+zstdDecodeFastSlack)
					b.SetBytes(int64(len(ds.raw)))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						out, err := DecodeAutoBlock(dst[:0], codec, len(ds.raw), encoded, 0)
						if err != nil || len(out) != len(ds.raw) {
							b.Fatalf("DecodeAutoBlock: err=%v len=%d", err, len(out))
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(len(encoded)), "stored_B")
					b.ReportMetric(float64(len(encoded))*100.0/float64(len(ds.raw)), "ratio_%")
				})
			}

			// Baseline: raw MinLZ.
			b.Run("baseline_minlz/encode", func(b *testing.B) {
				need := minlz.MaxEncodedLen(len(ds.raw))
				dst := make([]byte, need)
				out, err := minlz.Encode(dst, ds.raw, minlz.LevelFastestSIMD)
				if err != nil {
					b.Fatalf("minlz.Encode: %v", err)
				}
				storedLen := len(out)
				b.SetBytes(int64(len(ds.raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err = minlz.Encode(dst[:need], ds.raw, minlz.LevelFastestSIMD)
					if err != nil {
						b.Fatalf("minlz.Encode: %v", err)
					}
					storedLen = len(out)
				}
				b.StopTimer()
				b.ReportMetric(float64(storedLen), "stored_B")
				b.ReportMetric(float64(storedLen)*100.0/float64(len(ds.raw)), "ratio_%")
			})

			b.Run("baseline_minlz/decode", func(b *testing.B) {
				encoded, err := minlz.Encode(nil, ds.raw, minlz.LevelFastestSIMD)
				if err != nil {
					b.Fatalf("minlz.Encode: %v", err)
				}
				dst := make([]byte, len(ds.raw))
				b.SetBytes(int64(len(ds.raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := minlz.Decode(dst[:len(ds.raw)], encoded)
					if err != nil || len(out) != len(ds.raw) {
						b.Fatalf("minlz.Decode: err=%v len=%d", err, len(out))
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(len(encoded)), "stored_B")
				b.ReportMetric(float64(len(encoded))*100.0/float64(len(ds.raw)), "ratio_%")
			})

			// Baseline: raw ZSTD (SpeedDefault).
			b.Run("baseline_zstd_default/encode", func(b *testing.B) {
				enc, err := zstd.NewWriter(nil,
					zstd.WithEncoderLevel(zstd.SpeedDefault),
					zstd.WithEncoderConcurrency(1),
					zstd.WithEncoderCRC(false),
				)
				if err != nil {
					b.Fatalf("zstd.NewWriter: %v", err)
				}
				defer enc.Close()
				dst := make([]byte, 0, len(ds.raw)+1024)
				out := enc.EncodeAll(ds.raw, dst[:0])
				storedLen := len(out)
				b.SetBytes(int64(len(ds.raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out = enc.EncodeAll(ds.raw, dst[:0])
					storedLen = len(out)
				}
				b.StopTimer()
				b.ReportMetric(float64(storedLen), "stored_B")
				b.ReportMetric(float64(storedLen)*100.0/float64(len(ds.raw)), "ratio_%")
			})

			b.Run("baseline_zstd_default/decode", func(b *testing.B) {
				enc, err := zstd.NewWriter(nil,
					zstd.WithEncoderLevel(zstd.SpeedDefault),
					zstd.WithEncoderConcurrency(1),
					zstd.WithEncoderCRC(false),
				)
				if err != nil {
					b.Fatalf("zstd.NewWriter: %v", err)
				}
				encoded := enc.EncodeAll(ds.raw, nil)
				_ = enc.Close()
				dec, err := zstd.NewReader(nil,
					zstd.WithDecoderConcurrency(1),
					zstd.WithDecoderMaxMemory(DefaultAutoCodecMaxDecodeBytes),
					zstd.WithDecodeAllCapLimit(true),
				)
				if err != nil {
					b.Fatalf("zstd.NewReader: %v", err)
				}
				defer dec.Close()
				needCap := len(ds.raw) + zstdDecodeFastSlack
				dst := make([]byte, 0, needCap)
				b.SetBytes(int64(len(ds.raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := dec.DecodeAll(encoded, dst[:0:needCap])
					if err != nil || len(out) != len(ds.raw) {
						b.Fatalf("zstd.DecodeAll: err=%v len=%d", err, len(out))
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(len(encoded)), "stored_B")
				b.ReportMetric(float64(len(encoded))*100.0/float64(len(ds.raw)), "ratio_%")
			})
		})
	}
}
