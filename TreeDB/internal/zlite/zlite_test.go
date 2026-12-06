package zlite_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/zlite"
	lz4 "github.com/snissn/lz4/v4"
)

// makeBlueskyJSON generates realistic 1–4 KiB Bluesky-like Jetstream JSON event
// payloads with shared schema keys, DIDs, CIDs, timestamps, handles, and varied
// post text/embeds/facets.
func makeBlueskyJSON(rng *rand.Rand, targetSize int) []byte {
	const base32 = "abcdefghijklmnopqrstuvwxyz234567"
	randBase32 := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = base32[rng.Intn(len(base32))]
		}
		return string(b)
	}
	words := []string{
		"distributed", "storage", "engine", "benchmark", "latency", "throughput",
		"compression", "dictionary", "huffman", "snapshot", "checkpoint", "index",
		"btree", "memtable", "compaction", "replication", "consensus", "protocol",
		"stream", "firehose", "timeline", "thread", "reply", "quote", "profile",
		"bluesky", "atproto", "federation", "relay", "appview", "pds", "cursor",
		"cache", "memory", "kernel", "packet", "vector", "query", "filter", "scan",
		"morning", "coffee", "weather", "weekend", "project", "release", "update",
		"design", "review", "testing", "deploy", "cluster", "network", "service",
		"metrics", "profile", "tracing", "logging", "alerting", "dashboard", "client",
		"server", "browser", "mobile", "desktop", "feature", "roadmap", "community",
		"article", "podcast", "reading", "writing", "building", "shipping", "learning",
		"curious", "thought", "question", "answer", "example", "detail", "summary",
		"context", "history", "future", "science", "physics", "climate", "energy",
		"transit", "bicycle", "running", "cooking", "kitchen", "garden", "music",
		"concert", "cinema", "theater", "gallery", "museum", "library", "archive",
		"startup", "founder", "product", "growth", "pricing", "support", "feedback",
		"account", "session", "payment", "invoice", "receipt", "billing", "upgrade",
		"version", "channel", "message", "comment", "mention", "hashtag", "picture",
		"caption", "preview", "summary", "snippet", "payload", "segment", "pointer",
		"journal", "durable", "atomic", "ordered", "encoded", "decoded", "compact",
	}
	langs := []string{"en", "ja", "es", "de", "fr", "pt"}

	var buf bytes.Buffer
	buf.Grow(targetSize + 256)

	did := "did:plc:" + randBase32(24)
	rkey := "3l" + randBase32(11)
	cid := "bafyreig" + randBase32(52)
	rev := "3l" + randBase32(11)
	sec := rng.Intn(60)
	ms := rng.Intn(1000)

	fmt.Fprintf(&buf, `{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":%q,"operation":"create","collection":"app.bsky.feed.post","rkey":%q,"cid":%q,"record":{"$type":"app.bsky.feed.post","createdAt":"2026-05-14T18:%02d:%02d.%03dZ","langs":[%q],"text":"`,
		did, 1747245600000000+rng.Int63n(86400000000), rev, rkey, cid, rng.Intn(60), sec, ms, langs[rng.Intn(len(langs))])

	// Write varied post text (~30-60% of payload, like real social/API JSON).
	textWords := 20 + rng.Intn(45)
	for i := 0; i < textWords; i++ {
		if i > 0 {
			buf.WriteByte(' ')
		}
		buf.WriteString(words[rng.Intn(len(words))])
		if rng.Intn(12) == 0 {
			fmt.Fprintf(&buf, "-%d", rng.Intn(9999))
		}
	}
	buf.WriteByte('"')

	// Optional reply block (~60% of events).
	if rng.Intn(10) < 6 {
		pDid := "did:plc:" + randBase32(24)
		pRkey := "3l" + randBase32(11)
		pCid := "bafyreig" + randBase32(52)
		fmt.Fprintf(&buf, `,"reply":{"parent":{"cid":%q,"uri":"at://%s/app.bsky.feed.post/%s"},"root":{"cid":%q,"uri":"at://%s/app.bsky.feed.post/%s"}}`,
			pCid, pDid, pRkey, pCid, pDid, pRkey)
	}

	// Add realistic facets/embeds until targetSize is reached.
	facetIdx := 0
	for buf.Len()+180 < targetSize {
		if facetIdx == 0 {
			buf.WriteString(`,"facets":[`)
		} else {
			buf.WriteByte(',')
		}
		start := facetIdx * 12
		fmt.Fprintf(&buf, `{"index":{"byteStart":%d,"byteEnd":%d},"features":[{"$type":"app.bsky.richtext.facet#tag","tag":%q}]}`,
			start, start+8, words[rng.Intn(len(words))])
		facetIdx++
	}
	if facetIdx > 0 {
		buf.WriteByte(']')
	}

	buf.WriteString(`}}}`)
	return buf.Bytes()
}

// makeTelemetryKV generates realistic structured API/telemetry JSON records.
func makeTelemetryKV(rng *rand.Rand, targetSize int) []byte {
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	services := []string{"api-gateway", "auth-edge", "ingest-worker", "query-router", "kv-shard"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	var buf bytes.Buffer
	buf.Grow(targetSize + 128)
	fmt.Fprintf(&buf, `{"schema":"telemetry.v2","region":%q,"service":%q,"host":"node-%04d.internal","trace_id":"%016x%016x","method":%q,"status":%d,"latency_us":%d,"bytes_in":%d,"bytes_out":%d,"spans":[`,
		regions[rng.Intn(len(regions))], services[rng.Intn(len(services))], rng.Intn(2048),
		rng.Uint64(), rng.Uint64(), methods[rng.Intn(len(methods))],
		200+rng.Intn(3)*100, 120+rng.Intn(45000), 256+rng.Intn(8192), 512+rng.Intn(32768))
	spanIdx := 0
	for buf.Len()+140 < targetSize {
		if spanIdx > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, `{"name":"db.op.%d","dur_us":%d,"rows":%d,"cache_hit":%t,"shard":"s-%03d"}`,
			spanIdx%8, 15+rng.Intn(2500), 1+rng.Intn(250), rng.Intn(2) == 0, rng.Intn(128))
		spanIdx++
	}
	buf.WriteString(`]}`)
	return buf.Bytes()
}

func trainTestDict(t testing.TB, targetSize int) *zlite.Dict {
	t.Helper()
	rng := rand.New(rand.NewSource(42))
	samples := make([][]byte, 200)
	for i := range samples {
		samples[i] = makeBlueskyJSON(rng, targetSize)
	}
	d, err := zlite.TrainDict(samples, zlite.MaxDictHistory)
	if err != nil {
		t.Fatalf("TrainDict failed: %v", err)
	}
	return d
}

func TestRoundTripMatrix(t *testing.T) {
	rng := rand.New(rand.NewSource(12345))
	dict := trainTestDict(t, 2048)
	if !dict.HasHuffman() {
		t.Fatalf("expected trained dict to have pre-baked Huffman table")
	}
	if dict.HistoryLen() == 0 {
		t.Fatalf("expected trained dict to have non-empty history")
	}

	// Verify MarshalBinary / UnmarshalDict round-trip.
	dictBytes, err := dict.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary failed: %v", err)
	}
	dictReloaded, err := zlite.UnmarshalDict(dictBytes)
	if err != nil {
		t.Fatalf("UnmarshalDict failed: %v", err)
	}

	randomBytes := func(n int) []byte {
		b := make([]byte, n)
		rng.Read(b)
		return b
	}
	repeatPattern := func(pat []byte, n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = pat[i%len(pat)]
		}
		return b
	}

	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"1B", []byte("a")},
		{"15B", []byte("hello zlite 123")},
		{"16B", []byte("0123456789abcdef")},
		{"64B_json", []byte(`{"did":"did:plc:abcdef1234567890","text":"hello world"}`)},
		{"all_zeros_4KiB", make([]byte, 4096)},
		{"rle_off1_4KiB", bytes.Repeat([]byte{'X'}, 4096)},
		{"repeat_off2_4KiB", repeatPattern([]byte("AB"), 4096)},
		{"repeat_off3_4KiB", repeatPattern([]byte("ABC"), 4096)},
		{"repeat_off5_4KiB", repeatPattern([]byte("ABCDE"), 4096)},
		{"repeat_off7_4KiB", repeatPattern([]byte("ABCDEFG"), 4096)},
		{"random_1KiB", randomBytes(1024)},
		{"random_4KiB", randomBytes(4096)},
		{"bluesky_1KiB", makeBlueskyJSON(rng, 1024)},
		{"bluesky_4KiB", makeBlueskyJSON(rng, 4096)},
		{"bluesky_16KiB", makeBlueskyJSON(rng, 16384)},
		{"bluesky_64KiB", makeBlueskyJSON(rng, 65536)},
		{"bluesky_128KiB_off24", makeBlueskyJSON(rng, 128<<10)},
		{"telemetry_2KiB", makeTelemetryKV(rng, 2048)},
		{"telemetry_16KiB", makeTelemetryKV(rng, 16384)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Test without dict.
			comp := zlite.Encode(nil, tc.data, nil)
			got, err := zlite.Decode(nil, comp, nil)
			if err != nil {
				t.Fatalf("no-dict Decode failed: %v", err)
			}
			if !bytes.Equal(got, tc.data) {
				t.Fatalf("no-dict round-trip mismatch: got len %d want %d", len(got), len(tc.data))
			}

			// Test with dict, decoded with reloaded dict.
			compD := zlite.Encode(nil, tc.data, dict)
			gotD, err := zlite.Decode(nil, compD, dictReloaded)
			if err != nil {
				t.Fatalf("dict Decode failed: %v", err)
			}
			if !bytes.Equal(gotD, tc.data) {
				t.Fatalf("dict round-trip mismatch: got len %d want %d", len(gotD), len(tc.data))
			}

			// Test buffer reuse (pre-populated dst).
			reuse := make([]byte, len(tc.data)+64)
			for i := range reuse {
				reuse[i] = 0xAA
			}
			gotR, err := zlite.Decode(reuse, compD, dict)
			if err != nil {
				t.Fatalf("reuse Decode failed: %v", err)
			}
			if !bytes.Equal(gotR, tc.data) {
				t.Fatalf("reuse round-trip mismatch")
			}
		})
	}

	// Test oversized input (> MaxBlockSize) round-trips cleanly via raw fallback.
	t.Run("oversized_raw_fallback", func(t *testing.T) {
		big := make([]byte, zlite.MaxBlockSize+1)
		big[0] = 0x42
		big[len(big)-1] = 0x99
		comp := zlite.Encode(nil, big, dict)
		got, err := zlite.Decode(nil, comp, dict)
		if err != nil {
			t.Fatalf("oversized Decode failed: %v", err)
		}
		if !bytes.Equal(got, big) {
			t.Fatalf("oversized round-trip mismatch: got len %d want %d", len(got), len(big))
		}
	})
}

func TestCorruptAndTruncatedFailClosed(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	dict := trainTestDict(t, 2048)

	samples := [][]byte{
		makeBlueskyJSON(rng, 2048),
		makeTelemetryKV(rng, 4096),
		bytes.Repeat([]byte("abcd1234"), 512),
	}

	for si, raw := range samples {
		for _, d := range []*zlite.Dict{nil, dict} {
			comp := zlite.Encode(nil, raw, d)
			// Every strict prefix truncation must fail cleanly without panicking.
			for cut := 0; cut < len(comp); cut++ {
				if _, err := zlite.Decode(nil, comp[:cut], d); err == nil {
					t.Fatalf("sample %d (dict=%v): truncated len %d/%d unexpectedly succeeded", si, d != nil, cut, len(comp))
				}
			}
			// Appending trailing garbage must fail (or if somehow parsed, must not panic).
			withGarbage := append(append([]byte(nil), comp...), 0xFF, 0xFE, 0xFD)
			if out, err := zlite.Decode(nil, withGarbage, d); err == nil && bytes.Equal(out, raw) {
				t.Fatalf("sample %d: trailing garbage unexpectedly decoded cleanly to identical output", si)
			}
		}
	}

	// Missing dictionary check.
	compWithDict := zlite.Encode(nil, samples[0], dict)
	if _, err := zlite.Decode(nil, compWithDict, nil); !errors.Is(err, zlite.ErrMissingDict) {
		t.Fatalf("expected ErrMissingDict, got %v", err)
	}

	// Reserved flag bits rejected.
	badFlags := append([]byte(nil), compWithDict...)
	badFlags[0] |= 0x80
	if _, err := zlite.Decode(nil, badFlags, dict); !errors.Is(err, zlite.ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for reserved flag bits, got %v", err)
	}

	// Oversized rawLen rejected.
	var huge [16]byte
	huge[0] = 0 // modeRaw
	n := 1 + binary.PutUvarint(huge[1:], uint64(zlite.MaxBlockSize)+1)
	if _, err := zlite.Decode(nil, huge[:n], nil); !errors.Is(err, zlite.ErrBlockTooLarge) {
		t.Fatalf("expected ErrBlockTooLarge, got %v", err)
	}

	// Malformed UnmarshalDict inputs.
	for _, bad := range [][]byte{nil, {}, []byte("ZLT1"), []byte("XXXX\x00\x00\x00"), []byte("ZLT1\x80\x00\x00"), []byte("ZLT1\x01\x00\x00")} {
		if _, err := zlite.UnmarshalDict(bad); err == nil {
			t.Fatalf("UnmarshalDict(%x) unexpectedly succeeded", bad)
		}
	}
}

func TestConcurrentRaceSafety(t *testing.T) {
	dict := trainTestDict(t, 2048)
	rng := rand.New(rand.NewSource(777))
	records := make([][]byte, 64)
	for i := range records {
		records[i] = makeBlueskyJSON(rng, 1024+(i%4)*512)
	}

	const workers = 8
	const iters = 200
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			sc := &zlite.Scratch{}
			var comp, dec []byte
			for i := 0; i < iters; i++ {
				rec := records[(id*13+i)%len(records)]
				comp = zlite.EncodeWithScratch(comp, rec, dict, sc)
				var err error
				dec, err = zlite.DecodeWithScratch(dec, comp, dict, sc)
				if err != nil {
					t.Errorf("worker %d iter %d: Decode failed: %v", id, i, err)
					return
				}
				if !bytes.Equal(dec, rec) {
					t.Errorf("worker %d iter %d: mismatch", id, i)
					return
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestZLiteZeroAllocs(t *testing.T) {
	dict := trainTestDict(t, 2048)
	rng := rand.New(rand.NewSource(555))
	rec := makeBlueskyJSON(rng, 2048)

	sc := &zlite.Scratch{}
	comp := make([]byte, 0, len(rec)+64)
	dec := make([]byte, 0, len(rec)+64)

	// Warm up scratch buffers.
	comp = zlite.EncodeWithScratch(comp, rec, dict, sc)
	var err error
	dec, err = zlite.DecodeWithScratch(dec, comp, dict, sc)
	if err != nil || !bytes.Equal(dec, rec) {
		t.Fatalf("warmup failed: %v", err)
	}

	encAllocs := testing.AllocsPerRun(100, func() {
		comp = zlite.EncodeWithScratch(comp, rec, dict, sc)
	})
	decAllocs := testing.AllocsPerRun(100, func() {
		var derr error
		dec, derr = zlite.DecodeWithScratch(dec, comp, dict, sc)
		if derr != nil {
			t.Fatal(derr)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("expected 0 allocs/op on steady-state EncodeWithScratch, got %.2f", encAllocs)
	}
	if decAllocs != 0 {
		t.Fatalf("expected 0 allocs/op on steady-state DecodeWithScratch, got %.2f", decAllocs)
	}
}

func FuzzZLiteDecode(f *testing.F) {
	rng := rand.New(rand.NewSource(101))
	dict := trainTestDict(f, 1024)
	s1 := makeBlueskyJSON(rng, 1024)
	s2 := makeTelemetryKV(rng, 1024)
	f.Add(zlite.Encode(nil, s1, nil))
	f.Add(zlite.Encode(nil, s1, dict))
	f.Add(zlite.Encode(nil, s2, dict))
	f.Add([]byte{0x00, 0x00})
	f.Add([]byte{0x01, 0x10, 0x04, 'a', 'b', 'c', 'd', 0x00})

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = zlite.Decode(nil, data, nil)
		_, _ = zlite.Decode(nil, data, dict)
	})
}

// BenchmarkZLiteMicro compares Plain LZ4, LZ4-dict, Standard ZSTD-dict, and
// Proposal B (ZLite) across 1, 4, 16, and 64 KiB Bluesky JSON payloads.
func BenchmarkZLiteMicro(b *testing.B) {
	sizes := []int{1 << 10, 4 << 10, 16 << 10, 64 << 10}
	for _, sz := range sizes {
		b.Run(fmt.Sprintf("%dKiB", sz>>10), func(b *testing.B) {
			rng := rand.New(rand.NewSource(2026 + int64(sz)))
			trainSamples := make([][]byte, 200)
			for i := range trainSamples {
				trainSamples[i] = makeBlueskyJSON(rng, sz)
			}
			const numTest = 64
			testDocs := make([][]byte, numTest)
			totalRaw := 0
			for i := range testDocs {
				testDocs[i] = makeBlueskyJSON(rng, sz)
				totalRaw += len(testDocs[i])
			}
			avgRaw := int64(totalRaw / numTest)

			// Build shared 64 KiB raw history tail for LZ4-dict and ZSTD-dict
			// so all dictionary codecs receive the exact same 64 KiB history budget.
			var histBuf bytes.Buffer
			for _, s := range trainSamples {
				if histBuf.Len() >= zlite.MaxDictHistory {
					break
				}
				histBuf.Write(s)
			}
			lz4Dict := histBuf.Bytes()
			if len(lz4Dict) > zlite.MaxDictHistory {
				lz4Dict = lz4Dict[len(lz4Dict)-zlite.MaxDictHistory:]
			}

			// Train dictionaries for each codec on the exact same training samples & 64 KiB budget.
			zDict, err := zlite.TrainDict(trainSamples, zlite.MaxDictHistory)
			if err != nil {
				b.Fatal(err)
			}
			zstdDictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
				ID:       1,
				Contents: trainSamples,
				History:  lz4Dict,
				Level:    zstd.SpeedDefault,
			})
			if err != nil {
				b.Fatal(err)
			}

			// Pre-compress testDocs for decode benchmarks and compute exact ratios.
			lz4Comp := make([][]byte, numTest)
			lz4DictComp := make([][]byte, numTest)
			zstdComp := make([][]byte, numTest)
			zliteComp := make([][]byte, numTest)

			var lz4Enc lz4.Compressor
			zstdEnc, err := zstd.NewWriter(nil, zstd.WithEncoderDict(zstdDictBytes), zstd.WithEncoderLevel(zstd.SpeedDefault))
			if err != nil {
				b.Fatal(err)
			}
			defer zstdEnc.Close()
			zstdDec, err := zstd.NewReader(nil, zstd.WithDecoderDicts(zstdDictBytes))
			if err != nil {
				b.Fatal(err)
			}
			defer zstdDec.Close()

			var lz4Tot, lz4DictTot, zstdTot, zliteTot int
			zSc := &zlite.Scratch{}
			for i, doc := range testDocs {
				dst := make([]byte, lz4.CompressBlockBound(len(doc)))
				n, err := lz4Enc.CompressBlock(doc, dst)
				if err != nil || n == 0 {
					lz4Comp[i] = append([]byte(nil), doc...)
				} else {
					lz4Comp[i] = dst[:n]
				}
				lz4Tot += len(lz4Comp[i])

				dstD := make([]byte, lz4.CompressBlockBound(len(doc)))
				nD, err := lz4Enc.CompressBlockWithDict(doc, dstD, lz4Dict)
				if err != nil || nD == 0 {
					lz4DictComp[i] = append([]byte(nil), doc...)
				} else {
					lz4DictComp[i] = dstD[:nD]
				}
				lz4DictTot += len(lz4DictComp[i])

				zstdComp[i] = zstdEnc.EncodeAll(doc, nil)
				zstdTot += len(zstdComp[i])

				zliteComp[i] = append([]byte(nil), zlite.EncodeWithScratch(nil, doc, zDict, zSc)...)
				zliteTot += len(zliteComp[i])
			}

			b.Run("Encode/PlainLZ4", func(b *testing.B) {
				var enc lz4.Compressor
				dst := make([]byte, lz4.CompressBlockBound(sz*2))
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, _ = enc.CompressBlock(testDocs[i%numTest], dst)
				}
				b.ReportMetric(float64(totalRaw)/float64(lz4Tot), "ratio")
			})
			b.Run("Encode/LZ4Dict", func(b *testing.B) {
				var enc lz4.Compressor
				dst := make([]byte, lz4.CompressBlockBound(sz*2))
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, _ = enc.CompressBlockWithDict(testDocs[i%numTest], dst, lz4Dict)
				}
				b.ReportMetric(float64(totalRaw)/float64(lz4DictTot), "ratio")
			})
			b.Run("Encode/ZSTDDict", func(b *testing.B) {
				dst := make([]byte, 0, sz*2)
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					dst = zstdEnc.EncodeAll(testDocs[i%numTest], dst[:0])
				}
				b.ReportMetric(float64(totalRaw)/float64(zstdTot), "ratio")
			})
			b.Run("Encode/ZLite", func(b *testing.B) {
				sc := &zlite.Scratch{}
				dst := make([]byte, 0, sz*2)
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					dst = zlite.EncodeWithScratch(dst, testDocs[i%numTest], zDict, sc)
				}
				b.ReportMetric(float64(totalRaw)/float64(zliteTot), "ratio")
			})

			b.Run("Decode/PlainLZ4", func(b *testing.B) {
				dst := make([]byte, sz*2)
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, _ = lz4.UncompressBlock(lz4Comp[i%numTest], dst)
				}
				b.ReportMetric(float64(totalRaw)/float64(lz4Tot), "ratio")
			})
			b.Run("Decode/LZ4Dict", func(b *testing.B) {
				dst := make([]byte, sz*2)
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, _ = lz4.UncompressBlockWithDict(lz4DictComp[i%numTest], dst, lz4Dict)
				}
				b.ReportMetric(float64(totalRaw)/float64(lz4DictTot), "ratio")
			})
			b.Run("Decode/ZSTDDict", func(b *testing.B) {
				dst := make([]byte, 0, sz*2)
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var derr error
					dst, derr = zstdDec.DecodeAll(zstdComp[i%numTest], dst[:0])
					if derr != nil {
						b.Fatal(derr)
					}
				}
				b.ReportMetric(float64(totalRaw)/float64(zstdTot), "ratio")
			})
			b.Run("Decode/ZLite", func(b *testing.B) {
				sc := &zlite.Scratch{}
				dst := make([]byte, 0, sz*2)
				b.SetBytes(avgRaw)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var derr error
					dst, derr = zlite.DecodeWithScratch(dst, zliteComp[i%numTest], zDict, sc)
					if derr != nil {
						b.Fatal(derr)
					}
				}
				b.ReportMetric(float64(totalRaw)/float64(zliteTot), "ratio")
			})
		})
	}
}
