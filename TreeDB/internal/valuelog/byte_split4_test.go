package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
	templ "github.com/snissn/gomap/TreeDB/template"
)

func makeNormalizedFloat32Vectors(seed int64, count, dims int) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	out := make([][]byte, count)
	for i := 0; i < count; i++ {
		v := make([]float32, dims)
		var sumSq float64
		for j := 0; j < dims; j++ {
			x := float32(rng.NormFloat64())
			v[j] = x
			sumSq += float64(x * x)
		}
		inv := float32(1.0 / math.Sqrt(sumSq))
		buf := make([]byte, dims*4)
		for j := 0; j < dims; j++ {
			binary.LittleEndian.PutUint32(buf[j*4:], math.Float32bits(v[j]*inv))
		}
		out[i] = buf
	}
	return out
}

func makeBF16OriginFloat32Vectors(seed int64, count, dims int) [][]byte {
	vecs := makeNormalizedFloat32Vectors(seed, count, dims)
	for i := range vecs {
		for j := 0; j < dims; j++ {
			u := binary.LittleEndian.Uint32(vecs[i][j*4:])
			u &= 0xFFFF0000
			binary.LittleEndian.PutUint32(vecs[i][j*4:], u)
		}
	}
	return vecs
}

func makeStructuredUint32Arrays(seed int64, count, elems int) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	out := make([][]byte, count)
	for i := 0; i < count; i++ {
		buf := make([]byte, elems*4)
		for j := 0; j < elems; j++ {
			v := uint32(i*100 + j + rng.Intn(4096))
			binary.LittleEndian.PutUint32(buf[j*4:], v)
		}
		out[i] = buf
	}
	return out
}

func TestByteSplit4_DetectAndRoundTrip(t *testing.T) {
	gauss := makeNormalizedFloat32Vectors(1, 8, 1024)
	bf16 := makeBF16OriginFloat32Vectors(2, 8, 1024)
	u32 := makeStructuredUint32Arrays(3, 8, 1024)

	cases := []struct {
		name     string
		raw      []byte
		wantMode byteSplit4Mode
		minRatio float64
	}{
		{
			name:     "gaussian_float32_1024d_k1",
			raw:      gauss[0],
			wantMode: byteSplit4Rot1,
			minRatio: 1.08,
		},
		{
			name:     "gaussian_float32_1024d_k8",
			raw:      bytes.Join(gauss, nil),
			wantMode: byteSplit4Rot1,
			minRatio: 1.15,
		},
		{
			name:     "bf16_origin_float32_1024d_k1",
			raw:      bf16[0],
			wantMode: byteSplit4MSB,
			minRatio: 2.20,
		},
		{
			name:     "uint32_structured_1024_k1",
			raw:      u32[0],
			wantMode: byteSplit4MSB,
			minRatio: 1.90,
		},
	}

	var scratch blockCodecScratch
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := detectByteSplit4Mode(tc.raw); got != tc.wantMode {
				t.Fatalf("detectByteSplit4Mode=%d want=%d", got, tc.wantMode)
			}
			encoded, err := encodeByteSplit4PayloadWithScratch(tc.raw, nil, tc.wantMode == byteSplit4Rot1, &scratch)
			if err != nil {
				t.Fatalf("encodeByteSplit4PayloadWithScratch: %v", err)
			}
			ratio := float64(len(tc.raw)) / float64(len(encoded))
			if ratio < tc.minRatio {
				t.Fatalf("compression ratio=%.3fx < min=%.3fx (raw=%d encoded=%d)", ratio, tc.minRatio, len(tc.raw), len(encoded))
			}
			decoded, err := decodeBlockPayload(uint8(BlockCodecZSTDByteSplit4), encoded, uint32(len(tc.raw)), nil)
			if err != nil {
				t.Fatalf("decodeBlockPayload: %v", err)
			}
			if !bytes.Equal(decoded, tc.raw) {
				t.Fatalf("round-trip mismatch (len=%d/%d)", len(decoded), len(tc.raw))
			}
		})
	}
}

func TestByteSplit4_RejectsTextAndRandom(t *testing.T) {
	jsonDoc := bytes.Repeat([]byte(`{"id":"node-12345","kind":"function","path":"pkg/router/engine.go","line":42}`), 16)
	if got := detectByteSplit4Mode(jsonDoc); got != byteSplit4None {
		t.Fatalf("expected byteSplit4None for JSON text, got %d", got)
	}

	rng := rand.New(rand.NewSource(99))
	randomBuf := make([]byte, 4096)
	_, _ = rng.Read(randomBuf)
	if _, err := encodeByteSplit4PayloadWithScratch(randomBuf, nil, true, nil); !errors.Is(err, errEncodedTooLarge) {
		t.Fatalf("expected errEncodedTooLarge for incompressible random bytes, got %v", err)
	}
}

func TestByteSplit4_CorruptPayloads(t *testing.T) {
	vec := makeNormalizedFloat32Vectors(7, 1, 1024)[0]
	encoded, err := encodeByteSplit4PayloadWithScratch(vec, nil, true, nil)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	// Reserved bits set in flags byte.
	badFlags := append([]byte(nil), encoded...)
	badFlags[0] |= 0x80
	if _, err := decodeByteSplit4Payload(badFlags, uint32(len(vec)), nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for reserved flag bits, got %v", err)
	}

	// Truncated payload.
	if _, err := decodeByteSplit4Payload(encoded[:len(encoded)/2], uint32(len(vec)), nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for truncated payload, got %v", err)
	}

	// Wrong rawLen.
	if _, err := decodeByteSplit4Payload(encoded, uint32(len(vec)+4), nil); err == nil {
		t.Fatalf("expected error for mismatched rawLen")
	}
}

func TestByteSplit4_WriterReaderAutoAndCOW(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID := page.ValueLogFileID(1)

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecZSTD, true)

	vecs := makeNormalizedFloat32Vectors(11, 8, 1024)
	recs := make([]Record, len(vecs))
	for i := range vecs {
		recs[i] = Record{RID: uint64(i + 1), Value: vecs[i]}
	}
	ptrs, stats, err := w.AppendFrameWithStats(0, nil, recs)
	if err != nil {
		t.Fatalf("AppendFrameWithStats: %v", err)
	}
	if !stats.Kept || stats.StoredPayloadBytes >= stats.RawPayloadBytes {
		t.Fatalf("expected float32 vectors to compress automatically, got stats=%+v", stats)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })

	for i, ptr := range ptrs {
		got, err := ReadAtWithDict(f, ptr, true, nil, nil, nil, templ.DecodeOptions{})
		if err != nil {
			t.Fatalf("ReadAtWithDict[%d]: %v", i, err)
		}
		if !bytes.Equal(got, vecs[i]) {
			t.Fatalf("ReadAtWithDict[%d] mismatch", i)
		}
	}
}

func TestTinyFrameDoesNotPoisonBackoff(t *testing.T) {
	w := NewWriterWithSink(io.Discard, page.ValueLogFileID(1))
	w.SetBlockCompression(BlockCodecZSTD, true)

	// Write a tiny 28-byte frame (smaller than zstd header overhead).
	_, statsTiny, err := w.AppendFrameWithStats(0, nil, []Record{{RID: 1, Value: []byte("tiny-28-byte-leaf-payload-01")}})
	if err != nil {
		t.Fatalf("tiny frame: %v", err)
	}
	if statsTiny.Attempted || statsTiny.Kept {
		t.Fatalf("expected tiny frame to skip compression attempt, got %+v", statsTiny)
	}

	// The very next compressible 4KB frame MUST be compressed, not skipped!
	big := bytes.Repeat([]byte("compressible-leaf-page-entry-key-value-"), 128)
	_, statsBig, err := w.AppendFrameWithStats(0, nil, []Record{{RID: 2, Value: big}})
	if err != nil {
		t.Fatalf("big frame: %v", err)
	}
	if !statsBig.Attempted || !statsBig.Kept || statsBig.StoredPayloadBytes >= len(big)/2 {
		t.Fatalf("expected large frame after tiny frame to compress cleanly, got %+v", statsBig)
	}
}

// TestDecodeByteSplit4PayloadWithDecoder_PooledScratchZeroAlloc verifies that
// decoding a multi-plane byte-split4 compressed payload with a reused
// destination buffer and pooled scratch allocates zero heap objects in steady
// state, while preserving exact round-trip parity.
func TestDecodeByteSplit4PayloadWithDecoder_PooledScratchZeroAlloc(t *testing.T) {
	vecs := makeNormalizedFloat32Vectors(7, 1, 1024)
	raw := vecs[0] // 4096 bytes (representative leaf/vector page size)
	encoded, err := encodeByteSplit4PayloadWithScratch(raw, nil, true, nil)
	if err != nil {
		t.Fatalf("encodeByteSplit4PayloadWithScratch: %v", err)
	}

	dec, err := getNoDictDecoder()
	if err != nil {
		t.Fatalf("getNoDictDecoder: %v", err)
	}
	defer putNoDictDecoder(dec)

	dst := make([]byte, len(raw))
	// Warm the scratch pool and verify round-trip correctness.
	out, err := decodeByteSplit4PayloadWithDecoder(dec, encoded, uint32(len(raw)), dst[:0])
	if err != nil {
		t.Fatalf("decodeByteSplit4PayloadWithDecoder(warm): %v", err)
	}
	if !bytes.Equal(out, raw) {
		t.Fatalf("decoded payload mismatch")
	}

	allocs := testing.AllocsPerRun(200, func() {
		got, err := decodeByteSplit4PayloadWithDecoder(dec, encoded, uint32(len(raw)), dst[:0])
		if err != nil || len(got) != len(raw) {
			t.Fatalf("decode failed: len=%d err=%v", len(got), err)
		}
	})
	t.Logf("decodeByteSplit4PayloadWithDecoder(4096B) allocs/op=%.1f (race=%v)", allocs, byteSplit4TestRaceEnabled)
	if !byteSplit4TestRaceEnabled && allocs > 0.5 {
		t.Fatalf("decodeByteSplit4PayloadWithDecoder allocs/op=%.1f, want 0 (pooled scratch regression)", allocs)
	}
}

func BenchmarkByteSplit4_Float32_1024d(b *testing.B) {
	const (
		numVecs = 10000
		dims    = 1024
		groupK  = 8
	)
	datasets := []struct {
		name string
		vecs [][]byte
	}{
		{"gaussian_f32_1024d", makeNormalizedFloat32Vectors(42, numVecs, dims)},
		{"bf16_origin_f32_1024d", makeBF16OriginFloat32Vectors(42, numVecs, dims)},
		{"uint32_structured_1024", makeStructuredUint32Arrays(42, numVecs, dims)},
	}

	for _, ds := range datasets {
		b.Run(ds.name+"/raw_zstd", func(b *testing.B) {
			var scratch blockCodecScratch
			var rawBuf, dst []byte
			var rawTotal, compTotal int64
			b.ResetTimer()
			for it := 0; it < b.N; it++ {
				rawTotal, compTotal = 0, 0
				for i := 0; i < len(ds.vecs); i += groupK {
					end := i + groupK
					if end > len(ds.vecs) {
						end = len(ds.vecs)
					}
					rawBuf = rawBuf[:0]
					for j := i; j < end; j++ {
						rawBuf = append(rawBuf, ds.vecs[j]...)
					}
					rawTotal += int64(len(rawBuf))
					enc, err := encodeBlockPayloadWithScratch(BlockCodecZSTD, rawBuf, dst[:0], &scratch)
					if err != nil || len(enc) >= len(rawBuf) {
						compTotal += int64(len(rawBuf))
					} else {
						dst = enc
						compTotal += int64(len(enc))
					}
				}
			}
			b.SetBytes(rawTotal)
			b.ReportMetric(float64(rawTotal)/float64(compTotal), "ratio_x")
			b.ReportMetric(float64(compTotal)/1e6, "stored_MB")
		})

		b.Run(ds.name+"/bytesplit4_zstd", func(b *testing.B) {
			var scratch blockCodecScratch
			var rawBuf, dst []byte
			var rawTotal, compTotal int64
			b.ResetTimer()
			for it := 0; it < b.N; it++ {
				rawTotal, compTotal = 0, 0
				for i := 0; i < len(ds.vecs); i += groupK {
					end := i + groupK
					if end > len(ds.vecs) {
						end = len(ds.vecs)
					}
					rawBuf = rawBuf[:0]
					for j := i; j < end; j++ {
						rawBuf = append(rawBuf, ds.vecs[j]...)
					}
					rawTotal += int64(len(rawBuf))
					mode := detectByteSplit4Mode(rawBuf)
					enc, err := encodeByteSplit4PayloadWithScratch(rawBuf, dst[:0], mode == byteSplit4Rot1, &scratch)
					if err != nil || len(enc) >= len(rawBuf) {
						compTotal += int64(len(rawBuf))
					} else {
						dst = enc
						compTotal += int64(len(enc))
					}
				}
			}
			b.SetBytes(rawTotal)
			b.ReportMetric(float64(rawTotal)/float64(compTotal), "ratio_x")
			b.ReportMetric(float64(compTotal)/1e6, "stored_MB")
		})
	}
}
