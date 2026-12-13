package valuelog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/snissn/compress/zstd"
)

func makeBlueskyJSONFrame(rng *rand.Rand, targetSize int) []byte {
	var buf bytes.Buffer
	buf.Grow(targetSize + 512)
	langs := []string{"en", "ja", "pt", "es", "fr", "de"}
	collections := []string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost", "app.bsky.graph.follow"}
	words := []string{
		"building", "distributed", "storage", "engine", "compression", "dictionary",
		"throughput", "latency", "snapshot", "index", "benchmark", "streaming",
		"federated", "protocol", "network", "timeline", "update", "release",
		"performance", "memory", "cache", "query", "vector", "schema",
	}
	for buf.Len() < targetSize {
		col := collections[rng.Intn(len(collections))]
		lang := langs[rng.Intn(len(langs))]
		did := fmt.Sprintf("did:plc:%08x%08x%08x", rng.Uint32(), rng.Uint32(), rng.Uint32())
		cid := fmt.Sprintf("bafyrei%08x%08x%08x%08x", rng.Uint32(), rng.Uint32(), rng.Uint32(), rng.Uint32())
		rkey := fmt.Sprintf("3k%010x", rng.Uint64()&0xffffffffff)
		sec := rng.Intn(60)
		ms := rng.Intn(1000)
		fmt.Fprintf(&buf, `{"$type":"%s","createdAt":"2026-04-01T12:%02d:%02d.%03dZ","langs":["%s"],"did":"%s","uri":"at://%s/%s/%s","cid":"%s","text":"`,
			col, rng.Intn(60), sec, ms, lang, did, did, col, rkey, cid)
		nWords := 6 + rng.Intn(12)
		for w := 0; w < nWords; w++ {
			if w > 0 {
				buf.WriteByte(' ')
			}
			buf.WriteString(words[rng.Intn(len(words))])
		}
		buf.WriteString(`","reply":{"root":{"cid":"`)
		fmt.Fprintf(&buf, "bafyrei%08x%08x", rng.Uint32(), rng.Uint32())
		buf.WriteString(`","uri":"at://`)
		buf.WriteString(did)
		buf.WriteString(`/app.bsky.feed.post/`)
		buf.WriteString(rkey)
		buf.WriteString(`"}}}`)
		buf.WriteByte('\n')
	}
	out := buf.Bytes()
	if len(out) > targetSize {
		out = out[:targetSize]
	}
	res := make([]byte, len(out))
	copy(res, out)
	return res
}

func makeStructuredKVFrame(rng *rand.Rand, targetSize int) []byte {
	var buf bytes.Buffer
	buf.Grow(targetSize + 256)
	modules := []string{"bank/balances", "staking/validators", "gov/proposals", "auth/accounts", "ibc/channels"}
	statuses := []string{"BOND_STATUS_BONDED", "BOND_STATUS_UNBONDING", "BOND_STATUS_UNBONDED"}
	for buf.Len() < targetSize {
		mod := modules[rng.Intn(len(modules))]
		status := statuses[rng.Intn(len(statuses))]
		fmt.Fprintf(&buf, "module=%s|addr=cosmos1%08x%08x%08x|height=%d|status=%s|tokens=%d|shares=%d.%06d|commission=0.%04d|hash=%016x\n",
			mod, rng.Uint32(), rng.Uint32(), rng.Uint32(),
			18000000+rng.Intn(500000),
			status,
			1000000+rng.Int63n(900000000),
			100000+rng.Intn(900000), rng.Intn(1000000),
			rng.Intn(2000),
			rng.Uint64(),
		)
	}
	out := buf.Bytes()
	if len(out) > targetSize {
		out = out[:targetSize]
	}
	res := make([]byte, len(out))
	copy(res, out)
	return res
}

func makeOuterLeafFrame(rng *rand.Rand, targetSize int) []byte {
	var buf bytes.Buffer
	buf.Grow(targetSize + 128)
	baseSeq := uint64(rng.Intn(100000)) * 100
	var hdr [8]byte
	for i := 0; buf.Len() < targetSize; i++ {
		key := fmt.Sprintf("ns/prod/tenant-%04d/account/%012d/meta", rng.Intn(16), baseSeq+uint64(i))
		val := fmt.Sprintf(`{"ver":2,"tier":"standard","region":"us-east-1","seq":%d,"flags":%d,"checksum":"%08x"}`,
			baseSeq+uint64(i), rng.Intn(16), rng.Uint32())
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(key)))
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(val)))
		buf.Write(hdr[:])
		buf.WriteString(key)
		buf.WriteString(val)
	}
	out := buf.Bytes()
	if len(out) > targetSize {
		out = out[:targetSize]
	}
	res := make([]byte, len(out))
	copy(res, out)
	return res
}

func buildDatasetForLZ4DictBench(dataset string, frameSize int) (frames [][]byte, zstdDict []byte, rawHistory []byte, err error) {
	rng := rand.New(rand.NewSource(42 + int64(frameSize)))
	var gen func(*rand.Rand, int) []byte
	switch dataset {
	case "bluesky_json":
		gen = makeBlueskyJSONFrame
	case "structured_kv":
		gen = makeStructuredKVFrame
	case "outer_leaf":
		gen = makeOuterLeafFrame
	default:
		return nil, nil, nil, fmt.Errorf("unknown dataset %q", dataset)
	}

	trainSamples := make([][]byte, 128)
	var historyBuf bytes.Buffer
	for i := range trainSamples {
		s := gen(rng, 2048)
		trainSamples[i] = s
		if historyBuf.Len() < 64<<10 {
			historyBuf.Write(s)
		}
	}
	rawHistory = historyBuf.Bytes()
	if len(rawHistory) > 64<<10 {
		rawHistory = rawHistory[len(rawHistory)-(64<<10):]
	}
	rawHistory = append([]byte(nil), rawHistory...)

	zstdDict, err = zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: trainSamples,
		History:  rawHistory,
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil {
		return nil, nil, nil, err
	}

	const numFrames = 64
	frames = make([][]byte, numFrames)
	for i := range frames {
		frames[i] = gen(rng, frameSize)
	}
	return frames, zstdDict, rawHistory, nil
}

func BenchmarkLZ4DictVsZSTDDict(b *testing.B) {
	datasets := []string{"bluesky_json", "structured_kv", "outer_leaf"}
	sizes := []int{1 << 10, 4 << 10, 16 << 10, 64 << 10}

	for _, ds := range datasets {
		for _, sz := range sizes {
			frames, zstdDict, rawHistory, err := buildDatasetForLZ4DictBench(ds, sz)
			if err != nil {
				b.Fatalf("buildDataset(%s, %d): %v", ds, sz, err)
			}

			type codecCase struct {
				name   string
				encode func(src, dst []byte) ([]byte, error)
				decode func(src, dst []byte, rawLen int) ([]byte, error)
			}

			var lz4Comp lz4.Compressor
			plainZstdEnc, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithWindowSize(1<<20),
				zstd.WithEncoderConcurrency(1),
				zstd.WithEncoderCRC(false),
			)
			if err != nil {
				b.Fatalf("plain zstd enc: %v", err)
			}
			plainZstdDec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
			if err != nil {
				b.Fatalf("plain zstd dec: %v", err)
			}
			dictZstdNoEntEnc, err := zstd.NewWriter(nil,
				zstd.WithEncoderDict(zstdDict),
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithNoEntropyCompression(true),
				zstd.WithDictFastDecode(true),
				zstd.WithEncoderConcurrency(1),
				zstd.WithEncoderCRC(false),
			)
			if err != nil {
				b.Fatalf("dict zstd noent enc: %v", err)
			}
			dictZstdEntEnc, err := zstd.NewWriter(nil,
				zstd.WithEncoderDict(zstdDict),
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithNoEntropyCompression(false),
				zstd.WithDictFastDecode(true),
				zstd.WithEncoderConcurrency(1),
				zstd.WithEncoderCRC(false),
			)
			if err != nil {
				b.Fatalf("dict zstd ent enc: %v", err)
			}
			dictZstdDec, err := zstd.NewReader(nil,
				zstd.WithDecoderDicts(zstdDict),
				zstd.WithDecoderConcurrency(1),
			)
			if err != nil {
				b.Fatalf("dict zstd dec: %v", err)
			}

			cases := []codecCase{
				{
					name: "plain_lz4",
					encode: func(src, dst []byte) ([]byte, error) {
						bound := lz4.CompressBlockBound(len(src))
						if cap(dst) < bound {
							dst = make([]byte, bound)
						}
						n, err := lz4Comp.CompressBlock(src, dst[:bound])
						if err != nil {
							return nil, err
						}
						if n <= 0 {
							return src, nil
						}
						return dst[:n], nil
					},
					decode: func(src, dst []byte, rawLen int) ([]byte, error) {
						if cap(dst) < rawLen {
							dst = make([]byte, rawLen)
						}
						n, err := lz4.UncompressBlock(src, dst[:rawLen])
						if err != nil {
							return nil, err
						}
						return dst[:n], nil
					},
				},
				{
					name: "lz4_dict_full",
					encode: func(src, dst []byte) ([]byte, error) {
						bound := lz4.CompressBlockBound(len(src))
						if cap(dst) < bound {
							dst = make([]byte, bound)
						}
						n, err := lz4Comp.CompressBlockWithDict(src, dst[:bound], zstdDict)
						if err != nil {
							return nil, err
						}
						if n <= 0 {
							return src, nil
						}
						return dst[:n], nil
					},
					decode: func(src, dst []byte, rawLen int) ([]byte, error) {
						if cap(dst) < rawLen {
							dst = make([]byte, rawLen)
						}
						n, err := lz4.UncompressBlockWithDict(src, dst[:rawLen], zstdDict)
						if err != nil {
							return nil, err
						}
						return dst[:n], nil
					},
				},
				{
					name: "lz4_dict_raw",
					encode: func(src, dst []byte) ([]byte, error) {
						bound := lz4.CompressBlockBound(len(src))
						if cap(dst) < bound {
							dst = make([]byte, bound)
						}
						n, err := lz4Comp.CompressBlockWithDict(src, dst[:bound], rawHistory)
						if err != nil {
							return nil, err
						}
						if n <= 0 {
							return src, nil
						}
						return dst[:n], nil
					},
					decode: func(src, dst []byte, rawLen int) ([]byte, error) {
						if cap(dst) < rawLen {
							dst = make([]byte, rawLen)
						}
						n, err := lz4.UncompressBlockWithDict(src, dst[:rawLen], rawHistory)
						if err != nil {
							return nil, err
						}
						return dst[:n], nil
					},
				},
				{
					name: "plain_zstd",
					encode: func(src, dst []byte) ([]byte, error) {
						return plainZstdEnc.EncodeAll(src, dst[:0]), nil
					},
					decode: func(src, dst []byte, rawLen int) ([]byte, error) {
						return plainZstdDec.DecodeAll(src, dst[:0])
					},
				},
				{
					name: "zstd_dict_noent",
					encode: func(src, dst []byte) ([]byte, error) {
						return dictZstdNoEntEnc.EncodeAll(src, dst[:0]), nil
					},
					decode: func(src, dst []byte, rawLen int) ([]byte, error) {
						return dictZstdDec.DecodeAll(src, dst[:0])
					},
				},
				{
					name: "zstd_dict_ent",
					encode: func(src, dst []byte) ([]byte, error) {
						return dictZstdEntEnc.EncodeAll(src, dst[:0]), nil
					},
					decode: func(src, dst []byte, rawLen int) ([]byte, error) {
						return dictZstdDec.DecodeAll(src, dst[:0])
					},
				},
			}

			for _, tc := range cases {
				encodedFrames := make([][]byte, len(frames))
				var totalRaw, totalEnc int64
				decScratch := make([]byte, sz+zstdDecodeFastSlack)
				for i, f := range frames {
					enc, err := tc.encode(f, nil)
					if err != nil {
						b.Fatalf("%s/%d/%s encode: %v", ds, sz, tc.name, err)
					}
					encodedFrames[i] = append([]byte(nil), enc...)
					totalRaw += int64(len(f))
					totalEnc += int64(len(enc))

					dec, err := tc.decode(encodedFrames[i], decScratch, len(f))
					if err != nil {
						b.Fatalf("%s/%d/%s decode: %v", ds, sz, tc.name, err)
					}
					if !bytes.Equal(dec, f) {
						b.Fatalf("%s/%d/%s roundtrip mismatch", ds, sz, tc.name)
					}
				}
				ratio := float64(totalEnc) / float64(totalRaw)

				b.Run(fmt.Sprintf("%s/%dB/%s/encode", ds, sz, tc.name), func(b *testing.B) {
					dst := make([]byte, lz4.CompressBlockBound(sz)+1024)
					b.SetBytes(int64(sz))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						out, err := tc.encode(frames[i%len(frames)], dst)
						if err != nil {
							b.Fatal(err)
						}
						if len(out) == 0 {
							b.Fatal("empty")
						}
					}
					b.ReportMetric(ratio, "ratio")
				})

				b.Run(fmt.Sprintf("%s/%dB/%s/decode", ds, sz, tc.name), func(b *testing.B) {
					dst := make([]byte, sz+zstdDecodeFastSlack)
					b.SetBytes(int64(sz))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						idx := i % len(frames)
						out, err := tc.decode(encodedFrames[idx], dst, len(frames[idx]))
						if err != nil {
							b.Fatal(err)
						}
						if len(out) != len(frames[idx]) {
							b.Fatal("len mismatch")
						}
					}
					b.ReportMetric(ratio, "ratio")
				})
			}

			plainZstdEnc.Close()
			plainZstdDec.Close()
			dictZstdNoEntEnc.Close()
			dictZstdEntEnc.Close()
			dictZstdDec.Close()
		}
	}
}
