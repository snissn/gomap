package treedb_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/snissn/compress/zstd"
	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/internal/zlite"
	lz4 "github.com/snissn/lz4/v4"
)

// showcaseDoc generates realistic 1–2 KiB Bluesky-like Jetstream JSON documents
// representing a real TreeDB structured-document KV workload.
func showcaseDoc(rng *rand.Rand, idx int) []byte {
	const base32 = "abcdefghijklmnopqrstuvwxyz234567"
	randB32 := func(n int) string {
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
		"metrics", "tracing", "logging", "alerting", "dashboard", "client", "server",
		"browser", "mobile", "desktop", "feature", "roadmap", "community", "article",
		"podcast", "reading", "writing", "building", "shipping", "learning", "curious",
		"thought", "question", "answer", "example", "detail", "summary", "context",
		"history", "future", "science", "physics", "climate", "energy", "transit",
		"bicycle", "running", "cooking", "kitchen", "garden", "music", "concert",
		"cinema", "theater", "gallery", "museum", "library", "archive", "startup",
		"founder", "product", "growth", "pricing", "support", "feedback", "account",
		"session", "payment", "invoice", "receipt", "billing", "upgrade", "version",
		"channel", "message", "comment", "mention", "hashtag", "picture", "caption",
		"preview", "snippet", "payload", "segment", "pointer", "journal", "durable",
	}
	langs := []string{"en", "ja", "es", "de", "fr", "pt"}

	targetSize := 1024 + rng.Intn(1024) // 1–2 KiB records
	var buf bytes.Buffer
	buf.Grow(targetSize + 256)

	did := "did:plc:" + randB32(24)
	rkey := "3l" + randB32(11)
	cid := "bafyreig" + randB32(52)
	rev := "3l" + randB32(11)

	fmt.Fprintf(&buf, `{"seq":%d,"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":%q,"operation":"create","collection":"app.bsky.feed.post","rkey":%q,"cid":%q,"record":{"$type":"app.bsky.feed.post","createdAt":"2026-05-14T%02d:%02d:%02d.%03dZ","langs":[%q],"text":"`,
		idx, did, 1747245600000000+int64(idx)*1000+rng.Int63n(999), rev, rkey, cid,
		rng.Intn(24), rng.Intn(60), rng.Intn(60), rng.Intn(1000), langs[rng.Intn(len(langs))])

	textWords := 25 + rng.Intn(50)
	for i := 0; i < textWords; i++ {
		if i > 0 {
			buf.WriteByte(' ')
		}
		buf.WriteString(words[rng.Intn(len(words))])
		if rng.Intn(10) == 0 {
			fmt.Fprintf(&buf, "-%d", rng.Intn(9999))
		}
	}
	buf.WriteByte('"')

	if rng.Intn(10) < 6 {
		pDid := "did:plc:" + randB32(24)
		pRkey := "3l" + randB32(11)
		pCid := "bafyreig" + randB32(52)
		fmt.Fprintf(&buf, `,"reply":{"parent":{"cid":%q,"uri":"at://%s/app.bsky.feed.post/%s"},"root":{"cid":%q,"uri":"at://%s/app.bsky.feed.post/%s"}}`,
			pCid, pDid, pRkey, pCid, pDid, pRkey)
	}

	facetIdx := 0
	for buf.Len()+160 < targetSize {
		if facetIdx == 0 {
			buf.WriteString(`,"facets":[`)
		} else {
			buf.WriteByte(',')
		}
		start := facetIdx * 10
		fmt.Fprintf(&buf, `{"index":{"byteStart":%d,"byteEnd":%d},"features":[{"$type":"app.bsky.richtext.facet#tag","tag":%q}]}`,
			start, start+7, words[rng.Intn(len(words))])
		facetIdx++
	}
	if facetIdx > 0 {
		buf.WriteByte(']')
	}
	buf.WriteString(`}}}`)
	return buf.Bytes()
}

type showcaseCodec struct {
	name      string
	dictBytes []byte
	encode    func(dst, src []byte) []byte
	decode    func(dst, src []byte) ([]byte, error)
	closeFn   func()
}

func buildShowcaseCodecs(tb testing.TB, trainSamples [][]byte) []showcaseCodec {
	tb.Helper()

	// 1. Plain LZ4 (length-prefixed block: [flag:1][rawLen:uvarint][payload]).
	var plainEnc lz4.Compressor
	plainLZ4 := showcaseCodec{
		name: "PlainLZ4",
		encode: func(dst, src []byte) []byte {
			dst = dst[:0]
			var hdr [1 + binary.MaxVarintLen64]byte
			nHdr := 1 + binary.PutUvarint(hdr[1:], uint64(len(src)))
			need := nHdr + lz4.CompressBlockBound(len(src))
			if cap(dst) < need {
				dst = make([]byte, need)
			} else {
				dst = dst[:need]
			}
			n, err := plainEnc.CompressBlock(src, dst[nHdr:])
			if err != nil || n == 0 || n >= len(src) {
				hdr[0] = 0 // raw
				copy(dst, hdr[:nHdr])
				copy(dst[nHdr:], src)
				return dst[:nHdr+len(src)]
			}
			hdr[0] = 1 // lz4
			copy(dst, hdr[:nHdr])
			return dst[:nHdr+n]
		},
		decode: func(dst, src []byte) ([]byte, error) {
			if len(src) < 2 {
				return nil, fmt.Errorf("short lz4 block")
			}
			flag := src[0]
			rawLen, n := binary.Uvarint(src[1:])
			if n <= 0 {
				return nil, fmt.Errorf("bad lz4 header")
			}
			payload := src[1+n:]
			if cap(dst) < int(rawLen) {
				dst = make([]byte, rawLen)
			} else {
				dst = dst[:rawLen]
			}
			if flag == 0 {
				copy(dst, payload)
				return dst, nil
			}
			decLen, err := lz4.UncompressBlock(payload, dst)
			if err != nil || decLen != int(rawLen) {
				return nil, fmt.Errorf("lz4 decode failed: %w", err)
			}
			return dst[:decLen], nil
		},
	}

	// 2. LZ4-dict (64 KiB raw history tail).
	var lz4DictBuf bytes.Buffer
	for _, s := range trainSamples {
		if lz4DictBuf.Len() >= 64<<10 {
			break
		}
		lz4DictBuf.Write(s)
	}
	lz4Dict := lz4DictBuf.Bytes()
	if len(lz4Dict) > 64<<10 {
		lz4Dict = lz4Dict[len(lz4Dict)-64<<10:]
	}
	var dictLZ4Enc lz4.Compressor
	lz4DictCodec := showcaseCodec{
		name:      "LZ4Dict",
		dictBytes: lz4Dict,
		encode: func(dst, src []byte) []byte {
			dst = dst[:0]
			var hdr [1 + binary.MaxVarintLen64]byte
			nHdr := 1 + binary.PutUvarint(hdr[1:], uint64(len(src)))
			need := nHdr + lz4.CompressBlockBound(len(src))
			if cap(dst) < need {
				dst = make([]byte, need)
			} else {
				dst = dst[:need]
			}
			n, err := dictLZ4Enc.CompressBlockWithDict(src, dst[nHdr:], lz4Dict)
			if err != nil || n == 0 || n >= len(src) {
				hdr[0] = 0
				copy(dst, hdr[:nHdr])
				copy(dst[nHdr:], src)
				return dst[:nHdr+len(src)]
			}
			hdr[0] = 1
			copy(dst, hdr[:nHdr])
			return dst[:nHdr+n]
		},
		decode: func(dst, src []byte) ([]byte, error) {
			if len(src) < 2 {
				return nil, fmt.Errorf("short lz4-dict block")
			}
			flag := src[0]
			rawLen, n := binary.Uvarint(src[1:])
			if n <= 0 {
				return nil, fmt.Errorf("bad lz4-dict header")
			}
			payload := src[1+n:]
			if cap(dst) < int(rawLen) {
				dst = make([]byte, rawLen)
			} else {
				dst = dst[:rawLen]
			}
			if flag == 0 {
				copy(dst, payload)
				return dst, nil
			}
			decLen, err := lz4.UncompressBlockWithDict(payload, dst, lz4Dict)
			if err != nil || decLen != int(rawLen) {
				return nil, fmt.Errorf("lz4-dict decode failed: %w", err)
			}
			return dst[:decLen], nil
		},
	}

	// 3. Standard ZSTD-dict (SpeedDefault) with the exact same 64 KiB history budget.
	zstdDictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: trainSamples,
		History:  lz4Dict,
		Level:    zstd.SpeedDefault,
	})
	if err != nil {
		tb.Fatalf("zstd.BuildDict failed: %v", err)
	}
	zstdEnc, err := zstd.NewWriter(nil, zstd.WithEncoderDict(zstdDictBytes), zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		tb.Fatalf("zstd.NewWriter failed: %v", err)
	}
	zstdDec, err := zstd.NewReader(nil, zstd.WithDecoderDicts(zstdDictBytes))
	if err != nil {
		zstdEnc.Close()
		tb.Fatalf("zstd.NewReader failed: %v", err)
	}
	zstdCodec := showcaseCodec{
		name:      "ZSTDDict",
		dictBytes: zstdDictBytes,
		encode: func(dst, src []byte) []byte {
			return zstdEnc.EncodeAll(src, dst[:0])
		},
		decode: func(dst, src []byte) ([]byte, error) {
			return zstdDec.DecodeAll(src, dst[:0])
		},
		closeFn: func() {
			zstdEnc.Close()
			zstdDec.Close()
		},
	}

	// 4. Proposal B (ZLite).
	zDict, err := zlite.TrainDict(trainSamples, zlite.MaxDictHistory)
	if err != nil {
		zstdCodec.closeFn()
		tb.Fatalf("zlite.TrainDict failed: %v", err)
	}
	zDictBytes, err := zDict.MarshalBinary()
	if err != nil {
		zstdCodec.closeFn()
		tb.Fatalf("zlite.MarshalBinary failed: %v", err)
	}
	zDictReloaded, err := zlite.UnmarshalDict(zDictBytes)
	if err != nil {
		zstdCodec.closeFn()
		tb.Fatalf("zlite.UnmarshalDict failed: %v", err)
	}
	zEncSc := &zlite.Scratch{}
	zDecSc := &zlite.Scratch{}
	zliteCodec := showcaseCodec{
		name:      "ZLite",
		dictBytes: zDictBytes,
		encode: func(dst, src []byte) []byte {
			return zlite.EncodeWithScratch(dst, src, zDict, zEncSc)
		},
		decode: func(dst, src []byte) ([]byte, error) {
			return zlite.DecodeWithScratch(dst, src, zDictReloaded, zDecSc)
		},
	}

	return []showcaseCodec{plainLZ4, lz4DictCodec, zstdCodec, zliteCodec}
}

func dirSizeBytes(tb testing.TB, dir string) int64 {
	tb.Helper()
	var total int64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			info, ierr := d.Info()
			if ierr != nil {
				return ierr
			}
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		tb.Fatalf("WalkDir(%s) failed: %v", dir, err)
	}
	return total
}

func openShowcaseDB(tb testing.TB, dir string) *treedb.DB {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	db, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open failed: %v", err)
	}
	return db
}

// TestTreeDBZLiteShowcase runs an end-to-end TreeDB bulk-load + checkpoint +
// random point-read showcase comparing PlainLZ4, LZ4Dict, ZSTDDict, and ZLite
// on 1–2 KiB Bluesky JSON documents.
//
// Set TREEDB_ZLITE_SHOWCASE_N=50000 to run the full 50k-record showcase.
func TestTreeDBZLiteShowcase(t *testing.T) {
	numRecords := 5000
	if testing.Short() {
		numRecords = 1000
	}
	if envN := os.Getenv("TREEDB_ZLITE_SHOWCASE_N"); envN != "" {
		if parsed, err := strconv.Atoi(envN); err == nil && parsed > 0 {
			numRecords = parsed
		}
	}

	rng := rand.New(rand.NewSource(20260514))
	trainSamples := make([][]byte, 200)
	for i := range trainSamples {
		trainSamples[i] = showcaseDoc(rng, -i-1)
	}

	keys := make([][]byte, numRecords)
	docs := make([][]byte, numRecords)
	var totalRawBytes int64
	for i := 0; i < numRecords; i++ {
		keys[i] = []byte(fmt.Sprintf("bsky/post/%08d", i))
		docs[i] = showcaseDoc(rng, i)
		totalRawBytes += int64(len(docs[i]))
	}

	// Deterministic random point-read order.
	readOrder := make([]int, numRecords)
	for i := range readOrder {
		readOrder[i] = rng.Intn(numRecords)
	}

	codecs := buildShowcaseCodecs(t, trainSamples)
	defer func() {
		for _, c := range codecs {
			if c.closeFn != nil {
				c.closeFn()
			}
		}
	}()

	type row struct {
		name        string
		compBytes   int64
		diskBytes   int64
		ingestDur   time.Duration
		readDur     time.Duration
		p50Lat      time.Duration
		p99Lat      time.Duration
		ingestRecPS float64
		ingestMBPS  float64
		readQPS     float64
	}
	rows := make([]row, 0, len(codecs))

	for _, c := range codecs {
		dir := t.TempDir()
		db := openShowcaseDB(t, dir)

		// Persist dictionary metadata inside TreeDB when present.
		if len(c.dictBytes) > 0 {
			if err := db.Set([]byte("__meta/dict"), c.dictBytes); err != nil {
				db.Close()
				t.Fatalf("%s: Set dict failed: %v", c.name, err)
			}
		}

		// Bulk load in batches of 500 records.
		var compBuf []byte
		var totalComp int64
		tIngest := time.Now()
		const batchSize = 500
		for start := 0; start < numRecords; start += batchSize {
			end := min(start+batchSize, numRecords)
			b := db.NewBatch()
			for i := start; i < end; i++ {
				compBuf = c.encode(compBuf, docs[i])
				totalComp += int64(len(compBuf))
				if err := b.Set(keys[i], compBuf); err != nil {
					b.Close()
					db.Close()
					t.Fatalf("%s: Batch.Set failed: %v", c.name, err)
				}
			}
			if err := b.Write(); err != nil {
				b.Close()
				db.Close()
				t.Fatalf("%s: Batch.Write failed: %v", c.name, err)
			}
			_ = b.Close()
		}
		if err := db.Checkpoint(); err != nil {
			db.Close()
			t.Fatalf("%s: Checkpoint failed: %v", c.name, err)
		}
		ingestDur := time.Since(tIngest)
		diskBytes := dirSizeBytes(t, dir)

		// Random point reads + lossless round-trip verification + latency percentiles.
		lats := make([]time.Duration, len(readOrder))
		var decBuf []byte
		tRead := time.Now()
		for ri, idx := range readOrder {
			t0 := time.Now()
			rawVal, err := db.Get(keys[idx])
			if err != nil {
				db.Close()
				t.Fatalf("%s: Get(%s) failed: %v", c.name, keys[idx], err)
			}
			decBuf, err = c.decode(decBuf, rawVal)
			if err != nil {
				db.Close()
				t.Fatalf("%s: decode(%s) failed: %v", c.name, keys[idx], err)
			}
			lats[ri] = time.Since(t0)
			if !bytes.Equal(decBuf, docs[idx]) {
				db.Close()
				t.Fatalf("%s: round-trip mismatch at key %s", c.name, keys[idx])
			}
		}
		readDur := time.Since(tRead)
		if err := db.Close(); err != nil {
			t.Fatalf("%s: Close failed: %v", c.name, err)
		}

		slices.Sort(lats)
		p50 := lats[len(lats)/2]
		p99 := lats[(len(lats)*99)/100]

		rows = append(rows, row{
			name:        c.name,
			compBytes:   totalComp,
			diskBytes:   diskBytes,
			ingestDur:   ingestDur,
			readDur:     readDur,
			p50Lat:      p50,
			p99Lat:      p99,
			ingestRecPS: float64(numRecords) / ingestDur.Seconds(),
			ingestMBPS:  float64(totalRawBytes) / (1024 * 1024) / ingestDur.Seconds(),
			readQPS:     float64(len(readOrder)) / readDur.Seconds(),
		})
	}

	t.Logf("End-to-End TreeDB Showcase (%d records, %.2f MiB raw Bluesky JSON):", numRecords, float64(totalRawBytes)/(1024*1024))
	t.Logf("| Codec | Payload Ratio | On-Disk DB (MiB) | Ingest (rec/s) | Ingest (MB/s raw) | Random Get+Decode (QPS) | p50 (us) | p99 (us) |")
	t.Logf("|---|---:|---:|---:|---:|---:|---:|---:|")
	for _, r := range rows {
		ratio := float64(totalRawBytes) / float64(r.compBytes)
		t.Logf("| %-8s | %5.2fx | %8.2f | %10.0f | %8.1f | %12.0f | %6.2f | %6.2f |",
			r.name, ratio, float64(r.diskBytes)/(1024*1024), r.ingestRecPS, r.ingestMBPS, r.readQPS,
			float64(r.p50Lat.Nanoseconds())/1000.0, float64(r.p99Lat.Nanoseconds())/1000.0)
	}
}

// BenchmarkTreeDBZLiteShowcase benchmarks end-to-end random TreeDB point reads
// (DB.Get + codec decode) over 50,000 checkpointed 1–2 KiB Bluesky JSON records.
func BenchmarkTreeDBZLiteShowcase(b *testing.B) {
	const numRecords = 50000
	rng := rand.New(rand.NewSource(20260514))
	trainSamples := make([][]byte, 200)
	for i := range trainSamples {
		trainSamples[i] = showcaseDoc(rng, -i-1)
	}

	keys := make([][]byte, numRecords)
	docs := make([][]byte, numRecords)
	var totalRawBytes int64
	for i := 0; i < numRecords; i++ {
		keys[i] = []byte(fmt.Sprintf("bsky/post/%08d", i))
		docs[i] = showcaseDoc(rng, i)
		totalRawBytes += int64(len(docs[i]))
	}
	avgRaw := totalRawBytes / numRecords

	codecs := buildShowcaseCodecs(b, trainSamples)
	defer func() {
		for _, c := range codecs {
			if c.closeFn != nil {
				c.closeFn()
			}
		}
	}()

	for _, c := range codecs {
		b.Run(c.name, func(b *testing.B) {
			dir := b.TempDir()
			db := openShowcaseDB(b, dir)
			defer db.Close()

			if len(c.dictBytes) > 0 {
				if err := db.Set([]byte("__meta/dict"), c.dictBytes); err != nil {
					b.Fatal(err)
				}
			}

			var compBuf []byte
			var totalComp int64
			const batchSize = 500
			for start := 0; start < numRecords; start += batchSize {
				end := min(start+batchSize, numRecords)
				batch := db.NewBatch()
				for i := start; i < end; i++ {
					compBuf = c.encode(compBuf, docs[i])
					totalComp += int64(len(compBuf))
					if err := batch.Set(keys[i], compBuf); err != nil {
						batch.Close()
						b.Fatal(err)
					}
				}
				if err := batch.Write(); err != nil {
					batch.Close()
					b.Fatal(err)
				}
				_ = batch.Close()
			}
			if err := db.Checkpoint(); err != nil {
				b.Fatal(err)
			}
			diskBytes := dirSizeBytes(b, dir)

			readRng := rand.New(rand.NewSource(999))
			var decBuf []byte
			b.SetBytes(avgRaw)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				idx := readRng.Intn(numRecords)
				rawVal, err := db.Get(keys[idx])
				if err != nil {
					b.Fatal(err)
				}
				decBuf, err = c.decode(decBuf, rawVal)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(totalRawBytes)/float64(totalComp), "ratio")
			b.ReportMetric(float64(diskBytes)/(1024*1024), "disk_MiB")
		})
	}
}
