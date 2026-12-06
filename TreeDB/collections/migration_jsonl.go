package collections

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/buger/jsonparser"
	"github.com/snissn/compress/gzip"
	"github.com/snissn/compress/zstd"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// JSONLCompression selects the stream compression codec for collection JSONL
// export/import migrations.
type JSONLCompression string

const (
	JSONLCompressionNone JSONLCompression = "none"
	JSONLCompressionZstd JSONLCompression = "zstd"
	JSONLCompressionGzip JSONLCompression = "gzip"

	jsonlEnvelopeVersion      = 1
	defaultJSONLBufferSize    = 256 * 1024
	maxJSONLBufferSize        = 64 << 20
	defaultJSONLBatchSize     = 2048
	maxJSONLBatchSize         = 1 << 20
	maxRetainedBatchArenaCap  = 16 << 20
	jsonlStreamMagicZstdByte0 = 0x28
	jsonlStreamMagicZstdByte1 = 0xB5
	jsonlStreamMagicZstdByte2 = 0x2F
	jsonlStreamMagicZstdByte3 = 0xFD
	jsonlStreamMagicGzipByte0 = 0x1F
	jsonlStreamMagicGzipByte1 = 0x8B
)

var (
	jsonlKeyType       = []byte("type")
	jsonlKeyCollection = []byte("collection")
	jsonlKeyIDB64      = []byte("id_b64")
	jsonlKeyDoc        = []byte("doc")
	jsonlTypeDoc       = []byte("doc")
	jsonlTypeHeader    = []byte("header")
	jsonlTypeCol       = []byte("collection")
	jsonlTypeTrailer   = []byte("trailer")
	jsonlNewline       = []byte{'\n'}

	jsonlBufWriterPool = sync.Pool{
		New: func() any {
			return bufio.NewWriterSize(io.Discard, defaultJSONLBufferSize)
		},
	}
	jsonlBufReaderPool = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(bytes.NewReader(nil), defaultJSONLBufferSize)
		},
	}
	jsonlZstdWriterPool = sync.Pool{}
	jsonlZstdReaderPool = sync.Pool{}
)

func getJSONLBufWriter(w io.Writer, bufSize int) (*bufio.Writer, bool) {
	if bufSize == defaultJSONLBufferSize {
		bw := jsonlBufWriterPool.Get().(*bufio.Writer)
		bw.Reset(w)
		return bw, true
	}
	return bufio.NewWriterSize(w, bufSize), false
}

func putJSONLBufWriter(bw *bufio.Writer, pooled bool) {
	if !pooled || bw == nil {
		return
	}
	bw.Reset(io.Discard)
	jsonlBufWriterPool.Put(bw)
}

func getJSONLBufReader(r io.Reader) *bufio.Reader {
	br := jsonlBufReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

func putJSONLBufReader(br *bufio.Reader) {
	if br == nil {
		return
	}
	br.Reset(bytes.NewReader(nil))
	jsonlBufReaderPool.Put(br)
}

func getJSONLZstdWriter(w io.Writer) (*zstd.Encoder, error) {
	if v := jsonlZstdWriterPool.Get(); v != nil {
		enc := v.(*zstd.Encoder)
		enc.Reset(w)
		return enc, nil
	}
	return zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
}

func putJSONLZstdWriter(enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	enc.Reset(io.Discard)
	jsonlZstdWriterPool.Put(enc)
}

func getJSONLZstdReader(r io.Reader) (*zstd.Decoder, error) {
	if v := jsonlZstdReaderPool.Get(); v != nil {
		dec := v.(*zstd.Decoder)
		if err := dec.Reset(r); err != nil {
			dec.Close()
			return nil, err
		}
		return dec, nil
	}
	return zstd.NewReader(r, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
}

func putJSONLZstdReader(dec *zstd.Decoder) {
	if dec == nil {
		return
	}
	if err := dec.Reset(nil); err != nil {
		dec.Close()
		return
	}
	jsonlZstdReaderPool.Put(dec)
}

// ExportJSONLOptions configures collection-aware JSONL export.
type ExportJSONLOptions struct {
	// Collections restricts export to the named collections. When empty, all
	// collections in the manager are exported in sorted name order.
	Collections []string
	// Compression selects output stream compression ("none"/empty, "zstd", or
	// "gzip").
	Compression JSONLCompression
	// BufferSize sets the buffered writer size in bytes (0 = default 256 KiB;
	// negative or > 64 MiB is rejected).
	BufferSize int
}

// ExportJSONLStats summarizes a completed JSONL export.
type ExportJSONLStats struct {
	Collections      int
	Documents        int64
	BytesWritten     int64
	SHA256           string
	Duration         time.Duration
	CollectionCounts map[string]int64
}

// ImportJSONLOptions configures collection-aware JSONL import.
type ImportJSONLOptions struct {
	// TargetDocumentFormat overrides the document format for imported
	// collections unless preserved by PreserveBSON / PreserveTypedStorage or
	// overridden in CollectionFormatOverrides.
	TargetDocumentFormat DocumentFormat
	// CollectionFormatOverrides sets an explicit target document format for
	// specific collection names. Highest precedence.
	CollectionFormatOverrides map[string]DocumentFormat
	// PreserveBSON keeps source DocumentFormatBSON collections as BSON even when
	// TargetDocumentFormat is set. Defaults to true when TargetDocumentFormat is
	// non-empty.
	PreserveBSON *bool
	// PreserveTypedStorage keeps collections with typed-storage enabled on their
	// source document format when TargetDocumentFormat is
	// DocumentFormatTemplateV1. Defaults to true when TargetDocumentFormat ==
	// DocumentFormatTemplateV1.
	PreserveTypedStorage *bool
	// Compression overrides input decompression ("none", "zstd", "gzip"). When
	// empty, compression is auto-detected from stream magic bytes.
	Compression JSONLCompression
	// BatchSize sets the per-collection insert batch size (0 = default 2048;
	// negative or > 1048576 is rejected).
	BatchSize int
	// AllowOverwrite permits importing into collections that already exist and
	// contain documents, updating matching IDs in place via UpdateBatch and
	// inserting new IDs. When false (default), non-empty target collections are
	// rejected.
	//
	// Because streaming import flushes batches incrementally to preserve O(1)
	// memory, callers that require all-or-nothing atomicity on truncated or
	// corrupted streams must import into a fresh staging DB directory with
	// AllowOverwrite: false and swap directories only after ImportManagerJSONL
	// returns nil (trailer verified).
	AllowOverwrite bool
	// RebuildVectorIndexes rebuilds declared vector indexes after importing a
	// collection's documents. Defaults to true.
	RebuildVectorIndexes *bool
	// FlushAndCheckpoint flushes all collections (FlushAll) and checkpoints/syncs
	// backend storage (CheckpointStorage) before returning. Defaults to true.
	// When explicitly false, only collections with vector indexes rebuilt during
	// import are flushed prior to vector index rebuild.
	FlushAndCheckpoint *bool
}

// ImportJSONLStats summarizes a completed JSONL import.
type ImportJSONLStats struct {
	Collections       int
	Documents         int64
	BytesRead         int64
	SHA256            string
	Duration          time.Duration
	CollectionCounts  map[string]int64
	CollectionFormats map[string]DocumentFormat
}

type jsonlHeaderRecord struct {
	Type        string   `json:"type"`
	Version     int      `json:"version"`
	ExportedAt  string   `json:"exported_at"`
	Collections []string `json:"collections"`
}

type jsonlCollectionRecord struct {
	Type string         `json:"type"`
	Name string         `json:"name"`
	Meta CollectionMeta `json:"meta"`
}

type jsonlTrailerRecord struct {
	Type        string `json:"type"`
	Collections int    `json:"collections"`
	Documents   int64  `json:"documents"`
	SHA256      string `json:"sha256"`
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func normalizeJSONLCompression(c JSONLCompression, allowEmptyAuto bool) (JSONLCompression, error) {
	v := JSONLCompression(strings.ToLower(strings.TrimSpace(string(c))))
	switch v {
	case "":
		if allowEmptyAuto {
			return "", nil
		}
		return JSONLCompressionNone, nil
	case JSONLCompressionNone, JSONLCompressionZstd, JSONLCompressionGzip:
		return v, nil
	default:
		return "", fmt.Errorf("collections: unsupported JSONL compression %q", c)
	}
}

func detectJSONLCompression(br *bufio.Reader) (JSONLCompression, error) {
	peek, err := br.Peek(4)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
		return "", err
	}
	if len(peek) >= 4 &&
		peek[0] == jsonlStreamMagicZstdByte0 &&
		peek[1] == jsonlStreamMagicZstdByte1 &&
		peek[2] == jsonlStreamMagicZstdByte2 &&
		peek[3] == jsonlStreamMagicZstdByte3 {
		return JSONLCompressionZstd, nil
	}
	if len(peek) >= 2 &&
		peek[0] == jsonlStreamMagicGzipByte0 &&
		peek[1] == jsonlStreamMagicGzipByte1 {
		return JSONLCompressionGzip, nil
	}
	return JSONLCompressionNone, nil
}

// sanitizeCollectionMetaForMigration returns a deep copy of meta with runtime
// typed-storage manifest/LSN fields cleared so CreateCollection on a fresh DB
// validates cleanly.
func sanitizeCollectionMetaForMigration(meta CollectionMeta) CollectionMeta {
	out := CollectionMeta{
		Name:          meta.Name,
		Options:       meta.Options,
		Indexes:       copyIndexDefinitions(meta.Indexes),
		VectorIndexes: append([]VectorIndexDefinition(nil), meta.VectorIndexes...),
		TextIndexes:   copyTextIndexDefinitions(meta.TextIndexes),
	}
	for i := range out.VectorIndexes {
		if len(out.VectorIndexes[i].QuantizedIndexes) > 0 {
			q := make([]QuantizedVectorIndexDefinition, len(out.VectorIndexes[i].QuantizedIndexes))
			for j, qi := range out.VectorIndexes[i].QuantizedIndexes {
				if qi.ScalarU8Calibration != nil {
					cal := *qi.ScalarU8Calibration
					qi.ScalarU8Calibration = &cal
				}
				q[j] = qi
			}
			out.VectorIndexes[i].QuantizedIndexes = q
		}
	}
	if meta.Options.ColumnSidecars != nil {
		out.Options.ColumnSidecars = meta.Options.ColumnSidecars.copy()
	}
	if meta.Options.ColumnStore != nil {
		cfg := meta.Options.ColumnStore.copy()
		cfg.ActiveManifest = nil
		cfg.RecoveryAuthoritativeManifest = nil
		cfg.RecoveryAuthoritativeAppliedCommandLSN = 0
		cfg.PhysicalMutationParts = 0
		cfg.SchemaHash = 0
		out.Options.ColumnStore = &cfg
	}
	return out
}

func resolveExportTargets(mgr *CollectionManager, requested []string) ([]*Collection, error) {
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	byName := make(map[string]CollectionMeta, len(metas))
	for _, meta := range metas {
		byName[meta.Name] = meta
	}

	var names []string
	if len(requested) > 0 {
		seen := make(map[string]struct{}, len(requested))
		for _, rawName := range requested {
			name := strings.TrimSpace(rawName)
			if name == "" {
				return nil, errors.New("collections: export collection name cannot be empty")
			}
			if _, ok := byName[name]; !ok {
				return nil, fmt.Errorf("collections: export collection %q not found", name)
			}
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			names = append(names, name)
		}
	} else {
		names = make([]string, 0, len(metas))
		for _, meta := range metas {
			names = append(names, meta.Name)
		}
	}
	sort.Strings(names)

	cols := make([]*Collection, 0, len(names))
	for _, name := range names {
		col, err := mgr.OpenCollection(name)
		if err != nil {
			return nil, fmt.Errorf("collections: open %q for JSONL export: %w", name, err)
		}
		cols = append(cols, col)
	}
	return cols, nil
}

// ExportManagerJSONL exports all (or selected) collections managed by mgr into
// a portable, checksummed NDJSON v1 stream written to w.
//
// DocumentFormatBSON collections are serialized using MongoDB canonical
// Extended JSON (bson.MarshalExtJSON with canonical=true, escapeHTML=false);
// documents follow standard MongoDB Extended JSON representation rules.
func ExportManagerJSONL(mgr *CollectionManager, w io.Writer, opts ExportJSONLOptions) (ExportJSONLStats, error) {
	if mgr == nil {
		return ExportJSONLStats{}, errCollectionManagerNil
	}
	if w == nil {
		return ExportJSONLStats{}, errors.New("collections: nil export writer")
	}
	cols, err := resolveExportTargets(mgr, opts.Collections)
	if err != nil {
		return ExportJSONLStats{}, err
	}
	return exportCollectionsJSONL(cols, w, opts)
}

// ExportCollectionJSONL exports a single collection into the portable,
// checksummed NDJSON v1 stream written to w.
func ExportCollectionJSONL(col *Collection, w io.Writer, opts ExportJSONLOptions) (ExportJSONLStats, error) {
	if col == nil {
		return ExportJSONLStats{}, errCollectionNil
	}
	if w == nil {
		return ExportJSONLStats{}, errors.New("collections: nil export writer")
	}
	return exportCollectionsJSONL([]*Collection{col}, w, opts)
}

func exportCollectionsJSONL(cols []*Collection, w io.Writer, opts ExportJSONLOptions) (stats ExportJSONLStats, retErr error) {
	started := time.Now()
	stats.CollectionCounts = make(map[string]int64, len(cols))

	compression, err := normalizeJSONLCompression(opts.Compression, false)
	if err != nil {
		return stats, err
	}
	if opts.BufferSize < 0 || opts.BufferSize > maxJSONLBufferSize {
		return stats, fmt.Errorf("collections: invalid JSONL buffer size %d (must be 0..%d)", opts.BufferSize, maxJSONLBufferSize)
	}
	bufSize := opts.BufferSize
	if bufSize == 0 {
		bufSize = defaultJSONLBufferSize
	}

	cw := &countingWriter{w: w}
	var zstdEnc *zstd.Encoder
	var gzipEnc *gzip.Writer
	var dstWriter io.Writer = cw
	switch compression {
	case JSONLCompressionNone:
	case JSONLCompressionZstd:
		zstdEnc, err = getJSONLZstdWriter(cw)
		if err != nil {
			return stats, fmt.Errorf("collections: create zstd writer: %w", err)
		}
		dstWriter = zstdEnc
	case JSONLCompressionGzip:
		gzipEnc = gzip.NewWriter(cw)
		dstWriter = gzipEnc
	}
	defer func() {
		if zstdEnc != nil {
			if closeErr := zstdEnc.Close(); closeErr != nil && retErr == nil {
				retErr = closeErr
			}
			putJSONLZstdWriter(zstdEnc)
		}
		if gzipEnc != nil {
			if closeErr := gzipEnc.Close(); closeErr != nil && retErr == nil {
				retErr = closeErr
			}
		}
		stats.BytesWritten = cw.n
		stats.Duration = time.Since(started)
	}()

	bw, bwPooled := getJSONLBufWriter(dstWriter, bufSize)
	defer putJSONLBufWriter(bw, bwPooled)

	hasher := sha256.New()

	colNames := make([]string, len(cols))
	colMetas := make([]CollectionMeta, len(cols))
	for i, col := range cols {
		meta := col.Meta()
		colNames[i] = meta.Name
		colMetas[i] = meta
	}

	headerBytes, err := json.Marshal(jsonlHeaderRecord{
		Type:        "header",
		Version:     jsonlEnvelopeVersion,
		ExportedAt:  time.Now().UTC().Format(time.RFC3339Nano),
		Collections: colNames,
	})
	if err != nil {
		return stats, fmt.Errorf("collections: marshal JSONL header: %w", err)
	}
	if _, err := bw.Write(headerBytes); err != nil {
		return stats, err
	}
	if err := bw.WriteByte('\n'); err != nil {
		return stats, err
	}

	var compactBuf bytes.Buffer
	lineBuf := make([]byte, 0, 1024)
	for i, col := range cols {
		meta := colMetas[i]
		sanitized := sanitizeCollectionMetaForMigration(meta)
		colLine, err := json.Marshal(jsonlCollectionRecord{
			Type: "collection",
			Name: sanitized.Name,
			Meta: sanitized,
		})
		if err != nil {
			return stats, fmt.Errorf("collections: marshal collection %q metadata: %w", meta.Name, err)
		}
		colLine = append(colLine, '\n')
		if _, err := hasher.Write(colLine); err != nil {
			return stats, err
		}
		if _, err := bw.Write(colLine); err != nil {
			return stats, err
		}
		stats.Collections++

		docFormat := normalizedDocumentFormat(meta.Options.DocumentFormat)
		columnReconstructed := meta.Options.ColumnStore != nil &&
			meta.Options.ColumnStore.Enabled &&
			meta.Options.ColumnStore.RetainedPayload != ColumnRetainedPayloadFull

		var mat *StoredDocumentJSONMaterializer
		if !columnReconstructed && docFormat == DocumentFormatTemplateV1 {
			mat, err = col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return stats, fmt.Errorf("collections: create materializer for %q: %w", meta.Name, err)
			}
		}

		// Pre-build the constant doc envelope prefix once per collection:
		// {"type":"doc","collection":"<escaped-name>","id_b64":"
		docPrefix := make([]byte, 0, 48+len(meta.Name))
		docPrefix = append(docPrefix, `{"type":"doc","collection":`...)
		docPrefix = appendJSONQuotedString(docPrefix, meta.Name)
		docPrefix = append(docPrefix, `,"id_b64":"`...)

		var colDocs int64
		_, scanErr := col.ScanBorrowedDocumentsFunc(math.MaxInt, func(rec BorrowedDocumentRecord) (bool, error) {
			lineBuf = append(lineBuf[:0], docPrefix...)
			lineBuf = base64.StdEncoding.AppendEncode(lineBuf, rec.ID)
			lineBuf = append(lineBuf, `","doc":`...)

			switch {
			case columnReconstructed:
				if bytes.IndexByte(rec.Document, '\n') >= 0 || bytes.IndexByte(rec.Document, '\r') >= 0 {
					compactBuf.Reset()
					if err := json.Compact(&compactBuf, rec.Document); err != nil {
						return false, fmt.Errorf("collections: collection %q doc %x invalid JSON: %w", meta.Name, rec.ID, err)
					}
					lineBuf = append(lineBuf, compactBuf.Bytes()...)
				} else {
					lineBuf = append(lineBuf, rec.Document...)
				}
			case docFormat == DocumentFormatBSON:
				raw := bson.Raw(rec.Document)
				if err := raw.Validate(); err != nil {
					return false, fmt.Errorf("collections: collection %q doc %x invalid BSON: %w", meta.Name, rec.ID, err)
				}
				ext, err := bson.MarshalExtJSON(raw, true, false)
				if err != nil {
					return false, fmt.Errorf("collections: collection %q doc %x marshal ExtJSON: %w", meta.Name, rec.ID, err)
				}
				lineBuf = append(lineBuf, ext...)
			case docFormat == DocumentFormatTemplateV1:
				var err error
				lineBuf, err = mat.appendMaterializedJSON(lineBuf, rec.Document)
				if err != nil {
					return false, fmt.Errorf("collections: collection %q doc %x materialize template-v1: %w", meta.Name, rec.ID, err)
				}
			default:
				if bytes.IndexByte(rec.Document, '\n') >= 0 || bytes.IndexByte(rec.Document, '\r') >= 0 {
					compactBuf.Reset()
					if err := json.Compact(&compactBuf, rec.Document); err != nil {
						return false, fmt.Errorf("collections: collection %q doc %x invalid JSON: %w", meta.Name, rec.ID, err)
					}
					lineBuf = append(lineBuf, compactBuf.Bytes()...)
				} else {
					lineBuf = append(lineBuf, rec.Document...)
				}
			}

			lineBuf = append(lineBuf, '}', '\n')
			if _, err := hasher.Write(lineBuf); err != nil {
				return false, err
			}
			if _, err := bw.Write(lineBuf); err != nil {
				return false, err
			}
			colDocs++
			stats.Documents++
			return true, nil
		})
		if mat != nil {
			if closeErr := mat.Close(); closeErr != nil && scanErr == nil {
				scanErr = closeErr
			}
		}
		if scanErr != nil {
			return stats, fmt.Errorf("collections: export collection %q: %w", meta.Name, scanErr)
		}
		stats.CollectionCounts[meta.Name] = colDocs
	}

	stats.SHA256 = hex.EncodeToString(hasher.Sum(nil))
	trailerBytes, err := json.Marshal(jsonlTrailerRecord{
		Type:        "trailer",
		Collections: stats.Collections,
		Documents:   stats.Documents,
		SHA256:      stats.SHA256,
	})
	if err != nil {
		return stats, fmt.Errorf("collections: marshal JSONL trailer: %w", err)
	}
	if _, err := bw.Write(trailerBytes); err != nil {
		return stats, err
	}
	if err := bw.WriteByte('\n'); err != nil {
		return stats, err
	}
	if err := bw.Flush(); err != nil {
		return stats, err
	}
	if zstdEnc != nil {
		enc := zstdEnc
		zstdEnc = nil
		closeErr := enc.Close()
		putJSONLZstdWriter(enc)
		if closeErr != nil {
			return stats, closeErr
		}
	}
	if gzipEnc != nil {
		enc := gzipEnc
		gzipEnc = nil
		if err := enc.Close(); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// ImportManagerJSONL imports a portable, checksummed NDJSON v1 stream into mgr,
// verifying counts and SHA-256 fail-closed before completing.
func ImportManagerJSONL(mgr *CollectionManager, r io.Reader, opts ImportJSONLOptions) (ImportJSONLStats, error) {
	return importJSONL(mgr, r, opts, false)
}

// ImportCollectionJSONL imports a single-collection NDJSON v1 stream into mgr,
// failing closed if the stream declares more than one collection.
func ImportCollectionJSONL(mgr *CollectionManager, r io.Reader, opts ImportJSONLOptions) (ImportJSONLStats, error) {
	return importJSONL(mgr, r, opts, true)
}

type importCollectionState struct {
	name              string
	col               *Collection
	meta              CollectionMeta
	sourceFormat      DocumentFormat
	targetFormat      DocumentFormat
	overwriteExisting bool
	t1Encoder         *TemplateV1Encoder
	count             int64
}

// importBatchBuffer holds a single O(1) reusable batch workspace shared across
// all collections in an import stream so multi-collection DBs do not retain
// per-collection arenas until EOF.
type importBatchBuffer struct {
	active   *importCollectionState
	ids      [][]byte
	docs     [][]byte
	idArena  []byte
	docArena []byte
	batchCap int
}

func newImportBatchBuffer(batchSize int) *importBatchBuffer {
	return &importBatchBuffer{
		ids:      make([][]byte, 0, batchSize),
		docs:     make([][]byte, 0, batchSize),
		idArena:  make([]byte, 0, min(batchSize*24, maxRetainedBatchArenaCap)),
		docArena: make([]byte, 0, min(batchSize*256, maxRetainedBatchArenaCap)),
		batchCap: batchSize,
	}
}

func (b *importBatchBuffer) reset() {
	b.ids = b.ids[:0]
	b.docs = b.docs[:0]
	if cap(b.idArena) > maxRetainedBatchArenaCap {
		b.idArena = make([]byte, 0, min(b.batchCap*24, maxRetainedBatchArenaCap))
	} else {
		b.idArena = b.idArena[:0]
	}
	if cap(b.docArena) > maxRetainedBatchArenaCap {
		b.docArena = make([]byte, 0, min(b.batchCap*256, maxRetainedBatchArenaCap))
	} else {
		b.docArena = b.docArena[:0]
	}
}

func (b *importBatchBuffer) flush() error {
	st := b.active
	if st == nil || len(b.ids) == 0 {
		return nil
	}
	defer b.reset()

	if st.overwriteExisting {
		// Atomically replace existing documents via UpdateBatch (never deleting
		// before validating/committing replacements), then insert only new IDs.
		updateItems := make([]UpdateBatchItem, len(b.ids))
		for i := range b.ids {
			replacement := b.docs[i]
			updateItems[i] = UpdateBatchItem{
				DocumentID: b.ids[i],
				Update: func(_ []byte) ([]byte, bool, error) {
					return replacement, true, nil
				},
			}
		}
		results, err := st.col.UpdateBatch(updateItems)
		if err != nil {
			return err
		}
		var newIDs, newDocs [][]byte
		for i, res := range results {
			if !res.Matched {
				newIDs = append(newIDs, b.ids[i])
				newDocs = append(newDocs, b.docs[i])
			}
		}
		if len(newIDs) == 0 {
			return nil
		}
		switch st.targetFormat {
		case DocumentFormatBSON:
			_, err = st.col.InsertBatchValidatedBSON(newIDs, newDocs)
		default:
			_, err = st.col.InsertBatch(newIDs, newDocs)
		}
		return err
	}

	var err error
	switch st.targetFormat {
	case DocumentFormatTemplateV1:
		_, err = st.col.InsertBatchWithTemplateV1Encoder(b.ids, b.docs, st.t1Encoder)
	case DocumentFormatBSON:
		_, err = st.col.InsertBatchValidatedBSON(b.ids, b.docs)
	default:
		_, err = st.col.InsertBatch(b.ids, b.docs)
	}
	return err
}

func resolveImportOptions(opts ImportJSONLOptions) (
	targetFmt DocumentFormat,
	overrides map[string]DocumentFormat,
	preserveBSON bool,
	preserveTypedStorage bool,
	batchSize int,
	rebuildVectorIndexes bool,
	flushAndCheckpoint bool,
	compression JSONLCompression,
	err error,
) {
	if opts.TargetDocumentFormat != "" {
		targetFmt, err = normalizeDocumentFormat(opts.TargetDocumentFormat)
		if err != nil {
			return "", nil, false, false, 0, false, false, "", err
		}
	}
	if len(opts.CollectionFormatOverrides) > 0 {
		overrides = make(map[string]DocumentFormat, len(opts.CollectionFormatOverrides))
		for k, v := range opts.CollectionFormatOverrides {
			norm, normErr := normalizeDocumentFormat(v)
			if normErr != nil {
				return "", nil, false, false, 0, false, false, "", fmt.Errorf("collections: format override for %q: %w", k, normErr)
			}
			overrides[k] = norm
		}
	}
	if opts.PreserveBSON != nil {
		preserveBSON = *opts.PreserveBSON
	} else {
		preserveBSON = targetFmt != ""
	}
	if opts.PreserveTypedStorage != nil {
		preserveTypedStorage = *opts.PreserveTypedStorage
	} else {
		preserveTypedStorage = targetFmt == DocumentFormatTemplateV1
	}
	if opts.BatchSize < 0 || opts.BatchSize > maxJSONLBatchSize {
		return "", nil, false, false, 0, false, false, "", fmt.Errorf("collections: invalid JSONL batch size %d (must be 0..%d)", opts.BatchSize, maxJSONLBatchSize)
	}
	batchSize = opts.BatchSize
	if batchSize == 0 {
		batchSize = defaultJSONLBatchSize
	}
	if opts.RebuildVectorIndexes != nil {
		rebuildVectorIndexes = *opts.RebuildVectorIndexes
	} else {
		rebuildVectorIndexes = true
	}
	if opts.FlushAndCheckpoint != nil {
		flushAndCheckpoint = *opts.FlushAndCheckpoint
	} else {
		flushAndCheckpoint = true
	}
	compression, err = normalizeJSONLCompression(opts.Compression, true)
	if err != nil {
		return "", nil, false, false, 0, false, false, "", err
	}
	return targetFmt, overrides, preserveBSON, preserveTypedStorage, batchSize, rebuildVectorIndexes, flushAndCheckpoint, compression, nil
}

func selectEffectiveImportFormat(
	name string,
	meta CollectionMeta,
	targetFmt DocumentFormat,
	overrides map[string]DocumentFormat,
	preserveBSON bool,
	preserveTypedStorage bool,
) DocumentFormat {
	if override, ok := overrides[name]; ok {
		return override
	}
	engine, _ := normalizeCollectionEngine(meta.Options.Engine)
	srcFmt, err := normalizeDocumentFormatForEngine(engine, meta.Options.DocumentFormat)
	if err != nil {
		srcFmt = normalizedDocumentFormat(meta.Options.DocumentFormat)
	}
	if targetFmt == "" {
		return srcFmt
	}
	if preserveBSON && srcFmt == DocumentFormatBSON {
		return DocumentFormatBSON
	}
	if preserveTypedStorage && meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
		return srcFmt
	}
	return targetFmt
}

// validateJSONIntegersFitInt64 ensures that when converting plain JSON into
// BSON, integer literals outside [-2^63, 2^63-1] fail closed instead of
// silently degrading to float64 with precision loss.
func validateJSONIntegersFitInt64(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		num, ok := tok.(json.Number)
		if !ok {
			continue
		}
		s := num.String()
		if strings.ContainsAny(s, ".eE") {
			continue
		}
		if _, err := strconv.ParseInt(s, 10, 64); err != nil {
			return fmt.Errorf("JSON integer %s overflows BSON int64", s)
		}
	}
}

// readJSONLLineInto returns a slice for the next line without trailing \r\n.
// On the common fast path where the line fits inside br's internal buffer, it
// borrows directly from br with zero allocations. For lines longer than br's
// buffer, it accumulates chunks into scratch without any maximum line limit.
func readJSONLLineInto(br *bufio.Reader, scratch []byte) (line []byte, nextScratch []byte, eof bool, err error) {
	frag, readErr := br.ReadSlice('\n')
	if readErr == nil {
		n := len(frag)
		if n > 0 && frag[n-1] == '\n' {
			n--
			if n > 0 && frag[n-1] == '\r' {
				n--
			}
		}
		return frag[:n], scratch, false, nil
	}
	if errors.Is(readErr, io.EOF) {
		if len(frag) == 0 {
			return nil, scratch, true, nil
		}
		n := len(frag)
		if n > 0 && frag[n-1] == '\r' {
			n--
		}
		return frag[:n], scratch, false, nil
	}
	if !errors.Is(readErr, bufio.ErrBufferFull) {
		return nil, scratch, false, readErr
	}

	scratch = append(scratch[:0], frag...)
	for errors.Is(readErr, bufio.ErrBufferFull) {
		frag, readErr = br.ReadSlice('\n')
		scratch = append(scratch, frag...)
		if readErr != nil && !errors.Is(readErr, bufio.ErrBufferFull) && !errors.Is(readErr, io.EOF) {
			return nil, scratch, false, readErr
		}
	}
	n := len(scratch)
	if n > 0 && scratch[n-1] == '\n' {
		n--
	}
	if n > 0 && scratch[n-1] == '\r' {
		n--
	}
	return scratch[:n], scratch, false, nil
}

type parsedJSONLEnvelope struct {
	recType    []byte
	collection []byte
	idB64      []byte
	doc        []byte
	hasDoc     bool
	docIsObj   bool
}

type jsonlEnvelopeScratch struct {
	recType    []byte
	collection []byte
	idB64      []byte
	doc        []byte
}

// parseJSONLEnvelopeFast validates the full JSON line and extracts top-level
// envelope fields in a single allocation-free pass (unescaping string fields
// whenever backslashes are present).
func parseJSONLEnvelopeFast(line []byte, scratch *jsonlEnvelopeScratch) (env parsedJSONLEnvelope, err error) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' || !json.Valid(trimmed) {
		return env, errors.New("expected valid JSON object")
	}
	err = jsonparser.ObjectEach(trimmed, func(key, value []byte, dataType jsonparser.ValueType, offset int) error {
		switch {
		case bytes.Equal(key, jsonlKeyType):
			if dataType != jsonparser.String {
				return errors.New("envelope type must be a string")
			}
			if bytes.IndexByte(value, '\\') >= 0 {
				unescaped, uerr := jsonparser.Unescape(value, scratch.recType[:0])
				if uerr != nil {
					return fmt.Errorf("invalid type escape: %w", uerr)
				}
				scratch.recType = unescaped
				env.recType = unescaped
			} else {
				env.recType = value
			}
		case bytes.Equal(key, jsonlKeyCollection):
			if dataType != jsonparser.String {
				return errors.New("envelope collection must be a string")
			}
			if bytes.IndexByte(value, '\\') >= 0 {
				unescaped, uerr := jsonparser.Unescape(value, scratch.collection[:0])
				if uerr != nil {
					return fmt.Errorf("invalid collection name escape: %w", uerr)
				}
				scratch.collection = unescaped
				env.collection = unescaped
			} else {
				env.collection = value
			}
		case bytes.Equal(key, jsonlKeyIDB64):
			if dataType != jsonparser.String {
				return errors.New("envelope id_b64 must be a string")
			}
			if bytes.IndexByte(value, '\\') >= 0 {
				unescaped, uerr := jsonparser.Unescape(value, scratch.idB64[:0])
				if uerr != nil {
					return fmt.Errorf("invalid id_b64 escape: %w", uerr)
				}
				scratch.idB64 = unescaped
				env.idB64 = unescaped
			} else {
				env.idB64 = value
			}
		case bytes.Equal(key, jsonlKeyDoc):
			env.hasDoc = true
			env.docIsObj = dataType == jsonparser.Object
			if dataType == jsonparser.String {
				// jsonparser strips outer quotes on String values; recover the exact
				// raw JSON string token including quotes from trimmed.
				start := offset - len(value) - 2
				if start >= 0 && offset <= len(trimmed) && trimmed[start] == '"' && trimmed[offset-1] == '"' {
					env.doc = trimmed[start:offset]
				} else {
					scratch.doc = append(scratch.doc[:0], '"')
					scratch.doc = append(scratch.doc, value...)
					scratch.doc = append(scratch.doc, '"')
					env.doc = scratch.doc
				}
			} else {
				env.doc = value
			}
		}
		return nil
	})
	return env, err
}

func importJSONL(mgr *CollectionManager, r io.Reader, opts ImportJSONLOptions, singleCollectionOnly bool) (stats ImportJSONLStats, retErr error) {
	started := time.Now()
	stats.CollectionCounts = make(map[string]int64)
	stats.CollectionFormats = make(map[string]DocumentFormat)

	if mgr == nil {
		return stats, errCollectionManagerNil
	}
	if r == nil {
		return stats, errors.New("collections: nil import reader")
	}

	targetFmt, overrides, preserveBSON, preserveTypedStorage, batchSize, rebuildVectorIndexes, flushAndCheckpoint, compression, err := resolveImportOptions(opts)
	if err != nil {
		return stats, err
	}

	cr := &countingReader{r: r}
	defer func() {
		stats.BytesRead = cr.n
		stats.Duration = time.Since(started)
	}()

	peekBR := getJSONLBufReader(cr)
	defer putJSONLBufReader(peekBR)

	if compression == "" {
		compression, err = detectJSONLCompression(peekBR)
		if err != nil {
			return stats, fmt.Errorf("collections: detect JSONL compression: %w", err)
		}
	}

	var lineReader *bufio.Reader
	switch compression {
	case JSONLCompressionNone:
		lineReader = peekBR
	case JSONLCompressionZstd:
		zr, err := getJSONLZstdReader(peekBR)
		if err != nil {
			return stats, fmt.Errorf("collections: open zstd JSONL stream: %w", err)
		}
		defer putJSONLZstdReader(zr)
		lineReader = getJSONLBufReader(zr)
		defer putJSONLBufReader(lineReader)
	case JSONLCompressionGzip:
		gr, err := gzip.NewReader(peekBR)
		if err != nil {
			return stats, fmt.Errorf("collections: open gzip JSONL stream: %w", err)
		}
		defer func() { _ = gr.Close() }()
		lineReader = getJSONLBufReader(gr)
		defer putJSONLBufReader(lineReader)
	}

	hasher := sha256.New()
	states := make(map[string]*importCollectionState)
	var stateOrder []*importCollectionState
	var headerCols map[string]struct{}
	batchBuf := newImportBatchBuffer(batchSize)
	var lineNum int64
	var sawHeader bool
	var sawTrailer bool
	var lineScratch []byte
	var envScratch jsonlEnvelopeScratch

	for {
		var line []byte
		var eof bool
		line, lineScratch, eof, err = readJSONLLineInto(lineReader, lineScratch)
		if err != nil {
			return stats, fmt.Errorf("collections: JSONL line %d read error: %w", lineNum+1, err)
		}
		if eof {
			break
		}
		lineNum++
		if len(bytes.TrimSpace(line)) == 0 {
			return stats, fmt.Errorf("collections: JSONL line %d: unexpected blank line", lineNum)
		}
		if sawTrailer {
			return stats, fmt.Errorf("collections: JSONL line %d: unexpected data after trailer", lineNum)
		}

		env, err := parseJSONLEnvelopeFast(line, &envScratch)
		if err != nil {
			return stats, fmt.Errorf("collections: JSONL line %d: invalid JSON envelope: %w", lineNum, err)
		}

		switch {
		case bytes.Equal(env.recType, jsonlTypeDoc):
			if !sawHeader {
				return stats, fmt.Errorf("collections: JSONL line %d: doc record before header", lineNum)
			}
			_, _ = hasher.Write(line)
			_, _ = hasher.Write(jsonlNewline)

			st, ok := states[string(env.collection)]
			if !ok {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: unknown collection (missing collection schema record)", lineNum, string(env.collection))
			}

			if batchBuf.active != nil && batchBuf.active != st {
				prevName := batchBuf.active.name
				if err := batchBuf.flush(); err != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: insert batch: %w", lineNum, prevName, err)
				}
			}
			batchBuf.active = st

			idStart := len(batchBuf.idArena)
			decodedArena, err := base64.StdEncoding.AppendDecode(batchBuf.idArena, env.idB64)
			if err != nil {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: invalid id_b64: %w", lineNum, st.name, err)
			}
			batchBuf.idArena = decodedArena
			idBytes := batchBuf.idArena[idStart:]
			if len(idBytes) == 0 {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: empty document id", lineNum, st.name)
			}
			if !env.hasDoc || len(env.doc) == 0 {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q id %q: missing document payload", lineNum, st.name, string(idBytes))
			}

			var preparedDoc []byte
			switch st.targetFormat {
			case DocumentFormatTemplateV1:
				if !env.docIsObj {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q id %q: template-v1 document must be a JSON object", lineNum, st.name, string(idBytes))
				}
				var encoded []byte
				if st.overwriteExisting {
					// UpdateBatch expects self-contained TD1I/TD1H documents.
					encoded, err = EncodeTemplateV1DocumentJSON(env.doc)
				} else {
					encoded, err = st.t1Encoder.EncodeDocumentJSON(env.doc)
				}
				if err != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q id %q: encode template-v1: %w", lineNum, st.name, string(idBytes), err)
				}
				preparedDoc = encoded
			case DocumentFormatBSON:
				if !env.docIsObj {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q id %q: BSON document must be a JSON object", lineNum, st.name, string(idBytes))
				}
				var rawBSON bson.Raw
				canonical := st.sourceFormat == DocumentFormatBSON
				if !canonical {
					if err := validateJSONIntegersFitInt64(env.doc); err != nil {
						return stats, fmt.Errorf("collections: JSONL line %d collection %q id %q: convert JSON to BSON: %w", lineNum, st.name, string(idBytes), err)
					}
				}
				if err := bson.UnmarshalExtJSON(env.doc, canonical, &rawBSON); err != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q id %q: decode BSON ExtJSON: %w", lineNum, st.name, string(idBytes), err)
				}
				if err := rawBSON.Validate(); err != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q id %q: invalid BSON: %w", lineNum, st.name, string(idBytes), err)
				}
				preparedDoc = rawBSON
			default:
				docStart := len(batchBuf.docArena)
				batchBuf.docArena = append(batchBuf.docArena, env.doc...)
				preparedDoc = batchBuf.docArena[docStart:]
			}

			batchBuf.ids = append(batchBuf.ids, idBytes)
			batchBuf.docs = append(batchBuf.docs, preparedDoc)
			st.count++
			stats.Documents++
			if len(batchBuf.ids) >= batchSize {
				if err := batchBuf.flush(); err != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: insert batch: %w", lineNum, st.name, err)
				}
			}

		case bytes.Equal(env.recType, jsonlTypeHeader):
			if sawHeader || lineNum != 1 {
				return stats, fmt.Errorf("collections: JSONL line %d: duplicate or misplaced header", lineNum)
			}
			var hdr jsonlHeaderRecord
			if err := json.Unmarshal(line, &hdr); err != nil {
				return stats, fmt.Errorf("collections: JSONL line %d: invalid header: %w", lineNum, err)
			}
			if hdr.Version != jsonlEnvelopeVersion {
				return stats, fmt.Errorf("collections: JSONL line %d: unsupported JSONL envelope version %d", lineNum, hdr.Version)
			}
			if singleCollectionOnly && len(hdr.Collections) != 1 {
				return stats, fmt.Errorf("collections: JSONL line %d: ImportCollectionJSONL requires exactly 1 collection, got %d", lineNum, len(hdr.Collections))
			}
			headerCols = make(map[string]struct{}, len(hdr.Collections))
			for _, name := range hdr.Collections {
				if name == "" {
					return stats, fmt.Errorf("collections: JSONL line %d: header declares empty collection name", lineNum)
				}
				if _, dup := headerCols[name]; dup {
					return stats, fmt.Errorf("collections: JSONL line %d: header declares duplicate collection %q", lineNum, name)
				}
				headerCols[name] = struct{}{}
			}
			sawHeader = true

		case bytes.Equal(env.recType, jsonlTypeCol):
			if !sawHeader {
				return stats, fmt.Errorf("collections: JSONL line %d: collection record before header", lineNum)
			}
			if singleCollectionOnly && len(states) >= 1 {
				return stats, fmt.Errorf("collections: JSONL line %d: ImportCollectionJSONL cannot import multiple collections", lineNum)
			}
			if batchBuf.active != nil {
				prevName := batchBuf.active.name
				if err := batchBuf.flush(); err != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: insert batch: %w", lineNum, prevName, err)
				}
				batchBuf.active = nil
			}
			_, _ = hasher.Write(line)
			_, _ = hasher.Write(jsonlNewline)

			var rec jsonlCollectionRecord
			if err := json.Unmarshal(line, &rec); err != nil {
				return stats, fmt.Errorf("collections: JSONL line %d: invalid collection record: %w", lineNum, err)
			}
			colName := rec.Name
			if colName == "" {
				colName = rec.Meta.Name
			}
			if colName == "" {
				return stats, fmt.Errorf("collections: JSONL line %d: collection record missing name", lineNum)
			}
			if rec.Meta.Name != "" && rec.Meta.Name != colName {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: meta.name %q mismatch", lineNum, colName, rec.Meta.Name)
			}
			rec.Meta.Name = colName
			if _, declared := headerCols[colName]; !declared {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: not declared in header", lineNum, colName)
			}
			if _, exists := states[colName]; exists {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: duplicate collection definition", lineNum, colName)
			}

			engine, err := normalizeCollectionEngine(rec.Meta.Options.Engine)
			if err != nil {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: %w", lineNum, colName, err)
			}
			sourceFormat, err := normalizeDocumentFormatForEngine(engine, rec.Meta.Options.DocumentFormat)
			if err != nil {
				return stats, fmt.Errorf("collections: JSONL line %d collection %q: %w", lineNum, colName, err)
			}
			meta := sanitizeCollectionMetaForMigration(rec.Meta)
			preserveLegacyScalarU8CalibrationOnMeta(&meta)
			effectiveFormat := selectEffectiveImportFormat(colName, meta, targetFmt, overrides, preserveBSON, preserveTypedStorage)
			meta.Options.DocumentFormat = canonicalCollectionOptionDocumentFormatForEngine(engine, effectiveFormat)
			if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled && meta.Options.ColumnStore.RetainedPayload == ColumnRetainedPayloadFull {
				enc, encErr := fullRetainedPayloadEncodingForDocumentFormat(effectiveFormat)
				if encErr != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: %w", lineNum, colName, encErr)
				}
				meta.Options.ColumnStore.RetainedPayloadEncoding = enc
			}

			var (
				col            *Collection
				createdMeta    CollectionMeta
				alreadyExisted bool
			)
			if existingCol, openErr := mgr.OpenCollection(colName); openErr == nil {
				existingSanitized, normExistingErr := normalizeCollectionMeta(sanitizeCollectionMetaForMigration(existingCol.Meta()))
				if normExistingErr != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: normalize existing schema: %w", lineNum, colName, normExistingErr)
				}
				incomingSanitized, normIncomingErr := normalizeCollectionMeta(sanitizeCollectionMetaForMigration(meta))
				if normIncomingErr != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: normalize incoming schema: %w", lineNum, colName, normIncomingErr)
				}
				if !sameCollectionMeta(existingSanitized, incomingSanitized) {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: existing schema for %q is incompatible", lineNum, colName, colName)
				}
				col = existingCol
				createdMeta = existingCol.Meta()
				alreadyExisted = true
			} else {
				cm, existed, createErr := mgr.CreateCollectionWithStatus(meta)
				if createErr != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: create collection: %w", lineNum, colName, createErr)
				}
				opened, openErr := mgr.OpenCollection(colName)
				if openErr != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: open collection: %w", lineNum, colName, openErr)
				}
				col = opened
				createdMeta = *cm
				alreadyExisted = existed
			}
			overwriteExisting := false
			if alreadyExisted {
				hasDocs := false
				if _, scanErr := col.scanDocumentIDsFuncUnchecked(1, func([]byte) (bool, error) {
					hasDocs = true
					return false, nil
				}); scanErr != nil {
					return stats, fmt.Errorf("collections: JSONL line %d collection %q: check existing documents: %w", lineNum, colName, scanErr)
				}
				if hasDocs {
					if !opts.AllowOverwrite {
						return stats, fmt.Errorf("collections: JSONL line %d collection %q: target collection is non-empty (set AllowOverwrite to allow)", lineNum, colName)
					}
					overwriteExisting = true
				}
			}

			st := &importCollectionState{
				name:              colName,
				col:               col,
				meta:              createdMeta,
				sourceFormat:      sourceFormat,
				targetFormat:      effectiveFormat,
				overwriteExisting: overwriteExisting,
			}
			if effectiveFormat == DocumentFormatTemplateV1 && !overwriteExisting {
				st.t1Encoder = &TemplateV1Encoder{}
			}
			states[colName] = st
			stateOrder = append(stateOrder, st)
			stats.Collections++
			stats.CollectionCounts[colName] = 0
			stats.CollectionFormats[colName] = effectiveFormat

		case bytes.Equal(env.recType, jsonlTypeTrailer):
			if !sawHeader {
				return stats, fmt.Errorf("collections: JSONL line %d: trailer before header", lineNum)
			}
			var tr jsonlTrailerRecord
			if err := json.Unmarshal(line, &tr); err != nil {
				return stats, fmt.Errorf("collections: JSONL line %d: invalid trailer: %w", lineNum, err)
			}
			if len(states) != len(headerCols) {
				var missing []string
				for name := range headerCols {
					if _, seen := states[name]; !seen {
						missing = append(missing, name)
					}
				}
				sort.Strings(missing)
				return stats, fmt.Errorf("collections: JSONL line %d: missing schema records for header collections %v", lineNum, missing)
			}
			if tr.Collections != stats.Collections {
				return stats, fmt.Errorf("collections: JSONL line %d: trailer collection count mismatch (got %d, want %d)", lineNum, stats.Collections, tr.Collections)
			}
			if tr.Documents != stats.Documents {
				return stats, fmt.Errorf("collections: JSONL line %d: trailer document count mismatch (got %d, want %d)", lineNum, stats.Documents, tr.Documents)
			}
			actualSHA := hex.EncodeToString(hasher.Sum(nil))
			if !strings.EqualFold(actualSHA, tr.SHA256) {
				return stats, fmt.Errorf("collections: JSONL line %d: trailer sha256 mismatch (got %s, want %s)", lineNum, actualSHA, tr.SHA256)
			}
			stats.SHA256 = actualSHA
			sawTrailer = true

		default:
			return stats, fmt.Errorf("collections: JSONL line %d: unsupported record type %q", lineNum, string(env.recType))
		}
	}

	if !sawHeader {
		return stats, errors.New("collections: truncated JSONL stream: missing header record")
	}
	if !sawTrailer {
		return stats, errors.New("collections: truncated JSONL stream: missing trailer record")
	}

	if batchBuf.active != nil {
		prevName := batchBuf.active.name
		if err := batchBuf.flush(); err != nil {
			return stats, fmt.Errorf("collections: collection %q final insert batch: %w", prevName, err)
		}
		batchBuf.active = nil
	}

	for _, st := range stateOrder {
		stats.CollectionCounts[st.name] = st.count
		needsVectorRebuild := rebuildVectorIndexes && len(st.meta.VectorIndexes) > 0
		if flushAndCheckpoint || needsVectorRebuild {
			if err := st.col.Flush(); err != nil {
				return stats, fmt.Errorf("collections: collection %q flush: %w", st.name, err)
			}
		}
		if needsVectorRebuild {
			for _, vi := range st.meta.VectorIndexes {
				if _, err := st.col.RebuildVectorIndex(vi.Name); err != nil {
					return stats, fmt.Errorf("collections: collection %q rebuild vector index %q: %w", st.name, vi.Name, err)
				}
			}
		}
	}

	if flushAndCheckpoint {
		if err := mgr.FlushAll(); err != nil {
			return stats, fmt.Errorf("collections: flush all after JSONL import: %w", err)
		}
		if err := mgr.CheckpointStorage(); err != nil {
			return stats, fmt.Errorf("collections: checkpoint storage after JSONL import: %w", err)
		}
	}
	return stats, nil
}
