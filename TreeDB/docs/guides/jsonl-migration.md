# Collection JSONL Export/Import Migration Runbook

TreeDB is **pre-alpha**: on-disk formats and collection layouts evolve without
in-place binary migration scaffolding. When you need to carry real collection
data across a breaking `gomap` upgrade or upgrade existing collections from
`DocumentFormatJSON` to `DocumentFormatTemplateV1`, use the **collection-aware
JSONL migration API and `treemap` CLI** (`collections-export-jsonl` /
`collections-import-jsonl`).

> **Note:** For raw non-collection TreeDB key-value pairs, continue to use
> `treemap scan-jsonl` and `treemap import-jsonl`. Raw KV dumps do **not**
> preserve collection schemas, materialize `TemplateV1` documents, reconstruct
> typed-storage columns, or rebuild secondary/text-v2/vector indexes.

## When to use this workflow

1. **Cross-version `gomap` on-disk upgrades:** Compile `treemap` at the old
   `gomap` commit, export collections to a checksummed `.jsonl.zst` stream,
   compile `treemap` at the new `gomap` commit, and import into a fresh DB
   directory.
2. **Same-version document-format upgrades:** Export `DocumentFormatJSON`
   collections and re-import them into a fresh DB with
   `--target-format template-v1`, while safely preserving `DocumentFormatBSON`
   and typed-storage collections by default.
3. **Selective collection backup, subset extraction, or rebuild:** Export one
   or more named collections (`--collections col1,col2`) and import them into a
   clean target DB with automatic index reconstruction.

---

## NDJSON Envelope v1 format

Every export stream is deterministic newline-delimited JSON (optionally wrapped
in `zstd` or `gzip`, auto-detected on import from stream magic bytes):

1. **Header** (line 1):
   ```json
   {"type":"header","version":1,"exported_at":"2026-12-02T22:00:00Z","collections":["articles","embeddings"]}
   ```
2. **Collection schema** (one per collection, before its documents):
   ```json
   {"type":"collection","name":"articles","meta":{...}}
   ```
   - Preserves `Indexes`, `TextIndexes` (including `text-v2`), `VectorIndexes`,
     `DocumentFormat`, and typed-storage column declarations.
   - Automatically strips runtime typed-storage manifest fields
     (`ActiveManifest`, `RecoveryAuthoritativeManifest`,
     `RecoveryAuthoritativeAppliedCommandLSN`, `PhysicalMutationParts`,
     `SchemaHash`) on both export and import so fresh-DB creation never fails
     runtime-manifest validation.
3. **Document** (one per live primary document):
   ```json
   {"type":"doc","collection":"articles","id_b64":"ZG9jLTAwMQ==","doc":{"title":"..."}}
   ```
   - `id_b64` encodes arbitrary binary or UTF-8 primary keys losslessly via
     standard Base64.
   - `doc` embeds raw JSON verbatim without double-escaping:
     - `DocumentFormatJSON`: streamed directly (compacted only if embedded
       `\r`/`\n` is present).
     - `DocumentFormatTemplateV1`: materialized via the zero-map streaming
       `appendTemplateV1StoredDocumentJSON` path.
     - `DocumentFormatBSON`: materialized as canonical Extended JSON
       (`bson.MarshalExtJSON(raw, true, false)`) and decoded losslessly via
       `bson.UnmarshalExtJSON` on import.
     - Typed-storage collections (non-full retained payload): full document
       reconstructed with typed columns (including `float32` vectors) so vector
       payloads are never lost.
4. **Trailer** (final line):
   ```json
   {"type":"trailer","collections":2,"documents":10000,"sha256":"<64-char-hex>"}
   ```
   - `sha256` is the streaming SHA-256 digest over all canonical `collection`
     and `doc` lines (each terminated by `\n`).
   - Import **fails closed** on missing/truncated trailer, unexpected trailing
     data, collection count mismatch, document count mismatch, SHA-256
     mismatch, or non-empty target collection (unless `AllowOverwrite` is set).
   - Every parse, decode, or schema error includes the **1-based JSONL line
     number**, **collection name**, and **document ID** (when available).

---

## `treemap` CLI workflows

### 1. Cross-version `gomap` upgrade (old binary -> new binary)

```sh
# 1. Quiesce the application using OLD_DB so no writers are active.
#    Take a filesystem backup first!
cp -a /var/lib/app/treedb /var/lib/app/treedb.bak

# 2. Build treemap at the OLD gomap revision and export (read-only by default):
(cd /path/to/old-gomap && go build -o /tmp/treemap-old ./TreeDB/cmd/treemap)
/tmp/treemap-old collections-export-jsonl /var/lib/app/treedb \
  --compression zstd \
  --out /tmp/migration.jsonl.zst
# Note the stderr receipt:
#   exported collections=4 documents=125000 bytes=... sha256=<HEX> duration=...

# 3. Build treemap at the NEW gomap revision and import into a FRESH directory:
(cd /path/to/new-gomap && go build -o /tmp/treemap-new ./TreeDB/cmd/treemap)
/tmp/treemap-new collections-import-jsonl /var/lib/app/treedb.new \
  --in /tmp/migration.jsonl.zst \
  --batch-size 2048
# Pass --command-wal if any exported collection uses typed storage!
# Verify stdout receipt matches export collections, documents, and sha256!

# 4. Run smoke queries / application verification against /var/lib/app/treedb.new.

# 5. Atomic swap (keep .bak until production verification is complete):
mv /var/lib/app/treedb /var/lib/app/treedb.old
mv /var/lib/app/treedb.new /var/lib/app/treedb
```

### 2. Same-version `DocumentFormatJSON` -> `DocumentFormatTemplateV1` upgrade

```sh
# Build current treemap:
go build -o ./bin/treemap ./TreeDB/cmd/treemap

# Export existing DB and pipe directly into a fresh upgraded DB:
./bin/treemap collections-export-jsonl /data/old-db --compression zstd --out - \
  | ./bin/treemap collections-import-jsonl /data/new-db \
      --in - \
      --target-format template-v1 \
      --batch-size 2048
```

> **Tip:** If any collection in `/data/old-db` uses typed storage (for example,
> typed `float32` vector columns + `VectorIndex`), pass `--command-wal` to
> `collections-import-jsonl` so the fresh target DB opens with CommandWAL
> enabled. With default `--preserve-typed-storage=true` and
> `--preserve-bson=true`, `BSON` collections stay `bson` and typed-storage
> collections keep their source format while ordinary JSON collections upgrade
> to `template-v1`.

### CLI flag reference

**`treemap collections-export-jsonl <db-dir> [flags]`**

| Flag | Default | Description |
|---|---|---|
| `--out`, `--output` | `-` | Output file path (`-` writes NDJSON to stdout; summary goes to stderr) |
| `--compression` | `none` | Stream compression: `none`, `zstd`, or `gzip` |
| `--collections` | `""` | Comma-separated collection names to export (empty = all, sorted) |
| `--buffer-size` | `262144` | Buffered writer size in bytes |
| `--rw` | `false` | Open read-write (only needed if uncheckpointed WAL replay is required) |

For `--out PATH`, use an existing destination directory outside the source
TreeDB directory. An existing destination must be a regular file. The CLI
rejects directories, symbolic links, and special files as named destinations.
The CLI streams the export to a temporary file in the destination directory
with POSIX mode `0600`, subject to the process umask. After the stream finishes
and that file closes, the CLI renames it into place and writes the receipt to
stderr. Failures before publication preserve existing dumps and leave new
destination paths absent. Publication uses a rename without a file or directory
sync. Use `--out -` to stream to stdout for pipes or other sinks.

**`treemap collections-import-jsonl <db-dir> [flags]`**

| Flag | Default | Description |
|---|---|---|
| `--in`, `--input` | `-` | Input file path (`-` reads from stdin) |
| `--compression` | `""` (auto) | Force `none`, `zstd`, or `gzip`; empty auto-detects from magic bytes |
| `--target-format` | `""` | Target format (`json`, `template-v1`, `bson`); empty preserves source |
| `--format-override` | `""` | Repeatable or comma-separated `col=fmt` overrides (highest precedence) |
| `--preserve-bson` | auto (`true` when `--target-format` set) | Keep `DocumentFormatBSON` collections in BSON format |
| `--preserve-typed-storage` | auto (`true` when `--target-format=template-v1`) | Keep typed-storage collections on source format |
| `--batch-size` | `2048` | Documents per `InsertBatch` call |
| `--allow-overwrite` | `false` | Permit importing into existing non-empty collections (atomically updates matching IDs via `UpdateBatch` and inserts new IDs) |
| `--rebuild-vector-indexes` | `true` | Rebuild declared `VectorIndexes` after collection import |
| `--flush-and-checkpoint` | `true` | Call `FlushAll()` and `CheckpointStorage()` before returning (when `false`, only collections with rebuilt vector indexes are flushed) |
| `--command-wal` | `false` | Enable CommandWAL when creating/opening target DB (required for typed storage) |

---

## Go API usage

```go
package main

import (
	"fmt"
	"os"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func migrateDB(srcDir, dstDir, dumpPath string) error {
	// 1. Export from source DB (read-only).
	srcBackend, srcClose, err := treedb.OpenBackend(treedb.Options{
		Dir:      srcDir,
		ReadOnly: true,
	})
	if err != nil {
		return err
	}
	defer func() { _ = srcClose() }()

	outFile, err := os.Create(dumpPath)
	if err != nil {
		return err
	}
	expStats, err := collections.ExportManagerJSONL(
		collections.NewCollectionManager(srcBackend),
		outFile,
		collections.ExportJSONLOptions{
			Compression: collections.JSONLCompressionZstd,
		},
	)
	if closeErr := outFile.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}

	// 2. Import into a fresh destination DB (upgrading JSON -> template-v1,
	//    preserving BSON and typed-storage collections automatically).
	dstBackend, dstClose, err := treedb.OpenBackend(treedb.Options{
		Dir:        dstDir,
		CommandWAL: true, // set true when migrating typed-storage collections
	})
	if err != nil {
		return err
	}
	defer func() { _ = dstClose() }()

	inFile, err := os.Open(dumpPath)
	if err != nil {
		return err
	}
	defer func() { _ = inFile.Close() }()

	impStats, err := collections.ImportManagerJSONL(
		collections.NewCollectionManager(dstBackend),
		inFile,
		collections.ImportJSONLOptions{
			TargetDocumentFormat: collections.DocumentFormatTemplateV1,
			CollectionFormatOverrides: map[string]collections.DocumentFormat{
				"raw_audit_logs": collections.DocumentFormatJSON,
			},
			BatchSize: 2048,
		},
	)
	if err != nil {
		return err
	}
	if impStats.Documents != expStats.Documents || impStats.SHA256 != expStats.SHA256 {
		return fmt.Errorf("migration receipt mismatch: export=%+v import=%+v", expStats, impStats)
	}
	return nil
}
```

For single-collection streams, use `collections.ExportCollectionJSONL(col, w, opts)`
and `collections.ImportCollectionJSONL(mgr, r, opts)` (which enforces that the
stream declares exactly one collection).

---

## Heterogeneous format precedence rules

When importing a collection `name`, the effective target `DocumentFormat` is
chosen in strict precedence order:

1. `CollectionFormatOverrides[name]` (always wins).
2. If `TargetDocumentFormat != ""`:
   - If `PreserveBSON` is true (default when `TargetDocumentFormat != ""`) and
     source format is `DocumentFormatBSON` -> keep `DocumentFormatBSON`.
   - If `PreserveTypedStorage` is true (default when `TargetDocumentFormat ==
     DocumentFormatTemplateV1`) and source has typed storage enabled ->
     keep source `DocumentFormat`.
   - Otherwise -> use `TargetDocumentFormat`.
3. Otherwise -> keep source `meta.Options.DocumentFormat`.

---

## Backup, verification, and rollback checklist

- [ ] **Quiesce writers** before exporting (online concurrent writes during
      export are a non-goal; if WAL has uncheckpointed data, checkpoint first
      or pass `--rw` to export).
- [ ] **Keep an untouched backup copy** of the source DB directory until
      post-migration verification succeeds.
- [ ] **Verify receipts:** confirm `collections`, `documents`, and `sha256` in
      the import output match the export output exactly.
- [ ] **Reopen & smoke-query** the fresh destination DB before swapping:
      verify point `Get`, secondary range queries (`FindByIndexRange`),
      `text-v2` search (`SearchText`), and vector search (`SearchVectorIndex`).
- [ ] **Rollback:** if any check fails, discard the fresh destination directory
      and restart the old binary against the untouched backup directory.

---

## Performance & profiling guidance

Measured on Apple M3 (`goos: darwin`, `goarch: arm64`, 10,000 nested 8-field
documents per run; benchmark-only relaxed durability mode
`DurabilityWALOffRelaxed` used to isolate migration CPU/alloc costs):

| Path | Throughput | Bandwidth | Alloc/op (10k docs) |
|---|---|---|---|
| `StoredDocumentJSONMaterializer` (Slotted 8-field, `StoredDocumentJSON`) | ~2.18M docs/s | ~531 MB/s | 354 B/op, 1 alloc/doc |
| `StoredDocumentJSONMaterializer` (Slotted 8-field, `MaterializeJSONInto`) | ~1.47M docs/s | ~358 MB/s | **0 B/op, 0 allocs/doc** |
| `ExportManagerJSONL` (`JSON`, uncompressed) | ~1.53M docs/s | ~470 MB/s | 7.9 KB/op, 52 allocs total |
| `ExportManagerJSONL` (`TemplateV1`, uncompressed) | ~0.86M–1.02M docs/s | ~278–328 MB/s | 10.5 KB/op, 90 allocs total |
| `ExportManagerJSONL` (`TemplateV1`, `zstd`) | ~550k–581k docs/s | ~7.4–7.8 MB/s (compressed) | 10.5 KB/op, 92 allocs total |
| `ImportManagerJSONL` (`-> JSON`, uncompressed) | ~349k–386k docs/s | ~107–119 MB/s | 4.87 MB/op, 2,980 allocs |
| `ImportManagerJSONL` (`-> TemplateV1`, uncompressed) | ~310k–351k docs/s | ~95–108 MB/s | 4.83 MB/op, 47,820 allocs |
| `ImportManagerJSONL` (`-> TemplateV1`, `zstd`) | ~282k–453k docs/s | ~4.7–7.6 MB/s (compressed) | 7.34 MB/op, 47,830 allocs |

Practical tuning tips:
- **Use `--compression zstd`** for disk-backed exports: it shrinks NDJSON size
  dramatically (~18–20x on structured collections) while adding minimal CPU
  overhead and keeping pooled encoder/decoder allocations near zero.
- **Keep `--batch-size 2048`** (default) for `TemplateV1` imports: it amortizes
  `TemplateV1Encoder` shape learning and triggers parallel batch preparation
  (`parallelTemplateV1PrepareMin = 2048`).
- **Reproduce benchmarks & profiles locally:**
  ```sh
  GOWORK=off go test -run='^$' \
    -bench='^Benchmark(StoredDocumentJSONMaterializer|ExportManagerJSONL|ImportManagerJSONL)$' \
    -benchmem -count=3 ./TreeDB/collections
  ```

## Caveats & non-goals

- **No online live writes during export:** export reads a consistent collection
  scan per collection; quiesce writers for cross-collection consistency.
- **Streaming import atomicity (`--allow-overwrite`):** to keep memory O(1) on
  multi-GB streams, `ImportManagerJSONL` flushes batches incrementally during
  streaming. For all-or-nothing migrations, always import into a **fresh
  staging directory** (`AllowOverwrite: false`, the default) and swap
  directories only after `ImportManagerJSONL` returns `nil` (confirming counts
  and SHA-256 trailer). Use `AllowOverwrite: true` only for explicit idempotent
  in-place replay.
- **BSON Extended JSON semantics:** `DocumentFormatBSON` collections export as
  MongoDB canonical Extended JSON (`bson.MarshalExtJSON(raw, true, false)`) and
  follow standard MongoDB Extended JSON rules (including Extended JSON wrapper
  objects such as `{"$numberLong":"..."}`). Converting plain JSON to BSON fails
  closed on integers outside `[-2^63, 2^63-1]` rather than silently losing
  precision in `float64`.
- **`TemplateV1` key rules:** JSON object keys containing NUL (`\u0000`) or
  empty keys are invalid in `DocumentFormatTemplateV1` and fail closed with an
  error reporting the exact 1-based JSONL line number, collection name, and
  document ID.
- **No schema transforms:** migration preserves collection schemas verbatim
  (apart from target `DocumentFormat` conversion and stripping runtime
  typed-storage manifest state).
