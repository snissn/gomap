# Vector-Index State Manifest (#1986)

Status: v2 logical control-record contract with a bounded v3 compression envelope
for durable vector-index derived state. This record is separate from authoritative
collection field/part records and from the legacy `column_graph` graph-record
trailers.

TreeDB is pre-alpha. Old graph records without vector-index state are treated as
legacy fallback/rebuild-needed inputs rather than migrated in place.

## Home and ownership

Vector-index state records live in the collection column-manifest root under a
separate control keyspace:

```text
\x06vector-index-state/v1/index/<index_name>
```

The record value uses magic `TVIS`. Small current records use version `2`; version
`1` remains a read-only compatibility format. A v2 representation larger than
the reserved inline manifest budget is stored as version `3`: `TVIS`, version,
the decoded v2 byte length, and a Snappy block containing the complete v2
record. The decoded representation is capped at 1 MiB and the final envelope at
3,824 bytes, leaving fixed 4 KiB leaf pages room for the key and entry metadata.
Readers validate both the declared decoded length and Snappy's decoded length
before allocating, then apply the ordinary v2 validation. A record that remains
too large after compression is rejected instead of reaching the ordered-root
publisher as an impossible inline leaf entry. The keyspace is a
vector-index control layer: it is not a base field owner, not a synthetic user
column, and not a graph-specific adjacency-source trailer. The active manifest
checksum includes the state record for durability, while the state record's
`base_manifest_checksum` is computed over the authoritative base collection
manifest records with vector-index derived records excluded.

Current rebuilt `column_graph` records are control records tied to TVIS state;
new healthy rebuilds do not publish a physical graph row payload. Legacy
pre-alpha records with graph row assets may still be searched or rebuilt through
explicit compatibility paths. New derived state should be described here and
should reference generic typed-column assets.

## Record identity

Each current state record contains:

- index identity: index name, field, metric, vector encoding, dimensions, `M`,
  `efConstruction`, and `efSearch`;
- graph/state shape: row count by vector ordinal;
- base identity: base manifest generation, base manifest checksum, and base
  schema hash;
- expected HNSW adjacency layer count for validating typed adjacency assets even
  when legacy graph-specific adjacency-source trailers are absent;
- zero or more typed-column asset refs.

A reader validates the state identity against the declared vector-index
definition and its owning base manifest before trusting any asset ref.
For ordinary immutable graph reads this is the current active base manifest.
The explicitly admitted mutable typed route instead validates the persisted
captured base and binds the current typed suffix through the same read owner;
it must not reinterpret old graph ordinals against the newer current manifest.
See [captured base ownership](storage-format.md#captured-typed-graph-base-control-m3)
and [mutable serving admission](typed-asset-maintenance-1788.md#explicit-typed-column_graph-serving-admission).
Generation, checksum, schema, index-definition, or row-count mismatches fail
closed and require rebuild/fallback instead of silently reading stale bytes.

## Existing pack metadata providers (#4619)

Readers also accept an existing, validated `hnsw_search_pack` as the provider for
wholly omitted adjacency assets, document-ID assets, or all four forward
row-reference assets. Forward-reference omission requires the persisted
`base_row_ref/ordinal_by_physical_row` TCIM inverse. Partial forward/adjacency
sets and corrupt present TCIM references still fail validation; a pack does not
mask them. The pack's native adjacency, opaque ID bytes and coordinates belong
to the same captured base identity as the original providers.

For collections selected by the existing typed-base capture admission,
Rebuild, Fold and stable-closure preparation omit the duplicate TCIM adjacency,
document IDs and four forward coordinates. Selection comes from collection
metadata before physical preparation, independently of serving options and
candidate budgets. Other collections retain the full TCIM emission.

Nonempty selected bases retain raw FP32 parts, inverse norms and the inverse
permutation, plus any configured quantized assets. Empty selected bases emit
only the graph pack in TVIS, with zero adjacency layers. The selected layer count
comes from the already-built pack input. Part IDs, asset references, durability
obligations and candidate output charges describe only emitted assets. Existing
snapshot and recovery ownership still governs when older assets can be reclaimed;
this changes neither GC nor checkpoint cadence.

Status remains a manifest/ref check; opening a reader validates and maps the
pack once, including coordinate membership and row bounds against its owning
base manifest. See
[prepared provider ownership](typed-column-graph-search-prepared-views.md#existing-pack-metadata-providers-4619).

## Typed-column asset references

Each asset ref records:

- role and asset id;
- logical typed-column type;
- physical encoding;
- row count;
- source schema/hash identity;
- immutable typed-column asset ref: kind, namespace, generation, part id, file id,
  offset, length, checksum, and byte count.

Defined v1 roles and type contracts are:

| Role | Logical type | Physical encoding | Owner |
| --- | --- | --- | --- |
| `adjacency` | `uint32_list` | `raw_uint32_offsets_list` | HNSW adjacency consumers (#1987/#1988). |
| `inverse_norm` | `float32` | `raw_float32` | true reciprocal L2 norms (`1 / norm(v)`) in `inv_norm_by_ordinal` across `Cosine`, `InnerProduct`, and `L2` (`0` zero-vector sentinel for `InnerProduct`/`L2` only; `Cosine` rejects zero) (#1992, #6499). |
| `normalized_vectors` | `float32_vector` | `raw_float32_vector` | optional derived normalized vectors (#1977). |
| `row_refs` | `int64` | `raw_int64` | ordinal-to-base-row `DocumentRowRef` coordinates (#1993). |
| `document_ids` | `bytes` | `raw_bytes_offsets` | ordinal-to-exact returned document ID bytes (#2013). |
| `quantized_codes` | `byte_vector` or `packed_bit_vector` | `raw_fixed_bytes` or `raw_packed_bit_vector` | quantized code rows for declared score planes (#1926/#2454/#2480). |
| `quantized_alpha` | `scalar_u8_alpha` | `raw_float32_uint32` | per-granule scalar_u8 alpha metadata for calibrated scalar_u8 assets (#2843). |

The role contract deliberately names generic typed-column primitives. HNSW layer
semantics, neighbor ordinal bounds, graph traversal, deleted-row policy, row ref
interpretation, and returned-ID semantics stay above the typed-column datastore
layer. Row-ref state uses multiple `row_refs` assets distinguished by asset id
(for generation, part id, row index, and applied command LSN). Document-ID state
uses one `document_ids` asset with one opaque byte value per graph ordinal.
Quantized-code state uses one `quantized_codes` asset per declared quantized
index, distinguished by asset id (`quantized/<name>/codes` for legacy scalar_u8,
codec-specific ids for packed codecs, or config-hashed scalar_u8 ids for
calibrated scalar_u8). Derived quantized score planes (`scalar_u8`,
`rabitq_1bit`, `brq_1bit`) support `Cosine`, `InnerProduct`, and `L2`:
`inv_norm_by_ordinal` persists true reciprocal L2 norms (`1 / ||v||`) across
`Cosine`, `InnerProduct`, and `L2`, using `0` as the zero-vector sentinel only
for non-cosine metrics (`InnerProduct` and `L2`; `Cosine` rejects zero vectors
at ingestion and its inverse-norm loader rejects `0`). `hnsw_search_pack_v1`
persists unit-normalized FP32 vectors for `Cosine` and raw unnormalized FP32
vectors for `InnerProduct` and `L2`. For `Cosine`, `quantized_only` performs
zero norm reads; for `InnerProduct` and `L2`, quantized scoring reads
`inv_norm_by_ordinal` for norm decomposition (`||q||*||v||*c_hat` and
`-max(0, ||q||^2 + ||v||^2 - 2*||q||*||v||*c_hat)`). Calibrated scalar_u8 `per_granule_alpha` state also
requires a sibling `quantized_alpha` asset with one `float32` alpha and one
`uint32` row count per storage-layout granule; row counts must sum to the graph
row count. Legacy #1926 scalar_u8 slices use prepared code state for explicit
`quantized_only` scoring and for `quantized_rerank` candidate collection before
exact reranking the validated shortlist by graph ordinal. Explicit calibrated
per-granule-alpha scalar_u8 declarations use the matching prepared code and alpha
state for `quantized_only` scoring and `quantized_rerank` candidate collection;
omitted `scalar_u8_calibration` still selects legacy scalar_u8 by default after
#2845. `quantized_rerank` traverses the normalized `ef_search` candidate pool,
then trims to `QuantizedRerankCandidates` before reading authoritative
vectors/norms for exact scores. Missing, stale,
mismatched, or unprepared quantized assets still fail closed; quantized modes
must not silently fall back to exact candidate collection. Legacy graph row ID
bytes remain compatibility or
quarantine fallback records only for old physical graph row assets; current
healthy rebuilds return IDs from TVIS `document_ids` bytes state.

The optimized-consumer capability tier for each logical/encoding pair is owned by
`typed-column-optimized-consumer-capabilities.md`. Healthy graph-search admission
is enforced by the #2044 readiness table in
`typed-column-graph-search-admission.md`: base vectors, adjacency, inverse norms,
row refs, and document IDs require `mmap_direct` unless a role-specific PR admits
a weaker tier with benchmark and memory evidence. The role-specific prepared
runtime shape, hot-loop boundary, fallback policy, and future type admission gate
are owned by `typed-column-graph-search-prepared-views.md`.

## Validation and fail-closed behavior

Opening/status validation must reject:

- malformed record magic/version or trailing bytes;
- invalid index name/field/metric/encoding/dimensions/settings;
- base manifest generation, checksum, or schema mismatch;
- state row count mismatch with the graph/control layer;
- duplicate `(role, asset_id)` refs;
- unknown roles, except explicitly versioned follow-ups;
- wrong logical type or physical encoding for a known role;
- typed-column refs whose kind, namespace, generation, row count, byte count, or
  checksum identity does not match the state/base identity;
- missing, out-of-bounds, or corrupt referenced assets.

Old `column_graph` graph records without a `TVIS` state record are legacy
compatibility. They may still be used by explicit fallback readers, but new
healthy rebuilds must rely on TVIS/base typed-column state and must not add new
vector-index derived assets to the graph-record trailer format.
