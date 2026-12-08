# Quantized Vector Index Score Planes (#1926, #2454)

Status: pre-alpha `column_graph` score-plane contract for explicit exact,
`quantized_only`, and `quantized_rerank` query modes. `scalar_u8` v1,
`rabitq_1bit` v1, and prototype `brq_1bit` v1 are durable named score planes
with fail-closed search. Exact / default behavior remains the production
baseline. The `rabitq_1bit` v1 codec and bit/storage contract are specified
separately in [`rabitq-1bit-v1.md`](rabitq-1bit-v1.md); the BRQ v1 contract is
specified in [`brq-1bit-v1.md`](brq-1bit-v1.md). Current route guidance and
accepted benchmark boundaries are summarized in
[`vector-search-closeout-2483.md`](vector-search-closeout-2483.md). The #2482
RaBitQ performance-lane closeout for the #2477 semantics-preserving query
byte-table scorer, no-promote decisions, and later Sublane B outcome is in
[`rabitq-performance-lane-closeout-2482.md`](rabitq-performance-lane-closeout-2482.md).
The #2584/#2588 prepared HNSW fast-path closeout for `scalar_u8` and
`rabitq_1bit` route promotion, exact FP32 guardrails, and 10k x 768 evidence is
in [`quantized-prepared-hnsw-closeout-2588.md`](quantized-prepared-hnsw-closeout-2588.md).
The #2845 per-granule-alpha scalar_u8 default gate is recorded in
[`scalar-u8-alpha-default-gate-2845.md`](scalar-u8-alpha-default-gate-2845.md);
it kept per-granule alpha explicit/opt-in and did not promote it as the default
for new `scalar_u8` declarations. The #2864 optimization graph starts from the
baseline/profile runbook in
[`scalar-u8-alpha-optimization-2865.md`](scalar-u8-alpha-optimization-2865.md).
The narrow mutable typed read-view extension in #4685 is specified below; it
does not promote another codec, replace the existing buffered routes, or change
the default exact behavior.

The opt-in `cosine_normalized_f32_v1` successor is specified separately in
[`cosine-normalized-f32-v1.md`](cosine-normalized-f32-v1.md). For that
representation only, scalar-u8 traversal supplies candidate ordinals and final
rerank uses indexed/batched packed FP32 dot scoring over the one canonical
normalized asset. The legacy close-angle stable scorer is not a fallback.

Primary vector encoding remains FP32; primary int8 declarations fail closed.
Named derived score planes, including supported typed `scalar_u8` rerank and
typed filtered Hybrid routes, remain separate opt-in capabilities. Historical
restrictions in the scoped Q2 section below apply to that particular extension,
not to all current typed routes.

## User-visible query modes

`VectorIndexDefinition.QuantizedIndexes` declares one or more named derived score
planes for a `column_graph` vector index. Current normalized declarations default
to `codec="scalar_u8"` and `version=1`; they also accept explicit
`codec="float16", version=1` (alias `"fp16"`), `codec="bfloat16", version=1`
(alias `"bf16"`), `codec="fp8_e4m3", version=1` (alias `"fp8"`),
`codec="sq4", version=1`, `codec="rabitq_1bit", version=1`,
`codec="rabitq_1bit_fastscan", version=1`, and
`codec="brq_1bit", version=1` declarations.

`scalar_u8` declarations may also carry `scalar_u8_calibration`. Omitted or
empty `scalar_u8_calibration` on new `scalar_u8` declarations defaults to
per-granule `max_abs` calibration (promoted following the #6532 / #6543
bare-metal codec bake-off and outlier-embedding study):

```json
{
  "mode": "per_granule_alpha",
  "grouping": "storage_layout_granule",
  "alpha_policy": { "name": "max_abs" }
}
```

Explicit legacy config is `{"mode":"legacy"}` and preserves the legacy
`scalar_u8` v1 single-scale contract (used for backward compatibility and the
private typed dense quantized rerank seam). Persisted collection metadata for
these semantics uses collection metadata version `5`.

The only grouping source in this contract is `storage_layout_granule`: builders
must use existing disk-local storage/layout granules or row groups exposed by the
base column-graph/typed-column layout and must not choose a new vector-specific
granule size. The deterministic finite alpha policies are `max_abs` with no
parameters, and `abs_quantile` with `quantile_ppm=999000` (0.999) encoded as an
integer parameter. `scalar_u8_calibration` is invalid on non-`scalar_u8` codecs;
legacy mode rejects grouping and alpha policy fields.

Search uses an explicit mode:

| Mode | Score plane | Returned scores | Exact vector/norm reads | Notes |
| --- | --- | --- | --- | --- |
| `exact` / zero value | Authoritative `float32_vector` / prepared exact pack | Exact metric score (`Cosine`, `InnerProduct`, or negative squared `L2`) | Yes, for scored candidates or prepared pack scoring | Existing/default behavior. Quantized-only options are rejected in exact mode. `hnsw_search_pack_v1` persists unit-normalized FP32 vectors for `Cosine` and raw unnormalized FP32 vectors for `InnerProduct` and `L2`. |
| `quantized_only` | Selected prepared `scalar_u8`, `float16`, `bfloat16`, `fp8_e4m3`, `sq4`, `rabitq_1bit`, `rabitq_1bit_fastscan`, or `brq_1bit` codes | Selected-codec estimated metric score (`Cosine`, `InnerProduct`, or `L2`) | No for `Cosine`, `float16`, `bfloat16`, `fp8_e4m3`, and `sq4`; `inv_norm_by_ordinal` only for `InnerProduct` and `L2` on unit-direction codecs (`scalar_u8`, `rabitq_1bit`, `rabitq_1bit_fastscan`, `brq_1bit`) | Traversal and final ranking use the quantized scorer. `float16`, `bfloat16`, `fp8_e4m3`, and `sq4` store unit-normalized vectors for `Cosine` and raw unnormalized vectors for `InnerProduct`/`L2` (with per-vector float32 scale for `fp8_e4m3` and `sq4`), so they score all three metrics directly with zero norm reads. Unit-direction codecs (`scalar_u8`, `rabitq_1bit`, `rabitq_1bit_fastscan`, `brq_1bit`) perform zero norm reads for `Cosine` and read `inv_norm_by_ordinal` for `InnerProduct`/`L2` norm decomposition (`norm(q)*norm(v)*c_hat` and `-max(0, norm(q)^2 + norm(v)^2 - 2*norm(q)*norm(v)*c_hat)`). No hidden exact fallback, FP32 vector reads, or document materialization. |
| `quantized_rerank` | Selected prepared `scalar_u8`, `float16`, `bfloat16`, `fp8_e4m3`, `sq4`, `rabitq_1bit`, `rabitq_1bit_fastscan`, or `brq_1bit` codes for traversal, authoritative vectors for rerank | Exact metric score over the quantized shortlist | Yes, only for the trimmed quantized shortlist (plus `inv_norm_by_ordinal` during `InnerProduct`/`L2` traversal on unit-direction codecs) | Traversal still collects the normalized `ef_search` candidate pool, then trims to `QuantizedRerankCandidates` before exact rerank. |

`QuantizedRerankCandidates=0` means the normalized `ef_search` candidate set.
Non-zero values must be at least `TopK`. Returned `quantized_rerank` results are
ranked by the index's exact metric (`Cosine`, `InnerProduct`, or negative
squared `L2`) over the trimmed quantized candidate set; they are not a
silent full-exact search. Quantized route counters identify the selected query
mode and may be reported alongside a codec-specific physical route: `scalar_u8`
currently reports the `column_graph` prepared physical route, while
`rabitq_1bit` reports `search_route_hnsw_search_pack/search=1` when its score
plane uses prepared `hnsw_search_pack_v1` traversal. This RaBitQ pack traversal
is still a quantized route and must not be relabeled as exact FP32 search.
No-document buffered serving is available through both lower-level
`VectorIndexSearcher.SearchWithBuffer` and collection-level
`Collection.SearchVectorIndexWithBuffer` when `QueryMode` and
`QuantizedIndexName` select an explicit quantized mode; document materialization,
projections, filters, and benchmark-debug stats remain outside this buffered
collection route.

### Recommended Codec Tiers (Based on Bare-Metal Bake-Off #6532 / #6543)

| Tier | Codec | Score-Plane Size vs FP32 | Best Fit |
| --- | --- | ---: | --- |
| **Exact Base (default)** | `fp32` (`exact`) | `1.00×` | Authoritative exact scores; zero quantization approximation. |
| **Default Quantized Plane** | `scalar_u8` (`per_granule_alpha`, `max_abs`) | `~3.8–4.0×` smaller | Best general-purpose speed/recall/memory balance (`2.3×–3.6×` higher 8T QPS than `fp32`, strong `quantized_only` recall, and `fp32`-parity with `quantized_rerank` on both Gaussian and heavy-tailed outlier embeddings). |
| **Near-Exact Without Rerank** | `float16` (`fp16`) / `bfloat16` (`bf16`) | `~2.0×` smaller | Drop-in ~2× memory reduction with near-exact precision without rerank (`<0.002` Recall@10 delta in bare-metal benchmarks, including heavy-tailed outlier embeddings) and `1.5×–1.8×` higher throughput than `fp32`. |
| **Wide Dynamic Range (1-Byte)** | `fp8_e4m3` (`fp8`) | `~3.7–3.9×` smaller | Extreme-outlier / wide-dynamic-range embeddings where a 4-bit exponent preserves outlier channels with zero `inv_norm` reads; pair with `quantized_rerank` for `fp32`-parity recall. |
| **High Compression (4-Bit)** | `sq4` | `~6.7–7.8×` smaller | Memory-constrained workloads paired with `quantized_rerank`. |
| **Extreme Compression (1-Bit)** | `rabitq_1bit`, `rabitq_1bit_fastscan`, `brq_1bit` | `~16–21×` smaller | Very large high-dimensional (`>=768D`) memory-bound corpora paired with larger `quantized_rerank` budgets (`>=128–256`). |

### Private typed filtered scalar-u8 candidate collection (#4684)

The typed mutable-search implementation has a private **legacy** scalar-u8 v1
candidate collector for a prepared immutable base graph. It reuses the existing
prepared scalar-u8 code plane and HNSW traversal; calibrated scalar-u8 alpha
planes are intentionally rejected by this narrow seam. It is not a new public query mode and
must not set the public `quantized_only` or `quantized_rerank` route evidence.
The collector returns graph ordinals plus estimated scores only. It does not
fetch document IDs/rows or exact FP32 vectors/norms, and final visibility,
shadow handling, exact rerank, and public option exposure remain later work.

Its typed candidate selection and base exclusions are traversal admission, not
a post-filter over an unfiltered top K: an ineligible node can still enter the
frontier and expand the immutable graph, but cannot enter the retained result
set. For an optional local derived navigation graph, scalar scoring maps local
ordinals to validated base code rows while retained ties continue to use the
navigation ordinal order. The collector has a strict scalar score allowance:
every scalar-u8 invocation, including upper layers, seeds, repeats, and batched
row-ID calls, is charged through `quantized_score_calls`; a whole batch is
prechecked against remaining allowance before dispatch. Cancellation, an
exhausted allowance, or an unavailable/mismatched code asset fails closed and
returns no partial successful shortlist.

By itself, this internal collector does **not** make public mutable filtered
quantized search available. Q2 composes it into only the selected typed
read-view rerank path documented next; it still does not alter the existing
exact or generic buffered quantized APIs, or claim Q3 transport/wire support.

### Selected typed read-view legacy scalar-u8 rerank (#4685)

#4685 admits one deliberately small mutable serving exception after normal typed
serving admission: `Collection.SearchVectorIndexWithBufferReadView` may use
`QueryMode=quantized_rerank` with a named **legacy** `scalar_u8` v1 declaration.
The captured typed owner supplies one coherent immutable base, current suffix,
filter plan, final IDs, and exact vector source. The route is cosine-only and
uses the existing Q1 candidate collector for the immutable base; it does not
open a standalone searcher or construct a new ANN/index lifecycle.

This is not a general mutable quantized feature. Q2 does not admit
`quantized_only`, calibrated scalar-u8, RaBitQ, BRQ, `SearchHybrid`,
`native_runtime`, HTTP/native transport, new benchmark-only APIs, or a fallback
to whole-document scan or full exact search. Existing exact and generic buffered
quantized APIs retain their contracts. A selected asset that is absent, stale,
corrupt, mismatched, closed, or otherwise unavailable fails the request; it
never silently selects an exact route.

The reader opens its ordinary exact sources with quantized assets skipped. For a
nonempty base, its existing full-TVIS/base-identity shared prepared holder owns
the mapped scalar code resource. First use of a named plane is serialized in
that holder; admitted readers receive only non-owning status references. Thus
requests borrow one immutable code plane while their owner is live, rather than
reopening or copying the full code plane per query. Closing a reader does not
close a resource still held by the shared holder, and a scalar-plane failure does
not poison the exact holder.

An empty base intentionally has no exact prepared holder, but it is not an asset
validation bypass. Before a `TopK=0`, empty, or suffix-only shortcut, Q2 validates
the selected zero-row legacy image against the immutable published declaration
and asset identity. That validation is serialized and memoized with the serving
metadata, while retaining neither the decoded image nor a prepared scorer or
mapped handle. A valid zero-row plane is a nonempty typed-column image with zero
code rows; missing, truncated, corrupt, or identity-mismatched images fail
closed.

Q2 keeps its request arithmetic explicit, overflow-checked, and separate from
the work budget:

- `A` is the immutable base candidate domain before shadows: all base rows when
  unfiltered, or `plan.base.Count()` when filtered.
- `S` is a conservative possible-shadow allowance: all current suffix rows when
  unfiltered, or `len(plan.excludedBase)` when filtered.
- `E0 = min(A, max(K, requested EF when nonzero, otherwise the index default))`.
- `Rcap = min(A, E0, requested rerank candidates when nonzero, otherwise E0)`.
  Request validation happens first: `K`/`EF` must be valid and a nonzero rerank
  request must be at least `K`.
- `C = min(A, E0 + S)` is the checked/preallocated **raw** immutable-candidate
  width supplied to Q1. It is not a rerank expansion and does not enlarge
  `Rcap`.
- `D` is the eligible, nondeleted current-suffix count. `B` is the positive
  typed `SearchCandidates` allowance, which bounds actual scalar base calls,
  exact base reranks, and exact suffix scores.

For a nonempty ANN request Q2 reserves `D + Rcap`, gives Q1
`baseAllowance = B - D - Rcap`, and requires the strict condition
`baseAllowance > C`. The strict spare is required because the Q1 collector
rejects a traversal that spends its terminal scalar score; Q2 must not hide that
failure by shrinking an explicit recall request. It collects at most `C` raw
candidates, removes filter-ineligible and shadowed base rows afterwards, retains
at most `E0` live rows, then exact-reranks at most `Rcap`. It does not refill or
retry after visibility removal. A zero-base route still validates the selected
asset and may exact-score the suffix only when `D <= B`.

An eligible complete filter of at most 4,096 rows is intentionally a typed exact
route, including current suffixes, rather than ANN evidence. It uses the same
canonical final arithmetic and validates the selected scalar asset for a
nonempty base, but performs no scalar traversal. Its actual live base plus
suffix exact scores must fit `B`. Empty filters and `TopK=0` return after the
appropriate selected-asset validation without reserving an ANN budget.

Final scores on every Q2 branch (raw base rerank, exact small filter, and
suffix) come from authoritative typed FP32 vectors, not the quantized estimate
or the prepared pack's raw-dot scorer. Q2 computes FP64 inverse norms, calls
`vectorops.CosineDistanceFloat32Normalized`, and returns
`1 - float64(distance)`. This preserves the canonical stable close-angle order
across base and suffix values while leaving pre-Q2 exact arithmetic unchanged.

`ColumnGraphQueryWork.ScorePlane` is Q2's separately versioned owner-local
proof: it records the normalized widths and actual scalar/exact work from the
captured owner, rather than deriving evidence from request flags or process
counters. Q2 keeps that proof internal to the selected Go serving route. Q3
(#4686) owns any HTTP/native-wire schema or public transport exposure.

## Durable asset model

Each declared legacy scalar_u8 score plane rebuilds one TVIS vector-index-state
asset with role `quantized_codes`, asset id `quantized/<name>/codes`, logical
type `byte_vector`, and physical encoding `raw_fixed_bytes`. Rows are in graph
ordinal order and bind to the base graph identity (index, field, metric,
dimensions, row count, base manifest identity, graph schema hash, codec
name/version/config, and asset ref/checksum identity). Across `Cosine`,
`InnerProduct`, and `L2`, persisted legacy `scalar_u8` codes (and `rabitq_1bit`
/ `brq_1bit` packed codes) are built from inverse-norm-normalized unit vector
directions (`scalar_u8` encodes each zero component as neutral byte `128`, while
`rabitq_1bit` and `brq_1bit` encode a unit-axis fallback vector for zero
vectors), while `inv_norm_by_ordinal` persists true reciprocal L2 norms
(`1 / ||v||`) with `0` as the zero-vector sentinel for non-cosine metrics
(`InnerProduct` and `L2`; `Cosine` rejects zero vectors at ingestion and its
inverse-norm loader rejects `0`). For `hnsw_search_pack_v1`, `Cosine` persists
unit-normalized FP32 vectors whereas `InnerProduct` and `L2` persist raw
unnormalized FP32 vectors.

Existing legacy scalar_u8 declarations with omitted calibration config keep the
legacy empty codec config identity: `quantizedasset.CodecDescriptor.Config` is
empty and `CodecDescriptor.ConfigHash` is zero. Any non-legacy
`scalar_u8_calibration` is encoded into `CodecDescriptor.Config` canonical bytes
and `ConfigHash`, and also participates in vector-index-state asset identity
(asset id/path/schema hash) so assets built under one calibration policy cannot
be reused under another.

For `mode="per_granule_alpha"`, rebuild publishes two TVIS assets for the named
score plane:

- `quantized_codes`: asset id `quantized/<name>/scalar_u8/<config-hash>/codes`,
  logical type `byte_vector`, physical encoding `raw_fixed_bytes`, with dense
  u8 rows encoded by dividing each normalized component by that row's granule
  alpha before applying the legacy scalar_u8 byte map.
- `quantized_alpha`: asset id `quantized/<name>/scalar_u8/<config-hash>/alpha`,
  logical type `scalar_u8_alpha`, physical encoding `raw_float32_uint32`, backed
  by a typed-column part with one row per storage-layout granule. It stores
  `scalar_u8_alpha` (`float32` / `raw_float32`) and `granule_row_count`
  (`uint32` / `raw_uint32`). Row counts are cumulative in graph-ordinal order and
  must sum to the code row count.

The alpha grouping source is the existing typed-column storage-layout granule
policy used by the scalar_u8 quantized code part; the mode does not define or
promote a new vector-specific granule size. Prepare validates code row count,
alpha granule count, config hash/bytes, base graph identity, schema/ref/checksum
identity, finite positive alpha values, and row-count sums before exposing code
rows plus alpha lookup state.

Each declared `float16` v1 score plane rebuilds one TVIS vector-index-state
asset with role `quantized_codes`, asset id `quantized/<name>/float16/codes`,
logical type `float16_vector`, and physical encoding `raw_float16_vector`
(2 bytes/dim, 2× smaller than FP32). Each declared `bfloat16` v1 score plane
rebuilds one TVIS vector-index-state asset with role `quantized_codes`, asset
id `quantized/<name>/bfloat16/codes`, logical type `bfloat16_vector`, and
physical encoding `raw_bfloat16_vector` (2 bytes/dim, 2× smaller than FP32).
For `Cosine`, `float16` and `bfloat16` store unit-normalized vectors so
`quantized_only` scores directly via `DotFloat16Float32` / `DotBFloat16Float32`
against the unit-normalized query with zero norm reads. For `InnerProduct` and
`L2`, `float16` and `bfloat16` store raw (unnormalized) vectors (with finite
coordinates clamped to finite format range `±65504` for IEEE-754 binary16) so
magnitudes are preserved natively and `InnerProduct` / `L2` score directly via
`Dot*` / `-L2Squared*` with zero norm-decomposition approximation and zero norm
reads. Both codecs align their typed-column code sections to 64 bytes and
support prepared `hnsw_search_pack_v1` traversal, filtered ANN (`exact_bitmap`,
`bitmap_gated_hnsw`, `oversampled_post_filter`), online delta overlays, and
Hybrid `BM25F + HNSW RRF` rerank.

Each declared `fp8_e4m3` v1 score plane (alias `"fp8"`) rebuilds one TVIS
vector-index-state asset with role `quantized_codes`, asset id
`quantized/<name>/fp8_e4m3/codes`, logical type `byte_vector`, and physical
encoding `raw_fixed_bytes`. The typed-column part stores:

- `codes`: `quantizedasset.RoleCodes` backed by `byte_vector` / `raw_fixed_bytes`
  (1 byte/dim OCP FP8 E4M3FN codes, 4× smaller than FP32);
- `fp8_scale`: `quantizedasset.RoleStep` backed by `float32` / `raw_float32`
  per-vector scale (`maxAbs / 448.0`, or `1.0` for all-zero vectors).

For `Cosine`, `fp8_e4m3` encodes unit-normalized vectors with per-vector scaling
and scores via `scale * DotFP8E4M3Float32(code, qUnit)`. For `InnerProduct` and
`L2`, `fp8_e4m3` encodes raw (unnormalized) vectors with per-vector scaling and
scores directly via `scale * DotFP8E4M3Float32(code, q)` /
`-L2SquaredFP8E4M3Float32(code, scale, q)` using FP64-accumulated L1-LUT kernels
with zero norm reads. Its sections are 64-byte aligned and it supports prepared
`hnsw_search_pack_v1` traversal, filtered ANN (`exact_bitmap`,
`bitmap_gated_hnsw`, `oversampled_post_filter`), online delta overlays, and
Hybrid `BM25F + HNSW RRF` rerank.

Each declared `sq4` v1 score plane rebuilds one TVIS vector-index-state asset
with role `quantized_codes`, asset id `quantized/<name>/sq4/codes`, logical type
`packed_uint4_vector`, and physical encoding `raw_packed_uint4_vector`. The
typed-column part stores:

- `packed_codes`: `quantizedasset.RolePackedCodes` backed by
  `packed_uint4_vector` / `raw_packed_uint4_vector` (0.5 bytes/dim asymmetric
  4-bit codes `q in [0..15]`, low nibble = even dim, high nibble = odd dim,
  unused high nibble zero-padded, ~8× smaller than FP32);
- `sq4_min`: `quantizedasset.RoleLower` backed by `float32` / `raw_float32`
  per-vector minimum value `min`;
- `sq4_scale`: `quantizedasset.RoleStep` backed by `float32` / `raw_float32`
  per-vector step `(max - min) / 15.0` (or `0` for constant vectors).

Each coordinate reconstructs as `min + scale * q` in the rotated basis. Before
asymmetric `[min, max]` 4-bit quantization (and identically on each query vector
at search time), `sq4` applies a deterministic, exact-dimension, 2-round
DC-preserving orthogonal Fast Walsh-Hadamard Transform
(`dc_preserving_perm_fwht2_exact_v1`, `Q = H · P · S · H`, default seed
`0x7371346677687401`) over a power-of-2 block partition of `[0, D)` (`3×256` for
`768D`, `6×256` for `1536D`, `3×128` for `384D`, greedy largest power-of-2 blocks
for arbitrary `D`). Because every factor is strictly orthogonal (`Q^T Q = I_D`),
and `S` / `P` fix each block's DC bin (`Q · 1 = 1`), the rotation requires zero
padding bytes (preserving exact 8× code compression), preserves exact inner
products, exact L2 distances, and constant mean shifts (which asymmetric
`[min, max]` absorbs for free), while spreading sparse high-magnitude transformer
outlier dimensions uniformly across all coordinates before 4-bit quantization. The typed-column schema identity and
`CodecDescriptor` include the canonical `SQ4FWHTConfig` hash and bytes so any
unrotated or mismatched `sq4` asset fails closed on open. For `Cosine`, `sq4`
encodes unit-normalized rotated vectors with per-vector `(min, scale)` and scores
via int8-query dot products `(scale * DotSQ4Int8Query(code, qInt8, dims) + min * qSum) * qScale`.
For `InnerProduct` and `L2`, `sq4` encodes raw (unnormalized) rotated vectors with
per-vector `(min, scale)` and scores via `(scale * DotSQ4Int8Query(...) + min * qSum) * qScale`
/ `-L2SquaredSQ4AsymmetricFloat32Fast(code, dims, min, scale, qRot)` (with FP64
fallback for extreme scales/results) and zero norm reads. Its sections are 64-byte aligned and it supports prepared
`hnsw_search_pack_v1` traversal, filtered ANN (`exact_bitmap`,
`bitmap_gated_hnsw`, `oversampled_post_filter`), online delta overlays, and
Hybrid `BM25F + HNSW RRF` rerank. `vectorops` also provides 32-vector
transposed `FastScanSQ4Block32` SIMD kernels (AVX2 `VPSHUFB` / ARM64 NEON
`TBL`) for high-throughput batch candidate scoring.

Each declared `rabitq_1bit` v1 score plane also rebuilds one TVIS
vector-index-state asset, with role `quantized_codes`, asset id
`quantized/<name>/packed_codes`, logical type `packed_bit_vector`, and physical
encoding `raw_packed_bit_vector`. Each declared opt-in `rabitq_1bit_fastscan` v1
score plane reuses the exact same durable 1-bit RaBitQ packed codes and side
arrays under asset id `quantized/<name>/rabitq_1bit_fastscan/packed_codes`
(strictly separate from `rabitq_1bit` v1) and pre-transposes 32-vector FastScan
blocks in memory at prepared-asset open time for 32-at-a-time 4-bit LUT
(`VPSHUFB` / NEON `VTBL`) scoring. Each declared prototype `brq_1bit` v1 score
plane uses the same role/logical type/physical encoding with asset id
`quantized/<name>/brq_1bit/packed_codes` so it cannot be confused with
`rabitq_1bit` storage. These typed-column parts store:

- `packed_codes`: `quantizedasset.RolePackedCodes` backed by
  `packed_bit_vector` / `raw_packed_bit_vector`, LSB-first with zero high-bit
  padding;
- `code_count`: `uint32` / `raw_uint32` side array;
- `quantized_dot_product_inv`: `float32` / `raw_float32` side array.

For RaBitQ and BRQ, `CodeDimensions=next_power_of_two(VectorDimensions)` and
logical code bytes per vector are `ceil(CodeDimensions/8)`. The typed-column
schema identity includes the canonical codec config hash and bytes. Prepare
validates config identity, base graph identity, row count, typed-column
schema/ref/checksum, packed shape/padding, `code_count`, and positive finite
`quantized_dot_product_inv` before returning prepared readers.

Typed-column assets also contain part headers, primary-id/sort-key metadata,
layout certification, and padding, so benchmark evidence must report both
logical `quantized_code_B/vector` and actual `quantized_asset_B/vector`.

## Scoring and fail-closed behavior

Quantized modes validate the selected name, declaration, codec/version, prepared
asset, row count, dimensions, metric, source schema, base graph identity, codec
config identity, asset ref identity, and typed-column layout before
traversal/scoring. Missing, stale, corrupt, mismatched, unsupported, closed, or
unprepared assets return `ErrVectorIndexSearchUnavailable`; they must not fall
back to exact traversal or document reconstruction. Downstream alpha asset
builders must fail closed when the selected scalar_u8 calibration contract is
missing or mismatched. Per-granule-alpha scalar_u8 additionally requires the
matching `quantized_alpha` asset and rejects missing, stale, mismatched,
non-positive, NaN, or infinite alpha metadata during prepared open. Fail-closed stats use codec-generic counters such as
`quantized_asset_missing`, `quantized_asset_invalid`, `quantized_asset_stale`,
`quantized_asset_closed`, and `quantized_asset_unavailable`. Exact mode rejects
quantized-mode fields so callers do not accidentally depend on no-op options.

Legacy `scalar_u8` v1 `quantized_only` consumes the prepared `codes` reader and
scores normalized query/candidate code rows. The per-granule-alpha scalar_u8 mode
requires the matching alpha lookup state, encodes the query with the selected
query alpha policy, and reports approximate scores as
`alpha_q * alpha_g * centered_dot(query_code, row_code) / (255*255)`. The
query-alpha factor is constant for a query, but returned `quantized_only` scores
include it; candidate comparisons include each row's existing-granule alpha and
preserve lower-ordinal tie behavior for equal adjusted scores. `rabitq_1bit` v1 `quantized_only` consumes
`packed_codes`, `code_count`, and `quantized_dot_product_inv` and uses the
weighted sign-dot estimator specified in `rabitq-1bit-v1.md`. Prototype
`brq_1bit` v1 consumes the same side arrays but uses the `uint4` runtime query
bit-product estimator. This `brq_1bit` v1 prototype uses the score label
`brq_1bit_estimated_cosine_q4` specified
in `brq-1bit-v1.md`; its stats include
`quantized_score_codec_brq_1bit/search=1`, `brq_1bit_query_weight_bits/search`,
`brq_1bit_bitproduct_passes/search`, and `brq_1bit_query_weight_scale/search`.
For all codecs (`scalar_u8`, `rabitq_1bit`, `brq_1bit`), `Cosine`
`quantized_only` performs zero norm reads and scores directly from the cosine
estimate `c_hat`. For `InnerProduct` and `L2`, quantized scoring reads
`inv_norm_by_ordinal` (`1 / ||v||`, with `0` as the zero-vector sentinel for
`InnerProduct` and `L2`; `Cosine` rejects zero vectors and its inverse-norm
loader rejects `0`) and
applies norm decomposition from `c_hat`: `||q||*||v||*c_hat` for `InnerProduct`
(returning `0` when either vector is zero) and
`-max(0, ||q||^2 + ||v||^2 - 2*||q||*||v||*c_hat)` for `L2` (returning
`-||q||^2` when `v` is zero and `-||v||^2` when `q` is zero). For all codecs,
`quantized_rerank` uses the selected quantized scorer for
traversal/candidate collection, then exact-scores only the configured shortlist
through the authoritative float32 vector/norm path (or `hnsw_search_pack_v1`,
which stores unit-normalized FP32 vectors for `Cosine` and raw unnormalized
FP32 vectors for `InnerProduct` and `L2`) and returns final topK in exact
metric score order. Search stats report `quantized_score_calls`,
`quantized_code_B/search`, route counters, and
`quantized_rerank_exact_score_calls/search` for rerank.

## Benchmark and storage evidence

The permanent #1926/#2454/#2481 evidence harness compares exact, `scalar_u8`,
pure-Go `rabitq_1bit`, and prototype lower-level `brq_1bit` rows on
deterministic fixtures and separately reports rebuild/storage overhead:

```sh
GOMAXPROCS=8 GOWORK=off go test ./TreeDB/collections \
  -run '^$' \
  -bench '^(BenchmarkColumnGraphScalarU8QuantizedScorePlanes1926|BenchmarkVectorIndexSearcherColumnGraphScalarU8QuantizedSearchWithBuffer2414|BenchmarkVectorIndexSearcherColumnGraphScalarU8QuantizedAlphaSearchWithBuffer2414|BenchmarkVectorIndexSearcherColumnGraphRabitQQuantizedSearchWithBuffer2451|BenchmarkVectorIndexSearcherColumnGraphBRQQuantizedSearchWithBuffer2481|BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphScalarU8Quantized2415|BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphScalarU8QuantizedAlpha2415|BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphRabitQQuantized2452|BenchmarkColumnGraphScalarU8QuantizedRebuildStorage1926|BenchmarkColumnGraphRabitQQuantizedRebuildStorage2450|BenchmarkColumnGraphBRQQuantizedRebuildStorage2481)$' \
  -benchmem -benchtime=100x -count=3
```

`BenchmarkColumnGraphScalarU8QuantizedScorePlanes1926` emits exact and scalar_u8
per-query rows; `BenchmarkVectorIndexSearcherColumnGraphScalarU8QuantizedSearchWithBuffer2414`
emits explicit lower-level buffered legacy scalar_u8 rows;
`BenchmarkVectorIndexSearcherColumnGraphScalarU8QuantizedAlphaSearchWithBuffer2414`
emits explicit lower-level buffered per-granule-alpha scalar_u8 rows;
`BenchmarkVectorIndexSearcherColumnGraphRabitQQuantizedSearchWithBuffer2451`
emits explicit lower-level buffered RaBitQ rows;
`BenchmarkVectorIndexSearcherColumnGraphBRQQuantizedSearchWithBuffer2481`
emits prototype lower-level buffered BRQ rows;
`BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphScalarU8Quantized2415`
emits collection-level buffered legacy scalar_u8 rows;
`BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphScalarU8QuantizedAlpha2415`
emits collection-level buffered per-granule-alpha scalar_u8 rows;
`BenchmarkCollectionSearchVectorIndexWithBufferColumnGraphRabitQQuantized2452`
emits collection-level buffered RaBitQ rows; and rebuild/storage rows are emitted
by `BenchmarkColumnGraphScalarU8QuantizedRebuildStorage1926`,
`BenchmarkColumnGraphRabitQQuantizedRebuildStorage2450`, and
`BenchmarkColumnGraphBRQQuantizedRebuildStorage2481`.

The buffered benchmark families include `route=quantized_only/c=1`,
`route=quantized_only/c=8`, `route=quantized_rerank/candidates=32/c=1`, and
`route=quantized_rerank/candidates=32/c=8`. Rows report `ns/op`, `ops/sec`,
`B/op`, `allocs/op`, `recall_at_k_pct` versus exact-mode topK on the same
fixture, `search_route_quantized_only/search`,
`search_route_quantized_rerank/search`, `quantized_scorer_active/search`,
`quantized_asset_unavailable/search`, `candidates/search`,
`quantized_rerank_candidates/search`,
`quantized_rerank_exact_score_calls/search`, `quantized_code_B/search`,
`vector_B/search`, `norm_B/search`, `quantized_score_codec_scalar_u8_alpha/search`,
logical code bytes/vector, and actual `quantized_asset_B/vector`. The rebuild
rows report build throughput, allocation cost, total graph/vector-index-state
storage, quantized asset bytes, quantized asset bytes/vector, and for
per-granule-alpha scalar_u8 definitions the alpha metadata asset bytes,
alpha min/mean/max, and code-boundary rate separately from dense u8 code bytes.

Representative #2454/#2482/#2487 evidence on Apple M3 / darwin arm64 / Go
`go1.26.0` is recorded in `rabitq-closeout-2454.md`,
`rabitq-performance-lane-closeout-2482.md`, and
`vector-search-closeout-2483.md`. Those runs show `0 B/op`, `0 allocs/op`, 100%
fixture recall, fail-closed/route counters, no exact vector/norm reads for
`quantized_only`, exact shortlist reads for `quantized_rerank`, and much smaller
RaBitQ code bytes (`16` logical B/vector on 128 dims) than scalar_u8 (`128`
logical B/vector). They also show that the current pure-Go RaBitQ weighted
scorer is slower than scalar_u8 on the checked fixture; this evidence does
**not** claim a current speedup or universal replacement.

Representative #2507 BRQ prototype evidence is in
`/tmp/2481_runtime_bench_20260606_165236` and summarized in
`vector-search-closeout-2483.md`. It shows lower-level BRQ `quantized_only` and
`quantized_rerank` rows with `0 B/op`, `0 allocs/op`, expected BRQ counters,
16 logical code B/vector, and about 74.47 quantized asset B/vector in its rebuild
shape. This is prototype evidence, not a promotion or crossover claim.

The #2845 per-granule-alpha scalar_u8 gate recorded a latest-main count=10 10k x 768
matrix in `scalar-u8-alpha-default-gate-2845.md`. Alpha improved the production
gate collection recall from 81.25% to 100% on that fixture and kept hot rows at
`0 B/op`, `0 allocs/op`, but collection buffered runtime regressed on several
rows at the time. That historical no-promote conclusion has since been superseded
by the default promotion: omitted `scalar_u8_calibration` on newly declared
`scalar_u8` indexes now defaults to `per_granule_alpha` (`max_abs`), while
`{"mode":"legacy"}` is the explicit legacy path (and persisted metadata or
historical JSONL imports that omit `scalar_u8_calibration` retain legacy v1
identity).

## Acceleration and future work boundaries

RaBitQ go-highway acceleration did not land for this stack. The #2453
investigation found that go-highway's fast bit-product kernel is not compatible
with TreeDB's exact weighted RaBitQ cosine scorer and durable LSB-first packed
asset contract without semantic changes or a more complex bit-plane/residual
scorer. The #2477 query-byte-table scorer is the promoted semantics-preserving
`rabitq_1bit` v1 performance update and is summarized in
[`rabitq-performance-lane-closeout-2482.md`](rabitq-performance-lane-closeout-2482.md);
it does not change storage, bit order, score formula, codec/asset identity, or fail-closed behavior. Do not report an accelerated RaBitQ row unless a future
issue lands one with parity tests, same-fixture benchmarks, and profiles.

Future quantization work should be separate from this scalar/RaBitQ/BRQ closeout.
BRQ keeps an explicit query `uint4` score label and must not be folded into
RaBitQ evidence.

- [`brq-1bit-v1.md`](brq-1bit-v1.md) is the selected #2480 codec contract and
  #2507 lower-level prototype for bit-product `brq_1bit` v1. Promotion beyond
  prototype status still needs future scale-sensitive same-host/crossover
  evidence, especially #2494.
- PQ/OPQ/residual-PQ codecs, multi-bit BRQ variants, and other packed popcount
  scorers still need their own codec specs, tests, recall sweeps, and benchmark
  gates.
- Batch scorer kernels, SIMD/popcount integration, graph control-flow changes,
  block-planner/windowing changes, and traversal scheduling changes are not part
  of #1926/#2454 acceptance. They must not be smuggled into quantized docs or
  used to reinterpret the current evidence.
- Incremental quantized maintenance and stable-format migrations remain future
  pre-alpha work; current benchmark directories should be rebuilt across branch
  changes.
