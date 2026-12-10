# Typed-Column Stats Framework (#1840)

Status: internal pre-alpha format. New binaries may require rebuilding old test
DBs when typed-column image formats change, but readers treat absent stats as a
safe decode fallback.

## Envelope

Typed-column stats use a generic envelope and type-specific payloads.

The envelope binds:

- stats section/envelope version;
- immutable typed-column part id and column name;
- physical typedcolumn type, encoding, compression, row count, and block count;
- row-count contracts: total rows, null rows, default rows, visible rows, and
  value rows are distinct fields;
- advertised logical operations, for example `aggregate.sum` and `stats.sum`;
- advertised selection shapes, currently `full_block` and optionally `all_rows`;
- payload kind, payload length, and payload CRC32/IEEE checksum.

A prepared reader may consume stats only after normal asset integrity policy and
writer layout certification have accepted the typed-column part. Present but
invalid stats are corruption/staleness and fail closed. Missing stats are not
corruption; optimized paths fall back to decoding.

## Int64 payload v1 and v2

The integer stats payload kind is `int64_count_sum_min_max_v1` for non-null
integer columns whose physical typedcolumn carrier is an int64-compatible
integer type (`int64`, `int32`, `int16`, `int8`, `uint32`, `uint16`, `uint8`).
Collection adapter columns whose physical carrier is `int64` but whose logical
value type is not integer (for example float raw-bit carriers and the hidden
primary-id carrier) disable this payload at build time and still require
semantic/layout gates at read time.

Both payload version `1` (`Int64StatsPayloadVersion`) and payload version `2`
(`Int64StatsPayloadVersionV2`) share the same prefix, recording part-level and
block-level:

- row/value counts;
- null/default/visible counts (zero/null-free for the current value payload);
- checked signed `int64` sum plus a `sum_valid` bit;
- min/max copied from the validated block granule metadata.

Payload version `2` appends exact signed 128-bit sum fields immediately after
the block entries so wide 64-bit integer columns (for example ClickBench
`UserID`) whose per-block or per-part sum overflows `int64` can still be
answered from part metadata without decoding column payloads:

- part-level: `has_sum128` (`u8` bool), `sum128_lo` (`u64` LE), `sum128_hi` (`i64` LE);
- per-block (in block index order): `has_sum128` (`u8` bool), `sum128_lo` (`u64` LE), `sum128_hi` (`i64` LE).

Readers accept both version `1` and version `2` payloads (and fail closed on any
other payload version). When `has_sum128` is present in version `2`,
`ValidateInt64ColumnStats` verifies that the signed 128-bit sum of all blocks
matches the part-level `(sum128_lo, sum128_hi)` and fails closed on mismatch.

Prepared int64 count/sum/avg scans (`Int64ColumnStats.CanAnswer` /
`Int64BlockStats.CanAnswer`) preserve strict `int64` overflow semantics: they
require `sum_valid` and fall back to the checked reducer when `int64` overflows.
Metadata-direct unfiltered global aggregates
(`Collection.QueryColumnMetadataAggregates`, e.g. `SUM`/`AVG`) accept either
`sum_valid` (v1/v2) or `has_sum128` (v2), accumulating across parts with exact
arbitrary-precision `big.Int` / `big.Rat` arithmetic and failing closed to full
columnar scan only when neither `sum_valid` nor `has_sum128` is available.

## Future payload rules

The envelope is type-neutral; payload semantics are not.

- Bool payloads should expose true/false/null counts, not broad scalar range.
- String/dictionary payloads may expose dictionary-id stats only under stable
  dictionary identity. Lexical range stats require dictionary-order and collation
  proof.
- Float payloads require native float layout and explicit NaN, signed-zero,
  infinity, precision, and sum/min/max rules. Raw int64 bit patterns must not use
  int64 numeric stats and must not advertise `aggregate.sum`, `aggregate.avg`,
  `aggregate.min`, `aggregate.max`, `stats.min_max`, or `stats.sum`. A future
  float payload must state whether NaNs are propagated, ignored, bucketed, or
  rejected; how `+0`/`-0` affect min/max; how infinities participate in ranges
  and aggregates; and what accumulator/result precision and rounding policy is
  used.
- Vector and adjacency payloads must be vector/graph-specific metadata or index
  sketches and must reject scalar aggregate assumptions.

Future payloads must declare their supported operations and selection shapes in
the envelope and must be admitted through the semantic/layout capability gates.
