# treedb-schema-advisor

Generic TreeDB schema organizer, synthetic load tester, and index advisor built on `github.com/snissn/gomap/TreeDB/schemaadvisor`.

## Capabilities

1. **Schema Organization (`inspect`, `validate`, `diff`, `apply`):**
   - Inspect any live TreeDB collection database (`--db <dir>`) to list collections, document formats (`json`/`bson`), document counts, declared secondary/text/vector indexes, and sampled field cardinality/selectivity.
   - Validate declarative JSON schema specs (`validate`) against TreeDB engine rules (e.g. BSON compound index requirements, `multi_key` array fields, duplicate keys).
   - Diff and idempotently reconcile (`diff`, `apply`) a live TreeDB database against a declarative schema spec using online `CreateIndex` backfill (and optional `--drop-extra` cleanup).
2. **Workload-Driven Index Advisor (`advise`):**
   - Analyzes weighted query shapes (`eq`, `range`/`gte`/`lte`, `text`/`contains`, `sort_field`, `limit`) against field cardinalities and TreeDB's exact index capabilities (`FindByIndexValue`, index intersection, ascending `FindDocumentsByIndexRange`, BSON ESR `FindByCompoundIndexRange`, and `TextIndexVersionV2`).
   - Flags full collection scans, recommends missing single/multi-key/compound/text indexes, identifies unused indexes, and writes an actionable `--out-schema` JSON.
3. **TreeDB Load Tester & A/B Verification (`loadtest`, `advise --verify`):**
   - Seeds a temporary TreeDB database with realistic deterministic data (Zipf skew, monotonic timestamps, arrays, text) and benchmarks p50/p95/p99 latency, QPS, docs scanned vs. returned, insert throughput, and disk footprint before and after index recommendations.

## Examples

```sh
# Inspect an existing TreeDB directory and emit a starter schema
treedb-schema-advisor inspect --db /path/to/db --out-schema schema.json

# Validate & reconcile a declarative schema (online CreateIndex backfill)
treedb-schema-advisor validate --schema schema.json
treedb-schema-advisor diff --db /path/to/db --schema schema.json
treedb-schema-advisor apply --db /path/to/db --schema schema.json

# Analyze a workload, emit recommended schema, and verify speedup via A/B load test
treedb-schema-advisor advise --schema schema.json --workload workload.json --verify --scale 10000 --out-schema recommended.json

# Compare full-scan baseline vs indexed schema directly
treedb-schema-advisor loadtest --schema schema.json --compare recommended.json --workload workload.json --baseline-full-scan --scale 10000
```
