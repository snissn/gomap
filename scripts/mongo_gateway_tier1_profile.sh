#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
OUT_DIR="${OUT_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/gomap_mongo_tier1_profile_XXXXXX")}"
TIER1_PHASES="${TIER1_PHASES:-baseline}"
TIER1_OPS="${TIER1_OPS:-500}"
DOCS="${DOCS:-2000}"
BENCH_COUNT="${BENCH_COUNT:-3}"
BENCH_TIME="${BENCH_TIME:-200ms}"
COMPARE_MONGO="${COMPARE_MONGO:-false}"
MONGO_URI="${MONGO_URI:-mongodb://127.0.0.1:27017}"
CLIENT_MODE="${CLIENT_MODE:-mongo}"
DOCUMENT_FORMAT="${DOCUMENT_FORMAT:-bson}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --client-mode)
      CLIENT_MODE="$2"
      shift 2
      ;;
    --document-format)
      DOCUMENT_FORMAT="$2"
      shift 2
      ;;
    --tier1-phases)
      TIER1_PHASES="$2"
      shift 2
      ;;
    --tier1-ops)
      TIER1_OPS="$2"
      shift 2
      ;;
    --docs)
      DOCS="$2"
      shift 2
      ;;
    --compare-mongo)
      COMPARE_MONGO="true"
      shift
      ;;
    *)
      echo "unknown option: $1" >&2
      exit 1
      ;;
  esac
done

mkdir -p "$OUT_DIR"
echo "Mongo Gateway Tier 1 profile output: $OUT_DIR"

echo "==> 1. Microbenchmarks + CPU/allocs pprof (TreeDB/mongo_gateway)"
(
  cd "$ROOT"
  GOWORK=off go test -run=^$ \
    -bench=BenchmarkMongoGatewayTier1 \
    -benchmem \
    -count="$BENCH_COUNT" \
    -benchtime="$BENCH_TIME" \
    -cpuprofile="$OUT_DIR/tier1_micro_cpu.pprof" \
    -memprofile="$OUT_DIR/tier1_micro_mem.pprof" \
    ./TreeDB/mongo_gateway | tee "$OUT_DIR/tier1_micro_bench.txt"
)

go tool pprof -top -nodecount=15 "$OUT_DIR/tier1_micro_cpu.pprof" > "$OUT_DIR/tier1_micro_cpu_top.txt" || true
go tool pprof -top -alloc_space -nodecount=15 "$OUT_DIR/tier1_micro_mem.pprof" > "$OUT_DIR/tier1_micro_alloc_space_top.txt" || true
go tool pprof -top -alloc_objects -nodecount=15 "$OUT_DIR/tier1_micro_mem.pprof" > "$OUT_DIR/tier1_micro_alloc_objects_top.txt" || true

echo "==> 1b. Native-wire Tier 1 microbenchmarks (TreeDB/nativewire)"
(
  cd "$ROOT"
  GOWORK=off go test -run=^$ \
    -bench='BenchmarkNativeRetryWriteCacheReplayZeroAllocs|BenchmarkTreeDBNativeTier1HotPaths' \
    -benchmem \
    -count="$BENCH_COUNT" \
    -benchtime="$BENCH_TIME" \
    ./TreeDB/nativewire | tee "$OUT_DIR/tier1_native_micro_bench.txt"
)

echo "==> 2. Driver-level Tier 1 benchmark + per-phase pprof (TreeDB mode=$CLIENT_MODE format=$DOCUMENT_FORMAT)"
(
  cd "$ROOT"
  GOWORK=off go run ./cmd/mongo_gateway_bench \
    -target treedb \
    -client-mode "$CLIENT_MODE" \
    -treedb-document-format "$DOCUMENT_FORMAT" \
    -documents "$DOCS" \
    -range-index \
    -batch-size 100 \
    -reads 200 \
    -range-reads 0 \
    -updates 200 \
    -deletes 0 \
    -secondary-indexes 2 \
    -tier1-phases "$TIER1_PHASES" \
    -tier1-ops "$TIER1_OPS" \
    -profile-dir "$OUT_DIR/treedb_profile" \
    -format json > "$OUT_DIR/treedb_bench.json"
)

if [[ "$COMPARE_MONGO" == "true" ]]; then
  echo "==> 3. Driver-level Tier 1 benchmark (MongoDB @ $MONGO_URI)"
  (
    cd "$ROOT"
    GOWORK=off go run ./cmd/mongo_gateway_bench \
      -target mongo \
      -mongo-uri "$MONGO_URI" \
      -drop-before-run \
      -documents "$DOCS" \
      -range-index \
      -batch-size 100 \
      -reads 200 \
      -range-reads 0 \
      -updates 200 \
      -deletes 0 \
      -secondary-indexes 2 \
      -tier1-phases "$TIER1_PHASES" \
      -tier1-ops "$TIER1_OPS" \
      -format json > "$OUT_DIR/mongo_bench.json"
  )
fi

echo "==> Done. Artifacts in $OUT_DIR"
ls -la "$OUT_DIR"
