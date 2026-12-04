#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
cd "$ROOT"

TMP_BASE="${TMPDIR:-/tmp}"
TMP_BASE="${TMP_BASE%/}"
RUN_ROOT="${RUN_ROOT:-}"
TIER="${TIER:-pr}"
DURABILITY_TIER="${DURABILITY_TIER:-}"
DURABILITY_NOTE="${DURABILITY_NOTE:-}"
COLLECTION_TREEDB_PROFILE="${COLLECTION_TREEDB_PROFILE:-}"
SQLITE_JOURNAL_MODE="${SQLITE_JOURNAL_MODE:-}"
SQLITE_SYNCHRONOUS="${SQLITE_SYNCHRONOUS:-}"
INDEXES_LIST="${INDEXES_LIST:-0 1 2}"
MONGO_LOAD_INDEXES_LIST="${MONGO_LOAD_INDEXES_LIST-4 8 16 32}"
MONGO_LOAD_SCALING_INDEXES_LIST="${MONGO_LOAD_SCALING_INDEXES_LIST:-}"
PERSIST_HTML="${PERSIST_HTML:-}"
RAW_KEYS="${RAW_KEYS:-}"
COLLECTION_DOCS="${COLLECTION_DOCS:-}"
MONGO_DOCS="${MONGO_DOCS:-}"
COLLECTION_BATCH_SIZE="${COLLECTION_BATCH_SIZE:-16000}"
COLLECTION_COUNT="${COLLECTION_COUNT:-}"
COLLECTION_FAST_DOCS="${COLLECTION_FAST_DOCS:-}"
COLLECTION_FAST_TIMEOUT="${COLLECTION_FAST_TIMEOUT:-180s}"
SKIP_COLLECTION_FAST="${SKIP_COLLECTION_FAST:-false}"
COLLECTION_PROFILES="${COLLECTION_PROFILES:-true}"
COLLECTION_PROFILE_BENCHTIME="${COLLECTION_PROFILE_BENCHTIME:-}"
COLLECTION_PROFILE_COUNT="${COLLECTION_PROFILE_COUNT:-1}"
MONGO_PROFILE_TREEDB="${MONGO_PROFILE_TREEDB:-false}"
MONGO_BATCH_SIZE="${MONGO_BATCH_SIZE:-2500}"
INSERT_PRODUCERS="${INSERT_PRODUCERS:-8}"
MONGO_LOAD_SCALING_DOCS="${MONGO_LOAD_SCALING_DOCS:-}"
MONGO_LOAD_SCALING_BATCH_SIZE="${MONGO_LOAD_SCALING_BATCH_SIZE:-1000}"
MONGO_LOAD_SCALING_MAX_INDEX_ENTRIES="${MONGO_LOAD_SCALING_MAX_INDEX_ENTRIES:-}"
MONGO_SCALING_DOCS="${MONGO_SCALING_DOCS:-}"
MONGO_LOAD_PRODUCERS="${MONGO_LOAD_PRODUCERS:-}"
MONGO_PHASE_MAX_DURATION="${MONGO_PHASE_MAX_DURATION:-}"
MONGO_PHASE_MIN_OPS="${MONGO_PHASE_MIN_OPS:-}"
MONGO_PHASE_HARD_MAX_DURATION="${MONGO_PHASE_HARD_MAX_DURATION:-}"
MONGO_CELL_TIMEOUT="${MONGO_CELL_TIMEOUT:-}"
MONGO_LOAD_SCALING_CELL_TIMEOUT="${MONGO_LOAD_SCALING_CELL_TIMEOUT:-}"
MONGO_SCALING_CELL_TIMEOUT="${MONGO_SCALING_CELL_TIMEOUT:-}"
MONGO_MODE="${MONGO_MODE:-docker}"
MONGO_URI="${MONGO_URI:-mongodb://127.0.0.1:27017}"
MONGO_IMAGE="${MONGO_IMAGE:-mongo:latest}"
MONGO_COMPACT="${MONGO_COMPACT:-}"
MONGO_WRITE_CONCERN="${MONGO_WRITE_CONCERN:-}"
MONGO_MAX_POOL_SIZE="${MONGO_MAX_POOL_SIZE:-128}"
MONGO_MAX_CONNECTING="${MONGO_MAX_CONNECTING:-32}"
MONGO_READERS="${MONGO_READERS:-1,2,4,8,16,32}"
MONGO_WRITERS="${MONGO_WRITERS:-}"
MONGO_PING_SWEEP="${MONGO_PING_SWEEP:-1,2,4,8,16,32,64}"
MONGO_TREEDB_PROFILE="${MONGO_TREEDB_PROFILE:-}"
MONGO_TREEDB_OPEN_MODE="${MONGO_TREEDB_OPEN_MODE:-legacy}"
MONGO_TREEDB_MEMTABLE_MODE="${MONGO_TREEDB_MEMTABLE_MODE:-}"
MONGO_TREEDB_SPECS="${MONGO_TREEDB_SPECS:-bson:driver-command-raw,template-v1:native-wire-tcp,bson:native-wire-tcp,json:native-wire-tcp}"
MONGO_TIER1_PHASES="${MONGO_TIER1_PHASES:-all}"
MONGO_TIER1_OPS="${MONGO_TIER1_OPS:-}"
MONGO_TIER2_PHASES="${MONGO_TIER2_PHASES:-all}"
MONGO_TIER2_OPS="${MONGO_TIER2_OPS:-}"
CLEAN_CELL_DATA_AFTER_MEASURE="${CLEAN_CELL_DATA_AFTER_MEASURE:-true}"
TIMEOUT="${TIMEOUT:-120m}"
TITLE="${TITLE:-TreeDB Benchmark Run Report}"
SKIP_RAW="${SKIP_RAW:-false}"
SKIP_COLLECTIONS="${SKIP_COLLECTIONS:-false}"
SKIP_MONGO="${SKIP_MONGO:-false}"
SKIP_LOAD_MODES="${SKIP_LOAD_MODES:-false}"
SKIP_LOAD_SCALING="${SKIP_LOAD_SCALING:-false}"
SKIP_SCALING="${SKIP_SCALING:-false}"
ORIGINAL_ARGS=("$@")
FAILURES=0

usage() {
  cat <<'EOF'
Usage: scripts/treedb_benchmark_run_report.sh [options]

Runs the full TreeDB Benchmark Run Report bundle and renders deep_report.html.
The output layout intentionally matches cmd/benchmark_run_report:

  <run-root>/raw_engine_full_matrix/
  <run-root>/collections_sqlite_canonical_1m/
  <run-root>/mongo_gateway_full_sweep_1m_expanded/
  <run-root>/mongo_client_mode_load_matrix_1m/
  <run-root>/mongo_gateway_load_scaling_1m/
  <run-root>/mongo_gateway_reader_writer_scaling_1m/
  <run-root>/deep_report.html

Options:
  --out DIR              Output run root. Default: /tmp/gomap_full_benchmark_report_<timestamp>.
  --run-root DIR         Alias for --out.
  --tier smoke|pr|large  Size preset. Default: pr.
  --durability-tier fast|relaxed|durable
                         Apples-to-apples durability preset across TreeDB, MongoDB, and SQLite
                         (sets defaults for collection/mongo TreeDB profiles, Mongo write concern,
                         and SQLite journal/sync; individually overridable).
  --collection-treedb-profile NAME
                         TreeDB profile for Collections vs SQLite: no_wal_fast, command_wal_relaxed,
                         command_wal_durable, or bench_unsafe. Default: command_wal_relaxed.
  --sqlite-journal-mode MODE
                         SQLite journal_mode for Collections vs SQLite: WAL, OFF, MEMORY, or DELETE.
                         Default: WAL.
  --sqlite-synchronous MODE
                         SQLite synchronous mode for Collections vs SQLite: OFF, NORMAL, FULL, or EXTRA.
                         Default: NORMAL.
  --indexes LIST         Space- or comma-separated secondary index counts. Default: "0 1 2".
  --mongo-load-indexes LIST
                         Extra load-only secondary index counts for Mongo full sweep. Default: "4 8 16 32".
  --raw-keys N           Override raw engine key count.
  --collection-docs N    Override collection/SQLite document count.
  --collection-count N   Number of timed collection benchmark samples (-count). Default: 3.
  --mongo-docs N         Override Mongo-compatible document count.
  --mongo-load-docs N    Override Mongo load-scaling document count. Default: --mongo-docs.
  --mongo-load-batch-size N
                         Override Mongo load-scaling InsertMany batch size. Default: 1000.
  --mongo-load-scaling-indexes LIST
                         Secondary index counts for Mongo InsertMany producer scaling.
                         Default: combined --indexes and --mongo-load-indexes (0 1 2 4 8 16 32).
  --mongo-load-producers LIST
                         Producer counts for Mongo load scaling. Default: "1,2,4,8,16,32".
  --mongo-mode MODE      Mongo mode for full/load comparison: docker or external. Default: docker.
  --mongo-uri URI        MongoDB URI for external/scaling runs. Default: mongodb://127.0.0.1:27017.
  --mongo-treedb-profile NAME
                         TreeDB profile for Mongo suites (default: script default; use command_wal_relaxed with standalone).
  --mongo-treedb-open-mode MODE
                         TreeDB open mode for Mongo suites: legacy or standalone (COW). Default: legacy.
  --mongo-treedb-memtable-mode MODE
                         Optional TreeDB memtable mode override for Mongo suites (for example: cow_btree).
  --mongo-image IMAGE    Docker image for --mongo-mode docker. Default: mongo:latest.
  --mongo-compact BOOL   Compact the MongoDB collection before final stats collection.
                         Set to true/false, 1/0, or yes/no.
                         Default: true for docker mode; false for external mode unless explicitly set.
  --mongo-write-concern MODE
                         MongoDB write concern for -target mongo: default, w1, w1_j (or journal), or majority_j.
  --timeout DURATION     Per-cell timeout for Mongo gateway commands. Default: 120m.
  --title TITLE          HTML report title.
  --skip-raw             Skip raw TreeDB engine profile matrix.
  --skip-collections     Skip TreeDB collections vs SQLite.
  --skip-collection-profiles
                          Skip pprof capture for TreeDB collections vs SQLite.
  --profile-mongo        Enable TreeDB pprof capture during Mongo full-sweep/load-mode runs
                         (off by default to avoid asymmetric SetBlockProfileRate(1) overhead).
  --skip-mongo-profiles  Disable TreeDB pprof capture during Mongo full-sweep/load-mode runs (default).
  --skip-mongo           Skip all Mongo-compatible sections.
  --skip-load-modes      Skip Mongo client-mode load matrix.
  --include-load-scaling Include Mongo InsertMany producer-scaling sweep.
                         Default: included.
  --skip-load-scaling    Skip Mongo InsertMany producer-scaling sweep.
  --skip-scaling         Skip Mongo reader/writer scaling.
  --help                 Show this help.

Environment overrides use the uppercase variable names in the script, including
RUN_ROOT, TIER, DURABILITY_TIER, COLLECTION_TREEDB_PROFILE, SQLITE_JOURNAL_MODE, SQLITE_SYNCHRONOUS,
INDEXES_LIST, RAW_KEYS, COLLECTION_DOCS,
COLLECTION_COUNT, COLLECTION_PROFILES, COLLECTION_PROFILE_BENCHTIME, COLLECTION_PROFILE_COUNT,
MONGO_PROFILE_TREEDB, MONGO_DOCS,
MONGO_LOAD_SCALING_DOCS, MONGO_LOAD_SCALING_BATCH_SIZE, MONGO_LOAD_SCALING_INDEXES_LIST, MONGO_LOAD_PRODUCERS,
MONGO_MODE, MONGO_URI, MONGO_IMAGE (default: mongo:latest), MONGO_COMPACT, MONGO_WRITE_CONCERN,
MONGO_TREEDB_PROFILE, MONGO_TREEDB_OPEN_MODE, MONGO_TREEDB_MEMTABLE_MODE, MONGO_READERS, MONGO_WRITERS, TIMEOUT, and TITLE.
EOF
}

require_value() {
  local opt=$1
  local value=${2-}
  if [[ -z "$value" || "$value" == --* ]]; then
    echo "missing value for $opt" >&2
    usage >&2
    exit 2
  fi
}

normalize_list() {
  printf '%s' "$1" | tr ',' ' '
}

bool_true() {
  case "$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')" in
    1|true|yes) return 0 ;;
    *) return 1 ;;
  esac
}

normalize_bool_text() {
  case "$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')" in
    1|true|yes) printf 'true' ;;
    0|false|no) printf 'false' ;;
    *) return 1 ;;
  esac
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out)
      require_value "$1" "${2-}"
      RUN_ROOT="$2"
      shift 2
      ;;
    --run-root)
      require_value "$1" "${2-}"
      RUN_ROOT="$2"
      shift 2
      ;;
    --tier)
      require_value "$1" "${2-}"
      TIER="$2"
      shift 2
      ;;
    --durability-tier)
      require_value "$1" "${2-}"
      DURABILITY_TIER="$2"
      shift 2
      ;;
    --collection-treedb-profile)
      require_value "$1" "${2-}"
      COLLECTION_TREEDB_PROFILE="$2"
      shift 2
      ;;
    --sqlite-journal-mode)
      require_value "$1" "${2-}"
      SQLITE_JOURNAL_MODE="$2"
      shift 2
      ;;
    --sqlite-synchronous)
      require_value "$1" "${2-}"
      SQLITE_SYNCHRONOUS="$2"
      shift 2
      ;;
    --indexes)
      require_value "$1" "${2-}"
      INDEXES_LIST="$2"
      shift 2
      ;;
    --mongo-load-indexes)
      if [[ $# -lt 2 ]]; then
        echo "missing value for $1" >&2
        usage >&2
        exit 2
      fi
      MONGO_LOAD_INDEXES_LIST="$2"
      shift 2
      ;;
    --persist-html)
      require_value "$1" "${2-}"
      PERSIST_HTML="$2"
      shift 2
      ;;
    --raw-keys)
      require_value "$1" "${2-}"
      RAW_KEYS="$2"
      shift 2
      ;;
    --collection-docs)
      require_value "$1" "${2-}"
      COLLECTION_DOCS="$2"
      shift 2
      ;;
    --collection-count)
      require_value "$1" "${2-}"
      COLLECTION_COUNT="$2"
      shift 2
      ;;
    --collection-fast-docs)
      require_value "$1" "${2-}"
      COLLECTION_FAST_DOCS="$2"
      shift 2
      ;;
    --skip-collection-fast)
      SKIP_COLLECTION_FAST=true
      shift
      ;;
    --mongo-docs)
      require_value "$1" "${2-}"
      MONGO_DOCS="$2"
      shift 2
      ;;
    --mongo-scaling-docs)
      require_value "$1" "${2-}"
      MONGO_SCALING_DOCS="$2"
      shift 2
      ;;
    --mongo-load-docs)
      require_value "$1" "${2-}"
      MONGO_LOAD_SCALING_DOCS="$2"
      shift 2
      ;;
    --mongo-load-scaling-max-index-entries)
      require_value "$1" "${2-}"
      MONGO_LOAD_SCALING_MAX_INDEX_ENTRIES="$2"
      shift 2
      ;;
    --mongo-phase-max-duration)
      require_value "$1" "${2-}"
      MONGO_PHASE_MAX_DURATION="$2"
      shift 2
      ;;
    --mongo-phase-min-ops)
      require_value "$1" "${2-}"
      MONGO_PHASE_MIN_OPS="$2"
      shift 2
      ;;
    --mongo-phase-hard-max-duration)
      require_value "$1" "${2-}"
      MONGO_PHASE_HARD_MAX_DURATION="$2"
      shift 2
      ;;
    --mongo-cell-timeout)
      require_value "$1" "${2-}"
      MONGO_CELL_TIMEOUT="$2"
      shift 2
      ;;
    --mongo-load-batch-size)
      require_value "$1" "${2-}"
      MONGO_LOAD_SCALING_BATCH_SIZE="$2"
      shift 2
      ;;
    --mongo-load-scaling-indexes)
      require_value "$1" "${2-}"
      MONGO_LOAD_SCALING_INDEXES_LIST="$2"
      shift 2
      ;;
    --mongo-load-producers)
      require_value "$1" "${2-}"
      MONGO_LOAD_PRODUCERS="$2"
      shift 2
      ;;
    --mongo-mode)
      require_value "$1" "${2-}"
      MONGO_MODE="$2"
      shift 2
      ;;
    --mongo-uri)
      require_value "$1" "${2-}"
      MONGO_URI="$2"
      shift 2
      ;;
    --mongo-treedb-profile)
      require_value "$1" "${2-}"
      MONGO_TREEDB_PROFILE="$2"
      shift 2
      ;;
    --mongo-treedb-open-mode)
      require_value "$1" "${2-}"
      MONGO_TREEDB_OPEN_MODE="$2"
      shift 2
      ;;
    --mongo-treedb-memtable-mode)
      require_value "$1" "${2-}"
      MONGO_TREEDB_MEMTABLE_MODE="$2"
      shift 2
      ;;
    --mongo-image)
      require_value "$1" "${2-}"
      MONGO_IMAGE="$2"
      shift 2
      ;;
    --mongo-compact=*)
      MONGO_COMPACT="${1#*=}"
      shift
      ;;
    --mongo-compact)
      require_value "$1" "${2-}"
      MONGO_COMPACT="$2"
      shift 2
      ;;
    --mongo-write-concern)
      require_value "$1" "${2-}"
      MONGO_WRITE_CONCERN="$2"
      shift 2
      ;;
    --timeout)
      require_value "$1" "${2-}"
      TIMEOUT="$2"
      shift 2
      ;;
    --title)
      require_value "$1" "${2-}"
      TITLE="$2"
      shift 2
      ;;
    --skip-raw)
      SKIP_RAW=true
      shift
      ;;
    --skip-collections)
      SKIP_COLLECTIONS=true
      shift
      ;;
    --skip-collection-profiles)
      COLLECTION_PROFILES=false
      shift
      ;;
    --profile-mongo)
      MONGO_PROFILE_TREEDB=true
      shift
      ;;
    --skip-mongo-profiles)
      MONGO_PROFILE_TREEDB=false
      shift
      ;;
    --skip-mongo)
      SKIP_MONGO=true
      shift
      ;;
    --skip-load-modes)
      SKIP_LOAD_MODES=true
      shift
      ;;
    --include-load-scaling)
      SKIP_LOAD_SCALING=false
      shift
      ;;
    --skip-load-scaling)
      SKIP_LOAD_SCALING=true
      shift
      ;;
    --skip-scaling)
      SKIP_SCALING=true
      shift
      ;;
    --mongo-ping-sweep)
      MONGO_PING_SWEEP="$2"
      shift 2
      ;;
    --help)
      usage
      exit 0
      ;;
    *)
      echo "unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ -n "$DURABILITY_TIER" ]]; then
  DURABILITY_TIER=$(printf '%s' "$DURABILITY_TIER" | tr '[:upper:]' '[:lower:]')
  case "$DURABILITY_TIER" in
    fast)
      COLLECTION_TREEDB_PROFILE="${COLLECTION_TREEDB_PROFILE:-no_wal_fast}"
      MONGO_TREEDB_PROFILE="${MONGO_TREEDB_PROFILE:-no_wal_fast}"
      MONGO_WRITE_CONCERN="${MONGO_WRITE_CONCERN:-w1}"
      SQLITE_JOURNAL_MODE="${SQLITE_JOURNAL_MODE:-WAL}"
      SQLITE_SYNCHRONOUS="${SQLITE_SYNCHRONOUS:-OFF}"
      if [[ -z "$DURABILITY_NOTE" ]]; then
        DURABILITY_NOTE="fast tier: TreeDB no_wal_fast, SQLite WAL+OFF; MongoDB 8+ removed --nojournal, so w:1 (j:false) is MongoDB 8+ fastest acknowledged write mode"
      fi
      ;;
    relaxed)
      COLLECTION_TREEDB_PROFILE="${COLLECTION_TREEDB_PROFILE:-command_wal_relaxed}"
      MONGO_TREEDB_PROFILE="${MONGO_TREEDB_PROFILE:-command_wal_relaxed}"
      MONGO_WRITE_CONCERN="${MONGO_WRITE_CONCERN:-w1}"
      SQLITE_JOURNAL_MODE="${SQLITE_JOURNAL_MODE:-WAL}"
      SQLITE_SYNCHRONOUS="${SQLITE_SYNCHRONOUS:-NORMAL}"
      DURABILITY_NOTE="${DURABILITY_NOTE:-relaxed tier: TreeDB command_wal_relaxed, MongoDB w:1 (j:false, default WiredTiger journaling), SQLite WAL+NORMAL}"
      ;;
    durable)
      COLLECTION_TREEDB_PROFILE="${COLLECTION_TREEDB_PROFILE:-command_wal_durable}"
      MONGO_TREEDB_PROFILE="${MONGO_TREEDB_PROFILE:-command_wal_durable}"
      MONGO_WRITE_CONCERN="${MONGO_WRITE_CONCERN:-w1_j}"
      SQLITE_JOURNAL_MODE="${SQLITE_JOURNAL_MODE:-WAL}"
      SQLITE_SYNCHRONOUS="${SQLITE_SYNCHRONOUS:-FULL}"
      if [[ "$TIER" == "pr" ]]; then
        MONGO_UPDATES="${MONGO_UPDATES:-1000}"
        MONGO_CONCURRENT_WRITES="${MONGO_CONCURRENT_WRITES:-2000}"
      elif [[ "$TIER" == "large" ]]; then
        MONGO_UPDATES="${MONGO_UPDATES:-1000}"
        MONGO_CONCURRENT_WRITES="${MONGO_CONCURRENT_WRITES:-4000}"
      fi
      MONGO_WRITERS="${MONGO_WRITERS:-1,2,4,8,16}"
      MONGO_LOAD_PRODUCERS="${MONGO_LOAD_PRODUCERS:-1,2,4,8,16}"
      DURABILITY_NOTE="${DURABILITY_NOTE:-durable tier: TreeDB command_wal_durable, MongoDB w:1+j:true (fsync WiredTiger journal before every write ack), SQLite WAL+FULL}"
      ;;
    *)
      echo "invalid --durability-tier $DURABILITY_TIER (want fast, relaxed, or durable)" >&2
      exit 2
      ;;
  esac
fi

case "$TIER" in
  smoke)
    RAW_KEYS="${RAW_KEYS:-50000}"
    COLLECTION_DOCS="${COLLECTION_DOCS:-10000}"
    MONGO_DOCS="${MONGO_DOCS:-10000}"
    MONGO_READS="${MONGO_READS:-5000}"
    MONGO_RANGE_READS="${MONGO_RANGE_READS:-1000}"
    MONGO_UPDATES="${MONGO_UPDATES:-1000}"
    MONGO_CONCURRENT_READS="${MONGO_CONCURRENT_READS:-8000}"
    MONGO_CONCURRENT_WRITES="${MONGO_CONCURRENT_WRITES:-4000}"
    ;;
  pr)
    RAW_KEYS="${RAW_KEYS:-200000}"
    COLLECTION_DOCS="${COLLECTION_DOCS:-100000}"
    MONGO_DOCS="${MONGO_DOCS:-100000}"
    MONGO_READS="${MONGO_READS:-50000}"
    MONGO_RANGE_READS="${MONGO_RANGE_READS:-5000}"
    MONGO_UPDATES="${MONGO_UPDATES:-5000}"
    MONGO_CONCURRENT_READS="${MONGO_CONCURRENT_READS:-80000}"
    MONGO_CONCURRENT_WRITES="${MONGO_CONCURRENT_WRITES:-80000}"
    ;;
  large)
    RAW_KEYS="${RAW_KEYS:-800000}"
    COLLECTION_DOCS="${COLLECTION_DOCS:-1000000}"
    COLLECTION_COUNT="${COLLECTION_COUNT:-1}"
    MONGO_DOCS="${MONGO_DOCS:-1000000}"
    MONGO_READS="${MONGO_READS:-100000}"
    MONGO_RANGE_READS="${MONGO_RANGE_READS:-10000}"
    MONGO_UPDATES="${MONGO_UPDATES:-10000}"
    MONGO_CONCURRENT_READS="${MONGO_CONCURRENT_READS:-100000}"
    MONGO_CONCURRENT_WRITES="${MONGO_CONCURRENT_WRITES:-100000}"
    MONGO_PHASE_MAX_DURATION="${MONGO_PHASE_MAX_DURATION:-3s}"
    MONGO_PHASE_MIN_OPS="${MONGO_PHASE_MIN_OPS:-1000}"
    MONGO_PHASE_HARD_MAX_DURATION="${MONGO_PHASE_HARD_MAX_DURATION:-15s}"
    MONGO_CELL_TIMEOUT="${MONGO_CELL_TIMEOUT:-300s}"
    MONGO_LOAD_SCALING_CELL_TIMEOUT="${MONGO_LOAD_SCALING_CELL_TIMEOUT:-180s}"
    MONGO_SCALING_CELL_TIMEOUT="${MONGO_SCALING_CELL_TIMEOUT:-180s}"
    MONGO_LOAD_SCALING_DOCS="${MONGO_LOAD_SCALING_DOCS:-250000}"
    MONGO_LOAD_SCALING_MAX_INDEX_ENTRIES="${MONGO_LOAD_SCALING_MAX_INDEX_ENTRIES:-3500000}"
    MONGO_SCALING_DOCS="${MONGO_SCALING_DOCS:-250000}"
    if ! bool_true "$SKIP_COLLECTION_FAST" && [[ -z "$COLLECTION_FAST_DOCS" ]]; then
      if [[ "$DURABILITY_TIER" == "durable" ]]; then
        COLLECTION_FAST_DOCS=5000000
      else
        COLLECTION_FAST_DOCS=10000000
      fi
    fi
    ;;
  *)
    echo "invalid --tier $TIER (want smoke, pr, or large)" >&2
    exit 2
    ;;
esac

COLLECTION_COUNT="${COLLECTION_COUNT:-3}"
MONGO_SCALING_DOCS="${MONGO_SCALING_DOCS:-$MONGO_DOCS}"

MONGO_LOAD_PRODUCERS="${MONGO_LOAD_PRODUCERS:-1,2,4,8,16,32}"
MONGO_WRITERS="${MONGO_WRITERS:-1,2,4,8,16,32}"

raw_load_scaling_indexes=""
if [[ -n "$MONGO_LOAD_SCALING_INDEXES_LIST" ]]; then
  raw_load_scaling_indexes=$(normalize_list "$MONGO_LOAD_SCALING_INDEXES_LIST")
else
  raw_load_scaling_indexes=$(normalize_list "$INDEXES_LIST $MONGO_LOAD_INDEXES_LIST")
fi
MONGO_LOAD_SCALING_INDEXES_RESOLVED=""
if [[ -n "${raw_load_scaling_indexes// }" ]]; then
  read -r -a _load_scaling_tokens <<< "$raw_load_scaling_indexes"
  for _idx in "${_load_scaling_tokens[@]}"; do
    if ! [[ "$_idx" =~ ^[0-9]+$ ]]; then
      echo "invalid --mongo-load-scaling-indexes value $_idx (want non-negative integers)" >&2
      exit 2
    fi
    _idx=$((10#$_idx))
    case " $MONGO_LOAD_SCALING_INDEXES_RESOLVED " in
      *" $_idx "*) ;;
      *) MONGO_LOAD_SCALING_INDEXES_RESOLVED="${MONGO_LOAD_SCALING_INDEXES_RESOLVED:+$MONGO_LOAD_SCALING_INDEXES_RESOLVED }$_idx" ;;
    esac
  done
fi
if ! bool_true "$SKIP_MONGO" && ! bool_true "$SKIP_LOAD_SCALING" && [[ -z "$MONGO_LOAD_SCALING_INDEXES_RESOLVED" ]]; then
  echo "empty --mongo-load-scaling-indexes list" >&2
  exit 2
fi

if ! [[ "$COLLECTION_COUNT" =~ ^[0-9]+$ ]] || (( 10#$COLLECTION_COUNT < 1 )); then
  echo "invalid --collection-count $COLLECTION_COUNT (want positive integer)" >&2
  exit 2
fi
COLLECTION_COUNT=$((10#$COLLECTION_COUNT))
if bool_true "$MONGO_PROFILE_TREEDB"; then
  MONGO_PROFILE_TREEDB=true
else
  case "$(printf '%s' "$MONGO_PROFILE_TREEDB" | tr '[:upper:]' '[:lower:]')" in
    false|0|no|off|"") MONGO_PROFILE_TREEDB=false ;;
    *)
      echo "invalid MONGO_PROFILE_TREEDB=$MONGO_PROFILE_TREEDB (want true or false)" >&2
      exit 2
      ;;
  esac
fi

COLLECTION_TREEDB_PROFILE="${COLLECTION_TREEDB_PROFILE:-command_wal_relaxed}"
SQLITE_JOURNAL_MODE=$(printf '%s' "${SQLITE_JOURNAL_MODE:-WAL}" | tr '[:lower:]' '[:upper:]')
SQLITE_SYNCHRONOUS=$(printf '%s' "${SQLITE_SYNCHRONOUS:-NORMAL}" | tr '[:lower:]' '[:upper:]')

case "$COLLECTION_TREEDB_PROFILE" in
  no_wal_fast|command_wal_relaxed|command_wal_durable|bench_unsafe) ;;
  *)
    echo "invalid --collection-treedb-profile $COLLECTION_TREEDB_PROFILE (want no_wal_fast, command_wal_relaxed, command_wal_durable, or bench_unsafe)" >&2
    exit 2
    ;;
esac
case "$SQLITE_JOURNAL_MODE" in
  WAL|OFF|MEMORY|DELETE) ;;
  *)
    echo "invalid --sqlite-journal-mode $SQLITE_JOURNAL_MODE (want WAL, OFF, MEMORY, or DELETE)" >&2
    exit 2
    ;;
esac
case "$SQLITE_SYNCHRONOUS" in
  OFF|NORMAL|FULL|EXTRA) ;;
  *)
    echo "invalid --sqlite-synchronous $SQLITE_SYNCHRONOUS (want OFF, NORMAL, FULL, or EXTRA)" >&2
    exit 2
    ;;
esac
if [[ -n "$MONGO_WRITE_CONCERN" ]]; then
  case "$(printf '%s' "$MONGO_WRITE_CONCERN" | tr '[:upper:]' '[:lower:]')" in
    default|w1|w1_j|journal|majority_j) ;;
    *)
      echo "invalid --mongo-write-concern $MONGO_WRITE_CONCERN (want default, w1, w1_j, journal, or majority_j)" >&2
      exit 2
      ;;
  esac
fi
MONGO_LOAD_SCALING_DOCS="${MONGO_LOAD_SCALING_DOCS:-$MONGO_DOCS}"
raw_skip_mongo=$SKIP_MONGO
SKIP_MONGO=$(normalize_bool_text "$SKIP_MONGO") || {
  echo "invalid SKIP_MONGO=$raw_skip_mongo (want true/false, 1/0, or yes/no)" >&2
  exit 2
}
if ! bool_true "$SKIP_MONGO"; then
  case "$MONGO_MODE" in
    docker|external) ;;
    *)
      echo "invalid --mongo-mode $MONGO_MODE (want docker or external)" >&2
      exit 2
      ;;
  esac
  if [[ -z "$MONGO_COMPACT" ]]; then
    if [[ "$MONGO_MODE" == "external" ]]; then
      MONGO_COMPACT=false
    else
      MONGO_COMPACT=true
    fi
  else
    raw_mongo_compact=$MONGO_COMPACT
    MONGO_COMPACT=$(normalize_bool_text "$MONGO_COMPACT") || {
      echo "invalid MONGO_COMPACT=$raw_mongo_compact (want true/false, 1/0, or yes/no)" >&2
      exit 2
    }
  fi
  if [[ "$MONGO_MODE" == "docker" ]] && ! command -v docker >/dev/null 2>&1; then
    echo "MONGO_MODE=docker requires docker; use --mongo-mode external --mongo-uri URI" >&2
    exit 2
  fi
fi

INDEXES_LIST=$(normalize_list "$INDEXES_LIST")
MONGO_LOAD_PRODUCERS=$(normalize_list "$MONGO_LOAD_PRODUCERS")
MONGO_READERS=$(normalize_list "$MONGO_READERS")
MONGO_WRITERS=$(normalize_list "$MONGO_WRITERS")

if [[ -z "$RUN_ROOT" ]]; then
  RUN_ROOT="$TMP_BASE/gomap_full_benchmark_report_$(date +%Y%m%d_%H%M%S)"
fi
RUN_ROOT=$(mkdir -p "$(dirname "$RUN_ROOT")" && cd "$(dirname "$RUN_ROOT")" && pwd -P)/$(basename "$RUN_ROOT")
LOG_DIR="$RUN_ROOT/logs"
mkdir -p "$LOG_DIR"

run_logged() {
  local name=$1
  shift
  local start
  start=$(date +%s)
  echo
  echo "==> $name"
  printf 'command:' | tee -a "$RUN_ROOT/commands.log"
  printf ' %q' "$@" | tee -a "$RUN_ROOT/commands.log"
  printf '\n' | tee -a "$RUN_ROOT/commands.log"
  set +e
  "$@" 2>&1 | tee "$LOG_DIR/${name}.log"
  local status=${PIPESTATUS[0]}
  set -e
  local end
  end=$(date +%s)
  printf 'exit_status: %s duration_sec: %s\n' "$status" "$((end - start))" | tee -a "$RUN_ROOT/commands.log"
  if [[ "$status" -ne 0 ]]; then
    FAILURES=$((FAILURES + 1))
    echo "warning: $name failed with exit status $status; continuing so the final report can render" | tee -a "$RUN_ROOT/commands.log" >&2
  fi
  return 0
}

write_metadata() {
  {
    echo "HEAD=$(git rev-parse HEAD)"
    if git rev-parse --verify origin/main >/dev/null 2>&1; then
      echo "origin/main=$(git rev-parse origin/main)"
    fi
    echo "branch=$(git branch --show-current || true)"
  } > "$RUN_ROOT/HEAD.txt"
  {
    echo "# Full TreeDB Benchmark Report Run"
    echo
    echo "- generated_at: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "- worktree: $ROOT"
    echo "- run_root: $RUN_ROOT"
    echo "- tier: $TIER"
    echo "- durability_tier: ${DURABILITY_TIER:-default}"
    echo "- collection_treedb_profile: $COLLECTION_TREEDB_PROFILE"
    echo "- sqlite_journal_mode: $SQLITE_JOURNAL_MODE"
    echo "- sqlite_synchronous: $SQLITE_SYNCHRONOUS"
    echo "- indexes: $INDEXES_LIST"
    echo "- raw_keys: $RAW_KEYS"
    echo "- collection_docs: $COLLECTION_DOCS"
    echo "- collection_count: $COLLECTION_COUNT"
    echo "- collection_profiles: $COLLECTION_PROFILES"
    echo "- collection_profile_benchtime: ${COLLECTION_PROFILE_BENCHTIME:-${COLLECTION_BENCHTIME:-${COLLECTION_DOCS}x}}"
    echo "- collection_profile_count: $COLLECTION_PROFILE_COUNT"
    echo "- mongo_profile_treedb: $MONGO_PROFILE_TREEDB"
    echo "- mongo_docs: $MONGO_DOCS"
    echo "- mongo_load_scaling_docs: $MONGO_LOAD_SCALING_DOCS"
    echo "- mongo_load_scaling_batch_size: $MONGO_LOAD_SCALING_BATCH_SIZE"
    echo "- mongo_load_scaling_indexes: $MONGO_LOAD_SCALING_INDEXES_RESOLVED"
    echo "- mongo_load_producers: $MONGO_LOAD_PRODUCERS"
    echo "- mongo_mode: $MONGO_MODE"
    echo "- mongo_image: $MONGO_IMAGE"
    local mongo_server_version=""
    if ! bool_true "$SKIP_MONGO" && [[ "$MONGO_MODE" == "docker" ]] && command -v docker >/dev/null 2>&1; then
      mongo_server_version=$(docker run --rm --entrypoint mongod "$MONGO_IMAGE" --version 2>/dev/null | awk 'NR==1 && $1=="db" && $2=="version" {print $3}' || true)
    fi
    if [[ -n "$mongo_server_version" ]]; then
      echo "- mongo_server_version: $mongo_server_version"
    fi
    echo "- mongo_compact: $MONGO_COMPACT"
    echo "- mongo_write_concern: ${MONGO_WRITE_CONCERN:-default}"
    echo "- mongo_uri: $MONGO_URI"
    echo "- mongo_treedb_open_mode: $MONGO_TREEDB_OPEN_MODE"
    echo "- mongo_treedb_profile: ${MONGO_TREEDB_PROFILE:-default}"
    echo "- mongo_treedb_memtable_mode: ${MONGO_TREEDB_MEMTABLE_MODE:-auto}"
    if [[ -n "$DURABILITY_NOTE" ]]; then
      echo "- durability_note: $DURABILITY_NOTE"
    fi
    echo "- timeout: $TIMEOUT"
    echo "- mongo_readers: $MONGO_READERS"
    echo "- mongo_writers: $MONGO_WRITERS"
    echo "- mongo_ping_sweep: ${MONGO_PING_SWEEP:-none}"
    echo "- mongo_max_pool_size: $MONGO_MAX_POOL_SIZE"
    echo "- mongo_max_connecting: $MONGO_MAX_CONNECTING"
    echo "- skip_raw: $SKIP_RAW"
    echo "- skip_collections: $SKIP_COLLECTIONS"
    echo "- skip_mongo: $SKIP_MONGO"
    echo "- skip_load_modes: $SKIP_LOAD_MODES"
    echo "- skip_load_scaling: $SKIP_LOAD_SCALING"
    echo "- skip_scaling: $SKIP_SCALING"
    echo "- go: $(go version)"
    echo "- uname: $(uname -a)"
    echo
    echo "## Exact Invocation"
    echo
    printf '```sh\n'
    printf '%q' "scripts/treedb_benchmark_run_report.sh"
    [[ ${#ORIGINAL_ARGS[@]} -gt 0 ]] && printf ' %q' "${ORIGINAL_ARGS[@]}"
    printf '\n```\n'
    echo
    echo "## One Command"
    echo
    printf '```sh\n'
    printf 'scripts/treedb_benchmark_run_report.sh'
    printf ' --out %q' "$RUN_ROOT"
    printf ' --tier %q' "$TIER"
    if [[ -n "$DURABILITY_TIER" ]]; then
      printf ' --durability-tier %q' "$DURABILITY_TIER"
    fi
    printf ' --collection-treedb-profile %q' "$COLLECTION_TREEDB_PROFILE"
    printf ' --collection-count %q' "$COLLECTION_COUNT"
    printf ' --sqlite-journal-mode %q' "$SQLITE_JOURNAL_MODE"
    printf ' --sqlite-synchronous %q' "$SQLITE_SYNCHRONOUS"
    if [[ "$MONGO_PROFILE_TREEDB" == "true" ]]; then
      printf ' --profile-mongo'
    else
      printf ' --skip-mongo-profiles'
    fi
    if [[ -n "$MONGO_TREEDB_PROFILE" ]]; then
      printf ' --mongo-treedb-profile %q' "$MONGO_TREEDB_PROFILE"
    fi
    if [[ -n "$MONGO_WRITE_CONCERN" ]]; then
      printf ' --mongo-write-concern %q' "$MONGO_WRITE_CONCERN"
    fi
    printf ' --indexes %q' "$INDEXES_LIST"
    if [[ -n "$MONGO_LOAD_SCALING_INDEXES_RESOLVED" ]]; then
      printf ' --mongo-load-scaling-indexes %q' "$MONGO_LOAD_SCALING_INDEXES_RESOLVED"
    fi
    printf ' --mongo-mode %q' "$MONGO_MODE"
    printf ' --mongo-image %q' "$MONGO_IMAGE"
    printf ' --mongo-compact %q' "$MONGO_COMPACT"
    printf ' --mongo-uri %q' "$MONGO_URI"
    printf '\n```\n'
  } > "$RUN_ROOT/RUNBOOK.md"
}

run_raw_engine() {
  bool_true "$SKIP_RAW" && return 0
  run_logged build_raw_tools make unified-bench benchprof
  local root="$RUN_ROOT/raw_engine_full_matrix"
  mkdir -p "$root"
  # unified-bench uses cross-adapter benchmark presets here, not the public
  # TreeDB server profile vocabulary. #2148 owns command-WAL/bench migration for
  # this raw-engine report matrix.
  for profile in wal_on_fast fast; do
    for checkpoint_mode in checkpoint_between_tests no_checkpoint_between_tests; do
      local out="$root/${profile}_${checkpoint_mode}"
      local log_name="raw_${profile}_${checkpoint_mode}"
      local args=(
        ./bin/unified-bench
        -dbs treedb
        -keys "$RAW_KEYS"
        -profile "$profile"
        -path-label native-fastpath
        -profile-dir "$out"
        -progress=false
      )
      if [[ "$checkpoint_mode" == "checkpoint_between_tests" ]]; then
        args+=(-checkpoint-between-tests)
      fi
      run_logged "$log_name" "${args[@]}"
      if [[ -f "$LOG_DIR/${log_name}.log" && -d "$out" ]]; then
        cp "$LOG_DIR/${log_name}.log" "$out/unified-bench.log"
      fi
      run_logged "benchprof_${profile}_${checkpoint_mode}" ./bin/benchprof -profiles-dir "$out"
    done
  done
}

run_collections() {
  bool_true "$SKIP_COLLECTIONS" && return 0
  run_logged build_collection_tools make collection-canonical-bench-bin collection-load-fixture treemap-bin
  local root="$RUN_ROOT/collections_sqlite_canonical_1m"
  mkdir -p "$root"
  for indexes in $INDEXES_LIST; do
    local profile_args=()
    if bool_true "$COLLECTION_PROFILES"; then
      profile_args=(
        -profile-timed-matrix
        -profile-benchtime "${COLLECTION_PROFILE_BENCHTIME:-${COLLECTION_BENCHTIME:-${COLLECTION_DOCS}x}}"
        -profile-count "$COLLECTION_PROFILE_COUNT"
      )
    fi
    run_logged "collections_indexes_${indexes}" env USE_BUILT_BIN=1 ./scripts/bench_collections_canonical.sh \
      -out-dir "$root/indexes_${indexes}" \
      -docs "$COLLECTION_DOCS" \
      -batch-size "$COLLECTION_BATCH_SIZE" \
      -indexes "$indexes" \
      -profile "$COLLECTION_TREEDB_PROFILE" \
      -sqlite-journal-mode "$SQLITE_JOURNAL_MODE" \
      -sqlite-synchronous "$SQLITE_SYNCHRONOUS" \
      -formats template-v1,bson,json \
      -benchtime "${COLLECTION_BENCHTIME:-${COLLECTION_DOCS}x}" \
      -count "$COLLECTION_COUNT" \
      ${profile_args[@]+"${profile_args[@]}"}
  done
}

run_collection_fast_10m() {
  bool_true "$SKIP_COLLECTIONS" && return 0
  bool_true "$SKIP_COLLECTION_FAST" && return 0
  [[ -z "$COLLECTION_FAST_DOCS" || "$COLLECTION_FAST_DOCS" == "0" ]] && return 0
  local root="$RUN_ROOT/collections_fast_10m"
  mkdir -p "$root"
  local timeout_prefix=()
  if [[ -n "$COLLECTION_FAST_TIMEOUT" && "$COLLECTION_FAST_TIMEOUT" != "0" ]] && command -v timeout >/dev/null 2>&1; then
    timeout_prefix=(timeout --kill-after=15s "$COLLECTION_FAST_TIMEOUT")
  fi
  run_logged "collections_fast_10m" env USE_BUILT_BIN=1 \
    ${timeout_prefix[@]+"${timeout_prefix[@]}"} \
    ./scripts/bench_collections_canonical.sh \
      -out-dir "$root/indexes_0" \
      -docs "$COLLECTION_FAST_DOCS" \
      -batch-size 16000 \
      -indexes 0 \
      -profile "$COLLECTION_TREEDB_PROFILE" \
      -formats template-v1,bson,json \
      -benchtime "${COLLECTION_FAST_DOCS}x" \
      -count 1 \
      -skip-sqlite \
      -skip-offline-rewrite \
      -skip-full-leafgen \
      -allow-incomplete
}

mongo_treedb_env_args() {
  MONGO_TREEDB_ENV_ARGS=(
    TREEDB_OPEN_MODE="$MONGO_TREEDB_OPEN_MODE"
    TREEDB_MEMTABLE_MODE="$MONGO_TREEDB_MEMTABLE_MODE"
    CLEAN_CELL_DATA_AFTER_MEASURE="$CLEAN_CELL_DATA_AFTER_MEASURE"
  )
  if [[ -n "$MONGO_TREEDB_PROFILE" ]]; then
    MONGO_TREEDB_ENV_ARGS+=(TREEDB_PROFILE="$MONGO_TREEDB_PROFILE")
  fi
  if [[ -n "$MONGO_WRITE_CONCERN" ]]; then
    MONGO_TREEDB_ENV_ARGS+=(MONGO_WRITE_CONCERN="$MONGO_WRITE_CONCERN")
  fi
  if [[ -n "$MONGO_PHASE_MAX_DURATION" ]]; then
    MONGO_TREEDB_ENV_ARGS+=(PHASE_MAX_DURATION="$MONGO_PHASE_MAX_DURATION")
  fi
  if [[ -n "$MONGO_PHASE_MIN_OPS" ]]; then
    MONGO_TREEDB_ENV_ARGS+=(PHASE_MIN_OPS="$MONGO_PHASE_MIN_OPS")
  fi
  if [[ -n "$MONGO_PHASE_HARD_MAX_DURATION" ]]; then
    MONGO_TREEDB_ENV_ARGS+=(PHASE_HARD_MAX_DURATION="$MONGO_PHASE_HARD_MAX_DURATION")
  fi
  if [[ -n "$MONGO_CELL_TIMEOUT" ]]; then
    MONGO_TREEDB_ENV_ARGS+=(CELL_TIMEOUT="$MONGO_CELL_TIMEOUT")
  fi
}

run_mongo_full_sweep() {
  bool_true "$SKIP_MONGO" && return 0
  local root="$RUN_ROOT/mongo_gateway_full_sweep_1m_expanded"
  local load_only_indexes
  load_only_indexes=$(normalize_list "$MONGO_LOAD_INDEXES_LIST")
  local max_idx=0
  for idx in $INDEXES_LIST $load_only_indexes; do
    if [[ "$idx" =~ ^[0-9]+$ ]] && (( idx > max_idx )); then
      max_idx=$idx
    fi
  done
  local extra_fields=0
  if (( max_idx > 3 )); then
    extra_fields=$max_idx
  fi
  mongo_treedb_env_args
  run_logged mongo_full_sweep env \
    "${MONGO_TREEDB_ENV_ARGS[@]}" \
    TREEDB_DOCUMENT_FORMATS=bson \
    TREEDB_CLIENT_MODES=driver-command-raw \
    TREEDB_SPECS="$MONGO_TREEDB_SPECS" \
    TIER1_PHASES="$MONGO_TIER1_PHASES" \
    TIER1_OPS="$MONGO_TIER1_OPS" \
    TIER2_PHASES="$MONGO_TIER2_PHASES" \
    TIER2_OPS="$MONGO_TIER2_OPS" \
    MONGO_CLIENT_MODES=driver-command-raw \
    BATCH_SIZE="$MONGO_BATCH_SIZE" \
    INSERT_PRODUCERS="$INSERT_PRODUCERS" \
    MONGO_MAX_POOL_SIZE="$MONGO_MAX_POOL_SIZE" \
    MONGO_MAX_CONNECTING="$MONGO_MAX_CONNECTING" \
    PREBUILD_DOCUMENTS=true \
    PROFILE_TREEDB="$MONGO_PROFILE_TREEDB" \
    ./scripts/mongo_gateway_compare.sh \
      --out "$root" \
      --docs "$MONGO_DOCS" \
      --indexes "$INDEXES_LIST" \
      --load-only-indexes "$load_only_indexes" \
      --doc-extra-index-fields "$extra_fields" \
      --reads "$MONGO_READS" \
      --range-reads "$MONGO_RANGE_READS" \
      --updates "$MONGO_UPDATES" \
      --range-index \
      --concurrent-read-kinds "id,email,range" \
      --concurrent-reader-sweep "$MONGO_READERS" \
      --concurrent-reads "$MONGO_CONCURRENT_READS" \
      --concurrent-writer-sweep "$MONGO_WRITERS" \
      --concurrent-writes "$MONGO_CONCURRENT_WRITES" \
      ${MONGO_PING_SWEEP:+--ping-sweep "$MONGO_PING_SWEEP"} \
      --mongo-mode "$MONGO_MODE" \
      --mongo-image "$MONGO_IMAGE" \
      --mongo-compact "$MONGO_COMPACT" \
      --mongo-uri "$MONGO_URI" \
      --timeout "$TIMEOUT" \
      --title "Mongo API Full Sweep"
}

run_mongo_load_modes() {
  bool_true "$SKIP_MONGO" && return 0
  bool_true "$SKIP_LOAD_MODES" && return 0
  local root="$RUN_ROOT/mongo_client_mode_load_matrix_1m"
  mongo_treedb_env_args
  run_logged mongo_load_modes env \
    "${MONGO_TREEDB_ENV_ARGS[@]}" \
    TREEDB_DOCUMENT_FORMATS=bson \
    TREEDB_CLIENT_MODES="driver driver-command driver-command-raw raw-wire-tcp raw-wire" \
    TREEDB_SPECS="bson:driver,bson:driver-command,bson:driver-command-raw,bson:raw-wire-tcp,bson:raw-wire,template-v1:native-wire-tcp,bson:native-wire-tcp,json:native-wire-tcp,template-v1:native-wire-inproc,bson:native-wire-inproc,json:native-wire-inproc" \
    MONGO_CLIENT_MODES="driver driver-command driver-command-raw driver-unack" \
    BATCH_SIZE="$MONGO_BATCH_SIZE" \
    INSERT_PRODUCERS="$INSERT_PRODUCERS" \
    MONGO_MAX_POOL_SIZE="$MONGO_MAX_POOL_SIZE" \
    MONGO_MAX_CONNECTING="$MONGO_MAX_CONNECTING" \
    PREBUILD_DOCUMENTS=true \
    READS=0 \
    RANGE_READS=0 \
    UPDATES=0 \
    DELETES=0 \
    CONCURRENT_READ_KINDS=id \
    CONCURRENT_READERS=0 \
    CONCURRENT_READER_SWEEP= \
    CONCURRENT_READS=0 \
    CONCURRENT_RANGE_READERS=0 \
    CONCURRENT_RANGE_READER_SWEEP= \
    CONCURRENT_RANGE_READS=0 \
    CONCURRENT_WRITERS=0 \
    CONCURRENT_WRITER_SWEEP= \
    CONCURRENT_WRITES=0 \
    PING_SWEEP= \
    PROFILE_TREEDB="$MONGO_PROFILE_TREEDB" \
    ./scripts/mongo_gateway_compare.sh \
      --out "$root" \
      --docs "$MONGO_DOCS" \
      --indexes "$INDEXES_LIST" \
      --mongo-mode "$MONGO_MODE" \
      --mongo-image "$MONGO_IMAGE" \
      --mongo-compact "$MONGO_COMPACT" \
      --mongo-uri "$MONGO_URI" \
      --timeout "$TIMEOUT" \
      --title "Mongo API Client-Mode Load Matrix"
}

run_mongo_load_scaling() {
  bool_true "$SKIP_MONGO" && return 0
  bool_true "$SKIP_LOAD_SCALING" && return 0
  local root="$RUN_ROOT/mongo_gateway_load_scaling_1m"
  local scaling_indexes="$MONGO_LOAD_SCALING_INDEXES_RESOLVED"
  local max_idx=0
  local idx
  for idx in $scaling_indexes; do
    if (( 10#$idx > max_idx )); then
      max_idx=$((10#$idx))
    fi
  done
  local extra_fields=0
  if (( max_idx > 3 )); then
    extra_fields=$max_idx
  fi
  mongo_treedb_env_args
  run_logged mongo_load_scaling env \
    "${MONGO_TREEDB_ENV_ARGS[@]}" \
    TREEDB_SPECS="$MONGO_TREEDB_SPECS" \
    MONGO_MAX_POOL_SIZE="$MONGO_MAX_POOL_SIZE" \
    MONGO_MAX_CONNECTING="$MONGO_MAX_CONNECTING" \
    ${MONGO_LOAD_SCALING_MAX_INDEX_ENTRIES:+MAX_INDEX_ENTRIES="$MONGO_LOAD_SCALING_MAX_INDEX_ENTRIES"} \
    ${MONGO_LOAD_SCALING_CELL_TIMEOUT:+CELL_TIMEOUT="$MONGO_LOAD_SCALING_CELL_TIMEOUT"} \
    ./scripts/mongo_gateway_load_scaling_bench.sh \
      --out "$root" \
      --docs "$MONGO_LOAD_SCALING_DOCS" \
      --indexes "$scaling_indexes" \
      --doc-extra-index-fields "$extra_fields" \
      --batch-size "$MONGO_LOAD_SCALING_BATCH_SIZE" \
      --producers "$MONGO_LOAD_PRODUCERS" \
      --mongo-mode "$MONGO_MODE" \
      --mongo-image "$MONGO_IMAGE" \
      --mongo-compact "$MONGO_COMPACT" \
      --mongo-uri "$MONGO_URI" \
      --timeout "$TIMEOUT" \
      --title "Mongo API InsertMany Producer Scaling"
}

run_mongo_scaling() {
  bool_true "$SKIP_MONGO" && return 0
  bool_true "$SKIP_SCALING" && return 0
  local root="$RUN_ROOT/mongo_gateway_reader_writer_scaling_1m"
  mkdir -p "$root"
  mongo_treedb_env_args
  for indexes in $INDEXES_LIST; do
    run_logged "mongo_scaling_indexes_${indexes}" env \
      "${MONGO_TREEDB_ENV_ARGS[@]}" \
      TREEDB_SPECS="$MONGO_TREEDB_SPECS" \
      MONGO_MAX_POOL_SIZE="$MONGO_MAX_POOL_SIZE" \
      MONGO_MAX_CONNECTING="$MONGO_MAX_CONNECTING" \
      ${MONGO_SCALING_CELL_TIMEOUT:+CELL_TIMEOUT="$MONGO_SCALING_CELL_TIMEOUT"} \
      ./scripts/mongo_gateway_scaling_bench.sh \
      --out "$root/indexes_${indexes}" \
      --docs "$MONGO_SCALING_DOCS" \
      --indexes "$indexes" \
      --batch-size "$MONGO_BATCH_SIZE" \
      --insert-producers "$INSERT_PRODUCERS" \
      --writers "$MONGO_WRITERS" \
      --readers "$MONGO_READERS" \
      --concurrent-writes "$MONGO_CONCURRENT_WRITES" \
      --concurrent-reads "$MONGO_CONCURRENT_READS" \
      --include-mongo \
      --mongo-mode "$MONGO_MODE" \
      --mongo-image "$MONGO_IMAGE" \
      --mongo-compact "$MONGO_COMPACT" \
      --mongo-uri "$MONGO_URI" \
      --timeout "$TIMEOUT" \
      --title "Mongo API Reader/Writer Scaling, ${indexes} indexes"
  done
}

render_report() {
  run_logged render_deep_report go run ./cmd/benchmark_run_report \
    -run-root "$RUN_ROOT" \
    -out "$RUN_ROOT/deep_report.html" \
    -title "$TITLE"
  if [[ -n "$PERSIST_HTML" && -f "$RUN_ROOT/deep_report.html" ]]; then
    mkdir -p "$(dirname "$PERSIST_HTML")"
    if [[ ! "$RUN_ROOT/deep_report.html" -ef "$PERSIST_HTML" ]]; then
      cp "$RUN_ROOT/deep_report.html" "$PERSIST_HTML"
    fi
    echo "persisted benchmark report: $PERSIST_HTML"
  fi
}

mkdir -p "$RUN_ROOT"
write_metadata
run_raw_engine
run_collections
run_collection_fast_10m
run_mongo_full_sweep
run_mongo_load_modes
run_mongo_load_scaling
run_mongo_scaling
render_report

echo
echo "full benchmark report: $RUN_ROOT/deep_report.html"
if [[ "$FAILURES" -ne 0 ]]; then
  echo "completed with $FAILURES failed command(s); inspect $RUN_ROOT/commands.log and $LOG_DIR" >&2
  exit 1
fi
