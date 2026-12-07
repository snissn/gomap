#!/usr/bin/env bash
# Non-blocking PG17 pg_regress scorecard for treedb-pgwire (issue #6743, tracker #6742).
# Runs every test in PG17 parallel_schedule serially via psql and reports a Markdown scorecard.
# Exits non-zero ONLY on server panics or server start failure, never on diff mismatches.
set -uo pipefail

PG_TAG="${PG_TAG:-REL_17_12}"
PSQL_IMAGE="${PSQL_IMAGE:-postgres:17}"
TEST_TIMEOUT="${TEST_TIMEOUT:-60}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/pg17-scorecard.XXXXXX")"
SERVER_PID=""
SERVER_LOG="$WORK/server.log"
SERVER_OUT="$WORK/server.out"
SERVER_PANICS=0

cleanup() {
  if [[ -n "$SERVER_PID" ]]; then kill "$SERVER_PID" 2>/dev/null; wait "$SERVER_PID" 2>/dev/null; fi
  rm -rf "$WORK"
}
trap cleanup EXIT

echo "building treedb-pgwire..." >&2
(cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$WORK/treedb-pgwire" ./cmd/treedb-pgwire) \
  || { echo "build failed" >&2; exit 1; }

PORT=""
start_server() {
  : >"$SERVER_OUT"
  "$WORK/treedb-pgwire" -dir "$WORK/data" -network tcp -addr "127.0.0.1:${PORT:-0}" \
    -durability relaxed -default-engine row >"$SERVER_OUT" 2>>"$SERVER_LOG" &
  SERVER_PID=$!
  local i
  for i in $(seq 1 100); do
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then return 1; fi
    PORT="$(grep -Eo '127\.0\.0\.1:[0-9]+' "$SERVER_OUT" | head -1 | cut -d: -f2)"
    [[ -n "$PORT" ]] && return 0
    sleep 0.2
  done
  return 1
}
if ! start_server; then
  echo "treedb-pgwire failed to start" >&2; cat "$SERVER_LOG" >&2; exit 1
fi
echo "server on port $PORT" >&2

echo "downloading PostgreSQL $PG_TAG regress files..." >&2
curl -fsSL "https://codeload.github.com/postgres/postgres/tar.gz/refs/tags/$PG_TAG" -o "$WORK/pg.tgz" \
  || { echo "download failed" >&2; exit 1; }
tar -xzf "$WORK/pg.tgz" -C "$WORK" --strip-components=4 --wildcards '*/src/test/regress/*' 2>/dev/null \
  || tar -xzf "$WORK/pg.tgz" -C "$WORK" --strip-components=4 '*/src/test/regress/*' \
  || { echo "extract failed" >&2; exit 1; }
REG="$WORK"
[[ -f "$REG/parallel_schedule" ]] || { echo "parallel_schedule missing" >&2; exit 1; }

run_psql() { # args: sqlfile outfile
  local dsn="host=127.0.0.1 port=$PORT dbname=treedb user=postgres sslmode=disable"
  local vars=(-v "abs_srcdir=$REG" -v "abs_builddir=$REG" -v "libdir=$REG" -v "dlsuffix=.so" -v "regresslib=$REG/regress.so")
  if command -v psql >/dev/null 2>&1; then
    timeout "$TEST_TIMEOUT" psql -X -a -q "${vars[@]}" "$dsn" -f "$1" >"$2" 2>&1 </dev/null
  else
    timeout "$TEST_TIMEOUT" docker run --rm --network host -v "$REG:$REG" "$PSQL_IMAGE" \
      psql -X -a -q "${vars[@]}" "$dsn" -f "$1" >"$2" 2>&1 </dev/null
  fi
}

mkdir -p "$WORK/results"
TOTAL=0 PASSED=0 RESULT_SETS=0 ERROR_LINES=0 MISSING=0
while read -r t; do
  TOTAL=$((TOTAL+1))
  src="$REG/sql/$t.sql"
  if [[ ! -f "$src" ]]; then MISSING=$((MISSING+1)); continue; fi
  out="$WORK/results/$t.out"
  run_psql "$src" "$out" || true
  if [[ -f "$REG/expected/$t.out" ]] && diff -q "$REG/expected/$t.out" "$out" >/dev/null 2>&1; then
    PASSED=$((PASSED+1))
  fi
  RESULT_SETS=$((RESULT_SETS + $(grep -Ec '^\([0-9]+ rows?\)$' "$out")))
  ERROR_LINES=$((ERROR_LINES + $(grep -Ec 'ERROR:' "$out")))
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "server died during $t; restarting" >&2
    SERVER_PANICS=$((SERVER_PANICS+1))
    start_server || { echo "server restart failed" >&2; break; }
  fi
done < <(sed -n 's/^test: *//p' "$REG/parallel_schedule" | tr -s ' ' '\n' | grep -v '^$')

LOG_PANICS=$(grep -Eic '(^|[^a-z])panic(:|ked| recovered)|fatal error:' "$SERVER_LOG" 2>/dev/null || true)
[[ "$LOG_PANICS" -gt "$SERVER_PANICS" ]] && SERVER_PANICS="$LOG_PANICS"

report() {
  echo "## PG17 pg_regress scorecard ($PG_TAG)"
  echo
  echo "| Metric | Count |"
  echo "| --- | ---: |"
  echo "| Tests in schedule | $TOTAL |"
  echo "| Missing SQL files | $MISSING |"
  echo "| Full passes (exact expected match) | $PASSED |"
  echo "| SELECT result sets | $RESULT_SETS |"
  echo "| ERROR lines | $ERROR_LINES |"
  echo "| Server panics | $SERVER_PANICS |"
  echo
  echo "### Top 20 error patterns"
  echo
  echo '```'
  cat "$WORK"/results/*.out 2>/dev/null | grep -E 'ERROR:' \
    | sed -E 's/^.*ERROR:[[:space:]]*//; s/"[^"]*"/"X"/g; s/[0-9]+/N/g' \
    | sort | uniq -c | sort -rn | head -20
  echo '```'
}
SCORE="$(report)"
echo "$SCORE"
[[ -n "${GITHUB_STEP_SUMMARY:-}" ]] && echo "$SCORE" >>"$GITHUB_STEP_SUMMARY"

[[ "$SERVER_PANICS" -gt 0 ]] && exit 1
exit 0
