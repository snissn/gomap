#!/usr/bin/env bash
# Non-blocking PG17 pg_regress scorecard for treedb-pgwire (issue #6743, tracker #6742).
# Runs every test in PG17 parallel_schedule serially via psql and reports a Markdown scorecard,
# machine-readable scorecard.json, and optional Delta vs Previous Run summary (issue #6891).
# Exits non-zero ONLY on server panics or server start failure, never on diff mismatches.
set -uo pipefail

PG_TAG="${PG_TAG:-REL_17_12}"
PSQL_IMAGE="${PSQL_IMAGE:-postgres:17}"
TEST_TIMEOUT="${TEST_TIMEOUT:-60}"
SCORECARD_JSON_OUT="${SCORECARD_JSON_OUT:-scorecard.json}"
PREVIOUS_SCORECARD_JSON="${PREVIOUS_SCORECARD_JSON:-}"
PG_DURABILITY="${PG_DURABILITY:-command-wal-durable}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

write_scorecard_json() { # args: out_path error_counts_file [raw_errors_file]
  local out_path="$1"
  local error_counts_file="${2:-}"
  local raw_errors_file="${3:-}"
  [[ -z "$out_path" ]] && return 0
  if ! command -v python3 >/dev/null 2>&1; then
    echo "warning: python3 not found; skipping scorecard JSON emission" >&2
    return 0
  fi
  local out_dir
  out_dir="$(dirname "$out_path")"
  mkdir -p "$out_dir" || return 0
  local commit_sha="${GITHUB_SHA:-$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || true)}"
  local run_id="${GITHUB_RUN_ID:-}"
  python3 - "$out_path" "$error_counts_file" "$raw_errors_file" \
    "$PG_TAG" "$commit_sha" "$run_id" \
    "$TOTAL" "$MISSING" "$PASSED" "$RESULT_SETS" "$ERROR_LINES" "$SERVER_PANICS" <<'PYEOF'
import datetime
import json
import re
import sys

(
    out_path,
    error_counts_file,
    raw_errors_file,
    pg_tag,
    commit_sha,
    run_id,
    total,
    missing,
    passed,
    result_sets,
    error_lines,
    server_panics,
) = sys.argv[1:13]

all_errors = []
error_counts = {}
if error_counts_file:
    try:
        with open(error_counts_file, "r", encoding="utf-8", errors="replace") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line:
                    continue
                parts = line.split(None, 1)
                if len(parts) != 2:
                    continue
                try:
                    count = int(parts[0])
                except ValueError:
                    continue
                pattern = parts[1]
                error_counts[pattern] = error_counts.get(pattern, 0) + count
    except OSError:
        pass

for pattern, count in sorted(error_counts.items(), key=lambda kv: (-kv[1], kv[0])):
    all_errors.append({"pattern": pattern, "count": count})

raw_functions = {}
raw_table_functions = {}
raw_casts = {}

re_err_prefix = re.compile(r"^.*ERROR:\s*")
re_table_func_quoted = re.compile(r'unsupported\s+table\s+function\s+"([^"]+)"', re.IGNORECASE)
re_table_func_bare = re.compile(r'unsupported\s+table\s+function\s+([^\s(:"]+)', re.IGNORECASE)
re_func_quoted = re.compile(r'unsupported(?:\s+(?:scalar|aggregate|window))?\s+function\s+"([^"]+)"', re.IGNORECASE)
re_func_call = re.compile(r'unsupported\s+(?:scalar|aggregate|window)\s+function\s+([^\s(:"]+)\s*\(', re.IGNORECASE)
re_func_missing = re.compile(r'\bfunction\s+([^\s(]+)\([^)]*\)\s+does not exist', re.IGNORECASE)
re_cast_unsupported = re.compile(r'unsupported\s+cast\s+(?:target\s+)?type\s+"([^"]+)"', re.IGNORECASE)
re_cast_cannot = re.compile(r'cannot\s+cast\s+type\s+(.+?)\s+to\s+([^\s;:,]+)', re.IGNORECASE)

if raw_errors_file:
    try:
        with open(raw_errors_file, "r", encoding="utf-8", errors="replace") as fh:
            for raw_line in fh:
                line = re_err_prefix.sub("", raw_line.strip())
                if not line:
                    continue
                m = re_table_func_quoted.search(line) or re_table_func_bare.search(line)
                if m:
                    name = m.group(1)
                    raw_table_functions[name] = raw_table_functions.get(name, 0) + 1
                    continue
                m = re_func_quoted.search(line) or re_func_call.search(line) or re_func_missing.search(line)
                if m:
                    name = m.group(1)
                    raw_functions[name] = raw_functions.get(name, 0) + 1
                m = re_cast_unsupported.search(line)
                if m:
                    name = m.group(1)
                    raw_casts[name] = raw_casts.get(name, 0) + 1
                else:
                    m = re_cast_cannot.search(line)
                    if m:
                        name = f"{m.group(1).strip()} -> {m.group(2).strip()}"
                        raw_casts[name] = raw_casts.get(name, 0) + 1
    except OSError:
        pass

def top_named(counts, limit=20):
    return [
        {"name": name, "count": count}
        for name, count in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]
    ]

payload = {
    "schema_version": 1,
    "pg_tag": pg_tag,
    "commit_sha": commit_sha,
    "run_id": run_id,
    "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "metrics": {
        "tests_in_schedule": int(total),
        "missing_sql_files": int(missing),
        "full_passes": int(passed),
        "select_result_sets": int(result_sets),
        "error_lines": int(error_lines),
        "server_panics": int(server_panics),
    },
    "top_errors": all_errors[:20],
    "error_counts": error_counts,
    "top_raw_functions": top_named(raw_functions),
    "top_raw_table_functions": top_named(raw_table_functions),
    "top_raw_casts": top_named(raw_casts),
}

with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2)
    fh.write("\n")
PYEOF
}

render_raw_diagnostics() { # args: scorecard_json
  local json_path="${1:-}"
  if [[ -z "$json_path" || ! -f "$json_path" ]]; then
    return 0
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    echo "warning: python3 not found; skipping raw diagnostics summary" >&2
    return 0
  fi
  python3 - "$json_path" <<'PYEOF' || true
import json
import sys

json_path = sys.argv[1]
try:
    with open(json_path, "r", encoding="utf-8") as fh:
        doc = json.load(fh)
    if not isinstance(doc, dict):
        sys.exit(0)
except Exception as exc:
    print(f"warning: failed to parse scorecard JSON for raw diagnostics: {exc}", file=sys.stderr)
    sys.exit(0)

def md_code_cell(text):
    clean = " ".join(str(text).splitlines()).replace("|", "\\|")
    if "`" in clean:
        return f"`` {clean} ``"
    return f"`{clean}`"

sections = [
    ("Top 20 raw unsupported functions", "Function", "top_raw_functions"),
    ("Top 20 raw unsupported table functions", "Table function", "top_raw_table_functions"),
    ("Top 20 raw unsupported casts", "Cast", "top_raw_casts"),
]

for heading, col_label, key in sections:
    items = doc.get(key)
    print()
    print(f"### {heading}")
    print()
    if not isinstance(items, list) or not items:
        print("_None._")
        continue
    print(f"| {col_label} | Count |")
    print("| --- | ---: |")
    for item in items[:20]:
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        count = item.get("count")
        if isinstance(name, str) and name and not isinstance(count, bool) and isinstance(count, int):
            print(f"| {md_code_cell(name)} | {count} |")
PYEOF
}

render_scorecard_diff() { # args: prev_json curr_json
  local prev_path="${1:-}"
  local curr_path="${2:-}"
  if [[ -z "$prev_path" || ! -f "$prev_path" ]]; then
    echo "### Delta vs Previous Run"
    echo
    echo "_No previous baseline \`scorecard.json\` artifact available._"
    return 0
  fi
  if [[ -z "$curr_path" || ! -f "$curr_path" ]]; then
    return 0
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    echo "warning: python3 not found; skipping scorecard delta summary" >&2
    return 0
  fi
  python3 - "$prev_path" "$curr_path" <<'PYEOF' || true
import json
import sys

prev_path, curr_path = sys.argv[1:3]

def load_json(path):
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError("scorecard root must be a JSON object")
    return data

try:
    prev = load_json(prev_path)
    curr = load_json(curr_path)
except Exception as exc:
    print(f"warning: failed to parse scorecard JSON for delta: {exc}", file=sys.stderr)
    print("### Delta vs Previous Run")
    print()
    print("_Previous baseline `scorecard.json` could not be parsed; skipping delta._")
    sys.exit(0)

def get_int(obj, key):
    if not isinstance(obj, dict):
        return None
    val = obj.get(key)
    if isinstance(val, bool) or not isinstance(val, int):
        return None
    return val

def fmt_delta(curr_val, prev_val):
    if curr_val is None or prev_val is None:
        return "n/a"
    diff = curr_val - prev_val
    if diff > 0:
        return f"+{diff}"
    return str(diff)

def md_code_cell(text):
    clean = " ".join(str(text).splitlines()).replace("|", "\\|")
    if "`" in clean:
        return f"`` {clean} ``"
    return f"`{clean}`"

prev_metrics = prev.get("metrics") if isinstance(prev.get("metrics"), dict) else {}
curr_metrics = curr.get("metrics") if isinstance(curr.get("metrics"), dict) else {}

print("### Delta vs Previous Run")
print()

baseline_parts = []
if prev.get("run_id"):
    baseline_parts.append(f"run `{prev['run_id']}`")
if prev.get("commit_sha"):
    baseline_parts.append(f"`{str(prev['commit_sha'])[:7]}`")
if prev.get("pg_tag"):
    baseline_parts.append(f"`{prev['pg_tag']}`")
if baseline_parts:
    print(f"Baseline: {', '.join(baseline_parts)}")
    print()

print("| Metric | Previous | Current | Delta |")
print("| --- | ---: | ---: | ---: |")
rows = [
    ("Full passes", "full_passes"),
    ("SELECT result sets", "select_result_sets"),
    ("ERROR lines", "error_lines"),
    ("Server panics", "server_panics"),
]
for label, key in rows:
    p_val = get_int(prev_metrics, key)
    c_val = get_int(curr_metrics, key)
    p_str = "n/a" if p_val is None else str(p_val)
    c_str = "n/a" if c_val is None else str(c_val)
    print(f"| {label} | {p_str} | {c_str} | {fmt_delta(c_val, p_val)} |")

def error_map(doc):
    counts = doc.get("error_counts")
    if isinstance(counts, dict):
        out = {}
        for pat, cnt in counts.items():
            if isinstance(pat, str) and pat and not isinstance(cnt, bool) and isinstance(cnt, int):
                out[pat] = cnt
        return out, True
    out = {}
    items = doc.get("top_errors")
    if not isinstance(items, list):
        return out, False
    for item in items:
        if not isinstance(item, dict):
            continue
        pat = item.get("pattern")
        cnt = get_int(item, "count")
        if isinstance(pat, str) and pat and cnt is not None:
            out[pat] = cnt
    return out, False

prev_errs, prev_complete = error_map(prev)
curr_errs, curr_complete = error_map(curr)
exact_deltas = []
unknown_deltas = []
for pat in set(prev_errs) | set(curr_errs):
    p_cnt = prev_errs.get(pat, 0 if prev_complete else None)
    c_cnt = curr_errs.get(pat, 0 if curr_complete else None)
    if p_cnt is not None and c_cnt is not None:
        diff = c_cnt - p_cnt
        if diff != 0:
            exact_deltas.append((pat, p_cnt, c_cnt, diff))
    else:
        known = p_cnt if p_cnt is not None else (c_cnt or 0)
        unknown_deltas.append((pat, p_cnt, c_cnt, known))

exact_deltas.sort(key=lambda item: (-abs(item[3]), item[0]))
unknown_deltas.sort(key=lambda item: (-item[3], item[0]))
combined_deltas = [
    (pat, str(p_cnt), str(c_cnt), fmt_delta(c_cnt, p_cnt))
    for pat, p_cnt, c_cnt, _ in exact_deltas
] + [
    (pat, "n/a" if p_cnt is None else str(p_cnt), "n/a" if c_cnt is None else str(c_cnt), "n/a")
    for pat, p_cnt, c_cnt, _ in unknown_deltas
]
if combined_deltas:
    print()
    print("#### Top error pattern deltas")
    print()
    print("| Error pattern | Previous | Current | Delta |")
    print("| --- | ---: | ---: | ---: |")
    for pat, p_str, c_str, d_str in combined_deltas[:10]:
        print(f"| {md_code_cell(pat)} | {p_str} | {c_str} | {d_str} |")
PYEOF
}

if [[ "${1:-}" == "--diff" ]]; then
  render_scorecard_diff "${2:-}" "${3:-}"
  exit 0
fi

if [[ "${1:-}" == "--write-json" ]]; then
  TOTAL="${TOTAL:-0}"
  MISSING="${MISSING:-0}"
  PASSED="${PASSED:-0}"
  RESULT_SETS="${RESULT_SETS:-0}"
  ERROR_LINES="${ERROR_LINES:-0}"
  SERVER_PANICS="${SERVER_PANICS:-0}"
  write_scorecard_json "${2:-$SCORECARD_JSON_OUT}" "${3:-}" "${4:-}"
  exit 0
fi

if [[ "${1:-}" == "--render-raw" ]]; then
  render_raw_diagnostics "${2:-$SCORECARD_JSON_OUT}"
  exit 0
fi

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
    -durability "$PG_DURABILITY" -default-engine row >"$SERVER_OUT" 2>>"$SERVER_LOG" &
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
    timeout "$TEST_TIMEOUT" psql -X -a -q "${vars[@]}" "$dsn" <"$1" >"$2" 2>&1
  else
    timeout "$TEST_TIMEOUT" docker run -i --rm --network host -v "$REG:$REG" "$PSQL_IMAGE" \
      psql -X -a -q "${vars[@]}" "$dsn" <"$1" >"$2" 2>&1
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

RAW_ERRORS_FILE="$WORK/raw_errors.txt"
{
  cat "$WORK"/results/*.out 2>/dev/null | grep -E 'ERROR:' \
    | sed -E 's/^.*ERROR:[[:space:]]*//'
} >"$RAW_ERRORS_FILE" || true

ALL_ERRORS_FILE="$WORK/all_errors.txt"
{
  sed -E 's/"[^"]*"/"X"/g; s/[0-9]+/N/g' "$RAW_ERRORS_FILE" 2>/dev/null \
    | sort | uniq -c | sort -rn
} >"$ALL_ERRORS_FILE" || true

write_scorecard_json "$SCORECARD_JSON_OUT" "$ALL_ERRORS_FILE" "$RAW_ERRORS_FILE" || true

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
  head -20 "$ALL_ERRORS_FILE" 2>/dev/null || true
  echo '```'
  render_raw_diagnostics "$SCORECARD_JSON_OUT"
  if [[ -n "$PREVIOUS_SCORECARD_JSON" || "${GITHUB_ACTIONS:-}" == "true" ]]; then
    echo
    render_scorecard_diff "$PREVIOUS_SCORECARD_JSON" "$SCORECARD_JSON_OUT"
  fi
}
SCORE="$(report)"
echo "$SCORE"
[[ -n "${GITHUB_STEP_SUMMARY:-}" ]] && echo "$SCORE" >>"$GITHUB_STEP_SUMMARY"

[[ "$SERVER_PANICS" -gt 0 ]] && exit 1
exit 0
