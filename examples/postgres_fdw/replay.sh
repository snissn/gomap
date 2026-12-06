#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${GOMAXPROCS:=4}"; export GOMAXPROCS; ROOT=$PWD
# Always use a disposable private prefix with PostgreSQL Debian 17 directory layout.
: "${PG_PRIVATE_PREFIX:?provide absolute path to PRIVATE PostgreSQL 17 install prefix, never production}"
P=$(cd "$PG_PRIVATE_PREFIX" && pwd)
test -x "$P/usr/lib/postgresql/17/bin/initdb"
test -f "$P/usr/include/postgresql/17/server/postgres.h"
if [[ -e pg && ! pg -ef "$P" ]]; then echo "pg/ must be the designated private prefix" >&2; exit 2; fi
if [[ -L pg && ! -e pg ]]; then rm -f pg; fi
if [[ ! -e pg ]]; then ln -s "$P" pg; fi
(cd src && GOWORK=off go build -buildvcs=false -trimpath -o "$ROOT/owner" .)
(cd stock && GOWORK=off go build -buildvcs=false -trimpath -o "$ROOT/stock-server" .)
"${CC:-cc}" -O2 -Wall -o stock-probe stock/client/probe.c
bash build.sh "$P"
mkdir -p measurements
RUN=measurements/sql-$(date +%s)
EXTRA_ARGS=()
if [[ "${FOUR_WAY:-0}" == "1" ]]; then
  EXTRA_ARGS+=(--pgwire-bin "$ROOT/treedb-pgwire" --native-sql-bin "$ROOT/native-sql-bench" --mixed)
  if [[ -n "${PGWIRE_DURABILITY:-}" ]]; then
    EXTRA_ARGS+=(--pgwire-durability "$PGWIRE_DURABILITY")
  fi
fi
python3 -u harness/run.py --network "${NETWORK:-unix}" --pg-prefix "$P" --owner-bin "$ROOT/owner" --output "$RUN" --rows "${ROWS:-128000}" --iterations "${ITERATIONS:-1000}" --reps "${REPS:-3}" "${EXTRA_ARGS[@]}" | tee "$RUN.jsonl"
python3 -u stock/run.py | tee "$RUN-stock.jsonl"
