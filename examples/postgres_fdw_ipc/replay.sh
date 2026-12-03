#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${GOMAXPROCS:=4}"; export GOMAXPROCS; ROOT=$PWD
REF=8aa880a15a7914d38d33bd5c523d0766184b760c
# Always use a disposable private prefix with PostgreSQL's Debian 17 directory layout.
: "${PG_PRIVATE_PREFIX:?provide absolute path to PRIVATE PostgreSQL 17 install prefix, never production}"
P=$(cd "$PG_PRIVATE_PREFIX" && pwd)
test -x "$P/usr/lib/postgresql/17/bin/initdb"
test -f "$P/usr/include/postgresql/17/server/postgres.h"
if [[ -e pg && ! pg -ef "$P" ]]; then echo "pg/ must be the designated private prefix" >&2; exit 2; fi
if [[ ! -e pg ]]; then ln -s "$P" pg; fi
if [[ ! -d upstream/.git ]]; then echo "Expected a detached gomap checkout at $PWD/upstream ($REF); see README" >&2; exit 2; fi
[[ $(git -C upstream rev-parse HEAD) == "$REF" ]] || { echo "wrong upstream revision" >&2; exit 2; }
# The direct comparator's build output is private to this disposable upstream checkout.
bash upstream/examples/postgres_fdw/build-local.sh "$P/usr/include/postgresql/17/server" "$P/usr/lib/postgresql/17/lib" "$P/usr/share/postgresql/17"
(cd src && go build -buildvcs=false -trimpath -o "$ROOT/owner" .)
(cd stock && go build -buildvcs=false -trimpath -o "$ROOT/stock-server" .)
"${CC:-cc}" -O2 -Wall -o stock-probe stock/client/probe.c
bash build.sh "$P"
mkdir -p measurements
RUN=measurements/sql-$(date +%s)
python3 -u harness/run.py --network "${NETWORK:-unix}" --output "$RUN" --rows "${ROWS:-128000}" --iterations "${ITERATIONS:-1000}" --reps "${REPS:-3}" | tee "$RUN.jsonl"
python3 -u stock/run.py | tee "$RUN-stock.jsonl"
