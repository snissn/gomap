#!/bin/bash
set -eu; cd "$(dirname "$0")"; prefix=${1:-$PWD/pg}
ROOT=$PWD
compiler="${CC:-cc}"
"$compiler" -O2 -Wall -Wextra -fPIC -shared -Wl,-Bsymbolic -isystem "$prefix/usr/include/postgresql/17/server" -Iext -o "$prefix/usr/lib/postgresql/17/lib/treedb_ipc.so" ext/{extension,scan,agg,modify,client,collection}.c -lm
cp ext/{treedb_ipc--0.1.sql,treedb_ipc.control} "$prefix/usr/share/postgresql/17/extension/"
if [[ "${FOUR_WAY:-0}" == "1" ]]; then
  (cd "$ROOT/../.." && GOWORK=off go build -buildvcs=false -trimpath -o "$ROOT/treedb-pgwire" ./cmd/treedb-pgwire)
  (cd "$ROOT/native_sql_bench" && GOWORK=off go build -buildvcs=false -trimpath -o "$ROOT/native-sql-bench" .)
fi
