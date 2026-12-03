#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
if [[ $# != 3 || ! -f $1/postgres.h || ! -d $2 || ! -d $3/extension ]]; then
  echo "usage: bash build-local.sh /absolute/pg/server/include /absolute/pg/lib /absolute/pg/share" >&2
  exit 2
fi
mkdir -p build
CGO_ENABLED=1 go build -tags postgres_fdw -trimpath -buildvcs=false -buildmode=c-shared -o build/libtreedb_fdw_go.so ./bridge
"${CC:-cc}" -O2 -fPIC -shared -Wall -Werror=implicit-function-declaration \
  -I"$1" -Ibuild extension.c scan.c modify.c -ldl -o build/treedb_fdw.so
install -m755 build/treedb_fdw.so build/libtreedb_fdw_go.so "$2/"
install -m644 treedb_fdw.control treedb_fdw--0.1.sql "$3/extension/"

