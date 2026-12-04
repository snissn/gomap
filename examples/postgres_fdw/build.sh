#!/bin/bash
set -eu; cd "$(dirname "$0")"; prefix=${1:-$PWD/pg}
compiler="${CC:-cc}"
"$compiler" -O2 -fPIC -shared -Wl,-Bsymbolic -I"$prefix/usr/include/postgresql/17/server" -Iext -o "$prefix/usr/lib/postgresql/17/lib/treedb_ipc.so" ext/{extension,scan,agg,modify,client}.c
cp ext/{treedb_ipc--0.1.sql,treedb_ipc.control} "$prefix/usr/share/postgresql/17/extension/"
