#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
# Use a directory on the test filesystem, not a production store.
d=$(mktemp -d "${1:-.}/interop-contract.XXXXXX")
trap 'python3 -c "import shutil,sys; shutil.rmtree(sys.argv[1])" "$d"' EXIT
bin/direct "$d" seed
bin/rust "$d" verify    # full public iterator + seven exact rows copied to Rust
bin/rust "$d" errors    # missing, short output, existing zero-length, unknown handle
echo "ownership and error-path checks passed"
