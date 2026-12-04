#!/bin/sh
set -eu
cd "$(dirname "$0")"
out=${1:-demo.wasm}
"${RUSTC:-rustc}" --edition 2021 --crate-type cdylib --target wasm32-unknown-unknown \
  -C panic=abort -C opt-level=z -C strip=symbols -o "$out" demo.rs
