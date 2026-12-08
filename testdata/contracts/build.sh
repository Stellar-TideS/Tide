#!/usr/bin/env sh
# Rebuilds the test contracts and regenerates the fixtures used by Tide's tests.
set -eu
cd "$(dirname "$0")"
cargo build --target wasm32v1-none --release -p events-v1 -p events-v2
out=../../crates/decode/tests/data
mkdir -p "$out"
cp target/wasm32v1-none/release/events_v1.wasm target/wasm32v1-none/release/events_v2.wasm "$out/"
cargo run -q -p gen -- "$out/events_v1.wasm" "$out/events_v2.wasm" > "$out/events.json"
echo "wrote $out"
