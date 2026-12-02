#!/usr/bin/env bash
# Resumable full import. Pass snapshot CLI flags after the data directory,
# e.g. --max-parts 50 for an explicitly partial smoke test in a separate directory.
set -euo pipefail
repo=$(realpath "$(dirname "${BASH_SOURCE[0]}")/..")
data=${1:-"${XDG_DATA_HOME:-$HOME/.local/share}/research-swarm/openalex"}
if (($#)); then shift; fi
mkdir -p "$data"
data=$(realpath "$data")
if command -v mise >/dev/null 2>&1; then
    mise x rust@1.98.1 -- cargo build --release --locked --manifest-path "$repo/Cargo.toml" --target-dir "$repo/target"
else
    cargo build --release --locked --manifest-path "$repo/Cargo.toml" --target-dir "$repo/target"
fi
exec "$repo/target/release/research-swarm" snapshot \
    --cache "$data/cache" --store "$data/graph" --scratch "$data/scratch" "$@"
