#!/usr/bin/env bash
# Copy a published graph generation to or from object storage with rclone.
#   remote-graph.sh push  [store]   upload the generation that CURRENT names
#   remote-graph.sh fetch [store]   download it, check every SHA-256, then publish
# The remote is $RESEARCH_SWARM_REMOTE, any rclone path (default
# r2:research-swarm-openalex/graph). Set R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, and
# R2_SECRET_ACCESS_KEY to define the r2 remote for this run without a config file.
# fetch takes $RESEARCH_SWARM_GENERATION instead of the remote's CURRENT.
set -euo pipefail

die() {
    echo "error: $*" >&2
    exit 1
}

(($# == 1 || $# == 2)) || die "usage: $0 push|fetch [store]"
action=$1
store=${2:-"${XDG_DATA_HOME:-$HOME/.local/share}/research-swarm/openalex/graph"}
remote=${RESEARCH_SWARM_REMOTE:-r2:research-swarm-openalex/graph}
for tool in rclone jq sha256sum; do
    command -v "$tool" >/dev/null || die "$tool is required"
done

if [[ -n ${R2_ACCESS_KEY_ID:-} ]]; then
    : "${R2_ACCOUNT_ID:?set R2_ACCOUNT_ID with R2_ACCESS_KEY_ID}"
    : "${R2_SECRET_ACCESS_KEY:?set R2_SECRET_ACCESS_KEY with R2_ACCESS_KEY_ID}"
    export RCLONE_CONFIG_R2_TYPE=s3 RCLONE_CONFIG_R2_PROVIDER=Cloudflare
    export RCLONE_CONFIG_R2_ACCESS_KEY_ID=$R2_ACCESS_KEY_ID
    export RCLONE_CONFIG_R2_SECRET_ACCESS_KEY=$R2_SECRET_ACCESS_KEY
    export RCLONE_CONFIG_R2_ENDPOINT="https://$R2_ACCOUNT_ID.r2.cloudflarestorage.com"
fi
# A token scoped to one bucket may not create or probe buckets.
export RCLONE_S3_NO_CHECK_BUCKET=true
# --checksum makes a rerun compare content hashes, so it resumes file by file.
copy=(rclone copy --checksum --transfers 8 --stats 30s --stats-one-line)

# Graph::open accepts the same characters; anything else could leave the store.
generation_name() {
    local name
    name=$(tr -d '[:space:]')
    [[ $name =~ ^[A-Za-z0-9-]+$ ]] || die "invalid generation name: '$name'"
    printf '%s' "$name"
}

case $action in
push)
    generation=$(generation_name <"$store/CURRENT")
    [[ -f $store/generations/$generation/manifest.json ]] || die "no manifest for $generation"
    "${copy[@]}" "$store/generations/$generation" "$remote/generations/$generation"
    # Publish the pointer last, as a local build does.
    printf '%s\n' "$generation" | rclone rcat "$remote/CURRENT"
    echo "pushed $generation to $remote" >&2
    ;;
fetch)
    if [[ -n ${RESEARCH_SWARM_GENERATION:-} ]]; then
        generation=$(generation_name <<<"$RESEARCH_SWARM_GENERATION")
    else
        pointer=$(rclone cat "$remote/CURRENT") || die "cannot read $remote/CURRENT"
        # Object stores report a missing object as empty output, not an error.
        [[ -n $pointer ]] || die "no CURRENT at $remote; push a generation first"
        generation=$(generation_name <<<"$pointer")
    fi
    final=$store/generations/$generation
    if [[ ! -d $final ]]; then
        need=$(rclone size --json "$remote/generations/$generation" | jq .bytes)
        ((need > 0)) || die "$remote/generations/$generation is empty or missing"
        partial=$store/fetch-$generation
        mkdir -p "$partial" "$store/generations"
        have=$(du -sb "$partial" | cut -f1)
        free=$(df --output=avail -B1 "$partial" | tail -n1)
        ((need - have + 64 * 1024 * 1024 <= free)) ||
            die "need $((need - have)) more bytes at $store, have $free"
        "${copy[@]}" "$remote/generations/$generation" "$partial"
        (
            cd "$partial"
            jq -r '.files | to_entries[] | "\(.value.sha256)  \(.key)"' manifest.json |
                sha256sum --check --strict --quiet
        ) || die "checksum mismatch in $partial; nothing published"
        mv "$partial" "$final"
    fi
    printf '%s\n' "$generation" >"$store/CURRENT.tmp"
    mv "$store/CURRENT.tmp" "$store/CURRENT"
    echo "fetched $generation into $store" >&2
    ;;
*)
    die "unknown action: $action"
    ;;
esac
