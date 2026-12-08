#!/bin/bash
set -euo pipefail
umask 077
venue_root=$(cd "$(dirname "$0")" && pwd -P)
if [[ ${1:-} == prod ]]; then shift; fi
operation=${1:-start}
case "$operation" in start|ctl) ;; *) echo "expected start or ctl" >&2; exit 2 ;; esac
if [[ $# -gt 0 ]]; then shift; fi
if [[ -f "$venue_root/.env" ]]; then
    set -a
    source "$venue_root/.env"
    set +a
fi

mkdir -p "$venue_root/state/prod"
cd "$venue_root/state/prod"
exec cargo run --quiet --release --locked --manifest-path "$venue_root/Cargo.toml" -- "$operation" --config "$venue_root/config.yaml" "$@"
