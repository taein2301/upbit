#!/bin/bash
set -euo pipefail
umask 077

root=$(cd "$(dirname "$0")/.." && pwd -P)
case ${1:-} in
    --help|-h) echo "Usage: $0"; exit 0 ;;
esac
[[ $# == 0 ]] || { echo "Usage: $0" >&2; exit 2; }
cd "$root"
if [[ -f .env ]]; then
    set -a
    source ./.env
    set +a
fi
exec cargo run --quiet --locked --example init_db -- "$root/config.yaml"
