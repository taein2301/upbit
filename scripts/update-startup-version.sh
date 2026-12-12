#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
file=src/application/service.rs
version=$(TZ=Asia/Seoul date '+V%y%m%d%H')
tmp=$(mktemp "${file}.XXXXXXXX")
trap 'rm -f "$tmp"' EXIT
cp -p "$file" "$tmp"
awk -v version="$version" '
    /^pub const STARTUP_VERSION: &str = "V[0-9]{8}";$/ {
        sub(/V[0-9]{8}/, version)
        matches++
    }
    { print }
    END { if (matches != 1) exit 1 }
' "$file" > "$tmp" || { echo "STARTUP_VERSION 상수 한 개를 찾을 수 없습니다" >&2; exit 1; }
if ! cmp -s "$file" "$tmp"; then
    mv "$tmp" "$file"
fi
printf '%s\n' "$version"
