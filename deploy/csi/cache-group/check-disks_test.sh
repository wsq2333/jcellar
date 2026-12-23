#!/usr/bin/env bash
# No mounts, devices, privileges, credentials or cache-node process required.
set -euo pipefail
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
tmp=$(realpath "$tmp")
mkdir "$tmp/a" "$tmp/b"
cat > "$tmp/findmnt" <<'STUB'
#!/bin/sh
# check-disks uses findmnt -rn -T <path> -o <field>
if [ "$5" = OPTIONS ]; then
    echo "${TEST_OPTS:-rw,relatime}"
    exit 0
fi
case "$3" in
    /) echo 8:1 ;;
    */a) echo 259:1 ;;
    */b) echo "${TEST_B:-259:2}" ;;
    *) exit 1 ;;
esac
STUB
chmod +x "$tmp/findmnt"
export PATH="$tmp:$PATH"
args=(259:1 "$tmp/a" 259:2 "$tmp/b")
jq -n --arg a "$tmp/a" --arg b "$tmp/b" \
    '{NodeRuntime:{Mode:"fs_cache",Directories:[$a,$b]}}' > "$tmp/config"
reject() {
    local expected=$1 output
    shift
    if output=$(./check-disks.sh "$@" 2>&1); then
        echo "check unexpectedly passed: $*" >&2
        exit 1
    fi
    [[ $output == *"$expected"* ]] || { echo "unexpected error: $output" >&2; exit 1; }
}
./check-disks.sh --host "${args[@]}"
./check-disks.sh --check "$tmp/config" "${args[@]}"
./check-disks.sh --host-auto "$tmp/a" "$tmp/b"
./check-disks.sh --check-auto "$tmp/config" "$tmp/a" "$tmp/b"
reject "directory list" --check "$tmp/config" 259:2 "$tmp/b" 259:1 "$tmp/a"
reject "directory list" --check-auto "$tmp/config" "$tmp/b" "$tmp/a"
reject "DIRECTORY arguments" --host-auto
reject "missing" --host 259:1 "$tmp/missing"
reject "missing" --host-auto "$tmp/missing"
reject "unexpected" --host 259:9 "$tmp/a"
TEST_B=8:1 reject "root device" --host 8:1 "$tmp/b"
TEST_B=8:1 reject "root device" --host-auto "$tmp/b"
TEST_B=259:1 reject "duplicate" --host 259:1 "$tmp/a" 259:1 "$tmp/b"
TEST_B=259:1 reject "duplicate" --host-auto "$tmp/a" "$tmp/b"
TEST_OPTS=ro reject "read-only" --host "${args[@]}"
TEST_OPTS=ro reject "read-only" --host-auto "$tmp/a" "$tmp/b"
if [[ $(id -u) != 0 ]]; then
    chmod 0500 "$tmp/b"
    reject "inaccessible" --host "${args[@]}"
    reject "inaccessible" --host-auto "$tmp/a" "$tmp/b"
fi
