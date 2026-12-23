#!/bin/sh
# Linux only. Strict modes (--host, --check, --start) take MAJ:MIN DIRECTORY pairs.
# Auto modes (--host-auto, --check-auto, --start-auto) take DIRECTORY paths only,
# skipping pinned MAJ:MIN matching while still enforcing non-root, distinct, rw,
# canonical, accessible mounts. --start* replaces this process with jcellar-node.
set -eu
fail() { echo "jcellar disk check: $*" >&2; exit 1; }
mode=${1:-}
expect_dev=1
case "$mode" in
    --host) shift ;;
    --host-auto) expect_dev=0; shift ;;
    --check|--start) config=$2; shift 2 ;;
    --check-auto|--start-auto) expect_dev=0; config=$2; shift 2 ;;
    *) fail "expected --host[-auto], --check[-auto] CONFIG or --start[-auto] CONFIG" ;;
esac
if [ "$expect_dev" -eq 1 ]; then
    [ "$#" -ge 2 ] && [ "$(( $# % 2 ))" -eq 0 ] || fail "expected DEVICE DIRECTORY pairs"
else
    [ "$#" -ge 1 ] || fail "expected DIRECTORY arguments"
fi
root=$(findmnt -rn -T / -o MAJ:MIN) || fail "cannot resolve root filesystem"
[ -n "$root" ] || fail "unknown root device"
seen=" "
case "$mode" in
    --check|--start)
        # The mounts are passed in the same order as NodeRuntime.Directories.
        jq -e --args '
            (.NodeRuntime.Mode // "fs_cache") == "fs_cache" and
            .NodeRuntime.Directories == [ $ARGS.positional | .[range(1; length; 2)] ]
        ' "$@" <"$config" >/dev/null || fail "invalid fs_cache directory list"
        ;;
    --check-auto|--start-auto)
        jq -e --args '
            (.NodeRuntime.Mode // "fs_cache") == "fs_cache" and
            .NodeRuntime.Directories == $ARGS.positional
        ' "$@" <"$config" >/dev/null || fail "invalid fs_cache directory list"
        ;;
esac
while [ "$#" -gt 0 ]; do
    if [ "$expect_dev" -eq 1 ]; then
        expected=$1
        dir=$2
        shift 2
    else
        expected=""
        dir=$1
        shift
    fi
    case "$dir" in /*) ;; *) fail "expected absolute path: $dir" ;; esac
    [ -d "$dir" ] && [ "$(realpath "$dir")" = "$dir" ] || fail "missing or noncanonical directory: $dir"
    dev=$(findmnt -rn -T "$dir" -o MAJ:MIN) || fail "no device for $dir"
    [ -n "$dev" ] && [ "$dev" != "$root" ] || fail "unexpected or root device for $dir"
    if [ "$expect_dev" -eq 1 ]; then
        [ -n "$expected" ] && [ "$dev" = "$expected" ] || fail "unexpected or root device for $dir"
    fi
    case "$seen" in *" $dev "*) fail "duplicate device $dev" ;; esac
    seen="$seen$dev "
    [ -r "$dir" ] && [ -w "$dir" ] && [ -x "$dir" ] || fail "directory inaccessible (verify mode/owner, e.g. 65532:65532; hostPath ignores fsGroup): $dir"
    opts=$(findmnt -rn -T "$dir" -o OPTIONS) || fail "cannot inspect $dir"
    case ",$opts," in *,rw,*) ;; *) fail "read-only mount: $dir" ;; esac
done
case "$mode" in
    --start|--start-auto) exec /usr/local/bin/jcellar-node "$config" ;;
esac
