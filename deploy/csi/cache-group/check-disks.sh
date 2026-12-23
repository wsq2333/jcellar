#!/bin/sh
# Linux only. Pass pairs of expected MAJ:MIN and dedicated absolute directory.
# --host checks the host root device. --start checks the container's actual
# bind mounts AND the config before replacing this process with jcellar-node.
set -eu
fail() { echo "jcellar disk check: $*" >&2; exit 1; }
mode=${1:-}
case "$mode" in
    --host) shift ;;
    --check|--start) config=$2; shift 2 ;;
    *) fail "expected --host, --check CONFIG or --start CONFIG" ;;
esac
[ "$#" -ge 2 ] && [ "$(( $# % 2 ))" -eq 0 ] || fail "expected DEVICE DIRECTORY pairs"
root=$(findmnt -rn -T / -o MAJ:MIN) || fail "cannot resolve root filesystem"
[ -n "$root" ] || fail "unknown root device"
seen=" "
if [ "$mode" != --host ]; then
    # The four mounts are passed in the same order as NodeRuntime.Directories.
    jq -e --args '
        (.NodeRuntime.Mode // "fs_cache") == "fs_cache" and
        .NodeRuntime.Directories == [ $ARGS.positional | .[range(1; length; 2)] ]
    ' "$@" <"$config" >/dev/null || fail "invalid fs_cache directory list"
fi
while [ "$#" -gt 0 ]; do
    expected=$1
    dir=$2
    shift 2
    case "$dir" in /*) ;; *) fail "expected absolute path: $dir" ;; esac
    [ -d "$dir" ] && [ "$(realpath "$dir")" = "$dir" ] || fail "missing or noncanonical directory: $dir"
    dev=$(findmnt -rn -T "$dir" -o MAJ:MIN) || fail "no device for $dir"
    [ -n "$dev" ] && [ "$dev" = "$expected" ] && [ "$dev" != "$root" ] || fail "unexpected or root device for $dir"
    case "$seen" in *" $dev "*) fail "duplicate device $dev" ;; esac
    seen="$seen$dev "
    [ -r "$dir" ] && [ -w "$dir" ] && [ -x "$dir" ] || fail "directory inaccessible (verify mode/owner, e.g. 65532:65532; hostPath ignores fsGroup): $dir"
    opts=$(findmnt -rn -T "$dir" -o OPTIONS) || fail "cannot inspect $dir"
    case ",$opts," in *,rw,*) ;; *) fail "read-only mount: $dir" ;; esac
done
if [ "$mode" = --start ]; then
    exec /usr/local/bin/jcellar-node "$config"
fi
