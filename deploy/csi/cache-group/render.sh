#!/usr/bin/env bash
# Render only. No cluster credentials or live API access required.
set -euo pipefail
cd "$(dirname "$0")"
render() {
    local key
    for key in $(envsubst --variables "$(cat "$1")"); do
        [[ -n ${!key:-} ]] || { echo "missing $key for $1" >&2; return 1; }
    done
    envsubst <"$1"
}
case "${1:-}" in
    pool) render fs-cache-pool.yaml.tmpl ;;
    pv) render fs-cache-pv.yaml.tmpl ;;
    driver)
        chart=${2:?absolute path to juicefs-csi-driver-0.34.0.tgz}
        [[ $(helm show chart "$chart" | awk '$1 == "version:" { print $2 }') == 0.34.0 ]] ||
            { echo "expected juicefs-csi-driver 0.34.0" >&2; exit 1; }
        render csi-node-process.yaml.tmpl |
            helm template jcellar-csi "$chart" --namespace "${NAMESPACE:?}" -f -
        ;;
    *) echo "usage: $0 pool | pv | driver /path/to/chart.tgz" >&2; exit 2 ;;
esac
