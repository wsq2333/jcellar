#!/usr/bin/env bash
# Static Helm regression, no Kubernetes credentials required.
set -euo pipefail
cd "$(dirname "$0")"
export NAMESPACE=smoke PULL_SECRET=pull MOUNT_SECRET=mount-config
export CSI_IMAGE_REPOSITORY=example.invalid/test/driver CSI_IMAGE_TAG=adapter
export PV_NAME=smoke-volume VOLUME_SECRET=volume SUBPATH=/
export JCELLAR_IMAGE=example.invalid/test/cache:local
export NODE_NAME=cache-a NODE_ID=a NODE_SECRET=node-config CACHE_NODE_HOSTNAME=node-a
for i in 1 2 3 4; do
    export "NVME_HOST_DIR_$i=/mnt/cache$i/fs"
done

driver=$(./render.sh driver "${1:?absolute path to chart}")
ds=$(printf '%s\n' "$driver" | awk '/^---$/{show=0} /^kind: DaemonSet$/{show=1} show')
for field in "image: $CSI_IMAGE_REPOSITORY:$CSI_IMAGE_TAG" '--by-process=true' \
    'type: OnDelete' 'hostNetwork: true' 'mountPropagation: Bidirectional' \
    'mountPath: /run/group' "secretName: $MOUNT_SECRET"; do
    grep -Fq -- "$field" <<<"$ds" || { echo "missing in DaemonSet: $field" >&2; exit 1; }
done
if grep -q 'rollingUpdate:' <<<"$ds"; then echo "unexpected RollingUpdate" >&2; exit 1; fi

pv=$(./render.sh pv)
grep -Fq 'cache-group-config=/run/group/config.json' <<<"$pv"
grep -Fq 'readOnly: true' <<<"$pv"
pool=$(./render.sh pool)
[[ $(grep -c 'defaultMode: 288' <<<"$pool") == 2 ]]
[[ $(grep -c 'fsGroup: 65532' <<<"$pool") == 2 ]]
[[ $(grep -c 'type: Directory}' <<<"$pool") == 4 ]]
grep -Fq '/usr/local/bin/check-disks' <<<"$pool"
grep -Fq -- '--start-auto' <<<"$pool"
if (unset NVME_HOST_DIR_1; ./render.sh pool >/dev/null 2>&1); then
    echo "missing directory accepted" >&2
    exit 1
fi
