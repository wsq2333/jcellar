# Linux fs_cache smoke deployment

Use a dedicated test cluster without a competing csi.juicefs.com driver.
Build the [two images](../../juicefs-adapter/README.md) for the node CPU.
Use immutable image tags or digests available to the cluster. All commands
below run from this directory. Rendering requires GNU envsubst and Helm 3.

## Cache nodes

Set NAMESPACE, PULL_SECRET, JCELLAR_IMAGE, NODE_NAME, NODE_ID, NODE_SECRET
and CACHE_NODE_HOSTNAME for each node. Export NVME_HOST_DIR_1 through
NVME_HOST_DIR_4. The pool template defaults to `--start-auto`, which verifies
that each path is absolute, canonical, rw, accessible by `65532:65532`, not on
the root filesystem, and on a distinct underlying device without pinning
MAJ:MIN IDs. If you want strict device pinning after a host check, use
`--host`/`--check`/`--start` with `MAJ:MIN DIRECTORY` pairs from
`findmnt -T <parent> -o TARGET,SOURCE,MAJ:MIN`.

Only on verified disks, provision dedicated directories owned by 65532:65532
with mode 0700. Do not change ownership recursively. Kubernetes `fsGroup` does
not apply to `hostPath` volumes, so pre-existing directories with another owner
will fail startup with `directory inaccessible`. On the host, as that
user, check all paths before rollout:

```bash
./check-disks.sh --host-auto "$NVME_HOST_DIR_1" "$NVME_HOST_DIR_2" \
  "$NVME_HOST_DIR_3" "$NVME_HOST_DIR_4"
./render.sh pool > "/tmp/$NODE_NAME.yaml"
```

The MDS Deployment and Service are shared. Use the same MDS image and
namespace for every render. Provision jcellar-mds-secret and NODE_SECRET
out of band, including config.json and referenced credentials in /run/group.
Use NodeRuntime.Mode=fs_cache and NodeRuntime.Directories matching the four
absolute paths in order. The node repeats the device and permission checks
inside the actual container before starting. Secret files use 0440 (288)
with fsGroup 65532. Check readability as the container user without printing
contents. A missing directory, read-only disk, root device, duplicate device,
wrong expected device or mismatching config must prevent startup. Exercise
these cases on a disposable host, then inject one disk failure after startup
and verify reads on the healthy disks.

## CSI process and static PV

Export NAMESPACE, PULL_SECRET, CSI_IMAGE_REPOSITORY, CSI_IMAGE_TAG,
MOUNT_SECRET, PV_NAME, VOLUME_SECRET and SUBPATH (use / for the root).
Set CHART to the absolute path of juicefs-csi-driver-0.34.0.tgz.
Only test nodes should carry the label jcellar-fs-client=true.

```bash
./render.sh driver "$CHART" > /tmp/jcellar-driver.yaml
./render.sh pv > /tmp/jcellar-pv.yaml
```

Inspect the rendered DaemonSet for the chosen plugin image, --by-process=true,
OnDelete without rollingUpdate, hostNetwork, Bidirectional kubelet mount and
the read-only /run/group Secret. Keep mount credentials separate from the
JuiceFS volume Secret. Use `read-only=true` in PV `mountOptions` (because
`juicefs-csi-driver` v0.34.0 strips exact `ro` and `read-only` tokens before
execing `mount.juicefs`). When `jcellar-node` and `juicefs-csi-node` share a
host with `hostNetwork: true`, configure a distinct `MetricsListen` port on
`jcellar-node` (for example `:9568`) to avoid colliding with CSI port `:9567`.
The driver runs the custom client in its own container.
Check the live mount's /proc/<pid>/exe against the image client, verify the
read-only options, compare a known file digest, and require an increase in
jcellar RPC observations on a cold read. Pod readiness alone is insufficient.
Stop consumers and unmount before reverting the image or changing bindings.

## Offline Linux regressions

Run `./check-disks_test.sh` as a non-root user with jq installed. It uses
synthetic mount information and temporary directories. Run
`./render_test.sh "$CHART"` to check the actual rendered process flags,
mounts, PV, Secret modes and required device IDs without accessing a cluster.
