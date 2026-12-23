# Read-only JuiceFS adapter

Use Linux, Go 1.25.10 with a C toolchain (zstd and lz4), Git and Docker
BuildKit. Run from the jcellar root. Set `JUICEFS` to the local JuiceFS
checkout containing commit `1236b4d8`. No changes are made to that checkout.

```bash
set -euo pipefail
work=$(mktemp -d)
git -C "$JUICEFS" archive 1236b4d8 | tar -x -C "$work"
adapter=$PWD/deploy/juicefs-adapter
docker build -t jcellar:local .
docker build --build-context juicefs="$work" -f "$adapter/Dockerfile" -t jcellar-csi:local .
docker run --rm --entrypoint juicefs jcellar-csi:local mount --help | grep cache-group-config

# Apply once in the disposable tree for the adapter unit tests.
git -C "$work" apply "$adapter/jcellar_mount.patch"
cp "$adapter/cmd/cache_group.go.tmpl" "$work/cmd/cache_group.go"
go -C "$work" mod edit -require=github.com/wsq2333/jcellar@v0.0.0 \
  -replace=github.com/wsq2333/jcellar="$PWD"
go -C "$work" test -mod=mod -race -shuffle=on -count=5 ./pkg/vfs
go -C "$work" test -mod=mod -race -run '^TestCacheGroup' ./cmd
CGO_ENABLED=1 go -C "$work" build -mod=mod -trimpath -o jcellar-mount .
```

Use a clean export for each image build. The CSI Dockerfile applies the
patch itself and links CGO statically with musl. It retains the pinned
0.34.0 driver entrypoint and installs the client and mount helper in the
driver container. See [process deployment](../csi/cache-group/README.md).

For a direct mount, use `jcellar-mount mount <metaurl> <mountpoint>
--read-only --cache-group-config=/run/group/config.json --cache-size=0
--no-bgjob --no-usage-report --backup-meta=0`. A changed volume binding
revokes subsequent VFS reads and terminates the mount via UmountCode.
Quiesce readers and unmap files before planned changes. Verify the old
mount has disappeared before remounting. Already delivered bytes cannot
be recalled. Ordinary authorization errors affect only the failed request.
