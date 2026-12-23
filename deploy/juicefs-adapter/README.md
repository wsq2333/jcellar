# JuiceFS FUSE Thin Adapter for `jcellar`

This directory contains the minimal read-only FUSE integration (~300 lines)
that wires JuiceFS `mount --cache-group-config` directly to
`github.com/wsq2333/jcellar/pkg/cachegroup/runtime`.

## Files

- `cmd/cache_group.go.tmpl`: converts `meta.Format` to `jcellar/pkg/adapter/juicefs.Format`
  and supplies `remoteMountStorage` so native JuiceFS chunk paths cannot bypass
  `jcellar` authorization or hit object storage directly.
- `jcellar_mount.patch`: minimal patch for `cmd/mount.go`, `cmd/mount_unix.go`,
  `pkg/vfs/reader.go`, `pkg/vfs/vfs.go`, `pkg/vfs/accesslog.go`, and
  `pkg/vfs/fill.go` (propagates per-page deadlines, maps `cg.Denied` to
  `syscall.EACCES`, cancellations to `EINTR`, timeouts/short reads to `EIO`,
  disables graceful upgrade handoff for cache-group mounts, and registers
  `fuse_read_path_seconds`).

## Build Steps (requires Go 1.25.10)

```sh
# 1. Start from a clean JuiceFS checkout (matching upstream-deploy baseline).
cp deploy/juicefs-adapter/cmd/cache_group.go.tmpl <juicefs-dir>/cmd/cache_group.go
git -C <juicefs-dir> apply <jcellar-dir>/deploy/juicefs-adapter/jcellar_mount.patch

# 2. Point go.mod at jcellar (local replace or pinned tag/commit).
cd <juicefs-dir>
go mod edit -require=github.com/wsq2333/jcellar@<commit>
go mod tidy

# 3. Verify VFS error contracts and build the FUSE mount binary.
go test -race -shuffle=on -count=1 ./pkg/vfs
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o jcellar-mount .
```

## Notes

- Run `jcellar-mount mount <metaurl> <mountpoint> --read-only --cache-group-config=/run/group/config.json --cache-size=0 --no-bgjob --no-usage-report --backup-meta=0`.
- Control plane (`jcellar-mds`), cache nodes (`jcellar-node`), and admin CLI (`jcellar-ctl`) are built separately from the `jcellar` root `Dockerfile`.
- For Kubernetes deployment, use non-standalone Mount Pod (`mountMode: process`, `hostNetwork: true`, `updateStrategy: OnDelete`) per `deploy/csi/cache-group/csi-node-process.yaml.tmpl`.
