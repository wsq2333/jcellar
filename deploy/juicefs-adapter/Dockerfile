# syntax=docker/dockerfile:1.7
# "juicefs" is a separate, clean build context at the documented revision.
ARG DRIVER_IMAGE=registry.cn-hangzhou.aliyuncs.com/juicedata/juicefs-csi-driver:v0.34.0@sha256:0e29b047537b252d7d5577f8f51155334efbea8aa42812dd4af1da1bcd842269
FROM golang:1.25.10-alpine AS build
RUN apk add --no-cache build-base git
WORKDIR /src
COPY go.mod go.sum /jcellar/
COPY pkg/ /jcellar/pkg/
COPY --from=juicefs / ./
COPY deploy/juicefs-adapter/cmd/cache_group.go.tmpl cmd/cache_group.go
COPY deploy/juicefs-adapter/jcellar_mount.patch /tmp/
# Link musl statically so the driver need not supply the builder's libc.
RUN git apply /tmp/jcellar_mount.patch && \
    go mod edit -require=github.com/wsq2333/jcellar@v0.0.0 -replace=github.com/wsq2333/jcellar=/jcellar && \
    CGO_ENABLED=1 go build -mod=mod -tags netgo,osusergo -trimpath \
      -ldflags="-s -w -linkmode external -extldflags '-static'" -o /out/juicefs .

FROM ${DRIVER_IMAGE}
# Keep the driver entrypoint. Replace the CE client and point the standard
# mount helper at it without overwriting an unrelated symlink target.
RUN --mount=type=bind,from=build,source=/out,target=/jcellar-build \
    set -eu; client="$(command -v juicefs || echo /usr/local/bin/juicefs)"; \
    target="$(readlink -f "$client")"; \
    cp /jcellar-build/juicefs "$target"; chmod 755 "$target"; \
    if [ "$target" != "$(readlink -f /sbin/mount.juicefs)" ]; then ln -sf "$target" /sbin/mount.juicefs; fi; \
    "$client" mount --help | grep -q -- 'cache-group-config'
