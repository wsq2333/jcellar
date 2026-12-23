# syntax=docker/dockerfile:1.7
# Use the target-platform compiler and the same glibc release in both stages.
FROM golang:1.25.10-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY pkg/ pkg/
RUN CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/ \
    ./cmd/jcellar-mds ./cmd/jcellar-node ./cmd/jcellar-ctl ./cmd/jcellar-bench

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates util-linux jq \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY --chmod=755 deploy/csi/cache-group/check-disks.sh /usr/local/bin/check-disks
USER 65532:65532
RUN set -eu; for bin in /usr/local/bin/jcellar-*; do \
        deps="$(ldd "$bin")"; echo "$deps"; ! echo "$deps" | grep -q 'not found' || exit 1; \
    done
ENTRYPOINT ["/usr/local/bin/jcellar-node"]
