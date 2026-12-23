# syntax=docker/dockerfile:1.7

FROM golang:1.25.10-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/jcellar-mds ./cmd/jcellar-mds && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/jcellar-node ./cmd/jcellar-node && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/jcellar-ctl ./cmd/jcellar-ctl && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/jcellar-bench ./cmd/jcellar-bench

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/jcellar-mds /usr/local/bin/jcellar-mds
COPY --from=build /out/jcellar-node /usr/local/bin/jcellar-node
COPY --from=build /out/jcellar-ctl /usr/local/bin/jcellar-ctl
COPY --from=build /out/jcellar-bench /usr/local/bin/jcellar-bench
ENTRYPOINT ["/usr/local/bin/jcellar-node"]
