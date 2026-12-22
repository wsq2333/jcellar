# jcellar

`jcellar` is a standalone, high-throughput distributed SSD cache system derived from the **JuiceFS cache group** architecture, designed to decouple persistent cache capacity from ephemeral AI training and LLM inference compute clusters. While upstream JuiceFS remains responsible for POSIX file semantics, namespace metadata, and object storage persistence, `jcellar` extracts and evolves the remote block cache core (`pkg/cachegroup`) into an independent Go module with minimal JuiceFS coupling (`pkg/adapter/juicefs`). This allows `jcellar` to keep full read-only POSIX compatibility for JuiceFS clients today while evolving independently toward a metadata-free LLM KV cache plane (e.g., LMCache `RemoteConnector`, batched binary RPC, multi-disk CRC32C storage, and Reed-Solomon erasure coding).

## Architecture

![jcellar Architecture](assets/architecture.png)

> **Note:** Solid green arrows represent the current data path, solid blue represents the planned KV cache path, and dashed gray represents control/metadata traffic. `jcellar-node` workers never access JuiceFS file metadata; they only share the immutable JuiceFS chunk format (`format.json`, `chunks/` keys, and `zstd`/`lz4` codecs) via `pkg/adapter/juicefs`.

## Design Highlights

- **Single-Mode Nodes, Unified Storage Engine**: Each `jcellar-node` runs in a single dedicated mode—**`fs_cache`** (read-only POSIX block cache, default `sieve` eviction) or **`kv_cache`** (metadata-free LLM KV cache, default no-TTL `lru` eviction). Mode separation lives strictly at the top layer (`node.mode` lock prevents cross-mode disk reuse), letting the underlying L1 DRAM + L2 NVMe engine dedicate 100% of resources to one workload.
- **Tiered L1 DRAM + Multi-Disk `JCB2` Engine**:
  - **L1 (`DRAMCache`)**: 64-shard, reference-counted immutable cache with CAS quota reservation, pluggable `SIEVE`/`LRU` eviction, and `oldest_age_seconds` telemetry.
  - **L2 (`JCB2`)**: Multi-NVMe FNV-64a striping with `EIO`/`EROFS` bad-disk isolation, 2-level hex directory fanout, `.tmp` atomic staging, 64 per-key shard locks, and **64 KiB Castagnoli CRC32C** per sub-block for aligned `ReadAt` range reads.
- **32B Binary Multiplexed mTLS RPC**: Optional dual-stack `pkg/cachegroup/rpc` transport (`Node.ServeBinary` alongside legacy HTTP/1.1 `Serve`) featuring a fixed 32-byte header with `HeaderCRC32C`, 256 KiB frame chunking across a 3-lane priority writer, per-connection scratch buffer reuse, `CallInto` zero-copy destination reads, strict cancel-safe write copying, and decoupled `MaxConns` vs `MaxInFlight`.
- **Unified Key Space & `RingSpecV2` Routing**: Preserves legacy 32-byte `POSIXKey` (`jfs-cache-ring-v1`) on hash domain `0x00`, adds 48-byte `KVKey` (`PoolID + ModelSig + chained ChunkHash + SubID + ShardIndex`) on domain `0x02`, and extends routing with `FaultDomain`-aware two-pass `Owners()` / `KVOwners()`.
- **Decoupled Control Plane & Zero-Trust mTLS**: Clients route locally via immutable `atomic.Pointer[RingView]`, surviving MDS failover without interrupting warm reads. All RPCs use TLS 1.3 mutual authentication with SPIFFE URI SAN identities (`spiffe://<domain>/<role>/<id>`), checking grants on every request—including L1 and L2 cache hits.
- **Minimal JuiceFS Coupling**: Only three compatibility seams live in `pkg/adapter/juicefs` plus `pkg/compress` (`none`, `zstd`, `lz4`), keeping `go.mod` ~60 lines with zero `replace` directives.

## Performance Highlights (Linux Microbenchmarks)

Measured on Linux `amd64` with `-race` clean and `-count=3` medians (single goroutine unless noted):

- **Range read (`JCB2` 64 KiB CRC32C + `ReadAt` vs legacy full-block SHA-256)**:
  - `4 KiB`: `8.26 ms` → **`0.0189 ms`** (**437× faster**), heap `21.11 MB` → **`4.87 KB/op`**
  - `4 MiB`: `11.74 ms` → **`0.5421 ms`** (**22× faster**), throughput **`7.74 GB/s`**
- **Node cache hit (`L1 DRAMCache + SIEVE` vs `L2 JCB2`)**:
  - `64 KiB`: `31.0 µs` → **`6.6 µs`** (**4.7× faster**, **`9.90 GB/s`**)
  - `1 MiB`: `314.3 µs` → **`111.2 µs`** (**2.8× faster**, **`9.43 GB/s`**)
- **32B Binary Mux RPC (`mTLS TLS 1.3` loopback, `CallInto`)**:
  - `parallel 1 MiB`: **`4.55 GB/s`** median (**`5.30 GB/s`** peak), **`4.59 KB/op`** heap overhead (reused 256 KiB scratch buffer)
  - `parallel 64 KiB`: **`2.74 GB/s`** median, **`2.15 KB/op`**

## Project Structure

```text
.
├── .github/workflows/ci.yml  # CI: build, notikv, vet, race tests (with redis-server)
├── Makefile                  # build, build-notikv, vet, test, bench targets
├── assets/
│   └── architecture.png      # Architecture diagram
├── cmd/
│   ├── jcellar-mds/          # Metadata & topology service CLI
│   ├── jcellar-node/         # Cache worker CLI
│   └── jcellar-ctl/          # Local lifecycle admin CLI
├── pkg/
│   ├── adapter/juicefs/      # Minimal JuiceFS Format & block-key compatibility layer
│   ├── compress/             # Block codecs (none, zstd, lz4)
│   └── cachegroup/           # Core remote cache group implementation
│       ├── block.go / keys.go / protocol.go / ring.go / snapshot.go / topology.go
│       ├── auth/             # mTLS SPIFFE identity, grants, OSS source & budgets
│       ├── client/           # Foreground reader, failover ladder & async load queue
│       ├── mds/              # Membership state machine, Redis Lua & TiKV transactions
│       ├── node/             # Mode lock, L1 DRAMCache, SIEVE/LRU, JCB2 multiDisk, Service & ServeBinary
│       ├── rpc/              # 32B binary multiplexed mTLS RPC (frame, priority writer, server, MuxPool)
│       └── runtime/          # Config loading, HA forwarding, lifecycle & metrics
├── deploy/csi/cache-group/   # Reference Kubernetes manifest template
├── LICENSE                   # Apache-2.0
└── go.mod
```

## Deployment & Usage

### Prerequisites

- Go `1.25.10+` (with CGO enabled for `github.com/DataDog/zstd`)
- Redis (single-leader mode) **or** PD/TiKV (transactional / HA mode)
- TLS 1.3 certificates issued by a shared CA with exact URI SANs:
  - MDS public endpoint: `spiffe://<Domain>/mds/<Group>`
  - MDS internal HA peer: `spiffe://<Domain>/mds-peer/<Group>/<ID>`
  - Cache node: `spiffe://<Domain>/node/<ID>`
  - Client mount: `spiffe://<Domain>/mount/<ID>`

### 1. Build Binaries

```sh
go build -o bin/jcellar-mds  ./cmd/jcellar-mds
go build -o bin/jcellar-node ./cmd/jcellar-node
go build -o bin/jcellar-ctl  ./cmd/jcellar-ctl
```

To build without the TiKV client dependency:

```sh
go build -tags notikv ./...
```

### 2. Configure Services

All configuration files are parsed strictly (`DisallowUnknownFields`).

**MDS (`mds.json` — Redis mode)**

```json
{
  "Group": "clips",
  "Domain": "train",
  "Listen": ":9443",
  "MetricsListen": ":9567",
  "CertFile": "/run/group/tls.crt",
  "KeyFile": "/run/group/tls.key",
  "CAFile": "/run/group/ca.crt",
  "RedisURLFile": "/run/group/redis-url",
  "Mounts": ["trainer-a"],
  "Nodes": {
    "n1": "jcellar-node-1.svc:9444"
  }
}
```

> For 3-replica HA MDS, replace `RedisURLFile` with `PDEndpoints` and add an `HA` block (`ID`, `Listen`, `CertFile`, `KeyFile`, `CAFile`, `Peers`, and `Bootstrap: true` only on first initialization of an empty group).

**Cache Node (`node.json`)**

```json
{
  "Group": "clips",
  "Domain": "train",
  "ID": "n1",
  "Listen": ":9444",
  "MetricsListen": ":9567",
  "ControlURL": "https://jcellar-mds.svc:9443",
  "CertFile": "/run/group/tls.crt",
  "KeyFile": "/run/group/tls.key",
  "CAFile": "/run/group/ca.crt",
  "Mounts": ["trainer-a"],
  "VolumeUUID": "00000000-0000-4000-8000-000000000001",
  "FormatFile": "/run/group/format.json",
  "OSSFile": "/run/group/oss.json",
  "Directory": "/cache",
  "DiskBytes": 107374182400,
  "SourceLimits": {
    "Through": { "MaxInFlight": 8, "BytesPerSecond": 268435456, "BurstBytes": 4194304 },
    "Load":    { "MaxInFlight": 4, "BytesPerSecond": 134217728, "BurstBytes": 4194304 }
  }
}
```

- `format.json` holds the sanitized JuiceFS volume format (`Name`, `UUID`, `Storage`, `Bucket`, `BlockSize` in KiB, `Compression`, `HashPrefix`, `Tiers`).
- `oss.json` holds the node's scoped read-only credentials (`Bucket`, `Volume`, `Endpoint`, `Region`, `AccessKey`, `SecretKey`, and optional `SessionToken` / `Expiry`).

### 3. Run & Manage Lifecycle

```sh
# Start control plane and cache worker
./bin/jcellar-mds  /run/group/mds.json
./bin/jcellar-node /run/group/node.json

# Manage a node configured with Lifecycle enabled (via local Unix socket)
./bin/jcellar-ctl /run/group/node.json status 0
./bin/jcellar-ctl /run/group/node.json ready  "$GENERATION"
./bin/jcellar-ctl /run/group/node.json drain  "$GENERATION"
./bin/jcellar-ctl /run/group/node.json reset  "$GENERATION"
```

A reference Kubernetes single-MDS / single-node template is included at [deploy/csi/cache-group/backend.yaml.tmpl](deploy/csi/cache-group/backend.yaml.tmpl) (replace the container image with your built `jcellar` image).

### 4. Run Tests & Benchmarks

```sh
make vet
make test      # runs go test -race -shuffle=on -count=1 ./...
make bench     # runs node microbenchmarks
```

Live Redis and PD/TiKV integration tests are skipped automatically when those external services are not available.

## Status & Roadmap

| Area | Status | Notes |
|---|---|---|
| Baseline, Makefile & CI (`P1-T01`) | ✅ Done | Build, `notikv`, `vet`, `-race -shuffle=on`, microbenchmarks |
| Unified `POSIX`/`KV` keys & `RingSpecV2` (`P1-T02`) | ✅ Done | `48B KVKey`, 3-domain hashing, `FaultDomain`-aware `Owners()`/`KVOwners()` |
| Multi-disk `JCB2` + 64 KiB CRC32C (`P1-T03`) | ✅ Done | Aligned `ReadAt`, 64 shard locks, `EIO`/`EROFS` disk isolation |
| 32B Binary Multiplexed mTLS RPC (`P1-T04`) | ✅ Done | `pkg/cachegroup/rpc` + `Node.ServeBinary` (runtime wiring pending) |
| L1 DRAM + Single-Mode `fs_cache`/`kv_cache` (`P1-T05`) | ✅ Done | 64-shard `DRAMCache`, `SIEVE`/`LRU`, CAS quota, `node.mode` lock |
| Sharded TiKV & Event-Driven Watch (`P1-T06`) | ⏳ Planned | Prefix-sharded state, `watchHub`, configurable `Weight` / `FaultDomain` |
| Configurable POSIX Limits & `OwnerPull` (`P1-T07`) | ⏳ Planned | Single-flight streaming origin pull & client-seed modes |
| `kv_cache` Handlers (`P1-T08`) | ⏳ Planned | Default `R=1` (+ optional `R=2`), idempotent `KVPut`, prefix matching |
| `jcellar-kv` C ABI & LMCache Plugin (`P1-T09`–`T10`) | ⏳ Planned | Zero-copy pinned host buffer SDK + `jcellar://` `RemoteConnector` |
| Phase 2 (Deferred) | ⏳ Deferred | Reed-Solomon EC (`4+2`/`10+2`) + probabilistic `KVRepair`, multi-object-store backends, native vLLM v1 / SGLang HiCache plugins |

## Acknowledgments & Attribution

`jcellar` builds on the cache group architecture and selected components (block key encoding, compression wrappers, and core `pkg/cachegroup` implementation) originating from [JuiceFS](https://github.com/juicedata/juicefs) (Apache License 2.0). All upstream-derived source files retain their original copyright and license headers.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
