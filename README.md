# jcellar

`jcellar` is a standalone, high-throughput distributed SSD cache system derived from the **JuiceFS cache group** architecture, designed to decouple persistent cache capacity from ephemeral AI training and LLM inference compute clusters. While upstream JuiceFS remains responsible for POSIX file semantics, namespace metadata, and object storage persistence, `jcellar` extracts and evolves the remote block cache core (`pkg/cachegroup`) into an independent Go module with minimal JuiceFS coupling (`pkg/adapter/juicefs`). This allows `jcellar` to keep full read-only POSIX compatibility for JuiceFS clients today while evolving independently toward a metadata-free LLM KV cache plane (e.g., LMCache `RemoteConnector`, batched binary RPC, multi-disk CRC32C storage, and Reed-Solomon erasure coding).

## Architecture

```mermaid
flowchart TB
    subgraph Compute["Compute Cluster (Ephemeral / Diskless Nodes)"]
        T["Training / POSIX Clients<br/>(JuiceFS CSI / FUSE Mount)"]
        K["LLM Inference Clients (Roadmap)<br/>(LMCache / Direct KV SDK)"]
    end

    subgraph Control["Control Plane (Not on Data Path)"]
        MDS["jcellar-mds<br/>(Single or 3-Replica HA)"]
        DB[("Redis (Single) / TiKV (HA Quorum)")]
        MDS <-->|"Conditional Txn / Term Fencing"| DB
    end

    subgraph CachePool["Independent SSD Cache Pool"]
        N1["jcellar-node 1<br/>(Local SSD Cache)"]
        N2["jcellar-node 2<br/>(Local SSD Cache)"]
        NN["jcellar-node N<br/>(Local SSD Cache)"]
    end

    subgraph Storage["External Metadata & Origin"]
        FM[("JuiceFS File Metadata<br/>(Redis / TiKV)")]
        OSS[("Object Storage<br/>(Alibaba Cloud OSS)")]
    end

    T -.->|"1. Path / Slice Mapping"| FM
    T -.->|"2. Subscribe Topology Snapshot"| MDS
    K -.->|"2. Subscribe Topology Snapshot"| MDS
    N1 & N2 & NN -.->|"Register / Renew / Drain"| MDS

    T -->|"3. ReadCached (mTLS)<br/>Local Consistent-Hash Ring"| N1 & N2 & NN
    T -->|"4. Direct Read on Miss + Async SubmitLoad"| OSS
    N1 & N2 & NN -->|"Background Fill / Backup ReadThrough"| OSS
    K -.->|"Bypass File Metadata (Planned)<br/>BatchGet / BatchPut"| N1 & N2 & NN
```

> **Note:** Solid lines represent data requests; dashed lines represent control, metadata, or planned KV cache paths. Currently implemented code serves the read-only block cache core (`jcellar-mds`, `jcellar-node`, `jcellar-ctl`, and the Go client/runtime packages).

## Design Highlights

- **Decoupled from JuiceFS Core**: Only three minimal compatibility seams remain in `pkg/adapter/juicefs` (`Format`, `Tiers`, `ChunkSize`, and block key naming) plus `pkg/compress` (`none`, `zstd`, `lz4`). `go.mod` drops from ~380 lines in full JuiceFS to ~60 lines with zero `replace` directives.
- **Control Plane Off the Data Path**: Clients subscribe to monotonically versioned topology snapshots and compute consistent-hash routing locally via an immutable `atomic.Pointer[RingView]` (`jfs-cache-ring-v1`). MDS failover or transient outages do not interrupt warm reads.
- **Strong Membership Safety & HA**: Supports conditional Redis commits (Lua script) and TiKV transactional leadership with term fencing, `RenewSeq` verification, monotonic takeover grace periods, and separate internal mTLS peer forwarding (`spiffe://<domain>/mds-peer/<group>/<id>`).
- **Zero-Trust mTLS & Scoped Authorization**: Every RPC uses TLS 1.3 mutual authentication with SPIFFE URI SAN identities (`spiffe://<domain>/<role>/<id>`). Nodes verify group, volume UUID, block layout, and explicit grants on every request—including cache hits—and never trust peer-supplied addresses or weights.
- **Bounded Failure Ladder & Source Budgets**: Foreground reads enforce strict deadlines with at most one topology refresh/reselection and one backup `ReadThrough`; explicit permission denials fail closed immediately. Separate concurrency and rate-limit pools isolate `direct`, `through`, and `load` origin traffic with Prometheus metrics.
- **Safe Cache Storage & Graceful Lifecycle**: Single-flight fill coalescing avoids duplicate origin fetches for concurrent cold reads; blocks are published atomically via temp-file rename and verified before serving. Nodes support persisted drain markers (`f.Sync` + atomic rename) and controlled `status` / `ready` / `drain` / `reset` lifecycle transitions via a local Unix socket.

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

A reference Kubernetes single-MDS / single-node template is included at [deploy/csi/cache-group/backend.yaml.tmpl](deploy/csi/cache-group/backend.yaml.tmpl) (update the container image and command to invoke `jcellar-mds` / `jcellar-node` when deploying standalone binaries).

### 4. Run Tests

```sh
go vet ./...
go test -count=1 ./...
```

Live Redis and PD/TiKV integration tests are skipped automatically when those external services are not available.

## Repository Layout

```text
.
├── cmd/
│   ├── jcellar-mds/        # Metadata & topology service CLI
│   ├── jcellar-node/       # Cache worker CLI
│   └── jcellar-ctl/        # Local lifecycle admin CLI
├── pkg/
│   ├── adapter/juicefs/    # Minimal JuiceFS Format & block-key compatibility layer
│   ├── cachegroup/         # Protocol, ring, topology, auth, client, mds, node, runtime
│   └── compress/           # Block codecs (none, zstd, lz4)
├── deploy/csi/cache-group/ # Reference Kubernetes manifest template
├── LICENSE                 # Apache-2.0
└── go.mod
```

## Roadmap

- **P0 Data-Plane Optimizations**: Sub-block CRC32C checksums with aligned `ReadAt`, multi-NVMe sharded storage with reduced lock contention, multiplexed binary mTLS RPC replacing HTTP/1.1+JSON, configurable concurrency/memory limits, and `OwnerPull` / client-seed cold reads.
- **Metadata-Free LLM KV Cache**: Namespace-isolated `KVKey` space (`BatchExists` / `BatchGet` / `BatchPut`) and C ABI / shm client SDK.
- **Inference Framework Integration**: **LMCache** `RemoteConnector` plugin first, followed by vLLM v1 `KVConnector` and SGLang `HiCache`.
- **Erasure Coding & Scale**: Reed-Solomon EC (`4+2` / `10+2`) with best-effort probabilistic client repair, sharded TiKV control-plane state, event-driven topology watch push, and weighted heterogeneous nodes.

## Acknowledgments & Attribution

`jcellar` builds on the cache group architecture and selected components (block key encoding, compression wrappers, and core `pkg/cachegroup` implementation) originating from [JuiceFS](https://github.com/juicedata/juicefs) (Apache License 2.0). All upstream-derived source files retain their original copyright and license headers.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
