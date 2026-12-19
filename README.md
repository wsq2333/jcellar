# jcellar

`jcellar` is a standalone, high-throughput distributed cache system derived from the JuiceFS cache group architecture, designed to serve both:

- **POSIX read-only workloads** (via a thin JuiceFS compatibility adapter in `pkg/adapter/juicefs`)
- **Metadata-free LLM KV cache workloads** (planned next: batch RPC, multi-disk CRC32C store, Reed-Solomon EC with best-effort client repair, and LMCache `RemoteConnector` integration)

## Repository Layout

- `pkg/cachegroup/` — Core protocol, consistent-hash ring, topology subscriber, mTLS policy/budgets, client reader/load queue, cache node service/disk/RPC, Redis/TiKV MDS, and HA runtime
- `pkg/adapter/juicefs/` — Minimal JuiceFS volume format and block key compatibility layer (no dependency on the full JuiceFS module)
- `pkg/compress/` — Block compression codecs (`none`, `zstd`, `lz4`)
- `cmd/jcellar-mds/` — Standalone metadata/topology service binary
- `cmd/jcellar-node/` — Standalone cache worker binary
- `cmd/jcellar-ctl/` — Node lifecycle administration CLI (`status` / `ready` / `drain` / `reset`)

## Quick Build

```sh
go build ./cmd/jcellar-mds ./cmd/jcellar-node ./cmd/jcellar-ctl
go test ./...
```

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE). Upstream JuiceFS-derived files retain their original copyright notices.
