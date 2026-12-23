# mini-omni

A tiny, single-binary **Spanner Omni API-compatible server** in pure Go + SQLite (`WAL` + `FTS5` + `trigram`), built to run comfortably on low-memory VPS hosts where Google's Spanner Omni (4+ vCPU, multi-GB RAM) won't fit.

![mini-omni benchmark banner](./assets/benchmark-banner.svg)

## Why

Google's Spanner Omni requires 4 vCPUs and gigabytes of RAM. `mini-omni` implements the exact gRPC surface used by `spannercg` (`Health`, `InstanceAdmin`, `DatabaseAdmin`, `Operations`, and `Spanner` v1) in a **~17 MB static binary** using **16.8 MiB idle / 33.3 MiB loaded** on a 288 MB real-world `golang/go` code graph.

## Benchmark Snapshot (`golang/go` `src/`)

Real AST-extracted graph (**7,461 files · 113,671 nodes · 433,777 edges · 554,909 rows · 288 MB DB**) on a **2 vCPU / 939 MiB RAM VPS**:

| Metric | Result |
| --- | --- |
| Loaded RSS (`288 MB` DB) | **33.3 MiB** (`16.8 MiB` idle, `-70.8%` vs Round 2) |
| Bulk ingest (`BatchWrite`, 554,909 rows) | **3,817.09 rows/s**, `21.88 ms` p50, `0` errors |
| FTS5 search (`c=4`) | **322.20 QPS**, `5.42 ms` p50, `79.84 ms` p99 (`7.68×` baseline) |
| FTS5 + trigram substring (`c=4`) | **137.04 QPS**, `16.70 ms` p50 (`13.7×` QPS, `22.4×` faster vs Round 2) |
| 12 engineers + 2 CI sync workers | **253.80 QPS** (`10,735` ops), `19.80 ms` p50, **`0` errors, `0` timeouts** |

Full methodology, 3-round comparison table, resource footprint, and tuning notes: [BENCHMARK.md](./BENCHMARK.md).

## Features

- **gRPC APIs:** `grpc.health.v1.Health`, `InstanceAdmin`, `DatabaseAdmin` (`CreateDatabase`, `GetDatabase`, `ListDatabases`, `DropDatabase`, `UpdateDatabaseDdl`, `AddSplitPoints` no-op), `Operations`, and `Spanner` v1 (multiplexed sessions, `ExecuteSql`, `ExecuteStreamingSql`, `BeginTransaction`, inline `TransactionSelector_Begin`, `Commit`, `Rollback`, `BatchWrite`).
- **GoogleSQL-to-SQLite translation:** `INTERLEAVE ... ON DELETE CASCADE` triggers, stored generated columns, `IN UNNEST(@param)`, `SEARCH()` / `SCORE()` via `nodes_fts` (`unicode61`), `SEARCH_SUBSTRING()` via `nodes_trigram` (`trigram` for `>= 3` chars, escaped `LIKE` fallback for 1–2 chars), `GREATEST`/`LEAST`/`IFNULL`/`STRING_AGG`/`PENDING_COMMIT_TIMESTAMP()`.
- **Low-memory split pools:** dedicated writer pool (`MaxOpenConns(1)`, `wal_autocheckpoint(500)`, `busy_timeout(15000)`) + read-only pool (`MaxOpenConns(4)`, `query_only(ON)`), `cache_size(-4000)` per pool, `mmap_size(0)`.

## Quick Start

### Docker (`linux/amd64`, `linux/arm64`)

```bash
docker run -d --name mini-omni \
  -p 127.0.0.1:15000:15000 \
  -v mini-omni-data:/data \
  ghcr.io/d0nj/mini-omni:latest
```

### Binary Release

Download a static binary (`linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`, `windows/amd64`) and `checksums.txt` from [GitHub Releases](https://github.com/d0nj/mini-omni/releases), then run:

```bash
GOMEMLIMIT=100MiB ./mini-omni-linux-amd64 --listen 127.0.0.1:15000 --data-dir ./data
```

### Build from Source

```bash
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o mini-omni ./cmd/mini-omni
```

### Connect from `spannercg`

Forward the loopback port over SSH (keeps traffic encrypted and matches `spannercg`'s loopback-only Omni endpoint check):

```bash
ssh -N -L 15000:127.0.0.1:15000 <your-vps>
```

Then point `spannercg` at `localhost:15000`.

## Tests & Benchmarks

```bash
go test -v ./...
```

- `cmd/extract`: AST extractor using Go's stdlib `go/parser` + `go/ast`
- `cmd/teambench`: real-repo bulk ingest + 12-engineer / 2-CI-sync team workload
- `cmd/stress`: synthetic baseline stress suite

## License

[MIT](./LICENSE)
