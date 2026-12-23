# `mini-omni` Stress Test Report

Date: 2026-12-23 UTC
Target: `mini-omni` listening on `127.0.0.1:15000` (plaintext gRPC)
Temporary database: `projects/default/instances/default/databases/cg-stress` (created from `spannercg`'s `src/db/schema.spanner.sql`, dropped immediately after run)
Existing database untouched: `spannercg-reg` (`260K` before and after)

## Environment

| Property | Value |
| --- | --- |
| Host | Linux VPS (`x86_64`) |
| CPU | 2 vCPU — Intel(R) Xeon(R) Platinum 8259CL CPU @ 2.50GHz |
| RAM | 939 MiB total (242 MiB available at baseline) |
| Swap | 2.0 GiB total (517 MiB used at baseline) |
| Disk (`/`) | 40G NVMe (`/dev/nvme0n1p1`), 12G used, 26G available (32%) |
| Load average (baseline) | `0.00, 0.01, 0.00` |
| `mini-omni` config | `--listen 127.0.0.1:15000 --data-dir ~/mini-omni/data` |
| SQLite settings (`internal/store/store.go`) | `modernc.org/sqlite`, `WAL`, `synchronous=NORMAL`, `foreign_keys=ON`, `busy_timeout=5000`, `temp_store=MEMORY`, `cache_size=-16000` (16 MB), `MaxOpenConns=4`, `MaxIdleConns=4` |

## Methodology

A standalone Go client (`cmd/stress/main.go`, cross-compiled with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w"`) was uploaded to the VPS and executed directly on the host against `127.0.0.1:15000` to eliminate network and SSH tunnel latency.

Workloads run sequentially against a fresh `cg-stress` database (16 DDL statements applied in `21.47 ms`):

1. **Bulk `BatchWrite`**: 10,000 `nodes` + 20,000 interleaved `edges` (2 edges per node), sent in 150 `BatchWrite` RPCs of 200 rows each (50 node groups, then 100 edge groups).
2. **Point lookup (`ExecuteSql`)**: `SELECT id, kind, name, qualified_name, file_path, language, start_line, end_line FROM nodes WHERE id = @id` at concurrency `1`, `8`, and `16` (2,000 ops each).
3. **Batch `IN UNNEST(@paths)`**: `SELECT id, kind, name, file_path, start_line FROM nodes WHERE file_path IN UNNEST(@paths)` with 50 distinct file paths per query (~1,000 rows matched per query across 500 files) at concurrency `8` (400 ops).
4. **Search query**: `@{optimizer_version=6}` `SEARCH`/`SCORE`/`SEARCH_SUBSTRING` query with `ORDER BY score DESC LIMIT 50` at concurrency `1` and `4` (200 ops each).
5. **Mixed concurrent RW**: 400 read-write transactions at concurrency `8` (alternating explicit `BeginTransaction` + `ExecuteSql` `UPDATE` + `Commit` and inline `TransactionSelector_Begin` + `ExecuteSql` `UPDATE` + `Commit`) alongside 4 concurrent background reader goroutines executing point lookups.
6. **Cleanup & health check**: paused 3s before drop to snapshot peak DB size and process memory, deleted sessions, dropped `cg-stress`, and verified `grpc.health.v1.Health/Check` returned `SERVING`.

## Results Summary

All workloads completed with **0 errors**, **0 timeouts**, and **0 deadlocks**.

| Workload | Conc | Ops | Rows | Errors | Timeouts | Wall (ms) | Throughput | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch_write_nodes_edges` | 1 | 150 | 30,000 | 0 | 0 | 1,850.07 | 81.08 RPC/s (16,215.60 rows/s) | 4.53 | 38.59 | 48.24 | 73.02 |
| `point_lookup_c1` | 1 | 2,000 | — | 0 | 0 | 1,145.40 | 1,746.12 QPS | 0.54 | 0.67 | 1.06 | 29.15 |
| `point_lookup_c8` | 8 | 2,000 | — | 0 | 0 | 500.16 | 3,998.73 QPS | 1.79 | 3.56 | 5.23 | 8.19 |
| `point_lookup_c16` | 16 | 2,000 | — | 0 | 0 | 437.26 | 4,573.91 QPS | 3.10 | 6.20 | 8.32 | 12.19 |
| `batch_unnest_50_c8` | 8 | 400 | — | 0 | 0 | 2,867.50 | 139.49 QPS | 55.07 | 89.04 | 109.11 | 138.94 |
| `search_c1` | 1 | 200 | — | 0 | 0 | 4,691.49 | 42.63 QPS | 23.66 | 26.12 | 27.01 | 30.04 |
| `search_c4` | 4 | 200 | — | 0 | 0 | 4,767.43 | 41.95 QPS | 91.24 | 135.46 | 176.10 | 260.27 |
| `mixed_rw_c8` | 8 | 400 | — | 0 | 0 | 352.15 | 1,135.89 TPS | 4.07 | 16.32 | 60.43 | 184.19 |

Additional observations:
- `initial_health`: `SERVING`
- `create_db_ms`: `21.47`
- `mixed_rw_bg_reads`: `356` completed, `0` errors
- `dropped_db`: `true`
- `final_health`: `SERVING`

## Resource Footprint (Before / Loaded Before Drop / Post Drop)

| Metric | Baseline | Loaded (Before Drop) | Post Drop |
| --- | --- | --- | --- |
| `mini-omni` RSS | 23,736 KB (23.2 MiB) | 34,668 KB (33.9 MiB) | 33,912 KB (33.1 MiB) |
| `mini-omni` VSZ | 1,277,116 KB | 1,400,372 KB | 1,400,340 KB |
| `mini-omni` `%CPU` (ps avg) | 0.0% | 15.0% | 14.7% |
| `mini-omni` `%MEM` | 2.4% | 3.6% | 3.5% |
| System Mem used / avail | 697 MiB / 242 MiB | 685 MiB / 254 MiB | 665 MiB / 274 MiB |
| System Swap used | 517 MiB | 519 MiB | 519 MiB |
| Load average (1m/5m/15m) | `0.00, 0.01, 0.00` | `0.57, 0.14, 0.04` | `0.57, 0.14, 0.04` |
| Data dir size (`~/mini-omni/data`) | `260K` | `17M` | `260K` |
| Disk `/` used / avail | 12G / 26G (32%) | 12G / 26G (32%) | 12G / 26G (32%) |

`cg-stress` disk breakdown before drop:
- `cg-stress.db`: `11M`
- `cg-stress.db-wal`: `5.2M`
- `cg-stress.db-shm`: `32K`
- `spannercg-reg.db` + WAL/SHM: unchanged (`4.0K` / `218K` / `32K`)

Memory delta during the entire 30,000-row + concurrent stress run was only **+10.7 MiB RSS**, keeping total `mini-omni` memory under **34 MiB** on a 939 MiB host.

## Errors

None. Every RPC across all 8 workload stages and background reads returned `OK` with zero timeouts and zero SQLite lock/deadlock errors.

## Bottlenecks Observed

1. **Full-text search does not scale with concurrency (`search_c1` 42.63 QPS vs `search_c4` 41.95 QPS)**
   - In `internal/store/sql.go`, `SEARCH()`, `SCORE()`, and `SEARCH_SUBSTRING()` are translated into unindexed `LOWER(COALESCE(col,'')) LIKE '%term%'` predicates across `name`, `qualified_name`, `docstring`, and `signature`.
   - On 10,000 nodes with 2 vCPUs, each query performs a CPU-bound full-table scan (~23.7 ms solo). At concurrency 4, throughput is completely flat while p50 jumps ~3.9x (`23.66 ms` -> `91.24 ms`) and max hits `260.27 ms`.
   - This will degrade linearly with node count (at 100k nodes, expect ~240 ms per query and ~4 QPS).
2. **`batch_unnest_50_c8` latency (`55.07 ms` p50, `109.11 ms` p99, `139.49 QPS`)**
   - Matching 50 paths across 500 files returns ~1,000 rows per RPC. Scanning, allocating, and encoding ~1,000 protobuf `ListValue` rows per query across 8 goroutines contends on the 4-connection pool and 2 vCPUs.
3. **`batch_write_nodes_edges` bimodal tail (`4.53 ms` p50 vs `38.59 ms` p95, `48.24 ms` p99)**
   - Likely reflects interleaved WAL auto-checkpointing and secondary index maintenance on larger batches (50 node groups and 100 edge groups). Total throughput (`16,215.60 rows/s`) is strong for pure-Go SQLite on a 2-vCPU box.
4. **Point lookup scaling saturates above ~4.5k QPS (`c1` 1,746 -> `c8` 3,999 -> `c16` 4,574 QPS)**
   - Expected on 2 vCPUs with `MaxOpenConns(4)` and `modernc.org/sqlite`. Latency remains very low (`3.10 ms` p50, `8.32 ms` p99 at `c16`).
5. **`mixed_rw_c8` tail (`4.07 ms` p50 vs `60.43 ms` p99, `184.19 ms` max)**
   - `beginTx` holds an open `*sql.Tx` across client RPCs (`BeginTransaction` -> `ExecuteSql` -> `Commit`). With SQLite single-writer semantics, concurrent RW transactions queue briefly under write contention, producing the long tail while staying deadlock-free within `busy_timeout(5000)`.

## Concrete Tuning Recommendations

1. **Back `SEARCH`/`SCORE`/`SEARCH_SUBSTRING` with SQLite FTS5 (highest impact)**
   - Replace the `LIKE '%...%'` full-table scan translation in `internal/store/sql.go` with an FTS5 virtual table (with triggers or mutation-path sync) for `name`, `qualified_name`, `docstring`, and `signature`, plus trigram tokenizer for `SEARCH_SUBSTRING`. On 10k-100k nodes this should move search from tens of milliseconds (O(N)) to sub-millisecond/low-millisecond lookups.
2. **Ensure `idx_nodes_file_line` is used for `IN UNNEST(@paths)` and reduce per-row protobuf overhead**
   - Verify query plans with `EXPLAIN QUERY PLAN` for `file_path IN UNNEST(@paths)` and consider pre-sizing `rs.Rows` and reusing buffers during `scanResultSet` to reduce GC pressure at `1,000+` rows/RPC.
3. **Separate read and write SQLite pools or serialize RW begin/commit cleanly**
   - Using a dedicated single-writer `*sql.DB` (or mutex-guarded write path) with a larger read-only pool (`mode=ro`, e.g. `MaxOpenConns(runtime.NumCPU()*2)`) avoids read starvation when multiple RW transactions hold open `*sql.Tx` handles under `MaxOpenConns(4)`.
   - Optionally call `BEGIN IMMEDIATE` for `readWrite` transactions or reject/retry quickly instead of blocking a pooled connection for up to 5s.
4. **Tune WAL checkpointing for bulk loads**
   - Raising `wal_autocheckpoint` (or issuing explicit passive checkpoints after large `BatchWrite` bursts) will smooth the `p95`/`p99` tail during bulk ingestion without increasing steady-state RAM.
5. **Memory headroom note**
   - `cache_size(-16000)` (16 MB per open DB) is well-sized for a 939 MiB RAM VPS when hosting a few databases. If many databases are opened concurrently, consider lowering per-DB cache or adding idle DB eviction.

---

## Optimized (`nodes_fts` + Split R/W Pools) — Real `golang/go` Multi-Person Team Benchmark

Date: 2026-12-23 UTC
Target: optimized `mini-omni` listening on `127.0.0.1:15000` (plaintext gRPC)
Temporary database: `projects/default/instances/default/databases/cg-golang` (created from `schema.spanner.sql`, dropped immediately after run)
Existing database untouched: `spannercg-reg` (`92K` `.db`, `32K` `.db-shm`, `0` `.db-wal` before and after)

### Server Configuration Changes vs Baseline

| Setting | Baseline | Optimized |
| --- | --- | --- |
| SQLite connection pools | Single pool (`MaxOpenConns=4`, `MaxIdleConns=4`) | Split R/W pools: `writeDB` (`MaxOpenConns=1`, `MaxIdleConns=1`) + `readDB` (`query_only=ON`, `MaxOpenConns=4`, `MaxIdleConns=4`) |
| `cache_size` | `-16000` (16 MB, shared) | `-8000` (8 MB per pool) |
| `wal_autocheckpoint` | SQLite default (`1000`) | Explicit `1000` on writer pool |
| `SEARCH()` translation | Unindexed `LOWER(COALESCE(col,'')) LIKE '%term%'` | FTS5 virtual table `nodes_fts` (`MATCH`) when querying `FROM nodes` |
| `SCORE()` translation | `LIKE` expression per term | Still `CASE WHEN LOWER(COALESCE(col,'')) LIKE ...` |
| `SEARCH_SUBSTRING()` translation | `LIKE '%sub%'` | Still `LIKE '%sub%'` |

### Real `golang/go` Code Graph Snapshot

Extracted using `cmd/extract/main.go` (stdlib `go/parser`, `go/ast`, `go/token`) over the `golang/go` `src/` tree (skipping `testdata` and `.git`):

| Metric | Value |
| --- | ---: |
| `.go` files scanned | 7,476 |
| Parsed files (`files` table) | 7,461 |
| Parse errors skipped | 15 |
| Symbols (`nodes` table) | 113,671 |
| Edges (`edges` table: `calls` + `references`) | 433,777 |
| Unique symbol names | 59,836 |
| Total rows ingested | 554,909 |
| Gzipped JSONL snapshot size | 12,567,771 bytes (~12.0 MiB) |
| Snapshot load time in client | 3,865.15 ms |
| `CreateDatabase` (16 DDL statements) | 152.91 ms |

### Methodology

A standalone Go client (`cmd/teambench/main.go`, cross-compiled with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w"`) ran directly on the VPS against `127.0.0.1:15000`:

1. **Bulk ingest (`BatchWrite`)**: all 554,909 real rows (`7,461` files, `113,671` nodes, `433,777` edges) in 2,776 RPCs of up to 200 rows each.
2. **Standalone search comparison (200 ops each, `c1` and `c4`)**:
   - `search_fts_only`: `@{optimizer_version=6}` `SEARCH()` + `SCORE()` over real Go symbols (`Marshal`, `Unmarshal`, `ListenAndServe`, `NewRequest`, `Compile`, etc.).
   - `search_with_sub`: same query plus `OR SEARCH_SUBSTRING(name_prefix_tokens, @sub)`.
3. **Concurrent multi-person team workload (`30s` target window, `37,907.11 ms` actual including in-flight CI sync drain)**:
   - **12 engineer goroutines** simulating coding agents:
     - 35% FTS5 `SEARCH()`/`SCORE()` over real Go symbols
     - 25% point symbol lookups (`WHERE id = @id`)
     - 20% edge/neighbor traversals joining `edges` and `nodes` with aliased `BOOL` column (`n.is_exported AS n_is_exported`)
     - 15% file symbol listings (`WHERE file_path = @path ORDER BY start_line`)
     - 5% batch `IN UNNEST(@paths)` queries (50 real file paths per query)
   - **2 CI sync goroutines** continuously picking a real file (≤40 nodes), deleting its nodes (cascading edges) and re-upserting its nodes and edges via `BatchWrite`, then updating `project_metadata` via inline `TransactionSelector_Begin` (`ReadWrite`) + `Commit`.
4. **Cleanup & health check**: captured peak DB/memory/swap stats before drop, deleted sessions, dropped `cg-golang`, and verified `grpc.health.v1.Health/Check` returned `SERVING`.

### Results Summary

#### Bulk Ingest & Standalone Search (113,671 real nodes, 433,777 real edges)

| Workload | Conc | Ops | Rows | Errors | Timeouts | Wall (ms) | Throughput | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk_ingest_golang` | 1 | 2,776 | 554,909 | 0 | 0 | 144,929.05 | 19.15 RPC/s (3,828.83 rows/s) | 23.39 | 192.79 | 360.10 | 2,232.94 |
| `search_fts_only_c1` | 1 | 200 | — | 0 | 0 | 3,424.49 | 58.40 QPS | 2.62 | 20.11 | 491.23 | 564.92 |
| `search_fts_only_c4` | 4 | 200 | — | 0 | 0 | 674.44 | 296.54 QPS | 5.20 | 67.39 | 126.56 | 136.37 |
| `search_with_sub_c1` | 1 | 200 | — | 0 | 0 | 20,688.29 | 9.67 QPS | 86.17 | 101.09 | 192.07 | 2,908.61 |
| `search_with_sub_c4` | 4 | 200 | — | 0 | 0 | 19,997.98 | 10.00 QPS | 374.52 | 536.89 | 1,633.04 | 1,668.86 |

#### Concurrent Multi-Person Team Workload (12 Engineers + 2 CI Sync Workers)

| Workload | Conc | Ops | Errors | Timeouts | Wall (ms) | Throughput | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `team_engineers_total` | 12 | 8,748 | 0 | 0 | 37,907.11 | 230.77 QPS | 21.33 | 123.64 | 415.22 | 2,005.58 |
| `team_search_35pct` | 12 | 3,050 | 0 | 0 | 37,907.11 | 80.46 QPS | 21.48 | 120.53 | 441.82 | 2,005.58 |
| `team_point_25pct` | 12 | 2,181 | 0 | 0 | 37,907.11 | 57.54 QPS | 17.82 | 97.58 | 228.42 | 1,599.20 |
| `team_neighbor_20pct` | 12 | 1,755 | 0 | 0 | 37,907.11 | 46.30 QPS | 25.68 | 117.64 | 274.83 | 1,004.27 |
| `team_file_list_15pct` | 12 | 1,298 | 0 | 0 | 37,907.11 | 34.24 QPS | 16.79 | 92.64 | 218.54 | 708.75 |
| `team_unnest50_5pct` | 12 | 464 | 0 | 0 | 37,907.11 | 12.24 QPS | 54.87 | 354.35 | 856.08 | 1,566.44 |
| `team_ci_sync` | 2 | 4 | 1 | 1 | 37,907.11 | 0.11 QPS | 16,211.32 | 21,679.57 | 21,679.57 | 30,166.67 |

Additional observations:
- `initial_health`: `SERVING`
- `final_health`: `SERVING`
- `dropped_db`: `true`
- `team_ci_sync` sample error: `ci upsert edges: rpc error: code = DeadlineExceeded desc = context deadline exceeded`

### Before vs After Comparison (Search)

| Metric | Baseline (10k synthetic, `LIKE`) | Optimized (113.7k real Go, FTS5) | Optimized (113.7k real Go, FTS5 + `SEARCH_SUBSTRING`) |
| --- | ---: | ---: | ---: |
| Dataset size (`nodes`) | 10,000 | 113,671 (11.4x) | 113,671 (11.4x) |
| `search_c1` QPS | 42.63 | **58.40** (1.37x raw, ~15.6x/node) | 9.67 |
| `search_c1` p50 | 23.66 ms | **2.62 ms** (9.0x faster) | 86.17 ms |
| `search_c4` QPS | 41.95 | **296.54** (7.07x raw, ~80.4x/node) | 10.00 |
| `search_c4` p50 | 91.24 ms | **5.20 ms** (17.5x faster) | 374.52 ms |
| Concurrency scaling (`c1 -> c4`) | Flat (0.98x) | **5.08x** | Flat (1.03x) |

### Resource Footprint (Before / Loaded Before Drop / Post Drop)

| Metric | Baseline | Loaded (Before Drop) | Post Drop |
| --- | --- | --- | --- |
| `mini-omni` RSS | 17,464 KB (17.1 MiB) | 116,788 KB (114.1 MiB) | 36,940 KB (36.1 MiB) |
| `mini-omni` VSZ | 1,276,092 KB | 1,454,520 KB | 1,454,488 KB |
| `mini-omni` `%CPU` (ps avg) | 0.0% | 23.8% | 23.6% |
| `mini-omni` `%MEM` | 1.8% | 12.1% | 3.8% |
| System Mem used / avail | 633 MiB / 306 MiB | 880 MiB / 58 MiB | 467 MiB / 471 MiB |
| System Swap used | 519 MiB | **1.5 GiB** (+1.0 GiB) | 572 MiB |
| Load average (1m/5m/15m) | `0.00, 0.03, 0.00` | `3.64, 1.83, 0.75` | `3.51, 1.83, 0.76` |
| Data dir (`cg-golang` + `spannercg-reg`) | `124K` | `274M` | `124K` |
| Disk `/` used / avail | 12G / 26G (32%) | 13G / 26G (33%) | 12G / 26G (32%) |

`cg-golang` disk breakdown before drop:
- `cg-golang.db`: `267M`
- `cg-golang.db-wal`: `6.8M`
- `cg-golang.db-shm`: `32K`
- `spannercg-reg.db` + WAL/SHM: unchanged (`92K` / `0` / `32K`)

### Findings & Remaining Bottlenecks

1. **FTS5 eliminates the `SEARCH()` full-table scan bottleneck**
   - On 113,671 real Go symbols, `search_fts_only_c4` achieves **296.54 QPS** and **5.20 ms p50** (vs `41.95 QPS` and `91.24 ms p50` for the old 10k-node `LIKE` scan), and scales **5.08x** from `c1` to `c4`.
   - Under 12 concurrent engineer agents + 2 CI sync workers, all **8,748 engineer read queries completed with 0 errors and 0 timeouts** (`230.77 QPS`, `21.33 ms` p50).
2. **`SEARCH_SUBSTRING()` still forces a full-table scan (`~10 QPS` flat)**
   - Including `OR SEARCH_SUBSTRING(name_prefix_tokens, @sub)` prevents SQLite from short-circuiting via `nodes_fts` and falls back to `LOWER(COALESCE(name,'')) LIKE '%sub%'` across all 113.7k rows (`86.17 ms` p50 at `c1`, `374.52 ms` p50 at `c4`).
   - Adding a dedicated FTS5 trigram index (or routing substring queries through it) is the highest-impact remaining query optimization.
3. **`team_ci_sync` latency (16–30s, 1 timeout) driven by swap thrashing + single-writer contention**
   - The 554,909-row database (`267M` on disk) plus benchmark client memory pushed the 939 MiB VPS from `519 MiB` to **`1.5 GiB` swap** (`58 MiB` RAM available, load average `3.64` on 2 vCPUs). Even though `mini-omni` itself peaked at only **114.1 MiB RSS** (dropping to **36.1 MiB** after drop), co-locating the heavy client and a 267 MiB DB on a <1 GiB host caused heavy paging.
   - In addition, `runCISync` issued sequential `BatchWrite` RPCs (delete nodes with cascade trigger, re-insert nodes, re-insert edges) plus an inline RW metadata transaction while 12 engineer goroutines saturated the 2 vCPUs.
4. **Cold-cache `search_fts_only_c1` p99 spike (`491.23 ms`)**
   - First-touch FTS5 page faults immediately after the 554k-row bulk ingest (under swap pressure) elevated `c1` p99, clearing once warm in `c4` (`126.56 ms` p99).
5. **Bulk ingest throughput (`3,828.83 rows/s` on 554,909 real rows)**
   - Expected drop relative to the 30k synthetic baseline (`16,215.60 rows/s`) due to FTS5 tokenization/index writes, 433k interleaved edges with secondary indexes, larger node payloads (real docstrings/signatures), and host swap pressure. Zero errors across all 2,776 `BatchWrite` RPCs.

### Next Tuning Recommendations

1. **Index `SEARCH_SUBSTRING()` with FTS5 `tokenize='trigram'`** so queries combining `SEARCH()` and `SEARCH_SUBSTRING()` do not fall back to O(N) `LIKE` scans.
2. **Compute `SCORE()` from FTS5 `bm25()` (or matching terms inside FTS5)** instead of repeated `LOWER(COALESCE(col,'')) LIKE` evaluations on candidate rows.
3. **Batch CI file refreshes into a single transaction/group** and avoid running large `mini-omni` datasets (>250 MB) alongside heavy client workloads on <1 GiB RAM hosts without dedicated memory headroom.
4. **Verify `bulk_ingest` with larger `wal_autocheckpoint` (e.g. `4000`)** during initial repo hydration to reduce the `192.79 ms` p95 / `2,232.94 ms` max tail.

---

## Round 3 — Trigram (`nodes_trigram`) + Low-Memory Pool (`cache_size=-4000`, `mmap_size=0`, `wal_autocheckpoint=500`)

Date: 2026-12-23 UTC
Target: `mini-omni` listening on `127.0.0.1:15000` (plaintext gRPC)
Temporary database: `projects/default/instances/default/databases/cg-golang` (created from `schema.spanner.sql`, dropped immediately after run)
Existing database untouched: `spannercg-reg` (`92K` `.db`, `32K` `.db-shm`, `0` `.db-wal` before and after)

### Configuration Changes vs Round 2

| Setting | Round 2 (`nodes_fts`) | Round 3 (`nodes_fts` + `nodes_trigram`) |
| --- | --- | --- |
| `cache_size` | `-8000` (8 MB per pool) | `-4000` (4 MB per pool) |
| `mmap_size` | SQLite default | `0` (disabled) |
| `wal_autocheckpoint` | `1000` | `500` |
| `SEARCH_SUBSTRING()` translation | Unindexed `LOWER(COALESCE(name,'')) LIKE '%sub%'` | FTS5 trigram virtual table `nodes_trigram` (`MATCH`) |

### Snapshot & Ingest Setup

Identical real `golang/go` AST graph snapshot (`cmd/extract/main.go`, skipping `testdata` and `.git`):
- `7,476` `.go` files scanned, `7,461` parsed (`15` parse errors skipped)
- `113,671` nodes, `433,777` edges (`calls` + `references`), `59,836` unique symbols
- `554,909` total rows, `12,567,147` bytes (~12.0 MiB) gzipped JSONL
- Snapshot load time in client: `3,257.34 ms`
- `CreateDatabase` (16 DDL statements): `135.33 ms`

### Results Summary

All workloads completed with **0 errors** and **0 timeouts** (including all `10,735` engineer queries and all `4` CI sync jobs).

#### Bulk Ingest & Standalone Search (113,671 real nodes, 433,777 real edges)

| Workload | Conc | Ops | Rows | Errors | Timeouts | Wall (ms) | Throughput | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk_ingest_golang` | 1 | 2,776 | 554,909 | 0 | 0 | 145,374.99 | 19.10 RPC/s (3,817.09 rows/s) | 21.88 | 221.34 | 329.34 | 1,922.54 |
| `search_fts_only_c1` | 1 | 200 | — | 0 | 0 | 4,045.34 | 49.44 QPS | 2.46 | 22.04 | 594.07 | 723.50 |
| `search_fts_only_c4` | 4 | 200 | — | 0 | 0 | 620.73 | 322.20 QPS | 5.42 | 56.46 | 79.84 | 90.08 |
| `search_with_sub_c1` | 1 | 200 | — | 0 | 0 | 3,827.08 | 52.26 QPS | 6.76 | 59.45 | 197.57 | 332.80 |
| `search_with_sub_c4` | 4 | 200 | — | 0 | 0 | 1,459.43 | 137.04 QPS | 16.70 | 88.60 | 110.00 | 146.06 |

#### Concurrent Multi-Person Team Workload (12 Engineers + 2 CI Sync Workers)

| Workload | Conc | Ops | Errors | Timeouts | Wall (ms) | Throughput | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `team_engineers_total` | 12 | 10,735 | 0 | 0 | 42,297.27 | 253.80 QPS | 19.80 | 94.01 | 238.56 | 1,645.86 |
| `team_search_35pct` | 12 | 3,758 | 0 | 0 | 42,297.27 | 88.85 QPS | 19.70 | 94.27 | 251.59 | 1,645.86 |
| `team_point_25pct` | 12 | 2,668 | 0 | 0 | 42,297.27 | 63.08 QPS | 15.63 | 64.15 | 143.53 | 722.74 |
| `team_neighbor_20pct` | 12 | 2,139 | 0 | 0 | 42,297.27 | 50.57 QPS | 24.04 | 83.84 | 164.96 | 703.08 |
| `team_file_list_15pct` | 12 | 1,613 | 0 | 0 | 42,297.27 | 38.13 QPS | 16.40 | 70.02 | 167.66 | 545.27 |
| `team_unnest50_5pct` | 12 | 557 | 0 | 0 | 42,297.27 | 13.17 QPS | 57.51 | 297.68 | 587.81 | 977.05 |
| `team_ci_sync` | 2 | 4 | 0 | 0 | 42,297.27 | 0.09 QPS | 15,080.38 | 27,208.28 | 27,208.28 | 27,214.65 |

Additional observations:
- `initial_health`: `SERVING`
- `final_health`: `SERVING`
- `dropped_db`: `true`

### 3-Way Comparison (Baseline 10k vs FTS5-only 113.7k vs FTS5+Trigram 113.7k)

| Metric | Baseline (10k synthetic, `LIKE`) | Round 2 (113.7k real Go, FTS5-only) | Round 3 (113.7k real Go, FTS5 + Trigram) |
| --- | ---: | ---: | ---: |
| Dataset (`nodes` / total rows) | 10,000 / 30,000 | 113,671 / 554,909 | 113,671 / 554,909 |
| `bulk_ingest` rows/s | 16,215.60 | 3,828.83 | 3,817.09 (-0.3% vs R2) |
| `search_fts_only_c1` QPS / p50 | 42.63 / 23.66 ms | 58.40 / 2.62 ms | 49.44 / **2.46 ms** |
| `search_fts_only_c4` QPS / p50 | 41.95 / 91.24 ms | 296.54 / 5.20 ms | **322.20** / 5.42 ms (**7.68x** baseline) |
| `search_with_sub_c1` QPS / p50 | — (same as above) | 9.67 / 86.17 ms | **52.26** / **6.76 ms** (**5.40x** QPS, **12.7x** p50 vs R2) |
| `search_with_sub_c4` QPS / p50 | — (same as above) | 10.00 / 374.52 ms | **137.04** / **16.70 ms** (**13.70x** QPS, **22.4x** p50 vs R2) |
| `search_with_sub` scaling (`c1 -> c4`) | — | Flat (1.03x) | **2.62x** |
| `team_engineers_total` QPS / p50 / p99 | — | 230.77 / 21.33 ms / 415.22 ms | **253.80** / **19.80 ms** / **238.56 ms** |
| `team_ci_sync` errors / timeouts | — | 1 / 1 | **0 / 0** |
| `mini-omni` RSS (loaded before drop) | 33.9 MiB | 114.1 MiB | **33.3 MiB** (**-70.8%** vs R2) |
| `mini-omni` RSS (post drop) | 33.1 MiB | 36.1 MiB | **17.4 MiB** (**-51.8%** vs R2) |
| `cg-golang.db` / `.db-wal` on disk | 11M / 5.2M (`cg-stress`) | 267M / 6.8M | 283M / 4.9M (**+16M / +6.0%** DB for trigram) |

### Resource Footprint (Before / Loaded Before Drop / Post Drop)

| Metric | Baseline | Loaded (Before Drop) | Post Drop |
| --- | --- | --- | --- |
| `mini-omni` RSS | 17,232 KB (16.8 MiB) | **34,080 KB (33.3 MiB)** | **17,780 KB (17.4 MiB)** |
| `mini-omni` VSZ | 1,276,096 KB | 1,336,820 KB | 1,336,788 KB |
| `mini-omni` `%CPU` (ps avg) | 0.0% | 29.2% | 28.1% |
| `mini-omni` `%MEM` | 1.7% | 3.5% | 1.8% |
| System Mem used / avail | 469 MiB / 469 MiB | 874 MiB / 65 MiB | 380 MiB / 559 MiB |
| System Swap used | 564 MiB | 1.5 GiB | 613 MiB |
| Load average (1m/5m/15m) | `0.07, 0.84, 0.60` | `3.36, 2.03, 1.13` | `3.07, 2.01, 1.13` |
| Data dir (`cg-golang` + `spannercg-reg`) | `124K` | `288M` | `124K` |
| Disk `/` used / avail | 12G / 26G (32%) | 13G / 26G (33%) | 12G / 26G (32%) |

`cg-golang` disk breakdown before drop:
- `cg-golang.db`: `283M` (+`16M` / +`6.0%` vs Round 2 for `nodes_trigram`)
- `cg-golang.db-wal`: `4.9M` (-`1.9M` vs Round 2 with `wal_autocheckpoint=500`)
- `cg-golang.db-shm`: `32K`
- `spannercg-reg.db` + WAL/SHM: unchanged (`92K` / `0` / `32K`)

### Key Takeaways

1. **Substring search (`SEARCH_SUBSTRING`) is now fast and concurrent:** `nodes_trigram` lifted `search_with_sub_c4` from `10.00 QPS` (`374.52 ms` p50) to **`137.04 QPS` (`16.70 ms` p50)** — a **13.7x throughput / 22.4x latency** improvement — at only **+16M (+6.0%)** DB disk overhead and **-0.3%** bulk ingest throughput.
2. **Dramatic memory reduction under load:** lowering `cache_size` to `-4000` and disabling `mmap_size=0` cut `mini-omni` peak RSS by **70.8%** (`114.1 MiB` -> **`33.3 MiB`**) on a 554,909-row database, returning to **`17.4 MiB`** immediately after drop. (Host-level swap still rose to `1.5 GiB` due to OS page cache + the co-located benchmark client holding the full snapshot in RAM on the 939 MiB VPS.)
3. **Zero errors across the entire run:** all `10,735` engineer queries (`253.80 QPS`, `19.80 ms` p50, `238.56 ms` p99 — up +10% QPS and -43% p99 vs Round 2) and all `4` CI sync jobs succeeded with **0 errors and 0 timeouts**.
