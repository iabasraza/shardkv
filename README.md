# shardkv

A zero-dependency, concurrency-safe key-value engine in Go that runs either **embedded in-process** (`pkg/kvdb`) or as a **standalone TCP server** (`cmd/kvstore`) with an interactive CLI (`cmd/kvcli`).

Built from the Go standard library with sharded locking, O(1) LRU memory eviction, TTL expiration, and a CRC32-checksummed Write-Ahead Log (WAL) with crash recovery and atomic compaction.

---

## Features

- **Zero external dependencies** — pure Go standard library.
- **Embeddable + Standalone** — import `github.com/iabasraza/shardkv/pkg/kvdb` directly inside a Go app (like SQLite), or deploy `cmd/kvstore` as a single static binary.
- **Sharded concurrency** — power-of-two lock buckets routed via zero-allocation inline FNV-1a hashing, plus defensive slice cloning on `Set`/`Get` so caller mutations cannot corrupt stored bytes.
- **Bounded memory (LRU)** — optional `max-bytes` cap with O(1) doubly-linked-list LRU eviction per shard; falls back to concurrent `RLock()` reads when unbounded.
- **Crash-safe WAL persistence** — append-only binary log with IEEE CRC32 checksums, configurable `fsync` policy (`always`, `everysec`, `none`), torn-tail truncation on replay, and atomic compaction (`tmp` → `fsync` → `rename`).
- **Hardened TCP server** — bounded command line size (`64 KiB` default), max-connection semaphore, per-operation read/write deadlines, and graceful shutdown that drains active connections and background goroutines.
- **Atomic primitives** — `SET`, `SETNX`, `GET`, `DEL`, `INCR`, `EXPIRE`, `TTL`, `KEYS`, `PING`, `QUIT`, plus quoted string support for values with spaces.

---

## Architecture

```mermaid
flowchart LR
    CLI["cmd/kvcli / TCP Client"] -->|Line Protocol| SRV["internal/kv/server.go<br/>(TCP Listener, MaxConns, Deadlines)"]
    SRV --> PROTO["internal/kv/protocol.go<br/>(Bounded Reader, Tokenizer, StoreAPI)"]
    APP["Go Application"] --> PKG["pkg/kvdb<br/>(Embeddable Public API)"]
    PROTO --> STORE["internal/kv/store.go<br/>(Sharded Maps, LRU, TTL Reaper)"]
    PKG --> STORE
    STORE --> WAL["internal/kv/wal.go<br/>(CRC32 Append-Only Log + Compaction)"]
```

### Project Layout

```text
cmd/
  kvstore/   Standalone TCP server binary
  kvcli/     Interactive REPL and one-shot CLI client
internal/
  kv/        Core sharded store, WAL, bounded protocol parser, TCP server, tests & benchmarks
pkg/
  kvdb/      Public embeddable Go library wrapper
```

---

## Quick Start

### 1. Run the standalone server

In-memory only:
```bash
go run ./cmd/kvstore
```

With crash-safe WAL persistence and a 64 MiB LRU cap:
```bash
go run ./cmd/kvstore \
  -addr 127.0.0.1:6380 \
  -data-dir ./data \
  -fsync everysec \
  -max-bytes 67108864 \
  -shards 16 \
  -max-conns 1024
```

### 2. Connect with `kvcli` (or `nc`)

Interactive REPL:
```bash
go run ./cmd/kvcli -addr 127.0.0.1:6380
```

```text
kv> PING
PONG
kv> SET greeting "hello world" 60
OK
kv> GET greeting
hello world
kv> INCR visits
1
kv> TTL greeting
58
kv> QUIT
BYE
```

One-shot mode:
```bash
go run ./cmd/kvcli SET session:42 "active user" 300
go run ./cmd/kvcli GET session:42
```

### 3. Embed directly in a Go application

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/iabasraza/shardkv/pkg/kvdb"
)

func main() {
	db, err := kvdb.Open(kvdb.Options{
		Dir:            "./data",
		Fsync:          kvdb.FsyncEverySec,
		Shards:         16,
		MaxBytes:       64 << 20, // 64 MiB
		ReaperInterval: 2 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.Set("rate:user:1", []byte("1"), time.Minute); err != nil {
		log.Fatal(err)
	}
	count, _ := db.Incr("rate:user:1")
	val, _ := db.Get("rate:user:1")
	fmt.Printf("count=%d value=%s\n", count, val)
}
```

---

## Protocol Reference

Commands are newline-delimited (`\n`) and case-insensitive. Values containing spaces can be wrapped in double quotes (supporting `\"`, `\\`, `\n`, `\t`). Inbound lines are capped at `64 KiB` by default.

| Command | Response | Notes |
| :--- | :--- | :--- |
| `PING` | `PONG` | Health/liveness check |
| `SET key value [ttl_s]` | `OK` | Stores value; optional TTL in seconds |
| `SETNX key value [ttl_s]` | `1` \| `0` | Sets only if key does not exist or is expired |
| `GET key` | `<value>` \| `(nil)` | Lazily evicts expired keys on read |
| `DEL key` | `1` \| `0` | Returns `1` if key existed |
| `INCR key` | `<int>` | Atomically increments integer key (preserves TTL) |
| `EXPIRE key ttl_s` | `1` \| `0` | Updates TTL (`0` deletes immediately) |
| `TTL key` | `<secs>` \| `-1` \| `-2` | `-1` = no expiry, `-2` = missing/expired |
| `KEYS` | `k1,k2,...` \| `(empty)` | Non-expired keys in sorted order |
| `QUIT` | `BYE` | Closes the client connection |

---

## Server Flags

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-addr` | `127.0.0.1:6380` | TCP listen address |
| `-data-dir` | `""` | Directory for `kvstore.wal` (empty = in-memory only) |
| `-fsync` | `everysec` | WAL fsync policy: `always`, `everysec`, or `none` |
| `-shards` | `16` | Lock shard count (rounded up to power of two) |
| `-max-bytes` | `0` | Approximate memory limit in bytes with LRU eviction (`0` = unlimited) |
| `-max-conns` | `1024` | Max concurrent TCP connections (`0` = unlimited) |
| `-read-timeout` | `0s` | Per-read client idle timeout (`0` = disabled) |
| `-write-timeout` | `10s` | Per-write client timeout (`0` = disabled) |
| `-reap-interval` | `2s` | Background expired-key reaper interval |
| `-compact-interval` | `5m` | Periodic WAL compaction interval (`0` = disabled) |

---

## WAL Binary Format & Crash Recovery

Every mutation appended to `kvstore.wal` is framed and checksummed:

```text
+------------+--------+-------------------+------------+------------+-------+-------+
| CRC32 (4B) | Op (1B)| ExpiresAtNano (8B)| KeyLen (4B)| ValLen (4B)|  Key  | Value |
+------------+--------+-------------------+------------+------------+-------+-------+
```

- **Crash safety:** On startup, `ReplayWAL` verifies the IEEE CRC32 of every record. If a crash left a torn or corrupted trailing record, the file is truncated back to the last valid boundary before accepting new writes.
- **Lock ordering:** All write paths strictly follow `walGate -> shard.mu -> wal.mu` to prevent deadlocks while allowing reads to continue without blocking during compaction.
- **Compaction:** `Compact()` snapshots live, non-expired entries into `kvstore.wal.tmp`, calls `fsync`, and atomically replaces the active WAL with `os.Rename`.

---

## Benchmarks & Testing

Run the full test suite with the Go race detector:
```bash
go test -race -v ./...
```

Run benchmarks:
```bash
go test -run='^$' -bench=. -benchmem ./internal/kv
```

Sample results on **Apple M4 (`darwin/arm64`)**:

```text
BenchmarkStoreGet-10                    31198611        38.53 ns/op     16 B/op   1 allocs/op
BenchmarkStoreSetParallel1Shard-10       8434130       128.2  ns/op     16 B/op   1 allocs/op
BenchmarkStoreSetParallel16Shards-10     6661873       177.8  ns/op     16 B/op   1 allocs/op
```

*(Note: `BenchmarkStoreGet` allocates 1 slice per call intentionally for defensive copy isolation. Under heavy multi-core writes without WAL, eliminating shared atomic/gate contention is tracked as a future optimization.)*

---

## Roadmap

- [x] **v0.1 — Embeddable + Standalone KV Engine:** Sharded store, LRU eviction, CRC32 WAL + compaction, hardened TCP server, `pkg/kvdb`, and `kvcli`.
- [ ] **v0.2 — Live Inspector & Observability:** RESP2 wire framing, built-in HTTP web UI for inspecting keys/TTLs/memory/hit rates, `/healthz`, and Prometheus `/metrics`.
- [ ] **v0.3 — Durable Job Queue:** `ENQUEUE`, `CLAIM`, visibility timeouts, `ACK`/`NACK` retries, and dead-letter queue built on top of the KV + WAL engine.

---

## License

[MIT](./LICENSE)
