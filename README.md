# distcache

A distributed in-memory key-value cache built from scratch in Go. No frameworks, no dependencies — only the standard library.

Covers the core ideas behind systems like Redis Cluster and Memcached: a custom wire protocol, sharded concurrent storage, consistent hashing, crash-safe durability, N-way replication, and heartbeat-based automatic failover.

---

## Benchmark results

All numbers measured on Apple Silicon (M-series), Go 1.22, `go test -bench=. -benchmem -benchtime=5s`.

### Single-node store (no network)

| Operation | ops/sec | ns/op | allocs/op |
|---|---|---|---|
| Set (parallel) | ~7.8M | 128 | 2 |
| Get hit (parallel) | ~37.9M | 26 | 1 |
| Get miss (parallel) | ~31.0M | 32 | 1 |
| Mixed 80/20 read/write | ~28.7M | 35 | 1 |

### End-to-end load test (50 clients, 10s, 80% reads)

| Metric | Single-node | With WAL | Delta |
|---|---|---|---|
| Throughput | 57,684 ops/sec | 56,428 ops/sec | −2.2% |
| p50 latency | 0.850 ms | 0.816 ms | — |
| p99 latency | 1.459 ms | 1.933 ms | +0.47ms |
| p999 latency | 2.477 ms | 6.733 ms | — |
| Errors | 0 | 0 | — |

WAL durability costs less than 2% throughput — append-only writes with OS-level flushing (O_SYNC) are cheap.

### Consistent hashing vs naive modulo routing

| Scenario | Keys moved when adding node 4 to a 3-node cluster |
|---|---|
| Naive modulo (`hash % N`) | ~75,075 / 100,000 (75.1%) |
| Consistent hashing (150 vnodes) | ~21,341 / 100,000 (21.3%) |
| Reduction | **3.5× fewer migrations** |

### Replication and failover

| Metric | Value |
|---|---|
| Average replication lag | 409 µs |
| Failover detection time | ≤3s (1s interval × 3 missed pings) |
| Key loss on crash | 0 (WAL replay) |

---

## Architecture

```
Client (TCP)
     │
     ▼
┌─────────────────────────────────┐
│  Server  (internal/server)      │
│  one goroutine per connection   │
│  atomic stats: hits/misses/lat  │
└───────┬─────────┬───────────────┘
        │         │
        ▼         ▼
┌──────────┐  ┌──────────────────────────┐
│  Store   │  │  Write path              │
│  cache/  │  │  1. WAL append (O_SYNC)  │
│  256     │  │  2. Apply to store       │
│  shards  │  │  3. Fan out to replicas  │
│  FNV-1a  │  └──────────────────────────┘
│  TTL     │
└──────────┘

Cluster layer (internal/cluster)
  HealthServer  — PING/PONG on data port + 1000
  Monitor       — pings peers every 1s, removes dead nodes from ring
  Ring          — consistent hash ring, 150 vnodes per node
```

### Package breakdown

| Package | Responsibility |
|---|---|
| `internal/cache` | 256-shard RWMutex store, FNV-1a key routing, TTL, background eviction |
| `internal/protocol` | Custom text wire format: SET/GET/DEL over TCP |
| `internal/server` | TCP listener, goroutine-per-connection, atomic metrics |
| `internal/ring` | Consistent hash ring with virtual nodes, GetN() for replica routing |
| `internal/wal` | Append-only write-ahead log, crash replay, compaction |
| `internal/replication` | Persistent client per node, parallel fan-out, lag tracking |
| `internal/cluster` | PING/PONG health endpoint, miss-threshold failure detection, auto ring rebalance |
| `bench/` | Standalone load tester: ops/sec, p50/p90/p99/p999 latency |

---

## Wire protocol

Custom text protocol modeled after Redis — no HTTP overhead, no JSON parsing.

```
SET <key> <ttl_ms> <value_len>\r\n<value>\r\n
GET <key>\r\n
DEL <key>\r\n

+OK\r\n
+VALUE <len>\r\n<value>\r\n
-NIL\r\n
-ERR <message>\r\n
```

Health endpoint (separate port, data port + 1000):

```
PING\r\n  →  +PONG\r\n
```

---

## Running locally

### Single node

```bash
# No durability (pure in-memory)
go run ./cmd/server

# With WAL (crash-safe)
go run ./cmd/server -wal /tmp/node1.wal -id node1
```

### Smoke test with netcat

```bash
printf "SET name 0 7\r\natharva\r\n" | nc localhost 6380
# +OK

printf "GET name\r\n" | nc localhost 6380
# +VALUE 7
# atharva

printf "GET ghost\r\n" | nc localhost 6380
# -NIL
```

### Crash recovery demo

```bash
# Start with WAL
go run ./cmd/server -wal /tmp/node1.wal -id node1

# Write keys, then kill the server (Ctrl+C)
printf "SET city 0 7\r\nhouston\r\n" | nc localhost 6380

# Restart — keys survive
go run ./cmd/server -wal /tmp/node1.wal -id node1
# WAL replayed 1 entries from /tmp/node1.wal
```

### 3-node cluster

Start each node in a separate terminal. Health/ping ports are derived automatically as data port + 1000.

```bash
# node1
go run ./cmd/server -addr :6380 -id node1 -wal /tmp/node1.wal \
  -peers "node2=localhost:6381=localhost:7381,node3=localhost:6382=localhost:7382" \
  -replication-factor 3

# node2
go run ./cmd/server -addr :6381 -id node2 -wal /tmp/node2.wal \
  -peers "node1=localhost:6380=localhost:7380,node3=localhost:6382=localhost:7382" \
  -replication-factor 3

# node3
go run ./cmd/server -addr :6382 -id node3 -wal /tmp/node3.wal \
  -peers "node1=localhost:6380=localhost:7380,node2=localhost:6381=localhost:7381" \
  -replication-factor 3
```

### Failover demo

With all three nodes running, kill node2 (Ctrl+C or `lsof -ti :6381,:7381 | xargs kill -9`).

Within 3 seconds, node1 and node3 log:

```
[cluster] node node2 declared dead after 3 missed pings — removed from ring (detection: 2002ms)
[cluster] node2: live → dead
```

Restart node2 and it automatically rejoins:

```
[cluster] node node2 recovered — added back to ring
[cluster] node2: dead → live
```

---

## Tests and benchmarks

```bash
# All tests
go test ./...

# Cache store benchmarks
go test ./internal/cache/ -bench=. -benchmem -benchtime=5s

# Ring migration comparison (consistent hashing vs naive modulo)
go test ./internal/ring/ -v -run TestNaiveVsConsistentMigration

# Distribution report at vnode counts 10 / 50 / 150
go test ./internal/ring/ -v -run TestDistributionReport

# WAL correctness
go test ./internal/wal/ -v

# Replication lag
go test ./internal/replication/ -v -run TestReplicationLagTracking

# Failover detection timing
go test ./internal/cluster/ -v -run TestFailoverDetection

# End-to-end load test (server must be running)
go run ./bench -addr :6380 -clients 50 -duration 10s -read-ratio 0.8
```

---

## Design decisions

**Why 256 shards?**
A single global mutex serializes all concurrent writes. With 256 shards, goroutines writing to different keys never block each other. The tradeoff is slightly higher memory overhead per key. 256 is tunable — more shards lower contention, fewer reduce overhead.

**Why a custom protocol instead of HTTP?**
HTTP adds per-request overhead: headers, status lines, JSON encode/decode. A custom text protocol over raw TCP eliminates all of that. Redis and Memcached make the same choice. The protocol is simple enough to test with netcat.

**Why 150 virtual nodes?**
Fewer vnodes (e.g. 10) cause severely unbalanced key distribution — one node can end up owning 128% more keys than its fair share. At 150 vnodes the max deviation is under 45% in practice, which is acceptable for a cache. The tradeoff is memory: 150 vnodes × N nodes entries in the sorted ring slice.

**Why O_SYNC on the WAL?**
Without O_SYNC, the OS can buffer WAL writes in memory and flush them lazily. A crash before the flush loses the last N writes. O_SYNC forces each write through to the storage device before returning — the cost is less than 2% throughput on modern SSDs.

**Why semi-synchronous replication?**
Fully async replication (fire and forget) is faster but risks data loss if a replica dies before the write lands. Fully synchronous (wait for all replicas) is safe but adds replica latency to every write. Semi-synchronous — fan out in parallel, wait for all ACKs — gives strong consistency with parallelism reducing the latency penalty.

**Why separate health and data ports?**
A health check that competes with client traffic can give false negatives under load — the node appears dead just because it is busy. A dedicated port on a separate socket means health checks are always answered immediately.

---

## Project structure

```
distcache/
├── bench/
│   └── main.go               load tester: ops/sec, percentile latency
├── cmd/server/
│   └── main.go               entrypoint: flags, WAL boot, cluster wiring
├── go.mod
└── internal/
    ├── cache/
    │   ├── store.go           256-shard store, TTL, eviction
    │   └── store_test.go      unit tests + benchmarks
    ├── cluster/
    │   ├── cluster.go         HealthServer, Monitor, failure detection
    │   └── cluster_test.go    failover timing, recovery, ping stats
    ├── protocol/
    │   └── protocol.go        SET/GET/DEL wire format parser
    ├── replication/
    │   ├── replication.go     Client, ReplicaSet, lag tracking
    │   └── replication_test.go
    ├── ring/
    │   ├── ring.go            consistent hash ring, virtual nodes, GetN
    │   └── ring_test.go       migration comparison, distribution report
    ├── server/
    │   ├── server.go          TCP server, WAL + replication wired in
    │   └── server_test.go
    └── wal/
        ├── wal.go             append-only log, replay, compaction
        └── wal_test.go
```