# Quorum-Replicated Key-Value Store with Chaos Testing

(another repo created to test attocodepy swarm mode 0.1.9b version)

A Dynamo-style, quorum-based in-memory key-value store that simulates
geo-replicated regions on a single machine. Includes a transparent chaos
proxy for fault injection and an asyncio stress-test client for
correctness and performance validation.

## Architecture

```
                      ┌────────────────┐
                      │   Client / CLI │
                      └──────┬───┬─────┘
                        PUT  │   │  GET
                ┌────────────┘   └────────────┐
                ▼                              ▼
        ┌──────────────┐              ┌──────────────┐
        │  coord-eu    │              │  coord-us    │
        │  :7100       │              │  :7200       │
        └──────┬───────┘              └──────┬───────┘
               │  quorum fan-out             │
               │  (R=2, W=2, N=3)            │
               ▼                              ▼
        ┌─────────────────────────────────────────────┐
        │              Chaos Proxy  :9400              │
        │  (latency, packet-loss, partitions, kills)   │
        └──┬──────┬──────┬──────┬──────┬──────┬───────┘
           ▼      ▼      ▼      ▼      ▼      ▼
        shard   shard   shard   shard   shard   shard
        eu-0    eu-1    eu-2    us-0    us-1    us-2
        :7101   :7102   :7103   :7201   :7202   :7203
```

### Mock Regions

The cluster simulates two geographic regions -- **EU** and **US** -- by
running separate coordinator and shard processes on `127.0.0.1` with
different port ranges. All inter-node traffic is routed through a single
**chaos proxy** that can selectively inject faults between any pair of
nodes or between entire regions. This lets you test geo-partition
scenarios (e.g. EU cannot reach US) without multiple machines or
containers.

- **EU region** (ports 7100-7103): 1 coordinator + 3 shards
- **US region** (ports 7200-7203): 1 coordinator + 3 shards
- **Chaos proxy** (port 9400): intercepts and optionally disrupts traffic

### Key Concepts

| Concept | Description |
|---------|-------------|
| **Quorum (N/R/W)** | N=3 replicas per key, R=2 read quorum, W=2 write quorum. R+W > N guarantees consistency. |
| **Vector Clocks** | Every value carries a vector clock for causal ordering. Concurrent writes produce siblings. |
| **Consistent Hashing** | A 150-vnode hash ring maps each key to 3 shards (the preference list). |
| **Siblings** | When concurrent writes produce unresolvable conflicts, they are returned as a sibling list. |
| **Read Repair** | After a quorum read, the coordinator pushes the merged result back to all replicas in the background. |
| **CAS** | Compare-and-swap uses a resolution token (SHA-256 hash of the sibling set) to detect intervening writes. |
| **Tombstones** | Deletes are soft: a tombstone value propagates via the same quorum/repair path as normal writes. |

## Port Map

| Service | Address | Role |
|---------|---------|------|
| `coord-eu` | `127.0.0.1:7100` | EU coordinator (client-facing) |
| `shard-eu-0` | `127.0.0.1:7101` | EU shard 0 |
| `shard-eu-1` | `127.0.0.1:7102` | EU shard 1 |
| `shard-eu-2` | `127.0.0.1:7103` | EU shard 2 |
| `coord-us` | `127.0.0.1:7200` | US coordinator (client-facing) |
| `shard-us-0` | `127.0.0.1:7201` | US shard 0 |
| `shard-us-1` | `127.0.0.1:7202` | US shard 1 |
| `shard-us-2` | `127.0.0.1:7203` | US shard 2 |
| `chaos-proxy` | `127.0.0.1:9400` | Chaos proxy (fault injection) |

## Prerequisites

Python 3.11+ and the following packages:

```bash
pip install fastapi uvicorn httpx pydantic
```

## Running the Cluster

Start all 9 services (chaos proxy + 2 coordinators + 6 shards):

```bash
python launcher.py --wait
```

The `--wait` flag blocks until every service passes its `/health` check.
Without it, processes are spawned in the background and the launcher
exits immediately.

To stop the cluster, press `Ctrl-C` in the launcher terminal. All child
processes are terminated gracefully.

### Quick Smoke Test

```bash
# Write a key via the EU coordinator
curl -X PUT http://127.0.0.1:7100/kv/hello \
  -H 'Content-Type: application/json' \
  -d '{"value": "world"}'

# Read it back via the US coordinator
curl http://127.0.0.1:7200/kv/hello

# Delete it
curl -X DELETE http://127.0.0.1:7100/kv/hello \
  -H 'Content-Type: application/json' \
  -d '{}'
```

## Client API Reference

All client operations go through a coordinator (`coord-eu` or `coord-us`).

### GET `/kv/{key}`

Quorum read (R=2). Returns the resolved value, or a `siblings` list if
there are unresolved concurrent writes.

```json
{
  "key": "hello",
  "found": true,
  "value": "world",
  "siblings": null,
  "vector_clock": {"coord-eu": 1},
  "resolution_token": "a1b2c3d4e5f67890"
}
```

### PUT `/kv/{key}`

Quorum write (W=2). Optionally pass `context` (a vector clock from a
prior GET) to establish causal ordering.

```json
{"value": "world", "context": {"coord-eu": 1}}
```

### DELETE `/kv/{key}`

Quorum tombstone write (W=2). Same `context` semantics as PUT.

```json
{"context": {"coord-eu": 1}}
```

### PUT `/kv/{key}/cas`

Compare-and-swap. Pass the `resolution_token` from a prior GET to ensure
no intervening writes have occurred.

```json
{
  "value": "new-value",
  "expected_token": "a1b2c3d4e5f67890",
  "context": {"coord-eu": 1}
}
```

Returns `{"ok": true, ...}` on success, or `{"ok": false, "detail": "..."}` if
the token has changed.

## Chaos Mode

The chaos proxy exposes an HTTP API on port 9400 for fault injection.

### Primitive Operations

```bash
# Kill a shard (returns 503 for all traffic to/from it)
curl -X POST http://127.0.0.1:9400/chaos/kill-node \
  -H 'Content-Type: application/json' \
  -d '{"node_id": "shard-eu-0", "duration_s": 30}'

# Revive a killed node
curl -X POST http://127.0.0.1:9400/chaos/revive-node \
  -d '{"node_id": "shard-eu-0"}'

# Partition between two nodes (bidirectional)
curl -X POST http://127.0.0.1:9400/chaos/partition \
  -d '{"source": "shard-eu-0", "target": "shard-us-0", "one_way": false}'

# Partition entire regions
curl -X POST http://127.0.0.1:9400/chaos/region-partition \
  -d '{"region_a": "eu", "region_b": "us", "duration_s": 15}'

# Inject packet loss (25% drop rate)
curl -X POST http://127.0.0.1:9400/chaos/packet-loss \
  -d '{"node_id": "shard-us-1", "drop_pct": 25}'

# Inject latency (50-200ms random delay)
curl -X POST http://127.0.0.1:9400/chaos/latency \
  -d '{"node_id": "shard-eu-2", "min_ms": 50, "max_ms": 200}'

# Heal everything at once
curl -X POST http://127.0.0.1:9400/chaos/heal-all

# View current chaos state and stats
curl http://127.0.0.1:9400/chaos/status
```

### Scenario Shortcuts

Pre-built compound scenarios for common failure patterns:

```bash
# Kill one random shard (auto-heals after TTL)
curl -X POST http://127.0.0.1:9400/chaos/scenario/kill-shard

# Isolate EU from US for 15 seconds
curl -X POST http://127.0.0.1:9400/chaos/scenario/isolate-regions

# Apply 10-30% packet loss to a random shard
curl -X POST http://127.0.0.1:9400/chaos/scenario/random-packet-loss
```

## Stress Test

The stress test client (`stress_test.py`) drives the cluster with 200
concurrent asyncio tasks using a realistic workload distribution.

### Workload Profile

| Parameter | Default |
|-----------|---------|
| Concurrency | 200 tasks |
| Duration | 30 seconds |
| GET | 55% |
| PUT | 25% |
| DELETE | 10% |
| CAS (read-then-swap) | 10% |
| Hot key set | 50 keys (Zipf, alpha=1.2) |
| Total key space | 500 keys |
| Hot set probability | 80% Zipf / 20% uniform |

### Running

```bash
# Basic run (no chaos)
python stress_test.py

# With chaos injection
python stress_test.py --chaos

# Custom parameters
python stress_test.py --concurrency 100 --duration 60 --chaos

# Target only one coordinator
python stress_test.py --coord http://127.0.0.1:7100
```

### All Options

```
-c, --concurrency N     Worker task count (default: 200)
-d, --duration N        Test duration in seconds (default: 30)
--chaos                 Enable chaos injection mid-test
--coord URL [URL ...]   Coordinator URLs
--chaos-proxy URL       Chaos proxy URL (default: http://127.0.0.1:9400)
--hot-keys N            Zipf hot key count (default: 50)
--total-keys N          Total key space (default: 500)
```

### What Happens with `--chaos`

1. Workers warm up for 3 seconds.
2. **kill-shard**: one random shard is killed for ~10 seconds.
3. **isolate-regions**: EU and US are partitioned for ~15 seconds.
4. **random-packet-loss**: 10-30% drops on a random shard for ~10 seconds.
5. All faults are healed (`/chaos/heal-all`).
6. A convergence probe writes a canary key via one coordinator and polls
   the other until the value appears, measuring replication lag.

## Metrics Interpretation

The report printed after each run:

| Metric | What It Means |
|--------|---------------|
| **Throughput (ops/sec)** | Total completed operations divided by wall-clock time. Higher is better. Expect degradation during chaos. |
| **p50 / p95 / p99 latency** | Percentile latencies across all operations. p99 spikes indicate tail-latency issues (often caused by quorum retries or proxy delays). |
| **Error rate** | Percentage of operations that returned 5xx or timed out. With N=3, W=2, R=2 the system tolerates 1 shard failure; killing 2 in the same preference list causes errors. |
| **Sibling rate** | Percentage of GET responses that returned a `siblings` list instead of a single resolved value. High rates indicate heavy write contention on the same keys from multiple coordinators without causal context. |
| **Stale read rate** | Percentage of GETs that returned an older value than what this test client last wrote. Non-zero rates are expected during chaos (partitions, packet loss) and should drop to zero after healing. |
| **Convergence time** | Milliseconds between chaos heal and the canary key propagating across coordinators. Measures how quickly read-repair and replication restore consistency. Only measured when `--chaos` is enabled. |

### Typical Baselines

- **No chaos**: error rate ~0%, sibling rate low (mostly from concurrent
  PUTs to the same hot keys), stale reads ~0%.
- **With chaos**: error rate 1-15% during faults, sibling rate increases,
  stale reads appear during partitions, convergence typically under 500ms
  after healing.

## Known Limitations and Design Tradeoffs

### Single-Machine Simulation

All processes run on `127.0.0.1`. Network latency between "regions" is
zero unless injected via the chaos proxy. This means baseline latency
numbers are not representative of a real geo-distributed deployment, but
chaos-injected scenarios are realistic for testing fault tolerance logic.

### In-Memory Only

Shards store data in Python dicts. A process crash loses all data. There
is no write-ahead log, snapshotting, or persistence layer. This is
intentional -- the focus is on distributed protocol correctness, not
durability.

### No Anti-Entropy / Merkle Trees

Replica divergence is repaired only via **read-repair** (triggered by
client reads). There is no background anti-entropy process or Merkle
tree comparison. Keys that are written but never read again may remain
inconsistent across replicas indefinitely.

### Tombstone Accumulation

Deleted keys leave tombstones that are never garbage-collected. Over
long runs, tombstones accumulate in memory. A production system would
need a tombstone GC with a grace period.

### Static Ring Membership

The consistent-hash ring is initialized at startup with a fixed set of
6 shards. There is no mechanism for adding/removing nodes, ring
rebalancing, or hinted handoff during node failures.

### CAS Is Not Linearizable

CAS uses a resolution-token check at the coordinator level but does not
use consensus (e.g. Paxos/Raft). Under a region partition, two
coordinators can independently accept conflicting CAS operations that
each appear successful, producing siblings. The system is AP
(available + partition-tolerant), not CP.

### Chaos Proxy Is a Single Point of Failure

All inter-node traffic routes through one proxy process. If the chaos
proxy crashes, coordinators cannot reach any shard. This is acceptable
for testing but would not exist in a production topology.

### No Client-Side Retries

The stress-test client does not retry failed operations. Each failure is
recorded as-is. A production client would implement retries with
backoff, which would reduce observed error rates but increase tail
latency.

### Vector Clock Growth

Vector clocks grow with the number of distinct writers (coordinators).
With only 2 coordinators the clocks stay small, but the design does not
include clock pruning for larger clusters.
