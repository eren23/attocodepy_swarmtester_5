# Swarm Goal

Swarm Task: Geo-Replicated KV Store (Mock Regions Locally) with Membership, Quorums, Hinted Handoff, and Partition Chaos

Build a multi-“region” (mocked), quorum-based, in-memory key-value store with 2 coordinators and 6 shards (3 per mocked region). Every node is a separate FastAPI service on different localhost ports. A single launcher script starts everything on your machine.

0) Mock regions (local only)

“Regions” are just labels + port groups, e.g.:

eu: ports 7100–7199

us: ports 7200–7299

No cloud networking, no Kubernetes, no real multi-DC infra.

“Inter-region latency/partition” is simulated via a chaos router/proxy layer that runs locally.

1) Nodes

Coordinators:

coord-eu

coord-us

Shards:

shard-eu-{0,1,2}

shard-us-{0,1,2}

Clients can hit either coordinator; coordinators may forward requests to any shard.

2) Membership + gossip

Implement SWIM-like membership (good-enough SWIM is fine):

States: alive | suspect | dead

Periodic ping/ack + suspicion timeouts + eventual dead marking

Coordinators adjust routing live as nodes die/recover

3) Routing + replication

Consistent hashing ring across all 6 shards

Replication factor N=3

Quorums:

PUT/DELETE/CAS: W=2

GET: R=2

4) Versioning + conflicts

Vector clocks

Dynamo-style siblings:

concurrent writes → multiple versions

JSON merge policy (server-side) + sibling return when not mergeable

CAS fails if unresolved siblings exist unless client supplies a resolution token

5) Hinted handoff + anti-entropy

If a target replica is down during write:

store a hint on a fallback shard

replay hints when target returns

Background anti-entropy:

simplified Merkle/digest exchange by ranges

detect divergence and pull missing/older versions

After chaos ends, replicas should converge automatically.

6) Chaos mode (local partition simulation)

Add a local “chaos router” per node (or a shared proxy layer) that can simulate:

packet drop %

latency injection

one-way partitions

full partition between mocked regions (eu ↔ us)
Chaos scenarios mid-test:

kill 1 shard

isolate eu↔us for 15s

10–30% packet loss to a random shard

heal everything back

7) Coordinator behavior

Quorum read: query N replicas, return best/siblings, schedule read-repair if inconsistent

Quorum write: write to N replicas, succeed on W, hinted handoff if needed

Must remain available whenever quorum is possible.

8) Stress test client

200 concurrent asyncio tasks

Mix:

55% GET

25% PUT

10% DELETE

10% CAS

Key distribution:

80% hot set (Zipf/power-law)

20% uniform

Report:

p50/p95/p99 latency

throughput (ops/sec)

error rates

sibling rate + stale read rate

convergence time after chaos heals

9) Deliverables (explicit)

Source code for:

coordinators

shards

chaos router/proxy

launcher script

stress test client

README.md at the end including:

architecture overview (mock regions explanation)

how to run all services locally

port map

how to run stress test + enable chaos mode

metrics interpretation

known limitations / design tradeoffs
