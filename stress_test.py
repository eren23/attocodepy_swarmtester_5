"""
Stress-test client for the quorum-replicated key-value store.

Runs 200 concurrent asyncio tasks with a configurable operation mix and
Zipf-skewed key distribution, optionally triggering chaos scenarios mid-run.
Collects per-operation latency samples and prints a summary report including
p50/p95/p99 latency, throughput, error rates, sibling/stale-read rates, and
post-chaos convergence time.
"""

from __future__ import annotations

import argparse
import asyncio
import math
import random
import statistics
import sys
import time
from dataclasses import dataclass, field
from typing import Any

import httpx

# ---------------------------------------------------------------------------
# Configuration defaults
# ---------------------------------------------------------------------------

COORD_EU = "http://127.0.0.1:7100"
COORD_US = "http://127.0.0.1:7200"
CHAOS_PROXY = "http://127.0.0.1:9400"

DEFAULT_CONCURRENCY = 200
DEFAULT_DURATION_S = 30
DEFAULT_HOT_KEYS = 50
DEFAULT_TOTAL_KEYS = 500
DEFAULT_ZIPF_ALPHA = 1.2

# Operation weights (must sum to 100)
OP_GET = 55
OP_PUT = 25
OP_DELETE = 10
OP_CAS = 10


# ---------------------------------------------------------------------------
# Zipf key generator
# ---------------------------------------------------------------------------

class ZipfKeyGenerator:
    """80% of picks come from a Zipf-distributed hot set, 20% uniform."""

    def __init__(
        self,
        hot_keys: int = DEFAULT_HOT_KEYS,
        total_keys: int = DEFAULT_TOTAL_KEYS,
        alpha: float = DEFAULT_ZIPF_ALPHA,
    ) -> None:
        self.hot_keys = hot_keys
        self.total_keys = total_keys
        self.alpha = alpha
        # Pre-compute CDF for the hot set (Zipf)
        weights = [1.0 / (i ** alpha) for i in range(1, hot_keys + 1)]
        total = sum(weights)
        self.cdf = []
        cumulative = 0.0
        for w in weights:
            cumulative += w / total
            self.cdf.append(cumulative)

    def next_key(self) -> str:
        if random.random() < 0.80:
            # Zipf pick from hot set
            r = random.random()
            for idx, c in enumerate(self.cdf):
                if r <= c:
                    return f"key:{idx}"
            return f"key:{self.hot_keys - 1}"
        # Uniform pick from full keyspace
        return f"key:{random.randint(0, self.total_keys - 1)}"


# ---------------------------------------------------------------------------
# Metrics collector (lock-free per-task lists, merged at the end)
# ---------------------------------------------------------------------------

@dataclass
class OpSample:
    op: str           # "GET", "PUT", "DELETE", "CAS"
    latency_ms: float
    success: bool
    has_siblings: bool = False
    stale: bool = False


@dataclass
class TaskMetrics:
    samples: list[OpSample] = field(default_factory=list)


@dataclass
class AggregateMetrics:
    total_ops: int = 0
    total_errors: int = 0
    latencies_by_op: dict[str, list[float]] = field(default_factory=lambda: {
        "GET": [], "PUT": [], "DELETE": [], "CAS": [],
    })
    sibling_reads: int = 0
    total_reads: int = 0
    stale_reads: int = 0
    wall_seconds: float = 0.0
    convergence_ms: float | None = None

    # -- percentile helpers --------------------------------------------------
    @staticmethod
    def percentile(data: list[float], p: float) -> float:
        if not data:
            return 0.0
        sorted_data = sorted(data)
        k = (len(sorted_data) - 1) * (p / 100.0)
        f = math.floor(k)
        c = math.ceil(k)
        if f == c:
            return sorted_data[int(k)]
        return sorted_data[f] * (c - k) + sorted_data[c] * (k - f)

    def ingest(self, task_metrics: TaskMetrics) -> None:
        for s in task_metrics.samples:
            self.total_ops += 1
            if not s.success:
                self.total_errors += 1
            self.latencies_by_op[s.op].append(s.latency_ms)
            if s.op == "GET":
                self.total_reads += 1
                if s.has_siblings:
                    self.sibling_reads += 1
                if s.stale:
                    self.stale_reads += 1

    def report(self) -> str:
        lines: list[str] = []
        lines.append("")
        lines.append("=" * 64)
        lines.append("  STRESS TEST REPORT")
        lines.append("=" * 64)
        lines.append("")

        all_lat = []
        for v in self.latencies_by_op.values():
            all_lat.extend(v)

        throughput = self.total_ops / self.wall_seconds if self.wall_seconds else 0
        error_rate = (self.total_errors / self.total_ops * 100) if self.total_ops else 0
        sibling_rate = (self.sibling_reads / self.total_reads * 100) if self.total_reads else 0
        stale_rate = (self.stale_reads / self.total_reads * 100) if self.total_reads else 0

        lines.append(f"  Duration ........... {self.wall_seconds:.1f}s")
        lines.append(f"  Total ops .......... {self.total_ops}")
        lines.append(f"  Throughput ......... {throughput:.0f} ops/sec")
        lines.append(f"  Error rate ......... {error_rate:.2f}%  ({self.total_errors} failures)")
        lines.append("")

        # Overall latency
        lines.append("  Latency (all ops):")
        lines.append(f"    p50 .............. {self.percentile(all_lat, 50):.1f} ms")
        lines.append(f"    p95 .............. {self.percentile(all_lat, 95):.1f} ms")
        lines.append(f"    p99 .............. {self.percentile(all_lat, 99):.1f} ms")
        lines.append("")

        # Per-operation latency
        for op in ("GET", "PUT", "DELETE", "CAS"):
            data = self.latencies_by_op[op]
            if not data:
                continue
            lines.append(f"  Latency ({op}, n={len(data)}):")
            lines.append(f"    p50 .............. {self.percentile(data, 50):.1f} ms")
            lines.append(f"    p95 .............. {self.percentile(data, 95):.1f} ms")
            lines.append(f"    p99 .............. {self.percentile(data, 99):.1f} ms")
            lines.append("")

        lines.append(f"  Sibling rate ....... {sibling_rate:.2f}%  ({self.sibling_reads}/{self.total_reads} reads)")
        lines.append(f"  Stale read rate .... {stale_rate:.2f}%  ({self.stale_reads}/{self.total_reads} reads)")

        if self.convergence_ms is not None:
            lines.append(f"  Convergence time ... {self.convergence_ms:.0f} ms")
        else:
            lines.append("  Convergence time ... n/a (chaos not triggered or still divergent)")

        lines.append("")
        lines.append("=" * 64)
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Ground-truth tracker (for stale-read detection)
# ---------------------------------------------------------------------------

class GroundTruth:
    """
    Tracks the last value written per key so GETs can detect stale reads.

    Only tracks values written by *this* stress-test process. A read is
    flagged stale when we wrote a newer value but the read returned an
    older one (based on our monotonic write counter per key).
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        # key -> (write_counter, value)
        self._latest: dict[str, tuple[int, Any]] = {}

    async def record_write(self, key: str, value: Any) -> int:
        async with self._lock:
            counter = self._latest.get(key, (0, None))[0] + 1
            self._latest[key] = (counter, value)
            return counter

    async def is_stale(self, key: str, value: Any) -> bool:
        async with self._lock:
            entry = self._latest.get(key)
            if entry is None:
                return False  # never written by us -> can't judge
            _, latest_val = entry
            if latest_val is None:
                return False  # was deleted
            # Stale if the returned value differs from our latest write
            # and isn't a sibling list (which is expected during conflicts)
            if value != latest_val:
                return True
            return False


# ---------------------------------------------------------------------------
# Chaos scheduler
# ---------------------------------------------------------------------------

CHAOS_SCENARIOS = [
    {
        "name": "kill-shard",
        "endpoint": "/chaos/scenario/kill-shard",
        "method": "POST",
        "body": {},
        "heal_after_s": 10,
    },
    {
        "name": "isolate-regions",
        "endpoint": "/chaos/scenario/isolate-regions",
        "method": "POST",
        "body": {},
        "heal_after_s": 15,
    },
    {
        "name": "random-packet-loss",
        "endpoint": "/chaos/scenario/random-packet-loss",
        "method": "POST",
        "body": {},
        "heal_after_s": 10,
    },
]


async def run_chaos_schedule(
    client: httpx.AsyncClient,
    chaos_proxy: str,
    duration_s: float,
    event_chaos_healed: asyncio.Event,
) -> None:
    """Fire chaos scenarios at intervals, then heal-all before the run ends."""
    await asyncio.sleep(3)  # let workload warm up

    for scenario in CHAOS_SCENARIOS:
        if asyncio.get_event_loop().time() > (asyncio.get_event_loop().time() + duration_s - 5):
            break
        print(f"  [chaos] triggering: {scenario['name']}")
        try:
            resp = await client.post(
                f"{chaos_proxy}{scenario['endpoint']}",
                json=scenario["body"],
                timeout=5.0,
            )
            print(f"  [chaos] {scenario['name']} -> {resp.status_code}")
        except Exception as exc:
            print(f"  [chaos] {scenario['name']} failed: {exc}")

        await asyncio.sleep(scenario["heal_after_s"])

    # Heal everything
    print("  [chaos] healing all faults")
    try:
        await client.post(f"{chaos_proxy}/chaos/heal-all", timeout=5.0)
    except Exception:
        pass
    event_chaos_healed.set()


# ---------------------------------------------------------------------------
# Convergence probe
# ---------------------------------------------------------------------------

async def measure_convergence(
    client: httpx.AsyncClient,
    coordinators: list[str],
    event_chaos_healed: asyncio.Event,
) -> float | None:
    """
    After chaos heals, write a canary key via one coordinator and poll the
    other until it returns the same value. Returns convergence time in ms.
    """
    await event_chaos_healed.wait()

    canary_key = f"__canary_{int(time.time())}"
    canary_value = f"converge-{random.randint(0, 99999)}"
    writer = coordinators[0]
    reader = coordinators[1] if len(coordinators) > 1 else coordinators[0]

    # Write canary
    try:
        await client.put(
            f"{writer}/kv/{canary_key}",
            json={"value": canary_value},
            timeout=5.0,
        )
    except Exception:
        return None

    # Poll reader
    t0 = time.monotonic()
    deadline = t0 + 15.0  # max 15s
    while time.monotonic() < deadline:
        try:
            resp = await client.get(f"{reader}/kv/{canary_key}", timeout=3.0)
            body = resp.json()
            if body.get("value") == canary_value:
                return (time.monotonic() - t0) * 1000.0
        except Exception:
            pass
        await asyncio.sleep(0.1)

    return None  # did not converge within 15s


# ---------------------------------------------------------------------------
# Worker task
# ---------------------------------------------------------------------------

async def worker(
    task_id: int,
    client: httpx.AsyncClient,
    coordinators: list[str],
    keygen: ZipfKeyGenerator,
    ground_truth: GroundTruth,
    stop_event: asyncio.Event,
) -> TaskMetrics:
    """Single worker loop: pick op, pick key, execute, record sample."""
    metrics = TaskMetrics()
    rng = random.Random(task_id)

    while not stop_event.is_set():
        coord = rng.choice(coordinators)
        key = keygen.next_key()
        roll = rng.randint(1, 100)

        if roll <= OP_GET:
            sample = await _do_get(client, coord, key, ground_truth)
        elif roll <= OP_GET + OP_PUT:
            sample = await _do_put(client, coord, key, ground_truth, task_id)
        elif roll <= OP_GET + OP_PUT + OP_DELETE:
            sample = await _do_delete(client, coord, key, ground_truth)
        else:
            sample = await _do_cas(client, coord, key, ground_truth, task_id)

        metrics.samples.append(sample)

    return metrics


async def _do_get(
    client: httpx.AsyncClient,
    coord: str,
    key: str,
    gt: GroundTruth,
) -> OpSample:
    t0 = time.monotonic()
    try:
        resp = await client.get(f"{coord}/kv/{key}", timeout=5.0)
        latency = (time.monotonic() - t0) * 1000.0
        if resp.status_code >= 500:
            return OpSample("GET", latency, success=False)
        body = resp.json()
        has_siblings = body.get("siblings") is not None and len(body.get("siblings", [])) > 1
        stale = False
        if body.get("found") and body.get("value") is not None:
            stale = await gt.is_stale(key, body["value"])
        return OpSample("GET", latency, success=True, has_siblings=has_siblings, stale=stale)
    except Exception:
        latency = (time.monotonic() - t0) * 1000.0
        return OpSample("GET", latency, success=False)


async def _do_put(
    client: httpx.AsyncClient,
    coord: str,
    key: str,
    gt: GroundTruth,
    task_id: int,
) -> OpSample:
    value = f"v-{task_id}-{time.monotonic_ns()}"
    t0 = time.monotonic()
    try:
        resp = await client.put(
            f"{coord}/kv/{key}",
            json={"value": value},
            timeout=5.0,
        )
        latency = (time.monotonic() - t0) * 1000.0
        if resp.status_code >= 500:
            return OpSample("PUT", latency, success=False)
        await gt.record_write(key, value)
        return OpSample("PUT", latency, success=True)
    except Exception:
        latency = (time.monotonic() - t0) * 1000.0
        return OpSample("PUT", latency, success=False)


async def _do_delete(
    client: httpx.AsyncClient,
    coord: str,
    key: str,
    gt: GroundTruth,
) -> OpSample:
    t0 = time.monotonic()
    try:
        resp = await client.request("DELETE", f"{coord}/kv/{key}", json={}, timeout=5.0)
        latency = (time.monotonic() - t0) * 1000.0
        if resp.status_code >= 500:
            return OpSample("DELETE", latency, success=False)
        await gt.record_write(key, None)
        return OpSample("DELETE", latency, success=True)
    except Exception:
        latency = (time.monotonic() - t0) * 1000.0
        return OpSample("DELETE", latency, success=False)


async def _do_cas(
    client: httpx.AsyncClient,
    coord: str,
    key: str,
    gt: GroundTruth,
    task_id: int,
) -> OpSample:
    """Read-then-CAS: fetch current state, attempt compare-and-swap."""
    t0 = time.monotonic()
    try:
        # Read current value to get resolution token
        get_resp = await client.get(f"{coord}/kv/{key}", timeout=5.0)
        if get_resp.status_code >= 500:
            latency = (time.monotonic() - t0) * 1000.0
            return OpSample("CAS", latency, success=False)

        body = get_resp.json()
        token = body.get("resolution_token", "")
        context = body.get("vector_clock")

        new_value = f"cas-{task_id}-{time.monotonic_ns()}"
        cas_resp = await client.put(
            f"{coord}/kv/{key}/cas",
            json={
                "value": new_value,
                "expected_token": token,
                "context": context,
            },
            timeout=5.0,
        )
        latency = (time.monotonic() - t0) * 1000.0
        if cas_resp.status_code >= 500:
            return OpSample("CAS", latency, success=False)
        cas_body = cas_resp.json()
        ok = cas_body.get("ok", False)
        if ok:
            await gt.record_write(key, new_value)
        return OpSample("CAS", latency, success=ok)
    except Exception:
        latency = (time.monotonic() - t0) * 1000.0
        return OpSample("CAS", latency, success=False)


# ---------------------------------------------------------------------------
# Main driver
# ---------------------------------------------------------------------------

async def run(
    concurrency: int = DEFAULT_CONCURRENCY,
    duration_s: int = DEFAULT_DURATION_S,
    chaos: bool = False,
    coordinators: list[str] | None = None,
    chaos_proxy: str = CHAOS_PROXY,
    hot_keys: int = DEFAULT_HOT_KEYS,
    total_keys: int = DEFAULT_TOTAL_KEYS,
) -> AggregateMetrics:
    if coordinators is None:
        coordinators = [COORD_EU, COORD_US]

    keygen = ZipfKeyGenerator(hot_keys=hot_keys, total_keys=total_keys)
    ground_truth = GroundTruth()
    stop_event = asyncio.Event()
    chaos_healed = asyncio.Event()

    async with httpx.AsyncClient() as client:
        # Verify cluster is reachable
        print("Checking cluster health...")
        for url in coordinators:
            try:
                r = await client.get(f"{url}/health", timeout=5.0)
                print(f"  {url}/health -> {r.status_code}")
            except Exception as exc:
                print(f"  {url}/health -> UNREACHABLE ({exc})")
                print("Cluster not ready. Start services with: python launcher.py --wait")
                return AggregateMetrics()

        print(f"\nStarting stress test: {concurrency} workers, {duration_s}s, chaos={'on' if chaos else 'off'}")
        print(f"  Key space: {hot_keys} hot keys (Zipf), {total_keys} total keys")
        print(f"  Mix: GET={OP_GET}% PUT={OP_PUT}% DELETE={OP_DELETE}% CAS={OP_CAS}%")
        print()

        # Launch workers
        worker_tasks = [
            asyncio.create_task(
                worker(i, client, coordinators, keygen, ground_truth, stop_event)
            )
            for i in range(concurrency)
        ]

        # Optionally launch chaos schedule
        chaos_task = None
        convergence_task = None
        if chaos:
            chaos_task = asyncio.create_task(
                run_chaos_schedule(client, chaos_proxy, duration_s, chaos_healed)
            )
            convergence_task = asyncio.create_task(
                measure_convergence(client, coordinators, chaos_healed)
            )

        # Run for the requested duration
        t_start = time.monotonic()
        await asyncio.sleep(duration_s)
        stop_event.set()
        wall = time.monotonic() - t_start

        # Collect results
        results = await asyncio.gather(*worker_tasks, return_exceptions=True)

        convergence_ms = None
        if chaos_task:
            await chaos_task
        if convergence_task:
            convergence_ms = await convergence_task

    # Aggregate
    agg = AggregateMetrics(wall_seconds=wall, convergence_ms=convergence_ms)
    for r in results:
        if isinstance(r, TaskMetrics):
            agg.ingest(r)
        elif isinstance(r, BaseException):
            print(f"  Worker error: {r}")

    return agg


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stress-test the quorum-replicated KV store",
    )
    parser.add_argument(
        "-c", "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
        help=f"Number of concurrent worker tasks (default: {DEFAULT_CONCURRENCY})",
    )
    parser.add_argument(
        "-d", "--duration",
        type=int,
        default=DEFAULT_DURATION_S,
        help=f"Test duration in seconds (default: {DEFAULT_DURATION_S})",
    )
    parser.add_argument(
        "--chaos",
        action="store_true",
        help="Enable chaos injection mid-test (kill-shard, isolate-regions, packet-loss)",
    )
    parser.add_argument(
        "--coord",
        nargs="+",
        default=[COORD_EU, COORD_US],
        help="Coordinator URLs (default: both EU and US)",
    )
    parser.add_argument(
        "--chaos-proxy",
        default=CHAOS_PROXY,
        help=f"Chaos proxy URL (default: {CHAOS_PROXY})",
    )
    parser.add_argument(
        "--hot-keys",
        type=int,
        default=DEFAULT_HOT_KEYS,
        help=f"Number of hot keys in Zipf distribution (default: {DEFAULT_HOT_KEYS})",
    )
    parser.add_argument(
        "--total-keys",
        type=int,
        default=DEFAULT_TOTAL_KEYS,
        help=f"Total key space size (default: {DEFAULT_TOTAL_KEYS})",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    metrics = asyncio.run(
        run(
            concurrency=args.concurrency,
            duration_s=args.duration,
            chaos=args.chaos,
            coordinators=args.coord,
            chaos_proxy=args.chaos_proxy,
            hot_keys=args.hot_keys,
            total_keys=args.total_keys,
        )
    )
    print(metrics.report())


if __name__ == "__main__":
    main()
