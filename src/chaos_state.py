"""
Shared mutable chaos state used by both the proxy and control API.

Extracted into its own module to avoid circular imports between
:mod:`src.chaos_proxy` and :mod:`src.chaos_api`.
"""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field

from src.config import NODES

PROXY_PORT = 9400


@dataclass
class ChaosRule:
    """A single chaos rule with optional TTL-based expiry."""

    created_at: float = field(default_factory=time.time)
    expires_at: float | None = None  # None = permanent until removed

    @property
    def expired(self) -> bool:
        if self.expires_at is None:
            return False
        return time.time() > self.expires_at


class ChaosState:
    """Mutable chaos configuration shared between proxy and control API."""

    def __init__(self) -> None:
        self.dead_nodes: dict[str, ChaosRule] = {}
        # (source, target) → rule; blocks traffic in that direction
        self.partitions: dict[tuple[str, str], ChaosRule] = {}
        # (region_a, region_b) sorted tuple → rule (bidirectional)
        self.region_partitions: dict[tuple[str, str], ChaosRule] = {}
        # target_node → (drop_probability 0.0–1.0, rule)
        self.packet_loss: dict[str, tuple[float, ChaosRule]] = {}
        # target_node → (min_ms, max_ms, rule)
        self.latency: dict[str, tuple[float, float, ChaosRule]] = {}
        # Counters
        self.stats: dict[str, int] = {
            "total": 0,
            "blocked": 0,
            "dropped": 0,
            "delayed": 0,
            "forwarded": 0,
        }

    # -- expiry bookkeeping -------------------------------------------------

    def _prune_expired(self) -> None:
        self.dead_nodes = {k: v for k, v in self.dead_nodes.items() if not v.expired}
        self.partitions = {k: v for k, v in self.partitions.items() if not v.expired}
        self.region_partitions = {
            k: v for k, v in self.region_partitions.items() if not v.expired
        }
        self.packet_loss = {
            k: (p, r) for k, (p, r) in self.packet_loss.items() if not r.expired
        }
        self.latency = {
            k: (lo, hi, r)
            for k, (lo, hi, r) in self.latency.items()
            if not r.expired
        }

    # -- decision helpers ---------------------------------------------------

    def should_block(self, source: str, target: str) -> str | None:
        """Return a reason string if traffic should be blocked, else ``None``."""
        self._prune_expired()

        if target in self.dead_nodes:
            return f"node {target} is dead"

        if (source, target) in self.partitions:
            return f"partition {source} -> {target}"

        src_region = NODES.get(source, {}).get("region")
        tgt_region = NODES.get(target, {}).get("region")
        if src_region and tgt_region and src_region != tgt_region:
            pair = tuple(sorted([src_region, tgt_region]))
            if pair in self.region_partitions:
                return f"region partition {pair[0]} <-> {pair[1]}"

        return None

    def roll_packet_loss(self, target: str) -> bool:
        """Return ``True`` if the packet should be dropped."""
        self._prune_expired()
        if target in self.packet_loss:
            drop_pct, _ = self.packet_loss[target]
            return random.random() < drop_pct
        return False

    async def apply_latency(self, target: str) -> bool:
        """Sleep for the configured latency.  Returns ``True`` if delay applied."""
        self._prune_expired()
        if target in self.latency:
            lo, hi, _ = self.latency[target]
            delay_s = random.uniform(lo, hi) / 1000.0
            await asyncio.sleep(delay_s)
            return True
        return False

    def heal_all(self) -> None:
        self.dead_nodes.clear()
        self.partitions.clear()
        self.region_partitions.clear()
        self.packet_loss.clear()
        self.latency.clear()

    def status(self) -> dict:
        self._prune_expired()
        return {
            "dead_nodes": list(self.dead_nodes.keys()),
            "partitions": [
                {"source": s, "target": t} for (s, t) in self.partitions
            ],
            "region_partitions": [
                {"region_a": a, "region_b": b} for (a, b) in self.region_partitions
            ],
            "packet_loss": {
                k: round(p * 100, 1) for k, (p, _) in self.packet_loss.items()
            },
            "latency": {
                k: {"min_ms": lo, "max_ms": hi}
                for k, (lo, hi, _) in self.latency.items()
            },
            "stats": dict(self.stats),
        }


# Singleton shared state instance
state = ChaosState()
