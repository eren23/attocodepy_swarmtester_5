"""Cluster topology and quorum constants."""

from __future__ import annotations

# Replication / quorum knobs
N = 3  # replication factor
R = 2  # read quorum
W = 2  # write quorum

# ---------------------------------------------------------------------------
# Node definitions
# ---------------------------------------------------------------------------
# Coordinators sit at the base port of each region.
# Shards occupy the next consecutive ports.
# ---------------------------------------------------------------------------

NODES: dict[str, dict] = {
    # ── EU region (7100-7199) ──
    "coord-eu":   {"role": "coordinator", "region": "eu", "host": "127.0.0.1", "port": 7100},
    "shard-eu-0": {"role": "shard",       "region": "eu", "host": "127.0.0.1", "port": 7101},
    "shard-eu-1": {"role": "shard",       "region": "eu", "host": "127.0.0.1", "port": 7102},
    "shard-eu-2": {"role": "shard",       "region": "eu", "host": "127.0.0.1", "port": 7103},
    # ── US region (7200-7299) ──
    "coord-us":   {"role": "coordinator", "region": "us", "host": "127.0.0.1", "port": 7200},
    "shard-us-0": {"role": "shard",       "region": "us", "host": "127.0.0.1", "port": 7201},
    "shard-us-1": {"role": "shard",       "region": "us", "host": "127.0.0.1", "port": 7202},
    "shard-us-2": {"role": "shard",       "region": "us", "host": "127.0.0.1", "port": 7203},
}

SHARD_IDS: list[str] = [nid for nid, cfg in NODES.items() if cfg["role"] == "shard"]
COORDINATOR_IDS: list[str] = [nid for nid, cfg in NODES.items() if cfg["role"] == "coordinator"]


def node_url(node_id: str) -> str:
    """Return the base HTTP URL for a node."""
    n = NODES[node_id]
    return f"http://{n['host']}:{n['port']}"
