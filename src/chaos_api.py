"""
HTTP control API for the chaos proxy.

Mounted at ``/chaos/*`` inside the chaos proxy FastAPI app.
Provides fine-grained primitives (kill node, add partition, set packet loss)
and convenience scenario endpoints (kill-shard, isolate-regions, random
packet loss, heal-all).
"""

from __future__ import annotations

import random
import time

from fastapi import APIRouter
from pydantic import BaseModel
from typing import Optional

from src.chaos_state import state, ChaosRule
from src.config import NODES, SHARD_IDS

router = APIRouter(prefix="/chaos", tags=["chaos"])

# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------


class KillNodeRequest(BaseModel):
    node_id: str
    duration_s: Optional[float] = None


class ReviveNodeRequest(BaseModel):
    node_id: str


class PartitionRequest(BaseModel):
    source: str
    target: str
    one_way: bool = False
    duration_s: Optional[float] = None


class RegionPartitionRequest(BaseModel):
    region_a: str = "eu"
    region_b: str = "us"
    duration_s: Optional[float] = None


class PacketLossRequest(BaseModel):
    node_id: str
    drop_pct: float  # 0–100


class ClearPacketLossRequest(BaseModel):
    node_id: str


class LatencyRequest(BaseModel):
    node_id: str
    min_ms: float = 0.0
    max_ms: float = 100.0


class ClearLatencyRequest(BaseModel):
    node_id: str


# ---------------------------------------------------------------------------
# Primitive endpoints
# ---------------------------------------------------------------------------


@router.post("/kill-node")
async def kill_node(req: KillNodeRequest):
    """Mark a node as dead.  All traffic to it will return 503."""
    expires = time.time() + req.duration_s if req.duration_s else None
    state.dead_nodes[req.node_id] = ChaosRule(expires_at=expires)
    return {"ok": True, "killed": req.node_id, "duration_s": req.duration_s}


@router.post("/revive-node")
async def revive_node(req: ReviveNodeRequest):
    state.dead_nodes.pop(req.node_id, None)
    return {"ok": True, "revived": req.node_id}


@router.post("/partition")
async def add_partition(req: PartitionRequest):
    """Create a network partition between two nodes."""
    expires = time.time() + req.duration_s if req.duration_s else None
    rule = ChaosRule(expires_at=expires)
    state.partitions[(req.source, req.target)] = rule
    if not req.one_way:
        state.partitions[(req.target, req.source)] = rule
    return {
        "ok": True,
        "partition": f"{req.source} -> {req.target}",
        "one_way": req.one_way,
        "duration_s": req.duration_s,
    }


@router.post("/heal-partition")
async def heal_partition(req: PartitionRequest):
    state.partitions.pop((req.source, req.target), None)
    state.partitions.pop((req.target, req.source), None)
    return {"ok": True, "healed": f"{req.source} <-> {req.target}"}


@router.post("/region-partition")
async def region_partition(req: RegionPartitionRequest):
    """Partition all traffic between two regions (bidirectional)."""
    expires = time.time() + req.duration_s if req.duration_s else None
    pair: tuple[str, str] = tuple(sorted([req.region_a, req.region_b]))  # type: ignore[assignment]
    state.region_partitions[pair] = ChaosRule(expires_at=expires)
    return {"ok": True, "regions": pair, "duration_s": req.duration_s}


@router.post("/heal-region-partition")
async def heal_region_partition(req: RegionPartitionRequest):
    pair = tuple(sorted([req.region_a, req.region_b]))
    state.region_partitions.pop(pair, None)  # type: ignore[arg-type]
    return {"ok": True, "healed": pair}


@router.post("/packet-loss")
async def set_packet_loss(req: PacketLossRequest):
    """Set packet drop probability (0–100 %) for all traffic TO a node."""
    state.packet_loss[req.node_id] = (req.drop_pct / 100.0, ChaosRule())
    return {"ok": True, "node": req.node_id, "drop_pct": req.drop_pct}


@router.post("/clear-packet-loss")
async def clear_packet_loss(req: ClearPacketLossRequest):
    state.packet_loss.pop(req.node_id, None)
    return {"ok": True, "cleared": req.node_id}


@router.post("/latency")
async def set_latency(req: LatencyRequest):
    """Inject uniform-random latency (ms) on all traffic TO a node."""
    state.latency[req.node_id] = (req.min_ms, req.max_ms, ChaosRule())
    return {"ok": True, "node": req.node_id, "min_ms": req.min_ms, "max_ms": req.max_ms}


@router.post("/clear-latency")
async def clear_latency(req: ClearLatencyRequest):
    state.latency.pop(req.node_id, None)
    return {"ok": True, "cleared": req.node_id}


@router.post("/heal-all")
async def heal_all():
    """Remove every chaos rule and restore clean networking."""
    state.heal_all()
    return {"ok": True, "message": "All chaos healed"}


@router.get("/status")
async def chaos_status():
    """Return current chaos state and counters."""
    return state.status()


# ---------------------------------------------------------------------------
# Convenience scenario endpoints
# ---------------------------------------------------------------------------


class KillShardScenario(BaseModel):
    node_id: Optional[str] = None  # random shard if omitted
    duration_s: Optional[float] = None


class IsolateRegionsScenario(BaseModel):
    duration_s: float = 15.0


class RandomPacketLossScenario(BaseModel):
    node_id: Optional[str] = None  # random shard if omitted
    min_pct: float = 10.0
    max_pct: float = 30.0


@router.post("/scenario/kill-shard")
async def scenario_kill_shard(req: KillShardScenario = KillShardScenario()):
    """Kill one shard (random if not specified)."""
    target = req.node_id or random.choice(SHARD_IDS)
    expires = time.time() + req.duration_s if req.duration_s else None
    state.dead_nodes[target] = ChaosRule(expires_at=expires)
    return {"ok": True, "killed": target, "duration_s": req.duration_s}


@router.post("/scenario/isolate-regions")
async def scenario_isolate_regions(
    req: IsolateRegionsScenario = IsolateRegionsScenario(),
):
    """Full eu <-> us region partition for *duration_s* seconds."""
    pair: tuple[str, str] = ("eu", "us")
    state.region_partitions[pair] = ChaosRule(
        expires_at=time.time() + req.duration_s,
    )
    return {"ok": True, "isolated": pair, "duration_s": req.duration_s}


@router.post("/scenario/random-packet-loss")
async def scenario_random_packet_loss(
    req: RandomPacketLossScenario = RandomPacketLossScenario(),
):
    """Apply 10–30 % packet loss to a random shard."""
    target = req.node_id or random.choice(SHARD_IDS)
    pct = random.uniform(req.min_pct, req.max_pct)
    state.packet_loss[target] = (pct / 100.0, ChaosRule())
    return {"ok": True, "target": target, "drop_pct": round(pct, 1)}
