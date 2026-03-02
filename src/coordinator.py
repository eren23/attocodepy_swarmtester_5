"""
FastAPI coordinator service — routes client requests to shards via the
consistent-hashing ring and enforces quorum semantics (R=2, W=2, N=3).

Usage:
    uvicorn src.coordinator:app --host 127.0.0.1 --port <port>

Expects ``NODE_ID`` in the environment (e.g. "coord-eu").
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from typing import Optional

from src.config import N, R, W, SHARD_IDS
from src.http_client import node_url, create_client
from src.consistent_hash import HashRing
from src.models import (
    CASRequest,
    CASResponse,
    DeleteRequest,
    GetResponse,
    InternalGetResponse,
    InternalPutRequest,
    InternalPutResponse,
    PutRequest,
    VersionedValue,
    compute_resolution_token,
    try_json_merge,
)
from src.vector_clock import Ordering, VectorClock

log = logging.getLogger("coordinator")

NODE_ID: str = os.environ.get("NODE_ID", "coord-unknown")

# ---------------------------------------------------------------------------
# Shared state initialised at startup
# ---------------------------------------------------------------------------
_ring: Optional[HashRing] = None
_client = None  # httpx.AsyncClient (created at startup)


@asynccontextmanager
async def _lifespan(app: FastAPI):
    global _ring, _client
    _ring = HashRing(SHARD_IDS)
    _client = create_client(NODE_ID)
    app.state.node_id = NODE_ID
    yield
    await _client.aclose()


app = FastAPI(title=f"Coordinator ({NODE_ID})", lifespan=_lifespan)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _preference_list(key: str) -> list[str]:
    """Return the N-node preference list for *key*."""
    assert _ring is not None
    return _ring.get_nodes(key, N)


async def _shard_get(shard_id: str, key: str) -> Optional[InternalGetResponse]:
    """GET from a single shard; returns None on failure."""
    assert _client is not None
    url = f"{node_url(shard_id)}/internal/kv/{key}"
    try:
        r = await _client.get(url)
        r.raise_for_status()
        return InternalGetResponse(**r.json())
    except Exception as exc:
        log.warning("GET %s from %s failed: %s", key, shard_id, exc)
        return None


async def _shard_put(
    shard_id: str, key: str, body: InternalPutRequest
) -> Optional[InternalPutResponse]:
    """PUT to a single shard; returns None on failure."""
    assert _client is not None
    url = f"{node_url(shard_id)}/internal/kv/{key}"
    try:
        r = await _client.put(url, json=body.model_dump())
        r.raise_for_status()
        return InternalPutResponse(**r.json())
    except Exception as exc:
        log.warning("PUT %s to %s failed: %s", key, shard_id, exc)
        return None


async def _shard_delete(
    shard_id: str, key: str, body: InternalPutRequest
) -> Optional[InternalPutResponse]:
    """DELETE (tombstone) to a single shard; returns None on failure."""
    assert _client is not None
    url = f"{node_url(shard_id)}/internal/kv/{key}"
    try:
        r = await _client.request("DELETE", url, json=body.model_dump())
        r.raise_for_status()
        return InternalPutResponse(**r.json())
    except Exception as exc:
        log.warning("DELETE %s on %s failed: %s", key, shard_id, exc)
        return None


def _merge_versions(all_versions: list[VersionedValue]) -> list[VersionedValue]:
    """
    Given version lists collected from multiple replicas, return a pruned
    sibling set: drop any version dominated by another.
    """
    # Deduplicate by (vector_clock, value)
    seen: dict[tuple, VersionedValue] = {}
    for v in all_versions:
        k = (tuple(sorted(v.vector_clock.items())), str(v.value))
        if k not in seen:
            seen[k] = v
    unique = list(seen.values())

    pruned: list[VersionedValue] = []
    for i, a in enumerate(unique):
        a_vc = VectorClock.from_dict(a.vector_clock)
        dominated = False
        for j, b in enumerate(unique):
            if i == j:
                continue
            b_vc = VectorClock.from_dict(b.vector_clock)
            if a_vc.compare(b_vc) is Ordering.BEFORE:
                dominated = True
                break
        if not dominated:
            pruned.append(a)
    return pruned


def _build_get_response(key: str, versions: list[VersionedValue]) -> GetResponse:
    """Build the external GetResponse from a merged sibling set."""
    # Filter out tombstones for the client view
    live = [v for v in versions if not v.is_tombstone]
    if not live:
        return GetResponse(key=key, found=False)

    token = compute_resolution_token(versions)

    if len(live) == 1:
        v = live[0]
        return GetResponse(
            key=key,
            found=True,
            value=v.value,
            vector_clock=v.vector_clock,
            resolution_token=token,
        )

    # Multiple siblings — attempt JSON merge
    merged = try_json_merge(live)
    if merged is not None:
        # Merge the vector clocks as well
        combined_vc = VectorClock()
        for v in live:
            combined_vc = VectorClock.merge(combined_vc, VectorClock.from_dict(v.vector_clock))
        return GetResponse(
            key=key,
            found=True,
            value=merged,
            vector_clock=combined_vc.to_dict(),
            resolution_token=token,
        )

    # Not mergeable — return siblings
    combined_vc = VectorClock()
    for v in live:
        combined_vc = VectorClock.merge(combined_vc, VectorClock.from_dict(v.vector_clock))
    return GetResponse(
        key=key,
        found=True,
        siblings=[v.value for v in live],
        vector_clock=combined_vc.to_dict(),
        resolution_token=token,
    )


async def _read_repair(key: str, canonical: list[VersionedValue], shard_ids: list[str]):
    """Background task: push the merged version set to any stale replica."""
    for v in canonical:
        body = InternalPutRequest(
            value=v.value,
            vector_clock=v.vector_clock,
            is_tombstone=v.is_tombstone,
        )
        for sid in shard_ids:
            await _shard_put(sid, key, body)


# ---------------------------------------------------------------------------
# External API — clients talk to these endpoints
# ---------------------------------------------------------------------------

@app.get("/kv/{key}", response_model=GetResponse)
async def get_key(key: str) -> GetResponse:
    """Quorum read: query N replicas, return on R successes."""
    targets = _preference_list(key)
    tasks = [_shard_get(sid, key) for sid in targets]
    results = await asyncio.gather(*tasks)

    successes = [r for r in results if r is not None]
    if len(successes) < R:
        raise HTTPException(503, f"Read quorum not met: got {len(successes)}/{R}")

    # Merge all versions across replicas
    all_versions: list[VersionedValue] = []
    for resp in successes:
        all_versions.extend(resp.versions)

    if not all_versions:
        return GetResponse(key=key, found=False)

    merged = _merge_versions(all_versions)
    response = _build_get_response(key, merged)

    # Schedule read-repair in background
    asyncio.create_task(_read_repair(key, merged, targets))

    return response


@app.put("/kv/{key}", response_model=GetResponse)
async def put_key(key: str, body: PutRequest) -> GetResponse:
    """Quorum write: write to N replicas, succeed on W acks."""
    # Build new vector clock: merge client context (if any) then increment
    base_vc = VectorClock.from_dict(body.context) if body.context else VectorClock()
    new_vc = base_vc.increment(NODE_ID)

    put_body = InternalPutRequest(
        value=body.value,
        vector_clock=new_vc.to_dict(),
    )

    targets = _preference_list(key)
    tasks = [_shard_put(sid, key, put_body) for sid in targets]
    results = await asyncio.gather(*tasks)

    acks = [r for r in results if r is not None and r.ok]
    if len(acks) < W:
        raise HTTPException(503, f"Write quorum not met: got {len(acks)}/{W}")

    return GetResponse(
        key=key,
        found=True,
        value=body.value,
        vector_clock=new_vc.to_dict(),
        resolution_token=compute_resolution_token(
            [VersionedValue(value=body.value, vector_clock=new_vc.to_dict(), timestamp=time.time())]
        ),
    )


@app.delete("/kv/{key}", response_model=GetResponse)
async def delete_key(key: str, body: Optional[DeleteRequest] = None) -> GetResponse:
    """Quorum delete (tombstone write)."""
    ctx = (body.context if body else None) or {}
    base_vc = VectorClock.from_dict(ctx)
    new_vc = base_vc.increment(NODE_ID)

    del_body = InternalPutRequest(
        value=None,
        vector_clock=new_vc.to_dict(),
        is_tombstone=True,
    )

    targets = _preference_list(key)
    tasks = [_shard_delete(sid, key, del_body) for sid in targets]
    results = await asyncio.gather(*tasks)

    acks = [r for r in results if r is not None and r.ok]
    if len(acks) < W:
        raise HTTPException(503, f"Delete quorum not met: got {len(acks)}/{W}")

    return GetResponse(key=key, found=False, vector_clock=new_vc.to_dict())


@app.put("/kv/{key}/cas", response_model=CASResponse)
async def cas_key(key: str, body: CASRequest) -> CASResponse:
    """
    Compare-and-swap: succeeds only when the current resolution token
    matches ``body.expected_token``.  If unresolved siblings exist and no
    valid token is supplied, the CAS is rejected.
    """
    # Step 1: quorum read to get current state
    targets = _preference_list(key)
    read_tasks = [_shard_get(sid, key) for sid in targets]
    read_results = await asyncio.gather(*read_tasks)

    successes = [r for r in read_results if r is not None]
    if len(successes) < R:
        raise HTTPException(503, f"CAS read quorum not met: got {len(successes)}/{R}")

    all_versions: list[VersionedValue] = []
    for resp in successes:
        all_versions.extend(resp.versions)

    merged = _merge_versions(all_versions)

    # Step 2: check resolution token
    if merged:
        current_token = compute_resolution_token(merged)
        if body.expected_token != current_token:
            return CASResponse(
                ok=False,
                detail=f"Token mismatch: expected {body.expected_token}, current {current_token}",
            )

    # Step 3: build new vector clock from merged state
    combined_vc = VectorClock()
    for v in merged:
        combined_vc = VectorClock.merge(combined_vc, VectorClock.from_dict(v.vector_clock))
    if body.context:
        combined_vc = VectorClock.merge(combined_vc, VectorClock.from_dict(body.context))
    new_vc = combined_vc.increment(NODE_ID)

    # Step 4: quorum write
    put_body = InternalPutRequest(value=body.value, vector_clock=new_vc.to_dict())
    write_tasks = [_shard_put(sid, key, put_body) for sid in targets]
    write_results = await asyncio.gather(*write_tasks)

    acks = [r for r in write_results if r is not None and r.ok]
    if len(acks) < W:
        raise HTTPException(503, f"CAS write quorum not met: got {len(acks)}/{W}")

    return CASResponse(ok=True, vector_clock=new_vc.to_dict(), detail="CAS succeeded")


# ---------------------------------------------------------------------------
# Health / debug
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    assert _ring is not None
    return {"status": "ok", "node_id": NODE_ID, "ring_nodes": sorted(_ring.nodes)}


@app.get("/ring")
async def ring_info():
    """Expose which shards own a sample of keys — useful for debugging."""
    assert _ring is not None
    sample = {f"sample-key-{i}": _preference_list(f"sample-key-{i}") for i in range(10)}
    return {"ring_nodes": sorted(_ring.nodes), "sample_routing": sample}
