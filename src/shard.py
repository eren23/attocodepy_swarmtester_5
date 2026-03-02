"""
FastAPI shard service — stores KV pairs in-memory with vector-clock metadata.

Each key maps to a *sibling set*: a list of VersionedValue entries that may
be causally concurrent.  When a new write arrives the shard prunes dominated
versions and keeps concurrent ones as siblings.

Usage:
    uvicorn src.shard:app --host 127.0.0.1 --port <port>

The shard expects its own node-id via the ``NODE_ID`` environment variable.
"""

from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from src.models import (
    InternalGetResponse,
    InternalPutRequest,
    InternalPutResponse,
    VersionedValue,
)
from src.vector_clock import Ordering, VectorClock


# ---------------------------------------------------------------------------
# In-memory store
# ---------------------------------------------------------------------------

# key → list[VersionedValue]  (sibling set)
_store: dict[str, list[VersionedValue]] = {}

NODE_ID: str = os.environ.get("NODE_ID", "shard-unknown")


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

@asynccontextmanager
async def _lifespan(app: FastAPI):
    app.state.node_id = NODE_ID
    yield

app = FastAPI(title=f"Shard ({NODE_ID})", lifespan=_lifespan)


# ---------------------------------------------------------------------------
# Internal endpoints (called by coordinators)
# ---------------------------------------------------------------------------

@app.get("/internal/kv/{key}", response_model=InternalGetResponse)
async def internal_get(key: str) -> InternalGetResponse:
    versions = _store.get(key)
    if not versions:
        return InternalGetResponse(key=key, versions=[], found=False)
    return InternalGetResponse(key=key, versions=versions, found=True)


@app.put("/internal/kv/{key}", response_model=InternalPutResponse)
async def internal_put(key: str, body: InternalPutRequest) -> InternalPutResponse:
    incoming_vc = VectorClock.from_dict(body.vector_clock)
    incoming = VersionedValue(
        value=body.value,
        vector_clock=body.vector_clock,
        timestamp=time.time(),
        is_tombstone=body.is_tombstone,
    )

    existing = _store.get(key, [])
    if not existing:
        _store[key] = [incoming]
        return InternalPutResponse(ok=True, vector_clock=body.vector_clock)

    # Prune: drop any existing version dominated by the incoming write.
    # Keep versions that are concurrent with (or dominate) the incoming.
    survivors: list[VersionedValue] = []
    incoming_dominated = False
    for v in existing:
        v_vc = VectorClock.from_dict(v.vector_clock)
        ordering = incoming_vc.compare(v_vc)
        if ordering is Ordering.AFTER:
            # incoming dominates this version → drop it
            continue
        if ordering is Ordering.BEFORE or ordering is Ordering.EQUAL:
            # existing dominates incoming → incoming is stale
            incoming_dominated = True
            survivors.append(v)
            continue
        # CONCURRENT → keep both
        survivors.append(v)

    if not incoming_dominated:
        survivors.append(incoming)

    _store[key] = survivors
    return InternalPutResponse(ok=True, vector_clock=body.vector_clock)


@app.delete("/internal/kv/{key}", response_model=InternalPutResponse)
async def internal_delete(key: str, body: InternalPutRequest) -> InternalPutResponse:
    """Delete is a tombstone write."""
    body.is_tombstone = True
    body.value = None
    return await internal_put(key, body)


# ---------------------------------------------------------------------------
# Health / debug
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {"status": "ok", "node_id": NODE_ID, "keys": len(_store)}


@app.get("/debug/keys")
async def debug_keys():
    return {
        "node_id": NODE_ID,
        "keys": {k: [v.model_dump() for v in vs] for k, vs in _store.items()},
    }
