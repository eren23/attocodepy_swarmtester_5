"""
Transparent chaos proxy for inter-node HTTP traffic.

Runs on a single port and intercepts all node-to-node communication.
Applies configurable chaos rules: packet drops, latency injection,
one-way/bidirectional partitions, region-wide partitions, and node kills.

Routing: ``/_proxy/{node_id}/{path}`` → forward to real node with chaos applied.
Control API is mounted from :mod:`src.chaos_api` at ``/chaos/*``.

    uvicorn src.chaos_proxy:app --host 127.0.0.1 --port 9400
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Request, Response

from src.config import node_url as real_node_url
from src.chaos_state import state, PROXY_PORT  # noqa: F401 – re-exported
from src.chaos_api import router as chaos_router

log = logging.getLogger("chaos-proxy")

# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

_forward_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def _lifespan(app: FastAPI):
    global _forward_client
    _forward_client = httpx.AsyncClient(timeout=httpx.Timeout(10.0))
    yield
    await _forward_client.aclose()


app = FastAPI(title="Chaos Proxy", lifespan=_lifespan)
app.include_router(chaos_router)


# ---------------------------------------------------------------------------
# Proxy forwarding
# ---------------------------------------------------------------------------

_PROXY_METHODS = ["GET", "HEAD", "POST", "PUT", "DELETE", "PATCH"]


async def _handle_forward(
    request: Request, node_id: str, path: str = "",
) -> Response:
    """Apply chaos rules then forward the request to the real node."""
    assert _forward_client is not None
    state.stats["total"] += 1

    source = request.headers.get("x-source-node", "unknown")

    # 1. Block check (dead nodes, partitions)
    reason = state.should_block(source, node_id)
    if reason:
        state.stats["blocked"] += 1
        log.info("BLOCKED %s -> %s: %s", source, node_id, reason)
        raise HTTPException(503, f"Chaos: {reason}")

    # 2. Packet loss
    if state.roll_packet_loss(node_id):
        state.stats["dropped"] += 1
        log.info("DROPPED %s -> %s (packet loss)", source, node_id)
        raise HTTPException(503, "Chaos: packet dropped")

    # 3. Latency injection
    if await state.apply_latency(node_id):
        state.stats["delayed"] += 1

    # 4. Forward to real node
    target_base = real_node_url(node_id)
    target_url = f"{target_base}/{path}" if path else target_base
    if request.url.query:
        target_url += f"?{request.url.query}"

    body = await request.body()

    # Strip hop-by-hop headers
    fwd_headers: dict[str, str] = {}
    for k, v in request.headers.items():
        if k.lower() not in ("host", "transfer-encoding", "x-source-node"):
            fwd_headers[k] = v

    try:
        resp = await _forward_client.request(
            method=request.method,
            url=target_url,
            content=body,
            headers=fwd_headers,
        )
    except Exception as exc:
        log.warning("Forward %s -> %s failed: %s", source, node_id, exc)
        raise HTTPException(502, f"Proxy forward error: {exc}")

    state.stats["forwarded"] += 1
    return Response(
        content=resp.content,
        status_code=resp.status_code,
        media_type=resp.headers.get("content-type"),
    )


@app.api_route("/_proxy/{node_id}/{path:path}", methods=_PROXY_METHODS)
async def proxy_forward(request: Request, node_id: str, path: str) -> Response:
    return await _handle_forward(request, node_id, path)


@app.api_route("/_proxy/{node_id}", methods=_PROXY_METHODS)
async def proxy_forward_root(request: Request, node_id: str) -> Response:
    return await _handle_forward(request, node_id)


@app.get("/health")
async def proxy_health():
    return {"status": "ok", "service": "chaos-proxy", **state.status()}
