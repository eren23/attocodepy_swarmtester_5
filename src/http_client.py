"""
Chaos-aware HTTP helpers for inter-node communication.

Drop-in replacements for :func:`src.config.node_url` and bare
``httpx.AsyncClient`` that transparently route traffic through the chaos
proxy when it is enabled (the default).

Environment variables
---------------------
``CHAOS_PROXY_HOST``   – proxy listen address  (default ``127.0.0.1``)
``CHAOS_PROXY_PORT``   – proxy listen port     (default ``9400``)
``CHAOS_PROXY_ENABLED`` – set to ``0`` to bypass the proxy entirely
"""

from __future__ import annotations

import os

import httpx

from src.config import node_url as _direct_node_url

PROXY_HOST = os.environ.get("CHAOS_PROXY_HOST", "127.0.0.1")
PROXY_PORT = int(os.environ.get("CHAOS_PROXY_PORT", "9400"))
PROXY_ENABLED = os.environ.get("CHAOS_PROXY_ENABLED", "1") == "1"


def node_url(node_id: str) -> str:
    """Return the base URL for *node_id*, routing through the proxy if enabled."""
    if PROXY_ENABLED:
        return f"http://{PROXY_HOST}:{PROXY_PORT}/_proxy/{node_id}"
    return _direct_node_url(node_id)


def create_client(source_node_id: str, **kwargs) -> httpx.AsyncClient:
    """Create an :class:`httpx.AsyncClient` that tags its source node.

    When the proxy is enabled the ``X-Source-Node`` header is attached to
    every request so the proxy can evaluate directional chaos rules.
    """
    kwargs.setdefault("timeout", httpx.Timeout(5.0))
    if PROXY_ENABLED:
        headers = dict(kwargs.pop("headers", None) or {})
        headers["X-Source-Node"] = source_node_id
        kwargs["headers"] = headers
    return httpx.AsyncClient(**kwargs)
