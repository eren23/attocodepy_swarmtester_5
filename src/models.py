"""Pydantic models shared by coordinators and shards."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, List, Optional

from pydantic import BaseModel


# ---------------------------------------------------------------------------
# Internal (shard ↔ coordinator) models
# ---------------------------------------------------------------------------

class VersionedValue(BaseModel):
    """A single version of a stored value."""
    value: Any = None               # None == tombstone
    vector_clock: Dict[str, int] = {}  # serialised VectorClock
    timestamp: float = 0.0          # time.time() when written
    is_tombstone: bool = False


class InternalGetResponse(BaseModel):
    key: str
    versions: List[VersionedValue] = []
    found: bool = False


class InternalPutRequest(BaseModel):
    value: Any = None
    vector_clock: Dict[str, int] = {}
    is_tombstone: bool = False


class InternalPutResponse(BaseModel):
    ok: bool
    vector_clock: Dict[str, int] = {}


# ---------------------------------------------------------------------------
# External (client ↔ coordinator) models
# ---------------------------------------------------------------------------

class PutRequest(BaseModel):
    value: Any
    context: Optional[Dict[str, int]] = None  # client-supplied VC from prior read


class GetResponse(BaseModel):
    key: str
    found: bool = False
    value: Any = None                              # single resolved value
    siblings: Optional[List[Any]] = None           # returned when conflicts exist
    vector_clock: Dict[str, int] = {}
    resolution_token: Optional[str] = None         # opaque token for CAS


class DeleteRequest(BaseModel):
    context: Optional[Dict[str, int]] = None


class CASRequest(BaseModel):
    value: Any
    expected_token: str                            # must match current resolution token
    context: Optional[Dict[str, int]] = None       # optional client-supplied clock


class CASResponse(BaseModel):
    ok: bool
    vector_clock: Dict[str, int] = {}
    detail: str = ""


# ---------------------------------------------------------------------------
# Resolution token
# ---------------------------------------------------------------------------

def compute_resolution_token(versions: List[VersionedValue]) -> str:
    """Deterministic hash over the sibling set so clients can do CAS."""
    canonical = json.dumps(
        [{"vc": sorted(v.vector_clock.items()), "v": v.value} for v in versions],
        sort_keys=True,
        default=str,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


# ---------------------------------------------------------------------------
# JSON merge policy
# ---------------------------------------------------------------------------

def try_json_merge(siblings: List[VersionedValue]) -> Optional[Any]:
    """
    Attempt a shallow JSON object merge across siblings.
    Returns the merged dict on success, or None if any sibling is not a dict.
    """
    if not siblings:
        return None
    for s in siblings:
        if not isinstance(s.value, dict):
            return None
    merged: dict = {}
    for s in siblings:
        merged.update(s.value)
    return merged
