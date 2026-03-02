"""Lightweight vector-clock implementation for Dynamo-style versioning."""

from __future__ import annotations

from enum import Enum, auto
from typing import Dict, Optional


class Ordering(Enum):
    BEFORE = auto()      # self happened-before other
    AFTER = auto()       # self happened-after other
    CONCURRENT = auto()  # neither dominates
    EQUAL = auto()


class VectorClock:
    """Dict-based vector clock keyed by node-id strings."""

    __slots__ = ("clock",)

    def __init__(self, clock: Optional[Dict[str, int]] = None):
        self.clock: dict[str, int] = dict(clock) if clock else {}

    # ── Mutations ──────────────────────────────────────────────────────

    def increment(self, node_id: str) -> "VectorClock":
        """Return a *new* VectorClock with node_id's counter bumped."""
        new = VectorClock(self.clock)
        new.clock[node_id] = new.clock.get(node_id, 0) + 1
        return new

    @staticmethod
    def merge(a: "VectorClock", b: "VectorClock") -> "VectorClock":
        """Point-wise max of two clocks."""
        keys = set(a.clock) | set(b.clock)
        merged = {k: max(a.clock.get(k, 0), b.clock.get(k, 0)) for k in keys}
        return VectorClock(merged)

    # ── Comparison ─────────────────────────────────────────────────────

    def compare(self, other: "VectorClock") -> Ordering:
        all_keys = set(self.clock) | set(other.clock)
        self_le = True   # every component of self <= other
        other_le = True  # every component of other <= self
        for k in all_keys:
            sv = self.clock.get(k, 0)
            ov = other.clock.get(k, 0)
            if sv > ov:
                self_le = False
            if ov > sv:
                other_le = False
        if self_le and other_le:
            return Ordering.EQUAL
        if self_le:
            return Ordering.BEFORE
        if other_le:
            return Ordering.AFTER
        return Ordering.CONCURRENT

    def descends(self, ancestor: "VectorClock") -> bool:
        """True if *self* causally descends from (or equals) *ancestor*."""
        ordering = self.compare(ancestor)
        return ordering in (Ordering.AFTER, Ordering.EQUAL)

    # ── Serialisation helpers ──────────────────────────────────────────

    def to_dict(self) -> dict[str, int]:
        return dict(self.clock)

    @classmethod
    def from_dict(cls, d: Optional[Dict[str, int]] = None) -> "VectorClock":
        return cls(d or {})

    def __repr__(self) -> str:
        return f"VC({self.clock})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VectorClock):
            return NotImplemented
        return self.compare(other) is Ordering.EQUAL

    def __hash__(self) -> int:
        return hash(tuple(sorted(self.clock.items())))
