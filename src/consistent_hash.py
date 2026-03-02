"""Consistent-hashing ring with virtual nodes for shard routing."""

from __future__ import annotations

import hashlib
from bisect import bisect_right
from typing import List, Optional


VIRTUAL_NODES_PER_SHARD = 150


class HashRing:
    """
    Consistent-hash ring that maps arbitrary string keys to an ordered
    preference list of *node_ids* (physical shard identifiers).
    """

    def __init__(self, node_ids: Optional[List[str]] = None, vnodes: int = VIRTUAL_NODES_PER_SHARD):
        self._vnodes = vnodes
        # sorted list of (hash_value, node_id) — kept in sync with _ring_map
        self._sorted_keys: list[int] = []
        self._ring_map: dict[int, str] = {}  # hash_value → physical node_id
        if node_ids:
            for nid in node_ids:
                self.add_node(nid)

    # ── Ring mutation ──────────────────────────────────────────────────

    def add_node(self, node_id: str) -> None:
        for i in range(self._vnodes):
            h = self._hash(f"{node_id}:{i}")
            self._ring_map[h] = node_id
            self._sorted_keys.append(h)
        self._sorted_keys.sort()

    def remove_node(self, node_id: str) -> None:
        to_remove = [h for h, nid in self._ring_map.items() if nid == node_id]
        for h in to_remove:
            del self._ring_map[h]
        self._sorted_keys = sorted(self._ring_map.keys())

    # ── Key → nodes lookup ─────────────────────────────────────────────

    def get_nodes(self, key: str, n: int) -> list[str]:
        """
        Return up to *n* distinct physical node-ids responsible for *key*,
        walking the ring clockwise from the key's hash position.
        """
        if not self._sorted_keys:
            return []

        h = self._hash(key)
        idx = bisect_right(self._sorted_keys, h) % len(self._sorted_keys)

        result: list[str] = []
        visited = 0
        ring_len = len(self._sorted_keys)
        while len(result) < n and visited < ring_len:
            pos = (idx + visited) % ring_len
            node_id = self._ring_map[self._sorted_keys[pos]]
            if node_id not in result:
                result.append(node_id)
            visited += 1
        return result

    @property
    def nodes(self) -> set[str]:
        return set(self._ring_map.values())

    # ── Hashing ────────────────────────────────────────────────────────

    @staticmethod
    def _hash(key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16)
